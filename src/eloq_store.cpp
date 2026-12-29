#include "eloq_store.h"

#include <glog/logging.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/statvfs.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "async_io_manager.h"
#include "cloud_storage_service.h"
#include "common.h"
#include "file_gc.h"
#include "global_registered_memory.h"
#include "standby_service.h"
#include "storage/shard.h"
#include "tasks/archive_crond.h"
#include "tasks/prewarm_task.h"
#include "utils.h"

#ifdef ELOQ_MODULE_ENABLED
#include <bthread/bthread.h>

#include "eloqstore_module.h"
#endif

#ifdef ELOQSTORE_WITH_TXSERVICE
#include "eloqstore_metrics.h"
#include "gflags/gflags.h"
#endif

namespace eloqstore
{
namespace
{
constexpr uint64_t kStorePathWeightGranularity = 1ULL << 20;  // 1 MiB
constexpr size_t kMaxStorePathLutEntries = kDefaultStorePathLutEntries;

KvError CollectLocalPartitions(const KvOptions &options,
                               DsShardId ds_shard_id,
                               std::vector<TableIdent> &partitions)
{
    partitions.clear();
    std::error_code ec;
#ifndef NDEBUG
    std::unordered_set<TableIdent> seen;
#endif
    for (const std::string &root_str : options.store_path)
    {
        const fs::path root(root_str);
        fs::directory_iterator dir_it(root, ec);
        if (ec)
        {
            return ToKvError(-ec.value());
        }
        fs::directory_iterator end;
        for (; dir_it != end; dir_it.increment(ec))
        {
            if (ec)
            {
                return ToKvError(-ec.value());
            }
            const fs::directory_entry &entry = *dir_it;
            bool is_dir = entry.is_directory(ec);
            if (ec)
            {
                return ToKvError(-ec.value());
            }
            if (!is_dir)
            {
                continue;
            }

            const std::string dir_name = entry.path().filename().string();
            if (dir_name.starts_with(IncomingCopyPrefix))
            {
                // A copy that was never installed.
                continue;
            }
            TableIdent tbl_id = TableIdent::FromString(dir_name);
            if (!tbl_id.IsValid())
            {
                LOG(WARNING) << "unexpected partition " << entry.path();
                continue;
            }
            if (options.partition_filter &&
                !options.partition_filter(ds_shard_id, tbl_id))
            {
                continue;
            }
#ifndef NDEBUG
            if (!seen.insert(tbl_id).second)
            {
                LOG(FATAL) << "Duplicated partition directory: " << tbl_id;
            }
#endif
            partitions.emplace_back(std::move(tbl_id));
        }
    }
    return KvError::NoError;
}
}  // namespace

bool EloqStore::ValidateOptions(KvOptions &opts)
{
    while (!opts.cloud_store_path.empty() &&
           opts.cloud_store_path.back() == '/')
    {
        opts.cloud_store_path.pop_back();
    }

    std::string cloud_provider_lower = opts.cloud_provider;
    std::transform(cloud_provider_lower.begin(),
                   cloud_provider_lower.end(),
                   cloud_provider_lower.begin(),
                   [](unsigned char c)
                   { return static_cast<char>(std::tolower(c)); });
    if (opts.cloud_endpoint.empty() &&
        (cloud_provider_lower == "gcs" || cloud_provider_lower == "google" ||
         cloud_provider_lower == "google-cloud"))
    {
        opts.cloud_endpoint = "https://storage.googleapis.com";
    }

    if (opts.num_threads == 0)
    {
        LOG(ERROR) << "Options num_threads cannot be zero";
        return false;
    }
    if (opts.max_inflight_write == 0)
    {
        LOG(ERROR) << "Option max_inflight_write cannot be zero";
        return false;
    }
    if (opts.max_global_request_batch == 0)
    {
        LOG(ERROR) << "Option max_global_request_batch cannot be zero";
        return false;
    }
    // WriteRateOps divides by this on every write, even with the rate
    // limiter disabled; a sub-page quantum would also overcharge writes.
    if (opts.rate_limit_io_unit < 4 * KB)
    {
        LOG(ERROR) << "Option rate_limit_io_unit (" << opts.rate_limit_io_unit
                   << ") must be at least 4KB";
        return false;
    }
    if ((opts.data_page_size & (page_align - 1)) != 0)
    {
        LOG(ERROR) << "Option data_page_size is not page aligned";
        return false;
    }
    // segment_size: must be page-aligned. Enforced here so release builds
    // fail loud at startup instead of relying on the debug-only assertion
    // in the GlobalRegisteredMemory constructor.
    if (opts.segment_size == 0 || (opts.segment_size & (page_align - 1)) != 0)
    {
        LOG(ERROR) << "Option segment_size (" << opts.segment_size
                   << ") must be non-zero and " << page_align
                   << "-byte aligned";
        return false;
    }
    if ((opts.coroutine_stack_size & (page_align - 1)) != 0)
    {
        LOG(ERROR) << "Option coroutine_stack_size is not page aligned";
        return false;
    }
    if (opts.write_buffer_size != 0 || opts.write_buffer_ratio != 0.0)
    {
        if (opts.write_buffer_size == 0 || opts.write_buffer_ratio <= 0.0 ||
            opts.write_buffer_ratio >= 1.0)
        {
            LOG(ERROR) << "write_buffer_size must be non-zero and "
                          "write_buffer_ratio must be in (0, 1) when enabled";
            return false;
        }
        if ((opts.write_buffer_size & (page_align - 1)) != 0)
        {
            LOG(ERROR) << "write_buffer_size must be page aligned";
            return false;
        }
    }
    if (opts.non_page_io_batch_size == 0 ||
        (opts.non_page_io_batch_size & (page_align - 1)) != 0)
    {
        LOG(ERROR)
            << "non_page_io_batch_size must be non-zero and page aligned";
        return false;
    }

    if (opts.overflow_pointers == 0 ||
        opts.overflow_pointers > max_overflow_pointers)
    {
        LOG(ERROR) << "Invalid option overflow_pointers";
        return false;
    }
    if (!opts.cloud_store_path.empty())
    {
        LOG(ERROR) << "cloud mode already support standby, reset "
                      "enable_local_standby to false";
        opts.enable_local_standby = false;
        opts.standby_master_addr.clear();
        opts.standby_master_store_paths.clear();
        opts.standby_master_addr.shrink_to_fit();
        opts.standby_master_store_paths.shrink_to_fit();
    }
    if (!opts.enable_local_standby && !opts.standby_master_addr.empty())
    {
        LOG(ERROR) << "standby_master_addr requires enable_local_standby";
        return false;
    }
    if (opts.enable_local_standby)
    {
        if (opts.store_path.empty())
        {
            LOG(ERROR) << "standby mode requires local store_path";
            return false;
        }
        if (!opts.store_path_weights.empty() &&
            opts.store_path_weights.size() != opts.store_path.size())
        {
            LOG(ERROR) << "store_path_weights must match store_path length";
            return false;
        }
        for (uint64_t weight : opts.store_path_weights)
        {
            if (weight == 0)
            {
                LOG(ERROR) << "store_path_weights entries must be > 0";
                return false;
            }
        }
        if (!opts.data_append_mode)
        {
            LOG(WARNING) << "append write mode should be enabled when standby "
                            "storage is enabled, enabling append mode";
            opts.data_append_mode = true;
        }
    }
    if (!opts.standby_master_addr.empty())
    {
        if (opts.store_path.empty())
        {
            LOG(ERROR) << "standby_master_addr requires local store_path";
            return false;
        }
        if (opts.standby_master_addr != "local" &&
            opts.standby_master_addr.find('@') == std::string::npos)
        {
            LOG(ERROR) << "standby_master_addr must be 'local' or "
                       << "'username@addr'";
            return false;
        }
        if (opts.standby_master_store_paths.size() != opts.store_path.size())
        {
            LOG(ERROR) << "standby_master_store_paths must match store_path "
                       << "length when standby_master_addr is set";
            return false;
        }
        if (!opts.standby_master_store_path_weights.empty() &&
            opts.standby_master_store_path_weights.size() !=
                opts.standby_master_store_paths.size())
        {
            LOG(ERROR) << "standby_master_store_path_weights must match "
                          "standby_master_store_paths length";
            return false;
        }
        for (uint64_t weight : opts.standby_master_store_path_weights)
        {
            if (weight == 0)
            {
                LOG(ERROR) << "standby_master_store_path_weights entries "
                              "must be > 0";
                return false;
            }
        }
        for (std::string &remote_path : opts.standby_master_store_paths)
        {
            if (remote_path.empty() || remote_path.front() != '/')
            {
                LOG(ERROR) << "standby_master_store_paths must be "
                           << "absolute paths, wrong path:" << remote_path;
                return false;
            }
        }
    }
    if (!opts.cloud_store_path.empty())
    {
        if (opts.max_cloud_concurrency == 0)
        {
            LOG(ERROR) << "max_cloud_concurrency must be greater than 0";
            return false;
        }
        if (opts.max_write_concurrency == 0)
        {
            opts.max_write_concurrency = opts.max_cloud_concurrency;
            LOG(WARNING) << "max_write_concurrency is not set in cloud mode, "
                         << "resetting to max_cloud_concurrency "
                         << opts.max_write_concurrency;
        }
        if (opts.cloud_request_threads == 0)
        {
            LOG(ERROR) << "cloud_request_threads must be greater than 0";
            return false;
        }
        if (opts.local_space_limit == 0)
        {
            opts.local_space_limit = size_t(1) * TB;
            LOG(WARNING) << "local_space_limit is not set in cloud mode, "
                         << "resetting to default " << opts.local_space_limit;
        }
        if (!opts.data_append_mode)
        {
            LOG(WARNING) << "append write mode should be enabled when cloud "
                            "storage is enabled, enabling append mode";
            opts.data_append_mode = true;
        }

        const uint64_t data_file_pages = 1ULL << opts.pages_per_file_shift;
        const uint64_t data_file_bytes =
            static_cast<uint64_t>(opts.data_page_size) * data_file_pages;
        if (data_file_bytes == 0)
        {
            LOG(ERROR) << "Invalid data file size in cloud mode";
            return false;
        }

        uint64_t max_cached_files = opts.local_space_limit / data_file_bytes;
        if (max_cached_files == 0)
        {
            opts.local_space_limit = data_file_bytes;
            max_cached_files = 1;
            LOG(WARNING) << "local_space_limit is too small to hold one data "
                         << "file, bumping to " << opts.local_space_limit;
        }

        uint64_t max_fd_limit = max_cached_files > 1 ? max_cached_files - 1 : 1;
        if (opts.fd_limit > max_fd_limit)
        {
            LOG(WARNING) << "fd_limit * data_page_size * (1 << "
                            "pages_per_file_shift) exceeds local_space_limit, "
                         << "clamping fd_limit from " << opts.fd_limit << " to "
                         << max_fd_limit;
            opts.fd_limit = static_cast<uint32_t>(max_fd_limit);
        }
    }
    else if (opts.prewarm_cloud_cache)
    {
        LOG(WARNING)
            << "prewarm_cloud_cache requires cloud_store_path to be set, "
               "disabling prewarm";
        opts.prewarm_cloud_cache = false;
    }

    if (!opts.global_registered_memories.empty())
    {
        if (opts.global_registered_memories.size() != opts.num_threads)
        {
            LOG(ERROR) << "global_registered_memories size ("
                       << opts.global_registered_memories.size()
                       << ") must equal num_threads (" << opts.num_threads
                       << ")";
            return false;
        }
        for (GlobalRegisteredMemory *mem : opts.global_registered_memories)
        {
            if (mem == nullptr)
            {
                LOG(ERROR) << "global_registered_memories contains a null "
                              "pointer";
                return false;
            }
        }
        if (!opts.pinned_memory_chunks.empty())
        {
            LOG(ERROR) << "global_registered_memories and pinned_memory_chunks "
                          "are mutually exclusive; only one mode may be set";
            return false;
        }
    }

    if (!opts.pinned_memory_chunks.empty())
    {
        constexpr size_t kPinnedAlign = 4096;
        for (const auto &chunk : opts.pinned_memory_chunks)
        {
            if (chunk.first == nullptr || chunk.second == 0)
            {
                LOG(ERROR) << "pinned_memory_chunks contains a null/zero-size "
                              "chunk";
                return false;
            }
            if (reinterpret_cast<uintptr_t>(chunk.first) % kPinnedAlign != 0 ||
                chunk.second % kPinnedAlign != 0)
            {
                LOG(ERROR)
                    << "pinned_memory_chunks must be 4 KiB aligned (base "
                       "and size)";
                return false;
            }
        }
        const size_t min_gc_pool =
            static_cast<size_t>(max_segments_batch) * opts.segment_size;
        if (opts.gc_global_mem_size_per_shard < min_gc_pool)
        {
            LOG(ERROR) << "gc_global_mem_size_per_shard ("
                       << opts.gc_global_mem_size_per_shard
                       << ") must be at least max_segments_batch * "
                          "segment_size ("
                       << min_gc_pool << ")";
            return false;
        }
        if (opts.gc_global_mem_size_per_shard % opts.segment_size != 0)
        {
            LOG(ERROR) << "gc_global_mem_size_per_shard ("
                       << opts.gc_global_mem_size_per_shard
                       << ") must be a multiple of segment_size ("
                       << opts.segment_size << ")";
            return false;
        }
        // tail-scratch knob is unbounded above; only sanity-check that a
        // 0-slot pool is the caller's explicit "fail if cross-chunk" choice.
        if (opts.pinned_tail_scratch_slots == 0)
        {
            LOG(WARNING) << "pinned_tail_scratch_slots is 0; pinned writes "
                            "with non-segment-aligned size that end at a "
                            "chunk boundary will fail with InvalidArgs";
        }
    }

    if (opts.kv_separation && !opts.data_append_mode)
    {
        LOG(ERROR) << "kv_separation requires data_append_mode";
        return false;
    }
    if (opts.kv_separation && opts.store_path.empty())
    {
        LOG(ERROR) << "kv_separation requires a store_path";
        return false;
    }
    if (opts.key_log && !opts.kv_separation)
    {
        LOG(ERROR) << "key_log requires kv_separation";
        return false;
    }
    if (opts.kv_separation && !opts.standby_master_addr.empty())
    {
        // CheckpointPusher copies value files to a backup, but the rsync job
        // of a replica that pulls does not.
        LOG(ERROR) << "kv_separation is not supported with "
                      "standby_master_addr yet";
        return false;
    }
    if (opts.kv_separation && !opts.cloud_store_path.empty() &&
        opts.direct_io_buffer_pool_size != 0 &&
        opts.direct_io_buffer_pool_size < 3)
    {
        // A write task of a separated partition holds two cloud buffers, one
        // per append stream, and the pool keeps a reserve for downloads.
        LOG(ERROR) << "kv_separation with cloud storage needs "
                      "direct_io_buffer_pool_size of at least 3 (or 0 for no "
                      "limit)";
        return false;
    }

    if (opts.data_append_mode)
    {
        if (!opts.cloud_store_path.empty() && opts.DataFileSize() > (8 << 20))
        {
            LOG(WARNING) << "smaller file size is recommended in append write "
                            "mode with cloud storage";
        }
    }
    else
    {
        if (opts.DataFileSize() < (512 << 20))
        {
            LOG(WARNING) << "bigger file size is recommended in non-append "
                            "write mode";
        }
    }
    return true;
}

KvError EloqStore::UpdateStandbyMasterStorePaths(std::vector<std::string> paths,
                                                 std::vector<uint64_t> weights)
{
    if (paths.empty())
    {
        if (!weights.empty())
        {
            LOG(ERROR) << "standby_master_store_path_weights must be empty "
                          "when standby_master_store_paths is empty";
            return KvError::InvalidArgs;
        }
        options_.standby_master_store_paths.clear();
        options_.standby_master_store_path_weights.clear();
        options_.standby_master_store_path_lut.clear();
        if (standby_service_ != nullptr)
        {
            standby_service_->UpdateRemoteStorePaths({});
        }
        return KvError::NoError;
    }
    for (std::string &remote_path : paths)
    {
        if (remote_path.empty() || remote_path.front() != '/')
        {
            LOG(ERROR) << "standby_master_store_paths must be absolute paths";
            return KvError::InvalidArgs;
        }
        while (remote_path.size() > 1 && remote_path.back() == '/')
        {
            remote_path.pop_back();
        }
    }
    if (!weights.empty() && weights.size() != paths.size())
    {
        LOG(ERROR) << "standby_master_store_path_weights must match "
                      "standby_master_store_paths length";
        return KvError::InvalidArgs;
    }
    for (uint64_t weight : weights)
    {
        if (weight == 0)
        {
            LOG(ERROR) << "standby_master_store_path_weights entries must be "
                          "> 0";
            return KvError::InvalidArgs;
        }
    }

    options_.standby_master_store_paths = std::move(paths);
    options_.standby_master_store_path_weights = std::move(weights);
    if (options_.standby_master_store_path_weights.empty())
    {
        options_.standby_master_store_path_weights.resize(
            options_.standby_master_store_paths.size(), 1);
    }
    options_.standby_master_store_path_lut = std::move(ComputeStorePathLut(
        options_.standby_master_store_path_weights, kMaxStorePathLutEntries));
    if (options_.standby_master_store_path_lut.empty())
    {
        LOG(ERROR) << "Failed to compute standby master store path LUT";
        return KvError::InvalidArgs;
    }
    if (standby_service_ != nullptr)
    {
        standby_service_->UpdateRemoteStorePaths(
            options_.standby_master_store_paths);
    }
    return KvError::NoError;
}

KvError EloqStore::UpdateStandbyMasterAddr(std::string standby_master_addr)
{
    if (!standby_master_addr.empty() && standby_master_addr != "local" &&
        standby_master_addr.find('@') == std::string::npos)
    {
        LOG(ERROR) << "standby_master_addr must be 'local' or "
                   << "'username@addr'";
        return KvError::InvalidArgs;
    }
    options_.standby_master_addr = std::move(standby_master_addr);
    if (standby_service_ != nullptr)
    {
        standby_service_->UpdateRemoteAddr(options_.standby_master_addr);
    }
    return KvError::NoError;
}

EloqStore::EloqStore(const KvOptions &opts) : options_(opts)
{
    if (!ValidateOptions(options_))
    {
        LOG(FATAL) << "Invalid KvOptions configuration";
    }
}

EloqStore::~EloqStore()
{
    if (!IsStopped())
    {
        Stop();
    }
    // Stop() retains shards_ (see CleanupRuntime). Destroy them here, while
    // cloud_service_/standby_service_ are still alive, since a shard's io
    // manager may reference those services during teardown and standby_service_
    // is declared after shards_ (so it would otherwise be destroyed first).
    shards_.clear();
}

void EloqStore::CleanupRuntime(size_t started_shards)
{
    const size_t shard_count = std::min(started_shards, shards_.size());

    for (size_t i = 0; i < shard_count; ++i)
    {
        if (shards_[i] != nullptr)
        {
            shards_[i]->IoManager()->NotifyStoreStopping();
        }
    }
    if (prewarm_service_ != nullptr)
    {
        prewarm_service_->Stop();
    }
    if (archive_crond_ != nullptr)
    {
        archive_crond_->Stop();
    }
#ifdef ELOQ_MODULE_ENABLED
    if (module_ != nullptr)
    {
        for (size_t i = 0; i < shard_count; ++i)
        {
            if (shards_[i] != nullptr)
            {
                shards_[i]->running_status_.store(Shard::ShardStatus::Stopping,
                                                  std::memory_order_release);
                eloq::EloqModule::NotifyWorker(
                    static_cast<int>(shards_[i]->shard_id_));
            }
        }
        while (true)
        {
            bool all_stopped = true;
            for (size_t i = 0; i < shard_count; ++i)
            {
                if (shards_[i] != nullptr && shards_[i]->running_status_.load(
                                                 std::memory_order_relaxed) !=
                                                 Shard::ShardStatus::Stopped)
                {
                    all_stopped = false;
                    break;
                }
            }
            if (all_stopped)
            {
                break;
            }
            bthread_usleep(1000);
        }
        eloq::unregister_module(module_.get());
    }
#endif

    for (size_t i = 0; i < shard_count; ++i)
    {
        if (shards_[i] != nullptr)
        {
            shards_[i]->Stop();
        }
    }

    // NB: shards_ is intentionally NOT cleared here. SendRequest indexes
    // shards_ (shards_[TableId().ShardIndex(shards_.size())]) after only an
    // advisory status check, so destroying the vector concurrently would race
    // that access -> shards_.size()==0 gives partition_id_ % 0 (SIGFPE) or a
    // dangling shard deref. The stopped shards stay valid (their AddKvRequest
    // returns NotRunning); the vector is torn down instead at the next Start()
    // or in ~EloqStore, where no request submission can be in flight.
    for (int fd : root_fds_)
    {
        [[maybe_unused]] int res = close(fd);
        assert(res == 0);
    }
    root_fds_.clear();
    // Stop external async services after shards to make sure running tasks
    // can finish.
    if (standby_service_)
    {
        standby_service_->Stop();
    }
    if (cloud_service_)
    {
        cloud_service_->Stop();
    }
    if (eloq_store == this)
    {
        eloq_store = nullptr;
    }
}

KvError EloqStore::Start(std::string_view branch,
                         uint64_t term,
                         DsShardId ds_shard_id)
{
    if (status_.load(std::memory_order_acquire) == Status::Running)
    {
        // A running store keeps the shards it hosts.
        LOG(ERROR) << "EloqStore started , do not start again";
        return KvError::NoError;
    }
    KvError err = StartInstance(branch);
    if (err != KvError::NoError)
    {
        return err;
    }
    err = AttachShard(ds_shard_id, term);
    if (err != KvError::NoError)
    {
        // A failed start leaves the store stopped, as it always has.
        Stop();
        return err;
    }
    return KvError::NoError;
}

KvError EloqStore::StartInstance(std::string_view branch)
{
    LOG(INFO) << "===Start eloqstore, branch: " << branch;
    if (!ValidateOptions(options_))
    {
        return KvError::InvalidArgs;
    }
    if (!IsStopped())
    {
        return KvError::InvalidArgs;
    }

    size_t started_shards = 0;
    auto fail_start = [this, &started_shards](KvError err)
    {
        CleanupRuntime(started_shards);
        status_.store(Status::Stopped, std::memory_order_release);
        return err;
    };

    Status cur = status_.load(std::memory_order_acquire);
    while (true)
    {
        if (cur == Status::Running)
        {
            LOG(ERROR) << "EloqStore started , do not start again";
            return KvError::NoError;
        }
        if (cur == Status::Starting)
        {
            LOG(ERROR) << "EloqStore is starting, reject concurrent start";
            return KvError::Busy;
        }
        if (cur == Status::Stopping)
        {
            LOG(ERROR) << "EloqStore is stopping, reject start";
            return KvError::Busy;
        }
        if (cur == Status::Stopped &&
            status_.compare_exchange_weak(cur,
                                          Status::Starting,
                                          std::memory_order_acq_rel,
                                          std::memory_order_acquire))
        {
            break;
        }
    }

#ifdef ELOQSTORE_WITH_TXSERVICE
    const std::string store_path_list = BuildStorePathListWithWeights(
        options_.store_path, options_.store_path_weights);
    if (!store_path_list.empty())
    {
        GFLAGS_NAMESPACE::SetCommandLineOption("eloq_store_data_path_list",
                                               store_path_list.c_str());
    }
#endif

    StoreMode mode = DeriveStoreMode(options_);
    const StoreMode prev_mode =
        store_mode_.exchange(mode, std::memory_order_acq_rel);
    LOG(INFO) << "===Start eloqstore, mode: " << static_cast<int>(mode);
    if (prev_mode != mode)
    {
        LOG(INFO) << "EloqStore::Start update store mode, prev_mode="
                  << static_cast<int>(prev_mode)
                  << ", new_mode=" << static_cast<int>(mode);
    }
    if (mode == StoreMode::Cloud)
    {
        if (cloud_service_ == nullptr)
        {
            cloud_service_ = std::make_unique<CloudStorageService>(this);
        }
        standby_service_.reset();
    }
    else if (mode == StoreMode::StandbyMaster ||
             mode == StoreMode::StandbyReplica)
    {
        if (standby_service_ == nullptr)
        {
            standby_service_ = std::make_unique<StandbyService>(this);
        }
        cloud_service_.reset();
    }
    else
    {
        cloud_service_.reset();
        standby_service_.reset();
    }

    eloq_store = this;
    // Initialize
    if (!options_.store_path.empty())
    {
        KvError err = InitStoreSpace();
        if (err != KvError::NoError)
        {
            return fail_start(err);
        }
    }

    branch_ = std::string(branch);

    // EloqStore runs as a library and shares the process fd table with the
    // embedding application. Treat fd_limit as the store's desired fd slot
    // budget, then clamp it to the process fd headroom.
    uint32_t shard_fd_limit = 0;
    size_t used_fd = utils::CountUsedFD();

    uint64_t available_fd = std::numeric_limits<uint64_t>::max();
    struct rlimit fd_rlimit;
    if (getrlimit(RLIMIT_NOFILE, &fd_rlimit) == 0)
    {
        if (fd_rlimit.rlim_cur != RLIM_INFINITY)
        {
            uint64_t process_fd_limit =
                static_cast<uint64_t>(fd_rlimit.rlim_cur);
            if (process_fd_limit > used_fd + num_reserved_fd)
            {
                available_fd = process_fd_limit - used_fd - num_reserved_fd;
            }
            else
            {
                available_fd = 0;
            }
        }
    }
    else
    {
        LOG(WARNING) << "Failed to get RLIMIT_NOFILE: " << std::strerror(errno)
                     << ", using configured fd_limit without process clamp";
    }

    uint64_t store_fd_limit =
        std::min<uint64_t>(options_.fd_limit, available_fd);
    if (store_fd_limit < options_.fd_limit)
    {
        LOG(WARNING) << "Clamp store fd limit from " << options_.fd_limit
                     << " to " << store_fd_limit << ", used_fd=" << used_fd
                     << ", reserved_fd=" << num_reserved_fd;
    }

    if (!options_.store_path.empty() && store_fd_limit < options_.num_threads)
    {
        LOG(ERROR) << "Insufficient fd budget for EloqStore: fd_limit="
                   << options_.fd_limit << ", available_fd=" << available_fd
                   << ", used_fd=" << used_fd
                   << ", reserved_fd=" << num_reserved_fd
                   << ", num_threads=" << options_.num_threads;
        return fail_start(KvError::OpenFileLimit);
    }

    if (options_.num_threads > 0)
    {
        shard_fd_limit =
            static_cast<uint32_t>(store_fd_limit / options_.num_threads);
    }
    LOG(INFO) << "Calculate shard fd limit: fd_limit=" << options_.fd_limit
              << ", used_fd=" << used_fd << ", reserved_fd=" << num_reserved_fd
              << ", available_fd=" << available_fd
              << ", store_fd_limit=" << store_fd_limit
              << ", num_threads=" << options_.num_threads
              << ", shard_fd_limit=" << shard_fd_limit;

    // A prior Stop() retained its shards_ (see CleanupRuntime); drop them now,
    // before rebuilding. This runs during Start (status is Starting, so no
    // request submission proceeds past SendRequest's gate), so it cannot race a
    // shards_ access.
    shards_.clear();
    shards_.resize(options_.num_threads);
    for (size_t i = 0; i < options_.num_threads; i++)
    {
        if (shards_[i] == nullptr)
        {
            shards_[i] = std::make_unique<Shard>(this, i, shard_fd_limit);
        }
        KvError err = shards_[i]->Init();
        if (err != KvError::NoError)
        {
            return fail_start(err);
        }
    }

    DivideDiskLimits({});

    if (cloud_service_)
    {
        // Nothing to wait for here, unlike with one store-wide term: each data
        // store shard's term file is raised by its AttachShard, which admits
        // none of the shard's requests until the raise succeeds.
        cloud_service_->Start();
    }
    else if (standby_service_)
    {
        standby_service_->Start();
    }

    // Start threads.
    for (size_t i = 0; i < shards_.size(); ++i)
    {
        shards_[i]->Start();
        ++started_shards;
    }

#ifdef ELOQ_MODULE_ENABLED
    module_ = std::make_unique<EloqStoreModule>(&shards_);
    eloq::register_module(module_.get());
    for (auto &shard : shards_)
    {
        eloq::EloqModule::NotifyWorker(static_cast<int>(shard->shard_id_));
    }
#endif

    if (options_.data_append_mode && options_.num_retained_archives > 0 &&
        options_.archive_interval_secs > 0)
    {
        if (archive_crond_ == nullptr)
        {
            archive_crond_ = std::make_unique<ArchiveCrond>(this);
        }
        archive_crond_->Start();
    }

    if (options_.prewarm_cloud_cache && Mode() == StoreMode::Cloud)
    {
        if (prewarm_service_ == nullptr)
        {
            prewarm_service_ = std::make_unique<PrewarmService>(this);
        }
        prewarm_service_->Start();
    }

    status_.store(Status::Running, std::memory_order_release);
    LOG(INFO) << "EloqStore is started.";
    return KvError::NoError;
}

KvError EloqStore::ExecAttachRequest(DsShardId ds_shard_id,
                                     AttachShardRequest &req)
{
    req.SetDsShard(ds_shard_id);
    req.err_ = KvError::NoError;
#ifdef ELOQ_MODULE_ENABLED
    {
        std::lock_guard<bthread::Mutex> req_lk(req.mutex_);
        req.done_ = false;
    }
#else
    req.done_.store(false, std::memory_order_relaxed);
#endif
    if (!shards_[ds_shard_id % shards_.size()]->AddKvRequest(&req))
    {
        return KvError::NotRunning;
    }
    req.Wait();
    return req.Error();
}

KvError EloqStore::FindLargestTerm(DsShardId ds_shard_id, uint64_t &term)
{
    term = 0;
    if (ds_shard_id >= kMaxDsShards)
    {
        return KvError::InvalidArgs;
    }
    // From the options: Mode() is only set once the store runs.
    if (DeriveStoreMode(options_) == StoreMode::Cloud)
    {
        if (status_.load(std::memory_order_acquire) != Status::Running)
        {
            return KvError::NotRunning;
        }
        AttachShardRequest req;
        req.find_term_only_ = true;
        const KvError err = ExecAttachRequest(ds_shard_id, req);
        term = req.largest_term_;
        return err;
    }
    return FindLargestLocalTerm(options_.store_path, term);
}

KvError EloqStore::FindLargestLocalTerm(
    const std::vector<std::string> &store_paths, uint64_t &term)
{
    term = 0;
    std::error_code ec;
    for (const fs::path store_path : store_paths)
    {
        if (!fs::exists(store_path, ec))
        {
            continue;
        }
        fs::recursive_directory_iterator it(store_path, ec);
        for (; !ec && it != fs::recursive_directory_iterator();
             it.increment(ec))
        {
            term = std::max(
                term,
                TermOfFileName(it->path().filename().string()).value_or(0));
        }
        if (ec)
        {
            LOG(ERROR) << "Failed to list the files in " << store_path << ": "
                       << ec.message();
            return ToKvError(-ec.value());
        }
    }
    return KvError::NoError;
}

KvError EloqStore::AttachShard(DsShardId ds_shard_id,
                               uint64_t term,
                               bool read_only)
{
    if (ds_shard_id >= kMaxDsShards)
    {
        LOG(ERROR) << "AttachShard: data store shard id " << ds_shard_id
                   << " is out of range";
        return KvError::InvalidArgs;
    }
    const StoreMode mode = Mode();
    // Local mode has no terms.
    const uint64_t shard_term = mode == StoreMode::Local ? 0 : term;
    DsShardSlot &slot = ds_shards_[ds_shard_id];
    {
        // Concurrent AttachShard, DetachShard and Stop calls are serialized
        // by ds_shard_mux_ (see its declaration). Here it makes the check
        // that no other shard is hosted atomic with claiming this slot. It is
        // released before the term-file wait below.
        std::lock_guard<std::mutex> lk(ds_shard_mux_);
        if (status_.load(std::memory_order_acquire) != Status::Running)
        {
            return KvError::NotRunning;
        }
        // Would this attach leave the store hosting more than one data store
        // shard? Find another shard whose slot is not Detached. Every other
        // state counts: an Attached or Expired shard holds state until it is
        // detached; an Attaching one is another AttachShard between its two
        // critical sections; a Detaching one is still dropping its state on
        // the worker shards, and without a partition filter that detach drops
        // every partition, this shard's included.
        std::optional<DsShardId> other_shard;
        for (size_t i = 0; i < kMaxDsShards; ++i)
        {
            if (i != ds_shard_id &&
                ds_shards_[i].state_.load(std::memory_order_acquire) !=
                    DsShardState::Detached)
            {
                other_shard = static_cast<DsShardId>(i);
                break;
            }
        }
        if (other_shard.has_value())
        {
            if (mode != StoreMode::Cloud)
            {
                // Data on a node's own disk has one owner: one shard at a
                // time.
                LOG(ERROR) << "AttachShard: data store shard " << *other_shard
                           << " is hosted, and only cloud mode hosts several";
                return KvError::InvalidArgs;
            }
            if (!options_.partition_filter)
            {
                // Without the filter every partition belongs to every shard,
                // and a detach could not tell the shards' state apart.
                LOG(ERROR) << "AttachShard: data store shard " << *other_shard
                           << " is hosted, and hosting several needs "
                              "KvOptions::partition_filter";
                return KvError::InvalidArgs;
            }
        }
        DsShardState expected = DsShardState::Detached;
        if (!slot.state_.compare_exchange_strong(
                expected, DsShardState::Attaching, std::memory_order_acq_rel))
        {
            LOG(ERROR) << "AttachShard: data store shard " << ds_shard_id
                       << " is not detached (state "
                       << static_cast<int>(expected) << ")";
            return KvError::InvalidArgs;
        }
        slot.term_.store(shard_term, std::memory_order_release);
        slot.read_only_.store(read_only, std::memory_order_release);
    }
    LOG(INFO) << "Attaching data store shard " << ds_shard_id << " at term "
              << shard_term << (read_only ? ", read-only" : "");
    auto give_up = [&slot]()
    {
        slot.term_.store(0, std::memory_order_release);
        slot.read_only_.store(false, std::memory_order_release);
        slot.state_.store(DsShardState::Detached, std::memory_order_release);
    };
    if (mode == StoreMode::Cloud)
    {
        // Raise the shard's term file, or learn that a newer term holds it. A
        // read-only attach only checks that.
        // A task on one worker shard runs the compare-and-swap with the
        // shard's term set above (AttachShardTask); the id picks the worker
        // shard, so attaches of different shards spread over them. The wait
        // parks a bthread caller. A refused request means the store is
        // stopping.
        AttachShardRequest req;
        KvError err = ExecAttachRequest(ds_shard_id, req);
        if (err != KvError::NoError)
        {
            LOG(ERROR) << "AttachShard: data store shard " << ds_shard_id
                       << " could not take term " << shard_term << ": "
                       << ErrorString(err);
            give_up();
            return err;
        }
    }
    {
        std::lock_guard<std::mutex> lk(ds_shard_mux_);
        if (status_.load(std::memory_order_acquire) != Status::Running)
        {
            // Stop ran during the wait and reset the shard table.
            give_up();
            return KvError::NotRunning;
        }
        DsShardId unset = kUnsetDsShard;
        default_ds_shard_.compare_exchange_strong(
            unset, ds_shard_id, std::memory_order_acq_rel);
        slot.state_.store(DsShardState::Attached, std::memory_order_release);
    }
    if (archive_crond_ != nullptr && !read_only)
    {
        // The shard is archived on its own schedule from now until its
        // detach, the first time one interval from now.
        archive_crond_->AddShard(ds_shard_id);
    }
    if (prewarm_service_ != nullptr)
    {
        prewarm_service_->PrewarmShard(ds_shard_id);
    }
    return KvError::NoError;
}

KvError EloqStore::DetachShard(DsShardId ds_shard_id)
{
    if (ds_shard_id >= kMaxDsShards)
    {
        LOG(ERROR) << "DetachShard: data store shard id " << ds_shard_id
                   << " is out of range";
        return KvError::InvalidArgs;
    }
    DsShardSlot &slot = ds_shards_[ds_shard_id];
    bool running;
    {
        // Under ds_shard_mux_, as in AttachShard; released before waiting for
        // the worker shards below.
        std::lock_guard<std::mutex> lk(ds_shard_mux_);
        switch (slot.state_.load(std::memory_order_acquire))
        {
        case DsShardState::Detached:
            return KvError::NoError;
        case DsShardState::Attaching:
        case DsShardState::Detaching:
            LOG(ERROR) << "DetachShard: data store shard " << ds_shard_id
                       << " is being attached or detached";
            return KvError::InvalidArgs;
        default:
            break;
        }
        // From here on the worker shards refuse the shard's requests.
        slot.state_.store(DsShardState::Detaching, std::memory_order_release);
        running = status_.load(std::memory_order_acquire) == Status::Running;
    }
    if (archive_crond_ != nullptr)
    {
        // No new archive of the shard starts. One in flight is refused or
        // finished by the drain below, like any other request of the shard.
        archive_crond_->RemoveShard(ds_shard_id);
    }
    LOG(INFO) << "Detaching data store shard " << ds_shard_id;
    if (running)
    {
        // One request per worker shard, each completing once its shard holds
        // nothing of this one. A refused request means the store is stopping,
        // and its shards drain everything then. The vector is sized once and
        // never grows, so the requests the worker shards hold stay in place.
        std::vector<DetachShardRequest> reqs(shards_.size());
        std::vector<bool> sent(shards_.size(), false);
        for (size_t i = 0; i < shards_.size(); ++i)
        {
            DetachShardRequest &req = reqs[i];
            req.SetDsShard(ds_shard_id);
            req.err_ = KvError::NoError;
#ifdef ELOQ_MODULE_ENABLED
            {
                std::lock_guard<bthread::Mutex> req_lk(req.mutex_);
                req.done_ = false;
            }
#else
            req.done_.store(false, std::memory_order_relaxed);
#endif
            sent[i] = shards_[i]->AddKvRequest(&req);
        }
        for (size_t i = 0; i < shards_.size(); ++i)
        {
            if (sent[i])
            {
                reqs[i].Wait();
                if (reqs[i].Error() != KvError::NoError)
                {
                    LOG(WARNING)
                        << "DetachShard: worker shard " << i << " reported "
                        << reqs[i].ErrMessage()
                        << " while dropping data store shard " << ds_shard_id;
                }
            }
        }
    }
    {
        std::lock_guard<std::mutex> lk(ds_shard_mux_);
        DsShardId me = ds_shard_id;
        default_ds_shard_.compare_exchange_strong(
            me, kUnsetDsShard, std::memory_order_acq_rel);
        slot.term_.store(0, std::memory_order_release);
        slot.read_only_.store(false, std::memory_order_release);
        slot.state_.store(DsShardState::Detached, std::memory_order_release);
    }
    LOG(INFO) << "Detached data store shard " << ds_shard_id;
    return KvError::NoError;
}

std::vector<DsShardId> EloqStore::HostedShards() const
{
    std::vector<DsShardId> hosted;
    for (size_t i = 0; i < kMaxDsShards; ++i)
    {
        const DsShardState state =
            ds_shards_[i].state_.load(std::memory_order_acquire);
        if (state == DsShardState::Attached || state == DsShardState::Expired)
        {
            hosted.push_back(static_cast<DsShardId>(i));
        }
    }
    return hosted;
}

void EloqStore::MarkShardExpired(DsShardId ds_shard_id)
{
    if (ds_shard_id >= kMaxDsShards)
    {
        return;
    }
    DsShardState expected = DsShardState::Attached;
    if (ds_shards_[ds_shard_id].state_.compare_exchange_strong(
            expected, DsShardState::Expired, std::memory_order_acq_rel))
    {
        LOG(WARNING) << "Data store shard " << ds_shard_id << " at term "
                     << ShardTerm(ds_shard_id)
                     << " has expired: a newer term owns a partition of it";
    }
}

KvError EloqStore::InitStoreSpace()
{
    const bool cloud_store = !options_.cloud_store_path.empty();
    for (const fs::path store_path : options_.store_path)
    {
        if (fs::exists(store_path))
        {
            if (!fs::is_directory(store_path))
            {
                LOG(ERROR) << "path " << store_path << " is not directory";
                return KvError::InvalidArgs;
            }
            if (cloud_store && !options_.allow_reuse_local_caches &&
                !std::filesystem::is_empty(store_path))
            {
                LOG(ERROR) << store_path
                           << " is not empty in cloud store mode, clear "
                              "the directory";
                return KvError::InvalidArgs;
            }
            for (auto &ent : fs::directory_iterator{store_path})
            {
                if (!ent.is_directory())
                {
                    // Skip store-level files (CURRENT_TERM_<branch>_<pg_id>
                    // and HAS_FULL_COPY_<ds_shard_id>).
                    std::string fname = ent.path().filename().string();
                    if (fname.starts_with(CurrentTermFileName) ||
                        fname.starts_with(HasFullCopyFileName))
                    {
                        continue;
                    }
                    LOG(ERROR) << ent.path() << " is not directory";
                    return KvError::InvalidArgs;
                }
            }
        }
        else
        {
            fs::create_directories(store_path);
        }
    }

    KvError weight_err = BuildStorePathLut();
    if (weight_err != KvError::NoError)
    {
        return weight_err;
    }

    assert(root_fds_.empty());
    for (const fs::path store_path : options_.store_path)
    {
        int res = open(store_path.c_str(), IouringMgr::oflags_dir);
        if (res < 0)
        {
            for (int fd : root_fds_)
            {
                [[maybe_unused]] int r = close(fd);
                assert(r == 0);
            }
            root_fds_.clear();
            return ToKvError(res);
        }
        root_fds_.push_back(res);
    }
    return KvError::NoError;
}

KvError EloqStore::BuildStorePathLut()
{
    options_.store_path_lut.clear();
    if (options_.store_path.empty())
    {
        return KvError::NoError;
    }

    const size_t path_count = options_.store_path.size();
    std::vector<uint64_t> weights;
    if (options_.store_path_weights.size() != options_.store_path.size())
    {
        LOG(WARNING) << "store_path_weights has a different size from "
                        "store_path, reset to empty";
        options_.store_path_weights.clear();
    }
    if (options_.standby_master_store_path_weights.size() !=
        options_.standby_master_store_paths.size())
    {
        LOG(WARNING) << "standby_master_store_path_weights has a different "
                        "size from store_path, reset to empty";
        options_.standby_master_store_path_weights.clear();
    }
    if (!options_.store_path_weights.empty())
    {
        weights = options_.store_path_weights;
        for (uint64_t &weight : weights)
        {
            if (weight == 0)
            {
                weight = 1;
            }
        }
    }
    else
    {
        weights.resize(path_count, 1);

        if (!options_.enable_local_standby)
        {
            std::vector<uint64_t> device_sizes;
            std::vector<size_t> device_counts;
            std::vector<size_t> path_device_index(path_count, 0);
            std::unordered_map<uint64_t, size_t> device_lookup;

            for (size_t i = 0; i < path_count; ++i)
            {
                const fs::path &path = options_.store_path[i];
                struct stat stat_buf
                {
                };
                if (stat(path.c_str(), &stat_buf) != 0)
                {
                    int err = errno;
                    LOG(ERROR)
                        << "stat(" << path << ") failed: " << strerror(err);
                    return ToKvError(-err);
                }
                struct statvfs vfs_buf
                {
                };
                if (statvfs(path.c_str(), &vfs_buf) != 0)
                {
                    int err = errno;
                    LOG(ERROR)
                        << "statvfs(" << path << ") failed: " << strerror(err);
                    return ToKvError(-err);
                }
                uint64_t total_bytes =
                    static_cast<uint64_t>(vfs_buf.f_blocks) * vfs_buf.f_frsize;
                if (total_bytes == 0)
                {
                    total_bytes = 1;
                }
                uint64_t dev_key = static_cast<uint64_t>(stat_buf.st_dev);
                auto [it, inserted] =
                    device_lookup.emplace(dev_key, device_sizes.size());
                size_t dev_idx = it->second;
                if (inserted)
                {
                    device_sizes.push_back(total_bytes);
                    device_counts.push_back(1);
                }
                else
                {
                    device_counts[dev_idx] += 1;
                    device_sizes[dev_idx] =
                        std::min(device_sizes[dev_idx], total_bytes);
                }
                path_device_index[i] = dev_idx;
            }

            for (size_t i = 0; i < path_count; ++i)
            {
                size_t dev_idx = path_device_index[i];
                size_t dev_paths = std::max<size_t>(1, device_counts[dev_idx]);
                uint64_t per_path_bytes = device_sizes[dev_idx] / dev_paths;
                if (per_path_bytes == 0)
                {
                    per_path_bytes = 1;
                }
                uint64_t weight = per_path_bytes / kStorePathWeightGranularity;
                if (weight == 0)
                {
                    weight = 1;
                }
                weights[i] = weight;
            }
        }
    }

    for (size_t i = 0; i < weights.size(); ++i)
    {
        DLOG(INFO) << "Store path " << options_.store_path[i]
                   << " weight slots: " << weights[i];
    }
    auto lut = ComputeStorePathLut(weights, kMaxStorePathLutEntries);
    if (lut.empty())
    {
        LOG(ERROR) << "Failed to compute store path LUT";
        return KvError::InvalidArgs;
    }
    options_.store_path_lut = std::move(lut);
    if (options_.standby_master_store_path_weights.empty())
    {
        options_.standby_master_store_path_weights.resize(
            options_.standby_master_store_paths.size(), 1);
    }
    options_.standby_master_store_path_lut = std::move(ComputeStorePathLut(
        options_.standby_master_store_path_weights, kMaxStorePathLutEntries));
    if (!options_.standby_master_store_paths.empty() &&
        options_.standby_master_store_path_lut.empty())
    {
        LOG(ERROR) << "Failed to compute standby master store path LUT";
        return KvError::InvalidArgs;
    }
    DLOG(INFO) << "Constructed store_path LUT with "
               << options_.store_path_lut.size() << " entries";
    return KvError::NoError;
}

bool EloqStore::ExecAsyn(KvRequest *req)
{
    req->user_data_ = 0;
    req->callback_ = nullptr;
    req->reopen_retry_remaining_ = options_.auto_reopen_retry_times;
    req->oom_retry_remaining_ = options_.auto_oom_retry_times;
    return SendRequest(req);
}

void EloqStore::ExecSync(KvRequest *req)
{
    req->user_data_ = 0;
    req->callback_ = nullptr;
    req->reopen_retry_remaining_ = options_.auto_reopen_retry_times;
    req->oom_retry_remaining_ = options_.auto_oom_retry_times;
    if (SendRequest(req))
    {
        req->Wait();
    }
    else
    {
        req->SetDone(KvError::NotRunning);
    }
}

KvError EloqStore::CollectTablePartitions(
    const std::string &table_name, std::vector<TableIdent> &partitions) const
{
    partitions.clear();
    std::error_code ec;
    if (options_.cloud_store_path.empty())
    {
#ifndef NDEBUG
        std::unordered_set<TableIdent> seen;
#endif
        for (const fs::path root : options_.store_path)
        {
            fs::directory_iterator dir_it(root, ec);
            if (ec)
            {
                return ToKvError(-ec.value());
            }
            fs::directory_iterator end;
            for (; dir_it != end; dir_it.increment(ec))
            {
                if (ec)
                {
                    return ToKvError(-ec.value());
                }
                const fs::directory_entry &entry = *dir_it;
                bool is_dir = entry.is_directory(ec);
                if (ec)
                {
                    return ToKvError(-ec.value());
                }
                if (!is_dir)
                {
                    continue;
                }
                std::string name = entry.path().filename().string();
                TableIdent ident = TableIdent::FromString(name);
                if (!ident.IsValid() || ident.tbl_name_ != table_name)
                {
                    continue;
                }
#ifndef NDEBUG
                if (!seen.insert(ident).second)
                {
                    LOG(FATAL) << "Duplicated partition directory for table "
                               << table_name << ": " << ident;
                }
#endif
                partitions.push_back(std::move(ident));
            }
        }
    }
    else
    {
        std::string partition_prefix = table_name;
        partition_prefix.push_back(TableIdent::separator);
        std::vector<std::string> objects;
        ListObjectRequest list_object_request(&objects);
        // Partition object directories are named <table>.<partition>. Use a
        // raw prefix so DropTable does not paginate through the entire bucket.
        list_object_request.SetRemotePath(partition_prefix);
        std::string partition_path = partition_prefix;

        bool has_more = false;
        do
        {
#ifdef ELOQ_MODULE_ENABLED
            {
                std::lock_guard<bthread::Mutex> lk(list_object_request.mutex_);
                list_object_request.done_ = false;
            }
#else
            list_object_request.done_.store(false, std::memory_order_relaxed);
#endif
            list_object_request.GetNextContinuationToken()->clear();
            objects.clear();

            ExecSyncOnAnyShard(&list_object_request);

            KvError list_err = list_object_request.Error();
            if (list_err != KvError::NoError)
            {
                return list_err;
            }

            if (partitions.empty())
            {
                partitions.reserve(objects.size());
            }

            for (auto &object_name : objects)
            {
                partition_path.resize(partition_prefix.size());
                partition_path.append(object_name);
                TableIdent ident = TableIdent::FromString(partition_path);
                if (!ident.IsValid() || ident.tbl_name_ != table_name)
                {
                    continue;
                }
                partitions.push_back(std::move(ident));
            }

            has_more = list_object_request.HasMoreResults();
            if (has_more)
            {
                std::string next_token =
                    std::move(*list_object_request.GetNextContinuationToken());
                list_object_request.SetContinuationToken(std::move(next_token));
                list_object_request.GetNextContinuationToken()->clear();
            }
        } while (has_more);
    }
    return KvError::NoError;
}

void EloqStore::HandleDropTableRequest(DropTableRequest *req)
{
    req->first_error_.store(static_cast<uint8_t>(KvError::NoError),
                            std::memory_order_relaxed);
    req->pending_.store(0, std::memory_order_relaxed);
    req->drop_reqs_.clear();

    std::vector<TableIdent> partitions;
    KvError err = CollectTablePartitions(req->TableName(), partitions);
    if (err != KvError::NoError)
    {
        req->SetDone(err);
        return;
    }
    if (options_.partition_filter)
    {
        // The table's partitions are spread over the data store shards: drop
        // only those of the shard the request works for, as the other
        // fan-outs do. Without a filter the store hosts one shard, which has
        // them all.
        std::erase_if(
            partitions,
            [this, req](const TableIdent &tbl_id)
            { return !options_.partition_filter(req->DsShard(), tbl_id); });
    }

    if (partitions.empty())
    {
        req->SetDone(KvError::NoError);
        return;
    }

    req->drop_reqs_.reserve(partitions.size());
    req->pending_.store(static_cast<uint32_t>(partitions.size()),
                        std::memory_order_relaxed);

    for (const TableIdent &partition : partitions)
    {
        auto drop_req = std::make_unique<DropRequest>();
        drop_req->SetArgs(partition);
        drop_req->SetDsShard(req->DsShard());
        req->drop_reqs_.push_back(std::move(drop_req));
    }

    struct DropTableScheduleState
        : public std::enable_shared_from_this<DropTableScheduleState>
    {
        EloqStore *store = nullptr;
        DropTableRequest *req = nullptr;
        size_t total = 0;
        std::atomic<size_t> next_index{0};

        bool HandleDropResult(KvError sub_err)
        {
            if (sub_err != KvError::NoError)
            {
                uint8_t expected = static_cast<uint8_t>(KvError::NoError);
                uint8_t desired = static_cast<uint8_t>(sub_err);
                req->first_error_.compare_exchange_strong(
                    expected,
                    desired,
                    std::memory_order_relaxed,
                    std::memory_order_relaxed);
            }
            if (req->pending_.fetch_sub(1, std::memory_order_acq_rel) == 1)
            {
                KvError final_err = static_cast<KvError>(
                    req->first_error_.load(std::memory_order_relaxed));
                req->SetDone(final_err);
                return true;
            }
            return false;
        }

        void OnDropDone(KvRequest *sub_req)
        {
            if (HandleDropResult(sub_req->Error()))
            {
                return;
            }
            ScheduleNext();
        }

        void ScheduleNext()
        {
            while (true)
            {
                size_t idx = next_index.fetch_add(1, std::memory_order_relaxed);
                if (idx >= total)
                {
                    return;
                }

                DropRequest *ptr = req->drop_reqs_[idx].get();
                auto self = shared_from_this();
                auto on_drop_done = [self](KvRequest *sub_req)
                { self->OnDropDone(sub_req); };
                if (store->ExecAsyn(ptr, 0, on_drop_done))
                {
                    return;
                }

                LOG(ERROR) << "Handle droptable request, enqueue drop "
                              "request fail";
                ptr->callback_ = nullptr;
                ptr->SetDone(KvError::NotRunning);
                if (HandleDropResult(KvError::NotRunning))
                {
                    return;
                }
            }
        }
    };

    auto state = std::make_shared<DropTableScheduleState>();
    state->store = this;
    state->req = req;
    state->total = req->drop_reqs_.size();

    size_t max_inflight =
        std::max<uint32_t>(options_.max_global_request_batch, 1);
    if (max_inflight > state->total)
    {
        max_inflight = state->total;
    }

    for (size_t i = 0; i < max_inflight; ++i)
    {
        state->ScheduleNext();
    }
}

void EloqStore::HandleGlobalArchiveRequest(GlobalArchiveRequest *req)
{
    req->first_error_.store(static_cast<uint8_t>(KvError::NoError),
                            std::memory_order_relaxed);
    req->pending_.store(0, std::memory_order_relaxed);
    req->archive_reqs_.clear();

    std::string tag = req->Tag();
    const uint64_t term = req->Term();
    const GlobalArchiveRequest::Action action = req->GetAction();
    if (action == GlobalArchiveRequest::Action::Create && tag.empty())
    {
        tag = std::to_string(utils::UnixTs<chrono::microseconds>());
    }
    if (action == GlobalArchiveRequest::Action::Delete && tag.empty())
    {
        req->SetDone(KvError::InvalidArgs);
        return;
    }

    LOG(INFO) << "Handling global archive request action="
              << (action == GlobalArchiveRequest::Action::Create ? "create"
                                                                 : "delete")
              << " tag=" << tag << ", term=" << term;

    req->result_archive_ =
        BranchArchiveName(branch_, ShardTerm(req->DsShard()), tag);

    std::vector<TableIdent> all_partitions;
    if (!req->partitions_.empty())
    {
        all_partitions = req->partitions_;
    }
    else if (options_.cloud_store_path.empty())
    {
        std::error_code ec;
        for (const fs::path root : options_.store_path)
        {
            const fs::path db_path(root);
            fs::directory_iterator dir_it(db_path, ec);
            if (ec)
            {
                req->SetDone(ToKvError(-ec.value()));
                return;
            }
            fs::directory_iterator end;
            for (; dir_it != end; dir_it.increment(ec))
            {
                if (ec)
                {
                    req->SetDone(ToKvError(-ec.value()));
                    return;
                }
                const fs::directory_entry &ent = *dir_it;
                const fs::path ent_path = ent.path();
                // A dropped partition's directory can be deleted meanwhile, so
                // do not look it up again.
                bool is_dir = ent.is_directory(ec);
                if (ec)
                {
                    req->SetDone(ToKvError(-ec.value()));
                    return;
                }
                if (!is_dir)
                {
                    continue;
                }

                TableIdent tbl_id = TableIdent::FromString(ent_path.filename());
                if (tbl_id.tbl_name_.empty())
                {
                    LOG(WARNING) << "unexpected partition " << ent.path();
                    continue;
                }

                if (options_.partition_filter &&
                    !options_.partition_filter(req->DsShard(), tbl_id))
                {
                    continue;
                }

                all_partitions.emplace_back(std::move(tbl_id));
            }
        }
    }
    else
    {
        std::vector<std::string> objects;
        ListObjectRequest list_request(&objects);
        list_request.SetRemotePath(std::string{});
        list_request.SetRecursive(false);
        do
        {
#ifdef ELOQ_MODULE_ENABLED
            {
                std::lock_guard<bthread::Mutex> lk(list_request.mutex_);
                list_request.done_ = false;
            }
#else
            list_request.done_.store(false, std::memory_order_relaxed);
#endif
            list_request.err_ = KvError::NoError;
            list_request.GetNextContinuationToken()->clear();
            objects.clear();
            ExecSyncOnAnyShard(&list_request);

            if (list_request.Error() != KvError::NoError)
            {
                LOG(ERROR) << "Failed to list cloud objects for snapshot: "
                           << static_cast<int>(list_request.Error());
                req->SetDone(list_request.Error());
                return;
            }

            if (all_partitions.empty())
            {
                all_partitions.reserve(objects.size());
            }

            for (auto &name : objects)
            {
                TableIdent tbl_id = TableIdent::FromString(name);
                if (!tbl_id.IsValid())
                {
                    continue;
                }

                if (options_.partition_filter &&
                    !options_.partition_filter(req->DsShard(), tbl_id))
                {
                    continue;
                }

                all_partitions.emplace_back(std::move(tbl_id));
            }

            if (list_request.HasMoreResults())
            {
                list_request.SetContinuationToken(
                    *list_request.GetNextContinuationToken());
            }
        } while (list_request.HasMoreResults());
    }

    if (all_partitions.empty())
    {
        LOG(INFO) << "No partitions to snapshot (all filtered out or none "
                     "exist)";
        req->SetDone(KvError::NoError);
        return;
    }

    LOG(INFO) << "Scheduling archive action for " << all_partitions.size()
              << " partitions, tag=" << tag;

    req->archive_reqs_.reserve(all_partitions.size());
    for (const TableIdent &partition : all_partitions)
    {
        auto archive_req = std::make_unique<ArchiveRequest>();
        archive_req->SetTableId(partition);
        archive_req->SetAction(action == GlobalArchiveRequest::Action::Create
                                   ? ArchiveRequest::Action::Create
                                   : ArchiveRequest::Action::Delete);
        archive_req->SetTag(tag);
        archive_req->SetTerm(term);
        archive_req->SetCollectFiles(req->collect_files_);
        archive_req->SetDsShard(req->DsShard());
        req->archive_reqs_.push_back(std::move(archive_req));
    }

    req->pending_.store(static_cast<uint32_t>(req->archive_reqs_.size()),
                        std::memory_order_relaxed);

    struct ArchiveScheduleState
        : public std::enable_shared_from_this<ArchiveScheduleState>
    {
        EloqStore *store = nullptr;
        GlobalArchiveRequest *req = nullptr;
        size_t total = 0;
        std::atomic<size_t> next_index{0};

        bool HandleArchiveResult(KvError sub_err)
        {
            if (sub_err != KvError::NoError)
            {
                uint8_t expected = static_cast<uint8_t>(KvError::NoError);
                uint8_t desired = static_cast<uint8_t>(sub_err);
                req->first_error_.compare_exchange_strong(
                    expected,
                    desired,
                    std::memory_order_relaxed,
                    std::memory_order_relaxed);
            }
            if (req->pending_.fetch_sub(1, std::memory_order_acq_rel) == 1)
            {
                KvError final_err = static_cast<KvError>(
                    req->first_error_.load(std::memory_order_relaxed));
                req->SetDone(final_err);
                return true;
            }
            return false;
        }

        void OnArchiveDone(KvRequest *sub_req)
        {
            if (HandleArchiveResult(sub_req->Error()))
            {
                return;
            }
            ScheduleNext();
        }

        void ScheduleNext()
        {
            while (true)
            {
                size_t idx = next_index.fetch_add(1, std::memory_order_relaxed);
                if (idx >= total)
                {
                    return;
                }
                ArchiveRequest *ptr = req->archive_reqs_[idx].get();
                auto self = shared_from_this();
                auto on_archive_done = [self](KvRequest *sub_req)
                { self->OnArchiveDone(sub_req); };
                if (store->ExecAsyn(ptr, 0, on_archive_done))
                {
                    return;
                }

                LOG(ERROR) << "Handle global archive request, enqueue archive "
                              "request fail";
                // Clear callback_ first so SetDone doesn't invoke it.
                ptr->callback_ = nullptr;
                ptr->SetDone(KvError::NotRunning);
                if (HandleArchiveResult(KvError::NotRunning))
                {
                    return;
                }
            }
        }
    };

    auto state = std::make_shared<ArchiveScheduleState>();
    state->store = this;
    state->req = req;
    state->total = req->archive_reqs_.size();

    size_t max_inflight = options_.max_archive_tasks;
    if (max_inflight == 0)
    {
        max_inflight = 1;
    }
    max_inflight = std::min(max_inflight,
                            static_cast<size_t>(std::max<uint32_t>(
                                options_.max_global_request_batch, 1)));
    if (max_inflight > state->total)
    {
        max_inflight = state->total;
    }

    for (size_t i = 0; i < max_inflight; ++i)
    {
        state->ScheduleNext();
    }
}

void EloqStore::HandleGlobalReopenRequest(GlobalReopenRequest *req)
{
    DLOG(INFO) << "HandleGlobalReopenRequest start, tag " << req->Tag()
               << ", mode " << static_cast<int>(Mode());
    req->first_error_.store(static_cast<uint8_t>(KvError::NoError),
                            std::memory_order_relaxed);
    req->pending_.store(0, std::memory_order_relaxed);
    req->reopen_reqs_.clear();

    std::vector<TableIdent> partitions;
    std::unordered_set<TableIdent> remote_partitions;
    if (!req->partitions_.empty())
    {
        partitions = req->partitions_;
        remote_partitions.insert(partitions.begin(), partitions.end());
    }
    else if (Mode() == StoreMode::StandbyReplica)
    {
        std::vector<std::string> names;
        ListStandbyPartitionRequest list_request(&names);
#ifdef ELOQ_MODULE_ENABLED
        {
            std::lock_guard<bthread::Mutex> lk(list_request.mutex_);
            list_request.done_ = false;
        }
#else
        list_request.done_.store(false, std::memory_order_relaxed);
#endif
        list_request.err_ = KvError::NoError;
        ExecSyncOnAnyShard(&list_request);
        if (list_request.Error() != KvError::NoError)
        {
            req->SetDone(list_request.Error());
            return;
        }

        partitions.reserve(names.size());
        for (const std::string &name : names)
        {
            TableIdent tbl_id = TableIdent::FromString(name);
            if (!tbl_id.IsValid())
            {
                continue;
            }
            if (options_.partition_filter &&
                !options_.partition_filter(req->DsShard(), tbl_id))
            {
                continue;
            }
            remote_partitions.insert(tbl_id);
            partitions.emplace_back(std::move(tbl_id));
        }

        std::vector<TableIdent> local_partitions;
        KvError local_err =
            CollectLocalPartitions(options_, req->DsShard(), local_partitions);
        if (local_err != KvError::NoError)
        {
            req->SetDone(local_err);
            return;
        }
        for (TableIdent &tbl_id : local_partitions)
        {
            if (remote_partitions.contains(tbl_id))
            {
                continue;
            }
            partitions.emplace_back(std::move(tbl_id));
        }
    }
    else
    {
        KvError local_err =
            CollectLocalPartitions(options_, req->DsShard(), partitions);
        if (local_err != KvError::NoError)
        {
            req->SetDone(local_err);
            return;
        }
    }

    if (partitions.empty())
    {
        DLOG(INFO) << "HandleGlobalReopenRequest no partitions, tag "
                   << req->Tag();
        req->SetDone(KvError::NoError);
        return;
    }

    DLOG(INFO) << "HandleGlobalReopenRequest collected partitions, tag "
               << req->Tag() << ", partition_count " << partitions.size();
    req->reopen_reqs_.reserve(partitions.size());
    req->pending_.store(static_cast<uint32_t>(partitions.size()),
                        std::memory_order_relaxed);

    for (const TableIdent &partition : partitions)
    {
        auto reopen_req = std::make_unique<ReopenRequest>();
        reopen_req->SetArgs(partition);
        reopen_req->SetDsShard(req->DsShard());
        if (!req->Tag().empty())
        {
            reopen_req->SetTag(req->Tag());
        }
        if (Mode() == StoreMode::StandbyReplica &&
            !remote_partitions.contains(partition))
        {
            reopen_req->SetClean(true);
        }
        req->reopen_reqs_.push_back(std::move(reopen_req));
    }

    struct ReopenScheduleState
        : public std::enable_shared_from_this<ReopenScheduleState>
    {
        EloqStore *store = nullptr;
        GlobalReopenRequest *req = nullptr;
        size_t total = 0;
        std::atomic<size_t> next_index{0};

        bool HandleReopenResult(ReopenRequest *reopen_req)
        {
            KvError sub_err = reopen_req->Error();
            if (sub_err != KvError::NoError)
            {
                LOG(ERROR) << "HandleGlobalReopenRequest sub request failed, "
                           << "table " << reopen_req->TableId() << ", tag "
                           << reopen_req->Tag() << ", error "
                           << static_cast<uint32_t>(sub_err) << ", msg "
                           << reopen_req->ErrMessage();
                uint8_t expected = static_cast<uint8_t>(KvError::NoError);
                uint8_t desired = static_cast<uint8_t>(sub_err);
                req->first_error_.compare_exchange_strong(
                    expected,
                    desired,
                    std::memory_order_relaxed,
                    std::memory_order_relaxed);
            }
            else
            {
                DLOG(INFO) << "HandleGlobalReopenRequest sub request "
                           << "succeeded, table " << reopen_req->TableId()
                           << ", tag " << reopen_req->Tag();
            }
            if (req->pending_.fetch_sub(1, std::memory_order_acq_rel) == 1)
            {
                KvError final_err = static_cast<KvError>(
                    req->first_error_.load(std::memory_order_relaxed));
                DLOG(INFO) << "HandleGlobalReopenRequest finish, tag "
                           << req->Tag() << ", final_error "
                           << static_cast<uint32_t>(final_err);
                req->SetDone(final_err);
                return true;
            }
            return false;
        }

        void OnReopenDone(KvRequest *sub_req)
        {
            auto *reopen_req = static_cast<ReopenRequest *>(sub_req);
            if (HandleReopenResult(reopen_req))
            {
                return;
            }
            ScheduleNext();
        }

        void ScheduleNext()
        {
            while (true)
            {
                size_t idx = next_index.fetch_add(1, std::memory_order_relaxed);
                if (idx >= total)
                {
                    return;
                }

                ReopenRequest *ptr = req->reopen_reqs_[idx].get();
                DLOG(INFO) << "HandleGlobalReopenRequest enqueue partition "
                           << ptr->TableId() << ", tag " << req->Tag();
                auto self = shared_from_this();
                auto on_reopen_done = [self](KvRequest *sub_req)
                { self->OnReopenDone(sub_req); };
                if (store->ExecAsyn(ptr, 0, on_reopen_done))
                {
                    return;
                }

                LOG(ERROR) << "Handle global reopen request, enqueue reopen "
                              "request fail, partition "
                           << ptr->TableId() << ", tag " << req->Tag();
                ptr->callback_ = nullptr;
                ptr->SetDone(KvError::NotRunning);
                if (HandleReopenResult(ptr))
                {
                    return;
                }
            }
        }
    };

    auto state = std::make_shared<ReopenScheduleState>();
    state->store = this;
    state->req = req;
    state->total = req->reopen_reqs_.size();

    size_t max_inflight =
        std::max<uint32_t>(options_.max_global_request_batch, 1);
    if (max_inflight > state->total)
    {
        max_inflight = state->total;
    }

    for (size_t i = 0; i < max_inflight; ++i)
    {
        state->ScheduleNext();
    }
}

void EloqStore::HandleGlobalListArchiveTagsRequest(
    GlobalListArchiveTagsRequest *req)
{
    req->entries_.clear();
    std::error_code ec;
    for (const std::string &root : options_.store_path)
    {
        fs::directory_iterator part_it(fs::path(root), ec);
        if (ec)
        {
            ec.clear();
            continue;
        }

        for (; part_it != fs::directory_iterator{}; part_it.increment(ec))
        {
            if (ec)
            {
                ec.clear();
                break;
            }
            if (!part_it->is_directory(ec))
            {
                ec.clear();
                continue;
            }

            fs::directory_iterator file_it(part_it->path(), ec);
            if (ec)
            {
                ec.clear();
                continue;
            }
            for (; file_it != fs::directory_iterator{}; file_it.increment(ec))
            {
                if (ec)
                {
                    ec.clear();
                    break;
                }
                if (!file_it->is_regular_file(ec))
                {
                    ec.clear();
                    continue;
                }

                const std::string filename =
                    file_it->path().filename().string();
                auto [type, suffix] = ParseFileName(filename);
                if (type != FileNameManifest)
                {
                    continue;
                }

                uint64_t term = 0;
                std::string_view branch_name;
                std::optional<std::string> tag;
                if (!ParseManifestFileSuffix(suffix, branch_name, term, tag) ||
                    !tag.has_value())
                {
                    continue;
                }
                if (!req->prefix_.empty() && tag->rfind(req->prefix_, 0) != 0)
                {
                    continue;
                }
                req->entries_.push_back(
                    GlobalListArchiveTagsRequest::ArchiveEntry{
                        .term = term, .tag = std::move(*tag)});
            }
        }
    }

    std::sort(req->entries_.begin(),
              req->entries_.end(),
              [](const GlobalListArchiveTagsRequest::ArchiveEntry &lhs,
                 const GlobalListArchiveTagsRequest::ArchiveEntry &rhs)
              {
                  if (lhs.tag != rhs.tag)
                  {
                      return lhs.tag < rhs.tag;
                  }
                  return lhs.term < rhs.term;
              });
    req->entries_.erase(
        std::unique(req->entries_.begin(),
                    req->entries_.end(),
                    [](const GlobalListArchiveTagsRequest::ArchiveEntry &lhs,
                       const GlobalListArchiveTagsRequest::ArchiveEntry &rhs)
                    { return lhs.term == rhs.term && lhs.tag == rhs.tag; }),
        req->entries_.end());
    req->SetDone(KvError::NoError);
}

void EloqStore::HandleGlobalCreateBranchRequest(GlobalCreateBranchRequest *req)
{
    req->first_error_.store(static_cast<uint8_t>(KvError::NoError),
                            std::memory_order_relaxed);
    req->pending_.store(0, std::memory_order_relaxed);
    req->branch_reqs_.clear();

    // Early validation and salt generation.
    // The per-partition CreateBranch will normalize again, but we do it here
    // to validate up front and to build the salted internal name.
    std::string normalized = NormalizeBranchName(req->branch_name_);
    if (normalized.empty())
    {
        req->SetDone(KvError::InvalidArgs);
        return;
    }

    // Generate an 8-hex-char salt from the lower 32 bits of a timestamp.
    // If the caller supplied a salt timestamp (e.g. a backup_ts), use that so
    // the internal filename is deterministic and correlated with the backup.
    // Otherwise fall back to the live system clock.
    uint64_t salt_val =
        req->GetSaltTimestamp() != 0
            ? req->GetSaltTimestamp()
            : static_cast<uint64_t>(
                  std::chrono::system_clock::now().time_since_epoch().count());
    char salt_buf[9];
    std::snprintf(
        salt_buf, sizeof(salt_buf), "%08x", static_cast<uint32_t>(salt_val));
    std::string internal_name = normalized + "-" + salt_buf;
    req->result_branch_ = internal_name;

    LOG(INFO) << "Creating global branch " << req->GetBranchName()
              << " (internal: " << internal_name << ")";

    // Enumerate all partitions — mirrors HandleGlobalArchiveRequest.
    std::vector<TableIdent> all_partitions;
    if (options_.cloud_store_path.empty())
    {
        std::error_code ec;
        for (const fs::path root : options_.store_path)
        {
            const fs::path db_path(root);
            fs::directory_iterator dir_it(db_path, ec);
            if (ec)
            {
                req->SetDone(ToKvError(-ec.value()));
                return;
            }
            fs::directory_iterator end;
            for (; dir_it != end; dir_it.increment(ec))
            {
                if (ec)
                {
                    req->SetDone(ToKvError(-ec.value()));
                    return;
                }
                const fs::directory_entry &ent = *dir_it;
                const fs::path ent_path = ent.path();
                // A dropped partition's directory can be deleted meanwhile, so
                // do not look it up again.
                bool is_dir = ent.is_directory(ec);
                if (ec)
                {
                    req->SetDone(ToKvError(-ec.value()));
                    return;
                }
                if (!is_dir)
                {
                    continue;
                }

                TableIdent tbl_id = TableIdent::FromString(ent_path.filename());
                if (tbl_id.tbl_name_.empty())
                {
                    LOG(WARNING) << "unexpected partition " << ent.path();
                    continue;
                }

                if (options_.partition_filter &&
                    !options_.partition_filter(req->DsShard(), tbl_id))
                {
                    continue;
                }

                all_partitions.emplace_back(std::move(tbl_id));
            }
        }
    }
    else
    {
        std::vector<std::string> objects;
        ListObjectRequest list_request(&objects);
        list_request.SetRemotePath(std::string{});
        list_request.SetRecursive(false);
        do
        {
            // ExecSyncOnAnyShard bypasses SendRequest, so it does not reset
            // done_; reset it before each reuse or Wait() would return early.
#ifdef ELOQ_MODULE_ENABLED
            {
                std::lock_guard<bthread::Mutex> lk(list_request.mutex_);
                list_request.done_ = false;
            }
#else
            list_request.done_.store(false, std::memory_order_relaxed);
#endif
            objects.clear();
            ExecSyncOnAnyShard(&list_request);

            if (list_request.Error() != KvError::NoError)
            {
                LOG(ERROR) << "Failed to list cloud objects for global branch "
                              "creation: "
                           << static_cast<int>(list_request.Error());
                req->SetDone(list_request.Error());
                return;
            }

            if (all_partitions.empty())
            {
                all_partitions.reserve(objects.size());
            }

            for (auto &name : objects)
            {
                TableIdent tbl_id = TableIdent::FromString(name);
                if (!tbl_id.IsValid())
                {
                    continue;
                }

                if (options_.partition_filter &&
                    !options_.partition_filter(req->DsShard(), tbl_id))
                {
                    continue;
                }

                all_partitions.emplace_back(std::move(tbl_id));
            }

            if (list_request.HasMoreResults())
            {
                list_request.SetContinuationToken(
                    *list_request.GetNextContinuationToken());
            }
        } while (list_request.HasMoreResults());
    }

    if (all_partitions.empty())
    {
        LOG(INFO) << "No partitions to branch (all filtered out or none exist)";
        req->SetDone(KvError::NoError);
        return;
    }

    LOG(INFO) << "Creating branch " << req->GetBranchName() << " on "
              << all_partitions.size() << " partitions";

    req->branch_reqs_.reserve(all_partitions.size());
    for (const TableIdent &partition : all_partitions)
    {
        auto branch_req = std::make_unique<CreateBranchRequest>();
        branch_req->SetTableId(partition);
        branch_req->SetArgs(internal_name);
        branch_req->SetDsShard(req->DsShard());
        req->branch_reqs_.push_back(std::move(branch_req));
    }

    req->pending_.store(static_cast<uint32_t>(req->branch_reqs_.size()),
                        std::memory_order_relaxed);

    struct BranchScheduleState
        : public std::enable_shared_from_this<BranchScheduleState>
    {
        EloqStore *store = nullptr;
        GlobalCreateBranchRequest *req = nullptr;
        size_t total = 0;
        std::atomic<size_t> next_index{0};

        bool HandleBranchResult(KvError sub_err)
        {
            if (sub_err != KvError::NoError)
            {
                uint8_t expected = static_cast<uint8_t>(KvError::NoError);
                uint8_t desired = static_cast<uint8_t>(sub_err);
                req->first_error_.compare_exchange_strong(
                    expected,
                    desired,
                    std::memory_order_relaxed,
                    std::memory_order_relaxed);
            }
            if (req->pending_.fetch_sub(1, std::memory_order_acq_rel) == 1)
            {
                KvError final_err = static_cast<KvError>(
                    req->first_error_.load(std::memory_order_relaxed));
                req->SetDone(final_err);
                return true;
            }
            return false;
        }

        void OnBranchDone(KvRequest *sub_req)
        {
            if (HandleBranchResult(sub_req->Error()))
            {
                return;
            }
            ScheduleNext();
        }

        void ScheduleNext()
        {
            while (true)
            {
                size_t idx = next_index.fetch_add(1, std::memory_order_relaxed);
                if (idx >= total)
                {
                    return;
                }
                CreateBranchRequest *ptr = req->branch_reqs_[idx].get();
                auto self = shared_from_this();
                auto on_branch_done = [self](KvRequest *sub_req)
                { self->OnBranchDone(sub_req); };
                if (store->ExecAsyn(ptr, 0, on_branch_done))
                {
                    return;
                }

                LOG(ERROR) << "Handle global create branch request, enqueue "
                              "create branch request fail";
                // Clear callback_ first so SetDone doesn't invoke it.
                ptr->callback_ = nullptr;
                ptr->SetDone(KvError::NotRunning);
                if (HandleBranchResult(KvError::NotRunning))
                {
                    return;
                }
            }
        }
    };

    auto state = std::make_shared<BranchScheduleState>();
    state->store = this;
    state->req = req;
    state->total = req->branch_reqs_.size();

    size_t max_inflight =
        std::max<uint32_t>(options_.max_global_request_batch, 1);
    if (max_inflight > state->total)
    {
        max_inflight = state->total;
    }

    for (size_t i = 0; i < max_inflight; ++i)
    {
        state->ScheduleNext();
    }
}

bool EloqStore::SendRequest(KvRequest *req)
{
    if (status_.load(std::memory_order_acquire) != Status::Running)
    {
        return false;
    }

    // Admission at submission; the request runs for a hosted data store shard,
    // or not at all.
    // - A request naming no shard is given the default one here.
    // - For the store-level requests (DropTable and the Global* requests,
    //   handled below on this thread), this is the only check: they never
    //   reach a worker shard themselves, only the per-partition requests they
    //   fan out do.
    // - A per-partition request is checked again when its worker shard
    //   dequeues it (Shard::AdmitRequest), which catches a detach that begins
    //   after this check. Refusing it here as well makes ExecAsyn return false
    //   at once rather than complete it through the worker.
    if (req->ds_shard_id_ == kUnsetDsShard)
    {
        req->ds_shard_id_ = default_ds_shard_.load(std::memory_order_acquire);
    }
    switch (ShardState(req->ds_shard_id_))
    {
    case DsShardState::Attached:
    case DsShardState::Expired:
        // An expired shard's request still goes to its worker shard, which
        // fails it with ExpiredTerm there (Shard::AdmitRequest). Completing
        // it here would run the caller's callback inside this call, which
        // the fan-out schedulers do not expect: each would recurse into the
        // next partition's submission.
        break;
    default:
        return false;
    }

    req->err_ = KvError::NoError;
    if (IoStatsEnabled())
    {
        req->dbg_enqueue_us_ = Shard::ReadTimeMicroseconds();
    }
#ifdef ELOQ_MODULE_ENABLED
    {
        std::lock_guard<bthread::Mutex> lk(req->mutex_);
        req->done_ = false;
    }
#else
    req->done_.store(false, std::memory_order_relaxed);
#endif

    if (req->Type() == RequestType::DropTable)
    {
        HandleDropTableRequest(static_cast<DropTableRequest *>(req));
        return true;
    }

    if (req->Type() == RequestType::GlobalArchive)
    {
        HandleGlobalArchiveRequest(static_cast<GlobalArchiveRequest *>(req));
        return true;
    }
    if (req->Type() == RequestType::GlobalReopen)
    {
        HandleGlobalReopenRequest(static_cast<GlobalReopenRequest *>(req));
        return true;
    }
    if (req->Type() == RequestType::GlobalListArchiveTags)
    {
        HandleGlobalListArchiveTagsRequest(
            static_cast<GlobalListArchiveTagsRequest *>(req));
        return true;
    }

    if (req->Type() == RequestType::GlobalCreateBranch)
    {
        HandleGlobalCreateBranchRequest(
            static_cast<GlobalCreateBranchRequest *>(req));
        return true;
    }

    Shard *shard = shards_[req->TableId().ShardIndex(shards_.size())].get();
    return shard->AddKvRequest(req);
}

void EloqStore::ExecSyncOnAnyShard(KvRequest *req) const
{
    if (shards_[utils::RandomInt(static_cast<int>(shards_.size()))]
            ->AddKvRequest(req))
    {
        req->Wait();
    }
    else
    {
        // AddKvRequest refuses new work once the store is stopping; complete
        // the request with NotRunning instead of waiting on one that was never
        // enqueued. Anything already enqueued is caught by the shard's drain.
        req->SetDone(KvError::NotRunning);
    }
}

void EloqStore::Stop()
{
    LOG(INFO) << "EloqStore stopping.";
    while (true)
    {
        Status current = status_.load(std::memory_order_acquire);
        if (current == Status::Stopped || current == Status::Stopping)
        {
            return;
        }
        if (current == Status::Starting)
        {
#ifdef ELOQ_MODULE_ENABLED
            bthread_usleep(1000);
#else
            std::this_thread::yield();
#endif
            continue;
        }
        if (current == Status::Running &&
            status_.compare_exchange_weak(current,
                                          Status::Stopping,
                                          std::memory_order_acq_rel,
                                          std::memory_order_acquire))
        {
            break;
        }
    }
    CleanupRuntime(shards_.size());
    {
        // The worker shards have dropped everything: nothing is hosted now.
        std::lock_guard<std::mutex> lk(ds_shard_mux_);
        for (DsShardSlot &slot : ds_shards_)
        {
            slot.read_only_.store(false, std::memory_order_release);
            slot.state_.store(DsShardState::Detached,
                              std::memory_order_release);
            slot.term_.store(0, std::memory_order_release);
        }
        default_ds_shard_.store(kUnsetDsShard, std::memory_order_release);
    }
    status_.store(Status::Stopped, std::memory_order_release);
    LOG(INFO) << "EloqStore is stopped.";
}

#ifdef ELOQSTORE_WITH_TXSERVICE
void EloqStore::InitializeMetrics(metrics::MetricsRegistry *metrics_registry,
                                  const metrics::CommonLabels &common_labels)
{
    // Resize meters array to match number of shards
    metrics_meters_.resize(options_.num_threads);

    if (metrics_registry == nullptr)
    {
        return;
    }

    // Create and initialize meter for each shard
    for (size_t i = 0; i < options_.num_threads; ++i)
    {
        // Add shard_id to common labels for this shard
        metrics::CommonLabels shard_labels = common_labels;
        shard_labels["shard_id"] = std::to_string(i);

        // Create meter for this shard
        metrics_meters_[i] =
            std::make_unique<metrics::Meter>(metrics_registry, shard_labels);

        // Register metrics for this shard
        metrics_meters_[i]->Register(
            metrics::NAME_ELOQSTORE_WORK_ONE_ROUND_DURATION,
            metrics::Type::Histogram);
        metrics_meters_[i]->Register(
            metrics::NAME_ELOQSTORE_TASK_MANAGER_ACTIVE_TASKS,
            metrics::Type::Gauge);
        metrics_meters_[i]->Register(metrics::NAME_ELOQSTORE_REQUEST_LATENCY,
                                     metrics::Type::Histogram,
                                     {{"request_type",
                                       {"read",
                                        "floor",
                                        "scan",
                                        "list_object",
                                        "list_standby_partition",
                                        "batch_write",
                                        "reopen",
                                        "truncate",
                                        "drop",
                                        "drop_table",
                                        "archive",
                                        "compact",
                                        "local_gc",
                                        "file_gc",
                                        "clean_expired",
                                        "create_branch",
                                        "delete_branch",
                                        "attach_shard",
                                        "detach_shard"}}});
        metrics_meters_[i]->Register(metrics::NAME_ELOQSTORE_REQUESTS_COMPLETED,
                                     metrics::Type::Counter,
                                     {{"request_type",
                                       {"read",
                                        "floor",
                                        "scan",
                                        "list_object",
                                        "list_standby_partition",
                                        "batch_write",
                                        "reopen",
                                        "truncate",
                                        "drop",
                                        "drop_table",
                                        "archive",
                                        "compact",
                                        "local_gc",
                                        "file_gc",
                                        "clean_expired",
                                        "create_branch",
                                        "delete_branch",
                                        "attach_shard",
                                        "detach_shard"}}});
        metrics_meters_[i]->Register(
            metrics::NAME_ELOQSTORE_INDEX_BUFFER_POOL_USED,
            metrics::Type::Gauge);
        metrics_meters_[i]->Register(
            metrics::NAME_ELOQSTORE_INDEX_BUFFER_POOL_LIMIT,
            metrics::Type::Gauge);
        metrics_meters_[i]->Register(metrics::NAME_ELOQSTORE_OPEN_FILE_COUNT,
                                     metrics::Type::Gauge);
        metrics_meters_[i]->Register(metrics::NAME_ELOQSTORE_OPEN_FILE_LIMIT,
                                     metrics::Type::Gauge);
        metrics_meters_[i]->Register(metrics::NAME_ELOQSTORE_LOCAL_SPACE_USED,
                                     metrics::Type::Gauge);
        metrics_meters_[i]->Register(metrics::NAME_ELOQSTORE_LOCAL_SPACE_LIMIT,
                                     metrics::Type::Gauge);
        // The counters of the separated layout: one metric per field.
        const std::vector<metrics::Name> &kvsep_names =
            metrics::KvSeparationMetricNames();
        for (size_t field = 0; field < KvSeparationStats::kFieldCount; ++field)
        {
            metrics_meters_[i]->Register(
                kvsep_names[field],
                KvSeparationStats::IsGauge(
                    static_cast<KvSeparationStats::Field>(field))
                    ? metrics::Type::Gauge
                    : metrics::Type::Counter);
        }
        // The per-class in-flight page gauges (read / bg-read / write)
        // measured the retired M1/M2 count budgets. The M4 rate budget has
        // no per-class instantaneous page depth to report (it meters
        // cumulative ops/bytes and a class-blind command window), so these
        // gauges are not registered; dedicated rate-budget metrics are a
        // follow-up (docs/design/io_qos.md).
    }

    enable_eloqstore_metrics_ = true;
}

metrics::Meter *EloqStore::GetMetricsMeter(size_t shard_id) const
{
    if (shard_id >= metrics_meters_.size())
    {
        return nullptr;
    }

    assert(shard_id < metrics_meters_.size());
    return metrics_meters_[shard_id].get();
}
#endif

const KvOptions &EloqStore::Options() const
{
    return options_;
}

size_t EloqStore::DataCacheHits() const
{
    size_t total = 0;
    for (const auto &shard : shards_)
    {
        if (shard != nullptr)
        {
            total += shard->IndexManager()->DataCacheHits();
        }
    }
    return total;
}

size_t EloqStore::DataCacheMisses() const
{
    size_t total = 0;
    for (const auto &shard : shards_)
    {
        if (shard != nullptr)
        {
            total += shard->IndexManager()->DataCacheMisses();
        }
    }
    return total;
}

KvSeparationStats EloqStore::GetKvSeparationStats() const
{
    KvSeparationStats total;
    for (const auto &shard : shards_)
    {
        if (shard != nullptr)
        {
            total += shard->KvSepCounters().Snapshot();
        }
    }
    return total;
}

KvSeparationStats EloqStore::GetKvSeparationStats(size_t shard_id) const
{
    if (shard_id >= shards_.size() || shards_[shard_id] == nullptr)
    {
        return {};
    }
    return shards_[shard_id]->KvSepCounters().Snapshot();
}

size_t EloqStore::KeyPagesMerged() const
{
    return GetKvSeparationStats()[KvSeparationStats::kKeyPagesMerged];
}

size_t EloqStore::KeyPagesEvened() const
{
    return GetKvSeparationStats()[KvSeparationStats::kKeyPagesEvened];
}

void EloqStore::ResetDataCacheCounters()
{
    for (const auto &shard : shards_)
    {
        if (shard != nullptr)
        {
            shard->IndexManager()->ResetDataCacheCounters();
        }
    }
}

uint16_t EloqStore::GlobalRegMemIndexBase(size_t shard_id) const
{
    if (shard_id >= shards_.size() || shards_[shard_id] == nullptr)
    {
        return 0;
    }
    AsyncIoManager *io_mgr = shards_[shard_id]->IoManager();
    return io_mgr == nullptr ? 0 : io_mgr->GlobalRegMemIndexBase();
}

size_t EloqStore::TailScratchAcquireCount(size_t shard_id) const
{
    if (shard_id >= shards_.size() || shards_[shard_id] == nullptr)
    {
        return 0;
    }
    AsyncIoManager *io_mgr = shards_[shard_id]->IoManager();
    return io_mgr == nullptr ? 0 : io_mgr->TailScratchAcquireCount();
}

IoQosStats EloqStore::GetIoQosStats(size_t shard_id) const
{
    if (shard_id >= shards_.size() || shards_[shard_id] == nullptr)
    {
        return {};
    }
    AsyncIoManager *io_mgr = shards_[shard_id]->IoManager();
    return io_mgr == nullptr ? IoQosStats{} : io_mgr->GetIoQosStats();
}

bool EloqStore::SetPartitions(const std::vector<uint32_t> &partition_ids)
{
    if (IsStopped())
    {
        LOG(ERROR) << "Cannot divide the disk limits: the store is stopped";
        return false;
    }
    DivideDiskLimits(partition_ids);
    return true;
}

size_t EloqStore::DiskOf(uint32_t partition_id) const
{
    return options_.store_path_lut.empty()
               ? 0
               : TableIdent({}, partition_id)
                     .StorePathIndex(options_.store_path.size(),
                                     options_.store_path_lut);
}

void EloqStore::DivideDiskLimits(const std::vector<uint32_t> &partition_ids)
{
    const uint16_t num_shards = static_cast<uint16_t>(shards_.size());
    const size_t num_disks = std::max<size_t>(options_.store_path.size(), 1);
    // Partitions of each shard, in all and per disk.
    std::vector<uint32_t> of_shard(num_shards, 0);
    std::vector<std::vector<uint32_t>> on_disk(
        num_disks, std::vector<uint32_t>(num_shards, 0));
    auto count = [&](uint32_t id)
    {
        const uint16_t shard_idx = TableIdent({}, id).ShardIndex(num_shards);
        ++of_shard[shard_idx];
        ++on_disk[DiskOf(id)][shard_idx];
    };
    if (partition_ids.empty())
    {
        // Shard and disk of the ids repeat after so many. Count several rounds,
        // so that what a shard gets without a partition is little.
        constexpr uint64_t kMinIds = 1 << 12;
        constexpr uint64_t kMaxIds = 1 << 24;
        const uint64_t round = std::lcm<uint64_t>(
            num_shards, std::max<size_t>(options_.store_path_lut.size(), 1));
        const uint64_t ids =
            std::min((kMinIds + round - 1) / round * round, kMaxIds);
        for (uint64_t id = 0; id < ids; ++id)
        {
            count(static_cast<uint32_t>(id));
        }
    }
    else
    {
        for (uint32_t id : partition_ids)
        {
            count(id);
        }
    }

    // No partition counts as this part of one. It should not have to wait for
    // ever if there is something to write after all, but what it does not
    // write is lost to the others.
    constexpr uint32_t kPerPartition = 16;
    auto shares_of = [](const std::vector<uint32_t> &partitions)
    {
        std::vector<RateBudget::Share> shares;
        shares.reserve(partitions.size());
        uint32_t total = 0;
        for (uint32_t cnt : partitions)
        {
            shares.push_back({.part_ = std::max(cnt * kPerPartition, 1u)});
            total += shares.back().part_;
        }
        for (RateBudget::Share &share : shares)
        {
            share.total_ = total;
        }
        return shares;
    };
    const std::vector<RateBudget::Share> all = shares_of(of_shard);
    std::vector<std::vector<RateBudget::Share>> writes(num_shards);
    for (const std::vector<uint32_t> &partitions : on_disk)
    {
        const std::vector<RateBudget::Share> shares = shares_of(partitions);
        for (uint16_t i = 0; i < num_shards; ++i)
        {
            writes[i].push_back(shares[i]);
        }
    }
    for (uint16_t i = 0; i < num_shards; ++i)
    {
        if (shards_[i] != nullptr && shards_[i]->IoManager() != nullptr)
        {
            shards_[i]->IoManager()->SetDiskShares(all[i], writes[i]);
        }
    }
}

void EloqStore::ForEachPace(const std::function<void(WritePace &)> &call)
{
    if (IsStopped())
    {
        return;
    }
    for (const auto &shard : shards_)
    {
        if (shard != nullptr && shard->IoManager() != nullptr)
        {
            shard->IoManager()->ForEachPace(call);
        }
    }
}

void EloqStore::BeginCheckpoint(uint64_t id,
                                uint64_t unsaved_keys,
                                uint64_t saved_keys,
                                uint64_t time_us)
{
    ForEachPace([&](WritePace &pace)
                { pace.Begin(id, unsaved_keys, saved_keys, time_us); });
}

void EloqStore::SetCheckpointTime(uint64_t id, uint64_t time_us)
{
    ForEachPace([&](WritePace &pace) { pace.SetTime(id, time_us); });
}

void EloqStore::EndCheckpoint(uint64_t id)
{
    ForEachPace([&](WritePace &pace) { pace.End(id); });
}

void EloqStore::HurryCheckpoint()
{
    ForEachPace([](WritePace &pace) { pace.Hurry(); });
}

bool EloqStore::IsStopped() const
{
    return status_.load(std::memory_order_acquire) == Status::Stopped;
}

bool EloqStore::Inited() const
{
    for (const auto &shard : shards_)
    {
        if (!shard->io_mgr_and_page_pool_inited_.load(
                std::memory_order_acquire))
        {
            return false;
        }
    }
    return true;
}

void KvRequest::SetTableId(TableIdent tbl_id)
{
    tbl_id_ = std::move(tbl_id);
}

KvError KvRequest::Error() const
{
    return err_;
}

bool KvRequest::ReadOnly() const
{
    return Type() < RequestType::BatchWrite;
}

bool KvRequest::RetryableErr() const
{
    return IsRetryableErr(err_);
}

const char *KvRequest::ErrMessage() const
{
    return ErrorString(err_);
}

uint64_t KvRequest::UserData() const
{
    return user_data_;
}

void KvRequest::Wait() const
{
    CHECK(callback_ == nullptr);
#ifdef ELOQ_MODULE_ENABLED
    std::unique_lock<bthread::Mutex> lk(mutex_);
    while (!done_)
    {
        cv_.wait(lk);
    }
#else
    done_.wait(false, std::memory_order_acquire);
#endif
}

void ReadRequest::SetArgs(TableIdent tbl_id, const char *key)
{
    assert(key != nullptr);
    SetArgs(std::move(tbl_id), std::string_view(key));
}

void ReadRequest::SetArgs(TableIdent tbl_id, std::string_view key)
{
    SetTableId(std::move(tbl_id));
    key_.emplace<std::string_view>(key);
}

void ReadRequest::SetArgs(TableIdent tbl_id, std::string key)
{
    SetTableId(std::move(tbl_id));
    key_.emplace<std::string>(std::move(key));
}

std::string_view ReadRequest::Key() const
{
    return key_.index() == 0 ? std::get<std::string_view>(key_)
                             : std::get<std::string>(key_);
}

void FloorRequest::SetArgs(TableIdent tbl_id, const char *key)
{
    assert(key != nullptr);
    SetArgs(std::move(tbl_id), std::string_view(key));
}

void FloorRequest::SetArgs(TableIdent tbl_id, std::string_view key)
{
    SetTableId(std::move(tbl_id));
    key_.emplace<std::string_view>(key);
}

void FloorRequest::SetArgs(TableIdent tbl_id, std::string key)
{
    SetTableId(std::move(tbl_id));
    key_.emplace<std::string>(std::move(key));
}

std::string_view FloorRequest::Key() const
{
    return key_.index() == 0 ? std::get<std::string_view>(key_)
                             : std::get<std::string>(key_);
}

void ScanRequest::SetArgs(TableIdent tbl_id,
                          std::string_view begin,
                          std::string_view end,
                          bool begin_inclusive,
                          bool end_inclusive)
{
    SetTableId(std::move(tbl_id));
    begin_key_.emplace<std::string_view>(begin);
    end_key_.emplace<std::string_view>(end);
    begin_inclusive_ = begin_inclusive;
    end_inclusive_ = end_inclusive;
}

void ScanRequest::SetArgs(TableIdent tbl_id,
                          std::string begin,
                          std::string end,
                          bool begin_inclusive,
                          bool end_inclusive)
{
    SetTableId(std::move(tbl_id));
    begin_key_.emplace<std::string>(std::move(begin));
    end_key_.emplace<std::string>(std::move(end));
    begin_inclusive_ = begin_inclusive;
    end_inclusive_ = end_inclusive;
}

void ScanRequest::SetArgs(TableIdent tbl_id,
                          const char *begin,
                          const char *end,
                          bool begin_inclusive,
                          bool end_inclusive)
{
    std::string_view begin_key = begin == nullptr ? std::string_view{} : begin;
    std::string_view end_key = end == nullptr ? std::string_view{} : end;
    SetArgs(
        std::move(tbl_id), begin_key, end_key, begin_inclusive, end_inclusive);
}

void ScanRequest::SetPagination(size_t entries, size_t size)
{
    page_entries_ = entries != 0 ? entries : SIZE_MAX;
    page_size_ = size != 0 ? size : SIZE_MAX;

    if (page_entries_ != SIZE_MAX)
    {
        entries_.reserve(page_entries_);
    }
}

void ScanRequest::SetPrefetchPageNum(size_t pages)
{
    prefetch_page_num_ = pages == 0 ? kDefaultScanPrefetchPageCount : pages;
    if (prefetch_page_num_ > max_read_pages_batch)
    {
        prefetch_page_num_ = max_read_pages_batch;
    }
}

std::string_view ScanRequest::BeginKey() const
{
    return begin_key_.index() == 0 ? std::get<std::string_view>(begin_key_)
                                   : std::get<std::string>(begin_key_);
}

std::string_view ScanRequest::EndKey() const
{
    return end_key_.index() == 0 ? std::get<std::string_view>(end_key_)
                                 : std::get<std::string>(end_key_);
}

tcb::span<KvEntry> ScanRequest::Entries()
{
    return tcb::span<KvEntry>(entries_.data(), num_entries_);
}

std::pair<size_t, size_t> ScanRequest::ResultSize() const
{
    size_t size = 0;
    for (size_t i = 0; i < num_entries_; i++)
    {
        const KvEntry &entry = entries_[i];
        size += entry.key_.size() + entry.value_.size();
        size += sizeof(entry.timestamp_) + sizeof(entry.expire_ts_);
    }
    return {num_entries_, size};
}

bool ScanRequest::HasRemaining() const
{
    return has_remaining_;
}

size_t ScanRequest::PrefetchPageNum() const
{
    return prefetch_page_num_;
}

void BatchWriteRequest::SetArgs(TableIdent tbl_id,
                                std::vector<WriteDataEntry> &&batch)
{
    SetTableId(std::move(tbl_id));
    batch_ = std::move(batch);
}

void BatchWriteRequest::AddWrite(std::string key,
                                 std::string value,
                                 uint64_t ts,
                                 WriteOp op)
{
    batch_.push_back({std::move(key), std::move(value), ts, op});
}

void BatchWriteRequest::Clear()
{
    batch_.clear();
    batch_.shrink_to_fit();
}

void TruncateRequest::SetArgs(TableIdent tbl_id, std::string_view position)
{
    SetTableId(std::move(tbl_id));
    position_storage_.clear();
    position_ = position;
}

void TruncateRequest::SetArgs(TableIdent tbl_id, std::string position)
{
    SetTableId(std::move(tbl_id));
    position_storage_ = std::move(position);
    position_ = position_storage_;
}

void DropRequest::SetArgs(TableIdent tbl_id)
{
    SetTableId(std::move(tbl_id));
}

void ArchiveRequest::SetSnapshotTimestamp(uint64_t ts)
{
    LOG_FIRST_N(WARNING, 1)
        << "ArchiveRequest::SetSnapshotTimestamp is deprecated. "
        << "Use SetTag(std::string) instead.";
    tag_ = std::to_string(ts);
}

void GlobalArchiveRequest::SetSnapshotTimestamp(uint64_t ts)
{
    LOG_FIRST_N(WARNING, 1)
        << "GlobalArchiveRequest::SetSnapshotTimestamp is deprecated. "
        << "Use SetTag(std::string) instead.";
    tag_ = std::to_string(ts);
}

void ReopenRequest::SetArgs(TableIdent tbl_id)
{
    SetTableId(std::move(tbl_id));
    tag_.clear();
    clean_ = false;
}

void DropTableRequest::SetArgs(std::string table_name)
{
    if (!table_name.empty())
    {
        SetTableId({table_name, std::numeric_limits<uint32_t>::max()});
    }
    else
    {
        SetTableId({});
    }
    table_name_ = std::move(table_name);
    drop_reqs_.clear();
    pending_.store(0, std::memory_order_relaxed);
    first_error_.store(static_cast<uint8_t>(KvError::NoError),
                       std::memory_order_relaxed);
}

const std::string &DropTableRequest::TableName() const
{
    return table_name_;
}

const TableIdent &KvRequest::TableId() const
{
    return tbl_id_;
}

bool KvRequest::IsDone() const
{
#ifdef ELOQ_MODULE_ENABLED
    std::lock_guard<bthread::Mutex> lk(mutex_);
    return done_;
#else
    return done_.load(std::memory_order_acquire);
#endif
}

void KvRequest::SetDone(KvError err)
{
    err_ = err;
#ifdef ELOQ_MODULE_ENABLED
    bool has_async_cb = false;
    {
        std::lock_guard<bthread::Mutex> lk(mutex_);
        done_ = true;
        has_async_cb = (callback_ != nullptr);
        if (!has_async_cb)
        {
            cv_.notify_one();
        }
    }
    if (has_async_cb)
    {
        auto callback = std::move(callback_);
        callback(this);
    }
#else
    // Publishing done_ lets a sync Wait()er return and free this request, so
    // read callback_ before the store, not after.
    if (callback_)
    {
        auto callback = std::move(callback_);
        done_.store(true, std::memory_order_release);
        callback(this);
    }
    else
    {
        done_.store(true, std::memory_order_release);
        done_.notify_one();
    }
#endif
}

}  // namespace eloqstore
