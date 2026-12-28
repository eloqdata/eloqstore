#pragma once

#include <zstd.h>

#include <cstdint>
#include <cstring>
#include <functional>
#include <string>
#include <vector>

#include "comparator.h"
#include "types.h"
#include "utils.h"
namespace eloqstore
{
class GlobalRegisteredMemory;

constexpr int KB = 1 << 10;
constexpr int MB = 1 << 20;
constexpr int GB = 1 << 30;
constexpr int64_t TB = 1LL << 40;

constexpr uint8_t max_overflow_pointers = 128;
constexpr uint16_t max_read_pages_batch = max_overflow_pointers;
constexpr uint16_t max_segments_batch = 8;

struct KvOptions
{
    int LoadFromIni(const char *path);
    bool operator==(const KvOptions &other) const;

    /**
     * @brief Number of shards (threads).
     */
    uint16_t num_threads = 1;

    const Comparator *comparator_ = Comparator::DefaultComparator();
    uint16_t data_page_restart_interval = 16;
    uint16_t index_page_restart_interval = 16;
    uint32_t init_page_count = 1 << 15;

    /**
     * @brief Skip checksum verification when reading pages.
     * This is useful for performance testing, but should not be used in
     * production.
     */
    bool skip_verify_checksum = false;
    /**
     * @brief Max size of cached index pages per shard (in bytes). When
     * enable_data_page_cache is on, cached data pages share the same budget.
     */
    uint64_t buffer_pool_size = 128 * MB;
    /**
     * @brief If true, data pages are cached in the same buffer pool as index
     * pages, evicted by the same LRU. If false (default), every data-page
     * access reads from storage.
     */
    bool enable_data_page_cache = false;
    /**
     * @brief Max size of cached RootMeta mappings (global, in bytes).
     */
    uint64_t root_meta_cache_size = 1 * GB;
    /**
     * @brief Limit manifest file size.
     */
    uint32_t manifest_limit = 8 * MB;
    /**
     * @brief Max number of open files.
     */
    uint32_t fd_limit = 10000;
    /**
     * @brief Size of io-uring submission queue per shard.
     */
    uint32_t io_queue_size = 4096;
    /**
     * @brief Write request-pool sizing (WriteReqPool / MergedWriteReqPool
     * elements per shard). Cannot be zero. Historically this also acted as
     * an in-flight page-write QoS cap (docs/design/io_qos.md M1); that
     * role is retired — device admission control is the rate budget
     * (disk_rate_limit_iops, M4) plus the optional class-blind window
     * (max_inflight_io) — and the count-based cap could not bind below
     * one merged write buffer anyway (256 pages at the 1MB default).
     */
    uint32_t max_inflight_write = 32768;
    /**
     * @brief DEPRECATED — no effect. Formerly the per-shard in-flight
     * page-read cap (docs/design/io_qos.md M1). Superseded by the device
     * rate budget (disk_rate_limit_iops, M4), which controls the correct
     * dimension on rate-metered disks, and by max_inflight_io for
     * instantaneous depth bounding. Parsed with a warning for
     * compatibility; scheduled for removal one release after deprecation.
     */
    uint32_t max_inflight_read = 0;
    /**
     * @brief DEPRECATED — no effect. Formerly the background share of
     * max_inflight_read (M2). Class policy lives in the rate budget's
     * rate_bg_ratio.
     * Parsed with a warning for compatibility; scheduled for removal one
     * release after deprecation.
     */
    uint32_t bg_read_ratio = 25;
    /**
     * @brief Per-disk (per store_path) device rate limit in operations per
     * second (docs/design/io_qos.md M4). 0 disables the ops bucket. Each
     * shard's budget is disk_rate_limit_iops * store_path.size() /
     * num_threads, or in proportion to the shards' partitions once
     * EloqStore::SetPartitions() has been called (multiple store
     * paths are assumed to be identical devices). Set to ~90-95% of the
     * disk's enforced ceiling (cloud disks are provisioned rate limits;
     * measure with deep-queue fio or read the provider's documented
     * figure) so that IO waits in the shard's admission queue — FIFO,
     * foreground-first — instead of in the hypervisor's limiter, which holds
     * overflow IOs in quantized multi-ms delays. The default is a reasonable
     * starting point for current cloud-local NVMe (the measured Azure v2 direct
     * disk ceiling); devices faster than ~290K IOPS are under-used until it is
     * raised or disabled, and slower disks should be measured and set
     * accordingly.
     */
    uint64_t disk_rate_limit_iops = 275'000;
    /**
     * @brief Per-disk (per store_path) device rate limit in MB/s
     * (docs/design/io_qos.md M4). 0 disables the bytes bucket. Divided
     * among the shards like disk_rate_limit_iops.
     */
    uint64_t disk_rate_limit_mbps = 0;
    /**
     * @brief Rate-bucket capacity, in milliseconds of refill (M4). Bounds
     * how much unspent credit can bank while a shard is idle and thus the
     * largest instantaneous burst admitted after a gap; equivalently, the
     * worst-case transient queueing an idle-to-busy edge adds. The window
     * only reshapes the latency distribution (the mean is fixed by
     * throughput): smaller = flatter (higher median, lower tail), larger =
     * burstier (lower median, fatter tail). Measured 2026-07-22 at deep
     * queue: 1/2/4 ms cost no throughput (within 0.5%); storm p99.9 was
     * 2463/2619/2808 us and p50 382/243/133 us. Default 2 ms balances the
     * two; use 1 ms when tails matter most.
     */
    uint32_t rate_limit_burst_ms = 2;
    /**
     * @brief Ops-cost quantum for writes against the ops bucket (M4): a
     * write of `len` bytes is charged ceil(len / rate_limit_io_unit)
     * operations (WriteRateOps), so a data-page write and a merged write
     * are metered on one consistent scale. Defaults to the physical write
     * quantum, one data page (4KB): a 4KB write costs 1 op, a 1MB merged
     * write costs 256. Minimum 4KB (= the default): ValidateOptions
     * rejects smaller values — the divisor must never be zero, and a
     * sub-page quantum would overcharge writes — and LoadFromIni keeps
     * the default on a malformed or out-of-uint32-range entry. The tested
     * Azure NVMe read-tail target was met at the 4KB default; coarsen
     * (recalibrating with the fio boundary method in docs/design/io_qos.md)
     * only if a device's write-accounting unit is measured larger.
     */
    uint32_t rate_limit_io_unit = 4 * KB;
    /**
     * @brief Background share of the device rate budget, percent (M4).
     * The rate budget is partitioned: all write-path IO refills at this
     * share, foreground reads at the remainder. The page reads of background
     * tasks (compaction, garbage collection, batch writes) get what
     * foreground reads leave of theirs, and at least a tenth of it, so the
     * share is a limit for writes alone. Clamped to [1, 99].
     */
    uint32_t rate_bg_ratio = 25;
    /**
     * @brief The most that is written to one disk (store_path), in MB
     * (2^20 bytes) per second; 0 for rate_bg_ratio percent of the other disk
     * limits.
     *
     * Some disks hold up all I/O for tens of milliseconds, reads too, once more
     * is written to them in a short time than they can take. Below that
     * amount they never do. What is over the limit waits in the store, where
     * reads do not wait for it (docs/design/io_qos.md).
     *
     * Each shard writes to a disk in proportion to the partitions it has there
     * (EloqStore::SetPartitions()).
     */
    uint64_t disk_write_limit_mbps = 0;
    /**
     * @brief Single class-blind cap on in-flight device commands per shard
     * (M4 companion). 0 = off. Smooths the rate bucket's burst release
     * toward the device: the rate budget governs allocation per second
     * (with class policy), this bounds the instantaneous outstanding
     * window. Deliberately does not distinguish reads/writes or
     * foreground/background — by admission time the rate budget has
     * already applied policy, and the device queue this replaces is
     * class-blind anyway. Charged 1 per page read, ceil(len / 256KB) per
     * merged write (the kernel's device-command split). Size a little
     * above the throttled rate's bandwidth-delay product per shard
     * (rate_per_shard x t_read, ~2x headroom).
     */
    uint32_t max_inflight_io = 0;
    /**
     * @brief DEPRECATED — no effect. Formerly the per-write-task in-flight
     * page cap (the task drained to zero via WaitWrite once it had this
     * many writes outstanding). Superseded by the shard-wide write budget
     * `max_inflight_write` (docs/design/io_qos.md, plan commit 4), which
     * bounds in-flight write pages across all tasks without the
     * drain-to-zero sawtooth. Parsed for compatibility and otherwise ignored;
     * scheduled for removal one release after deprecation.
     */
    uint32_t max_write_batch_pages = 32;
    /**
     * @brief Size of coroutine stack.
     * According to the latest test results, at least 16KB is required.
     */
    uint32_t coroutine_stack_size = 32 * KB;
    /**
     * @brief Limit number of retained archives.
     * Only take effect when data_append_mode is enabled.
     */
    uint32_t num_retained_archives = 100;
    /**
     * @brief Set the (minimum) archive time interval in seconds.
     * 0 means do not generate archives automatically.
     * Only take effect when data_append_mode is enabled and
     * num_retained_archives is not 0.
     */
    uint32_t archive_interval_secs = 0;
    /**
     * @brief The maximum number of running archive tasks at the same time.
     */
    uint16_t max_archive_tasks = 256;
    /**
     * @brief Maximum number of per-partition requests submitted at a time by
     * global operations such as global archive/reopen.
     */
    uint32_t max_global_request_batch = 1000;
    /**
     * @brief Move pages in data file that space amplification factor
     * bigger than this value.
     * Only take effect when data_append_mode is enabled.
     */
    uint8_t file_amplify_factor = 2;
    /**
     * @brief Move segments in a segment file when its space amplification
     * factor exceeds this value. A value of 0 disables segment file
     * compaction independently of data file compaction. Default is 2
     * (same as file_amplify_factor today, but the two knobs are
     * independent); segment rewrites are ~two orders of magnitude more
     * expensive per unit than page rewrites, so this can be raised to
     * prefer space over churn.
     * Only takes effect when data_append_mode is enabled.
     */
    uint8_t segment_file_amplify_factor = 2;
    /**
     * @brief Yield to low-priority queue after processing this many
     * segments during background segment compaction. Each segment is
     * 128KB-512KB, so the page-compaction yield cadence would hold the
     * coroutine far longer between yields; a smaller value protects
     * foreground read/write tail latency. Set to 0 to disable intra-file
     * yielding (outer loops still yield between files).
     */
    uint32_t segment_compact_yield_every = max_segments_batch;
    /**
     * @brief Limit total size of local files.
     * Only take effect when cloud store is enabled.
     */
    size_t local_space_limit = size_t(1) * TB;
    /**
     * @brief Reserved space ratio for new created/download files.
     * At most (local_space_limit / reserve_space_ratio) bytes is reserved.
     * Only take effect when cloud store is enabled.
     */
    uint16_t reserve_space_ratio = 100;
    /**
     * @brief Max number of files uploaded concurrently in a batch.
     */
    uint32_t max_cloud_concurrency = 20;
    /**
     * @brief Maximum number of concurrent write tasks per shard.
     * 0 means unlimited (legacy behavior). In cloud mode, 0 is rewritten to
     * max_cloud_concurrency during option validation.
     */
    uint32_t max_write_concurrency = 0;
    /**
     * @brief The most background tasks that one shard runs for one disk
     * (store_path) at a time: batch writes, compaction, garbage collection and
     * everything else that changes a partition, except reopening it. The
     * others wait in one line per disk, first come first served. 0 for no
     * limit: only tasks of the same partition wait for each other.
     *
     * With a limit on what is written to a disk, tasks that run at the same
     * time share it and all end late. One after another, each has it for
     * itself: a batch write ends early and frees its memory. 1 suits a disk
     * with a write limit. Without one, a single task may not keep the disk
     * busy.
     */
    uint32_t max_write_tasks_per_disk = 0;
    /**
     * @brief Maximum number of compaction rounds one shard runs at a time,
     * counting the rounds the store starts by itself (a partition's files
     * exceeded an amplification factor, or its value files are due for
     * data-page GC).
     *
     * A partition that needs a round while its shard is at the limit keeps
     * accepting writes and gets its round when another one ends, first come
     * first served. With one round at a time the shard's background I/O goes
     * to one partition, so that round is short and only that partition's
     * writes wait for it. 0 means unlimited: every partition that needs a
     * round starts at once, they share the device, and each holds back its
     * partition's writes for longer.
     *
     * Rounds requested with a CompactRequest are not counted.
     *
     * With max_write_tasks_per_disk, this is the number for each disk of the
     * shard.
     */
    uint32_t max_compact_concurrency = 1;
    /**
     * @brief The most value files that one compaction round collects, for the
     * rounds the store starts by itself; 0 for no limit. Only with key_log.
     *
     * A partition's writes wait for its round, so a round that collects all
     * the garbage of a partition can hold them up for minutes. With a limit
     * the partition goes to the end of the line of max_compact_concurrency
     * after each round, as long as its files are over file_amplify_factor.
     *
     * A round over that factor F frees at least (F - 1) / F of the files it
     * collects, because it begins with those that have the least live data.
     * That has to be more than the partition's writes add in between, or the
     * garbage grows. Without key_log every round writes all key pages it
     * changes, so many small rounds would write them many times.
     *
     * With max_write_tasks_per_disk a round ends earlier if other tasks wait
     * for the disk (Shard::CompactTurnIsOver()).
     */
    uint32_t max_compact_value_files = 16;
    /**
     * @brief Number of dedicated threads that process cloud HTTP requests.
     * Each thread runs curl's multi loop and handles a subset of shards.
     */
    uint16_t cloud_request_threads = 1;
    /**
     * @brief Maximum number of concurrent standby rsync/ssh child processes
     * managed by the single standby supervisor thread.
     */
    uint16_t standby_max_concurrency = 1;
    /**
     * @brief Max cached DirectIO buffers per shard.
     */
    uint32_t direct_io_buffer_pool_size = 16;
    /**
     * @brief Size of each write buffer used for append-mode aggregation.
     * Only take effect when data_append_mode is enabled.
     */
    uint64_t write_buffer_size = 1 * MB;
    /**
     * @brief Batch size for non-page direct IO (e.g. snapshot or upload IO).
     * Must be page-aligned and non-zero.
     */
    uint64_t non_page_io_batch_size = 1 * MB;
    /**
     * @brief Ratio of buffer_pool_size reserved for append-mode write buffers.
     * Only take effect when data_append_mode is enabled.
     */
    double write_buffer_ratio = 0.05;
    /**
     * @brief Reuse files already present in the local cache directory when the
     * store starts.
     */
    bool allow_reuse_local_caches = false;
    /**
     * @brief The chunk size of a big string in local storage.
     */
    uint32_t chunk_size = 256;
    /**
     * @brief The segment size in GlobalRegisteredMemory for storing very large
     * strings. Default 256 KB. Must be 4 KB aligned.
     */
    uint32_t segment_size = 256 * KB;
    /**
     * @brief Per-shard pointers to GlobalRegisteredMemory instances owned
     * externally (by the surrounding system that also hosts the networking
     * module and in-memory cache). When non-empty, must have exactly
     * num_threads entries; each instance is registered with that shard's
     * io_uring and used for zero-copy very-large-value I/O. Leave empty to
     * disable the feature on this EloqStore instance.
     *
     * Mutually exclusive with `pinned_memory_chunks` (KV Cache mode).
     */
    std::vector<GlobalRegisteredMemory *> global_registered_memories;
    /**
     * @brief Raw pinned memory chunks owned by KV Cache (PyTorch-registered).
     * When non-empty, EloqStore registers these chunks in every shard's
     * io_uring as fixed buffers for zero-copy reads/writes of very large
     * values. Unlike `global_registered_memories`, the chunks are shared
     * across all shards (KV Cache manages them centrally) and each shard's
     * ring registers them independently. Each chunk's base address and size
     * must be 4 KiB aligned. Leave empty to disable KV Cache mode.
     *
     * Mutually exclusive with `global_registered_memories`.
     */
    std::vector<std::pair<char *, size_t>> pinned_memory_chunks;
    /**
     * @brief Per-shard capacity for the internal GlobalRegisteredMemory
     * EloqStore allocates in KV Cache mode (pinned_memory_chunks non-empty)
     * to back GC and compaction reads/writes. Online reads/writes use the
     * caller's pinned chunks; background tasks (GC, compaction) cannot,
     * because EloqStore does not manage their lifetime, so an internal pool
     * is required. Default 32 MiB; must satisfy
     * `max_segments_batch * segment_size <= gc_global_mem_size_per_shard`.
     */
    size_t gc_global_mem_size_per_shard = 32ULL * MB;
    /**
     * @brief Number of segment-sized scratch slots EloqStore allocates per
     * shard to back the pinned-write tail fallback. Only meaningful when
     * `pinned_memory_chunks` is non-empty.
     *
     * Background: a pinned write of `size` bytes flushes K = ceil(size /
     * segment_size) full segments to disk. When `size` does not divide
     * `segment_size`, the kernel's fixed write of the final segment reads
     * `K*segment_size - size` bytes past the caller's logical value end.
     * If those trailing bytes still lie inside the caller's registered
     * chunk (the common case), no scratch is needed and the write is
     * zero-copy. If they fall outside the registered chunk (the caller's
     * pinned sub-range ends at a chunk boundary or has no slack), EloqStore
     * acquires one of these scratch slots, copies the meaningful tail into
     * it, zero-pads the rest, and writes from there instead.
     *
     * Each slot is `segment_size` bytes. Defaults to `max_segments_batch`
     * (sized to bound concurrent tail-fallback writes per shard). Set to 0
     * to disable the fallback -- the caller must then guarantee that
     * `[ptr, ptr + K*segment_size)` is fully inside one registered chunk
     * for every pinned write.
     */
    uint16_t pinned_tail_scratch_slots = max_segments_batch;
    /**
     * @brief Number of segments per segment file (1 <<
     * segments_per_file_shift). Default 7 means 128 segments per file (32MB
     * file at 256KB segment).
     */
    uint8_t segments_per_file_shift = 7;

    /* NOTE:
     * The following options will be persisted in storage, so after the first
     * setting, them cannot be changed anymore in the future.
     */

    /**
     * @brief EloqStore storage path list.
     * This can be multiple storage paths corresponding to multiple disks, and
     * partitions will be evenly distributed on each disk. In-memory storage
     * will be used if this is empty.
     */
    std::vector<std::string> store_path;
    /**
     * @brief Optional per-store-path weights used to compute the LUT.
     * Parsed from `store_path` suffix `:<w1,w2,...>`.
     * When specified the weights vector must match store_path in size and the
     * automatic disk-capacity based detection will be skipped.
     */
    std::vector<uint64_t> store_path_weights;
    /**
     * @brief Lookup table that maps partition ids to store_path indexes.
     * Built during initialization to honor disk-capacity based weights.
     * (automatically calculated)
     */
    std::vector<uint32_t> store_path_lut;
    /**
     * @brief Storage path on cloud service.
     * Store all data locally if this is empty.
     * Example: mybucket/eloqstore
     * EloqStore normalizes this path by removing trailing '/' characters.
     */
    std::string cloud_store_path;
    /**
     * @brief Selects the cloud backend implementation (e.g. aws, gcs).
     */
    std::string cloud_provider = "aws";
    /**
     * @brief Optional override for the cloud endpoint URL.
     */
    std::string cloud_endpoint;
    /**
     * @brief Cloud region/zone identifier.
     */
    std::string cloud_region = "us-east-1";
    /**
     * @brief Access key for cloud storage (e.g. AWS access key ID).
     */
    std::string cloud_access_key = "minioadmin";
    /**
     * @brief Secret key for cloud storage.
     */
    std::string cloud_secret_key = "minioadmin";
    /**
     * @brief Automatically retrieve credentials from the environment or
     * instance metadata rather than using cloud_access_key/cloud_secret_key.
     */
    bool cloud_auto_credentials = false;
    /**
     * @brief Enable standby replication mode in local storage. Cloud mode
     * support standby feature automatically.
     */
    bool enable_local_standby = false;
    /**
     * @brief Standby source for local standby replication.
     * When populated the store runs in standby mode and rsyncs files from the
     * specified source instead of using cloud storage.
     * Examples:
     * - local
     * - username@host_addr
     */
    std::string standby_master_addr;
    /**
     * @brief Remote store path list for the master when running in standby
     * replica mode. These must be absolute paths and correspond to the master
     * store paths selected by standby_master_store_path_lut.
     */
    std::vector<std::string> standby_master_store_paths;
    /**
     * @brief store_path_weights of master in standby mode.
     * Parsed from `standby_master_store_paths` suffix `:<w1,w2,...>`.
     */
    std::vector<uint64_t> standby_master_store_path_weights;
    /**
     * @brief store_path_lut of master in standby mode. (automatically
     * calculated)
     */
    std::vector<uint32_t> standby_master_store_path_lut;
    /**
     * @brief Whether to verify TLS certificates when talking to the cloud
     * endpoint.
     */
    bool cloud_verify_ssl = false;

    /**
     * @brief Size of B+Tree index/data node (page).
     * Ensure that it is aligned to the system's page size.
     */
    uint16_t data_page_size = 4 * KB;

    size_t FilePageOffsetMask() const
    {
        return (1 << pages_per_file_shift) - 1;
    }

    size_t DataFileSize() const
    {
        return static_cast<size_t>(data_page_size) << pages_per_file_shift;
    }

    /**
     * @brief Size of a value file of a partition in the separated layout.
     * @return The size in bytes.
     */
    /**
     * @brief Cloud buffers that the upload states of write tasks never take
     * (separated layout in cloud mode).
     *
     * An upload state keeps its buffer for most of a write task. Downloads
     * and uploads in flight keep theirs for one request. The reserve is what
     * is left for the latter, so a write task that holds its upload buffers
     * and needs a download always gets one.
     * @return The reserve: a quarter of direct_io_buffer_pool_size, at least
     * one and at most four; 0 when the pool has no limit or the separated
     * layout is off.
     */
    size_t CloudBufferReserve() const
    {
        if (!kv_separation || direct_io_buffer_pool_size == 0)
        {
            return 0;
        }
        return std::clamp<size_t>(direct_io_buffer_pool_size / 4, 1, 4);
    }

    size_t ValueFileSize() const
    {
        return static_cast<size_t>(data_page_size)
               << value_pages_per_file_shift;
    }

    /**
     * @brief log2 of the pages in a file of the mapped stream (a data file)
     * or of the data stream (a value file).
     * @param value_file true for a value file, false for a data file.
     * @return The shift that splits a position of that stream into file id
     * and page in file.
     */
    uint8_t PagesPerFileShift(bool value_file) const
    {
        return value_file ? value_pages_per_file_shift : pages_per_file_shift;
    }

    size_t SegmentFileSize() const
    {
        return static_cast<size_t>(segment_size) << segments_per_file_shift;
    }

    /**
     * @brief Amount of pages per data file (1 << pages_per_file_shift).
     * It is recommended to set a smaller file size like 4MB in append write
     * mode, and ideally, each batch write operation should exactly fill a new
     * file, as this will make uploading to S3 the most efficient.
     * For non-append mode, it is advisable to set a larger file size like
     * 1GB to avoid the need for fdatasync to be executed for each small file
     * with minor modifications, ideally every partition consists of exactly one
     * data file.
     */
    uint8_t pages_per_file_shift = 18;

    /**
     * @brief Amount of pages per value file
     * (1 << value_pages_per_file_shift) of a partition in the separated
     * layout (kv_separation). Value files do not share the size of data
     * files.
     *
     * A value file is the unit of data-page GC: space comes back one whole
     * file at a time, and the partition's writes wait while a file is
     * collected. In cloud mode it is also the unit of upload. Both want small
     * files, so the default is 8 MiB with 4 KiB pages. Smaller files mean
     * more files per partition, each with a descriptor and an entry in the
     * manifest's live table.
     *
     * @note Permanent, like pages_per_file_shift: the position stored for
     * every value encodes it, so it cannot change once a separated partition
     * exists. Set it from a size with the value_file_size key of the
     * [permanent] section.
     */
    uint8_t value_pages_per_file_shift = 11;

    /**
     * @brief Amount of pointers stored in overflow page.
     * The maximum can be set to 128 (max_overflow_pointers).
     */
    uint8_t overflow_pointers = 16;
    /**
     * @brief Write data file pages in append only mode.
     */
    bool data_append_mode = false;
    /**
     * @brief Store keys and values separately (the separated layout).
     *
     * A partition created while this is on keeps, in the leaves of its tree,
     * a pointer for each value, and stores the entries themselves in value
     * files, in the order they are written. A batch write then decides
     * everything from the leaves and reads no data page to modify it.
     *
     * The layout is fixed when a partition is created and is recorded in its
     * manifest; turning the option on or off later affects only partitions
     * created afterwards. Requires data_append_mode. Works for local and
     * cloud stores and for those that push their checkpoints to a backup
     * (CheckpointPusher); refused with standby_master_addr. With cloud
     * storage direct_io_buffer_pool_size must be at least 3 (or 0).
     * See docs/design/kv_separation.md.
     */
    bool kv_separation = false;
    /**
     * @brief Log the changes to the key pages of partitions in the separated
     * layout, instead of writing the changed key pages at every commit.
     *
     * A commit then writes the values, the changed key entries and a small
     * manifest record. The key pages stay in the page cache and are written
     * when the log has reached its limit (key_log_limit) or takes too much of
     * the cache. Opening a partition applies its log, which makes the first
     * access after a restart slower.
     *
     * Can be turned on and off for existing partitions. Requires
     * kv_separation. Saves little if the page cache is not several times as
     * large as the key pages. See docs/design/key_log.md.
     */
    bool key_log = false;
    /**
     * @brief Size of a partition's key log, in bytes, above which its key
     * pages are written. 0 stands for the size of the partition's key and
     * index pages, at least 1 MB. The limit in force for a partition is
     * between half of this and all of it, so that the partitions do not all
     * write their pages at the same time.
     */
    uint64_t key_log_limit = 0;
    /**
     * @brief Compression is enabled.
     */
    bool enable_compression = false;
    /**
     * @brief The compression level to use when compression is enabled.
     * Use ZSTD_CLEVEL_DEFAULT by default.
     */
    int zstd_compression_level = ZSTD_CLEVEL_DEFAULT;
    /**
     * @brief Download recent files from cloud into local cache during startup.
     * The partition filter returning true means that this table partition
     * needs to be prewarmed.
     */
    bool prewarm_cloud_cache = false;
    /**
     * @brief Number of prewarm tasks per shard when cloud cache prewarm is
     * enabled.
     */
    uint16_t prewarm_task_count = 3;
    /**
     * @brief Maximum automatic reopen-retry attempts when a request fails with
     * missing underlying resources in cloud/standby mode.
     */
    uint8_t auto_reopen_retry_times = 10;
    uint8_t auto_oom_retry_times = 5;
    /**
     * @brief How long a read that asks for a reopen first
     * (KvRequest::SetReopen) waits before the store reopens the partition, in
     * microseconds. Such a read needs newer data than the store has, and the
     * partition's owner may still have to write it. If something else reopens
     * the partition earlier, the wait ends then. A read that misses a file
     * does not wait.
     */
    uint64_t auto_reopen_pending_time_us = 10'000'000;

    /**
     * @brief Tells which partitions belong to a data store shard this store
     * hosts.
     *
     * The operations that sweep the storage (prewarm, global archive, reopen
     * and create-branch) list every partition and keep those for which the
     * filter returns true for the shard they run for. DetachShard drops the
     * state of the partitions the filter gives the detaching shard, so it
     * must still give them when the detach runs, and hosting more than one
     * shard requires the filter: AttachShard refuses a second shard without
     * it. The filter is called from the store's threads with the
     * shard id a request was sent with (KvRequest::SetDsShard). If not set,
     * every partition is taken to belong to every shard.
     */
    std::function<bool(DsShardId, const TableIdent &)> partition_filter;
};

}  // namespace eloqstore
