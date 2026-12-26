#include "file_gc.h"

#include <jsoncpp/json/json.h>

#include <algorithm>
#include <boost/algorithm/string/predicate.hpp>
#include <filesystem>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/strings/string_view.h"
#include "async_io_manager.h"
#include "common.h"
#include "eloq_store.h"
#include "error.h"
#include "kv_options.h"
#include "replayer.h"
#include "storage/mem_cached_page.h"
#include "storage/object_store.h"
#include "storage/shard.h"
#include "tasks/task.h"
#include "utils.h"
namespace eloqstore
{
bool GetRetainedFiles(absl::flat_hash_set<RetainedFileKey> &result,
                      const MappingSnapshot::MappingTbl &tbl,
                      const BranchFileMapping &file_ranges,
                      uint8_t per_file_shift,
                      bool is_segment)
{
    auto encode = [is_segment](FileId id) -> TypedFileId
    { return is_segment ? SegmentFileKey(id) : DataFileKey(id); };
    const char *kind = is_segment ? "segment" : "data";

    bool complete = true;
    const size_t tbl_size = tbl.size();
    for (PageId page_id = 0; page_id < tbl_size; ++page_id)
    {
        uint64_t val = tbl.Get(page_id);
        if (MappingSnapshot::IsFilePageId(val))
        {
            FilePageId fp_id = MappingSnapshot::DecodeId(val);
            FileId file_id = fp_id >> per_file_shift;

            std::string branch_name;
            uint64_t term = 0;
            if (GetBranchNameAndTerm(
                    file_ranges, encode(file_id), branch_name, term))
            {
                result.emplace(
                    RetainedFileKey{file_id, std::move(branch_name), term});
            }
            else
            {
                complete = false;
                DLOG(WARNING) << "GetRetainedFiles: " << kind << " file_id "
                              << file_id << " not found in any branch range";
            }
        }
        else if (MappingSnapshot::IsSwizzlingPointer(val))
        {
            // Swizzling pointers only appear in data mapping tables.
            MemCachedPage *idx_page = reinterpret_cast<MemCachedPage *>(val);
            FilePageId fp_id = idx_page->GetFilePageId();
            if (fp_id == MaxFilePageId)
            {
                // Not written to any file (docs/design/key_log.md).
                continue;
            }
            FileId file_id = fp_id >> per_file_shift;

            std::string branch_name;
            uint64_t term = 0;
            if (GetBranchNameAndTerm(
                    file_ranges, encode(file_id), branch_name, term))
            {
                result.emplace(
                    RetainedFileKey{file_id, std::move(branch_name), term});
            }
            else
            {
                complete = false;
                DLOG(WARNING)
                    << "GetRetainedFiles: " << kind << " file_id " << file_id
                    << " not found in any branch range (swizzling pointer)";
            }
        }
        if ((page_id & 0xFF) == 0)
        {
            ThdTask()->YieldToLowPQ();
        }
    }
    return complete;
}

namespace FileGarbageCollector
{

namespace
{
// Amortized cooperative-yield poll rate for the cheap per-file scan loops
// (ClassifyFiles / DeleteUnreferenced*): their body is a single filename parse,
// so calling MaybeYield() -- which reads the clock -- every iteration would be
// a large fraction of the loop. Poll the budget once per this many iterations
// instead; the time-based yield still bounds the stall (a few hundred parses is
// tens of us, vs the tens-of-ms segments this targets). Loops doing a syscall /
// IO per iteration (ListLocalFiles, manifest replay) keep calling MaybeYield()
// every iteration -- there the clock read is already negligible.
constexpr uint64_t kYieldPollStride = 256;

// Seed the active branch's in-flight write guard from the in-memory RootMeta
// (no disk read). For a live partition the boundary is the data/segment
// allocator's current MaxFilePageId() in file-id space; a stub RootMeta (no
// mapper) seeds no guard at all (see the body). The on-disk manifest pass that
// runs after this composes via std::max, so a non-active branch whose disk
// manifest reaches further still wins. retained_files is left entirely to the
// disk-manifest pass; the in-flight guard alone covers everything past the
// boundary.
void SeedActiveBranchGuardFromInMemory(const TableIdent &tbl_id,
                                       std::string_view active_branch,
                                       uint64_t process_term,
                                       uint8_t pages_per_file_shift,
                                       uint8_t segments_per_file_shift,
                                       BranchGuardMap &branch_guards)
{
    assert(shard != nullptr);
    RootMetaMgr *root_meta_mgr = shard->IndexManager()->RootMetaManager();
    RootMetaMgr::Entry *entry = root_meta_mgr->Find(tbl_id);
    if (entry == nullptr)
        return;
    BranchGuard guard{process_term, 0, 0, 0};
    // No yields between Find() and the field reads below, so the
    // entry cannot be evicted out from under us; no Handle pin needed.
    const RootMeta &meta = entry->meta_;
    // A stub RootMeta (no data mapper) is a placeholder with no live mapping
    // and no in-flight writes -- e.g. a partition mid-reopen/drop on a standby.
    // Seed NO guard for it: its allocators are zero-valued, so a guard would be
    // least_unflushed=0 and mark every local file "in-flight", protecting
    // orphaned files from reclamation forever. With no active-branch guard,
    // DeleteUnreferenced* treats the branch as having a dropped manifest and
    // reclaims the unretained files (see the missing-guard handling there). A
    // valid on-disk manifest, if any, still seeds the guard via
    // ProcessOneManifest.
    if (meta.mapper_ == nullptr)
    {
        return;
    }
    // Derive the in-flight boundary from the live allocators rather than the
    // RootMeta::first_unflushed_*_fp_id_ snapshot fields. Those fields are only
    // refreshed by a flush whose CoW meta carries the matching mapper, so a
    // data-only flush leaves first_unflushed_seg_fp_id_ stale (0) even while
    // segment files exist -- which makes the seeded guard 0 and keeps every
    // segment file "in-flight", so GC never reclaims dead segments. The live
    // mapper's allocator MaxFilePageId() is the current high-water and matches
    // the disk manifest's max_*_file_id_ that ProcessOneManifest would fold in.
    guard.least_unflushed_file_id_ =
        meta.mapper_->FilePgAllocator()->MaxFilePageId() >>
        pages_per_file_shift;
    guard.least_unflushed_seg_file_id_ =
        meta.segment_mapper_
            ? (meta.segment_mapper_->FilePgAllocator()->MaxFilePageId() >>
               segments_per_file_shift)
            : 0;
    // Separated layout: the value file the data stream's head is in is the
    // active tail; it and anything after it is in flight.
    guard.least_unflushed_value_file_id_ =
        meta.data_stream_ ? meta.data_stream_->HeadFileId() : 0;
    guard.next_key_log_part_ = meta.key_log_.log_.NextNumber();

    branch_guards.emplace(std::string(active_branch), guard);
}

bool ParseCloudCleanupFilename(std::string_view filename,
                               TypedFileId &typed_id,
                               uint64_t &term)
{
    auto [type, suffix] = ParseFileName(filename);
    FileId file_id = 0;
    if (type == FileNameData)
    {
        std::string_view branch_name;
        if (!ParseDataFileSuffix(suffix, file_id, branch_name, term))
        {
            return false;
        }
        typed_id = DataFileKey(file_id);
        return true;
    }
    if (type == FileNameValue)
    {
        std::string_view branch_name;
        if (!ParseValueFileSuffix(suffix, file_id, branch_name, term))
        {
            return false;
        }
        typed_id = ValueFileKey(file_id);
        return true;
    }
    if (type == FileNameManifest)
    {
        std::string_view branch_name;
        std::optional<std::string> tag;
        if (!ParseManifestFileSuffix(suffix, branch_name, term, tag) ||
            tag.has_value())
        {
            return false;
        }
        typed_id = IouringMgr::LruFD::kManifest;
        return true;
    }
    return false;
}

void CollectLocalCleanupTargets(
    const TableIdent &tbl_id,
    const std::vector<std::string> &deleted_filenames,
    CloudStoreMgr *cloud_mgr,
    std::vector<std::string> &targets)
{
    targets.clear();
    targets.reserve(deleted_filenames.size());
    for (const std::string &filename : deleted_filenames)
    {
        TypedFileId typed_id;
        uint64_t term = 0;
        if (!ParseCloudCleanupFilename(filename, typed_id, term))
        {
            continue;
        }

        IouringMgr::LruFD::Ref fd_ref =
            cloud_mgr->GetOpenedFD(tbl_id, typed_id);
        if (fd_ref != nullptr && fd_ref.Get()->term_ == term)
        {
            if (fd_ref.Get()->ref_count_ > 1)
            {
                targets.push_back(filename);
                continue;
            }

            KvError close_err = cloud_mgr->CloseFile(std::move(fd_ref));
            if (close_err != KvError::NoError)
            {
                LOG(WARNING)
                    << "Failed to close idle file before local GC "
                    << "cleanup, table=" << tbl_id << " file=" << filename
                    << " err=" << ErrorString(close_err);
                continue;
            }
        }

        targets.push_back(filename);
    }
}
}  // namespace

KvError ExecuteLocalGC(const TableIdent &tbl_id,
                       RetainedFiles &retained_files,
                       RetainedFiles &retained_segment_files,
                       RetainedFiles &retained_value_files,
                       RetainedFiles &retained_key_log_parts,
                       IouringMgr *io_mgr)
{
    DLOG(INFO) << "ExecuteLocalGC: starting for table " << tbl_id.tbl_name_
               << ", partition " << tbl_id.partition_id_
               << ", retained_files count=" << retained_files.size()
               << ", retained_segment_files count="
               << retained_segment_files.size();

    // 1. list all files in local directory.
    std::vector<std::string> local_files;
    KvError err = ListLocalFiles(tbl_id, local_files, io_mgr);
    if (err != KvError::NoError)
    {
        LOG(ERROR) << "ExecuteLocalGC: ListLocalFiles failed, error="
                   << static_cast<int>(err);
        return err;
    }

    // 2. classify files.
    std::vector<std::string> archive_files;
    std::vector<std::string> archive_tags;
    std::vector<std::string> archive_branch_names;
    std::vector<std::string> data_files;
    std::vector<uint64_t> manifest_terms;
    std::vector<std::string> manifest_branch_names;
    std::vector<std::string> segment_files;
    std::vector<std::string> value_files;
    std::vector<std::string> key_log_files;
    ClassifyFiles(local_files,
                  archive_files,
                  archive_tags,
                  archive_branch_names,
                  data_files,
                  manifest_terms,
                  manifest_branch_names,
                  &segment_files,
                  &value_files,
                  &key_log_files);

    // No need to check term expired for local mode.

    // 2a. augment retained_files / retained_segment_files from all branch
    // manifests (regular + archive) on disk and build branch_guards. For
    // the local active branch the in-memory RootMeta tracks the boundary
    // of the flushed region (RootMeta::first_unflushed_*_fp_id_) more
    // currently than any disk manifest does, so we seed the active branch
    // guard from there. The disk-manifest pass then composes via std::max
    // so non-active branches that only live on disk are covered.
    BranchGuardMap branch_guards;
    SeedActiveBranchGuardFromInMemory(tbl_id,
                                      io_mgr->GetActiveBranch(),
                                      io_mgr->ProcessTerm(),
                                      io_mgr->options_->pages_per_file_shift,
                                      io_mgr->options_->segments_per_file_shift,
                                      branch_guards);
    err = AugmentRetainedFilesFromBranchManifests(
        tbl_id,
        manifest_branch_names,
        manifest_terms,
        archive_files,
        archive_branch_names,
        retained_files,
        retained_segment_files,
        retained_value_files,
        retained_key_log_parts,
        branch_guards,
        io_mgr->options_->pages_per_file_shift,
        io_mgr->options_->segments_per_file_shift,
        io_mgr);
    if (err != KvError::NoError)
    {
        LOG(ERROR) << "ExecuteLocalGC: AugmentRetainedFilesFromBranchManifests "
                      "failed, error="
                   << static_cast<int>(err) << "; aborting GC cycle";
        return err;
    }

    // 3. delete unreferenced data files.
    err = DeleteUnreferencedLocalFiles(
        tbl_id, data_files, retained_files, branch_guards, io_mgr);
    if (err != KvError::NoError)
    {
        LOG(ERROR)
            << "ExecuteLocalGC: DeleteUnreferencedLocalFiles failed, error="
            << static_cast<int>(err);
        return err;
    }

    // 4. delete unreferenced segment files. retained_segment_files was
    // augmented in step 2a from both regular and archive manifests, so any
    // archive-referenced segment is already protected by inclusion in that
    // set. branch_guards drives the per-branch in-flight write guard.
    err = DeleteUnreferencedLocalSegmentFiles(
        tbl_id, segment_files, retained_segment_files, branch_guards, io_mgr);
    if (err != KvError::NoError)
    {
        LOG(ERROR) << "ExecuteLocalGC: DeleteUnreferencedLocalSegmentFiles "
                      "failed, error="
                   << static_cast<int>(err);
        return err;
    }

    // 4a. delete unreferenced value files (separated layout): the files no
    // live table lists any more. They are closed first, like the others.
    err = DeleteUnreferencedLocalValueFiles(
        tbl_id, value_files, retained_value_files, branch_guards, io_mgr);
    if (err != KvError::NoError)
    {
        LOG(ERROR) << "ExecuteLocalGC: DeleteUnreferencedLocalValueFiles "
                      "failed, error="
                   << static_cast<int>(err);
        return err;
    }

    // 4b. delete the parts of key logs that no root and no manifest lists.
    // They are never held open.
    std::vector<std::string> dead_parts =
        SelectDeadKeyLogParts(key_log_files,
                              retained_key_log_parts,
                              branch_guards,
                              io_mgr->GetActiveBranch());
    const fs::path dir_path = tbl_id.StorePath(
        io_mgr->options_->store_path, io_mgr->options_->store_path_lut);
    for (std::string &file_name : dead_parts)
    {
        file_name = (dir_path / file_name).string();
    }
    err = io_mgr->DeleteFiles(dead_parts);
    if (err != KvError::NoError)
    {
        LOG(ERROR) << "ExecuteLocalGC: failed to delete key log parts, error="
                   << static_cast<int>(err);
        return err;
    }

    // 5. If the partition is now empty except for the current manifest, clean
    // the manifest as well so the local directory can be removed without
    // waiting for later root-meta eviction.
    local_files.clear();
    err = ListLocalFiles(tbl_id, local_files, io_mgr);
    if (err != KvError::NoError)
    {
        LOG(ERROR) << "ExecuteLocalGC: post-delete ListLocalFiles failed, "
                   << "error=" << static_cast<int>(err);
        return err;
    }

    archive_files.clear();
    archive_tags.clear();
    archive_branch_names.clear();
    data_files.clear();
    manifest_terms.clear();
    manifest_branch_names.clear();
    segment_files.clear();
    value_files.clear();
    key_log_files.clear();
    ClassifyFiles(local_files,
                  archive_files,
                  archive_tags,
                  archive_branch_names,
                  data_files,
                  manifest_terms,
                  manifest_branch_names,
                  &segment_files,
                  &value_files,
                  &key_log_files);

    if (data_files.empty() && archive_files.empty() && value_files.empty() &&
        key_log_files.empty())
    {
        err = io_mgr->TryCleanupLocalPartitionDir(tbl_id);
        if (err != KvError::NoError)
        {
            LOG(WARNING) << "ExecuteLocalGC: TryCleanupLocalPartitionDir "
                         << "failed, error=" << static_cast<int>(err);
        }
    }

    return KvError::NoError;
}

KvError ListLocalFiles(const TableIdent &tbl_id,
                       std::vector<std::string> &local_files,
                       IouringMgr *io_mgr)
{
    namespace fs = std::filesystem;

    fs::path dir_path = tbl_id.StorePath(io_mgr->options_->store_path,
                                         io_mgr->options_->store_path_lut);

    // The partition directory may be removed concurrently (e.g. partition
    // cleanup after a drop). Treat that as "nothing to list" rather than
    // letting the throwing iterator abort the process.
    std::error_code ec;
    fs::directory_iterator it{dir_path, ec};
    if (ec)
    {
        return ec == std::errc::no_such_file_or_directory
                   ? KvError::NoError
                   : ToKvError(-ec.value());
    }
    for (; it != fs::directory_iterator{}; it.increment(ec))
    {
        // Synchronous readdir+stat per entry; a partition dir with many data
        // files can otherwise hold the worker thread for tens of ms in one
        // uninterrupted segment. Yield once the budget is exceeded.
        MaybeYield();
        const std::string name = it->path().filename();
        if (boost::algorithm::ends_with(name, TmpSuffix))
        {
            // Skip temporary files.
            continue;
        }
        local_files.emplace_back(name);
    }
    // An error ends the loop.
    return ec ? ToKvError(-ec.value()) : KvError::NoError;
}

// Helper functions for cloud GC optimization
KvError ListCloudFiles(const TableIdent &tbl_id,
                       std::vector<std::string> &cloud_files,
                       CloudStoreMgr *cloud_mgr)
{
    std::string table_path = tbl_id.ToString();
    table_path.push_back('/');
    KvTask *current_task = ThdTask();

    ObjectStore &object_store = cloud_mgr->GetObjectStore();
    cloud_files.clear();

    std::string continuation_token;
    do
    {
        // List files in batches (S3 ListObjectsV2 caps responses at 1000)
        ObjectStore::ListTask list_task(table_path);
        list_task.SetContinuationToken(continuation_token);
        list_task.SetKvTask(current_task);

        cloud_mgr->AcquireCloudSlot(current_task);
        cloud_mgr->GetObjectStore().SubmitTask(&list_task, shard);
        current_task->WaitIo();

        if (list_task.error_ != KvError::NoError)
        {
            LOG(ERROR) << "Failed to list cloud files for table " << table_path
                       << ", error: " << static_cast<int>(list_task.error_);
            return list_task.error_;
        }

        std::vector<std::string> batch_files;
        std::string next_token;
        if (!object_store.ParseListObjectsResponse(
                list_task.response_data_.view(),
                list_task.json_data_,
                &batch_files,
                nullptr,
                &next_token))
        {
            LOG(ERROR) << "Failed to parse cloud list response";
            return KvError::Corrupted;
        }

        cloud_files.insert(cloud_files.end(),
                           std::make_move_iterator(batch_files.begin()),
                           std::make_move_iterator(batch_files.end()));

        continuation_token = std::move(next_token);
    } while (!continuation_token.empty());

    return KvError::NoError;
}

void ClassifyFiles(const std::vector<std::string> &files,
                   std::vector<std::string> &archive_files,
                   std::vector<std::string> &archive_tags,
                   std::vector<std::string> &archive_branch_names,
                   std::vector<std::string> &data_files,
                   std::vector<uint64_t> &manifest_terms,
                   std::vector<std::string> &manifest_branch_names,
                   std::vector<std::string> *segment_files,
                   std::vector<std::string> *value_files,
                   std::vector<std::string> *key_log_files)
{
    archive_files.clear();
    archive_tags.clear();
    archive_branch_names.clear();
    data_files.clear();
    manifest_terms.clear();
    manifest_branch_names.clear();
    data_files.reserve(files.size());
    if (segment_files != nullptr)
    {
        segment_files->clear();
    }
    if (value_files != nullptr)
    {
        value_files->clear();
    }
    if (key_log_files != nullptr)
    {
        key_log_files->clear();
    }

    uint64_t poll_i = 0;
    for (const std::string &file_name : files)
    {
        // Per-file CPU parse; with many accumulated files this loop can hold
        // the worker thread for tens of ms. Poll the yield budget amortized
        // (kYieldPollStride) so the clock read is not paid on every file.
        if (poll_i++ % kYieldPollStride == 0)
        {
            MaybeYield();
        }
        // Ignore temporary files.
        if (boost::algorithm::ends_with(file_name, TmpSuffix))
        {
            continue;
        }

        // Cloud list responses already strip the prefix, so file_name contains
        // just the basename we need to classify.
        auto ret = ParseFileName(file_name);

        if (ret.first == FileNameManifest)
        {
            // Only support term-aware archive format:
            // manifest_<term>_<tag> Legacy format manifest_<ts> is no longer
            // supported.
            std::string_view branch_name;
            uint64_t term = 0;
            std::optional<std::string> tag;
            if (!ParseManifestFileSuffix(ret.second, branch_name, term, tag))
            {
                continue;
            }
            // Only recognize term-aware archives (both term and tag must
            // be present).
            if (tag.has_value())
            {
                archive_files.push_back(file_name);
                archive_tags.push_back(std::move(*tag));
                archive_branch_names.emplace_back(branch_name);
            }
            else
            {
                manifest_terms.push_back(term);
                manifest_branch_names.emplace_back(branch_name);
            }
        }
        else if (ret.first == FileNameData)
        {
            // data file: data_<file_id>
            data_files.push_back(file_name);
        }
        else if (ret.first == FileNameSegment && segment_files != nullptr)
        {
            segment_files->push_back(file_name);
        }
        else if (ret.first == FileNameValue && value_files != nullptr)
        {
            // value file: value_<file_id>_<branch>_<term>
            value_files->push_back(file_name);
        }
        else if (ret.first == FileNameKeyLog && key_log_files != nullptr)
        {
            // key log part: keylog_<number>_<branch>_<term>
            key_log_files->push_back(file_name);
        }
        // Ignore other types of files.
    }
}

std::vector<std::string> SelectDeadKeyLogParts(
    const std::vector<std::string> &key_log_files,
    const RetainedFiles &retained_key_log_parts,
    const BranchGuardMap &branch_guards,
    std::string_view active_branch)
{
    std::vector<std::string> dead;
    for (const std::string &file_name : key_log_files)
    {
        uint64_t number = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseKeyLogFileSuffix(
                ParseFileName(file_name).second, number, branch_name, term) ||
            retained_key_log_parts.contains(
                RetainedFileKey{number, std::string(branch_name), term}))
        {
            continue;
        }
        auto it = branch_guards.find(
            absl::string_view(branch_name.data(), branch_name.size()));
        const bool garbage = it != branch_guards.end()
                                 ? number < it->second.next_key_log_part_
                                 : branch_name == active_branch;
        if (garbage)
        {
            dead.push_back(file_name);
        }
    }
    return dead;
}

KvError ReadCloudFile(const TableIdent &tbl_id,
                      const std::string &cloud_file,
                      DirectIoBuffer &content,
                      CloudStoreMgr *cloud_mgr)
{
    KvTask *current_task = ThdTask();

    // Download the file from cloud.
    ObjectStore::DownloadTask download_task(&tbl_id, cloud_file);

    // Set KvTask pointer and initialize inflight_io_
    download_task.SetKvTask(current_task);

    cloud_mgr->AcquireCloudSlot(current_task);
    cloud_mgr->GetObjectStore().SubmitTask(&download_task, shard);
    current_task->WaitIo();

    if (download_task.error_ != KvError::NoError)
    {
        LOG(ERROR) << "Failed to download cloud file: " << cloud_file
                   << ", error: " << static_cast<int>(download_task.error_);
        return download_task.error_;
    }
    content = std::move(download_task.response_data_);

    DLOG(INFO) << "Successfully downloaded and read cloud file: " << cloud_file;
    return KvError::NoError;
}

// Helper: process one manifest file (regular or archive) — replay it,
// add all referenced file IDs to retained_files / retained_segment_files,
// and fold every BranchFileRange into branch_guards.
static KvError ProcessOneManifest(
    const std::string &filename,
    uint64_t term,
    DirectIoBuffer &buf,
    absl::flat_hash_set<RetainedFileKey> &retained_files,
    absl::flat_hash_set<RetainedFileKey> &retained_segment_files,
    absl::flat_hash_set<RetainedFileKey> &retained_value_files,
    absl::flat_hash_set<RetainedFileKey> &retained_key_log_parts,
    BranchGuardMap &branch_guards,
    uint8_t pages_per_file_shift,
    uint8_t segments_per_file_shift)
{
    MemStoreMgr::Manifest manifest(buf.view());
    Replayer replayer(Options());
    replayer.branch_metadata_.term = term;

    KvError replay_err = replayer.Replay(&manifest);
    if (replay_err != KvError::NoError)
    {
        LOG(WARNING) << "ProcessOneManifest: failed to replay manifest "
                     << filename << " term " << term
                     << ", error=" << static_cast<int>(replay_err);
        return replay_err;
    }

    GetRetainedFiles(retained_files,
                     replayer.mapping_tbl_,
                     replayer.branch_metadata_.file_ranges,
                     pages_per_file_shift,
                     /*is_segment=*/false);
    GetRetainedFiles(retained_segment_files,
                     replayer.segment_mapping_tbl_,
                     replayer.branch_metadata_.file_ranges,
                     segments_per_file_shift,
                     /*is_segment=*/true);
    // Separated layout: the manifest's live table lists the value files its
    // key pages can point into; a branch or an archive pins them this way.
    if (replayer.data_stream_ != nullptr)
    {
        for (const auto &[file_id, live_bytes] :
             replayer.data_stream_->LiveTable())
        {
            std::string branch_name;
            uint64_t file_term = 0;
            if (GetBranchNameAndTerm(replayer.branch_metadata_.file_ranges,
                                     ValueFileKey(file_id),
                                     branch_name,
                                     file_term))
            {
                retained_value_files.emplace(RetainedFileKey{
                    file_id, std::move(branch_name), file_term});
            }
            else
            {
                DLOG(WARNING) << "ProcessOneManifest: value file_id " << file_id
                              << " not found in any branch range";
            }
        }
    }

    // For each branch, keep the newest term and the highest data/segment
    // file ids observed at that term. Per-branch in-flight protection then
    // only applies to files at the newest term; older-term files for the
    // same branch are by definition already complete.
    for (const BranchFileRange &range : replayer.branch_metadata_.file_ranges)
    {
        // range.max_file_id_ is the highest file_id reached at flush time
        // (inclusive). Under "least_unflushed" semantics, the file at that id
        // may still be partially flushed, so it itself is protected. The
        // numeric value is the same; only the >= comparison in the retention
        // check differs from a strict `>` against the legacy "max" field.
        auto [it, inserted] =
            branch_guards.try_emplace(range.branch_name_,
                                      BranchGuard{range.term_,
                                                  range.max_file_id_,
                                                  range.max_segment_file_id_,
                                                  range.max_value_file_id_});
        if (inserted)
        {
            continue;
        }
        BranchGuard &g = it->second;
        if (range.term_ > g.newest_term_)
        {
            g.newest_term_ = range.term_;
            g.least_unflushed_file_id_ = range.max_file_id_;
            g.least_unflushed_seg_file_id_ = range.max_segment_file_id_;
            g.least_unflushed_value_file_id_ = range.max_value_file_id_;
        }
        else if (range.term_ == g.newest_term_)
        {
            g.least_unflushed_file_id_ =
                std::max(g.least_unflushed_file_id_, range.max_file_id_);
            g.least_unflushed_seg_file_id_ = std::max(
                g.least_unflushed_seg_file_id_, range.max_segment_file_id_);
            g.least_unflushed_value_file_id_ = std::max(
                g.least_unflushed_value_file_id_, range.max_value_file_id_);
        }
        // term < newest_term_: ignore (historical or cross-branch reference).
    }

    // The parts of the manifest's key log. They are of the manifest's branch:
    // a branch starts without a log.
    const std::string &branch_name = replayer.branch_metadata_.branch_name;
    for (const KeyLogPart &part : replayer.key_log_.Parts())
    {
        retained_key_log_parts.emplace(
            RetainedFileKey{part.number_, branch_name, part.term_});
    }
    if (auto it = branch_guards.find(branch_name); it != branch_guards.end())
    {
        it->second.next_key_log_part_ = std::max(
            it->second.next_key_log_part_, replayer.key_log_.NextNumber());
    }

    DLOG(INFO) << "ProcessOneManifest: processed " << filename
               << ", retained_files now size=" << retained_files.size()
               << ", retained_segment_files now size="
               << retained_segment_files.size();
    return KvError::NoError;
}

KvError AugmentRetainedFilesFromBranchManifests(
    const TableIdent &tbl_id,
    const std::vector<std::string> &manifest_branch_names,
    const std::vector<uint64_t> &manifest_terms,
    const std::vector<std::string> &archive_files,
    const std::vector<std::string> &archive_branch_names,
    absl::flat_hash_set<RetainedFileKey> &retained_files,
    absl::flat_hash_set<RetainedFileKey> &retained_segment_files,
    absl::flat_hash_set<RetainedFileKey> &retained_value_files,
    absl::flat_hash_set<RetainedFileKey> &retained_key_log_parts,
    BranchGuardMap &branch_guards,
    uint8_t pages_per_file_shift,
    uint8_t segments_per_file_shift,
    IouringMgr *io_mgr)
{
    assert(manifest_branch_names.size() == manifest_terms.size());
    assert(archive_files.size() == archive_branch_names.size());

    bool is_cloud = eloq_store->Mode() == StoreMode::Cloud;
    CloudStoreMgr *cloud_mgr =
        is_cloud ? static_cast<CloudStoreMgr *>(io_mgr) : nullptr;

    // Optimization: the active branch's current-term retained files were
    // already derived from the in-memory mapping by BuildRetainedFiles, and
    // its in-flight guard by SeedActiveBranchGuardFromInMemory -- and the
    // in-memory RootMeta is at least as current as the on-disk active-branch
    // manifest (see the rationale in ExecuteLocalGC step 2a). So re-reading
    // and replaying the active branch's current manifest from disk here is
    // pure redundant work -- the dominant GC:Augment cost (manifest replay +
    // full mapping-table walk on every compaction). Skip it, but ONLY when a
    // non-stub in-memory RootMeta is present -- the same condition under which
    // BuildRetainedFiles actually populated retained_files from memory:
    // FindRoot returns NotFound for a stub RootMeta (mapper_ == nullptr) and
    // BuildRetainedFiles then leaves the active branch with no retained files,
    // so matching that predicate here avoids skipping the disk manifest when
    // memory in fact holds nothing for the active branch. Non-active branches
    // and archives still go through disk: they may be updated by other
    // instances and have no trustworthy in-memory mapping here.
    const std::string_view active_branch = io_mgr->GetActiveBranch();
    const uint64_t active_term = io_mgr->ProcessTerm();
    // Pure in-memory, no load/yield: mirror FindRoot's stub detection
    // (mapper_ == nullptr -> NotFound) without its side effects. No yields
    // between Find() and the mapper_ read, so the entry cannot be evicted.
    RootMetaMgr::Entry *active_entry =
        shard != nullptr
            ? shard->IndexManager()->RootMetaManager()->Find(tbl_id)
            : nullptr;
    const bool active_in_memory =
        active_entry != nullptr && active_entry->meta_.mapper_ != nullptr;

    // --- Process regular manifests ---
    for (size_t i = 0; i < manifest_branch_names.size(); ++i)
    {
        MaybeYield();
        const std::string &branch = manifest_branch_names[i];
        uint64_t term = manifest_terms[i];
        if (active_in_memory && term == active_term && branch == active_branch)
        {
            // Already covered from memory; avoid the redundant replay.
            continue;
        }
        std::string filename = BranchManifestFileName(branch, term);

        DirectIoBuffer buf;
        KvError err = KvError::NoError;

        if (is_cloud)
        {
            err = ReadCloudFile(tbl_id, filename, buf, cloud_mgr);
        }
        else
        {
            err = io_mgr->ReadFile(tbl_id, filename, buf);
        }

        if (err == KvError::NoError)
        {
            err = ProcessOneManifest(filename,
                                     term,
                                     buf,
                                     retained_files,
                                     retained_segment_files,
                                     retained_value_files,
                                     retained_key_log_parts,
                                     branch_guards,
                                     pages_per_file_shift,
                                     segments_per_file_shift);
            if (err != KvError::NoError)
            {
                return err;
            }
        }
        else if (err != KvError::NotFound)
        {
            LOG(WARNING) << "AugmentRetainedFilesFromBranchManifests: "
                            "failed to read "
                            "manifest "
                         << filename << " for branch " << branch << " term "
                         << term << ", error=" << static_cast<int>(err);
            return err;
        }
        else
        {
            LOG(ERROR) << "AugmentRetainedFilesFromBranchManifests: manifest "
                       << filename << " for branch " << branch << " term "
                       << term
                       << " not found during GC scan, skipping retained-file "
                          "augmentation for this manifest";
        }
    }

    // --- Process archive manifests ---
    for (size_t i = 0; i < archive_files.size(); ++i)
    {
        const std::string &filename = archive_files[i];
        // Extract term from archive filename.
        uint64_t term = ManifestTermFromFilename(filename);

        DirectIoBuffer buf;
        KvError err = KvError::NoError;

        if (is_cloud)
        {
            err = ReadCloudFile(tbl_id, filename, buf, cloud_mgr);
        }
        else
        {
            err = io_mgr->ReadFile(tbl_id, filename, buf);
        }

        if (err != KvError::NoError)
        {
            LOG(WARNING)
                << "AugmentRetainedFilesFromBranchManifests: failed to read "
                   "archive "
                << filename << " for branch " << archive_branch_names[i]
                << " term " << term << ", error=" << static_cast<int>(err);
            return err;
        }

        err = ProcessOneManifest(filename,
                                 term,
                                 buf,
                                 retained_files,
                                 retained_segment_files,
                                 retained_value_files,
                                 retained_key_log_parts,
                                 branch_guards,
                                 pages_per_file_shift,
                                 segments_per_file_shift);
        if (err != KvError::NoError)
        {
            return err;
        }
    }

    return KvError::NoError;
}

KvError DeleteOldArchives(const TableIdent &tbl_id,
                          const std::vector<std::string> &archive_files,
                          const std::vector<std::string> &archive_tags,
                          const std::vector<std::string> &archive_branch_names,
                          uint32_t num_retained_archives,
                          IouringMgr *io_mgr)
{
    assert(archive_files.size() == archive_tags.size());
    assert(archive_files.size() == archive_branch_names.size());

    if (num_retained_archives == 0 || archive_files.empty())
    {
        return KvError::NoError;
    }

    // Group archive indices by branch name.
    std::unordered_map<std::string, std::vector<size_t>> branch_indices;
    for (size_t i = 0; i < archive_files.size(); ++i)
    {
        branch_indices[archive_branch_names[i]].push_back(i);
    }

    // For each branch, sort by tag descending (lexicographic) and collect
    // excess archives.
    std::vector<std::string> to_delete;
    for (auto &[branch, indices] : branch_indices)
    {
        if (indices.size() <= num_retained_archives)
        {
            continue;
        }
        // Sort descending by tag (newest first, assuming lexicographic order).
        std::sort(indices.begin(),
                  indices.end(),
                  [&](size_t a, size_t b)
                  { return archive_tags[a] > archive_tags[b]; });
        // Keep the first num_retained_archives, delete the rest.
        for (size_t j = num_retained_archives; j < indices.size(); ++j)
        {
            to_delete.push_back(archive_files[indices[j]]);
        }
    }

    if (to_delete.empty())
    {
        return KvError::NoError;
    }

    if (!io_mgr->options_->cloud_store_path.empty())
    {
        // Cloud mode: batch delete via object store.
        CloudStoreMgr *cloud_mgr = static_cast<CloudStoreMgr *>(io_mgr);
        KvTask *current_task = ThdTask();

        std::vector<ObjectStore::DeleteTask> delete_tasks;
        delete_tasks.reserve(to_delete.size());

        for (const std::string &file_name : to_delete)
        {
            std::string remote_path = tbl_id.ToString() + "/" + file_name;
            delete_tasks.emplace_back(remote_path);
            ObjectStore::DeleteTask &task = delete_tasks.back();
            task.SetKvTask(current_task);
            cloud_mgr->AcquireCloudSlot(current_task);
            cloud_mgr->GetObjectStore().SubmitTask(&task, shard);
        }

        current_task->WaitIo();

        for (const auto &task : delete_tasks)
        {
            if (task.error_ != KvError::NoError)
            {
                LOG(ERROR) << "DeleteOldArchives: failed to delete archive "
                           << task.remote_path_ << ": "
                           << ErrorString(task.error_);
                return task.error_;
            }
        }
    }
    else
    {
        // Local mode: delete files from filesystem.
        namespace fs = std::filesystem;
        fs::path dir_path = tbl_id.StorePath(io_mgr->options_->store_path,
                                             io_mgr->options_->store_path_lut);

        std::vector<std::string> full_paths;
        full_paths.reserve(to_delete.size());
        for (const std::string &file_name : to_delete)
        {
            full_paths.push_back((dir_path / file_name).string());
        }

        KvError delete_err = io_mgr->DeleteFiles(full_paths);
        if (delete_err != KvError::NoError)
        {
            LOG(ERROR) << "DeleteOldArchives: failed to delete archive files, "
                          "error: "
                       << static_cast<int>(delete_err);
            return delete_err;
        }
    }

    DLOG(INFO) << "DeleteOldArchives: deleted " << to_delete.size()
               << " old archive(s) for table " << tbl_id;
    return KvError::NoError;
}

KvError DownloadArchiveFile(const TableIdent &tbl_id,
                            const std::string &archive_file,
                            std::string &content,
                            CloudStoreMgr *cloud_mgr,
                            const KvOptions * /*options*/)
{
    DirectIoBuffer buf;
    KvError err = ReadCloudFile(tbl_id, archive_file, buf, cloud_mgr);
    if (err == KvError::NoError)
    {
        content = std::string(buf.view());
    }
    return err;
}

KvError DeleteUnreferencedCloudFiles(
    const TableIdent &tbl_id,
    const std::vector<std::string> &data_files,
    const std::vector<uint64_t> &manifest_terms,
    const std::vector<std::string> &manifest_branch_names,
    const absl::flat_hash_set<RetainedFileKey> &retained_files,
    const BranchGuardMap &branch_guards,
    std::vector<std::string> &deleted_filenames,
    CloudStoreMgr *cloud_mgr)
{
    std::vector<std::string> files_to_delete;
    std::vector<std::string> basenames_to_delete;
    const uint64_t process_term = cloud_mgr->ProcessTerm();
    const std::string_view active_branch = cloud_mgr->GetActiveBranch();
    const std::string current_manifest =
        BranchManifestFileName(active_branch, process_term);
    deleted_filenames.clear();

    for (const std::string &file_name : data_files)
    {
        auto ret = ParseFileName(file_name);
        if (ret.first != FileNameData)
        {
            continue;
        }

        FileId file_id = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseDataFileSuffix(ret.second, file_id, branch_name, term))
        {
            LOG(ERROR) << "Failed to parse data file suffix: " << file_name
                       << ", skipping";
            continue;
        }

        if (term > process_term)
        {
            // Skip files with term greater than process term.
            continue;
        }

        if (retained_files.contains(
                RetainedFileKey{file_id, std::string(branch_name), term}))
        {
            DLOG(INFO) << "skip file " << file_name << " (in retained_files)";
            continue;
        }

        // In-flight write guard. A missing guard for the active branch means
        // its manifest was dropped/reopened and the unretained file can be
        // deleted. For other branches, missing guard means we do not have a
        // flushed boundary, so preserve the file conservatively.
        absl::string_view absl_branch(branch_name.data(), branch_name.size());
        auto it = branch_guards.find(absl_branch);
        if (it == branch_guards.end())
        {
            if (branch_name != active_branch)
            {
                DLOG(INFO) << "skip file " << file_name
                           << " (missing branch guard for non-active branch "
                           << branch_name << ")";
                continue;
            }
        }
        else if (term >= it->second.newest_term_ &&
                 file_id >= it->second.least_unflushed_file_id_)
        {
            DLOG(INFO) << "skip file " << file_name << " (file_id=" << file_id
                       << " >= least_unflushed="
                       << it->second.least_unflushed_file_id_ << ", in-flight)";
            continue;
        }

        std::string remote_path = tbl_id.ToString() + "/" + file_name;
        files_to_delete.push_back(remote_path);
        basenames_to_delete.push_back(file_name);
    }

    if (files_to_delete.size() == data_files.size())
    {
        // Every data file for this table is unreferenced and will be deleted.
        // The active branch's manifest is now empty, so delete it too rather
        // than leaving a stale manifest in cloud storage.  We use the caller-
        // supplied active_branch (instead of scanning by term alone) because
        // multiple branches may share the same term value.
        bool found_current = false;
        for (size_t i = 0; i < manifest_terms.size(); ++i)
        {
            if (manifest_branch_names[i] == active_branch &&
                manifest_terms[i] == process_term)
            {
                found_current = true;
                break;
            }
        }
        if (!found_current)
        {
            LOG(WARNING)
                << "ExecuteCloudGC: no manifest found for active_branch="
                << active_branch << " process_term=" << process_term
                << " in tbl=" << tbl_id.ToString()
                << "; skipping current-manifest deletion";
        }
        else
        {
            files_to_delete.emplace_back(
                tbl_id.ToString() + "/" +
                BranchManifestFileName(active_branch, process_term));
            basenames_to_delete.emplace_back(
                BranchManifestFileName(active_branch, process_term));
        }
    }

    // Delete superseded manifest files: only manifests belonging to the same
    // branch as the current process_term manifest are version-chained and safe
    // to prune. Manifests for OTHER branches are managed by DeleteBranch and
    // must not be deleted here.
    {
        for (size_t i = 0; i < manifest_terms.size(); ++i)
        {
            if (manifest_terms[i] < process_term &&
                manifest_branch_names[i] == active_branch)
            {
                files_to_delete.emplace_back(
                    tbl_id.ToString() + "/" +
                    BranchManifestFileName(manifest_branch_names[i],
                                           manifest_terms[i]));
                basenames_to_delete.emplace_back(BranchManifestFileName(
                    manifest_branch_names[i], manifest_terms[i]));
            }
        }
    }

    if (files_to_delete.empty())
    {
        return KvError::NoError;
    }

    KvTask *current_task = ThdTask();

    // If we're deleting every file in the directory, issue a single purge
    // request for the table path.
    std::vector<ObjectStore::DeleteTask> delete_tasks;
    delete_tasks.reserve(files_to_delete.size());

    for (const std::string &remote_path : files_to_delete)
    {
        delete_tasks.emplace_back(remote_path);
        ObjectStore::DeleteTask &task = delete_tasks.back();
        task.SetKvTask(current_task);
        cloud_mgr->AcquireCloudSlot(current_task);
        cloud_mgr->GetObjectStore().SubmitTask(&task, shard);
    }

    current_task->WaitIo();

    KvError first_error = KvError::NoError;
    deleted_filenames.reserve(basenames_to_delete.size());
    for (size_t i = 0; i < delete_tasks.size(); ++i)
    {
        const auto &task = delete_tasks[i];
        const bool manifest_gone = basenames_to_delete[i] == current_manifest &&
                                   (task.error_ == KvError::NoError ||
                                    task.error_ == KvError::NotFound);
        if (manifest_gone)
        {
            RootMetaMgr *root_meta_mgr =
                shard->IndexManager()->RootMetaManager();
            auto *entry = root_meta_mgr->Find(tbl_id);
            if (entry != nullptr)
            {
                RootMeta &meta = entry->meta_;
                // Cloud GC only deletes the current manifest for an empty
                // partition. Keep the in-memory RootMeta consistent so the
                // next write rebuilds a fresh snapshot instead of appending to
                // a manifest that no longer exists.
                if (meta.mapper_ != nullptr && meta.manifest_size_ != 0 &&
                    meta.root_id_ == MaxPageId &&
                    meta.ttl_root_id_ == MaxPageId &&
                    meta.mapper_->MappingCount() == 0)
                {
                    meta.manifest_size_ = 0;
                }
            }
        }
        if (task.error_ != KvError::NoError && task.error_ != KvError::NotFound)
        {
            LOG(ERROR) << "Failed to delete file " << task.remote_path_ << ": "
                       << ErrorString(task.error_);
            if (first_error == KvError::NoError)
            {
                first_error = task.error_;
            }
            continue;
        }

        deleted_filenames.push_back(basenames_to_delete[i]);
    }

    return first_error;
}

KvError DeleteUnreferencedLocalFiles(
    const TableIdent &tbl_id,
    const std::vector<std::string> &data_files,
    const absl::flat_hash_set<RetainedFileKey> &retained_files,
    const BranchGuardMap &branch_guards,
    IouringMgr *io_mgr)
{
    namespace fs = std::filesystem;
    fs::path dir_path = tbl_id.StorePath(io_mgr->options_->store_path,
                                         io_mgr->options_->store_path_lut);

    std::vector<std::string> files_to_delete;
    std::vector<std::string> filenames_to_delete;
    std::vector<TypedFileId> file_ids_to_close;
    files_to_delete.reserve(data_files.size());
    filenames_to_delete.reserve(data_files.size());
    file_ids_to_close.reserve(data_files.size());

    uint64_t poll_i = 0;
    for (const std::string &file_name : data_files)
    {
        // Cheap per-file parse: amortize the yield-budget check
        // (kYieldPollStride) instead of reading the clock every iteration.
        if (poll_i++ % kYieldPollStride == 0)
        {
            MaybeYield();
        }
        auto ret = ParseFileName(file_name);
        if (ret.first != FileNameData)
        {
            DLOG(INFO) << "ExecuteLocalGC: skipping non-data file: "
                       << file_name;
            continue;
        }

        FileId file_id = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseDataFileSuffix(ret.second, file_id, branch_name, term))
        {
            continue;
        }

        if (retained_files.contains(
                RetainedFileKey{file_id, std::string(branch_name), term}))
        {
            DLOG(INFO) << "ExecuteLocalGC: keep file " << file_name
                       << " (in retained_files)";
            continue;
        }

        // In-flight write guard. A missing guard for the active branch means
        // its manifest was dropped/reopened and the unretained file can be
        // deleted. For other branches, missing guard means we do not have a
        // flushed boundary, so preserve the file conservatively.
        absl::string_view absl_branch(branch_name.data(), branch_name.size());
        auto it = branch_guards.find(absl_branch);
        if (it == branch_guards.end())
        {
            if (branch_name != io_mgr->GetActiveBranch())
            {
                DLOG(INFO) << "ExecuteLocalGC: keep file " << file_name
                           << " (missing branch guard for non-active branch "
                           << branch_name << ")";
                continue;
            }
        }
        else if (term >= it->second.newest_term_ &&
                 file_id >= it->second.least_unflushed_file_id_)
        {
            DLOG(INFO) << "ExecuteLocalGC: keep file " << file_name
                       << " (file_id=" << file_id << " >= least_unflushed="
                       << it->second.least_unflushed_file_id_ << ", in-flight)";
            continue;
        }

        fs::path file_path = dir_path / file_name;
        files_to_delete.push_back(file_path.string());
        filenames_to_delete.push_back(file_name);
        file_ids_to_close.push_back(DataFileKey(file_id));
        DLOG(INFO) << "ExecuteLocalGC: marking file for deletion: " << file_name
                   << " (file_id=" << file_id << ")";
    }

    DLOG(INFO) << "ExecuteLocalGC: total files to delete: "
               << files_to_delete.size();
    if (!files_to_delete.empty())
    {
        // Keep the fdatasync (see the matching note in
        // DeleteUnreferencedLocalSegmentFiles): skipping it makes the stall
        // ~10x worse via uncontrolled kernel writeback.
        KvError close_err = io_mgr->CloseFiles(tbl_id, file_ids_to_close);
        if (close_err != KvError::NoError)
        {
            LOG(ERROR) << "ExecuteLocalGC: Failed to close files before "
                          "deletion, error: "
                       << static_cast<int>(close_err);
            return close_err;
        }

        if (eloq_store->Mode() == StoreMode::Cloud)
        {
            static_cast<CloudStoreMgr *>(io_mgr)->ScheduleLocalFileCleanup(
                tbl_id, filenames_to_delete);
            DLOG(INFO) << "ExecuteLocalGC: scheduled " << files_to_delete.size()
                       << " unreferenced files for local cache cleanup";
        }
        else
        {
            // Delete files using batch operation
            KvError delete_err = io_mgr->DeleteFiles(files_to_delete);
            if (delete_err != KvError::NoError)
            {
                LOG(ERROR) << "ExecuteLocalGC: Failed to delete files, error: "
                           << static_cast<int>(delete_err);
                return delete_err;
            }
            DLOG(INFO) << "ExecuteLocalGC: Successfully deleted "
                       << files_to_delete.size() << " unreferenced files";
        }
    }
    else
    {
        DLOG(INFO) << "ExecuteLocalGC: No files to delete";
    }

    return KvError::NoError;
}

KvError DeleteUnreferencedLocalSegmentFiles(
    const TableIdent &tbl_id,
    const std::vector<std::string> &segment_files,
    const RetainedFiles &retained_segment_files,
    const BranchGuardMap &branch_guards,
    IouringMgr *io_mgr)
{
    namespace fs = std::filesystem;
    fs::path dir_path = tbl_id.StorePath(io_mgr->options_->store_path,
                                         io_mgr->options_->store_path_lut);

    std::vector<std::string> files_to_delete;
    std::vector<std::string> filenames_to_delete;
    std::vector<TypedFileId> file_ids_to_close;
    files_to_delete.reserve(segment_files.size());
    filenames_to_delete.reserve(segment_files.size());
    file_ids_to_close.reserve(segment_files.size());

    uint64_t poll_i = 0;
    for (const std::string &file_name : segment_files)
    {
        // Cheap per-file parse: amortize the yield-budget check
        // (kYieldPollStride) instead of reading the clock every iteration.
        if (poll_i++ % kYieldPollStride == 0)
        {
            MaybeYield();
        }
        auto ret = ParseFileName(file_name);
        if (ret.first != FileNameSegment)
        {
            continue;
        }

        FileId file_id = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseSegmentFileSuffix(ret.second, file_id, branch_name, term))
        {
            continue;
        }

        if (retained_segment_files.contains(
                RetainedFileKey{file_id, std::string(branch_name), term}))
        {
            continue;
        }

        // In-flight write guard. Missing guard keeps non-active branches
        // conservative, but does not protect the active branch after its
        // manifest was dropped/reopened.
        absl::string_view absl_branch(branch_name.data(), branch_name.size());
        auto it = branch_guards.find(absl_branch);
        if (it == branch_guards.end())
        {
            if (branch_name != io_mgr->GetActiveBranch())
            {
                DLOG(INFO) << "ExecuteLocalGC: keep segment file " << file_name
                           << " (missing branch guard for non-active branch "
                           << branch_name << ")";
                continue;
            }
        }
        else if (term >= it->second.newest_term_ &&
                 file_id >= it->second.least_unflushed_seg_file_id_)
        {
            DLOG(INFO) << "ExecuteLocalGC: keep segment file " << file_name
                       << " (file_id=" << file_id << " >= least_unflushed="
                       << it->second.least_unflushed_seg_file_id_
                       << ", in-flight)";
            continue;
        }

        fs::path file_path = dir_path / file_name;
        files_to_delete.push_back(file_path.string());
        filenames_to_delete.push_back(file_name);
        file_ids_to_close.push_back(SegmentFileKey(file_id));
    }

    if (files_to_delete.empty())
    {
        return KvError::NoError;
    }

    // NOTE: keep the fdatasync (CloseFiles unconditionally fdatasyncs dirty
    // FDs before closing) even though these files are about to be unlinked.
    // Skipping it does NOT save the I/O -- it lets dirty pages accumulate and
    // the kernel flushes them in an uncontrolled synchronous burst at
    // close()/unlink(), which measured ~10x WORSE (one GC segment 365ms vs
    // 25ms, write-heavy overwrite workload). The explicit batched io_uring
    // fdatasync here is controlled writeback.
    KvError close_err = io_mgr->CloseFiles(tbl_id, file_ids_to_close);
    if (close_err != KvError::NoError)
    {
        LOG(ERROR)
            << "ExecuteLocalGC: failed to close segment files before deletion, "
               "error: "
            << static_cast<int>(close_err);
        return close_err;
    }
    if (eloq_store->Mode() == StoreMode::Cloud)
    {
        static_cast<CloudStoreMgr *>(io_mgr)->ScheduleLocalFileCleanup(
            tbl_id, filenames_to_delete);
        DLOG(INFO) << "ExecuteLocalGC: scheduled " << files_to_delete.size()
                   << " unreferenced segment files for local cache cleanup";
    }
    else
    {
        KvError delete_err = io_mgr->DeleteFiles(files_to_delete);
        if (delete_err != KvError::NoError)
        {
            LOG(ERROR)
                << "ExecuteLocalGC: failed to delete segment files, error: "
                << static_cast<int>(delete_err);
            return delete_err;
        }
        DLOG(INFO) << "ExecuteLocalGC: deleted " << files_to_delete.size()
                   << " unreferenced segment files";
    }
    return KvError::NoError;
}

KvError DeleteUnreferencedLocalValueFiles(
    const TableIdent &tbl_id,
    const std::vector<std::string> &value_files,
    const RetainedFiles &retained_value_files,
    const BranchGuardMap &branch_guards,
    IouringMgr *io_mgr)
{
    namespace fs = std::filesystem;
    fs::path dir_path = tbl_id.StorePath(io_mgr->options_->store_path,
                                         io_mgr->options_->store_path_lut);

    std::vector<std::string> files_to_delete;
    std::vector<std::string> filenames_to_delete;
    std::vector<TypedFileId> file_ids_to_close;
    files_to_delete.reserve(value_files.size());
    filenames_to_delete.reserve(value_files.size());
    file_ids_to_close.reserve(value_files.size());

    uint64_t poll_i = 0;
    for (const std::string &file_name : value_files)
    {
        if (poll_i++ % kYieldPollStride == 0)
        {
            MaybeYield();
        }
        auto ret = ParseFileName(file_name);
        if (ret.first != FileNameValue)
        {
            continue;
        }

        FileId file_id = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseValueFileSuffix(ret.second, file_id, branch_name, term))
        {
            continue;
        }

        if (retained_value_files.contains(
                RetainedFileKey{file_id, std::string(branch_name), term}))
        {
            continue;
        }

        // In-flight write guard, as for segment files: the active tail of
        // the data stream and anything after it is kept, whatever the live
        // tables say. A missing guard keeps non-active branches conservative,
        // but does not protect the active branch after its manifest was
        // dropped or reopened.
        absl::string_view absl_branch(branch_name.data(), branch_name.size());
        auto it = branch_guards.find(absl_branch);
        if (it == branch_guards.end())
        {
            if (branch_name != io_mgr->GetActiveBranch())
            {
                DLOG(INFO) << "ExecuteLocalGC: keep value file " << file_name
                           << " (missing branch guard for non-active branch "
                           << branch_name << ")";
                continue;
            }
        }
        else if (term >= it->second.newest_term_ &&
                 file_id >= it->second.least_unflushed_value_file_id_)
        {
            DLOG(INFO) << "ExecuteLocalGC: keep value file " << file_name
                       << " (file_id=" << file_id << " >= least_unflushed="
                       << it->second.least_unflushed_value_file_id_
                       << ", in-flight)";
            continue;
        }

        fs::path file_path = dir_path / file_name;
        files_to_delete.push_back(file_path.string());
        filenames_to_delete.push_back(file_name);
        file_ids_to_close.push_back(ValueFileKey(file_id));
    }

    if (files_to_delete.empty())
    {
        return KvError::NoError;
    }

    // Close before deleting (see DeleteUnreferencedLocalSegmentFiles for why
    // the fdatasync of dirty fds is kept).
    KvError close_err = io_mgr->CloseFiles(tbl_id, file_ids_to_close);
    if (close_err != KvError::NoError)
    {
        LOG(ERROR)
            << "ExecuteLocalGC: failed to close value files before deletion, "
               "error: "
            << static_cast<int>(close_err);
        return close_err;
    }
    if (eloq_store->Mode() == StoreMode::Cloud)
    {
        static_cast<CloudStoreMgr *>(io_mgr)->ScheduleLocalFileCleanup(
            tbl_id, filenames_to_delete);
    }
    else
    {
        KvError delete_err = io_mgr->DeleteFiles(files_to_delete);
        if (delete_err != KvError::NoError)
        {
            LOG(ERROR)
                << "ExecuteLocalGC: failed to delete value files, error: "
                << static_cast<int>(delete_err);
            return delete_err;
        }
        DLOG(INFO) << "ExecuteLocalGC: deleted " << files_to_delete.size()
                   << " unreferenced value files";
        // In cloud mode the files counted are the objects (see
        // DeleteUnreferencedCloudValueFiles); here only the cached copies go.
        KvSeparationCounters &counters = shard->KvSepCounters();
        counters.Add(KvSeparationStats::kValueFilesDeleted,
                     files_to_delete.size());
        counters.Add(
            KvSeparationStats::kValueFileBytesDeleted,
            files_to_delete.size() * io_mgr->options_->ValueFileSize());
    }
    return KvError::NoError;
}

KvError DeleteUnreferencedCloudSegmentFiles(
    const TableIdent &tbl_id,
    const std::vector<std::string> &segment_files,
    const RetainedFiles &retained_segment_files,
    const BranchGuardMap &branch_guards,
    CloudStoreMgr *cloud_mgr)
{
    std::vector<std::string> files_to_delete;
    const uint64_t process_term = cloud_mgr->ProcessTerm();

    uint64_t poll_i = 0;
    for (const std::string &file_name : segment_files)
    {
        // Cheap per-file parse: amortize the yield-budget check
        // (kYieldPollStride) instead of reading the clock every iteration.
        if (poll_i++ % kYieldPollStride == 0)
        {
            MaybeYield();
        }
        auto ret = ParseFileName(file_name);
        if (ret.first != FileNameSegment)
        {
            continue;
        }

        FileId file_id = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseSegmentFileSuffix(ret.second, file_id, branch_name, term))
        {
            LOG(ERROR) << "Failed to parse segment file suffix: " << file_name
                       << ", skipping";
            continue;
        }

        if (term > process_term)
        {
            continue;
        }

        if (retained_segment_files.contains(
                RetainedFileKey{file_id, std::string(branch_name), term}))
        {
            continue;
        }

        // In-flight write guard. Mirrors the data-file path's missing-guard
        // handling: active branch can be collected, non-active branches are
        // preserved conservatively.
        absl::string_view absl_branch(branch_name.data(), branch_name.size());
        auto it = branch_guards.find(absl_branch);
        if (it == branch_guards.end())
        {
            if (branch_name != cloud_mgr->GetActiveBranch())
            {
                continue;
            }
        }
        else if (term >= it->second.newest_term_ &&
                 file_id >= it->second.least_unflushed_seg_file_id_)
        {
            continue;
        }

        files_to_delete.emplace_back(tbl_id.ToString() + "/" + file_name);
    }

    if (files_to_delete.empty())
    {
        return KvError::NoError;
    }

    KvTask *current_task = ThdTask();
    std::vector<ObjectStore::DeleteTask> delete_tasks;
    delete_tasks.reserve(files_to_delete.size());

    for (const std::string &remote_path : files_to_delete)
    {
        delete_tasks.emplace_back(remote_path);
        ObjectStore::DeleteTask &task = delete_tasks.back();
        task.SetKvTask(current_task);
        cloud_mgr->AcquireCloudSlot(current_task);
        cloud_mgr->GetObjectStore().SubmitTask(&task, shard);
    }

    current_task->WaitIo();

    for (const auto &task : delete_tasks)
    {
        if (task.error_ != KvError::NoError)
        {
            LOG(ERROR) << "Failed to delete segment file " << task.remote_path_
                       << ": " << ErrorString(task.error_);
            return task.error_;
        }
    }

    return KvError::NoError;
}

KvError DeleteUnreferencedCloudValueFiles(
    const TableIdent &tbl_id,
    const std::vector<std::string> &value_files,
    const RetainedFiles &retained_value_files,
    const BranchGuardMap &branch_guards,
    std::vector<std::string> &deleted_filenames,
    CloudStoreMgr *cloud_mgr)
{
    std::vector<std::string> files_to_delete;
    std::vector<std::string> names_to_delete;
    const uint64_t process_term = cloud_mgr->ProcessTerm();

    uint64_t poll_i = 0;
    for (const std::string &file_name : value_files)
    {
        if (poll_i++ % kYieldPollStride == 0)
        {
            MaybeYield();
        }
        auto ret = ParseFileName(file_name);
        if (ret.first != FileNameValue)
        {
            continue;
        }

        FileId file_id = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseValueFileSuffix(ret.second, file_id, branch_name, term))
        {
            LOG(ERROR) << "Failed to parse value file suffix: " << file_name
                       << ", skipping";
            continue;
        }

        // A file of a newer term belongs to another process.
        if (term > process_term)
        {
            continue;
        }

        if (retained_value_files.contains(
                RetainedFileKey{file_id, std::string(branch_name), term}))
        {
            continue;
        }

        // In-flight write guard, as in DeleteUnreferencedLocalValueFiles.
        absl::string_view absl_branch(branch_name.data(), branch_name.size());
        auto it = branch_guards.find(absl_branch);
        if (it == branch_guards.end())
        {
            if (branch_name != cloud_mgr->GetActiveBranch())
            {
                continue;
            }
        }
        else if (term >= it->second.newest_term_ &&
                 file_id >= it->second.least_unflushed_value_file_id_)
        {
            continue;
        }

        files_to_delete.emplace_back(tbl_id.ToString() + "/" + file_name);
        names_to_delete.emplace_back(file_name);
    }

    if (files_to_delete.empty())
    {
        return KvError::NoError;
    }

    KvTask *current_task = ThdTask();
    std::vector<ObjectStore::DeleteTask> delete_tasks;
    delete_tasks.reserve(files_to_delete.size());

    for (const std::string &remote_path : files_to_delete)
    {
        delete_tasks.emplace_back(remote_path);
        ObjectStore::DeleteTask &task = delete_tasks.back();
        task.SetKvTask(current_task);
        cloud_mgr->AcquireCloudSlot(current_task);
        cloud_mgr->GetObjectStore().SubmitTask(&task, shard);
    }

    current_task->WaitIo();

    for (size_t i = 0; i < delete_tasks.size(); ++i)
    {
        const ObjectStore::DeleteTask &task = delete_tasks[i];
        if (task.error_ != KvError::NoError)
        {
            LOG(ERROR) << "Failed to delete value file " << task.remote_path_
                       << ": " << ErrorString(task.error_);
            return task.error_;
        }
        deleted_filenames.emplace_back(std::move(names_to_delete[i]));
        KvSeparationCounters &counters = shard->KvSepCounters();
        counters.Add(KvSeparationStats::kValueFilesDeleted);
        counters.Add(KvSeparationStats::kValueFileBytesDeleted,
                     cloud_mgr->options_->ValueFileSize());
    }

    return KvError::NoError;
}

/**
 * @brief Delete parts of a partition's key log from the cloud.
 * @param tbl_id The partition.
 * @param file_names Names of the parts, from SelectDeadKeyLogParts(). Those
 * of a term newer than the process are left alone.
 * @param cloud_mgr The I/O manager of the shard.
 * @return The error of a delete request, or KvError::NoError.
 */
static KvError DeleteCloudKeyLogParts(
    const TableIdent &tbl_id,
    const std::vector<std::string> &file_names,
    CloudStoreMgr *cloud_mgr)
{
    KvTask *current_task = ThdTask();
    std::vector<ObjectStore::DeleteTask> delete_tasks;
    // The object store keeps pointers to the tasks: they must not move.
    delete_tasks.reserve(file_names.size());
    for (const std::string &file_name : file_names)
    {
        uint64_t number = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseKeyLogFileSuffix(
                ParseFileName(file_name).second, number, branch_name, term) ||
            term > cloud_mgr->ProcessTerm())
        {
            continue;
        }
        ObjectStore::DeleteTask &task =
            delete_tasks.emplace_back(tbl_id.ToString() + "/" + file_name);
        task.SetKvTask(current_task);
        cloud_mgr->AcquireCloudSlot(current_task);
        cloud_mgr->GetObjectStore().SubmitTask(&task, shard);
    }
    current_task->WaitIo();
    for (const ObjectStore::DeleteTask &task : delete_tasks)
    {
        if (task.error_ != KvError::NoError)
        {
            LOG(ERROR) << "Failed to delete key log part " << task.remote_path_
                       << ": " << ErrorString(task.error_);
            return task.error_;
        }
    }
    return KvError::NoError;
}

KvError ExecuteCloudGC(const TableIdent &tbl_id,
                       RetainedFiles &retained_files,
                       RetainedFiles &retained_segment_files,
                       RetainedFiles &retained_value_files,
                       RetainedFiles &retained_key_log_parts,
                       CloudStoreMgr *cloud_mgr)
{
    // Check term file before proceeding
    uint64_t process_term = cloud_mgr->ProcessTerm();
    auto [term_file_term, etag, err] =
        cloud_mgr->ReadTermFile(cloud_mgr->GetActiveBranch(), ThdDsShard());

    if (err == KvError::NotFound)
    {
        LOG(INFO) << "ExecuteCloudGC: term file not found for data store "
                     "shard "
                  << ThdDsShard();
        return KvError::NoError;
    }
    else if (err != KvError::NoError)
    {
        LOG(ERROR) << "ExecuteCloudGC: failed to read term file for "
                   << "data store shard " << ThdDsShard() << " : "
                   << ErrorString(err);
        return err;
    }
    else
    {
        if (term_file_term != process_term)
        {
            LOG(WARNING) << "ExecuteCloudGC: term file term " << term_file_term
                         << " != process_term " << process_term << " for table "
                         << tbl_id << ", data store shard " << ThdDsShard()
                         << ", skipping GC";
            return KvError::ExpiredTerm;
        }
    }

    // 1. list all files in cloud.
    std::vector<std::string> cloud_files;
    err = ListCloudFiles(tbl_id, cloud_files, cloud_mgr);
    DLOG(INFO) << "ListCloudFiles got " << cloud_files.size() << " files";
    if (err != KvError::NoError)
    {
        return err;
    }

    // 2. classify files.
    std::vector<std::string> archive_files;
    std::vector<std::string> archive_tags;
    std::vector<std::string> archive_branch_names;
    std::vector<std::string> data_files;
    std::vector<uint64_t> manifest_terms;
    std::vector<std::string> manifest_branch_names;
    std::vector<std::string> segment_files;
    std::vector<std::string> value_files;
    std::vector<std::string> key_log_files;
    ClassifyFiles(cloud_files,
                  archive_files,
                  archive_tags,
                  archive_branch_names,
                  data_files,
                  manifest_terms,
                  manifest_branch_names,
                  &segment_files,
                  &value_files,
                  &key_log_files);

    // 3. check if term expired to avoid deleting invisible files.
    for (auto term : manifest_terms)
    {
        if (term > process_term)
        {
            return KvError::ExpiredTerm;
        }
    }

    // 3a. augment retained_files / retained_segment_files from all branch
    // manifests (regular + archive) in cloud and build branch_guards. The
    // local active branch's in-memory RootMeta tracks the boundary of the
    // flushed region (RootMeta::first_unflushed_*_fp_id_) more currently
    // than any remote manifest does, so we seed the active branch guard
    // from there.
    BranchGuardMap branch_guards;
    SeedActiveBranchGuardFromInMemory(
        tbl_id,
        cloud_mgr->GetActiveBranch(),
        process_term,
        cloud_mgr->options_->pages_per_file_shift,
        cloud_mgr->options_->segments_per_file_shift,
        branch_guards);
    err = AugmentRetainedFilesFromBranchManifests(
        tbl_id,
        manifest_branch_names,
        manifest_terms,
        archive_files,
        archive_branch_names,
        retained_files,
        retained_segment_files,
        retained_value_files,
        retained_key_log_parts,
        branch_guards,
        cloud_mgr->options_->pages_per_file_shift,
        cloud_mgr->options_->segments_per_file_shift,
        static_cast<IouringMgr *>(cloud_mgr));
    if (err != KvError::NoError)
    {
        LOG(ERROR) << "ExecuteCloudGC: AugmentRetainedFilesFromBranchManifests "
                      "failed, error="
                   << static_cast<int>(err) << "; aborting GC cycle";
        return err;
    }

    // 4. delete unreferenced data files.
    std::vector<std::string> deleted_filenames;
    err = DeleteUnreferencedCloudFiles(tbl_id,
                                       data_files,
                                       manifest_terms,
                                       manifest_branch_names,
                                       retained_files,
                                       branch_guards,
                                       deleted_filenames,
                                       cloud_mgr);
    if (err != KvError::NoError)
    {
        return err;
    }

    if (!deleted_filenames.empty())
    {
        std::vector<std::string> local_cleanup_targets;
        CollectLocalCleanupTargets(
            tbl_id, deleted_filenames, cloud_mgr, local_cleanup_targets);
        if (!local_cleanup_targets.empty())
        {
            cloud_mgr->ScheduleLocalFileCleanup(tbl_id, local_cleanup_targets);
        }
    }

    // 5. delete unreferenced segment files. See the matching note in
    // ExecuteLocalGC: archive-referenced segments are already in
    // retained_segment_files via AugmentRetainedFilesFromBranchManifests.
    err = DeleteUnreferencedCloudSegmentFiles(tbl_id,
                                              segment_files,
                                              retained_segment_files,
                                              branch_guards,
                                              cloud_mgr);
    if (err != KvError::NoError)
    {
        return err;
    }

    // 6. delete unreferenced value files (separated layout), and their
    // copies in the local cache. retained_value_files holds the live tables
    // of the live snapshots and of every manifest in the cloud.
    std::vector<std::string> deleted_value_files;
    err = DeleteUnreferencedCloudValueFiles(tbl_id,
                                            value_files,
                                            retained_value_files,
                                            branch_guards,
                                            deleted_value_files,
                                            cloud_mgr);
    if (!deleted_value_files.empty())
    {
        std::vector<std::string> local_cleanup_targets;
        CollectLocalCleanupTargets(
            tbl_id, deleted_value_files, cloud_mgr, local_cleanup_targets);
        if (!local_cleanup_targets.empty())
        {
            cloud_mgr->ScheduleLocalFileCleanup(tbl_id, local_cleanup_targets);
        }
    }
    if (err != KvError::NoError)
    {
        return err;
    }

    // 7. delete the parts of key logs that no root and no manifest lists. The
    // local cache has no copies of them.
    return DeleteCloudKeyLogParts(
        tbl_id,
        SelectDeadKeyLogParts(key_log_files,
                              retained_key_log_parts,
                              branch_guards,
                              cloud_mgr->GetActiveBranch()),
        cloud_mgr);
}

}  // namespace FileGarbageCollector

}  // namespace eloqstore
