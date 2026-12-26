#pragma once
#include <string>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "async_io_manager.h"
#include "error.h"
#include "kv_options.h"
#include "storage/object_store.h"
#include "storage/page_mapper.h"
#include "types.h"
// https://github.com/cameron314/concurrentqueue/issues/280
#undef BLOCK_SIZE

namespace eloqstore
{
using RetainedFiles = absl::flat_hash_set<RetainedFileKey>;

class ObjectStore;
class IouringMgr;
class CloudStoreMgr;

// Walk a MappingTbl and accumulate every file the table references into
// `file_keys`. The (branch, term) for each file_id is resolved against
// `file_ranges`. `is_segment` selects which axis of the BranchFileMapping
// entries is consulted (max_file_id_ vs max_segment_file_id_) and which
// TypedFileId encoding (DataFileKey vs SegmentFileKey) is used; it must
// match the kind of MappingTbl passed in.
// Returns false if `file_ranges` does not cover one of the files, which is then
// left out.
bool GetRetainedFiles(absl::flat_hash_set<RetainedFileKey> &file_keys,
                      const MappingSnapshot::MappingTbl &tbl,
                      const BranchFileMapping &file_ranges,
                      uint8_t per_file_shift,
                      bool is_segment);

namespace FileGarbageCollector
{
// In-flight write guard state per branch. At most one writer instance may
// operate on a branch, and only on that branch's newest term. The guard
// records, per branch, that newest term plus the lowest data / segment
// file_id whose pages haven't been captured by any flushed manifest yet.
// Files at (branch, newest_term_) with file_id >= least_unflushed_* are
// in-flight (or in a partially-flushed boundary file) and must be
// preserved; files at any other term for the same branch are by
// definition already complete.
//
// The fields are derived from in-memory RootMeta::first_unflushed_*_fp_id_
// (for the active branch) and from disk manifest BranchFileRange::max_file_id_
// (for all branches), combined via std::max.
struct BranchGuard
{
    uint64_t newest_term_{0};
    FileId least_unflushed_file_id_{0};
    FileId least_unflushed_seg_file_id_{0};
    /// Lowest value file id not yet fully captured by a flushed manifest
    /// (separated layout): the file the data stream's head is in.
    FileId least_unflushed_value_file_id_{0};
    /**
     * @brief Number of the next part of the branch's key log
     * (docs/design/key_log.md). A part from here on may belong to a commit in
     * progress; one below it that no manifest lists is garbage.
     */
    uint64_t next_key_log_part_{0};
};
using BranchGuardMap = absl::flat_hash_map<std::string, BranchGuard>;

// Local mode method (direct execution)
/**
 * @param retained_value_files Value files (separated layout) that a live
 * mapping snapshot lists; augmented here from the live tables of the branch
 * and archive manifests on disk. A value file that is in neither and is not
 * protected by the in-flight guard is closed and deleted.
 * @param retained_key_log_parts Parts of the partition's key log that its
 * root lists, by (number, branch, term); augmented and used the same way.
 */
KvError ExecuteLocalGC(const TableIdent &tbl_id,
                       RetainedFiles &retained_files,
                       RetainedFiles &retained_segment_files,
                       RetainedFiles &retained_value_files,
                       RetainedFiles &retained_key_log_parts,
                       IouringMgr *io_mgr);

// Cloud mode method (coroutine-based)
KvError ExecuteCloudGC(const TableIdent &tbl_id,
                       RetainedFiles &retained_files,
                       RetainedFiles &retained_segment_files,
                       RetainedFiles &retained_value_files,
                       RetainedFiles &retained_key_log_parts,
                       CloudStoreMgr *cloud_mgr);

// Local mode implementation
KvError ListLocalFiles(const TableIdent &tbl_id,
                       std::vector<std::string> &local_files,
                       IouringMgr *io_mgr);

// In-flight write guard: for each on-disk file, look up its branch in
// `branch_guards`. If the branch is present and the file's term is >= the
// branch's newest_term_, any file_id at or above least_unflushed_file_id_
// is preserved as an in-flight (or partially-flushed) write. The `>=`
// term comparison (not `==`) is required because our manifest snapshot may
// lag a concurrent primary that has bumped its term but not yet flushed a
// manifest at the new term. If a branch is absent from the map, files for the
// active branch are not protected (the manifest may have been dropped or
// reopened), while files for non-active branches are preserved conservatively.
KvError DeleteUnreferencedLocalFiles(
    const TableIdent &tbl_id,
    const std::vector<std::string> &data_files,
    const absl::flat_hash_set<RetainedFileKey> &retained_files,
    const BranchGuardMap &branch_guards,
    IouringMgr *io_mgr);

// Delete unreferenced segment files on local disk. A segment file is eligible
// for deletion only when it is not referenced by `retained_segment_files` and
// it is not protected by the in-flight write guard. Callers must populate
// `retained_segment_files` from both regular and archive manifests (see
// AugmentRetainedFilesFromBranchManifests) so archive-referenced segments
// are protected by inclusion in the retained set. The in-flight guard
// mirrors DeleteUnreferencedLocalFiles, using least_unflushed_seg_file_id_.
KvError DeleteUnreferencedLocalSegmentFiles(
    const TableIdent &tbl_id,
    const std::vector<std::string> &segment_files,
    const RetainedFiles &retained_segment_files,
    const BranchGuardMap &branch_guards,
    IouringMgr *io_mgr);

/**
 * @brief Delete unreferenced value files on local disk (separated layout).
 *
 * A value file is deleted only when no live table lists it, neither that of
 * a live mapping snapshot nor that of a branch or archive manifest on disk
 * (@p retained_value_files), and the in-flight write guard does not protect
 * it. The guard rules match DeleteUnreferencedLocalSegmentFiles, with
 * least_unflushed_value_file_id_. The files are closed before they are
 * deleted.
 *
 * @param tbl_id The partition.
 * @param value_files Names of the value files in the partition directory.
 * @param retained_value_files Value files that must be kept.
 * @param branch_guards In-flight write guard per branch.
 * @param io_mgr The I/O manager of the shard.
 */
KvError DeleteUnreferencedLocalValueFiles(
    const TableIdent &tbl_id,
    const std::vector<std::string> &value_files,
    const RetainedFiles &retained_value_files,
    const BranchGuardMap &branch_guards,
    IouringMgr *io_mgr);

/**
 * @brief Find the parts of key logs that nothing needs any more
 * (docs/design/key_log.md).
 * @param key_log_files Names of the parts that exist.
 * @param retained_key_log_parts Parts that a root or a manifest lists.
 * @param branch_guards The next part number per branch. Without an entry, the
 * parts of the active branch are garbage, because its manifest is gone, and
 * those of another branch are kept.
 * @param active_branch The branch this process works on.
 * @return The names of the parts to delete.
 */
std::vector<std::string> SelectDeadKeyLogParts(
    const std::vector<std::string> &key_log_files,
    const RetainedFiles &retained_key_log_parts,
    const BranchGuardMap &branch_guards,
    std::string_view active_branch);

// Cloud mode implementation
KvError ListCloudFiles(const TableIdent &tbl_id,
                       std::vector<std::string> &cloud_files,
                       CloudStoreMgr *cloud_mgr);

void ClassifyFiles(const std::vector<std::string> &files,
                   std::vector<std::string> &archive_files,
                   std::vector<std::string> &archive_tags,
                   std::vector<std::string> &archive_branch_names,
                   std::vector<std::string> &data_files,
                   std::vector<uint64_t> &manifest_terms,
                   std::vector<std::string> &manifest_branch_names,
                   std::vector<std::string> *segment_files = nullptr,
                   std::vector<std::string> *value_files = nullptr,
                   std::vector<std::string> *key_log_files = nullptr);

KvError ReadCloudFile(const TableIdent &tbl_id,
                      const std::string &cloud_file,
                      DirectIoBuffer &content,
                      CloudStoreMgr *cloud_mgr);

KvError DownloadArchiveFile(const TableIdent &tbl_id,
                            const std::string &archive_file,
                            std::string &content,
                            CloudStoreMgr *cloud_mgr,
                            const KvOptions *options);

// In-flight write guard rules match DeleteUnreferencedLocalFiles.
KvError DeleteUnreferencedCloudFiles(
    const TableIdent &tbl_id,
    const std::vector<std::string> &data_files,
    const std::vector<uint64_t> &manifest_terms,
    const std::vector<std::string> &manifest_branch_names,
    const absl::flat_hash_set<RetainedFileKey> &retained_files,
    const BranchGuardMap &branch_guards,
    std::vector<std::string> &deleted_filenames,
    CloudStoreMgr *cloud_mgr);

KvError DeleteOldArchives(const TableIdent &tbl_id,
                          const std::vector<std::string> &archive_files,
                          const std::vector<std::string> &archive_tags,
                          const std::vector<std::string> &archive_branch_names,
                          uint32_t num_retained_archives,
                          IouringMgr *io_mgr);

// Augment retained_files by reading every on-disk manifest (both regular and
// archive) and collecting all file IDs they reference. Also folds every
// BranchFileRange seen into `branch_guards` using the rule "for each branch,
// keep the newest term and the highest file ids observed at that term".
// Callers must pre-seed `branch_guards` with an entry for their own
// (active_branch, process_term) so in-flight files protected even before
// the first manifest at this term is flushed.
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
    IouringMgr *io_mgr);

// Delete unreferenced segment files in the cloud. Same eligibility rule as
// DeleteUnreferencedLocalSegmentFiles: not in `retained_segment_files` and
// not protected by the in-flight write guard (see that function for
// guard semantics). The per-file term check also guards against deleting
// files from a newer term.
KvError DeleteUnreferencedCloudSegmentFiles(
    const TableIdent &tbl_id,
    const std::vector<std::string> &segment_files,
    const RetainedFiles &retained_segment_files,
    const BranchGuardMap &branch_guards,
    CloudStoreMgr *cloud_mgr);

/**
 * @brief Delete the value files in the cloud that nothing references
 * (separated layout).
 *
 * The rule is that of DeleteUnreferencedLocalValueFiles: a file is kept if
 * it is in @p retained_value_files or protected by the in-flight write guard
 * of its branch. A file of a term newer than the process is never deleted.
 *
 * @param tbl_id The partition.
 * @param value_files Names of the value files listed in the cloud.
 * @param retained_value_files Value files that must be kept.
 * @param branch_guards In-flight write guard per branch.
 * @param[out] deleted_filenames Names of the files deleted, for the cleanup
 * of their copies in the local cache.
 * @param cloud_mgr The I/O manager of the shard.
 * @return The error of a delete request, or KvError::NoError.
 */
KvError DeleteUnreferencedCloudValueFiles(
    const TableIdent &tbl_id,
    const std::vector<std::string> &value_files,
    const RetainedFiles &retained_value_files,
    const BranchGuardMap &branch_guards,
    std::vector<std::string> &deleted_filenames,
    CloudStoreMgr *cloud_mgr);
}  // namespace FileGarbageCollector

}  // namespace eloqstore
