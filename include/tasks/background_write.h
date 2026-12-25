#pragma once

#include <utility>
#include <vector>

#include "tasks/write_task.h"

namespace eloqstore
{
class MovingCachedPages;
struct ArchivedFiles;

class BackgroundWrite : public WriteTask
{
public:
    TaskType Type() const override
    {
        return TaskType::BackgroundWrite;
    }

    /**
     * @brief Run compaction on data files and segment files in a single pass:
     * one `MakeCowRoot`, up to two rewrite passes (data pages, then segments),
     * one `UpdateMeta` flushing a single manifest record, and one
     * `RunFileGc`.
     *
     * This method is unconditional -- callers are responsible for deciding
     * that compaction is warranted. The pending-compact dispatch path is
     * already gated by `WriteTask::CompactIfNeeded`; `CreateArchive` runs its
     * own per-mapper amplification check before invoking.
     *
     * Per-file under-utilization is re-evaluated inside each rewrite pass, so
     * files above their amplification threshold are skipped cheaply.
     */
    KvError Compact();

    /**
     * @brief Writes an archive of the partition as it is now. Its files are
     * kept until the archive is deleted.
     * @param tag The archive's tag; empty for the current time.
     * @param[out] files The files the archive refers to; nullptr if the caller
     * does not need them.
     * @return NoError, also for a partition without data, which gets no
     * archive.
     */
    KvError CreateArchive(std::string_view tag = {},
                          ArchivedFiles *files = nullptr);

    KvError CreateBranch(std::string_view branch_name);

    KvError DeleteBranch(std::string_view branch_name);

private:
    /**
     * @brief Lists the files that an archive refers to.
     * @param mapping The archive's data pages.
     * @param max_fp_id Where the next data page goes.
     * @param seg_mapping The archive's segments; may be nullptr.
     * @param max_seg_fp_id Where the next segment goes.
     * @param file_ranges The branch and term each file was written in.
     * @param[out] files The files.
     * @return Corrupted if the name of one of them is unknown.
     */
    KvError ListArchivedFiles(const MappingSnapshot *mapping,
                              FilePageId max_fp_id,
                              const MappingSnapshot *seg_mapping,
                              FilePageId max_seg_fp_id,
                              const BranchFileMapping &file_ranges,
                              ArchivedFiles &files) const;

    void HeapSortFpIdsWithYield(
        std::vector<std::pair<FilePageId, PageId>> &fp_ids);

    /**
     * @brief Rewrite loop for under-utilized data files. Operates on
     * `cow_meta_.mapper_`; does NOT call UpdateMeta or RunFileGc -- the
     * caller (`Compact`) batches the flush across both passes.
     */
    KvError DoCompactDataFile(MovingCachedPages &moving_cached);

    /**
     * @brief Rewrite loop for under-utilized segment files. Operates on
     * `cow_meta_.segment_mapper_`; does NOT call UpdateMeta or RunFileGc
     * for the same reason as DoCompactDataFile.
     */
    KvError DoCompactSegmentFile();
};
}  // namespace eloqstore
