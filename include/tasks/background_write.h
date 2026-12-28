#pragma once

#include <map>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_set.h"
#include "direct_io_buffer.h"
#include "tasks/batch_write_task.h"

namespace eloqstore
{
class MovingCachedPages;
struct ArchivedFiles;

/**
 * @brief Background write tasks of a partition: compaction, archive and
 * branch management.
 *
 * It is a BatchWriteTask because data-page GC, the part of compaction that
 * collects the value files of a partition in the separated layout, rewrites
 * key pages through the same leaf merge a batch write uses.
 */
class BackgroundWrite : public BatchWriteTask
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
     * For a partition in the separated layout, data-page GC runs first, on
     * the value files, because it rewrites key pages and so leaves garbage in
     * the data files that the pass over them (mapped-page GC) then collects.
     * The task waits for the key-page writes of data-page GC before that
     * pass starts.
     *
     * This method is unconditional -- callers are responsible for deciding
     * that compaction is warranted. The pending-compact dispatch path is
     * already gated by `WriteTask::CompactIfNeeded`; `CreateArchive` runs its
     * own per-mapper amplification check before invoking.
     *
     * Per-file under-utilization is re-evaluated inside each rewrite pass, so
     * files above their amplification threshold are skipped cheaply.
     *
     * @param write_back Whether to write all key pages that are in memory
     * only (docs/design/key_log.md). Without it they stay there, and the data
     * files are left alone, unless the data files need compaction.
     * @param max_value_files The most value files to collect; 0 for no limit.
     * If the partition is still over the threshold then, its next round is
     * asked for (Shard::WaitForNextCompact()).
     */
    KvError Compact(bool write_back = false, uint32_t max_value_files = 0);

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
     * @param value_file_ids The value files in the archive's live table; may be
     * nullptr.
     * @param value_file_end The value file that the next value page goes to.
     * @param key_log The archive's key log.
     * @param file_ranges The branch and term each file was written in.
     * @param[out] files The files.
     * @return Corrupted if the name of one of them is unknown.
     */
    KvError ListArchivedFiles(const MappingSnapshot *mapping,
                              FilePageId max_fp_id,
                              const MappingSnapshot *seg_mapping,
                              FilePageId max_seg_fp_id,
                              const std::vector<FileId> *value_file_ids,
                              FileId value_file_end,
                              const KeyLog &key_log,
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

    /**
     * Bytes data-page GC reads from a victim file in one request (capped by
     * KvOptions::non_page_io_batch_size).
     *
     * A read batch is processed as soon as it arrives: every page is
     * checksummed and every entry looked up in the tree, about 0.75 ms of CPU
     * per MiB of 1 KB values. 128 KB keeps one batch near 0.1 ms even where
     * the scan's yield checks would not apply, is large enough for an NVMe
     * device to deliver its sequential throughput, and reaches the I/O rate
     * limiter as 32 units of 4 KB instead of 256, which a burst allowance of
     * a few milliseconds covers.
     */
    static constexpr uint64_t kValueGcReadBytes = 128 * 1024;

    /**
     * @brief Data-page GC: collect the under-used value files of a partition
     * in the separated layout.
     *
     * Reads each victim file front to back, relocates the entries a key page
     * still points to into new data pages at the tail of the data stream, and
     * rewrites the key pages that held them. A victim whose live bytes are
     * all found leaves the live table; file GC then deletes it. Does NOT call
     * UpdateMeta or RunFileGc, like the other passes.
     *
     * @param max_files The most victims to collect, those with the least live
     * data first; 0 for no limit.
     * @param[out] more_files Whether it stopped at the limit while the
     * partition is still over the threshold.
     */
    KvError DoCompactValueFiles(uint32_t max_files, bool &more_files);

    /**
     * @brief Whether a key page still points at an entry of the data stream.
     * @param key Key of the entry.
     * @param position Position of the data page that holds the entry.
     * @param[out] ptr The key page's pointer, when the entry is live.
     * @param[out] live Whether the key page points at @p position for @p key.
     */
    KvError FindLivePointer(std::string_view key,
                            FilePageId position,
                            ValuePointer &ptr,
                            bool &live);

    /// A live entry read from a victim, waiting to be packed into a new page.
    struct GcEntry
    {
        std::string key_;
        std::string value_;  ///< The value as stored (not decompressed).
        uint64_t ts_{0};
        uint64_t expire_ts_{0};
        compression::CompressionType compression_{
            compression::CompressionType::None};
        FilePageId old_position_{0};  ///< Data page it was read from.
    };

    /**
     * @brief Pack waiting entries into new data pages, sorted by key inside
     * each page, and record where each entry went.
     * @param[in,out] pending The waiting entries; packed ones are removed.
     * @param final When false, entries that do not fill a page stay waiting
     * for the next read batch. When true, they are written as a last page.
     */
    KvError PackRelocatedEntries(std::vector<GcEntry> &pending, bool final);

    /**
     * @brief Copy a live overflow value to the tail of the data stream.
     *
     * The entry is appended again as an overflow entry that starts a data
     * page of its own, and the value is copied from the old continuation
     * pages into new ones one read batch at a time.
     *
     * @param key Key of the entry.
     * @param head_field Value field of the old entry: the length of the
     * whole value followed by its first bytes.
     * @param ts Timestamp of the entry.
     * @param expire_ts Expire timestamp of the entry.
     * @param compression_kind Compression of the stored value.
     * @param old_ptr The key page's pointer to the old entry.
     */
    KvError RelocateOverflowValue(std::string_view key,
                                  std::string_view head_field,
                                  uint64_t ts,
                                  uint64_t expire_ts,
                                  compression::CompressionType compression_kind,
                                  const ValuePointer &old_ptr);

    /**
     * @brief Record that an entry was copied, for the key-page rewrite.
     * @param key Key of the entry.
     * @param old_position Data page the entry was copied from.
     * @param new_ptr Pointer to the copy.
     */
    void AddRelocation(std::string_view key,
                       FilePageId old_position,
                       const ValuePointer &new_ptr);

    /**
     * @brief Double the capacity of relocations_ without holding the thread.
     *
     * A round collects tens of thousands of records, more than a hundred
     * thousand when values are small. A vector that grows by itself moves
     * all of them in one stretch (measured: about 1.4 ms each time, four
     * times a round). This moves them a few at a time and polls MaybeYield().
     */
    void GrowRelocations();

    /**
     * @brief Empty relocations_ a few records at a time, polling
     * MaybeYield(): destroying a round's records at once is a stretch of
     * about a millisecond.
     */
    void ClearRelocations();

    /**
     * @brief Count a read of the data stream by data-page GC: its bytes, and
     * of them the bytes in files that are not victims of the round.
     * @param position First position read.
     * @param page_cnt Number of consecutive pages read.
     */
    void CountGcValueRead(FilePageId position, uint32_t page_cnt);

    /// The relocation batch of the current round; see relocating_.
    std::vector<WriteDataEntry> relocations_;
    /// The victims the current round selected (for CountGcValueRead).
    absl::flat_hash_set<FileId> gc_victims_;
    /// Live bytes found so far in each value file by the current round.
    std::map<FileId, uint64_t> gc_found_;
    /// Read buffer of the victim scan.
    DirectIoBuffer gc_scan_buf_;
    /// Read buffer for the continuation pages of a value being copied.
    DirectIoBuffer gc_value_buf_;
};
}  // namespace eloqstore
