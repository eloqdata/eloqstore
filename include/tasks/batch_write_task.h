#pragma once

#include <span>
#include <string_view>
#include <utility>

#include "storage/data_page_builder.h"
#include "storage/index_page_builder.h"
#include "tasks/write_task.h"
#include "write_tree_stack.h"

namespace eloqstore
{

class BatchWriteTask : public WriteTask
{
public:
    BatchWriteTask();
    TaskType Type() const override
    {
        return TaskType::BatchWrite;
    }
    void Reset(const TableIdent &tbl_id) override;
    void Abort() override;

    void SetBatch(std::span<WriteDataEntry> entries);

    /**
     * @brief Applies the batch, then queues a TTL cleanup if one is due.
     * @param expiry_clock The time by which entries have expired
     * (BatchWriteRequest::expiry_clock_).
     */
    KvError Apply(uint64_t expiry_clock);

    KvError Truncate(std::string_view trunc_pos);

    /**
     * @brief Deletes the keys that have expired, which the TTL tree lists.
     * @param expiry_clock The time by which entries have expired
     * (BatchWriteRequest::expiry_clock_).
     */
    KvError CleanExpiredKeys(uint64_t expiry_clock);

    KvError Drop();

    /**
     * @brief Apply a key log to the tree a manifest maps (see docs/design/
     * key_log.md, "Opening a partition"). Every page this makes stays in
     * memory.
     *
     * This task object has no coroutine of its own: the task that opens the
     * partition calls it, and it is that task that yields and does the I/O.
     *
     * @param tbl_id The partition.
     * @param[in,out] cow_meta The partition's root as the manifest has it.
     * Its mapper is a copy that this task may change, registered with the
     * partition's root, and old_mapping_ is the original. Receives the root
     * with the log applied.
     * @param changes The changes to the main tree, one per key, in key order.
     * @param ttl_changes The changes to the TTL tree, likewise.
     * @return OutOfMem if the pages do not fit in the cache, or the error of
     * reading a page.
     */
    KvError ReplayKeyLog(const TableIdent &tbl_id,
                         CowRootMeta &cow_meta,
                         std::span<WriteDataEntry> changes,
                         std::span<WriteDataEntry> ttl_changes);

protected:
    /**
     * @brief Merges the batch into a tree. Data-page GC (BackgroundWrite) also
     * rewrites the key pages of the entries it relocates with it.
     * @param[in,out] root_id The root of the tree.
     * @param update_ttl Whether to collect the changes to the TTL tree.
     * @param now_ms The time by which entries have expired, in milliseconds; 0
     * if none has. The TTL tree's own entries never expire.
     */
    KvError ApplyBatch(PageId &root_id, bool update_ttl, uint64_t now_ms);
    KvError ApplyTTLBatch();
    KvError ApplyOnePage(size_t &cidx, uint64_t now_ms);

    KvError LoadApplyingPage(PageId page_id);
    std::pair<MemCachedPage::Handle, KvError> Pop();

    KvError FinishIndexPage(MemCachedPage::Handle &prev_handle,
                            std::string &prev_key,
                            PageId &prev_page_id,
                            std::string cur_page_key);
    KvError FlushIndexPage(MemCachedPage::Handle &new_page,
                           std::string idx_page_key,
                           PageId page_id,
                           bool split);
    /**
     * @brief Finish the page in data_page_builder_ and pass it to the leaf
     * link list.
     *
     * A page that carries the id of the leaf being rewritten replaces that
     * leaf. A page with no id is a further page of a split: it gets a new
     * id, is linked after the page before it and is added to the parent.
     *
     * @param page_key Separator of the page in its parent.
     * @param page_id Id of the leaf this page replaces, or MaxPageId for a
     * further page of a split.
     * @param whole_leaf Whether the page is all that is left of the leaf
     * being rewritten, that is, the leaf was not split. Only such a page is
     * combined with its left neighbour when it is short (see
     * CombineWithLeftPage).
     */
    KvError FinishDataPage(std::string page_key,
                           PageId page_id,
                           bool whole_leaf = false);

    /**
     * @brief Combine a key page that the batch left short with its left
     * neighbour (separated layout).
     *
     * Called for a rewritten page shorter than a quarter of the page size.
     * The left neighbour is the page before the leaf being rewritten
     * (applying_page_) in the link list. Then:
     *  - if both fit in three quarters of a page, the page's entries move
     *    into the left neighbour and the page is removed from the tree, the
     *    way a page with no entries is;
     *  - if the left neighbour is longer than three quarters, entries move
     *    from it into the page until the two are about equal, and the page's
     *    separator in the parent is replaced;
     *  - otherwise nothing changes.
     *
     * Nothing changes either when the left neighbour is not a child of the
     * index page on top of the stack: moving entries between children of
     * different index pages would need a separator in an upper level to
     * change.
     *
     * The left neighbour is read from the cache when the batch has not
     * touched it, and it is rewritten only if it changes.
     *
     * @param[in,out] page The rewritten page: its new contents and the id of
     * the leaf it replaces; its links are not set yet. When the two pages
     * are evened out it receives the entries moved from the left neighbour.
     * @param page_key Separator of the page in its parent.
     * @param[out] removed Whether the page's entries moved into the left
     * neighbour and the page was removed. The caller must not write @p page
     * then.
     * @return The error of reading a neighbour, or KvError::NoError.
     */
    KvError CombineWithLeftPage(DataPage &page,
                                const std::string &page_key,
                                bool &removed);

    /**
     * @brief Balance two adjacent data pages by transferring data regions from
     * the previous page to the current page.
     * @param prev_page The previous page is expected to be larger than the
     * current page, and will be modified in-place.
     * @param cur_page The current page before redistributing.
     * @return The current page after redistributing.
     */
    Page Redistribute(DataPage &prev_page, std::string_view cur_page);
    std::string_view Redistribute(MemCachedPage::Handle &prev_handle,
                                  std::string_view cur_page,
                                  std::string &cur_page_key);

    /**
     * @brief Pops up the index stack such that the top index entry contains the
     * search key.
     *
     * @param search_key
     */
    KvError SeekStack(std::string_view search_key);
    std::pair<uint32_t, KvError> Seek(std::string_view key);
    /**
     * @brief Calculates the left boundary of the data page or the top index
     * page in the stack.
     *
     * @param is_data_page
     * @return std::string_view
     */
    std::string_view LeftBound(bool is_data_page);

    /**
     * @brief Calculates the right boundary of the data page or the top index
     * page in the stack.
     *
     * @param is_data_page
     * @return std::string
     */
    std::string RightBound(bool is_data_page);

    std::span<WriteDataEntry> data_batch_;
    DataPage applying_page_;
    /**
     * @brief Batch of updates that need to be applied on the TTL tree.
     */
    std::vector<WriteDataEntry> ttl_batch_;
    bool do_update_ttl_{};
    inline void UpdateTTL(uint64_t expire_ts, std::string_view key, WriteOp op);

    std::vector<std::unique_ptr<IndexStackEntry>> stack_;
    IndexPageBuilder idx_page_builder_;
    DataPageBuilder data_page_builder_;
    /// Builder of the open data page of the value files (separated layout).
    DataPageBuilder value_page_builder_;
    /// Position of the open data page of the value files; valid while
    /// value_page_open_ is set.
    FilePageId value_page_pos_{0};
    /// Whether a data page of the value files is being filled.
    bool value_page_open_{false};
    /// The encoded pointer to the entry AppendValueEntry last appended.
    std::string value_pointer_;
    /**
     * @brief Whether the batch being applied is a relocation batch of
     * data-page GC (separated layout).
     *
     * Each entry of such a batch names a key whose entry GC copied to a new
     * place: `val_` is the encoded pointer to the copy and `timestamp_` holds
     * the position of the data page the entry was copied from. The merge
     * condition is identity, not timestamp: the key entry is re-pointed only
     * if it still points at that position, and it keeps its own timestamp
     * and expire time. A key that is missing or points elsewhere is left as
     * it is.
     */
    bool relocating_{false};
    /**
     * @brief Whether a leaf that the batch leaves short is combined with its
     * left neighbour (see CombineWithLeftPage).
     *
     * Set by ApplyBatch for each tree it applies a batch to: true for the
     * main tree of a partition in the separated layout, whose leaves are key
     * pages. The TTL tree and the classic layout keep the classic rule, by
     * which a leaf is removed only when it has no entry left.
     */
    bool merge_short_pages_{false};
    std::string overflow_ptrs_;

    /**
     * @brief To maintain the double link list between bottom data pages, we
     * keep at most three adjacent data pages in memory. [1] is the page
     * ApplyOnePage currently writing to, [0] is the previous page of [1], and
     * [2] is the next page of [1].
     */
    DataPage leaf_triple_[3];
    /**
     * @brief Get triple element at position idx.
     *
     * @param idx The element position, can be 0, 1 or 2.
     */
    DataPage *TripleElement(uint8_t idx);
    /**
     * @brief Load leaf data page from disk to leaf_triple_[idx].
     *
     * @param idx The element position, can be 0 or 2.
     */
    KvError LoadTripleElement(uint8_t idx, PageId page_id);

    /**
     * @brief Update element in leaf link list. Replace the old page at
     * applying_page_ with new page. The new page is the first page generated by
     * ApplyOnePage.
     *
     * @param page The new page.
     * @param old_fp File page id of the old page.
     */
    void LeafLinkUpdate(DataPage &&page);
    /**
     * @brief Insert new page into leaf link list.
     *
     * @param page The new page.
     */
    KvError LeafLinkInsert(DataPage &&page);
    /**
     * @brief Delete the old data page at applying_page_ from leaf link list.
     */
    KvError LeafLinkDelete();
    KvError ShiftLeafLink();

    KvError DeleteTree(PageId page_id, bool update_prev);
    KvError DeleteDataPage(PageId page_id, bool update_prev);

    /**
     * @brief Split and write overflow value into multiple pages.
     * @return overflow_ptrs_ store the encoded overflow pointers.
     */
    KvError WriteOverflowValue(std::string_view value);
    /**
     * @brief Delete overflow value.
     * @param encoded_ptrs The encoded overflow pointers.
     */
    KvError DelOverflowValue(std::string_view encoded_ptrs);

    /**
     * @brief Release whatever a leaf entry's value holds outside the leaf,
     * when the entry is replaced, deleted, expired or truncated.
     *
     * A normal value holds nothing. An overflow value frees its overflow
     * pages and a very large value frees its segments. A pointer (separated
     * layout) stops counting its entry as live in the file live table; that
     * is arithmetic on the pointer and reads nothing.
     *
     * @param kind Kind of the value being retired.
     * @param value The entry's value bytes, in the form @p kind names.
     * @return KvError::Corrupted for a pointer in a classic partition or a
     * malformed pointer. Otherwise the error of the release, or
     * KvError::NoError.
     */
    KvError RetireValue(ValueKind kind, std::string_view value);

    /// Whether the partition being written is in the separated layout.
    bool Separated() const
    {
        return cow_meta_.data_stream_ != nullptr;
    }

    /**
     * @brief Append the entry of a new value to the partition's data stream
     * (separated layout) and leave the pointer to it in value_pointer_.
     *
     * The entry goes into the open data page of the value files. When the
     * page is full it is written and a new one is started. A value that does
     * not fit in an empty page becomes an overflow entry: the last entry of
     * its page, continued in the continuation pages written right after it.
     * The entry is counted as live in the file live table.
     *
     * Entries must be appended in key order within one batch, which is the
     * order the leaf merge produces them in.
     *
     * @param key Key of the entry.
     * @param value The value as it is to be stored (after compression). Must
     * not be empty: an empty value stays in the key page.
     * @param ts Timestamp of the entry.
     * @param expire_ts Expire timestamp, or 0 for none.
     * @param compression_kind Compression of @p value.
     */
    KvError AppendValueEntry(std::string_view key,
                             std::string_view value,
                             uint64_t ts,
                             uint64_t expire_ts,
                             compression::CompressionType compression_kind);

    /**
     * @brief Write the open data page of the value files, if it holds any
     * entry, and close it. The last page of a batch is written partly filled.
     */
    KvError FinishValuePage();

    /**
     * @brief Count one overflow entry written to the data stream, by a batch
     * write or by GC relocation: the entry, its continuation pages, and
     * whether its pages are in more than one value file.
     * @param head_position Position of the data page that holds the entry.
     * @param continuation_pages Number of continuation pages after it.
     */
    void CountOverflowValue(FilePageId head_position,
                            uint64_t continuation_pages);

    /**
     * @brief Write a very large value to segment files.
     *
     * Dispatches on `entry.large_val_`'s active variant:
     *  - `IoStringBuffer`: derives per-segment ptrs / buf_indices from the
     *    fragments and forwards to WriteLargeValueSegments.
     *  - `std::pair<const char *, size_t>` (pinned): splits the contiguous
     *    range into K = ceil(size / segment_size) segment-sized chunks,
     *    looks up the shared buf_index once via AsyncIoManager::
     *    BufIndexForAddress, and forwards.
     *
     * On both arms, `entry.val_` is passed as the metadata blob -- empty
     * for legacy IoStringBuffer writes (the metadata trailer is omitted),
     * non-empty for KV Cache pinned writes that carry metadata.
     */
    KvError WriteLargeValue(const WriteDataEntry &entry);

    /**
     * @brief Shared core of WriteLargeValue: allocates K logical/physical
     * segment IDs, issues batched WriteSegments, and encodes the resulting
     * value content (including @p metadata) into `large_value_content_`.
     *
     * @param actual_length True byte length of the very large value.
     * @param ptrs Source pointers for each segment (size = K).
     * @param buf_indices io_uring buffer index per segment (size = K).
     * @param metadata Optional metadata blob to append in the encoded trailer.
     */
    KvError WriteLargeValueSegments(uint32_t actual_length,
                                    std::span<const char *> ptrs,
                                    std::span<const uint16_t> buf_indices,
                                    std::string_view metadata);
    /**
     * @brief Free logical segments for a deleted/overwritten large value.
     * @param encoded_content The encoded large value content from the data
     * page.
     */
    void DelLargeValue(std::string_view encoded_content);

    void EnsureSegmentMapper();

    std::string large_value_content_;

    /**
     * @brief Truncate the data page at page_id from the trunc_pos.
     * @return true if the page is empty after truncation.
     */
    std::pair<bool, KvError> TruncateDataPage(PageId page_id,
                                              std::string_view trunc_pos);
    std::pair<MemCachedPage::Handle, KvError> TruncateIndexPage(
        PageId page_id, std::string_view trunc_pos);

    static void AdvanceDataPageIter(DataPageIter &iter, bool &is_valid);
    static void AdvanceIndexPageIter(IndexPageIter &iter, bool &is_valid);
};

}  // namespace eloqstore
