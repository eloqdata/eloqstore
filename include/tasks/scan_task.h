#pragma once

#include <array>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "direct_io_buffer.h"
#include "error.h"
#include "storage/data_page.h"
#include "storage/mem_cached_page.h"
#include "storage/root_meta.h"
#include "tasks/task.h"
#include "types.h"

namespace eloqstore
{
// Scan does not support very-large values (those stored in segment files via
// IoStringBuffer). Encountering such a row produces
// KvError::LargeValueUnsupported; callers must fetch those keys through
// ReadTask instead. See docs/zero_copy_read.md.
class ScanIterator
{
public:
    ~ScanIterator();
    ScanIterator(const TableIdent &tbl_id,
                 std::vector<DataPage> &prefetched_pages,
                 std::vector<Page> &read_pages,
                 size_t prefetch_pages = kDefaultScanPrefetchPageCount);
    KvError Seek(std::string_view key, bool ttl = false);
    KvError Next();

    std::string_view Key() const;
    /**
     * @brief Kind of the current entry's value.
     * @return The kind decoded from the entry.
     */
    ValueKind Kind() const;
    /**
     * @brief The value of the current entry.
     *
     * For a pointer entry (separated layout) the data page it points to is
     * needed. The first such entry of a stretch reads the data pages of the
     * entries that follow it in its key page as well, all together and with
     * adjacent pages as one range, so that the next calls find theirs
     * already read; see ReadAhead.
     * @param[out] value The value.
     * @param ahead_entries How many entries from the current one on the
     * caller will still ask for, at most; bounds what is read ahead.
     * @param ahead_bytes How many bytes of values the caller will still take,
     * at most.
     * @return KvError::LargeValueUnsupported for a very large value;
     * otherwise the error of the read, or KvError::NoError.
     */
    KvError ResolveValue(std::string &value,
                         size_t ahead_entries = 1,
                         size_t ahead_bytes = 0);
    uint64_t ExpireTs() const;
    uint64_t Timestamp() const;

    MappingSnapshot *Mapping() const;
    /**
     * @brief Tell the iterator where the scan ends, so that it reads no data
     * page ahead for an entry past that key. Without it the read-ahead is
     * bounded only by the limits passed to ResolveValue: a scan of a short
     * key range with no entry limit would read the data pages of the rest
     * of the key page.
     * @param end_key The end of the scan; empty for no end. The bytes must
     * stay valid while the iterator is used.
     * @param inclusive Whether an entry with this key is part of the scan.
     */
    void SetEndKey(std::string_view end_key, bool inclusive)
    {
        end_key_ = end_key;
        end_inclusive_ = inclusive;
    }
    /**
     * @brief Whether the partition is in the separated layout. Known once
     * Seek has found the partition's root.
     * @return true for a separated partition.
     */
    bool Separated() const
    {
        return separated_;
    }

private:
    struct IndexFrame
    {
        IndexFrame(MemCachedPage::Handle handle_in, IndexPageIter iter_in)
            : iter(std::move(iter_in)), handle(std::move(handle_in))
        {
        }

        IndexPageIter iter;
        MemCachedPage::Handle handle;
    };

    const TableIdent tbl_id_;
    size_t prefetch_page_num_;
    PageId root_id_{MaxPageId};
    RootMetaMgr::Handle root_handle_{};
    MappingSnapshot::Ref mapping_;
    DataPage data_page_;
    DataPageIter iter_;
    std::vector<DataPage> *prefetched_pages_;
    std::vector<Page> *read_pages_;
    std::array<PageId, max_read_pages_batch> prefetched_leaf_ids_{};
    std::array<FilePageId, max_read_pages_batch> prefetched_file_page_ids_{};
    size_t prefetched_offset_{0};
    size_t prefetched_count_{0};
    const compression::DictCompression *compression_{nullptr};
    /// Whether the partition is in the separated layout; set by Seek.
    bool separated_{false};
    /// Whether the scan walks the TTL tree; set by Seek.
    bool ttl_{false};
    std::vector<IndexFrame> index_stack_;

    /** Most data pages read ahead for one stretch of entries. */
    static constexpr size_t kReadAheadPages = 128;
    /**
     * Positions of the data pages read ahead, ascending. The page at
     * read_ahead_positions_[i] is the i-th page of read_ahead_buf_.
     */
    std::vector<FilePageId> read_ahead_positions_;
    /** The data pages read ahead, one after the other. */
    DirectIoBuffer read_ahead_buf_;
    /** End of the scan (see SetEndKey); empty for no end. */
    std::string_view end_key_;
    /** Whether an entry whose key is end_key_ is part of the scan. */
    bool end_inclusive_{false};

    /**
     * @brief Read the data pages that the pointer entries from the current
     * one on point to, within the current key page.
     *
     * The distinct positions are sorted and adjacent ones merged into
     * ranges, and all ranges are read together. Right after a bulk load
     * neighbouring keys share data pages and most of them merge; after
     * random updates there is about one page per entry, but the reads no
     * longer wait for each other. Entries past the end of the scan
     * (SetEndKey) are not looked at.
     * @param ahead_entries Most entries to look at.
     * @param ahead_bytes Stop once the entries looked at hold this many
     * bytes; 0 for no bound.
     * @return The error of the read, or KvError::NoError.
     */
    KvError ReadAhead(size_t ahead_entries, size_t ahead_bytes);
    /**
     * @brief The data page at a position, if it was read ahead.
     * @param position Position in the data stream.
     * @return The page, or null.
     */
    const char *ReadAheadPage(FilePageId position) const;

    void ResetPrefetchState();
    void ClearIndexStack();
    KvError BuildIndexStack(std::string_view key);
    KvError AdvanceToNextLeaf();
    KvError PrefetchFromStack();
    KvError ConsumePrefetchedPage();
    KvError LoadNextDataPage();
};

class ScanRequest;
class ScanTask : public KvTask
{
public:
    ScanTask() = default;

    KvError Scan();
    TaskType Type() const override
    {
        return TaskType::Scan;
    }

private:
    // Pooled buffer to avoid repeated allocation in ScanIterator.
    std::vector<DataPage> prefetched_pages_;
    std::vector<Page> read_pages_;
};
}  // namespace eloqstore
