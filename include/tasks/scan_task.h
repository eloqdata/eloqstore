#pragma once

#include <array>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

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
    KvError ResolveValue(std::string &value);
    uint64_t ExpireTs() const;
    uint64_t Timestamp() const;

    MappingSnapshot *Mapping() const;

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
    std::vector<IndexFrame> index_stack_;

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
