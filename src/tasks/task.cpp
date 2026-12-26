#include "tasks/task.h"

#include <gflags/gflags.h>
#include <glog/logging.h>

#include <algorithm>
#include <cassert>
#include <cstring>
#include <string>
#include <utility>

#include "coding.h"
#include "compression.h"
#include "direct_io_buffer.h"
#include "global_registered_memory.h"
#include "io_string_buffer.h"
#include "storage/data_stream.h"
#include "storage/page_manager.h"
#include "storage/page_mapper.h"
#include "storage/shard.h"

namespace eloqstore
{
// eloqstore_yield_budget_us is DEFINE_uint64'd in shard.cpp inside namespace
// eloqstore. The DECLARE must share that namespace: gflags exports
// FLAGS_<name> relative to the enclosing namespace, so declaring it elsewhere
// references a different symbol and fails to link.
DECLARE_uint64(eloqstore_yield_budget_us);

void KvTask::Yield()
{
    // Check if we're in a valid coroutine context (running_ should be set to
    // this task) If not, we're being called from external thread context (e.g.,
    // ProcessPendingRetries) and main_ might be invalid. This is a programming
    // error.
    CHECK(shard != nullptr) << "Yield() called with shard null";
    CHECK(shard->running_ == this)
        << "Yield() called outside coroutine context. running_="
        << shard->running_ << ", KvTask=" << this
        << ". Yield() must only be called from within a coroutine.";
    shard->main_ = shard->main_.resume();
}

void KvTask::YieldToLowPQ()
{
    shard->low_priority_ready_tasks_.Enqueue(this);
    shard->main_ = shard->main_.resume();
}

void KvTask::YieldToNextRound()
{
    (IsBackground() ? shard->background_ready_tasks_ : shard->next_round_tasks_)
        .Enqueue(this);
    shard->main_ = shard->main_.resume();
}

void KvTask::Resume()
{
    // Resume the task only if it is blocked.
    if (status_ != TaskStatus::Ongoing)
    {
        assert(status_ == TaskStatus::Blocked ||
               status_ == TaskStatus::BlockedIO ||
               Type() == TaskType::EvictFile || Type() == TaskType::Prewarm);
        status_ = TaskStatus::Ongoing;
        shard->EnqueueReady(this);
    }
}

int KvTask::WaitIoResult()
{
    assert(inflight_io_ > 0);
    WaitIo();
    return io_res_;
}

void KvTask::WaitIo()
{
    while (inflight_io_ > 0)
    {
        status_ = TaskStatus::BlockedIO;
        Yield();
    }
}

void KvTask::FinishIo()
{
    assert(inflight_io_ > 0);
    inflight_io_--;
    switch (status_)
    {
    case TaskStatus::BlockedIO:
        if (inflight_io_ == 0)
        {
            Resume();
        }
        break;
    default:
        break;
    }
}

std::pair<Page, KvError> LoadPage(const TableIdent &tbl_id,
                                  FilePageId file_page_id)
{
    assert(file_page_id != MaxFilePageId);
    auto [page, err] = IoMgr()->ReadPage(tbl_id, file_page_id, Page(true));
    if (__builtin_expect(err != KvError::NoError, 0))
    {
        return {Page(false), err};
    }
    return {std::move(page), KvError::NoError};
}

std::pair<DataPage, KvError> LoadDataPageStorage(const TableIdent &tbl_id,
                                                 PageId page_id,
                                                 FilePageId file_page_id)
{
    auto [page, err] = LoadPage(tbl_id, file_page_id);
    if (__builtin_expect(err != KvError::NoError, 0))
    {
        return {DataPage(), err};
    }
    return {DataPage(page_id, std::move(page)), KvError::NoError};
}

bool UseLeafCache(bool separated)
{
    return separated || Options()->enable_data_page_cache;
}

namespace
{
/**
 * @brief Count a hit or a miss of the leaf cache for the path the running
 * task is on: batch write, compaction, or read (reads, floors and scans).
 * @param hit Whether the leaf was found in the cache.
 */
void CountLeafCache(bool hit)
{
    const KvTask *task = ThdTask();
    const TaskType type = task != nullptr ? task->Type() : TaskType::Read;
    KvSeparationStats::Field field;
    switch (type)
    {
    case TaskType::BatchWrite:
        field = hit ? KvSeparationStats::kKeyPageHitsWrite
                    : KvSeparationStats::kKeyPageMissesWrite;
        break;
    case TaskType::BackgroundWrite:
        field = hit ? KvSeparationStats::kKeyPageHitsGc
                    : KvSeparationStats::kKeyPageMissesGc;
        break;
    default:
        field = hit ? KvSeparationStats::kKeyPageHitsRead
                    : KvSeparationStats::kKeyPageMissesRead;
        break;
    }
    shard->KvSepCounters().Add(field);
}
}  // namespace

std::pair<DataPage, KvError> LoadDataPage(MappingSnapshot *mapping,
                                          PageId page_id,
                                          bool use_cache)
{
    if (!use_cache)
    {
        return LoadDataPageStorage(
            *mapping->tbl_ident_, page_id, mapping->ToFilePage(page_id));
    }
    PageManager *mgr = shard->IndexManager();
    {
        // Peek for hit/miss accounting without affecting LRU order; FindPage
        // below handles real loading and promotion.
        MemCachedPage::Handle peek = mapping->GetSwizzlingHandle(page_id);
        if (peek && !peek->IsDetached())
        {
            mgr->IncrDataCacheHit();
            CountLeafCache(true);
        }
        else
        {
            mgr->IncrDataCacheMiss();
            CountLeafCache(false);
        }
    }
    auto [handle, err] = mgr->FindPage(mapping, page_id);
    if (__builtin_expect(err != KvError::NoError, 0))
    {
        return {DataPage(), err};
    }
    return {DataPage(page_id, handle.Release()), KvError::NoError};
}

std::pair<DataPage, KvError> LoadDataPageForUpdate(MappingSnapshot *mapping,
                                                   PageId page_id,
                                                   bool use_cache)
{
    if (use_cache)
    {
        // Fast path: if the page is already cached and loaded, copy its
        // bytes into a fresh owned buffer. Bypass FindPage() so we don't
        // bump the page to MRU -- the writer is about to obsolete this
        // PageId via CoW, and promoting it would only delay its eviction.
        MemCachedPage::Handle handle = mapping->GetSwizzlingHandle(page_id);
        if (handle && !handle->IsDetached())
        {
            shard->IndexManager()->IncrDataCacheHit();
            CountLeafCache(true);
            Page fresh(true);
            std::memcpy(
                fresh.Ptr(), handle->PagePtr(), Options()->data_page_size);
            return {DataPage(page_id, std::move(fresh)), KvError::NoError};
        }
        // Either a true miss or a concurrent in-flight load: fall through
        // to a direct storage read. Don't allocate a cache slot for a page
        // that's about to be overwritten.
        shard->IndexManager()->IncrDataCacheMiss();
        CountLeafCache(false);
    }
    return LoadDataPageStorage(
        *mapping->tbl_ident_, page_id, mapping->ToFilePage(page_id));
}

std::pair<OverflowPage, KvError> LoadOverflowPage(const TableIdent &tbl_id,
                                                  PageId page_id,
                                                  FilePageId file_page_id)
{
    auto [page, err] = LoadPage(tbl_id, file_page_id);
    if (__builtin_expect(err != KvError::NoError, 0))
    {
        return {OverflowPage(), err};
    }
    return {OverflowPage(page_id, std::move(page)), KvError::NoError};
}

KvError GetOverflowValue(const TableIdent &tbl_id,
                         const MappingSnapshot *mapping,
                         std::string_view encoded_ptrs,
                         std::string &value)
{
    std::array<FilePageId, max_overflow_pointers> ids_buf;
    // Decode and convert overflow pointers (logical) to file page ids.
    auto to_file_page_ids =
        [&](std::string_view encoded_ptrs) -> std::span<FilePageId>
    {
        uint8_t n = DecodeOverflowPointers(encoded_ptrs, ids_buf, mapping);
        return {ids_buf.data(), n};
    };

    std::span<FilePageId> page_ids = to_file_page_ids(encoded_ptrs);
    std::vector<Page> pages;
    value.clear();
    value.reserve(page_ids.size() * OverflowPage::Capacity(Options(), false));
    while (!page_ids.empty())
    {
        KvError err = IoMgr()->ReadPages(tbl_id, page_ids, pages);
        if (err != KvError::NoError)
        {
            return err;
        }
        uint8_t i = 0;
        for (Page &pg : pages)
        {
            OverflowPage page(MaxPageId, std::move(pg));
            value.append(page.GetValue());
            if (++i == pages.size())
            {
                encoded_ptrs = page.GetEncodedPointers(Options());
                page_ids = to_file_page_ids(encoded_ptrs);
            }
        }
    }

    return KvError::NoError;
}

KvError GetLargeValue(const TableIdent &tbl_id,
                      const MappingSnapshot *seg_mapping,
                      std::string_view encoded_content,
                      IoStringBuffer &large_value,
                      GlobalRegisteredMemory *global_mem,
                      uint16_t reg_mem_index_base,
                      std::function<void()> yield)
{
    assert(seg_mapping != nullptr);
    assert(global_mem != nullptr);

    auto header =
        DecodeLargeValueHeader(encoded_content, Options()->segment_size);
    if (!header || header->num_segments == 0)
    {
        return KvError::Corrupted;
    }
    const uint32_t actual_length = header->actual_length;
    const uint32_t num_segments = header->num_segments;
    std::vector<PageId> segment_ids(num_segments);
    if (!DecodeLargeValueContent(encoded_content, *header, segment_ids))
    {
        return KvError::Corrupted;
    }

    // Resolve logical segment IDs to physical file segment IDs.
    std::vector<FilePageId> physical_ids(num_segments);
    for (uint32_t i = 0; i < num_segments; ++i)
    {
        physical_ids[i] = seg_mapping->ToFilePage(segment_ids[i]);
    }

    // Allocate memory segments and build IoStringBuffer.
    for (uint32_t i = 0; i < num_segments; ++i)
    {
        auto [ptr, chunk_index] = global_mem->GetSegment(yield);
        uint16_t buf_index =
            reg_mem_index_base + static_cast<uint16_t>(chunk_index);
        large_value.Append({ptr, buf_index});
    }
    large_value.SetSize(actual_length);

    // Read segments in batches.
    const auto &fragments = large_value.Fragments();
    for (uint32_t offset = 0; offset < num_segments;
         offset += max_segments_batch)
    {
        uint32_t batch_size =
            std::min(uint32_t(max_segments_batch), num_segments - offset);
        std::array<FilePageId, max_segments_batch> batch_fp_ids;
        std::array<char *, max_segments_batch> batch_ptrs;
        std::array<uint16_t, max_segments_batch> batch_buf_indices;
        for (uint32_t i = 0; i < batch_size; ++i)
        {
            batch_fp_ids[i] = physical_ids[offset + i];
            batch_ptrs[i] = fragments[offset + i].data_;
            batch_buf_indices[i] = fragments[offset + i].buf_index_;
        }
        KvError err =
            IoMgr()->ReadSegments(tbl_id,
                                  {batch_fp_ids.data(), batch_size},
                                  {batch_ptrs.data(), batch_size},
                                  {batch_buf_indices.data(), batch_size});
        if (err != KvError::NoError)
        {
            large_value.Recycle(global_mem, reg_mem_index_base);
            return err;
        }
    }
    return KvError::NoError;
}

KvError GetLargeValueContiguous(const TableIdent &tbl_id,
                                const MappingSnapshot *seg_mapping,
                                std::string_view encoded_content,
                                char *dst,
                                size_t dst_size,
                                AsyncIoManager *io_mgr)
{
    assert(seg_mapping != nullptr);
    assert(io_mgr != nullptr);
    assert(dst != nullptr);

    const uint32_t segment_size = Options()->segment_size;
    auto header = DecodeLargeValueHeader(encoded_content, segment_size);
    if (!header || header->num_segments == 0)
    {
        return KvError::Corrupted;
    }
    const uint32_t num_segments = header->num_segments;
    std::vector<PageId> segment_ids(num_segments);
    if (!DecodeLargeValueContent(encoded_content, *header, segment_ids))
    {
        return KvError::Corrupted;
    }

    // dst_size must hold all-but-last segments fully and a 4 KiB-aligned
    // tail. The tail size can be smaller than segment_size: the final
    // ReadSegments request is issued with that smaller size, so the bytes
    // past dst_size are never touched.
    const size_t prefix_bytes =
        static_cast<size_t>(num_segments - 1) * segment_size;
    if (dst_size <= prefix_bytes ||
        dst_size > static_cast<size_t>(num_segments) * segment_size)
    {
        return KvError::InvalidArgs;
    }
    const uint32_t tail_bytes = static_cast<uint32_t>(dst_size - prefix_bytes);
    if ((tail_bytes & (4096u - 1u)) != 0)
    {
        return KvError::InvalidArgs;
    }

    // Single chunk per read is guaranteed by the caller: one
    // BufIndexForAddress lookup at the base, reused for every segment.
    const uint16_t buf_index = io_mgr->BufIndexForAddress(dst);
    if (buf_index == std::numeric_limits<uint16_t>::max())
    {
        return KvError::InvalidArgs;
    }
    assert(io_mgr->BufIndexForAddress(dst + dst_size - 1) == buf_index);

    std::vector<FilePageId> physical_ids(num_segments);
    for (uint32_t i = 0; i < num_segments; ++i)
    {
        physical_ids[i] = seg_mapping->ToFilePage(segment_ids[i]);
    }

    for (uint32_t offset = 0; offset < num_segments;
         offset += max_segments_batch)
    {
        const uint32_t batch_size = std::min(
            static_cast<uint32_t>(max_segments_batch), num_segments - offset);
        std::array<FilePageId, max_segments_batch> batch_fp_ids;
        std::array<char *, max_segments_batch> batch_ptrs;
        std::array<uint16_t, max_segments_batch> batch_buf_indices;
        for (uint32_t i = 0; i < batch_size; ++i)
        {
            batch_fp_ids[i] = physical_ids[offset + i];
            batch_ptrs[i] = dst + (offset + i) * segment_size;
            batch_buf_indices[i] = buf_index;
        }
        // Only the batch that contains the final segment can ride a partial
        // tail; pass tail_size = 0 (full reads) on every other batch.
        const bool is_last_batch = (offset + batch_size == num_segments);
        const uint32_t tail_size_arg =
            (is_last_batch && tail_bytes != segment_size) ? tail_bytes : 0;
        KvError err =
            io_mgr->ReadSegments(tbl_id,
                                 {batch_fp_ids.data(), batch_size},
                                 {batch_ptrs.data(), batch_size},
                                 {batch_buf_indices.data(), batch_size},
                                 tail_size_arg);
        if (err != KvError::NoError)
        {
            return err;
        }
    }
    return KvError::NoError;
}

KvError ResolveValueOrMetadata(const TableIdent &tbl_id,
                               MappingSnapshot *mapping,
                               DataPageIter &iter,
                               std::string &value,
                               const compression::DictCompression *compression,
                               bool extract_metadata,
                               bool separated)
{
    const ValueKind kind = iter.Kind();
    if (kind == ValueKind::Pointer)
    {
        if (!separated)
        {
            // A classic partition never writes a pointer.
            LOG(ERROR) << "pointer entry in classic partition " << tbl_id;
            return KvError::Corrupted;
        }
        return ReadPointedValue(
            tbl_id, iter.Key(), iter.Value(), value, compression);
    }
    if (kind == ValueKind::VeryLarge)
    {
        // Large entry: write the metadata trailer (or clear when absent).
        // The K segment IDs are parsed but discarded -- the caller fetches
        // the value bytes via GetLargeValue / GetLargeValueContiguous.
        if (!extract_metadata)
        {
            value.clear();
            return KvError::NoError;
        }
        auto header =
            DecodeLargeValueHeader(iter.Value(), Options()->segment_size);
        if (!header || header->num_segments == 0)
        {
            return KvError::Corrupted;
        }
        if (header->metadata_length == 0)
        {
            value.clear();
            return KvError::NoError;
        }
        if (!DecodeLargeValueContent(
                iter.Value(), *header, /*segment_ids=*/{}, &value))
        {
            return KvError::Corrupted;
        }
        return KvError::NoError;
    }

    compression::CompressionType comp_type = iter.CompressionType();
    if (comp_type == compression::CompressionType::None)
    {
        if (kind == ValueKind::Overflow)
        {
            return GetOverflowValue(tbl_id, mapping, iter.Value(), value);
        }
        value.assign(iter.Value().data(), iter.Value().size());
        return KvError::NoError;
    }

    // Compressed case: obtain raw compressed bytes, then decompress into value.
    std::string_view raw_value;
    std::string overflow_storage;
    if (kind == ValueKind::Overflow)
    {
        KvError err =
            GetOverflowValue(tbl_id, mapping, iter.Value(), overflow_storage);
        if (err != KvError::NoError)
        {
            return err;
        }
        raw_value = overflow_storage;
    }
    else
    {
        raw_value = iter.Value();
    }

    value.clear();
    bool ok = (comp_type == compression::CompressionType::Dictionary)
                  ? compression->Decompress(raw_value, value)
                  : compression::DecompressRaw(raw_value, value);
    return ok ? KvError::NoError : KvError::Corrupted;
}

KvError ReadPointedValue(const TableIdent &tbl_id,
                         std::string_view key,
                         std::string_view encoded_ptr,
                         std::string &value,
                         const compression::DictCompression *compression,
                         const char *head_page)
{
    ValuePointer ptr;
    if (!ValuePointer::Decode(encoded_ptr, ptr))
    {
        LOG(ERROR) << "malformed value pointer in " << tbl_id;
        return KvError::Corrupted;
    }
    const KvOptions *opts = Options();
    const uint32_t page_size = opts->data_page_size;

    // The data page that holds the entry. Data pages of a separated
    // partition are not cached, so this is a storage read unless the caller
    // has done it.
    Page page(head_page == nullptr);
    KvError err = KvError::NoError;
    if (head_page == nullptr)
    {
        err = IoMgr()->ReadValuePages(tbl_id, ptr.position_, 1, page.Ptr());
        CHECK_KV_ERR(err);
        head_page = page.Ptr();
    }
    if (TypeOfPage(head_page) != PageType::Data)
    {
        LOG(ERROR) << "value pointer of " << tbl_id << " names position "
                   << ptr.position_ << ", which is not a data page";
        return KvError::Corrupted;
    }
    DataPageIter iter(std::string_view(head_page, page_size), opts);
    if (!iter.Seek(key) || Comp()->Compare(iter.Key(), key) != 0)
    {
        LOG(ERROR) << "data page at position " << ptr.position_ << " of "
                   << tbl_id << " does not hold the key its pointer names";
        return KvError::Corrupted;
    }

    std::string_view raw_value;
    std::string overflow_storage;
    const uint64_t continuation_pages = ptr.ContinuationPages(page_size);
    if (iter.Kind() == ValueKind::Normal)
    {
        if (continuation_pages != 0)
        {
            return KvError::Corrupted;
        }
        raw_value = iter.Value();
    }
    else if (iter.Kind() == ValueKind::Overflow)
    {
        // The value field holds the length of the whole value, then its
        // first bytes. The rest is in the continuation pages that follow.
        std::string_view field = iter.Value();
        uint64_t total_len = 0;
        if (!GetVarint64(&field, &total_len) || field.size() > total_len)
        {
            return KvError::Corrupted;
        }
        const size_t payload_cap = page_size - continuation_payload_offset;
        uint64_t remaining = total_len - field.size();
        if ((remaining + payload_cap - 1) / payload_cap != continuation_pages)
        {
            LOG(ERROR) << "overflow entry at position " << ptr.position_
                       << " of " << tbl_id << " needs "
                       << (remaining + payload_cap - 1) / payload_cap
                       << " continuation pages, its pointer covers "
                       << continuation_pages;
            return KvError::Corrupted;
        }
        overflow_storage.reserve(total_len);
        overflow_storage.append(field.data(), field.size());

        // Read the continuation pages as ranges of bounded size, so the
        // buffer does not grow with the value.
        const uint32_t batch_pages = std::max<uint32_t>(
            1, static_cast<uint32_t>(opts->non_page_io_batch_size / page_size));
        DirectIoBuffer buffer;
        FilePageId position = ptr.position_ + 1;
        uint64_t pages_left = continuation_pages;
        while (pages_left > 0)
        {
            const uint32_t cnt = static_cast<uint32_t>(
                std::min<uint64_t>(pages_left, batch_pages));
            buffer.resize(static_cast<size_t>(cnt) * page_size);
            err = IoMgr()->ReadValuePages(tbl_id, position, cnt, buffer.data());
            CHECK_KV_ERR(err);
            for (uint32_t i = 0; i < cnt; ++i)
            {
                const char *p =
                    buffer.data() + static_cast<size_t>(i) * page_size;
                // Each continuation page names the data page that holds its
                // entry, so a wrong or stale position is never returned as
                // value bytes.
                if (TypeOfPage(p) != PageType::Continuation ||
                    DecodeFixed64(p + continuation_head_fp_offset) !=
                        ptr.position_)
                {
                    LOG(ERROR) << "page at position " << position + i << " of "
                               << tbl_id
                               << " is not a continuation page of the entry at "
                               << ptr.position_;
                    return KvError::Corrupted;
                }
                const size_t len = static_cast<size_t>(
                    std::min<uint64_t>(remaining, payload_cap));
                overflow_storage.append(p + continuation_payload_offset, len);
                remaining -= len;
            }
            position += cnt;
            pages_left -= cnt;
        }
        if (remaining != 0)
        {
            return KvError::Corrupted;
        }
        raw_value = overflow_storage;
    }
    else
    {
        // A data page of a value file holds normal and overflow entries only.
        return KvError::Corrupted;
    }

    switch (iter.CompressionType())
    {
    case compression::CompressionType::None:
        value.assign(raw_value.data(), raw_value.size());
        return KvError::NoError;
    case compression::CompressionType::Dictionary:
        value.clear();
        return compression->Decompress(raw_value, value) ? KvError::NoError
                                                         : KvError::Corrupted;
    case compression::CompressionType::Standalone:
        value.clear();
        return compression::DecompressRaw(raw_value, value)
                   ? KvError::NoError
                   : KvError::Corrupted;
    }
    return KvError::Corrupted;
}

uint8_t DecodeOverflowPointers(
    std::string_view encoded, std::span<PageId, max_overflow_pointers> pointers)
{
    assert(encoded.size() % sizeof(PageId) == 0);
    uint8_t n_ptrs = 0;
    while (!encoded.empty())
    {
        pointers[n_ptrs] = DecodeFixed32(encoded.data());
        encoded = encoded.substr(sizeof(PageId));
        n_ptrs++;
    }
    assert(n_ptrs <= max_overflow_pointers);
    return n_ptrs;
}

uint8_t DecodeOverflowPointers(
    std::string_view encoded,
    std::span<FilePageId, max_overflow_pointers> pointers,
    const MappingSnapshot *mapping)
{
    assert(encoded.size() % sizeof(PageId) == 0);
    uint8_t n_ptrs = 0;
    while (!encoded.empty())
    {
        PageId page_id = DecodeFixed32(encoded.data());
        pointers[n_ptrs] = mapping->ToFilePage(page_id);
        encoded = encoded.substr(sizeof(PageId));
        n_ptrs++;
    }
    assert(n_ptrs <= max_overflow_pointers);
    return n_ptrs;
}

void WaitingZone::Wait(KvTask *task)
{
    PushBack(task);
    task->status_ = TaskStatus::Blocked;
    task->Yield();
}

void WaitingZone::WakeOne()
{
    if (KvTask *task = PopFront(); task != nullptr)
    {
        assert(task->status_ == TaskStatus::Blocked);
        task->Resume();
    }
}

size_t WaitingZone::WakeN(size_t n)
{
    size_t woken = 0;
    while (woken < n)
    {
        KvTask *task = PopFront();
        if (task == nullptr)
        {
            break;  // No more tasks to wake.
        }
        assert(task->status_ == TaskStatus::Blocked);
        task->Resume();
        woken++;
    }
    return woken;
}

void WaitingZone::WakeAll()
{
    for (KvTask *task = head_; task != nullptr; task = task->next_)
    {
        assert(task->status_ == TaskStatus::Blocked);
        task->Resume();
    }
    head_ = tail_ = nullptr;  // Clear the waiting zone.
    // Note: WakeAll did not clear the next_ pointers of the tasks.
}

bool WaitingZone::Empty() const
{
    return head_ == nullptr;
}

void WaitingZone::PushBack(KvTask *task)
{
    task->next_ = nullptr;
    if (tail_ == nullptr)
    {
        assert(head_ == nullptr);
        head_ = tail_ = task;
    }
    else
    {
        assert(head_ != nullptr);
        tail_->next_ = task;
        tail_ = task;
    }
}

KvTask *WaitingZone::PopFront()
{
    KvTask *task = head_;
    if (task != nullptr)
    {
        head_ = task->next_;
        if (head_ == nullptr)
        {
            tail_ = nullptr;
        }
        task->next_ = nullptr;  // Clear next pointer for safety.
    }
    return task;
}

void WaitingSeat::Wait(KvTask *task)
{
    assert(task != nullptr && task_ == nullptr);
    task_ = task;
    task->status_ = TaskStatus::Blocked;
    task->Yield();
}

void WaitingSeat::Wake()
{
    if (task_ != nullptr)
    {
        task_->Resume();
        task_ = nullptr;
    }
}

void Mutex::Lock()
{
    while (locked_)
    {
        waiting_.Wait(ThdTask());
    }
    locked_ = true;
}

void Mutex::Unlock()
{
    locked_ = false;
    waiting_.WakeOne();
}

KvTask *ThdTask()
{
    return shard->running_;
}

DsShardId ThdDsShard()
{
    return shard->running_ds_shard_id_;
}

uint64_t ThdTerm()
{
    return shard->running_term_;
}

void MaybeYield()
{
    // Null-safe defensive guard: only yield when a task is actually running on
    // this shard. Long-running task loops call this; it just keeps the helper
    // safe to call from any context (a no-op when no task is running).
    if (shard == nullptr || shard->running_ == nullptr)
    {
        return;
    }
    if (shard->CurResumeElapsedUs() >= FLAGS_eloqstore_yield_budget_us)
    {
        shard->running_->YieldToLowPQ();
    }
}

void MaybeYieldToNextRound()
{
    constexpr uint64_t slice_us = 100;
    if (shard != nullptr && shard->running_ != nullptr &&
        shard->CurResumeElapsedUs() >= slice_us)
    {
        shard->running_->YieldToNextRound();
    }
}

AsyncIoManager *IoMgr()
{
    return shard->IndexManager()->IoMgr();
}

const KvOptions *Options()
{
    return &eloq_store->Options();
}

const Comparator *Comp()
{
    return Options()->comparator_;
}
}  // namespace eloqstore
