#include "tasks/background_write.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <memory>  // for std::shared_ptr
#include <string>

#include "coding.h"
#include "file_gc.h"
#include "global_registered_memory.h"
#include "kill_point.h"
#include "storage/data_stream.h"
#include "storage/mem_cached_page.h"
#include "storage/page_manager.h"
#include "storage/shard.h"
#include "utils.h"

namespace eloqstore
{
class MovingCachedPages
{
public:
    MovingCachedPages(size_t cap)
    {
        pages_.reserve(cap);
    }
    ~MovingCachedPages()
    {
        // Moving operations are aborted
        for (auto &entry : pages_)
        {
            entry.handle->SetFilePageId(entry.src_fp_id);
        }
    }
    void Add(MemCachedPage::Handle handle, FilePageId src_fp_id)
    {
        pages_.push_back({std::move(handle), src_fp_id});
    }
    void Finish()
    {
        // Moving operations are succeed
        for (auto &entry : pages_)
        {
            entry.handle.Reset();
        }
        pages_.clear();
    }

private:
    struct Entry
    {
        MemCachedPage::Handle handle;
        FilePageId src_fp_id;
    };
    std::vector<Entry> pages_;
};

namespace
{
bool FilePageLess(const std::pair<FilePageId, PageId> &lhs,
                  const std::pair<FilePageId, PageId> &rhs)
{
    if (lhs.first == rhs.first)
    {
        return lhs.second < rhs.second;
    }
    return lhs.first < rhs.first;
}

/**
 * @brief Sort a vector in place without holding the shard thread for the
 * length of the sort.
 *
 * A heap sort, because it is a plain loop that can stop between any two
 * steps: MaybeYield() is polled every few of them. Nothing else may touch the
 * vector while the task is yielded.
 *
 * @param v The vector to sort.
 * @param less Strict weak order of the elements.
 */
template <typename T, typename Less>
void HeapSortWithYield(std::vector<T> &v, Less less)
{
    constexpr size_t steps_per_poll = 16;
    for (size_t next = 1; next < v.size(); ++next)
    {
        std::push_heap(v.begin(), v.begin() + next + 1, less);
        if ((next & (steps_per_poll - 1)) == 0)
        {
            MaybeYield();
        }
    }
    for (size_t count = v.size(); count > 1; --count)
    {
        std::pop_heap(v.begin(), v.begin() + count, less);
        if ((count & (steps_per_poll - 1)) == 0)
        {
            MaybeYield();
        }
    }
}
}  // namespace

void BackgroundWrite::HeapSortFpIdsWithYield(
    std::vector<std::pair<FilePageId, PageId>> &fp_ids)
{
    if (fp_ids.size() < 2)
    {
        return;
    }

    constexpr size_t push_batch = 1 << 8;
    constexpr size_t pop_batch = 1 << 8;

    size_t push_ops = 0;
    for (size_t next = 1; next < fp_ids.size(); ++next)
    {
        std::push_heap(fp_ids.begin(), fp_ids.begin() + next + 1, FilePageLess);
        push_ops++;
        if ((push_ops & (push_batch - 1)) == 0)
        {
            YieldToLowPQ();
        }
    }

    size_t pop_ops = 0;
    for (size_t count = fp_ids.size(); count > 1; --count)
    {
        std::pop_heap(fp_ids.begin(), fp_ids.begin() + count, FilePageLess);
        pop_ops++;
        if ((pop_ops & (pop_batch - 1)) == 0)
        {
            YieldToLowPQ();
        }
    }
}

KvError BackgroundWrite::Compact(bool write_back, uint32_t max_value_files)
{
    const KvOptions *opts = Options();

    LOG(INFO) << "begin compaction on " << tbl_ident_;
    KvError err = MakeCowRoot();
    CHECK_KV_ERR(err);

    // Short-circuit when there is nothing to compact and nothing to GC:
    // both mappings empty AND both allocators report zero space. This
    // happens when a stale CompactRequest (queued legitimately by a
    // writer's CompactIfNeeded while the partition still had work) gets
    // dispatched *after* something else already wiped the partition --
    // typically an ArchiveRequest whose CreateArchive->needs_compact ran
    // an inline Compact and RunFileGc, including rmdir'ing the
    // partition directory. Without this guard the stale CompactRequest
    // would call RunFileGc -> ExecuteLocalGC -> ListLocalFiles on
    // the rmdir'd directory and SIGABRT from a filesystem_error.
    const bool data_clean =
        !opts->data_append_mode ||
        (cow_meta_.mapper_->MappingCount() == 0 &&
         static_cast<AppendAllocator *>(cow_meta_.mapper_->FilePgAllocator())
                 ->SpaceSize() == 0);
    const bool seg_clean = cow_meta_.segment_mapper_ == nullptr ||
                           (cow_meta_.segment_mapper_->MappingCount() == 0 &&
                            static_cast<AppendAllocator *>(
                                cow_meta_.segment_mapper_->FilePgAllocator())
                                    ->SpaceSize() == 0);
    if (data_clean && seg_clean)
    {
        LOG(INFO) << "skip compaction on " << tbl_ident_
                  << " (no work; stale CompactRequest after prior wipe)";
        return KvError::NoError;
    }

    // Data pages only participate when the partition is in data-append mode;
    // otherwise the data allocator is not an AppendAllocator and this
    // compaction model (min_file_id / empty_file_cnt statistics, tail rewrite)
    // does not apply. Segments are independent: EnsureSegmentMapper always
    // installs an AppendAllocator, so segment compaction runs whenever the
    // segment mapping exceeds its amplification threshold, regardless of the
    // data-page mode.
    bool more_value_files = false;
    if (cow_meta_.data_stream_ != nullptr)
    {
        // Separated layout: data-page GC first. It rewrites key pages and so
        // leaves garbage in the data files, which the pass below collects.
        err = DoCompactValueFiles(max_value_files, more_value_files);
        CHECK_KV_ERR(err);
        // That pass copies pages, from the cache or from the data file. A key
        // page data-page GC just rewrote is in neither until its write has
        // completed: it becomes a cache entry of the task's mapping only
        // then, and a file counts as sealed once its last page is allocated,
        // while the page may still be in the append buffer. Wait for the
        // task's own writes so it can read them back. This is not a sync.
        err = WaitWrite();
        CHECK_KV_ERR(err);
    }

    if (!cow_meta_.key_log_.log_.Empty() ||
        !cow_meta_.mapper_->GetMapping()->held_pages_.empty())
    {
        // Pages are in memory only (docs/design/key_log.md). The pass over
        // the data files needs every page to be in one, so commit first: to
        // the log when the data files need no compaction, otherwise with a
        // write-back.
        if (write_back || MapperExceedsAmplification(cow_meta_.mapper_.get(),
                                                     opts->file_amplify_factor))
        {
            log_changes_ = false;
        }
        if (cow_meta_.segment_mapper_ != nullptr)
        {
            err = DoCompactSegmentFile();
            CHECK_KV_ERR(err);
        }
        err = UpdateMeta(/*trigger_compact=*/false);
        CHECK_KV_ERR(err);
        ResetCommitState();
        err = MakeCowRoot();
        CHECK_KV_ERR(err);
        if (!cow_meta_.key_log_.log_.Empty())
        {
            shard->KvSepCounters().Add(
                KvSeparationStats::kFileGcPassesCompaction);
            RunFileGc();
            if (more_value_files)
            {
                shard->WaitForNextCompact(tbl_ident_);
            }
            LOG(INFO) << "finish compaction on " << tbl_ident_;
            return KvError::NoError;
        }
    }

    MovingCachedPages moving_cached(
        opts->data_append_mode ? cow_meta_.mapper_->MappingCount() : 0);
    if (opts->data_append_mode)
    {
        err = DoCompactDataFile(moving_cached);
        CHECK_KV_ERR(err);
    }
    if (cow_meta_.segment_mapper_ != nullptr)
    {
        err = DoCompactSegmentFile();
        CHECK_KV_ERR(err);
    }

    // Suppress the compact-trigger side effect of UpdateMeta: the background
    // compaction just produced this state and must not re-signal itself.
    err = UpdateMeta(/*trigger_compact=*/false);
    CHECK_KV_ERR(err);
    moving_cached.Finish();
    shard->KvSepCounters().Add(KvSeparationStats::kFileGcPassesCompaction);
    RunFileGc();
    if (more_value_files)
    {
        shard->WaitForNextCompact(tbl_ident_);
    }
    LOG(INFO) << "finish compaction on " << tbl_ident_;
    return KvError::NoError;
}

KvError BackgroundWrite::DoCompactDataFile(MovingCachedPages &moving_cached)
{
    const KvOptions *opts = Options();
    PageMapper *mapper = cow_meta_.mapper_.get();
    auto *allocator = static_cast<AppendAllocator *>(mapper->FilePgAllocator());
    const uint32_t mapping_cnt = mapper->MappingCount();
    const uint32_t pages_per_file = allocator->PagesPerFile();
    const double file_saf_limit = opts->file_amplify_factor;

    // Get all file page ids that are used by this version.
    std::vector<std::pair<FilePageId, PageId>> fp_ids;
    fp_ids.reserve(mapping_cnt);
    size_t tbl_size = mapper->GetMapping()->mapping_tbl_.size();
    for (PageId page_id = 0; page_id < tbl_size; page_id++)
    {
        FilePageId fp_id = ToFilePage(page_id);
        if (fp_id != MaxFilePageId)
        {
            fp_ids.emplace_back(fp_id, page_id);
        }
        if ((page_id & 0xFF) == 0)
        {
            YieldToLowPQ();
        }
    }
    YieldToLowPQ();
    assert(fp_ids.size() == mapping_cnt);

    // Empty mapping: forfeit the tail file too. The upcoming RunFileGc
    // will delete every data file on disk (retained_files is empty), so
    // advance min_file_id past the tail and let UpdateStat snap max_fp_id_
    // up to that boundary. Without this, SpaceSize stays at the partial
    // tail (max_fp_id mod pages_per_file), MapperExceedsAmplification keeps
    // firing on mapping_cnt==0 && space_size>0, and the next archive tick
    // would re-enter Compact -> RunFileGc on a rmdir'd partition.
    if (fp_ids.empty())
    {
        if (allocator->SpaceSize() > 0)
        {
            const uint32_t mask = (1u << opts->pages_per_file_shift) - 1;
            const FileId next_file =
                static_cast<FileId>((allocator->MaxFilePageId() + mask) >>
                                    opts->pages_per_file_shift);
            allocator->UpdateStat(next_file, 0);
        }
        return KvError::NoError;
    }

    HeapSortFpIdsWithYield(fp_ids);
    YieldToLowPQ();

    constexpr uint8_t max_move_batch = max_read_pages_batch;
    std::vector<Page> move_batch_buf;
    move_batch_buf.reserve(max_move_batch);
    YieldToLowPQ();
    std::vector<FilePageId> move_batch_fp_ids;
    move_batch_fp_ids.reserve(max_move_batch);

    KvError err = KvError::NoError;
    KvSeparationCounters &counters = shard->KvSepCounters();
    auto it_low = fp_ids.begin();
    auto it_high = fp_ids.begin();
    FileId begin_file_id = fp_ids.front().first >> opts->pages_per_file_shift;
    // Do not compact the data file that is currently being written to and is
    // not yet full.
    const FileId end_file_id = allocator->CurrentFileId();
    FileId min_file_id = end_file_id;
    uint32_t empty_file_cnt = 0;
    for (FileId file_id = begin_file_id; file_id < end_file_id; file_id++)
    {
        // Time-budgeted cooperative yield: bound how long this rewrite pass
        // holds the worker thread in one segment. Replaces the old coarse
        // count-based yield (every 256 mappings); the time budget self-tunes
        // to actual segment cost.
        MaybeYield();
        FilePageId end_fp_id = (file_id + 1) << opts->pages_per_file_shift;
        while (it_high != fp_ids.end() && it_high->first < end_fp_id)
        {
            it_high++;
        }
        if (it_low == it_high)
        {
            if (min_file_id != end_file_id)
            {
                empty_file_cnt++;
            }
            // This file has no pages referenced by the latest mapping.
            continue;
        }

        if (double factor = double(pages_per_file) / double(it_high - it_low);
            factor <= file_saf_limit)
        {
            // This file don't need compaction.
            if (min_file_id == end_file_id)
            {
                // Record the oldest file that don't need compaction.
                min_file_id = file_id;
            }
            it_low = it_high;
            continue;
        }

        // Compact this data file, copy all pages in this file to the back.
        counters.Add(KvSeparationStats::kMappedGcFiles);
        for (auto it = it_low; it < it_high; it += max_move_batch)
        {
            YieldToLowPQ();
            uint32_t batch_size = std::min(long(max_move_batch), it_high - it);
            const std::span<std::pair<FilePageId, PageId>> batch_ids(
                it, batch_size);
            // Read original pages.
            move_batch_fp_ids.clear();
            for (auto [fp_id, page_id] : batch_ids)
            {
                // Take the cached copy through the task's own mapping, the
                // one the position was selected from, never through the
                // mapping the task started from: a page rewritten earlier in
                // this task (a key page relocated by data-page GC) may still
                // have its old version cached there, pinned by a reader, and
                // moving that would bring a stale page back. Use the copy
                // only if it is at the selected position; otherwise the page
                // is read from that position.
                MemCachedPage::Handle handle =
                    mapper->GetMapping()->GetSwizzlingHandle(page_id);
                if (handle && !handle->IsDetached() &&
                    handle->GetFilePageId() == fp_id)
                {
                    auto [_, new_fp_id] = AllocatePage(page_id);
                    FilePageId src_fp_id = handle->GetFilePageId();
                    handle->SetFilePageId(new_fp_id);
                    counters.Add(
                        TypeOfPage(handle->PagePtr()) == PageType::Data
                            ? KvSeparationStats::kMappedGcKeyPagesCached
                            : KvSeparationStats::kMappedGcIndexPagesCached);
                    err = WritePage(handle, new_fp_id);
                    CHECK_KV_ERR(err);
                    moving_cached.Add(std::move(handle), src_fp_id);
                }
                else
                {
                    move_batch_fp_ids.emplace_back(fp_id);
                }
            }
            if (move_batch_fp_ids.empty())
            {
                continue;
            }
            err = IoMgr()->ReadPages(
                tbl_ident_, move_batch_fp_ids, move_batch_buf);
            CHECK_KV_ERR(err);
            // Write these pages to the new file.
            for (uint32_t i = 0; auto [fp_id, page_id] : batch_ids)
            {
                if (i == move_batch_fp_ids.size())
                {
                    break;
                }
                if (fp_id != move_batch_fp_ids[i])
                {
                    continue;
                }
                auto [_, new_fp_id] = AllocatePage(page_id);
                switch (TypeOfPage(move_batch_buf[i].Ptr()))
                {
                case PageType::Data:
                    counters.Add(KvSeparationStats::kMappedGcKeyPagesRead);
                    break;
                case PageType::NonLeafIndex:
                case PageType::LeafIndex:
                    counters.Add(KvSeparationStats::kMappedGcIndexPagesRead);
                    break;
                default:
                    counters.Add(KvSeparationStats::kMappedGcOtherPagesRead);
                    break;
                }
                err = WritePage(std::move(move_batch_buf[i]), new_fp_id);
                CHECK_KV_ERR(err);
                i++;
            }
        }
        if (min_file_id != end_file_id)
        {
            empty_file_cnt++;
        }
        it_low = it_high;
    }
    allocator->UpdateStat(min_file_id, empty_file_cnt);
    assert(mapping_cnt == mapper->MappingCount());
    assert(allocator->SpaceSize() >= mapping_cnt);
    assert(mapper->DebugStat());
    return KvError::NoError;
}

KvError BackgroundWrite::FindLivePointer(std::string_view key,
                                         FilePageId position,
                                         ValuePointer &ptr,
                                         bool &live)
{
    live = false;
    PageId leaf_id = MaxPageId;
    KvError err = shard->IndexManager()->SeekIndex(
        cow_meta_.mapper_->GetMapping(), cow_meta_.root_id_, key, leaf_id);
    CHECK_KV_ERR(err);
    if (leaf_id == MaxPageId)
    {
        return KvError::NoError;
    }
    // Key pages are cached; a miss costs one read of the key page.
    auto [leaf, load_err] = LoadDataPage(leaf_id);
    CHECK_KV_ERR(load_err);
    DataPageIter iter(&leaf, Options());
    if (!iter.Seek(key) || Comp()->Compare(iter.Key(), key) != 0 ||
        iter.Kind() != ValueKind::Pointer)
    {
        return KvError::NoError;
    }
    if (!ValuePointer::Decode(iter.Value(), ptr))
    {
        LOG(ERROR) << "malformed value pointer in " << tbl_ident_;
        return KvError::Corrupted;
    }
    live = ptr.position_ == position;
    return KvError::NoError;
}

void BackgroundWrite::AddRelocation(std::string_view key,
                                    FilePageId old_position,
                                    const ValuePointer &new_ptr)
{
    std::string encoded;
    new_ptr.AppendTo(encoded);
    if (relocations_.size() == relocations_.capacity())
    {
        GrowRelocations();
    }
    // See BatchWriteTask::relocating_: the timestamp field carries the
    // position the entry was copied from.
    relocations_.emplace_back(
        std::string(key), std::move(encoded), old_position, WriteOp::Upsert);
}

void BackgroundWrite::GrowRelocations()
{
    constexpr size_t records_per_poll = 64;
    std::vector<WriteDataEntry> grown;
    grown.reserve(std::max<size_t>(1024, relocations_.capacity() * 2));
    // Nothing else touches either vector while the task is yielded.
    for (size_t i = 0; i < relocations_.size(); i++)
    {
        grown.push_back(std::move(relocations_[i]));
        if ((i & (records_per_poll - 1)) == records_per_poll - 1)
        {
            MaybeYield();
        }
    }
    ClearRelocations();
    relocations_.swap(grown);
}

void BackgroundWrite::ClearRelocations()
{
    constexpr size_t records_per_poll = 256;
    while (relocations_.size() > records_per_poll)
    {
        relocations_.erase(relocations_.end() - records_per_poll,
                           relocations_.end());
        MaybeYield();
    }
    relocations_.clear();
}

KvError BackgroundWrite::PackRelocatedEntries(std::vector<GcEntry> &pending,
                                              bool final)
{
    const Comparator *cmp = shard->IndexManager()->GetComparator();
    const size_t page_size = Options()->data_page_size;
    auto key_less = [cmp](const GcEntry &lhs, const GcEntry &rhs)
    { return cmp->Compare(lhs.key_, rhs.key_) < 0; };

    std::vector<size_t> sizes;
    size_t begin = 0;
    while (begin < pending.size())
    {
        // Entries are sorted inside a data page, as the page format requires;
        // there is no order across the pages GC writes. So only the entries
        // that can share the next page are sorted: a page of them by raw
        // size, which is never fewer than the page takes. Sorting the whole
        // read batch at once would hold the shard thread for the length of
        // that sort (thousands of entries when values are small). Those the
        // page has no room for are grouped again for the next page.
        size_t group_end = begin;
        size_t raw = 0;
        while (group_end < pending.size() && raw < page_size)
        {
            raw += pending[group_end].key_.size() +
                   pending[group_end].value_.size();
            ++group_end;
        }
        std::sort(
            pending.begin() + begin, pending.begin() + group_end, key_less);

        value_page_builder_.Reset();
        sizes.clear();
        size_t end = begin;
        while (end < group_end)
        {
            const GcEntry &e = pending[end];
            const size_t before = value_page_builder_.CurrentSizeEstimate();
            if (!value_page_builder_.Add(e.key_,
                                         e.value_,
                                         ValueKind::Normal,
                                         e.ts_,
                                         e.expire_ts_,
                                         e.compression_))
            {
                break;
            }
            sizes.push_back(value_page_builder_.CurrentSizeEstimate() - before);
            ++end;
        }
        CHECK(end > begin) << "relocated entry does not fit in an empty page";
        if (end == pending.size() && !final)
        {
            // The page is not full: carry its entries into the next batch.
            break;
        }

        std::string_view view = value_page_builder_.Finish();
        Page page(true);
        std::memcpy(page.Ptr(), view.data(), view.size());
        EncodeFixed32(page.Ptr() + DataPage::prev_page_offset, MaxPageId);
        EncodeFixed32(page.Ptr() + DataPage::next_page_offset, MaxPageId);
        const FilePageId position = AllocateValuePage();
        KvError err = WriteValuePage(std::move(page), position);
        CHECK_KV_ERR(err);
        for (size_t i = begin; i < end; ++i)
        {
            AddRelocation(pending[i].key_,
                          pending[i].old_position_,
                          ValuePointer{position, sizes[i - begin]});
        }
        begin = end;
    }
    value_page_builder_.Reset();
    pending.erase(pending.begin(), pending.begin() + begin);
    return KvError::NoError;
}

KvError BackgroundWrite::RelocateOverflowValue(
    std::string_view key,
    std::string_view head_field,
    uint64_t ts,
    uint64_t expire_ts,
    compression::CompressionType compression_kind,
    const ValuePointer &old_ptr)
{
    const KvOptions *opts = Options();
    const uint32_t page_size = opts->data_page_size;
    const size_t payload_cap = page_size - continuation_payload_offset;
    const uint32_t batch_pages = std::max<uint32_t>(
        1,
        static_cast<uint32_t>(std::min<uint64_t>(opts->non_page_io_batch_size,
                                                 kValueGcReadBytes) /
                              page_size));

    uint64_t total_len = 0;
    if (!GetVarint64(&head_field, &total_len) || head_field.size() > total_len)
    {
        return KvError::Corrupted;
    }

    // The bytes read from the old entry and not yet written to the new one.
    // It holds one read batch of the value at a time, never the whole value.
    std::string fifo(head_field);
    size_t fifo_off = 0;
    uint64_t src_remaining = total_len - head_field.size();
    uint64_t src_pages = old_ptr.ContinuationPages(page_size);
    FilePageId src_pos = old_ptr.position_ + 1;
    if ((src_remaining + payload_cap - 1) / payload_cap != src_pages)
    {
        return KvError::Corrupted;
    }

    auto refill = [&]() -> KvError
    {
        if (fifo_off > 0)
        {
            fifo.erase(0, fifo_off);
            fifo_off = 0;
        }
        const uint32_t cnt =
            static_cast<uint32_t>(std::min<uint64_t>(src_pages, batch_pages));
        gc_value_buf_.resize(static_cast<size_t>(cnt) * page_size);
        // The value's pages may lie in the files that follow the victim.
        KvError err = IoMgr()->ReadValuePages(
            tbl_ident_, src_pos, cnt, gc_value_buf_.data());
        CHECK_KV_ERR(err);
        CountGcValueRead(src_pos, cnt);
        for (uint32_t i = 0; i < cnt; ++i)
        {
            const char *p =
                gc_value_buf_.data() + static_cast<size_t>(i) * page_size;
            if (TypeOfPage(p) != PageType::Continuation ||
                DecodeFixed64(p + continuation_head_fp_offset) !=
                    old_ptr.position_)
            {
                return KvError::Corrupted;
            }
            const size_t len = static_cast<size_t>(
                std::min<uint64_t>(src_remaining, payload_cap));
            fifo.append(p + continuation_payload_offset, len);
            src_remaining -= len;
        }
        src_pos += cnt;
        src_pages -= cnt;
        return KvError::NoError;
    };

    // The new entry starts a data page of its own. That wastes nothing,
    // because the value fills the page, and it keeps the entry last in its
    // page without regard to the other entries the round is packing. Its
    // head needs all of the value or at least a page of it.
    while (fifo.size() < total_len && fifo.size() < page_size && src_pages > 0)
    {
        KvError err = refill();
        CHECK_KV_ERR(err);
    }
    value_page_builder_.Reset();
    size_t head_size = 0;
    const size_t placed = value_page_builder_.AddOverflowHead(
        key, total_len, fifo, ts, expire_ts, compression_kind, head_size);
    CHECK(placed > 0) << "overflow entry does not fit in an empty page";
    std::string_view view = value_page_builder_.Finish();
    Page head_page(true);
    std::memcpy(head_page.Ptr(), view.data(), view.size());
    EncodeFixed32(head_page.Ptr() + DataPage::prev_page_offset, MaxPageId);
    EncodeFixed32(head_page.Ptr() + DataPage::next_page_offset, MaxPageId);
    const FilePageId head_pos = AllocateValuePage();
    KvError err = WriteValuePage(std::move(head_page), head_pos);
    value_page_builder_.Reset();
    CHECK_KV_ERR(err);
    fifo_off = placed;

    uint64_t written = placed;
    uint64_t continuation_pages = 0;
    while (written < total_len)
    {
        while (fifo.size() - fifo_off < payload_cap && src_pages > 0)
        {
            err = refill();
            CHECK_KV_ERR(err);
        }
        const size_t len = std::min(payload_cap, fifo.size() - fifo_off);
        if (len == 0)
        {
            return KvError::Corrupted;
        }
        Page page(true);
        char *p = page.Ptr();
        std::memset(p, 0, page_size);
        SetPageType(p, PageType::Continuation);
        EncodeFixed64(p + continuation_head_fp_offset, head_pos);
        std::memcpy(
            p + continuation_payload_offset, fifo.data() + fifo_off, len);
        const FilePageId pos = AllocateValuePage();
        assert(pos == head_pos + continuation_pages + 1);
        err = WriteValuePage(std::move(page), pos);
        CHECK_KV_ERR(err);
        fifo_off += len;
        written += len;
        ++continuation_pages;
    }

    CountOverflowValue(head_pos, continuation_pages);
    AddRelocation(
        key,
        old_ptr.position_,
        ValuePointer{head_pos, head_size + continuation_pages * page_size});
    return KvError::NoError;
}

KvError BackgroundWrite::DoCompactValueFiles(uint32_t max_files,
                                             bool &more_files)
{
    more_files = false;
    DataStream *stream = cow_meta_.data_stream_.get();
    const KvOptions *opts = Options();
    ClearRelocations();
    gc_found_.clear();
    if (cow_meta_.root_id_ == MaxPageId)
    {
        return KvError::NoError;
    }
    // Victims are chosen once, with the head as it is now. A file the round
    // itself fills and seals is not a victim of this round.
    //
    // They come least live first and are collected in that order, because
    // the round may end before the last one: after each victim it gives the
    // partition to a waiting write, or its place to a partition waiting for
    // one of the shard's compaction rounds
    // (KvOptions::max_compact_concurrency), provided the sealed files
    // without the victims done so far are back at or under the trigger
    // threshold. Until then it keeps going, whoever is waiting: a round that
    // yielded earlier would leave the partition over the threshold under a
    // steady write load, where a write is always waiting, and fall behind.
    // With nobody waiting it collects every victim, up to max_files. A round
    // with that limit also ends when its turn on the disk is over
    // (Shard::CompactTurnIsOver). The victims left over stay in the live
    // table. If the partition is still over the threshold then, the caller
    // asks for its next round; otherwise they are collected when write commits
    // take the partition over the threshold again.
    std::vector<FileId> victims =
        stream->SelectVictims(opts->file_amplify_factor);
    if (victims.empty())
    {
        return KvError::NoError;
    }
    const bool limited = max_files != 0 && victims.size() > max_files;
    if (limited)
    {
        victims.resize(max_files);
    }
    KvSeparationCounters &counters = shard->KvSepCounters();
    counters.Add(KvSeparationStats::kValueGcRounds);
    gc_victims_.clear();
    gc_victims_.insert(victims.begin(), victims.end());
    /** Adds the round's duration to the counters on every way out. */
    struct RoundTimer
    {
        std::chrono::steady_clock::time_point start_{
            std::chrono::steady_clock::now()};
        ~RoundTimer()
        {
            shard->KvSepCounters().Add(
                KvSeparationStats::kValueGcRoundUs,
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - start_)
                    .count());
        }
    } round_timer;
    int64_t excess = stream->AmplificationExcess(opts->file_amplify_factor);
    // Victims whose scan has finished, and the overflow entries relocated
    // from a victim that begins in the middle of their value (by the position
    // of the entry's data page): if the file holding such an entry is
    // collected later in the round, the entry is not relocated twice.
    absl::flat_hash_set<FileId> scanned;
    absl::flat_hash_set<FilePageId> relocated_heads;
    size_t victims_done = 0;
    bool turn_is_over = false;

    const uint32_t page_size = opts->data_page_size;
    const uint32_t pages_per_file = stream->PagesPerFile();
    const uint32_t batch_pages = std::max<uint32_t>(
        1,
        static_cast<uint32_t>(std::min<uint64_t>(opts->non_page_io_batch_size,
                                                 kValueGcReadBytes) /
                              page_size));
    std::vector<GcEntry> pending;

    // Count a live entry's bytes for every file it has bytes in, the way the
    // live table counts them.
    auto count_found = [&](const ValuePointer &ptr)
    {
        stream->ForEachShareOf(ptr,
                               [&](FileId file_id, uint64_t bytes)
                               { gc_found_[file_id] += bytes; });
    };

    KvError err = KvError::NoError;
    for (FileId victim : victims)
    {
        const uint64_t live = stream->LiveBytes(victim);
        FilePageId pos = stream->FirstPositionOf(victim);
        const FilePageId file_end = pos + pages_per_file;
        // Until the first data page: continuation pages here belong to a
        // value whose entry is in an earlier file.
        bool before_first_entry = true;
        // Reading stops as soon as the live bytes found reach the file's
        // live bytes: nothing after that point is live.
        while (pos < file_end && gc_found_[victim] < live)
        {
            MaybeYield();
            const uint32_t cnt = static_cast<uint32_t>(
                std::min<uint64_t>(batch_pages, file_end - pos));
            gc_scan_buf_.resize(static_cast<size_t>(cnt) * page_size);
            // Pages of a victim can be unwritten (a file sealed before it was
            // full) or left by a task that did not commit, so checksums are
            // checked page by page here, not by the read.
            err = IoMgr()->ReadValuePages(tbl_ident_,
                                          pos,
                                          cnt,
                                          gc_scan_buf_.data(),
                                          /*verify_checksum=*/false);
            if (err == KvError::EndOfFile)
            {
                // The file is shorter than a full file: nothing was written
                // past this point.
                err = KvError::NoError;
                break;
            }
            CHECK_KV_ERR(err);
            CountGcValueRead(pos, cnt);

            for (uint32_t i = 0; i < cnt && gc_found_[victim] < live; ++i)
            {
                // One read batch is hundreds of pages, each checksummed and
                // each of its entries looked up in the tree: with the key
                // pages cached none of that waits for I/O, so the scan has
                // to give the thread back by itself. Nothing is borrowed from
                // the cache at this point or at the one in the entry loop
                // below: the pages are in this task's buffer.
                MaybeYield();
                const char *p =
                    gc_scan_buf_.data() + static_cast<size_t>(i) * page_size;
                const FilePageId page_pos = pos + i;
                if (!ValidateChecksum({p, page_size}))
                {
                    // Never written, or damaged. Reconciliation below tells
                    // whether skipping it was safe.
                    continue;
                }
                const PageType type = TypeOfPage(p);
                if (type == PageType::Continuation)
                {
                    if (!before_first_entry)
                    {
                        // Belongs to the overflow entry before it, which was
                        // handled when it was scanned.
                        continue;
                    }
                    before_first_entry = false;
                    // The victim begins in the middle of a value. head_fp
                    // names the data page that holds its entry.
                    const FilePageId head_fp =
                        DecodeFixed64(p + continuation_head_fp_offset);
                    const FileId head_file = stream->FileOf(head_fp);
                    if (scanned.contains(head_file) ||
                        stream->LiveBytes(head_file) == 0)
                    {
                        // Handled when its entry was scanned in this round,
                        // or dead: its head file has left the live table.
                        continue;
                    }
                    // Its file is not a victim, or is one the round has not
                    // reached and may never reach: relocate the value from
                    // here, and remember it in case the round gets there.
                    // Read that one data page and check its overflow entry
                    // like any other: at most one extra page read per victim.
                    Page head_page(true);
                    err = IoMgr()->ReadValuePages(
                        tbl_ident_, head_fp, 1, head_page.Ptr());
                    if (err == KvError::Corrupted)
                    {
                        err = KvError::NoError;
                        continue;
                    }
                    CHECK_KV_ERR(err);
                    CountGcValueRead(head_fp, 1);
                    if (TypeOfPage(head_page.Ptr()) != PageType::Data)
                    {
                        continue;
                    }
                    // An overflow entry is the last entry of its page.
                    DataPageIter head_iter(
                        std::string_view(head_page.Ptr(), page_size), opts);
                    std::string last_key;
                    std::string_view last_value;
                    ValueKind last_kind = ValueKind::Normal;
                    uint64_t last_ts = 0;
                    uint64_t last_expire = 0;
                    compression::CompressionType last_comp =
                        compression::CompressionType::None;
                    while (head_iter.Next())
                    {
                        last_key.assign(head_iter.Key());
                        last_value = head_iter.Value();
                        last_kind = head_iter.Kind();
                        last_ts = head_iter.Timestamp();
                        last_expire = head_iter.ExpireTs();
                        last_comp = head_iter.CompressionType();
                    }
                    if (last_kind != ValueKind::Overflow)
                    {
                        continue;
                    }
                    ValuePointer ptr;
                    bool is_live = false;
                    err = FindLivePointer(last_key, head_fp, ptr, is_live);
                    CHECK_KV_ERR(err);
                    if (is_live)
                    {
                        count_found(ptr);
                        err = RelocateOverflowValue(last_key,
                                                    last_value,
                                                    last_ts,
                                                    last_expire,
                                                    last_comp,
                                                    ptr);
                        CHECK_KV_ERR(err);
                        relocated_heads.insert(head_fp);
                    }
                    continue;
                }
                if (type != PageType::Data)
                {
                    continue;
                }
                before_first_entry = false;

                // Each key in the page is looked up in its key page. An
                // entry is live when the key page holds a pointer to this
                // page's position for that key.
                DataPageIter iter(std::string_view(p, page_size), opts);
                while (iter.Next())
                {
                    ValuePointer ptr;
                    bool is_live = false;
                    err = FindLivePointer(iter.Key(), page_pos, ptr, is_live);
                    CHECK_KV_ERR(err);
                    // A page of small values has a hundred entries or more.
                    MaybeYield();
                    if (!is_live)
                    {
                        continue;
                    }
                    if (iter.Kind() == ValueKind::Overflow &&
                        relocated_heads.contains(page_pos))
                    {
                        // Relocated, and counted for every file it has bytes
                        // in, when a victim that begins inside this value was
                        // scanned earlier in the round.
                        continue;
                    }
                    count_found(ptr);
                    if (iter.Kind() == ValueKind::Overflow)
                    {
                        err = RelocateOverflowValue(iter.Key(),
                                                    iter.Value(),
                                                    iter.Timestamp(),
                                                    iter.ExpireTs(),
                                                    iter.CompressionType(),
                                                    ptr);
                        CHECK_KV_ERR(err);
                    }
                    else
                    {
                        GcEntry &e = pending.emplace_back();
                        e.key_.assign(iter.Key());
                        e.value_.assign(iter.Value());
                        e.ts_ = iter.Timestamp();
                        e.expire_ts_ = iter.ExpireTs();
                        e.compression_ = iter.CompressionType();
                        e.old_position_ = page_pos;
                    }
                }
            }
            // Pack the live entries of this read batch into new data pages;
            // those that do not fill a page wait for the next batch.
            err = PackRelocatedEntries(pending, /*final=*/false);
            CHECK_KV_ERR(err);
            pos += cnt;
        }
        scanned.insert(victim);
        ++victims_done;
        excess -= stream->GcGain(victim, opts->file_amplify_factor);
        if (excess <= 0 && victims_done < victims.size() &&
            (shard->HasWaitingWrite(tbl_ident_) ||
             shard->HasWaitingCompact(tbl_ident_)))
        {
            // Back under the threshold, and a write of this partition is
            // waiting or another partition is waiting for one of the shard's
            // compaction rounds (KvOptions::max_compact_concurrency): the
            // round ends with the victims done so far.
            counters.Add(KvSeparationStats::kValueGcRoundsEndedEarly);
            break;
        }
        if (max_files != 0 && victims_done < victims.size() &&
            shard->CompactTurnIsOver(tbl_ident_))
        {
            turn_is_over = true;
            break;
        }
    }
    if (turn_is_over || (limited && victims_done == victims.size()))
    {
        counters.Add(KvSeparationStats::kValueGcRoundsEndedEarly);
        more_files = excess > 0;
    }
    victims.resize(victims_done);
    counters.Add(KvSeparationStats::kValueGcVictims, victims_done);
    err = PackRelocatedEntries(pending, /*final=*/true);
    CHECK_KV_ERR(err);
    // The live entries are copied; no key page points at a copy yet.
    TEST_KILL_POINT("ValueGc:Relocated")

    // Reconcile each victim: the bytes of the live entries found in it must
    // equal its live bytes in the table. A shortfall means it holds live
    // entries the round could not read (a damaged page). Such a victim is not
    // emptied: its location records are dropped, so it stays in the live
    // table with its live bytes unchanged, and the copies already appended
    // for it are garbage in the new file.
    absl::flat_hash_set<FileId> unreconciled;
    for (FileId victim : victims)
    {
        const uint64_t found = gc_found_[victim];
        const uint64_t live = stream->LiveBytes(victim);
        if (found != live)
        {
            LOG(ERROR) << "data-page GC: value file " << victim << " of "
                       << tbl_ident_ << " is corrupted: found " << found
                       << " live bytes, the live table has " << live
                       << "; the file is kept";
            unreconciled.insert(victim);
            // Later rounds leave the file alone.
            stream->Quarantine(victim);
        }
    }
    if (!unreconciled.empty())
    {
        counters.Add(KvSeparationStats::kValueGcUnreconciled,
                     unreconciled.size());
        std::erase_if(
            relocations_,
            [&](const WriteDataEntry &entry) {
                return unreconciled.contains(stream->FileOf(entry.timestamp_));
            });
    }
    if (relocations_.empty())
    {
        return KvError::NoError;
    }

    // Rewrite the key pages: the location records are sorted by key and
    // applied through the leaf merge, each key page being written once. A
    // round relocates tens of thousands of entries, so the sort yields.
    const Comparator *cmp = shard->IndexManager()->GetComparator();
    HeapSortWithYield(
        relocations_,
        [cmp](const WriteDataEntry &lhs, const WriteDataEntry &rhs)
        { return cmp->Compare(lhs.key_, rhs.key_) < 0; });
    SetBatch(relocations_);
    counters.Add(KvSeparationStats::kValueGcEntriesRelocated,
                 relocations_.size());
    const uint64_t leaves_before = leaf_pages_written_;
    relocating_ = true;
    // Expired entries are left to the TTL cleanup, which knows the clock that
    // decides about them.
    err = ApplyBatch(cow_meta_.root_id_, /*update_ttl=*/false, /*now_ms=*/0);
    relocating_ = false;
    ClearRelocations();
    const uint64_t key_pages = leaf_pages_written_ - leaves_before;
    counters.Add(KvSeparationStats::kValueGcKeyPagesRewritten, key_pages);
    counters.Add(KvSeparationStats::kValueGcKeyPageBytes,
                 key_pages * page_size);
    CHECK_KV_ERR(err);
    // The key pages are rewritten; the round is not in the manifest yet.
    TEST_KILL_POINT("ValueGc:KeyPages")

    // What the round reclaimed: every file it took live bytes from that has
    // none left now. Those are the victims that reconciled, and any other
    // file that held nothing but the tail of a value relocated from one.
    uint64_t emptied = 0;
    for (const auto &[file_id, found] : gc_found_)
    {
        if (stream->LiveBytes(file_id) == 0)
        {
            ++emptied;
        }
    }
    counters.Add(KvSeparationStats::kValueGcReclaimedBytes,
                 emptied * stream->FileBytes());
    return KvError::NoError;
}

void BackgroundWrite::CountGcValueRead(FilePageId position, uint32_t page_cnt)
{
    const DataStream *stream = cow_meta_.data_stream_.get();
    const uint32_t page_size = stream->PageSize();
    KvSeparationCounters &counters = shard->KvSepCounters();
    counters.Add(KvSeparationStats::kValueGcBytesRead,
                 uint64_t{page_cnt} * page_size);
    uint64_t outside = 0;
    while (page_cnt > 0)
    {
        const FileId file_id = stream->FileOf(position);
        const FilePageId file_end = stream->FirstPositionOf(file_id + 1);
        const uint32_t run = static_cast<uint32_t>(
            std::min<uint64_t>(page_cnt, file_end - position));
        if (!gc_victims_.contains(file_id))
        {
            outside += run;
        }
        position += run;
        page_cnt -= run;
    }
    if (outside != 0)
    {
        counters.Add(KvSeparationStats::kValueGcBytesReadOutside,
                     outside * page_size);
    }
}

KvError BackgroundWrite::DoCompactSegmentFile()
{
    const KvOptions *opts = Options();
    PageMapper *mapper = cow_meta_.segment_mapper_.get();
    CHECK(mapper != nullptr);
    auto *seg_allocator =
        static_cast<AppendAllocator *>(mapper->FilePgAllocator());
    const uint32_t mapping_cnt = mapper->MappingCount();
    const uint32_t segments_per_file = seg_allocator->PagesPerFile();
    const double saf_limit = opts->segment_file_amplify_factor;

    // ReadSegments / WriteSegments require io_uring fixed-buffer indices, so
    // compaction shares GlobalRegisteredMemory with foreground large-value
    // reads/writes. Foreground impact stays predictable because the
    // background's in-flight segment count is bounded: each batch holds at
    // most max_segments_batch segments and recycles them before the next
    // batch. Tune max_segments_batch / segment_compact_yield_every to shift
    // the bound, not a separate pool.
    GlobalRegisteredMemory *global_mem = IoMgr()->GetGlobalRegisteredMemory();
    CHECK(global_mem != nullptr)
        << "DoCompactSegmentFile: GlobalRegisteredMemory required when segment "
           "mapper is present";
    const uint16_t reg_mem_base = IoMgr()->GlobalRegMemIndexBase();

    // Collect (physical_fp_id, logical_page_id) pairs from the segment
    // mapping.
    MappingSnapshot *mapping = mapper->GetMapping();
    std::vector<std::pair<FilePageId, PageId>> fp_ids;
    fp_ids.reserve(mapping_cnt);
    size_t tbl_size = mapping->mapping_tbl_.size();
    for (PageId page_id = 0; page_id < tbl_size; ++page_id)
    {
        FilePageId fp_id = mapping->ToFilePage(page_id);
        if (fp_id != MaxFilePageId)
        {
            fp_ids.emplace_back(fp_id, page_id);
        }
        if ((page_id & 0xFF) == 0)
        {
            YieldToLowPQ();
        }
    }
    YieldToLowPQ();
    assert(fp_ids.size() == mapping_cnt);

    // Empty segment mapping: forfeit the tail segment file too. See the
    // matching note in DoCompactDataFile — without rounding up, SpaceSize
    // stays at the partial tail and the empty-wipe partition keeps
    // re-entering Compact -> RunFileGc on every archive tick.
    if (fp_ids.empty())
    {
        if (seg_allocator->SpaceSize() > 0)
        {
            const uint32_t mask = (1u << opts->segments_per_file_shift) - 1;
            const FileId next_file =
                static_cast<FileId>((seg_allocator->MaxFilePageId() + mask) >>
                                    opts->segments_per_file_shift);
            seg_allocator->UpdateStat(next_file, 0);
        }
        return KvError::NoError;
    }

    HeapSortFpIdsWithYield(fp_ids);
    YieldToLowPQ();

    auto yield_seg_alloc = [this]() { YieldToLowPQ(); };

    // Do not compact the tail segment file that is still receiving writes.
    const FileId end_file_id = seg_allocator->CurrentFileId();
    FileId min_file_id = end_file_id;
    uint32_t empty_file_cnt = 0;
    size_t segments_since_yield = 0;
    const uint32_t yield_every = opts->segment_compact_yield_every;

    auto it_low = fp_ids.begin();
    auto it_high = fp_ids.begin();
    FileId begin_file_id =
        fp_ids.front().first >> opts->segments_per_file_shift;
    for (FileId file_id = begin_file_id; file_id < end_file_id; ++file_id)
    {
        // Time-budgeted cooperative yield (see DoCompactDataFile): replaces the
        // old coarse count-based yield with a self-tuning per-segment budget.
        MaybeYield();
        FilePageId end_fp_id = FilePageId(file_id + 1)
                               << opts->segments_per_file_shift;
        while (it_high != fp_ids.end() && it_high->first < end_fp_id)
        {
            ++it_high;
        }
        if (it_low == it_high)
        {
            if (min_file_id != end_file_id)
            {
                ++empty_file_cnt;
            }
            continue;
        }

        if (double factor =
                double(segments_per_file) / double(it_high - it_low);
            factor <= saf_limit)
        {
            if (min_file_id == end_file_id)
            {
                min_file_id = file_id;
            }
            it_low = it_high;
            continue;
        }

        // Rewrite every live segment in this file to the tail.
        for (auto it = it_low; it < it_high;)
        {
            uint32_t batch_size = std::min<uint32_t>(
                max_segments_batch, static_cast<uint32_t>(it_high - it));

            std::array<char *, max_segments_batch> bufs;
            std::array<uint32_t, max_segments_batch> chunk_indices;
            std::array<uint16_t, max_segments_batch> buf_indices;
            std::array<FilePageId, max_segments_batch> src_fp_ids;
            std::array<FilePageId, max_segments_batch> dst_fp_ids;
            std::array<char *, max_segments_batch> dst_write_ptrs;
            std::array<const char *, max_segments_batch> src_read_ptrs;

            for (uint32_t i = 0; i < batch_size; ++i)
            {
                auto [ptr, idx] = global_mem->GetSegment(yield_seg_alloc);
                bufs[i] = ptr;
                chunk_indices[i] = idx;
                buf_indices[i] = reg_mem_base + static_cast<uint16_t>(idx);
                src_fp_ids[i] = (it + i)->first;
                dst_write_ptrs[i] = ptr;
                src_read_ptrs[i] = ptr;
            }

            KvError err =
                IoMgr()->ReadSegments(tbl_ident_,
                                      {src_fp_ids.data(), batch_size},
                                      {dst_write_ptrs.data(), batch_size},
                                      {buf_indices.data(), batch_size});
            if (err != KvError::NoError)
            {
                for (uint32_t i = 0; i < batch_size; ++i)
                {
                    global_mem->Recycle(bufs[i], chunk_indices[i]);
                }
                return err;
            }

            for (uint32_t i = 0; i < batch_size; ++i)
            {
                PageId logical_id = (it + i)->second;
                dst_fp_ids[i] = AllocateSegment(logical_id).second;
            }

            err = IoMgr()->WriteSegments(tbl_ident_,
                                         {dst_fp_ids.data(), batch_size},
                                         {src_read_ptrs.data(), batch_size},
                                         {buf_indices.data(), batch_size});
            for (uint32_t i = 0; i < batch_size; ++i)
            {
                global_mem->Recycle(bufs[i], chunk_indices[i]);
            }
            CHECK_KV_ERR(err);

            it += batch_size;
            segments_since_yield += batch_size;
            if (yield_every > 0 && segments_since_yield >= yield_every)
            {
                YieldToLowPQ();
                segments_since_yield = 0;
            }
        }

        if (min_file_id != end_file_id)
        {
            ++empty_file_cnt;
        }
        it_low = it_high;
    }

    seg_allocator->UpdateStat(min_file_id, empty_file_cnt);
    assert(mapping_cnt == mapper->MappingCount());
    assert(seg_allocator->SpaceSize() >= mapping_cnt);
    return KvError::NoError;
}

KvError BackgroundWrite::CreateArchive(std::string_view tag,
                                       ArchivedFiles *files)
{
    assert(Options()->data_append_mode);
    assert(Options()->num_retained_archives > 0);
    if (files != nullptr)
    {
        *files = ArchivedFiles();
    }

    auto [root_handle, err] = shard->IndexManager()->FindRoot(tbl_ident_);
    if (err == KvError::NotFound)
    {
        // Partitions without manifest files (e.g., only term files) are
        // normal, archive is considered complete.
        DLOG(INFO) << "CreateArchive is skipped, table=" << tbl_ident_
                   << ", term=" << IoMgr()->ProcessTerm() << ", tag=" << tag;
        return KvError::NoError;
    }
    CHECK_KV_ERR(err);

    const KvOptions *opts = Options();
    RootMeta *meta = root_handle.Get();
    bool needs_compact =
        (opts->data_append_mode &&
         MapperExceedsAmplification(meta->mapper_.get(),
                                    opts->file_amplify_factor)) ||
        MapperExceedsAmplification(meta->segment_mapper_.get(),
                                   opts->segment_file_amplify_factor);
    if (needs_compact)
    {
        // Release the handle so Compact() can take its own COW root reference
        // without contending, then re-acquire the refreshed root.
        root_handle = {};
        err = Compact();
        CHECK_KV_ERR(err);
        std::tie(root_handle, err) =
            shard->IndexManager()->FindRoot(tbl_ident_);
        CHECK_KV_ERR(err);
        meta = root_handle.Get();
    }
    // Like the manifest, an archive holds the tree in storage and the list of
    // the log's parts.
    const KeyLogState &key_log = meta->key_log_;
    const bool logged = !key_log.log_.Empty();
    PageId root = logged ? key_log.base_root_id_ : meta->root_id_;

    PageId ttl_root = logged ? key_log.base_ttl_root_id_ : meta->ttl_root_id_;
    MappingSnapshot *mapping =
        logged ? key_log.base_mapping_.Get() : meta->mapper_->GetMapping();
    FilePageId max_fp_id = meta->mapper_->FilePgAllocator()->MaxFilePageId();
    std::string_view dict_bytes;
    if (meta->compression_->HasDictionary())
    {
        dict_bytes = meta->compression_->DictionaryBytes();
    }
    // Archive snapshot carries BranchManifestMetadata and the segment mapping.
    BranchManifestMetadata branch_metadata;
    branch_metadata.branch_name = std::string(IoMgr()->GetActiveBranch());
    branch_metadata.term = IoMgr()->ProcessTerm();
    branch_metadata.file_ranges = IoMgr()->GetBranchFileMapping(tbl_ident_);

    MappingSnapshot *seg_mapping =
        meta->segment_mapper_ ? meta->segment_mapper_->GetMapping() : nullptr;
    FilePageId max_seg_fp_id =
        meta->segment_mapper_
            ? meta->segment_mapper_->FilePgAllocator()->MaxFilePageId()
            : 0;

    // An archive of a separated partition carries the data stream's head
    // and the file live table, which pins every value file it references.
    std::string separated_section;
    std::shared_ptr<const std::vector<FileId>> value_file_ids;
    FileId value_file_end = 0;
    if (meta->data_stream_ != nullptr)
    {
        meta->data_stream_->AppendSnapshotSection(separated_section,
                                                  branch_metadata.file_ranges);
        key_log.log_.AppendSection(separated_section);
        value_file_ids = meta->data_stream_->LiveFileIds();
        value_file_end = meta->data_stream_->HeadFileId();
    }

    std::string_view snapshot = wal_builder_.Snapshot(root,
                                                      ttl_root,
                                                      mapping,
                                                      max_fp_id,
                                                      dict_bytes,
                                                      branch_metadata,
                                                      seg_mapping,
                                                      max_seg_fp_id,
                                                      separated_section);

    const std::string generated_tag =
        tag.empty() ? std::to_string(utils::UnixTs<chrono::microseconds>())
                    : std::string();
    if (tag.empty())
    {
        tag = generated_tag;
    }

    DLOG(INFO) << "CreateArchive begin, table=" << tbl_ident_
               << ", term=" << IoMgr()->ProcessTerm() << ", tag=" << tag
               << ", root=" << root << ", ttl_root=" << ttl_root
               << ", max_fp_id=" << max_fp_id
               << ", snapshot_bytes=" << snapshot.size();
    err = IoMgr()->CreateArchive(tbl_ident_,
                                 branch_metadata.branch_name,
                                 branch_metadata.term,
                                 snapshot,
                                 tag);
    CHECK_KV_ERR(err);
    DLOG(INFO) << "CreateArchive done, table=" << tbl_ident_
               << ", term=" << IoMgr()->ProcessTerm() << ", tag=" << tag;

    if (files != nullptr)
    {
        // The archive is written, so nothing it refers to can go away while
        // the files are listed.
        return ListArchivedFiles(mapping,
                                 max_fp_id,
                                 seg_mapping,
                                 max_seg_fp_id,
                                 value_file_ids.get(),
                                 value_file_end,
                                 key_log.log_,
                                 branch_metadata.file_ranges,
                                 *files);
    }

    LOG(INFO) << "created archive for partition " << tbl_ident_ << " with tag "
              << tag;

    return KvError::NoError;
}

KvError BackgroundWrite::ListArchivedFiles(
    const MappingSnapshot *mapping,
    FilePageId max_fp_id,
    const MappingSnapshot *seg_mapping,
    FilePageId max_seg_fp_id,
    const std::vector<FileId> *value_file_ids,
    FileId value_file_end,
    const KeyLog &key_log,
    const BranchFileMapping &file_ranges,
    ArchivedFiles &files) const
{
    const KvOptions *opts = Options();
    RetainedFiles data_files;
    bool complete = GetRetainedFiles(data_files,
                                     mapping->mapping_tbl_,
                                     file_ranges,
                                     opts->pages_per_file_shift,
                                     /*is_segment=*/false);
    RetainedFiles segment_files;
    if (seg_mapping != nullptr)
    {
        complete = GetRetainedFiles(segment_files,
                                    seg_mapping->mapping_tbl_,
                                    file_ranges,
                                    opts->segments_per_file_shift,
                                    /*is_segment=*/true) &&
                   complete;
    }
    if (value_file_ids != nullptr)
    {
        files.value_files_.reserve(value_file_ids->size());
        for (FileId file_id : *value_file_ids)
        {
            RetainedFileKey file{file_id, {}, 0};
            complete = GetBranchNameAndTerm(file_ranges,
                                            ValueFileKey(file_id),
                                            file.branch_name,
                                            file.term) &&
                       complete;
            files.value_files_.push_back(std::move(file));
        }
    }
    if (!complete)
    {
        LOG(ERROR) << "The archive of partition " << tbl_ident_
                   << " refers to a file whose name is unknown";
        return KvError::Corrupted;
    }
    files.key_log_parts_.reserve(key_log.Parts().size());
    for (const KeyLogPart &part : key_log.Parts())
    {
        files.key_log_parts_.push_back({part.number_,
                                        std::string(IoMgr()->GetActiveBranch()),
                                        part.term_});
    }
    files.data_files_.assign(data_files.begin(), data_files.end());
    files.segment_files_.assign(segment_files.begin(), segment_files.end());
    files.data_file_end_ = max_fp_id >> opts->pages_per_file_shift;
    files.segment_file_end_ = max_seg_fp_id >> opts->segments_per_file_shift;
    files.value_file_end_ = value_file_end;
    files.exists_ = true;
    return KvError::NoError;
}

KvError BackgroundWrite::CreateBranch(std::string_view branch_name)
{
    std::string normalized_branch = NormalizeBranchName(branch_name);
    if (normalized_branch.empty())
    {
        return KvError::InvalidArgs;
    }

    // Compact before snapshotting so the branch inherits a dense mapping
    // and does not carry over fragmented files from the parent.  Compact()
    // walks both data and segment mappings; data-file compaction is gated on
    // data_append_mode internally, and segment compaction only fires when a
    // segment mapper exists.
    // It also writes back the pages that are in memory only, so that the
    // branch does not start with a key log of its parent.
    if (Options()->data_append_mode)
    {
        KvError compact_err = Compact(/*write_back=*/true);
        if (compact_err == KvError::NotFound)
        {
            // Partition has no manifest (e.g. only term files).
            // No branch manifest needed — treat as success.
            return KvError::NoError;
        }
        CHECK_KV_ERR(compact_err);
    }

    BranchManifestMetadata branch_metadata;
    branch_metadata.branch_name = normalized_branch;
    branch_metadata.term = 0;
    branch_metadata.file_ranges = IoMgr()->GetBranchFileMapping(tbl_ident_);

    wal_builder_.Reset();
    auto [root_handle, root_err] = shard->IndexManager()->FindRoot(tbl_ident_);
    if (root_err == KvError::NotFound)
    {
        // Partition has no manifest yet (empty/unwritten partition).
        // No branch manifest needed — treat as success.
        return KvError::NoError;
    }
    if (root_err != KvError::NoError)
    {
        return root_err;
    }
    RootMeta *meta = root_handle.Get();
    if (!meta || !meta->mapper_)
    {
        // Mapper is null — partition exists as a stub but has no data.
        // Treat as empty partition; no branch manifest needed.
        return KvError::NoError;
    }

    CHECK(meta->key_log_.log_.Empty());

    // new branch jump to use the next file id to avoid any collision with
    // parent branch
    FileId parent_branch_max_file_id =
        meta->mapper_->FilePgAllocator()->CurrentFileId();
    FilePageId new_max_fp_id =
        static_cast<FilePageId>(parent_branch_max_file_id + 1)
        << Options()->pages_per_file_shift;

    PageId root = meta->root_id_;
    PageId ttl_root = meta->ttl_root_id_;
    MappingSnapshot *mapping = meta->mapper_->GetMapping();
    std::string_view dict_bytes;
    if (meta->compression_->HasDictionary())
    {
        dict_bytes = meta->compression_->DictionaryBytes();
    }

    // A branch of a separated partition inherits the live table. Its data
    // stream starts at the next value file id, as its mapped stream starts at
    // the next data file id, so the parent's tail value file is sealed early
    // from the branch's point of view.
    std::string separated_section;
    if (meta->data_stream_ != nullptr)
    {
        DataStream branch_stream(*meta->data_stream_);
        branch_stream.LeaveTailFile();
        branch_stream.AppendSnapshotSection(separated_section,
                                            branch_metadata.file_ranges);
    }

    std::string_view snapshot =
        wal_builder_.Snapshot(root,
                              ttl_root,
                              mapping,
                              new_max_fp_id,
                              dict_bytes,
                              branch_metadata,
                              /*segment_mapping=*/nullptr,
                              /*max_segment_fp_id=*/0,
                              separated_section);

    // The CURRENT_TERM file is NOT created here.  It will be created
    // when a data store shard is attached to a store instance with this
    // branch as its active branch (CloudStoreMgr::UpsertTermFile in cloud
    // mode).  Branch deletion and GC already handle missing term files
    // gracefully.
    return IoMgr()->WriteBranchManifest(
        tbl_ident_, normalized_branch, 0, snapshot);
}

KvError BackgroundWrite::DeleteBranch(std::string_view branch_name)
{
    std::string normalized_branch = NormalizeBranchName(branch_name);
    if (normalized_branch.empty())
    {
        return KvError::InvalidArgs;
    }

    if (normalized_branch == MainBranchName)
    {
        LOG(ERROR) << "Cannot delete main branch";
        return KvError::InvalidArgs;
    }

    if (normalized_branch == IoMgr()->GetActiveBranch())
    {
        LOG(ERROR) << "Cannot delete the currently active branch: "
                   << normalized_branch;
        return KvError::InvalidArgs;
    }

    LOG(INFO) << "Deleting branch " << normalized_branch;

    // Delete all manifest files for this branch (all terms) plus CURRENT_TERM.
    // The term argument is ignored; DeleteBranchFiles reads CURRENT_TERM
    // itself.
    KvError del_err =
        IoMgr()->DeleteBranchFiles(tbl_ident_, normalized_branch, 0);
    if (del_err != KvError::NoError && del_err != KvError::NotFound)
    {
        LOG(ERROR) << "DeleteBranch: failed to remove files for branch "
                   << normalized_branch << ": " << ErrorString(del_err);
        return del_err;
    }

    LOG(INFO) << "Successfully deleted branch " << normalized_branch;
    return KvError::NoError;
}

}  // namespace eloqstore
