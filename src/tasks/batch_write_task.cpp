#include "tasks/batch_write_task.h"

#include <algorithm>
#include <cassert>
#include <cstring>
#include <limits>
#include <memory>
#include <span>
#include <variant>

#include "async_io_manager.h"
#include "coding.h"
#include "compression.h"
#include "storage/shard.h"
#include "tasks/task.h"
#include "utils.h"
#include "write_tree_stack.h"

namespace eloqstore
{
BatchWriteTask::BatchWriteTask()
    : idx_page_builder_(Options()),
      data_page_builder_(Options()),
      value_page_builder_(Options())
{
    overflow_ptrs_.reserve(Options()->overflow_pointers * 4);
}

KvError BatchWriteTask::SeekStack(std::string_view search_key)
{
    const Comparator *cmp = shard->IndexManager()->GetComparator();

    auto entry_contains = [](std::string_view start,
                             std::string_view end,
                             std::string_view search_key,
                             const Comparator *cmp)
    {
        return (start.empty() || cmp->Compare(search_key, start) >= 0) &&
               (end.empty() || cmp->Compare(search_key, end) < 0);
    };

    // The bottom index entry (i.e., the tree root) ranges from negative
    // infinity to positive infinity.
    while (stack_.size() > 1)
    {
        IndexPageIter &idx_iter = stack_.back()->idx_page_iter_;

        if (idx_iter.HasNext())
        {
            idx_iter.Next();
            std::string_view idx_entry_start = idx_iter.Key();
            std::string idx_entry_end = RightBound(false);

            if (entry_contains(idx_entry_start, idx_entry_end, search_key, cmp))
            {
                break;
            }
            else
            {
                auto [_, err] = Pop();
                CHECK_KV_ERR(err);
            }
        }
        else
        {
            auto [_, err] = Pop();
            CHECK_KV_ERR(err);
        }
    }
    return KvError::NoError;
}

std::pair<PageId, KvError> BatchWriteTask::Seek(std::string_view key)
{
    if (!stack_.back()->handle_)
    {
        stack_.back()->is_leaf_index_ = true;
        return {MaxPageId, KvError::NoError};
    }

    while (true)
    {
        IndexStackEntry *idx_entry = stack_.back().get();
        IndexPageIter &idx_iter = idx_entry->idx_page_iter_;
        idx_iter.Seek(key);
        PageId page_id = idx_iter.GetPageId();
        assert(page_id != MaxPageId);
        if (idx_entry->handle_->IsPointingToLeaf())
        {
            break;
        }
        assert(!stack_.back()->is_leaf_index_);
        auto [handle, err] = shard->IndexManager()->FindPage(
            cow_meta_.mapper_->GetMapping(), page_id);
        if (err != KvError::NoError)
        {
            return {MaxPageId, err};
        }
        stack_.emplace_back(
            std::make_unique<IndexStackEntry>(std::move(handle), Options()));
    }
    stack_.back()->is_leaf_index_ = true;
    return {stack_.back()->idx_page_iter_.GetPageId(), KvError::NoError};
}

inline DataPage *BatchWriteTask::TripleElement(uint8_t idx)
{
    return leaf_triple_[idx].IsEmpty() ? nullptr : &leaf_triple_[idx];
}

KvError BatchWriteTask::LoadTripleElement(uint8_t idx, PageId page_id)
{
    if (TripleElement(idx))
    {
        return KvError::NoError;
    }
    assert(page_id != MaxPageId);
    auto [page, err] = LoadDataPageForUpdate(page_id);
    CHECK_KV_ERR(err);
    leaf_triple_[idx] = std::move(page);
    return KvError::NoError;
}

KvError BatchWriteTask::ShiftLeafLink()
{
    if (TripleElement(0))
    {
        KvError err = WritePage(std::move(leaf_triple_[0]));
        CHECK_KV_ERR(err);
    }
    leaf_triple_[0] = std::move(leaf_triple_[1]);
    return KvError::NoError;
}

void BatchWriteTask::LeafLinkUpdate(DataPage &&page)
{
    page.SetNextPageId(applying_page_.NextPageId());
    page.SetPrevPageId(applying_page_.PrevPageId());
    leaf_triple_[1] = std::move(page);
}

KvError BatchWriteTask::LeafLinkInsert(DataPage &&page)
{
    assert(!TripleElement(1));
    leaf_triple_[1] = std::move(page);
    DataPage &new_elem = leaf_triple_[1];
    DataPage *prev_page = TripleElement(0);
    if (prev_page == nullptr)
    {
        // Add first element into empty link list
        assert(stack_.back()->idx_page_iter_.GetPageId() == MaxPageId);
        new_elem.SetNextPageId(MaxPageId);
        new_elem.SetPrevPageId(MaxPageId);
        return KvError::NoError;
    }
    assert(stack_.back()->idx_page_iter_.GetPageId() == MaxPageId ||
           prev_page->NextPageId() == applying_page_.NextPageId());
    if (prev_page->NextPageId() != MaxPageId)
    {
        KvError err = LoadTripleElement(2, prev_page->NextPageId());
        CHECK_KV_ERR(err);
        TripleElement(2)->SetPrevPageId(new_elem.GetPageId());
    }
    new_elem.SetPrevPageId(prev_page->GetPageId());
    new_elem.SetNextPageId(prev_page->NextPageId());
    prev_page->SetNextPageId(new_elem.GetPageId());
    return KvError::NoError;
}

KvError BatchWriteTask::LeafLinkDelete()
{
    if (applying_page_.PrevPageId() != MaxPageId)
    {
        KvError err = LoadTripleElement(0, applying_page_.PrevPageId());
        CHECK_KV_ERR(err);
        TripleElement(0)->SetNextPageId(applying_page_.NextPageId());
    }
    if (applying_page_.NextPageId() != MaxPageId)
    {
        assert(!TripleElement(2));
        KvError err = LoadTripleElement(2, applying_page_.NextPageId());
        CHECK_KV_ERR(err);
        TripleElement(2)->SetPrevPageId(applying_page_.PrevPageId());
    }
    return KvError::NoError;
}

void BatchWriteTask::Reset(const TableIdent &tbl_id)
{
    WriteTask::Reset(tbl_id);
    stack_.clear();
    ttl_batch_.clear();
    idx_page_builder_.Reset();
    data_page_builder_.Reset();
    value_page_builder_.Reset();
    value_page_open_ = false;
    value_pointer_.clear();
    relocating_ = false;
    merge_short_pages_ = false;
    overflow_ptrs_.clear();
    applying_page_.Clear();
    for (DataPage &page : leaf_triple_)
    {
        page.Clear();
    }
}

void BatchWriteTask::SetBatch(std::span<WriteDataEntry> entries)
{
#ifndef NDEBUG
    const Comparator *cmp = Comp();
    if (entries.size() > 1)
    {
        // Ensure the input batch keys are unique and ordered.
        for (uint64_t i = 1; i < entries.size(); i++)
        {
            if (cmp->Compare(entries[i - 1].key_, entries[i].key_) >= 0)
            {
                assert(false);
            }
        }
    }

    // Limit max key length to half of page size.
    uint16_t max_key_len = Options()->data_page_size >> 1;
    for (WriteDataEntry &ent : entries)
    {
        if (ent.key_.empty() || ent.key_.size() > max_key_len)
        {
            assert(false);
        }
    }
#endif

    data_batch_ = entries;
}

void BatchWriteTask::Abort()
{
    WriteTask::Abort();

    // Releases all index pages in the stack.
    stack_.clear();

    for (DataPage &page : leaf_triple_)
    {
        page.Clear();
    }
    // Defensive: applying_page_ is otherwise only cleared on the next
    // Reset() when the pooled task is reused. If it ever holds a cached-page
    // pin (DataPage's cached_ mode), failing to release it here would leave
    // a cache slot pinned for the entire pool-idle window. Clearing now is
    // cheap and matches the symmetric treatment of leaf_triple_.
    applying_page_.Clear();
    ttl_batch_.clear();
}

KvError BatchWriteTask::Apply(uint64_t expiry_clock)
{
    // directly go to low priority queue and wait for scheduling
    YieldToLowPQ();
    KvError err = MakeCowRoot();
    cow_meta_.compression_->SampleAndBuildDictionaryIfNeeded(data_batch_);
    CHECK_KV_ERR(err);
    err = ApplyBatch(cow_meta_.root_id_, true, ExpiryTimeMs(expiry_clock));
    if (err != KvError::NoError)
    {
        (void) WaitWrite();
        return err;
    }
    err = ApplyTTLBatch();
    if (err != KvError::NoError)
    {
        (void) WaitWrite();
        return err;
    }
    err = UpdateMeta();
    CHECK_KV_ERR(err);
    TriggerTTL(expiry_clock);
    return KvError::NoError;
}

KvError BatchWriteTask::ReplayKeyLog(const TableIdent &tbl_id,
                                     CowRootMeta &cow_meta,
                                     std::span<WriteDataEntry> changes,
                                     std::span<WriteDataEntry> ttl_changes)
{
    tbl_ident_ = tbl_id;
    cow_meta_ = std::move(cow_meta);
    replaying_ = true;
    KvError err = KvError::NoError;
    if (!changes.empty())
    {
        SetBatch(changes);
        err = ApplyBatch(cow_meta_.root_id_, /*update_ttl=*/false, 0);
    }
    if (err == KvError::NoError && !ttl_changes.empty())
    {
        SetBatch(ttl_changes);
        err = ApplyBatch(cow_meta_.ttl_root_id_, /*update_ttl=*/false, 0);
    }
    // After an error, let go of the pages before the mapping goes.
    stack_.clear();
    applying_page_.Clear();
    for (DataPage &page : leaf_triple_)
    {
        page.Clear();
    }
    // The pages of the tree in storage that the log replaced were cached
    // while they were read.
    RecycleSupersededPages(cow_meta_.old_mapping_.Get());
    cow_meta = std::move(cow_meta_);
    return err;
}

KvError BatchWriteTask::ApplyTTLBatch()
{
    if (!ttl_batch_.empty())
    {
        std::sort(ttl_batch_.begin(), ttl_batch_.end());
        for (size_t i = 1; i < ttl_batch_.size(); i++)
        {
            assert(ttl_batch_[i - 1].key_ != ttl_batch_[i].key_);
        }
        SetBatch(ttl_batch_);
        KvError err = ApplyBatch(cow_meta_.ttl_root_id_, false, 0);
        ttl_batch_.clear();
        return err;
    }
    else
    {
        return KvError::NoError;
    }
}

KvError BatchWriteTask::ApplyBatch(PageId &root_id,
                                   bool update_ttl,
                                   uint64_t now_ms)
{
    do_update_ttl_ = update_ttl;
    assert(!update_ttl || ttl_batch_.empty());
    // Short key pages are combined with a neighbour. The leaves of the TTL
    // tree hold no pointers and follow the classic rule.
    merge_short_pages_ = Separated() && &root_id == &cow_meta_.root_id_;
    if (log_changes_)
    {
        key_log_writer_.BeginSection(&root_id == &cow_meta_.ttl_root_id_);
    }

    if (root_id != MaxPageId)
    {
        auto [handle, err] = shard->IndexManager()->FindPage(
            cow_meta_.old_mapping_.Get(), root_id);
        CHECK_KV_ERR(err);
        stack_.emplace_back(
            std::make_unique<IndexStackEntry>(std::move(handle), Options()));
    }
    else
    {
        stack_.emplace_back(std::make_unique<IndexStackEntry>(
            MemCachedPage::Handle(), Options()));
    }

    KvError err;
    size_t cidx = 0;
    while (cidx < data_batch_.size())
    {
        std::string_view batch_start_key = {data_batch_[cidx].key_.data(),
                                            data_batch_[cidx].key_.size()};
        if (stack_.size() > 1)
        {
            err = SeekStack(batch_start_key);
            CHECK_KV_ERR(err);
        }
        auto [page_id, err] = Seek(batch_start_key);
        CHECK_KV_ERR(err);
        if (page_id != MaxPageId)
        {
            err = LoadApplyingPage(page_id);
            CHECK_KV_ERR(err);
        }
        err = ApplyOnePage(cidx, now_ms);
        CHECK_KV_ERR(err);
        if (replaying_)
        {
            // Most pages are in memory and none is written, so nothing else
            // makes the task wait.
            MaybeYieldToNextRound();
        }
    }
    // The last data page of the batch is written partly filled.
    err = FinishValuePage();
    CHECK_KV_ERR(err);
    // Flush all dirty leaf data pages in leaf_triple_.
    assert(TripleElement(2) == nullptr);
    err = ShiftLeafLink();
    CHECK_KV_ERR(err);
    err = ShiftLeafLink();
    CHECK_KV_ERR(err);

    assert(!stack_.empty());
    MemCachedPage::Handle new_root;
    while (!stack_.empty())
    {
        auto [new_handle, err] = Pop();
        CHECK_KV_ERR(err);
        new_root = std::move(new_handle);
    }
    root_id = new_root ? new_root->GetPageId() : MaxPageId;

    return KvError::NoError;
}

KvError BatchWriteTask::LoadApplyingPage(PageId page_id)
{
    assert(page_id != MaxPageId);
    // Now we are going to fetch a data page before execute ApplyOnePage.
    // But this page may already exists at leaf_triple_[1], because it may be
    // loaded by previous ApplyOnePage for linking purpose.
    if (TripleElement(1) && TripleElement(1)->GetPageId() == page_id)
    {
        // Fast path: leaf_triple_[1] is exactly the page we want. Just move it
        // to avoid a disk access.
        applying_page_.Clear();
        applying_page_ = std::move(*TripleElement(1));
    }
    else
    {
        auto [page, err] = LoadDataPageForUpdate(page_id);
        CHECK_KV_ERR(err);
        applying_page_ = std::move(page);
    }
    assert(TypeOfPage(applying_page_.PagePtr()) == PageType::Data);

    if (TripleElement(1))
    {
        assert(TripleElement(1)->GetPageId() != applying_page_.GetPageId());
        KvError err = ShiftLeafLink();
        CHECK_KV_ERR(err);
    }
    if (TripleElement(0) &&
        TripleElement(0)->GetPageId() != applying_page_.PrevPageId())
    {
        // leaf_triple_[0] is not the previously adjacent page of the
        // applying page.
        KvError err = ShiftLeafLink();
        CHECK_KV_ERR(err);
    }
    return KvError::NoError;
}

KvError BatchWriteTask::ApplyOnePage(size_t &cidx, uint64_t now_ms)
{
    assert(!stack_.empty());
    KvError err;
    DataPage *base_page = nullptr;
    std::string_view page_left_bound{};
    std::string page_right_key;
    std::string_view page_right_bound{};

    if (stack_.back()->idx_page_iter_.GetPageId() != MaxPageId)
    {
        assert(stack_.back()->idx_page_iter_.GetPageId() ==
               applying_page_.GetPageId());
        base_page = &applying_page_;
        page_left_bound = LeftBound(true);
        page_right_key = RightBound(true);
        page_right_bound = {page_right_key.data(), page_right_key.size()};
    }

    const Comparator *cmp = shard->IndexManager()->GetComparator();
    compression::DictCompression *compression = cow_meta_.compression_.get();
    DataPageIter base_page_iter{base_page, Options()};
    bool is_base_iter_valid = false;
    AdvanceDataPageIter(base_page_iter, is_base_iter_valid);

    data_page_builder_.Reset();

    assert(cidx < data_batch_.size());
    std::string_view change_key = {data_batch_[cidx].key_.data(),
                                   data_batch_[cidx].key_.size()};
    assert(cmp->Compare(page_left_bound, change_key) <= 0);
    assert(page_right_bound.empty() ||
           cmp->Compare(page_left_bound, page_right_bound) < 0);

    auto change_it = data_batch_.begin() + cidx;
    auto change_end_it = std::lower_bound(
        change_it,
        data_batch_.end(),
        page_right_bound,
        [&](const WriteDataEntry &change_item, std::string_view key)
        {
            if (key.empty())
            {
                // An empty-string right bound represents positive infinity.
                return true;
            }

            std::string_view ckey{change_item.key_.data(),
                                  change_item.key_.size()};
            return cmp->Compare(ckey, key) < 0;
        });

    std::string prev_key;
    std::string_view page_key = stack_.back()->idx_page_iter_.Key();
    std::string curr_page_key{page_key.data(), page_key.size()};

    PageId page_id = MaxPageId;
    if (base_page != nullptr)
    {
        page_id = base_page->GetPageId();
        assert(page_key <= base_page_iter.Key());
    }

    std::string compression_scratch;
    compression::CompressionType compression_type =
        compression::CompressionType::None;

    auto add_to_page = utils::MakeYCombinator(
        [&](auto &&self,
            std::string_view key,
            std::string_view val,
            ValueKind kind,
            uint64_t ts,
            uint64_t expire_ts,
            bool changed) -> KvError
        {
            if (kind == ValueKind::Pointer && !Separated())
            {
                // A classic partition never writes a pointer.
                LOG(ERROR) << "pointer entry in classic partition "
                           << tbl_ident_;
                return KvError::Corrupted;
            }
            if (expire_ts != 0 && expire_ts <= now_ms)
            {
                // Skip expired key-value.
                err = RetireValue(kind, val);
                CHECK_KV_ERR(err);
                UpdateTTL(expire_ts, key, WriteOp::Delete);
                if (log_changes_)
                {
                    key_log_writer_.Delete(key);
                }
                return KvError::NoError;
            }

            bool success = data_page_builder_.Add(
                key, val, kind, ts, expire_ts, compression_type);
            if (!success)
            {
                if (kind == ValueKind::Normal &&
                    DataPageBuilder::IsOverflowKV(
                        key, val.size(), ts, expire_ts, Options()))
                {
                    // The key-value pair is too large to fit in a single
                    // data page. Split it into multiple overflow pages.
                    KvError err = WriteOverflowValue(val);
                    CHECK_KV_ERR(err);
                    return self(key,
                                overflow_ptrs_,
                                ValueKind::Overflow,
                                ts,
                                expire_ts,
                                changed);
                }

                // Finishes the current page.
                KvError err = FinishDataPage(std::move(curr_page_key), page_id);
                CHECK_KV_ERR(err);
                // Starts a new page.
                curr_page_key = cmp->FindShortestSeparator(
                    {prev_key.data(), prev_key.size()}, key);
                assert(!prev_key.empty() && prev_key < curr_page_key);
                data_page_builder_.Reset();
                success = data_page_builder_.Add(
                    key, val, kind, ts, expire_ts, compression_type);
                assert(success);
                page_id = MaxPageId;
            }
            assert(curr_page_key <= key);
            prev_key = key;
            if (changed && log_changes_)
            {
                key_log_writer_.Put(
                    key, val, kind, ts, expire_ts, compression_type);
            }
            return KvError::NoError;
        });
    while (is_base_iter_valid && change_it != change_end_it)
    {
        std::string_view base_key = base_page_iter.Key();
        bool add_change_key = false;
        std::string_view base_val = base_page_iter.Value();
        uint64_t base_ts = base_page_iter.Timestamp();
        ValueKind new_kind = ValueKind::Normal;

        change_key = {change_it->key_.data(), change_it->key_.size()};
        std::string_view change_val = {change_it->val_.data(),
                                       change_it->val_.size()};
        uint64_t change_ts = change_it->timestamp_;

        enum struct AdvanceType
        {
            PageIter,
            Changes,
            Both
        };

        std::string_view new_key;
        std::string_view new_val;
        uint64_t new_ts;
        uint64_t expire_ts;
        AdvanceType adv_type;
        // Whether the key gets another entry than the leaf has.
        bool changed = false;

        int cmp_ret = cmp->Compare(base_key, change_key);
        if (cmp_ret < 0)
        {
            // no change
            new_key = base_key;
            new_val = base_val;
            new_ts = base_ts;
            new_kind = base_page_iter.Kind();
            expire_ts = base_page_iter.ExpireTs();
            adv_type = AdvanceType::PageIter;
        }
        else if (replaying_)
        {
            // The entry is as the log has it, whatever the leaf holds.
            adv_type = cmp_ret == 0 ? AdvanceType::Both : AdvanceType::Changes;
            expire_ts = change_it->expire_ts_;
            if (change_it->op_ == WriteOp::Upsert)
            {
                new_key = change_key;
                new_val =
                    DecodeKeyLogValue(change_val, new_kind, compression_type);
                new_ts = change_ts;
            }
        }
        else if (cmp_ret == 0 && relocating_)
        {
            // Data-page GC: the entry keeps everything but its pointer, and
            // only if it still points at the page GC copied it from.
            adv_type = AdvanceType::Both;
            new_key = base_key;
            new_val = base_val;
            new_ts = base_ts;
            new_kind = base_page_iter.Kind();
            expire_ts = base_page_iter.ExpireTs();
            ValuePointer base_ptr;
            ValuePointer new_ptr;
            if (new_kind == ValueKind::Pointer &&
                ValuePointer::Decode(base_val, base_ptr) &&
                base_ptr.position_ == change_it->timestamp_ &&
                ValuePointer::Decode(change_val, new_ptr))
            {
                cow_meta_.data_stream_->RetireLive(base_ptr);
                cow_meta_.data_stream_->AddLive(new_ptr);
                new_val = change_val;
                changed = true;
            }
        }
        else if (cmp_ret == 0)
        {
            adv_type = AdvanceType::Both;
            if (change_ts >= base_ts)
            {
                err = RetireValue(base_page_iter.Kind(), base_val);
                CHECK_KV_ERR(err);
                const uint64_t base_expire = base_page_iter.ExpireTs();
                expire_ts = change_it->expire_ts_;
                if (change_it->op_ == WriteOp::Delete)
                {
                    /* DELETE */
                    new_key = std::string_view{};
                    UpdateTTL(base_expire, base_key, WriteOp::Delete);
                    assert(expire_ts == 0 || expire_ts == base_expire);
                    if (log_changes_)
                    {
                        key_log_writer_.Delete(base_key);
                    }
                }
                else if (expire_ts != 0 && expire_ts <= now_ms)
                {
                    /* DELETE (expired update) */
                    new_key = std::string_view{};
                    UpdateTTL(base_expire, base_key, WriteOp::Delete);
                    if (log_changes_)
                    {
                        key_log_writer_.Delete(base_key);
                    }
                }
                else
                {
                    /* UPDATE */
                    new_key = change_key;
                    new_val = change_val;
                    new_ts = change_ts;
                    add_change_key = true;
                    // update expire timestamp only if it is changed.
                    if (base_expire != expire_ts)
                    {
                        UpdateTTL(base_expire, base_key, WriteOp::Delete);
                        UpdateTTL(expire_ts, new_key, WriteOp::Upsert);
                    }
                }
            }
            else
            {
                // no change, this update/delete is ignored.
                new_key = base_key;
                new_val = base_val;
                new_ts = base_ts;
                new_kind = base_page_iter.Kind();
                expire_ts = base_page_iter.ExpireTs();
            }
        }
        else
        {
            adv_type = AdvanceType::Changes;
            if (relocating_ || change_it->op_ == WriteOp::Delete ||
                (change_it->expire_ts_ != 0 && change_it->expire_ts_ <= now_ms))
            {
                // deleting key not exists.
                new_key = std::string_view{};
            }
            else
            {
                /* INSERT */
                new_key = change_key;
                new_val = change_val;
                new_ts = change_ts;
                add_change_key = true;
                expire_ts = change_it->expire_ts_;
                UpdateTTL(expire_ts, new_key, WriteOp::Upsert);
            }
        }

        if (!new_key.empty())
        {
            if (add_change_key)
            {
                changed = true;
                if (change_it->HasLargeValue())
                {
                    err = WriteLargeValue(*change_it);
                    CHECK_KV_ERR(err);
                    new_val = large_value_content_;
                    new_kind = ValueKind::VeryLarge;
                    compression_type = compression::CompressionType::None;
                }
                else if (Options()->enable_compression)
                {
                    compression::PreparedValue prepared = compression::Prepare(
                        new_val, compression, compression_scratch);
                    new_val = prepared.data;
                    compression_type = prepared.compression_kind;
                }
                else
                {
                    compression_type = compression::CompressionType::None;
                }
                if (Separated() && new_kind == ValueKind::Normal &&
                    !new_val.empty())
                {
                    // Separated layout: the entry goes to the data stream and
                    // the leaf keeps a pointer to it. An empty value stays in
                    // the leaf, and so does a very large value's encoding.
                    err = AppendValueEntry(
                        new_key, new_val, new_ts, expire_ts, compression_type);
                    CHECK_KV_ERR(err);
                    new_val = value_pointer_;
                    new_kind = ValueKind::Pointer;
                    compression_type = compression::CompressionType::None;
                }
            }
            else if (!replaying_ || cmp_ret < 0)
            {
                compression_type = base_page_iter.CompressionType();
            }
            err = add_to_page(
                new_key, new_val, new_kind, new_ts, expire_ts, changed);
            CHECK_KV_ERR(err);
        }

        switch (adv_type)
        {
        case AdvanceType::PageIter:
            AdvanceDataPageIter(base_page_iter, is_base_iter_valid);
            break;
        case AdvanceType::Changes:
            ++change_it;
            break;
        default:
            AdvanceDataPageIter(base_page_iter, is_base_iter_valid);
            ++change_it;
            break;
        }
    }

    while (is_base_iter_valid)
    {
        // no change
        std::string_view key = base_page_iter.Key();
        std::string_view val = base_page_iter.Value();
        ValueKind kind = base_page_iter.Kind();
        uint64_t ts = base_page_iter.Timestamp();
        uint64_t expire_ts = base_page_iter.ExpireTs();
        compression_type = base_page_iter.CompressionType();
        err = add_to_page(key, val, kind, ts, expire_ts, /*changed=*/false);
        CHECK_KV_ERR(err);
        AdvanceDataPageIter(base_page_iter, is_base_iter_valid);
    }

    while (change_it != change_end_it)
    {
        if (relocating_)
        {
            // The key is gone: its relocated copy is not pointed at.
            ++change_it;
            continue;
        }
        if (replaying_)
        {
            if (change_it->op_ == WriteOp::Upsert)
            {
                ValueKind kind = ValueKind::Normal;
                const std::string_view val =
                    DecodeKeyLogValue(change_it->val_, kind, compression_type);
                err = add_to_page(change_it->key_,
                                  val,
                                  kind,
                                  change_it->timestamp_,
                                  change_it->expire_ts_,
                                  /*changed=*/true);
                CHECK_KV_ERR(err);
            }
            ++change_it;
            continue;
        }
        if (change_it->op_ == WriteOp::Upsert &&
            (change_it->expire_ts_ == 0 || change_it->expire_ts_ > now_ms))
        {
            /* INSERT */
            std::string_view key{change_it->key_.data(),
                                 change_it->key_.size()};
            std::string_view val{change_it->val_.data(),
                                 change_it->val_.size()};
            uint64_t ts = change_it->timestamp_;
            uint64_t expire_ts = change_it->expire_ts_;
            ValueKind kind = ValueKind::Normal;
            UpdateTTL(expire_ts, key, WriteOp::Upsert);

            if (change_it->HasLargeValue())
            {
                err = WriteLargeValue(*change_it);
                CHECK_KV_ERR(err);
                val = large_value_content_;
                kind = ValueKind::VeryLarge;
                compression_type = compression::CompressionType::None;
            }
            else if (Options()->enable_compression)
            {
                compression::PreparedValue prepared =
                    compression::Prepare(val, compression, compression_scratch);
                val = prepared.data;
                compression_type = prepared.compression_kind;
            }
            else
            {
                compression_type = compression::CompressionType::None;
            }
            if (Separated() && kind == ValueKind::Normal && !val.empty())
            {
                // Separated layout: see the update case above.
                err =
                    AppendValueEntry(key, val, ts, expire_ts, compression_type);
                CHECK_KV_ERR(err);
                val = value_pointer_;
                kind = ValueKind::Pointer;
                compression_type = compression::CompressionType::None;
            }
            err = add_to_page(key, val, kind, ts, expire_ts, /*changed=*/true);
            CHECK_KV_ERR(err);
        }
        else
        {
            // deleting key not exists.
        }
        ++change_it;
    }

    if (data_page_builder_.IsEmpty())
    {
        if (base_page)
        {
            err = LeafLinkDelete();
            CHECK_KV_ERR(err);
            FreePage(applying_page_.GetPageId());
            assert(stack_.back()->changes_.empty() ||
                   stack_.back()->changes_.back().key_ < curr_page_key);
            stack_.back()->changes_.emplace_back(
                std::move(curr_page_key), page_id, WriteOp::Delete);
        }
    }
    else
    {
        // A page that still carries the leaf's id is all that is left of the
        // leaf: the leaf was not split.
        err = FinishDataPage(
            std::move(curr_page_key), page_id, page_id != MaxPageId);
        CHECK_KV_ERR(err);
    }
    assert(!TripleElement(1));
    leaf_triple_[1] = std::move(leaf_triple_[2]);

    cidx = cidx + std::distance(data_batch_.begin() + cidx, change_end_it);
    return KvError::NoError;
}

std::pair<MemCachedPage::Handle, KvError> BatchWriteTask::Pop()
{
    if (stack_.empty())
    {
        return {MemCachedPage::Handle(), KvError::NoError};
    }

    IndexStackEntry *stack_entry = stack_.back().get();
    // There is no change at this level.
    if (stack_entry->changes_.empty())
    {
        MemCachedPage::Handle handle = std::move(stack_entry->handle_);
        stack_.pop_back();
        return {std::move(handle), KvError::NoError};
    }

    idx_page_builder_.Reset();

    const Comparator *cmp = shard->IndexManager()->GetComparator();
    std::vector<IndexOp> &changes = stack_entry->changes_;
    // If the change op contains no index page pointer, this is the lowest level
    // index page.
    bool is_leaf_index = stack_entry->is_leaf_index_;
    IndexPageIter base_page_iter{stack_entry->handle_, Options()};
    bool is_base_iter_valid = false;
    AdvanceIndexPageIter(base_page_iter, is_base_iter_valid);

    idx_page_builder_.Reset();

    // Merges index entries in the page with the change vector.
    auto cit = changes.begin();

    KvError err;
    // We keep the previous built page in the pipeline before flushing it to
    // storage. This is to redistribute between last two pages in case the last
    // page is sparse.
    MemCachedPage::Handle prev_handle;
    std::string prev_key;
    PageId prev_page_id = MaxPageId;
    std::string_view page_key =
        stack_.size() == 1 ? std::string_view{}
                           : stack_[stack_.size() - 2]->idx_page_iter_.Key();
    std::string curr_page_key{page_key};
    if (stack_entry->handle_)
    {
        prev_page_id = stack_entry->handle_->GetPageId();
    }

    auto add_to_page = [&](std::string_view new_key,
                           uint32_t new_page_id) -> KvError
    {
        bool success =
            idx_page_builder_.Add(new_key, new_page_id, is_leaf_index);
        if (!success)
        {
            err = FinishIndexPage(
                prev_handle, prev_key, prev_page_id, std::move(curr_page_key));
            CHECK_KV_ERR(err);
            curr_page_key = new_key;
            idx_page_builder_.Reset();
            // The first index entry is the leftmost pointer w/o the key.
            idx_page_builder_.Add(
                std::string_view{}, new_page_id, is_leaf_index);
        }
        return KvError::NoError;
    };

    while (is_base_iter_valid && cit != changes.end())
    {
        std::string_view base_key = base_page_iter.Key();
        uint32_t base_page_id = base_page_iter.GetPageId();
        std::string_view change_key{cit->key_.data(), cit->key_.size()};
        uint32_t change_page = cit->page_id_;
        int cmp_ret = cmp->Compare(base_key, change_key);

        enum struct AdvanceType
        {
            PageIter,
            Changes,
            Both
        };

        std::string_view new_key;
        uint32_t new_page_id;
        AdvanceType adv_type;

        if (cmp_ret < 0)
        {
            new_key = base_key;
            new_page_id = base_page_id;
            adv_type = AdvanceType::PageIter;
        }
        else if (cmp_ret == 0)
        {
            adv_type = AdvanceType::Both;
            if (cit->op_ == WriteOp::Delete)
            {
                new_key = std::string_view{};
                new_page_id = MaxPageId;
            }
            else
            {
                new_key = change_key;
                new_page_id = change_page;
            }
        }
        else
        {
            // base_key > change_key
            assert(cit->op_ == WriteOp::Upsert);
            adv_type = AdvanceType::Changes;
            new_key = change_key;
            new_page_id = change_page;
        }

        // The first inserted entry is the leftmost pointer whose key is empty.
        if (!new_key.empty() || new_page_id != MaxPageId)
        {
            KvError err = add_to_page(new_key, new_page_id);
            if (err != KvError::NoError)
            {
                return {MemCachedPage::Handle(), err};
            }
        }

        switch (adv_type)
        {
        case AdvanceType::PageIter:
            AdvanceIndexPageIter(base_page_iter, is_base_iter_valid);
            break;
        case AdvanceType::Changes:
            cit++;
            break;
        default:
            AdvanceIndexPageIter(base_page_iter, is_base_iter_valid);
            cit++;
            break;
        }
    }

    while (is_base_iter_valid)
    {
        std::string_view new_key = base_page_iter.Key();
        uint32_t new_page_id = base_page_iter.GetPageId();
        KvError err = add_to_page(new_key, new_page_id);
        if (err != KvError::NoError)
        {
            return {MemCachedPage::Handle(), err};
        }
        AdvanceIndexPageIter(base_page_iter, is_base_iter_valid);
    }

    while (cit != changes.end())
    {
        if (cit->op_ != WriteOp::Delete)
        {
            std::string_view new_key{cit->key_.data(), cit->key_.size()};
            uint32_t new_page = cit->page_id_;
            KvError err = add_to_page(new_key, new_page);
            if (err != KvError::NoError)
            {
                return {MemCachedPage::Handle(), err};
            }
        }
        ++cit;
    }

    MemCachedPage::Handle new_root;
    if (idx_page_builder_.IsEmpty())
    {
        FreePage(stack_.back()->handle_->GetPageId());
        if (stack_.size() > 1)
        {
            IndexStackEntry *parent = stack_[stack_.size() - 2].get();
            std::string_view page_key = parent->idx_page_iter_.Key();
            parent->changes_.emplace_back(
                std::string(page_key), prev_page_id, WriteOp::Delete);
        }
    }
    else
    {
        bool splited = static_cast<bool>(prev_handle);
        err = FinishIndexPage(
            prev_handle, prev_key, prev_page_id, std::move(curr_page_key));
        if (err != KvError::NoError)
        {
            return {MemCachedPage::Handle(), err};
        }
        err = FlushIndexPage(
            prev_handle, std::move(prev_key), prev_page_id, splited);
        if (err != KvError::NoError)
        {
            return {MemCachedPage::Handle(), err};
        }
        if (!splited)
        {
            new_root = std::move(prev_handle);
        }
    }

    stack_.pop_back();
    return {std::move(new_root), KvError::NoError};
}

KvError BatchWriteTask::FinishIndexPage(MemCachedPage::Handle &prev_handle,
                                        std::string &prev_key,
                                        PageId &prev_page_id,
                                        std::string cur_page_key)
{
    assert(!idx_page_builder_.IsEmpty());
    const uint16_t cur_page_len = idx_page_builder_.CurrentSizeEstimate();
    std::string_view page_view = idx_page_builder_.Finish();
    if (prev_handle)
    {
        // Redistributing only if the current page length is smaller than
        // one quarter of data_page_size and the previous page length is
        // bigger than three quarter of data_page_size.
        const uint16_t one_quarter = Options()->data_page_size >> 2;
        const uint16_t three_quarter = Options()->data_page_size - one_quarter;
        if (cur_page_len < one_quarter && prev_handle &&
            prev_handle->RestartNum() > 1 &&
            prev_handle->ContentLength() > three_quarter)
        {
            page_view = Redistribute(prev_handle, page_view, cur_page_key);
        }

        KvError err = FlushIndexPage(
            prev_handle, std::move(prev_key), prev_page_id, true);
        CHECK_KV_ERR(err);
        prev_handle = MemCachedPage::Handle();
        prev_page_id = MaxPageId;
    }
    MemCachedPage *cur_page = shard->IndexManager()->AllocPage();
    if (cur_page == nullptr)
    {
        return KvError::OutOfMem;
    }
    memcpy(cur_page->PagePtr(), page_view.data(), page_view.size());
    prev_handle = MemCachedPage::Handle(cur_page);
    prev_key = std::move(cur_page_key);
    return KvError::NoError;
}

KvError BatchWriteTask::FlushIndexPage(MemCachedPage::Handle &idx_page,
                                       std::string idx_page_key,
                                       PageId page_id,
                                       bool split)
{
    // Flushes the built index page.
    idx_page->SetPageId(page_id);
    KvError err = WritePage(idx_page);
    if (err != KvError::NoError)
    {
        // The write failed. WritePageCallback leaves a still-pinned page for
        // the caller to reclaim (it cannot free a page the caller pins). Free
        // it here, mirroring TruncateIndexPage: if the page was promoted into
        // the active list on a successful sibling write it is no longer
        // detached and must be left alone.
        MemCachedPage *page = idx_page.Get();
        idx_page.Reset();
        if (page->IsDetached() && !page->IsPinned())
        {
            shard->IndexManager()->FreePage(page);
        }
        return err;
    }

    // The parent node needs to be updated only when the index page splits and
    // the current page is either a newly generated page or the root page.
    if (split && (page_id == MaxPageId || stack_.size() == 1))
    {
        assert(stack_.size() >= 1);
        if (stack_.size() == 1)
        {
            stack_.emplace(stack_.begin(),
                           std::make_unique<IndexStackEntry>(
                               MemCachedPage::Handle(), Options()));
        }

        IndexStackEntry *parent_entry = stack_[stack_.size() - 2].get();
        parent_entry->changes_.emplace_back(
            std::move(idx_page_key), idx_page->GetPageId(), WriteOp::Upsert);
    }
    return KvError::NoError;
}

KvError BatchWriteTask::FinishDataPage(std::string page_key,
                                       PageId page_id,
                                       bool whole_leaf)
{
    const uint16_t cur_page_len = data_page_builder_.CurrentSizeEstimate();
    std::string_view page_view = data_page_builder_.Finish();
    if (page_id == MaxPageId)
    {
        page_id = cow_meta_.mapper_->GetPage();
        DataPage new_data_page(false);
        new_data_page.SetPageId(page_id);
        // Redistributing only if the current page length is smaller than one
        // quarter of data_page_size and the previous page length is bigger than
        // three quarter of data_page_size.
        const uint16_t one_quarter = Options()->data_page_size >> 2;
        const uint16_t three_quarter = Options()->data_page_size - one_quarter;
        DataPage *prev_page = TripleElement(0);
        if (cur_page_len < one_quarter && prev_page != nullptr &&
            prev_page->RestartNum() > 1 &&
            prev_page->ContentLength() > three_quarter)
        {
            // This page is too small, redistribute it with the previous page.
            Page page = Redistribute(*prev_page, page_view);
            new_data_page.SetPage(std::move(page));
            DataPageIter iter(&new_data_page, Options());
            assert(iter.HasNext());
            iter.Next();
            page_key.assign(iter.Key());
        }
        else
        {
            new_data_page.SetPage(Page(true));
            memcpy(new_data_page.PagePtr(), page_view.data(), page_view.size());
        }

        // This is a new data page that does not exist in the tree and has a new
        // page Id.
        KvError err = LeafLinkInsert(std::move(new_data_page));
        CHECK_KV_ERR(err);
        // This is a new page that does not exist in the parent index page.
        // Elevates to the parent index page.
        assert(stack_.back()->changes_.empty() ||
               stack_.back()->changes_.back().key_ < page_key);
        stack_.back()->changes_.emplace_back(
            std::move(page_key), page_id, WriteOp::Upsert);
    }
    else
    {
        DataPage new_page(page_id);
        memcpy(new_page.PagePtr(), page_view.data(), page_view.size());
        if (whole_leaf && merge_short_pages_ &&
            cur_page_len < (Options()->data_page_size >> 2))
        {
            bool removed = false;
            KvError err = CombineWithLeftPage(new_page, page_key, removed);
            CHECK_KV_ERR(err);
            if (removed)
            {
                // The entries are in the left neighbour, which stays in
                // leaf_triple_[0] for the pages that follow.
                return KvError::NoError;
            }
        }
        // This is an existing data page with updated content.
        LeafLinkUpdate(std::move(new_page));
    }
    return ShiftLeafLink();
}

KvError BatchWriteTask::CombineWithLeftPage(DataPage &page,
                                            const std::string &page_key,
                                            bool &removed)
{
    removed = false;
    const PageId left_id = applying_page_.PrevPageId();
    if (page_key.empty() || left_id == MaxPageId)
    {
        // The first child of its index page: its left neighbour, if it has
        // one, is under another index page.
        return KvError::NoError;
    }

    // The left neighbour is in leaf_triple_[0] if the batch has touched it.
    // If not, look at it in the cache first: it is taken into leaf_triple_,
    // and so rewritten, only when it is going to change.
    const bool held = TripleElement(0) != nullptr;
    DataPage cached;
    const DataPage *left = TripleElement(0);
    if (!held)
    {
        auto [loaded, err] = LoadDataPage(left_id);
        CHECK_KV_ERR(err);
        cached = std::move(loaded);
        left = &cached;
    }
    assert(left->GetPageId() == left_id);

    const uint16_t page_size = Options()->data_page_size;
    const uint16_t one_quarter = page_size >> 2;
    const uint16_t three_quarter = page_size - one_quarter;
    const uint16_t cur_len = page.ContentLength();
    const uint16_t left_len = left->ContentLength();
    // One page with the regions of both has one header and one region count
    // less than the two pages.
    const size_t merged_len = size_t(left_len) + cur_len -
                              DataPageBuilder::HeaderSize() - sizeof(uint16_t);
    const bool merge = merged_len <= three_quarter;
    const bool even_out =
        !merge && left_len > three_quarter && left->RestartNum() > 1;
    if (!merge && !even_out)
    {
        return KvError::NoError;
    }

    // Same parent only. Every key under the index page on top of the stack
    // is at or above that page's left bound, and every key under an earlier
    // index page is below it. The page not being the first child is not
    // enough: the batch may have removed all the children before it.
    const std::string_view parent_bound = LeftBound(false);
    if (!parent_bound.empty())
    {
        DataPageIter left_iter(left, Options());
        if (!left_iter.Next() ||
            Comp()->Compare(left_iter.Key(), parent_bound) < 0)
        {
            return KvError::NoError;
        }
    }

    cached.Clear();
    KvError err = LoadTripleElement(0, left_id);
    CHECK_KV_ERR(err);
    DataPage &left_page = leaf_triple_[0];
    assert(left_page.ContentLength() == left_len);
    std::vector<IndexOp> &changes = stack_.back()->changes_;

    if (merge)
    {
        // The left neighbour takes the regions of both pages.
        Page merged(true);
        FastPageBuilder builder(Options());
        builder.Reset(merged.Ptr(), PageType::Data);
        PageRegionIter iter({left_page.PagePtr(), left_len});
        for (; iter.Valid(); iter.Next())
        {
            [[maybe_unused]] bool ok = builder.AddRegion(iter.Region());
            assert(ok);
        }
        for (iter.Reset({page.PagePtr(), cur_len}); iter.Valid(); iter.Next())
        {
            [[maybe_unused]] bool ok = builder.AddRegion(iter.Region());
            assert(ok);
        }
        builder.Finish();
        const PageId left_prev = left_page.PrevPageId();
        const PageId left_next = left_page.NextPageId();
        left_page.SetPage(std::move(merged));
        left_page.SetPrevPageId(left_prev);
        left_page.SetNextPageId(left_next);
        assert(left_page.ContentLength() == merged_len);

        // The leaf leaves the tree the way a leaf with no entries does.
        err = LeafLinkDelete();
        CHECK_KV_ERR(err);
        FreePage(page.GetPageId());
        assert(changes.empty() ||
               Comp()->Compare(changes.back().key_, page_key) < 0);
        changes.emplace_back(page_key, page.GetPageId(), WriteOp::Delete);
        removed = true;
        shard->KvSepCounters().Add(KvSeparationStats::kKeyPagesMerged);
        return KvError::NoError;
    }

    // Even the two pages out, as after a split that leaves a short last
    // page.
    Page evened = Redistribute(left_page, {page.PagePtr(), page_size});
    if (left_page.ContentLength() == left_len)
    {
        // No region of the left neighbour could move.
        if (!held)
        {
            leaf_triple_[0].Clear();
        }
        return KvError::NoError;
    }
    page.SetPage(std::move(evened));
    // The page's new separator: the shortest key above the last entry left
    // in the left neighbour and not above the page's first entry.
    DataPageIter left_iter(&left_page, Options());
    while (left_iter.HasNext())
    {
        left_iter.Next();
    }
    DataPageIter iter(&page, Options());
    [[maybe_unused]] bool has_entry = iter.Next();
    assert(has_entry);
    std::string new_key(
        Comp()->FindShortestSeparator(left_iter.Key(), iter.Key()));
    assert(Comp()->Compare(new_key, page_key) < 0);
    // The page's separator in the parent is replaced. The new one sorts
    // below the old one, and also below the separators of the pages between
    // the two that the batch removed, whose deletions are already queued:
    // it goes in before them to keep the changes in key order.
    auto pos = changes.end();
    while (pos != changes.begin() &&
           Comp()->Compare(new_key, std::prev(pos)->key_) < 0)
    {
        assert(std::prev(pos)->op_ == WriteOp::Delete);
        --pos;
    }
    assert(pos == changes.begin() ||
           Comp()->Compare(std::prev(pos)->key_, new_key) < 0);
    changes.insert(
        pos, IndexOp{std::move(new_key), page.GetPageId(), WriteOp::Upsert});
    changes.emplace_back(page_key, page.GetPageId(), WriteOp::Delete);
    shard->KvSepCounters().Add(KvSeparationStats::kKeyPagesEvened);
    return KvError::NoError;
}

Page BatchWriteTask::Redistribute(DataPage &prev_page,
                                  std::string_view cur_page)
{
    const uint16_t prev_page_len = prev_page.ContentLength();
    const uint16_t cur_page_len =
        DecodeFixed16(cur_page.data() + DataPage::page_size_offset);
    assert(prev_page_len > cur_page_len);
    const uint16_t average_len = (prev_page_len + cur_page_len) >> 1;
    assert(prev_page_len >= average_len);

    PageRegionIter iter({prev_page.PagePtr(), prev_page_len});
    uint16_t preserve_region_cnt = 0;
    // Number of bytes occupied by header and tailer (number of regions).
    uint16_t preserve_len = DataPageBuilder::HeaderSize() + sizeof(uint16_t);
    while (preserve_len < average_len)
    {
        // Skip preserved regions for previous page.
        assert(iter.Valid());
        std::string_view region = iter.Region();
        // Space for region data and region offset
        preserve_len += region.size() + sizeof(uint16_t);
        preserve_region_cnt++;
        iter.Next();
    }
    assert(preserve_len <= prev_page_len);
    Page new_page(true);
    if (preserve_len == prev_page_len)
    {
        // Corner case: can not move any region from the previous page.
        std::memcpy(new_page.Ptr(), cur_page.data(), cur_page.size());
        return new_page;
    }

    // Merge last several regions of previous page with current page.
    FastPageBuilder builder(Options());
    builder.Reset(new_page.Ptr(), PageType::Data);
    for (; iter.Valid(); iter.Next())
    {
        std::string_view region = iter.Region();
        builder.AddRegion(region);
    }
    std::string_view content = cur_page.substr(0, cur_page_len);
    for (iter.Reset(content); iter.Valid(); iter.Next())
    {
        std::string_view region = iter.Region();
        builder.AddRegion(region);
    }
    builder.Finish();

    // Update previous page in-place.
    iter.Reset({prev_page.PagePtr(), prev_page_len});
    builder.Reset(prev_page.PagePtr(), PageType::Data);
    for (uint16_t i = 0; i < preserve_region_cnt; i++)
    {
        // Copy preserved regions.
        std::string_view region = iter.Region();
        builder.AddRegion(region);
        iter.Next();
    }
    builder.Finish();

#ifndef NDEBUG
    assert(prev_page.RestartNum() == preserve_region_cnt);
    assert(prev_page.ContentLength() == preserve_len);
    const uint16_t new_page_len =
        DecodeFixed16(new_page.Ptr() + DataPage::page_size_offset);
    assert(prev_page_len + cur_page_len == preserve_len + new_page_len);
#endif
    return new_page;
}

std::string_view BatchWriteTask::Redistribute(
    MemCachedPage::Handle &prev_handle,
    std::string_view cur_page,
    std::string &cur_page_key)
{
    const uint16_t prev_page_len = prev_handle->ContentLength();
    const uint16_t cur_page_len =
        DecodeFixed16(cur_page.data() + DataPage::page_size_offset);
    cur_page = cur_page.substr(0, cur_page_len);
    assert(prev_page_len > cur_page_len);
    const uint16_t average_len = (prev_page_len + cur_page_len) >> 1;
    assert(prev_page_len >= average_len);

    PageRegionIter region_iter({prev_handle->PagePtr(), prev_page_len});
    uint16_t preserve_region_cnt = 0;
    // Number of bytes occupied by header and tailer (number of regions).
    uint16_t preserve_len = IndexPageBuilder::HeaderSize() + sizeof(uint16_t);
    while (preserve_len < average_len)
    {
        // Skip preserved regions for previous page.
        assert(region_iter.Valid());
        std::string_view region = region_iter.Region();
        // Space for region data and region offset
        preserve_len += region.size() + sizeof(uint16_t);
        preserve_region_cnt++;
        region_iter.Next();
    }
    assert(preserve_len <= prev_page_len);
    if (preserve_len == prev_page_len)
    {
        // Corner case: can not move any region from the previous page.
        return cur_page;
    }

    // Merge last several regions of previous page with current page.
    bool is_leaf_idx = prev_handle->IsPointingToLeaf();
    IndexPageBuilder idx_builder(Options());
    IndexPageIter iter_prev(prev_handle, Options());
    iter_prev.SeekToRestart(preserve_region_cnt);
    iter_prev.Next();
    std::string new_page_key(iter_prev.Key());
    idx_builder.Add({}, iter_prev.GetPageId(), is_leaf_idx);
    while (iter_prev.Next())
    {
        idx_builder.Add(iter_prev.Key(), iter_prev.GetPageId(), is_leaf_idx);
    }
    IndexPageIter iter_cur(cur_page, Options());
    iter_cur.Next();
    assert(iter_cur.Key().empty());
    idx_builder.Add(cur_page_key, iter_cur.GetPageId(), is_leaf_idx);
    while (iter_cur.Next())
    {
        idx_builder.Add(iter_cur.Key(), iter_cur.GetPageId(), is_leaf_idx);
    }
    std::string_view new_page = idx_builder.Finish();
    idx_page_builder_.Swap(idx_builder);
    cur_page_key = std::move(new_page_key);

    // Update previous page in-place.
    FastPageBuilder builder(Options());
    builder.Reset(prev_handle->PagePtr(), TypeOfPage(prev_handle->PagePtr()));
    region_iter.Reset({prev_handle->PagePtr(), prev_page_len});
    for (uint16_t i = 0; i < preserve_region_cnt; i++)
    {
        // Copy preserved regions.
        std::string_view region = region_iter.Region();
        builder.AddRegion(region);
        region_iter.Next();
    }
    builder.Finish();

#ifndef NDEBUG
    assert(prev_handle->RestartNum() == preserve_region_cnt);
    assert(prev_handle->ContentLength() == preserve_len);
#endif
    return new_page;
}

std::string_view BatchWriteTask::LeftBound(bool is_data_page)
{
    size_t level = is_data_page ? 0 : 1;
    auto stack_it = stack_.crbegin() + level;
    while (stack_it != stack_.crend())
    {
        IndexPageIter &idx_iter = (*stack_it)->idx_page_iter_;
        std::string_view idx_key = idx_iter.Key();
        if (!idx_key.empty())
        {
            return idx_key;
        }
        ++stack_it;
    }

    // An empty string for left bound means negative infinity.
    return std::string_view{};
}

std::string BatchWriteTask::RightBound(bool is_data_page)
{
    size_t level = is_data_page ? 0 : 1;
    auto stack_it = stack_.crbegin() + level;
    std::string next_key{};
    while (stack_it != stack_.crend())
    {
        IndexPageIter &idx_iter = (*stack_it)->idx_page_iter_;
        idx_iter.PeekNextKey(next_key);
        if (!next_key.empty())
        {
            return next_key;
        }
        ++stack_it;
    }

    // An empty string for right bound means positive infinity.
    return next_key;
}

KvError BatchWriteTask::DeleteTree(PageId page_id, bool update_prev)
{
    auto [handle, err] = shard->IndexManager()->FindPage(
        cow_meta_.mapper_->GetMapping(), page_id);
    CHECK_KV_ERR(err);
    IndexPageIter iter(handle, Options());

    if (handle->IsPointingToLeaf())
    {
        while (iter.Next())
        {
            err = DeleteDataPage(iter.GetPageId(), update_prev);
            update_prev = false;
            if (err != KvError::NoError)
            {
                return err;
            }
        }
        FreePage(page_id);
        return KvError::NoError;
    }

    while (iter.Next())
    {
        KvError err = DeleteTree(iter.GetPageId(), update_prev);
        update_prev = false;
        if (err != KvError::NoError)
        {
            return err;
        }
    }
    FreePage(page_id);
    return KvError::NoError;
}

KvError BatchWriteTask::DeleteDataPage(PageId page_id, bool update_prev)
{
    auto [page, err] = LoadDataPage(page_id);
    CHECK_KV_ERR(err);
    DataPageIter iter(&page, Options());
    while (iter.Next())
    {
        err = RetireValue(iter.Kind(), iter.Value());
        CHECK_KV_ERR(err);
        uint64_t expire_ts = iter.ExpireTs();
        UpdateTTL(expire_ts, iter.Key(), WriteOp::Delete);
    }
    FreePage(page_id);

    if (!update_prev || page.PrevPageId() == MaxPageId)
    {
        return KvError::NoError;
    }
    // This is the first truncated data page, and the previous data page will
    // become the new tail data page.
    auto [prev_page, err_prev] = LoadDataPageForUpdate(page.PrevPageId());
    if (err_prev != KvError::NoError)
    {
        return err_prev;
    }
    prev_page.SetNextPageId(MaxPageId);
    return WritePage(std::move(prev_page));
}

KvError BatchWriteTask::WriteOverflowValue(std::string_view value)
{
    const KvOptions *opts = Options();
    const uint16_t page_cap = OverflowPage::Capacity(opts, false);
    const uint16_t end_page_cap = OverflowPage::Capacity(opts, true);
    overflow_ptrs_.clear();
    uint32_t end_page_id = MaxPageId;
    std::string_view page_val;
    KvError err;
    std::array<uint32_t, max_overflow_pointers> buf;
    std::span<uint32_t> pointers;

    while (!value.empty())
    {
        // Calculates how many page ids are needed for the next group.
        // Round upward and up to KvOptions::overflow_pointers.
        size_t next_group_size = (value.size() + page_cap - 1) / page_cap;
        next_group_size =
            std::min(next_group_size, size_t(opts->overflow_pointers));
        // Allocate pointers to the next group.
        for (uint8_t i = 0; i < next_group_size; i++)
        {
            buf[i] = cow_meta_.mapper_->GetPage();
        }
        pointers = {buf.data(), next_group_size};
        if (end_page_id == MaxPageId)
        {
            // Store head pointers of this link list in overflow_ptrs_.
            for (uint32_t pg_id : pointers)
            {
                PutFixed32(&overflow_ptrs_, pg_id);
            }
        }
        else
        {
            // Write end page of the previous group that contains pointers to
            // the next group.
            err =
                WritePage(OverflowPage(end_page_id, opts, page_val, pointers));
            CHECK_KV_ERR(err);
        }

        // Write the next overflow pages group.
        uint8_t i = 0;
        for (uint32_t pg_id : pointers)
        {
            i++;
            if (i == opts->overflow_pointers && value.size() > page_cap)
            {
                // The end page of this group can't hold the remaining value.
                // So we need at least one more group.
                end_page_id = pg_id;
                // The end page of a group has a smaller capacity.
                uint16_t page_val_size =
                    std::min(size_t(end_page_cap), value.size());
                page_val = value.substr(0, page_val_size);
                value = value.substr(page_val_size);
                break;
            }
            uint16_t page_val_size = std::min(size_t(page_cap), value.size());
            page_val = value.substr(0, page_val_size);
            value = value.substr(page_val_size);
            err = WritePage(OverflowPage(pg_id, opts, page_val));
            CHECK_KV_ERR(err);
        }
        assert(i == pointers.size());
    }
    return KvError::NoError;
}

KvError BatchWriteTask::RetireValue(ValueKind kind, std::string_view value)
{
    switch (kind)
    {
    case ValueKind::Normal:
        return KvError::NoError;
    case ValueKind::Overflow:
        return DelOverflowValue(value);
    case ValueKind::VeryLarge:
        DelLargeValue(value);
        return KvError::NoError;
    case ValueKind::Pointer:
    {
        DataStream *stream = cow_meta_.data_stream_.get();
        ValuePointer ptr;
        if (stream == nullptr || !ValuePointer::Decode(value, ptr))
        {
            LOG(ERROR) << "bad pointer entry in " << tbl_ident_
                       << (stream == nullptr ? " (classic partition)" : "");
            return KvError::Corrupted;
        }
        stream->RetireLive(ptr);
        return KvError::NoError;
    }
    }
    return KvError::Corrupted;
}

void BatchWriteTask::CountOverflowValue(FilePageId head_position,
                                        uint64_t continuation_pages)
{
    const DataStream *stream = cow_meta_.data_stream_.get();
    KvSeparationCounters &counters = shard->KvSepCounters();
    counters.Add(KvSeparationStats::kOverflowValuesWritten);
    counters.Add(KvSeparationStats::kOverflowContinuationPages,
                 continuation_pages);
    if (stream->FileOf(head_position) !=
        stream->FileOf(head_position + continuation_pages))
    {
        counters.Add(KvSeparationStats::kOverflowValuesCrossingFile);
    }
}

KvError BatchWriteTask::FinishValuePage()
{
    if (!value_page_open_)
    {
        return KvError::NoError;
    }
    value_page_open_ = false;
    std::string_view view = value_page_builder_.Finish();
    Page page(true);
    std::memcpy(page.Ptr(), view.data(), view.size());
    // Data pages of value files are not linked to each other.
    EncodeFixed32(page.Ptr() + DataPage::prev_page_offset, MaxPageId);
    EncodeFixed32(page.Ptr() + DataPage::next_page_offset, MaxPageId);
    KvError err = WriteValuePage(std::move(page), value_page_pos_);
    value_page_builder_.Reset();
    return err;
}

KvError BatchWriteTask::AppendValueEntry(
    std::string_view key,
    std::string_view value,
    uint64_t ts,
    uint64_t expire_ts,
    compression::CompressionType compression_kind)
{
    assert(Separated() && !value.empty());
    const KvOptions *opts = Options();
    const uint32_t page_size = opts->data_page_size;
    ValuePointer ptr;
    bool appended = false;

    // At most two rounds: when the entry (or the head of an overflow entry)
    // does not fit in the open page, the page is written and the entry
    // starts the next one, where it always fits.
    for (int round = 0; round < 2 && !appended; ++round)
    {
        if (!value_page_open_)
        {
            // The page's position is the next position of the data stream.
            // Nothing else is appended to the stream while the page is open,
            // so the pointer can name the position before the page is
            // written.
            value_page_builder_.Reset();
            value_page_pos_ = AllocateValuePage();
            value_page_open_ = true;
        }

        const size_t size_before = value_page_builder_.CurrentSizeEstimate();
        if (value_page_builder_.Add(
                key, value, ValueKind::Normal, ts, expire_ts, compression_kind))
        {
            ptr.position_ = value_page_pos_;
            ptr.entry_size_ =
                value_page_builder_.CurrentSizeEstimate() - size_before;
            appended = true;
            break;
        }

        if (DataPageBuilder::IsOverflowKV(
                key, value.size(), ts, expire_ts, opts))
        {
            // The value does not fit in a page. Its entry is the last entry
            // of the open page, with as much of the value as the page has
            // room for; the rest follows in continuation pages.
            size_t head_size = 0;
            const size_t placed =
                value_page_builder_.AddOverflowHead(key,
                                                    value.size(),
                                                    value,
                                                    ts,
                                                    expire_ts,
                                                    compression_kind,
                                                    head_size);
            if (placed > 0)
            {
                const FilePageId head_pos = value_page_pos_;
                KvError err = FinishValuePage();
                CHECK_KV_ERR(err);

                const size_t payload_cap =
                    page_size - continuation_payload_offset;
                uint64_t continuation_pages = 0;
                size_t offset = placed;
                while (offset < value.size())
                {
                    Page page(true);
                    char *p = page.Ptr();
                    std::memset(p, 0, page_size);
                    SetPageType(p, PageType::Continuation);
                    EncodeFixed64(p + continuation_head_fp_offset, head_pos);
                    const size_t len =
                        std::min(payload_cap, value.size() - offset);
                    std::memcpy(p + continuation_payload_offset,
                                value.data() + offset,
                                len);
                    // The stream is written strictly in order: these pages
                    // take the positions right after the entry's page.
                    const FilePageId pos = AllocateValuePage();
                    assert(pos == head_pos + continuation_pages + 1);
                    err = WriteValuePage(std::move(page), pos);
                    CHECK_KV_ERR(err);
                    offset += len;
                    ++continuation_pages;
                }
                ptr.position_ = head_pos;
                ptr.entry_size_ = head_size + continuation_pages * page_size;
                CountOverflowValue(head_pos, continuation_pages);
                appended = true;
                break;
            }
        }

        // No room in the open page: write it and start the next one.
        KvError err = FinishValuePage();
        CHECK_KV_ERR(err);
    }
    CHECK(appended) << "entry does not fit in an empty data page";

    cow_meta_.data_stream_->AddLive(ptr);
    value_pointer_.clear();
    ptr.AppendTo(value_pointer_);
    return KvError::NoError;
}

KvError BatchWriteTask::DelOverflowValue(std::string_view encoded_ptrs)
{
    std::array<PageId, max_overflow_pointers> pointers;
    uint8_t n_ptrs = DecodeOverflowPointers(encoded_ptrs, pointers);
    for (uint8_t i = 0; i < n_ptrs;)
    {
        PageId page_id = pointers[i];
        if (i == (Options()->overflow_pointers - 1))
        {
            auto [page, err] = LoadOverflowPage(page_id);
            CHECK_KV_ERR(err);
            encoded_ptrs = page.GetEncodedPointers(Options());
            n_ptrs = DecodeOverflowPointers(encoded_ptrs, pointers);
            i = 0;
        }
        else
        {
            i++;
        }
        FreePage(page_id);
    }
    return KvError::NoError;
}

void BatchWriteTask::EnsureSegmentMapper()
{
    if (cow_meta_.segment_mapper_ != nullptr)
    {
        return;
    }
    PageManager *idx_mgr = shard->IndexManager();
    const TableIdent *tbl_id = &cow_meta_.root_handle_.EntryPtr()->tbl_id_;
    auto mapper = std::make_unique<PageMapper>(idx_mgr, tbl_id);
    // Replace the default data-file allocator with a segment-file allocator.
    mapper->file_page_allocator_ = std::make_unique<AppendAllocator>(
        Options()->segments_per_file_shift, 0, 0, 0);
    cow_meta_.segment_mapper_ = std::move(mapper);
    // Register the new mapping snapshot with RootMeta for reference tracking.
    RootMeta *meta = cow_meta_.root_handle_.Get();
    meta->segment_mapping_snapshots_.insert(
        cow_meta_.segment_mapper_->GetMapping());
}

KvError BatchWriteTask::WriteLargeValue(const WriteDataEntry &entry)
{
    // Metadata travels in `val_` when the entry also carries a large value.
    std::string_view metadata{entry.val_};

    if (const IoStringBuffer *iosb =
            std::get_if<IoStringBuffer>(&entry.large_val_);
        iosb != nullptr)
    {
        const auto &fragments = iosb->Fragments();
        const uint32_t num_segments = fragments.size();
        std::vector<const char *> ptrs(num_segments);
        std::vector<uint16_t> buf_indices(num_segments);
        for (uint32_t i = 0; i < num_segments; ++i)
        {
            ptrs[i] = fragments[i].data_;
            buf_indices[i] = fragments[i].buf_index_;
        }
        return WriteLargeValueSegments(
            static_cast<uint32_t>(iosb->Size()), ptrs, buf_indices, metadata);
    }

    if (const auto *pinned =
            std::get_if<std::pair<const char *, size_t>>(&entry.large_val_);
        pinned != nullptr)
    {
        const uint32_t seg_size = Options()->segment_size;
        const char *base = pinned->first;
        const size_t size = pinned->second;
        assert(base != nullptr);
        assert(size > 0);
        const uint32_t num_segments =
            static_cast<uint32_t>((size + seg_size - 1) / seg_size);

        // Writes always flush K = ceil(size / seg_size) full segments to
        // disk -- segment files are allocated at seg_size granularity, and
        // io_uring_prep_write_fixed in WriteSegments reads exactly seg_size
        // bytes per request. The garbage past `size` that ends up on disk is
        // skipped on read via the header's `actual_length` (small payloads)
        // or Phase 6's `tail_size` (contiguous-pinned reads), so it is
        // never surfaced to consumers.
        //
        // The caller's contract is "[base, base + size) is within one
        // registered pinned chunk". When `size` doesn't divide seg_size, the
        // final segment's read range extends to base + K*seg_size, which may
        // fall outside the registered chunk. Two paths:
        //   - Fast path (the common case): if the chunk has slack and
        //     [base, base + K*seg_size) is fully inside it, write all K
        //     segments directly from the caller's pinned memory.
        //   - Fallback: the trailing region crosses the chunk boundary.
        //     Acquire one segment-sized scratch slot from the tail-scratch
        //     pool, copy the meaningful tail into it, zero-pad, and write
        //     the final segment from the scratch slot instead. The first
        //     K-1 segments still write from the caller's memory because
        //     `(K-1) * seg_size < size` by the definition of K.
        // Locate the registered pinned chunk that contains `base`. One
        // linear scan yields the chunk's bounds and its buf_index; the
        // contract checks below are then plain pointer arithmetic.
        AsyncIoManager *io_mgr = IoMgr();
        auto chunk = io_mgr->PinnedChunkFor(base);
        if (!chunk)
        {
            return KvError::InvalidArgs;
        }
        const uint16_t base_buf_index = chunk->buf_index;
        const char *chunk_end = chunk->base + chunk->size;
        // The meaningful range must fit in one chunk.
        if (base + size > chunk_end)
        {
            return KvError::InvalidArgs;
        }
        // Fast path when the rounded-up K * seg_size range also fits in the
        // chunk; otherwise the final segment crosses the chunk boundary and
        // we need a scratch slot.
        const bool needs_scratch =
            (base + static_cast<size_t>(num_segments) * seg_size > chunk_end);

        std::vector<const char *> ptrs(num_segments);
        std::vector<uint16_t> buf_indices(num_segments, base_buf_index);
        for (uint32_t i = 0; i < num_segments; ++i)
        {
            ptrs[i] = base + static_cast<size_t>(i) * seg_size;
        }

        char *scratch_ptr = nullptr;
        uint16_t scratch_buf_index = 0;
        if (needs_scratch)
        {
            scratch_ptr = io_mgr->AcquireTailScratch(scratch_buf_index);
            if (scratch_ptr == nullptr)
            {
                // Pool not allocated (pinned_tail_scratch_slots == 0); the
                // caller's pinned range doesn't extend to K*seg_size, so we
                // can't safely issue the last fixed write.
                return KvError::InvalidArgs;
            }
            const size_t tail_meaningful =
                size - static_cast<size_t>(num_segments - 1) * seg_size;
            assert(tail_meaningful > 0 && tail_meaningful <= seg_size);
            std::memcpy(scratch_ptr,
                        base + static_cast<size_t>(num_segments - 1) * seg_size,
                        tail_meaningful);
            std::memset(
                scratch_ptr + tail_meaningful, 0, seg_size - tail_meaningful);
            ptrs[num_segments - 1] = scratch_ptr;
            buf_indices[num_segments - 1] = scratch_buf_index;
        }

        KvError result = WriteLargeValueSegments(
            static_cast<uint32_t>(size), ptrs, buf_indices, metadata);

        if (needs_scratch)
        {
            io_mgr->ReleaseTailScratch(scratch_ptr);
        }
        return result;
    }

    // HasLargeValue() should gate calls; monostate here is a caller bug.
    assert(false && "WriteLargeValue called on entry without a large value");
    return KvError::InvalidArgs;
}

KvError BatchWriteTask::WriteLargeValueSegments(
    uint32_t actual_length,
    std::span<const char *> ptrs,
    std::span<const uint16_t> buf_indices,
    std::string_view metadata)
{
    assert(ptrs.size() == buf_indices.size());
    EnsureSegmentMapper();

    const uint32_t num_segments = static_cast<uint32_t>(ptrs.size());
    large_value_content_.clear();

    // Allocate logical segment IDs and physical file segment IDs.
    std::vector<PageId> logical_ids(num_segments);
    std::vector<FilePageId> physical_ids(num_segments);
    for (uint32_t i = 0; i < num_segments; ++i)
    {
        auto [logical_id, file_page_id] = AllocateSegment(MaxPageId);
        logical_ids[i] = logical_id;
        physical_ids[i] = file_page_id;
    }

    // Write segments in batches of max_segments_batch.
    for (uint32_t offset = 0; offset < num_segments;
         offset += max_segments_batch)
    {
        uint32_t batch_size =
            std::min(uint32_t(max_segments_batch), num_segments - offset);
        std::array<FilePageId, max_segments_batch> batch_fp_ids;
        std::array<const char *, max_segments_batch> batch_ptrs;
        std::array<uint16_t, max_segments_batch> batch_buf_indices;
        for (uint32_t i = 0; i < batch_size; ++i)
        {
            batch_fp_ids[i] = physical_ids[offset + i];
            batch_ptrs[i] = ptrs[offset + i];
            batch_buf_indices[i] = buf_indices[offset + i];
        }
        KvError err =
            IoMgr()->WriteSegments(tbl_ident_,
                                   {batch_fp_ids.data(), batch_size},
                                   {batch_ptrs.data(), batch_size},
                                   {batch_buf_indices.data(), batch_size});
        CHECK_KV_ERR(err);
    }

    EncodeLargeValueContent(actual_length,
                            {logical_ids.data(), num_segments},
                            large_value_content_,
                            metadata);
    return KvError::NoError;
}

void BatchWriteTask::DelLargeValue(std::string_view encoded_content)
{
    auto header =
        DecodeLargeValueHeader(encoded_content, Options()->segment_size);
    assert(header.has_value());
    std::vector<PageId> segment_ids(header->num_segments);
    bool ok = DecodeLargeValueContent(encoded_content, *header, segment_ids);
    assert(ok);
    (void) ok;
    assert(cow_meta_.segment_mapper_ != nullptr);
    for (uint32_t i = 0; i < header->num_segments; ++i)
    {
        cow_meta_.segment_mapper_->FreePage(segment_ids[i]);
        RecordSegmentMappingDelete(segment_ids[i]);
    }
}

void BatchWriteTask::AdvanceDataPageIter(DataPageIter &iter, bool &is_valid)
{
    is_valid = iter.HasNext() ? iter.Next() : false;
}

void BatchWriteTask::AdvanceIndexPageIter(IndexPageIter &iter, bool &is_valid)
{
    is_valid = iter.HasNext() ? iter.Next() : false;
}

std::pair<MemCachedPage::Handle, KvError> BatchWriteTask::TruncateIndexPage(
    PageId page_id, std::string_view trunc_pos)
{
    auto [handle, err] = shard->IndexManager()->FindPage(
        cow_meta_.mapper_->GetMapping(), page_id);
    if (err != KvError::NoError)
    {
        return {MemCachedPage::Handle(), err};
    }

    const bool is_leaf_idx = handle->IsPointingToLeaf();
    IndexPageBuilder builder(Options());

    auto truncate_sub_node = [&](std::string_view sub_node_key,
                                 PageId sub_node_id) -> KvError
    {
        // truncate sub-node
        if (is_leaf_idx)
        {
            auto [truncated, trunc_err] =
                TruncateDataPage(sub_node_id, trunc_pos);
            CHECK_KV_ERR(trunc_err);
            if (truncated)
            {
                // This sub-node is partially truncated
                builder.Add(sub_node_key, sub_node_id, is_leaf_idx);
            }
        }
        else
        {
            auto [sub_handle, trunc_err] =
                TruncateIndexPage(sub_node_id, trunc_pos);
            CHECK_KV_ERR(trunc_err);
            if (sub_handle)
            {
                // This sub-node is partially truncated
                builder.Add(sub_node_key, sub_node_id, is_leaf_idx);
            }
        }
        return KvError::NoError;
    };

    auto delete_sub_node = [this, is_leaf_idx](std::string_view sub_node_key,
                                               PageId sub_node_id,
                                               bool is_trunc_begin) -> KvError
    {
        // delete whole sub-node
        if (is_leaf_idx)
        {
            return DeleteDataPage(sub_node_id, is_trunc_begin);
        }
        else
        {
            return DeleteTree(sub_node_id, is_trunc_begin);
        }
    };

    IndexPageIter iter(handle, Options());
    CHECK(iter.Next());
    std::string sub_node_key = {};
    PageId sub_node_id = iter.GetPageId();

    // Depth first search recursively
    bool cut_point_found = false;
    while (iter.Next())
    {
        std::string_view next_node_key = iter.Key();
        PageId next_node_id = iter.GetPageId();

        if (cut_point_found)
        {
            // Delete all sub-nodes bigger than cutting point.
            err = delete_sub_node(sub_node_key, sub_node_id, false);
            if (err != KvError::NoError)
            {
                return {MemCachedPage::Handle(), err};
            }
        }
        else if (Comp()->Compare(trunc_pos, next_node_key) >= 0)
        {
            // Preserve this sub-node smaller than cutting point.
            builder.Add(sub_node_key, sub_node_id, is_leaf_idx);
        }
        else
        {
            // Mark cutting point has been found to reduce string comparison.
            cut_point_found = true;
            if (Comp()->Compare(trunc_pos, sub_node_key) > 0)
            {
                // Truncate the biggest sub-node smaller than trunc_pos.
                err = truncate_sub_node(sub_node_key, sub_node_id);
            }
            else
            {
                // Delete sub-node equal to trunc_pos.
                assert(Comp()->Compare(trunc_pos, sub_node_key) == 0);
                err = delete_sub_node(sub_node_key, sub_node_id, true);
            }
            if (err != KvError::NoError)
            {
                return {MemCachedPage::Handle(), err};
            }
        }

        sub_node_key = next_node_key;
        sub_node_id = next_node_id;
    }
    if (cut_point_found)
    {
        err = delete_sub_node(sub_node_key, sub_node_id, false);
    }
    else if (Comp()->Compare(trunc_pos, sub_node_key) > 0)
    {
        err = truncate_sub_node(sub_node_key, sub_node_id);
    }
    else
    {
        err = delete_sub_node(sub_node_key, sub_node_id, true);
    }
    if (err != KvError::NoError)
    {
        return {MemCachedPage::Handle(), err};
    }

    if (builder.IsEmpty())
    {
        // This index page is wholly deleted
        FreePage(page_id);
        return {MemCachedPage::Handle(), KvError::NoError};
    }
    // This index page is partially truncated
    MemCachedPage *new_page = shard->IndexManager()->AllocPage();
    if (new_page == nullptr)
    {
        return {MemCachedPage::Handle(), KvError::OutOfMem};
    }
    MemCachedPage::Handle new_handle(new_page);
    std::string_view page_view = builder.Finish();
    memcpy(new_handle->PagePtr(), page_view.data(), page_view.size());
    new_handle->SetPageId(page_id);
    err = WritePage(new_handle);
    if (err != KvError::NoError)
    {
        MemCachedPage *page = new_handle.Get();
        new_handle.Reset();
        CHECK(page->IsDetached());
        CHECK(!page->IsPinned());
        shard->IndexManager()->FreePage(page);
        return {MemCachedPage::Handle(), err};
    }
    return {std::move(new_handle), KvError::NoError};
}

KvError BatchWriteTask::Truncate(std::string_view trunc_pos)
{
    KvError err = MakeCowRoot();
    CHECK_KV_ERR(err);
    if (cow_meta_.root_id_ == MaxPageId)
    {
        return KvError::NoError;
    }
    // Truncation removes whole pages without looking at their entries, so it
    // has no changes to log: its commit writes the key pages.
    log_changes_ = false;

    if (trunc_pos.empty())
    {
        // Full partition truncation: recycle all mapped pages without
        // traversing the tree.
        do_update_ttl_ = false;
        ttl_batch_.clear();

        MappingSnapshot *mapping = cow_meta_.mapper_->GetMapping();
        const auto &mapping_tbl = mapping->mapping_tbl_;
        for (PageId page_id = 0; page_id < mapping_tbl.size(); ++page_id)
        {
            uint64_t val = mapping_tbl.Get(page_id);
            auto val_type = MappingSnapshot::GetValType(val);
            if (val_type == MappingSnapshot::ValType::Invalid ||
                val_type == MappingSnapshot::ValType::PageId)
            {
                continue;
            }

            FreePage(page_id);
        }
        if (cow_meta_.data_stream_ != nullptr)
        {
            // Separated layout: with every key page gone, no entry of the
            // data stream is live any more. No key page is read for this.
            cow_meta_.data_stream_->RetireAll();
        }

        cow_meta_.root_id_ = MaxPageId;
        cow_meta_.ttl_root_id_ = MaxPageId;
        cow_meta_.next_expire_ts_ = 0;
        wal_builder_.Reset();
        return UpdateMeta();
    }

    // Partial truncation
    do_update_ttl_ = true;
    auto [new_root, error] = TruncateIndexPage(cow_meta_.root_id_, trunc_pos);
    CHECK_KV_ERR(error);
    cow_meta_.root_id_ = new_root ? new_root->GetPageId() : MaxPageId;
    err = ApplyTTLBatch();
    CHECK_KV_ERR(err);
    return UpdateMeta();
}

KvError BatchWriteTask::Drop()
{
    // 1. Delete the manifest (local, and cloud copy in cloud mode).
    KvError err = IoMgr()->DropManifest(tbl_ident_);
    if (err != KvError::NoError)
    {
        LOG(ERROR) << "Drop: DropManifest failed for " << tbl_ident_.ToString()
                   << ": " << ErrorString(err);
        return err;
    }

    // 2. Clear the in-memory RootMeta.  The entry cannot be Erase'd here
    //    because a concurrent read may hold a Handle (ref_cnt_ > 0) while
    //    yielded on IO.  Instead we clear the fields; when the last reader
    //    Unpins and ref_cnt_ reaches 0, RootMetaMgr will enqueue the entry
    //    for deferred Erase.
    RootMetaMgr *root_meta_mgr = shard->IndexManager()->RootMetaManager();
    auto *entry = root_meta_mgr->Find(tbl_ident_);
    if (entry != nullptr)
    {
        RootMeta &meta = entry->meta_;
        meta.root_id_ = MaxPageId;
        meta.ttl_root_id_ = MaxPageId;
        meta.manifest_size_ = 0;
        meta.next_expire_ts_ = 0;
        meta.mapper_.reset();
        shard->IndexManager()->SetDataStream(meta, nullptr);
        meta.key_log_ = KeyLogState();
        meta.mapping_snapshots_.clear();
        meta.compression_.reset();
        root_meta_mgr->UpdateBytes(entry, 0);
    }

    // 3. Schedule mode-aware GC. In cloud mode it removes orphaned objects
    //    before cleaning the local cache; other modes clean local files.
    if (Options()->data_append_mode)
    {
        shard->TryAddFileGc(tbl_ident_);
    }

    return KvError::NoError;
}

std::pair<bool, KvError> BatchWriteTask::TruncateDataPage(
    PageId page_id, std::string_view trunc_pos)
{
    auto [page, err] = LoadDataPage(page_id);
    if (err != KvError::NoError)
    {
        return {true, err};
    }

    const Comparator *cmp = shard->IndexManager()->GetComparator();
    DataPageIter iter{&page, Options()};
    data_page_builder_.Reset();
    bool has_trunc_tail = false;
    while (iter.Next())
    {
        if (cmp->Compare(iter.Key(), trunc_pos) >= 0)
        {
            has_trunc_tail = true;
            break;
        }
        if (iter.Kind() == ValueKind::Pointer && !Separated())
        {
            // A classic partition never writes a pointer.
            return {true, KvError::Corrupted};
        }
        data_page_builder_.Add(iter.Key(),
                               iter.Value(),
                               iter.Kind(),
                               iter.Timestamp(),
                               iter.ExpireTs(),
                               iter.CompressionType());
    }
    if (has_trunc_tail)
    {
        do
        {
            err = RetireValue(iter.Kind(), iter.Value());
            if (err != KvError::NoError)
            {
                return {true, err};
            }
            uint64_t expire_ts = iter.ExpireTs();
            UpdateTTL(expire_ts, iter.Key(), WriteOp::Delete);
        } while (iter.Next());
    }

    if (data_page_builder_.IsEmpty())
    {
        FreePage(page.GetPageId());

        uint32_t prev_page_id = page.PrevPageId();
        if (prev_page_id == MaxPageId)
        {
            return {false, KvError::NoError};
        }
        // The previous data page will become the new tail data page.
        // We don't need to update the previous page id of the next data page.
        auto [prev_page, err] = LoadDataPageForUpdate(prev_page_id);
        if (err != KvError::NoError)
        {
            return {false, err};
        }
        prev_page.SetNextPageId(MaxPageId);
        err = WritePage(std::move(prev_page));
        return {false, err};
    }
    else
    {
        // This currently updated data page will become the new tail data page.
        DataPage new_page(page_id);
        std::string_view page_view = data_page_builder_.Finish();
        memcpy(new_page.PagePtr(), page_view.data(), page_view.size());
        new_page.SetNextPageId(MaxPageId);
        new_page.SetPrevPageId(page.PrevPageId());
        err = WritePage(std::move(new_page));
        return {true, err};
    }
}

KvError BatchWriteTask::CleanExpiredKeys(uint64_t expiry_clock)
{
    // Scan from leftmost to get all expired keys.
    std::vector<DataPage> prefetched_pages;
    std::vector<Page> read_pages;
    ScanIterator iter(tbl_ident_, prefetched_pages, read_pages);
    KvError err = iter.Seek({}, true);
    if (err != KvError::NoError)
    {
        if (err == KvError::EndOfFile)
        {
            // TTL tree is empty.
            return KvError::NoError;
        }
        else
        {
            LOG(ERROR) << "failed to clean expired keys: " << ErrorString(err);
            return err;
        }
    }

    std::vector<WriteDataEntry> data_batch, ttl_batch;
    data_batch.reserve(128);
    ttl_batch.reserve(128);
    const uint64_t now_ts_ms = ExpiryTimeMs(expiry_clock);
    uint64_t next_expire_ts = 0;
    do
    {
        std::string_view ttl_key = iter.Key();
        uint64_t expire_ts = BigEndianToNative(DecodeFixed64(ttl_key.data()));
        if (expire_ts > now_ts_ms)
        {
            next_expire_ts = expire_ts;
            break;
        }
        ttl_batch.emplace_back(std::string(ttl_key), "", 0, WriteOp::Delete);
        std::string key(ttl_key.substr(8));
        // The TTL tree lists the key's current version, whatever its
        // timestamp: this delete is newer than any.
        data_batch.emplace_back(
            std::move(key), "", UINT64_MAX, WriteOp::Delete, expire_ts);
    } while (iter.Next() == KvError::NoError);

    if (ttl_batch.empty())
    {
        return KvError::NoError;
    }

    err = MakeCowRoot();
    CHECK_KV_ERR(err);
    assert(cow_meta_.next_expire_ts_ != 0 &&
           cow_meta_.next_expire_ts_ <= now_ts_ms);

    std::sort(data_batch.begin(), data_batch.end());
    SetBatch(data_batch);
    err = ApplyBatch(cow_meta_.root_id_, false, now_ts_ms);
    CHECK_KV_ERR(err);

    assert(std::is_sorted(ttl_batch.begin(), ttl_batch.end()));
    SetBatch(ttl_batch);
    err = ApplyBatch(cow_meta_.ttl_root_id_, false, 0);
    CHECK_KV_ERR(err);
    cow_meta_.next_expire_ts_ = next_expire_ts;
    return UpdateMeta();
}

void BatchWriteTask::UpdateTTL(uint64_t expire_ts,
                               std::string_view key,
                               WriteOp op)
{
    if (do_update_ttl_ && expire_ts != 0)
    {
        std::string ttl_key;
        ttl_key.resize(sizeof(expire_ts) + key.size());
        EncodeFixed64(ttl_key.data(), ToBigEndian(expire_ts));
        std::memcpy(ttl_key.data() + sizeof(expire_ts), key.data(), key.size());
        ttl_batch_.emplace_back(std::move(ttl_key), "", 0, op, 0);
        if (op == WriteOp::Upsert)
        {
            uint64_t next_ts = cow_meta_.next_expire_ts_;
            cow_meta_.next_expire_ts_ =
                next_ts == 0 ? expire_ts : std::min(next_ts, expire_ts);
        }
    }
}

}  // namespace eloqstore
