#include "tasks/scan_task.h"

#include <glog/logging.h>

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "async_io_manager.h"
#include "error.h"
#include "kv_options.h"
#include "storage/data_stream.h"
#include "storage/page_mapper.h"
#include "storage/shard.h"

namespace eloqstore
{
ScanIterator::ScanIterator(const TableIdent &tbl_id,
                           std::vector<DataPage> &prefetched_pages,
                           std::vector<Page> &read_pages,
                           size_t prefetch_pages)
    : tbl_id_(tbl_id),
      prefetch_page_num_(prefetch_pages),
      mapping_(),
      iter_(nullptr, Options()),
      prefetched_pages_(&prefetched_pages),
      read_pages_(&read_pages)
{
    prefetched_pages_->reserve(prefetch_page_num_);
    read_pages_->reserve(prefetch_page_num_);
}

ScanIterator::~ScanIterator()
{
    ClearIndexStack();
}

KvError ScanIterator::Seek(std::string_view key, bool ttl)
{
    ResetPrefetchState();
    ClearIndexStack();
    auto [root_handle, err] = shard->IndexManager()->FindRoot(tbl_id_);
    CHECK_KV_ERR(err);
    root_handle_ = std::move(root_handle);
    RootMeta *meta = root_handle_.Get();
    root_id_ = ttl ? meta->ttl_root_id_ : meta->root_id_;
    if (root_id_ == MaxPageId)
    {
        return KvError::EndOfFile;
    }
    compression_ = meta->compression_.get();
    separated_ = meta->data_stream_ != nullptr;
    ttl_ = ttl;
    mapping_ = meta->mapper_->GetMappingSnapshot();

    err = BuildIndexStack(key);
    CHECK_KV_ERR(err);

    err = PrefetchFromStack();
    CHECK_KV_ERR(err);

    err = ConsumePrefetchedPage();
    CHECK_KV_ERR(err);

    if (!iter_.Seek(key))
    {
        err = Next();
        CHECK_KV_ERR(err);
    }
    return KvError::NoError;
}

void ScanIterator::ResetPrefetchState()
{
    prefetched_offset_ = 0;
    prefetched_count_ = 0;
    prefetched_pages_->clear();
    read_pages_->clear();
}

void ScanIterator::ClearIndexStack()
{
    index_stack_.clear();
}

KvError ScanIterator::BuildIndexStack(std::string_view key)
{
    PageId page_id = root_id_;
    while (true)
    {
        auto [handle, err] =
            shard->IndexManager()->FindPage(mapping_.Get(), page_id);
        if (err != KvError::NoError)
        {
            ClearIndexStack();
            return err;
        }
        IndexPageIter idx_it{handle, Options()};
        idx_it.Seek(key);
        index_stack_.emplace_back(std::move(handle), std::move(idx_it));
        auto &back = index_stack_.back();
        if (back.iter.GetPageId() == MaxPageId)
        {
            ClearIndexStack();
            return KvError::EndOfFile;
        }
        PageId child_id = back.iter.GetPageId();
        if (back.handle->IsPointingToLeaf())
        {
            return KvError::NoError;
        }
        page_id = child_id;
    }
}

KvError ScanIterator::AdvanceToNextLeaf()
{
    while (!index_stack_.empty())
    {
        auto &frame = index_stack_.back();
        if (frame.iter.HasNext() && frame.iter.Next())
        {
            PageId child_id = frame.iter.GetPageId();
            if (frame.handle->IsPointingToLeaf())
            {
                return KvError::NoError;
            }

            PageId descend_id = child_id;
            while (true)
            {
                auto [handle, err] =
                    shard->IndexManager()->FindPage(mapping_.Get(), descend_id);
                if (err != KvError::NoError)
                {
                    ClearIndexStack();
                    return err;
                }
                IndexPageIter it{handle, Options()};
                bool ok = it.Next();
                CHECK(ok);
                index_stack_.emplace_back(std::move(handle), std::move(it));
                PageId next_child = it.GetPageId();
                if (index_stack_.back().handle->IsPointingToLeaf())
                {
                    return KvError::NoError;
                }
                descend_id = next_child;
            }
        }
        index_stack_.pop_back();
    }
    return KvError::EndOfFile;
}

KvError ScanIterator::PrefetchFromStack()
{
    ResetPrefetchState();
    if (index_stack_.empty())
    {
        return KvError::EndOfFile;
    }

    size_t leaf_cnt = 0;
    prefetched_file_page_ids_.fill(MaxFilePageId);
    prefetched_leaf_ids_.fill(MaxPageId);

    // Key pages of a separated partition are always cached, so they come
    // from the page cache, one per call: a batch would be loaded one page
    // after the other on a miss, and one key page already holds the entries
    // of many data pages. Classic leaves are read from storage in batches,
    // with or without the data page cache.
    // The leaves of its TTL tree are read in batches too, unless some pages
    // may be in memory only (docs/design/key_log.md).
    const bool from_cache =
        separated_ && (!ttl_ || !mapping_->held_pages_.empty());
    const size_t want = from_cache ? 1 : prefetch_page_num_;
    PageId leaf_id = index_stack_.back().iter.GetPageId();
    while (leaf_cnt < want && leaf_id != MaxPageId)
    {
        prefetched_leaf_ids_[leaf_cnt] = leaf_id;
        FilePageId file_id = mapping_->ToFilePage(leaf_id);
        assert(from_cache || file_id != MaxFilePageId);
        prefetched_file_page_ids_[leaf_cnt] = file_id;
        ++leaf_cnt;

        bool reached_limit = leaf_cnt >= want;
        if (reached_limit)
        {
            KvError err = AdvanceToNextLeaf();
            if (err != KvError::NoError && err != KvError::EndOfFile)
            {
                return err;
            }
            break;
        }

        KvError err = AdvanceToNextLeaf();
        if (err == KvError::EndOfFile)
        {
            break;
        }
        CHECK_KV_ERR(err);
        if (!index_stack_.empty())
        {
            leaf_id = index_stack_.back().iter.GetPageId();
        }
        else
        {
            leaf_id = MaxPageId;
        }
    }

    if (from_cache)
    {
        // Taken from the cache instead of read from storage again. A miss
        // loads the page and caches it.
        for (size_t i = 0; i < leaf_cnt; ++i)
        {
            auto [page, err] = LoadDataPage(
                mapping_.Get(), prefetched_leaf_ids_[i], /*use_cache=*/true);
            CHECK_KV_ERR(err);
            prefetched_pages_->emplace_back(std::move(page));
        }
    }
    else
    {
        KvError err = IoMgr()->ReadPages(
            tbl_id_,
            std::span<FilePageId>(prefetched_file_page_ids_.data(), leaf_cnt),
            *read_pages_);
        CHECK_KV_ERR(err);
        assert(read_pages_->size() == leaf_cnt);

        for (size_t i = 0; i < read_pages_->size(); ++i)
        {
            prefetched_pages_->emplace_back(prefetched_leaf_ids_[i],
                                            std::move((*read_pages_)[i]));
        }
    }
    prefetched_count_ = prefetched_pages_->size();
    prefetched_offset_ = 0;
    return prefetched_count_ == 0 ? KvError::EndOfFile : KvError::NoError;
}

KvError ScanIterator::ConsumePrefetchedPage()
{
    if (prefetched_offset_ >= prefetched_count_)
    {
        return KvError::EndOfFile;
    }
    data_page_ = std::move((*prefetched_pages_)[prefetched_offset_++]);
    iter_.Reset(&data_page_, Options()->data_page_size);
    assert(iter_.HasNext());
    return KvError::NoError;
}

KvError ScanIterator::LoadNextDataPage()
{
    if (prefetched_offset_ >= prefetched_count_)
    {
        KvError err = PrefetchFromStack();
        if (err != KvError::NoError)
        {
            return err;
        }
    }
    return ConsumePrefetchedPage();
}

KvError ScanIterator::Next()
{
    if (!iter_.HasNext())
    {
        KvError err = LoadNextDataPage();
        if (err != KvError::NoError)
        {
            return err;
        }
    }
    iter_.Next();
    return KvError::NoError;
}

std::string_view ScanIterator::Key() const
{
    return iter_.Key();
}

ValueKind ScanIterator::Kind() const
{
    return iter_.Kind();
}

const char *ScanIterator::ReadAheadPage(FilePageId position) const
{
    auto it = std::lower_bound(
        read_ahead_positions_.begin(), read_ahead_positions_.end(), position);
    if (it == read_ahead_positions_.end() || *it != position)
    {
        return nullptr;
    }
    return read_ahead_buf_.data() +
           static_cast<size_t>(it - read_ahead_positions_.begin()) *
               Options()->data_page_size;
}

KvError ScanIterator::ReadAhead(size_t ahead_entries, size_t ahead_bytes)
{
    read_ahead_positions_.clear();
    // Walk the entries from the current one on with a second iterator over
    // the same key page.
    DataPageIter walk(&data_page_, Options());
    if (!walk.Seek(iter_.Key()))
    {
        return KvError::NoError;
    }
    size_t entries = 0;
    size_t bytes = 0;
    do
    {
        // The current entry is always inside the scan: the caller is taking
        // it. Those after it are read ahead only up to the end of the scan.
        if (entries > 0 && !end_key_.empty())
        {
            const int cmp = Comp()->Compare(walk.Key(), end_key_);
            if (cmp > 0 || (cmp == 0 && !end_inclusive_))
            {
                break;
            }
        }
        if (walk.Kind() == ValueKind::Pointer)
        {
            ValuePointer ptr;
            if (!ValuePointer::Decode(walk.Value(), ptr))
            {
                LOG(ERROR) << "malformed value pointer in " << tbl_id_;
                return KvError::Corrupted;
            }
            read_ahead_positions_.push_back(ptr.position_);
            bytes += ptr.entry_size_;
        }
        ++entries;
    } while (entries < ahead_entries &&
             (ahead_bytes == 0 || bytes < ahead_bytes) &&
             read_ahead_positions_.size() < kReadAheadPages && walk.HasNext() &&
             (walk.Next(), true));

    std::sort(read_ahead_positions_.begin(), read_ahead_positions_.end());
    read_ahead_positions_.erase(
        std::unique(read_ahead_positions_.begin(), read_ahead_positions_.end()),
        read_ahead_positions_.end());
    if (read_ahead_positions_.empty())
    {
        return KvError::NoError;
    }
    // Adjacent positions become one range.
    std::vector<AsyncIoManager::ValuePageRange> ranges;
    for (FilePageId position : read_ahead_positions_)
    {
        if (!ranges.empty() &&
            ranges.back().position_ + ranges.back().page_cnt_ == position)
        {
            ++ranges.back().page_cnt_;
        }
        else
        {
            ranges.push_back({position, 1});
        }
    }
    read_ahead_buf_.resize(read_ahead_positions_.size() *
                           static_cast<size_t>(Options()->data_page_size));
    KvError err =
        IoMgr()->ReadValueRanges(tbl_id_, ranges, read_ahead_buf_.data());
    if (err != KvError::NoError)
    {
        read_ahead_positions_.clear();
    }
    return err;
}

KvError ScanIterator::ResolveValue(std::string &value,
                                   size_t ahead_entries,
                                   size_t ahead_bytes)
{
    if (iter_.Kind() == ValueKind::VeryLarge)
    {
        return KvError::LargeValueUnsupported;
    }
    if (iter_.Kind() == ValueKind::Pointer && separated_)
    {
        ValuePointer ptr;
        if (!ValuePointer::Decode(iter_.Value(), ptr))
        {
            LOG(ERROR) << "malformed value pointer in " << tbl_id_;
            return KvError::Corrupted;
        }
        const char *head = ReadAheadPage(ptr.position_);
        if (head == nullptr)
        {
            KvError err =
                ReadAhead(std::max<size_t>(ahead_entries, 1), ahead_bytes);
            CHECK_KV_ERR(err);
            head = ReadAheadPage(ptr.position_);
        }
        return ReadPointedValue(
            tbl_id_, iter_.Key(), iter_.Value(), value, compression_, head);
    }
    return eloqstore::ResolveValueOrMetadata(tbl_id_,
                                             mapping_.Get(),
                                             iter_,
                                             value,
                                             compression_,
                                             /*extract_metadata=*/true,
                                             separated_);
}

uint64_t ScanIterator::ExpireTs() const
{
    return iter_.ExpireTs();
}

uint64_t ScanIterator::Timestamp() const
{
    return iter_.Timestamp();
}

MappingSnapshot *ScanIterator::Mapping() const
{
    return mapping_.Get();
}

KvError ScanTask::Scan()
{
    const TableIdent &tbl_id = req_->TableId();
    auto req = static_cast<ScanRequest *>(req_);
    assert(req->page_entries_ > 0 && req->page_size_ > 0);
    req->num_entries_ = 0;
    req->has_remaining_ = false;
    size_t result_size = 0;

    ScanIterator iter(
        tbl_id, prefetched_pages_, read_pages_, req->PrefetchPageNum());
    /**
     * Counts, on every way out, the entries the scan returns from a
     * separated partition: with the data pages scans read, that gives the
     * pages read per entry returned.
     */
    struct ReturnedCounter
    {
        const ScanRequest *req_;
        const ScanIterator *iter_;
        ~ReturnedCounter()
        {
            if (iter_->Separated() && req_->num_entries_ > 0)
            {
                shard->KvSepCounters().Add(
                    KvSeparationStats::kScanEntriesReturned,
                    req_->num_entries_);
            }
        }
    } returned_counter{req, &iter};
    iter.SetEndKey(req->EndKey(), req->end_inclusive_);
    KvError err = iter.Seek(req->BeginKey());
    if (err != KvError::NoError)
    {
        return err == KvError::EndOfFile ? KvError::NoError : err;
    }

    if (!req->begin_inclusive_ &&
        Comp()->Compare(iter.Key(), req->BeginKey()) == 0)
    {
        err = iter.Next();
        if (err != KvError::NoError)
        {
            return err == KvError::EndOfFile ? KvError::NoError : err;
        }
    }

    while (req->EndKey().empty() ||
           Comp()->Compare(iter.Key(), req->EndKey()) < 0 ||
           (req->end_inclusive_ &&
            Comp()->Compare(iter.Key(), req->EndKey()) == 0))
    {
        // Check entries number limit.
        if (req->num_entries_ == req->page_entries_)
        {
            req->has_remaining_ = true;
            break;
        }

        // Reuse a pooled slot (extra slots beyond num_entries_ are scratch
        // space; num_entries_ tracks the valid prefix).
        KvEntry &entry = req->num_entries_ < req->entries_.size()
                             ? req->entries_[req->num_entries_]
                             : req->entries_.emplace_back();

        // What the request can still take bounds what the iterator reads
        // ahead for the entries after this one.
        err = iter.ResolveValue(
            entry.value_,
            req->page_entries_ - req->num_entries_,
            req->page_size_ > result_size ? req->page_size_ - result_size : 1);
        assert(err != KvError::EndOfFile);
        CHECK_KV_ERR(err);

        // Check result size limit.
        const size_t entry_size = iter.Key().size() + entry.value_.size() +
                                  sizeof(iter.Timestamp()) +
                                  sizeof(iter.ExpireTs());
        if (result_size > 0 && result_size + entry_size > req->page_size_)
        {
            req->has_remaining_ = true;
            break;
        }
        result_size += entry_size;
        req->num_entries_++;
        entry.key_.assign(iter.Key());
        entry.timestamp_ = iter.Timestamp();
        entry.expire_ts_ = iter.ExpireTs();

        err = iter.Next();
        if (err != KvError::NoError)
        {
            return err == KvError::EndOfFile ? KvError::NoError : err;
        }
    }
    return KvError::NoError;
}
}  // namespace eloqstore
