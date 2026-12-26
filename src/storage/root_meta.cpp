#include "storage/root_meta.h"

#include <glog/logging.h>

#include <algorithm>
#include <cassert>
#include <string>
#include <string_view>
#include <vector>

#include "coding.h"
#include "storage/page_manager.h"
#include "storage/page_mapper.h"
#include "types.h"

namespace eloqstore
{

RootMeta::RootMeta()
    : compression_(std::make_shared<compression::DictCompression>())
{
}

ManifestBuilder::ManifestBuilder()
{
    Reset();
}

void ManifestBuilder::UpdateMapping(PageId page_id, FilePageId file_page_id)
{
    if (!resized_for_mapping_bytes_len_)
    {
        // When changing mapping with ManifestBuilder, mapping info will be
        // appended to buf_ directly, so we should pre-allocate space for
        // mapping_bytes_len and update them later.
        CHECK(buff_.size() == header_bytes);
        buff_.resize(buff_.size() + 4);
        resized_for_mapping_bytes_len_ = true;
    }

    buff_.AppendVarint32(page_id);
    buff_.AppendVarint64(MappingSnapshot::EncodeFilePageId(file_page_id));
}

void ManifestBuilder::DeleteMapping(PageId page_id)
{
    if (!resized_for_mapping_bytes_len_)
    {
        CHECK(buff_.size() == header_bytes);
        buff_.resize(buff_.size() + 4);
        resized_for_mapping_bytes_len_ = true;
    }

    buff_.AppendVarint32(page_id);
    buff_.AppendVarint64(MappingSnapshot::InvalidValue);
}

void ManifestBuilder::AppendBranchManifestMetadata(
    std::string_view branch_metadata)
{
    CHECK(resized_for_mapping_bytes_len_ || buff_.size() == header_bytes);
    if (!resized_for_mapping_bytes_len_)
    {
        buff_.resize(buff_.size() + 4);
        resized_for_mapping_bytes_len_ = true;
    }
    // update the mapping_len(4B)
    uint32_t mapping_len =
        static_cast<uint32_t>(buff_.size() - header_bytes - 4);
    EncodeFixed32(buff_.data() + header_bytes, mapping_len);
    // append branch_metadata with Fixed32 length prefix so replayer can skip it
    uint32_t branch_meta_len = static_cast<uint32_t>(branch_metadata.size());
    size_t branch_len_offset = buff_.size();
    buff_.resize(buff_.size() + 4);
    buff_.append(branch_metadata);
    EncodeFixed32(buff_.data() + branch_len_offset, branch_meta_len);
}

void ManifestBuilder::AppendSegmentMapping(std::string_view segment_mapping)
{
    buff_.append(segment_mapping);
}

void ManifestBuilder::AppendSeparatedSection(std::string_view section)
{
    buff_.append(section);
}

std::string_view ManifestBuilder::Snapshot(
    PageId root_id,
    PageId ttl_root,
    const MappingSnapshot *mapping,
    FilePageId max_fp_id,
    std::string_view dict_bytes,
    const BranchManifestMetadata &branch_metadata,
    const MappingSnapshot *segment_mapping,
    FilePageId max_segment_fp_id,
    std::string_view separated_section)
{
    std::string branch_metadata_str =
        SerializeBranchManifestMetadata(branch_metadata);

    Reset();
    buff_.reserve(4 + 8 * (mapping->mapping_tbl_.size() + 1) + 4 +
                  branch_metadata_str.size());
    buff_.AppendVarint64(max_fp_id);
    buff_.AppendVarint32(dict_bytes.size());
    buff_.append(dict_bytes.data(), dict_bytes.size());
    // mapping_bytes_len(4B)
    size_t mapping_bytes_len_offset = buff_.size();
    buff_.resize(buff_.size() + 4);
    // mapping_tbl
    mapping->Serialize(buff_);
    // update the mapping_bytes_len
    uint32_t mapping_bytes_len =
        static_cast<uint32_t>(buff_.size() - mapping_bytes_len_offset - 4);
    EncodeFixed32(buff_.data() + mapping_bytes_len_offset, mapping_bytes_len);
    // branch_metadata: Fixed32 length prefix so the replayer can skip it
    uint32_t branch_meta_len =
        static_cast<uint32_t>(branch_metadata_str.size());
    size_t branch_len_offset = buff_.size();
    buff_.resize(buff_.size() + 4);
    buff_.append(branch_metadata_str);
    EncodeFixed32(buff_.data() + branch_len_offset, branch_meta_len);
    // segment mapping section (omitted entirely when no segment mapping exists)
    if (segment_mapping != nullptr)
    {
        buff_.AppendVarint64(max_segment_fp_id);
        size_t seg_mapping_bytes_len_offset = buff_.size();
        buff_.resize(buff_.size() + 4);
        segment_mapping->Serialize(buff_);
        uint32_t seg_mapping_bytes_len = static_cast<uint32_t>(
            buff_.size() - seg_mapping_bytes_len_offset - 4);
        EncodeFixed32(buff_.data() + seg_mapping_bytes_len_offset,
                      seg_mapping_bytes_len);
    }
    else if (!separated_section.empty())
    {
        // The replayer finds the sections that follow by the bytes that
        // remain, so an empty segment mapping section holds their place.
        buff_.AppendVarint64(0);
        const size_t len_offset = buff_.size();
        buff_.resize(buff_.size() + 4);
        EncodeFixed32(buff_.data() + len_offset, 0);
    }
    if (!separated_section.empty())
    {
        buff_.append(separated_section);
    }
    return Finalize(root_id, ttl_root);
}

void ManifestBuilder::Reset()
{
    buff_.resize(header_bytes);
    resized_for_mapping_bytes_len_ = false;
}

bool ManifestBuilder::Empty() const
{
    return buff_.size() <= header_bytes;
}

uint32_t ManifestBuilder::CurrentSize() const
{
    return buff_.size();
}

std::string_view ManifestBuilder::Finalize(PageId new_root, PageId ttl_root)
{
    EncodeFixed32(buff_.data() + offset_root, new_root);
    EncodeFixed32(buff_.data() + offset_ttl_root, ttl_root);

    const uint32_t payload_len = buff_.size() - header_bytes;
    EncodeFixed32(buff_.data() + offset_len, payload_len);

    const std::string_view content(buff_.data() + checksum_bytes,
                                   buff_.size() - checksum_bytes);
    EncodeFixed64(buff_.data(), CalcChecksum(content));
    buff_.AlignTo(page_align);
    return buff_.View();
}

bool ManifestBuilder::ValidateChecksum(std::string_view record)
{
    if (record.size() < header_bytes)
    {
        return false;
    }
    const uint64_t stored = DecodeFixed64(record.data());
    const std::string_view content(record.data() + checksum_bytes,
                                   record.size() - checksum_bytes);
    return stored == CalcChecksum(content);
}

uint64_t ManifestBuilder::CalcChecksum(std::string_view content)
{
    if (content.empty())
    {
        return 0;
    }

    uint64_t agg_checksum = 0;
    static constexpr size_t kCheckSumBatchSize = 1024 * 1024;
    static constexpr uint64_t kChecksumMixer = 0x9e3779b97f4a7c15ULL;
    bool can_yield = shard != nullptr;
    for (size_t off = 0; off < content.size(); off += kCheckSumBatchSize)
    {
        const size_t batch_size =
            std::min<size_t>(kCheckSumBatchSize, content.size() - off);
        const uint64_t checksum = XXH3_64bits(content.data() + off, batch_size);
        agg_checksum = std::rotl(agg_checksum, 1) ^ checksum;
        agg_checksum *= kChecksumMixer;
        if (__builtin_expect(can_yield, 1))
        {
            ThdTask()->YieldToLowPQ();
        }
    }
    return agg_checksum;
}

RootMetaMgr::RootMetaMgr(PageManager *owner, const KvOptions *options)
    : owner_(owner), options_(options)
{
    capacity_bytes_ = options_->root_meta_cache_size;
    if (options_->num_threads > 0)
    {
        capacity_bytes_ /= options_->num_threads;
    }
    lru_head_.next_ = &lru_tail_;
    lru_tail_.prev_ = &lru_head_;
}

std::pair<RootMetaMgr::Entry *, bool> RootMetaMgr::GetOrCreate(
    const TableIdent &tbl_id)
{
    ProcessPendingErase();
    auto [it, inserted] = entries_.try_emplace(tbl_id);
    Entry *entry = &it->second;
    if (inserted)
    {
        entry->tbl_id_ = tbl_id;
        entry->prev_ = nullptr;
        entry->next_ = nullptr;
        entry->bytes_ = 0;
        EnqueueFront(entry);
    }
    return {entry, inserted};
}

void RootMetaMgr::CollectPartitions(
    std::unordered_set<TableIdent> &partitions) const
{
    for (const auto &[tbl_id, entry] : entries_)
    {
        partitions.insert(tbl_id);
    }
}

RootMetaMgr::Entry *RootMetaMgr::FindNoErase(const TableIdent &tbl_id)
{
    auto it = entries_.find(tbl_id);
    if (it == entries_.end())
    {
        return nullptr;
    }
    return &it->second;
}

RootMetaMgr::Entry *RootMetaMgr::Find(const TableIdent &tbl_id)
{
    ProcessPendingErase();
    return FindNoErase(tbl_id);
}

void RootMetaMgr::Erase(const TableIdent &tbl_id)
{
    auto it = entries_.find(tbl_id);
    if (it == entries_.end())
    {
        return;
    }

    Entry *entry = &it->second;
    CHECK(entry->meta_.ref_cnt_ == 0);

    // Recycle the index pages still cached for this table before destroying the
    // entry. Each MemCachedPage::tbl_ident_ points at this entry's tbl_id_;
    // erasing the entry without recycling them leaves orphaned pages on the
    // PageManager active list with a dangling tbl_ident_, so the next
    // AllocPage()->Evict()->RecyclePage() dereferences freed memory and
    // crashes. BatchWriteTask::Drop() clears the RootMeta but cannot recycle
    // the pages itself (a yielded reader may still hold the root Handle then);
    // here ref_cnt_ == 0, so no reader is mid-traversal and recycling is safe.
    //
    // The entry is still in entries_ here, so RecyclePage()'s
    // root_meta_mgr_.FindNoErase(*page->tbl_ident_) resolves to this same valid
    // entry (and, being a plain lookup, does not re-enter the erase logic).
    // Snapshot into a vector first because RecyclePage() erases from
    // cached_pages_ as it goes.
    RootMeta &meta = entry->meta_;
    if (!meta.cached_pages_.empty())
    {
        std::vector<MemCachedPage *> pages(meta.cached_pages_.begin(),
                                           meta.cached_pages_.end());
        for (MemCachedPage *page : pages)
        {
            owner_->RecyclePage(page);
        }
        meta.cached_pages_.clear();
    }

    // The stream leaves memory with the root: take it off the space gauges.
    owner_->SetDataStream(meta, nullptr);
    Dequeue(entry);
    used_bytes_ -= entry->bytes_;
    entries_.erase(it);
}

void RootMetaMgr::Pin(Entry *entry)
{
    CHECK(entry->meta_.ref_cnt_ != 0 || entry->prev_ != nullptr)
        << "pinning root meta that is not in LRU: " << entry->tbl_id_;
    if (entry->meta_.ref_cnt_ == 0)
    {
        Dequeue(entry);
    }
    entry->meta_.ref_cnt_++;
}

static bool IsMetaEmpty(const RootMeta &meta)
{
    return meta.root_id_ == MaxPageId && meta.ttl_root_id_ == MaxPageId &&
           meta.mapper_ == nullptr && meta.manifest_size_ == 0;
}

void RootMetaMgr::Unpin(Entry *entry)
{
    assert(entry->meta_.ref_cnt_ > 0);
    entry->meta_.ref_cnt_--;
    if (entry->meta_.ref_cnt_ == 0)
    {
        EnqueueFront(entry);
        if (IsMetaEmpty(entry->meta_))
        {
            pending_erase_.push_back(entry->tbl_id_);
        }
    }
}

void RootMetaMgr::ProcessPendingErase()
{
    if (pending_erase_.empty())
    {
        return;
    }
    for (const TableIdent &tbl_id : pending_erase_)
    {
        Erase(tbl_id);
    }
    pending_erase_.clear();
}

void RootMetaMgr::UpdateBytes(Entry *entry, size_t bytes)
{
    if (bytes >= entry->bytes_)
    {
        used_bytes_ += (bytes - entry->bytes_);
    }
    else
    {
        used_bytes_ -= (entry->bytes_ - bytes);
    }
    entry->bytes_ = bytes;
}

bool RootMetaMgr::EvictRootForCache(Entry *entry)
{
    RootMeta &meta = entry->meta_;
    const TableIdent &tbl_id = entry->tbl_id_;
    if (meta.locked_)
    {
        return false;
    }
    CHECK(meta.ref_cnt_ == 0) << "EvictRootForCache: ref_cnt " << meta.ref_cnt_
                              << " table " << tbl_id;
    if (meta.mapper_ == nullptr)
    {
        CHECK(meta.cached_pages_.empty())
            << "EvictRootForCache: mapper null but index pages exist for table "
            << tbl_id;
        LOG(INFO) << "EvictRootForCache: mapper null table " << tbl_id;
        return true;
    }
    for (MemCachedPage *page : meta.cached_pages_)
    {
        CHECK(!page->IsPinned())
            << "EvictRootForCache: index page pinned table " << tbl_id;
    }
    std::vector<MemCachedPage *> pages(meta.cached_pages_.begin(),
                                       meta.cached_pages_.end());
    for (MemCachedPage *page : pages)
    {
        owner_->RecyclePage(page);
    }
    meta.cached_pages_.clear();
    return true;
}

void RootMetaMgr::ReleaseMappers()
{
    for (auto &it : entries_)
    {
        RootMeta &meta = it.second.meta_;
        for (MappingSnapshot *snapshot : meta.mapping_snapshots_)
        {
            snapshot->idx_mgr_ = nullptr;
        }
        meta.mapping_snapshots_.clear();
        for (MappingSnapshot *snapshot : meta.segment_mapping_snapshots_)
        {
            snapshot->idx_mgr_ = nullptr;
        }
        meta.segment_mapping_snapshots_.clear();
        meta.cached_pages_.clear();
        meta.mapper_ = nullptr;
        meta.segment_mapper_ = nullptr;
        meta.key_log_ = KeyLogState();
    }
}

KvError RootMetaMgr::EvictIfNeeded()
{
    Entry *cursor = lru_tail_.prev_;
    while (used_bytes_ > capacity_bytes_ && cursor != &lru_head_)
    {
        Entry *victim = cursor;
        cursor = cursor->prev_;
        CHECK(victim->prev_ != nullptr)
            << "Evict scan saw non-LRU entry for table " << victim->tbl_id_;
        if (victim->prev_ == &lru_head_ && cursor == &lru_head_)
        {
            LOG(WARNING)
                << "EvictIfNeeded: only one root meta cached, over limit "
                   "used_bytes "
                << used_bytes_ << " capacity_bytes_ " << capacity_bytes_
                << " table " << victim->tbl_id_;
            break;
        }
        if (!EvictRootForCache(victim))
        {
            continue;
        }
        LOG(INFO) << "Evicted root meta from LRU for table " << victim->tbl_id_
                  << " bytes " << victim->bytes_;
        // As in Erase: the stream leaves memory with the root.
        owner_->SetDataStream(victim->meta_, nullptr);
        Dequeue(victim);
        if (used_bytes_ >= victim->bytes_)
        {
            used_bytes_ -= victim->bytes_;
        }
        else
        {
            used_bytes_ = 0;
        }
        entries_.erase(victim->tbl_id_);
    }
    if (used_bytes_ > capacity_bytes_)
    {
        LOG(WARNING) << "EvictIfNeeded exit: cache still over limit used_bytes "
                     << used_bytes_ << " capacity_bytes_ " << capacity_bytes_;
        return KvError::OutOfMem;
    }
    return KvError::NoError;
}

void RootMetaMgr::EnqueueFront(Entry *entry)
{
    CHECK(entry->prev_ == nullptr && entry->next_ == nullptr)
        << "enqueue root meta already in LRU: " << entry->tbl_id_;
    entry->prev_ = &lru_head_;
    entry->next_ = lru_head_.next_;
    lru_head_.next_->prev_ = entry;
    lru_head_.next_ = entry;
}

void RootMetaMgr::Dequeue(Entry *entry)
{
    CHECK(entry->prev_ != nullptr && entry->next_ != nullptr)
        << "dequeue root meta not in LRU: " << entry->tbl_id_;
    Entry *prev = entry->prev_;
    Entry *next = entry->next_;
    prev->next_ = next;
    next->prev_ = prev;
    entry->prev_ = nullptr;
    entry->next_ = nullptr;
}

}  // namespace eloqstore
