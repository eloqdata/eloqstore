#include "storage/page_manager.h"

#include <glog/logging.h>

#include <algorithm>
#include <cassert>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "async_io_manager.h"
#include "eloq_store.h"
#include "error.h"
#include "kv_options.h"
#include "replayer.h"
#include "storage/mem_cached_page.h"
#include "storage/page_mapper.h"
#include "storage/root_meta.h"
#include "storage/shard.h"
#include "tasks/batch_write_task.h"
#include "tasks/task.h"
#include "types.h"

namespace eloqstore
{
namespace
{
size_t EffectiveBufferPoolLimitBytes(const KvOptions *opts)
{
    const double ratio = std::clamp(opts->write_buffer_ratio, 0.0, 1.0);
    size_t reserved = static_cast<size_t>(
        static_cast<double>(opts->buffer_pool_size) * ratio);
    if (reserved > opts->buffer_pool_size)
    {
        reserved = opts->buffer_pool_size;
    }
    size_t limit = opts->buffer_pool_size - reserved;
    if (limit == 0)
    {
        return opts->data_page_size;
    }
    return std::max(limit, static_cast<size_t>(opts->data_page_size));
}

/**
 * @brief Free a list of changes without holding the shard thread for as long
 * as that takes.
 * @param[in,out] changes The list; empty afterwards.
 */
void FreeInSteps(std::vector<WriteDataEntry> &changes)
{
    constexpr size_t entries_per_poll = 256;
    while (changes.size() > entries_per_poll)
    {
        changes.erase(changes.end() - entries_per_poll, changes.end());
        MaybeYieldToNextRound();
    }
    changes = std::vector<WriteDataEntry>();
}

size_t RootMetaBytes(const RootMeta &meta)
{
    if (meta.mapper_ == nullptr)
    {
        return 0;
    }
    const auto &tbl = meta.mapper_->GetMapping()->mapping_tbl_;
    size_t bytes = tbl.capacity() * sizeof(uint64_t);
    CHECK(meta.compression_ != nullptr);
    bytes += meta.compression_->DictionaryMemoryBytes();
    return bytes;
}

}  // namespace

PageManager::PageManager(AsyncIoManager *io_manager)
    : io_manager_(io_manager), root_meta_mgr_(this, Options())
{
    active_head_.EnqueNext(&active_tail_);
    const size_t page_limit =
        EffectiveBufferPoolLimitBytes(Options()) / Options()->data_page_size;
    cached_pages_.reserve(page_limit);
}

void PageManager::Shutdown()
{
    if (shutdown_)
    {
        return;
    }
    shutdown_ = true;

    root_meta_mgr_.ReleaseMappers();
    cached_pages_.clear();

    active_head_.next_ = &active_tail_;
    active_head_.prev_ = nullptr;
    active_tail_.prev_ = &active_head_;
    active_tail_.next_ = nullptr;

    free_head_.next_ = nullptr;
    free_head_.prev_ = nullptr;
}

const Comparator *PageManager::GetComparator() const
{
    return io_manager_->options_->comparator_;
}

MemCachedPage *PageManager::AllocPage()
{
    MemCachedPage *next_free = free_head_.DequeNext();

    while (next_free == nullptr)
    {
        if (!IsFull())
        {
            auto &new_page =
                cached_pages_.emplace_back(std::make_unique<MemCachedPage>());
            next_free = new_page.get();
        }
        else
        {
            bool success = Evict();
            if (!success)
            {
                // There is no page to evict because all pages are pinned.
                // Tasks trying to allocate new pages should rollback to unpin
                // pages in the task's traversal stack.
                return nullptr;
            }
            next_free = free_head_.DequeNext();
        }
    }
    assert(next_free->IsDetached());
    assert(!next_free->IsPinned());
    assert(next_free->Error() == KvError::NoError);
    return next_free;
}

void PageManager::FreePage(MemCachedPage *page)
{
    assert(page->IsDetached());
    assert(!page->IsPinned());
    assert(page->holders_ == 0);
    page->SetError(KvError::NoError);
    free_head_.EnqueNext(page);
}

void PageManager::EnqueuePage(MemCachedPage *page)
{
    if (page->unwritten_)
    {
        // Not evictable, so it has no place among the evictable pages.
        return;
    }
    if (page->prev_ != nullptr)
    {
        assert(page->next_ != nullptr);
        page->Deque();
    }
    assert(page->prev_ == nullptr && page->next_ == nullptr);
    active_head_.EnqueNext(page);
}

bool PageManager::IsFull() const
{
    // Calculate current total memory usage
    size_t current_size = cached_pages_.size() * Options()->data_page_size;
    return current_size >= EffectiveBufferPoolLimitBytes(Options());
}

void PageManager::SetDataStream(RootMeta &meta,
                                std::unique_ptr<DataStream> stream)
{
    // A page manager built outside a shard (unit tests) has no counters.
    KvSeparationCounters *counters =
        shard != nullptr ? &shard->KvSepCounters() : nullptr;
    if (counters != nullptr && meta.data_stream_ != nullptr)
    {
        counters->Sub(KvSeparationStats::kValueFileBytes,
                      meta.data_stream_->TotalFileBytes());
        counters->Sub(KvSeparationStats::kValueLiveBytes,
                      meta.data_stream_->TotalLiveBytes());
    }
    meta.data_stream_ = std::move(stream);
    if (counters != nullptr && meta.data_stream_ != nullptr)
    {
        counters->Add(KvSeparationStats::kValueFileBytes,
                      meta.data_stream_->TotalFileBytes());
        counters->Add(KvSeparationStats::kValueLiveBytes,
                      meta.data_stream_->TotalLiveBytes());
    }
}

size_t PageManager::GetBufferPoolUsed() const
{
    return cached_pages_.size() * Options()->data_page_size;
}

size_t PageManager::GetBufferPoolLimit() const
{
    return EffectiveBufferPoolLimitBytes(Options());
}

std::pair<RootMetaMgr::Handle, KvError> PageManager::FindRoot(
    const TableIdent &tbl_id)
{
    auto load_meta = [this](RootMetaMgr::Entry *entry)
    {
        RootMeta *meta = &entry->meta_;
        const TableIdent &entry_tbl = entry->tbl_id_;
        // load manifest file
        auto [manifest, err] = IoMgr()->GetManifest(entry_tbl);
        CHECK_KV_ERR(err);

        // replay
        Replayer replayer(Options());
        err = replayer.Replay(manifest.get());
        if (err != KvError::NoError)
        {
            LOG(ERROR) << "load evicted table: replay failed";
            return err;
        }

        meta->root_id_ = replayer.root_;
        meta->ttl_root_id_ = replayer.ttl_root_;
        auto mapper =
            replayer.GetMapper(this, &entry_tbl, IoMgr()->ProcessTerm());
        MappingSnapshot *mapping = mapper->GetMapping();
        meta->first_unflushed_fp_id_ =
            mapper->FilePgAllocator()->MaxFilePageId();
        meta->mapper_ = std::move(mapper);
        meta->mapping_snapshots_.insert(mapping);
        auto seg_mapper =
            replayer.GetSegmentMapper(this, &entry_tbl, IoMgr()->ProcessTerm());
        if (seg_mapper != nullptr)
        {
            MappingSnapshot *seg_mapping = seg_mapper->GetMapping();
            meta->first_unflushed_seg_fp_id_ =
                seg_mapper->FilePgAllocator()->MaxFilePageId();
            meta->segment_mapper_ = std::move(seg_mapper);
            meta->segment_mapping_snapshots_.insert(seg_mapping);
        }
        // Non-null only for a partition in the separated layout.
        SetDataStream(*meta, replayer.GetDataStream(IoMgr()->ProcessTerm()));
        if (meta->data_stream_ != nullptr)
        {
            mapping->value_files_ = meta->data_stream_->LiveFileIds();
        }
        root_meta_mgr_.UpdateBytes(entry, RootMetaBytes(*meta));
        err = root_meta_mgr_.EvictIfNeeded();
        CHECK_KV_ERR(err);
        meta->manifest_size_ = replayer.file_size_;
        meta->next_expire_ts_ = 0;
        if (!replayer.dict_bytes_.empty())
        {
            meta->compression_->LoadDictionary(std::move(replayer.dict_bytes_));
        }
        if (meta->ttl_root_id_ != MaxPageId)
        {
            // For simplicity, we initialize next_expire_ts_ to 1,
            // ensuring the next write operation will trigger a TTL check.
            meta->next_expire_ts_ = 1;
        }
        // Restore the branch file mapping from the manifest so that read paths
        // can look up branch_name and term for pre-existing file IDs.
#ifndef NDEBUG
        if (!replayer.branch_metadata_.file_ranges.empty())
        {
            const auto &ranges = replayer.branch_metadata_.file_ranges;
            std::unordered_map<std::string, uint64_t> branch_last_term;
            std::string last_branch_name;
            for (size_t i = 0; i < ranges.size(); ++i)
            {
                // Two entries have the same number when the later owner has
                // written value files and key log parts, but no data file. A
                // data file belongs to the first entry that reaches it.
                if (i > 0 &&
                    ranges[i].max_file_id_ < ranges[i - 1].max_file_id_)
                {
                    LOG(ERROR) << "branch_metadata file_ranges: max_file_id "
                                  "descending at index "
                               << i << " (prev=" << ranges[i - 1].max_file_id_
                               << ", cur=" << ranges[i].max_file_id_ << ")";
                    return KvError::Corrupted;
                }
                const std::string &bn = ranges[i].branch_name_;
                auto it = branch_last_term.find(bn);
                if (it != branch_last_term.end())
                {
                    if (bn != last_branch_name)
                    {
                        LOG(ERROR)
                            << "branch_metadata file_ranges: non-adjacent "
                               "entries for branch '"
                            << bn << "' at index " << i << " (last branch was '"
                            << last_branch_name << "')";
                        return KvError::Corrupted;
                    }
                    if (ranges[i].term_ < it->second)
                    {
                        LOG(ERROR)
                            << "branch_metadata file_ranges: term decreases "
                               "for branch '"
                            << bn << "' at index " << i
                            << " (prev_term=" << it->second
                            << ", cur_term=" << ranges[i].term_ << ")";
                        return KvError::Corrupted;
                    }
                    it->second = ranges[i].term_;
                }
                else
                {
                    branch_last_term.emplace(bn, ranges[i].term_);
                }
                last_branch_name = bn;
            }
        }
#endif
        IoMgr()->SetBranchFileMapping(entry_tbl,
                                      replayer.branch_metadata_.file_ranges);

        if (!replayer.key_log_.Used())
        {
            return KvError::NoError;
        }
        // What the manifest maps is not the partition's content yet: the key
        // log goes on top of it.
        CowRootMeta cow_meta;
        cow_meta.root_id_ = meta->root_id_;
        cow_meta.ttl_root_id_ = meta->ttl_root_id_;
        cow_meta.mapper_ = std::move(meta->mapper_);
        cow_meta.data_stream_ = std::move(meta->data_stream_);
        err = ApplyKeyLog(
            entry_tbl, *meta, std::move(replayer.key_log_), cow_meta);
        // Handed back also after an error, for the bytes it is counted with.
        meta->data_stream_ = std::move(cow_meta.data_stream_);
        CHECK_KV_ERR(err);
        meta->root_id_ = cow_meta.root_id_;
        meta->ttl_root_id_ = cow_meta.ttl_root_id_;
        meta->mapper_ = std::move(cow_meta.mapper_);
        meta->key_log_ = std::move(cow_meta.key_log_);
        meta->mapper_->GetMapping()->value_files_ =
            meta->data_stream_->LiveFileIds();
        root_meta_mgr_.UpdateBytes(entry, RootMetaBytes(*meta));
        return KvError::NoError;
    };

    while (true)
    {
        auto [entry, inserted] = root_meta_mgr_.GetOrCreate(tbl_id);
        RootMeta *meta = &entry->meta_;

        if (inserted)
        {
            // Try to load metadata from persistent storage.
            meta->locked_ = true;
            KvError err = load_meta(entry);
            meta->waiting_.WakeAll();
            if (err != KvError::NoError)
            {
                if (err != KvError::NotFound)
                {
                    LOG(ERROR)
                        << "load meta failed, err: " << static_cast<int>(err);
                }
                root_meta_mgr_.Erase(tbl_id);
                return {RootMetaMgr::Handle(), err};
            }
            meta->locked_ = false;
        }
        else if (meta->locked_)
        {
            // Blocked by other loading/evicting operation.
            meta->waiting_.Wait(ThdTask());
            continue;
        }

        if (meta->mapper_ == nullptr)
        {
            // Partition not found. Possible causes:
            // 1. During the initial write to a non-existent partition,
            //    WriteTask creates a stub RootMeta (with mapper=nullptr).
            // 2. A MemCachedPage referencing this stub RootMeta is created.
            // 3. WriteTask aborts, but the stub RootMeta cannot be cleared
            //    because it is still referenced by the MemCachedPage.
            return {RootMetaMgr::Handle(&root_meta_mgr_, entry),
                    KvError::NotFound};
        }
        return {RootMetaMgr::Handle(&root_meta_mgr_, entry), KvError::NoError};
    }
}

KvError PageManager::ApplyKeyLog(const TableIdent &tbl_ident,
                                 RootMeta &meta,
                                 KeyLog log,
                                 CowRootMeta &cow_meta)
{
    cow_meta.key_log_.log_ = std::move(log);
    if (cow_meta.key_log_.log_.Empty())
    {
        return KvError::NoError;
    }

    std::vector<WriteDataEntry> changes;
    std::vector<WriteDataEntry> ttl_changes;
    {
        // The sections refer to the bytes of the parts.
        std::vector<DirectIoBuffer> parts;
        std::vector<KeyLogSection> sections;
        const std::vector<KeyLogPart> &listed = cow_meta.key_log_.log_.Parts();
        KvError err = IoMgr()->ReadKeyLogParts(tbl_ident, listed, parts);
        CHECK_KV_ERR(err);
        for (size_t i = 0; i < parts.size(); ++i)
        {
            if (!ParseKeyLogPart(parts[i].view(), sections))
            {
                LOG(ERROR) << "malformed part " << listed[i].number_
                           << " of term " << listed[i].term_
                           << " of the key log of " << tbl_ident;
                return KvError::Corrupted;
            }
        }
        if (!MergeKeyLog(
                sections, Options()->comparator_, changes, ttl_changes))
        {
            LOG(ERROR) << "malformed key log of " << tbl_ident;
            return KvError::Corrupted;
        }
    }

    KeyLogState &state = cow_meta.key_log_;
    state.base_mapping_ = cow_meta.mapper_->GetMappingSnapshot();
    state.base_root_id_ = cow_meta.root_id_;
    state.base_ttl_root_id_ = cow_meta.ttl_root_id_;
    cow_meta.old_mapping_ = state.base_mapping_;
    cow_meta.mapper_ = std::make_unique<PageMapper>(*cow_meta.mapper_);
    meta.mapping_snapshots_.insert(cow_meta.mapper_->GetMapping());

    // On the heap: the object is large, and this runs on the stack of
    // whichever task needs the partition.
    auto task = std::make_unique<BatchWriteTask>();
    KvError err = task->ReplayKeyLog(tbl_ident, cow_meta, changes, ttl_changes);
    FreeInSteps(changes);
    FreeInSteps(ttl_changes);
    if (err != KvError::NoError)
    {
        LOG(ERROR) << "cannot apply the key log of " << tbl_ident << ": "
                   << ErrorString(err);
        return err;
    }
    cow_meta.old_mapping_ = MappingSnapshot::Ref();
    state.base_mapping_->DetachFromCache();
    // Nobody reads through the base, so it keeps no value file from being
    // deleted. The log replaces every entry of it that points into one.
    state.base_mapping_->value_files_ = nullptr;
    LOG(INFO) << "applied the key log of " << tbl_ident << ": "
              << state.log_.Parts().size() << " parts, " << state.log_.Bytes()
              << " bytes";
    return KvError::NoError;
}

KvError PageManager::MakeCowRoot(const TableIdent &tbl_ident,
                                 CowRootMeta &cow_meta)
{
    cow_meta.root_handle_ = RootMetaMgr::Handle();
    auto [found_handle, err] = FindRoot(tbl_ident);
    RootMeta *meta = found_handle.Get();
    if (err == KvError::NoError)
    {
        cow_meta.root_handle_ = std::move(found_handle);
        // Makes a copy of the mapper.
        auto new_mapper = std::make_unique<PageMapper>(*meta->mapper_);
        cow_meta.root_id_ = meta->root_id_;
        cow_meta.ttl_root_id_ = meta->ttl_root_id_;
        cow_meta.mapper_ = std::move(new_mapper);
        cow_meta.old_mapping_ = meta->mapper_->GetMappingSnapshot();
        if (meta->data_stream_ != nullptr)
        {
            // The task works on its own copy of the data stream, as it does
            // on its own copy of the mapper.
            cow_meta.data_stream_ =
                std::make_unique<DataStream>(*meta->data_stream_);
        }
        cow_meta.key_log_ = meta->key_log_;
        cow_meta.manifest_size_ = meta->manifest_size_;
        cow_meta.next_expire_ts_ = meta->next_expire_ts_;
        if (meta->compression_->Dirty())
        {
            // This only happens when the dictionary is built from values with
            // expired timestamps. If eloqstore stops before any new value
            // arrives, this dictionary can be discarded since no value has been
            // written. Otherwise, the dictionary can still be used to compress
            // subsequent values.
            assert(cow_meta.manifest_size_ == 0);
        }
        cow_meta.compression_ = meta->compression_;
        // Copy segment mapper if present.
        if (meta->segment_mapper_ != nullptr)
        {
            cow_meta.segment_mapper_ =
                std::make_unique<PageMapper>(*meta->segment_mapper_);
            cow_meta.old_segment_mapping_ =
                meta->segment_mapper_->GetMappingSnapshot();
        }
    }
    else if (err == KvError::NotFound)
    {
        // It is the WriteTask's responsibility to clean up this stub RootMeta
        // if it aborted.
        RootMetaMgr::Entry *entry = found_handle.EntryPtr();
        if (entry == nullptr)
        {
            auto [created_entry, _] = root_meta_mgr_.GetOrCreate(tbl_ident);
            entry = created_entry;
            cow_meta.root_handle_ = RootMetaMgr::Handle(&root_meta_mgr_, entry);
        }
        else
        {
            cow_meta.root_handle_ = std::move(found_handle);
        }
        const TableIdent *tbl_id = &entry->tbl_id_;
        auto mapper = std::make_unique<PageMapper>(this, tbl_id);
        MappingSnapshot::Ref mapping = mapper->GetMappingSnapshot();
        cow_meta.root_id_ = MaxPageId;
        cow_meta.ttl_root_id_ = MaxPageId;
        cow_meta.mapper_ = std::move(mapper);
        cow_meta.old_mapping_ = std::move(mapping);
        if (Options()->kv_separation)
        {
            // A partition created while the option is on is in the separated
            // layout for good; its first manifest snapshot records it.
            cow_meta.data_stream_ = std::make_unique<DataStream>(
                Options()->value_pages_per_file_shift,
                Options()->data_page_size);
        }
        cow_meta.manifest_size_ = 0;
        cow_meta.next_expire_ts_ = 0;
        cow_meta.compression_ =
            std::make_shared<compression::DictCompression>();
        meta = &entry->meta_;
    }
    else
    {
        return err;
    }
    auto it = meta->mapping_snapshots_.insert(cow_meta.mapper_->GetMapping());
    CHECK(it.second);
    if (cow_meta.segment_mapper_ != nullptr)
    {
        auto seg_it = meta->segment_mapping_snapshots_.insert(
            cow_meta.segment_mapper_->GetMapping());
        CHECK(seg_it.second);
    }
    return KvError::NoError;
}

void PageManager::UpdateRoot(const TableIdent &tbl_ident, CowRootMeta new_meta)
{
    auto *entry = root_meta_mgr_.Find(tbl_ident);
    assert(entry != nullptr);
    RootMeta &meta = entry->meta_;
    meta.root_id_ = new_meta.root_id_;
    meta.ttl_root_id_ = new_meta.ttl_root_id_;
    if (meta.mapper_ != nullptr && !Options()->data_append_mode)
    {
        assert(new_meta.mapper_ != nullptr);
        MappingSnapshot *prev_snapshot = meta.mapper_->GetMapping();
        prev_snapshot->next_snapshot_ = new_meta.mapper_->GetMappingSnapshot();
    }
    meta.mapper_ = std::move(new_meta.mapper_);
    // Update segment mapper if present in the new meta.
    // Segment mapping is always append-only, so no snapshot chaining needed.
    if (new_meta.segment_mapper_ != nullptr)
    {
        meta.segment_mapper_ = std::move(new_meta.segment_mapper_);
    }
    // Always replaced: a write task carries its copy of the stream, and an
    // installed snapshot may be of either layout.
    SetDataStream(meta, std::move(new_meta.data_stream_));
    meta.key_log_ = std::move(new_meta.key_log_);
    if (meta.data_stream_ != nullptr && meta.mapper_ != nullptr)
    {
        // The committed snapshot lists the value files it can point into, so
        // file GC keeps them while a reader holds the snapshot.
        meta.mapper_->GetMapping()->value_files_ =
            meta.data_stream_->LiveFileIds();
    }
    meta.manifest_size_ = new_meta.manifest_size_;
    meta.next_expire_ts_ = new_meta.next_expire_ts_;
    meta.compression_ = std::move(new_meta.compression_);
    meta.first_unflushed_fp_id_ = new_meta.first_unflushed_fp_id_;
    meta.first_unflushed_seg_fp_id_ = new_meta.first_unflushed_seg_fp_id_;
    root_meta_mgr_.UpdateBytes(entry, RootMetaBytes(meta));
    root_meta_mgr_.EvictIfNeeded();
}

KvError PageManager::InstallEmptySnapshot(const TableIdent &tbl_ident,
                                          CowRootMeta &cow_meta)
{
    auto [entry, inserted] = RootMetaManager()->GetOrCreate(tbl_ident);
    static_cast<void>(inserted);
    RootMeta &meta = entry->meta_;
    auto mapper = std::make_unique<PageMapper>(this, &entry->tbl_id_);

    cow_meta = CowRootMeta();
    cow_meta.root_id_ = MaxPageId;
    cow_meta.ttl_root_id_ = MaxPageId;
    cow_meta.mapper_ = std::move(mapper);
    cow_meta.next_expire_ts_ = 0;
    cow_meta.compression_ = std::make_shared<compression::DictCompression>();

    BranchManifestMetadata branch_metadata;
    branch_metadata.branch_name = IoMgr()->GetActiveBranch();
    branch_metadata.term = IoMgr()->ProcessTerm();
    branch_metadata.file_ranges = {};

    ManifestBuilder manifest_builder;
    FilePageId max_fp_id = cow_meta.mapper_->FilePgAllocator()->MaxFilePageId();
    std::string_view snapshot =
        manifest_builder.Snapshot(cow_meta.root_id_,
                                  cow_meta.ttl_root_id_,
                                  cow_meta.mapper_->GetMapping(),
                                  max_fp_id,
                                  {},
                                  branch_metadata);
    // Use the base local manifest rewrite path here. The cloud override also
    // uploads the manifest, but an empty snapshot should only replace local
    // state for reopen/cleanup.
    auto *io_mgr = static_cast<IouringMgr *>(IoMgr());
    KvError err = io_mgr->IouringMgr::SwitchManifest(tbl_ident, snapshot);
    CHECK_KV_ERR(err);
    auto it = meta.mapping_snapshots_.insert(cow_meta.mapper_->GetMapping());
    CHECK(it.second);
    cow_meta.manifest_size_ = snapshot.size();
    cow_meta.first_unflushed_fp_id_ = max_fp_id;

    UpdateRoot(tbl_ident, std::move(cow_meta));
    IoMgr()->SetBranchFileMapping(entry->tbl_id_, {});
    return KvError::NoError;
}

KvError PageManager::InstallExternalSnapshot(const TableIdent &tbl_ident,
                                             CowRootMeta &cow_meta,
                                             std::string_view reopen_tag,
                                             bool &cleared_local_state)
{
    cleared_local_state = false;
    CHECK(eloq_store != nullptr);
    const StoreMode mode = eloq_store->Mode();
    if (mode == StoreMode::Local)
    {
        LOG(ERROR) << "InstallExternalSnapshot invalid mode, table "
                   << tbl_ident << ", mode " << static_cast<int>(mode)
                   << ", tag " << reopen_tag;
        return KvError::InvalidArgs;
    }

    // Where the content of the loaded manifest ends, in the data, segment and
    // value files. The files at these places may have grown since they were
    // downloaded; all files before them are complete.
    struct FileEnd
    {
        TypedFileId file_id_;
        std::string branch_name_;
        uint64_t term_{0};
        uint64_t offset_{0};
    };
    std::vector<FileEnd> growing_files;
    const bool root_known = root_meta_mgr_.Find(tbl_ident) != nullptr;
    auto [root_handle, root_err] = FindRoot(tbl_ident);
    const bool root_loaded = root_err == KvError::NoError &&
                             root_handle.Get() != nullptr &&
                             root_handle.Get()->mapper_ != nullptr;
    if (root_loaded && mode == StoreMode::Cloud)
    {
        auto add_file_end = [&](FilePageId end,
                                TypedFileId (*file_key)(FileId),
                                uint8_t pages_per_file_shift,
                                uint64_t page_size)
        {
            const FileId file_id = end >> pages_per_file_shift;
            const uint64_t page_in_file =
                end & ((uint64_t{1} << pages_per_file_shift) - 1);
            // At a file boundary the last file is full, and the next one does
            // not exist yet.
            if (page_in_file == 0 || file_id > IouringMgr::LruFD::kMaxDataFile)
            {
                return;
            }
            FileEnd file{file_key(file_id)};
            if (IoMgr()->GetBranchNameAndTerm(
                    tbl_ident, file.file_id_, file.branch_name_, file.term_))
            {
                file.offset_ = page_in_file * page_size;
                growing_files.push_back(std::move(file));
            }
        };
        const RootMeta &old_meta = *root_handle.Get();
        add_file_end(old_meta.mapper_->FilePgAllocator()->MaxFilePageId(),
                     DataFileKey,
                     Options()->pages_per_file_shift,
                     Options()->data_page_size);
        if (old_meta.segment_mapper_ != nullptr)
        {
            add_file_end(
                old_meta.segment_mapper_->FilePgAllocator()->MaxFilePageId(),
                SegmentFileKey,
                Options()->segments_per_file_shift,
                Options()->segment_size);
        }
        if (old_meta.data_stream_ != nullptr)
        {
            add_file_end(old_meta.data_stream_->Head(),
                         ValueFileKey,
                         Options()->value_pages_per_file_shift,
                         Options()->data_page_size);
        }
    }

    if (mode == StoreMode::StandbyMaster && !root_known &&
        root_err == KvError::NoError)
    {
        // The new manifest was in place before this call (InstallCheckpoint),
        // and FindRoot has just loaded it.
        return KvError::NoError;
    }

    ManifestFilePtr manifest;
    KvError err = KvError::NoError;
    if (mode == StoreMode::StandbyMaster)
    {
        auto [m, local_err] = IoMgr()->GetManifest(tbl_ident);
        err = local_err;
        manifest = std::move(m);
    }
    else if (mode == StoreMode::Cloud)
    {
        auto *cloud_mgr = static_cast<CloudStoreMgr *>(IoMgr());
        auto [m, cloud_err] = cloud_mgr->RefreshManifest(tbl_ident, reopen_tag);
        err = cloud_err;
        manifest = std::move(m);
        if (err == KvError::NoError)
        {
            // Only now, with the new manifest at hand: the owner uploads the
            // files before the manifest that refers to them, so what is
            // downloaded from here on has all the new manifest needs.
            KvError file_err = root_loaded
                                   ? KvError::NoError
                                   : cloud_mgr->DropGrowingFiles(tbl_ident);
            for (const FileEnd &file : growing_files)
            {
                KvError refresh_err =
                    cloud_mgr->RefreshGrowingFile(tbl_ident,
                                                  file.file_id_,
                                                  file.branch_name_,
                                                  file.term_,
                                                  file.offset_);
                // A file deleted from the cloud is not used by the new
                // manifest.
                if (refresh_err != KvError::NoError &&
                    refresh_err != KvError::NotFound &&
                    refresh_err != KvError::ResourceMissing)
                {
                    file_err = refresh_err;
                }
            }
            if (file_err != KvError::NoError)
            {
                LOG(ERROR) << "InstallExternalSnapshot failed to refresh the "
                              "growing files of table "
                           << tbl_ident << ", tag " << reopen_tag << ", error "
                           << ErrorString(file_err);
                // The local manifest is already the new one. Remove it, so
                // that it is not loaded together with the outdated files.
                manifest = nullptr;
                KvError drop_err = cloud_mgr->DropLocalManifest(tbl_ident);
                LOG_IF(ERROR, drop_err != KvError::NoError)
                    << "InstallExternalSnapshot failed to drop the local "
                       "manifest of table "
                    << tbl_ident << ": " << ErrorString(drop_err);
                return file_err;
            }
        }
    }
    else if (mode == StoreMode::StandbyReplica)
    {
        auto *standby_mgr = static_cast<StandbyStoreMgr *>(IoMgr());
        auto [m, standby_err] = standby_mgr->RefreshManifest(tbl_ident);
        err = standby_err;
        manifest = std::move(m);
    }
    if (err != KvError::NoError)
    {
        if (err == KvError::NotFound || err == KvError::ResourceMissing)
        {
            LOG(INFO) << "InstallExternalSnapshot missing remote state for "
                      << "table " << tbl_ident << ", tag " << reopen_tag;

            // Delete any stale local manifest and clear in-memory state.
            // Local cleanup only: this path adopts remote state and must
            // never delete remote objects — a spurious NotFound here (e.g.
            // a lookup bug or transient listing gap) must not destroy the
            // partition's cloud manifest.
            KvError drop_err = IoMgr()->DropLocalManifest(tbl_ident);
            if (drop_err != KvError::NoError)
            {
                LOG(WARNING) << "InstallExternalSnapshot DropManifest failed "
                             << "for table " << tbl_ident << ", error "
                             << static_cast<uint32_t>(drop_err);
            }

            auto [entry, inserted] = RootMetaManager()->GetOrCreate(tbl_ident);
            static_cast<void>(inserted);
            RootMeta &meta = entry->meta_;
            meta.root_id_ = MaxPageId;
            meta.ttl_root_id_ = MaxPageId;
            meta.manifest_size_ = 0;
            meta.next_expire_ts_ = 0;
            meta.mapper_.reset();
            SetDataStream(meta, nullptr);
            meta.key_log_ = KeyLogState();
            meta.mapping_snapshots_.clear();
            meta.compression_.reset();
            RootMetaManager()->UpdateBytes(entry, 0);

            cow_meta = CowRootMeta();
            cow_meta.root_id_ = MaxPageId;
            cow_meta.ttl_root_id_ = MaxPageId;
            cow_meta.manifest_size_ = 0;
            cleared_local_state = true;
            return KvError::NoError;
        }
        LOG(ERROR) << "InstallExternalSnapshot RefreshManifest failed, table "
                   << tbl_ident << ", mode " << static_cast<int>(mode)
                   << ", tag " << reopen_tag << ", error "
                   << static_cast<uint32_t>(err);
        return err;
    }

    Replayer replayer(Options());
    err = replayer.Replay(manifest.get());
    if (err != KvError::NoError)
    {
        LOG(ERROR) << "InstallExternalSnapshot Replay failed, table "
                   << tbl_ident << ", tag " << reopen_tag << ", error "
                   << static_cast<uint32_t>(err);
        return err;
    }

    auto [entry, inserted] = root_meta_mgr_.GetOrCreate(tbl_ident);
    RootMeta &meta = entry->meta_;
    auto mapper =
        replayer.GetMapper(this, &entry->tbl_id_, IoMgr()->ProcessTerm());
    MappingSnapshot *mapping = mapper->GetMapping();
    meta.mapping_snapshots_.insert(mapping);

    // Reuse swizzling pointers when file_page_id is unchanged.
    for (MemCachedPage *page : meta.cached_pages_)
    {
        PageId page_id = page->GetPageId();
        if (page_id >= mapping->mapping_tbl_.size())
        {
            continue;
        }
        uint64_t val = mapping->mapping_tbl_.Get(page_id);
        if (MappingSnapshot::IsFilePageId(val) &&
            MappingSnapshot::DecodeId(val) == page->GetFilePageId())
        {
            mapping->AddSwizzling(page_id, page);
        }
    }

    // Replay the segment mapper as well so a reopened partition keeps any
    // persisted segment mapping (very-large values). Mirrors the load_meta
    // path in FindRoot.
    auto seg_mapper = replayer.GetSegmentMapper(
        this, &entry->tbl_id_, IoMgr()->ProcessTerm());

    cow_meta = CowRootMeta();
    cow_meta.root_id_ = replayer.root_;
    cow_meta.ttl_root_id_ = replayer.ttl_root_;
    cow_meta.first_unflushed_fp_id_ =
        mapper->FilePgAllocator()->MaxFilePageId();
    cow_meta.mapper_ = std::move(mapper);
    if (seg_mapper != nullptr)
    {
        meta.segment_mapping_snapshots_.insert(seg_mapper->GetMapping());
        cow_meta.first_unflushed_seg_fp_id_ =
            seg_mapper->FilePgAllocator()->MaxFilePageId();
        cow_meta.segment_mapper_ = std::move(seg_mapper);
    }
    cow_meta.data_stream_ = replayer.GetDataStream(IoMgr()->ProcessTerm());
    cow_meta.manifest_size_ = replayer.file_size_;
    cow_meta.next_expire_ts_ = replayer.ttl_root_ != MaxPageId ? 1 : 0;
    cow_meta.compression_ = std::make_shared<compression::DictCompression>();
    if (!replayer.dict_bytes_.empty())
    {
        cow_meta.compression_->LoadDictionary(std::move(replayer.dict_bytes_));
    }

    if (replayer.key_log_.Used())
    {
        // Applying the log reads pages, which are found through the new
        // manifest's file ranges.
        IoMgr()->SetBranchFileMapping(entry->tbl_id_,
                                      replayer.branch_metadata_.file_ranges);
        err = ApplyKeyLog(
            entry->tbl_id_, meta, std::move(replayer.key_log_), cow_meta);
        CHECK_KV_ERR(err);
    }
    UpdateRoot(tbl_ident, std::move(cow_meta));

    IoMgr()->SetBranchFileMapping(entry->tbl_id_,
                                  replayer.branch_metadata_.file_ranges);

    DLOG(INFO) << "InstallExternalSnapshot finish, table " << tbl_ident
               << ", tag " << reopen_tag << ", root_id " << replayer.root_
               << ", ttl_root_id " << replayer.ttl_root_;
    return KvError::NoError;
}

std::pair<MemCachedPage::Handle, KvError> PageManager::FindPage(
    MappingSnapshot *mapping, PageId page_id)
{
    while (true)
    {
        // First checks swizzling pointers.
        MemCachedPage::Handle handle = mapping->GetSwizzlingHandle(page_id);
        if (!handle)
        {
            // This is the first request to load the page.
            MemCachedPage *new_page = AllocPage();
            if (new_page == nullptr)
            {
                return {MemCachedPage::Handle(), KvError::OutOfMem};
            }
            FilePageId file_page_id = mapping->ToFilePage(page_id);
            new_page->SetPageId(page_id);
            new_page->SetFilePageId(file_page_id);
            mapping->AddSwizzling(page_id, new_page);

            // Read the page async.
            auto [page, err] = IoMgr()->ReadPage(
                *mapping->tbl_ident_, file_page_id, std::move(new_page->page_));
            new_page->page_ = std::move(page);
            if (err != KvError::NoError)
            {
                mapping->Unswizzling(new_page);
                if (new_page->IsPinned())
                {
                    new_page->SetError(err);
                    new_page->waiting_.WakeAll();
                }
                else
                {
                    CHECK(new_page->waiting_.Empty());
                    FreePage(new_page);
                }
                return {MemCachedPage::Handle(), err};
            }
            FinishIo(mapping, new_page);
            new_page->waiting_.WakeAll();
            return {MemCachedPage::Handle(new_page), KvError::NoError};
        }
        if (handle->IsDetached())
        {
            // This page is not loaded yet.
            handle->waiting_.Wait(ThdTask());
            if (handle->Error() != KvError::NoError)
            {
                MemCachedPage *page = handle.Get();
                KvError err = page->Error();
                handle.Reset();
                if (!page->IsPinned())
                {
                    FreePage(page);
                }
                return {MemCachedPage::Handle(), err};
            }
            assert(handle->IsPinned());
        }
        else
        {
            EnqueuePage(handle.Get());
            return {std::move(handle), KvError::NoError};
        }
    }
}

void PageManager::FreeMappingSnapshot(MappingSnapshot *mapping)
{
    const TableIdent &tbl = *mapping->tbl_ident_;
    // FindNoErase, not Find: ~MappingSnapshot (and hence this call) can run
    // from inside RootMetaMgr::Erase() -> ~RootMeta -> ~PageMapper when a
    // dropped table's entry is being destroyed (e.g. a large-value table whose
    // segment PageMapper holds the sole ref to its segment mapping snapshot).
    // Find() would run ProcessPendingErase() re-entrantly, which clears the
    // pending_erase_ vector the outer ProcessPendingErase() is still iterating
    // -> use-after-free. A plain lookup avoids re-entering the erase logic.
    auto *entry = root_meta_mgr_.FindNoErase(tbl);
    if (entry == nullptr)
    {
        return;
    }
    RootMeta &meta = entry->meta_;
    // Puts back file pages freed in this mapping snapshot.
    // Only applicable to non-append-mode page mappings.
    if (!mapping->to_free_file_pages_.empty())
    {
        assert(meta.mapper_ != nullptr);
        assert(!Options()->data_append_mode);
        auto pool =
            static_cast<PooledFilePages *>(meta.mapper_->FilePgAllocator());
        pool->Free(std::move(mapping->to_free_file_pages_));
    }
    auto n = meta.mapping_snapshots_.erase(mapping);
    if (n == 0)
    {
        // If the input mapping is a segment mapping, removes it from the
        // segment mapping collection.
        meta.segment_mapping_snapshots_.erase(mapping);
    }
}

void PageManager::KeepUnwritten(MappingSnapshot *mapping,
                                PageId page_id,
                                MemCachedPage *page)
{
    assert(page->IsDetached());
    page->page_id_ = page_id;
    page->file_page_id_ = MaxFilePageId;
    page->tbl_ident_ = mapping->tbl_ident_;
    page->unwritten_ = true;
    CountUnwritten(true);
    mapping->HoldPage(page_id, page);
}

void PageManager::CountUnwritten(bool added)
{
    unwritten_pages_ += added ? 1 : -1;
    // A page manager built outside a shard (unit tests) has no counters.
    if (shard == nullptr)
    {
        return;
    }
    const uint64_t page_size = Options()->data_page_size;
    KvSeparationCounters &counters = shard->KvSepCounters();
    if (added)
    {
        counters.Add(KvSeparationStats::kUnwrittenPageBytes, page_size);
    }
    else
    {
        counters.Sub(KvSeparationStats::kUnwrittenPageBytes, page_size);
    }
}

void PageManager::WrittenBack(MemCachedPage *page)
{
    assert(page->unwritten_ && page->file_page_id_ != MaxFilePageId);
    page->unwritten_ = false;
    CountUnwritten(false);
    auto *entry = root_meta_mgr_.FindNoErase(*page->tbl_ident_);
    if (entry != nullptr)
    {
        entry->meta_.cached_pages_.insert(page);
    }
    EnqueuePage(page);
}

bool PageManager::HasRoomForUnwritten() const
{
    return unwritten_pages_ * Options()->data_page_size <
           GetBufferPoolLimit() / 4 * 3;
}

void PageManager::HoldPage(MemCachedPage *page)
{
    page->Pin();
    page->holders_++;
}

void PageManager::LetGoOfPage(MemCachedPage *page)
{
    assert(page->holders_ > 0);
    page->holders_--;
    page->Unpin();
    if (page->holders_ > 0 || !page->unwritten_)
    {
        return;
    }
    // No mapping refers to the page any more, and storage does not have it.
    page->unwritten_ = false;
    CountUnwritten(false);
    page->tbl_ident_ = nullptr;
    if (page->IsPinned())
    {
        // A task that has not finished yet still reads it. The cache reclaims
        // it like any other page, once it is unpinned.
        EnqueuePage(page);
        return;
    }
    page->page_id_ = MaxPageId;
    page->file_page_id_ = MaxFilePageId;
    FreePage(page);
}

void PageManager::TryRecycleCachedPage(MemCachedPage *page)
{
    if (page == nullptr || page->IsPinned() || page->IsDetached())
    {
        return;
    }
    assert(page->tbl_ident_ != nullptr && page->page_id_ != MaxPageId);
    RecyclePage(page);
}

bool PageManager::Evict()
{
    MemCachedPage *node = &active_tail_;

    do
    {
        while (node->prev_->IsPinned() && node->prev_ != &active_head_)
        {
            node = node->prev_;
        }

        // Has reached the head of the active list. Eviction failed.
        if (node->prev_ == &active_head_)
        {
            return false;
        }

        node = node->prev_;
        RecyclePage(node);
    } while (free_head_.next_ == nullptr);

    return true;
}

bool PageManager::RecyclePage(MemCachedPage *page)
{
    assert(!page->IsPinned());
    // FindNoErase, not Find: RecyclePage() runs during eviction and inside
    // RootMetaMgr::Erase(); triggering ProcessPendingErase() here would
    // re-enter the erase logic and could destroy the entry being erased
    // underneath us.
    // A page without a table is one that LetGoOfPage() left to the cache.
    RootMetaMgr::Entry *entry =
        page->tbl_ident_ != nullptr
            ? root_meta_mgr_.FindNoErase(*page->tbl_ident_)
            : nullptr;
    if (entry != nullptr)
    {
        RootMeta &meta = entry->meta_;
        // Unswizzling the page pointer in all mapping snapshots.
        auto &mappings = meta.mapping_snapshots_;
        for (auto &mapping : mappings)
        {
            mapping->Unswizzling(page);
        }
        meta.cached_pages_.erase(page);
    }

    // Removes the page from the active list.
    page->Deque();
    assert(page->page_id_ != MaxPageId);
    assert(page->file_page_id_ != MaxFilePageId || page->tbl_ident_ == nullptr);
    page->page_id_ = MaxPageId;
    page->file_page_id_ = MaxFilePageId;
    page->tbl_ident_ = nullptr;

    FreePage(page);
    return true;
}

void PageManager::FinishIo(MappingSnapshot *mapping, MemCachedPage *idx_page)
{
    idx_page->tbl_ident_ = mapping->tbl_ident_;
    mapping->AddSwizzling(idx_page->GetPageId(), idx_page);

    auto *entry = root_meta_mgr_.Find(*mapping->tbl_ident_);
    if (entry != nullptr)
    {
        entry->meta_.cached_pages_.insert(idx_page);
    }
    EnqueuePage(idx_page);
}

KvError PageManager::SeekIndex(MappingSnapshot *mapping,
                               PageId page_id,
                               std::string_view key,
                               PageId &result)
{
    PageId current_id = page_id;
    while (true)
    {
        auto [handle, err] = FindPage(mapping, current_id);
        CHECK_KV_ERR(err);
        IndexPageIter idx_it{handle, Options()};
        idx_it.Seek(key);
        PageId child_id = idx_it.GetPageId();

        if (handle->IsPointingToLeaf())
        {
            result = child_id;
            return KvError::NoError;
        }

        current_id = child_id;
    }
}

const KvOptions *PageManager::Options() const
{
    return io_manager_->options_;
}

AsyncIoManager *PageManager::IoMgr() const
{
    return io_manager_;
}

MappingArena *PageManager::MapperArena()
{
    return &mapping_arena_;
}

MappingChunkArena *PageManager::MapperChunkArena()
{
    return &mapping_chunk_arena_;
}

RootMetaMgr *PageManager::RootMetaManager()
{
    return &root_meta_mgr_;
}

}  // namespace eloqstore
