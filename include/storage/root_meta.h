#pragma once

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_set.h"
#include "common.h"
#include "compression.h"
#include "kv_options.h"
#include "manifest_buffer.h"
#include "storage/data_stream.h"
#include "storage/key_log.h"
#include "storage/mem_cached_page.h"
#include "storage/page_mapper.h"
#include "tasks/task.h"

namespace eloqstore
{
// For Manifest snapshot, the structure is:
// Header :  [ Checksum(8B) | Root(4B) | TTL Root(4B) | Payload Len(4B) ]
// Body   :  [ MaxFpId(varint64) | DictLen(varint32) | dict_bytes(bytes) |
//             mapping_bytes_len(4B) | mapping_tbl(varint64...) |
//             BranchManifestMetadata:
//               branch_name_len(4B) | branch_name(bytes) | term(8B) |
//               BranchFileMapping:
//                 num_entries(8B) |
//                 per entry: name_len(4B) | name(bytes) | term(8B) |
//                 max_file_id(8B) | max_segment_file_id(8B) |
//             max_segment_fp_id(varint64) |
//             segment_mapping_bytes_len(4B) |
//             segment_mapping_tbl(varint64...) |
//             separated layout section (partitions in the separated layout
//             only; its presence is what marks the partition as separated):
//               layout_version(1B) | data_head(varint64) |
//               branch_range_cnt(varint32) |
//               per branch range: max_value_file_id(varint64) |
//               live_tbl_bytes_len(4B) |
//               per value file: file_id_delta(varint64) |
//               live_bytes(varint64) |
//             key log section (partitions that have used the key log only,
//             see docs/design/key_log.md): KeyLog::AppendSection ]
// A separated partition always writes the segment mapping section, even when
// it is empty, because the replayer finds that section by the bytes that
// remain.
//
// For appended Manifest log, the structure is:
// Header  :  [ Checksum(8B) | Root(4B) | TTL Root(4B) | Payload Len(4B) ]
// LogBody :  [ mapping_bytes_len(4B) | mapping_bytes(varint64...) |
//              BranchManifestMetadata (same layout as above) |
//              segment_delta_bytes_len(4B) |
//              segment_deltas(varint32+varint64 pairs...) |
//              separated layout section (separated partitions only):
//                data_head(varint64) | branch_range_cnt(varint32) |
//                per branch range: max_value_file_id(varint64) |
//                live_updates_bytes_len(4B) |
//                per changed value file: file_id(varint64) |
//                live_bytes(varint64), absolute; 0 removes the file |
//              key log section, as in a snapshot ]
class PageMapper;
struct MappingSnapshot;
class PageManager;

class ManifestBuilder
{
public:
    ManifestBuilder();
    void UpdateMapping(PageId page_id, FilePageId file_page_id);
    void DeleteMapping(PageId page_id);
    /*
     * @brief Update the mapping_bytes_len and append serialized
     *        BranchManifestMetadata to buff_.
     */
    void AppendBranchManifestMetadata(std::string_view branch_metadata);
    void AppendSegmentMapping(std::string_view segment_mapping);
    /**
     * @brief Append the separated layout's section to a manifest log record,
     * after the segment mapping deltas.
     * @param section The bytes of DataStream::AppendLogSection, and of
     * KeyLog::AppendSection after them.
     */
    void AppendSeparatedSection(std::string_view section);
    /**
     * @param separated_section The bytes of
     * DataStream::AppendSnapshotSection, and of KeyLog::AppendSection after
     * them, for a partition in the separated layout, empty for a classic
     * partition. When it is not empty the
     * segment mapping section is written even if @p segment_mapping is null.
     */
    std::string_view Snapshot(PageId root_id,
                              PageId ttl_root,
                              const MappingSnapshot *mapping,
                              FilePageId max_fp_id,
                              std::string_view dict_bytes,
                              const BranchManifestMetadata &branch_metadata,
                              const MappingSnapshot *segment_mapping = nullptr,
                              FilePageId max_segment_fp_id = 0,
                              std::string_view separated_section = {});

    std::string_view Finalize(PageId new_root, PageId ttl_root);
    static bool ValidateChecksum(std::string_view record);
    void Reset();
    bool Empty() const;
    uint32_t CurrentSize() const;

    // checksum(8B)|root(4B)|ttl_root(4B)|log_size(4B)
    static constexpr uint16_t header_bytes =
        checksum_bytes + sizeof(PageId) * 2 + sizeof(uint32_t);

    static constexpr uint16_t offset_root = checksum_bytes;
    static constexpr uint16_t offset_ttl_root = offset_root + sizeof(PageId);
    static constexpr uint16_t offset_len = offset_ttl_root + sizeof(PageId);

private:
    static uint64_t CalcChecksum(std::string_view content);
    ManifestBuffer buff_;
    bool resized_for_mapping_bytes_len_{false};
};

/**
 * @brief A partition's key log and the tree in storage it applies to (see
 * docs/design/key_log.md).
 *
 * While the log is empty the current tree is the one in storage, and the
 * other members are not set.
 */
struct KeyLogState
{
    KeyLog log_;
    /**
     * @brief The mapping the manifest holds: that of the last commit that
     * wrote the key pages. It maps to file pages only, and keeps their files
     * from being deleted.
     */
    MappingSnapshot::Ref base_mapping_{nullptr};
    PageId base_root_id_{MaxPageId};      ///< Root of the tree in storage.
    PageId base_ttl_root_id_{MaxPageId};  ///< Root of its TTL tree.
};

struct RootMeta
{
    RootMeta();
    RootMeta(const RootMeta &rhs) = delete;
    RootMeta(RootMeta &&rhs) = default;

    PageId root_id_{MaxPageId};
    PageId ttl_root_id_{MaxPageId};
    std::unique_ptr<PageMapper> mapper_{nullptr};
    std::unique_ptr<PageMapper> segment_mapper_{nullptr};
    /**
     * @brief The partition's data stream, when it is in the separated layout;
     * null for a classic partition. Replaced as a whole when a write task
     * commits, so a reader must not keep the pointer across a yield.
     */
    std::unique_ptr<DataStream> data_stream_{nullptr};
    KeyLogState key_log_;  ///< The partition's key log.
    absl::flat_hash_set<MappingSnapshot *> mapping_snapshots_;
    absl::flat_hash_set<MappingSnapshot *> segment_mapping_snapshots_;
    absl::flat_hash_set<MemCachedPage *> cached_pages_;
    uint64_t manifest_size_{0};
    uint64_t next_expire_ts_{0};
    std::shared_ptr<compression::DictCompression> compression_{nullptr};

    // Snapshot of the data / segment FilePageAllocator's MaxFilePageId() the
    // last time a manifest for this table was successfully written. Same
    // "smallest unallocated/unflushed" semantics as
    // FilePageAllocator::max_fp_id_. Consumed by file GC to derive the
    // per-branch in-flight boundary (BranchGuard::least_unflushed_file_id_);
    // files at file_id < (first_unflushed_fp_id_ >> pages_per_file_shift) are
    // fully captured by some disk manifest and become deletion candidates if
    // unreferenced.
    FilePageId first_unflushed_fp_id_{0};
    FilePageId first_unflushed_seg_fp_id_{0};

    uint32_t ref_cnt_{0};
    bool locked_{false};
    WaitingZone waiting_;
};

class RootMetaMgr
{
public:
    struct Entry
    {
        Entry *prev_{nullptr};
        Entry *next_{nullptr};
        TableIdent tbl_id_{};
        RootMeta meta_{};
        size_t bytes_{0};
    };

    class Handle
    {
    public:
        Handle() = default;
        Handle(RootMetaMgr *mgr, Entry *entry) : mgr_(mgr), entry_(entry)
        {
            assert(mgr != nullptr && entry != nullptr);
            mgr_->Pin(entry_);
        }
        Handle(const Handle &) = delete;
        Handle &operator=(const Handle &) = delete;
        Handle(Handle &&rhs) noexcept : mgr_(rhs.mgr_), entry_(rhs.entry_)
        {
            rhs.mgr_ = nullptr;
            rhs.entry_ = nullptr;
        }
        Handle &operator=(Handle &&rhs) noexcept
        {
            if (this != &rhs)
            {
                if (mgr_ != nullptr && entry_ != nullptr)
                {
                    mgr_->Unpin(entry_);
                }
                mgr_ = rhs.mgr_;
                entry_ = rhs.entry_;
                rhs.mgr_ = nullptr;
                rhs.entry_ = nullptr;
            }
            return *this;
        }
        ~Handle()
        {
            if (mgr_ != nullptr && entry_ != nullptr)
            {
                mgr_->Unpin(entry_);
            }
        }

        RootMeta *Get() const
        {
            return entry_ == nullptr ? nullptr : &entry_->meta_;
        }
        Entry *EntryPtr() const
        {
            return entry_;
        }

    private:
        RootMetaMgr *mgr_{nullptr};
        Entry *entry_{nullptr};
    };

    RootMetaMgr(PageManager *owner, const KvOptions *options);

    std::pair<Entry *, bool> GetOrCreate(const TableIdent &tbl_id);
    Entry *Find(const TableIdent &tbl_id);
    // Plain lookup that does NOT run ProcessPendingErase(). Used by
    // PageManager::RecyclePage(), which must not trigger deferred table erase
    // (it can run inside Erase() and would re-enter the erase logic).
    Entry *FindNoErase(const TableIdent &tbl_id);
    void Erase(const TableIdent &tbl_id);
    /**
     * @brief Lists the partitions that have a cached root meta.
     *
     * This manager holds the cached RootMeta of every open partition, one
     * Entry each. This inserts the TableIdent of every entry, including those
     * awaiting a deferred erase, so that a data store shard's detach can pick
     * out the partitions whose root metas it drops.
     *
     * @param[in,out] partitions Receives the partitions; what it already
     * holds is kept, so several sources can collect into one set.
     */
    void CollectPartitions(std::unordered_set<TableIdent> &partitions) const;

    void Pin(Entry *entry);
    void Unpin(Entry *entry);
    void UpdateBytes(Entry *entry, size_t bytes);
    bool EvictRootForCache(Entry *entry);

    size_t UsedBytes() const
    {
        return used_bytes_;
    }

    size_t CapacityBytes() const
    {
        return capacity_bytes_;
    }

    void ReleaseMappers();

    KvError EvictIfNeeded();

private:
    PageManager *owner_;
    void EnqueueFront(Entry *entry);
    void Dequeue(Entry *entry);
    void ProcessPendingErase();

    const KvOptions *options_;
    size_t capacity_bytes_{0};
    size_t used_bytes_{0};
    std::unordered_map<TableIdent, Entry> entries_;
    Entry lru_head_{};
    Entry lru_tail_{};
    // Entries that became empty (root_id==MaxPageId, mapper==null) while a
    // reader held a Handle.  They are actually erased on the next Find or
    // GetOrCreate call — the only safe time since no Handle can be live
    // across those calls.
    std::vector<TableIdent> pending_erase_;
};

struct CowRootMeta
{
    CowRootMeta() = default;
    CowRootMeta(const CowRootMeta &) = delete;
    CowRootMeta &operator=(const CowRootMeta &) = delete;
    CowRootMeta(CowRootMeta &&rhs) = default;
    CowRootMeta &operator=(CowRootMeta &&rhs) = default;
    PageId root_id_{MaxPageId};
    PageId ttl_root_id_{MaxPageId};
    std::unique_ptr<PageMapper> mapper_{nullptr};
    std::unique_ptr<PageMapper> segment_mapper_{nullptr};
    /// The task's own copy of the data stream (separated layout), or null.
    std::unique_ptr<DataStream> data_stream_{nullptr};
    KeyLogState key_log_;  ///< As in RootMeta, with the task's changes.
    uint64_t manifest_size_{};
    MappingSnapshot::Ref old_mapping_{nullptr};
    MappingSnapshot::Ref old_segment_mapping_{nullptr};
    uint64_t next_expire_ts_{};
    std::shared_ptr<compression::DictCompression> compression_{nullptr};
    // Mirrors RootMeta::first_unflushed_*_fp_id_; written by WriteTask after
    // a successful FlushManifest and propagated by PageManager::UpdateRoot.
    FilePageId first_unflushed_fp_id_{0};
    FilePageId first_unflushed_seg_fp_id_{0};
    RootMetaMgr::Handle root_handle_{};
};

}  // namespace eloqstore
