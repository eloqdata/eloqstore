#pragma once

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "direct_io_buffer.h"
#include "error.h"
#include "storage/data_page.h"
#include "storage/key_log.h"
#include "storage/object_store.h"
#include "storage/page_manager.h"
#include "storage/page_mapper.h"
#include "storage/root_meta.h"
#include "tasks/task.h"
#include "tasks/write_buffer_aggregator.h"
#include "types.h"

namespace eloqstore
{
class WriteTask : public KvTask
{
public:
    struct UploadState
    {
        DirectIoBuffer buffer;
        std::string filename;
        uint64_t start_offset{0};
        uint64_t end_offset{0};
        bool initialized{false};
        bool invalid{false};

        void ResetMetadata()
        {
            filename.clear();
            start_offset = 0;
            end_offset = 0;
            initialized = false;
            invalid = false;
            buffer.clear();
        }
    };

    WriteTask() = default;
    WriteTask(const WriteTask &) = delete;

    void Abort() override;
    /**
     * @brief Lets go of the task's copy of the partition's root, and with it
     * the reference that keeps the partition in memory.
     *
     * A commit and Abort() do so themselves. A task that ends without either,
     * because it had nothing to do, still has them; Shard::OnTaskFinished()
     * calls this for every write task, so that no finished task keeps a
     * partition in use.
     */
    void ReleaseRoot();
    virtual void Reset(const TableIdent &tbl_id);
    const TableIdent &TableId() const;

    /**
     * @brief The index/data page has been flushed.
     * Enqueues the page into the cache replacement list (so that the page is
     * allowed to be evicted) if it is a index page.
     */
    void WritePageCallback(VarPage page, KvError err);

    /**
     * @brief The upload state of one of the task's append streams (cloud
     * mode): what the task has appended to that stream's tail file since the
     * file's last upload.
     * @param value_stream true for the data stream (value files of a
     * separated partition); false for the mapped stream (data files), whose
     * state also carries the manifest once the data file is uploaded.
     * @return The state.
     */
    UploadState &MutableUploadState(bool value_stream = false)
    {
        return value_stream ? value_upload_state_ : upload_state_;
    }
    /**
     * @brief Read-only access to an upload state.
     * @param value_stream As in MutableUploadState.
     * @return The state.
     */
    const UploadState &GetUploadState(bool value_stream = false) const
    {
        return value_stream ? value_upload_state_ : upload_state_;
    }
    /** @brief Clear both upload states and give their buffers back. */
    void ResetUploadState();
    /**
     * @brief Clear one upload state and give its buffer back.
     * @param value_stream As in MutableUploadState.
     */
    void ResetUploadState(bool value_stream);
    /**
     * @brief Make sure an upload state has its buffer, taking one from the
     * cloud buffer pool if not. May wait for the pool.
     * @param value_stream As in MutableUploadState.
     */
    void EnsureUploadStateBuffer(bool value_stream = false);
    void AddInflightUploadTask();
    void CompletePendingUploadTask(ObjectStore::UploadTask *task);
    void AddPendingUploadTask(std::unique_ptr<ObjectStore::UploadTask> task)
    {
        pending_upload_tasks_.emplace_back(std::move(task));
    }

    KvError WaitWrite();
    KvError DeleteArchive(uint64_t term, std::string_view tag);
    KvError RunFileGc() const;
    KvError RunLocalFileGc() const;
    void ReleaseDirBusy();
    bool NeedWaitDirEviction() const
    {
        return need_wait_dir_eviction_;
    }
    void ClearNeedWaitDirEviction()
    {
        need_wait_dir_eviction_ = false;
    }
    // write_err_ record the result of the last failed write
    // request.
    KvError write_err_{KvError::NoError};

protected:
    KvError FlushManifest();
    /**
     * @brief Flush the current `cow_meta_` to manifest and publish it as the
     * new root. If @p trigger_compact is true (the default, used by
     * BatchWrite paths), also evaluate both mappers against their
     * amplification factors and set the shard pending-compact signal when
     * warranted. Background compaction itself must pass `false` to avoid
     * re-signaling compaction on the state it just produced.
     */
    KvError UpdateMeta(bool trigger_compact = true);

    /**
     * @brief Request shard to create a compaction task if space amplification
     * factor is too big.
     */
    void CompactIfNeeded(PageMapper *mapper, uint32_t amplify_factor) const;

    /**
     * @brief Pure predicate: returns true iff @p mapper warrants compaction at
     * @p amp_factor (empty mapping with non-empty space, or live-ratio above
     * the threshold). Assumes the mapper's allocator is an AppendAllocator;
     * callers are responsible for gating (e.g. opts->data_append_mode for the
     * data mapper).
     */
    static bool MapperExceedsAmplification(const PageMapper *mapper,
                                           uint32_t amp_factor);
    /**
     * @brief The time by which entries have expired.
     * @param expiry_clock The clock a request gives
     * (BatchWriteRequest::expiry_clock_).
     * @return The clock itself, or the machine's time for kMachineClock, in
     * milliseconds.
     */
    static uint64_t ExpiryTimeMs(uint64_t expiry_clock);

    /**
     * @brief Queues a TTL cleanup of the partition if a key has expired.
     * @param expiry_clock The time by which keys have expired, for the cleanup
     * too (BatchWriteRequest::expiry_clock_).
     */
    void TriggerTTL(uint64_t expiry_clock);

    // Cache-first read-only load (type 2): use when inspecting a data page
    // without modifying it.
    std::pair<DataPage, KvError> LoadDataPage(PageId page_id);
    // Load into a fresh, owned buffer that this task may mutate (type 1).
    // Goes through the cache to elide the storage read on a hit, then copies
    // out so the caller's buffer is private.
    std::pair<DataPage, KvError> LoadDataPageForUpdate(PageId page_id);
    std::pair<OverflowPage, KvError> LoadOverflowPage(PageId page_id);

    std::pair<PageId, FilePageId> AllocatePage(PageId page_id);
    /**
     * @brief Take the next page of the partition's data files, and record the
     * branch and term of a file it opens.
     * @return Where the page goes.
     */
    FilePageId AllocateFilePage();

    /**
     * @brief Whether the next page the task makes stays in memory instead of
     * being written: the task logs its changes and the cache has room, or it
     * applies a key log.
     */
    bool KeepsPages() const;
    /**
     * @brief Put a page the task has made into its mapping without writing
     * it.
     * @param page_id Id of the page it replaces, or MaxPageId for a new page.
     * @param page The page, from PageManager::AllocPage().
     */
    void KeepPage(PageId page_id, MemCachedPage *page);
    /**
     * @brief Whether this commit may leave the key pages in memory and write
     * the changes to the key log (docs/design/key_log.md, "When a commit
     * writes back").
     */
    bool CanCommitToLog() const;
    /**
     * @brief Size that the partition's key log may reach, in bytes. It
     * differs between partitions and from one write-back to the next, so
     * that partitions loaded together do not all write back at once.
     */
    uint64_t KeyLogLimit() const;
    /**
     * @brief Remember the tree in storage, for the first commit that goes to
     * the log: it is the one the partition's committed root maps.
     */
    void KeepBase();
    /// Write the logged changes of this commit as the key log's next part.
    KvError WriteKeyLogPart();
    /**
     * @brief Write every page that is in memory only, and empty the key log.
     * Prepares the mapping changes for the manifest: the difference between
     * the tree in storage and the task's.
     */
    KvError WriteBackPages();
    /**
     * @brief The manifest with the pages WriteBackPages() wrote is durable:
     * they become ordinary cached pages.
     */
    void FinishWriteBack();
    /**
     * @brief Forget the state of a commit, so that the task can start or, after
     * a commit, make another one.
     */
    void ResetCommitState();

    /**
     * @brief Allocate a segment on cow_meta_.segment_mapper_.
     *
     * If @p page_id is MaxPageId, a fresh logical segment id is obtained via
     * PageMapper::GetPage(); otherwise the supplied logical id is remapped.
     * Stamps the term for the file that receives the new physical segment
     * (and for any file the allocator crossed into), updates the segment
     * mapping, and records the mapping delta for the manifest.
     *
     * Precondition: cow_meta_.segment_mapper_ is non-null.
     */
    std::pair<PageId, FilePageId> AllocateSegment(PageId page_id);
    std::string_view TaskTypeName() const;
    void FreePage(PageId page_id);

    /**
     * @brief Note that this task rewrote or freed a page of the old mapping.
     *
     * The cached copy under the old mapping is reclaimed at commit, by
     * RecycleSupersededPages(). The exception is a partition that has no
     * committed root yet, where the old mapping is the task's own: there the
     * copy is reclaimed right away.
     *
     * @param page_id Logical page inside the old mapping's table.
     */
    void SupersedeCachedPage(PageId page_id);

    /**
     * @brief Reclaim the cache slots of the pages this task superseded.
     *
     * A page this task rewrote or freed stays cached under the old mapping
     * snapshot, and that snapshot is the live root until the task commits:
     * every read in between resolves the page through it. Recycling the
     * cached copy at the moment it is superseded would send each of those
     * reads to storage for a page that is still current to them. In the
     * separated layout that is a leaf miss on the read path for every key
     * page a batch touches, for the rest of the batch. So the slots are
     * reclaimed here, once the new root is installed; a page some reader
     * still pins is left to the LRU.
     *
     * @param old_mapping The snapshot the committed root replaced; null when
     * the partition had none.
     */
    void RecycleSupersededPages(MappingSnapshot *old_mapping);

    FilePageId ToFilePage(PageId page_id);

    TableIdent tbl_ident_;

    CowRootMeta cow_meta_;
    /**
     * Logical pages of the old mapping this task rewrote or freed, whose
     * cached copies RecycleSupersededPages() reclaims at commit.
     */
    std::vector<PageId> superseded_pages_;
    /**
     * Leaves (key pages, in the separated layout) this task object has
     * written. Never reset: a compaction task takes the difference around
     * its relocation batch to count the key pages data-page GC rewrote.
     */
    uint64_t leaf_pages_written_{0};
    ManifestBuilder wal_builder_;

    /**
     * @brief Whether the task logs its changes to the leaves and keeps the
     * pages it makes in memory, if it can (docs/design/key_log.md). Set by
     * MakeCowRoot(); a task whose changes are not logged clears it.
     */
    bool log_changes_{false};
    /**
     * @brief Whether the task applies a key log to the tree in storage: its
     * pages all stay in memory, and its changes are not logged.
     */
    bool replaying_{false};
    /// Whether the task has given a page a place in the data files, which
    /// only a commit that writes back records.
    bool pages_placed_{false};
    /// Number of pages the task has kept in memory.
    uint64_t pages_kept_{0};
    /// The task's changes to the leaves, while log_changes_ is set.
    KeyLogWriter key_log_writer_;
    /// Pages WriteBackPages() has written, until the commit is durable.
    std::vector<MemCachedPage *> pages_written_back_;

    KvError WritePage(DataPage &&page);
    KvError WritePage(OverflowPage &&page);
    KvError WritePage(MemCachedPage::Handle &page);
    KvError WritePage(MemCachedPage::Handle &page, FilePageId file_page_id);
    KvError WritePage(VarPage page, FilePageId file_page_id);
    /**
     * @brief Append a page to one of the task's two append streams through
     * that stream's write buffer aggregator.
     * @param page The page to write.
     * @param file_page_id Position of the page: in the data files for the
     * mapped stream, in the value files for the data stream.
     * @param value_stream true for the data stream of a partition in the
     * separated layout (value files), false for the mapped stream (data
     * files).
     */
    KvError AppendWritePage(VarPage page,
                            FilePageId file_page_id,
                            bool value_stream = false);
    /// Submit the buffered pages of both append streams.
    void FlushAppendWrites();
    /**
     * @brief Submit the buffered pages of one append stream.
     * @param value_stream Which stream; see AppendWritePage.
     */
    void FlushAppendStream(bool value_stream);

    /**
     * @brief Take the next position of the partition's data stream
     * (separated layout), and record the branch and term of the value file
     * it falls in when that file is new.
     * @return The position taken.
     */
    FilePageId AllocateValuePage();
    /**
     * @brief Write one page of the data stream. Sets the page checksum.
     * @param page The page; a data page or a continuation page.
     * @param position Its position, from AllocateValuePage. Positions must
     * be written in the order they were allocated.
     */
    KvError WriteValuePage(Page page, FilePageId position);
    // Build this task's CoW root and snapshot the branch-file-mapping tail in
    // one step: forwards to PageManager::MakeCowRoot, and on success captures
    // the tail (before any allocation can advance it) so Abort() can roll the
    // BranchFileMapping high-water marks back. On failure returns the
    // PageManager error without capturing. Call this instead of
    // shard->IndexManager()->MakeCowRoot() from write paths.
    KvError MakeCowRoot();
    // Capture pre_branch_tail_ once, from MakeCowRoot() at task start. Asserts
    // it has not already been captured this task (Reset() clears it).
    void SnapshotBranchTail();
    KvError WaitPendingUploads();
    KvError ConsumePendingUploadResults();
    /**
     * @brief Split a position into file id and byte offset in that file.
     * @param file_page_id A position of the mapped stream or the data stream.
     * @param value_file true for a position of the data stream: value files
     * have their own size.
     * @return The file id and the offset.
     */
    std::pair<FileId, uint32_t> ConvFilePageId(FilePageId file_page_id,
                                               bool value_file = false) const;
    virtual DirectIoBuffer AcquireUploadStateBuffer();
    virtual void ReleaseUploadStateBuffer(DirectIoBuffer buffer);
    /**
     * @brief Take the upload buffers a separated partition's task needs
     * before it takes a write buffer (cloud mode).
     *
     * The task writes two streams, each with an upload state. It takes the
     * buffers of both in one step, so that a task waiting for them holds
     * none, and before its write buffer, so that submitting a write buffer
     * never waits for the cloud pool. After a seal the sealed file's buffer
     * travels with the upload, and the task takes a replacement here while
     * it holds the other stream's buffer; the pool's reserve covers that
     * wait. A write buffer of the other stream that is not submitted yet is
     * submitted first: the task never waits for a cloud buffer while it
     * holds one. Does nothing for a classic partition, which takes its one
     * buffer at its first write as before.
     * @param value_stream The stream about to take a write buffer.
     */
    void EnsureUploadBuffersBeforeWrite(bool value_stream);

    // Segment mapping deltas accumulated during this write task.
    // Format: varint32(page_id) + varint64(encoded_file_page_id) pairs.
    // Serialized with a Fixed32 length prefix in FlushManifest.
    std::string seg_mapping_deltas_;
    void RecordSegmentMappingUpdate(PageId page_id, FilePageId file_page_id);
    void RecordSegmentMappingDelete(PageId page_id);

    std::optional<FileId> last_append_file_id_;
    // Mirror of last_append_file_id_ for the segment side: caches the
    // most-recently-stamped segment file id so AllocateSegment can skip
    // the branch/term GetBranchNameAndTerm lookup when consecutive
    // segments land in the same file (the common case in batched writes
    // and compaction rewrites).
    std::optional<FileId> last_seen_segment_file_id_;
    /// Value file the data stream last appended to, as last_append_file_id_.
    std::optional<FileId> last_value_append_file_id_;
    /// Value file whose branch and term were last recorded.
    std::optional<FileId> last_seen_value_file_id_;

    // Pre-task snapshot of this table's BranchFileMapping tail, captured before
    // the first file-id stamp. AllocatePage/AllocateSegment advance the tail's
    // max_file_id_/max_segment_file_id_ via SetBranchFileIdTerm (or append one
    // new (branch, term) entry). Abort() discards the CoW allocator but those
    // high-water marks live in IoMgr and would otherwise survive, leaving the
    // next write to allocate a lower file id than the recorded max and trip the
    // ascending-order CHECK. A task only ever touches the tail, so remembering
    // the pre-task size and the tail's two maxima is enough to undo it -- no
    // need to copy the whole mapping. size_ == kNotCaptured means not captured
    // yet.
    struct BranchTailSnapshot
    {
        static constexpr size_t kNotCaptured = ~size_t{0};
        size_t size_{kNotCaptured};
        FileId max_file_id_{0};
        FileId max_segment_file_id_{0};
        FileId max_value_file_id_{0};  ///< Tail's value-file maximum.
    };
    BranchTailSnapshot pre_branch_tail_;

    WriteBufferAggregator append_aggregator_{0};
    /// Aggregator of the data stream (value files); separated layout only.
    WriteBufferAggregator value_aggregator_{0};
    UploadState upload_state_;
    /**
     * Upload state of the data stream (value files); used by a separated
     * partition in cloud mode.
     */
    UploadState value_upload_state_;
    uint32_t inflight_upload_tasks_{0};
    WaitingSeat upload_waiting_;
    std::vector<std::unique_ptr<ObjectStore::UploadTask>> pending_upload_tasks_;
    bool dir_busy_registered_{false};
    bool need_wait_dir_eviction_{false};
};

}  // namespace eloqstore
