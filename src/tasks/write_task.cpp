#include "tasks/write_task.h"

#include <cassert>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_set.h"
#include "async_io_manager.h"
#include "coding.h"
#include "error.h"
#include "external/xxhash.h"
#include "fail_point.h"
#include "file_gc.h"
#include "kill_point.h"
#include "storage/data_page.h"
#include "storage/mem_cached_page.h"
#include "storage/page_manager.h"
#include "storage/page_mapper.h"
#include "storage/shard.h"
#include "types.h"
#include "utils.h"

namespace eloqstore
{
namespace
{
KvError BuildRetainedFiles(const TableIdent &tbl_id,
                           RetainedFiles &retained_files,
                           std::vector<MappingSnapshot::Ref> &snapshot_array,
                           bool is_segment)
{
    auto [root_handle, err] = shard->IndexManager()->FindRoot(tbl_id);
    if (err == KvError::NotFound)
    {
        // Partition has no valid RootMeta (e.g. after Drop cleared it, or
        // manifest was deleted).  There are no retained files.
        retained_files.clear();
        return KvError::NoError;
    }
    CHECK_KV_ERR(err);
    RootMeta *meta = root_handle.Get();
    const auto &snapshots = is_segment ? meta->segment_mapping_snapshots_
                                       : meta->mapping_snapshots_;
    const uint8_t shift = is_segment ? Options()->segments_per_file_shift
                                     : Options()->pages_per_file_shift;
    size_t approx_file_cnt = 0;
    snapshot_array.clear();
    snapshot_array.reserve(snapshots.size());
    for (MappingSnapshot *mapping : snapshots)
    {
        const size_t page_cnt = mapping->mapping_tbl_.size();
        const size_t file_cnt = (page_cnt >> shift) + 1;
        if (file_cnt > approx_file_cnt)
        {
            approx_file_cnt = file_cnt;
        }
        snapshot_array.emplace_back(MappingSnapshot::Ref(mapping));
    }

    absl::flat_hash_set<RetainedFileKey> file_keys;
    file_keys.reserve(approx_file_cnt);
    // A copy: this task yields below, and a partition that another task adds
    // meanwhile may move the originals of all partitions.
    const BranchFileMapping file_ranges = IoMgr()->GetBranchFileMapping(tbl_id);
    for (const MappingSnapshot::Ref &mapping : snapshot_array)
    {
        GetRetainedFiles(
            file_keys, mapping->mapping_tbl_, file_ranges, shift, is_segment);
        ThdTask()->YieldToLowPQ();
    }

    retained_files = std::move(file_keys);
    return KvError::NoError;
}

/**
 * @brief Collect the value files (separated layout) that a live mapping
 * snapshot of a partition lists.
 *
 * Each committed snapshot lists the value files that held live entries when
 * it was committed. A reader that still holds an older snapshot may follow a
 * pointer into a file that a later commit emptied, so every live snapshot's
 * list is retained, not only the newest.
 *
 * @param tbl_id The partition.
 * @param[out] retained_value_files The files to keep, by (id, branch, term).
 */
KvError BuildRetainedValueFiles(const TableIdent &tbl_id,
                                RetainedFiles &retained_value_files)
{
    retained_value_files.clear();
    auto [root_handle, err] = shard->IndexManager()->FindRoot(tbl_id);
    if (err == KvError::NotFound)
    {
        return KvError::NoError;
    }
    CHECK_KV_ERR(err);
    RootMeta *meta = root_handle.Get();
    const BranchFileMapping &file_ranges =
        IoMgr()->GetBranchFileMapping(tbl_id);
    // No yield inside the loop: the snapshot set is not held by a reference.
    for (MappingSnapshot *mapping : meta->mapping_snapshots_)
    {
        if (mapping->value_files_ == nullptr)
        {
            continue;
        }
        for (FileId file_id : *mapping->value_files_)
        {
            std::string branch_name;
            uint64_t term = 0;
            if (GetBranchNameAndTerm(
                    file_ranges, ValueFileKey(file_id), branch_name, term))
            {
                retained_value_files.emplace(
                    RetainedFileKey{file_id, std::move(branch_name), term});
            }
        }
    }
    return KvError::NoError;
}

/**
 * @brief Collect the parts of the partition's key log (docs/design/
 * key_log.md) that its root lists.
 * @param tbl_id The partition.
 * @param[out] retained_key_log_parts The parts, by (number, branch, term).
 */
KvError BuildRetainedKeyLogParts(const TableIdent &tbl_id,
                                 RetainedFiles &retained_key_log_parts)
{
    retained_key_log_parts.clear();
    auto [root_handle, err] = shard->IndexManager()->FindRoot(tbl_id);
    if (err == KvError::NotFound)
    {
        return KvError::NoError;
    }
    CHECK_KV_ERR(err);
    const std::string branch(IoMgr()->GetActiveBranch());
    for (const KeyLogPart &part : root_handle.Get()->key_log_.log_.Parts())
    {
        retained_key_log_parts.emplace(
            RetainedFileKey{part.number_, branch, part.term_});
    }
    return KvError::NoError;
}
}  // namespace
std::string_view WriteTask::TaskTypeName() const
{
    switch (Type())
    {
    case TaskType::Read:
        return "Read";
    case TaskType::BatchWrite:
        return "BatchWrite";
    case TaskType::BackgroundWrite:
        return "BackgroundWrite";
    case TaskType::EvictFile:
        return "EvictFile";
    case TaskType::Prewarm:
        return "Prewarm";
    case TaskType::Scan:
        return "Scan";
    case TaskType::ListObject:
        return "ListObject";
    case TaskType::ListStandbyPartition:
        return "ListStandbyPartition";
    case TaskType::Reopen:
        return "Reopen";
    default:
        return "Unknown";
    }
}

const TableIdent &WriteTask::TableId() const
{
    return tbl_ident_;
}

void WriteTask::AddInflightUploadTask()
{
    inflight_upload_tasks_++;
}

DirectIoBuffer WriteTask::AcquireUploadStateBuffer()
{
    CHECK(IoMgr()->HasCloudBufferPool());
    DirectIoBuffer buffer;
    IoMgr()->AcquireUploadStateBuffers(this,
                                       std::span<DirectIoBuffer>(&buffer, 1));
    return buffer;
}

void WriteTask::ReleaseUploadStateBuffer(DirectIoBuffer buffer)
{
    if (buffer.capacity() == 0)
    {
        return;
    }
    CHECK(IoMgr()->HasCloudBufferPool());
    IoMgr()->ReleaseUploadStateBuffer(std::move(buffer));
}

void WriteTask::EnsureUploadStateBuffer(bool value_stream)
{
    UploadState &state = MutableUploadState(value_stream);
    if (state.buffer.capacity() != 0)
    {
        return;
    }
    state.buffer = AcquireUploadStateBuffer();
}

void WriteTask::EnsureUploadBuffersBeforeWrite(bool value_stream)
{
    if (cow_meta_.data_stream_ == nullptr || !IoMgr()->HasCloudBufferPool())
    {
        return;
    }
    const bool need_mapped = upload_state_.buffer.capacity() == 0;
    const bool need_value = value_upload_state_.buffer.capacity() == 0;
    if (!need_mapped && !need_value)
    {
        return;
    }
    // The stream about to take a write buffer holds none; the other one may
    // hold a partly filled one.
    FlushAppendStream(!value_stream);
    if (write_err_ != KvError::NoError)
    {
        return;
    }
    if (need_mapped && need_value)
    {
        std::array<DirectIoBuffer, 2> buffers;
        IoMgr()->AcquireUploadStateBuffers(this, buffers);
        upload_state_.buffer = std::move(buffers[0]);
        value_upload_state_.buffer = std::move(buffers[1]);
    }
    else
    {
        EnsureUploadStateBuffer(need_value);
    }
}

void WriteTask::CompletePendingUploadTask(ObjectStore::UploadTask *task)
{
    assert(task != nullptr);
    assert(task->owner_write_task_ == this);
    // Once the HTTP upload has completed, the task only needs error/status
    // fields until commit. Return the payload buffer to the cloud pool now to
    // keep memory bounded by active cloud concurrency instead of sealed-file
    // count.
    ReleaseUploadStateBuffer(std::move(task->data_buffer_));
    assert(inflight_upload_tasks_ > 0);
    inflight_upload_tasks_--;
    if (inflight_upload_tasks_ == 0)
    {
        upload_waiting_.Wake();
    }
}

void WriteTask::ResetUploadState()
{
    ResetUploadState(false);
    ResetUploadState(true);
}

void WriteTask::ResetUploadState(bool value_stream)
{
    UploadState &state = MutableUploadState(value_stream);
    // The data stream's state is used by separated partitions in cloud mode
    // only; elsewhere it never holds a buffer.
    if (!value_stream || state.buffer.capacity() != 0)
    {
        ReleaseUploadStateBuffer(std::move(state.buffer));
    }
    state.ResetMetadata();
}

void WriteTask::ReleaseDirBusy()
{
    if (!dir_busy_registered_)
    {
        return;
    }
    IoMgr()->UnregisterDirBusy(tbl_ident_);
    dir_busy_registered_ = false;
    need_wait_dir_eviction_ = false;
}

void WriteTask::Reset(const TableIdent &tbl_id)
{
    ReleaseDirBusy();
    tbl_ident_ = tbl_id;
    IoMgr()->RegisterDirBusy(tbl_ident_);
    dir_busy_registered_ = true;
    need_wait_dir_eviction_ = IoMgr()->IsDirEvicting(tbl_ident_);
    ResetCommitState();
}

void WriteTask::ResetCommitState()
{
    write_err_ = KvError::NoError;
    log_changes_ = false;
    pages_placed_ = false;
    pages_kept_ = 0;
    key_log_writer_.Reset();
    pages_written_back_.clear();
    wal_builder_.Reset();
    superseded_pages_.clear();
    seg_mapping_deltas_.clear();
    last_append_file_id_.reset();
    last_seen_segment_file_id_.reset();
    last_value_append_file_id_.reset();
    last_seen_value_file_id_.reset();
    pre_branch_tail_.size_ = BranchTailSnapshot::kNotCaptured;
    cow_meta_ = CowRootMeta();
    size_t buf_size = Options()->write_buffer_size;
    if (buf_size == 0)
    {
        buf_size = 1 * MB;
    }
    append_aggregator_ = WriteBufferAggregator(buf_size);
    append_aggregator_.Reset();
    value_aggregator_ = WriteBufferAggregator(buf_size);
    value_aggregator_.Reset();
    CHECK_EQ(inflight_upload_tasks_, 0)
        << "WriteTask::Reset() called with async uploads still in flight";
    CHECK(pending_upload_tasks_.empty())
        << "WriteTask::Reset() called before pending uploads were drained";
    inflight_upload_tasks_ = 0;
    pending_upload_tasks_.clear();
    ResetUploadState();
}

void WriteTask::ReleaseRoot()
{
    cow_meta_ = CowRootMeta();
}

void WriteTask::Abort()
{
    LOG(INFO) << "WriteTask to " << tbl_ident_ << " is aborted";
    (void) WaitWrite();
    (void) WaitPendingUploads();
    // Always invoke AbortWrite so CloudStoreMgr can clear per-table upload
    // segments and io manager can reset dirty state.
    IoMgr()->AbortWrite(tbl_ident_);

    // Roll back the BranchFileMapping high-water marks this task advanced. The
    // CoW allocator is discarded below, so without this the branch tail would
    // stay ahead of it and the next write would regress the file-id order.
    if (pre_branch_tail_.size_ != BranchTailSnapshot::kNotCaptured)
    {
        IoMgr()->RollbackBranchFileTail(tbl_ident_,
                                        pre_branch_tail_.size_,
                                        pre_branch_tail_.max_file_id_,
                                        pre_branch_tail_.max_segment_file_id_,
                                        pre_branch_tail_.max_value_file_id_);
        pre_branch_tail_.size_ = BranchTailSnapshot::kNotCaptured;
    }

    if (cow_meta_.old_mapping_ != nullptr)
    {
        // Cancel all free file page operations.
        cow_meta_.old_mapping_->ClearFreeFilePage();
    }
    // Nothing was superseded: the old snapshot stays the live one.
    superseded_pages_.clear();
    // Nothing was written back: these pages are still in memory only. The
    // task's mapping holds them.
    for (MemCachedPage *page : pages_written_back_)
    {
        if (page->IsUnwritten())
        {
            page->SetFilePageId(MaxFilePageId);
        }
    }
    pages_written_back_.clear();
    cow_meta_ = CowRootMeta();
    last_append_file_id_.reset();
    last_seen_segment_file_id_.reset();
    last_value_append_file_id_.reset();
    last_seen_value_file_id_.reset();
    pending_upload_tasks_.clear();
    ResetUploadState();
    ReleaseDirBusy();
}

bool WriteTask::KeepsPages() const
{
    return replaying_ ||
           (log_changes_ && shard->IndexManager()->HasRoomForUnwritten());
}

void WriteTask::KeepPage(PageId page_id, MemCachedPage *page)
{
    if (page_id == MaxPageId)
    {
        page_id = cow_meta_.mapper_->GetPage();
    }
    else if (page_id < cow_meta_.old_mapping_->mapping_tbl_.size())
    {
        SupersedeCachedPage(page_id);
    }
    shard->IndexManager()->KeepUnwritten(
        cow_meta_.mapper_->GetMapping(), page_id, page);
    ++pages_kept_;
}

KvError WriteTask::WritePage(DataPage &&page)
{
    if (KeepsPages())
    {
        MemCachedPage *kept = shard->IndexManager()->AllocPage();
        if (kept != nullptr)
        {
            const PageId page_id = page.GetPageId();
            kept->SetPage(page.ExtractPage());
            KeepPage(page_id, kept);
            ++leaf_pages_written_;
            MaybeYield();
            return KvError::NoError;
        }
        if (replaying_)
        {
            return KvError::OutOfMem;
        }
        // No room in the cache: write the page.
    }
    SetChecksum({page.PagePtr(), Options()->data_page_size});
    auto [pid, fp_id] = AllocatePage(page.GetPageId());
    ++leaf_pages_written_;

    // The leaves of a partition in the separated layout are key pages, which
    // are always cached: a batch write decides everything from them.
    if (UseLeafCache(cow_meta_.data_stream_ != nullptr))
    {
        // Promote the just-written data page into the cache by routing through
        // the same Handle-based path index-page writes use: a successful
        // WritePageCallback for VarPageType::MemCachedPage runs FinishIo,
        // which AddSwizzling's the page into the new mapping and enqueues it
        // on the LRU. The next reader on this PageId then sees a cache hit
        // instead of faulting to disk.
        PageManager *mgr = shard->IndexManager();
        MemCachedPage *m = mgr->AllocPage();
        if (m != nullptr)
        {
            m->SetPage(page.ExtractPage());
            m->SetPageId(pid);
            m->SetFilePageId(fp_id);
            MemCachedPage::Handle handle(m);
            return WritePage(VarPage(std::move(handle)), fp_id);
        }
        // Cache slot unavailable (full and nothing evictable). Fall through
        // to the un-promoted write; `page` still owns its buffer because
        // ExtractPage() wasn't called.
    }

    return WritePage(std::move(page), fp_id);
}

KvError WriteTask::WritePage(OverflowPage &&page)
{
    SetChecksum({page.PagePtr(), Options()->data_page_size});
    auto [_, fp_id] = AllocatePage(page.GetPageId());
    return WritePage(std::move(page), fp_id);
}

KvError WriteTask::WritePage(MemCachedPage::Handle &page)
{
    if (KeepsPages())
    {
        KeepPage(page->GetPageId(), page.Get());
        MaybeYield();
        return KvError::NoError;
    }
    SetChecksum({page->PagePtr(), Options()->data_page_size});
    auto [page_id, file_page_id] = AllocatePage(page->GetPageId());
    page->SetPageId(page_id);
    page->SetFilePageId(file_page_id);
    return WritePage(page, file_page_id);
}

KvError WriteTask::WritePage(MemCachedPage::Handle &page,
                             FilePageId file_page_id)
{
    SetChecksum({page->PagePtr(), Options()->data_page_size});
    // Create a temporary handle for VarPage to keep pinning during IO.
    MemCachedPage::Handle io_handle(page.Get());
    return WritePage(VarPage(std::move(io_handle)), file_page_id);
}

KvError WriteTask::WritePage(VarPage page, FilePageId file_page_id)
{
    const KvOptions *opts = Options();
    assert(ValidateChecksum({VarPagePtr(page), opts->data_page_size}));
    if (opts->data_append_mode && IoMgr()->HasWriteBufferPool())
    {
        return AppendWritePage(std::move(page), file_page_id);
    }

    KvError err = IoMgr()->WritePage(tbl_ident_, std::move(page), file_page_id);
    CHECK_KV_ERR(err);
    // In-flight write IO is bounded by the shard's write budget
    // (max_inflight_write, enforced inside IoMgr()->WritePage; see
    // docs/design/io_qos.md M1), which replaced the per-task
    // max_write_batch_pages drain-to-zero throttle here: budget admission
    // keeps a steady in-flight level instead of a sawtooth, and unlike the
    // per-task cap it also counts compaction and concurrent write tasks.
    // Completion errors are collected by the terminal WaitWrite() before
    // UpdateMeta/SyncData. The yield below is CPU-side cooperation only.
    YieldToLowPQ();
    return KvError::NoError;
}

std::pair<FileId, uint32_t> WriteTask::ConvFilePageId(FilePageId file_page_id,
                                                      bool value_file) const
{
    const uint8_t shift = Options()->PagesPerFileShift(value_file);
    FileId file_id = file_page_id >> shift;
    uint32_t offset = (file_page_id & ((uint64_t{1} << shift) - 1)) *
                      Options()->data_page_size;
    return {file_id, offset};
}

KvError WriteTask::AppendWritePage(VarPage page,
                                   FilePageId file_page_id,
                                   bool value_stream)
{
    const KvOptions *opts = Options();
    const size_t page_size = opts->data_page_size;
    // Value files have their own size, so a position splits into file id
    // and offset by the size of its stream's files.
    auto [file_id, offset] = ConvFilePageId(file_page_id, value_stream);
    const bool cloud_append_mode =
        opts->data_append_mode && !opts->cloud_store_path.empty();
    WriteBufferAggregator &aggregator =
        value_stream ? value_aggregator_ : append_aggregator_;
    std::optional<FileId> &last_file_id =
        value_stream ? last_value_append_file_id_ : last_append_file_id_;

    char *page_ptr = VarPagePtr(page);
    if (!aggregator.HasBuffer() ||
        !aggregator.CanAppend(file_id, offset, page_size))
    {
        const bool file_switched = cloud_append_mode &&
                                   last_file_id.has_value() &&
                                   last_file_id.value() != file_id;
        const FileId sealed_file_id =
            file_switched ? last_file_id.value() : file_id;
        // Flush any pending writes in the aggregator
        FlushAppendStream(value_stream);
        if (write_err_ != KvError::NoError)
        {
            return write_err_;
        }
        // In cloud append mode, trigger immediate upload of sealed file
        // without waiting for cloud completion.
        if (file_switched)
        {
            KvError err = IoMgr()->OnDataFileSealed(
                tbl_ident_,
                value_stream ? ValueFileKey(sealed_file_id)
                             : DataFileKey(sealed_file_id));
            CHECK_KV_ERR(err);
        }
        // Cloud buffers before write buffers; see
        // EnsureUploadBuffersBeforeWrite.
        if (cloud_append_mode)
        {
            EnsureUploadBuffersBeforeWrite(value_stream);
            if (write_err_ != KvError::NoError)
            {
                return write_err_;
            }
        }
        // A task never waits for a write buffer while it holds one it has not
        // submitted: with two streams, tasks that each hold the buffer of one
        // stream and wait for the buffer of the other would never be woken.
        // When the pool is empty, submit the other stream's buffer first; a
        // partly filled buffer can always be submitted early, because the
        // stream's next buffer continues at the next offset.
        if (!IoMgr()->HasFreeWriteBuffer())
        {
            FlushAppendStream(!value_stream);
            if (write_err_ != KvError::NoError)
            {
                return write_err_;
            }
        }
        uint16_t buf_index = 0;
        char *buf = IoMgr()->AcquireWriteBuffer(buf_index);
        if (buf == nullptr)
        {
            return KvError::OutOfMem;
        }
        bool use_fixed = IoMgr()->WriteBufferUseFixed();
        aggregator.SetBuffer(buf, buf_index, file_id, offset, use_fixed);
    }

    char *dst = aggregator.TryReserve(file_id, offset, page_size);
    if (dst == nullptr)
    {
        return KvError::OutOfMem;
    }
    std::memcpy(dst, page_ptr, page_size);

    aggregator.AddPage(std::move(page), nullptr, 0);
    last_file_id = file_id;

    if (aggregator.ShouldFlush(page_size))
    {
        FlushAppendStream(value_stream);
    }

    YieldToLowPQ();
    return KvError::NoError;
}

void WriteTask::FlushAppendWrites()
{
    FlushAppendStream(false);
    FlushAppendStream(true);
}

void WriteTask::FlushAppendStream(bool value_stream)
{
    WriteBufferAggregator &aggregator =
        value_stream ? value_aggregator_ : append_aggregator_;
    if (!aggregator.HasData())
    {
        return;
    }
    WriteBufferBatch batch = aggregator.TakeBatch();
    if (batch.bytes == 0)
    {
        if (batch.buffer != nullptr)
        {
            IoMgr()->ReleaseWriteBuffer(batch.buffer, batch.buffer_index);
        }
        return;
    }

    KvError err = IoMgr()->SubmitMergedWrite(
        tbl_ident_,
        value_stream ? ValueFileKey(batch.file_id) : DataFileKey(batch.file_id),
        batch.start_offset,
        batch.buffer,
        batch.bytes,
        batch.buffer_index,
        batch.pages,
        batch.release_ptrs,
        batch.release_indices,
        batch.use_fixed);
    if (err != KvError::NoError)
    {
        for (VarPage &page : batch.pages)
        {
            WritePageCallback(std::move(page), err);
        }
        IoMgr()->ReleaseWriteBuffer(batch.buffer, batch.buffer_index);
        for (size_t i = 0; i < batch.release_ptrs.size(); ++i)
        {
            if (batch.release_ptrs[i] != nullptr)
            {
                IoMgr()->ReleaseWriteBuffer(batch.release_ptrs[i],
                                            batch.release_indices[i]);
            }
        }
        write_err_ = err;
    }
}

KvError WriteTask::ConsumePendingUploadResults()
{
    KvError upload_err = KvError::NoError;
    for (const auto &upload_task : pending_upload_tasks_)
    {
        if (upload_task != nullptr && upload_task->error_ != KvError::NoError &&
            upload_err == KvError::NoError)
        {
            upload_err = upload_task->error_;
        }
    }
    pending_upload_tasks_.clear();
    return upload_err;
}

KvError WriteTask::WaitPendingUploads()
{
    while (inflight_upload_tasks_ > 0)
    {
        upload_waiting_.Wait(this);
    }
    return ConsumePendingUploadResults();
}

void WriteTask::WritePageCallback(VarPage page, KvError err)
{
#ifndef NDEBUG
    // Test hook: fail the completion of one index-page (MemCachedPage) write so
    // tests can drive the disk-error branch below while the submitting task
    // still holds a pin on the page.
    if (err == KvError::NoError &&
        VarPageType(page.index()) == VarPageType::MemCachedPage &&
        FailPoint::GetInstance().ShouldFail("IndexPageWriteFail"))
    {
        err = KvError::IoFail;
    }
#endif
    if (err != KvError::NoError)
    {
        write_err_ = err;
    }

    switch (VarPageType(page.index()))
    {
    case VarPageType::MemCachedPage:
    {
        MemCachedPage::Handle &handle = std::get<MemCachedPage::Handle>(page);
        MemCachedPage *idx_page = handle.Get();
        if (err == KvError::NoError)
        {
            shard->IndexManager()->FinishIo(cow_meta_.mapper_->GetMapping(),
                                            idx_page);
        }
        else
        {
            // WritePage() adds a temporary IO pin on top of the submitting
            // task's handle, so that task may still legitimately pin this page
            // when the failed write completes: the completion runs from the
            // shard loop while the WriteTask coroutine is suspended in
            // WaitWrite holding its handle (e.g. FlushIndexPage /
            // TruncateIndexPage). Drop only our IO pin here and reclaim the
            // page just once, when it is detached and nothing else references
            // it. If the caller still holds a pin, it frees the page after it
            // observes the error; CHECK-aborting on the caller's legitimate
            // pin was a bug.
            handle.Reset();
            if (idx_page->IsDetached() && !idx_page->IsPinned())
            {
                shard->IndexManager()->FreePage(idx_page);
            }
        }
        break;
    }
    case VarPageType::DataPage:
    case VarPageType::OverflowPage:
    case VarPageType::Page:
        break;
    }
}

KvError WriteTask::WaitWrite()
{
    if (Options()->data_append_mode && IoMgr()->HasWriteBufferPool())
    {
        FlushAppendWrites();
    }
    WaitIo();
    KvError err = write_err_;
    write_err_ = KvError::NoError;
    return err;
}

KvError WriteTask::MakeCowRoot()
{
    KvError err = shard->IndexManager()->MakeCowRoot(tbl_ident_, cow_meta_);
    CHECK_KV_ERR(err);
    SnapshotBranchTail();
    // The log applies to a tree in storage, so a partition's first commit
    // writes its pages.
    log_changes_ = Options()->key_log && cow_meta_.data_stream_ != nullptr &&
                   cow_meta_.manifest_size_ > 0;
    return KvError::NoError;
}

void WriteTask::SnapshotBranchTail()
{
    // Called exactly once per task, from MakeCowRoot(), before any allocation
    // can advance the branch tail. Abort() rolls the BranchFileMapping
    // high-water marks back to this captured value. Reset() leaves size_ at
    // kNotCaptured at task start, and each task makes exactly one CoW root, so
    // a second capture would mean a clobbered snapshot -- assert against it.
    assert(pre_branch_tail_.size_ == BranchTailSnapshot::kNotCaptured);
    const BranchFileMapping &m = IoMgr()->GetBranchFileMapping(tbl_ident_);
    pre_branch_tail_.size_ = m.size();
    if (!m.empty())
    {
        pre_branch_tail_.max_file_id_ = m.back().max_file_id_;
        pre_branch_tail_.max_segment_file_id_ = m.back().max_segment_file_id_;
        pre_branch_tail_.max_value_file_id_ = m.back().max_value_file_id_;
    }
}

std::pair<PageId, FilePageId> WriteTask::AllocatePage(PageId page_id)
{
    if (page_id != MaxPageId)
    {
        if (!Options()->data_append_mode)
        {
            FilePageId old_fp_id = ToFilePage(page_id);
            if (old_fp_id != MaxFilePageId)
            {
                // The page is mapped to a new file page. The old file page
                // will be recycled. However, the old file page shall only be
                // recycled when the old mapping snapshot is destructed, i.e.,
                // no one is using the old mapping.
                cow_meta_.old_mapping_->AddFreeFilePage(old_fp_id);
            }
        }
        // UpdateMapping below overwrites the swizzling pointer in the new
        // snapshot, leaving the cached page referenced only by the old
        // snapshot. This happens in both CoW and append modes -- the mapping
        // entry is rewritten regardless of how the file page is allocated.
        // Its slot is reclaimed when this task commits rather than left for
        // the LRU to notice; see RecycleSupersededPages() for why not now.
        // The size guard skips PageIds that were allocated by this writer
        // (extending the new mapping past the old mapping's table size).
        if (cow_meta_.old_mapping_ != nullptr &&
            page_id < cow_meta_.old_mapping_->mapping_tbl_.size())
        {
            SupersedeCachedPage(page_id);
        }
    }

    if (page_id == MaxPageId)
    {
        page_id = cow_meta_.mapper_->GetPage();
    }

    const FilePageId file_page_id = AllocateFilePage();
    pages_placed_ = true;
    cow_meta_.mapper_->UpdateMapping(page_id, file_page_id);
    wal_builder_.UpdateMapping(page_id, file_page_id);
    return {page_id, file_page_id};
}

FilePageId WriteTask::AllocateFilePage()
{
    FileId file_id_before_allocate =
        cow_meta_.mapper_->FilePgAllocator()->CurrentFileId();
    FilePageId file_page_id = cow_meta_.mapper_->FilePgAllocator()->Allocate();
    FileId file_id_after_allocate =
        cow_meta_.mapper_->FilePgAllocator()->CurrentFileId();
    std::string unused_branch;
    uint64_t unused_term;
    if (!IoMgr()->GetBranchNameAndTerm(tbl_ident_,
                                       DataFileKey(file_id_before_allocate),
                                       unused_branch,
                                       unused_term))
    {
        IoMgr()->SetBranchFileIdTerm(tbl_ident_,
                                     DataFileKey(file_id_before_allocate),
                                     IoMgr()->GetActiveBranch(),
                                     IoMgr()->ProcessTerm());
    }
    if (file_id_before_allocate != file_id_after_allocate)
    {
        IoMgr()->SetBranchFileIdTerm(tbl_ident_,
                                     DataFileKey(file_id_after_allocate),
                                     IoMgr()->GetActiveBranch(),
                                     IoMgr()->ProcessTerm());
    }
    return file_page_id;
}

bool WriteTask::CanCommitToLog() const
{
    if (!log_changes_ || pages_placed_)
    {
        return false;
    }
    if (cow_meta_.root_id_ == MaxPageId && cow_meta_.ttl_root_id_ == MaxPageId)
    {
        // Nothing is left to write, so the log can go.
        return false;
    }
    const KeyLog &log = cow_meta_.key_log_.log_;
    if (log.Empty() && key_log_writer_.Empty())
    {
        // The task has rewritten pages without changing an entry.
        return false;
    }
    return shard->IndexManager()->HasRoomForUnwritten() &&
           log.Bytes() + key_log_writer_.FileBytes() <= KeyLogLimit();
}

uint64_t WriteTask::KeyLogLimit() const
{
    uint64_t limit = Options()->key_log_limit;
    if (limit == 0)
    {
        limit = std::max<uint64_t>(uint64_t{cow_meta_.mapper_->MappingCount()} *
                                       Options()->data_page_size,
                                   1 * MB);
    }
    const KeyLog &log = cow_meta_.key_log_.log_;
    const uint64_t first =
        log.Empty() ? log.NextNumber() : log.Parts().front().number_;
    std::string name = tbl_ident_.ToString();
    PutFixed64(&name, first);
    // Somewhere between half of the limit and all of it.
    constexpr uint64_t steps = 1024;
    const uint64_t step = XXH3_64bits(name.data(), name.size()) % steps;
    return limit / 2 + limit / 2 / steps * step;
}

void WriteTask::KeepBase()
{
    KeyLogState &state = cow_meta_.key_log_;
    if (state.base_mapping_ != nullptr)
    {
        return;
    }
    RootMeta *root = cow_meta_.root_handle_.Get();
    // A copy: the committed snapshot itself keeps the value files it can
    // point into, and the base must not, because nobody reads through it.
    PageMapper base(*root->mapper_);
    state.base_mapping_ = base.GetMappingSnapshot();
    root->mapping_snapshots_.insert(state.base_mapping_.Get());
    state.base_mapping_->DetachFromCache();
    state.base_root_id_ = root->root_id_;
    state.base_ttl_root_id_ = root->ttl_root_id_;
}

KvError WriteTask::WriteKeyLogPart()
{
    if (key_log_writer_.Empty())
    {
        return KvError::NoError;
    }
    KeyLog &log = cow_meta_.key_log_.log_;
    const std::string_view part = key_log_writer_.Finish();
    KvError err = IoMgr()->WriteKeyLogPart(tbl_ident_, log.NextNumber(), part);
    CHECK_KV_ERR(err);
    log.Add(IoMgr()->ProcessTerm(), static_cast<uint32_t>(part.size()));
    KvSeparationCounters &counters = shard->KvSepCounters();
    counters.Add(KvSeparationStats::kKeyLogParts);
    counters.Add(KvSeparationStats::kKeyLogBytes, part.size());
    TEST_KILL_POINT("KeyLog:PartWritten")
    TEST_FAIL_POINT_RETURN("KeyLogPartWritten", KvError::IoFail);
    return KvError::NoError;
}

KvError WriteTask::WriteBackPages()
{
    // Pages to look at between two looks at the clock. Looking at a page that
    // is in memory can cost a cache miss.
    constexpr PageId pages_per_poll = 128;
    const size_t page_size = Options()->data_page_size;
    KeyLogState &state = cow_meta_.key_log_;
    MappingSnapshot *mapping = cow_meta_.mapper_->GetMapping();
    const PageId page_cnt = mapping->mapping_tbl_.size();
    pages_written_back_.reserve(mapping->held_pages_.size());
    for (PageId page_id = 0; page_id < page_cnt; ++page_id)
    {
        if (page_id % pages_per_poll == pages_per_poll - 1)
        {
            MaybeYield();
        }
        const uint64_t val = mapping->mapping_tbl_.Get(page_id);
        if (!MappingSnapshot::IsSwizzlingPointer(val))
        {
            continue;
        }
        auto *page = reinterpret_cast<MemCachedPage *>(val);
        if (!page->IsUnwritten())
        {
            continue;
        }
        const FilePageId file_page_id = AllocateFilePage();
        page->SetFilePageId(file_page_id);
        pages_written_back_.push_back(page);
        // The write takes a copy: the page stays in use, and its state must
        // not change before the commit is durable.
        Page copy(true);
        std::memcpy(copy.Ptr(), page->PagePtr(), page_size);
        SetChecksum({copy.Ptr(), page_size});
        KvError err = WritePage(VarPage(std::move(copy)), file_page_id);
        CHECK_KV_ERR(err);
        MaybeYield();
    }

    // The manifest holds the mapping of the tree in storage; give it what has
    // changed since. An empty partition gets a new manifest instead (see
    // FlushManifest).
    wal_builder_.Reset();
    if (cow_meta_.root_id_ != MaxPageId || cow_meta_.ttl_root_id_ != MaxPageId)
    {
        const MappingSnapshot *base = state.base_mapping_ != nullptr
                                          ? state.base_mapping_.Get()
                                          : cow_meta_.old_mapping_.Get();
        const PageId base_cnt = base->mapping_tbl_.size();
        for (PageId page_id = 0; page_id < page_cnt; ++page_id)
        {
            if (page_id % pages_per_poll == pages_per_poll - 1)
            {
                MaybeYield();
            }
            const FilePageId old_page =
                page_id < base_cnt ? base->ToFilePage(page_id) : MaxFilePageId;
            const FilePageId new_page = mapping->ToFilePage(page_id);
            if (old_page == new_page)
            {
                continue;
            }
            if (new_page != MaxFilePageId)
            {
                wal_builder_.UpdateMapping(page_id, new_page);
            }
            else
            {
                wal_builder_.DeleteMapping(page_id);
            }
        }
    }
    state.log_.Clear();
    state.base_mapping_ = MappingSnapshot::Ref();
    state.base_root_id_ = MaxPageId;
    state.base_ttl_root_id_ = MaxPageId;
    return KvError::NoError;
}

void WriteTask::FinishWriteBack()
{
    if (pages_written_back_.empty())
    {
        return;
    }
    KvSeparationCounters &counters = shard->KvSepCounters();
    counters.Add(KvSeparationStats::kKeyLogWriteBacks);
    counters.Add(KvSeparationStats::kKeyLogPagesWrittenBack,
                 pages_written_back_.size());
    // Pages to hand over between two looks at the clock.
    constexpr size_t pages_per_poll = 32;
    PageManager *mgr = shard->IndexManager();
    MappingSnapshot *mapping = cow_meta_.mapper_->GetMapping();
    size_t handed_over = 0;
    for (MemCachedPage *page : pages_written_back_)
    {
        mgr->WrittenBack(page);
        mapping->DropHeldPage(page->GetPageId());
        if (++handed_over % pages_per_poll == 0)
        {
            MaybeYield();
        }
    }
    pages_written_back_.clear();
    assert(mapping->held_pages_.empty());
}

std::pair<PageId, FilePageId> WriteTask::AllocateSegment(PageId page_id)
{
    PageMapper *seg_mapper = cow_meta_.segment_mapper_.get();
    CHECK(seg_mapper != nullptr);
    if (page_id == MaxPageId)
    {
        page_id = seg_mapper->GetPage();
    }

    FileId file_id_before = seg_mapper->FilePgAllocator()->CurrentFileId();
    FilePageId file_page_id = seg_mapper->FilePgAllocator()->Allocate();
    FileId file_id_after = seg_mapper->FilePgAllocator()->CurrentFileId();

    // After a restart with a new term, the allocator is bumped to a new file
    // whose (branch, term) hasn't been recorded yet. Stamp it on first
    // allocation so the BranchFileMapping carries segment-file ranges.
    // Cache the last file id we verified/stamped so consecutive same-file
    // allocations skip the hash-map lookup -- mirrors last_append_file_id_
    // for the data-file path in WritePage.
    if (!last_seen_segment_file_id_.has_value() ||
        *last_seen_segment_file_id_ != file_id_before)
    {
        std::string unused_branch;
        uint64_t unused_term;
        if (!IoMgr()->GetBranchNameAndTerm(tbl_ident_,
                                           SegmentFileKey(file_id_before),
                                           unused_branch,
                                           unused_term))
        {
            IoMgr()->SetBranchFileIdTerm(tbl_ident_,
                                         SegmentFileKey(file_id_before),
                                         IoMgr()->GetActiveBranch(),
                                         IoMgr()->ProcessTerm());
        }
        last_seen_segment_file_id_ = file_id_before;
    }
    if (file_id_before != file_id_after)
    {
        IoMgr()->SetBranchFileIdTerm(tbl_ident_,
                                     SegmentFileKey(file_id_after),
                                     IoMgr()->GetActiveBranch(),
                                     IoMgr()->ProcessTerm());
        last_seen_segment_file_id_ = file_id_after;
    }

    seg_mapper->UpdateMapping(page_id, file_page_id);
    RecordSegmentMappingUpdate(page_id, file_page_id);
    return {page_id, file_page_id};
}

FilePageId WriteTask::AllocateValuePage()
{
    DataStream *stream = cow_meta_.data_stream_.get();
    CHECK(stream != nullptr);
    const FilePageId position = stream->Allocate();
    const FileId file_id = stream->FileOf(position);

    // Record the branch and term of a value file the first time the task
    // writes to it, as AllocateSegment does for segment files. After a
    // restart with a new term the stream was moved to a fresh file whose
    // (branch, term) is not recorded yet.
    if (!last_seen_value_file_id_.has_value() ||
        *last_seen_value_file_id_ != file_id)
    {
        std::string unused_branch;
        uint64_t unused_term;
        if (!IoMgr()->GetBranchNameAndTerm(
                tbl_ident_, ValueFileKey(file_id), unused_branch, unused_term))
        {
            IoMgr()->SetBranchFileIdTerm(tbl_ident_,
                                         ValueFileKey(file_id),
                                         IoMgr()->GetActiveBranch(),
                                         IoMgr()->ProcessTerm());
        }
        last_seen_value_file_id_ = file_id;
    }
    return position;
}

KvError WriteTask::WriteValuePage(Page page, FilePageId position)
{
    const KvOptions *opts = Options();
    SetChecksum({page.Ptr(), opts->data_page_size});
    // Every page of the data stream is written here: by a batch write, or
    // by a compaction task relocating live entries.
    shard->KvSepCounters().Add(Type() == TaskType::BackgroundWrite
                                   ? KvSeparationStats::kValueGcRelocatedBytes
                                   : KvSeparationStats::kValueBytesWritten,
                               opts->data_page_size);
    if (opts->data_append_mode && IoMgr()->HasWriteBufferPool())
    {
        return AppendWritePage(VarPage(std::move(page)), position, true);
    }

    KvError err =
        IoMgr()->WriteValuePage(tbl_ident_, VarPage(std::move(page)), position);
    CHECK_KV_ERR(err);
    // The device budget paces the write; see WritePage.
    YieldToLowPQ();
    return KvError::NoError;
}

void WriteTask::FreePage(PageId page_id)
{
    if (!Options()->data_append_mode)
    {
        // Free file page.
        FilePageId file_page = ToFilePage(page_id);
        cow_meta_.old_mapping_->AddFreeFilePage(file_page);
    }
    // The PageId is being permanently freed; the cached page (if any) is
    // about to be orphaned by FreePage() below, which overwrites any
    // swizzling pointer in the new snapshot. The orphan situation is
    // independent of append mode -- only the file-page freeing above is.
    // Its slot is reclaimed when this task commits (RecycleSupersededPages).
    // The size guard skips PageIds that aren't in the old mapping's table.
    if (cow_meta_.old_mapping_ != nullptr &&
        page_id < cow_meta_.old_mapping_->mapping_tbl_.size())
    {
        SupersedeCachedPage(page_id);
    }
    cow_meta_.mapper_->FreePage(page_id);
    wal_builder_.DeleteMapping(page_id);
}

void WriteTask::SupersedeCachedPage(PageId page_id)
{
    MappingSnapshot *old_mapping = cow_meta_.old_mapping_.Get();
    if (old_mapping != cow_meta_.mapper_->GetMapping())
    {
        superseded_pages_.push_back(page_id);
        return;
    }
    // A partition without a committed root: MakeCowRoot hands the task one
    // snapshot as both its mapping and the old one, and no reader is on it.
    // What is cached under this PageId is the version this very task wrote
    // earlier. Reclaim it now: a lookup at commit would find the version that
    // replaces it.
    MemCachedPage::Handle h = old_mapping->GetSwizzlingHandle(page_id);
    if (h)
    {
        MemCachedPage *cached = h.Get();
        h.Reset();
        shard->IndexManager()->TryRecycleCachedPage(cached);
    }
}

void WriteTask::RecycleSupersededPages(MappingSnapshot *old_mapping)
{
    if (old_mapping != nullptr)
    {
        for (PageId page_id : superseded_pages_)
        {
            // Looked up only now: a page superseded early in the task may have
            // been evicted since, and its slot may hold another page.
            MemCachedPage::Handle h = old_mapping->GetSwizzlingHandle(page_id);
            if (h)
            {
                MemCachedPage *cached = h.Get();
                h.Reset();
                shard->IndexManager()->TryRecycleCachedPage(cached);
            }
        }
    }
    superseded_pages_.clear();
}

FilePageId WriteTask::ToFilePage(PageId page_id)
{
    return cow_meta_.mapper_->GetMapping()->ToFilePage(page_id);
}

void WriteTask::RecordSegmentMappingUpdate(PageId page_id,
                                           FilePageId file_page_id)
{
    PutVarint32(&seg_mapping_deltas_, page_id);
    PutVarint64(&seg_mapping_deltas_,
                MappingSnapshot::EncodeFilePageId(file_page_id));
}

void WriteTask::RecordSegmentMappingDelete(PageId page_id)
{
    PutVarint32(&seg_mapping_deltas_, page_id);
    PutVarint64(&seg_mapping_deltas_, MappingSnapshot::InvalidValue);
}

KvError WriteTask::FlushManifest()
{
    // While the partition has a key log, the manifest keeps the tree in
    // storage: its roots and its mapping. A commit to the log changes only
    // the sections after them.
    const KeyLogState &key_log = cow_meta_.key_log_;
    const bool logged = !key_log.log_.Empty();
    if (logged && pages_kept_ == 0 && key_log_writer_.Empty() &&
        seg_mapping_deltas_.empty())
    {
        return KvError::NoError;
    }
    const PageId root_id = logged ? key_log.base_root_id_ : cow_meta_.root_id_;
    const PageId ttl_root_id =
        logged ? key_log.base_ttl_root_id_ : cow_meta_.ttl_root_id_;

    // If wal_builder_ is empty but roots are MaxPageId and we have existing
    // manifest, we need to write a snapshot to mark the partition as empty
    bool need_empty_snapshot =
        !logged && wal_builder_.Empty() && cow_meta_.root_id_ == MaxPageId &&
        cow_meta_.ttl_root_id_ == MaxPageId && cow_meta_.manifest_size_ > 0;

    if (!logged && wal_builder_.Empty() && !need_empty_snapshot)
    {
        return KvError::NoError;
    }

    const KvOptions *opts = Options();
    KvError err;
    uint64_t manifest_size = cow_meta_.manifest_size_;
    std::string_view dict_bytes;
    CHECK(cow_meta_.compression_ != nullptr);
    if (cow_meta_.compression_->HasDictionary())
    {
        const std::string &dict_vec = cow_meta_.compression_->DictionaryBytes();
        dict_bytes = {dict_vec.data(), dict_vec.size()};
    }
    const bool dict_dirty = cow_meta_.compression_->Dirty();

    // Create BranchManifestMetadata for this table
    BranchManifestMetadata branch_metadata;
    branch_metadata.branch_name = IoMgr()->GetActiveBranch();
    branch_metadata.term = IoMgr()->ProcessTerm();
    branch_metadata.file_ranges = IoMgr()->GetBranchFileMapping(tbl_ident_);
    YieldToLowPQ();

    // Prepare data and segment mapping parameters for manifest serialization.
    MappingSnapshot *mapping =
        logged ? key_log.base_mapping_.Get() : cow_meta_.mapper_->GetMapping();
    FilePageId max_fp_id =
        cow_meta_.mapper_->FilePgAllocator()->MaxFilePageId();
    MappingSnapshot *seg_mapping = cow_meta_.segment_mapper_
                                       ? cow_meta_.segment_mapper_->GetMapping()
                                       : nullptr;
    FilePageId max_seg_fp_id =
        cow_meta_.segment_mapper_
            ? cow_meta_.segment_mapper_->FilePgAllocator()->MaxFilePageId()
            : 0;

    const size_t seg_delta_section_size =
        sizeof(uint32_t) + seg_mapping_deltas_.size();

    // Separated layout: the data stream's head, the value-file maxima of the
    // branch ranges and the file live table travel in the same record as the
    // mapping changes. Empty for a classic partition, whose manifest stays
    // as it is.
    DataStream *data_stream = cow_meta_.data_stream_.get();
    std::string separated_snapshot;
    std::string separated_log;
    if (data_stream != nullptr)
    {
        data_stream->AppendSnapshotSection(separated_snapshot,
                                           branch_metadata.file_ranges);
        data_stream->AppendLogSection(separated_log,
                                      branch_metadata.file_ranges);
        key_log.log_.AppendSection(separated_snapshot);
        key_log.log_.AppendSection(separated_log);
    }

    if (need_empty_snapshot)
    {
        // Write a snapshot with empty roots and empty mapping
        std::string_view snapshot =
            wal_builder_.Snapshot(cow_meta_.root_id_,
                                  cow_meta_.ttl_root_id_,
                                  mapping,
                                  max_fp_id,
                                  dict_bytes,
                                  branch_metadata,
                                  seg_mapping,
                                  max_seg_fp_id,
                                  separated_snapshot);
        err = IoMgr()->SwitchManifest(tbl_ident_, snapshot);
        CHECK_KV_ERR(err);
        cow_meta_.manifest_size_ = snapshot.size();
        cow_meta_.first_unflushed_fp_id_ = max_fp_id;
        cow_meta_.first_unflushed_seg_fp_id_ = max_seg_fp_id;
        cow_meta_.compression_->ClearDirty();
        if (data_stream != nullptr)
        {
            data_stream->ClearChanges();
        }
        return KvError::NoError;
    }

    const size_t alignment = page_align;

    // Serialize branch metadata first so its size is included in both the
    // limit guard and the manifest_size_ update.
    std::string branch_metadata_str =
        SerializeBranchManifestMetadata(branch_metadata);
    // CurrentSize() accounts for the 4-byte mapping_len field once a mapping
    // entry has been appended, which a commit to the key log does not do.
    // Branch metadata is appended with a Fixed32 length prefix in
    // AppendBranchManifestMetadata, so account for those 4 extra bytes here.
    const uint64_t log_physical_size =
        (wal_builder_.CurrentSize() +
         (wal_builder_.Empty() ? sizeof(uint32_t) : 0) + sizeof(uint32_t) +
         branch_metadata_str.size() + seg_delta_section_size +
         separated_log.size() + alignment - 1) &
        ~(alignment - 1);

    if (!dict_dirty && manifest_size > 0 &&
        manifest_size + log_physical_size <= opts->manifest_limit)
    {
        // Append branch metadata (with Fixed32 length prefix) and segment
        // mapping deltas (also length-prefixed) to the manifest log.
        wal_builder_.AppendBranchManifestMetadata(branch_metadata_str);
        char seg_len_buf[sizeof(uint32_t)];
        EncodeFixed32(seg_len_buf,
                      static_cast<uint32_t>(seg_mapping_deltas_.size()));
        wal_builder_.AppendSegmentMapping({seg_len_buf, sizeof(seg_len_buf)});
        wal_builder_.AppendSegmentMapping(seg_mapping_deltas_);
        wal_builder_.AppendSeparatedSection(separated_log);
        std::string_view blob = wal_builder_.Finalize(root_id, ttl_root_id);
        err = IoMgr()->AppendManifest(tbl_ident_, blob, manifest_size);
        CHECK_KV_ERR(err);
        // Use the actual blob size (aligned) to keep manifest_size_ accurate.
        cow_meta_.manifest_size_ +=
            (blob.size() + alignment - 1) & ~(alignment - 1);
        cow_meta_.first_unflushed_fp_id_ = max_fp_id;
        cow_meta_.first_unflushed_seg_fp_id_ = max_seg_fp_id;
    }
    else
    {
        std::string_view snapshot = wal_builder_.Snapshot(root_id,
                                                          ttl_root_id,
                                                          mapping,
                                                          max_fp_id,
                                                          dict_bytes,
                                                          branch_metadata,
                                                          seg_mapping,
                                                          max_seg_fp_id,
                                                          separated_snapshot);
        err = IoMgr()->SwitchManifest(tbl_ident_, snapshot);
        CHECK_KV_ERR(err);
        cow_meta_.manifest_size_ = snapshot.size();
        cow_meta_.first_unflushed_fp_id_ = max_fp_id;
        cow_meta_.first_unflushed_seg_fp_id_ = max_seg_fp_id;
        cow_meta_.compression_->ClearDirty();
    }
    if (data_stream != nullptr)
    {
        data_stream->ClearChanges();
    }
    return KvError::NoError;
}

KvError WriteTask::DeleteArchive(uint64_t term, std::string_view tag)
{
    return IoMgr()->DeleteArchive(
        tbl_ident_, IoMgr()->GetActiveBranch(), term, tag);
}

KvError WriteTask::UpdateMeta(bool trigger_compact)
{
    KvError err = KvError::NoError;
    const bool had_log = !cow_meta_.key_log_.log_.Empty();
    const bool to_log = CanCommitToLog();
    if (log_changes_ &&
        (pages_placed_ || !shard->IndexManager()->HasRoomForUnwritten()))
    {
        shard->KvSepCounters().Add(KvSeparationStats::kKeyLogNoRoom);
    }
    if (to_log)
    {
        KeepBase();
        wal_builder_.Reset();
    }
    else if (had_log || !cow_meta_.mapper_->GetMapping()->held_pages_.empty())
    {
        err = WriteBackPages();
        CHECK_KV_ERR(err);
    }

    // Flush data pages.
    err = WaitWrite();
    CHECK_KV_ERR(err);

    err = IoMgr()->SyncData(tbl_ident_);
    CHECK_KV_ERR(err);

    err = WaitPendingUploads();
    CHECK_KV_ERR(err);

    if (to_log)
    {
        // After the uploads: they hold transfer buffers until they are done,
        // and in cloud mode this one needs a buffer too.
        err = WriteKeyLogPart();
        CHECK_KV_ERR(err);
    }

    // Update meta data in storage and then in memory.
    TEST_FAIL_POINT_RETURN("BeforeManifest", KvError::IoFail);
    err = FlushManifest();
    CHECK_KV_ERR(err);
    FinishWriteBack();

    // Hooks after modified partition. Each mapping is evaluated against its
    // own amplify factor; the overflow signal itself remains coarse — a single
    // shard->AddPendingCompact(tbl_ident_) covers both. The background handler
    // re-evaluates allocator stats to decide which pass(es) to run.
    //
    // Data pages only participate when the partition is in data-append mode
    // (the allocator isn't an AppendAllocator otherwise). Segments always use
    // an AppendAllocator via EnsureSegmentMapper, so segment compaction can
    // fire even in non-append-mode partitions that happen to hold very-large
    // values.
    if (trigger_compact)
    {
        const KvOptions *opts = Options();
        // Data files get garbage only when pages are written back.
        if (opts->data_append_mode && !to_log)
        {
            CompactIfNeeded(cow_meta_.mapper_.get(), opts->file_amplify_factor);
        }
        if (cow_meta_.segment_mapper_ != nullptr)
        {
            CompactIfNeeded(cow_meta_.segment_mapper_.get(),
                            opts->segment_file_amplify_factor);
        }
        // Separated layout: data-page GC is due when sealed value files have
        // fallen under the live share the amplification factor allows.
        if (cow_meta_.data_stream_ != nullptr &&
            !shard->HasPendingCompact(tbl_ident_) &&
            !cow_meta_.data_stream_->SelectVictims(opts->file_amplify_factor)
                 .empty())
        {
            shard->AddPendingCompact(tbl_ident_);
        }
    }

    // Separated layout: value files that left the live table are deleted by
    // file GC. It runs at the end of every compaction; ask for it on its own
    // when enough of them have piled up, because neither compaction trigger
    // counts them. Compaction itself (trigger_compact == false) runs file GC
    // right after this.
    const bool file_gc_due = trigger_compact &&
                             cow_meta_.data_stream_ != nullptr &&
                             cow_meta_.data_stream_->TakeFileGcDue();
    if (cow_meta_.data_stream_ != nullptr)
    {
        // Value files that left the live table in this task: dead from this
        // commit on.
        shard->KvSepCounters().Add(KvSeparationStats::kValueFilesDead,
                                   cow_meta_.data_stream_->TakeNewlyDead());
    }
    // The parts of a log that was written back are garbage now. A compaction
    // that is due deletes them too.
    const bool parts_garbage = trigger_compact && had_log && !to_log &&
                               !shard->HasPendingCompact(tbl_ident_);

    // Keep the old snapshot past the move: it is where the pages this task
    // superseded are still cached.
    MappingSnapshot::Ref old_mapping = cow_meta_.old_mapping_;
    shard->IndexManager()->UpdateRoot(tbl_ident_, std::move(cow_meta_));
    RecycleSupersededPages(old_mapping.Get());
    if (file_gc_due)
    {
        shard->KvSepCounters().Add(KvSeparationStats::kFileGcRequestsDeadFiles);
        shard->TryAddFileGc(tbl_ident_);
    }
    else if (parts_garbage)
    {
        shard->TryAddFileGc(tbl_ident_);
    }
    return KvError::NoError;
}

void WriteTask::CompactIfNeeded(PageMapper *mapper,
                                uint32_t amplify_factor) const
{
    if (shard->HasPendingCompact(tbl_ident_))
    {
        return;
    }
    if (MapperExceedsAmplification(mapper, amplify_factor))
    {
        shard->AddPendingCompact(tbl_ident_);
    }
}

bool WriteTask::MapperExceedsAmplification(const PageMapper *mapper,
                                           uint32_t amp_factor)
{
    if (mapper == nullptr || amp_factor == 0)
    {
        return false;
    }
    // Allocator is always AppendAllocator here: the data-mapper caller gates
    // on opts->data_append_mode, and segment mappers are constructed with an
    // AppendAllocator in EnsureSegmentMapper.
    auto *alloc = dynamic_cast<AppendAllocator *>(mapper->FilePgAllocator());
    CHECK(alloc != nullptr)
        << "MapperExceedsAmplification requires an AppendAllocator";
    uint32_t mapping_cnt = mapper->MappingCount();
    size_t space_size = alloc->SpaceSize();
    // Pages that are in memory only take no space.
    assert(space_size >= mapping_cnt ||
           !mapper->GetMapping()->held_pages_.empty());
    // When both mapping_cnt and space_size are 0, compaction should NOT be
    // triggered. This indicates that the manifest does not exist yet, or the
    // table has not been initialized.

    // Two cases trigger compaction:
    // (1) The mapping has been completely cleared (mapping_cnt == 0 but
    // space_size > 0); (2) The space amplification factor has been exceeded.
    if (mapping_cnt == 0)
    {
        return space_size != 0;
    }
    return space_size >= alloc->PagesPerFile() &&
           static_cast<double>(space_size) / static_cast<double>(mapping_cnt) >
               static_cast<double>(amp_factor);
}

uint64_t WriteTask::ExpiryTimeMs(uint64_t expiry_clock)
{
    return expiry_clock == kMachineClock ? utils::UnixTs<chrono::milliseconds>()
                                         : expiry_clock;
}

void WriteTask::TriggerTTL(uint64_t expiry_clock)
{
    if (shard->HasPendingTTL(tbl_ident_))
    {
        return;
    }

    auto [root_handle, err] = shard->IndexManager()->FindRoot(tbl_ident_);
    if (err != KvError::NoError)
    {
        return;
    }
    RootMeta *meta = root_handle.Get();
    if (meta->next_expire_ts_ == 0)
    {
        return;
    }
    if (meta->next_expire_ts_ <= ExpiryTimeMs(expiry_clock))
    {
        shard->AddPendingTTL(tbl_ident_, expiry_clock);
    }
}

KvError WriteTask::RunFileGc() const
{
    shard->KvSepCounters().Add(KvSeparationStats::kFileGcPasses);
    RetainedFiles retained_files;
    std::vector<MappingSnapshot::Ref> snapshot_array;
    KvError build_err = BuildRetainedFiles(
        tbl_ident_, retained_files, snapshot_array, /*is_segment=*/false);
    if (build_err != KvError::NoError)
    {
        LOG(ERROR) << "BuildRetainedFiles failed for table "
                   << tbl_ident_.ToString()
                   << " err=" << static_cast<int>(build_err);
        return build_err;
    }

    // Build retained_segment_files. Resolve each segment's owning (branch,
    // term) via BranchFileMapping so segments inherited from a parent branch
    // are retained under the correct identity.
    RetainedFiles retained_segment_files;
    std::vector<MappingSnapshot::Ref> seg_snapshot_array;
    build_err = BuildRetainedFiles(tbl_ident_,
                                   retained_segment_files,
                                   seg_snapshot_array,
                                   /*is_segment=*/true);
    if (build_err != KvError::NoError)
    {
        LOG(ERROR) << "BuildRetainedFiles (segment) failed for table "
                   << tbl_ident_.ToString()
                   << " err=" << static_cast<int>(build_err);
        return build_err;
    }

    // Value files (separated layout) that a live mapping snapshot lists.
    RetainedFiles retained_value_files;
    build_err = BuildRetainedValueFiles(tbl_ident_, retained_value_files);
    if (build_err != KvError::NoError)
    {
        LOG(ERROR) << "BuildRetainedValueFiles failed for table "
                   << tbl_ident_.ToString()
                   << " err=" << static_cast<int>(build_err);
        return build_err;
    }
    RetainedFiles retained_key_log_parts;
    build_err = BuildRetainedKeyLogParts(tbl_ident_, retained_key_log_parts);
    CHECK_KV_ERR(build_err);

    // Check if we're in cloud mode or local mode
    if (eloq_store->Mode() == StoreMode::Cloud)
    {
        // Cloud mode: execute GC directly
        CloudStoreMgr *cloud_mgr =
            static_cast<CloudStoreMgr *>(shard->IoManager());
        if (!cloud_mgr)
        {
            LOG(ERROR) << "CloudStoreMgr not available";
            return KvError::InvalidArgs;
        }

        KvError gc_err =
            FileGarbageCollector::ExecuteCloudGC(tbl_ident_,
                                                 retained_files,
                                                 retained_segment_files,
                                                 retained_value_files,
                                                 retained_key_log_parts,
                                                 cloud_mgr);

        if (gc_err != KvError::NoError)
        {
            LOG(ERROR) << "Cloud GC failed for table " << tbl_ident_.ToString();
        }
        return gc_err;
    }
    else
    {
        // Local mode: execute GC directly
        DLOG(INFO) << "Begin GC in Local mode";
        IouringMgr *io_mgr = static_cast<IouringMgr *>(shard->IoManager());
        KvError gc_err =
            FileGarbageCollector::ExecuteLocalGC(tbl_ident_,
                                                 retained_files,
                                                 retained_segment_files,
                                                 retained_value_files,
                                                 retained_key_log_parts,
                                                 io_mgr);

        if (gc_err != KvError::NoError)
        {
            LOG(ERROR) << "Local GC failed for table " << tbl_ident_.ToString();
        }
        return gc_err;
    }
}

KvError WriteTask::RunLocalFileGc() const
{
    assert(Options()->data_append_mode);
    RetainedFiles retained_files;
    std::vector<MappingSnapshot::Ref> snapshot_array;
    KvError build_err = BuildRetainedFiles(
        tbl_ident_, retained_files, snapshot_array, /*is_segment=*/false);
    CHECK_KV_ERR(build_err);

    // Build retained_segment_files from the live segment snapshots, same as
    // RunFileGc: ExecuteLocalGC deletes unreferenced segment files too.
    RetainedFiles retained_segment_files;
    std::vector<MappingSnapshot::Ref> seg_snapshot_array;
    build_err = BuildRetainedFiles(tbl_ident_,
                                   retained_segment_files,
                                   seg_snapshot_array,
                                   /*is_segment=*/true);
    CHECK_KV_ERR(build_err);

    RetainedFiles retained_value_files;
    build_err = BuildRetainedValueFiles(tbl_ident_, retained_value_files);
    CHECK_KV_ERR(build_err);
    RetainedFiles retained_key_log_parts;
    build_err = BuildRetainedKeyLogParts(tbl_ident_, retained_key_log_parts);
    CHECK_KV_ERR(build_err);

    IouringMgr *io_mgr = static_cast<IouringMgr *>(shard->IoManager());
    KvError gc_err =
        FileGarbageCollector::ExecuteLocalGC(tbl_ident_,
                                             retained_files,
                                             retained_segment_files,
                                             retained_value_files,
                                             retained_key_log_parts,
                                             io_mgr);
    if (gc_err != KvError::NoError)
    {
        LOG(ERROR) << "Local GC failed for table " << tbl_ident_.ToString();
    }
    return gc_err;
}

std::pair<DataPage, KvError> WriteTask::LoadDataPage(PageId page_id)
{
    return ::eloqstore::LoadDataPage(
        cow_meta_.mapper_->GetMapping(),
        page_id,
        UseLeafCache(cow_meta_.data_stream_ != nullptr));
}

std::pair<DataPage, KvError> WriteTask::LoadDataPageForUpdate(PageId page_id)
{
    return ::eloqstore::LoadDataPageForUpdate(
        cow_meta_.mapper_->GetMapping(),
        page_id,
        UseLeafCache(cow_meta_.data_stream_ != nullptr));
}

std::pair<OverflowPage, KvError> WriteTask::LoadOverflowPage(PageId page_id)
{
    return ::eloqstore::LoadOverflowPage(
        tbl_ident_, page_id, ToFilePage(page_id));
}

}  // namespace eloqstore
