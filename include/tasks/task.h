#pragma once

#include <boost/context/continuation.hpp>
#include <functional>
#include <string>
#include <string_view>
#include <utility>

#include "comparator.h"
#include "compression.h"
#include "error.h"
#include "storage/data_page.h"
#include "types.h"

namespace eloqstore
{
class KvRequest;
class KvTask;
class PageManager;
class AsyncIoManager;
class IoStringBuffer;
struct KvOptions;
class TaskManager;
class PagesPool;
class MappingSnapshot;
class Shard;
class EloqStore;

inline EloqStore *eloq_store;
inline thread_local Shard *shard;
/** @return The task running on this thread's worker shard (Shard::running_). */
KvTask *ThdTask();
/**
 * @return The data store shard the running task works for
 * (Shard::running_ds_shard_id_); kUnsetDsShard outside a task.
 */
DsShardId ThdDsShard();
/**
 * @return The term of the running task's data store shard
 * (Shard::running_term_); 0 in local mode and outside a task.
 */
uint64_t ThdTerm();
AsyncIoManager *IoMgr();
const KvOptions *Options();
const Comparator *Comp();

// Cooperative time-budgeted yield for any long-running task loop (compaction,
// file GC, manifest replay, large scans, ...). Yields the running task to the
// low-priority queue once it has held the worker thread past
// eloqstore_yield_budget_us since its last resume, so no single uninterrupted
// segment stalls foreground serving. The check reads the clock (one rdtsc +
// divide); call it every iteration in loops whose body is a syscall / IO, but
// in very cheap loop bodies poll it once every N iterations to amortize the
// read.
void MaybeYield();

/**
 * @brief Like MaybeYield(), for a long piece of work that clients may be
 * waiting for, such as opening a partition: the slices are longer, and the task
 * goes on in the next round instead of behind the background work.
 */
void MaybeYieldToNextRound();

enum class TaskStatus : uint8_t
{
    Idle = 0,
    Ongoing,
    Blocked,
    BlockedIO,
    Finished
};

enum struct TaskType
{
    Read = 0,
    Scan,
    EvictFile,
    Prewarm,
    ListObject,
    ListStandbyPartition,
    AttachShard,
    DetachShard,
    BatchWrite,
    Reopen,
    BackgroundWrite
};

std::pair<Page, KvError> LoadPage(const TableIdent &tbl_id,
                                  FilePageId file_page_id);
std::pair<DataPage, KvError> LoadDataPageStorage(const TableIdent &tbl_id,
                                                 PageId page_id,
                                                 FilePageId file_page_id);
// Read a data page, going through the shared in-memory cache when
// KvOptions::enable_data_page_cache is on. Falls back to LoadDataPageStorage()
// otherwise. The returned DataPage is read-only when the cache hit path is
// taken: callers that need to mutate the page buffer must use
// LoadDataPageForUpdate() instead.
std::pair<DataPage, KvError> LoadDataPage(MappingSnapshot *mapping,
                                          PageId page_id,
                                          bool use_cache);
/**
 * @brief Whether the leaves of a partition go through the page cache.
 * @param separated Whether the partition is in the separated layout. Its
 * leaves are key pages, which are always cached, whatever
 * KvOptions::enable_data_page_cache says: a batch write decides everything
 * from them.
 * @return true if LoadDataPage and LoadDataPageForUpdate should use the cache.
 */
bool UseLeafCache(bool separated);
// Read a data page into a fresh, owned buffer that the caller may mutate.
// Equivalent to LoadDataPageStorage() when the cache is off; on a cache hit,
// copies the cached content out so the caller still owns a private buffer
// without re-reading from storage.
std::pair<DataPage, KvError> LoadDataPageForUpdate(MappingSnapshot *mapping,
                                                   PageId page_id,
                                                   bool use_cache);
std::pair<OverflowPage, KvError> LoadOverflowPage(const TableIdent &tbl_id,
                                                  PageId page_id,
                                                  FilePageId file_page_id);

/**
 * @brief Get overflow value.
 * @param tbl_id The table partition identifier.
 * @param mapping The mapping snapshot of this table partition.
 * @param encoded_ptrs The encoded overflow pointers.
 * @param[out] value Output string to receive the assembled overflow value.
 */
KvError GetOverflowValue(const TableIdent &tbl_id,
                         const MappingSnapshot *mapping,
                         std::string_view encoded_ptrs,
                         std::string &value);

class GlobalRegisteredMemory;

/**
 * @brief Read a large value stored in segment files into an IoStringBuffer.
 *
 * Segments are allocated from @p global_mem and appended to @p large_value
 * one per K. The metadata trailer (if any) is parsed but not surfaced here -
 * the caller should call DecodeLargeValueHeader / DecodeLargeValueContent
 * separately if metadata is needed.
 *
 * @param tbl_id The table partition identifier.
 * @param seg_mapping The segment mapping snapshot.
 * @param encoded_content The encoded large value content from the data page.
 * @param large_value Output IoStringBuffer to receive the segments.
 * @param global_mem The global registered memory for segment allocation.
 * @param reg_mem_index_base The io_uring buffer index base for global memory.
 * @param yield Called while no segment is free, to give the thread to other
 * tasks. It must leave the calling task on a ready queue
 * (KvTask::YieldToLowPQ): KvTask::Yield alone switches away and nothing
 * resumes the task.
 */
KvError GetLargeValue(const TableIdent &tbl_id,
                      const MappingSnapshot *seg_mapping,
                      std::string_view encoded_content,
                      IoStringBuffer &large_value,
                      GlobalRegisteredMemory *global_mem,
                      uint16_t reg_mem_index_base,
                      std::function<void()> yield);

/**
 * @brief Read a large value stored in segment files into contiguous pinned
 * memory (KV Cache mode).
 *
 * @param tbl_id The table partition identifier.
 * @param seg_mapping The segment mapping snapshot.
 * @param encoded_content The encoded large value content from the data page.
 * @param dst Pinned memory base where the value is written. Must lie within
 *   a single chunk registered with this shard's io_uring; resolved to a
 *   buffer index via IouringMgr::BufIndexForAddress once and reused for all
 *   segments.
 * @param dst_size Capacity at @p dst. Must satisfy
 *   `(K - 1) * segment_size + 4096 <= dst_size <= K * segment_size`. The final
 *   segment is read with `dst_size - (K - 1) * segment_size` bytes.
 * @param io_mgr The IO manager that owns the io_uring and the buf-index
 *   resolution for the pinned chunks.
 */
KvError GetLargeValueContiguous(const TableIdent &tbl_id,
                                const MappingSnapshot *seg_mapping,
                                std::string_view encoded_content,
                                char *dst,
                                size_t dst_size,
                                AsyncIoManager *io_mgr);

/**
 * @brief Resolve the iterator's entry into @p value as either an inline value
 * or the metadata trailer.
 *
 * - Non-large entry: writes the decoded inline / overflow / compressed bytes.
 * - Large entry: writes the metadata blob (empty if the entry carries no
 *   metadata trailer). The segment bytes are not touched -- the caller invokes
 *   GetLargeValue or GetLargeValueContiguous separately when they need the
 *   value's payload.
 *
 * Asserting `mapping` and `compression` are used directly here (for overflow
 * resolution and compression respectively); no other plumbing is hidden in
 * delegation.
 */
KvError ResolveValueOrMetadata(const TableIdent &tbl_id,
                               MappingSnapshot *mapping,
                               DataPageIter &iter,
                               std::string &value,
                               const compression::DictCompression *compression,
                               bool extract_metadata = true,
                               bool separated = false);
/**
 * @brief Read the value that a key-page pointer names from the partition's
 * data stream (separated layout).
 *
 * Reads the data page at the pointer's position, finds the key in it, and
 * for an overflow entry also reads the continuation pages that follow,
 * checking that each of them names that data page.
 *
 * @param tbl_id The table partition identifier.
 * @param key Key of the entry.
 * @param encoded_ptr Value bytes of the key-page entry: an encoded
 * ValuePointer.
 * @param[out] value The value, decompressed.
 * @param compression Dictionary of the partition, for dictionary-compressed
 * values.
 * @param head_page The data page at the pointer's position, if the caller
 * has read it already (a scan reads the pages of several entries together);
 * null to read it here.
 * @return KvError::Corrupted if the pointer or the pages it names do not hold
 * the entry; otherwise the error of the read, or KvError::NoError.
 */
KvError ReadPointedValue(const TableIdent &tbl_id,
                         std::string_view key,
                         std::string_view encoded_ptr,
                         std::string &value,
                         const compression::DictCompression *compression,
                         const char *head_page = nullptr);
/**
 * @brief Decode overflow pointers.
 * @param encoded The encoded overflow pointers.
 * @param pointers The buffer to store the decoded overflow pointers.
 * @return The number of decoded overflow pointers.
 */
uint8_t DecodeOverflowPointers(
    std::string_view encoded,
    std::span<PageId, max_overflow_pointers> pointers);
uint8_t DecodeOverflowPointers(
    std::string_view encoded,
    std::span<FilePageId, max_overflow_pointers> pointers,
    const MappingSnapshot *mapping);

using boost::context::continuation;
class KvTask
{
public:
    virtual ~KvTask() = default;
    virtual TaskType Type() const = 0;
    virtual void Abort() {};
    bool ReadOnly() const
    {
        return Type() < TaskType::BatchWrite;
    }
    /**
     * @brief Background tasks' page reads are charged against the background
     * sub-budget of the read IO budget (docs/design/io_qos.md M2), so they
     * cannot crowd out foreground point reads at the device. Deliberately
     * not derived from ReadOnly(): EvictFile and Prewarm are read-only but
     * background.
     */
    bool IsBackground() const
    {
        switch (Type())
        {
        case TaskType::BatchWrite:
        case TaskType::BackgroundWrite:
        case TaskType::EvictFile:
        case TaskType::Prewarm:
            return true;
        default:
            return false;
        }
    }
    void Yield();
    void YieldToLowPQ();
    /**
     * @brief Lets the other tasks and the worker's other work run, and goes on
     * in the next round. A background task may go on in the same round if that
     * has time left.
     */
    void YieldToNextRound();
    /**
     * @brief Re-schedules the task to run. Note: the resumed task does not run
     * in place.
     *
     */
    void Resume();

    int WaitIoResult();
    void WaitIo();
    void FinishIo();

    uint32_t inflight_io_{0};
    int io_res_{0};
    uint32_t io_flags_{0};
    KvError result_err_{KvError::NoError};
    // Rate-budget waiter handshake (RateBudget::Acquire / RefillAndWake):
    // the acquisition cost is recorded here at enqueue so the waker can
    // peek the FIFO head and charge on its behalf before waking it.
    uint32_t rate_wait_ops_{0};
    uint64_t rate_wait_bytes_{0};
    // Loop-time (us) when this task's latest page-read CQE was reaped;
    // stage-timing instrumentation only (ELOQ_IO_STATS=1).
    uint64_t op_cqe_us_{0};
    // Stage-timing (ELOQ_IO_STATS=1): when this task began executing its
    // read; consumed (zeroed) by the first instrumented page read.
    uint64_t op_start_us_{0};

    TaskStatus status_{TaskStatus::Idle};
    KvRequest *req_{nullptr};
    continuation coro_;
    KvTask *next_{nullptr};
    /**
     * The data store shard this task works for: the one its request named.
     * Set when the task starts (Shard::StartTask) and recorded on the worker
     * shard at every switch to the task (Shard::running_ds_shard_id_).
     */
    DsShardId ds_shard_id_{kUnsetDsShard};
    /**
     * The term of that shard, read once from the store's shard table when the
     * task starts; fixed while the shard stays attached. Recorded as
     * Shard::running_term_, which AsyncIoManager::ProcessTerm returns.
     */
    uint64_t term_{0};
};

class WaitingZone
{
public:
    WaitingZone() = default;
    void Wait(KvTask *task);
    void WakeOne();
    /**
     * @brief Wake up to n waiters in FIFO order.
     * @return The number actually woken (< n when the zone drains), so the
     * caller can forward unused wake credits to another zone.
     */
    size_t WakeN(size_t n);
    void WakeAll();
    bool Empty() const;
    /**
     * @brief The next waiter in FIFO order without waking it, or nullptr.
     * Lets a waker peek the head's recorded cost and debit on its behalf
     * before waking (see RateBudget::RefillAndWake).
     */
    KvTask *Head() const
    {
        return head_;
    }

private:
    void PushBack(KvTask *task);
    KvTask *PopFront();

    KvTask *head_{nullptr}, *tail_{nullptr};
};

class WaitingSeat
{
public:
    void Wait(KvTask *task);
    void Wake();

private:
    KvTask *task_{nullptr};
};

class Mutex
{
public:
    void Lock();
    void Unlock();

private:
    bool locked_{false};
    WaitingZone waiting_;
};
}  // namespace eloqstore
