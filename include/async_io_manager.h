#pragma once

#include <glog/logging.h>
#include <liburing.h>
#include <sys/types.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <functional>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/node_hash_set.h"

// https://github.com/cameron314/concurrentqueue/issues/280
#undef BLOCK_SIZE

#include "concurrentqueue/concurrentqueue.h"
#include "direct_io_buffer.h"
#include "error.h"
#include "storage/mem_cached_page.h"
#include "storage/object_store.h"
#include "tasks/prewarm_task.h"
#include "tasks/task.h"
#include "types.h"
#include "write_pace.h"

namespace eloqstore
{
struct KeyLogPart;
class WriteReq;
class WriteTask;
class MemCachedPage;
class GlobalRegisteredMemory;
class CloudStorageService;
class Shard;

class ManifestFile
{
public:
    virtual ~ManifestFile() = default;
    virtual KvError Read(char *dst, size_t n) = 0;
    virtual KvError SkipPadding(size_t n) = 0;
};

/**
 * @brief Who pays for an IO in the RateBudget.
 */
enum class RateClass : uint8_t
{
    /** Reads of clients. */
    Foreground = 0,
    /** All write-path IO, fdatasync included. */
    Background,
    /** Reads of background tasks: garbage collection, compaction, batch
     * writes, prewarm. */
    BackgroundRead,
};

/**
 * @brief Per-shard device rate budget (docs/design/io_qos.md M4): a shard's
 * part of the rate limit that all shards share.
 *
 * Two token buckets — device operations and bytes — refilled lazily from
 * the shard clock once per event-loop iteration (RefillAndWake, called
 * from IouringMgr::Submit) and spent at the same entry points as the page
 * IO paths. Admission uses debt semantics: a task waits until the
 * balances are positive, then subtracts its full cost, letting a balance
 * go negative. The long-run rate therefore equals the refill rate
 * exactly, and a single IO costlier than the bucket capacity (a 1MB
 * merged write against a small bytes bucket) admits without deadlock —
 * it just drives the balance into debt that subsequent refills pay off
 * before the next admission.
 *
 * The budget is PARTITIONED by class, not shared: background buckets are
 * charged by all write-path IO and refill at the part of the rate that
 * writes may use (rate_bg_ratio percent, or disk_write_limit_mbps);
 * foreground buckets refill at the rest and are charged only by
 * foreground IO. A shared balance was tried
 * first and rejected: one large background debit (a merged write charged at
 * the device's accounting granularity) drove the common balance negative and
 * stalled every foreground read behind the write's debt for ~0.5 ms per MB
 * (measured 2026-07-21, storm p99 1.0 ms shared vs 0.4 ms partitioned).
 * Partitioning alone would waste idle-background headroom; ASYMMETRIC
 * borrowing repairs that: FOREGROUND ONLY may admit on background's
 * balance, and only while background has no waiters and a positive
 * balance; the debit lands on background (see CanAdmit). With background
 * idle, foreground runs at the full configured rate; the moment
 * background demand appears, lending stops and background resumes at
 * worst one IO-cost below zero. Background never borrows — foreground's
 * share is a guarantee against background, and symmetric borrowing
 * measurably collapsed that guarantee (see CanAdmit).
 *
 * Writes have their buckets, their waiters and their pace per disk. A disk
 * that gets more writes than it can take holds up its reads, however little
 * the others write, so a limit on the sum does not protect it. Each shard has
 * a fixed share of every disk's limit, in proportion to the partitions it has
 * there, so the shards keep a disk's limit without knowing of each other.
 *
 * Reads of background tasks have buckets of their own, without a rate of
 * their own: they get what foreground leaves of its share, that is, the
 * refill that finds the foreground bucket full. One garbage collection read
 * costs more than a whole foreground bucket holds; its debt stays in the
 * background read buckets, so no foreground read waits for it, and the total
 * stays within the rate. While background reads wait or are in debt they get
 * at least kBgReadMinPct percent of the foreground's refill, so that a
 * foreground that uses its whole share cannot stop garbage collection.
 *
 * Within their share of a disk writes keep the pace that the checkpoints set
 * (WritePace). What they do not use of the share goes to the foreground, so
 * the classes together always get the whole rate.
 *
 * There is deliberately no Release(): a rate budget meters issuance per
 * second, not occupancy. A token is consumed by sending the IO, and how
 * fast the device completes it is irrelevant — refunding on completion
 * would collapse the rate limit into a mere concurrency ceiling. (The
 * occupancy role belongs to the max_inflight_io window, which does pair
 * AcquireIoWindow with a completion-time ReleaseIoWindow.)
 * Wake-ups are refill-driven, never completion-driven: spent tokens are
 * gone, time is the only credit source, so waiter progress depends only
 * on the shard loop running. Each refill runs peek-and-grant per class
 * (GrantWaiters): the waker charges the FIFO head's recorded cost on its
 * behalf before waking it, so wake counts are exact even with
 * heterogeneous costs and woken tasks never re-queue.
 *
 * Balances are stored scaled by kScale (1 token = kScale units) so refill
 * arithmetic (rate/sec x elapsed microseconds) stays in integers.
 */
class RateBudget
{
public:
    /** The limits that all shards share. */
    struct Limits
    {
        uint64_t ops_{0};    ///< Operations per second of a disk; 0 for none.
        uint64_t bytes_{0};  ///< Bytes per second of a disk; 0 for none.
        /** Percentage of both that writes get, without write_bytes_. */
        uint32_t write_pct_{25};
        /** Bytes per second that may be written to a disk; 0 for write_pct_. */
        uint64_t write_bytes_{0};
        /** Bytes written per operation that the writes are charged. */
        uint32_t write_unit_{4096};
        /** Capacity of the buckets, in milliseconds of refill. */
        uint32_t burst_ms_{2};
    };

    /** A shard's part of something that all shards share. */
    struct Share
    {
        uint32_t part_{0};   ///< This shard's part.
        uint32_t total_{0};  ///< The parts of all shards together.
    };

    /**
     * @param disks The number of disks.
     */
    explicit RateBudget(size_t disks = 1) : disks_(std::max<size_t>(disks, 1))
    {
    }

    /**
     * @brief Sets the limits, of which this shard gets its shares, at first
     * all of them.
     * @param limits The limits.
     */
    void SetLimits(const Limits &limits);
    /**
     * @brief Sets this shard's share of the limits. Can be called from any
     * thread; the next refill applies it.
     * @param share The share; its part is at least 1. It is also the shard's
     * share of what may be written to each disk, unless SetWriteShare() was
     * called for the disk.
     */
    void SetShare(Share share);
    /**
     * @brief Sets this shard's share of what may be written to one disk. Can
     * be called from any thread; the next refill applies it.
     * @param disk The disk.
     * @param share The share; its part is at least 1.
     */
    void SetWriteShare(size_t disk, Share share);
    /** @brief Whether there is any limit. */
    bool Enabled() const
    {
        return limits_.ops_ != 0 || limits_.bytes_ != 0 ||
               limits_.write_bytes_ != 0;
    }
    /**
     * @brief Waits until the running task may send an IO, and charges it.
     * @param ops Its cost in operations.
     * @param bytes Its cost in bytes.
     * @param io_class Who pays for it.
     * @param disk The disk; only matters for writes.
     */
    void Acquire(uint32_t ops,
                 uint64_t bytes,
                 RateClass io_class,
                 size_t disk = 0);
    /**
     * @brief Credits all buckets with the time since the last call and lets
     * those go on that can.
     * @param now_us The time.
     */
    void RefillAndWake(uint64_t now_us);

    /**
     * @brief The pace of the shard's writes to a disk, to announce checkpoints
     * to.
     * @param disk The disk.
     * @return The object; lives as long as this one.
     */
    WritePace &Pace(size_t disk = 0)
    {
        return disks_[disk].pace_;
    }
    /** @brief The number of disks. */
    size_t Disks() const
    {
        return disks_.size();
    }

    /**
     * @brief The part of their share of the rate that writes may use now, over
     * all disks. Can be called from any thread.
     * @return More than 0, at most 1.
     */
    double AppliedPace() const
    {
        return applied_pace_.load(std::memory_order_relaxed);
    }

    /**
     * @brief Admission test with asymmetric borrow-when-idle.
     *
     * A class is admissible on its own positive balances; foreground
     * additionally on those of the writes to a disk that NO write waits for
     * (the instant its demand appears, lending stops) and that has a positive
     * balance (surplus is lent, debt is never transferred). The borrow debit
     * lands on that disk's buckets, so its refill repays the loan and it
     * restarts at worst one IO-cost below zero. The other classes never
     * borrow.
     *
     * @param io_class The class requesting admission.
     * @param disk The disk; only matters for writes.
     * @return True if an acquisition of this class may proceed now.
     */
    bool CanAdmit(RateClass io_class, size_t disk = 0) const;

    /**
     * Percentage of the foreground's refill that background reads get while
     * they need it, whatever foreground uses.
     */
    static constexpr uint32_t kBgReadMinPct = 10;

    /** The largest part of a limit that writes can get, for the foreground to
     * always have some. */
    static constexpr double kMaxWritePart = 0.99;

    IoQosStats::Rate Stats() const
    {
        return {blocked_count_.load(std::memory_order_relaxed),
                blocked_us_.load(std::memory_order_relaxed),
                admitted_ops_.load(std::memory_order_relaxed),
                admitted_bytes_.load(std::memory_order_relaxed),
                borrowed_ops_.load(std::memory_order_relaxed)};
    }
    IoQosStats::Rate BgStats() const
    {
        return {bg_blocked_count_.load(std::memory_order_relaxed),
                bg_blocked_us_.load(std::memory_order_relaxed),
                bg_admitted_ops_.load(std::memory_order_relaxed),
                bg_admitted_bytes_.load(std::memory_order_relaxed),
                0};
    }
    /** @brief The counters of the reads of background tasks. */
    IoQosStats::Rate BgReadStats() const
    {
        return {bg_read_blocked_count_.load(std::memory_order_relaxed),
                bg_read_blocked_us_.load(std::memory_order_relaxed),
                bg_read_admitted_ops_.load(std::memory_order_relaxed),
                bg_read_admitted_bytes_.load(std::memory_order_relaxed),
                0};
    }

private:
    static constexpr int64_t kScale = 1'000'000;

    /** The shard's writes to one disk. */
    struct DiskWrites
    {
        /** See SetWriteShare(), as a packed Share; 0 if not called yet. */
        std::atomic<uint64_t> share_{0};
        uint64_t applied_share_{0};  ///< The share that the rates are for.
        // Per second, 0 for no limit: what the shard may write at the full
        // pace, and at the pace that is applied now.
        uint64_t full_ops_{0};
        uint64_t full_bytes_{0};
        uint64_t ops_rate_{0};
        uint64_t bytes_rate_{0};
        // Scaled balances (1 token = kScale units); may go negative (debt).
        int64_t ops_bal_{0};
        int64_t bytes_bal_{0};
        uint64_t written_ops_{0};    ///< Admitted so far.
        uint64_t written_bytes_{0};  ///< The same in bytes.
        WritePace pace_;
        WaitingZone waiting_;

        /** @brief Whether the balances are positive. */
        bool Positive() const
        {
            return (ops_rate_ == 0 || ops_bal_ > 0) &&
                   (bytes_rate_ == 0 || bytes_bal_ > 0);
        }
        /**
         * @brief Takes the cost of an IO from the balances of the limited
         * dimensions. The others are never refilled, so they would run down
         * for ever.
         */
        void Debit(int64_t ops_cost, int64_t bytes_cost)
        {
            ops_bal_ -= ops_rate_ != 0 ? ops_cost : 0;
            bytes_bal_ -= bytes_rate_ != 0 ? bytes_cost : 0;
        }
    };

    /**
     * @brief Sets what the shard gets of the limits from its shares. The
     * balances stay: the next refill caps them at the new capacity.
     */
    void ApplyShares();
    /**
     * @brief Sets the rates of the classes from their shares and the pace of
     * the writes to each disk.
     */
    void ApplyPace();
    /**
     * @brief Takes new shares, if there are any, and lets each disk's pace
     * take its next step if it is due.
     * @param now_us The time.
     */
    void UpdateRates(uint64_t now_us);

    /**
     * @brief Whether the balances of a class of reads are all positive.
     */
    bool Positive(RateClass io_class) const;
    /**
     * @brief The disk whose writes lend to the foreground now (CanAdmit()).
     * @return Its writes; nullptr if none can.
     */
    const DiskWrites *Lender() const;
    /**
     * @brief Splits a refill of the foreground's share between the
     * foreground bucket and the background read bucket of one dimension.
     *
     * @param[in,out] fg_bal Balance of the foreground bucket; filled first.
     * @param[in,out] bg_read_bal Balance of the background read bucket; gets
     * what does not fit into the foreground's, and at least kBgReadMinPct
     * percent of the refill while it needs it.
     * @param rate The foreground's rate of the dimension; 0 if disabled.
     * @param elapsed_us The time to refill for.
     */
    void RefillReads(int64_t &fg_bal,
                     int64_t &bg_read_bal,
                     uint64_t rate,
                     uint64_t elapsed_us);
    /**
     * @brief The waiting tasks of a class, for writes those of one disk.
     */
    WaitingZone &Zone(RateClass io_class, size_t disk);
    /**
     * @brief Charge @p ops / @p bytes to the granting balances (own, or
     * the lender's when borrowing) and update the class's counters. Debt
     * semantics: balances may go negative.
     */
    void Charge(uint32_t ops, uint64_t bytes, RateClass io_class, size_t disk);
    /**
     * @brief Peek-and-grant admission for the class's FIFO: while the
     * class is admissible, charge the head waiter's recorded cost
     * (KvTask::rate_wait_ops_/bytes_) on its behalf, then wake it. Exact
     * wake counts for heterogeneous costs; the woken task's Acquire tail
     * does nothing — this is the only waker of the rate zones, so a wake
     * means the charge already happened.
     */
    void GrantWaiters(RateClass io_class, size_t disk = 0);

    Limits limits_;
    /** See SetShare(), as a packed Share. */
    std::atomic<uint64_t> share_{(uint64_t{1} << 32) | 1};
    uint64_t applied_share_{0};  ///< The share that the rates are for.
    /** Per second, what the foreground has if writes use their whole share. */
    uint64_t fg_ops_share_{0};
    uint64_t fg_bytes_share_{0};           ///< The same in bytes.
    std::atomic<double> applied_pace_{1};  ///< See AppliedPace().
    /** The writes to each disk; never grows. */
    std::vector<DiskWrites> disks_;
    // The foreground's rates per second; 0 disables that bucket.
    uint64_t fg_ops_rate_{0};
    uint64_t fg_bytes_rate_{0};
    uint64_t burst_us_{0};        // bucket capacity, microseconds of refill
    uint64_t last_refill_us_{0};  // 0 = first refill pending
    // Scaled balances (1 token = kScale units); may go negative (debt).
    int64_t fg_ops_bal_{0};
    int64_t fg_bytes_bal_{0};
    // Refilled from the foreground's rates, see RefillReads.
    int64_t bg_read_ops_bal_{0};
    int64_t bg_read_bytes_bal_{0};
    // Observability only; admission reads nothing but rates and balances.
    // Atomic (relaxed) because IoQosStats is sampled from other threads
    // while the shard runs (see the concurrent-sampling test); the shard
    // thread is the only writer.
    std::atomic<uint64_t> blocked_count_{0};
    std::atomic<uint64_t> blocked_us_{0};
    std::atomic<uint64_t> admitted_ops_{0};
    std::atomic<uint64_t> admitted_bytes_{0};
    std::atomic<uint64_t> bg_blocked_count_{0};
    std::atomic<uint64_t> bg_blocked_us_{0};
    std::atomic<uint64_t> bg_admitted_ops_{0};
    std::atomic<uint64_t> bg_admitted_bytes_{0};
    std::atomic<uint64_t> bg_read_blocked_count_{0};
    std::atomic<uint64_t> bg_read_blocked_us_{0};
    std::atomic<uint64_t> bg_read_admitted_ops_{0};
    std::atomic<uint64_t> bg_read_admitted_bytes_{0};
    // Ops admitted from the writes' surplus (borrow-when-idle).
    std::atomic<uint64_t> borrowed_ops_{0};
    WaitingZone waiting_;          // foreground waiters
    WaitingZone bg_read_waiting_;  // background read waiters
};

using ManifestFilePtr = std::unique_ptr<ManifestFile>;

// TODO(zhanghao): consider using inheritance instead of variant
using VarPage =
    std::variant<MemCachedPage::Handle, DataPage, OverflowPage, Page>;
char *VarPagePtr(const VarPage &page);
enum class VarPageType : uint8_t
{
    MemCachedPage = 0,
    DataPage,
    OverflowPage,
    Page
};

class EloqStore;

class AsyncIoManager
{
public:
    explicit AsyncIoManager(const KvOptions *opts) : options_(opts)
    {
        if (options_ != nullptr)
        {
            DirectIoBuffer::UpdateDefaultReserve(options_->DataFileSize());
        }
    };
    virtual ~AsyncIoManager() = default;
    static std::unique_ptr<AsyncIoManager> Instance(const EloqStore *store,
                                                    uint32_t fd_limit);

    /** These methods are provided for worker thread. */
    virtual KvError Init(Shard *shard) = 0;
    virtual bool IsIdle();
    virtual void Stop()
    {
    }
    virtual void NotifyStoreStopping()
    {
        store_stopping_.store(true, std::memory_order_release);
    }
    bool IsStoreStopping() const
    {
        return store_stopping_.load(std::memory_order_acquire);
    }
    /**
     * @brief Top-of-round kernel entry: refill the device rate budget (its
     * only wake source) and drive io_uring submission / task_work.
     */
    virtual void Submit() = 0;
    virtual void PollComplete() = 0;
    /**
     * @brief End-of-round flush: push SQEs prepared by ExecuteReadyTasks to
     * the kernel in the same round instead of leaving them for the next
     * round's Submit.
     *
     * Splitting this out of Submit keeps the rate-budget refill at exactly
     * one per round while removing the round-boundary delay between
     * preparing an IO and issuing it — which in module mode (an embedding
     * runtime driving Process/HasTask) is a full external scheduling
     * quantum of dead device time per IO hop. No-op when the round prepared
     * nothing.
     */
    virtual void FlushSubmit()
    {
    }
    virtual bool NeedPrewarm() const
    {
        return false;
    }
    virtual void InitBackgroundJob()
    {
    }
    virtual KvError RestoreStartupState()
    {
        return KvError::NoError;
    }
    virtual void RunPrewarm() {};

    /** These methods are provided for kv task. */
    virtual std::pair<Page, KvError> ReadPage(const TableIdent &tbl_id,
                                              FilePageId fp_id,
                                              Page page) = 0;
    virtual KvError ReadPages(const TableIdent &tbl_id,
                              std::span<FilePageId> page_ids,
                              std::vector<Page> &pages) = 0;

    virtual KvError WritePage(const TableIdent &tbl_id,
                              VarPage page,
                              FilePageId file_page_id) = 0;

    /**
     * @brief Read consecutive pages of a partition's data stream into one
     * buffer (separated layout).
     *
     * The data stream is the sequence of pages of the partition's value
     * files. One request is issued for the run of pages inside one value
     * file; a range that crosses a file boundary is split there. Each page
     * is verified by its checksum.
     *
     * A run whose destination lies in the registered page pool, as the page
     * a point read reads its data page into does, is a fixed read. Any other
     * destination is read with a plain request.
     *
     * @param tbl_id The partition.
     * @param position Position in the data stream of the first page.
     * @param page_cnt Number of pages to read.
     * @param[out] dst Buffer for @p page_cnt pages, aligned for direct I/O.
     * @param verify_checksum Whether to verify each page's checksum. Data-page
     * GC passes false when it scans a file whose unwritten pages it must tell
     * from data pages by itself.
     * @return KvError::NoError; KvError::Corrupted if a page fails its
     * checksum; otherwise the error of the read.
     */
    virtual KvError ReadValuePages(const TableIdent &tbl_id,
                                   FilePageId position,
                                   uint32_t page_cnt,
                                   char *dst,
                                   bool verify_checksum = true)
    {
        (void) tbl_id;
        (void) position;
        (void) page_cnt;
        (void) dst;
        (void) verify_checksum;
        return KvError::InvalidArgs;
    }

    /** A run of consecutive pages of a partition's data stream. */
    struct ValuePageRange
    {
        FilePageId position_{0};  ///< Position of the first page.
        uint32_t page_cnt_{0};    ///< Number of pages.
    };

    /**
     * @brief Read several runs of pages of a partition's data stream into
     * one buffer, with all the requests in flight together (separated
     * layout). A scan uses it for the data pages its next entries point to.
     *
     * The pages of the runs are stored one after the other in @p dst, in the
     * order of @p ranges. As in ReadValuePages there is one request per run
     * of pages inside one value file, and every page is verified by its
     * checksum.
     *
     * @param tbl_id The partition.
     * @param ranges The runs to read.
     * @param[out] dst Buffer for all the pages, aligned for direct I/O.
     * @return KvError::NoError; KvError::Corrupted if a page fails its
     * checksum; otherwise the error of a read.
     */
    virtual KvError ReadValueRanges(const TableIdent &tbl_id,
                                    std::span<const ValuePageRange> ranges,
                                    char *dst)
    {
        // Without a way to issue them together: one run after the other.
        const uint32_t page_size = options_->data_page_size;
        for (const ValuePageRange &range : ranges)
        {
            KvError err =
                ReadValuePages(tbl_id, range.position_, range.page_cnt_, dst);
            if (err != KvError::NoError)
            {
                return err;
            }
            dst += static_cast<size_t>(range.page_cnt_) * page_size;
        }
        return KvError::NoError;
    }

    /**
     * @brief Write one page of a partition's data stream (separated layout)
     * without aggregation. The write is asynchronous, like WritePage.
     * @param tbl_id The partition.
     * @param page The page to write; kept alive until the write completes.
     * @param position Position of the page in the data stream.
     * @return KvError::NoError if the write was submitted.
     */
    virtual KvError WriteValuePage(const TableIdent &tbl_id,
                                   VarPage page,
                                   FilePageId position)
    {
        (void) tbl_id;
        (void) page;
        (void) position;
        return KvError::InvalidArgs;
    }

    virtual GlobalRegisteredMemory *GetGlobalRegisteredMemory() const
    {
        return nullptr;
    }
    virtual uint16_t GlobalRegMemIndexBase() const
    {
        return 0;
    }
    /**
     * @brief Resolve a pinned-memory address to its io_uring fixed-buffer
     * index. Returns UINT16_MAX when @p ptr is not within any registered
     * pinned chunk (the default for managers that do not support KV Cache
     * pinned mode).
     */
    virtual uint16_t BufIndexForAddress(const char *ptr) const
    {
        (void) ptr;
        return std::numeric_limits<uint16_t>::max();
    }

    /**
     * @brief Pinned chunk metadata: the chunk's [base, base+size) range and
     * its io_uring fixed-buffer index. Returned by PinnedChunkFor so the
     * caller can both index a fixed write and bounds-check additional
     * sub-ranges (e.g. the rounded-up K*segment_size tail) without a second
     * linear scan.
     */
    struct PinnedChunkInfo
    {
        const char *base;
        size_t size;
        uint16_t buf_index;
    };

    /**
     * @brief Locate the registered pinned chunk containing @p ptr and return
     * its full bounds + buf_index. Returns nullopt when @p ptr is not in any
     * registered chunk.
     */
    virtual std::optional<PinnedChunkInfo> PinnedChunkFor(const char *ptr) const
    {
        (void) ptr;
        return std::nullopt;
    }

    /**
     * @brief Acquire a `segment_size`-sized registered scratch slot, used
     * for the pinned-write tail fallback when the caller's pinned sub-range
     * doesn't extend to K*segment_size. Blocks (yields the coroutine) until
     * a slot is free. Returns nullptr when the pool isn't allocated (non-
     * pinned mode or `pinned_tail_scratch_slots == 0`).
     */
    virtual char *AcquireTailScratch(uint16_t &buf_index)
    {
        (void) buf_index;
        return nullptr;
    }
    virtual void ReleaseTailScratch(char *ptr)
    {
        (void) ptr;
    }
    /**
     * @brief Number of times `AcquireTailScratch` has been called since
     * BootstrapRing. Test-only observability for the pinned-write fast-vs-
     * fallback path; default zero for non-pinned-mode managers.
     */
    virtual size_t TailScratchAcquireCount() const
    {
        return 0;
    }

    /**
     * @brief Per-shard IO QoS statistics (in-flight page-IO budgets and
     * fdatasync accounting). Default zeros for managers without budgets
     * (MemStoreMgr). See docs/design/io_qos.md.
     */
    virtual IoQosStats GetIoQosStats() const
    {
        return {};
    }

    /**
     * @brief Sets this shard's shares of the disk rate limits. Can be called
     * from any thread. Does nothing in managers without budgets.
     * @param all Its share of all limits together (RateBudget::SetShare()).
     * @param writes Its share of what may be written to each disk
     * (RateBudget::SetWriteShare()); one for each store path.
     */
    virtual void SetDiskShares(RateBudget::Share all,
                               const std::vector<RateBudget::Share> &writes)
    {
        (void) all;
        (void) writes;
    }

    /**
     * @brief Hands out the paces of this shard's writes to each disk, to
     * announce checkpoints to. There are none in managers without budgets.
     * @param call Called for each; can use it from any thread.
     */
    virtual void ForEachPace(const std::function<void(WritePace &)> &call)
    {
        (void) call;
    }

    /**
     * @brief The disk that holds a partition.
     * @param tbl_id The partition.
     * @return Its index in KvOptions::store_path; 0 without any.
     */
    size_t DiskOf(const TableIdent &tbl_id) const
    {
        return options_ == nullptr || options_->store_path_lut.empty()
                   ? 0
                   : tbl_id.StorePathIndex(options_->store_path.size(),
                                           options_->store_path_lut);
    }

    /**
     * @brief How much this shard has written to a disk. Only for the shard's
     * thread.
     * @param disk The disk (DiskOf()).
     * @return Bytes of data files, value files and segment files; 0 in managers
     * without files.
     */
    virtual uint64_t WrittenBytes(size_t disk) const
    {
        (void) disk;
        return 0;
    }

    /**
     * @brief Read K segments into pre-registered buffers.
     *
     * Every segment except possibly the last reads `segment_size` bytes.
     * The last segment (`segment_ids.back()`) reads `tail_size` bytes when
     * @p tail_size is non-zero; otherwise it also reads `segment_size`.
     * Only the tail may be partial -- the design contract guarantees that
     * non-tail segments in a value are always full.
     *
     * @param tail_size 0 (default) means "all segments read segment_size"
     *   -- preserves existing behavior for callers that don't need partial
     *   reads. When non-zero, must be 4 KiB aligned and `<= segment_size`.
     */
    virtual KvError ReadSegments(const TableIdent &tbl_id,
                                 std::span<const FilePageId> segment_ids,
                                 std::span<char *> dst_ptrs,
                                 std::span<const uint16_t> buf_indices,
                                 uint32_t tail_size = 0)
    {
        (void) tbl_id;
        (void) segment_ids;
        (void) dst_ptrs;
        (void) buf_indices;
        (void) tail_size;
        return KvError::InvalidArgs;
    }
    virtual KvError WriteSegments(const TableIdent &tbl_id,
                                  std::span<const FilePageId> segment_ids,
                                  std::span<const char *> src_ptrs,
                                  std::span<const uint16_t> buf_indices)
    {
        (void) tbl_id;
        (void) segment_ids;
        (void) src_ptrs;
        (void) buf_indices;
        return KvError::InvalidArgs;
    }

    virtual KvError SyncData(const TableIdent &tbl_id) = 0;
    virtual KvError AbortWrite(const TableIdent &tbl_id) = 0;

    virtual KvError AppendManifest(const TableIdent &tbl_id,
                                   std::string_view log,
                                   uint64_t offset) = 0;
    virtual KvError SwitchManifest(const TableIdent &tbl_id,
                                   std::string_view snapshot) = 0;
    virtual KvError CreateArchive(const TableIdent &tbl_id,
                                  std::string_view branch_name,
                                  uint64_t term,
                                  std::string_view snapshot,
                                  std::string_view tag) = 0;
    virtual KvError DeleteArchive(const TableIdent &tbl_id,
                                  std::string_view branch_name,
                                  uint64_t term,
                                  std::string_view tag) = 0;
    virtual KvError WriteBranchManifest(const TableIdent &tbl_id,
                                        std::string_view branch_name,
                                        uint64_t term,
                                        std::string_view snapshot) = 0;
    virtual KvError DeleteBranchFiles(const TableIdent &tbl_id,
                                      std::string_view branch_name,
                                      uint64_t term) = 0;
    virtual std::pair<ManifestFilePtr, KvError> GetManifest(
        const TableIdent &tbl_id) = 0;

    virtual KvError ReadFile(const TableIdent &tbl_id,
                             std::string_view filename,
                             DirectIoBuffer &content)
    {
        __builtin_unreachable();
    }

    /**
     * @brief Write a part of a partition's key log (docs/design/key_log.md)
     * and wait until it is durable. A file of the same name, left by a commit
     * that did not complete, is replaced.
     * @param tbl_id The partition.
     * @param number Number of the part. The name also carries the active
     * branch and the process term.
     * @param content The file's bytes, aligned in memory and in size.
     */
    virtual KvError WriteKeyLogPart(const TableIdent &tbl_id,
                                    uint64_t number,
                                    std::string_view content)
    {
        return KvError::InvalidArgs;
    }

    /**
     * @brief Read the parts of a partition's key log. They belong to the
     * active branch.
     * @param tbl_id The partition.
     * @param parts The parts, as the manifest lists them.
     * @param[out] contents The bytes of each part, in the same order.
     * @return ResourceMissing if a part does not exist. Never NotFound, which
     * would stand for a partition that does not exist.
     */
    virtual KvError ReadKeyLogParts(const TableIdent &tbl_id,
                                    const std::vector<KeyLogPart> &parts,
                                    std::vector<DirectIoBuffer> &contents)
    {
        return KvError::InvalidArgs;
    }

    virtual bool HasCloudBufferPool() const
    {
        return false;
    }
    virtual DirectIoBuffer AcquireCloudBuffer(KvTask *task)
    {
        (void) task;
        return {};
    }
    virtual void ReleaseCloudBuffer(DirectIoBuffer buffer)
    {
        (void) buffer;
    }
    /**
     * @brief Take cloud buffers for the upload states of a write task, all
     * of them in one step (cloud mode).
     *
     * Waits until that many are free and the upload states of the shard
     * stay within their share of the pool, which is the pool less
     * KvOptions::CloudBufferReserve. A task that waits here has taken none
     * of them yet.
     * @param task The task that waits.
     * @param[out] buffers One buffer per upload state.
     */
    virtual void AcquireUploadStateBuffers(KvTask *task,
                                           std::span<DirectIoBuffer> buffers)
    {
        (void) task;
        (void) buffers;
    }
    /**
     * @brief Give back a buffer taken with AcquireUploadStateBuffers. It may
     * have travelled with an upload in the meantime.
     * @param buffer The buffer.
     */
    virtual void ReleaseUploadStateBuffer(DirectIoBuffer buffer)
    {
        (void) buffer;
    }

    // Append-mode write buffer pool helpers (default no-op).
    virtual char *AcquireWriteBuffer(uint16_t &buf_index)
    {
        (void) buf_index;
        return nullptr;
    }
    virtual void ReleaseWriteBuffer(char *ptr, uint16_t buf_index)
    {
        (void) ptr;
        (void) buf_index;
    }
    virtual size_t WriteBufferSize() const
    {
        return 0;
    }
    virtual bool HasWriteBufferPool() const
    {
        return false;
    }
    /**
     * @brief Whether AcquireWriteBuffer would return without waiting.
     *
     * A write task that appends to two streams checks this before it asks
     * for a buffer: it must not wait for one while it holds a buffer it has
     * not submitted.
     */
    virtual bool HasFreeWriteBuffer() const
    {
        return true;
    }
    virtual bool WriteBufferUseFixed() const
    {
        return false;
    }
    virtual KvError SubmitMergedWrite(const TableIdent &tbl_id,
                                      TypedFileId file_id,
                                      uint64_t offset,
                                      char *buf_ptr,
                                      size_t bytes,
                                      uint16_t buf_index,
                                      std::vector<VarPage> &pages,
                                      std::vector<char *> &release_ptrs,
                                      std::vector<uint16_t> &release_indices,
                                      bool use_fixed)
    {
        (void) tbl_id;
        (void) file_id;
        (void) offset;
        (void) buf_ptr;
        (void) bytes;
        (void) buf_index;
        (void) pages;
        (void) release_ptrs;
        (void) release_indices;
        (void) use_fixed;
        return KvError::InvalidArgs;
    }
    /**
     * @brief Hook for cloud mode to capture file ranges before write submit.
     *
     * The TypedFileId tells the implementation whether the range belongs to a
     * data file, segment file, or manifest, so a single hook can route to the
     * right per-type upload buffer.
     */
    virtual void OnFileRangeWritePrepared(const TableIdent &tbl_id,
                                          TypedFileId file_id,
                                          std::string_view branch_name,
                                          uint64_t term,
                                          uint64_t offset,
                                          std::string_view data)
    {
        (void) tbl_id;
        (void) file_id;
        (void) branch_name;
        (void) term;
        (void) offset;
        (void) data;
    }
    /**
     * @brief Hook for cloud append mode: invoked when the current data or
     * segment file is sealed (the writer switched away from it).
     *
     * The TypedFileId carries the kind (data vs segment) and the on-disk id,
     * so cloud implementations can pick the right filename for upload.
     */
    virtual KvError OnDataFileSealed(const TableIdent &tbl_id,
                                     TypedFileId file_id)
    {
        (void) tbl_id;
        (void) file_id;
        return KvError::NoError;
    }
    /**
     * @brief Get the number of currently open file descriptors.
     * @return Number of open file descriptors, or 0 if not applicable.
     */
    virtual size_t GetOpenFileCount() const
    {
        return 0;  // Default implementation returns 0 for non-IouringMgr
                   // implementations
    }

    /**
     * @brief Get the file descriptor limit for this shard.
     * @return FD limit, or 0 if not applicable.
     */
    virtual size_t GetOpenFileLimit() const
    {
        return 0;  // Default implementation returns 0 for non-IouringMgr
                   // implementations
    }

    /**
     * @brief Get the current size of locally cached files in bytes.
     * @return Total size in bytes, or 0 if not applicable.
     */
    virtual size_t GetLocalSpaceUsed() const
    {
        return 0;  // Default implementation returns 0 for non-CloudStoreMgr
                   // implementations
    }

    /**
     * @brief Get the local space limit for this shard in bytes.
     * @return Local space limit in bytes, or 0 if not applicable.
     */
    virtual size_t GetLocalSpaceLimit() const
    {
        return 0;  // Default implementation returns 0 for non-CloudStoreMgr
                   // implementations
    }

    /**
     * @brief Drop a partition's manifest — delete it from local disk (and cloud
     *        storage in cloud mode). This does NOT check HasOtherFile, because
     *        it is called from the Drop path where data files are expected to
     *        still be present and will be cleaned by GC later. Only the
     *        partition owner's drop path may use this; reopen paths must use
     *        DropLocalManifest.
     */
    virtual KvError DropManifest(const TableIdent &tbl_id) = 0;

    /**
     * @brief Drop only the LOCAL manifest state for @p tbl_id (file, caches,
     *        space accounting) — never remote objects. Reopen and snapshot-
     *        install paths adopt remote state; they consume the cloud
     *        manifest and must not delete it, no matter what local cleanup
     *        they perform. Defaults to DropManifest, which is local-only in
     *        every backend except CloudStoreMgr (which overrides this).
     */
    virtual KvError DropLocalManifest(const TableIdent &tbl_id)
    {
        return DropManifest(tbl_id);
    }

    virtual void RegisterDirBusy(const TableIdent &tbl_id)
    {
        (void) tbl_id;
    }
    virtual void UnregisterDirBusy(const TableIdent &tbl_id)
    {
        (void) tbl_id;
    }
    virtual bool HasDirBusy(const TableIdent &tbl_id) const
    {
        (void) tbl_id;
        return false;
    }
    virtual bool IsDirEvicting(const TableIdent &tbl_id) const
    {
        (void) tbl_id;
        return false;
    }

    // Get branch_name and term for a specific TypedFileId in a table in one
    // lookup. The file_id encodes the kind (data vs segment) so the lookup
    // dispatches to the right max_*_file_id field.
    // Returns true if found, false otherwise (branch_name and term unchanged).
    virtual bool GetBranchNameAndTerm(const TableIdent &tbl_id,
                                      TypedFileId file_id,
                                      std::string &branch_name,
                                      uint64_t &term)
    {
        (void) tbl_id;
        (void) file_id;
        (void) branch_name;
        (void) term;
        return false;
    }

    // Update branch and term for a specific TypedFileId in a table.
    // Updates max_file_id (data) or max_segment_file_id (segment) inside
    // the BranchFileMapping entry for (branch, term), inheriting the other
    // field from the previous entry to keep the per-field non-decreasing
    // invariants.
    virtual void SetBranchFileIdTerm(const TableIdent &tbl_id,
                                     TypedFileId file_id,
                                     std::string_view branch_name,
                                     uint64_t term)
    {
        (void) tbl_id;
        (void) file_id;
        (void) branch_name;
        (void) term;
    }

    // Bulk-replace the BranchFileMapping for a table (used on recovery to
    // restore the full file-range history from the manifest).
    virtual void SetBranchFileMapping(const TableIdent &tbl_id,
                                      BranchFileMapping mapping)
    {
        (void) tbl_id;
        (void) mapping;
    }

    // Return the current BranchFileMapping for a table (used on write to
    // persist the full file-range history into the manifest).
    virtual const BranchFileMapping &GetBranchFileMapping(
        const TableIdent &tbl_id)
    {
        static const BranchFileMapping empty{};
        (void) tbl_id;
        return empty;
    }

    // Roll back the tail of a table's BranchFileMapping to a pre-write-task
    // snapshot (size + the tail's two high-water marks). Used by
    // WriteTask::Abort() to undo the file-id high-water advances an aborted
    // task made via SetBranchFileIdTerm, so a subsequent write does not
    // regress.
    virtual void RollbackBranchFileTail(const TableIdent &tbl_id,
                                        size_t pre_size,
                                        FileId pre_max_file_id,
                                        FileId pre_max_segment_file_id,
                                        FileId pre_max_value_file_id)
    {
        (void) tbl_id;
        (void) pre_size;
        (void) pre_max_file_id;
        (void) pre_max_segment_file_id;
        (void) pre_max_value_file_id;
    }

    /**
     * @brief The term new files and manifests are named with and manifests
     * are fenced against: the term of the running task's data store shard,
     * read from the worker shard (ThdTerm), which records it at every switch
     * to a task. 0 in local mode and outside a task.
     * @return The term.
     */
    uint64_t ProcessTerm() const
    {
        return ThdTerm();
    }

    virtual std::string_view GetActiveBranch() const
    {
        return MainBranchName;
    }

    std::atomic<bool> store_stopping_{false};

    virtual void SetActiveBranch(std::string_view branch)
    {
        (void) branch;
    }

    const KvOptions *options_;
};

KvError ToKvError(int err_no);

class IouringMgr : public AsyncIoManager
{
public:
    IouringMgr(const KvOptions *opts, uint32_t fd_limit);
    ~IouringMgr() override;
    KvError Init(Shard *shard) override;
    void Submit() override;
    void FlushSubmit() override;
    /**
     * @brief A shard must not idle-block while this ring has prepared or
     * submitted-but-unreaped IO: CQE delivery under DEFER_TASKRUN
     * requires this thread to keep entering the kernel. The base class
     * returns true unconditionally, which let shards sleep up to the
     * 100ms request-wait timeout with CQEs pending (observed during
     * prewarm, whose IO is not owned by an active task).
     */
    bool IsIdle() override
    {
        return inflight_ios_ == 0;
    }
    void PollComplete() override;
    char *AcquireWriteBuffer(uint16_t &buf_index) override;
    void ReleaseWriteBuffer(char *ptr, uint16_t buf_index) override;
    size_t WriteBufferSize() const override
    {
        return write_buf_size_;
    }
    bool HasWriteBufferPool() const override
    {
        return write_buf_size_ > 0 && write_buf_ != nullptr;
    }
    bool WriteBufferUseFixed() const override
    {
        return write_buf_registered_;
    }
    KvError SubmitMergedWrite(const TableIdent &tbl_id,
                              TypedFileId file_id,
                              uint64_t offset,
                              char *buf_ptr,
                              size_t bytes,
                              uint16_t buf_index,
                              std::vector<VarPage> &pages,
                              std::vector<char *> &release_ptrs,
                              std::vector<uint16_t> &release_indices,
                              bool use_fixed) override;
    void InitBackgroundJob() override;

    std::pair<Page, KvError> ReadPage(const TableIdent &tbl_id,
                                      FilePageId fp_id,
                                      Page page) override;
    KvError ReadPages(const TableIdent &tbl_id,
                      std::span<FilePageId> page_ids,
                      std::vector<Page> &pages) override;

    KvError WritePage(const TableIdent &tbl_id,
                      VarPage page,
                      FilePageId file_page_id) override;
    KvError ReadValuePages(const TableIdent &tbl_id,
                           FilePageId position,
                           uint32_t page_cnt,
                           char *dst,
                           bool verify_checksum = true) override;
    KvError ReadValueRanges(const TableIdent &tbl_id,
                            std::span<const ValuePageRange> ranges,
                            char *dst) override;
    KvError WriteValuePage(const TableIdent &tbl_id,
                           VarPage page,
                           FilePageId position) override;
    bool HasFreeWriteBuffer() const override
    {
        return write_buf_free_ != nullptr;
    }

    KvError ReadSegments(const TableIdent &tbl_id,
                         std::span<const FilePageId> segment_ids,
                         std::span<char *> dst_ptrs,
                         std::span<const uint16_t> buf_indices,
                         uint32_t tail_size = 0) override;
    KvError WriteSegments(const TableIdent &tbl_id,
                          std::span<const FilePageId> segment_ids,
                          std::span<const char *> src_ptrs,
                          std::span<const uint16_t> buf_indices) override;

    KvError SyncData(const TableIdent &tbl_id) override;
    KvError AbortWrite(const TableIdent &tbl_id) override;

    KvError AppendManifest(const TableIdent &tbl_id,
                           std::string_view log,
                           uint64_t offset) override;
    KvError SwitchManifest(const TableIdent &tbl_id,
                           std::string_view snapshot) override;
    KvError CreateArchive(const TableIdent &tbl_id,
                          std::string_view branch_name,
                          uint64_t term,
                          std::string_view snapshot,
                          std::string_view tag) override;
    KvError DeleteArchive(const TableIdent &tbl_id,
                          std::string_view branch_name,
                          uint64_t term,
                          std::string_view tag) override;
    KvError WriteBranchManifest(const TableIdent &tbl_id,
                                std::string_view branch_name,
                                uint64_t term,
                                std::string_view snapshot) override;
    KvError DeleteBranchFiles(const TableIdent &tbl_id,
                              std::string_view branch_name,
                              uint64_t term) override;
    std::pair<ManifestFilePtr, KvError> GetManifest(
        const TableIdent &tbl_id) override;

    // Get branch_name and term for a specific TypedFileId in a table in one
    // lookup.
    bool GetBranchNameAndTerm(const TableIdent &tbl_id,
                              TypedFileId file_id,
                              std::string &branch_name,
                              uint64_t &term) override;

    // Update branch and term for a specific TypedFileId in a table.
    void SetBranchFileIdTerm(const TableIdent &tbl_id,
                             TypedFileId file_id,
                             std::string_view branch_name,
                             uint64_t term) override;

    // Bulk-replace the BranchFileMapping for a table.
    void SetBranchFileMapping(const TableIdent &tbl_id,
                              BranchFileMapping mapping) override;

    // Intern a branch name string and return a stable string_view.
    // The returned view remains valid for the lifetime of this IouringMgr.
    std::string_view InternBranchName(std::string_view name);

    // Return the current BranchFileMapping for a table.
    const BranchFileMapping &GetBranchFileMapping(
        const TableIdent &tbl_id) override;

    // Roll back a table's BranchFileMapping tail to a pre-write-task snapshot.
    void RollbackBranchFileTail(const TableIdent &tbl_id,
                                size_t pre_size,
                                FileId pre_max_file_id,
                                FileId pre_max_segment_file_id,
                                FileId pre_max_value_file_id) override;

    void SetActiveBranch(std::string_view branch) override
    {
        active_branch_ = std::string(branch);
    }

    std::string_view GetActiveBranch() const override
    {
        return active_branch_;
    }

    KvError ReadFile(const TableIdent &tbl_id,
                     std::string_view filename,
                     DirectIoBuffer &content) override;
    KvError WriteKeyLogPart(const TableIdent &tbl_id,
                            uint64_t number,
                            std::string_view content) override;
    KvError ReadKeyLogParts(const TableIdent &tbl_id,
                            const std::vector<KeyLogPart> &parts,
                            std::vector<DirectIoBuffer> &contents) override;
    KvError DeleteFiles(const std::vector<std::string> &file_paths);
    KvError CloseFiles(const TableIdent &tbl_id,
                       const std::span<TypedFileId> file_ids);
    /**
     * @brief Closes every file this worker shard has open for a partition,
     * flushing dirty ones. Run from a task: the closes are io_uring operations
     * the task waits on.
     *
     * @param tbl_id The partition.
     * @return NoError, or the first close error.
     */
    KvError CloseTableFiles(const TableIdent &tbl_id);
    /**
     * @brief Collects the partitions that have a file open on this worker
     * shard, so that a data store shard's detach can pick out the ones whose
     * files it closes.
     * @param[in,out] partitions Receives the partitions; what it already
     * holds is kept, so several sources can collect into one set.
     */
    virtual void CollectPartitions(
        std::unordered_set<TableIdent> &partitions) const;

    /**
     * @brief Get the number of currently open file descriptors.
     * @return Number of open file descriptors.
     */
    size_t GetOpenFileCount() const override;

    /**
     * @brief Get the file descriptor limit for this shard.
     * @return FD limit for this shard.
     */
    size_t GetOpenFileLimit() const override;

    size_t GetLocalSpaceUsed() const override
    {
        return 0;  // IouringMgr doesn't use local file caching
    }

    size_t GetLocalSpaceLimit() const override
    {
        return 0;  // IouringMgr doesn't use local file caching
    }

    virtual KvError TryCleanupLocalPartitionDir(const TableIdent &tbl_id);
    /**
     * @brief Deletes a partition's manifests of the active branch: this term's
     * and those of earlier terms, one of which is the partition's current
     * manifest until this term opens the partition. Archives stay.
     *
     * @param tbl_id The partition.
     * @return NoError, also when there was nothing to delete; else the error of
     * the listing or of the first file that could not be deleted.
     */
    KvError DropManifest(const TableIdent &tbl_id) override;
    /**
     * @brief Whether DropManifest() deletes a manifest.
     * @param suffix The manifest's file name without "manifest_".
     * @return True if the manifest belongs to the active branch and to this
     * term or an earlier one, and is not an archive.
     */
    bool IsDroppedManifest(std::string_view suffix) const;
    /**
     * @brief Deletes manifest files of a partition from the local disk.
     * @param tbl_id The partition.
     * @param names The file names. Those that do not exist are skipped.
     * @return NoError, or the first error.
     */
    KvError UnlinkManifests(const TableIdent &tbl_id,
                            std::span<const std::string> names);

    static constexpr uint64_t oflags_dir = O_DIRECTORY | O_RDONLY;

    class PartitionFiles;
    using FdIdx = std::pair<int, bool>;
    class LruFD
    {
    public:
        class Ref
        {
        public:
            Ref(LruFD *fd_ptr = nullptr, IouringMgr *io_mgr = nullptr);
            Ref(Ref &&other) noexcept;
            Ref(const Ref &);
            Ref &operator=(const Ref &) = delete;
            Ref &operator=(Ref &&other) noexcept;
            ~Ref();
            bool operator==(const Ref &other) const;
            explicit operator bool() const
            {
                return fd_ != nullptr;
            }
            FdIdx FdPair() const;
            LruFD *Get() const;

        private:
            void Clear();
            LruFD *fd_ = nullptr;
            IouringMgr *io_mgr_ = nullptr;
        };

        LruFD(PartitionFiles *tbl, TypedFileId file_id, uint64_t term = 0);
        FdIdx FdPair() const;
        void Deque();
        void EnqueNext(LruFD *new_fd);

        static constexpr TypedFileId kDirectory{MaxFileId};
        static constexpr TypedFileId kManifest{MaxFileId - 1};
        // Largest raw FileId that can encode to a non-sentinel TypedFileId.
        // DataFileKey/SegmentFileKey/ValueFileKey shift left by
        // TypedFileId::kClassBits and put the file class (0, 1 or 2) in the
        // low bits, so every encoding of any FileId <= kMaxDataFile stays
        // strictly below kManifest (MaxFileId - 1): the largest is
        //   (kMaxDataFile << kClassBits) | 3 = MaxFileId - 4.
        static constexpr FileId kMaxDataFile =
            (MaxFileId >> TypedFileId::kClassBits) - 1;

        static constexpr int FdEmpty = -1;

        /**
         * @brief mu_ avoids open/close file concurrently.
         */
        Mutex mu_;
        int fd_{FdEmpty};
        int reg_idx_{-1};
        bool dirty_{false};

        PartitionFiles *const tbl_;
        const TypedFileId file_id_;
        uint32_t ref_count_{0};
        LruFD *prev_{nullptr};
        LruFD *next_{nullptr};
        uint64_t term_{0};  // Term of the file this FD represents
        std::string_view
            branch_name_;  // Branch name of the file this FD represents
    };

    enum class UserDataType : uint8_t
    {
        KvTask,
        BaseReq,
        WriteReq,
        MergedWriteReq,
        // Data-page reads charged against the read IO budget (see
        // docs/design/io_qos.md). Named <payload type> + PageRead: the
        // payload and completion handling are identical to the plain
        // KvTask / BaseReq types, plus a read-budget release. The distinct
        // types exist so PollComplete can tell budgeted data-page reads
        // apart from metadata ops that share the plain payload types.
        KvTaskPageRead,   // ReadPage (single page), payload = KvTask*
        BaseReqPageRead,  // ReadPages (one page of a batch), payload = BaseReq*
        // Batch fsyncs charged against the io window (FdatasyncFiles),
        // payload = BaseReq*. Distinct from BaseReq so PollComplete can
        // release the window command without touching the metadata ops
        // (open, close, unlink, ...) that stay window-exempt.
        BaseReqFsync,
        // Reads of a run of pages of a value file (ReadValuePages,
        // ReadValueRanges), payload = RangeReadReq*.
        BaseReqRangeRead
    };

    struct BaseReq
    {
        explicit BaseReq(KvTask *task = nullptr) : task_(task) {};
        KvTask *task_;
        int res_{0};
        uint32_t flags_{0};
    };

    /**
     * @brief A read of several pages at once. PollComplete gives its share of
     * the in-flight window back: a task has several of them in flight, so it
     * could wait for a share that only its own reads hold.
     */
    struct RangeReadReq : BaseReq
    {
        using BaseReq::BaseReq;
        uint32_t window_cost_{0};  ///< Device commands held (AcquireIoWindow).
    };

    struct WriteReq
    {
        char *PagePtr() const;
        void SetPage(VarPage page);
        VarPage page_;
        LruFD::Ref fd_ref_;
        WriteTask *task_{nullptr};
        WriteReq *next_{nullptr};
    };

    struct MergedWriteReq
    {
        WriteTask *task_{nullptr};
        LruFD::Ref fd_ref_;
        char *buf_ptr_{nullptr};
        uint16_t buf_index_{0};
        bool use_fixed_{true};
        size_t bytes_{0};
        uint64_t offset_{0};
        std::vector<VarPage> pages_;
        std::vector<char *> release_ptrs_;
        std::vector<uint16_t> release_indices_;
        MergedWriteReq *next_{nullptr};
    };

    class PartitionFiles
    {
    public:
        const TableIdent *tbl_id_ = nullptr;
        std::unordered_map<TypedFileId, LruFD> fds_;
    };

    class Manifest : public ManifestFile
    {
    public:
        Manifest(IouringMgr *io_mgr, LruFD::Ref fd, uint64_t size);
        ~Manifest();
        KvError Read(char *dst, size_t n) override;
        KvError SkipPadding(size_t n) override;

    private:
        KvError EnsureBuffered();
        static constexpr uint32_t buf_size = 1 << 20;
        IouringMgr *io_mgr_;
        LruFD::Ref fd_;
        uint64_t file_size_;
        uint64_t file_offset_{0};
        std::unique_ptr<char, decltype(&std::free)> buf_{nullptr, &std::free};
        uint32_t buf_end_{0};
        uint32_t buf_offset_{0};
    };

    static std::pair<void *, UserDataType> DecodeUserData(uint64_t user_data);
    static void EncodeUserData(io_uring_sqe *sqe,
                               const void *ptr,
                               UserDataType type);
    /**
     * @brief Convert file page id to <file_id, file_offset>
     * @param file_page_id A position of the mapped stream (data files) or of
     * the data stream (value files).
     * @param value_file true when the position is of the data stream: value
     * files have their own size (KvOptions::value_pages_per_file_shift).
     * @return The file id and the byte offset in that file.
     */
    std::pair<FileId, uint32_t> ConvFilePageId(FilePageId file_page_id,
                                               bool value_file = false) const;
    /**
     * @brief Submit the write of one page at an offset of a data or value
     * file, opening or creating the file under the active branch and term.
     * @param tbl_id The partition.
     * @param file_key Typed id of the file.
     * @param offset Byte offset of the page in the file.
     * @param page The page to write; kept alive until the write completes.
     * @return KvError::NoError if the write was submitted.
     */
    KvError WritePageTo(const TableIdent &tbl_id,
                        TypedFileId file_key,
                        uint32_t offset,
                        VarPage page);
    std::pair<FileId, uint32_t> ConvFileSegmentId(
        FilePageId file_segment_id) const;

    uint32_t AllocRegisterIndex();
    void FreeRegisterIndex(uint32_t idx);

    uint16_t LookupRegisteredBufferIndex(const char *ptr) const;

    // Low-level io operation. Very simple wrap on syscall.
    io_uring_sqe *GetSQE(UserDataType type, const void *user_ptr);
    int MakeDir(FdIdx dir_fd, const char *path);
    int OpenAt(FdIdx dir_fd,
               const char *path,
               uint64_t flags,
               uint64_t mode = 0,
               bool fixed_target = true);
    int Read(FdIdx fd, char *dst, size_t n, uint64_t offset);
    int Write(FdIdx fd, const char *src, size_t n, uint64_t offset);
    virtual int Fdatasync(FdIdx fd);
    int Statx(FdIdx fd, const char *path, struct statx *result);
    int StatxAt(FdIdx dir_fd, const char *path, struct statx *result);
    int Rename(FdIdx dir_fd, const char *old_path, const char *new_path);
    int Close(int fd);
    int CloseDirect(int idx);
    int Fallocate(FdIdx fd, uint64_t size);
    int UnlinkAt(FdIdx dir_fd, const char *path, bool rmdir);
    /**
     * @brief Write content to a file with given name in the directory.
     * This is often used to write snapshot of manifest atomically.
     */
    virtual int WriteSnapshot(LruFD::Ref dir_fd,
                              std::string_view name,
                              std::string_view content);
    /**
     * @brief Create a file, or empty an existing one, write its content and
     * sync it. The directory is not synced.
     * @param dir_fd The directory.
     * @param name Name of the file.
     * @param content The content, aligned in memory and in size.
     * @return A direct descriptor of the file, to be closed with
     * CloseDirect(), or a negative error number.
     */
    int WriteWholeFile(FdIdx dir_fd,
                       const std::string &name,
                       std::string_view content);
    /**
     * @brief Create a data, value or segment file and preallocate it where
     * it will be appended to (segment files always; data and value files in
     * append mode): its blocks are reserved and its length is the full file
     * size from the start. Every new file of these kinds is created here;
     * OpenOrCreateFD never creates one by opening it.
     *
     * Appends then fill space the file already has. Without preallocation
     * each append extends the file, and for an extending direct write the
     * kernel (ext4) holds the file's lock until the device has finished, so
     * a read of that file waits for the write.
     * @param dir_fd The partition directory; marked dirty.
     * @param file_id The file to create.
     * @param branch_name Branch of the file name.
     * @param term Term of the file name.
     * @return The file descriptor, or a negative errno.
     */
    virtual int CreateFile(LruFD::Ref dir_fd,
                           TypedFileId file_id,
                           std::string_view branch_name,
                           uint64_t term);
    /**
     * @brief Whether writes to a file are appends into preallocated space
     * that are handed to io_uring's worker threads (IOSQE_ASYNC).
     *
     * io_uring tries such a write on the submitting thread first, and there
     * the write can wait inside the file system: ext4 journals the file's
     * timestamp update and waits when that buffer is being committed. On the
     * shard thread this holds up every request of the shard. A worker thread
     * may wait. Appends that extend a file were always run by the workers, so
     * this keeps the threading the store had before files were preallocated.
     * @param file_id The file written to.
     * @return true for data and value files in append mode.
     */
    bool AppendsToPreallocated(TypedFileId file_id) const;
    virtual int OpenFile(const TableIdent &tbl_id,
                         TypedFileId file_id,
                         uint64_t flags,
                         uint64_t mode,
                         std::string_view branch_name,
                         uint64_t term,
                         bool skip_cloud_lookup = false);
    virtual void WaitForEvictingPath(const TableIdent &tbl_id,
                                     TypedFileId file_id,
                                     std::string_view branch_name,
                                     uint64_t term)
    {
        (void) tbl_id;
        (void) file_id;
        (void) branch_name;
        (void) term;
    }
    virtual bool StartEvictingPath(const TableIdent &tbl_id,
                                   TypedFileId file_id,
                                   std::string_view branch_name,
                                   uint64_t term)
    {
        (void) tbl_id;
        (void) file_id;
        (void) branch_name;
        (void) term;
        return true;
    }
    virtual void FinishEvictingPath(const TableIdent &tbl_id,
                                    TypedFileId file_id,
                                    std::string_view branch_name,
                                    uint64_t term)
    {
        (void) tbl_id;
        (void) file_id;
        (void) branch_name;
        (void) term;
    }
    virtual KvError SyncFile(LruFD::Ref fd);
    virtual KvError SyncFiles(const TableIdent &tbl_id,
                              std::span<LruFD::Ref> fds);
    virtual KvError CloseFiles(std::span<LruFD::Ref> fds,
                               std::vector<LruFD::Ref> *failed_fds = nullptr);
    virtual KvError FdatasyncFiles(const TableIdent &tbl_id,
                                   std::span<LruFD::Ref> fds);
    virtual KvError CloseFile(LruFD::Ref fd_ref);
    bool HasOtherFile(const TableIdent &tbl_id) const;

    FdIdx GetRootFD(const TableIdent &tbl_id);
    /**
     * @brief Get file descripter if it is already opened.
     */
    LruFD::Ref GetOpenedFD(const TableIdent &tbl_id, TypedFileId file_id);
    /**
     * @brief Open file if already exists. Only data file is opened with
     * O_DIRECT by default. Set `direct` to true to open manifest with O_DIRECT.
     */
    std::pair<LruFD::Ref, KvError> OpenFD(const TableIdent &tbl_id,
                                          TypedFileId file_id,
                                          bool direct,
                                          std::string_view branch_name,
                                          uint64_t term);
    /**
     * @brief Open file or create it if not exists. This method can be used to
     * open data-file/manifest or create data-file, but not create manifest.
     * Only data file is opened with O_DIRECT by default. Set `direct` to true
     * to open manifest with O_DIRECT. When `skip_cloud_lookup` is true, cloud
     * implementations may return ENOENT directly on local miss and let the
     * caller decide whether to create the file.
     */
    std::pair<LruFD::Ref, KvError> OpenOrCreateFD(
        const TableIdent &tbl_id,
        TypedFileId file_id,
        bool direct,
        bool create,
        std::string_view branch_name,
        uint64_t term,
        bool skip_cloud_lookup = false);
    bool EvictFD();

    class WriteReqPool
    {
    public:
        WriteReqPool(uint32_t pool_size);
        WriteReq *Alloc(LruFD::Ref fd, VarPage page);
        void Free(WriteReq *req);

    private:
        std::unique_ptr<WriteReq[]> pool_;
        WriteReq *free_list_;
        WaitingZone waiting_;
    };

    class MergedWriteReqPool
    {
    public:
        explicit MergedWriteReqPool(uint32_t pool_size);
        MergedWriteReq *Alloc(WriteTask *task,
                              LruFD::Ref fd,
                              char *buf_ptr,
                              uint16_t buf_index,
                              size_t bytes,
                              uint64_t offset,
                              std::vector<VarPage> pages);
        void Free(MergedWriteReq *req);

    private:
        std::unique_ptr<MergedWriteReq[]> pool_;
        MergedWriteReq *free_list_;
        WaitingZone waiting_;
    };

    /**
     * @brief This is only used in non-append mode.
     */
    std::unique_ptr<WriteReqPool> write_req_pool_{nullptr};
    std::unique_ptr<MergedWriteReqPool> merged_write_req_pool_{nullptr};

    std::unordered_map<TableIdent, PartitionFiles> tables_;
    // Per-table BranchFileMapping storage (branch_name, term, max_file_id
    // ranges).
    absl::flat_hash_map<TableIdent, BranchFileMapping> branch_file_mapping_;
    LruFD lru_fd_head_{nullptr, TypedFileId{MaxFileId}};
    LruFD lru_fd_tail_{nullptr, TypedFileId{MaxFileId}};
    uint32_t lru_fd_count_{0};
    const uint32_t fd_limit_;

    uint32_t alloc_reg_slot_{0};
    std::vector<uint32_t> free_reg_slots_;

    bool ring_inited_{false};
    bool buffers_registered_{false};
    char *registered_buf_base_{nullptr};
    size_t registered_buf_stride_{0};
    uint8_t registered_buf_shift_{0};
    uint16_t registered_buf_count_{0};
    size_t registered_last_slice_size_{0};
    std::unique_ptr<char, decltype(&std::free)> write_buf_{nullptr, &std::free};
    size_t write_buf_size_{0};
    size_t write_buf_pool_size_{0};
    uint16_t write_buf_count_{0};
    bool write_buf_registered_{false};
    uint16_t write_buf_index_base_{0};
    struct WriteBufSlot
    {
        WriteBufSlot *next{nullptr};
        uint16_t index{0};
    };
    std::vector<WriteBufSlot> write_buf_slots_;
    WriteBufSlot *write_buf_free_{nullptr};
    WaitingZone write_buf_waiting_;

    io_uring ring_;
    WaitingZone waiting_sqe_;
    uint32_t prepared_sqe_{0};

    RateBudget rate_budget_;
    /** See WrittenBytes(); one for each store path. */
    std::vector<uint64_t> written_bytes_;
    // Single class-blind in-flight device-command window (max_inflight_io;
    // see AcquireIoWindow). 0 cap = disabled. The shard thread is the only
    // writer; atomics (relaxed) allow cross-thread stats sampling.
    uint32_t io_window_cap_{0};
    std::atomic<uint32_t> io_window_inflight_{0};
    std::atomic<uint32_t> io_window_hwm_{0};
    std::atomic<uint64_t> io_window_blocked_{0};
    WaitingZone io_window_waiting_;
    // Write-path fdatasync instrumentation (FdatasyncFiles batches).
    std::atomic<uint64_t> fdatasync_count_{0};
    std::atomic<uint64_t> fdatasync_us_{0};

    // Counter for consecutive Submit() calls that skipped the kernel
    // entry (no prepared SQEs and IORING_SQ_TASKRUN not set). When the
    // ring is configured with IORING_SETUP_DEFER_TASKRUN, the kernel
    // never delivers CQEs autonomously -- the user thread must enter
    // via io_uring_enter(GETEVENTS) to drive deferred taskrun. There is
    // a brief window after I/O completion before the kernel sets
    // IORING_SQ_TASKRUN; if the shard polls the flag during that window
    // and there are no SQEs to submit, it would otherwise spin in user
    // mode forever (observed deadlock at high read concurrency). To
    // bound that window, we force an io_uring_enter(GETEVENTS) every
    // kForceSubmitEveryNoOps iterations even when the flag says
    // there's nothing to do.
    static constexpr uint32_t kForceSubmitEveryNoOps = 10;
    uint32_t consecutive_skipped_submits_{0};
    // SQEs handed out minus CQEs reaped (single shard thread).
    uint32_t inflight_ios_{0};

    // Loop-behavior stats, maintained by the owning shard thread and
    // flushed as one VLOG(1) line every 5s: iteration rate, CQE rate,
    // and the reap-batch-size histogram (how many CQEs each non-empty
    // PollComplete found). Used to observe completion-batching regimes.
    // Stamped once at PollComplete entry and shared by that round's CQEs and
    // loop statistics.
    uint64_t loop_now_us_{0};
    uint64_t stats_next_flush_us_{0};
    uint64_t stats_iters_{0};
    uint64_t stats_polls_nonzero_{0};
    uint64_t stats_cqes_{0};
    uint64_t stats_batch_hist_[9]{};  // index 1..8 = batch size, 0 = 9+
    // Per-stage read-path timing (ELOQ_IO_STATS=1): [0]=budget-gate wait,
    // [1]=SQE->CQE (pre-dispatch + device + reap), [2]=CQE->task resume,
    // [3]=enqueue->dequeue (queue wait), [4]=task-start->gate
    // (index/root walk), [5]=dequeue->task-start (start lag).
    bool io_stats_enabled_{false};
    uint64_t stage_sum_us_[6]{};
    uint64_t stage_max_us_[6]{};
    // Loop round-length tracking (gap between successive PollComplete
    // calls on this shard) while stats are enabled.
    uint64_t round_prev_us_{0};
    uint64_t round_sum_us_{0};
    uint64_t round_max_us_{0};
    uint64_t round_cnt_{0};
    uint64_t stage_cnt_{0};

    // Active branch for this shard.
    std::string active_branch_{MainBranchName};

    // Pool of interned branch name strings. Provides stable string_view
    // references for LruFD::branch_name_ without per-FD heap allocations.
    // Uses node_hash_set for pointer stability across insertions.
    absl::node_hash_set<std::string> branch_name_pool_;

    /**
     * Bootstrap inputs for the very-large-value zero-copy memory.
     *  - `GlobalRegisteredMemory *`: external instance owned by the caller
     *    (legacy zero-copy mode). nullptr disables zero-copy entirely.
     *  - `std::span<const std::pair<char*, size_t>>`: KV Cache pinned memory
     *    chunks (shared across shards). EloqStore additionally constructs a
     *    private GlobalRegisteredMemory per shard to back background tasks
     *    that cannot use the pinned chunks.
     */
    using GlobalMemoryConfig =
        std::variant<GlobalRegisteredMemory *,
                     std::span<const std::pair<char *, size_t>>>;

    KvError BootstrapRing(Shard *shard, GlobalMemoryConfig config = {});

    // Set when the GlobalRegisteredMemory pointed to by global_reg_mem_ is
    // owned by this IouringMgr (KV Cache pinned-mode private GC pool).
    std::unique_ptr<GlobalRegisteredMemory> private_gc_mem_;
    GlobalRegisteredMemory *global_reg_mem_{nullptr};
    uint16_t global_reg_mem_index_base_{0};

    // KV Cache pinned-mode metadata. Empty when not in pinned mode.
    std::vector<std::pair<char *, size_t>> pinned_chunks_;
    uint16_t pinned_index_base_{0};

    // Tail-scratch pool: a contiguous registered buffer of
    // `pinned_tail_scratch_slots * segment_size` bytes used by the pinned-
    // write tail fallback. Allocated only when the KV Cache pinned mode is
    // active and `pinned_tail_scratch_slots > 0`. The slot size is
    // `options_->segment_size` and the slot count is
    // `options_->pinned_tail_scratch_slots`; both are read directly from
    // KvOptions rather than mirrored as members.
    //
    // Registered as a *single* iovec covering the whole buffer: the kernel
    // only requires that `[slot_ptr, slot_ptr + segment_size)` lies within
    // the iovec at `tail_scratch_buf_idx_`, which is trivially true for any
    // slot in the contiguous buffer. All slots share the same buf_index.
    //
    // The free list is intrusive: when a slot is free, its first 8 bytes
    // hold a `char *` to the next free slot (or nullptr at the tail). The
    // free-state and in-use-state never overlap in time -- once a slot is
    // acquired, the caller overwrites it with I/O data; once released, we
    // immediately re-stamp the first 8 bytes with the next-free pointer. The
    // pool is per-shard and single-threaded (only the shard's coroutine
    // touches it), so the concurrency hazards that forced
    // `GlobalRegisteredMemory` to use a separate `successors_` table do not
    // apply here. The pointer is read/written via `std::memcpy` to sidestep
    // strict-aliasing concerns.
    std::unique_ptr<char, decltype(&std::free)> tail_scratch_buf_{nullptr,
                                                                  &std::free};
    uint16_t tail_scratch_buf_idx_{0};  // iovec index of the pool
    char *tail_scratch_free_{nullptr};  // intrusive free-list head
    WaitingZone tail_scratch_waiting_;
    // Increment-on-acquire counter, exposed for tests that want to assert
    // the fast-path (no-scratch) frequency. Not used by production code.
    size_t tail_scratch_acquire_count_{0};

public:
    GlobalRegisteredMemory *GetGlobalRegisteredMemory() const override
    {
        return global_reg_mem_;
    }
    uint16_t GlobalRegMemIndexBase() const override
    {
        return global_reg_mem_index_base_;
    }
    /**
     * @brief Resolve a pinned-memory address to its io_uring fixed-buffer
     * index. Linear-searches the registered pinned chunks; the address must
     * fall within exactly one chunk. Returns UINT16_MAX if not found.
     */
    uint16_t BufIndexForAddress(const char *ptr) const override;

    char *AcquireTailScratch(uint16_t &buf_index) override;
    void ReleaseTailScratch(char *ptr) override;
    size_t TailScratchAcquireCount() const override
    {
        return tail_scratch_acquire_count_;
    }

    void SetDiskShares(RateBudget::Share all,
                       const std::vector<RateBudget::Share> &writes) override
    {
        rate_budget_.SetShare(all);
        for (size_t disk = 0; disk < writes.size(); ++disk)
        {
            rate_budget_.SetWriteShare(disk, writes[disk]);
        }
    }

    void ForEachPace(const std::function<void(WritePace &)> &call) override
    {
        for (size_t disk = 0; disk < rate_budget_.Disks(); ++disk)
        {
            call(rate_budget_.Pace(disk));
        }
    }

    uint64_t WrittenBytes(size_t disk) const override
    {
        return written_bytes_[disk];
    }

    /**
     * @brief Waits until the running task may write to a partition's disk.
     * @param tbl_id The partition.
     * @param ops The cost in operations.
     * @param bytes How much is written; 0 for a sync.
     */
    void AdmitWrite(const TableIdent &tbl_id, uint32_t ops, uint64_t bytes);

    IoQosStats GetIoQosStats() const override
    {
        IoQosStats stats;
        stats.fdatasync_count_ =
            fdatasync_count_.load(std::memory_order_relaxed);
        stats.fdatasync_us_ = fdatasync_us_.load(std::memory_order_relaxed);
        stats.rate_ = rate_budget_.Stats();
        stats.bg_rate_ = rate_budget_.BgStats();
        stats.bg_read_rate_ = rate_budget_.BgReadStats();
        stats.write_pace_ = rate_budget_.AppliedPace();
        stats.io_window_inflight_ =
            io_window_inflight_.load(std::memory_order_relaxed);
        stats.io_window_hwm_ = io_window_hwm_.load(std::memory_order_relaxed);
        stats.io_window_blocked_ =
            io_window_blocked_.load(std::memory_order_relaxed);
        return stats;
    }

    /**
     * @brief The class of the rate budget that pays for a task's reads.
     * @param task The task that reads.
     * @return BackgroundRead for a background task, otherwise Foreground.
     */
    static RateClass ReadClass(const KvTask *task)
    {
        return task->IsBackground() ? RateClass::BackgroundRead
                                    : RateClass::Foreground;
    }

    /**
     * @brief The class of the rate budget that pays for a task's writes and
     * fdatasyncs.
     * @param task The task that writes.
     * @return Background for a background task, otherwise Foreground.
     */
    static RateClass WriteClass(const KvTask *task)
    {
        return task->IsBackground() ? RateClass::Background
                                    : RateClass::Foreground;
    }

    /**
     * @brief Single class-blind cap on in-flight device commands
     * (KvOptions::max_inflight_io; 0 = off). Companion to the rate budget:
     * rate governs allocation per second with class policy; this bounds
     * the instantaneous outstanding window toward the device, smoothing
     * the rate bucket's burst release. Cost is device commands: 1 per page
     * IO, ceil(len / kDeviceCmdBytes) per merged write, 1 per batch fsync
     * (FdatasyncFiles — a flush occupies a queue slot like any command).
     * Oversized-request escape: a cost above the cap admits alone once the
     * window drains. Completion-driven wake in PollComplete.
     */
    void AcquireIoWindow(uint32_t cost);
    void ReleaseIoWindow(uint32_t cost);
    /**
     * @brief Kernel splits large submissions into device commands of at
     * most this size (queue-depth currency; distinct from
     * rate_limit_io_unit, the hypervisor-accounting currency).
     */
    static constexpr uint32_t kDeviceCmdBytes = 256 * 1024;
    /**
     * @brief In-flight-window cost of a submission of @p bytes, in device
     * commands. Acquire and release must use the same formula.
     */
    static uint32_t DeviceCmdCost(size_t bytes)
    {
        return static_cast<uint32_t>((bytes + kDeviceCmdBytes - 1) /
                                     kDeviceCmdBytes);
    }

    /**
     * @brief Rate-budget ops cost of a write of @p bytes, in
     * rate_limit_io_unit-sized device-accounting operations
     * (ceil(bytes / unit)). The single source of the write ops charge —
     * both WritePage (one data page) and SubmitMergedWrite use it, so a
     * page's cost and a merged write's cost are consistent by construction.
     * The unit is the configured physical write quantum (default = data
     * page size); EloqStore::ValidateOptions rejects units below 4KB —
     * covering programmatic KvOptions, not just the INI path — so the
     * divisor is never zero and no clamp is needed here.
     */
    static uint32_t WriteRateOpsFor(size_t bytes, uint32_t unit)
    {
        return static_cast<uint32_t>((bytes + unit - 1) / unit);
    }
    uint32_t WriteRateOps(size_t bytes) const
    {
        return WriteRateOpsFor(bytes, options_->rate_limit_io_unit);
    }

    /**
     * @brief Device admission of a read of several pages: waits for the rate
     * budget and the in-flight window. Call it right before GetSQE.
     *
     * The read costs what a merged write of its length costs (WriteRateOps,
     * DeviceCmdCost), so one page costs one operation and a range as many as
     * the page reads it replaces.
     *
     * @param[in,out] req The request; records its share of the window, which
     * PollComplete gives back.
     * @param bytes The length of the read.
     */
    void AdmitRangeRead(RangeReadReq &req, size_t bytes);

    /**
     * @brief Pure-function form of BufIndexForAddress: searches @p chunks for
     * the one containing @p ptr and returns base_index + chunk_index, or
     * UINT16_MAX if not found. Exposed statically so the lookup can be unit-
     * tested without standing up a full IouringMgr.
     */
    static uint16_t LookupBufIndex(
        std::span<const std::pair<char *, size_t>> chunks,
        uint16_t base_index,
        const char *ptr);

    /**
     * @brief Index of the registered slice of the page pool that holds a
     * range of memory, for a fixed read or write of that range.
     *
     * The page pool is registered as consecutive slices of
     * `1 << slice_shift` bytes, the last one possibly shorter, and slice `i`
     * is registered buffer `i`. A fixed request must stay inside one
     * registered buffer, so a range that crosses two slices has no index.
     * A pure function, so that the lookup can be unit-tested without
     * standing up a full IouringMgr.
     *
     * @param base Start of the registered page pool, or nullptr when the
     * pool is not registered.
     * @param slice_shift log2 of the size of a slice.
     * @param slice_cnt Number of slices.
     * @param last_slice_size Size of the last slice, in bytes.
     * @param ptr Start of the range.
     * @param len Length of the range, in bytes.
     * @return The buffer index, or UINT16_MAX if the range is empty or not
     * wholly inside one slice.
     */
    static uint16_t LookupPoolBufIndex(const char *base,
                                       uint8_t slice_shift,
                                       uint16_t slice_cnt,
                                       size_t last_slice_size,
                                       const char *ptr,
                                       size_t len);

    /**
     * @brief Locate the pinned chunk containing @p ptr and return its
     * bounds + buf_index. See AsyncIoManager::PinnedChunkFor.
     */
    std::optional<PinnedChunkInfo> PinnedChunkFor(
        const char *ptr) const override;

    /**
     * @brief Pure-function form of PinnedChunkFor: counterpart to
     * LookupBufIndex that returns the full chunk record instead of just
     * its buf_index.
     */
    static std::optional<PinnedChunkInfo> LookupPinnedChunk(
        std::span<const std::pair<char *, size_t>> chunks,
        uint16_t base_index,
        const char *ptr);
};

class CloudStoreMgr final : public IouringMgr
{
public:
    CloudStoreMgr(const KvOptions *opts,
                  uint32_t fd_limit,
                  CloudStorageService *service);
    KvError CloseFiles(std::span<LruFD::Ref> fds,
                       std::vector<LruFD::Ref> *failed_fds = nullptr) override;
    ~CloudStoreMgr() override;
    static constexpr TypedFileId ManifestFileId()
    {
        return LruFD::kManifest;
    }
    KvError Init(Shard *shard) override;
    KvError RestoreStartupState() override;
    bool IsIdle() override;
    void Stop() override;
    KvError SwitchManifest(const TableIdent &tbl_id,
                           std::string_view snapshot) override;
    /**
     * @brief Upload a part of a partition's key log from memory. The local
     * cache gets no copy: a part is read only when a partition is opened.
     */
    KvError WriteKeyLogPart(const TableIdent &tbl_id,
                            uint64_t number,
                            std::string_view content) override;
    /**
     * @brief Download the parts of a partition's key log into memory, all at
     * the same time.
     */
    KvError ReadKeyLogParts(const TableIdent &tbl_id,
                            const std::vector<KeyLogPart> &parts,
                            std::vector<DirectIoBuffer> &contents) override;
    KvError CreateArchive(const TableIdent &tbl_id,
                          std::string_view branch_name,
                          uint64_t term,
                          std::string_view snapshot,
                          std::string_view tag) override;
    KvError DeleteArchive(const TableIdent &tbl_id,
                          std::string_view branch_name,
                          uint64_t term,
                          std::string_view tag) override;
    KvError WriteBranchManifest(const TableIdent &tbl_id,
                                std::string_view branch_name,
                                uint64_t term,
                                std::string_view snapshot) override;
    KvError DeleteBranchFiles(const TableIdent &tbl_id,
                              std::string_view branch_name,
                              uint64_t term) override;
    KvError AbortWrite(const TableIdent &tbl_id) override;
    KvError DropManifest(const TableIdent &tbl_id) override;
    KvError DropLocalManifest(const TableIdent &tbl_id) override;
    /**
     * @brief Also collects the partitions that have closed files in the local
     * cache, or whose file ranges are known.
     * @param[in,out] partitions Receives the partitions.
     */
    void CollectPartitions(
        std::unordered_set<TableIdent> &partitions) const override;
    /**
     * @brief Deletes the local copies of a partition's growing files: the last
     * data, segment and value file of the manifest this node loaded.
     *
     * Another node may have appended to them since they were downloaded, under
     * the same names. Call it before a newer manifest is installed for a
     * partition whose root is not loaded, or when the partition's data store
     * shard is detached: no task may be reading the files. The next access
     * downloads them again. All other cached files are complete and stay.
     *
     * @param tbl_id The partition.
     * @return NoError, also when none of them is cached; else the first close
     * or unlink error.
     */
    KvError DropGrowingFiles(const TableIdent &tbl_id);
    /**
     * @brief Brings the local copy of a growing file up to date, in place, so
     * that tasks that have it open see the new content.
     *
     * @param tbl_id The partition.
     * @param file_id The data, segment or value file.
     * @param branch_name The file's branch.
     * @param term The file's term.
     * @param offset Where the content that may be missing starts.
     * @return NoError, also when the file is not cached; else the download's
     * error.
     */
    KvError RefreshGrowingFile(const TableIdent &tbl_id,
                               TypedFileId file_id,
                               std::string_view branch_name,
                               uint64_t term,
                               uint64_t offset);

    ObjectStore &GetObjectStore()
    {
        return obj_store_;
    }

    KvError ReadArchiveFileAndDelete(const TableIdent &tbl_id,
                                     const std::string &filename,
                                     DirectIoBuffer &content);

    bool NeedPrewarm() const override;
    void RunPrewarm() override;
    // Writes buffer contents starting at offset within filename.
    KvError WriteFile(const TableIdent &tbl_id,
                      std::string_view filename,
                      const DirectIoBuffer &buffer,
                      uint64_t flags,
                      uint64_t offset = 0);
    size_t LocalCacheRemained() const
    {
        return shard_local_space_limit_ - used_local_space_;
    }
    /**
     * @brief Get the current size of locally cached files in bytes.
     * @return Total size in bytes.
     */
    size_t GetLocalSpaceUsed() const override;

    /**
     * @brief Get the local space limit for this shard in bytes.
     * @return Local space limit in bytes.
     */
    size_t GetLocalSpaceLimit() const override;
    size_t ActivePrewarmTasks() const
    {
        return active_prewarm_tasks_;
    }
    // Cloud mode does not need fsync.
    int Fdatasync(FdIdx fd) override
    {
        return 0;
    }
    KvError FdatasyncFiles(const TableIdent &tbl_id,
                           std::span<LruFD::Ref> fds) override
    {
        return KvError::NoError;
    }
    void RegisterPrewarmActive();
    void UnregisterPrewarmActive();
    bool HasPrewarmPending() const;
    bool PopPrewarmFile(PrewarmFile &file);
    void ClearPrewarmFiles();
    void StopAllPrewarmTasks();
    void AcquireCloudSlot(KvTask *task);
    void ReleaseCloudSlot(size_t count = 1);
    void EnqueueCloudReadyTask(ObjectStore::Task *task);
    void ProcessCloudReadyTasks(Shard *shard);
    bool AppendPrewarmFiles(std::vector<PrewarmFile> &files);
    size_t GetPrewarmPendingCount() const;
    void MarkPrewarmListingComplete();
    bool IsPrewarmListingComplete() const;
    size_t GetPrewarmFilesPulled() const;
    void RecycleBuffers(std::vector<DirectIoBuffer> &buffers);
    void RecycleBuffer(DirectIoBuffer buffer);
    DirectIoBufferPool &GetDirectIoBufferPool();
    bool HasCloudBufferPool() const override
    {
        return true;
    }
    DirectIoBuffer AcquireCloudBuffer(KvTask *task) override;
    void ReleaseCloudBuffer(DirectIoBuffer buffer) override;
    void AcquireUploadStateBuffers(KvTask *task,
                                   std::span<DirectIoBuffer> buffers) override;
    void ReleaseUploadStateBuffer(DirectIoBuffer buffer) override;
    PrewarmStats &GetPrewarmStats()
    {
        return prewarm_stats_;
    }
    const PrewarmStats &GetPrewarmStats() const
    {
        return prewarm_stats_;
    }
    bool HasPrewarmWorkers() const
    {
        return !prewarmers_.empty();
    }

    void OnFileRangeWritePrepared(const TableIdent &tbl_id,
                                  TypedFileId file_id,
                                  std::string_view branch_name,
                                  uint64_t term,
                                  uint64_t offset,
                                  std::string_view data) override;
    // Called when append-mode writing switches away from a data or segment
    // file. Upload success marks that file clean; failure aborts the task.
    KvError OnDataFileSealed(const TableIdent &tbl_id,
                             TypedFileId file_id) override;
    KvError AppendManifest(const TableIdent &tbl_id,
                           std::string_view log,
                           uint64_t offset) override;

    std::pair<ManifestFilePtr, KvError> GetManifest(
        const TableIdent &tbl_id) override;
    std::pair<ManifestFilePtr, KvError> RefreshManifest(
        const TableIdent &tbl_id, std::string_view archive_tag);
    KvError TryCleanupLocalPartitionDir(const TableIdent &tbl_id) override;
    void ScheduleLocalFileCleanup(const TableIdent &tbl_id,
                                  const std::vector<std::string> &filenames);
    void RegisterDirBusy(const TableIdent &tbl_id) override;
    void UnregisterDirBusy(const TableIdent &tbl_id) override;
    bool HasDirBusy(const TableIdent &tbl_id) const override;
    bool IsDirEvicting(const TableIdent &tbl_id) const override;
    // Downloads the cloud file and writes it into the local file from offset.
    KvError DownloadFile(const TableIdent &tbl_id,
                         TypedFileId file_id,
                         std::string_view branch_name,
                         uint64_t term,
                         bool download_to_exist = false,
                         uint64_t offset = 0);
    KvError CloseFile(LruFD::Ref fd) override;

    /**
     * @brief Reads a data store shard's term file, CURRENT_TERM_<branch>_<id>,
     * from the cloud. Run from a task.
     *
     * @param branch_name The branch.
     * @param ds_shard_id The data store shard.
     * @return {term, etag, error}; {0, "", NotFound} when the file does not
     * exist.
     */
    std::tuple<uint64_t, std::string, KvError> ReadTermFile(
        std::string_view branch_name, DsShardId ds_shard_id);
    /**
     * @brief Finds the largest term a data store shard's data was written in:
     * the one in its term file or, when that does not exist, the largest one
     * in the names of the store's files. Changes nothing. Run from a task.
     *
     * @param ds_shard_id The data store shard.
     * @return {term, error}; {0, NoError} when there is no data.
     */
    std::pair<uint64_t, KvError> FindLargestTerm(DsShardId ds_shard_id);
    /**
     * @brief Raises a data store shard's term file, CURRENT_TERM_<branch>_<id>,
     * to a term with a compare-and-swap, or learns that a newer term holds
     * it. Run from a task.
     *
     * Reads the file, then uploads the term only if the file is still the
     * version read: with If-Match on its etag, or with If-None-Match "*" when
     * it did not exist. A concurrent writer makes the upload fail, and the
     * swap reads the file again, up to 10 attempts in all.
     *
     * @param branch_name The branch.
     * @param ds_shard_id The data store shard.
     * @param term The term to write.
     * @return NoError, also when the file already holds @p term; ExpiredTerm
     * if it holds a newer term; CloudErr when every attempt lost a race; else
     * the read's or the upload's error.
     */
    KvError UpsertTermFile(std::string_view branch_name,
                           DsShardId ds_shard_id,
                           uint64_t term);

private:
    void WaitForCloudTasksToDrain();
    /**
     * @brief Waits for a cloud slot (AcquireCloudSlot) to load a manifest or to
     * refresh a cached file.
     *
     * A task whose data store shard is being detached gets none and ends: the
     * detach waits for the shard's tasks and then drops what they loaded, and a
     * refresh of the whole shard can have hundreds of them waiting here.
     *
     * @param task The running task.
     * @return NoError with a slot taken; NotRunning, without one, when the
     * shard is being detached.
     */
    KvError AcquireLoadSlot(KvTask *task);
    /**
     * @brief Lists a partition's manifests in the cloud, archives included.
     *
     * @param tbl_id The partition.
     * @param[out] suffixes The object names without the partition's directory
     * and without "manifest_".
     * @return NoError; NotRunning when the data store shard is being detached;
     * else the listing's error.
     */
    KvError ListCloudManifests(const TableIdent &tbl_id,
                               std::vector<std::string> &suffixes);
    /**
     * @brief Finds the highest term a partition has a manifest of in the
     * cloud. Archives do not count.
     *
     * @param tbl_id The partition.
     * @return {term, error}; NotFound when the partition has no manifest,
     * NotRunning when the data store shard is being detached.
     */
    std::pair<uint64_t, KvError> FindNewestManifestTerm(
        const TableIdent &tbl_id);
    /**
     * @brief Downloads a manifest of the active branch into memory. Changes
     * nothing, neither locally nor in the cloud.
     *
     * @param tbl_id The partition.
     * @param term The manifest's term.
     * @param[out] buffer The manifest. Give it back with RecycleBuffer.
     * @return NoError; NotFound when there is no such manifest; NotRunning when
     * the data store shard is being detached; else the download's error.
     */
    KvError DownloadManifestToBuffer(const TableIdent &tbl_id,
                                     uint64_t term,
                                     DirectIoBuffer &buffer);
    /**
     * @brief Says whether the prewarmer may cache a file: only a data, segment
     * or value file that the partition's manifest refers to and that cannot
     * grow any more.
     *
     * Uses the file ranges of the manifest this node loaded, or, for a
     * partition not loaded yet, those of the newest manifest in the cloud.
     *
     * @param file The file, as listed in the cloud.
     * @param file_id Its typed file id.
     * @return {whether to download it, error}. No manifest is not an error.
     */
    std::pair<bool, KvError> ShouldPrewarm(const PrewarmFile &file,
                                           TypedFileId file_id);
    /**
     * @brief Unlinks a closed file from the local cache.
     * @param key The file.
     * @return NoError, also when the file is not cached; else the unlink's
     * error.
     */
    KvError DropClosedFile(const FileKey &key);
    FileKey BuildFileKey(const LruFD &fd) const;
    void RegisterClosedFileAndTryGc(FileKey key);

private:
    int CreateFile(LruFD::Ref dir_fd,
                   TypedFileId file_id,
                   std::string_view branch_name,
                   uint64_t term) override;
    int OpenFile(const TableIdent &tbl_id,
                 TypedFileId file_id,
                 uint64_t flags,
                 uint64_t mode,
                 std::string_view branch_name,
                 uint64_t term = 0,
                 bool skip_cloud_lookup = false) override;
    void WaitForEvictingPath(const TableIdent &tbl_id,
                             TypedFileId file_id,
                             std::string_view branch_name,
                             uint64_t term) override;
    bool StartEvictingPath(const TableIdent &tbl_id,
                           TypedFileId file_id,
                           std::string_view branch_name,
                           uint64_t term) override;
    void FinishEvictingPath(const TableIdent &tbl_id,
                            TypedFileId file_id,
                            std::string_view branch_name,
                            uint64_t term) override;
    KvError SyncFile(LruFD::Ref fd) override;
    KvError SyncFiles(const TableIdent &tbl_id,
                      std::span<LruFD::Ref> fds) override;

    KvError UploadFile(const TableIdent &tbl_id,
                       std::string filename,
                       WriteTask *owner,
                       std::string_view payload = {},
                       bool wait_for_completion = true,
                       FdIdx cached_fd = {-1, false});
    KvError UploadFiles(const TableIdent &tbl_id,
                        std::vector<std::pair<std::string, FdIdx>> files);
    /**
     * @brief Read file prefix from disk for upload fallback.
     *
     * When in-memory buffered bytes only cover a file tail (e.g., recent
     * appends), this reads the file prefix [0, prefix_len) from disk directly
     * into the destination buffer.
     *
     * @param tbl_id Table identifier
     * @param filename File name to read
     * @param prefix_len Number of bytes to read from file start
     * @param buffer Destination buffer
     * @param dst_offset Byte offset in destination buffer to place the prefix
     *
     * @return KvError::NoError on success, error code on failure
     */
    KvError ReadFilePrefix(const TableIdent &tbl_id,
                           std::string_view filename,
                           size_t prefix_len,
                           DirectIoBuffer &buffer,
                           size_t dst_offset);
    /**
     * @brief Read file prefix using a cached FD (inode-based) instead of
     * opening a new FD by path.
     *
     * This avoids a race where a concurrent rename() replaces the file on
     * disk between a write and the subsequent prefix read for upload.  The
     * cached FD references the inode directly, so it is immune to path-level
     * replacement.
     */
    KvError ReadFilePrefix(const TableIdent &tbl_id,
                           std::string_view filename,
                           size_t prefix_len,
                           DirectIoBuffer &buffer,
                           size_t dst_offset,
                           FdIdx cached_fd);

    void IncrementClosedFileCount(const TableIdent &tbl_id);
    void DecrementClosedFileCount(const TableIdent &tbl_id);
    bool HasTrackedLocalFiles(const TableIdent &tbl_id) const;
    bool DequeClosedFile(const FileKey &key);
    void EnqueClosedFile(FileKey key);
    bool HasEvictableFile() const;
    int ReserveCacheSpace(size_t size);
    /**
     * @brief Makes a downloaded manifest the partition's local manifest of the
     * shard's term, tracked as a cached file. The cloud may have no manifest
     * of that term: without the tracking, opening the file would look for it
     * there.
     * @param tbl_id The partition.
     * @param dir_fd The partition's open directory.
     * @param filename The downloaded manifest in that directory.
     * @return The error of the rename, if any.
     */
    KvError PromoteLocalManifest(const TableIdent &tbl_id,
                                 FdIdx dir_fd,
                                 const std::string &filename);
    /**
     * @brief Opens the manifest that PromoteLocalManifest() put in place.
     * @param tbl_id The partition.
     * @return The manifest; TryAgain if it was evicted meanwhile.
     */
    std::pair<ManifestFilePtr, KvError> OpenPromotedManifest(
        const TableIdent &tbl_id);
    size_t EstimateFileSize(TypedFileId file_id) const;
    size_t EstimateFileSize(std::string_view filename) const;
    void InitBackgroundJob() override;
    KvError RestoreLocalCacheState();
    /**
     * @brief Register pre-existing cached files for one partition on warm
     * start.
     *
     * Walks a single partition directory and registers every cacheable file
     * (data, manifest, or segment) with the closed-file LRU so the shard can
     * serve reads from the local cache instead of re-downloading from the
     * object store. Removes stray `*.tmp` leftovers, rejects unknown file
     * types, and bumps the shard's `used_local_space_`. Invoked once per
     * partition by `RestoreLocalCacheState()` during `Init()` when
     * `allow_reuse_local_caches` is set.
     *
     * @param tbl_id Table identifier for the partition being restored
     * @param table_path Absolute filesystem path to the partition directory
     * @param restored_files In/out counter incremented by the number of files
     * registered
     * @param restored_bytes In/out counter incremented by the total estimated
     * bytes of the registered files
     *
     * @return KvError::NoError on success, error code on failure
     */
    KvError RestoreFilesForTable(const TableIdent &tbl_id,
                                 const fs::path &table_path,
                                 size_t &restored_files,
                                 size_t &restored_bytes);
    std::pair<size_t, size_t> TrimRestoredCacheUsage();
    FileKey EvictingPathKey(const TableIdent &tbl_id,
                            TypedFileId file_id,
                            std::string_view branch_name,
                            uint64_t term) const;
    void WaitForEvictingKey(const FileKey &key);
    bool StartEvictingKey(FileKey key);
    void FinishEvictingKey(const FileKey &key);
    bool IsEvictingKey(const FileKey &key) const;

    struct CachedFile
    {
        CachedFile() = default;
        const FileKey *key_;

        void Deque()
        {
            prev_->next_ = next_;
            next_->prev_ = prev_;
            prev_ = nullptr;
            next_ = nullptr;
        }
        void EnqueNext(CachedFile *node)
        {
            node->next_ = next_;
            node->next_->prev_ = node;
            next_ = node;
            node->prev_ = this;
        }
        CachedFile *prev_{nullptr};
        CachedFile *next_{nullptr};
    };

    /**
     * @brief Locally cached files that are not currently opened.
     */
    std::unordered_map<FileKey, CachedFile> closed_files_;
    struct EvictingPath
    {
        WaitingZone waiting_;
    };
    std::unordered_map<FileKey, EvictingPath> evicting_paths_;
    std::unordered_set<FileKey> pending_gc_cleanup_;
    std::unordered_map<TableIdent, size_t> closed_file_counts_;
    std::deque<TableIdent> pending_dir_cleanup_;
    std::unordered_set<TableIdent> pending_busy_dir_cleanup_;
    std::unordered_map<TableIdent, uint32_t> dir_busy_counts_;
    CachedFile lru_file_head_;
    CachedFile lru_file_tail_;
    size_t used_local_space_{0};
    size_t shard_local_space_limit_{0};

    /**
     * @brief A background task to evict cached files when local space is full.
     */
    class FileCleaner : public KvTask
    {
    public:
        explicit FileCleaner(CloudStoreMgr *io_mgr) : io_mgr_(io_mgr)
        {
        }
        TaskType Type() const override;
        void Run();
        void Shutdown();

        WaitingZone requesting_;

    private:
        CloudStoreMgr *io_mgr_;
        bool killed_{true};
    };

    FileCleaner file_cleaner_;
    std::vector<std::unique_ptr<Prewarmer>> prewarmers_;
    size_t active_prewarm_tasks_{0};

    // Prewarm queue management
    moodycamel::ConcurrentQueue<ObjectStore::Task *> cloud_ready_tasks_;
    moodycamel::ConcurrentQueue<PrewarmFile> prewarm_queue_;
    static constexpr size_t kMaxPrewarmPendingFiles = 1000;
    std::atomic<bool> prewarm_listing_complete_{false};
    std::atomic<size_t> prewarm_queue_size_{0};    // Accurate size tracking
    std::atomic<size_t> prewarm_files_pulled_{0};  // Track files consumed

    // Store shard ID for worker notification
    size_t shard_id_{0};

    // Prewarm statistics
    PrewarmStats prewarm_stats_;
    /**
     * @brief File ranges of the partitions the current prewarm round met before
     * their roots were loaded. Cleared when the round ends.
     */
    std::unordered_map<TableIdent, BranchFileMapping> prewarm_file_ranges_;

    DirectIoBufferPool direct_io_buffer_pool_;
    ObjectStore obj_store_;
    CloudStorageService *cloud_service_{nullptr};

    size_t inflight_cloud_slots_{0};
    WaitingZone cloud_slot_waiting_;
    size_t inflight_cloud_buffers_{0};
    /**
     * Of inflight_cloud_buffers_, those taken for upload states of write
     * tasks and not given back yet (AcquireUploadStateBuffers).
     */
    size_t upload_state_buffers_{0};
    WaitingZone cloud_buffer_waiting_;

    friend class Prewarmer;
    friend class PrewarmService;
};

class StandbyStoreMgr final : public IouringMgr
{
public:
    StandbyStoreMgr(const KvOptions *opts, uint32_t fd_limit);
    void Stop() override;

    std::pair<ManifestFilePtr, KvError> GetManifest(
        const TableIdent &tbl_id) override;

    std::pair<ManifestFilePtr, KvError> RefreshManifest(
        const TableIdent &tbl_id);

private:
    /**
     * @brief Opens the manifest of the shard's current term, also while
     * InstallCheckpoint puts a new one in its place.
     * @param tbl_id The partition.
     * @return The old manifest or the new one; NotFound if there is none.
     */
    std::pair<ManifestFilePtr, KvError> OpenManifest(const TableIdent &tbl_id);
    void WaitForStandbyTasksToDrain();
    std::string BuildRemoteFilePath(const TableIdent &tbl_id,
                                    std::string_view filename) const;
    int RunRsync(const std::string &remote, const std::string &dst);
    std::atomic<size_t> inflight_standby_tasks_{0};

    std::string remote_addr_;
};

class MemStoreMgr : public AsyncIoManager
{
public:
    MemStoreMgr(const KvOptions *opts);
    KvError Init(Shard *shard) override;
    void Submit() override {};
    void PollComplete() override {};

    std::pair<Page, KvError> ReadPage(const TableIdent &tbl_id,
                                      FilePageId file_page_id,
                                      Page page) override;
    KvError ReadPages(const TableIdent &tbl_id,
                      std::span<FilePageId> page_ids,
                      std::vector<Page> &pages) override;

    KvError WritePage(const TableIdent &tbl_id,
                      VarPage page,
                      FilePageId file_page_id) override;
    KvError SyncData(const TableIdent &tbl_id) override;
    KvError AbortWrite(const TableIdent &tbl_id) override;

    KvError AppendManifest(const TableIdent &tbl_id,
                           std::string_view log,
                           uint64_t offset) override;
    KvError SwitchManifest(const TableIdent &tbl_id,
                           std::string_view snapshot) override;
    KvError CreateArchive(const TableIdent &tbl_id,
                          std::string_view branch_name,
                          uint64_t term,
                          std::string_view snapshot,
                          std::string_view tag) override;
    KvError DeleteArchive(const TableIdent &tbl_id,
                          std::string_view branch_name,
                          uint64_t term,
                          std::string_view tag) override;
    KvError WriteBranchManifest(const TableIdent &tbl_id,
                                std::string_view branch_name,
                                uint64_t term,
                                std::string_view snapshot) override;
    KvError DeleteBranchFiles(const TableIdent &tbl_id,
                              std::string_view branch_name,
                              uint64_t term) override;
    std::pair<ManifestFilePtr, KvError> GetManifest(
        const TableIdent &tbl_id) override;

    size_t GetOpenFileCount() const override
    {
        return 0;  // MemStoreMgr doesn't use file descriptors
    }

    size_t GetOpenFileLimit() const override
    {
        return 0;  // MemStoreMgr doesn't use file descriptors
    }

    size_t GetLocalSpaceUsed() const override
    {
        return 0;  // MemStoreMgr doesn't use local file caching
    }

    size_t GetLocalSpaceLimit() const override
    {
        return 0;  // MemStoreMgr doesn't use local file caching
    }

    KvError DropManifest(const TableIdent &tbl_id) override;

    class Manifest : public ManifestFile
    {
    public:
        explicit Manifest(std::string_view content) : content_(content) {};
        KvError Read(char *dst, size_t n) override;
        KvError SkipPadding(size_t n) override;

    private:
        std::string_view content_;
    };

private:
    struct Partition
    {
        std::vector<std::unique_ptr<char[]>> pages;
        std::string wal;
    };
    std::unordered_map<TableIdent, Partition> store_;
    std::unordered_map<TableIdent, std::unordered_map<std::string, std::string>>
        manifests_;
    std::mutex manifest_mutex_;
};

}  // namespace eloqstore
