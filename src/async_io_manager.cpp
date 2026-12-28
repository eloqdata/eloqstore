#include "async_io_manager.h"

#include <dirent.h>
#include <fcntl.h>
#include <glog/logging.h>
#include <liburing.h>
#include <liburing/io_uring.h>
#include <linux/openat2.h>
#include <signal.h>
#include <spawn.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <boost/algorithm/string/predicate.hpp>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <memory>
#include <span>
#include <string>
#include <system_error>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "error.h"
#include "global_registered_memory.h"
#include "replayer.h"
#include "tasks/write_task.h"
#include "utils.h"

#ifdef ELOQ_MODULE_ENABLED
#include <bthread/bthread.h>
#include <bthread/eloq_module.h>
#endif

#include "absl/strings/string_view.h"
#include "cloud_storage_service.h"
#include "coding.h"
#include "common.h"
#include "eloq_store.h"
#include "fail_point.h"
#include "file_gc.h"
#include "kill_point.h"
#include "kv_options.h"
#include "standby_service.h"
#include "storage/root_meta.h"
#include "storage/shard.h"
#include "tasks/task.h"
#include "tasks/write_task.h"

extern char **environ;

namespace eloqstore
{
namespace fs = std::filesystem;

namespace
{
constexpr std::string_view kManifestTmp = "manifest.tmp";
constexpr std::string_view kDirectoryEvictingPath = "<directory>";

WriteTask *CurrentWriteTask()
{
    KvTask *task = ThdTask();
    if (task == nullptr)
    {
        return nullptr;
    }
    switch (task->Type())
    {
    case TaskType::BatchWrite:
    case TaskType::BackgroundWrite:
        return static_cast<WriteTask *>(task);
    default:
        return nullptr;
    }
}

/**
 * @brief Count one page a batch-write task read from a data file, by the
 * type of the page. Nothing is counted for other tasks: reads and scans are
 * expected to read, and compaction counts its reads itself.
 * @param page The page that was read.
 */
void CountWriteTaskPageRead(const char *page)
{
    KvTask *task = ThdTask();
    if (task == nullptr || task->Type() != TaskType::BatchWrite)
    {
        return;
    }
    KvSeparationStats::Field field = KvSeparationStats::kWritePageReadsOther;
    switch (TypeOfPage(page))
    {
    case PageType::Data:
        field = KvSeparationStats::kWritePageReadsKey;
        break;
    case PageType::NonLeafIndex:
    case PageType::LeafIndex:
        field = KvSeparationStats::kWritePageReadsIndex;
        break;
    default:
        break;
    }
    shard->KvSepCounters().Add(field);
}

/**
 * @brief Who the running task is, for the range-read counters of the data
 * stream.
 * @return The reader class of the running task.
 */
KvSeparationStats::ValueReader ThdValueReader()
{
    KvTask *task = ThdTask();
    if (task == nullptr)
    {
        return KvSeparationStats::kOtherReader;
    }
    switch (task->Type())
    {
    case TaskType::Read:
        return KvSeparationStats::kPointRead;
    case TaskType::Scan:
        return KvSeparationStats::kScan;
    case TaskType::BackgroundWrite:
        return KvSeparationStats::kGc;
    default:
        return KvSeparationStats::kOtherReader;
    }
}

/**
 * @brief Count one device read of the data stream: a run of pages inside one
 * value file.
 * @param reader Who issued it.
 * @param pages Pages in the run.
 * @param run_in_range Number of this run inside its range, from 1. The
 * second run of a range marks the range as split at a file boundary.
 */
void CountValueRead(KvSeparationStats::ValueReader reader,
                    uint32_t pages,
                    uint32_t run_in_range)
{
    KvSeparationCounters &counters = shard->KvSepCounters();
    counters.Add(KvSeparationStats::ValueReadField(
        reader, KvSeparationStats::kRequests));
    counters.Add(
        KvSeparationStats::ValueReadField(reader, KvSeparationStats::kPages),
        pages);
    if (run_in_range == 2)
    {
        counters.Add(KvSeparationStats::ValueReadField(
            reader, KvSeparationStats::kSplits));
    }
}

}  // namespace

char *VarPagePtr(const VarPage &page)
{
    char *ptr = nullptr;
    switch (VarPageType(page.index()))
    {
    case VarPageType::MemCachedPage:
        ptr = std::get<MemCachedPage::Handle>(page)->PagePtr();
        break;
    case VarPageType::DataPage:
        ptr = std::get<DataPage>(page).PagePtr();
        break;
    case VarPageType::OverflowPage:
        ptr = std::get<OverflowPage>(page).PagePtr();
        break;
    case VarPageType::Page:
        ptr = std::get<Page>(page).Ptr();
        break;
    }
    assert(!((uint64_t) ptr & (page_align - 1)));
    return ptr;
}

bool VarPageRegistered(const VarPage &page)
{
    switch (VarPageType(page.index()))
    {
    case VarPageType::MemCachedPage:
    {
        const MemCachedPage::Handle &handle =
            std::get<MemCachedPage::Handle>(page);
        return handle.Get() != nullptr && handle->IsRegistered();
    }
    case VarPageType::DataPage:
        return std::get<DataPage>(page).IsRegistered();
    case VarPageType::OverflowPage:
        return std::get<OverflowPage>(page).IsRegistered();
    case VarPageType::Page:
        return std::get<Page>(page).IsRegistered();
    }
    return false;
}

std::unique_ptr<AsyncIoManager> AsyncIoManager::Instance(const EloqStore *store,
                                                         uint32_t fd_limit)
{
    const KvOptions *opts = &store->Options();
    if (opts->store_path.empty())
    {
        return std::make_unique<MemStoreMgr>(opts);
    }
    StoreMode mode = store->Mode();
    std::unique_ptr<AsyncIoManager> mgr;
    switch (mode)
    {
    case StoreMode::Cloud:
        mgr = std::make_unique<CloudStoreMgr>(
            opts, fd_limit, store->CloudService());
        break;
    case StoreMode::StandbyReplica:
    case StoreMode::StandbyMaster:
        mgr = std::make_unique<StandbyStoreMgr>(opts, fd_limit);
        break;
    case StoreMode::Local:
    default:
        mgr = std::make_unique<IouringMgr>(opts, fd_limit);
        break;
    }
    return mgr;
}

bool AsyncIoManager::IsIdle()
{
    return true;
}

namespace
{
/** @brief A share in one word, for an atomic; 0 is not a valid one. */
uint64_t Pack(RateBudget::Share share)
{
    assert(share.part_ > 0 && share.part_ <= share.total_);
    return (uint64_t{share.part_} << 32) | share.total_;
}

/**
 * @brief A part of a limit.
 * @param limit The limit; 0 for none.
 * @param part The part, at most 1.
 * @return At least 1 for a limit that is set, since 0 would mean no limit.
 */
uint64_t PartOf(double limit, double part)
{
    return limit == 0
               ? 0
               : std::max<uint64_t>(static_cast<uint64_t>(limit * part), 1);
}
}  // namespace

void RateBudget::SetLimits(const Limits &limits)
{
    limits_ = limits;
    limits_.write_pct_ = std::clamp<uint32_t>(limits.write_pct_, 1, 99);
    burst_us_ = uint64_t{std::max<uint32_t>(limits.burst_ms_, 1)} * 1000;
    ApplyShares();
    ApplyPace();
}

void RateBudget::SetShare(Share share)
{
    share_.store(Pack(share), std::memory_order_relaxed);
}

void RateBudget::SetWriteShare(size_t disk, Share share)
{
    disks_[disk].share_.store(Pack(share), std::memory_order_relaxed);
}

void RateBudget::ApplyShares()
{
    applied_share_ = share_.load(std::memory_order_relaxed);
    auto part_of = [](uint64_t share)
    { return static_cast<double>(share >> 32) / (share & UINT32_MAX); };
    const double of_all = part_of(applied_share_);

    // The part of each limit that belongs to writes. A write limit in bytes
    // takes the same amount of operations from the limit on those.
    double ops_part = limits_.write_pct_ / 100.0;
    double bytes_part = ops_part;
    double write_bytes = limits_.bytes_ * bytes_part;
    if (limits_.write_bytes_ != 0)
    {
        const double bytes = limits_.write_bytes_;
        ops_part = limits_.ops_ == 0
                       ? 0
                       : std::min(bytes / limits_.write_unit_ / limits_.ops_,
                                  kMaxWritePart);
        bytes_part = limits_.bytes_ == 0
                         ? 0
                         : std::min(bytes / limits_.bytes_, kMaxWritePart);
        write_bytes = limits_.bytes_ == 0 ? bytes : limits_.bytes_ * bytes_part;
    }
    const double write_ops = limits_.ops_ * ops_part;

    // A shard may have more of one disk's writes than of the rest. Its reads
    // still get its share of what the writes of all shards leave, so that all
    // shares together are the whole limit.
    const double num_disks = disks_.size();
    fg_ops_share_ = PartOf(limits_.ops_ * num_disks, of_all * (1 - ops_part));
    fg_bytes_share_ =
        PartOf(limits_.bytes_ * num_disks, of_all * (1 - bytes_part));
    for (DiskWrites &disk : disks_)
    {
        disk.applied_share_ = disk.share_.load(std::memory_order_relaxed);
        const double part =
            disk.applied_share_ == 0 ? of_all : part_of(disk.applied_share_);
        disk.full_ops_ = PartOf(write_ops, part);
        disk.full_bytes_ = PartOf(write_bytes, part);
    }
}

void RateBudget::ApplyPace()
{
    fg_ops_rate_ = fg_ops_share_;
    fg_bytes_rate_ = fg_bytes_share_;
    double full = 0;
    double paced = 0;
    for (DiskWrites &disk : disks_)
    {
        const double pace = disk.pace_.Pace();
        disk.ops_rate_ = PartOf(disk.full_ops_, pace);
        disk.bytes_rate_ = PartOf(disk.full_bytes_, pace);
        // A limit that only writes have leaves the foreground without one.
        if (limits_.ops_ != 0)
        {
            fg_ops_rate_ += disk.full_ops_ - disk.ops_rate_;
        }
        if (limits_.bytes_ != 0)
        {
            fg_bytes_rate_ += disk.full_bytes_ - disk.bytes_rate_;
        }
        const double weight =
            disk.full_bytes_ != 0 ? disk.full_bytes_ : disk.full_ops_;
        full += weight;
        paced += weight * pace;
    }
    applied_pace_.store(full == 0 ? 1 : paced / full,
                        std::memory_order_relaxed);
}

void RateBudget::UpdateRates(uint64_t now_us)
{
    bool changed = false;
    if (share_.load(std::memory_order_relaxed) != applied_share_ ||
        std::any_of(disks_.begin(),
                    disks_.end(),
                    [](const DiskWrites &disk) {
                        return disk.share_.load(std::memory_order_relaxed) !=
                               disk.applied_share_;
                    }))
    {
        ApplyShares();
        changed = true;
    }
    for (DiskWrites &disk : disks_)
    {
        if (disk.pace_.Due(now_us))
        {
            disk.pace_.Update(now_us,
                              disk.written_ops_,
                              disk.written_bytes_,
                              disk.full_ops_,
                              disk.full_bytes_);
            changed = true;
        }
    }
    if (changed)
    {
        ApplyPace();
    }
}

bool RateBudget::Positive(RateClass io_class) const
{
    if (io_class == RateClass::BackgroundRead)
    {
        return (fg_ops_rate_ == 0 || bg_read_ops_bal_ > 0) &&
               (fg_bytes_rate_ == 0 || bg_read_bytes_bal_ > 0);
    }
    assert(io_class == RateClass::Foreground);
    return (fg_ops_rate_ == 0 || fg_ops_bal_ > 0) &&
           (fg_bytes_rate_ == 0 || fg_bytes_bal_ > 0);
}

const RateBudget::DiskWrites *RateBudget::Lender() const
{
    auto it = std::find_if(disks_.begin(),
                           disks_.end(),
                           [](const DiskWrites &disk) {
                               return disk.waiting_.Empty() && disk.Positive();
                           });
    return it == disks_.end() ? nullptr : &*it;
}

WaitingZone &RateBudget::Zone(RateClass io_class, size_t disk)
{
    switch (io_class)
    {
    case RateClass::Background:
        return disks_[disk].waiting_;
    case RateClass::BackgroundRead:
        return bg_read_waiting_;
    case RateClass::Foreground:
        break;
    }
    return waiting_;
}

bool RateBudget::CanAdmit(RateClass io_class, size_t disk) const
{
    if (io_class == RateClass::Background)
    {
        // Background never borrows. Symmetric borrowing was tried and
        // reverted (2026-07-22): a closed-loop foreground's waiting zone
        // empties for microseconds between completion and resubmission,
        // and in those windows storm-driven background (whose demand is
        // effectively unbounded) skimmed the foreground refill wholesale —
        // measured as bg_rate_borrowed ~2M ops/shard per storm, foreground
        // QPS 183K -> 116K, p99.9 720 µs -> 5.6 ms. Foreground's share is
        // a guarantee AGAINST background; it must hold no matter how idle
        // foreground momentarily looks.
        return disks_[disk].Positive();
    }
    if (Positive(io_class))
    {
        return true;
    }
    // Foreground may borrow the surplus of a disk's writes while no write to
    // that disk is queued. Requiring a positive lender balance means surplus
    // is lent, never debt — those writes restart at worst one IO-cost below
    // zero when their demand returns. Lending in this direction can only
    // reduce device contention for the class the tail contract protects.
    return io_class == RateClass::Foreground && Lender() != nullptr;
}

void IouringMgr::AcquireIoWindow(uint32_t cost)
{
    if (io_window_cap_ == 0)
    {
        return;
    }
    // Class-blind FIFO with the oversized-request escape (cost above the
    // cap admits alone once the window drains).
    // Queue behind existing waiters so arrival order is preserved.
    auto inflight = [this]
    { return io_window_inflight_.load(std::memory_order_relaxed); };
    if (!io_window_waiting_.Empty() ||
        (inflight() + cost > io_window_cap_ && inflight() != 0))
    {
        io_window_blocked_.fetch_add(1, std::memory_order_relaxed);
        do
        {
            io_window_waiting_.Wait(ThdTask());
        } while (inflight() + cost > io_window_cap_ && inflight() != 0);
    }
    const uint32_t now_inflight = inflight() + cost;
    io_window_inflight_.store(now_inflight, std::memory_order_relaxed);
    if (now_inflight > io_window_hwm_.load(std::memory_order_relaxed))
    {
        io_window_hwm_.store(now_inflight, std::memory_order_relaxed);
    }
}

void IouringMgr::ReleaseIoWindow(uint32_t cost)
{
    if (io_window_cap_ == 0)
    {
        return;
    }
    const uint32_t cur = io_window_inflight_.load(std::memory_order_relaxed);
    assert(cur >= cost);
    io_window_inflight_.store(cur - cost, std::memory_order_relaxed);
    // Each freed command can admit at most one waiter; over-waking is safe
    // (woken tasks re-check and re-wait).
    io_window_waiting_.WakeN(cost);
}

void RateBudget::Charge(uint32_t ops,
                        uint64_t bytes,
                        RateClass io_class,
                        size_t disk)
{
    // Debt semantics: subtract the full cost, letting the balance go
    // negative. Callers guarantee CanAdmit(io_class) held at the moment
    // of the charge. A balance is debited ONLY when its dimension is
    // enabled (rate != 0): a disabled dimension is never refilled and
    // never consulted by Positive(), so debiting it would drive it
    // monotonically negative to int64 overflow on a long-lived shard.
    const int64_t ops_cost = int64_t{ops} * kScale;
    const int64_t bytes_cost = static_cast<int64_t>(bytes) * kScale;
    if (io_class == RateClass::BackgroundRead)
    {
        assert(Positive(io_class));
        if (fg_ops_rate_ != 0)
        {
            bg_read_ops_bal_ -= ops_cost;
        }
        if (fg_bytes_rate_ != 0)
        {
            bg_read_bytes_bal_ -= bytes_cost;
        }
        bg_read_admitted_ops_.fetch_add(ops, std::memory_order_relaxed);
        bg_read_admitted_bytes_.fetch_add(bytes, std::memory_order_relaxed);
        return;
    }
    if (io_class == RateClass::Background)
    {
        // Background admits only on its own positive balances (CanAdmit
        // never lets it borrow), so a background charge always debits the
        // background buckets — the foreground debit is unreachable by
        // construction, not by luck.
        DiskWrites &writes = disks_[disk];
        assert(writes.Positive());
        writes.Debit(ops_cost, bytes_cost);
        writes.written_ops_ += ops;
        writes.written_bytes_ += bytes;
        bg_admitted_ops_.fetch_add(ops, std::memory_order_relaxed);
        bg_admitted_bytes_.fetch_add(bytes, std::memory_order_relaxed);
        return;
    }
    // Foreground: exhausted own balances mean this admission was granted
    // from the idle surplus of a disk's writes (CanAdmit's borrow arm) — the
    // debit lands on the lender so its refill repays the loan.
    const bool borrowed = !Positive(RateClass::Foreground);
    if (borrowed)
    {
        const DiskWrites *lender = Lender();
        assert(lender != nullptr);
        disks_[lender - disks_.data()].Debit(ops_cost, bytes_cost);
    }
    else
    {
        if (fg_ops_rate_ != 0)
        {
            fg_ops_bal_ -= ops_cost;
        }
        if (fg_bytes_rate_ != 0)
        {
            fg_bytes_bal_ -= bytes_cost;
        }
    }
    admitted_ops_.fetch_add(ops, std::memory_order_relaxed);
    admitted_bytes_.fetch_add(bytes, std::memory_order_relaxed);
    if (borrowed)
    {
        borrowed_ops_.fetch_add(ops, std::memory_order_relaxed);
    }
}

void RateBudget::Acquire(uint32_t ops,
                         uint64_t bytes,
                         RateClass io_class,
                         size_t disk)
{
    if (!Enabled())
    {
        return;
    }
    WaitingZone &zone = Zone(io_class, disk);
    if (zone.Empty() && CanAdmit(io_class, disk))
    {
        // Fast path: no queue and an admissible balance — charge inline.
        Charge(ops, bytes, io_class, disk);
        return;
    }
    // Queue behind existing waiters of the class (FIFO within class) with
    // the cost recorded for the waker: RefillAndWake peeks the FIFO head,
    // charges its recorded cost and only then wakes it, so wake counts
    // are exact for heterogeneous costs and a woken task never re-queues.
    // GrantWaiters is the ONLY waker of these zones, so by the time this
    // task resumes its cost has already been charged and there is nothing
    // left to do here; a second wake source must not be added without
    // extending this handshake.
    KvTask *task = ThdTask();
    task->rate_wait_ops_ = ops;
    task->rate_wait_bytes_ = bytes;
    std::atomic<uint64_t> *count = &blocked_count_;
    std::atomic<uint64_t> *waited_us = &blocked_us_;
    if (io_class == RateClass::Background)
    {
        count = &bg_blocked_count_;
        waited_us = &bg_blocked_us_;
    }
    else if (io_class == RateClass::BackgroundRead)
    {
        count = &bg_read_blocked_count_;
        waited_us = &bg_read_blocked_us_;
    }
    const uint64_t start_us = shard->ReadTimeMicroseconds();
    count->fetch_add(1, std::memory_order_relaxed);
    zone.Wait(task);
    waited_us->fetch_add(shard->DurationMicroseconds(start_us),
                         std::memory_order_relaxed);
}

void RateBudget::RefillReads(int64_t &fg_bal,
                             int64_t &bg_read_bal,
                             uint64_t rate,
                             uint64_t elapsed_us)
{
    if (rate == 0)
    {
        return;
    }
    const int64_t cap = static_cast<int64_t>(rate * burst_us_);
    const int64_t credit = static_cast<int64_t>(rate * elapsed_us);
    const bool needed = !bg_read_waiting_.Empty() || bg_read_bal <= 0;
    const int64_t guaranteed = needed ? credit * kBgReadMinPct / 100 : 0;
    fg_bal += credit - guaranteed;
    bg_read_bal += guaranteed;
    if (fg_bal > cap)
    {
        bg_read_bal += fg_bal - cap;
        fg_bal = cap;
    }
    bg_read_bal = std::min(bg_read_bal, cap);
}

void RateBudget::RefillAndWake(uint64_t now_us)
{
    if (now_us <= last_refill_us_)
    {
        return;
    }
    UpdateRates(now_us);
    // The elapsed time is clamped to the burst window, which has three
    // effects. (1) An idle gap banks at most one bucket of credit: a shard
    // idle for a second does not come back with a second's worth of
    // tokens, only rate x burst_us_. (2) The very first call is well
    // defined: last_refill_us_ is 0, so the raw elapsed would be the
    // absolute clock value; clamped, the budget simply starts with one
    // full bucket of allowance. (3) rate x elapsed cannot overflow int64
    // no matter how long the gap.
    const uint64_t elapsed = std::min(now_us - last_refill_us_, burst_us_);
    last_refill_us_ = now_us;
    auto refill = [elapsed, this](int64_t &bal, uint64_t rate)
    {
        if (rate == 0)
        {
            return;
        }
        const int64_t cap = static_cast<int64_t>(rate * burst_us_);
        bal = std::min(bal + static_cast<int64_t>(rate * elapsed), cap);
    };
    RefillReads(fg_ops_bal_, bg_read_ops_bal_, fg_ops_rate_, elapsed);
    RefillReads(fg_bytes_bal_, bg_read_bytes_bal_, fg_bytes_rate_, elapsed);
    for (DiskWrites &disk : disks_)
    {
        refill(disk.ops_bal_, disk.ops_rate_);
        refill(disk.bytes_bal_, disk.bytes_rate_);
    }
    // The classes have disjoint buckets, so grant each independently; the
    // admission test includes the borrow path, so a foreground waiter
    // whose lender just became idle-and-positive is granted too.
    GrantWaiters(RateClass::Foreground);
    for (size_t disk = 0; disk < disks_.size(); ++disk)
    {
        GrantWaiters(RateClass::Background, disk);
    }
    GrantWaiters(RateClass::BackgroundRead);
}

void RateBudget::GrantWaiters(RateClass io_class, size_t disk)
{
    // Peek-and-grant: charge the FIFO head's recorded cost on its behalf,
    // mark it granted, then wake it — exact wake counts with
    // heterogeneous costs, no over-waking, no re-queue churn. The debt
    // rule is preserved verbatim: each charge may drive the balance
    // negative, and the loop stops exactly where serialized admission
    // would.
    WaitingZone &zone = Zone(io_class, disk);
    while (!zone.Empty() && CanAdmit(io_class, disk))
    {
        KvTask *head = zone.Head();
        Charge(head->rate_wait_ops_, head->rate_wait_bytes_, io_class, disk);
        zone.WakeOne();
    }
}

IouringMgr::IouringMgr(const KvOptions *opts, uint32_t fd_limit)
    : AsyncIoManager(opts),
      fd_limit_(fd_limit),
      rate_budget_(opts->store_path.size()),
      written_bytes_(opts->store_path.size())
{
    memset(&ring_, 0, sizeof(ring_));
    io_stats_enabled_ = IoStatsEnabled();
    lru_fd_head_.next_ = &lru_fd_tail_;
    lru_fd_tail_.prev_ = &lru_fd_head_;

    uint32_t pool_size = options_->max_inflight_write;
    write_req_pool_ = std::make_unique<WriteReqPool>(pool_size);
    merged_write_req_pool_ = std::make_unique<MergedWriteReqPool>(pool_size);

    // Device admission control (docs/design/io_qos.md M4): the rate budget
    // (below) plus the optional class-blind in-flight command window. The
    // M1/M2 count budgets are retired; max_inflight_read / bg_read_ratio
    // are deprecated no-ops and max_inflight_write only sizes the request
    // pools above.
    io_window_cap_ = options_->max_inflight_io;

    // Device rate budget (docs/design/io_qos.md M4): the per-disk
    // provisioned limits. SetDiskShares() gives the shard its shares of them.
    const RateBudget::Limits limits{
        .ops_ = options_->disk_rate_limit_iops,
        .bytes_ = options_->disk_rate_limit_mbps * MB,
        .write_pct_ = options_->rate_bg_ratio,
        .write_bytes_ = options_->disk_write_limit_mbps * MB,
        .write_unit_ = options_->rate_limit_io_unit,
        .burst_ms_ = options_->rate_limit_burst_ms};
    rate_budget_.SetLimits(limits);
}

IouringMgr::~IouringMgr()
{
    if (ring_inited_)
    {
        if (buffers_registered_)
        {
            io_uring_unregister_buffers(&ring_);
            buffers_registered_ = false;
        }
        io_uring_unregister_files(&ring_);
        for (auto &[_, tbl] : tables_)
        {
            for (auto &[_, fd] : tbl.fds_)
            {
                if (fd.fd_ >= 0 && fd.reg_idx_ < 0)
                {
                    close(fd.fd_);
                }
            }
        }

        io_uring_queue_exit(&ring_);
    }
}

KvError IouringMgr::Init(Shard *shard)
{
    (void) shard;
    return KvError::NoError;
}

KvError IouringMgr::BootstrapRing(Shard *shard, GlobalMemoryConfig config)
{
    if (ring_inited_)
    {
        return KvError::NoError;
    }

    io_uring_params params = {};
    params.flags |= (IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN |
                     IORING_SETUP_TASKRUN_FLAG);
    const uint32_t sq_size = options_->io_queue_size;
    int ret = io_uring_queue_init_params(sq_size, &ring_, &params);
    if (ret < 0)
    {
        LOG(ERROR) << "failed to initialize io queue: " << ret;
        return KvError::IoFail;
    }
    ring_inited_ = true;

    if (fd_limit_ > 0)
    {
        ret = io_uring_register_files_sparse(&ring_, fd_limit_);
        LOG(INFO) << "register files sparse with fd_limit " << fd_limit_
                  << " ret " << ret;
        if (ret < 0)
        {
            LOG(ERROR) << "failed to reserve register file slots: " << ret;
            io_uring_queue_exit(&ring_);
            ring_inited_ = false;
            return KvError::OpenFileLimit;
        }
        free_reg_slots_.reserve(fd_limit_);
    }
    else
    {
        LOG(ERROR) << "fd_limit is zero, cannot register fixed files";
        io_uring_queue_exit(&ring_);
        ring_inited_ = false;
        return KvError::OpenFileLimit;
    }

    bool registered_buffers = false;
    size_t page_size = options_->data_page_size;
    size_t pool_bytes = (options_->buffer_pool_size / page_size) * page_size;
    constexpr size_t kMaxRegisteredBytes = 1ull << 30;  // 1 GiB per iovec.
    registered_buf_base_ = nullptr;
    registered_buf_stride_ = 0;
    registered_buf_shift_ = 0;
    registered_buf_count_ = 0;
    registered_last_slice_size_ = 0;
    write_buf_.reset();
    write_buf_size_ = 0;
    write_buf_pool_size_ = 0;
    write_buf_count_ = 0;
    write_buf_index_base_ = 0;

    std::unique_ptr<char, decltype(&std::free)> page_buffer{nullptr,
                                                            &std::free};
    std::vector<iovec> iovecs;
    uint16_t page_iov_count = 0;

    if (pool_bytes > 0)
    {
        void *raw_ptr = nullptr;
        int aligned = posix_memalign(&raw_ptr, page_align, pool_bytes);
        if (aligned == 0 && raw_ptr != nullptr)
        {
            page_buffer.reset(static_cast<char *>(raw_ptr));
            memset(page_buffer.get(), 0, pool_bytes);
            size_t remaining = pool_bytes;
            size_t offset = 0;
            while (remaining > 0)
            {
                size_t chunk_size = std::min(remaining, kMaxRegisteredBytes);
                iovec iov = {.iov_base = page_buffer.get() + offset,
                             .iov_len = chunk_size};
                iovecs.push_back(iov);
                page_iov_count++;
                remaining -= chunk_size;
                offset += chunk_size;
            }
        }
        else
        {
            LOG(WARNING) << "posix_memalign failed for registered pool, error: "
                         << aligned;
        }
    }

    if (options_->data_append_mode && options_->write_buffer_ratio > 0.0 &&
        options_->write_buffer_size > 0 && options_->buffer_pool_size > 0)
    {
        size_t write_buf_size = options_->write_buffer_size;
        size_t write_pool_bytes = static_cast<size_t>(
            static_cast<double>(options_->buffer_pool_size) *
            options_->write_buffer_ratio);
        write_pool_bytes =
            std::min(write_pool_bytes, options_->buffer_pool_size);
        if (write_buf_size % page_align != 0 ||
            write_pool_bytes % page_align != 0)
        {
            size_t aligned_buf = (write_buf_size / page_align) * page_align;
            size_t aligned_pool = (write_pool_bytes / page_align) * page_align;
            LOG(WARNING) << "write buffer size not aligned, adjusted from "
                         << write_buf_size << "/" << write_pool_bytes << " to "
                         << aligned_buf << "/" << aligned_pool;
            write_buf_size = aligned_buf;
            write_pool_bytes = aligned_pool;
        }
        if (write_buf_size > 0 && write_pool_bytes >= write_buf_size)
        {
            void *raw_ptr = nullptr;
            int aligned =
                posix_memalign(&raw_ptr, page_align, write_pool_bytes);
            if (aligned == 0 && raw_ptr != nullptr)
            {
                write_buf_.reset(static_cast<char *>(raw_ptr));
                memset(write_buf_.get(), 0, write_pool_bytes);
                write_buf_size_ = write_buf_size;
                write_buf_pool_size_ = write_pool_bytes;
                write_buf_count_ =
                    static_cast<uint16_t>(write_pool_bytes / write_buf_size);
            }
            else
            {
                LOG(WARNING)
                    << "posix_memalign failed for write buffers, error: "
                    << aligned;
            }
        }
        else
        {
            LOG(WARNING)
                << "write_buffer_ratio is too small to allocate write buffers";
        }
    }

    if (write_buf_ != nullptr && write_buf_count_ > 0)
    {
        write_buf_index_base_ = static_cast<uint16_t>(iovecs.size());
        size_t offset = 0;
        for (uint16_t i = 0; i < write_buf_count_; ++i)
        {
            iovec iov = {.iov_base = write_buf_.get() + offset,
                         .iov_len = write_buf_size_};
            iovecs.push_back(iov);
            offset += write_buf_size_;
        }
        write_buf_slots_.clear();
        write_buf_slots_.resize(write_buf_count_);
        write_buf_free_ = nullptr;
        for (uint16_t i = 0; i < write_buf_count_; ++i)
        {
            WriteBufSlot *slot = &write_buf_slots_[i];
            slot->index = i;
            slot->next = write_buf_free_;
            write_buf_free_ = slot;
        }
    }

    pinned_chunks_.clear();
    pinned_index_base_ = 0;
    private_gc_mem_.reset();
    global_reg_mem_ = nullptr;
    global_reg_mem_index_base_ = 0;
    tail_scratch_buf_.reset();
    tail_scratch_free_ = nullptr;
    tail_scratch_buf_idx_ = 0;

    if (std::holds_alternative<std::span<const std::pair<char *, size_t>>>(
            config))
    {
        // KV Cache pinned-memory mode: register the caller's pinned chunks,
        // then allocate a private GlobalRegisteredMemory for background tasks
        // (GC / compaction) that cannot use the caller-managed memory.
        auto pinned_span =
            std::get<std::span<const std::pair<char *, size_t>>>(config);
        if (!pinned_span.empty())
        {
            pinned_index_base_ = static_cast<uint16_t>(iovecs.size());
            pinned_chunks_.reserve(pinned_span.size());
            for (const auto &chunk : pinned_span)
            {
                pinned_chunks_.emplace_back(chunk.first, chunk.second);
                iovecs.emplace_back(chunk.first, chunk.second);
            }
        }

        const size_t gc_pool_bytes = options_->gc_global_mem_size_per_shard;
        if (gc_pool_bytes > 0)
        {
            // Single chunk for the private pool keeps iovec count low; chunk
            // size == total size satisfies the
            // total_size-multiple-of-chunk_size constraint.
            private_gc_mem_ = std::make_unique<GlobalRegisteredMemory>(
                options_->segment_size, gc_pool_bytes, gc_pool_bytes);
            global_reg_mem_ = private_gc_mem_.get();
            global_reg_mem_index_base_ = static_cast<uint16_t>(iovecs.size());
            for (const auto &chunk : private_gc_mem_->MemChunks())
            {
                iovecs.emplace_back(chunk.base_, chunk.size_);
            }
        }

        // Tail-scratch pool: a small registered pool of segment-sized slots
        // used when the caller's pinned sub-range ends before
        // K * segment_size. Each slot is iovec-registered so io_uring fixed
        // writes from it succeed.
        if (options_->pinned_tail_scratch_slots > 0)
        {
            const size_t slot_size = options_->segment_size;
            const size_t pool_bytes =
                static_cast<size_t>(options_->pinned_tail_scratch_slots) *
                slot_size;
            void *raw_ptr = nullptr;
            int aligned = posix_memalign(&raw_ptr, page_align, pool_bytes);
            if (aligned == 0 && raw_ptr != nullptr)
            {
                tail_scratch_buf_.reset(static_cast<char *>(raw_ptr));
                tail_scratch_buf_idx_ = static_cast<uint16_t>(iovecs.size());
                // Register the whole pool as a single iovec; all slots share
                // this buf_index.
                iovecs.push_back(iovec{
                    .iov_base = tail_scratch_buf_.get(),
                    .iov_len = pool_bytes,
                });
                // Build the intrusive free list. Each slot's first 8 bytes
                // store the address of the next free slot; nullptr at the
                // tail. We chain in forward order so the list head ends up
                // at slot N-1.
                const uint16_t slot_count = options_->pinned_tail_scratch_slots;
                tail_scratch_free_ = nullptr;
                for (uint16_t i = 0; i < slot_count; ++i)
                {
                    char *slot = tail_scratch_buf_.get() +
                                 static_cast<size_t>(i) * slot_size;
                    std::memcpy(slot, &tail_scratch_free_, sizeof(char *));
                    tail_scratch_free_ = slot;
                }
            }
            else
            {
                LOG(WARNING)
                    << "posix_memalign failed for tail scratch pool, error: "
                    << aligned;
            }
        }
    }
    else
    {
        // Legacy mode: an externally-owned GlobalRegisteredMemory pointer (may
        // be nullptr to disable zero-copy entirely).
        GlobalRegisteredMemory *ext =
            std::get<GlobalRegisteredMemory *>(config);
        global_reg_mem_ = ext;
        if (ext != nullptr)
        {
            global_reg_mem_index_base_ = static_cast<uint16_t>(iovecs.size());
            for (const auto &chunk : ext->MemChunks())
            {
                iovecs.emplace_back(chunk.base_, chunk.size_);
            }
        }
    }

    if (!iovecs.empty())
    {
        if (iovecs.size() > std::numeric_limits<uint16_t>::max())
        {
            LOG(WARNING) << "too many registered buffer slices: "
                         << iovecs.size();
            ret = -1;
        }
        else
        {
            ret =
                io_uring_register_buffers(&ring_, iovecs.data(), iovecs.size());
        }
        if (ret < 0)
        {
            LOG(WARNING) << "failed to register buffers: " << ret
                         << ", falling back to unregistered buffers";
            write_buf_registered_ = false;
        }
        else
        {
            buffers_registered_ = true;
            registered_buffers = true;
            write_buf_registered_ =
                (write_buf_ != nullptr && write_buf_count_ > 0);
            if (page_buffer != nullptr)
            {
                registered_buf_base_ = page_buffer.get();
                registered_buf_stride_ = kMaxRegisteredBytes;
                registered_buf_shift_ = 30;
                registered_buf_count_ = page_iov_count;
                registered_last_slice_size_ =
                    registered_buf_count_ == 0
                        ? 0
                        : iovecs[page_iov_count - 1].iov_len;
                shard->PagePool()->Init(page_buffer.release(), pool_bytes);
            }
            else
            {
                registered_buf_base_ = nullptr;
                registered_buf_stride_ = 0;
                registered_buf_shift_ = 0;
                registered_buf_count_ = 0;
                registered_last_slice_size_ = 0;
                shard->PagePool()->Init();
            }
        }
    }
    else
    {
        write_buf_registered_ = false;
    }

    if (!registered_buffers)
    {
        registered_buf_base_ = nullptr;
        registered_buf_stride_ = 0;
        registered_buf_shift_ = 0;
        registered_buf_count_ = 0;
        registered_last_slice_size_ = 0;
        shard->PagePool()->Init();
    }

    // ReadPage/WritePage fall back to unregistered io_uring_prep_read/write
    // when buffers_registered_ is false, but ReadSegments / WriteSegments
    // unconditionally use io_uring_prep_*_fixed and would silently fail
    // with -ENOBUFS at runtime. If the caller provided memory that
    // *requires* registered buffers (an external GlobalRegisteredMemory,
    // pinned-memory chunks for KV Cache mode, or our own private GC pool
    // for pinned mode), surface the failure at startup instead.
    const bool needs_registered_buffers =
        global_reg_mem_ != nullptr || !pinned_chunks_.empty();
    if (needs_registered_buffers && !buffers_registered_)
    {
        LOG(FATAL) << "io_uring buffer registration failed while "
                      "GlobalRegisteredMemory or pinned_memory_chunks "
                      "was provided. Segment I/O requires registered "
                      "buffers. Common cause: RLIMIT_MEMLOCK is too low "
                      "to lock the requested total memory size. "
                      "(global_reg_mem="
                   << (global_reg_mem_ != nullptr)
                   << ", pinned_chunks=" << pinned_chunks_.size() << ")";
    }

    return KvError::NoError;
}

char *IouringMgr::AcquireWriteBuffer(uint16_t &buf_index)
{
    while (write_buf_free_ == nullptr)
    {
        write_buf_waiting_.Wait(ThdTask());
    }
    WriteBufSlot *slot = write_buf_free_;
    write_buf_free_ = slot->next;
    buf_index = static_cast<uint16_t>(write_buf_index_base_ + slot->index);
    char *ptr = write_buf_.get() + (slot->index * write_buf_size_);
    return ptr;
}

void IouringMgr::ReleaseWriteBuffer(char *ptr, uint16_t buf_index)
{
    if (write_buf_ == nullptr || write_buf_size_ == 0)
    {
        return;
    }
    uint16_t local_index =
        static_cast<uint16_t>(buf_index - write_buf_index_base_);
    assert(local_index < write_buf_slots_.size());
    WriteBufSlot *slot = &write_buf_slots_[local_index];
    slot->next = write_buf_free_;
    write_buf_free_ = slot;
    write_buf_waiting_.WakeOne();
    (void) ptr;
}

void IouringMgr::InitBackgroundJob()
{
    if (ring_inited_)
    {
        return;
    }

    Shard *target_shard = shard;
    CHECK(target_shard != nullptr)
        << "Shard must be set before initializing io_uring";
    GlobalMemoryConfig config;
    if (!options_->pinned_memory_chunks.empty())
    {
        config = std::span<const std::pair<char *, size_t>>(
            options_->pinned_memory_chunks.data(),
            options_->pinned_memory_chunks.size());
    }
    else
    {
        config = target_shard->GlobalRegMem();
    }
    KvError err = BootstrapRing(target_shard, config);
    if (err != KvError::NoError)
    {
        LOG(FATAL) << "failed to initialize io queue in background thread: "
                   << ErrorString(err);
    }
}

uint16_t IouringMgr::BufIndexForAddress(const char *ptr) const
{
    return LookupBufIndex(pinned_chunks_, pinned_index_base_, ptr);
}

char *IouringMgr::AcquireTailScratch(uint16_t &buf_index)
{
    if (tail_scratch_buf_ == nullptr)
    {
        buf_index = std::numeric_limits<uint16_t>::max();
        return nullptr;
    }
    ++tail_scratch_acquire_count_;
    while (tail_scratch_free_ == nullptr)
    {
        tail_scratch_waiting_.Wait(ThdTask());
    }
    char *slot = tail_scratch_free_;
    // Pop the head: load `next` from the slot's first 8 bytes via memcpy
    // (well-defined, sidesteps strict-aliasing concerns).
    std::memcpy(&tail_scratch_free_, slot, sizeof(char *));
    // The pool is one registered iovec; every slot shares its buf_index.
    buf_index = tail_scratch_buf_idx_;
    return slot;
}

void IouringMgr::ReleaseTailScratch(char *ptr)
{
    if (tail_scratch_buf_ == nullptr)
    {
        return;
    }
    assert(ptr >= tail_scratch_buf_.get());
    assert(static_cast<size_t>(ptr - tail_scratch_buf_.get()) <
           static_cast<size_t>(options_->pinned_tail_scratch_slots) *
               options_->segment_size);
    assert(static_cast<size_t>(ptr - tail_scratch_buf_.get()) %
               options_->segment_size ==
           0);
    // Push back onto the head: stamp the slot's first 8 bytes with the
    // current free pointer, then advance the head.
    std::memcpy(ptr, &tail_scratch_free_, sizeof(char *));
    tail_scratch_free_ = ptr;
    tail_scratch_waiting_.WakeOne();
}

uint16_t IouringMgr::LookupBufIndex(
    std::span<const std::pair<char *, size_t>> chunks,
    uint16_t base_index,
    const char *ptr)
{
    for (size_t i = 0; i < chunks.size(); ++i)
    {
        const auto &chunk = chunks[i];
        if (ptr >= chunk.first && ptr < chunk.first + chunk.second)
        {
            return static_cast<uint16_t>(base_index + i);
        }
    }
    return std::numeric_limits<uint16_t>::max();
}

std::optional<AsyncIoManager::PinnedChunkInfo> IouringMgr::PinnedChunkFor(
    const char *ptr) const
{
    return LookupPinnedChunk(pinned_chunks_, pinned_index_base_, ptr);
}

std::optional<AsyncIoManager::PinnedChunkInfo> IouringMgr::LookupPinnedChunk(
    std::span<const std::pair<char *, size_t>> chunks,
    uint16_t base_index,
    const char *ptr)
{
    for (size_t i = 0; i < chunks.size(); ++i)
    {
        const auto &chunk = chunks[i];
        if (ptr >= chunk.first && ptr < chunk.first + chunk.second)
        {
            return PinnedChunkInfo{
                .base = chunk.first,
                .size = chunk.second,
                .buf_index = static_cast<uint16_t>(base_index + i),
            };
        }
    }
    return std::nullopt;
}

std::pair<Page, KvError> IouringMgr::ReadPage(const TableIdent &tbl_id,
                                              FilePageId fp_id,
                                              Page page)
{
    auto [file_id, offset] = ConvFilePageId(fp_id);
    std::string branch_name;
    uint64_t term;
    if (!GetBranchNameAndTerm(tbl_id, DataFileKey(file_id), branch_name, term))
    {
        LOG(WARNING) << "ReadPage missing branch/term for fp_id=" << fp_id
                     << ", file_id=" << file_id << ", shift="
                     << static_cast<uint32_t>(options_->pages_per_file_shift)
                     << " in table " << tbl_id;
        return {std::move(page), KvError::ResourceMissing};
    }
    auto [fd_ref, err] =
        OpenFD(tbl_id, DataFileKey(file_id), true, branch_name, term);
    if (err == KvError::NotFound)
    {
        err = KvError::ResourceMissing;
    }
    if (err != KvError::NoError)
    {
        return {std::move(page), err};
    }

    auto read_page = [this, file_id](
                         FdIdx fd, size_t offset, Page &result) -> KvError
    {
        int res;
        do
        {
            // Read-budget admission (io_qos.md M1/M2): acquired last, right
            // before SQE prep; released per CQE in PollComplete, so each
            // retry iteration re-acquires. Background tasks are additionally
            // bounded by the BG sub-budget.
            const uint64_t t_gate =
                io_stats_enabled_ ? shard->ReadTimeMicroseconds() : 0;
            // Rate-budget admission (M4) before the count budget: the rate
            // bucket paces device ops/bytes per second; the count budget
            // stays as the burst-depth guard closest to SQE prep. Both are
            // coroutine waits with independent wake sources (time vs CQE),
            // so ordering cannot deadlock.
            rate_budget_.Acquire(
                1, options_->data_page_size, ReadClass(ThdTask()));
            AcquireIoWindow(1);
            const uint64_t t_sqe =
                io_stats_enabled_ ? shard->ReadTimeMicroseconds() : 0;
            io_uring_sqe *sqe = GetSQE(UserDataType::KvTaskPageRead, ThdTask());
            if (fd.second)
            {
                sqe->flags |= IOSQE_FIXED_FILE;
            }
            char *dst = result.Ptr();
            bool use_fixed = result.IsRegistered();
            if (use_fixed)
            {
                uint16_t buf_index = LookupRegisteredBufferIndex(dst);
                io_uring_prep_read_fixed(sqe,
                                         fd.first,
                                         dst,
                                         options_->data_page_size,
                                         offset,
                                         buf_index);
            }
            else
            {
                io_uring_prep_read(
                    sqe, fd.first, dst, options_->data_page_size, offset);
            }
            res = ThdTask()->WaitIoResult();
            if (io_stats_enabled_)
            {
                const uint64_t t_res = shard->ReadTimeMicroseconds();
                const uint64_t cqe = ThdTask()->op_cqe_us_;
                const uint64_t t_task = ThdTask()->op_start_us_;
                if (t_task != 0)
                {
                    ThdTask()->op_start_us_ = 0;  // first page read only
                    KvRequest *r = ThdTask()->req_;
                    if (r != nullptr && r->dbg_enqueue_us_ != 0 &&
                        r->dbg_dequeue_us_ >= r->dbg_enqueue_us_ &&
                        t_task >= r->dbg_dequeue_us_)
                    {
                        const uint64_t d3 =
                            r->dbg_dequeue_us_ - r->dbg_enqueue_us_;
                        const uint64_t d5 = t_task - r->dbg_dequeue_us_;
                        stage_sum_us_[3] += d3;
                        stage_max_us_[3] = std::max(stage_max_us_[3], d3);
                        stage_sum_us_[5] += d5;
                        stage_max_us_[5] = std::max(stage_max_us_[5], d5);
                    }
                    if (t_gate > t_task)
                    {
                        const uint64_t d4 = t_gate - t_task;
                        stage_sum_us_[4] += d4;
                        stage_max_us_[4] = std::max(stage_max_us_[4], d4);
                    }
                }
                const uint64_t d0 = t_sqe - t_gate;                 // gate wait
                const uint64_t d1 = cqe > t_sqe ? cqe - t_sqe : 0;  // sqe->cqe
                const uint64_t d2 =
                    t_res > cqe ? t_res - cqe : 0;  // cqe->resume
                stage_sum_us_[0] += d0;
                stage_sum_us_[1] += d1;
                stage_sum_us_[2] += d2;
                stage_max_us_[0] = std::max(stage_max_us_[0], d0);
                stage_max_us_[1] = std::max(stage_max_us_[1], d1);
                stage_max_us_[2] = std::max(stage_max_us_[2], d2);
                ++stage_cnt_;
            }
            if (res == 0)
            {
                LOG(ERROR) << "read page failed, reach end of file, file id:"
                           << file_id << ", offset:" << offset;
                return KvError::EndOfFile;
            }
            // retry if we read less than expected.
        } while ((res > 0 && res < options_->data_page_size) ||
                 ToKvError(res) == KvError::TryAgain);
        return ToKvError(res);
    };

    err = read_page(fd_ref.FdPair(), offset, page);
    if (err != KvError::NoError)
    {
        return {std::move(page), err};
    }

    if (!options_->skip_verify_checksum &&
        !ValidateChecksum({page.Ptr(), options_->data_page_size}))
    {
        LOG(ERROR) << "corrupted " << tbl_id << " page " << fp_id;
        return {std::move(page), KvError::Corrupted};
    }
    CountWriteTaskPageRead(page.Ptr());
    return {std::move(page), KvError::NoError};
}

KvError IouringMgr::ReadPages(const TableIdent &tbl_id,
                              std::span<FilePageId> page_ids,
                              std::vector<Page> &pages)
{
    assert(page_ids.size() <= max_read_pages_batch);

    struct ReadReq : BaseReq
    {
        ReadReq() = default;
        ReadReq(KvTask *task, LruFD::Ref fd, uint32_t offset)
            : BaseReq(task),
              offset_(offset),
              fd_ref_(std::move(fd)),
              page_(true) {};

        bool done_{false};
        uint32_t offset_;
        LruFD::Ref fd_ref_;
        Page page_{false};
    };

    // ReadReq is a temporary object, so we allocate it on stack.
    std::array<ReadReq, max_read_pages_batch> reqs_buf;
    std::span<ReadReq> reqs(reqs_buf.data(), page_ids.size());

    // Prepare requests.
    for (uint8_t i = 0; FilePageId fp_id : page_ids)
    {
        auto [file_id, offset] = ConvFilePageId(fp_id);
        std::string branch_name;
        uint64_t term;
        if (!GetBranchNameAndTerm(
                tbl_id, DataFileKey(file_id), branch_name, term))
        {
            LOG(WARNING) << "ReadPages missing branch/term for file id "
                         << file_id << " in table " << tbl_id;
            return KvError::ResourceMissing;
        }
        auto [fd_ref, err] =
            OpenFD(tbl_id, DataFileKey(file_id), true, branch_name, term);
        if (err == KvError::NotFound)
            err = KvError::ResourceMissing;
        CHECK_KV_ERR(err);
        reqs[i] = ReadReq(ThdTask(), std::move(fd_ref), offset);
        i++;
    }

    auto send_req = [this](ReadReq *req)
    {
        // Read-budget admission (io_qos.md M1/M2) is per page, not per batch:
        // the task may block mid-batch while already-submitted pages
        // complete, so a batch larger than the (sub-)budget cannot deadlock.
        // Rate budget (M4) first, same per-page granularity.
        rate_budget_.Acquire(
            1, options_->data_page_size, ReadClass(req->task_));
        AcquireIoWindow(1);
        auto [fd, registered] = req->fd_ref_.FdPair();
        io_uring_sqe *sqe = GetSQE(UserDataType::BaseReqPageRead, req);
        if (registered)
        {
            sqe->flags |= IOSQE_FIXED_FILE;
        }
        char *dst = req->page_.Ptr();
        bool use_fixed = req->page_.IsRegistered();
        if (use_fixed)
        {
            uint16_t buf_index = LookupRegisteredBufferIndex(dst);
            io_uring_prep_read_fixed(sqe,
                                     fd,
                                     dst,
                                     options_->data_page_size,
                                     req->offset_,
                                     buf_index);
        }
        else
        {
            io_uring_prep_read(
                sqe, fd, dst, options_->data_page_size, req->offset_);
        }
    };

    // Send requests.
    while (true)
    {
        bool all_finished = true;
        for (ReadReq &req : reqs)
        {
            if (req.done_)
            {
                continue;
            }

            int res = req.res_;
            KvError err = ToKvError(res);
            if ((res >= 0 && res < options_->data_page_size) ||
                err == KvError::TryAgain)
            {
                // Try again.
                send_req(&req);
                all_finished = false;
            }
            else if (err != KvError::NoError)
            {
                // Wait for all of the inflight io requests to complete to avoid
                // PollComplete access invalid ReadReq* on this function stack
                // after returned.
                ThdTask()->WaitIo();
                return err;
            }
            else
            {
                // Successfully read this page.
                assert(res == options_->data_page_size);
                req.done_ = true;
            }
        }
        if (all_finished)
        {
            break;
        }
        // Retry until all requests are completed.
        ThdTask()->WaitIo();
    }

    // Validate result pages.
    if (!options_->skip_verify_checksum)
    {
        for (const ReadReq &req : reqs)
        {
            if (!ValidateChecksum({req.page_.Ptr(), options_->data_page_size}))
            {
                TypedFileId file_id = req.fd_ref_.Get()->file_id_;
                LOG(ERROR) << "corrupted " << tbl_id << " file "
                           << file_id.ToString() << " at " << req.offset_;
                return KvError::Corrupted;
            }
        }
    }

    pages.clear();
    pages.reserve(page_ids.size());
    for (ReadReq &req : reqs)
    {
        CountWriteTaskPageRead(req.page_.Ptr());
        pages.emplace_back(std::move(req.page_));
    }
    return KvError::NoError;
}

std::pair<ManifestFilePtr, KvError> IouringMgr::GetManifest(
    const TableIdent &tbl_id)
{
    LruFD::Ref old_fd = GetOpenedFD(tbl_id, LruFD::kManifest);
    if (old_fd != nullptr)
    {
        assert(old_fd.Get()->ref_count_ == 1);
        CloseFile(std::move(old_fd));
    }

    std::string manifest_br = std::string(GetActiveBranch());
    uint64_t manifest_term = ProcessTerm();
    std::string manifest_name =
        BranchManifestFileName(manifest_br, manifest_term);
    auto [fd, err] =
        OpenFD(tbl_id, LruFD::kManifest, true, manifest_br, manifest_term);
    if (err != KvError::NoError)
    {
        return {nullptr, err};
    }
    struct statx result = {};
    auto [dir_fd, dir_err] = OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
    if (dir_err != KvError::NoError)
    {
        return {nullptr, dir_err};
    }
    int res = StatxAt(dir_fd.FdPair(), manifest_name.c_str(), &result);
    if (res < 0)
    {
        LOG(ERROR) << "failed to statx manifest file: " << strerror(-res);
        return {nullptr, ToKvError(res)};
    }
    uint64_t file_size = result.stx_size;
    assert(file_size > 0);
    auto manifest = std::make_unique<Manifest>(this, std::move(fd), file_size);
    return {std::move(manifest), KvError::NoError};
}

KvError IouringMgr::WritePage(const TableIdent &tbl_id,
                              VarPage page,
                              FilePageId file_page_id)
{
    auto [file_id, offset] = ConvFilePageId(file_page_id);
    return WritePageTo(tbl_id, DataFileKey(file_id), offset, std::move(page));
}

KvError IouringMgr::WriteValuePage(const TableIdent &tbl_id,
                                   VarPage page,
                                   FilePageId position)
{
    auto [file_id, offset] = ConvFilePageId(position, /*value_file=*/true);
    return WritePageTo(tbl_id, ValueFileKey(file_id), offset, std::move(page));
}

void IouringMgr::AdmitWrite(const TableIdent &tbl_id,
                            uint32_t ops,
                            uint64_t bytes)
{
    const size_t disk = DiskOf(tbl_id);
    written_bytes_[disk] += bytes;
    rate_budget_.Acquire(ops, bytes, WriteClass(ThdTask()), disk);
}

void IouringMgr::AdmitRangeRead(RangeReadReq &req, size_t bytes)
{
    // The rate budget first, then the window, as for a page read.
    rate_budget_.Acquire(WriteRateOps(bytes), bytes, ReadClass(req.task_));
    req.window_cost_ = DeviceCmdCost(bytes);
    AcquireIoWindow(req.window_cost_);
}

KvError IouringMgr::ReadValuePages(const TableIdent &tbl_id,
                                   FilePageId position,
                                   uint32_t page_cnt,
                                   char *dst,
                                   bool verify_checksum)
{
    const uint32_t page_size = options_->data_page_size;
    const uint32_t pages_per_file = uint32_t{1}
                                    << options_->value_pages_per_file_shift;
    const KvSeparationStats::ValueReader reader = ThdValueReader();
    uint32_t runs = 0;
    while (page_cnt > 0)
    {
        auto [file_id, offset] = ConvFilePageId(position, /*value_file=*/true);
        const uint32_t page_in_file =
            static_cast<uint32_t>(position & (pages_per_file - 1));
        const uint32_t run = std::min(page_cnt, pages_per_file - page_in_file);

        std::string branch_name;
        uint64_t term;
        if (!GetBranchNameAndTerm(
                tbl_id, ValueFileKey(file_id), branch_name, term))
        {
            LOG(WARNING) << "ReadValuePages missing branch/term for position "
                         << position << ", value file " << file_id
                         << " in table " << tbl_id;
            return KvError::ResourceMissing;
        }
        auto [fd_ref, err] =
            OpenFD(tbl_id, ValueFileKey(file_id), true, branch_name, term);
        if (err == KvError::NotFound)
        {
            err = KvError::ResourceMissing;
        }
        CHECK_KV_ERR(err);
        CountValueRead(reader, run, ++runs);

        // One request for the run of pages inside this file; a short read is
        // continued where it stopped.
        const size_t len = static_cast<size_t>(run) * page_size;
        // A destination in the registered page pool takes a fixed read, for
        // which the kernel does not pin the buffer again. The page of a
        // point read is such a destination.
        const uint16_t buf_index =
            LookupPoolBufIndex(registered_buf_base_,
                               registered_buf_shift_,
                               registered_buf_count_,
                               registered_last_slice_size_,
                               dst,
                               len);
        const bool fixed_buf =
            buf_index != std::numeric_limits<uint16_t>::max();
        size_t done = 0;
        while (done < len)
        {
            RangeReadReq req(ThdTask());
            AdmitRangeRead(req, len - done);
            auto [fd, registered] = fd_ref.FdPair();
            io_uring_sqe *sqe = GetSQE(UserDataType::BaseReqRangeRead, &req);
            if (registered)
            {
                sqe->flags |= IOSQE_FIXED_FILE;
            }
            if (fixed_buf)
            {
                io_uring_prep_read_fixed(sqe,
                                         fd,
                                         dst + done,
                                         static_cast<unsigned>(len - done),
                                         static_cast<uint64_t>(offset) + done,
                                         buf_index);
            }
            else
            {
                io_uring_prep_read(sqe,
                                   fd,
                                   dst + done,
                                   static_cast<unsigned>(len - done),
                                   static_cast<uint64_t>(offset) + done);
            }
            ThdTask()->WaitIo();
            const int res = req.res_;
            if (res == 0)
            {
                LOG(ERROR) << "read value pages failed, reach end of file, "
                           << "value file " << file_id << ", offset "
                           << static_cast<uint64_t>(offset) + done;
                return KvError::EndOfFile;
            }
            if (res < 0)
            {
                KvError read_err = ToKvError(res);
                if (read_err == KvError::TryAgain)
                {
                    continue;
                }
                return read_err;
            }
            done += static_cast<size_t>(res);
        }

        if (verify_checksum && !options_->skip_verify_checksum)
        {
            for (uint32_t i = 0; i < run; ++i)
            {
                if (!ValidateChecksum(
                        {dst + static_cast<size_t>(i) * page_size, page_size}))
                {
                    LOG(ERROR) << "corrupted " << tbl_id << " data stream page "
                               << position + i;
                    return KvError::Corrupted;
                }
            }
        }
        dst += len;
        position += run;
        page_cnt -= run;
    }
    return KvError::NoError;
}

KvError IouringMgr::ReadValueRanges(const TableIdent &tbl_id,
                                    std::span<const ValuePageRange> ranges,
                                    char *dst)
{
    /** One request: a run of pages inside one value file. */
    struct RangeReq : RangeReadReq
    {
        LruFD::Ref fd_ref_;
        char *dst_{nullptr};
        size_t len_{0};
        size_t done_{0};  ///< Bytes read so far; a short read continues.
        uint64_t offset_{0};
        FilePageId position_{0};
        bool sent_{false};
        bool finished_{false};
    };

    const uint32_t page_size = options_->data_page_size;
    const uint32_t pages_per_file = uint32_t{1}
                                    << options_->value_pages_per_file_shift;
    // Every request is prepared before the first one is sent: the completion
    // loop holds pointers into this vector.
    std::vector<RangeReq> reqs;
    reqs.reserve(ranges.size() + 1);
    char *out = dst;
    const KvSeparationStats::ValueReader reader = ThdValueReader();
    for (const ValuePageRange &range : ranges)
    {
        FilePageId position = range.position_;
        uint32_t page_cnt = range.page_cnt_;
        uint32_t runs = 0;
        while (page_cnt > 0)
        {
            auto [file_id, offset] =
                ConvFilePageId(position, /*value_file=*/true);
            const uint32_t page_in_file =
                static_cast<uint32_t>(position & (pages_per_file - 1));
            const uint32_t run =
                std::min(page_cnt, pages_per_file - page_in_file);
            std::string branch_name;
            uint64_t term;
            if (!GetBranchNameAndTerm(
                    tbl_id, ValueFileKey(file_id), branch_name, term))
            {
                LOG(WARNING)
                    << "ReadValueRanges missing branch/term for position "
                    << position << ", value file " << file_id << " in table "
                    << tbl_id;
                return KvError::ResourceMissing;
            }
            auto [fd_ref, err] =
                OpenFD(tbl_id, ValueFileKey(file_id), true, branch_name, term);
            if (err == KvError::NotFound)
            {
                err = KvError::ResourceMissing;
            }
            CHECK_KV_ERR(err);
            CountValueRead(reader, run, ++runs);
            RangeReq &req = reqs.emplace_back();
            req.task_ = ThdTask();
            req.fd_ref_ = std::move(fd_ref);
            req.dst_ = out;
            req.len_ = static_cast<size_t>(run) * page_size;
            req.offset_ = offset;
            req.position_ = position;
            out += req.len_;
            position += run;
            page_cnt -= run;
        }
    }

    // Send every request, then wait; a short or interrupted read is sent
    // again for the rest.
    KvError failure = KvError::NoError;
    while (true)
    {
        bool all_finished = true;
        for (RangeReq &req : reqs)
        {
            if (req.finished_)
            {
                continue;
            }
            if (req.sent_)
            {
                const int res = req.res_;
                if (res == 0)
                {
                    LOG(ERROR)
                        << "read value pages failed, reach end of file, "
                        << "position " << req.position_ << " of " << tbl_id;
                    failure = KvError::EndOfFile;
                }
                else if (res < 0)
                {
                    const KvError read_err = ToKvError(res);
                    if (read_err != KvError::TryAgain)
                    {
                        failure = read_err;
                    }
                }
                else
                {
                    req.done_ += static_cast<size_t>(res);
                }
                if (failure != KvError::NoError)
                {
                    break;
                }
                if (req.done_ >= req.len_)
                {
                    req.finished_ = true;
                    continue;
                }
            }
            AdmitRangeRead(req, req.len_ - req.done_);
            auto [fd, registered] = req.fd_ref_.FdPair();
            io_uring_sqe *sqe = GetSQE(UserDataType::BaseReqRangeRead, &req);
            if (registered)
            {
                sqe->flags |= IOSQE_FIXED_FILE;
            }
            io_uring_prep_read(sqe,
                               fd,
                               req.dst_ + req.done_,
                               static_cast<unsigned>(req.len_ - req.done_),
                               req.offset_ + req.done_);
            req.sent_ = true;
            req.res_ = 0;
            all_finished = false;
        }
        if (failure != KvError::NoError || all_finished)
        {
            break;
        }
        ThdTask()->WaitIo();
    }
    if (failure != KvError::NoError)
    {
        // The requests still in flight point into reqs: let them complete
        // before it goes away.
        ThdTask()->WaitIo();
        return failure;
    }

    if (!options_->skip_verify_checksum)
    {
        for (const RangeReq &req : reqs)
        {
            for (size_t off = 0; off < req.len_; off += page_size)
            {
                if (!ValidateChecksum({req.dst_ + off, page_size}))
                {
                    LOG(ERROR) << "corrupted " << tbl_id << " data stream page "
                               << req.position_ + off / page_size;
                    return KvError::Corrupted;
                }
            }
        }
    }
    return KvError::NoError;
}

KvError IouringMgr::WritePageTo(const TableIdent &tbl_id,
                                TypedFileId file_key,
                                uint32_t offset,
                                VarPage page)
{
    uint64_t term = ProcessTerm();
    std::string_view branch = GetActiveBranch();
    auto [fd_ref, err] =
        OpenOrCreateFD(tbl_id, file_key, true, true, branch, term);
    CHECK_KV_ERR(err);
    fd_ref.Get()->dirty_ = true;
    TEST_KILL_POINT_WEIGHT("WritePage", 1000)

    auto [fd, registered] = fd_ref.FdPair();
    WriteReq *req = write_req_pool_->Alloc(std::move(fd_ref), std::move(page));
    // Device admission (io_qos.md M4): after every other blocking
    // acquisition (FD, req pool), immediately before SQE prep. Rate budget
    // first; write tasks classify as background. The ops cost uses the same
    // WriteRateOps helper as the merged-write path so a page and a merged
    // write are charged on one consistent scale.
    AdmitWrite(tbl_id,
               WriteRateOps(options_->data_page_size),
               options_->data_page_size);
    AcquireIoWindow(1);
    io_uring_sqe *sqe = GetSQE(UserDataType::WriteReq, req);
    if (registered)
    {
        sqe->flags |= IOSQE_FIXED_FILE;
    }
    if (AppendsToPreallocated(file_key))
    {
        sqe->flags |= IOSQE_ASYNC;
    }

    char *ptr = req->PagePtr();
    if (VarPageRegistered(req->page_))
    {
        uint16_t buf_index = LookupRegisteredBufferIndex(ptr);
        io_uring_prep_write_fixed(
            sqe, fd, ptr, options_->data_page_size, offset, buf_index);
    }
    else
    {
        io_uring_prep_write(sqe, fd, ptr, options_->data_page_size, offset);
    }
    return KvError::NoError;
}

KvError IouringMgr::ReadSegments(const TableIdent &tbl_id,
                                 std::span<const FilePageId> segment_ids,
                                 std::span<char *> dst_ptrs,
                                 std::span<const uint16_t> buf_indices,
                                 uint32_t tail_size)
{
    assert(segment_ids.size() <= max_segments_batch);
    assert(segment_ids.size() == dst_ptrs.size());
    assert(segment_ids.size() == buf_indices.size());

    const uint32_t seg_size = options_->segment_size;
    // Validate tail_size: must be 4 KiB aligned and <= segment_size when set.
    if (tail_size != 0 &&
        (tail_size > seg_size || (tail_size & (4096u - 1u)) != 0))
    {
        return KvError::InvalidArgs;
    }
    // The tail-size override applies to the last entry of the batch.
    const size_t tail_idx = segment_ids.empty() ? 0 : segment_ids.size() - 1;

    struct SegReadReq : BaseReq
    {
        SegReadReq() = default;
        SegReadReq(KvTask *task,
                   LruFD::Ref fd,
                   uint32_t offset,
                   char *dst,
                   uint16_t buf_index)
            : BaseReq(task),
              offset_(offset),
              fd_ref_(std::move(fd)),
              dst_(dst),
              buf_index_(buf_index) {};

        bool done_{false};
        uint32_t offset_;
        LruFD::Ref fd_ref_;
        char *dst_{nullptr};
        uint16_t buf_index_{0};
    };

    std::array<SegReadReq, max_segments_batch> reqs_buf;
    std::span<SegReadReq> reqs(reqs_buf.data(), segment_ids.size());

    // Prepare requests.
    for (size_t i = 0; i < segment_ids.size(); ++i)
    {
        auto [file_id, offset] = ConvFileSegmentId(segment_ids[i]);
        std::string branch_name;
        uint64_t term;
        if (!GetBranchNameAndTerm(
                tbl_id, SegmentFileKey(file_id), branch_name, term))
        {
            LOG(WARNING) << "ReadSegments missing branch/term for file id "
                         << file_id << " in table " << tbl_id;
            return KvError::ResourceMissing;
        }
        auto [fd_ref, err] =
            OpenFD(tbl_id, SegmentFileKey(file_id), true, branch_name, term);
        if (err == KvError::NotFound)
        {
            err = KvError::ResourceMissing;
        }
        if (err != KvError::NoError)
        {
            return err;
        }
        reqs[i] = SegReadReq(
            ThdTask(), std::move(fd_ref), offset, dst_ptrs[i], buf_indices[i]);
    }

    // Read length per request: every entry uses `seg_size` except the tail
    // when `tail_size != 0`.
    auto read_size_for = [seg_size, tail_size, tail_idx](size_t i) -> uint32_t
    { return (tail_size != 0 && i == tail_idx) ? tail_size : seg_size; };

    auto send_req = [this](SegReadReq *req, uint32_t read_size)
    {
        auto [fd, registered] = req->fd_ref_.FdPair();
        io_uring_sqe *sqe = GetSQE(UserDataType::BaseReq, req);
        if (registered)
        {
            sqe->flags |= IOSQE_FIXED_FILE;
        }
        io_uring_prep_read_fixed(
            sqe, fd, req->dst_, read_size, req->offset_, req->buf_index_);
    };

    // Send and retry loop.
    while (true)
    {
        bool all_finished = true;
        for (size_t i = 0; i < reqs.size(); ++i)
        {
            SegReadReq &req = reqs[i];
            if (req.done_)
            {
                continue;
            }

            const uint32_t expected = read_size_for(i);
            int res = req.res_;
            KvError err = ToKvError(res);
            if ((res >= 0 && static_cast<uint32_t>(res) < expected) ||
                err == KvError::TryAgain)
            {
                send_req(&req, expected);
                all_finished = false;
            }
            else if (err != KvError::NoError)
            {
                ThdTask()->WaitIo();
                return err;
            }
            else
            {
                assert(static_cast<uint32_t>(res) == expected);
                req.done_ = true;
            }
        }
        if (all_finished)
        {
            break;
        }
        ThdTask()->WaitIo();
    }

    return KvError::NoError;
}

KvError IouringMgr::WriteSegments(const TableIdent &tbl_id,
                                  std::span<const FilePageId> segment_ids,
                                  std::span<const char *> src_ptrs,
                                  std::span<const uint16_t> buf_indices)
{
    assert(segment_ids.size() <= max_segments_batch);
    assert(segment_ids.size() == src_ptrs.size());
    assert(segment_ids.size() == buf_indices.size());

    struct SegWriteReq : BaseReq
    {
        SegWriteReq() = default;
        SegWriteReq(KvTask *task,
                    LruFD::Ref fd,
                    uint32_t offset,
                    const char *src,
                    uint16_t buf_index)
            : BaseReq(task),
              offset_(offset),
              fd_ref_(std::move(fd)),
              src_(src),
              buf_index_(buf_index) {};

        bool done_{false};
        uint32_t offset_;
        LruFD::Ref fd_ref_;
        const char *src_{nullptr};
        uint16_t buf_index_{0};
    };

    std::array<SegWriteReq, max_segments_batch> reqs_buf;
    std::span<SegWriteReq> reqs(reqs_buf.data(), segment_ids.size());

    // Prepare requests.
    for (size_t i = 0; i < segment_ids.size(); ++i)
    {
        auto [file_id, offset] = ConvFileSegmentId(segment_ids[i]);
        auto [fd_ref, err] = OpenOrCreateFD(tbl_id,
                                            SegmentFileKey(file_id),
                                            true,
                                            true,
                                            GetActiveBranch(),
                                            ProcessTerm());
        if (err != KvError::NoError)
        {
            return err;
        }
        fd_ref.Get()->dirty_ = true;
        reqs[i] = SegWriteReq(
            ThdTask(), std::move(fd_ref), offset, src_ptrs[i], buf_indices[i]);
    }

    const uint32_t seg_size = options_->segment_size;

    auto send_req = [this, seg_size](SegWriteReq *req)
    {
        auto [fd, registered] = req->fd_ref_.FdPair();
        io_uring_sqe *sqe = GetSQE(UserDataType::BaseReq, req);
        if (registered)
        {
            sqe->flags |= IOSQE_FIXED_FILE;
        }
        io_uring_prep_write_fixed(
            sqe, fd, req->src_, seg_size, req->offset_, req->buf_index_);
    };

    // Send and retry loop.
    while (true)
    {
        bool all_finished = true;
        for (SegWriteReq &req : reqs)
        {
            if (req.done_)
            {
                continue;
            }

            int res = req.res_;
            KvError err = ToKvError(res);
            if ((res >= 0 && static_cast<uint32_t>(res) < seg_size) ||
                err == KvError::TryAgain)
            {
                send_req(&req);
                all_finished = false;
            }
            else if (err != KvError::NoError)
            {
                ThdTask()->WaitIo();
                return err;
            }
            else
            {
                assert(static_cast<uint32_t>(res) == seg_size);
                req.done_ = true;
            }
        }
        if (all_finished)
        {
            break;
        }
        ThdTask()->WaitIo();
    }

    TEST_KILL_POINT_WEIGHT("WriteSegments", 100)
    return KvError::NoError;
}

KvError IouringMgr::SubmitMergedWrite(const TableIdent &tbl_id,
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
    const uint64_t term = ProcessTerm();
    const std::string_view branch = GetActiveBranch();
    // In append mode, offset 0 means this merged write targets a brand-new
    // data file, so cloud mode can skip the remote not-found probe. Only
    // applies to actual data/segment files, not the manifest sentinel.
    const bool skip_cloud_lookup =
        options_->data_append_mode && !options_->cloud_store_path.empty() &&
        file_id.value_ < TypedFileId::kMinReserved && offset == 0;
    OnFileRangeWritePrepared(tbl_id,
                             file_id,
                             branch,
                             term,
                             offset,
                             std::string_view(buf_ptr, bytes));
    auto [fd_ref, err] = OpenOrCreateFD(
        tbl_id, file_id, true, true, branch, term, skip_cloud_lookup);
    CHECK_KV_ERR(err);
    fd_ref.Get()->dirty_ = true;
    // In append mode every page of a data file or a value file is written
    // from a write buffer, through here: a crash at this point leaves a task
    // with part of its pages written and no manifest record. A task passes
    // here many times for each manifest record it writes, hence the weight.
    TEST_KILL_POINT_WEIGHT("WriteBuffer", 300)

    auto *req =
        merged_write_req_pool_->Alloc(static_cast<WriteTask *>(ThdTask()),
                                      std::move(fd_ref),
                                      buf_ptr,
                                      buf_index,
                                      bytes,
                                      offset,
                                      std::move(pages));
    req->release_ptrs_ = std::move(release_ptrs);
    req->release_indices_ = std::move(release_indices);
    req->use_fixed_ = use_fixed;

    if (!req->pages_.empty())
    {
        req->task_->inflight_io_ +=
            static_cast<uint32_t>(req->pages_.size() - 1);
    }

    // Device admission (io_qos.md M4). Rate budget first: ops cost is
    // ceil(bytes / rate_limit_io_unit) via WriteRateOps (the same helper
    // WritePage uses), charged against the configured write quantum; the
    // bytes bucket is charged the full length. Debt admission means this
    // single large acquisition never deadlocks against the bucket size.
    AdmitWrite(tbl_id, WriteRateOps(bytes), bytes);
    AcquireIoWindow(DeviceCmdCost(bytes));
    io_uring_sqe *sqe = GetSQE(UserDataType::MergedWriteReq, req);
    auto [fd, registered] = req->fd_ref_.FdPair();
    if (registered)
    {
        sqe->flags |= IOSQE_FIXED_FILE;
    }
    if (AppendsToPreallocated(file_id))
    {
        sqe->flags |= IOSQE_ASYNC;
    }
    if (use_fixed)
    {
        io_uring_prep_write_fixed(
            sqe, fd, buf_ptr, bytes, static_cast<off_t>(offset), buf_index);
    }
    else
    {
        io_uring_prep_write(
            sqe, fd, buf_ptr, bytes, static_cast<off_t>(offset));
    }
    return KvError::NoError;
}

KvError IouringMgr::SyncData(const TableIdent &tbl_id)
{
    auto it_tbl = tables_.find(tbl_id);
    if (it_tbl == tables_.end())
    {
        return KvError::NoError;
    }

    // Scan all dirty files/directory.
    std::vector<TypedFileId> dirty_ids;
    dirty_ids.reserve(32);
    for (auto &[file_id, fd] : it_tbl->second.fds_)
    {
        if (fd.dirty_)
        {
            dirty_ids.emplace_back(file_id);
        }
    }
    std::vector<LruFD::Ref> fds;
    fds.reserve(dirty_ids.size());
    for (TypedFileId file_id : dirty_ids)
    {
        LruFD::Ref fd_ref = GetOpenedFD(tbl_id, file_id);
        if (fd_ref == nullptr)
        {
            continue;
        }
        fds.emplace_back(std::move(fd_ref));
    }
    return SyncFiles(tbl_id, fds);
}

KvError IouringMgr::AbortWrite(const TableIdent &tbl_id)
{
    // Wait all WriteReq finished to avoid PollComplete access this WriteTask
    // from WriteReq.task_ after aborted.
    ThdTask()->WaitIo();

    // Clear dirty flag on all LruFD.
    auto it_tbl = tables_.find(tbl_id);
    if (it_tbl == tables_.end())
    {
        return KvError::NoError;
    }
    for (auto &[id, fd] : it_tbl->second.fds_)
    {
        fd.dirty_ = false;
    }
    return KvError::NoError;
}

KvError IouringMgr::CloseFiles(const TableIdent &tbl_id,
                               const std::span<TypedFileId> file_ids)
{
    if (file_ids.empty())
    {
        return KvError::NoError;
    }

    std::vector<LruFD::Ref> fd_refs;
    fd_refs.reserve(file_ids.size());
    for (TypedFileId file_id : file_ids)
    {
        LruFD::Ref fd_ref = GetOpenedFD(tbl_id, file_id);
        if (fd_ref != nullptr)
        {
            fd_refs.emplace_back(std::move(fd_ref));
        }
    }

    if (fd_refs.empty())
    {
        return KvError::NoError;
    }

    // Close each open file once: closing locks all of them together. The list
    // can name one twice, because files that share an id and differ only in
    // branch or term share one open file.
    std::sort(fd_refs.begin(),
              fd_refs.end(),
              [](const LruFD::Ref &a, const LruFD::Ref &b)
              { return std::less<LruFD *>{}(a.Get(), b.Get()); });
    fd_refs.erase(std::unique(fd_refs.begin(), fd_refs.end()), fd_refs.end());

    return CloseFiles(std::span<LruFD::Ref>(fd_refs.data(), fd_refs.size()));
}

KvError IouringMgr::CloseTableFiles(const TableIdent &tbl_id)
{
    auto it_tbl = tables_.find(tbl_id);
    if (it_tbl == tables_.end())
    {
        return KvError::NoError;
    }
    // Collect the ids first: taking a Ref and closing mutate fds_.
    std::vector<TypedFileId> file_ids;
    file_ids.reserve(it_tbl->second.fds_.size());
    for (const auto &[file_id, _] : it_tbl->second.fds_)
    {
        file_ids.push_back(file_id);
    }
    return CloseFiles(tbl_id, std::span<TypedFileId>(file_ids));
}

void IouringMgr::CollectPartitions(
    std::unordered_set<TableIdent> &partitions) const
{
    for (const auto &[tbl_id, files] : tables_)
    {
        partitions.insert(tbl_id);
    }
}

size_t IouringMgr::GetOpenFileCount() const
{
    return lru_fd_count_;
}

size_t IouringMgr::GetOpenFileLimit() const
{
    return fd_limit_;
}

KvError IouringMgr::TryCleanupLocalPartitionDir(const TableIdent &tbl_id)
{
    const std::string partition_name = tbl_id.ToString();

    LruFD::Ref dir_fd = GetOpenedFD(tbl_id, LruFD::kDirectory);
    const bool directory_active =
        dir_fd != nullptr && dir_fd.Get()->ref_count_ > 1;
    if (directory_active)
    {
        DLOG(INFO) << "Skip cleaning partition directory " << partition_name
                   << " because directory handle is still active";
        return KvError::NoError;
    }

    if (!StartEvictingPath(tbl_id, LruFD::kDirectory, "", 0))
    {
        DLOG(INFO) << "Skip cleaning partition directory " << partition_name
                   << " because directory cleanup is already in progress";
        return KvError::NoError;
    }

    auto close_idle_fd = [&](LruFD::Ref &fd_ref,
                             std::string_view fd_name) -> KvError
    {
        if (fd_ref == nullptr || fd_ref.Get()->ref_count_ != 1)
        {
            return KvError::NoError;
        }

        KvError close_err = CloseFile(std::move(fd_ref));
        if (close_err != KvError::NoError)
        {
            LOG(WARNING) << "Failed to close cached-idle " << fd_name
                         << " handle for table " << tbl_id << ": "
                         << ErrorString(close_err);
        }
        return close_err;
    };

    KvError close_err = close_idle_fd(dir_fd, "directory");
    if (close_err != KvError::NoError)
    {
        FinishEvictingPath(tbl_id, LruFD::kDirectory, "", 0);
        return close_err;
    }

    FdIdx root_fd = GetRootFD(tbl_id);
    int dir_res = UnlinkAt(root_fd, partition_name.c_str(), true);
    FinishEvictingPath(tbl_id, LruFD::kDirectory, "", 0);
    if (dir_res == 0 || dir_res == -ENOENT || dir_res == -ENOTEMPTY)
    {
        return KvError::NoError;
    }

    LOG(WARNING) << "Failed to delete partition directory " << partition_name
                 << " for table " << tbl_id << ": " << strerror(-dir_res);
    return ToKvError(dir_res);
}

KvError CloudStoreMgr::TryCleanupLocalPartitionDir(const TableIdent &tbl_id)
{
    const std::string partition_name = tbl_id.ToString();
    if (HasDirBusy(tbl_id))
    {
        pending_busy_dir_cleanup_.insert(tbl_id);
        DLOG(INFO) << "Skip cleaning partition directory " << partition_name
                   << " because directory is busy";
        return KvError::NoError;
    }

    if (HasTrackedLocalFiles(tbl_id))
    {
        DLOG(INFO) << "Skip cleaning partition directory " << partition_name
                   << " because local files are still tracked";
        return KvError::NoError;
    }

    pending_busy_dir_cleanup_.erase(tbl_id);
    return IouringMgr::TryCleanupLocalPartitionDir(tbl_id);
}

KvError ToKvError(int err_no)
{
    if (err_no >= 0)
    {
        return KvError::NoError;
    }
    switch (err_no)
    {
    case -EPERM:
        return KvError::NoPermission;
    case -ENOENT:
        return KvError::NotFound;
    case -EINTR:
    case -EAGAIN:
    case -ENOBUFS:
        return KvError::TryAgain;
    case -ENOMEM:
        return KvError::OutOfMem;
    case -EBUSY:
        return KvError::Busy;
    case -EMFILE:
        return KvError::OpenFileLimit;
    case -ENOSPC:
        return KvError::OutOfSpace;
    default:
        LOG(ERROR) << "ToKvError: " << err_no;
        return KvError::IoFail;
    }
}

std::pair<void *, IouringMgr::UserDataType> IouringMgr::DecodeUserData(
    uint64_t user_data)
{
    UserDataType type = UserDataType(user_data);
    void *ptr = (void *) (user_data >> 8);
    return {ptr, type};
}

void IouringMgr::EncodeUserData(io_uring_sqe *sqe,
                                const void *ptr,
                                IouringMgr::UserDataType type)
{
    void *user_data = (void *) ((uint64_t(ptr) << 8) | uint64_t(type));
    io_uring_sqe_set_data(sqe, user_data);
}

IouringMgr::FdIdx IouringMgr::GetRootFD(const TableIdent &tbl_id)
{
    assert(!eloq_store->root_fds_.empty());
    const size_t num_roots = eloq_store->root_fds_.size();
    size_t disk_idx =
        tbl_id.StorePathIndex(num_roots, eloq_store->options_.store_path_lut);
    int root_fd = eloq_store->root_fds_[disk_idx];
    return {root_fd, false};
}

IouringMgr::LruFD::Ref IouringMgr::GetOpenedFD(const TableIdent &tbl_id,
                                               TypedFileId file_id)
{
    auto it_tbl = tables_.find(tbl_id);
    if (it_tbl == tables_.end())
    {
        return nullptr;
    }
    auto it_fd = it_tbl->second.fds_.find(file_id);
    if (it_fd == it_tbl->second.fds_.end())
    {
        return nullptr;
    }
    // This file may be in the process of being closed.
    LruFD::Ref fd_ref(&it_fd->second, this);
    fd_ref.Get()->mu_.Lock();
    bool empty = (file_id == LruFD::kDirectory)
                     ? fd_ref.Get()->fd_ == LruFD::FdEmpty
                     : fd_ref.Get()->reg_idx_ < 0;
    fd_ref.Get()->mu_.Unlock();
    return empty ? nullptr : fd_ref;
}

std::pair<IouringMgr::LruFD::Ref, KvError> IouringMgr::OpenFD(
    const TableIdent &tbl_id,
    TypedFileId file_id,
    bool direct,
    std::string_view branch_name,
    uint64_t term)
{
    return OpenOrCreateFD(tbl_id, file_id, direct, false, branch_name, term);
}

std::pair<IouringMgr::LruFD::Ref, KvError> IouringMgr::OpenOrCreateFD(
    const TableIdent &tbl_id,
    TypedFileId file_id,
    bool direct,
    bool create,
    std::string_view branch_name,
    uint64_t term,
    bool skip_cloud_lookup)
{
    // Tristate result for an existing LruFD slot, computed under the slot's
    // mutex. CachedHit -> reuse as-is. CachedMismatch -> non-local mode only,
    // close the registered FD and reopen under the requested branch/term.
    // Empty -> open/create from scratch.
    enum class CacheState
    {
        Empty,
        CachedHit,
        CachedMismatch,
    };
    auto classify = [&](const LruFD *fd) -> CacheState
    {
        if (file_id == LruFD::kDirectory)
        {
            return fd->fd_ != LruFD::FdEmpty ? CacheState::CachedHit
                                             : CacheState::Empty;
        }
        if (fd->reg_idx_ < 0)
        {
            return CacheState::Empty;
        }
        if (eloq_store->Mode() == StoreMode::Local)
        {
            return CacheState::CachedHit;
        }
        // The term is part of the file's name: another term, also term 0, is
        // another file.
        if (fd->term_ != term)
        {
            return CacheState::CachedMismatch;
        }
        std::string_view cached_branch = fd->branch_name_;
        if (!cached_branch.empty() && cached_branch != branch_name)
        {
            return CacheState::CachedMismatch;
        }
        return CacheState::CachedHit;
    };

    // Fast path: lookup-only, no inserts and no eviction waits. The common
    // case is a CachedHit; in that case the slow-path bookkeeping below
    // (eviction waits, try_emplace, dir-eviction handshake) is pure overhead.
    {
        auto it_tbl = tables_.find(tbl_id);
        if (it_tbl != tables_.end())
        {
            auto it_fd = it_tbl->second.fds_.find(file_id);
            if (it_fd != it_tbl->second.fds_.end())
            {
                LruFD::Ref lru_fd(&it_fd->second, this);
                lru_fd.Get()->mu_.Lock();
                if (classify(lru_fd.Get()) == CacheState::CachedHit)
                {
                    lru_fd.Get()->mu_.Unlock();
                    return {std::move(lru_fd), KvError::NoError};
                }
                lru_fd.Get()->mu_.Unlock();
                // Drop Ref; slow path will re-acquire via try_emplace and
                // handle Empty/CachedMismatch from there.
            }
        }
    }

    KvTask *current_task = ThdTask();
    if (current_task != nullptr && !current_task->ReadOnly())
    {
        auto *write_task = static_cast<WriteTask *>(current_task);
        if (write_task->NeedWaitDirEviction())
        {
            WaitForEvictingPath(tbl_id, LruFD::kDirectory, "", 0);
            write_task->ClearNeedWaitDirEviction();
        }
    }
    WaitForEvictingPath(tbl_id, file_id, branch_name, term);
    auto [it_tbl, inserted] = tables_.try_emplace(tbl_id);
    if (inserted)
    {
        it_tbl->second.tbl_id_ = &it_tbl->first;
    }
    PartitionFiles *tbl = &it_tbl->second;
    auto [it_fd, _] = tbl->fds_.try_emplace(file_id, tbl, file_id, term);
    LruFD::Ref lru_fd(&it_fd->second, this);

    // Avoid multiple coroutines from concurrently opening or closing the same
    // file duplicately.
    lru_fd.Get()->mu_.Lock();
    switch (classify(lru_fd.Get()))
    {
    case CacheState::CachedHit:
        // Race recovery: another coroutine populated the slot between the
        // fast-path lookup and now.
        lru_fd.Get()->mu_.Unlock();
        return {std::move(lru_fd), KvError::NoError};
    case CacheState::CachedMismatch:
    {
        assert(file_id != LruFD::kDirectory);
        assert(eloq_store->Mode() != StoreMode::Local);
        DLOG(INFO) << "OpenOrCreateFD branch/term mismatch, tbl=" << tbl_id
                   << " file_id=" << file_id.ToString()
                   << " cached_branch=" << lru_fd.Get()->branch_name_
                   << " cached_term=" << lru_fd.Get()->term_
                   << " requested_branch=" << branch_name
                   << " requested_term=" << term;
        int old_idx = lru_fd.Get()->reg_idx_;
        int res = CloseDirect(old_idx);
        if (res < 0)
        {
            lru_fd.Get()->mu_.Unlock();
            return {nullptr, ToKvError(res)};
        }
        lru_fd.Get()->reg_idx_ = -1;
        break;  // fall through to open/create
    }
    case CacheState::Empty:
        break;  // fall through to open/create
    }

    int fd;
    KvError error = KvError::NoError;
    if (file_id == LruFD::kDirectory)
    {
        FdIdx root_fd = GetRootFD(tbl_id);
        std::string dirname = tbl_id.ToString();
        fd = OpenAt(root_fd, dirname.c_str(), oflags_dir, 0, false);
        if (fd == -ENOENT && create)
        {
            fd = MakeDir(root_fd, dirname.c_str());
        }
    }
    else
    {
        // A data, value or segment file is never created by this open: a
        // missing one is created by CreateFile below, which preallocates it
        // where appends go to it. Opened with O_CREAT here, the file would
        // exist after this call, CreateFile would be skipped, and every
        // append would extend the file. An extending direct write holds the
        // file's lock in the kernel until the device has finished, and reads
        // of that file wait for it.
        const bool create_here =
            create && file_id.value_ >= TypedFileId::kMinReserved;
        uint64_t flags =
            O_RDWR | (direct ? O_DIRECT : 0) | (create_here ? O_CREAT : 0);
        // openat2 rejects a mode without O_CREAT.
        uint64_t mode = create_here ? 0644 : 0;
        fd = OpenFile(
            tbl_id, file_id, flags, mode, branch_name, term, skip_cloud_lookup);
        if (fd == -ENOENT && create)
        {
            // This must be data or segment file because manifest should
            // always be created by call WriteSnapshot.
            assert(file_id.value_ < TypedFileId::kMinReserved);
            auto [dfd_ref, err] =
                OpenOrCreateFD(tbl_id, LruFD::kDirectory, false, true, "", 0);
            error = err;
            if (dfd_ref != nullptr)
            {
                TEST_KILL_POINT_WEIGHT("OpenOrCreateFD:CreateFile", 100)
                fd = CreateFile(std::move(dfd_ref), file_id, branch_name, term);
            }
        }
    }

    if (fd < 0)
    {
        // Open or create failed.
        if (error == KvError::NoError)
        {
            error = ToKvError(fd);
        }
        if (file_id == LruFD::kManifest &&
            (error == KvError::NotFound || error == KvError::ResourceMissing))
        {
            // Manifest not found, this is normal so don't log it.
        }
        else
        {
            LOG(ERROR) << "open failed " << tbl_id << " file id "
                       << file_id.ToString() << " : " << ErrorString(error);
        }
        lru_fd.Get()->mu_.Unlock();
        lru_fd = LruFD::Ref();
        return {nullptr, error};
    }

    if (file_id == LruFD::kDirectory)
    {
        lru_fd.Get()->fd_ = fd;
        lru_fd.Get()->reg_idx_ = -1;
    }
    else
    {
        lru_fd.Get()->reg_idx_ = fd;
        lru_fd.Get()->fd_ = LruFD::FdEmpty;
    }

    // Set term and branch_name on newly opened file FD (data and manifest).
    if (file_id != LruFD::kDirectory)
    {
        lru_fd.Get()->term_ = term;
        lru_fd.Get()->branch_name_ = InternBranchName(branch_name);
    }
    lru_fd.Get()->mu_.Unlock();
    return {std::move(lru_fd), KvError::NoError};
}

bool IouringMgr::GetBranchNameAndTerm(const TableIdent &tbl_id,
                                      TypedFileId file_id,
                                      std::string &branch_name,
                                      uint64_t &term)
{
    auto it_term_tbl = branch_file_mapping_.find(tbl_id);
    if (it_term_tbl == branch_file_mapping_.end())
    {
        return false;
    }
    const auto &mapping = it_term_tbl->second;
    return ::eloqstore::GetBranchNameAndTerm(
        mapping, file_id, branch_name, term);
}

void IouringMgr::SetBranchFileIdTerm(const TableIdent &tbl_id,
                                     TypedFileId file_id,
                                     std::string_view branch_name,
                                     uint64_t term)
{
    auto &mapping = branch_file_mapping_[tbl_id];
    const FileId raw_id = file_id.ToFileId();
    const bool is_segment = file_id.IsSegmentFile();
    const bool is_value = file_id.IsValueFile();

    if (!mapping.empty() && mapping.back().branch_name_ == branch_name &&
        mapping.back().term_ == term)
    {
        // Same (branch, term) generation — extend the existing entry's
        // max for the appropriate file class.
        BranchFileRange &back = mapping.back();
        if (is_segment)
        {
            CHECK(raw_id >= back.max_segment_file_id_)
                << "segment file_id must be allocated in ascending order "
                   "for the same branch and term";
            back.max_segment_file_id_ = raw_id;
        }
        else if (is_value)
        {
            CHECK(raw_id >= back.max_value_file_id_)
                << "value file_id must be allocated in ascending order for "
                   "the same branch and term";
            back.max_value_file_id_ = raw_id;
        }
        else
        {
            CHECK(raw_id >= back.max_file_id_)
                << "data file_id must be allocated in ascending order for "
                   "the same branch and term";
            back.max_file_id_ = raw_id;
        }
        return;
    }

    // New (branch, term) — inherit the *other* classes' running maxima from
    // the previous entry so the per-field non-decreasing invariants hold.
    BranchFileRange entry;
    entry.branch_name_ = std::string(branch_name);
    entry.term_ = term;
    if (!mapping.empty())
    {
        entry.max_file_id_ = mapping.back().max_file_id_;
        entry.max_segment_file_id_ = mapping.back().max_segment_file_id_;
        entry.max_value_file_id_ = mapping.back().max_value_file_id_;
    }
    if (is_segment)
    {
        entry.max_segment_file_id_ = raw_id;
    }
    else if (is_value)
    {
        entry.max_value_file_id_ = raw_id;
    }
    else
    {
        entry.max_file_id_ = raw_id;
    }
    mapping.push_back(std::move(entry));
}

void IouringMgr::SetBranchFileMapping(const TableIdent &tbl_id,
                                      BranchFileMapping mapping)
{
    branch_file_mapping_[tbl_id] = std::move(mapping);
}

void IouringMgr::RollbackBranchFileTail(const TableIdent &tbl_id,
                                        size_t pre_size,
                                        FileId pre_max_file_id,
                                        FileId pre_max_segment_file_id,
                                        FileId pre_max_value_file_id)
{
    auto it = branch_file_mapping_.find(tbl_id);
    if (it == branch_file_mapping_.end())
    {
        return;
    }
    BranchFileMapping &mapping = it->second;
    // Drop the (branch, term) entries this aborted task appended (at most one,
    // but pop defensively until the size matches the snapshot).
    while (mapping.size() > pre_size)
    {
        mapping.pop_back();
    }
    // Restore the surviving tail's high-water marks; the task had extended them
    // in place. When pre_size == 0 the mapping was empty before the task, so
    // there is nothing left to restore after the pops above.
    if (pre_size > 0 && !mapping.empty())
    {
        mapping.back().max_file_id_ = pre_max_file_id;
        mapping.back().max_segment_file_id_ = pre_max_segment_file_id;
        mapping.back().max_value_file_id_ = pre_max_value_file_id;
    }
}

std::string_view IouringMgr::InternBranchName(std::string_view name)
{
    absl::string_view absl_name(name.data(), name.size());
    auto it = branch_name_pool_.find(absl_name);
    if (it != branch_name_pool_.end())
    {
        return *it;
    }
    auto [inserted_it, inserted] = branch_name_pool_.emplace(std::string(name));
    return *inserted_it;
}

const BranchFileMapping &IouringMgr::GetBranchFileMapping(
    const TableIdent &tbl_id)
{
    static const BranchFileMapping empty{};
    auto it = branch_file_mapping_.find(tbl_id);
    if (it == branch_file_mapping_.end())
    {
        return empty;
    }
    return it->second;
}

uint16_t IouringMgr::LookupPoolBufIndex(const char *base,
                                        uint8_t slice_shift,
                                        uint16_t slice_cnt,
                                        size_t last_slice_size,
                                        const char *ptr,
                                        size_t len)
{
    constexpr uint16_t not_found = std::numeric_limits<uint16_t>::max();
    if (base == nullptr || slice_cnt == 0 || len == 0)
    {
        return not_found;
    }
    // Compared as integers: the range may be memory unrelated to the pool.
    const uintptr_t pool_begin = reinterpret_cast<uintptr_t>(base);
    const uintptr_t begin = reinterpret_cast<uintptr_t>(ptr);
    const size_t pool_bytes =
        ((size_t{slice_cnt} - 1) << slice_shift) + last_slice_size;
    if (begin < pool_begin)
    {
        return not_found;
    }
    const size_t diff = begin - pool_begin;
    if (diff >= pool_bytes || len > pool_bytes - diff)
    {
        return not_found;
    }
    const size_t idx = diff >> slice_shift;
    if (((diff + len - 1) >> slice_shift) != idx)
    {
        return not_found;
    }
    return static_cast<uint16_t>(idx);
}

inline uint16_t IouringMgr::LookupRegisteredBufferIndex(const char *ptr) const
{
    DCHECK(buffers_registered_);
    DCHECK(ptr != nullptr);
    DCHECK(registered_buf_base_ != nullptr);
    DCHECK_GT(registered_buf_stride_, 0);
    DCHECK_GT(registered_buf_shift_, 0);
    DCHECK_GT(registered_buf_count_, 0);
    size_t diff = static_cast<size_t>(ptr - registered_buf_base_);
    [[maybe_unused]] size_t max_bytes =
        registered_buf_stride_ * (registered_buf_count_ - 1) +
        registered_last_slice_size_;
    DCHECK_LT(diff, max_bytes);
    size_t idx = diff >> registered_buf_shift_;
    if (idx >= registered_buf_count_)
    {
        idx = registered_buf_count_ - 1;
    }
    return static_cast<uint16_t>(idx);
}

std::pair<FileId, uint32_t> IouringMgr::ConvFilePageId(FilePageId file_page_id,
                                                       bool value_file) const
{
    const uint8_t shift = options_->PagesPerFileShift(value_file);
    FileId file_id = file_page_id >> shift;
    uint32_t offset = (file_page_id & ((uint64_t{1} << shift) - 1)) *
                      options_->data_page_size;
    assert(!(offset & (page_align - 1)));
    return {file_id, offset};
}

std::pair<FileId, uint32_t> IouringMgr::ConvFileSegmentId(
    FilePageId file_segment_id) const
{
    FileId file_id = file_segment_id >> options_->segments_per_file_shift;
    uint32_t offset =
        (file_segment_id & ((1 << options_->segments_per_file_shift) - 1)) *
        options_->segment_size;
    return {file_id, offset};
}

void IouringMgr::Submit()
{
    // Refill the device rate budget once per loop iteration (M4). Must run
    // on every iteration — including no-op ones — because refill is the
    // only wake source for rate-budget waiters.
    if (rate_budget_.Enabled())
    {
        rate_budget_.RefillAndWake(Shard::ReadTimeMicroseconds());
    }

    const uint32_t prepared_before = prepared_sqe_;
    const uint32_t sq_flags = ring_.sq.kflags == nullptr ? 0 : *ring_.sq.kflags;
    const bool need_taskrun = (sq_flags & IORING_SQ_TASKRUN) != 0;

    if (prepared_before == 0 && !need_taskrun)
    {
        // The common no-op path. With IORING_SETUP_DEFER_TASKRUN there is
        // a race window after I/O completion where the kernel has work
        // queued but has not yet set IORING_SQ_TASKRUN. If we never
        // re-enter the kernel, those CQEs never get delivered and any
        // tasks waiting on them stall indefinitely (the shard thread
        // pegs a core in user mode and client `Wait()`s never return).
        //
        // Bound the worst-case stall by forcing an
        // io_uring_enter(GETEVENTS) every kForceSubmitEveryNoOps
        // iterations even when the flag claims there is nothing to do.
        // The extra syscall amortizes to 1 / N iterations, so the
        // overhead is small while the recovery window is bounded.
        if (++consecutive_skipped_submits_ < kForceSubmitEveryNoOps)
        {
            return;
        }
        consecutive_skipped_submits_ = 0;
        int forced_ret = io_uring_enter(
            ring_.ring_fd, 0, 0, IORING_ENTER_GETEVENTS, nullptr);
        if (__builtin_expect(forced_ret < 0, 0))
        {
            LOG(ERROR) << "io_uring_enter(GETEVENTS) [forced] failed "
                       << forced_ret;
        }
        return;
    }

    // Any path that actually enters the kernel resets the skip counter.
    consecutive_skipped_submits_ = 0;

    int ret = 0;
    if (prepared_before == 0)
    {
        // No new SQE, but taskrun is pending. Enter kernel to drive task_work.
        ret = io_uring_enter(
            ring_.ring_fd, 0, 0, IORING_ENTER_GETEVENTS, nullptr);
    }
    else
    {
        ret = io_uring_submit(&ring_);
    }

    if (__builtin_expect(ret < 0, 0))
    {
        if (prepared_before == 0)
        {
            LOG(ERROR) << "io_uring_enter(GETEVENTS) failed " << ret;
        }
        else
        {
            LOG(ERROR) << "iouring submit failed " << ret;
        }
    }
    else if (prepared_before != 0)
    {
        prepared_sqe_ -= ret;
    }
}

void IouringMgr::FlushSubmit()
{
    if (prepared_sqe_ == 0)
    {
        // Nothing was prepared after the round's Submit. Kernel re-entry
        // (and with it the DEFER_TASKRUN forced-enter safety net) is
        // Submit's job at the top of the next round, so deliberately do
        // not touch consecutive_skipped_submits_ here: this call must not
        // perturb that cadence.
        return;
    }
    // A round that prepared SQEs is entering the kernel now, so the skip
    // counter restarts exactly as it would in Submit.
    consecutive_skipped_submits_ = 0;
    int ret = io_uring_submit(&ring_);
    if (__builtin_expect(ret < 0, 0))
    {
        LOG(ERROR) << "iouring flush submit failed " << ret;
        return;
    }
    prepared_sqe_ -= ret;
}

void IouringMgr::PollComplete()
{
    if (io_stats_enabled_)
    {
        loop_now_us_ = Shard::ReadTimeMicroseconds();
    }
    io_uring_cqe *cqe = nullptr;
    io_uring_peek_cqe(&ring_, &cqe);
    unsigned head;
    unsigned cnt = 0;
    io_uring_for_each_cqe(&ring_, head, cqe)
    {
        cnt++;

        auto [ptr, type] = DecodeUserData(cqe->user_data);
        KvTask *task = nullptr;
        switch (type)
        {
        case UserDataType::KvTaskPageRead:
        case UserDataType::KvTask:
            task = static_cast<KvTask *>(ptr);
            if (type == UserDataType::KvTaskPageRead)
            {
                TEST_FAIL_POINT_ACTION("KvTaskPageReadCqe", cqe->res = -EIO);
                ReleaseIoWindow(1);
                if (io_stats_enabled_)
                {
                    task->op_cqe_us_ = loop_now_us_;
                }
            }
            task->io_res_ = cqe->res;
            task->io_flags_ = cqe->flags;
            break;
        case UserDataType::BaseReqPageRead:
        case UserDataType::BaseReqFsync:
        case UserDataType::BaseReqRangeRead:
        case UserDataType::BaseReq:
        {
            BaseReq *req = static_cast<BaseReq *>(ptr);
            if (type == UserDataType::BaseReqPageRead)
            {
                TEST_FAIL_POINT_ACTION("BaseReqPageReadCqe", cqe->res = -EIO);
                ReleaseIoWindow(1);
            }
            else if (type == UserDataType::BaseReqFsync)
            {
                TEST_FAIL_POINT_ACTION("BaseReqFsyncCqe", cqe->res = -EIO);
                // Mirrors the per-SQE acquire in FdatasyncFiles;
                // unconditional so failed CQEs release their command too.
                ReleaseIoWindow(1);
            }
            else if (type == UserDataType::BaseReqRangeRead)
            {
                TEST_FAIL_POINT_ACTION("BaseReqRangeReadCqe", cqe->res = -EIO);
                ReleaseIoWindow(static_cast<RangeReadReq *>(req)->window_cost_);
            }
            req->res_ = cqe->res;
            req->flags_ = cqe->flags;
            task = req->task_;
            break;
        }
        case UserDataType::WriteReq:
        {
            WriteReq *req = static_cast<WriteReq *>(ptr);
            TEST_FAIL_POINT_ACTION("WriteReqCqe", cqe->res = -EIO);
            KvError err;
            assert(cqe->res <= options_->data_page_size);
            if (cqe->res < 0)
            {
                err = ToKvError(cqe->res);
            }
            else if (cqe->res < options_->data_page_size)
            {
                err = KvError::TryAgain;
            }
            else
            {
                err = KvError::NoError;
            }
            req->task_->WritePageCallback(std::move(req->page_), err);
            task = req->task_;
            write_req_pool_->Free(req);
            ReleaseIoWindow(1);
            break;
        }
        case UserDataType::MergedWriteReq:
        {
            MergedWriteReq *req = static_cast<MergedWriteReq *>(ptr);
            TEST_FAIL_POINT_ACTION("MergedWriteReqCqe", cqe->res = -EIO);
            KvError err;
            if (cqe->res < 0)
            {
                err = ToKvError(cqe->res);
            }
            else if (static_cast<size_t>(cqe->res) < req->bytes_)
            {
                err = KvError::TryAgain;
            }
            else
            {
                err = KvError::NoError;
            }

            for (VarPage &page : req->pages_)
            {
                req->task_->WritePageCallback(std::move(page), err);
                req->task_->FinishIo();
            }
            ReleaseWriteBuffer(req->buf_ptr_, req->buf_index_);
            for (size_t i = 0; i < req->release_ptrs_.size(); ++i)
            {
                if (req->release_ptrs_[i] != nullptr)
                {
                    ReleaseWriteBuffer(req->release_ptrs_[i],
                                       req->release_indices_[i]);
                }
            }
            // Cost must mirror SubmitMergedWrite's AcquireIoWindow exactly.
            ReleaseIoWindow(DeviceCmdCost(req->bytes_));
            merged_write_req_pool_->Free(req);
            continue;
        }
        default:
            assert(false);
            continue;
        }
        assert(task != nullptr);
        task->FinishIo();
    }

    io_uring_cq_advance(&ring_, cnt);
    waiting_sqe_.WakeN(cnt);
    CHECK_GE(inflight_ios_, cnt);
    inflight_ios_ -= cnt;

    if (io_stats_enabled_)
    {
        if (round_prev_us_ != 0)
        {
            const uint64_t r = loop_now_us_ - round_prev_us_;
            round_sum_us_ += r;
            round_max_us_ = std::max(round_max_us_, r);
            ++round_cnt_;
        }
        round_prev_us_ = loop_now_us_;
        ++stats_iters_;
        if (cnt > 0)
        {
            ++stats_polls_nonzero_;
            stats_cqes_ += cnt;
            ++stats_batch_hist_[cnt > 8 ? 0 : cnt];
        }
        if (loop_now_us_ >= stats_next_flush_us_)
        {
            if (stats_next_flush_us_ != 0 && VLOG_IS_ON(1) && stats_cqes_ > 0)
            {
                const uint64_t n = stage_cnt_ > 0 ? stage_cnt_ : 1;
                VLOG(1) << "opstages n=" << stage_cnt_
                        << " gate_avg=" << stage_sum_us_[0] / n
                        << " sqe2cqe_avg=" << stage_sum_us_[1] / n
                        << " cqe2res_avg=" << stage_sum_us_[2] / n
                        << " q_wait_avg=" << stage_sum_us_[3] / n
                        << " start_lag_avg=" << stage_sum_us_[5] / n
                        << " task2gate_avg=" << stage_sum_us_[4] / n
                        << " q_wait_max=" << stage_max_us_[3]
                        << " start_lag_max=" << stage_max_us_[5]
                        << " task2gate_max=" << stage_max_us_[4]
                        << " round_avg_ns="
                        << (round_cnt_ ? round_sum_us_ * 1000 / round_cnt_ : 0)
                        << " round_max_us=" << round_max_us_
                        << " gate_max=" << stage_max_us_[0]
                        << " sqe2cqe_max=" << stage_max_us_[1]
                        << " cqe2res_max=" << stage_max_us_[2];
                std::fill(
                    std::begin(stage_sum_us_), std::end(stage_sum_us_), 0);
                std::fill(
                    std::begin(stage_max_us_), std::end(stage_max_us_), 0);
                stage_cnt_ = 0;
                round_sum_us_ = 0;
                round_max_us_ = 0;
                round_cnt_ = 0;
                VLOG(1) << "loopstats tid=" << syscall(SYS_gettid)
                        << " iters/s=" << stats_iters_ / 5
                        << " cqes/s=" << stats_cqes_ / 5 << " avg_batch="
                        << static_cast<double>(stats_cqes_) /
                               static_cast<double>(stats_polls_nonzero_)
                        << " hist(1..8,9+)=" << stats_batch_hist_[1] << ","
                        << stats_batch_hist_[2] << "," << stats_batch_hist_[3]
                        << "," << stats_batch_hist_[4] << ","
                        << stats_batch_hist_[5] << "," << stats_batch_hist_[6]
                        << "," << stats_batch_hist_[7] << ","
                        << stats_batch_hist_[8] << "," << stats_batch_hist_[0];
            }
            stats_iters_ = 0;
            stats_polls_nonzero_ = 0;
            stats_cqes_ = 0;
            std::fill(
                std::begin(stats_batch_hist_), std::end(stats_batch_hist_), 0);
            stats_next_flush_us_ = loop_now_us_ + 5'000'000;
        }
    }
}

int IouringMgr::MakeDir(FdIdx dir_fd, const char *path)
{
    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    io_uring_prep_mkdirat(sqe, dir_fd.first, path, 0775);
    int res = ThdTask()->WaitIoResult();
    if (res < 0)
    {
        LOG(ERROR) << "mkdirat " << path << " failed " << strerror(-res);
        return res;
    }
    res = Fdatasync(dir_fd);
    if (res < 0)
    {
        LOG(ERROR) << "fsync directory failed " << strerror(-res);
        return res;
    }
    return OpenAt(dir_fd, path, oflags_dir, 0, false);
}

bool IouringMgr::AppendsToPreallocated(TypedFileId file_id) const
{
    // The files CreateFile preallocates for appending: data and value files
    // in append mode. Segment files are preallocated too, but their writes
    // are left as they were.
    return options_->data_append_mode &&
           file_id.value_ < TypedFileId::kMinReserved &&
           !file_id.IsSegmentFile();
}

int IouringMgr::CreateFile(LruFD::Ref dir_fd,
                           TypedFileId file_id,
                           std::string_view branch_name,
                           uint64_t term)
{
    assert(file_id.value_ < TypedFileId::kMinReserved);
    uint64_t flags = O_CREAT | O_RDWR | O_DIRECT;
    std::string filename = TypedFileName(file_id, branch_name, term);
    int fd = OpenAt(dir_fd.FdPair(), filename.c_str(), flags, 0644);
    if (fd >= 0)
    {
        // Multiple data files may be created in one
        // WriteTask. Table partition directory FD will
        // be marked as dirty every time, but only fsync
        // it once when SyncData.
        dir_fd.Get()->dirty_ = true;
        if (file_id.IsSegmentFile())
        {
            // Segment files are always append-only; pre-allocate to avoid
            // frequent metadata updates.
            Fallocate({fd, true}, options_->SegmentFileSize());
        }
        else if (options_->data_append_mode)
        {
            // Avoid update metadata (file size) of file frequently in append
            // write mode.
            Fallocate({fd, true},
                      file_id.IsValueFile() ? options_->ValueFileSize()
                                            : options_->DataFileSize());
        }
    }
    return fd;
}

int IouringMgr::OpenFile(const TableIdent &tbl_id,
                         TypedFileId file_id,
                         uint64_t flags,
                         uint64_t mode,
                         std::string_view branch_name,
                         uint64_t term,
                         bool skip_cloud_lookup)
{
    (void) skip_cloud_lookup;
    fs::path path = tbl_id.ToString();
    if (file_id == LruFD::kManifest)
    {
        path.append(BranchManifestFileName(branch_name, term));
    }
    else
    {
        // Data/segment file is always opened with O_DIRECT.
        assert((flags & O_DIRECT) == O_DIRECT);
        assert(file_id.value_ < TypedFileId::kMinReserved);
        path.append(TypedFileName(file_id, branch_name, term));
    }
    FdIdx root_fd = GetRootFD(tbl_id);
    return OpenAt(root_fd, path.c_str(), flags, mode);
}

int IouringMgr::OpenAt(FdIdx dir_fd,
                       const char *path,
                       uint64_t flags,
                       uint64_t mode,
                       bool fixed_target)
{
    EvictFD();
    uint64_t open_flags = flags;
    if ((open_flags & O_DIRECTORY) == 0)
    {
        open_flags |= O_NOATIME;
    }
    open_how how = {.flags = open_flags, .mode = mode, .resolve = 0};
    if (fixed_target)
    {
        uint32_t idx = AllocRegisterIndex();
        if (idx == UINT32_MAX)
        {
            LOG(ERROR) << "register file slot used up";
            return -EMFILE;
        }
        io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
        io_uring_prep_openat2_direct(sqe, dir_fd.first, path, &how, idx);
        int res = ThdTask()->WaitIoResult();
        if (res < 0)
        {
            FreeRegisterIndex(idx);
            return res;
        }
        lru_fd_count_++;
        return static_cast<int>(idx);
    }

    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    io_uring_prep_openat2(sqe, dir_fd.first, path, &how);
    int fd = ThdTask()->WaitIoResult();
    if (fd < 0)
    {
        return fd;
    }
    lru_fd_count_++;
    return fd;
}

int IouringMgr::Read(FdIdx fd, char *dst, size_t n, uint64_t offset)
{
    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    if (fd.second)
    {
        sqe->flags |= IOSQE_FIXED_FILE;
    }
    io_uring_prep_read(sqe, fd.first, dst, n, offset);
    return ThdTask()->WaitIoResult();
}

int IouringMgr::Write(FdIdx fd, const char *src, size_t n, uint64_t offset)
{
    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    if (fd.second)
    {
        sqe->flags |= IOSQE_FIXED_FILE;
    }
    io_uring_prep_write(sqe, fd.first, src, n, offset);
    return ThdTask()->WaitIoResult();
}

KvError IouringMgr::SyncFile(LruFD::Ref fd)
{
    int res = Fdatasync(fd.FdPair());
    if (res == 0)
    {
        fd.Get()->dirty_ = false;
    }
    return ToKvError(res);
}

KvError IouringMgr::FdatasyncFiles(const TableIdent &tbl_id,
                                   std::span<LruFD::Ref> fds)
{
    struct FsyncReq : BaseReq
    {
        FsyncReq(KvTask *task, LruFD::Ref fd)
            : BaseReq(task), fd_ref_(std::move(fd)) {};
        LruFD::Ref fd_ref_;
    };

    // Fsync all dirty files/directory.
    std::vector<FsyncReq> reqs;
    reqs.reserve(fds.size());
    // Rate budget (M4): one device op per fsync, no bytes. Other metadata
    // ops (open, statx, rename, ...) stay exempt, matching M1.
    AdmitWrite(tbl_id, static_cast<uint32_t>(fds.size()), 0);
    // Instrumented for IO QoS evaluation (io_qos.md): fsync stalls are a
    // distinct interference channel from page-IO queueing.
    const uint64_t fsync_start_us = shard->ReadTimeMicroseconds();
    for (LruFD::Ref &fd_ref : fds)
    {
        // FsyncReq elements have pointer stability, because we have reserved
        // enough space for this vector so that it will never reallocate.
        const FsyncReq &req = reqs.emplace_back(ThdTask(), fd_ref);
        auto [fd, registered] = req.fd_ref_.FdPair();
        // Window admission (M2): a flush occupies a device queue slot like
        // any command, so a checkpoint's batch must not bypass the cap.
        // Per-SQE acquire, like the page-read paths; a mid-loop wait lets
        // the shard loop submit the already-charged SQEs. Released once
        // per BaseReqFsync CQE in PollComplete.
        AcquireIoWindow(1);
        io_uring_sqe *sqe = GetSQE(UserDataType::BaseReqFsync, &req);
        if (registered)
        {
            sqe->flags |= IOSQE_FIXED_FILE;
        }
        io_uring_prep_fsync(sqe, fd, IORING_FSYNC_DATASYNC);
    }
    ThdTask()->WaitIo();
    fdatasync_count_.store(
        fdatasync_count_.load(std::memory_order_relaxed) + reqs.size(),
        std::memory_order_relaxed);
    fdatasync_us_.store(fdatasync_us_.load(std::memory_order_relaxed) +
                            shard->DurationMicroseconds(fsync_start_us),
                        std::memory_order_relaxed);

    // Check results.
    KvError err = KvError::NoError;
    for (const FsyncReq &req : reqs)
    {
        if (req.res_ < 0)
        {
            err = ToKvError(req.res_);
            LOG(ERROR) << "fsync file failed " << tbl_id << '@'
                       << req.fd_ref_.Get()->file_id_.ToString() << " : "
                       << strerror(-req.res_);
        }
    }
    return err;
}

KvError IouringMgr::SyncFiles(const TableIdent &tbl_id,
                              std::span<LruFD::Ref> fds)
{
    KvError err = FdatasyncFiles(tbl_id, fds);
    CHECK_KV_ERR(err);
    for (LruFD::Ref &fd_ref : fds)
    {
        if (auto *fd = fd_ref.Get())
        {
            fd->dirty_ = false;
        }
    }
    return KvError::NoError;
}

KvError IouringMgr::CloseFiles(std::span<LruFD::Ref> fds,
                               std::vector<LruFD::Ref> *failed_fds)
{
    if (failed_fds != nullptr)
    {
        failed_fds->clear();
    }

    struct CloseReq : BaseReq
    {
        CloseReq(KvTask *task, LruFD::Ref fd)
            : BaseReq(task), fd_ref_(std::move(fd)) {};
        LruFD::Ref fd_ref_;
        int reg_idx_{-1};
        int fd_{LruFD::FdEmpty};
    };

    struct PendingClose
    {
        LruFD::Ref *fd_ref;
        LruFD *lru_fd;
        bool locked;
        int reg_idx;
    };
    // We need to flush dirty pages and close.
    std::vector<PendingClose> pendings;
    pendings.reserve(fds.size());
    std::unordered_map<const TableIdent *, std::vector<LruFD::Ref>>
        dirty_groups;
    dirty_groups.reserve(4);

    for (auto &fd_ref : fds)
    {
        LruFD *lru_fd = fd_ref.Get();
        if (lru_fd == nullptr)
        {
            continue;
        }

        lru_fd->mu_.Lock();
        if (lru_fd->reg_idx_ < 0 && lru_fd->fd_ == LruFD::FdEmpty)
        {
            lru_fd->mu_.Unlock();
            continue;
        }

        pendings.push_back(
            PendingClose{&fd_ref, lru_fd, true, lru_fd->reg_idx_});
        if (lru_fd->dirty_)
        {
            const TableIdent *tbl_id = lru_fd->tbl_->tbl_id_;
            auto [it, _] =
                dirty_groups.try_emplace(tbl_id, std::vector<LruFD::Ref>{});
            it->second.emplace_back(fd_ref);
        }
    }

    auto unlock_pendings = [&pendings]()
    {
        for (size_t i = 0; i < pendings.size(); ++i)
        {
            if (pendings[i].locked)
            {
                pendings[i].lru_fd->mu_.Unlock();
                pendings[i].locked = false;
            }
        }
    };

    KvError err = KvError::NoError;
    for (auto &[tbl_id, refs] : dirty_groups)
    {
        err =
            SyncFiles(*tbl_id, std::span<LruFD::Ref>(refs.data(), refs.size()));
        if (err != KvError::NoError)
        {
            if (failed_fds != nullptr)
            {
                for (const PendingClose &pending : pendings)
                {
                    failed_fds->emplace_back(*pending.fd_ref);
                }
            }
            unlock_pendings();
            return err;
        }
    }

    KvError close_err = KvError::NoError;
    // Chunk close submission. Closing a partition's many accumulated files used
    // to build one close SQE per fd in a single uninterrupted loop before a
    // single WaitIo, holding the shard worker thread for tens of ms (observed
    // in GC:DeleteSegment) and stalling Redis serving on the same core. Process
    // in bounded chunks with a WaitIo per chunk so the worker yields between
    // batches. Not-yet-processed pendings stay fd-locked across a chunk's
    // WaitIo; that is brief, lock-ordered contention (the eloqstore Mutex
    // yields, never deadlocks), released as each chunk completes.
    constexpr size_t kCloseChunk = 128;
    // Reused across chunks: the backing buffer (and the CloseReq addresses
    // handed to io_uring) is allocated once. clear() runs at the top of each
    // chunk, after the previous chunk's WaitIo has drained its SQEs.
    std::vector<CloseReq> reqs;
    reqs.reserve(std::min(kCloseChunk, pendings.size()));
    for (size_t base = 0; base < pendings.size(); base += kCloseChunk)
    {
        const size_t chunk_end = std::min(base + kCloseChunk, pendings.size());
        reqs.clear();

        for (size_t idx = base; idx < chunk_end; ++idx)
        {
            PendingClose &pending = pendings[idx];
            if (!pending.locked)
            {
                continue;
            }
            LruFD *lru_fd = pending.lru_fd;
            LruFD::Ref &fd_ref = *pending.fd_ref;

            CloseReq &req = reqs.emplace_back(ThdTask(), fd_ref);
            io_uring_sqe *sqe = GetSQE(UserDataType::BaseReq, &req);
            if (lru_fd->reg_idx_ < 0)
            {
                req.fd_ = lru_fd->fd_;
                lru_fd->fd_ = LruFD::FdEmpty;
                io_uring_prep_close(sqe, req.fd_);
            }
            else
            {
                req.reg_idx_ = pending.reg_idx;
                lru_fd->reg_idx_ = -1;
                lru_fd->fd_ = LruFD::FdEmpty;
                io_uring_prep_close_direct(sqe, req.reg_idx_);
            }

            lru_fd->mu_.Unlock();
            pending.locked = false;
        }

        if (reqs.empty())
        {
            continue;
        }
        ThdTask()->WaitIo();

        for (const CloseReq &req : reqs)
        {
            if (req.res_ < 0)
            {
                LOG(ERROR) << "close file failed file_id="
                           << req.fd_ref_.Get()->file_id_.ToString() << " : "
                           << strerror(-req.res_);
                if (close_err == KvError::NoError)
                {
                    close_err = ToKvError(req.res_);
                }
                if (failed_fds != nullptr)
                {
                    failed_fds->emplace_back(req.fd_ref_);
                }
            }
            if (req.reg_idx_ >= 0)
            {
                FreeRegisterIndex(req.reg_idx_);
            }
            if (req.res_ == 0)
            {
                lru_fd_count_--;
            }
        }
    }
    return close_err;
}

KvError CloudStoreMgr::CloseFiles(std::span<LruFD::Ref> fds,
                                  std::vector<LruFD::Ref> *failed_fds)
{
    std::vector<LruFD::Ref> local_failed_fds;
    std::vector<LruFD::Ref> *failures =
        failed_fds == nullptr ? &local_failed_fds : failed_fds;
    KvError err = IouringMgr::CloseFiles(fds, failures);
    for (const LruFD::Ref &fd : fds)
    {
        LruFD *lru_fd = fd.Get();
        if (lru_fd == nullptr || lru_fd->file_id_ == LruFD::kDirectory)
        {
            continue;
        }
        bool failed = false;
        for (const LruFD::Ref &failed_fd : *failures)
        {
            if (failed_fd.Get() == lru_fd)
            {
                failed = true;
                break;
            }
        }
        if (failed)
        {
            continue;
        }
        RegisterClosedFileAndTryGc(BuildFileKey(*lru_fd));
    }
    return err;
}

int IouringMgr::Fdatasync(FdIdx fd)
{
    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    if (fd.second)
    {
        sqe->flags |= IOSQE_FIXED_FILE;
    }
    io_uring_prep_fsync(sqe, fd.first, IORING_FSYNC_DATASYNC);
    return ThdTask()->WaitIoResult();
}

int IouringMgr::Statx(FdIdx fd, const char *path, struct statx *result)
{
    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    CHECK(!fd.second) << "statx does not support fixed file";
    io_uring_prep_statx(
        sqe, fd.first, path, AT_EMPTY_PATH, STATX_BASIC_STATS, result);
    return ThdTask()->WaitIoResult();
}

int IouringMgr::StatxAt(FdIdx dir_fd, const char *path, struct statx *result)
{
    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    io_uring_prep_statx(sqe, dir_fd.first, path, 0, STATX_BASIC_STATS, result);
    return ThdTask()->WaitIoResult();
}

int IouringMgr::Rename(FdIdx dir_fd, const char *old_path, const char *new_path)
{
    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    io_uring_prep_renameat(
        sqe, dir_fd.first, old_path, dir_fd.first, new_path, 0);
    return ThdTask()->WaitIoResult();
}

int IouringMgr::Close(int fd)
{
    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    io_uring_prep_close(sqe, fd);
    int res = ThdTask()->WaitIoResult();
    if (res < 0)
    {
        LOG(ERROR) << "close file/directory " << fd
                   << " failed: " << strerror(-res);
    }
    else
    {
        lru_fd_count_--;
    }
    return res;
}

int IouringMgr::CloseDirect(int idx)
{
    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    io_uring_prep_close_direct(sqe, idx);
    int res = ThdTask()->WaitIoResult();
    if (res < 0)
    {
        LOG(ERROR) << "close direct file " << idx
                   << " failed: " << strerror(-res);
    }
    if (res == 0)
    {
        FreeRegisterIndex(idx);
        lru_fd_count_--;
    }
    return res;
}

KvError IouringMgr::CloseFile(LruFD::Ref fd_ref)
{
    LruFD *lru_fd = fd_ref.Get();
    const int fd_idx = lru_fd->reg_idx_;
    if (fd_idx < 0)
    {
        const int fd = lru_fd->fd_;
        if (fd < 0)
        {
            return KvError::NoError;
        }
        // Make sure no tasks can use this fd during closing.
        lru_fd->mu_.Lock();
        if (lru_fd->dirty_)
        {
            if (KvError err = SyncFile(fd_ref); err != KvError::NoError)
            {
                lru_fd->mu_.Unlock();
                return err;
            }
        }
        lru_fd->fd_ = LruFD::FdEmpty;
        int res = Close(fd);
        lru_fd->mu_.Unlock();
        return ToKvError(res);
    }

    // Make sure no tasks can use this fd during closing.
    lru_fd->mu_.Lock();

    if (lru_fd->dirty_)
    {
        if (KvError err = SyncFile(fd_ref); err != KvError::NoError)
        {
            lru_fd->mu_.Unlock();
            return err;
        }
    }

    lru_fd->reg_idx_ = -1;
    lru_fd->fd_ = LruFD::FdEmpty;
    int res = CloseDirect(fd_idx);
    lru_fd->mu_.Unlock();
    return ToKvError(res);
}

bool IouringMgr::EvictFD()
{
    while (lru_fd_count_ > fd_limit_ ||
           (free_reg_slots_.empty() && alloc_reg_slot_ >= fd_limit_))
    {
        LruFD *lru_fd = lru_fd_tail_.prev_;
        if (lru_fd == &lru_fd_head_)
        {
            return false;
        }
        assert(lru_fd->ref_count_ == 0);
        assert(lru_fd->reg_idx_ >= 0 || lru_fd->fd_ >= 0);
        // This LruFD will be removed by ~LruFD::Ref if succeed to close,
        // otherwise be enqueued back to LRU.
        CloseFile(LruFD::Ref(lru_fd, this));
    }
    return true;
}

uint32_t IouringMgr::AllocRegisterIndex()
{
    uint32_t idx = UINT32_MAX;
    if (free_reg_slots_.empty())
    {
        if (alloc_reg_slot_ < fd_limit_)
        {
            idx = alloc_reg_slot_++;
        }
    }
    else
    {
        idx = free_reg_slots_.back();
        free_reg_slots_.pop_back();
    }
    return idx;
}

void IouringMgr::FreeRegisterIndex(uint32_t idx)
{
    free_reg_slots_.push_back(idx);
}

bool IouringMgr::HasOtherFile(const TableIdent &tbl_id) const
{
    fs::path dir_path =
        tbl_id.StorePath(options_->store_path, options_->store_path_lut);
    std::error_code ec;
    if (!fs::exists(dir_path, ec) || !fs::is_directory(dir_path, ec))
    {
        return false;
    }

    fs::directory_iterator it(dir_path, ec);
    if (ec)
    {
        LOG(WARNING) << "Failed to iterate partition directory " << dir_path
                     << " for table " << tbl_id << ": " << ec.message();
        return false;
    }

    for (; it != fs::directory_iterator(); ++it)
    {
        const std::string name = it->path().filename().string();
        if (boost::algorithm::ends_with(name, TmpSuffix))
        {
            continue;
        }
        // Ignore current manifest files (manifest or manifest_<term>), but do
        // not ignore archive manifests (manifest_<term>_<tag>).
        auto [type, suffix] = ParseFileName(name);
        if (type == FileNameManifest)
        {
            std::string_view branch_name;
            uint64_t term = 0;
            std::optional<std::string> tag;
            if (ParseManifestFileSuffix(suffix, branch_name, term, tag) &&
                !tag.has_value())
            {
                continue;
            }
        }
        return true;
    }

    return false;
}

int IouringMgr::Fallocate(FdIdx fd, uint64_t size)
{
    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    if (fd.second)
    {
        sqe->flags |= IOSQE_FIXED_FILE;
    }
    io_uring_prep_fallocate(sqe, fd.first, 0, 0, size);
    int res = ThdTask()->WaitIoResult();
    if (res < 0)
    {
        LOG(ERROR) << "fallocate failed " << strerror(-res);
    }
    return res;
}

int IouringMgr::UnlinkAt(FdIdx dir_fd, const char *path, bool rmdir)
{
    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    if (dir_fd.second)
    {
        sqe->flags |= IOSQE_FIXED_FILE;
    }
    int flags = 0;
    if (rmdir)
    {
        flags = AT_REMOVEDIR;
    }
    io_uring_prep_unlinkat(sqe, dir_fd.first, path, flags);
    int res = ThdTask()->WaitIoResult();
    return res;
}

KvError IouringMgr::AppendManifest(const TableIdent &tbl_id,
                                   std::string_view log,
                                   uint64_t offset)
{
    if (log.empty())
    {
        return KvError::NoError;
    }

    uint64_t manifest_term;
    std::string_view manifest_br;
    manifest_br = GetActiveBranch();
    manifest_term = ProcessTerm();
    std::string_view active_br = manifest_br;
#ifndef NDEBUG
    const PageId root =
        DecodeFixed32(log.data() + ManifestBuilder::offset_root);
    const PageId ttl_root =
        DecodeFixed32(log.data() + ManifestBuilder::offset_ttl_root);
    const uint32_t payload_len =
        DecodeFixed32(log.data() + ManifestBuilder::offset_len);
    const std::string_view record_view{
        log.data(), ManifestBuilder::header_bytes + payload_len};
    const uint64_t checksum = DecodeFixed64(log.data());
    VLOG(1) << "AppendManifest tbl=" << tbl_id << " manifest="
            << BranchManifestFileName(manifest_br, manifest_term)
            << " offset=" << offset << " bytes=" << log.size()
            << " payload=" << payload_len << " root=" << root
            << " ttl_root=" << ttl_root << " checksum=" << checksum
            << " record size=" << ManifestBuilder::header_bytes + payload_len;
    const bool checksum_ok = ManifestBuilder::ValidateChecksum(record_view);
    assert(checksum_ok);
#endif
    // Record manifest write payload for cloud upload before submit
    // (manifest segments are tracked too).
    OnFileRangeWritePrepared(
        tbl_id, LruFD::kManifest, active_br, manifest_term, offset, log);
    auto [fd_ref, err] =
        OpenFD(tbl_id, LruFD::kManifest, true, active_br, manifest_term);
    CHECK_KV_ERR(err);
    fd_ref.Get()->dirty_ = true;

    TEST_KILL_POINT_WEIGHT("AppendManifest:Write", 10)

    [[maybe_unused]] const size_t alignment = page_align;
    assert((offset & (alignment - 1)) == 0);
    assert((log.size() & (alignment - 1)) == 0);

    const size_t write_batch_size = page_align;
    size_t remaining = log.size();
    size_t written = 0;
    FdIdx fd_idx = fd_ref.FdPair();
    while (remaining > 0)
    {
        size_t batch = std::min(write_batch_size, remaining);
        int wres = Write(fd_idx, log.data() + written, batch, offset + written);
        if (wres < 0)
        {
            LOG(ERROR) << "append manifest failed " << tbl_id;
            return ToKvError(wres);
        }
        if (wres == 0)
        {
            LOG(ERROR) << "append manifest wrote zero bytes " << tbl_id;
            return KvError::TryAgain;
        }
        written += static_cast<size_t>(wres);
        if (remaining >= static_cast<size_t>(wres))
        {
            remaining -= static_cast<size_t>(wres);
        }
        else
        {
            remaining = 0;
        }
    }

    TEST_KILL_POINT_WEIGHT("AppendManifest:Sync", 10)
    return SyncFile(std::move(fd_ref));
}

KvError CloudStoreMgr::AppendManifest(const TableIdent &tbl_id,
                                      std::string_view log,
                                      uint64_t offset)
{
    auto [dir_fd, dir_err] =
        OpenOrCreateFD(tbl_id, LruFD::kDirectory, false, true, "", 0);
    if (dir_err != KvError::NoError)
    {
        LOG(ERROR) << "Cloud AppendManifest ensure dir failed for " << tbl_id
                   << ": " << ErrorString(dir_err);
        return dir_err;
    }
    return IouringMgr::AppendManifest(tbl_id, log, offset);
}

int IouringMgr::WriteWholeFile(FdIdx dir_fd,
                               const std::string &name,
                               std::string_view content)
{
    assert(!content.empty());
    uint64_t oflags = O_CREAT | O_TRUNC | O_RDWR | O_DIRECT;
    int fd = OpenAt(dir_fd, name.c_str(), oflags, 0644);
    if (fd < 0)
    {
        LOG(ERROR) << "create file " << name << " failed " << strerror(-fd);
        return fd;
    }

    const char *write_ptr = content.data();
    size_t io_size = content.size();
    [[maybe_unused]] const size_t alignment = page_align;
    assert((io_size & (alignment - 1)) == 0);
    assert((reinterpret_cast<uintptr_t>(write_ptr) & (alignment - 1)) == 0);
    FdIdx fd_idx{fd, true};
    size_t write_batch_size = Options()->non_page_io_batch_size;
    size_t remaining = io_size;
    size_t written = 0;
    while (remaining > 0)
    {
        size_t batch = std::min(write_batch_size, remaining);
        int res = Write(fd_idx, write_ptr + written, batch, written);
        if (res < 0)
        {
            CloseDirect(fd);
            LOG(ERROR) << "write file " << name
                       << " failed: " << strerror(-res);
            return res;
        }
        if (res == 0)
        {
            CloseDirect(fd);
            LOG(ERROR) << "write file " << name << " wrote zero bytes.";
            return -EIO;
        }
        written += static_cast<size_t>(res);
        if (remaining >= static_cast<size_t>(res))
        {
            remaining -= static_cast<size_t>(res);
        }
        else
        {
            remaining = 0;
        }
    }

    TEST_KILL_POINT("AtomicWriteFile:Sync")
    int res = Fdatasync(fd_idx);
    if (res < 0)
    {
        CloseDirect(fd);
        LOG(ERROR) << "fsync file " << name << " failed " << strerror(-res);
        return res;
    }
    return fd;
}

KvError IouringMgr::WriteKeyLogPart(const TableIdent &tbl_id,
                                    uint64_t number,
                                    std::string_view content)
{
    auto [dir_fd, err] = OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
    CHECK_KV_ERR(err);
    const std::string name =
        KeyLogFileName(number, GetActiveBranch(), ProcessTerm());
    // Nothing refers to the file before the manifest does, so it can be
    // written under its own name.
    int fd = WriteWholeFile(dir_fd.FdPair(), name, content);
    if (fd < 0)
    {
        return ToKvError(fd);
    }
    CloseDirect(fd);
    int res = Fdatasync(dir_fd.FdPair());
    if (res < 0)
    {
        LOG(ERROR) << "fsync directory of " << tbl_id << " failed "
                   << strerror(-res);
        return ToKvError(res);
    }
    return KvError::NoError;
}

/**
 * @brief Check what reading a part of a key log gave.
 * @param tbl_id The partition.
 * @param part The part, as the manifest lists it.
 * @param err Result of the read.
 * @param content The bytes read.
 * @return ResourceMissing if the part does not exist, Corrupted if its size is
 * wrong, otherwise @p err.
 */
static KvError CheckKeyLogPart(const TableIdent &tbl_id,
                               const KeyLogPart &part,
                               KvError err,
                               const DirectIoBuffer &content)
{
    if (err == KvError::NotFound)
    {
        err = KvError::ResourceMissing;
    }
    else if (err == KvError::NoError && content.size() != part.bytes_)
    {
        err = KvError::Corrupted;
    }
    LOG_IF(ERROR, err != KvError::NoError)
        << "cannot read part " << part.number_ << " of term " << part.term_
        << " of the key log of " << tbl_id << " (" << content.size() << " of "
        << part.bytes_ << " bytes): " << ErrorString(err);
    return err;
}

KvError IouringMgr::ReadKeyLogParts(const TableIdent &tbl_id,
                                    const std::vector<KeyLogPart> &parts,
                                    std::vector<DirectIoBuffer> &contents)
{
    contents.clear();
    contents.reserve(parts.size());
    for (const KeyLogPart &part : parts)
    {
        DirectIoBuffer &content = contents.emplace_back();
        KvError err = ReadFile(
            tbl_id,
            KeyLogFileName(part.number_, GetActiveBranch(), part.term_),
            content);
        err = CheckKeyLogPart(tbl_id, part, err, content);
        CHECK_KV_ERR(err);
    }
    return KvError::NoError;
}

KvError CloudStoreMgr::WriteKeyLogPart(const TableIdent &tbl_id,
                                       uint64_t number,
                                       std::string_view content)
{
    return UploadFile(tbl_id,
                      KeyLogFileName(number, GetActiveBranch(), ProcessTerm()),
                      nullptr,
                      content);
}

KvError CloudStoreMgr::ReadKeyLogParts(const TableIdent &tbl_id,
                                       const std::vector<KeyLogPart> &parts,
                                       std::vector<DirectIoBuffer> &contents)
{
    KvTask *current_task = ThdTask();
    // The object store keeps pointers to the tasks: they must not move. The
    // parts are small and all kept until the log is applied, so they get
    // memory of their own instead of buffers of the pool.
    std::vector<ObjectStore::DownloadTask> tasks;
    tasks.reserve(parts.size());
    KvError result = KvError::NoError;
    for (const KeyLogPart &part : parts)
    {
        result = AcquireLoadSlot(current_task);
        if (result != KvError::NoError)
        {
            break;
        }
        ObjectStore::DownloadTask &task = tasks.emplace_back(
            &tbl_id,
            KeyLogFileName(part.number_, GetActiveBranch(), part.term_));
        task.SetKvTask(current_task);
        obj_store_.SubmitTask(&task, shard);
    }
    current_task->WaitIo();
    contents.clear();
    contents.reserve(tasks.size());
    for (size_t i = 0; i < tasks.size(); ++i)
    {
        const DirectIoBuffer &content =
            contents.emplace_back(std::move(tasks[i].response_data_));
        const KvError err =
            CheckKeyLogPart(tbl_id, parts[i], tasks[i].error_, content);
        if (result == KvError::NoError)
        {
            result = err;
        }
    }
    return result;
}

int IouringMgr::WriteSnapshot(LruFD::Ref dir_fd,
                              std::string_view name,
                              std::string_view content)
{
    std::string tmpfile = std::string(name) + TmpSuffix;
    int tmp_fd = WriteWholeFile(dir_fd.FdPair(), tmpfile, content);
    if (tmp_fd < 0)
    {
        return tmp_fd;
    }

    // Switch file on disk.
    TEST_KILL_POINT("AtomicWriteFile:Rename")
    int res = Rename(dir_fd.FdPair(), tmpfile.c_str(), name.data());
    if (res < 0)
    {
        CloseDirect(tmp_fd);
        LOG(ERROR) << "rename temporary file failed " << strerror(-res);
        return res;
    }
    TEST_KILL_POINT("AtomicWriteFile:SyncDir")
    res = Fdatasync(dir_fd.FdPair());
    if (res < 0)
    {
        CloseDirect(tmp_fd);
        LOG(ERROR) << "fsync directory failed " << strerror(-res);
        return res;
    }

    return tmp_fd;
}

KvError IouringMgr::SwitchManifest(const TableIdent &tbl_id,
                                   std::string_view snapshot)
{
    LruFD::Ref fd_ref = GetOpenedFD(tbl_id, LruFD::kManifest);
    if (fd_ref != nullptr)
    {
        // Close the old manifest firstly.
        KvError err = CloseFile(std::move(fd_ref));
        CHECK_KV_ERR(err);
    }

    uint64_t manifest_term = ProcessTerm();
    auto [dir_fd, err] = OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
    CHECK_KV_ERR(err);
    std::string_view active_br = GetActiveBranch();
    const std::string manifest_name =
        BranchManifestFileName(active_br, manifest_term);
    int res = WriteSnapshot(std::move(dir_fd), manifest_name, snapshot);
    if (res < 0)
    {
        LOG(ERROR) << "SwitchManifest WriteSnapshot failed for " << tbl_id
                   << " manifest=" << manifest_name << " : " << strerror(-res);
        return ToKvError(res);
    }
    CloseDirect(res);
    return KvError::NoError;
}

KvError IouringMgr::CreateArchive(const TableIdent &tbl_id,
                                  std::string_view branch_name,
                                  uint64_t term,
                                  std::string_view snapshot,
                                  std::string_view tag)
{
    auto [dir_fd, err] = OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
    CHECK_KV_ERR(err);
    const std::string name = BranchArchiveName(branch_name, term, tag);
    int res = WriteSnapshot(std::move(dir_fd), name, snapshot);
    if (res < 0)
    {
        return ToKvError(res);
    }
    CloseDirect(res);
    return KvError::NoError;
}

KvError IouringMgr::DeleteArchive(const TableIdent &tbl_id,
                                  std::string_view branch_name,
                                  uint64_t term,
                                  std::string_view tag)
{
    auto [dir_fd, err] = OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
    CHECK_KV_ERR(err);
    if (term == std::numeric_limits<uint64_t>::max())
    {
        term = ProcessTerm();
    }
    const std::string name = BranchArchiveName(branch_name, term, tag);
    const int res = UnlinkAt(dir_fd.FdPair(), name.c_str(), false);
    if (res < 0 && res != -ENOENT)
    {
        return ToKvError(res);
    }
    return KvError::NoError;
}

KvError IouringMgr::WriteBranchManifest(const TableIdent &tbl_id,
                                        std::string_view branch_name,
                                        uint64_t term,
                                        std::string_view snapshot)
{
    auto [dir_fd, err] = OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
    CHECK_KV_ERR(err);

    // Generate branch manifest filename: manifest_<branch_name>_<term>
    const std::string name = BranchManifestFileName(branch_name, term);

    int res = WriteSnapshot(std::move(dir_fd), name, snapshot);
    if (res < 0)
    {
        return ToKvError(res);
    }
    CloseDirect(res);
    return KvError::NoError;
}

KvError IouringMgr::DeleteBranchFiles(
    const TableIdent &tbl_id,
    std::string_view branch_name,
    uint64_t /* term (unused: we read from CURRENT_TERM) */)
{
    auto [dir_fd, err] = OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
    CHECK_KV_ERR(err);

    // Store root fd for reading/deleting CURRENT_TERM_<branch>_<pg_id>
    assert(!eloq_store->root_fds_.empty());
    int root_fd = eloq_store->root_fds_[0];
    FdIdx root_fd_idx{root_fd, false};

    std::string current_term_filename =
        CurrentTermFileNameForBranchAndPartitionGroup(branch_name,
                                                      ThdDsShard());

    // Read CURRENT_TERM_<branch>_<pg_id> from store root to find the highest
    // term written for this branch. If the file is missing, fall back to term
    // 0 so we still delete manifest_<branch>_0.
    uint64_t max_term = 0;
    {
        int ct_fd =
            OpenAt(root_fd_idx, current_term_filename.c_str(), O_RDONLY, 0);
        if (ct_fd >= 0)
        {
            char buf[32] = {};
            // OpenAt defaults to fixed_target=true; ct_fd is a registered
            // index.
            int n = Read(FdIdx{ct_fd, true}, buf, sizeof(buf) - 1, 0);
            if (n > 0 && !ParseBranchTerm(std::string_view(buf, n), max_term))
            {
                CloseDirect(ct_fd);
                return KvError::IoFail;
            }
            CloseDirect(ct_fd);
        }
    }

    // Build the delete list for manifests (in table directory).
    // ENOENT is ignored per file so gaps are safe.
    std::vector<std::string> table_files_to_delete;
    table_files_to_delete.reserve(max_term + 1);
    for (uint64_t t = 0; t <= max_term; ++t)
    {
        table_files_to_delete.push_back(BranchManifestFileName(branch_name, t));
    }

    // Use the directory fd for unlink operations on table files
    KvTask *current_task = ThdTask();
    struct UnlinkReq : BaseReq
    {
        std::string path;
    };
    std::vector<UnlinkReq> reqs;
    reqs.reserve(table_files_to_delete.size() + 1);  // +1 for term file

    auto dir_fd_pair = dir_fd.FdPair();
    for (const std::string &file_path : table_files_to_delete)
    {
        reqs.emplace_back();
        reqs.back().task_ = current_task;
        reqs.back().path = file_path;
        io_uring_sqe *unlink_sqe = GetSQE(UserDataType::BaseReq, &reqs.back());
        if (dir_fd_pair.second)
        {
            unlink_sqe->flags |= IOSQE_FIXED_FILE;
        }
        io_uring_prep_unlinkat(
            unlink_sqe, dir_fd_pair.first, file_path.c_str(), 0);
    }

    // Also unlink the CURRENT_TERM file from store root
    {
        reqs.emplace_back();
        reqs.back().task_ = current_task;
        reqs.back().path = current_term_filename;
        io_uring_sqe *unlink_sqe = GetSQE(UserDataType::BaseReq, &reqs.back());
        // root_fd is not a registered fd, so don't set IOSQE_FIXED_FILE
        io_uring_prep_unlinkat(
            unlink_sqe, root_fd, current_term_filename.c_str(), 0);
    }

    current_task->WaitIo();

    KvError first_error = KvError::NoError;
    for (const auto &req : reqs)
    {
        // Ignore ENOENT: not every term slot is guaranteed to have a manifest.
        if (req.res_ < 0 && req.res_ != -ENOENT &&
            first_error == KvError::NoError)
        {
            LOG(ERROR) << "Failed to unlink file: " << req.path
                       << ", error: " << req.res_;
            first_error = ToKvError(req.res_);
        }
    }

    return first_error;
}

io_uring_sqe *IouringMgr::GetSQE(UserDataType type, const void *user_ptr)
{
    io_uring_sqe *sqe;
    while ((sqe = io_uring_get_sqe(&ring_)) == NULL)
    {
        waiting_sqe_.Wait(ThdTask());
    }

    if (user_ptr != nullptr)
    {
        EncodeUserData(sqe, user_ptr, type);
    }
    // SQE objects are reused by io_uring. Clear per-request flags so fixed-fd
    // state does not leak to non-fixed operations.
    sqe->flags = 0;
    ThdTask()->inflight_io_++;
    ++inflight_ios_;
    prepared_sqe_++;
    return sqe;
}

IouringMgr::WriteReqPool::WriteReqPool(uint32_t pool_size)
{
    assert(pool_size > 0);
    pool_ = std::make_unique<WriteReq[]>(pool_size);
    free_list_ = nullptr;
    for (size_t i = 0; i < pool_size; i++)
    {
        Free(&pool_[i]);
    }
}

IouringMgr::WriteReq *IouringMgr::WriteReqPool::Alloc(LruFD::Ref fd,
                                                      VarPage page)
{
    while (free_list_ == nullptr)
    {
        waiting_.Wait(ThdTask());
    }
    WriteReq *req = free_list_;
    free_list_ = req->next_;

    req->next_ = nullptr;
    req->fd_ref_ = std::move(fd);
    req->SetPage(std::move(page));
    req->task_ = static_cast<WriteTask *>(ThdTask());
    return req;
}

void IouringMgr::WriteReqPool::Free(WriteReq *req)
{
    req->fd_ref_ = nullptr;

    req->next_ = free_list_;
    free_list_ = req;
    waiting_.WakeOne();
}

IouringMgr::MergedWriteReqPool::MergedWriteReqPool(uint32_t pool_size)
{
    assert(pool_size > 0);
    pool_ = std::make_unique<MergedWriteReq[]>(pool_size);
    free_list_ = nullptr;
    for (size_t i = 0; i < pool_size; i++)
    {
        pool_[i].pages_.clear();
        pool_[i].task_ = nullptr;
        pool_[i].next_ = free_list_;
        free_list_ = &pool_[i];
    }
}

IouringMgr::MergedWriteReq *IouringMgr::MergedWriteReqPool::Alloc(
    WriteTask *task,
    LruFD::Ref fd,
    char *buf_ptr,
    uint16_t buf_index,
    size_t bytes,
    uint64_t offset,
    std::vector<VarPage> pages)
{
    while (free_list_ == nullptr)
    {
        waiting_.Wait(ThdTask());
    }
    MergedWriteReq *req = free_list_;
    free_list_ = req->next_;

    req->task_ = task;
    req->fd_ref_ = std::move(fd);
    req->buf_ptr_ = buf_ptr;
    req->buf_index_ = buf_index;
    req->bytes_ = bytes;
    req->offset_ = offset;
    req->pages_ = std::move(pages);
    req->next_ = nullptr;
    return req;
}

void IouringMgr::MergedWriteReqPool::Free(MergedWriteReq *req)
{
    req->pages_.clear();
    req->release_ptrs_.clear();
    req->release_indices_.clear();
    req->fd_ref_ = nullptr;
    req->task_ = nullptr;
    req->buf_ptr_ = nullptr;
    req->buf_index_ = 0;
    req->use_fixed_ = true;
    req->bytes_ = 0;
    req->offset_ = 0;
    req->next_ = free_list_;
    free_list_ = req;
    waiting_.WakeOne();
}

IouringMgr::Manifest::Manifest(IouringMgr *io_mgr, LruFD::Ref fd, uint64_t size)
    : io_mgr_(io_mgr), fd_(std::move(fd)), file_size_(size)
{
    char *p = (char *) std::aligned_alloc(page_align, buf_size);
    assert(p);
#ifndef NDEBUG
    // Fill with junk data for debugging purposes.
    std::memset(p, 123, buf_size);
#endif
    buf_ = {p, std::free};
};

IouringMgr::Manifest::~Manifest()
{
    KvError err = io_mgr_->CloseFile(std::move(fd_));
    if (err != KvError::NoError)
    {
        LOG(ERROR) << "close direct manifest file failed: " << ErrorString(err);
    }
}

KvError IouringMgr::Manifest::EnsureBuffered()
{
    while (buf_offset_ >= buf_end_)
    {
        if (file_offset_ >= file_size_)
        {
            return KvError::EndOfFile;
        }
        size_t expected = std::min(file_size_ - file_offset_, size_t(buf_size));
        int res =
            io_mgr_->Read(fd_.FdPair(), buf_.get(), buf_size, file_offset_);
        if (res < 0)
        {
            KvError err = ToKvError(res);
            if (err == KvError::TryAgain)
            {
                continue;
            }
            return err;
        }
        else if (res == 0)
        {
            return KvError::EndOfFile;
        }
        else if (static_cast<size_t>(res) < expected)
        {
            // Read less than expected, ensure next read starts from alignment.
            res &= ~(page_align - 1);
        }

        file_offset_ += res;
        buf_end_ = res;
        buf_offset_ = 0;
    }
    return KvError::NoError;
}

KvError IouringMgr::Manifest::Read(char *dst, size_t n)
{
    while (n > 0)
    {
        KvError err = EnsureBuffered();
        if (err != KvError::NoError)
        {
            return err;
        }

        size_t bytes = std::min(size_t(buf_end_ - buf_offset_), n);
        memcpy(dst, buf_.get() + buf_offset_, bytes);
        buf_offset_ += bytes;
        dst += bytes;
        n -= bytes;
    }
    return KvError::NoError;
}

KvError IouringMgr::Manifest::SkipPadding(size_t n)
{
    while (n > 0)
    {
        KvError err = EnsureBuffered();
        if (err != KvError::NoError)
        {
            return err;
        }
        size_t bytes = std::min(size_t(buf_end_ - buf_offset_), n);
        buf_offset_ += bytes;
        n -= bytes;
    }
    return KvError::NoError;
}

IouringMgr::LruFD::LruFD(PartitionFiles *tbl,
                         TypedFileId file_id,
                         uint64_t term)
    : tbl_(tbl), file_id_(file_id), term_(term)
{
}

std::pair<int, bool> IouringMgr::LruFD::FdPair() const
{
    bool registered = reg_idx_ >= 0;
    return {registered ? reg_idx_ : fd_, registered};
}

void IouringMgr::LruFD::Deque()
{
    LruFD *prev = prev_;
    LruFD *next = next_;

    if (prev != nullptr)
    {
        prev->next_ = next;
    }
    if (next != nullptr)
    {
        next->prev_ = prev;
    }
    prev_ = nullptr;
    next_ = nullptr;
}

void IouringMgr::LruFD::EnqueNext(LruFD *new_fd)
{
    LruFD *old_next = next_;
    next_ = new_fd;
    new_fd->prev_ = this;

    new_fd->next_ = old_next;
    if (old_next != nullptr)
    {
        old_next->prev_ = new_fd;
    }
}

IouringMgr::LruFD::Ref::Ref(LruFD *fd_ptr, IouringMgr *io_mgr)
    : fd_(fd_ptr), io_mgr_(io_mgr)
{
    if (fd_)
    {
        assert(io_mgr_);
        if (fd_->ref_count_++ == 0)
        {
            fd_->Deque();
        }
    }
}

IouringMgr::LruFD::Ref::Ref(Ref &&other) noexcept
    : fd_(other.fd_), io_mgr_(other.io_mgr_)
{
    other.fd_ = nullptr;
    other.io_mgr_ = nullptr;
}

IouringMgr::LruFD::Ref::Ref(const Ref &other)
    : fd_(other.fd_), io_mgr_(other.io_mgr_)
{
    if (fd_)
    {
        assert(io_mgr_);
        assert(fd_->ref_count_ > 0);
        fd_->ref_count_++;
    }
}

IouringMgr::LruFD::Ref &IouringMgr::LruFD::Ref::operator=(Ref &&other) noexcept
{
    if (this != &other)
    {
        if (fd_)
        {
            Clear();
        }
        fd_ = other.fd_;
        io_mgr_ = other.io_mgr_;
        other.fd_ = nullptr;
        other.io_mgr_ = nullptr;
    }
    return *this;
}

IouringMgr::LruFD::Ref::~Ref()
{
    if (fd_)
    {
        Clear();
    }
}

bool IouringMgr::LruFD::Ref::operator==(const Ref &other) const
{
    return fd_ == other.fd_;
}

std::pair<int, bool> IouringMgr::LruFD::Ref::FdPair() const
{
    return fd_->FdPair();
}

IouringMgr::LruFD *IouringMgr::LruFD::Ref::Get() const
{
    return fd_;
}

void IouringMgr::LruFD::Ref::Clear()
{
    if (--fd_->ref_count_ == 0)
    {
        PartitionFiles *partition_files = fd_->tbl_;
        if (fd_->reg_idx_ >= 0 || fd_->fd_ >= 0)
        {
            io_mgr_->lru_fd_head_.EnqueNext(fd_);
        }
        else
        {
            partition_files->fds_.erase(fd_->file_id_);
            if (partition_files->fds_.empty())
            {
                io_mgr_->tables_.erase(*partition_files->tbl_id_);
            }
        }
    }
    fd_ = nullptr;
    io_mgr_ = nullptr;
}

char *IouringMgr::WriteReq::PagePtr() const
{
    return VarPagePtr(page_);
}

void IouringMgr::WriteReq::SetPage(VarPage page)
{
    switch (VarPageType(page.index()))
    {
    case VarPageType::MemCachedPage:
        page_.emplace<MemCachedPage::Handle>(
            std::move(std::get<MemCachedPage::Handle>(page)));
        break;
    case VarPageType::DataPage:
        page_.emplace<DataPage>(std::move(std::get<DataPage>(page)));
        break;
    case VarPageType::OverflowPage:
        page_.emplace<OverflowPage>(std::move(std::get<OverflowPage>(page)));
        break;
    case VarPageType::Page:
        page_.emplace<Page>(std::move(std::get<Page>(page)));
        break;
    }
}
KvError IouringMgr::DeleteFiles(const std::vector<std::string> &file_paths)
{
    if (file_paths.empty())
    {
        return KvError::NoError;
    }

    KvTask *current_task = ThdTask();
    struct UnlinkReq : BaseReq
    {
        std::string path;
    };

    KvError first_error = KvError::NoError;
    // Chunk submission. GC of a partition that accumulated many dead files
    // used to build one unlink SQE per file in a single uninterrupted loop
    // before a single WaitIo -- with thousands of files that loop held the
    // shard worker thread for tens of ms (observed ~27ms in GC:DeleteSegment),
    // stalling Redis serving on the same core. WaitIo() between chunks yields
    // the worker so foreground requests are served between batches; the
    // bounded per-chunk build keeps any single resume short.
    constexpr size_t kUnlinkChunk = 128;
    // Reused across chunks: allocated once, cleared at the top of each chunk
    // (after the previous chunk's WaitIo drained its SQEs), so a GC pass over
    // many files does not malloc/free the buffer per chunk.
    std::vector<UnlinkReq> reqs;
    reqs.reserve(std::min(kUnlinkChunk, file_paths.size()));
    for (size_t base = 0; base < file_paths.size(); base += kUnlinkChunk)
    {
        const size_t end = std::min(base + kUnlinkChunk, file_paths.size());
        reqs.clear();
        for (size_t i = base; i < end; ++i)
        {
            UnlinkReq &req = reqs.emplace_back();
            req.task_ = current_task;
            req.path = file_paths[i];
            io_uring_sqe *unlink_sqe = GetSQE(UserDataType::BaseReq, &req);
            io_uring_prep_unlinkat(unlink_sqe, AT_FDCWD, req.path.c_str(), 0);
        }

        current_task->WaitIo();

        for (const auto &req : reqs)
        {
            if (req.res_ < 0)
            {
                LOG(ERROR) << "Failed to unlink file: " << req.path
                           << ", error: " << req.res_;
                if (first_error == KvError::NoError)
                {
                    first_error = ToKvError(req.res_);
                }
            }
        }
    }

    return first_error;
}

CloudStoreMgr::CloudStoreMgr(const KvOptions *opts,
                             uint32_t fd_limit,
                             CloudStorageService *service)
    : IouringMgr(opts, fd_limit),
      file_cleaner_(this),
      direct_io_buffer_pool_(opts->direct_io_buffer_pool_size, true),
      obj_store_(opts, service),
      cloud_service_(service)
{
    lru_file_head_.next_ = &lru_file_tail_;
    lru_file_tail_.prev_ = &lru_file_head_;
    shard_local_space_limit_ = opts->local_space_limit / opts->num_threads;
    prewarmers_.reserve(opts->prewarm_task_count);
    for (uint16_t i = 0; i < opts->prewarm_task_count; ++i)
    {
        prewarmers_.emplace_back(std::make_unique<Prewarmer>(this));
    }
    // A cloud buffer holds one whole file of either append stream.
    size_t buffer_size =
        std::max(options_->DataFileSize(), static_cast<size_t>(8 * MB));
    if (options_->kv_separation)
    {
        buffer_size = std::max(buffer_size, options_->ValueFileSize());
    }
    DirectIoBuffer::UpdateDefaultReserve(buffer_size);
}

CloudStoreMgr::~CloudStoreMgr()
{
    if (cloud_service_)
    {
        cloud_service_->UnregisterObjectStore(shard_id_);
    }
}

KvError CloudStoreMgr::Init(Shard *shard)
{
    shard_id_ = shard->shard_id_;  // Store for NotifyWorker calls
    KvError err = IouringMgr::Init(shard);
    CHECK_KV_ERR(err);

    if (cloud_service_)
    {
        cloud_service_->RegisterObjectStore(&obj_store_, shard_id_);
    }

    if (shard_id_ == 0)
    {
        err = obj_store_.EnsureBucketExists();
        CHECK_KV_ERR(err);
    }
    return KvError::NoError;
}

KvError CloudStoreMgr::RestoreStartupState()
{
    if (!options_->allow_reuse_local_caches)
    {
        return KvError::NoError;
    }
    return RestoreLocalCacheState();
}

void CloudStoreMgr::OnFileRangeWritePrepared(const TableIdent &tbl_id,
                                             TypedFileId file_id,
                                             std::string_view branch_name,
                                             uint64_t term,
                                             uint64_t offset,
                                             std::string_view data)
{
    if (data.empty())
    {
        return;
    }
    auto *owner = CurrentWriteTask();
    if (owner == nullptr)
    {
        return;
    }

    std::string filename;
    if (file_id == LruFD::kManifest)
    {
        filename = BranchManifestFileName(branch_name, term);
    }
    else
    {
        filename = TypedFileName(file_id, branch_name, term);
    }
    // One state per append stream: a separated partition's task writes its
    // data file and its value file in turns.
    const bool value_stream = file_id.IsValueFile();
    WriteTask::UploadState &state = owner->MutableUploadState(value_stream);
    if (state.invalid)
    {
        LOG(ERROR) << "WriteTask upload state already invalid, table=" << tbl_id
                   << " filename=" << state.filename << " offset=" << offset
                   << " bytes=" << data.size();
        return;
    }

    if (state.initialized)
    {
        if (state.filename != filename)
        {
            state.invalid = true;
            LOG(ERROR) << "WriteTask upload state switched file before upload, "
                       << "table=" << tbl_id << " previous=" << state.filename
                       << " current=" << filename;
            return;
        }
        if (offset != state.end_offset)
        {
            state.invalid = true;
            LOG(ERROR) << "WriteTask upload buffer must append continuously, "
                       << "table=" << tbl_id << " filename=" << filename
                       << " expected_offset=" << state.end_offset
                       << " actual_offset=" << offset;
            return;
        }
    }
    else
    {
        state.filename = filename;
        state.start_offset = offset;
        state.end_offset = offset;
        state.initialized = true;
    }

    const uint64_t bytes = data.size();
    if (offset > std::numeric_limits<uint64_t>::max() - bytes)
    {
        state.invalid = true;
        LOG(ERROR) << "WriteTask upload state offset overflow, table=" << tbl_id
                   << " filename=" << filename << " offset=" << offset
                   << " bytes=" << bytes;
        return;
    }
    uint64_t new_end = offset + bytes;
    if (new_end > std::numeric_limits<size_t>::max())
    {
        state.invalid = true;
        LOG(ERROR) << "WriteTask upload state size overflow, table=" << tbl_id
                   << " filename=" << filename << " end_offset=" << new_end;
        return;
    }
    owner->EnsureUploadStateBuffer(value_stream);
    state.buffer.resize(static_cast<size_t>(new_end));
    std::memcpy(state.buffer.data() + static_cast<size_t>(offset),
                data.data(),
                data.size());
    state.end_offset = new_end;
}

KvError CloudStoreMgr::OnDataFileSealed(const TableIdent &tbl_id,
                                        TypedFileId file_id)
{
    LruFD::Ref fd_ref = GetOpenedFD(tbl_id, file_id);
    WriteTask *owner = CurrentWriteTask();
    const uint64_t term = ProcessTerm();
    const std::string_view branch = GetActiveBranch();
    const std::string filename = TypedFileName(file_id, branch, term);
    KvError err = UploadFile(
        tbl_id, filename, owner, {}, owner == nullptr, fd_ref.FdPair());
    if (err != KvError::NoError)
    {
        return err;
    }
    if (fd_ref != nullptr)
    {
        // This sealed file already has an upload in flight and should not be
        // re-uploaded again during the final SyncData() pass.
        fd_ref.Get()->dirty_ = false;
    }
    return KvError::NoError;
}

KvError CloudStoreMgr::ReadFilePrefix(const TableIdent &tbl_id,
                                      std::string_view filename,
                                      size_t prefix_len,
                                      DirectIoBuffer &buffer,
                                      size_t dst_offset)
{
    if (prefix_len == 0)
    {
        return KvError::NoError;
    }
    if (dst_offset > buffer.size() || prefix_len > buffer.size() - dst_offset)
    {
        LOG(ERROR) << "Invalid prefix destination range, table=" << tbl_id
                   << " filename=" << filename << " prefix_len=" << prefix_len
                   << " dst_offset=" << dst_offset
                   << " buffer_size=" << buffer.size();
        return KvError::InvalidArgs;
    }

    // Construct absolute path to file
    fs::path abs_path =
        tbl_id.StorePath(options_->store_path, options_->store_path_lut);
    abs_path /= filename;

    // Open file for reading using io_uring
    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    open_how how = {.flags = O_RDONLY | O_NOATIME, .mode = 0, .resolve = 0};
    io_uring_prep_openat2(sqe, AT_FDCWD, abs_path.c_str(), &how);
    int fd = ThdTask()->WaitIoResult();
    if (fd < 0)
    {
        LOG(ERROR) << "Failed to open file prefix for upload, table=" << tbl_id
                   << " filename=" << filename << " error=" << strerror(-fd);
        return ToKvError(fd);
    }

    // Read prefix_len bytes from file start in larger batches to reduce
    // per-IO overhead on shard threads.
    const size_t read_batch_size = options_->non_page_io_batch_size;

    FdIdx fd_idx{fd, false};
    KvError status = KvError::NoError;
    size_t remaining = prefix_len;
    size_t read_offset = 0;
    while (remaining > 0)
    {
        size_t batch = std::min(read_batch_size, remaining);
        int read_res = Read(fd_idx,
                            buffer.data() + dst_offset + read_offset,
                            batch,
                            read_offset);
        if (read_res < 0)
        {
            status = ToKvError(read_res);
            LOG(ERROR) << "Failed to read file prefix for upload, table="
                       << tbl_id << " filename=" << filename
                       << " offset=" << read_offset
                       << " error=" << strerror(-read_res);
            break;
        }
        if (read_res == 0)
        {
            // Unexpected EOF: file is shorter than expected
            status = KvError::EndOfFile;
            LOG(ERROR) << "Unexpected EOF while reading file prefix, table="
                       << tbl_id << " filename=" << filename
                       << " offset=" << read_offset
                       << " expected=" << prefix_len;
            break;
        }

        read_offset += static_cast<size_t>(read_res);
        remaining -= static_cast<size_t>(read_res);
    }

    // Close file descriptor
    sqe = GetSQE(UserDataType::KvTask, ThdTask());
    io_uring_prep_close(sqe, fd);
    int close_res = ThdTask()->WaitIoResult();
    if (close_res < 0)
    {
        LOG(ERROR) << "Failed to close prefix-read file, table=" << tbl_id
                   << " filename=" << filename
                   << " error=" << strerror(-close_res);
        // Don't override read error with close error
        if (status == KvError::NoError)
        {
            status = ToKvError(close_res);
        }
    }
    CHECK_KV_ERR(status);
    return KvError::NoError;
}

KvError CloudStoreMgr::ReadFilePrefix(const TableIdent &tbl_id,
                                      std::string_view filename,
                                      size_t prefix_len,
                                      DirectIoBuffer &buffer,
                                      size_t dst_offset,
                                      FdIdx cached_fd)
{
    if (prefix_len == 0)
    {
        return KvError::NoError;
    }
    if (dst_offset > buffer.size() || prefix_len > buffer.size() - dst_offset)
    {
        LOG(ERROR) << "Invalid prefix destination range, table=" << tbl_id
                   << " filename=" << filename << " prefix_len=" << prefix_len
                   << " dst_offset=" << dst_offset
                   << " buffer_size=" << buffer.size();
        return KvError::InvalidArgs;
    }

    // Read prefix_len bytes from file start using the cached FD (which
    // references the inode directly, immune to path-level rename races).
    const size_t read_batch_size = options_->non_page_io_batch_size;

    KvError status = KvError::NoError;
    size_t remaining = prefix_len;
    size_t read_offset = 0;
    while (remaining > 0)
    {
        size_t batch = std::min(read_batch_size, remaining);
        int read_res = Read(cached_fd,
                            buffer.data() + dst_offset + read_offset,
                            batch,
                            read_offset);
        if (read_res < 0)
        {
            status = ToKvError(read_res);
            LOG(ERROR) << "Failed to read file prefix (cached FD) for upload, "
                       << "table=" << tbl_id << " filename=" << filename
                       << " offset=" << read_offset
                       << " error=" << strerror(-read_res);
            break;
        }
        if (read_res == 0)
        {
            // Unexpected EOF: file is shorter than expected
            status = KvError::EndOfFile;
            LOG(ERROR) << "Unexpected EOF reading file prefix (cached FD), "
                       << "table=" << tbl_id << " filename=" << filename
                       << " offset=" << read_offset
                       << " expected=" << prefix_len;
            break;
        }

        read_offset += static_cast<size_t>(read_res);
        remaining -= static_cast<size_t>(read_res);
    }

    CHECK_KV_ERR(status);
    return KvError::NoError;
}

KvError CloudStoreMgr::RestoreLocalCacheState()
{
    // Scan each shard-owned partition directory and rebuild the closed-file
    // LRU so that pre-existing files participate in eviction accounting.
    size_t restored_files = 0;
    size_t restored_bytes = 0;
    const uint16_t num_shards = options_->num_threads;

    for (const std::string &root_path_str : options_->store_path)
    {
        const fs::path root_path(root_path_str);
        std::error_code ec;
        fs::directory_iterator partition_it(root_path, ec);
        if (ec)
        {
            LOG(ERROR) << "Failed to scan store path " << root_path << ": "
                       << ec.message();
            return ToKvError(-ec.value());
        }

        fs::directory_iterator end;
        for (; partition_it != end; partition_it.increment(ec))
        {
            if (ec)
            {
                LOG(ERROR) << "Failed to iterate store path " << root_path
                           << ": " << ec.message();
                return ToKvError(-ec.value());
            }

            const std::string entry_name =
                partition_it->path().filename().string();
            if (entry_name == "lost+found")
            {
                continue;
            }
            std::error_code type_ec;
            if (!partition_it->is_directory(type_ec) || type_ec)
            {
                LOG(ERROR) << "Invalid files exist in store path: "
                           << entry_name;
                return KvError::InvalidArgs;
            }

            TableIdent tbl_id = TableIdent::FromString(
                partition_it->path().filename().string());
            if (!tbl_id.IsValid())
            {
                LOG(ERROR) << "Invalid files exist in store path: "
                           << entry_name;
                return KvError::InvalidArgs;
            }
            if (tbl_id.ShardIndex(num_shards) != shard_id_)
            {
                continue;
            }

            KvError err = RestoreFilesForTable(
                tbl_id, partition_it->path(), restored_files, restored_bytes);
            CHECK_KV_ERR(err);
        }

        if (ec)
        {
            LOG(ERROR) << "Failed to iterate store path " << root_path << ": "
                       << ec.message();
            return ToKvError(-ec.value());
        }
    }

    auto [trimmed_files, trimmed_bytes] = TrimRestoredCacheUsage();
    if (trimmed_files > 0)
    {
        LOG(INFO) << "Shard " << shard_id_ << " evicted " << trimmed_files
                  << " cached files (" << trimmed_bytes
                  << " bytes) while honoring the restored cache budget";
    }

    size_t retained_files =
        restored_files > trimmed_files ? restored_files - trimmed_files : 0;
    size_t retained_bytes =
        restored_bytes > trimmed_bytes ? restored_bytes - trimmed_bytes : 0;
    if (retained_files > 0)
    {
        LOG(INFO) << "Shard " << shard_id_ << " reused " << retained_files
                  << " local files (" << retained_bytes
                  << " bytes) when starting";
    }

    return KvError::NoError;
}

KvError CloudStoreMgr::RestoreFilesForTable(const TableIdent &tbl_id,
                                            const fs::path &table_path,
                                            size_t &restored_files,
                                            size_t &restored_bytes)
{
    // Register all cacheable files that already exist within one partition
    // directory and bump the tracked local space usage accordingly.
    std::error_code ec;
    fs::directory_iterator file_it(table_path, ec);
    if (ec)
    {
        LOG(ERROR) << "Failed to list partition directory " << table_path
                   << " for table " << tbl_id << ": " << ec.message();
        return ToKvError(-ec.value());
    }

    struct CachedFileInfo
    {
        std::string filename;
        fs::path path;
        size_t expected_size;
        FileId file_id;
    };

    std::vector<CachedFileInfo> cached_files;
    cached_files.reserve(64);

    // The last file of each class (data, segment or value), branch and term, as
    // an index into cached_files. It may have grown since it was downloaded,
    // and after a crash it may miss the last writes. All files before it are
    // complete.
    std::map<std::tuple<std::string, std::string, uint64_t>, size_t> last_files;

    fs::directory_iterator end;
    for (; file_it != end; file_it.increment(ec))
    {
        if (ec)
        {
            LOG(ERROR) << "Failed to iterate partition directory " << table_path
                       << " for table " << tbl_id << ": " << ec.message();
            return ToKvError(-ec.value());
        }

        std::error_code type_ec;
        if (!file_it->is_regular_file(type_ec) || type_ec)
        {
            LOG(ERROR) << "Unexpected entry " << file_it->path()
                       << " in partition directory " << table_path
                       << ": not a regular file";
            return KvError::InvalidArgs;
        }

        std::string filename = file_it->path().filename().string();
        if (filename.empty() ||
            boost::algorithm::ends_with(filename, TmpSuffix))
        {
            fs::path unexpected_path = file_it->path();
            std::error_code remove_ec;
            fs::remove(unexpected_path, remove_ec);
            if (remove_ec)
            {
                LOG(ERROR) << "Failed to remove cached file " << unexpected_path
                           << ": " << remove_ec.message();
            }
            else
            {
                LOG(INFO) << "Removed unexpected cached file "
                          << unexpected_path;
            }
            continue;
        }

        auto [prefix, suffix] = ParseFileName(filename);
        bool is_data_file = prefix == FileNameData;
        bool is_manifest_file = prefix == FileNameManifest;
        bool is_segment_file = prefix == FileNameSegment;
        bool is_value_file = prefix == FileNameValue;
        if (!is_data_file && !is_manifest_file && !is_segment_file &&
            !is_value_file)
        {
            LOG(ERROR) << "Unknown cached file type " << file_it->path() << " ("
                       << filename << ") encountered during cache restore";
            return KvError::InvalidArgs;
        }

        if (is_manifest_file)
        {
            std::error_code remove_ec;
            fs::remove(file_it->path(), remove_ec);
            if (remove_ec)
            {
                LOG(ERROR) << "Failed to remove manifest file "
                           << file_it->path() << ": " << remove_ec.message();
                return KvError::InvalidArgs;
            }
            else
            {
                LOG(INFO) << "Removed manifest file " << file_it->path()
                          << " during cache restore";
            }
            continue;
        }

        CachedFileInfo info{
            filename, file_it->path(), EstimateFileSize(filename), 0};

        std::string_view branch_name;
        uint64_t term = 0;
        const bool parsed =
            is_data_file
                ? ParseDataFileSuffix(suffix, info.file_id, branch_name, term)
            : is_segment_file
                ? ParseSegmentFileSuffix(
                      suffix, info.file_id, branch_name, term)
                : ParseValueFileSuffix(suffix, info.file_id, branch_name, term);
        if (!parsed)
        {
            LOG(ERROR) << "Invalid data, segment or value file name "
                       << info.path << " encountered during cache restore";
            return KvError::InvalidArgs;
        }
        auto [last_it, first_file] = last_files.try_emplace(
            std::make_tuple(
                std::string(prefix), std::string(branch_name), term),
            cached_files.size());
        if (!first_file && info.file_id > cached_files[last_it->second].file_id)
        {
            last_it->second = cached_files.size();
        }

        cached_files.emplace_back(std::move(info));
    }

    if (ec)
    {
        LOG(ERROR) << "Failed to iterate partition directory " << table_path
                   << " for table " << tbl_id << ": " << ec.message();
        return ToKvError(-ec.value());
    }

    std::vector<bool> removed(cached_files.size(), false);
    for (const auto &[_, idx] : last_files)
    {
        const CachedFileInfo &victim = cached_files[idx];
        std::error_code remove_ec;
        fs::remove(victim.path, remove_ec);
        if (remove_ec)
        {
            LOG(ERROR) << "Failed to remove last file " << victim.path << ": "
                       << remove_ec.message();
            return KvError::InvalidArgs;
        }
        removed[idx] = true;

        LOG(INFO) << "Removed last file " << victim.path
                  << " during cache restore";
    }

    const size_t retained_files = cached_files.size() - last_files.size();
    for (size_t i = 0; i < cached_files.size(); ++i)
    {
        if (removed[i])
        {
            continue;
        }

        CachedFileInfo &file_info = cached_files[i];
        EnqueClosedFile(FileKey{tbl_id, std::move(file_info.filename)});
        used_local_space_ += file_info.expected_size;
        ++restored_files;
        restored_bytes += file_info.expected_size;
    }

    if (retained_files == 0)
    {
        std::error_code remove_ec;
        bool removed_dir = fs::remove(table_path, remove_ec);
        if (remove_ec)
        {
            if (remove_ec.value() != ENOENT && remove_ec.value() != ENOTEMPTY &&
                remove_ec.value() != EEXIST)
            {
                LOG(ERROR) << "Failed to remove idle partition directory "
                           << table_path << " for table " << tbl_id << ": "
                           << remove_ec.message();
                return ToKvError(-remove_ec.value());
            }
        }
        else if (removed_dir)
        {
            LOG(INFO) << "Removed idle partition directory " << table_path
                      << " during cache restore";
        }
    }

    return KvError::NoError;
}

size_t CloudStoreMgr::GetLocalSpaceUsed() const
{
    return used_local_space_;
}

size_t CloudStoreMgr::GetLocalSpaceLimit() const
{
    return shard_local_space_limit_;
}

DirectIoBufferPool &CloudStoreMgr::GetDirectIoBufferPool()
{
    return direct_io_buffer_pool_;
}

std::pair<size_t, size_t> CloudStoreMgr::TrimRestoredCacheUsage()
{
    size_t trimmed_files = 0;
    size_t trimmed_bytes = 0;

    while (used_local_space_ > shard_local_space_limit_ && HasEvictableFile())
    {
        CachedFile *victim = lru_file_tail_.prev_;
        if (victim == &lru_file_head_)
        {
            break;
        }

        FileKey key_copy = *victim->key_;
        fs::path file_path = key_copy.tbl_id_.StorePath(
            options_->store_path, options_->store_path_lut);
        file_path /= key_copy.filename_;

        std::error_code ec;
        fs::remove(file_path, ec);
        if (ec)
        {
            LOG(WARNING) << "Failed to remove cached file " << file_path
                         << " during restore: " << ec.message();
            break;
        }

        size_t file_size = EstimateFileSize(key_copy.filename_);
        victim->Deque();
        DecrementClosedFileCount(key_copy.tbl_id_);
        closed_files_.erase(key_copy);
        used_local_space_ =
            used_local_space_ > file_size ? used_local_space_ - file_size : 0;
        ++trimmed_files;
        trimmed_bytes += file_size;
    }

    if (used_local_space_ > shard_local_space_limit_)
    {
        LOG(WARNING) << "Local cache usage " << used_local_space_
                     << " still exceeds limit " << shard_local_space_limit_
                     << " after restore";
    }

    return {trimmed_files, trimmed_bytes};
}

bool CloudStoreMgr::IsIdle()
{
    return IouringMgr::IsIdle() && file_cleaner_.status_ == TaskStatus::Idle &&
           pending_gc_cleanup_.empty() && active_prewarm_tasks_ == 0 &&
           inflight_cloud_slots_ == 0 && !obj_store_.HasPendingWork();
}

void CloudStoreMgr::Stop()
{
    file_cleaner_.Shutdown();
    for (auto &prewarmer : prewarmers_)
    {
        prewarmer->Shutdown();
    }
    if (cloud_service_ && !IsStoreStopping())
    {
        WaitForCloudTasksToDrain();
    }
    // AsyncHttpManager containers can be touched by cloud worker threads via
    // ObjectStore::RunHttpWork(). Drain all cloud tasks first so Shutdown()
    // runs after workers finish in-flight work on this object store.
    obj_store_.Shutdown();
}

bool CloudStoreMgr::NeedPrewarm() const
{
    return options_->prewarm_cloud_cache && HasPrewarmPending();
}

void CloudStoreMgr::RunPrewarm()
{
    if (prewarmers_.empty() || !HasPrewarmPending())
    {
        return;
    }
    for (auto &prewarmer : prewarmers_)
    {
        prewarmer->stop_.store(false, std::memory_order_release);
        prewarmer->Resume();
    }
}

void CloudStoreMgr::RegisterPrewarmActive()
{
    ++active_prewarm_tasks_;
}

void CloudStoreMgr::UnregisterPrewarmActive()
{
    CHECK_GT(active_prewarm_tasks_, 0);
    --active_prewarm_tasks_;
}

bool CloudStoreMgr::HasPrewarmPending() const
{
    return prewarm_queue_size_.load(std::memory_order_acquire) > 0;
}

bool CloudStoreMgr::PopPrewarmFile(PrewarmFile &file)
{
    if (!prewarm_queue_.try_dequeue(file))
    {
        return false;
    }
    prewarm_queue_size_.fetch_sub(1, std::memory_order_acq_rel);
    prewarm_files_pulled_.fetch_add(1, std::memory_order_relaxed);
    return true;
}

void CloudStoreMgr::ClearPrewarmFiles()
{
    PrewarmFile dummy;
    while (prewarm_queue_.try_dequeue(dummy))
    {
    }
    prewarm_queue_size_.store(0, std::memory_order_release);
}

void CloudStoreMgr::StopAllPrewarmTasks()
{
    for (auto &prewarmer : prewarmers_)
    {
        prewarmer->stop_.store(true, std::memory_order_release);
    }
}

void CloudStoreMgr::WaitForCloudTasksToDrain()
{
    while (obj_store_.HasPendingWork() || inflight_cloud_slots_ > 0)
    {
#ifdef ELOQ_MODULE_ENABLED
        constexpr uint64_t kPollIntervalUs = 5000;
        bthread_usleep(kPollIntervalUs);
#else
        constexpr auto kPollInterval = std::chrono::milliseconds(5);
        std::this_thread::sleep_for(kPollInterval);
#endif
    }
}

void CloudStoreMgr::AcquireCloudSlot(KvTask *task)
{
    if (task == nullptr)
    {
        return;
    }
    while (inflight_cloud_slots_ >= Options()->max_cloud_concurrency)
    {
        cloud_slot_waiting_.Wait(task);
    }
    ++inflight_cloud_slots_;
}

KvError CloudStoreMgr::AcquireLoadSlot(KvTask *task)
{
    AcquireCloudSlot(task);
    // Checked after the wait: most tasks of a large refresh are waiting when
    // the detach begins.
    if (shard->store_->ShardState(ThdDsShard()) ==
        EloqStore::DsShardState::Detaching)
    {
        ReleaseCloudSlot(1);
        return KvError::NotRunning;
    }
    return KvError::NoError;
}

void CloudStoreMgr::ReleaseCloudSlot(size_t count)
{
    CHECK_GE(inflight_cloud_slots_, count);
    inflight_cloud_slots_ -= count;
    cloud_slot_waiting_.WakeN(count);
}

void CloudStoreMgr::EnqueueCloudReadyTask(ObjectStore::Task *task)
{
    cloud_ready_tasks_.enqueue(task);
}

void CloudStoreMgr::ProcessCloudReadyTasks(Shard *shard)
{
    if (shard == nullptr)
    {
        return;
    }
    ObjectStore::Task *ready_tasks[128];
    CHECK(shard != nullptr);
    size_t nready = cloud_ready_tasks_.try_dequeue_bulk(ready_tasks,
                                                        std::size(ready_tasks));
    if (nready == 0)
    {
        return;
    }

    for (size_t i = 0; i < nready; ++i)
    {
        ready_tasks[i]->CompleteCloudTask();
    }

    ReleaseCloudSlot(nready);
}

bool CloudStoreMgr::AppendPrewarmFiles(std::vector<PrewarmFile> &files)
{
    if (files.empty())
    {
        return true;
    }

#ifdef ELOQ_MODULE_ENABLED
    eloq::EloqModule::NotifyWorker(shard_id_);
#endif

    while (!prewarm_listing_complete_.load(std::memory_order_acquire))
    {
        size_t current_size =
            prewarm_queue_size_.load(std::memory_order_acquire);
        if (current_size < kMaxPrewarmPendingFiles)
        {
            break;
        }
        std::this_thread::sleep_for(std::chrono::seconds(1));
    }

    if (prewarm_listing_complete_.load(std::memory_order_acquire))
    {
        return false;
    }

    size_t num_files = files.size();
    prewarm_queue_.enqueue_bulk(std::make_move_iterator(files.begin()),
                                num_files);
    size_t prev_size =
        prewarm_queue_size_.fetch_add(num_files, std::memory_order_release);
    files.clear();

    if (prev_size == 0)
    {
        for (auto &prewarmer : prewarmers_)
        {
            prewarmer->stop_.store(false, std::memory_order_release);
        }
    }
    return true;
}

size_t CloudStoreMgr::GetPrewarmPendingCount() const
{
    return prewarm_queue_size_.load(std::memory_order_acquire);
}

void CloudStoreMgr::MarkPrewarmListingComplete()
{
    prewarm_listing_complete_.store(true, std::memory_order_release);
}

bool CloudStoreMgr::IsPrewarmListingComplete() const
{
    return prewarm_listing_complete_.load(std::memory_order_acquire);
}

size_t CloudStoreMgr::GetPrewarmFilesPulled() const
{
    return prewarm_files_pulled_.load(std::memory_order_relaxed);
}

std::pair<ManifestFilePtr, KvError> CloudStoreMgr::GetManifest(
    const TableIdent &tbl_id)
{
    // If the manifest is already downloaded, return it.
    auto [manifest, err] = IouringMgr::GetManifest(tbl_id);
    if (err == KvError::NoError)
    {
        LOG(INFO) << "CloudStoreMgr::GetManifest: manifest already downloaded "
                  << "for table " << tbl_id;
        return {std::move(manifest), err};
    }

    // The manifest comes from the cloud, so it may be newer than the one this
    // node loaded last: do not trust the local copies of the files that one
    // left growing.
    KvError drop_err = DropGrowingFiles(tbl_id);
    if (drop_err != KvError::NoError)
    {
        return {nullptr, drop_err};
    }

    uint64_t process_term = ProcessTerm();
    // Use active branch for all local manifest filenames in this function.
    std::string active_br = std::string(GetActiveBranch());

    // The term file is raised when the data store shard is attached
    // (UpsertTermFile, from AttachShardTask), not here.

    KvError dl_err =
        DownloadFile(tbl_id, LruFD::kManifest, active_br, process_term, false);
    if (dl_err == KvError::NoError)
    {
        return IouringMgr::GetManifest(tbl_id);
    }
    else if (dl_err != KvError::NotFound)
    {
        // Hard error when trying to fetch expected term.
        LOG(ERROR) << "CloudStoreMgr::GetManifest: failed to download "
                   << "manifest for term " << process_term << " : "
                   << ErrorString(dl_err);
        return {nullptr, dl_err};
    }
    // NotFound: fall through to list & pick latest manifest.

    // List manifests in cloud and pick the term (ignoring archive files).
    // If there is manifest term bigger than process_term, return error.
    // Else select the manifest that term equals or less than process_term.

    uint64_t selected_term = 0;
    std::string selected_branch;
    std::vector<std::string> cloud_files;
    // List all manifest files under this table path.
    // (Notice: file names in list response will not contain "manifest_"
    // prefix.)
    std::string remote_path =
        tbl_id.ToString() + "/" + FileNameManifest + FileNameSeparator;

    // Loop to fetch all pages of results (S3 ListObjectsV2 returns max 1000
    // per page)
    std::string continuation_token;
    KvTask *current_task = ThdTask();
    do
    {
        ObjectStore::ListTask list_task(remote_path);
        // Manifest keys are flat under the prefix; list without a delimiter
        // so the response cannot carry directory-style CommonPrefixes
        // entries (see the parse-failure skip below).
        list_task.SetRecursive(true);
        list_task.SetContinuationToken(continuation_token);
        list_task.SetKvTask(current_task);
        KvError slot_err = AcquireLoadSlot(current_task);
        if (slot_err != KvError::NoError)
        {
            return {nullptr, slot_err};
        }
        obj_store_.SubmitTask(&list_task, shard);
        current_task->WaitIo();

        if (list_task.error_ != KvError::NoError)
        {
            LOG(ERROR) << "CloudStoreMgr::GetManifest: list objects failed "
                          "for "
                       << tbl_id << " : " << ErrorString(list_task.error_);
            return {nullptr, list_task.error_};
        }

        std::vector<std::string> batch_files;
        std::string next_token;
        if (!obj_store_.ParseListObjectsResponse(
                list_task.response_data_.view(),
                list_task.json_data_,
                &batch_files,
                nullptr,
                &next_token))
        {
            LOG(ERROR) << "CloudStoreMgr::GetManifest: parse list response "
                          "failed for table "
                       << tbl_id;
            return {nullptr, KvError::Corrupted};
        }

        // Append batch results to the main list
        cloud_files.insert(cloud_files.end(),
                           std::make_move_iterator(batch_files.begin()),
                           std::make_move_iterator(batch_files.end()));

        // Continue with next page if there is a continuation token
        continuation_token = std::move(next_token);
    } while (!continuation_token.empty());

    if (cloud_files.empty() ||
        (cloud_files.size() == 1 && cloud_files[0] == CurrentTermFileName))
    {
        // No manifest at all in cloud.
        return {nullptr, KvError::NotFound};
    }

    uint64_t best_term = 0;
    bool found = false;
    for (const std::string &name : cloud_files)
    {
        // "name" does not contain the prefix("manifest_").
        std::string_view branch_name;
        uint64_t term = 0;
        std::optional<std::string> tag;
        if (!ParseManifestFileSuffix(name, branch_name, term, tag))
        {
            // Not a valid manifest file name. The delimiter list may return
            // a directory-style CommonPrefixes entry (ending with '/') when
            // the manifest object is concurrently dropped: S3-compatible
            // stores such as MinIO keep each object as a directory on disk,
            // and a racing list can observe it without its metadata. The
            // entry is transient; skip it. Each partition has a single
            // owner, so a missing flat manifest means the manifest is being
            // dropped and the partition is treated as absent.
            LOG(WARNING) << "CloudStoreMgr::GetManifest: skip unrecognized "
                            "entry under manifest prefix of table "
                         << tbl_id << ": " << name;
            continue;
        }

        // Skip archive manifests (manifest_<term>_<tag>).
        if (tag.has_value())
        {
            continue;
        }

        if (term >= best_term)
        {
            found = true;
            best_term = term;
            selected_branch = std::string(branch_name);
        }
    }

    if (!found)
    {
        // No manifest found; this partition does not belong to the current
        // restore database.
        return {nullptr, KvError::NotFound};
    }

    selected_term = best_term;
    // selected_term < process_term: allowed; allocator bump will be
    // handled by Replayer when it sees term mismatch.
    if (selected_term > process_term)
    {
        LOG(ERROR) << "CloudStoreMgr::GetManifest: found manifest term "
                   << selected_term << " greater than process_term "
                   << process_term << " for table " << tbl_id;
        return {nullptr, KvError::ExpiredTerm};
    }

    // Ensure the selected manifest is downloaded locally.
    dl_err = DownloadFile(
        tbl_id, LruFD::kManifest, selected_branch, selected_term, false);
    if (dl_err == KvError::NotFound)
    {
        // The partition exists. Its owner has replaced this manifest by one of
        // its own term since the listing, which the refresh that this error
        // starts will find.
        dl_err = KvError::ResourceMissing;
    }
    if (dl_err != KvError::NoError)
    {
        LOG(ERROR) << "CloudStoreMgr::GetManifest: failed to download "
                   << "selected manifest term " << selected_term
                   << " for table " << tbl_id << " : " << ErrorString(dl_err);
        return {nullptr, dl_err};
    }

    // If the shard's term is set and the selected term is older than
    // process_term, "promote" the manifest: copy its content into a new
    // manifest_<branch>_<process_term> object (both locally and in cloud), so
    // subsequent readers can consistently use manifest_<branch>_<process_term>.
    // A node that only reads the shard promotes its local copy alone: in the
    // cloud it could replace the manifest that the owner just wrote.
    if (selected_term != process_term)
    {
        // 1) Rename the manifest file locally.
        auto [dir_fd, err] = OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
        if (err != KvError::NoError)
        {
            LOG(ERROR) << "CloudStoreMgr::GetManifest: failed to open "
                       << "directory for table " << tbl_id << " : "
                       << ErrorString(err);
            return {nullptr, err};
        }

        std::string src_filename =
            BranchManifestFileName(selected_branch, selected_term);
        std::string promoted_name =
            BranchManifestFileName(active_br, process_term);
        err = PromoteLocalManifest(tbl_id, dir_fd.FdPair(), src_filename);
        if (err != KvError::NoError)
        {
            LOG(ERROR) << "CloudStoreMgr::GetManifest: failed to rename "
                       << "manifest file " << src_filename << " to "
                       << promoted_name << " for table " << tbl_id << " : "
                       << ErrorString(err);
            return {nullptr, err};
        }

        if (shard->store_->ShardReadOnly(ThdDsShard()))
        {
            return OpenPromotedManifest(tbl_id);
        }

        // 2) Upload manifest_<branch>_<process_term> to cloud. The promoted
        // manifest must be durable in cloud before this term serves the
        // partition: cloud GC prunes older-term manifests by name, so
        // tolerating a failed upload leaves a window where the only cloud
        // manifest can be deleted and the partition's metadata exists on
        // local disk alone. Retry transient failures, then surface the
        // error — the failing access is visible to the caller, and the next
        // access starts over.
        KvError up_err = KvError::NoError;
        for (int attempt = 0; attempt < 3; ++attempt)
        {
            up_err = UploadFile(tbl_id, promoted_name, nullptr);
            if (up_err == KvError::NoError ||
                up_err == KvError::OssInsufficientStorage)
            {
                break;
            }
            LOG(WARNING) << "CloudStoreMgr::GetManifest: upload of promoted "
                         << "manifest file " << promoted_name << " for table "
                         << tbl_id << " failed: " << ErrorString(up_err)
                         << ", retrying";
        }
        if (up_err != KvError::NoError)
        {
            LOG(ERROR) << "CloudStoreMgr::GetManifest: failed to upload "
                       << "promoted manifest file " << promoted_name
                       << " for table " << tbl_id << " : "
                       << ErrorString(up_err);
            // The next access must not take the local copy for a manifest of
            // this term.
            DropLocalManifest(tbl_id);
            return {nullptr, up_err};
        }
        // Update manifest_branch_term_ to the promoted term/branch.
    }
    else
    {
        // No promotion needed; selected branch/term is active_br/process_term.
    }

    // Delegate to base implementation to open the local manifest file and
    // build ManifestFile wrapper.
    return IouringMgr::GetManifest(tbl_id);
}

namespace
{
class BufferManifest final : public ManifestFile
{
public:
    explicit BufferManifest(std::string_view content) : content_(content)
    {
    }

    KvError Read(char *dst, size_t n) override
    {
        if (content_.size() < n)
        {
            return KvError::EndOfFile;
        }
        std::memcpy(dst, content_.data(), n);
        content_.remove_prefix(n);
        return KvError::NoError;
    }

    KvError SkipPadding(size_t n) override
    {
        if (content_.size() < n)
        {
            return KvError::EndOfFile;
        }
        content_.remove_prefix(n);
        return KvError::NoError;
    }

private:
    std::string_view content_;
};
}  // namespace

KvError CloudStoreMgr::DownloadManifestToBuffer(const TableIdent &tbl_id,
                                                uint64_t term,
                                                DirectIoBuffer &buffer)
{
    KvTask *current_task = ThdTask();
    ObjectStore::DownloadTask download_task(
        &tbl_id, BranchManifestFileName(GetActiveBranch(), term));
    download_task.SetKvTask(current_task);
    KvError slot_err = AcquireLoadSlot(current_task);
    if (slot_err != KvError::NoError)
    {
        return slot_err;
    }
    download_task.response_data_ = direct_io_buffer_pool_.Acquire();
    obj_store_.SubmitTask(&download_task, shard);
    current_task->WaitIo();

    if (download_task.error_ != KvError::NoError)
    {
        RecycleBuffer(std::move(download_task.response_data_));
        return download_task.error_;
    }
    buffer = std::move(download_task.response_data_);
    return KvError::NoError;
}

KvError CloudStoreMgr::ListCloudManifests(const TableIdent &tbl_id,
                                          std::vector<std::string> &suffixes)
{
    suffixes.clear();
    const std::string remote_path =
        tbl_id.ToString() + "/" + FileNameManifest + FileNameSeparator;
    std::string continuation_token;
    KvTask *current_task = ThdTask();
    do
    {
        ObjectStore::ListTask list_task(remote_path);
        // Flat manifest keys; no delimiter so the response cannot carry
        // CommonPrefixes entries (see GetManifest).
        list_task.SetRecursive(true);
        list_task.SetContinuationToken(continuation_token);
        list_task.SetKvTask(current_task);
        KvError slot_err = AcquireLoadSlot(current_task);
        if (slot_err != KvError::NoError)
        {
            return slot_err;
        }
        obj_store_.SubmitTask(&list_task, shard);
        current_task->WaitIo();

        if (list_task.error_ != KvError::NoError)
        {
            LOG(ERROR) << "CloudStoreMgr::ListCloudManifests: list objects "
                          "failed for "
                       << tbl_id << " : " << ErrorString(list_task.error_);
            return list_task.error_;
        }

        std::vector<std::string> batch_files;
        std::string next_token;
        if (!obj_store_.ParseListObjectsResponse(
                list_task.response_data_.view(),
                list_task.json_data_,
                &batch_files,
                nullptr,
                &next_token))
        {
            LOG(ERROR) << "CloudStoreMgr::ListCloudManifests: parse list "
                          "response failed for table "
                       << tbl_id;
            return KvError::Corrupted;
        }
        suffixes.insert(suffixes.end(),
                        std::make_move_iterator(batch_files.begin()),
                        std::make_move_iterator(batch_files.end()));
        continuation_token = std::move(next_token);
    } while (!continuation_token.empty());
    return KvError::NoError;
}

std::pair<uint64_t, KvError> CloudStoreMgr::FindNewestManifestTerm(
    const TableIdent &tbl_id)
{
    std::vector<std::string> suffixes;
    KvError err = ListCloudManifests(tbl_id, suffixes);
    if (err != KvError::NoError)
    {
        return {0, err};
    }

    uint64_t best_term = 0;
    bool found = false;
    for (const std::string &name : suffixes)
    {
        if (name == CurrentTermFileName)
        {
            continue;
        }
        uint64_t term = 0;
        std::string_view branch_name;
        std::optional<std::string> tag;
        if (!ParseManifestFileSuffix(name, branch_name, term, tag))
        {
            // Transient directory-style entry from a racing drop;
            // see CloudStoreMgr::GetManifest for details.
            LOG(WARNING) << "CloudStoreMgr::FindNewestManifestTerm: skip "
                            "unrecognized entry under manifest prefix of "
                            "table "
                         << tbl_id << ": " << name;
            continue;
        }
        if (!tag.has_value() && term >= best_term)
        {
            found = true;
            best_term = term;
        }
    }
    return {best_term, found ? KvError::NoError : KvError::NotFound};
}

std::pair<ManifestFilePtr, KvError> CloudStoreMgr::RefreshManifest(
    const TableIdent &tbl_id, std::string_view archive_tag)
{
    if (archive_tag.empty())
    {
        // Always fetch the latest manifest from cloud, even if local exists.
        LruFD::Ref old_fd = GetOpenedFD(tbl_id, LruFD::kManifest);
        if (old_fd != nullptr)
        {
            CloseFile(std::move(old_fd));
        }

        uint64_t process_term = ProcessTerm();
        uint64_t selected_term = process_term;
        DirectIoBuffer buffer;
        KvError dl_err =
            DownloadManifestToBuffer(tbl_id, selected_term, buffer);
        if (dl_err == KvError::NotFound)
        {
            KvError find_err;
            std::tie(selected_term, find_err) = FindNewestManifestTerm(tbl_id);
            if (find_err != KvError::NoError)
            {
                return {nullptr, find_err};
            }
            dl_err = DownloadManifestToBuffer(tbl_id, selected_term, buffer);
            if (dl_err == KvError::NotFound && selected_term != process_term)
            {
                // As in GetManifest: replaced by the owner's manifest of this
                // term since the listing.
                selected_term = process_term;
                dl_err =
                    DownloadManifestToBuffer(tbl_id, selected_term, buffer);
            }
            if (dl_err == KvError::NotFound)
            {
                // NotFound would drop the local copy of the partition.
                dl_err = KvError::TryAgain;
            }
        }

        if (dl_err != KvError::NoError)
        {
            return {nullptr, dl_err};
        }

        BufferManifest buffer_manifest(buffer.view());
        Replayer replayer(options_);
        KvError replay_err = replayer.Replay(&buffer_manifest);
        if (replay_err != KvError::NoError)
        {
            RecycleBuffer(std::move(buffer));
            return {nullptr, replay_err};
        }

        std::string tmp_name =
            BranchManifestFileName(GetActiveBranch(), selected_term) + ".tmp";
        uint64_t flags = O_WRONLY | O_CREAT | O_DIRECT | O_NOATIME | O_TRUNC;
        KvError write_err = WriteFile(tbl_id, tmp_name, buffer, flags);
        RecycleBuffer(std::move(buffer));
        if (write_err != KvError::NoError)
        {
            return {nullptr, write_err};
        }

        auto [dir_fd, dir_err] =
            OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
        if (dir_err != KvError::NoError)
        {
            return {nullptr, dir_err};
        }

        std::string manifest_name =
            BranchManifestFileName(GetActiveBranch(), selected_term);
        int res =
            Rename(dir_fd.FdPair(), tmp_name.c_str(), manifest_name.c_str());
        if (res < 0)
        {
            return {nullptr, ToKvError(res)};
        }
        res = Fdatasync(dir_fd.FdPair());
        if (res < 0)
        {
            return {nullptr, ToKvError(res)};
        }

        if (selected_term != process_term)
        {
            KvError err =
                PromoteLocalManifest(tbl_id, dir_fd.FdPair(), manifest_name);
            if (err != KvError::NoError)
            {
                return {nullptr, err};
            }
            return OpenPromotedManifest(tbl_id);
        }

        return IouringMgr::GetManifest(tbl_id);
    }

    LruFD::Ref old_fd = GetOpenedFD(tbl_id, LruFD::kManifest);
    if (old_fd != nullptr)
    {
        CloseFile(std::move(old_fd));
    }

    uint64_t process_term = ProcessTerm();
    uint64_t selected_term = process_term;
    std::string selected_filename =
        BranchArchiveName(GetActiveBranch(), selected_term, archive_tag);
    DirectIoBuffer buffer;
    auto download_to_buffer = [&](std::string_view filename) -> KvError
    {
        KvTask *current_task = ThdTask();
        ObjectStore::DownloadTask download_task(&tbl_id, std::string(filename));
        download_task.SetKvTask(current_task);
        download_task.response_data_ = AcquireCloudBuffer(current_task);
        AcquireCloudSlot(current_task);
        obj_store_.SubmitTask(&download_task, shard);
        current_task->WaitIo();

        if (download_task.error_ != KvError::NoError)
        {
            ReleaseCloudBuffer(std::move(download_task.response_data_));
            return download_task.error_;
        }
        buffer = std::move(download_task.response_data_);
        return KvError::NoError;
    };

    KvError dl_err = download_to_buffer(selected_filename);

    if (dl_err != KvError::NoError)
    {
        return {nullptr, dl_err};
    }

    BufferManifest buffer_manifest(buffer.view());
    Replayer replayer(options_);
    KvError replay_err = replayer.Replay(&buffer_manifest);
    if (replay_err != KvError::NoError)
    {
        ReleaseCloudBuffer(std::move(buffer));
        return {nullptr, replay_err};
    }

    std::string manifest_name =
        BranchManifestFileName(GetActiveBranch(), selected_term);
    std::string tmp_name = manifest_name + ".tmp";
    uint64_t flags = O_WRONLY | O_CREAT | O_DIRECT | O_NOATIME | O_TRUNC;
    KvError write_err = WriteFile(tbl_id, tmp_name, buffer, flags);
    ReleaseCloudBuffer(std::move(buffer));
    if (write_err != KvError::NoError)
    {
        return {nullptr, write_err};
    }

    auto [dir_fd, dir_err] = OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
    if (dir_err != KvError::NoError)
    {
        return {nullptr, dir_err};
    }

    int res = Rename(dir_fd.FdPair(), tmp_name.c_str(), manifest_name.c_str());
    if (res < 0)
    {
        return {nullptr, ToKvError(res)};
    }
    res = Fdatasync(dir_fd.FdPair());
    if (res < 0)
    {
        return {nullptr, ToKvError(res)};
    }

    if (selected_term != process_term)
    {
        std::string promoted_name =
            BranchManifestFileName(GetActiveBranch(), process_term);
        res = Rename(
            dir_fd.FdPair(), manifest_name.c_str(), promoted_name.c_str());
        if (res < 0)
        {
            return {nullptr, ToKvError(res)};
        }
        res = Fdatasync(dir_fd.FdPair());
        if (res < 0)
        {
            return {nullptr, ToKvError(res)};
        }
    }

    return IouringMgr::GetManifest(tbl_id);
}

std::tuple<uint64_t, std::string, KvError> CloudStoreMgr::ReadTermFile(
    std::string_view branch_name, DsShardId ds_shard_id)
{
    KvTask *current_task = ThdTask();

    // Download CURRENT_TERM_<branch>_<id> file from store root
    std::string term_filename =
        CurrentTermFileNameForBranchAndPartitionGroup(branch_name, ds_shard_id);
    ObjectStore::DownloadTask download_task(term_filename);
    download_task.SetKvTask(current_task);
    AcquireCloudSlot(current_task);
    obj_store_.SubmitTask(&download_task, shard);
    current_task->WaitIo();

    if (download_task.error_ == KvError::NotFound)
    {
        return {0, "", KvError::NotFound};
    }
    if (download_task.error_ != KvError::NoError)
    {
        return {0, "", download_task.error_};
    }

    // Parse term value from response_data_ (trim whitespace first)
    std::string_view term_str = download_task.response_data_.view();
    // Trim leading/trailing whitespace
    while (!term_str.empty() &&
           (term_str.front() == ' ' || term_str.front() == '\t' ||
            term_str.front() == '\r' || term_str.front() == '\n'))
    {
        term_str.remove_prefix(1);
    }
    while (!term_str.empty() &&
           (term_str.back() == ' ' || term_str.back() == '\t' ||
            term_str.back() == '\r' || term_str.back() == '\n'))
    {
        term_str.remove_suffix(1);
    }
    uint64_t term = 0;
    try
    {
        term = std::stoull(std::string(term_str));
    }
    catch (const std::exception &)
    {
        return {0, "", KvError::Corrupted};
    }

    return {term, download_task.etag_, KvError::NoError};
}

std::pair<uint64_t, KvError> CloudStoreMgr::FindLargestTerm(
    DsShardId ds_shard_id)
{
    auto [term, etag, read_err] = ReadTermFile(GetActiveBranch(), ds_shard_id);
    if (read_err != KvError::NotFound)
    {
        return {term, read_err};
    }

    // No shard was attached to this data yet, or not by a version that keeps
    // term files: look at the names of all files.
    uint64_t largest_term = 0;
    std::string continuation_token;
    KvTask *current_task = ThdTask();
    do
    {
        ObjectStore::ListTask list_task("");
        list_task.SetRecursive(true);
        list_task.SetContinuationToken(continuation_token);
        list_task.SetKvTask(current_task);
        AcquireCloudSlot(current_task);
        obj_store_.SubmitTask(&list_task, shard);
        current_task->WaitIo();
        if (list_task.error_ != KvError::NoError)
        {
            return {0, list_task.error_};
        }

        std::vector<std::string> paths;
        std::string next_token;
        if (!obj_store_.ParseListObjectsResponse(
                list_task.response_data_.view(),
                list_task.json_data_,
                &paths,
                nullptr,
                &next_token))
        {
            return {0, KvError::Corrupted};
        }
        for (std::string_view path : paths)
        {
            const size_t slash = path.find_last_of('/');
            largest_term =
                std::max(largest_term,
                         TermOfFileName(slash == std::string_view::npos
                                            ? path
                                            : path.substr(slash + 1))
                             .value_or(0));
        }
        continuation_token = std::move(next_token);
    } while (!continuation_token.empty());
    return {largest_term, KvError::NoError};
}

KvError CloudStoreMgr::UpsertTermFile(std::string_view branch_name,
                                      DsShardId ds_shard_id,
                                      uint64_t term)
{
    KvTask *current_task = ThdTask();
    const std::string term_filename =
        CurrentTermFileNameForBranchAndPartitionGroup(branch_name, ds_shard_id);
    const std::string term_str = std::to_string(term);
    constexpr int kMaxAttempts = 10;
    for (int attempt = 0; attempt < kMaxAttempts; ++attempt)
    {
        auto [current_term, etag, read_err] =
            ReadTermFile(branch_name, ds_shard_id);
        const bool missing = read_err == KvError::NotFound;
        if (!missing)
        {
            if (read_err != KvError::NoError)
            {
                return read_err;
            }
            if (current_term > term)
            {
                return KvError::ExpiredTerm;
            }
            if (current_term == term)
            {
                return KvError::NoError;
            }
        }

        ObjectStore::UploadTask upload_task(term_filename, true);
        upload_task.data_buffer_.append(term_str);
        upload_task.file_size_ = term_str.size();
        if (missing)
        {
            upload_task.if_none_match_ = "*";
        }
        else
        {
            upload_task.if_match_ = etag;
        }
        upload_task.SetKvTask(current_task);
        AcquireCloudSlot(current_task);
        obj_store_.SubmitTask(&upload_task, shard);
        current_task->WaitIo();
        if (upload_task.error_ == KvError::NoError)
        {
            return KvError::NoError;
        }

        // Another writer changed the file since the read: 412 when the
        // condition failed, 409 when a concurrent upload of the key is in
        // progress, and 404 when the file read was deleted before the
        // If-Match upload. Read it again.
        const int64_t code = upload_task.response_code_;
        if (code != 409 && code != 412 && (missing || code != 404))
        {
            return upload_task.error_;
        }
    }
    return KvError::CloudErr;
}

void CloudStoreMgr::ScheduleLocalFileCleanup(
    const TableIdent &tbl_id, const std::vector<std::string> &filenames)
{
    bool queued = false;
    for (const std::string &filename : filenames)
    {
        FileKey key(tbl_id, filename);
        if (!closed_files_.contains(key) || IsEvictingKey(key))
        {
            continue;
        }
        auto [_, inserted] = pending_gc_cleanup_.insert(key);
        if (!inserted)
        {
            continue;
        }
        queued = true;
    }

    if (queued && file_cleaner_.status_ == TaskStatus::Idle)
    {
        file_cleaner_.Resume();
    }
}

void CloudStoreMgr::RegisterDirBusy(const TableIdent &tbl_id)
{
    dir_busy_counts_[tbl_id]++;
}

void CloudStoreMgr::UnregisterDirBusy(const TableIdent &tbl_id)
{
    auto it = dir_busy_counts_.find(tbl_id);
    if (it == dir_busy_counts_.end())
    {
        return;
    }
    if (--it->second == 0)
    {
        dir_busy_counts_.erase(it);
        const bool pending_cleanup =
            pending_busy_dir_cleanup_.erase(tbl_id) > 0;
        if (pending_cleanup || !HasTrackedLocalFiles(tbl_id))
        {
            pending_dir_cleanup_.push_back(tbl_id);
            if (file_cleaner_.status_ == TaskStatus::Idle)
            {
                file_cleaner_.Resume();
            }
        }
    }
}

bool CloudStoreMgr::HasDirBusy(const TableIdent &tbl_id) const
{
    auto it = dir_busy_counts_.find(tbl_id);
    return it != dir_busy_counts_.end() && it->second > 0;
}

bool CloudStoreMgr::IsDirEvicting(const TableIdent &tbl_id) const
{
    if (evicting_paths_.empty())
    {
        return false;
    }
    return evicting_paths_.contains(
        EvictingPathKey(tbl_id, LruFD::kDirectory, "", 0));
}

KvError CloudStoreMgr::SwitchManifest(const TableIdent &tbl_id,
                                      std::string_view snapshot)
{
    LruFD::Ref fd_ref = GetOpenedFD(tbl_id, LruFD::kManifest);
    if (fd_ref != nullptr)
    {
        // Close the old manifest firstly.
        KvError err = CloseFile(std::move(fd_ref));
        CHECK_KV_ERR(err);
    }

    // We have to prevent the new generated manifest from being removed by LRU
    // mechanism after renamed but before uploaded.
    // Always update manifest branch/term from current active branch + process
    // term.
    std::string_view active_br = GetActiveBranch();
    uint64_t manifest_term_val = ProcessTerm();
    const std::string manifest_name =
        BranchManifestFileName(active_br, manifest_term_val);
    FileKey fkey{tbl_id, manifest_name};
    bool dequed = DequeClosedFile(fkey);
    if (!dequed)
    {
        // Manifest is not cached locally, we need to reserve cache space for
        // this manifest.
        int res = ReserveCacheSpace(options_->manifest_limit);
        if (res < 0)
        {
            return ToKvError(res);
        }
    }

    auto [dir_fd, err] =
        OpenOrCreateFD(tbl_id, LruFD::kDirectory, false, true, "", 0);
    if (err != KvError::NoError)
    {
        if (dequed)
        {
            EnqueClosedFile(fkey);
        }
        LOG(ERROR) << "Cloud SwitchManifest open dir failed for " << tbl_id
                   << " manifest_term=" << manifest_term_val << ": "
                   << ErrorString(err);
        return err;
    }
    int res = WriteSnapshot(std::move(dir_fd), manifest_name, snapshot);
    if (res < 0)
    {
        LOG(ERROR) << "Cloud SwitchManifest WriteSnapshot failed for " << tbl_id
                   << " manifest=" << manifest_name << " : " << strerror(-res);
        if (dequed)
        {
            EnqueClosedFile(fkey);
        }
        return ToKvError(res);
    }

    if (!dequed)
    {
        // This is a new cached file.
        used_local_space_ += options_->manifest_limit;
    }
    err = UploadFile(tbl_id, manifest_name, nullptr, snapshot);
    if (err != KvError::NoError)
    {
        LOG(FATAL) << "can not upload manifest: " << ErrorString(err);
    }
    IouringMgr::CloseDirect(res);
    EnqueClosedFile(std::move(fkey));
    return KvError::NoError;
}

KvError IouringMgr::DropManifest(const TableIdent &tbl_id)
{
    std::vector<std::string> names;
    KvError err = FileGarbageCollector::ListLocalFiles(tbl_id, names, this);
    CHECK_KV_ERR(err);
    std::erase_if(names,
                  [this](const std::string &name)
                  {
                      auto [type, suffix] = ParseFileName(name);
                      return type != FileNameManifest ||
                             !IsDroppedManifest(suffix);
                  });
    return UnlinkManifests(tbl_id, names);
}

bool IouringMgr::IsDroppedManifest(std::string_view suffix) const
{
    std::string_view branch_name;
    uint64_t term = 0;
    std::optional<std::string> tag;
    return ParseManifestFileSuffix(suffix, branch_name, term, tag) &&
           !tag.has_value() && branch_name == GetActiveBranch() &&
           term <= ProcessTerm();
}

KvError IouringMgr::UnlinkManifests(const TableIdent &tbl_id,
                                    std::span<const std::string> names)
{
    if (names.empty())
    {
        return KvError::NoError;
    }
    auto [dir_fd, dir_err] = OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
    if (dir_err == KvError::NotFound)
    {
        return KvError::NoError;
    }
    if (dir_err != KvError::NoError)
    {
        LOG(ERROR) << "UnlinkManifests: failed to open dir for " << tbl_id
                   << ": " << ErrorString(dir_err);
        return dir_err;
    }
    KvError first_err = KvError::NoError;
    for (const std::string &name : names)
    {
        const int res = UnlinkAt(dir_fd.FdPair(), name.c_str(), false);
        if (res < 0 && res != -ENOENT)
        {
            LOG(ERROR) << "UnlinkManifests: failed to unlink " << name << " of "
                       << tbl_id << ": " << strerror(-res);
            if (first_err == KvError::NoError)
            {
                first_err = ToKvError(res);
            }
        }
    }
    const KvError close_err = CloseFile(std::move(dir_fd));
    if (close_err != KvError::NoError)
    {
        LOG(WARNING) << "UnlinkManifests: failed to close dir for " << tbl_id
                     << ": " << ErrorString(close_err);
    }
    return first_err;
}

KvError CloudStoreMgr::PromoteLocalManifest(const TableIdent &tbl_id,
                                            FdIdx dir_fd,
                                            const std::string &filename)
{
    const std::string promoted_name =
        BranchManifestFileName(GetActiveBranch(), ProcessTerm());
    const size_t manifest_size = EstimateFileSize(LruFD::kManifest);
    FileKey key(tbl_id, promoted_name);
    // Takes a cached file of that name out of the file cleaner's reach first:
    // an eviction under way would delete the renamed file.
    bool cached = DequeClosedFile(key);
    if (!cached)
    {
        int res = ReserveCacheSpace(manifest_size);
        if (res < 0)
        {
            return ToKvError(res);
        }
        used_local_space_ += manifest_size;
    }
    int res = Rename(dir_fd, filename.c_str(), promoted_name.c_str());
    cached = cached || res >= 0;
    if (res >= 0)
    {
        res = Fdatasync(dir_fd);
    }
    if (cached)
    {
        EnqueClosedFile(std::move(key));
    }
    else
    {
        used_local_space_ -= std::min(used_local_space_, manifest_size);
    }
    return res < 0 ? ToKvError(res) : KvError::NoError;
}

std::pair<ManifestFilePtr, KvError> CloudStoreMgr::OpenPromotedManifest(
    const TableIdent &tbl_id)
{
    auto [manifest, err] = IouringMgr::GetManifest(tbl_id);
    if (err == KvError::NotFound)
    {
        // The file cleaner was faster. The partition exists all the same.
        err = KvError::TryAgain;
    }
    return {std::move(manifest), err};
}

KvError CloudStoreMgr::DropLocalManifest(const TableIdent &tbl_id)
{
    // 1. Delete local manifest file. Copies of earlier terms' manifests are
    // never opened (GetManifest asks the cloud), and the cache evicts them.
    const std::string manifest_name =
        BranchManifestFileName(GetActiveBranch(), ProcessTerm());
    KvError err = UnlinkManifests(tbl_id, {&manifest_name, 1});
    if (err != KvError::NoError)
    {
        return err;
    }

    // 2. Remove from FileCleaner's closed-file tracking.
    if (DequeClosedFile(FileKey(tbl_id, manifest_name)))
    {
        const size_t manifest_size = options_->manifest_limit;
        used_local_space_ = used_local_space_ > manifest_size
                                ? used_local_space_ - manifest_size
                                : 0;
    }

    return KvError::NoError;
}

void CloudStoreMgr::CollectPartitions(
    std::unordered_set<TableIdent> &partitions) const
{
    IouringMgr::CollectPartitions(partitions);
    for (const auto &[tbl_id, _] : closed_file_counts_)
    {
        partitions.insert(tbl_id);
    }
    for (const auto &[tbl_id, mapping] : branch_file_mapping_)
    {
        if (!mapping.empty())
        {
            partitions.insert(tbl_id);
        }
    }
}

KvError CloudStoreMgr::DropClosedFile(const FileKey &key)
{
    WaitForEvictingKey(key);
    if (!closed_files_.contains(key))
    {
        return KvError::NoError;
    }
    // While the key is being evicted, a task that opens the file waits, and
    // then downloads it again.
    [[maybe_unused]] const bool started = StartEvictingKey(key);
    assert(started);
    fs::path path =
        key.tbl_id_.StorePath(options_->store_path, options_->store_path_lut);
    path /= key.filename_;
    const KvError err = DeleteFiles({path.string()});
    if (err == KvError::NoError || err == KvError::NotFound)
    {
        auto it = closed_files_.find(key);
        CHECK(it != closed_files_.end());
        it->second.Deque();
        closed_files_.erase(it);
        DecrementClosedFileCount(key.tbl_id_);
        pending_gc_cleanup_.erase(key);
        used_local_space_ -=
            std::min(used_local_space_, EstimateFileSize(key.filename_));
    }
    FinishEvictingKey(key);
    return err == KvError::NotFound ? KvError::NoError : err;
}

KvError CloudStoreMgr::DropGrowingFiles(const TableIdent &tbl_id)
{
    struct GrowingFile
    {
        TypedFileId file_id_;
        std::string branch_name_;
        uint64_t term_{0};
    };
    // Copied out first: the ranges may change while this task waits below.
    std::vector<GrowingFile> files;
    const BranchFileMapping &mapping = GetBranchFileMapping(tbl_id);
    if (mapping.empty())
    {
        return KvError::NoError;
    }
    for (const TypedFileId file_id :
         {DataFileKey(mapping.back().max_file_id_),
          SegmentFileKey(mapping.back().max_segment_file_id_),
          ValueFileKey(mapping.back().max_value_file_id_)})
    {
        GrowingFile file{file_id};
        if (GetBranchNameAndTerm(
                tbl_id, file_id, file.branch_name_, file.term_))
        {
            files.push_back(std::move(file));
        }
    }

    KvError first_err = KvError::NoError;
    for (const GrowingFile &file : files)
    {
        KvError err = KvError::NoError;
        LruFD::Ref fd = GetOpenedFD(tbl_id, file.file_id_);
        if (fd != nullptr && fd.Get()->term_ == file.term_ &&
            fd.Get()->branch_name_ == file.branch_name_)
        {
            err = CloseFile(std::move(fd));
        }
        if (err == KvError::NoError)
        {
            err = DropClosedFile(FileKey(
                tbl_id,
                TypedFileName(file.file_id_, file.branch_name_, file.term_)));
        }
        if (err != KvError::NoError)
        {
            LOG(ERROR) << "Failed to drop the local copy of file "
                       << file.file_id_.ToString() << " of " << tbl_id << ": "
                       << ErrorString(err);
            if (first_err == KvError::NoError)
            {
                first_err = err;
            }
        }
    }
    return first_err;
}

KvError CloudStoreMgr::RefreshGrowingFile(const TableIdent &tbl_id,
                                          TypedFileId file_id,
                                          std::string_view branch_name,
                                          uint64_t term,
                                          uint64_t offset)
{
    const FileKey key(tbl_id, TypedFileName(file_id, branch_name, term));
    WaitForEvictingKey(key);
    // Waits for a task that is opening the file, which may be downloading it.
    LruFD::Ref opened = GetOpenedFD(tbl_id, file_id);
    const bool is_open = opened != nullptr && opened.Get()->term_ == term &&
                         opened.Get()->branch_name_ == branch_name;
    if (!is_open && !closed_files_.contains(key))
    {
        return KvError::NoError;
    }
    opened = nullptr;
    // Hold the file open during the download, which moves it away for a
    // moment: a task that needs it then shares this handle.
    auto [fd, err] = OpenFD(tbl_id, file_id, true, branch_name, term);
    CHECK_KV_ERR(err);
    return DownloadFile(tbl_id, file_id, branch_name, term, true, offset);
}

std::pair<bool, KvError> CloudStoreMgr::ShouldPrewarm(const PrewarmFile &file,
                                                      TypedFileId file_id)
{
    auto decide = [&](const BranchFileMapping &mapping)
    {
        std::string branch_name;
        uint64_t term = 0;
        return IsCompleteFile(mapping, file_id) &&
               ::eloqstore::GetBranchNameAndTerm(
                   mapping, file_id, branch_name, term) &&
               branch_name == file.branch_name && term == file.term;
    };

    // A file that the loaded manifest does not refer to yet must not enter the
    // cache: after a restart, only the last cached file of a term is taken for
    // a growing one (RestoreFilesForTable).
    const BranchFileMapping &loaded = GetBranchFileMapping(file.tbl_id);
    if (!loaded.empty())
    {
        return {decide(loaded), KvError::NoError};
    }
    auto it = prewarm_file_ranges_.find(file.tbl_id);
    if (it == prewarm_file_ranges_.end())
    {
        BranchFileMapping mapping;
        auto [term, err] = FindNewestManifestTerm(file.tbl_id);
        if (err == KvError::NoError)
        {
            DirectIoBuffer buffer;
            err = DownloadManifestToBuffer(file.tbl_id, term, buffer);
            if (err == KvError::NoError)
            {
                BufferManifest manifest(buffer.view());
                Replayer replayer(options_);
                err = replayer.Replay(&manifest);
                RecycleBuffer(std::move(buffer));
                mapping = std::move(replayer.branch_metadata_.file_ranges);
            }
        }
        if (err != KvError::NoError && err != KvError::NotFound)
        {
            return {false, err};
        }
        it = prewarm_file_ranges_
                 .insert_or_assign(file.tbl_id, std::move(mapping))
                 .first;
    }
    return {decide(it->second), KvError::NoError};
}

KvError CloudStoreMgr::DropManifest(const TableIdent &tbl_id)
{
    KvError err = DropLocalManifest(tbl_id);
    if (err != KvError::NoError)
    {
        return err;
    }

    // Delete the manifests from cloud object storage. Only the partition
    // owner's Drop path may reach this; reopen / snapshot-install paths go
    // through DropLocalManifest and must never delete the cloud object they
    // are adopting state from.
    std::vector<std::string> suffixes;
    err = ListCloudManifests(tbl_id, suffixes);
    CHECK_KV_ERR(err);
    KvTask *current_task = ThdTask();
    for (const std::string &suffix : suffixes)
    {
        if (!IsDroppedManifest(suffix))
        {
            continue;
        }
        ObjectStore::DeleteTask delete_task(tbl_id.ToString() + "/" +
                                            FileNameManifest +
                                            FileNameSeparator + suffix);
        delete_task.SetKvTask(current_task);
        AcquireCloudSlot(current_task);
        GetObjectStore().SubmitTask(&delete_task, shard);
        current_task->WaitIo();
        if (delete_task.error_ != KvError::NoError &&
            delete_task.error_ != KvError::NotFound)
        {
            LOG(ERROR) << "DropManifest: failed to delete cloud manifest "
                       << delete_task.remote_path_ << ": "
                       << ErrorString(delete_task.error_);
            return delete_task.error_;
        }
    }

    return KvError::NoError;
}

KvError CloudStoreMgr::CreateArchive(const TableIdent &tbl_id,
                                     std::string_view branch_name,
                                     uint64_t term,
                                     std::string_view snapshot,
                                     std::string_view tag)
{
    FileKey key(tbl_id, BranchArchiveName(branch_name, term, tag));
    bool dequed = DequeClosedFile(key);
    if (dequed)
    {
        LOG(WARNING) << "CreateArchive found existing archive in closed cache, "
                        "table="
                     << tbl_id << " filename=" << key.filename_;
    }
    if (!dequed)
    {
        int res = ReserveCacheSpace(options_->manifest_limit);
        if (res < 0)
        {
            return ToKvError(res);
        }
    }

    auto [dir_fd, err] =
        OpenOrCreateFD(tbl_id, LruFD::kDirectory, false, true, "", 0);
    if (err != KvError::NoError)
    {
        if (dequed)
        {
            EnqueClosedFile(key);
        }
        return err;
    }
    int res = WriteSnapshot(std::move(dir_fd), key.filename_, snapshot);
    if (res < 0)
    {
        if (dequed)
        {
            EnqueClosedFile(std::move(key));
        }
        return ToKvError(res);
    }

    err = UploadFile(tbl_id, key.filename_, nullptr, snapshot);
    IouringMgr::CloseDirect(res);
    if (!dequed)
    {
        used_local_space_ += options_->manifest_limit;
    }
    EnqueClosedFile(std::move(key));
    return err;
}

KvError CloudStoreMgr::DeleteArchive(const TableIdent &tbl_id,
                                     std::string_view branch_name,
                                     uint64_t term,
                                     std::string_view tag)
{
    if (term == std::numeric_limits<uint64_t>::max())
    {
        term = ProcessTerm();
    }
    const std::string name = BranchArchiveName(branch_name, term, tag);
    auto [dir_fd, open_err] = OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
    CHECK_KV_ERR(open_err);
    const int local_unlink_res = UnlinkAt(dir_fd.FdPair(), name.c_str(), false);
    if (local_unlink_res < 0 && local_unlink_res != -ENOENT)
    {
        return ToKvError(local_unlink_res);
    }

    KvTask *current_task = ThdTask();
    ObjectStore::DeleteTask delete_task(tbl_id.ToString() + "/" + name);
    delete_task.SetKvTask(current_task);
    AcquireCloudSlot(current_task);
    obj_store_.SubmitTask(&delete_task, shard);
    current_task->WaitIo();
    if (delete_task.error_ == KvError::NotFound)
    {
        return KvError::NoError;
    }
    return delete_task.error_;
}

KvError CloudStoreMgr::WriteBranchManifest(const TableIdent &tbl_id,
                                           std::string_view branch_name,
                                           uint64_t term,
                                           std::string_view snapshot)
{
    auto [dir_fd, err] = OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
    CHECK_KV_ERR(err);

    // Generate branch manifest filename: manifest_<branch_name>_<term>
    const std::string name = BranchManifestFileName(branch_name, term);

    int res = WriteSnapshot(std::move(dir_fd), name, snapshot);
    if (res < 0)
    {
        return ToKvError(res);
    }
    err = UploadFile(tbl_id, name, nullptr, snapshot);
    IouringMgr::CloseDirect(res);
    return err;
}

KvError CloudStoreMgr::DeleteBranchFiles(const TableIdent &tbl_id,
                                         std::string_view branch_name,
                                         uint64_t /* term (unused) */)
{
    std::string normalized_branch = NormalizeBranchName(branch_name);
    std::string current_term_filename =
        CurrentTermFileNameForBranchAndPartitionGroup(branch_name,
                                                      ThdDsShard());

    // Helper lambda: list all cloud objects under a given prefix and append
    // matching paths to paths_to_delete.  The full object path stored in
    // paths_to_delete is: prefix + returned_suffix (ParseListObjectsResponse
    // strips the prefix from every returned key so we reconstruct it here).
    std::vector<std::string> paths_to_delete;

    auto list_and_collect =
        [&](const std::string &prefix,
            std::function<bool(const std::string &suffix)> predicate)
    {
        std::string continuation_token;
        KvTask *list_task_owner = ThdTask();
        do
        {
            ObjectStore::ListTask list_task(prefix);
            list_task.SetContinuationToken(continuation_token);
            list_task.SetRecursive(true);
            list_task.SetKvTask(list_task_owner);
            AcquireCloudSlot(list_task_owner);
            obj_store_.SubmitTask(&list_task, shard);
            list_task_owner->WaitIo();

            if (list_task.error_ != KvError::NoError)
            {
                LOG(WARNING) << "DeleteBranchFiles: list failed for prefix "
                             << prefix << ": " << ErrorString(list_task.error_);
                break;
            }

            std::vector<std::string> batch_files;
            std::string next_token;
            if (!obj_store_.ParseListObjectsResponse(
                    list_task.response_data_.view(),
                    list_task.json_data_,
                    &batch_files,
                    nullptr,
                    &next_token))
            {
                LOG(WARNING) << "DeleteBranchFiles: parse list response failed "
                             << "for prefix " << prefix;
                break;
            }

            for (const std::string &suffix : batch_files)
            {
                if (predicate(suffix))
                {
                    paths_to_delete.push_back(prefix + suffix);
                }
            }

            continuation_token = std::move(next_token);
        } while (!continuation_token.empty());
    };

    // 1. Collect all manifest_<branch>_<term> objects by listing with the
    //    exact branch-specific prefix.  This is reliable regardless of whether
    //    CURRENT_TERM.<branch> is up-to-date, and handles term gaps correctly.
    {
        // Prefix covers exactly "manifest_<branch>_" — no other branch can
        // share this prefix because branch names are unique and normalized.
        std::string manifest_prefix =
            tbl_id.ToString() + "/" + std::string(FileNameManifest) +
            std::string(1, FileNameSeparator) + normalized_branch +
            std::string(1, FileNameSeparator);
        list_and_collect(manifest_prefix,
                         [](const std::string &) { return true; });
    }

    // 2. Always include CURRENT_TERM_<branch>_<pg_id> at store root (may or
    //    may not exist; the delete task is idempotent — NotFound is silently
    //    ignored by the object store delete path).
    paths_to_delete.push_back(current_term_filename);

    // 3. Collect all data_<file_id>_<branch>_<term> objects by listing the
    //    "data_" prefix and filtering for the branch marker "_<branch>_".
    {
        std::string branch_marker = std::string(1, FileNameSeparator) +
                                    normalized_branch +
                                    std::string(1, FileNameSeparator);
        std::string data_prefix = tbl_id.ToString() + "/" +
                                  std::string(FileNameData) +
                                  std::string(1, FileNameSeparator);
        list_and_collect(
            data_prefix,
            [&](const std::string &suffix)
            { return suffix.find(branch_marker) != std::string::npos; });
        // 4. The same for the branch's value files,
        //    value_<file_id>_<branch>_<term> (separated layout).
        std::string value_prefix = tbl_id.ToString() + "/" +
                                   std::string(FileNameValue) +
                                   std::string(1, FileNameSeparator);
        list_and_collect(
            value_prefix,
            [&](const std::string &suffix)
            { return suffix.find(branch_marker) != std::string::npos; });
        // 5. And for the parts of its key log, keylog_<number>_<branch>_<term>.
        std::string key_log_prefix = tbl_id.ToString() + "/" +
                                     std::string(FileNameKeyLog) +
                                     std::string(1, FileNameSeparator);
        list_and_collect(
            key_log_prefix,
            [&](const std::string &suffix)
            { return suffix.find(branch_marker) != std::string::npos; });
    }

    KvTask *current_task = ThdTask();
    std::vector<ObjectStore::DeleteTask> delete_tasks;
    delete_tasks.reserve(paths_to_delete.size());

    for (const std::string &path : paths_to_delete)
    {
        delete_tasks.emplace_back(path);
        delete_tasks.back().SetKvTask(current_task);
        AcquireCloudSlot(current_task);
        obj_store_.SubmitTask(&delete_tasks.back(), shard);
        current_task->WaitIo();
    }

    // Check for cloud delete failures.
    KvError cloud_err = KvError::NoError;
    for (const auto &task : delete_tasks)
    {
        if (task.error_ != KvError::NoError)
        {
            LOG(ERROR) << "DeleteBranchFiles: failed to delete cloud object "
                       << task.remote_path_ << ": " << ErrorString(task.error_);
            if (cloud_err == KvError::NoError)
            {
                cloud_err = task.error_;
            }
        }
    }

    // Clean up local cache files for this branch so they don't linger until
    // space-pressure eviction.  IouringMgr::DeleteBranchFiles silently
    // ignores ENOENT, so it is safe to call even if nothing was cached.
    KvError local_err = IouringMgr::DeleteBranchFiles(tbl_id, branch_name, 0);
    if (local_err != KvError::NoError)
    {
        LOG(WARNING) << "DeleteBranchFiles: failed to remove local cache files "
                     << "for branch " << branch_name << ": "
                     << static_cast<int>(local_err);
        // Non-fatal: stale local files will eventually be evicted by the LRU
        // cache.
    }

    return cloud_err;
}

KvError CloudStoreMgr::AbortWrite(const TableIdent &tbl_id)
{
    // First abort the base I/O manager state (reset dirty flags, etc.)
    KvError err = IouringMgr::AbortWrite(tbl_id);
    CHECK_KV_ERR(err);
    return KvError::NoError;
}

int CloudStoreMgr::CreateFile(LruFD::Ref dir_fd,
                              TypedFileId file_id,
                              std::string_view branch_name,
                              uint64_t term)
{
    size_t size = EstimateFileSize(file_id);
    int res = ReserveCacheSpace(size);
    if (res < 0)
    {
        return res;
    }
    res = IouringMgr::CreateFile(std::move(dir_fd), file_id, branch_name, term);
    if (res >= 0)
    {
        used_local_space_ += size;
    }
    return res;
}

int CloudStoreMgr::OpenFile(const TableIdent &tbl_id,
                            TypedFileId file_id,
                            uint64_t flags,
                            uint64_t mode,
                            std::string_view branch_name,
                            uint64_t term,
                            bool skip_cloud_lookup)
{
    std::string filename;
    if (file_id == LruFD::kManifest)
    {
        filename = BranchManifestFileName(branch_name, term);
    }
    else
    {
        filename = TypedFileName(file_id, branch_name, term);
    }
    FileKey key{tbl_id, filename};
    pending_gc_cleanup_.erase(key);
    if (DequeClosedFile(key))
    {
        // Try to open the file cached locally.
        int res = IouringMgr::OpenFile(
            tbl_id, file_id, flags, mode, branch_name, term);
        if (res < 0 && res != -ENOENT)
        {
            EnqueClosedFile(std::move(key));
        }
        return res;
    }

    if (skip_cloud_lookup)
    {
        return -ENOENT;
    }

    // File not exists locally, try to download it from cloud.
    size_t size = EstimateFileSize(file_id);
    int res = ReserveCacheSpace(size);
    if (res < 0)
    {
        return res;
    }
    KvError err = DownloadFile(tbl_id, file_id, branch_name, term, false);
    switch (err)
    {
    case KvError::NoError:
        used_local_space_ += size;
        break;
    case KvError::NotFound:
        return -ENOENT;
    case KvError::OutOfSpace:
        return -ENOSPC;
    case KvError::TryAgain:
        return -EAGAIN;
    default:
        return -EIO;
    }

    // Try to open the successfully downloaded file.
    res = IouringMgr::OpenFile(tbl_id, file_id, flags, mode, branch_name, term);
    if (res < 0 && res != -ENOENT)
    {
        EnqueClosedFile(std::move(key));
    }
    return res;
}

KvError CloudStoreMgr::SyncFile(LruFD::Ref fd)
{
    TypedFileId file_id = fd.Get()->file_id_;
    KvError err = KvError::NoError;
    if (!(file_id == LruFD::kDirectory))
    {
        const TableIdent &tbl_id = *fd.Get()->tbl_->tbl_id_;
        uint64_t term = fd.Get()->term_;
        std::string filename;
        if (file_id == LruFD::kManifest)
        {
            // Use branch-aware manifest filename for both local read and cloud
            // upload key, consistent with SwitchManifest. The term is the
            // fd's, as for data files: an fd eviction syncs here from a task
            // that may work for another data store shard, whose term
            // ProcessTerm() would give.
            filename = BranchManifestFileName(GetActiveBranch(), term);
        }
        else
        {
            std::string_view branch = fd.Get()->branch_name_;
            filename = TypedFileName(file_id, branch, term);
            DLOG(INFO) << "SyncFile data, tbl=" << tbl_id
                       << " file_id=" << file_id.ToString()
                       << " fd_branch=" << branch << " fd_term=" << term
                       << " filename=" << filename
                       << " reg_idx=" << fd.Get()->reg_idx_;
        }
        err = UploadFile(
            tbl_id, filename, CurrentWriteTask(), {}, true, fd.FdPair());
        if (file_id == LruFD::kManifest)
        {
            // For manifest files, retry until success or error that
            // means manifest is not uploaded (insufficient storage).
            // Manifests are critical and must be uploaded eventually.
            while (err != KvError::NoError &&
                   err != KvError::OssInsufficientStorage)
            {
                LOG(WARNING) << "Manifest upload failed with "
                             << ErrorString(err) << ", retrying.";
                err = UploadFile(tbl_id,
                                 filename,
                                 CurrentWriteTask(),
                                 {},
                                 true,
                                 fd.FdPair());
            }
        }
        if (err == KvError::NoError)
        {
            fd.Get()->dirty_ = false;
        }
        else
        {
            LOG(ERROR) << "Failed to upload file " << filename << ": "
                       << ErrorString(err);
        }
        return err;
    }
    return err;
}

KvError CloudStoreMgr::SyncFiles(const TableIdent &tbl_id,
                                 std::span<LruFD::Ref> fds)
{
    // Test seam: lets a test force a write task to abort at the flush step
    // (after it has allocated files and advanced the branch high-water) without
    // crashing the process, to exercise WriteTask::Abort's rollback.
    TEST_FAIL_POINT_RETURN("SyncFiles", KvError::Corrupted);

    // The "at most one dirty data file per write task" invariant only holds
    // when the write-buffer pool is active. With the pool, AppendWritePage
    // seals each completed data file (uploads it and clears its dirty flag, see
    // OnDataFileSealed) as the write crosses into the next file, so only the
    // tail file is left dirty here. Without the pool (HasWriteBufferPool() ==
    // false) writes take the direct path with no per-file sealing, so a single
    // write task that legitimately spans several data files -- e.g. a large
    // overflow value -- leaves all of them dirty, and they are all uploaded
    // together below. Only enforce the guard when the sealing path is in
    // effect; firing it otherwise turns a valid large-value write into a
    // spurious Corrupted/abort.
    if (options_->data_append_mode && HasWriteBufferPool() &&
        CurrentWriteTask() != nullptr)
    {
        // The same holds for each append stream by itself: a separated
        // partition's task leaves at most one dirty data file and one dirty
        // value file, the two tails.
        size_t dirty_data_files = 0;
        size_t dirty_value_files = 0;
        for (LruFD::Ref fd : fds)
        {
            TypedFileId file_id = fd.Get()->file_id_;
            if (file_id.IsDataFile())
            {
                ++dirty_data_files;
            }
            else if (file_id.IsValueFile())
            {
                ++dirty_value_files;
            }
        }
        if (dirty_data_files > 1 || dirty_value_files > 1)
        {
            LOG(ERROR) << "SyncFiles found more than one dirty file of a "
                          "stream in a single write task, table="
                       << tbl_id << " dirty_data_files=" << dirty_data_files
                       << " dirty_value_files=" << dirty_value_files;
            return KvError::Corrupted;
        }
    }

    std::vector<std::pair<std::string, FdIdx>> files;
    for (LruFD::Ref fd : fds)
    {
        TypedFileId file_id = fd.Get()->file_id_;
        if (!(file_id == LruFD::kDirectory))
        {
            uint64_t term = fd.Get()->term_;
            std::string filename;
            if (file_id == LruFD::kManifest)
            {
                // The fd's term, as in SyncFile.
                filename = BranchManifestFileName(GetActiveBranch(), term);
            }
            else
            {
                std::string_view branch = fd.Get()->branch_name_;
                filename = TypedFileName(file_id, branch, term);
            }
            files.emplace_back(std::move(filename), fd.FdPair());
        }
    }
    KvError err = UploadFiles(tbl_id, std::move(files));
    if (err != KvError::NoError)
    {
        return err;
    }

    for (LruFD::Ref &fd_ref : fds)
    {
        if (auto *fd = fd_ref.Get())
        {
            fd->dirty_ = false;
        }
    }

    return KvError::NoError;
}

KvError CloudStoreMgr::CloseFile(LruFD::Ref fd)
{
    TypedFileId file_id = fd.Get()->file_id_;
    std::optional<FileKey> file_key;

    if (file_id != LruFD::kDirectory)
    {
        file_key.emplace(BuildFileKey(*fd.Get()));
    }

    KvError err = IouringMgr::CloseFile(fd);
    CHECK_KV_ERR(err);
    if (file_key.has_value())
    {
        RegisterClosedFileAndTryGc(std::move(*file_key));
    }
    return KvError::NoError;
}

FileKey CloudStoreMgr::BuildFileKey(const LruFD &fd) const
{
    std::string filename;
    if (fd.file_id_ == LruFD::kManifest)
    {
        filename = BranchManifestFileName(fd.branch_name_, fd.term_);
    }
    else
    {
        filename = TypedFileName(fd.file_id_, fd.branch_name_, fd.term_);
    }
    return FileKey(*fd.tbl_->tbl_id_, std::move(filename));
}

void CloudStoreMgr::RegisterClosedFileAndTryGc(FileKey key)
{
    bool pending_gc_cleanup = pending_gc_cleanup_.contains(key);
    EnqueClosedFile(std::move(key));
    if (pending_gc_cleanup && file_cleaner_.status_ == TaskStatus::Idle)
    {
        file_cleaner_.Resume();
    }
}

size_t CloudStoreMgr::EstimateFileSize(TypedFileId file_id) const
{
    if (file_id == LruFD::kManifest)
    {
        return options_->manifest_limit;
    }
    else if (file_id.IsSegmentFile())
    {
        return options_->SegmentFileSize();
    }
    else if (file_id.IsValueFile())
    {
        return options_->ValueFileSize();
    }
    else
    {
        assert(file_id.value_ < TypedFileId::kMinReserved);
        return options_->DataFileSize();
    }
}

size_t CloudStoreMgr::EstimateFileSize(std::string_view filename) const
{
    switch (filename.front())
    {
    case 'd':  // data_xxx
        return options_->DataFileSize();
    case 's':  // segment_xxx
        return options_->SegmentFileSize();
    case 'v':  // value_xxx
        return options_->ValueFileSize();
    case 'm':  // manifest or manifest_xxx
        return options_->manifest_limit;
    default:
        LOG(FATAL) << "Unknown file type: " << filename;
    }
    __builtin_unreachable();
}

FileKey CloudStoreMgr::EvictingPathKey(const TableIdent &tbl_id,
                                       TypedFileId file_id,
                                       std::string_view branch_name,
                                       uint64_t term) const
{
    if (file_id == LruFD::kDirectory)
    {
        return FileKey(tbl_id, std::string(kDirectoryEvictingPath));
    }
    if (file_id == LruFD::kManifest)
    {
        return FileKey(tbl_id, BranchManifestFileName(branch_name, term));
    }
    return FileKey(tbl_id, TypedFileName(file_id, branch_name, term));
}

void CloudStoreMgr::WaitForEvictingPath(const TableIdent &tbl_id,
                                        TypedFileId file_id,
                                        std::string_view branch_name,
                                        uint64_t term)
{
    // Fast path: if no eviction is in flight, skip the FileKey construction
    // (which builds a filename string and hits the heap). The foreground
    // open path goes through here on every OpenOrCreateFD.
    if (evicting_paths_.empty())
    {
        return;
    }
    WaitForEvictingKey(EvictingPathKey(tbl_id, file_id, branch_name, term));
}

bool CloudStoreMgr::StartEvictingPath(const TableIdent &tbl_id,
                                      TypedFileId file_id,
                                      std::string_view branch_name,
                                      uint64_t term)
{
    return StartEvictingKey(
        EvictingPathKey(tbl_id, file_id, branch_name, term));
}

void CloudStoreMgr::FinishEvictingPath(const TableIdent &tbl_id,
                                       TypedFileId file_id,
                                       std::string_view branch_name,
                                       uint64_t term)
{
    FinishEvictingKey(EvictingPathKey(tbl_id, file_id, branch_name, term));
}

void CloudStoreMgr::WaitForEvictingKey(const FileKey &key)
{
    auto it = evicting_paths_.find(key);
    while (it != evicting_paths_.end())
    {
        it->second.waiting_.Wait(ThdTask());
        it = evicting_paths_.find(key);
    }
}

bool CloudStoreMgr::StartEvictingKey(FileKey key)
{
    auto [it, inserted] = evicting_paths_.try_emplace(std::move(key));
    return inserted;
}

void CloudStoreMgr::FinishEvictingKey(const FileKey &key)
{
    auto it = evicting_paths_.find(key);
    if (it == evicting_paths_.end())
    {
        return;
    }
    it->second.waiting_.WakeAll();
    evicting_paths_.erase(it);
}

bool CloudStoreMgr::IsEvictingKey(const FileKey &key) const
{
    return evicting_paths_.contains(key);
}

void CloudStoreMgr::InitBackgroundJob()
{
    IouringMgr::InitBackgroundJob();
    shard->running_ = &file_cleaner_;
    file_cleaner_.coro_ = boost::context::callcc(
        [this](continuation &&sink)
        {
            shard->main_ = std::move(sink);
            file_cleaner_.Run();
            return std::move(shard->main_);
        });
    if (options_->prewarm_cloud_cache)
    {
        for (auto &prewarmer : prewarmers_)
        {
            shard->running_ = prewarmer.get();
            prewarmer->coro_ = boost::context::callcc(
                [this, prewarmer_ptr = prewarmer.get()](continuation &&sink)
                {
                    shard->main_ = std::move(sink);
                    prewarmer_ptr->Run();
                    return std::move(shard->main_);
                });
        }
    }
}

bool CloudStoreMgr::DequeClosedFile(const FileKey &key)
{
    WaitForEvictingKey(key);
    pending_gc_cleanup_.erase(key);
    auto it = closed_files_.find(key);
    if (it == closed_files_.end())
    {
        return false;
    }
    CachedFile *local_file = &it->second;
    local_file->Deque();
    DecrementClosedFileCount(key.tbl_id_);
    closed_files_.erase(it);
    return true;
}

void CloudStoreMgr::EnqueClosedFile(FileKey key)
{
    assert(key.tbl_id_.IsValid());
    auto [it, ok] = closed_files_.try_emplace(std::move(key));
    assert(ok);
    it->second.key_ = &it->first;
    IncrementClosedFileCount(it->first.tbl_id_);
    lru_file_head_.EnqueNext(&it->second);
}

void CloudStoreMgr::IncrementClosedFileCount(const TableIdent &tbl_id)
{
    closed_file_counts_[tbl_id]++;
}

void CloudStoreMgr::DecrementClosedFileCount(const TableIdent &tbl_id)
{
    auto it = closed_file_counts_.find(tbl_id);
    CHECK(it != closed_file_counts_.end());
    CHECK_GT(it->second, 0U);
    if (--it->second == 0)
    {
        closed_file_counts_.erase(it);
    }
}

bool CloudStoreMgr::HasTrackedLocalFiles(const TableIdent &tbl_id) const
{
    if (closed_file_counts_.contains(tbl_id))
    {
        return true;
    }

    auto it = tables_.find(tbl_id);
    if (it == tables_.end())
    {
        return false;
    }

    const auto &fds = it->second.fds_;
    CHECK(!fds.empty()) << "tables_ contains empty PartitionFiles for table "
                        << tbl_id;
    if (fds.size() > 1)
    {
        return true;
    }

    return fds.begin()->first != LruFD::kDirectory;
}

bool CloudStoreMgr::HasEvictableFile() const
{
    return lru_file_tail_.prev_ != &lru_file_head_;
}

int CloudStoreMgr::ReserveCacheSpace(size_t size)
{
    KvTask *current_task = ThdTask();
    while (used_local_space_ + size > shard_local_space_limit_)
    {
        if (!HasEvictableFile())
        {
            LOG(WARNING) << "Cannot reserve " << size
                         << " bytes: used=" << used_local_space_
                         << " limit=" << shard_local_space_limit_
                         << " open_fds=" << lru_fd_count_ << "/" << fd_limit_
                         << " closed_files=" << closed_files_.size()
                         << " no evictable files" << " task=" << current_task;
            return -ENOSPC;
        }

        if (file_cleaner_.status_ == TaskStatus::Idle)
        {
            // Wake up file cleaner to evict files.
            file_cleaner_.Resume();
        }
        // This task will be woken up by file cleaner.
        file_cleaner_.requesting_.Wait(ThdTask());
    }
    return 0;
}

KvError CloudStoreMgr::DownloadFile(const TableIdent &tbl_id,
                                    TypedFileId file_id,
                                    std::string_view branch_name,
                                    uint64_t term,
                                    bool download_to_exist,
                                    uint64_t offset)
{
    KvTask *current_task = ThdTask();
    std::string filename;
    if (file_id == LruFD::kManifest)
    {
        filename = BranchManifestFileName(branch_name, term);
    }
    else
    {
        filename = TypedFileName(file_id, branch_name, term);
    }

    ObjectStore::DownloadTask download_task(&tbl_id, filename);

    // Set KvTask pointer and initialize inflight_io_
    download_task.SetKvTask(current_task);
    download_task.response_data_ = AcquireCloudBuffer(current_task);

    if (file_id == LruFD::kManifest || download_to_exist)
    {
        KvError slot_err = AcquireLoadSlot(current_task);
        if (slot_err != KvError::NoError)
        {
            ReleaseCloudBuffer(std::move(download_task.response_data_));
            return slot_err;
        }
    }
    else
    {
        AcquireCloudSlot(current_task);
    }
    obj_store_.SubmitTask(&download_task, shard);
    current_task->WaitIo();

    if (download_task.error_ != KvError::NoError)
    {
        ReleaseCloudBuffer(std::move(download_task.response_data_));
        return download_task.error_;
    }

    auto [dir_fd, dir_err] =
        OpenOrCreateFD(tbl_id, LruFD::kDirectory, false, true, "", 0);
    if (dir_err != KvError::NoError)
    {
        ReleaseCloudBuffer(std::move(download_task.response_data_));
        return dir_err;
    }

    std::string tmp_filename = filename + ".tmp";

    if (download_to_exist)
    {
        // Rename the existing file away before overwriting, so readers see
        // either the old complete file or the new complete file (never a
        // partial write).  ENOENT is fine — the file may not exist yet.
        int res =
            Rename(dir_fd.FdPair(), filename.c_str(), tmp_filename.c_str());
        if (res != 0 && res != -ENOENT)
        {
            ReleaseCloudBuffer(std::move(download_task.response_data_));
            return ToKvError(res);
        }
    }

    uint64_t flags = O_WRONLY | O_CREAT | O_DIRECT | O_NOATIME;
    KvError err = WriteFile(
        tbl_id, tmp_filename, download_task.response_data_, flags, offset);
    ReleaseCloudBuffer(std::move(download_task.response_data_));
    CHECK_KV_ERR(err);

    int res = Rename(dir_fd.FdPair(), tmp_filename.c_str(), filename.c_str());
    if (res < 0)
    {
        return ToKvError(res);
    }

    return KvError::NoError;
}

StandbyStoreMgr::StandbyStoreMgr(const KvOptions *opts, uint32_t fd_limit)
    : IouringMgr(opts, fd_limit)
{
    CHECK(opts != nullptr);
    const std::string &addr = opts->standby_master_addr;
    if (addr.empty())
        return;
    remote_addr_ = addr;
    LOG(INFO) << "StandbyStoreMgr replicating from " << remote_addr_;
}

void StandbyStoreMgr::Stop()
{
    if (!IsStoreStopping())
    {
        WaitForStandbyTasksToDrain();
    }
}

void StandbyStoreMgr::WaitForStandbyTasksToDrain()
{
    while (inflight_standby_tasks_.load(std::memory_order_acquire) > 0)
    {
#ifdef ELOQ_MODULE_ENABLED
        constexpr uint64_t kPollIntervalUs = 5000;
        bthread_usleep(kPollIntervalUs);
#else
        constexpr auto kPollInterval = std::chrono::milliseconds(5);
        std::this_thread::sleep_for(kPollInterval);
#endif
    }
}

std::pair<ManifestFilePtr, KvError> StandbyStoreMgr::OpenManifest(
    const TableIdent &tbl_id)
{
    const fs::path path =
        tbl_id.StorePath(options_->store_path, options_->store_path_lut) /
        BranchManifestFileName(GetActiveBranch(), ProcessTerm());
    // The manifest is opened by name, and its size is read by name afterwards.
    // InstallCheckpoint can put another file there in between.
    while (true)
    {
        struct stat before = {};
        struct stat after = {};
        const bool existed = stat(path.c_str(), &before) == 0;
        auto result = IouringMgr::GetManifest(tbl_id);
        const bool exists = stat(path.c_str(), &after) == 0;
        if (existed == exists && before.st_ino == after.st_ino)
        {
            return result;
        }
    }
}

std::pair<ManifestFilePtr, KvError> StandbyStoreMgr::GetManifest(
    const TableIdent &tbl_id)
{
    auto [manifest, err] = OpenManifest(tbl_id);
    if (err != KvError::NotFound)
    {
        if (err != KvError::NoError)
        {
            DLOG(INFO) << "StandbyStoreMgr::GetManifest direct load failed for "
                       << tbl_id << ", process_term=" << ProcessTerm()
                       << ", err=" << ErrorString(err);
        }
        return {std::move(manifest), err};
    }
    StandbyService *standby_service = shard->store_->GetStandbyService();
    if (standby_service == nullptr)
    {
        return {nullptr, KvError::InvalidArgs};
    }
    KvTask *current_task = ThdTask();
    if (current_task == nullptr)
    {
        return {nullptr, KvError::InvalidArgs};
    }

    const uint64_t target_term = ProcessTerm();
    uint64_t source_term = 0;
    KvError prep_err = standby_service->PrepareLocalManifest(
        tbl_id, target_term, &source_term);
    if (prep_err != KvError::NoError)
    {
        return {nullptr, prep_err};
    }
    current_task->WaitIo();
    prep_err = static_cast<KvError>(current_task->io_res_);
    if (prep_err != KvError::NoError)
    {
        return {nullptr, prep_err};
    }
    DLOG(INFO) << "StandbyStoreMgr::GetManifest fallback prepared manifest_"
               << target_term << " from source term " << source_term << " for "
               << tbl_id;
    return OpenManifest(tbl_id);
}

std::string StandbyStoreMgr::BuildRemoteFilePath(
    const TableIdent &tbl_id, std::string_view filename) const
{
    size_t remote_path_idx =
        tbl_id.StorePathIndex(options_->standby_master_store_paths.size(),
                              options_->standby_master_store_path_lut);
    CHECK_LT(remote_path_idx, options_->standby_master_store_paths.size());
    std::string remote_path =
        options_->standby_master_store_paths[remote_path_idx];
    while (remote_path.size() > 1 && remote_path.back() == '/')
    {
        remote_path.pop_back();
    }
    if (!remote_path.empty() && remote_path.back() != '/')
    {
        remote_path.push_back('/');
    }
    remote_path.append(tbl_id.ToString());
    remote_path.push_back('/');
    remote_path.append(filename);
    std::string remote;
    if (remote_addr_.empty() || remote_addr_ == "local")
    {
        remote = std::move(remote_path);
    }
    else
    {
        remote = remote_addr_;
        remote.push_back(':');
        remote.append(remote_path);
    }
    return remote;
}

int StandbyStoreMgr::RunRsync(const std::string &remote, const std::string &dst)
{
    constexpr auto kPollInterval = std::chrono::milliseconds(100);
    constexpr auto kRsyncTimeout = std::chrono::minutes(5);

    inflight_standby_tasks_.fetch_add(1, std::memory_order_acq_rel);
    struct InflightTaskGuard
    {
        std::atomic<size_t> *counter;
        ~InflightTaskGuard()
        {
            counter->fetch_sub(1, std::memory_order_acq_rel);
        }
    } guard{&inflight_standby_tasks_};

    char *const argv[] = {const_cast<char *>("rsync"),
                          const_cast<char *>("-a"),
                          const_cast<char *>("-z"),
                          const_cast<char *>("--inplace"),
                          const_cast<char *>(remote.c_str()),
                          const_cast<char *>(dst.c_str()),
                          nullptr};
    pid_t pid = 0;
    int rc = posix_spawnp(&pid, "rsync", nullptr, nullptr, argv, environ);
    if (rc != 0)
    {
        LOG(ERROR) << "posix_spawnp rsync failed: " << strerror(rc);
        return -1;
    }

    int status = 0;
    const auto deadline = std::chrono::steady_clock::now() + kRsyncTimeout;
    while (true)
    {
        int wp = waitpid(pid, &status, WNOHANG);
        if (wp == pid)
        {
            break;
        }
        if (wp < 0)
        {
            if (errno == EINTR)
            {
                continue;
            }
            LOG(ERROR) << "waitpid for rsync failed: " << strerror(errno);
            return -1;
        }

        if (std::chrono::steady_clock::now() >= deadline)
        {
            if (kill(pid, SIGKILL) < 0 && errno != ESRCH)
            {
                LOG(ERROR) << "failed to kill timed out rsync process: "
                           << strerror(errno);
            }
            while (waitpid(pid, &status, 0) < 0)
            {
                if (errno != EINTR)
                {
                    LOG(ERROR) << "waitpid after timed out rsync failed: "
                               << strerror(errno);
                    break;
                }
            }
            LOG(ERROR) << "rsync timed out after "
                       << std::chrono::duration_cast<std::chrono::milliseconds>(
                              kRsyncTimeout)
                              .count()
                       << "ms";
            return -1;
        }
        std::this_thread::sleep_for(kPollInterval);
    }
    if (WIFEXITED(status))
    {
        return WEXITSTATUS(status);
    }
    if (WIFSIGNALED(status))
    {
        return -WTERMSIG(status);
    }
    return -1;
}

std::pair<ManifestFilePtr, KvError> StandbyStoreMgr::RefreshManifest(
    const TableIdent &tbl_id)
{
    LruFD::Ref old_fd = GetOpenedFD(tbl_id, LruFD::kManifest);
    if (old_fd != nullptr)
    {
        CloseFile(std::move(old_fd));
    }

    fs::path table_dir =
        tbl_id.StorePath(options_->store_path, options_->store_path_lut);
    fs::path manifest_tmp = table_dir / kManifestTmp;
    if (!fs::exists(manifest_tmp))
    {
        LOG(ERROR) << "StandbyStoreMgr: manifest.tmp missing for " << tbl_id;
        return {nullptr, KvError::NotFound};
    }

    uint64_t term = ProcessTerm();
    std::string_view branch = GetActiveBranch();
    fs::path manifest_dst = table_dir / BranchManifestFileName(branch, term);
    auto [dir_fd, dir_err] = OpenFD(tbl_id, LruFD::kDirectory, false, "", 0);
    if (dir_err != KvError::NoError)
    {
        return {nullptr, dir_err};
    }
    int rename_res = Rename(
        dir_fd.FdPair(), kManifestTmp.data(), manifest_dst.filename().c_str());
    if (rename_res < 0)
    {
        LOG(ERROR) << "StandbyStoreMgr: rename manifest failed: "
                   << strerror(-rename_res);
        return {nullptr, ToKvError(rename_res)};
    }
    int sync_res = Fdatasync(dir_fd.FdPair());
    if (sync_res < 0)
    {
        LOG(ERROR) << "StandbyStoreMgr: fsync directory failed: "
                   << strerror(-sync_res);
        return {nullptr, ToKvError(sync_res)};
    }

    // Manifest term is captured by BranchManifestMetadata inside the manifest
    // file itself; no need to record it in branch_file_mapping_.
    (void) branch;
    (void) term;
    return IouringMgr::GetManifest(tbl_id);
}

void CloudStoreMgr::AcquireUploadStateBuffers(KvTask *task,
                                              std::span<DirectIoBuffer> buffers)
{
    CHECK(task != nullptr);
    const size_t count = buffers.size();
    const size_t pool = options_->direct_io_buffer_pool_size;
    if (pool != 0)
    {
        // Upload states never take the reserve: it is for the requests that
        // give their buffer back by themselves (downloads, uploads in
        // flight), which a task holding upload buffers may be waiting for.
        const size_t share = pool - options_->CloudBufferReserve();
        while (upload_state_buffers_ + count > share ||
               inflight_cloud_buffers_ + count > pool)
        {
            cloud_buffer_waiting_.Wait(task);
        }
    }
    upload_state_buffers_ += count;
    inflight_cloud_buffers_ += count;
    for (DirectIoBuffer &buffer : buffers)
    {
        buffer = direct_io_buffer_pool_.Acquire();
    }
}

void CloudStoreMgr::ReleaseUploadStateBuffer(DirectIoBuffer buffer)
{
    CHECK_GT(upload_state_buffers_, 0);
    --upload_state_buffers_;
    ReleaseCloudBuffer(std::move(buffer));
}

DirectIoBuffer CloudStoreMgr::AcquireCloudBuffer(KvTask *task)
{
    CHECK(task != nullptr);
    while (options_->direct_io_buffer_pool_size != 0 &&
           inflight_cloud_buffers_ >= options_->direct_io_buffer_pool_size)
    {
        cloud_buffer_waiting_.Wait(task);
    }
    ++inflight_cloud_buffers_;
    return direct_io_buffer_pool_.Acquire();
}

void CloudStoreMgr::ReleaseCloudBuffer(DirectIoBuffer buffer)
{
    if (buffer.capacity() != 0)
    {
        direct_io_buffer_pool_.Release(std::move(buffer));
    }
    CHECK_GT(inflight_cloud_buffers_, 0);
    --inflight_cloud_buffers_;
    if (options_->kv_separation)
    {
        // The waiters differ in what they wait for (one buffer or two, with
        // or without the upload states' share): each checks for itself.
        cloud_buffer_waiting_.WakeAll();
    }
    else
    {
        cloud_buffer_waiting_.WakeOne();
    }
}

void CloudStoreMgr::RecycleBuffers(std::vector<DirectIoBuffer> &buffers)
{
    for (DirectIoBuffer &buffer : buffers)
    {
        RecycleBuffer(std::move(buffer));
    }
    buffers.clear();
}

void CloudStoreMgr::RecycleBuffer(DirectIoBuffer buffer)
{
    if (buffer.capacity() == 0)
    {
        return;
    }
    direct_io_buffer_pool_.Release(std::move(buffer));
}

KvError IouringMgr::ReadFile(const TableIdent &tbl_id,
                             std::string_view filename,
                             DirectIoBuffer &buffer)
{
    auto [type, id_term_view] = ParseFileName(filename);
    const bool is_data_file = type == FileNameData;
    const bool is_segment_file = type == FileNameSegment;
    const bool is_value_file = type == FileNameValue;

    if (!is_data_file && !is_segment_file && !is_value_file &&
        type != FileNameManifest && type != FileNameKeyLog)
    {
        LOG(ERROR) << "Unsupported file for upload: " << filename;
        return KvError::InvalidArgs;
    }
    if (is_value_file)
    {
        FileId file_id = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseValueFileSuffix(id_term_view, file_id, branch_name, term))
        {
            LOG(ERROR) << "Invalid value file name: " << filename;
            return KvError::InvalidArgs;
        }
    }

    if (is_data_file)
    {
        FileId file_id = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseDataFileSuffix(id_term_view, file_id, branch_name, term))
        {
            LOG(ERROR) << "Invalid data file name: " << filename;
            return KvError::InvalidArgs;
        }
    }
    else if (is_segment_file)
    {
        FileId file_id = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseSegmentFileSuffix(id_term_view, file_id, branch_name, term))
        {
            LOG(ERROR) << "Invalid segment file name: " << filename;
            return KvError::InvalidArgs;
        }
    }

    fs::path abs_path =
        tbl_id.StorePath(options_->store_path, options_->store_path_lut);
    abs_path /= filename;

    io_uring_sqe *sqe = GetSQE(UserDataType::KvTask, ThdTask());
    open_how how = {
        .flags = O_RDONLY | O_DIRECT | O_NOATIME, .mode = 0, .resolve = 0};
    io_uring_prep_openat2(sqe, AT_FDCWD, abs_path.c_str(), &how);
    int fd = ThdTask()->WaitIoResult();
    if (fd < 0)
    {
        LOG(ERROR) << "Failed to open file for upload: " << abs_path
                   << ", error=" << strerror(-fd);
        return ToKvError(fd);
    }

    size_t file_size = 0;
    if (is_data_file)
    {
        file_size = options_->DataFileSize();
    }
    else if (is_segment_file)
    {
        file_size = options_->SegmentFileSize();
    }
    if (!is_data_file && !is_segment_file)
    {
        struct statx stx
        {
        };
        FdIdx stat_fd{fd, false};
        int stat_res = Statx(stat_fd, "", &stx);
        if (stat_res < 0)
        {
            KvError err = ToKvError(stat_res);
            LOG(ERROR) << "Failed to stat file for upload: " << abs_path
                       << ", error=" << strerror(-stat_res);
            if (int close_res = Close(fd); close_res < 0)
            {
                LOG(ERROR) << "Failed to close file after stat: " << abs_path
                           << ", error=" << strerror(-close_res);
            }
            return err;
        }
        file_size = static_cast<size_t>(stx.stx_size);
    }

    buffer.resize(file_size);
    const size_t read_batch_size = Options()->non_page_io_batch_size;
    size_t remaining = buffer.padded_size();
    size_t read_offset = 0;
    FdIdx fd_idx{fd, false};
    KvError status = KvError::NoError;
    while (status == KvError::NoError && remaining > 0)
    {
        size_t batch = std::min(read_batch_size, remaining);
        int read_res =
            Read(fd_idx, buffer.data() + read_offset, batch, read_offset);
        if (read_res < 0)
        {
            status = ToKvError(read_res);
            LOG(ERROR) << "Failed to read file for upload: " << abs_path
                       << ", error=" << strerror(-read_res);
            break;
        }
        if (read_res == 0)
        {
            if (read_offset >= file_size)
            {
                remaining = 0;
            }
            else
            {
                status = KvError::EndOfFile;
                LOG(ERROR) << "Unexpected EOF while reading file for upload: "
                           << abs_path;
            }
            break;
        }
        read_offset += static_cast<size_t>(read_res);
        if (remaining >= static_cast<size_t>(read_res))
        {
            remaining -= static_cast<size_t>(read_res);
        }
        else
        {
            remaining = 0;
        }
        if (read_offset >= file_size)
        {
            remaining = 0;
        }
    }

    sqe = GetSQE(UserDataType::KvTask, ThdTask());
    io_uring_prep_close(sqe, fd);
    int res = ThdTask()->WaitIoResult();
    if (res < 0)
    {
        LOG(ERROR) << "close file/directory " << fd
                   << " failed: " << strerror(-res);
        if (status == KvError::NoError)
        {
            status = ToKvError(res);
        }
    }
    CHECK_KV_ERR(status);
    return KvError::NoError;
}

KvError CloudStoreMgr::UploadFile(const TableIdent &tbl_id,
                                  std::string filename,
                                  WriteTask *owner,
                                  std::string_view payload,
                                  bool wait_for_completion,
                                  FdIdx cached_fd)
{
    KvTask *current_task = ThdTask();
    auto upload_task =
        std::make_unique<ObjectStore::UploadTask>(&tbl_id, std::move(filename));
    upload_task->SetKvTask(current_task);
    const bool async_owner_upload = owner != nullptr && !wait_for_completion;

    auto [prefix, suffix] = ParseFileName(upload_task->filename_);
    const bool is_data_file = (prefix == FileNameData);
    const bool is_segment_file = (prefix == FileNameSegment);
    const bool is_value_file = (prefix == FileNameValue);
    if (is_data_file)
    {
        FileId file_id = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseDataFileSuffix(suffix, file_id, branch_name, term))
        {
            LOG(ERROR) << "Invalid data filename for upload: "
                       << upload_task->filename_;
            return KvError::InvalidArgs;
        }
    }
    else if (is_value_file)
    {
        FileId file_id = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseValueFileSuffix(suffix, file_id, branch_name, term))
        {
            LOG(ERROR) << "Invalid value filename for upload: "
                       << upload_task->filename_;
            return KvError::InvalidArgs;
        }
    }
    else if (is_segment_file)
    {
        FileId file_id = 0;
        std::string_view branch_name;
        uint64_t term = 0;
        if (!ParseSegmentFileSuffix(suffix, file_id, branch_name, term))
        {
            LOG(ERROR) << "Invalid segment filename for upload: "
                       << upload_task->filename_;
            return KvError::InvalidArgs;
        }
    }
    else if (prefix != FileNameManifest && prefix != FileNameKeyLog)
    {
        LOG(ERROR) << "Unsupported upload filename: " << upload_task->filename_;
        return KvError::InvalidArgs;
    }

    DirectIoBuffer temp_buffer;
    DirectIoBuffer *upload_buffer = nullptr;
    uint64_t start_offset = 0;
    uint64_t end_offset = 0;
    bool has_buffered_range = false;

    // The upload state of the file's stream; the other stream's state keeps
    // what it has buffered.
    const bool value_stream = is_value_file;
    if (owner != nullptr)
    {
        WriteTask::UploadState &state = owner->MutableUploadState(value_stream);
        if (state.invalid)
        {
            LOG(ERROR) << "WriteTask upload state is invalid, table=" << tbl_id
                       << " filename=" << state.filename;
            owner->ResetUploadState(value_stream);
            return KvError::InvalidArgs;
        }
        if (state.initialized && state.filename != upload_task->filename_)
        {
            LOG(ERROR) << "WriteTask upload state filename mismatch, table="
                       << tbl_id << " state=" << state.filename
                       << " upload=" << upload_task->filename_;
            owner->ResetUploadState(value_stream);
            return KvError::Corrupted;
        }
        owner->EnsureUploadStateBuffer(value_stream);
        upload_buffer = &state.buffer;
        has_buffered_range = state.initialized;
        start_offset = state.start_offset;
        end_offset = state.end_offset;
    }
    else
    {
        temp_buffer = AcquireCloudBuffer(current_task);
        upload_buffer = &temp_buffer;
    }

    auto cleanup = [&]()
    {
        if (owner != nullptr)
        {
            owner->ResetUploadState(value_stream);
        }
        else
        {
            ReleaseCloudBuffer(std::move(temp_buffer));
        }
    };

    size_t file_size = 0;
    if (has_buffered_range)
    {
        if (end_offset > std::numeric_limits<size_t>::max())
        {
            LOG(ERROR) << "Buffered upload end offset overflow, table="
                       << tbl_id << " filename=" << upload_task->filename_
                       << " end_offset=" << end_offset;
            cleanup();
            return KvError::InvalidArgs;
        }
        if (is_data_file)
        {
            file_size = options_->DataFileSize();
        }
        else if (is_value_file)
        {
            file_size = options_->ValueFileSize();
        }
        else if (is_segment_file)
        {
            file_size = options_->SegmentFileSize();
        }
        else
        {
            file_size = static_cast<size_t>(end_offset);
        }
    }
    else if (!payload.empty())
    {
        if (owner != nullptr)
        {
            LOG(ERROR) << "Payload upload should not bind a write-task owner, "
                       << "table=" << tbl_id
                       << " filename=" << upload_task->filename_;
            cleanup();
            return KvError::InvalidArgs;
        }
        upload_buffer->assign(payload);
        file_size = upload_buffer->size();
    }
    else
    {
        KvError read_err =
            ReadFile(tbl_id, upload_task->filename_, *upload_buffer);
        if (read_err != KvError::NoError)
        {
            cleanup();
            return read_err;
        }
        file_size = upload_buffer->size();
    }

    if (has_buffered_range)
    {
        if (start_offset > end_offset || end_offset > file_size)
        {
            LOG(ERROR) << "Invalid buffered upload range, table=" << tbl_id
                       << " filename=" << upload_task->filename_
                       << " start_offset=" << start_offset
                       << " end_offset=" << end_offset
                       << " file_size=" << file_size;
            cleanup();
            return KvError::InvalidArgs;
        }
        if (upload_buffer->size() != static_cast<size_t>(end_offset))
        {
            LOG(ERROR) << "Buffered upload size mismatch, table=" << tbl_id
                       << " filename=" << upload_task->filename_
                       << " buffered_size=" << upload_buffer->size()
                       << " end_offset=" << end_offset;
            cleanup();
            return KvError::InvalidArgs;
        }
        upload_buffer->resize(file_size);
        if (start_offset > 0)
        {
            // The part of the tail file that earlier tasks wrote is not in
            // the task's cloud buffer: it is read back from the local file.
            if (is_data_file || is_value_file)
            {
                KvSeparationCounters &counters = shard->KvSepCounters();
                counters.Add(is_value_file
                                 ? KvSeparationStats::kUploadPrefixReadsValue
                                 : KvSeparationStats::kUploadPrefixReadsData);
                counters.Add(is_value_file
                                 ? KvSeparationStats::kUploadPrefixBytesValue
                                 : KvSeparationStats::kUploadPrefixBytesData,
                             static_cast<uint64_t>(start_offset));
            }
            KvError err;
            if (cached_fd.first >= 0)
            {
                // Use the cached FD (inode-based) to avoid a race where a
                // concurrent rename() replaces the file on disk between a
                // write and the subsequent prefix read.
                err = ReadFilePrefix(tbl_id,
                                     upload_task->filename_,
                                     static_cast<size_t>(start_offset),
                                     *upload_buffer,
                                     0,
                                     cached_fd);
            }
            else
            {
                err = ReadFilePrefix(tbl_id,
                                     upload_task->filename_,
                                     static_cast<size_t>(start_offset),
                                     *upload_buffer,
                                     0);
            }
            if (err != KvError::NoError)
            {
                cleanup();
                return err;
            }
        }
    }

    upload_task->file_size_ = file_size;
    upload_task->data_buffer_ = std::move(*upload_buffer);
    if (owner != nullptr)
    {
        owner->ResetUploadState(value_stream);
    }

    AcquireCloudSlot(current_task);
    if (async_owner_upload)
    {
        upload_task->owner_write_task_ = owner;
    }
    obj_store_.SubmitTask(upload_task.get(), shard);
    if (async_owner_upload)
    {
        owner->AddPendingUploadTask(std::move(upload_task));
        return KvError::NoError;
    }

    current_task->WaitIo();
    KvError upload_err = upload_task->error_;
    if (owner != nullptr)
    {
        // The buffer came from the owner's upload state.
        ReleaseUploadStateBuffer(std::move(upload_task->data_buffer_));
    }
    else
    {
        ReleaseCloudBuffer(std::move(upload_task->data_buffer_));
    }
    return upload_err;
}

KvError CloudStoreMgr::UploadFiles(
    const TableIdent &tbl_id, std::vector<std::pair<std::string, FdIdx>> files)
{
    WriteTask *owner = CurrentWriteTask();
    for (auto &[filename, cached_fd] : files)
    {
        KvError err =
            UploadFile(tbl_id, std::move(filename), owner, {}, true, cached_fd);
        if (err != KvError::NoError)
        {
            return err;
        }
    }
    return KvError::NoError;
}

KvError CloudStoreMgr::ReadArchiveFileAndDelete(const TableIdent &tbl_id,
                                                const std::string &filename,
                                                DirectIoBuffer &content)
{
    KvError read_err = ReadFile(tbl_id, filename, content);
    if (read_err != KvError::NoError)
    {
        return read_err;
    }

    fs::path local_path =
        tbl_id.StorePath(options_->store_path, options_->store_path_lut);
    local_path /= filename;
    KvError delete_err = DeleteFiles({local_path.string()});
    if (delete_err != KvError::NoError)
    {
        LOG(WARNING) << "Failed to delete file: " << local_path
                     << ", error: " << static_cast<int>(delete_err);
    }

    return KvError::NoError;
}

TaskType CloudStoreMgr::FileCleaner::Type() const
{
    return TaskType::EvictFile;
}

void CloudStoreMgr::FileCleaner::Run()
{
    killed_ = false;
    const KvOptions *opts = io_mgr_->options_;
    const size_t shard_local_space_limit = io_mgr_->shard_local_space_limit_;
    const size_t reserve_space = opts->reserve_space_ratio == 0
                                     ? 0
                                     : double(shard_local_space_limit) /
                                           double(opts->reserve_space_ratio);
    const size_t threshold = shard_local_space_limit - reserve_space;
    // 128 * 8MB (data file) = 1GB
    const uint16_t batch_size = 128;

    struct UnlinkReq : BaseReq
    {
        UnlinkReq() = default;
        CachedFile *file_;
        fs::path path_;
    };

    std::array<UnlinkReq, batch_size> unlink_reqs;
    for (UnlinkReq &req : unlink_reqs)
    {
        req.task_ = this;
    }

    status_ = TaskStatus::Ongoing;
    while (true)
    {
        const bool has_pending_gc = !io_mgr_->pending_gc_cleanup_.empty();
        const bool has_pending_dir_cleanup =
            !io_mgr_->pending_dir_cleanup_.empty();
        const bool needs_pressure_eviction =
            io_mgr_->HasEvictableFile() &&
            (io_mgr_->used_local_space_ > threshold || !requesting_.Empty());
        if (!has_pending_gc && !has_pending_dir_cleanup &&
            !needs_pressure_eviction)
        {
            // No file to evict, or used space is below threshold.
            requesting_.WakeAll();
            status_ = TaskStatus::Idle;
            Yield();
            if (killed_)
            {
                // File cleaner is killed, exit the work loop.
                break;
            }
            status_ = TaskStatus::Ongoing;
            continue;
        }

        uint16_t req_count = 0;
        bool made_progress = false;
        std::unordered_set<TableIdent> touched_partitions;

        if (has_pending_dir_cleanup)
        {
            while (!io_mgr_->pending_dir_cleanup_.empty())
            {
                TableIdent tbl_id =
                    std::move(io_mgr_->pending_dir_cleanup_.front());
                io_mgr_->pending_dir_cleanup_.pop_front();
                made_progress = true;
                KvError cleanup_err =
                    io_mgr_->TryCleanupLocalPartitionDir(tbl_id);
                if (cleanup_err != KvError::NoError)
                {
                    LOG(WARNING)
                        << "Failed to clean local partition directory for "
                        << "table " << tbl_id
                        << " after dir busy count reached zero: "
                        << ErrorString(cleanup_err);
                }
            }
        }

        if (has_pending_gc)
        {
            for (auto it = io_mgr_->pending_gc_cleanup_.begin();
                 it != io_mgr_->pending_gc_cleanup_.end() &&
                 req_count < batch_size;)
            {
                const FileKey &key = *it;

                auto file_it = io_mgr_->closed_files_.find(key);
                if (file_it == io_mgr_->closed_files_.end())
                {
                    ++it;
                    continue;
                }

                CachedFile *file = &file_it->second;
                if (io_mgr_->IsEvictingKey(*file->key_))
                {
                    ++it;
                    continue;
                }

                FileKey key_copy = *file->key_;
                if (!io_mgr_->StartEvictingKey(key_copy))
                {
                    ++it;
                    continue;
                }
                it = io_mgr_->pending_gc_cleanup_.erase(it);
                made_progress = true;

                // Collect only: do NOT call GetSQE here. GetSQE can suspend
                // (SQ ring full), and while suspended another same-shard
                // coroutine can insert into pending_gc_cleanup_ (rehash) or
                // erase from it, invalidating `it` -> use-after-free on the
                // next iteration. The SQEs are submitted in a single pass below
                // once no set iterator is held. StartEvictingKey (above) keeps
                // req.file_ alive across that later suspension.
                UnlinkReq &req = unlink_reqs[req_count++];
                req.file_ = file;
                req.path_ = file->key_->tbl_id_.ToString();
                req.path_ /= file->key_->filename_;
            }
        }

        if (req_count < batch_size && needs_pressure_eviction)
        {
            for (CachedFile *file = io_mgr_->lru_file_tail_.prev_;
                 file != &io_mgr_->lru_file_head_;
                 file = file->prev_)
            {
                if (req_count == batch_size)
                {
                    // For pointer stability, we can not reallocate this vector.
                    break;
                }
                if (io_mgr_->pending_gc_cleanup_.contains(*file->key_) ||
                    io_mgr_->IsEvictingKey(*file->key_))
                {
                    continue;
                }

                // Set evicting to block task that try to open it.
                FileKey key_copy = *file->key_;
                if (!io_mgr_->StartEvictingKey(key_copy))
                {
                    continue;
                }

                // Collect only, same as the pending-GC loop above: GetSQE must
                // not run while the intrusive lru_file_ list pointer `file` is
                // held, since a suspension there could let another coroutine
                // evict/free the node -> dangling `file`/`file->prev_`.
                UnlinkReq &req = unlink_reqs[req_count++];
                req.file_ = file;
                req.path_ = file->key_->tbl_id_.ToString();
                req.path_ /= file->key_->filename_;
            }
        }

        // Submit pass: no pending_gc_cleanup_ iterator or lru_file_ list
        // pointer is held here, so GetSQE()/GetRootFD() may safely suspend when
        // the SQ ring is full. Each req.file_ was pinned via StartEvictingKey
        // during collection, so it stays valid (unordered_map element pointers
        // survive rehash; an evicting key is not erased until the completion
        // pass below).
        for (uint16_t i = 0; i < req_count; i++)
        {
            UnlinkReq &req = unlink_reqs[i];
            io_uring_sqe *sqe = io_mgr_->GetSQE(UserDataType::BaseReq, &req);
            int root_fd = io_mgr_->GetRootFD(req.file_->key_->tbl_id_).first;
            DLOG(INFO) << "FileCleaner unlink:" << req.path_;
            io_uring_prep_unlinkat(sqe, root_fd, req.path_.c_str(), 0);
        }

        if (req_count == 0)
        {
            if (!made_progress)
            {
                status_ = TaskStatus::Idle;
                Yield();
                if (killed_)
                {
                    break;
                }
                status_ = TaskStatus::Ongoing;
            }
            continue;
        }

        WaitIo();

        for (uint16_t i = 0; i < req_count; i++)
        {
            const UnlinkReq &req = unlink_reqs[i];
            CachedFile *file = req.file_;
            const FileKey key_copy = *file->key_;
            if (req.res_ < 0 && req.res_ != -ENOENT)
            {
                LOG(ERROR) << "unlink file failed: " << req.path_ << " : "
                           << strerror(-req.res_);
                io_mgr_->FinishEvictingKey(key_copy);
                continue;
            }

            size_t file_size = io_mgr_->EstimateFileSize(file->key_->filename_);
            if (file_size <= io_mgr_->used_local_space_)
            {
                io_mgr_->used_local_space_ -= file_size;
            }
            else
            {
                io_mgr_->used_local_space_ = 0;
            }
            touched_partitions.insert(file->key_->tbl_id_);
            file->Deque();
            io_mgr_->DecrementClosedFileCount(file->key_->tbl_id_);
            io_mgr_->closed_files_.erase(key_copy);
            io_mgr_->FinishEvictingKey(key_copy);

            requesting_.WakeOne();
        }

        for (const TableIdent &tbl_id : touched_partitions)
        {
            KvError cleanup_err = io_mgr_->TryCleanupLocalPartitionDir(tbl_id);
            if (cleanup_err != KvError::NoError)
            {
                LOG(WARNING)
                    << "Failed to clean local partition directory for table "
                    << tbl_id
                    << " after file cleanup: " << ErrorString(cleanup_err);
            }
        }
        DLOG(INFO) << "file cleaner send " << req_count << " unlink requests";
    }
}

void CloudStoreMgr::FileCleaner::Shutdown()
{
    // Wake up file cleaner to stop it.
    assert(status_ == TaskStatus::Idle);
    if (killed_)
        return;
    killed_ = true;
    shard->running_ = this;
    coro_ = coro_.resume();
}

MemStoreMgr::MemStoreMgr(const KvOptions *opts) : AsyncIoManager(opts) {};

KvError MemStoreMgr::Init(Shard *shard)
{
    return KvError::NoError;
}

std::pair<Page, KvError> MemStoreMgr::ReadPage(const TableIdent &tbl_id,
                                               FilePageId fp_id,
                                               Page page)
{
    auto it = store_.find(tbl_id);
    if (it == store_.end())
    {
        return {std::move(page), KvError::NotFound};
    }

    Partition &part = it->second;
    if (fp_id >= part.pages.size())
    {
        return {std::move(page), KvError::NotFound};
    }
    memcpy(page.Ptr(), part.pages[fp_id].get(), options_->data_page_size);
    return {std::move(page), KvError::NoError};
}

KvError MemStoreMgr::ReadPages(const TableIdent &tbl_id,
                               std::span<FilePageId> page_ids,
                               std::vector<Page> &pages)
{
    pages.clear();
    pages.reserve(page_ids.size());
    for (FilePageId fp_id : page_ids)
    {
        auto [page, err] = ReadPage(tbl_id, fp_id, Page(true));
        CHECK_KV_ERR(err);
        pages.push_back(std::move(page));
    }
    return KvError::NoError;
}

std::pair<ManifestFilePtr, KvError> MemStoreMgr::GetManifest(
    const TableIdent &tbl_ident)
{
    auto it = store_.find(tbl_ident);
    if (it == store_.end())
    {
        return {nullptr, KvError::NotFound};
    }
    return {std::make_unique<Manifest>(it->second.wal), KvError::NoError};
}

KvError MemStoreMgr::WritePage(const TableIdent &tbl_id,
                               VarPage page,
                               FilePageId file_page_id)
{
    auto it = store_.find(tbl_id);
    if (it == store_.end())
    {
        auto [it1, _] = store_.try_emplace(tbl_id);
        it = it1;
    }
    Partition &part = it->second;

    char *dst;
    if (file_page_id >= part.pages.size())
    {
        assert(file_page_id == part.pages.size());
        part.pages.emplace_back(
            std::make_unique<char[]>(options_->data_page_size));
        dst = part.pages.back().get();
    }
    else
    {
        dst = part.pages[file_page_id].get();
    }
    char *ptr = VarPagePtr(page);
    memcpy(dst, ptr, options_->data_page_size);

    static_cast<WriteTask *>(ThdTask())->WritePageCallback(std::move(page),
                                                           KvError::NoError);
    return KvError::NoError;
}

KvError MemStoreMgr::SyncData(const TableIdent &tbl_id)
{
    return KvError::NoError;
}

KvError MemStoreMgr::AbortWrite(const TableIdent &tbl_id)
{
    return KvError::NoError;
}

KvError MemStoreMgr::DropManifest(const TableIdent &tbl_id)
{
    return KvError::NoError;
}

KvError MemStoreMgr::AppendManifest(const TableIdent &tbl_id,
                                    std::string_view log,
                                    uint64_t manifest_size)
{
    auto it = store_.find(tbl_id);
    assert(it != store_.end());
    Partition &part = it->second;
    if (manifest_size < part.wal.size())
    {
        part.wal.resize(manifest_size);
    }
    part.wal.append(log);
    return KvError::NoError;
}

KvError MemStoreMgr::SwitchManifest(const TableIdent &tbl_id,
                                    std::string_view snapshot)
{
    auto it = store_.find(tbl_id);
    if (it == store_.end())
    {
        return KvError::NotFound;
    }
    Partition &part = it->second;
    part.wal.clear();
    part.wal.append(snapshot);
    return KvError::NoError;
}

KvError MemStoreMgr::CreateArchive(const TableIdent &tbl_id,
                                   std::string_view branch_name,
                                   uint64_t term,
                                   std::string_view snapshot,
                                   std::string_view tag)
{
    (void) tbl_id;
    (void) snapshot;
    (void) tag;
    LOG(FATAL) << "not implemented";
    return KvError::InvalidArgs;
}

KvError MemStoreMgr::DeleteArchive(const TableIdent &tbl_id,
                                   std::string_view branch_name,
                                   uint64_t term,
                                   std::string_view tag)
{
    (void) tbl_id;
    (void) branch_name;
    (void) term;
    (void) tag;
    LOG(FATAL) << "not implemented";
    return KvError::InvalidArgs;
}

KvError MemStoreMgr::WriteBranchManifest(const TableIdent &tbl_id,
                                         std::string_view branch_name,
                                         uint64_t term,
                                         std::string_view snapshot)
{
    std::lock_guard lock(manifest_mutex_);
    std::string key = BranchManifestFileName(branch_name, term);
    manifests_[tbl_id][key] = std::string(snapshot);
    return KvError::NoError;
}

KvError MemStoreMgr::DeleteBranchFiles(const TableIdent &tbl_id,
                                       std::string_view branch_name,
                                       uint64_t /* term (unused) */)
{
    std::lock_guard lock(manifest_mutex_);

    // MemStoreMgr does not persist term files, so we only know about term 0.
    // Erase the manifest entry for term 0 (the only term used in mem-store
    // tests).
    auto &tbl_manifests = manifests_[tbl_id];
    tbl_manifests.erase(BranchManifestFileName(branch_name, 0));

    return KvError::NoError;
}

KvError MemStoreMgr::Manifest::Read(char *dst, size_t n)
{
    if (content_.length() < n)
    {
        return KvError::EndOfFile;
    }
    memcpy(dst, content_.data(), n);
    content_ = content_.substr(n);
    return KvError::NoError;
}

KvError MemStoreMgr::Manifest::SkipPadding(size_t n)
{
    if (content_.length() < n)
    {
        return KvError::EndOfFile;
    }
    content_.remove_prefix(n);
    return KvError::NoError;
}

KvError CloudStoreMgr::WriteFile(const TableIdent &tbl_id,
                                 std::string_view filename,
                                 const DirectIoBuffer &buffer,
                                 uint64_t flags,
                                 uint64_t offset)
{
    auto [dir_fd, dir_err] =
        OpenOrCreateFD(tbl_id, LruFD::kDirectory, false, true, "", 0);
    if (dir_err != KvError::NoError)
    {
        return dir_err;
    }

    std::string filename_str(filename);
    int fd = OpenAt(dir_fd.FdPair(), filename_str.c_str(), flags, 0644, false);
    if (fd < 0)
    {
        LOG(ERROR) << "failed to open file for write: " << tbl_id << '/'
                   << filename_str << ": " << strerror(-fd);
        return ToKvError(fd);
    }
    FdIdx file_fd{fd, false};

    KvError status = KvError::NoError;
    const size_t padded_size = buffer.padded_size();
    [[maybe_unused]] const size_t logical_size = buffer.size();
    [[maybe_unused]] const size_t alignment = buffer.alignment();
    const char *write_ptr = buffer.data();

    assert(write_ptr != nullptr);
    assert(padded_size > 0);
    assert((reinterpret_cast<uintptr_t>(write_ptr) & (alignment - 1)) == 0);
    assert(logical_size == padded_size);
    assert(offset <= padded_size);
    while (offset < padded_size)
    {
        size_t to_write = padded_size - offset;
        int wres = Write(file_fd, write_ptr + offset, to_write, offset);
        if (wres < 0)
        {
            status = ToKvError(wres);
            break;
        }
        if (wres == 0)
        {
            status = KvError::IoFail;
            break;
        }
        offset += static_cast<size_t>(wres);
    }

    int close_res = Close(fd);
    if (close_res < 0 && status == KvError::NoError)
    {
        status = ToKvError(close_res);
    }
    return status;
}
}  // namespace eloqstore
