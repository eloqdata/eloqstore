#pragma once

#include <array>
#include <boost/context/pooled_fixedsize_stack.hpp>
#include <boost/context/protected_fixedsize_stack.hpp>
#include <cstdio>
#include <ctime>
#include <deque>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <utility>  // NOLINT(build/include_order)
#include <variant>
#include <vector>

#include "circular_queue.h"
#include "eloq_store.h"
#include "kv_separation_stats.h"
#include "storage/page_mapper.h"
#include "tasks/task_manager.h"

#ifdef ELOQSTORE_WITH_TXSERVICE
#include "eloqstore_metrics.h"
#endif

// https://github.com/cameron314/concurrentqueue/issues/280
#undef BLOCK_SIZE
#include "concurrentqueue/blockingconcurrentqueue.h"
#include "concurrentqueue/concurrentqueue.h"

namespace eloqstore
{
#ifdef ELOQ_MODULE_ENABLED
class EloqStoreModule;
#endif

class CloudStoreMgr;
class GlobalRegisteredMemory;

class Shard
{
public:
    Shard(EloqStore *store, size_t shard_id, uint32_t fd_limit);
    KvError Init();
    void Start();
    void Stop();
    bool AddKvRequest(KvRequest *req);

    /**
     * @brief Ask for a compaction round of a partition. Called by a write
     * task of that partition, for the data store shard the task runs for.
     *
     * The round is queued behind the partition's pending writes, unless
     * KvOptions::max_compact_concurrency rounds already run: then the
     * partition is put on a waiting list, keeps accepting writes, and its
     * round is queued when another round ends.
     * @param tbl_id The partition; it must have no round pending.
     */
    void AddPendingCompact(const TableIdent &tbl_id);
    bool HasPendingCompact(const TableIdent &tbl_id);
    /**
     * @brief Puts a partition whose round is about to end at the end of the
     * line for the next one. That round starts once this one has ended, the
     * partitions before it had theirs, and the partition's waiting writes are
     * done.
     * @param tbl_id The partition. Its round calls this.
     */
    void WaitForNextCompact(const TableIdent &tbl_id);
    /**
     * @brief Whether another partition waits for the round of this one to end,
     * because KvOptions::max_compact_concurrency rounds run. A running round
     * polls this to make room once it may stop.
     * @param tbl_id The partition of the running round.
     * @return true when the waiting list is not empty.
     */
    bool HasWaitingCompact(const TableIdent &tbl_id) const
    {
        return !LineOf(tbl_id).compact_waiting_.empty();
    }
    /**
     * @brief Whether a compaction round should end because it has had its turn
     * on the disk, whatever garbage is left. A running round polls this.
     *
     * Only with KvOptions::max_write_tasks_per_disk, when other tasks wait for
     * the disk. The turn is over once the round has written as much as the
     * others wrote since the last round, and at least kMinCompactTurnBytes. So
     * no checkpoint waits long for its disk, and compaction, which rewrites
     * about as much as is written at the default file_amplify_factor, gets the
     * half of the disk that it needs to keep up.
     * @param tbl_id The partition of the running round.
     * @return Whether to end the round and ask for another one.
     */
    bool CompactTurnIsOver(const TableIdent &tbl_id) const;
    /** See CompactTurnIsOver(): about one batch of a checkpoint. */
    static constexpr uint64_t kMinCompactTurnBytes = 16 << 20;
    /**
     * @brief Whether a write request of a partition is waiting for the write
     * task now running on it. A long write task (a compaction round) polls
     * this to hand the partition over.
     * @param tbl_id The partition.
     * @return true when its pending queue holds a request. The request that
     * is running is not in the queue.
     */
    bool HasWaitingWrite(const TableIdent &tbl_id) const;
    bool TryAddFileGc(const TableIdent &tbl_id);
    /**
     * @brief Queues a TTL cleanup of a partition, which has none pending.
     * @param tbl_id The partition.
     * @param expiry_clock The time by which keys have expired
     * (BatchWriteRequest::expiry_clock_).
     */
    void AddPendingTTL(const TableIdent &tbl_id, uint64_t expiry_clock);
    bool HasPendingTTL(const TableIdent &tbl_id);
    bool TryAddLocalGc(const TableIdent &tbl_id);
#ifdef ELOQ_MODULE_ENABLED
    enum class ShardStatus : uint8_t
    {
        Running = 0,
        Stopping = 1,
        Stopped = 2,
    };

    bool NeedStop() const;
#endif

    bool HasPendingRequests() const;

    AsyncIoManager *IoManager();
    PageManager *IndexManager();
    TaskManager *TaskMgr();
    PagesPool *PagePool();
    GlobalRegisteredMemory *GlobalRegMem();

    /**
     * @brief The shard's counters of the separated layout. Written by the
     * shard's thread; EloqStore::GetKvSeparationStats reads them from any
     * thread.
     * @return The counters.
     */
    KvSeparationCounters &KvSepCounters()
    {
        return kv_sep_counters_;
    }
    /** @copydoc KvSepCounters() */
    const KvSeparationCounters &KvSepCounters() const
    {
        return kv_sep_counters_;
    }

    // Microseconds the currently-running coroutine has held the worker thread
    // since its last resume (i.e. since its last yield). Long-running task
    // loops poll this via MaybeYield() and YieldToLowPQ() once it exceeds the
    // cooperative yield budget, so no single segment holds the brpc worker --
    // and, in module mode, the Redis request it co-drives -- for much longer
    // than the budget.
    uint64_t CurResumeElapsedUs()
    {
        return DurationMicroseconds(cur_resume_start_us_);
    }

    // Cheap TSC-based clock (rdtsc / calibrated cycles-per-us; ARM virtual
    // counter on aarch64). Public so shard-thread code outside Shard (e.g.
    // RateBudget blocked-time accounting) can time intervals without a
    // clock_gettime call.
    static uint64_t ReadTimeMicroseconds();
    uint64_t DurationMicroseconds(uint64_t start_us);

    std::atomic<bool> io_mgr_and_page_pool_inited_{false};

#ifdef ELOQ_MODULE_ENABLED
    std::atomic<ShardStatus> running_status_{ShardStatus::Running};
#endif
    EloqStore *store_;
    const size_t shard_id_{0};
    boost::context::continuation main_;
    uint64_t ts_{};
    // Wall-clock (us) when the currently-running coroutine was last resumed.
    // Drives CurResumeElapsedUs() for cooperative time-budgeted yielding.
    uint64_t cur_resume_start_us_{};
    KvTask *running_{};
    /**
     * The data store shard the running task works for, copied from the task
     * at every switch to it (SwitchToTask) and cleared with running_
     * (LeaveTask), so that running_, this and running_term_ always describe
     * the same task. The code a task runs reads it through ThdDsShard()
     * instead of looking anything up: the request named the shard.
     * kUnsetDsShard between tasks.
     */
    DsShardId running_ds_shard_id_{kUnsetDsShard};
    /**
     * The term of the running task's data store shard, kept like
     * running_ds_shard_id_; the task took it once when it started. Read
     * through ThdTerm(), down to the file naming in the IO manager
     * (AsyncIoManager::ProcessTerm). 0 in local mode and between tasks.
     */
    uint64_t running_term_{0};
    /**
     * @brief Puts a task that can go on into the ready queue of its class.
     * @param task The task.
     */
    void EnqueueReady(KvTask *task)
    {
        (task->IsBackground() ? background_ready_tasks_ : ready_tasks_)
            .Enqueue(task);
    }

    /** Foreground tasks that can go on, in the order they became ready. */
    CircularQueue<KvTask *> ready_tasks_;
    /**
     * Foreground tasks that go on in the next round (YieldToNextRound), which
     * begins by moving them to ready_tasks_.
     */
    CircularQueue<KvTask *> next_round_tasks_;
    /** Background tasks (KvTask::IsBackground) that can go on. */
    CircularQueue<KvTask *> background_ready_tasks_;
    /** Tasks that gave up the thread in a long loop (YieldToLowPQ). */
    CircularQueue<KvTask *> low_priority_ready_tasks_;

private:
    void WorkLoop();
    void InitIoMgrAndPagePool();
#ifdef ELOQSTORE_WITH_TXSERVICE
    void CollectPeriodicGauges(metrics::Meter *meter);
#endif
    /**
     * @brief Runs the tasks that can go on: the foreground ones, then the
     * background ones and those that yielded, then the foreground ones that the
     * second part woke.
     *
     * No foreground task that can go on is left for the next round, except one
     * that asked for it (YieldToNextRound). The second part has
     * max_processing_time_microseconds, and runs at least one task.
     *
     * @return Whether any task that was not merely yielding was ready.
     */
    bool ExecuteReadyTasks();
    void OnTaskFinished(KvTask *task);

    /**
     * @brief Runs foreground tasks until none is ready, those included that
     * become ready meanwhile.
     */
    void RunForegroundTasks();

    /**
     * @brief Runs background tasks of a queue until it is empty or the time is
     * used up, but at least one if there is any.
     * @param queue The queue.
     * @param start_us When the time began that
     * max_processing_time_microseconds limits.
     * @return Whether there is time left.
     */
    bool RunBackgroundTasks(CircularQueue<KvTask *> &queue, uint64_t start_us);

    /**
     * @brief Takes the first task out of a queue and lets it run until it
     * waits, yields or ends.
     * @param queue The queue, not empty.
     */
    void RunNextTask(CircularQueue<KvTask *> &queue);

    void RetryOomRequest(KvRequest *req);
    void OnReceivedReq(KvRequest *req);
    bool ProcessReq(KvRequest *req);
    /**
     * @brief Parks a request until its partition has been reopened, and sees
     * to it that this happens.
     * @param req The request, for a partition; not a reopen itself.
     * @param at_once True if the request missed a file: whoever deleted it
     * wrote a manifest without it before, so a reopen helps right away. False
     * if it needs newer data, which the owner may still have to write: the
     * reopen then waits for auto_reopen_pending_time_us, unless something else
     * reopens the partition earlier.
     */
    void EnqueueReopenWaiter(KvRequest *req, bool at_once);
    void EnqueueDelayedReopenRequest(ReopenRequest *req);
    void PromoteReadyDelayedReopenRequests();
    // Called when the reopen driver for parked waiters reaches a final result.
    // Successful reopen resubmits the waiters so they retry their original
    // requests; failed reopen completes every waiter with the reopen error.
    // Transient Reopen OOM retries happen before this function is called.
    void CompleteReopenWaiters(std::vector<KvRequest *> waiters,
                               KvError reopen_err);
    bool HasPendingDelayedRequests() const
    {
        return !delayed_requests_.empty();
    }
    /**
     * @brief Puts a partition into the line for its disk if it has a request
     * to run and none is running, and starts what can start.
     * @param tbl_id The partition.
     */
    void TryStartPendingWrite(const TableIdent &tbl_id);
    /**
     * @brief TryStartPendingWrite() for all partitions, and starts what waits
     * in all lines and can start now.
     */
    void TryDispatchPendingWrites();
    /** @brief Starts what waits in the lines of all disks and can start. */
    void StartWaitingWrites();

    /**
     * @brief Decides whether a request may run: its data store shard must be
     * attached, and not read-only if the request writes. Completes the request
     * with NotRunning (shard not attached), ExpiredTerm (shard expired) or
     * NoPermission (read-only) otherwise. A request naming no shard, such as
     * the internal listing requests, is always admitted.
     *
     * @param req The request, dequeued or taken from a pending queue.
     * @return Whether the request may run.
     */
    bool AdmitRequest(KvRequest *req);
    /**
     * @brief Fails every request queued for a data store shard that has not
     * started: pending writes, parked reopen waiters and delayed reopen
     * drivers. Each request names its shard. Running tasks are left to finish.
     * @param ds_shard_id The shard.
     */
    void FailPendingRequestsOf(DsShardId ds_shard_id);
    /**
     * @brief Drops what this worker shard holds for a data store shard once
     * no task runs for it: the root metas (with their index pages and
     * mappers) and open files of its partitions, their local manifests in
     * cloud mode, and their pending queues. Its partitions are those with a
     * root meta or an open file here that KvOptions::partition_filter gives
     * it. Runs in the detach task.
     * @param ds_shard_id The shard.
     * @return NoError, or the first error met; the state is dropped either way.
     */
    KvError EvictDsShard(DsShardId ds_shard_id);
    /**
     * @param ds_shard_id The shard.
     * @return How many tasks run on the shard's partitions (the detach task
     * itself not counted).
     */
    uint32_t ActiveTasksOf(DsShardId ds_shard_id) const;

#ifdef ELOQ_MODULE_ENABLED
    void WorkOneRound();
    bool IsIdle() const
    {
        // No request in the queue and no active task(coroutine) and no active
        // io.
        return req_queue_size_.load(std::memory_order_relaxed) == 0 &&
               task_mgr_.NumActive() == 0 && io_mgr_->IsIdle() &&
               !io_mgr_->NeedPrewarm() && delayed_requests_.empty();
    }
    void BindExtThd()
    {
        shard = this;
    }
#endif

    void InitializeTscFrequency();

    // Complete every request still queued on this shard with NotRunning when
    // the shard's loop exits during shutdown. SendRequest's Running gate is
    // advisory (a submitter can enqueue after the shard decides to exit), so
    // without this drain those requests would never complete and their callers
    // would block in Wait() forever. Runs on the shard thread (WorkLoop) or the
    // module worker (WorkOneRound), the sole consumer of requests_.
    void DrainPendingRequests();

    /**
     * @brief Makes a task the running one: records it with its data store
     * shard and term (running_, running_ds_shard_id_, running_term_) and
     * marks the resume start for CurResumeElapsedUs. Every switch to a task
     * goes through here, so the code the task runs reads the shard and term
     * from the worker shard (ThdDsShard, ThdTerm) instead of looking them up.
     * @param task The task about to run.
     */
    void SwitchToTask(KvTask *task)
    {
        running_ = task;
        running_ds_shard_id_ = task->ds_shard_id_;
        running_term_ = task->term_;
        // Mark the resume start so a cooperative background loop measures this
        // segment from now, not from the previously resumed task's timestamp
        // (see CurResumeElapsedUs / MaybeYield).
        cur_resume_start_us_ = ReadTimeMicroseconds();
    }
    /** @brief No task runs: clears what SwitchToTask recorded. */
    void LeaveTask()
    {
        running_ = nullptr;
        running_ds_shard_id_ = kUnsetDsShard;
        running_term_ = 0;
    }

    /**
     * @brief Create a task's coroutine SUSPENDED and admit it through
     * its ready queue instead of executing its first segment inline.
     *
     * The coroutine body yields straight back to the creator before running
     * the request lambda, so callcc only pays the creation prologue here;
     * the scheduler's ordinary resume in ExecuteReadyTasks runs the first
     * segment. This makes the queue the single scheduling point for new
     * and in-flight work of a class: previously each dequeued request executed
     * its first segment inline during intake (up to 128 per loop iteration),
     * ahead of tasks already resumed by IO completions or budget grants,
     * which gradually starved mid-flight tasks under high load and inflated
     * tail latency.
     */
    template <typename F>
    void StartTask(KvTask *task, KvRequest *req, F lbd)
    {
        task->req_ = req;
        task->result_err_ = KvError::NoError;
        task->status_ = TaskStatus::Ongoing;
        // The request named its data store shard; the task takes the shard's
        // term now, once, and carries both from here on.
        task->ds_shard_id_ = req->DsShard();
        task->term_ = store_->ShardTerm(task->ds_shard_id_);
        if (task->ds_shard_id_ != kUnsetDsShard &&
            task->Type() != TaskType::DetachShard)
        {
            ++active_tasks_by_shard_[task->ds_shard_id_];
        }
#ifdef ELOQSTORE_WITH_TXSERVICE
        // Captured at creation so the measured request duration includes the
        // ready-queue wait (before the suspended-creation change, creation
        // and first execution were the same instant).
        metrics::TimePoint request_start{};
        if (this->store_->EnableMetrics())
        {
            request_start = metrics::Clock::now();
        }
#endif
        SwitchToTask(task);
        task->coro_ = boost::context::callcc(
            std::allocator_arg,
            stack_allocator_,
            [lbd,
             this
#ifdef ELOQSTORE_WITH_TXSERVICE
             ,
             request_start
#endif
        ](continuation &&sink)
            {
                shard->main_ = std::move(sink);
                // Created suspended: hand control straight back to StartTask
                // without running the request body; the scheduler's first
                // resume() continues from here.
                shard->main_ = shard->main_.resume();
                KvError err = lbd();
                KvTask *task = ThdTask();
                task->result_err_ = err;
                if (err != KvError::NoError)
                {
                    task->Abort();
                }
#ifdef ELOQSTORE_WITH_TXSERVICE
                if (this->store_->EnableMetrics())
                {
                    shard->finished_request_start_ = request_start;
                }
#endif
                task->status_ = TaskStatus::Finished;
                return std::move(shard->main_);
            });
        LeaveTask();
        // The prologue cannot finish the task; it is admitted like any
        // resumed task, in arrival order relative to them.
        assert(task->status_ == TaskStatus::Ongoing);
        EnqueueReady(task);
    }

    moodycamel::BlockingConcurrentQueue<KvRequest *> requests_;
    std::thread thd_;
    PagesPool page_pool_;
    // These members depend on thread-local `shard`; ensure their Shutdown/
    // cleanup routines are invoked on the shard thread before destruction.
    TaskManager task_mgr_;
#ifndef NDEBUG
    boost::context::protected_fixedsize_stack stack_allocator_;
#else
    boost::context::pooled_fixedsize_stack stack_allocator_;
#endif
    std::unique_ptr<AsyncIoManager> io_mgr_;
    GlobalRegisteredMemory *global_reg_mem_{nullptr};
    PageManager index_mgr_;
    /// Counters of the separated layout (see KvSepCounters).
    KvSeparationCounters kv_sep_counters_;
#ifdef ELOQSTORE_WITH_TXSERVICE
    metrics::TimePoint finished_request_start_{};
#endif

    /**
     * The write requests of one partition waiting for their turn. Writes to a
     * partition run one at a time: TryStartPendingWrite puts the partition into
     * the line for its disk (DiskLine) only while no write task of it is in
     * flight, and OnTaskFinished does so again when that task ends.
     */
    class PendingWriteQueue
    {
    public:
        void PushBack(WriteRequest *req);
        void PushFront(WriteRequest *req);
        WriteRequest *Front();
        WriteRequest *PopFront();
        bool Empty() const;

        // Requests from internal
        CompactRequest compact_req_;
        FileGcRequest file_gc_req_;
        LocalGcRequest local_gc_req_;
        CleanExpiredRequest expire_req_;
        /**
         * True while a write task of this partition is in flight: set by
         * StartFrontWrite when it hands the front request to ProcessReq
         * (reset at once if the task manager could not start a task) and
         * cleared by OnTaskFinished. The running request is no longer in the
         * queue, so an empty queue does not mean the partition is idle; this
         * flag does. The shard detach relies on it too (FailPendingRequestsOf,
         * EvictDsShard).
         */
        bool running_{false};
        /** Whether the partition waits in the line for its disk. */
        bool in_line_{false};
        /** Whether the running task counts in DiskLine::running_. */
        bool counts_{false};

    private:
        WriteRequest *head_{nullptr};
        WriteRequest *tail_{nullptr};
    };
    using PendingWrites = std::unordered_map<TableIdent, PendingWriteQueue>;
    PendingWrites pending_queues_;

    /** A partition waiting for one of the shard's compaction rounds. */
    struct WaitingCompact
    {
        TableIdent tbl_id_;
        /** The data store shard the round was asked for. */
        DsShardId ds_shard_id_{kUnsetDsShard};
    };
    /**
     * The background tasks of the partitions on one disk. Without
     * KvOptions::max_write_tasks_per_disk there is one for all disks.
     */
    struct DiskLine
    {
        /**
         * Partitions with a request to run, whose turn it is not yet, oldest
         * first. An entry is stale if the partition's queue is gone or does not
         * say that it is in line.
         */
        std::deque<TableIdent> waiting_;
        uint32_t running_{0};  ///< Tasks that run.
        /**
         * Partitions whose internally triggered round counts against
         * KvOptions::max_compact_concurrency: queued behind their partition's
         * writes, or running. An entry goes stale when its round ends
         * (finished, or refused because its data store shard is gone);
         * ActiveCompactRounds drops the stale ones. Unused when the limit is 0.
         */
        std::vector<TableIdent> compact_active_;
        /** Partitions waiting for a round, oldest first. */
        std::deque<WaitingCompact> compact_waiting_;
        /** The partitions in compact_waiting_, to keep each in it once. */
        std::unordered_set<TableIdent> compact_waiting_set_;
        /**
         * What the shard had written to the disk when the last compaction round
         * started and ended (AsyncIoManager::WrittenBytes()).
         */
        uint64_t round_start_bytes_{0};
        uint64_t round_end_bytes_{0};
        /** What was written between the last two rounds. */
        uint64_t between_rounds_bytes_{0};
    };
    /** One per disk with KvOptions::max_write_tasks_per_disk, or just one. */
    std::vector<DiskLine> disk_lines_;
    /** @brief The line that a partition waits in. */
    const DiskLine &LineOf(const TableIdent &tbl_id) const;
    /** @copydoc LineOf() */
    DiskLine &LineOf(const TableIdent &tbl_id)
    {
        return const_cast<DiskLine &>(std::as_const(*this).LineOf(tbl_id));
    }
    /**
     * @brief Refuses the requests at the front of a partition's queue that may
     * not run any more (AdmitRequest()).
     * @param it The partition's queue. It is dropped if no request is left.
     * @return Whether one is left, which may run.
     */
    bool RefusePendingWrites(PendingWrites::iterator it);
    /**
     * @brief Starts the task for the front request of a partition's queue.
     * @param pending_q The queue, not empty, without a running task.
     * @param line Where the task counts; nullptr if it does not.
     * @return Whether it was started; if not, the request is still in front.
     */
    bool StartFrontWrite(PendingWriteQueue &pending_q, DiskLine *line);
    /**
     * @brief Starts the tasks of the partitions in line while the disk may have
     * another one.
     * @param line The line.
     */
    void StartWaitingWrites(DiskLine &line);

    /** True while StartWaitingCompacts runs, to keep it from nesting. */
    bool starting_waiting_compacts_{false};

    /**
     * @brief Whether the embedded compaction request of a pending queue is
     * queued or running.
     * @param pending_q The partition's pending queue.
     * @return true until the request is done.
     */
    static bool CompactPending(PendingWriteQueue &pending_q);
    /**
     * @brief Number of internally triggered compaction rounds that are
     * queued or running, after dropping the ones that ended.
     * @param line The line of their disk.
     * @return The number of rounds counted against the limit.
     */
    size_t ActiveCompactRounds(DiskLine &line);
    /**
     * @brief Queue the embedded compaction request of a partition behind its
     * pending writes and count it against the limit.
     * @param tbl_id The partition; its pending queue must exist.
     * @param ds_shard_id The data store shard the round runs for.
     */
    void QueueCompact(const TableIdent &tbl_id, DsShardId ds_shard_id);
    /**
     * @brief Start rounds for waiting partitions while there are fewer than
     * the limit. Called whenever a round may have ended.
     */
    void StartWaitingCompacts();
    /**
     * @brief StartWaitingCompacts() for one disk.
     * @param line Its line.
     */
    void StartWaitingCompacts(DiskLine &line);

    struct PendingReopenState
    {
        using Driver = std::variant<ReopenRequest, ReopenRequest *>;

        ReopenRequest *DriverRequest()
        {
            if (auto *internal = std::get_if<ReopenRequest>(&driver_))
            {
                return internal;
            }
            return std::get<ReopenRequest *>(driver_);
        }

        bool IsCurrentInternalDriver(ReopenRequest *req) const
        {
            const auto *internal = std::get_if<ReopenRequest>(&driver_);
            return internal != nullptr && internal == req;
        }

        void SetExternalDriver(ReopenRequest *req)
        {
            driver_ = req;
        }

        std::vector<KvRequest *> waiters_;
        Driver driver_;
    };
    std::unordered_map<TableIdent, PendingReopenState> pending_reopens_;

    struct DelayedEntry
    {
        TableIdent tbl_id;
        ReopenRequest *request;
        uint64_t execute_at_us;

        bool operator>(const DelayedEntry &other) const
        {
            return execute_at_us > other.execute_at_us;
        }
    };
    std::vector<DelayedEntry> delayed_requests_;

    /**
     * Tasks running per data store shard (KvTask::ds_shard_id_), kept by
     * StartTask and OnTaskFinished. A detach task waits for its shard's count
     * to reach 0.
     */
    std::unordered_map<DsShardId, uint32_t> active_tasks_by_shard_;
    /**
     * Detach tasks blocked until their shard's running tasks finish; the task
     * that brings a count to 0 resumes the matching one.
     */
    std::unordered_map<DsShardId, KvTask *> waiting_detaches_;

#ifdef ELOQ_MODULE_ENABLED
    std::atomic<size_t> req_queue_size_{0};
#endif

#ifdef ELOQSTORE_WITH_TXSERVICE
    // Not atomic: both scheduler modes execute one shard serially.
    size_t gauge_collection_round_count_{0};
    /**
     * @brief Export the counters of the separated layout to the shard's
     * meter, for CollectPeriodicGauges: a gauge as its current value,
     * a counter as what it grew by since the last export.
     * @param meter The shard's meter.
     */
    void CollectKvSeparationMetrics(metrics::Meter *meter);
    /// Value of each counter of the separated layout at its last export.
    std::array<uint64_t, KvSeparationStats::kFieldCount> kv_sep_exported_{};
#endif

    // TSC frequency in cycles per microsecond (measured at initialization)
    static std::once_flag tsc_frequency_initialized_;
    static std::atomic<uint64_t> tsc_cycles_per_microsecond_;

    friend class EloqStoreModule;
    friend class EloqStore;
    friend class KvRequest;
    friend class DetachShardTask;
};
}  // namespace eloqstore
