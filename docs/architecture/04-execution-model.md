# Execution Model

Source: `include/storage/shard.h`, `src/storage/shard.cpp`,
`include/tasks/task.h`, `src/tasks/task.cpp`, `include/tasks/task_manager.h`,
`src/tasks/task_manager.cpp`.

## The one rule

**Shard-thread affinity replaces locking.** Each shard owns one worker thread;
all task state, page caches, FD tables, mappings, and pools belonging to that
shard are mutated only from that thread. Asynchronous completions produced on
other threads (cloud HTTP workers, standby supervisor) are *marshalled back*
to the shard (via concurrent queues drained in the shard loop) and only there
resume tasks. Any new async backend must follow this pattern; resuming a
coroutine from a foreign thread is a correctness bug even if it appears to
work.

The thread-local `shard` pointer (`include/tasks/task.h`) plus helpers
`ThdTask()`, `IoMgr()`, `Options()`, `Comp()` are how deep call stacks reach
shard context without parameter plumbing.

## Shard work loop

`Shard::WorkLoop()` (normal build) repeats:

1. `io_mgr_->Submit()` — flush prepared io_uring SQEs.
2. `io_mgr_->PollComplete()` — reap CQEs; each completion either finishes a
   blocked task's I/O (`FinishIo`) or processes a background write request.
   Cloud/standby ready-queues are drained here too.
3. `ExecuteReadyTasks()` — resume coroutines from `ready_tasks_`, then (when
   the normal queue is empty) `low_priority_ready_tasks_` (background
   compaction/GC yield here to protect foreground latency).
4. Dequeue up to 128 new `KvRequest`s from the MPSC `requests_` queue
   (blocking with 100 ms timeout only when fully idle) and feed each to
   `OnReceivedReq`.

Exit: when the store is stopping and the shard is idle. Teardown runs on the
shard thread: `TaskManager::Shutdown()` → `PageManager::Shutdown()` →
`io_mgr_->Stop()` (tasks may hold page pins, so task state dies first).

In the module build (`ELOQ_MODULE_ENABLED`, doc 10) the same logic is exposed
as `WorkOneRound()` and an external runtime drives it; `IsIdle()` tells the
runtime whether the shard needs another round.

## Tasks are pooled coroutines

`KvTask` (`include/tasks/task.h`) wraps a `boost::context::continuation` with
status (`Idle/Ongoing/Blocked/BlockedIO/Finished`), inflight-I/O counters, and
an intrusive `next_` pointer. Stack size is `KvOptions::coroutine_stack_size`
(32 KiB default; protected stacks in debug builds catch overflows).

Scheduling primitives:

- `Yield()` / `YieldToLowPQ()` — park the coroutine and re-enqueue it on the
  (low-priority) ready queue; used to cooperate inside long loops.
- `WaitIo()` / `FinishIo()` — park until `inflight_io_` completions arrive;
  the completion path enqueues the task back on the ready queue.
- `WaitIoResult()` — `WaitIo` + return the single completion's result code.
- `WaitingZone` / `WaitingSeat` / `Mutex` — intra-shard wait lists (no real
  locks; they park/wake coroutines). Used for FD open/close exclusion, pool
  exhaustion waits, upload completion, etc.

`TaskManager` keeps one free-list pool per task type (`BatchWriteTask`,
`BackgroundWrite`, `ReadTask`, `ScanTask`, `ListObjectTask`,
`ListStandbyPartitionTask`, `ReopenTask`). Pools grow on demand except the
write pools, which are bounded — `GetBatchWriteTask` returning `nullptr` is
the write-concurrency backpressure mechanism (`max_write_concurrency`).
`NumActive()` feeds the idle check; `AddExternalTask/FinishExternalTask`
account for background tasks (file cleaner, prewarmers) that live outside the
pools.

## Request → task dispatch

`Shard::OnReceivedReq(req)`:

- **Read-only requests** start immediately: `ProcessReq` grabs a pooled task
  and `StartTask` runs the coroutine body (first slice runs inline until it
  blocks on I/O).
- **Write requests** (`!ReadOnly()`) are appended to the partition's
  `PendingWriteQueue` and started by `TryStartPendingWrite` only if that
  partition has no running write. **At most one write task runs per partition
  at any time** — this is the engine's write-serialization point, sitting
  above the coroutine layer. If the task pool is exhausted, the request stays
  queued and `TryDispatchPendingWrites` retries when any write finishes.

Each `PendingWriteQueue` also embeds singleton internal requests
(`compact_req_`, `local_gc_req_`, `expire_req_`): background maintenance for a
partition is queued exactly like a user write and therefore serializes with
user writes (see `AddPendingCompact` / `AddPendingTTL` / `AddPendingLocalGc`).

**Compaction rounds are limited per shard.** At most
`max_compact_concurrency` (default 1, 0 = no limit) internally triggered
rounds are queued or running on a shard at a time. `AddPendingCompact` does
not queue the request of a partition that asks beyond that: it puts the
partition on `compact_waiting_`, first come first served, so the partition's
writes are not held up while it waits. `StartWaitingCompacts`, called at the
end of `OnTaskFinished` and of `FailPendingRequestsOf`, queues the round of
the next waiting partition once another round has ended, creating the
partition's pending queue if no write is in flight. Why one at a time: rounds
that run together share the device, so each takes longer and each holds back
its partition's writes for that long; one round finishes its work quickly and
only one partition's writes wait (numbers in doc 11).

The rounds in use are not counted up and down. `ActiveCompactRounds` looks at
the embedded requests of the partitions it queued (`compact_active_`) and
drops those that are done again or whose queue is gone, because a round can
end in two places: its task finishes (`OnTaskFinished`), or the request is
refused in `TryStartPendingWrite` when its data store shard is detached or
has expired. A waiting entry keeps the data store shard its round was asked
for and is stamped with it when queued; detaching a shard drops its waiting
entries. Rounds asked for with a `CompactRequest` are not counted.

`StartTask`'s epilogue (in `include/storage/shard.h`) centralizes task
completion: abort handling, OOM retry, auto-reopen retry, `SetDone`, and
metrics. `OnTaskFinished` releases the partition's write slot, frees the task
to its pool, and re-dispatches pending writes.

## Blocking I/O from a task's perspective

A task never calls a syscall directly. It calls `AsyncIoManager` methods
(`ReadPage`, `WritePage`, `AppendManifest`, …) which prepare SQEs tagged with
the task pointer, increment `inflight_io_`, and `WaitIo()`. The shard loop
submits, polls, and resumes the task with results in `io_res_`/`io_flags_`.
Cloud and standby operations look identical to the task: submit job → 
`WaitIo()` → resumed by the shard after the remote thread pushes a completion
onto the shard's ready queue.
