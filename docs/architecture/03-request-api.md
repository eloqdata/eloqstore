# Request API

Source: `include/eloq_store.h`, `src/eloq_store.cpp` (request handling +
fanout), `src/storage/shard.cpp` (`ProcessReq`), `include/error.h`.

## Submission and completion contract

Callers allocate a `KvRequest` subclass, fill its inputs, and submit:

- `ExecSync(req)` — blocks via `req->Wait()`. Only legal when no callback is
  set (`Wait()` CHECKs `callback_ == nullptr`). If the store is not `Running`,
  the request completes immediately with `KvError::NotRunning`.
- `ExecAsyn(req)` / `ExecAsyn(req, user_data, callback)` — returns `false` if
  the store rejected the request (not running); otherwise the callback fires
  exactly once on completion.

`KvRequest::SetDone(err)` is the **single completion gate**: it either invokes
the async callback or wakes the sync waiter — never both. Completion happens
on the owning shard's thread (or on the store thread for immediate
rejections), so callbacks must be cheap and must not block.

Input lifetime: `ReadRequest`, `FloorRequest`, `ScanRequest`,
`TruncateRequest` accept either borrowed `string_view`s or owned `std::string`
storage. Borrowed inputs must stay alive until the request completes.

The request object itself is caller-owned and must outlive completion; the
engine never frees a `KvRequest`.

## Request taxonomy

`RequestType` ordering is semantic: `KvRequest::ReadOnly()` is implemented as
`Type() < RequestType::BatchWrite`. **Inserting or reordering enum values
changes read/write classification** — keep all read-only types before
`BatchWrite`.

| Category | Requests | Notes |
|----------|----------|-------|
| Point/range reads | `ReadRequest`, `FloorRequest`, `ScanRequest` | `ReadRequest.large_value_dest_` variant selects metadata-only / zero-copy IoStringBuffer / pinned-memory destination (doc 09). `ScanRequest` is iterative: `HasRemaining()` ⇒ resubmit with begin = previous end; pagination via `SetPagination`; prefetch clamped to `max_read_pages_batch`. Scans reject very-large values with `LargeValueUnsupported`. In a partition in the separated layout these reads resolve a pointer per value from the value files (doc 11). |
| Remote listing | `ListObjectRequest`, `ListStandbyPartitionRequest` | Synchronous helpers bridging to cloud/standby services; `ListObjectRequest` paginates via continuation tokens. |
| Partition-scoped writes (`WriteRequest` subclasses) | `BatchWriteRequest`, `ReopenRequest`, `TruncateRequest`, `DropRequest`, `ArchiveRequest`, `CompactRequest`, `FileGcRequest`, `LocalGcRequest`, `CleanExpiredRequest`, `CreateBranchRequest`, `DeleteBranchRequest` | Serialized per partition through the shard's pending-write queue (doc 04). `FileGcRequest` selects cloud or local GC from the store mode; `LocalGcRequest` never deletes remote state. `WriteRequest::next_` is an intrusive link used both by that queue and by callers managing free lists. |
| Store-level fanout | `DropTableRequest`, `GlobalArchiveRequest`, `GlobalReopenRequest`, `GlobalListArchiveTagsRequest`, `GlobalCreateBranchRequest` | Handled in `EloqStore::SendRequest` *before* shard dispatch: they discover the affected partitions, materialize per-partition subrequests, fan them out (throttled by `max_global_request_batch` / `max_archive_tasks`), keep the first error, and complete when all subrequests do. |

Semantics worth knowing:

- **`BatchWriteRequest`** — atomic multi-key upsert/delete batch
  (`WriteDataEntry{key, val, large_val_, timestamp, op, expire_ts}`) against
  one partition. An entry whose timestamp is older than the stored version is
  silently skipped. `expiry_clock_` is the time by which entries have expired,
  for this write and the TTL cleanup it may start; the machine's clock unless
  set.
- **`ReopenRequest`** — discard the in-memory state of a partition and replay
  its manifest; in cloud/standby mode this is how a node adopts a newer
  remote snapshot. `SetTag()` reopens from an archive instead of the live
  manifest. `SetClean(true)` tolerates a missing remote snapshot by
  installing an empty one.
- **`TruncateRequest`** — delete all keys ≥ position (used for log-style
  tables).
- **`ArchiveRequest` / `GlobalArchiveRequest`** — create (or delete, via
  `Action`) a tagged manifest archive; `GlobalArchiveRequest::ResultArchive()`
  returns the generated archive name. With `SetCollectFiles` the request also
  lists the data and segment files the archive refers to
  (`ArchiveRequest::Files()`), and which of them are full. It fails with
  `UnsupportedFormat` for a partition in the separated layout (doc 11), whose
  value files it does not list.
- `GlobalArchiveRequest` and `GlobalReopenRequest` work on all partitions of
  the data store shard, or only on those named with `SetPartitions`.
- **`GlobalCreateBranchRequest`** — forks every owned partition onto a new
  branch; the engine salts the user-supplied name (`SetSaltTimestamp` makes
  the salt deterministic) and returns it via `ResultBranch()`.

## Routing

`EloqStore::SendRequest`:

1. Reject unless `Running`.
2. Global fanout types are handled at store level (above).
3. Everything else: `shards_[req->TableId().ShardIndex(shards_.size())]
   ->AddKvRequest(req)` — a lock-free MPSC enqueue onto the shard's request
   queue. The shard converts requests to tasks in `Shard::ProcessReq` (doc 04).

## Error model and automatic retries

`KvError` (`include/error.h`) is a flat enum; `ErrorString()` and
`IsRetryableErr()` (OpenFileLimit/Busy/TryAgain) are defined alongside.

Two retry loops live *inside* the engine (`Shard::StartTask` epilogue +
`OnTaskFinished`):

- **Auto-reopen retry** — if a task fails with `KvError::ResourceMissing` in
  Cloud/StandbyReplica mode and the request type opts in
  (`AutoReopenRetry()`: Read/Floor/Scan), the shard parks the request in a
  per-table `PendingReopenState` and starts an internal `ReopenRequest` at
  once: whoever deleted the file wrote a manifest without it before. All
  requests that park meanwhile share this reopen; they are re-run after it
  completes, up to `auto_reopen_retry_times` each. A request submitted with
  `SetReopen(true)` parks in the same way, but it needs data that the
  partition's owner may still have to write, so its reopen executes only after
  `auto_reopen_pending_time_us` (kept in a delayed heap) unless a request that
  misses a file parks earlier. This is how
  readers transparently follow a primary that has advanced the partition's
  term. Only then is `SetDone` deferred; otherwise the error surfaces
  directly. The internal request's pending time is shard-private
  (`ReopenRequest::SetPendingTime` is not public API), and only the
  internal reopen request's own completion tears the state down unless an
  external `ReopenRequest` for the same table reaches the write slot first. In
  that case the external reopen replaces the internal driver in
  `PendingReopenState`; the stale delayed entry is skipped later, and the
  parked requests are completed from the external reopen result.
- **OOM retry** — a task aborted by `KvError::OutOfMem` (e.g. buffer pool
  exhaustion from pinned pages) is re-enqueued at the back of the shard queue
  up to `auto_oom_retry_times`, giving other tasks a chance to release pins.

`ExpiredTerm` is terminal by design: it means another process owns a newer
term and this writer must stop (doc 06). It is scoped to a data store shard:
the shard whose partition met the newer term is marked Expired, every later
request for it fails with `ExpiredTerm` on its worker shard, and the other
shards the store hosts keep serving (doc 02).

## Data store shard of a request

Every request works for one data store shard (`KvRequest::SetDsShard`), the
embedder's unit of ownership with its own term (doc 02). The shard decides
whether the request is admitted and which term its partition's files are
named with. A request naming no shard works for the store's default one: the
shard `Start` attached, so embedders hosting one shard never set it. The
global sweeps (`GlobalArchiveRequest`, `GlobalReopenRequest`,
`GlobalCreateBranchRequest`, `DropTableRequest`) hand their shard to the
per-partition requests they fan out, and keep only the partitions
`partition_filter` gives that shard.
