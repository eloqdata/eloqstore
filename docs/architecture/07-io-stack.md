# I/O Stack

Source: `include/async_io_manager.h`, `src/async_io_manager.cpp`,
`include/storage/object_store.h`, `src/storage/object_store.cpp`,
`include/storage/cloud_backend.h`, `src/storage/cloud_backend.cpp`,
`include/cloud_storage_service.h`, `src/cloud_storage_service.cpp`,
`include/standby_service.h`, `src/standby_service.cpp`,
`include/checkpoint_push.h`, `src/checkpoint_push.cpp`,
`include/direct_io_buffer.h`.

## Layering, not alternatives

`AsyncIoManager` is the shard-facing storage interface. One instance per
shard, chosen by `AsyncIoManager::Instance` from the store mode:

```text
AsyncIoManager (abstract: ReadPage/WritePage/ReadSegments/Manifest ops/...)
├── MemStoreMgr        store_path empty — pages and manifests in RAM (tests)
└── IouringMgr         local filesystem over io_uring — the substrate
    ├── CloudStoreMgr  + object storage sync; local files become a cache
    └── StandbyStoreMgr + rsync pull-through from a master
```

The two remote managers *extend* the local one: local manifest and page
semantics stay identical, which is what keeps recovery (doc 06) uniform
across modes. New backends should subclass within this contract and must
route completions back through the owning shard (doc 04).

## IouringMgr (local substrate)

Owns the shard's `io_uring` (`io_queue_size` entries, DEFER_TASKRUN; a forced
`io_uring_enter` every 10 empty polls works around a CQE-delivery window that
otherwise deadlocks at high read concurrency — see the comment at
`kForceSubmitEveryNoOps`).

Responsibilities:

- **Page I/O** — `ReadPage`/`ReadPages` (batched, into pool buffers, fixed
  reads when the buffer is registered), `WritePage`. `ConvFilePageId` splits a
  `FilePageId` into `(file_id, offset)` by `pages_per_file_shift`, or by
  `value_pages_per_file_shift` when told the position belongs to the data
  stream of a separated partition (value files have their own size).
- **Device rate budget** (`RateBudget`, see `docs/design/io_qos.md` M4) —
  per-shard token buckets metering device **ops/sec** and **bytes/sec**,
  refilled lazily from the shard TSC clock once per event-loop iteration
  (`RefillAndWake` at the top of `Submit()`) and spent at the page-IO acquire
  sites (`ReadPage`/`ReadPages` cost 1 op + one page of bytes; `WritePage` and
  `SubmitMergedWrite` cost `WriteRateOps(bytes)` = `ceil(bytes /
  rate_limit_io_unit)` ops + `bytes`; a read of several pages of a value file
  (`ReadValuePages`, `ReadValueRanges`, via `AdmitRangeRead`) costs the same as
  a merged write of its length; `fdatasync` 1 op). Admission is **debt**: a task
  waits until the balance is positive, then subtracts its full cost (may go
  negative), so the long-run rate is exact and an IO larger than the bucket
  never deadlocks. There is **no completion-time release** — a rate budget
  meters issuance, so tokens are spent by sending and only time (refill)
  restores them. The budget is **partitioned by class**: foreground buckets
  refill at `(100 − rate_bg_ratio)%`, background (all write-path IO) at
  `rate_bg_ratio%`, or at `disk_write_limit_mbps` per disk with the foreground
  getting the rest. The writes' buckets, waiting zone and pace exist per disk
  (`RateBudget::DiskWrites`, `AdmitWrite`), refilled with the shard's share of
  that disk's limit. Reads of background tasks (`RateClass::BackgroundRead`) have
  buckets of their own, filled with what does not fit into the full foreground
  buckets and with at least a tenth of the foreground's refill while they need
  it (`RefillReads`); a large garbage collection read leaves its debt there, so
  no client read waits for it. Foreground may borrow the surplus of a disk
  that no write waits for (the other classes never borrow); admission is
  peek-and-grant — the refill charges the FIFO head's recorded cost before
  waking it. The background rate can be lower than its share: if the application
  announces its checkpoints (`EloqStore::BeginCheckpoint()`), a `WritePace` per
  shard and disk spreads the writes of each over the time until the next one, corrected
  once per second from `RefillAndWake`, and the foreground gets the rest.
  Per-disk limits (`disk_rate_limit_iops`/`disk_rate_limit_mbps`, on
  by default) are divided across shards by their partitions
  (`EloqStore::SetPartitions()`, until then evenly over all partition ids). A
  separate optional class-blind in-flight command window (`max_inflight_io`, off
  by default) is the only occupancy-style cap and *does* release per CQE in
  `PollComplete`; it charges 1 per page IO, `ceil(len / 256KB)` per merged write
  and per read of a value file, and 1 per batch fsync (`FdatasyncFiles`, tagged
  `BaseReqFsync` so the release can tell them from exempt metadata ops). Other
  metadata, manifest, bulk file/snapshot paths, and segment IO are exempt from
  both mechanisms. `GetIoQosStats()` (also `EloqStore::GetIoQosStats(shard_id)`)
  exposes the per-class rate counters (blocked count/us, admitted ops/bytes,
  borrowed ops) and the window's in-flight/high-water/blocked gauges. The M1/M2
  count budgets (`IoBudget`, `max_inflight_read`/`bg_read_ratio`) are
  **retired**; `max_inflight_write` now only sizes the write request pools.
- **FD cache** — `LruFD` per (partition, `TypedFileId`), doubly-linked LRU
  bounded by the shard's fd budget; `EvictFD` closes idle descriptors.
  Open/close exclusion per FD via a coroutine `Mutex`. Data files open with
  `O_DIRECT`. Directory FDs and the manifest FD are cached under sentinel
  TypedFileIds. `LruFD::Ref` is the RAII reference; eviction skips referenced
  FDs.
- **File creation and preallocation** — a data, value or segment file is
  created only by `CreateFile`: `OpenOrCreateFD` opens these files without
  `O_CREAT` and falls back to `CreateFile` on `ENOENT` (in cloud mode
  `OpenFile` answers `ENOENT` for a new file without asking the object
  store). `CreateFile` preallocates the file with `fallocate`, to the full
  file size: segment files always, data and value files in append mode. An
  append then fills space the file already has. An append that extends a
  file is an extending direct write, for which ext4 holds the file's lock
  until the device has finished, and a read of the same file waits behind it
  (measured by stalling writes only, for 0.5 s: reads of files being appended
  took up to 435 ms without preallocation, and none waited with it).
- **Appends go to io_uring's workers** — writes to data and value files in
  append mode carry `IOSQE_ASYNC` (`AppendsToPreallocated`). io_uring tries a
  write into preallocated space on the submitting thread, and there it can
  wait inside the file system: ext4 journals the file's timestamp update and
  waits while that buffer is being committed, which on the shard thread
  holds up every request of the shard (measured: 100 loop passes of 2 to
  30 ms in 65 s; with the workers, none). Extending appends were always run
  by the workers, so the threading is what it was. Segment writes are not
  changed.
- **Manifest ops** — `AppendManifest`, `SwitchManifest` (write temp +
  rename), `GetManifest` (buffered reader), archive/branch-manifest
  create/delete, `DropManifest`.
- **Append-mode merged writes** — small page writes destined for the same
  file tail are aggregated in `write_buf_` slots (`WriteBufferAggregator`,
  `SubmitMergedWrite`) into ~`write_buffer_size` chunks, cutting SQE and
  device-write counts.
- **Branch bookkeeping** — the authoritative in-memory
  `branch_file_mapping_` per partition (Get/SetBranchFileIdTerm,
  SetBranchFileMapping) with interned branch-name storage.
- **Registered buffers** — page-pool registration (fixed I/O), plus the
  zero-copy bootstrap (`BootstrapRing` with `GlobalMemoryConfig`): registers
  caller `GlobalRegisteredMemory` chunks or KV-cache pinned chunks, the
  private GC pool, and the pinned-write tail-scratch pool (doc 09).
- `ReadSegments`/`WriteSegments` — batched fixed I/O on segment files
  (doc 09).

**Value files.** A partition in the separated layout (doc 11) has a third
file class next to data and segment files: value files,
`value_<id>_<branch>_<term>`, with their own id sequence. `TypedFileId`
carries the class in its two low bits (`DataFileKey`, `SegmentFileKey`,
`ValueFileKey`), `TypedFileName` turns a typed id into the on-disk name, and
`BranchFileRange::max_value_file_id_` resolves a value file to its branch and
term. `ReadValuePages` reads consecutive pages of the value files into one
buffer, one request per run inside a file; `ReadValueRanges` reads several
such runs with all requests in flight together (scans read data pages ahead
with it); `WriteValuePage` and `SubmitMergedWrite` with a `ValueFileKey`
write them. In cloud mode they are uploaded, downloaded, cached and collected
like data files (doc 11, "Cloud mode"). A push to a backup node copies them
too (see below); the rsync job of `StandbyStoreMgr` does not, so a replica that
pulls refuses separated partitions.

## CloudStoreMgr (cloud overlay)

Local disk = bounded LRU cache of cloud objects; object store = durable copy.

- **Upload path**: as append-mode writes flush, `OnFileRangeWritePrepared`
  captures the written ranges into the task's `UploadState`; sealing a file
  (`OnDataFileSealed`) or committing (manifest append) uploads the
  file/manifest via `ObjectStore` upload tasks. A write request completes
  only after its uploads are acknowledged (`WaitPendingUploads`), so a
  completed write is durable in the object store, not merely on local disk.
  Cloud mode skips `fdatasync` entirely (local files are re-downloadable).
- **Download path**: a read missing its local file (`OpenFile` local miss)
  triggers `DownloadFile` into the cache and retries; `GetManifest` can fetch
  the manifest object; `RefreshManifest(tag)` pulls a newer/archived manifest
  before replay (used by reopen and auto-reopen, doc 03).
- **The growing file**: a partition's last data, segment and value file are
  appended to, and uploaded again under the same name, until the next file
  starts; the files before them never change. A node that caches files of a
  partition it does not own (a standby of the shard's owner) can therefore
  hold an old copy of the last one only. Which one that is, the manifest it
  has loaded tells (`BranchFileMapping`, `IsCompleteFile`), so the copy is
  dealt with whenever that manifest is replaced: `DetachShard` and a manifest
  download drop it (`DropGrowingFiles`), and a reopen downloads it again in
  place (`RefreshGrowingFile`), as running readers may have it open.
- **Cache management**: every cached file is tracked (`closed_files_` LRU,
  `used_local_space_` vs per-shard slice of `local_space_limit`).
  `ReserveCacheSpace` evicts closed files (the background `FileCleaner` task)
  before creating/downloading; "evicting path" keys serialize concurrent
  open-vs-unlink on the same filename. Partition directory removal is
  coordinated with directory-FD busy counts (`RegisterDirBusy` /
  `pending_dir_cleanup_`).
- **Warm restart**: with `allow_reuse_local_caches`,
  `RestoreLocalCacheState()` walks partition dirs at Init, re-registers
  reusable files into the LRU (removing `*.tmp` strays and empty dirs) so a
  restart doesn't re-download the working set. It removes the manifests and,
  of every branch and term, the last data, segment and value file: those may
  have been cached while they still grew.
- **Concurrency limits**: cloud ops take a slot (`AcquireCloudSlot`,
  `max_cloud_concurrency`) and a pooled `DirectIoBuffer`
  (`AcquireCloudBuffer`); both park the coroutine when exhausted.
- **Terms**: `ReadTermFile`, and `UpsertTermFile`, the attach-time CAS on
  `CURRENT_TERM_*` run from a task (docs 02, 06);
  `process_term_`/`partition_group_id_` stamp uploads and validate manifests.

## Cloud transport

Three layers, crossing the thread boundary exactly once each way:

1. **`ObjectStore`** (per shard) — task-facing API; wraps work items as
   `ObjectStore::{Download,Upload,List,Delete}Task` tagged with the owning
   `KvTask` and shard.
2. **`CloudStorageService`** (per store) — `cloud_request_threads` worker
   threads, each running a curl multi loop; jobs from a given shard always go
   to the same worker (curl handles are not thread-safe).
3. **`AsyncHttpManager`** (per shard, driven by the service worker) — builds
   signed HTTP requests via the pluggable `CloudBackend`
   (`include/storage/cloud_backend.h`; AWS S3 / GCS variants selected by
   `cloud_provider`), handles retry with backoff and error classification
   (`Timeout` vs `CloudErr` vs `OssInsufficientStorage`…), parses list
   responses.

Completion: the worker thread never touches task state; it enqueues the
finished `ObjectStore::Task` onto the owning shard's
`cloud_ready_tasks_` queue (`EnqueueCloudReadyTask`); the shard loop drains it
and resumes the waiting coroutine.

## StandbyStoreMgr + StandbyService (standby overlay)

`StandbyStoreMgr` fills local misses by *pulling from the master* instead of
an object store. `StandbyService` runs a single supervisor thread that spawns
bounded (`standby_max_concurrency`) rsync/ssh child processes (pidfd+epoll
supervision), with job types: rsync a partition's files, prepare/stage a
remote manifest (staged to temp + atomic rename before replay), list remote
partitions. Per-partition in-flight dedup; completions flow back through
per-shard ready queues (`ProcessReadyTasks`). Master address/store-paths are
hot-updatable (`UpdateStandbyMasterAddr/StorePaths`). A master in
`StandbyMaster` mode is just a local store whose directory layout replicas
may rsync.

## Pushing a shard to a backup node (`checkpoint_push`)

Instead of having a replica pull files on demand, the node that owns a data
store shard can keep a complete copy of it on another node's disks. The
embedder drives this, usually once per checkpoint. `CheckpointPusher`, one per
backup, runs on the owner:

1. Archive the partitions that changed (`GlobalArchiveRequest` with
   `SetPartitions` and `SetCollectFiles`), so that compaction and GC keep the
   files the push needs.
2. Send the files the archives refer to: first the full ones that the backup
   lacks, then the growing ones.
3. Send the archives' manifests, last. They keep the archive's tag in their
   names, so nothing on the backup opens them yet.
4. Delete the archives.

The backup then calls `InstallCheckpoint`, which first checks that all
manifests are there, then renames each to its partition's manifest name and
syncs the directories. A push that was cut off therefore changes nothing on the
backup, and one that arrived can be installed again after a crash. The store
of the backup sees the new state when it reopens those partitions
(`GlobalReopenRequest` with `SetPartitions`).

The first push to a backup is a copy of all partitions. The backup may have data
already, in files whose bytes differ from the owner's, so nothing is written
over them. The copy has a name, and goes to `.incoming_<name>/` in each store
path, which `PrepareCopy` has emptied. rsync takes a file from the live
partition where it can: an unchanged full one becomes a hard link, and a growing
one is copied and corrected. `InstallCheckpoint` then exchanges each partition's
directory with the copied one in a single rename (`RENAME_EXCHANGE`), moves the
partitions that the copy does not name out of the way, and deletes the rest. If
it is cut off, each partition is either the old or the new one. The backup's
store must not have the partitions open at that time. A store that opens skips
the copies' directories, and the next `PrepareCopy` deletes them.

- Later pushes send only the partitions they are told, into the live
  directories, and skip full files that an installed push has sent
  (`OnInstalled`).
- Files are allocated at their full size, so size and time do not show whether
  a growing file has changed: rsync compares its content, and the copy does not
  get the original's time. A full file's copy gets it once the content is on
  the backup's disk, so equal size and time do prove a complete copy.
- The empty part of a growing file becomes a hole on the backup. No one appends
  to the copy: a new owner starts files of its own term.
- A partition has one growing file per file class: the data file and, if it has
  them, the segment file and the value file that the next page goes to. For value
  files this is the file with the data stream's head (doc 11), and the files to
  send are those in the stream's live table.
- rsync 3.2.4 or later is needed on both nodes, and ssh without a password from
  the owner to the backup. The two nodes may have different store paths and
  weights.
- `WriteHasFullCopy` / `ReadHasFullCopy` keep a small record in the first store
  path (`HAS_FULL_COPY`) of whether the local files have ever been a complete
  copy. EloqStore itself does not use it; an embedder does, to tell whether a
  node may open them as the owner.

## DirectIoBuffer

`include/direct_io_buffer.h`: page-aligned, size-reserved buffers used for
non-page I/O (uploads, downloads, manifest snapshots, GC file reads), pooled
per shard (`direct_io_buffer_pool_size`, `non_page_io_batch_size` batching).
With `kv_separation` on, the upload states of write tasks leave a reserve of
the pool to downloads and uploads in flight (doc 11, "Cloud mode").
