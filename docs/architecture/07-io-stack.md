# I/O Stack

Source: `include/async_io_manager.h`, `src/async_io_manager.cpp`,
`include/storage/object_store.h`, `src/storage/object_store.cpp`,
`include/storage/cloud_backend.h`, `src/storage/cloud_backend.cpp`,
`include/cloud_storage_service.h`, `src/cloud_storage_service.cpp`,
`include/standby_service.h`, `src/standby_service.cpp`,
`include/direct_io_buffer.h`.

## Layering, not alternatives

`AsyncIoManager` is the shard-facing storage interface. One instance per
shard, chosen by `AsyncIoManager::Instance` from the store mode:

```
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
like data files (doc 11, "Cloud mode"). Standby replication of value files is
not implemented yet, and `kv_separation` is refused with a standby.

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
  restart doesn't re-download the working set.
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

## DirectIoBuffer

`include/direct_io_buffer.h`: page-aligned, size-reserved buffers used for
non-page I/O (uploads, downloads, manifest snapshots, GC file reads), pooled
per shard (`direct_io_buffer_pool_size`, `non_page_io_batch_size` batching).
With `kv_separation` on, the upload states of write tasks leave a reserve of
the pool to downloads and uploads in flight (doc 11, "Cloud mode").
