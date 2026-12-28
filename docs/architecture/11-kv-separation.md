# 11. Key-value separation (the separated layout)

Source: `include/storage/data_stream.h`, `src/storage/data_stream.cpp`,
`include/storage/data_page.h` (`ValueKind`), `src/tasks/batch_write_task.cpp`
(`AppendValueEntry`, `RetireValue`), `src/tasks/task.cpp`
(`ReadPointedValue`), `src/tasks/scan_task.cpp` (`ScanIterator::ReadAhead`),
`src/tasks/background_write.cpp`
(`DoCompactValueFiles`), `include/storage/key_log.h`,
`src/storage/key_log.cpp`, `src/file_gc.cpp`, `include/kv_separation_stats.h`
(the counters), `tests/kv_separation.cpp`, `tests/key_log.cpp`, `db_stress/`
(stress and crash tests with `--kv_separation` and `--key_log`).

This doc describes what the code does. The design, its reasons and the parts
not built yet are in `docs/design/kv_separation.md` (see "Implementation
status" there).

## What it is

`KvOptions::kv_separation` (default off, requires `data_append_mode`; refused
with `standby_master_addr`, see "Standby" below) makes every partition
**created while it is on** use the separated layout. The layout is fixed for
the life of the partition and is recorded in its manifest. Classic and
separated partitions coexist in one store.

| | Classic | Separated |
| --- | --- | --- |
| Leaf of the tree | data page: key and value | **key page**: key and a pointer to the value |
| Where values are | in the leaves, in key order | in **data pages of value files**, in write order |
| A batch update of a key | reads its leaf, rewrites it | reads nothing when the key page is cached; appends the entry and rewrites the key page |
| Leaf cache | optional (`enable_data_page_cache`) | key pages are always cached |

A key page is an ordinary data page of the tree (`PageType::Data`, logical
`PageId`, mapped, linked to its siblings). Only the kind of its values
differs.

## Terms

- **Key page**: a leaf of a separated partition's tree.
- **Data page** (of a value file): a page in `DataPage` format that holds
  entries with their values. No logical id, not mapped, not linked, not
  cached.
- **Continuation page**: `PageType::Continuation`. Holds the rest of a value
  that does not fit in its data page.
- **Mapped stream**: index pages and key pages, appended to the **data files**
  (`data_<id>_<branch>_<term>`) through the page mapper, as in a classic
  partition.
- **Data stream**: data pages and continuation pages, appended to the **value
  files** (`value_<id>_<branch>_<term>`).
- **Position**: `value_file_id * pages_per_file + page_in_file`. The data
  stream has its own file-id sequence, so positions are consecutive across
  files. Has type `FilePageId` but is unrelated to mapped positions.
- **Value file size**: `pages_per_file` here is
  `1 << KvOptions::value_pages_per_file_shift`, not the data files'
  `pages_per_file_shift`. The default is 8 MiB (shift 11 with 4 KiB pages);
  the `value_file_size` key of the `[permanent]` section sets it from a size.
  It is small because the value file is the unit of data-page GC (space
  comes back one whole file at a time, and the partition's writes wait while
  a file is collected) and, in cloud mode, the unit of upload.
  It is permanent: every stored position encodes it. Code that splits a
  position must say which stream it belongs to
  (`ConvFilePageId(position, /*value_file=*/true)`,
  `KvOptions::PagesPerFileShift`); `DataStream` carries its own shift.
- **Live table**: value file id to the bytes of its entries that a key page
  still points to.
- **Sealed** file: a value file whose id is below the id of the file the
  head is in. The file the head is in is the **active tail**.

## Value kinds

`ValueKind` (doc 05) has four mutually exclusive kinds. A key page holds:

- `Pointer` for every value that is neither empty nor very large. The value
  bytes are a `ValuePointer`: `position(varint64) | entry_size(varint64)`.
- `Normal` with length zero for an empty value. Nothing goes to a value file.
- `VeryLarge`, exactly as a classic leaf holds it (doc 09).

`entry_size` is the number of bytes the entry occupies in the data stream:
its exact size inside its data page, or `h + n * page_size` for an overflow
entry with `n` continuation pages. `h` is less than a page, so both come back
by division. Timestamp and expire time are the key-page entry's own fields
and are authoritative; the data-page entry repeats them.

A pointer in a classic partition is reported as `KvError::Corrupted`.

## Values larger than a page

A value that does not fit in an empty data page (`IsOverflowKV`) becomes an
overflow entry of a data page, always the **last** entry of that page:

```text
position   p                                p+1             p+2
           data page                        continuation    continuation
           [ entries ... | overflow entry ] [ value bytes ] [ value bytes ]
```

- The entry's value field is `value_len(varint64)` followed by as many of the
  value's first bytes as the page has room for
  (`DataPageBuilder::AddOverflowHead`).
- Continuation pages follow at the next positions, possibly in the next
  value file(s): `checksum(8B) | type(1B) | head_fp(8B) | value bytes |
  padding`. `head_fp` is the position of the data page that holds the entry.
  A reader checks it on every continuation page.
- `overflow_pointers` and `OverflowPage` are not used.

## The data stream object

`DataStream` holds the head (next position) and the live table of one
partition. It is to the data stream what the page mapper is to the mapped
stream:

- `RootMeta::data_stream_` is the committed one; null means the partition is
  classic. A reader checks it once and keeps only a bool, because the object
  is replaced as a whole at commit.
- `MakeCowRoot` copies it into `CowRootMeta::data_stream_`; `UpdateRoot`
  installs the copy. A new partition gets one when the option is on.
- `AddLive` / `RetireLive` split an entry's bytes by file: the bytes inside
  the data page to that page's file, each continuation page in full to the
  file it is in. `RetireLive` CHECK-fails on underflow: the accounting is
  exact.
- A file leaves the table when its live bytes reach zero.
- `MappingSnapshot::value_files_` lists the files in the table at commit, so
  that file GC keeps them while a reader holds the snapshot.

## Write path

`BatchWriteTask::ApplyOnePage` runs on key pages as on classic leaves. What
differs:

- A new non-empty value is appended with `AppendValueEntry` to the open data
  page (`value_page_builder_`), whose position was allocated when the page
  was started, and the leaf gets the pointer. When the page is full it is
  written and the next one is started. The last page of a batch is written
  partly filled (`FinishValuePage`, at the end of `ApplyBatch`).
- An overflow entry closes its page; its continuation pages are written right
  after, so the stream is written strictly in order.
- `RetireValue` is the one place that releases what a leaf entry's value
  holds outside the leaf. For a pointer that is `DataStream::RetireLive`:
  arithmetic, no read. It is called for replaced, deleted, expired and
  truncated entries.
- Truncating the whole partition calls `DataStream::RetireAll`.
- `WriteTask` has a second append aggregator for the data stream
  (`AppendWritePage(..., value_stream)`), and one rule: it never waits for a
  write buffer while it holds one it has not submitted (it submits the other
  stream's buffer first when the pool is empty). Without it, tasks each
  holding one buffer and waiting for another would deadlock.
- Value files get their branch and term from the branch file ranges, through
  `BranchFileRange::max_value_file_id_` (`AllocateValuePage`).
- A key page the task rewrote or freed keeps its cached copy until the task
  commits. The old mapping snapshot is the live root until then, so every read
  in between resolves the page through it; `WriteTask` only records the page
  (`superseded_pages_`) and reclaims the cache slots right after `UpdateRoot`
  (`RecycleSupersededPages`). Reclaiming at the moment of the rewrite, as the
  classic leaf cache used to, turned every key page a batch touched into a
  leaf miss on the read path for the rest of the batch (measured: about 20% of
  point reads under a write storm). The rule applies to classic partitions
  with `enable_data_page_cache` as well. A partition without a committed root
  is the exception: `MakeCowRoot` gives the task one snapshot as both mappings
  and no reader is on it, so `SupersedeCachedPage` reclaims right away.

### Short key pages

A classic leaf is removed only when it has no entry left. A key page holds a
hundred entries or more, so deletes and expiries spread over the key space
would leave many short pages and almost no empty ones. A key page that a
batch leaves shorter than a quarter of the page size is therefore combined
with its left neighbour (`BatchWriteTask::CombineWithLeftPage`, called by
`FinishDataPage` for the page that replaces a leaf the batch did not split):

- **Merge.** If both fit in three quarters of a page, the regions of both
  are copied into one page with the left neighbour's id, and the short page
  leaves the tree the way an empty leaf does (`LeafLinkDelete`, `FreePage`,
  a deletion queued for the parent).
- **Even out.** If the left neighbour is longer than three quarters,
  `Redistribute` moves its last regions into the short page. The short page
  gets a new separator, the shortest key between the two pages; in the
  parent's change list it is inserted before the deletions already queued
  for pages the batch removed between the two, to keep the list in key
  order.
- **Otherwise** the page is written as it is.

Invariants:

- **Same parent only.** Entries move only between children of the index page
  on top of the stack, because the bound between two index pages is a
  separator in an upper level. The test is by key: the left neighbour's
  first key must not be below `LeftBound(false)`. A page's own separator
  being non-empty does not prove it: the batch may have removed every child
  before it.
- **The left neighbour is rewritten only if it changes.** When the batch has
  not touched it, it is looked at through the cache (`LoadDataPage`) and
  copied into `leaf_triple_[0]` only when one of the two cases applies.
- **Scope.** `merge_short_pages_` is set by `ApplyBatch` for the main tree of
  a separated partition: user batches, `CleanExpiredKeys` and GC relocation
  batches. The TTL tree, classic partitions and the page cut by a partial
  truncate keep the classic rule. Index pages are never merged.

`EloqStore::KeyPagesMerged()` and `KeyPagesEvened()` count the two outcomes
(the `key_pages_merged` and `key_pages_evened` counters, see Metrics).

## Read path

`ResolveValueOrMetadata` gets `separated` from the caller. For a pointer it
calls `ReadPointedValue`: read the data page at the position
(`AsyncIoManager::ReadValuePages`), seek the key in it, and for an overflow
entry read the continuation pages in ranges of at most
`non_page_io_batch_size`, checking type and `head_fp` of each. Compression is
that of the data-page entry.

`ReadValuePages` reads consecutive positions into one buffer with one request
per run inside a file, split at file boundaries. A run whose destination lies
in the registered page pool is a fixed read (`LookupPoolBufIndex` finds the
registered slice): the data page of a point read goes into a pool page, so it
is read the way a classic leaf is. Continuation pages, scan read-ahead and
data-page GC read into buffers that are not registered, with plain requests.

Expiry semantics are the classic ones: reads do not filter by expire time;
the write path and `CleanExpiredKeys` remove expired entries.

### Scans

`ScanIterator` walks key pages. For a separated partition it takes them from
the page cache, one per `PrefetchFromStack` call (a miss loads and caches the
page); the classic path reads `prefetch_page_num` leaves from storage per
batch, which would be one read after the other here.

`ResolveValue` of a pointer entry looks for the data page among the pages
read ahead (`ReadAheadPage`). When it is not there, `ReadAhead` walks the
entries from the current one to the end of the key page, bounded by what the
request can still take (`page_entries_`, `page_size_`), by the end key of
the scan (`ScanIterator::SetEndKey`) and by `kReadAheadPages` (128), collects
the positions of their data pages, sorts
them, drops duplicates, merges adjacent positions into
`AsyncIoManager::ValuePageRange`s and reads them with
`AsyncIoManager::ReadValueRanges`: all requests are sent before the task
waits, one request per run of pages inside a value file, every page verified
by its checksum. The pages stay in the iterator's buffer, in position order,
until the next `ReadAhead`. `ReadPointedValue` then gets the page as
`head_page` and reads nothing but the continuation pages of an overflow
value.

The end key matters for a scan of a short key range with no entry limit:
without it the read-ahead took the data pages of the rest of the key page,
for entries the scan never returns. The stress tool's range scans read 5.0
data pages per entry returned before the bound and 1.27 with it (values of
100 to 6,000 bytes, so about a third of them have a continuation page).

Right after a load in key order the pages of a run are adjacent and merge
into a few ranges. After scattered updates there is about one page per
entry: the number of reads is the same as resolving each pointer by itself,
but they are in flight together. Scans of the TTL tree and of classic
partitions are unchanged.

## Manifest

A separated partition appends one section to the snapshot payload and one to
each log payload, after the segment sections (layouts in
`include/storage/root_meta.h`). The presence of the snapshot section is what
marks the partition as separated, so it always writes the segment section,
even when empty.

- Snapshot: layout version, head, the value-file maximum of each branch
  range, the whole live table.
- Log: head, the maxima, and the absolute live bytes of each file changed
  since the last record (zero removes the file). Replay is idempotent.
- `max_value_file_id_` is not part of the serialized `BranchFileMapping`,
  so a classic partition's manifest is byte-identical to before.
- `Replayer::GetDataStream` applies the term-change rule: in cloud and
  standby modes a process with another term leaves the tail file
  (`LeaveTailFile`). A branch starts its stream at the next value file id.
- Archives carry the section, which pins the files in their live table.

## Key log

With `KvOptions::key_log` (default off; the data store service turns it on
together with `kv_separation`) a commit does not write the key and index pages
it changed. It writes the changed entries to a small file, a part of
the partition's key log, and the pages stay in the cache. The design and its
reasons are in `docs/design/key_log.md`. The option is not permanent: without it
the next commit writes the pages and drops the log.

- **Terms.** The *base* is the tree as the data files hold it. A *logged
  commit* writes a log part; a *write-back* writes every page that is in
  memory only and empties the log. An *unwritten page* is one that only the
  log covers.
- **Commit** (`WriteTask::UpdateMeta`). `CanCommitToLog` decides: the log
  stays within `KeyLogLimit()` (`key_log_limit`, scaled per partition so that
  write-backs spread out), and the shard's unwritten pages within three
  quarters of the page cache. A logged commit writes and syncs its part before
  `FlushManifest`, whose record then carries the base's roots, no mapping
  change, and the list of parts. A write-back (`WriteBackPages`) writes copies
  of the pages and one record with every mapping change since the base.
- **In memory.** `RootMeta::key_log_` holds the list, the base's mapping and
  its roots. The list is empty exactly when there is no base. An unwritten
  page is a `MemCachedPage` without a file page. It is on no eviction list,
  and every `MappingSnapshot` that uses it holds it (`held_pages_`). It
  becomes an ordinary cached page once the manifest of the write-back is
  durable (`FinishWriteBack`), and a write-back that fails leaves it as it was.
- **Opening a partition.** `PageManager::ApplyKeyLog` reads the parts, keeps
  the last entry of each key and applies them in one pass through the leaf
  merge (`BatchWriteTask::ReplayKeyLog`), on the stack of the task that needs
  the partition. An entry is applied as it is: no timestamp check, no expiry,
  no change to the live table.
- **The base lists no value files.** Its key pages may point into files that
  are gone. Nobody reads through it, and the log replaces each such entry.
- **Compaction** (`BackgroundWrite::Compact`). Data-page GC logs the pointers
  it changes. The pass over the data files needs every page to be in one, so
  a round commits first, and goes on to the data files only when they are over
  their limit, after a write-back.
- **Archives** carry the base and the list of parts. A **branch** starts from
  a write-back, without a log.

## Garbage collection

Two collectors, both inside `BackgroundWrite::Compact`, then file GC:

| | Mapped-page GC | Data-page GC |
| --- | --- | --- |
| Collects | index and key pages, in data files | data and continuation pages, in value files |
| Knows what is live from | the page mapping | the key pages, file by file via the live table |
| Moves | whole pages | live entries, then rewrites their key pages |
| Code | `DoCompactDataFile` | `DoCompactValueFiles` |

Data-page GC (`DoCompactValueFiles`):

1. `DataStream::SelectVictims`: sealed files with
   `live * file_amplify_factor < file size`, if the sealed files together
   exceed the factor. A sealed file counts by its full size even when it was
   sealed before it was full (term change, branch creation). The victims come
   least live first and are collected in that order.
2. Each victim is read front to back with unverified range reads of
   `kValueGcReadBytes` (128 KB); checksums are checked per page. A page that
   is not a valid data page is skipped.
3. An entry is live when its key page holds a pointer to this page's position
   (`FindLivePointer`). Live normal entries are packed into new data pages
   (`PackRelocatedEntries`), sorted page by page: the format wants order
   inside a page and there is none across the pages GC writes. A live
   overflow value is copied to a page run of its own, one read batch at a
   time (`RelocateOverflowValue`), also when it runs into other files or
   enters the victim from an earlier file (found through `head_fp`).
4. Reconciliation: the live bytes found in a victim must equal its live
   bytes in the table. Reading stops early once they do. A victim that falls
   short holds live entries the round could not read: it is not emptied and
   is reported.
5. The location records are applied through the leaf merge as a relocation
   batch (`BatchWriteTask::relocating_`): the merge condition is identity,
   and the entry keeps its timestamp and expire time.

`BackgroundWrite` derives from `BatchWriteTask` for step 5.

**The round hands the partition to a waiting write.** A round is a write
task: the partition's writes wait behind it. Taking every victim in one round
made them wait for the whole backlog (measured with 8 MiB value files: 37
files a round, and write stretches of 6 to 19 seconds with nothing completed,
followed by a catch-up burst that hurt reads). So after each victim the round
checks two things and ends there when both hold:

- the sealed files, without the victims done so far, are back at or under
  the trigger threshold (`DataStream::AmplificationExcess` minus the
  `GcGain` of each victim done is zero or less);
- somebody is waiting: a write for this partition
  (`Shard::HasWaitingWrite`), or another partition for one of the shard's
  compaction rounds (`Shard::HasWaitingCompact`, see below).

The first condition is what keeps GC from falling behind: under a steady
write load a write is always waiting, and a round that yielded after every
file collected less than the writes added (measured: the store ended 53%
larger). Least-live-first order gets under the threshold in the fewest
files. With nobody waiting the round collects every victim, as before. The
victims left over stay in the live table and need no re-queue: the partition
is under the threshold, and the commit trigger queues the next round when
writes take it over again. The value file is the unit here, which is one
reason it is small (see Terms).

**A limited number of files per round.** With the key log a round that the
store starts itself collects at most `max_compact_value_files` files (default
16). If the partition is still over the threshold then, the round puts it at
the end of the shard's line for the next one (`Shard::WaitForNextCompact()`),
so its waiting writes run first and the partitions take turns. With
`max_write_tasks_per_disk` it ends even earlier if others wait for the disk
(doc 04). Without the
limit, a partition far over the threshold keeps its round until it is back
under it. Measured on 2026-12-27, 250,000 SETs/s of 1 KB on 14 shards: rounds
of 90 s and more. A checkpoint of EloqKV has to write to every partition of a
shard before the next one starts, so the shard's unsaved keys filled its memory
meanwhile. The garbage still shrinks: at factor F a round over the threshold
frees at least (F - 1) / F of the files it collects. Without the key log there
is no limit, because every round writes each key page it changes, and small
rounds would write the same pages again and again. With 16 files the same load
had rounds of 7 to 8 s on all shards, at most 10 s. Rounds asked for with a
`CompactRequest`, and those before an archive or a branch, are not limited.

**One round at a time per shard.** A waiting write waits for the round to
finish its current victim, and how long that takes depends on how many rounds
share the shard's background I/O. With `max_compact_concurrency` at its
default of 1 (doc 04) a shard gives all of it to one partition; the other
partitions that are due wait their turn and keep accepting writes, and the
running round makes room for them under the rule above. Measured with 128
partitions on 16 shards that cross the threshold in the same second, 3 KB
values at 120,000 keys/s: without a limit a batch write waited 0.2 s for its
partition in the worst seconds and the write rate fell to 88,000 keys/s for a
second at a time; with one round per shard the worst second was 115,000 and
the wait 21 ms. The rounds collected the same number of files either way.

Because a round can end before it reaches a victim, the rule for a victim
that begins in the middle of a value does not ask whether the file holding
the value's entry is a victim but whether it was already scanned in this
round; if not, the value is relocated from here and its entry is skipped
should the round reach that file later (`relocated_heads`).

**The round must give the thread back by itself.** With the key pages cached,
nothing in steps 2 to 5 waits for I/O except the victim reads and the page
writes, and what happens between two of them is CPU work in proportion to the
entries read: one tree lookup per entry, about 0.7 microseconds each. Measured
on 1 KB values, a 1 MiB read batch was 1,021 lookups and about 0.76 ms in one
stretch (89% lookups, 8% checksums), and sorting a round's relocation records
before step 5 was another 4 ms; every foreground request of the shard waits
that long. So:

- the read batch is 128 KB, not `non_page_io_batch_size`;
- the scan polls `MaybeYield()` per page and per entry (at both points
  nothing is borrowed from the cache: the pages are in the task's buffer);
- `PackRelocatedEntries` sorts only the entries that can share the next page;
- the relocation records are sorted with `HeapSortWithYield`;
- their list grows and is emptied a few records at a time (`GrowRelocations`,
  `ClearRelocations`): a vector doubling by itself moved a hundred thousand
  records in one stretch of about 1.4 ms, four times a round.

Either the smaller batch or the polls remove the scan stretches (38,118
stretches of 256 microseconds or more became 151 and 222 in the same run;
both together, 95); only the yielding sort removes the 4 ms one.

Mapped-page GC then runs in the same task. Two rules keep it from moving a
stale key page: it takes a cached copy only through the task's own mapping
and only if the copy is at the selected position, and the task waits for the
key-page writes of data-page GC (`WaitWrite`) before it starts.

The commit trigger is in `WriteTask::UpdateMeta`: the partition is flagged
for compaction when `SelectVictims` is not empty.

File GC treats value files as a third class: `BuildRetainedValueFiles` (live
snapshots), the live tables of branch and archive manifests on disk
(`ProcessOneManifest`), the in-flight guard
(`BranchGuard::least_unflushed_value_file_id_`, the head's file), and
`DeleteUnreferencedLocalValueFiles`.

## Cloud mode

Value files are files of the local cache over objects of the same name, like
data files (doc 07). What is specific to a second append stream:

- **One upload state per stream.** `WriteTask` has `upload_state_` (data
  files, and the manifest once the data file is uploaded) and
  `value_upload_state_`; `MutableUploadState(value_stream)` picks one, and
  `CloudStoreMgr::OnFileRangeWritePrepared` and `UploadFile` pick by the
  file's class. A sealed value file is uploaded while the task goes on
  (`OnDataFileSealed` with a `ValueFileKey`); the commit uploads both tails
  (`SyncFiles`, which allows one dirty file per stream) and then writes the
  manifest.
- **Cloud buffers.** An upload state holds a cloud buffer as large as a file
  (the larger of the two file sizes) for most of a task. With
  `kv_separation` on, upload states never take the pool's reserve
  (`KvOptions::CloudBufferReserve`: a quarter of
  `direct_io_buffer_pool_size`, between 1 and 4), which is left for
  downloads and for uploads in flight, so a task that holds its upload
  buffers and needs a download always gets a buffer
  (`CloudStoreMgr::AcquireUploadStateBuffers`, counted in
  `upload_state_buffers_` until the buffer is back in the pool). A task of a
  separated partition takes both buffers in one step and before its write
  buffer, and submits the other stream's write buffer before it waits for a
  replacement after a seal (`WriteTask::EnsureUploadBuffersBeforeWrite`).
  `ReleaseCloudBuffer` wakes every waiter, since they wait for different
  things. The pool must hold at least 3 buffers (0 = no limit);
  `ValidateOptions` rejects a smaller one.
- **Cache.** `RestoreLocalCacheState` accepts value files and drops the
  newest one, like the newest data file. `EstimateFileSize` and `CreateFile`
  account a value file by `ValueFileSize()`. Prewarm lists and downloads
  value files (`PrewarmFile::is_value`).
- **File GC.** `ExecuteCloudGC` classifies value files and deletes those
  that are neither retained nor guarded (`DeleteUnreferencedCloudValueFiles`,
  the rule of the local version), then schedules the cleanup of their cached
  copies. `CloudStoreMgr::DeleteBranchFiles` deletes a branch's value files
  with its data files.

## Standby

- **Pushed copies** (`CheckpointPusher`, doc 07) work in both layouts.
  `CreateArchive` lists the value files in the live table of the archive
  (`ArchivedFiles::value_files_`) and the file with the stream's head
  (`value_file_end_`). The files before that one are sealed and sent once; it may
  still grow and is compared by content on every push. The backup keeps the
  value files that its manifest names, and its local file GC deletes the others
  after each reopen. When it takes over it leaves the tail file, as after any
  change of the term.
- **A replica that pulls** (`standby_master_addr`) copies data files only. It
  does not start with `kv_separation`, and `Replayer` refuses the manifest of a
  separated partition there (`UnsupportedFormat`) rather than open it without
  its values.

## Metrics

`KvSeparationStats` (`include/kv_separation_stats.h`) is a plain snapshot of
the counters of the layout. Each shard owns the atomics behind it
(`Shard::KvSepCounters()`, one writer, relaxed) and every count is taken on
the shard's thread at the place the work happens. They start at zero when the
store starts.

Where they come out:

- `EloqStore::GetKvSeparationStats()` sums the shards;
  `GetKvSeparationStats(shard_id)` gives one. Callable from any thread.
- With `ELOQSTORE_WITH_TXSERVICE`, each field is a metric of the shard's
  meter, named `eloqstore_kvsep_<field>` (`KvSeparationMetricNames`): a
  counter, or a gauge for the fields that are current values.
  `Shard::WorkOneRound` exports them with the other gauges, every 1,000 rounds,
  a counter as its increase since the last export.
- `db_stress` logs the fields that are not zero as one `kv_separation stats:`
  line (see Stress and crash tests).

The fields, by group (`KvSeparationStats::Name` gives the exact names):

| Group | Fields | Notes |
| --- | --- | --- |
| Key-page cache | `key_page_hits_*`, `key_page_misses_*` for `write`, `read`, `gc` | By the type of the running task: batch write, compaction, everything else. Counted in `LoadDataPage` and `LoadDataPageForUpdate`, so the leaves of a classic partition with `enable_data_page_cache` count too. |
| Reads of batch writes | `write_page_reads_key`, `_index`, `_other` | Pages a batch-write task read from data files, by page type (`IouringMgr::ReadPage`, `ReadPages`). With the key pages cached all three stay at zero in a separated partition; a classic partition without a leaf cache reads every leaf it changes. |
| Cloud tail uploads | `upload_prefix_reads_data`, `upload_prefix_bytes_data`, `..._value` | A commit uploads the tail file of each stream whole. The part earlier tasks wrote is not in the task's cloud buffer and is read back from the local file (`CloudStoreMgr::UploadFile`). |
| Range reads of the data stream | `value_read_requests_*`, `value_read_pages_*`, `value_read_splits_*` for `point`, `scan`, `gc`, `other` | A request is one device read, a run of pages inside one value file; a split is a range that crossed a file boundary. `other` is any task that is not a read, a scan or a compaction: nothing is expected there. |
| Overflow values | `overflow_values_written`, `overflow_continuation_pages`, `overflow_values_crossing_file` | Written by batch writes and by GC relocation alike. |
| Space | `value_bytes_written`, gauges `value_file_bytes` and `value_live_bytes` | The gauges are the live tables of the partitions whose root is in memory, files at their full size. `PageManager::SetDataStream` is the one place a committed stream changes (load, commit, drop, eviction of the root) and keeps them in step. Their ratio is the live share of the value files. |
| Data-page GC | `value_gc_rounds`, `_round_us`, `_victims`, `_rounds_ended_early`, `_unreconciled`, `_entries_relocated`, `_key_pages_rewritten`, `_bytes_read`, `_bytes_read_outside` | `_bytes_read_outside` is the part read from files that are not victims of the round: pieces of overflow values that reach into other files. |
| GC efficiency | `value_gc_reclaimed_bytes`, `value_gc_relocated_bytes`, `value_gc_key_page_bytes` | Reclaimed is the size of the files a round emptied: every file it took live bytes from that has none left after the relocation batch. `ValueFileReclamationEfficiency()` is reclaimed over relocated; `OverallGcEfficiency()` adds the key pages to the divisor. A value-file ratio that stays at or under 1 means rounds rewrite value files without gaining space (see "Fresh files that are already victims" in the design). |
| Mapped-page GC | `mapped_gc_files`, `mapped_gc_key_pages_cached`, `_index_pages_cached`, `_key_pages_read`, `_index_pages_read`, `_other_pages_read` | Both layouts. "Key pages" are leaves (`PageType::Data`). |
| Dead files and file GC | `value_files_dead`, `value_files_deleted`, `value_file_bytes_deleted`, `file_gc_passes`, `file_gc_passes_compaction`, `file_gc_requests_dead_files` | A file is dead when it leaves the live table in a committed write (`DataStream::TakeNewlyDead`). Dead minus deleted is what waits for file GC. In cloud mode the files counted as deleted are the objects. |
| Scans | `scan_entries_returned` | Entries returned from separated partitions. With `value_read_pages_scan` it gives the data pages read per entry. |
| Short key pages | `key_pages_merged`, `key_pages_evened` | See Short key pages. |
| Key log | `key_log_parts`, `key_log_bytes`, `key_log_write_backs`, `key_log_pages_written_back`, `key_log_no_room`, gauge `unwritten_page_bytes` | See `docs/design/key_log.md`. `key_log_no_room` counts commits that wrote their pages because the pages in memory only had used up their share of the cache: if it keeps growing, the cache is too small for the log to save anything. |

Per-partition numbers are not exported: a metric per partition would be a
time series per partition. The two space gauges are the per-shard sums.

## Stress and crash tests

`db_stress` (`db_stress/README.md`) runs on the layout with
`--kv_separation=true` (`--data_append_mode=true` is required);
`--value_pages_per_file_shift` and `--max_compact_concurrency` set the other
two options. `crash_test.py` passes the flags through; the layout options are
permanent, so they go on the command line and are never picked at random
between two runs over the same data.

What the tool checks is the same as for a classic partition: every read,
floor and scan against the expected values, and after a kill the whole
database against the state the tool recorded. Its batched mode writes ten
keys per batch and checks with a scan that all ten carry the same value, so a
scan must never see half of a batch.

Kill points (debug builds, `TEST_KILL_POINT`) that the layout's write path
passes:

| Kill point | Where | State left behind |
| --- | --- | --- |
| `WriteBuffer` | `IouringMgr::SubmitMergedWrite`: every page written in append mode, of either stream | part of a task's pages on disk, no manifest record |
| `OpenOrCreateFD:CreateFile` | a new data or value file | an empty, preallocated file |
| `ValueGc:Relocated` | `DoCompactValueFiles`, after the live entries are copied | copies in new value files that no key page points to |
| `ValueGc:KeyPages` | after the relocation batch | key pages pointing at the copies, written but not in the manifest |
| `KeyLog:PartWritten` | `WriteKeyLogPart`, with `--key_log` | a log part that no manifest lists; the next commit replaces it |
| `AppendManifest:Write`, `:Sync` | the commit | everything of the task written, the record missing or torn |

In each case the manifest decides: without the record the head of the data
stream and the live table are the old ones, and no key page of the committed
tree points at a page written past that head. The next task writes over
those pages, or, where the restart leaves the tail file (another term, in
cloud mode), they stay in it as garbage the live table never counted.

## Binaries without the layout

A separated partition is refused by any binary that carries the manifest
guard of doc 06, with or without this layout: its manifest records end with
the separated layout section, which such a binary does not know, so `Replay`
returns `KvError::UnsupportedFormat` and nothing of the partition is read,
written or deleted. A binary older than the guard ignores the section and
corrupts the partition. The guard therefore has to be in every production
binary before `kv_separation` is turned on anywhere. This binary treats its
own section the same way: a version byte it does not know, or bytes after the
section, and the partition is refused.
