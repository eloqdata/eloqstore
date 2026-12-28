# Key-Value Separation: Key Pages and Batch-Ordered Data Pages

## Status

Design of 2026-12-22, partly implemented. See
[Implementation status](#implementation-status) for what is in the code and
what is not yet.

Sizes, ratios and I/O counts are estimates derived from the page encodings and
from reasoning about the write path. None of them has been measured, except
the packing of data pages, which a review measured with the existing builder
(see
[Fresh files that are already victims](#fresh-files-that-are-already-victims)).
The choices that most need measurement are listed under
[Open questions](#open-questions).

## Summary

Today a batch write reads every leaf it touches and writes it back, so a batch
does roughly one background read per page written. Those reads compete with
foreground reads for the device.

This proposal adds a second partition layout, the **separated layout**:

- The leaf of the tree stays a data page in today's format, but its values
  become **pointers**, a new value type. An entry holds the key, its timestamp
  and its expire time, and in place of the value the position and size of the
  entry that holds the value. Such a leaf is called a **key page**.
- The entries themselves go to **data pages** in separate files. These keep
  today's format too but are filled in batch order. A batch's entries are
  packed into fresh pages and appended. A data page is never read to be
  modified. A value too large for one page continues in the pages that follow
  its entry, with no chain of overflow pages.
- Key pages are cached, by the existing data-page cache. A batch write decides
  everything from the key page, so the write path reads nothing as long as the
  key pages it touches are cached.

What it costs:

- Memory: one cached index entry per key instead of one per data page.
- A point read takes two I/Os when its key page is not cached.
- For data pages, space reclamation moves from whole pages to individual
  entries, which needs per-file accounting in the manifest and a new garbage
  collector. Index and key pages keep today's compaction.
- Range scans lose locality as keys are updated.

The layout is opt-in and is chosen per partition when the partition is
created. Existing partitions keep the classic layout and stay readable.

## Problem

In the classic layout a batch write merges its sorted changes into the tree
leaf by leaf (`BatchWriteTask::ApplyOnePage` in
`src/tasks/batch_write_task.cpp`). For every leaf it touches it:

1. loads the leaf (`LoadDataPageForUpdate` in `src/tasks/task.cpp`), which is
   a storage read unless the optional data-page cache holds it;
2. merges the changes and writes the rebuilt leaf to a new location.

With updates spread across the key space, each updated key touches a
different leaf, so the batch performs one 4 KiB random read for each 4 KiB
page it writes. Prior experiments by the proposal's author observed that these
background reads raise foreground read tail latency. This document takes that
as the motivating observation.

Enlarging the data-page cache does not fix it. Leaves carry the values, so the
leaf level is about as large as the data set and cannot be kept in memory.

## Goals

- A batch write performs no storage read for a key whose key page is cached.
- A point read stays at one storage read when its key page is cached.
- Lookups of missing keys need no storage read.
- Classic partitions keep working unchanged, in the same store, with no
  manifest or page format change.
- No change to the request API, the C ABI, or the SDKs.

## Non-goals

- Converting an existing partition between layouts.
- Avoiding the key-page rewrite on every update. Two ways to do that are
  described under [Alternatives considered](#alternatives-considered); both
  are left as follow-ups.
- Supporting the separated layout without `data_append_mode`.
- Per-table selection of the layout. `KvOptions` has no per-table settings
  today, so the option is store-wide.
- Caching the data pages in value files. Only index pages and key pages are
  cached.
- Storing small values in the key page. Only an empty value and a very large
  value skip the data page. The format would allow it later.
- Loading key pages ahead of use when a partition is opened. The first version
  loads them on demand.
- Letting a small partition use a single append stream. Every separated
  partition has two.
- A size limit on a GC round. A round covers the whole partition.
- Changing how very large values (segment files) are stored.

## Workload assumptions

The design is sized for the following, as stated by the proposal's author.
Where one does not hold, the layout still works but its costs change as noted.

- **Batches are large.** A batch for one partition is usually much larger than
  a data page. The partly filled page that ends each batch is therefore a
  small share of what the batch writes.
- **Key pages fit in the cache.** In the vast majority of deployments the key
  pages of the open partitions fit in `buffer_pool_size`. When they do not,
  see [Memory and sizing](#memory-and-sizing).
- **Timestamps are microseconds.** The key-entry sizes under
  [Memory and sizing](#memory-and-sizing) are computed for that unit.

## Background: the classic layout

Details are in [05-btree-and-page-formats.md](../architecture/05-btree-and-page-formats.md),
[06-persistence-and-recovery.md](../architecture/06-persistence-and-recovery.md)
and [08-data-lifecycle.md](../architecture/08-data-lifecycle.md). The facts
this design depends on:

- Index pages hold `separator key -> child PageId` and are cached in the
  per-shard `PageManager` pool (`buffer_pool_size`). They are evictable; a
  missing one is loaded on demand.
- Data pages hold sorted entries: prefix-compressed key, value, timestamp
  delta, optional expire time. Four flag bits in the value-length field
  (`ValLenBit`) mark overflow, expire-present and the compression kind; both
  compression bits set means a very large value stored in segment files. A
  very large value is never also marked overflow, so one combination of the
  four bits is unused.
- A value too large for a data page is stored in overflow pages, each with its
  own logical `PageId`. The data-page entry holds the first
  `overflow_pointers` ids (16 by default), and the last page of each group
  holds the ids of the next group.
- A `PageId` is logical. `PageMapper` maps it to a `FilePageId`. A rewritten
  page keeps its `PageId` and gets a new location, so its parent does not
  change.
- In append mode, pages are only ever appended. A manifest record commits the
  mapping changes of one write task.
- Compaction (`BackgroundWrite::DoCompactDataFile`) finds the live pages of
  each file by sorting the whole mapping table, then moves the live pages of
  under-used files to the tail. It moves whole pages only, which is a mapping
  change and never touches the index.
- File GC deletes a file once no manifest, archive or mapping references it.

## Design overview

```text
classic                               separated

index pages                           index pages
      |                                     |
data page (leaf, key order)           key page (leaf, key order, cached)
  key -> value                          a data page whose values are
                                        pointers: key -> position, size
                                            |
                                      data page (value file, batch order)
                                        key -> value
```

| Aspect | Classic | Separated |
| --- | --- | --- |
| Leaf of the tree | data page holding the values | key page: a data page holding pointers |
| Lowest cached level | one entry per data page | one entry per key |
| Data page contents | adjacent keys | keys written by one batch |
| Data page on update | read, merged, rewritten | never read or rewritten |
| Where the write decides | old data page | key page |
| Data page address | logical `PageId`, through the mapping table | position in a value file, stored in the pointer |
| File classes | data files, plus segment files | data files for index and key pages, value files for data pages, plus segment files |
| Value larger than a page | chain of overflow pages, each with a logical `PageId` | the pages that follow its data-page entry, with no ids |
| Unit of garbage | whole page | single entry |
| Garbage collection | one compaction, driven by the page mapping | two kinds: mapped pages by the page mapping, data pages by live bytes per file |
| Sibling links | between data pages | between key pages; none between data pages |
| Cached pages | index pages, optionally data pages | index pages and key pages |

A key page is not a new page type. It is a data page of the tree whose values
are pointers, so the page format, `DataPageBuilder`, `DataPageIter` and the
leaf write path are reused. They gain one value type and are otherwise as they
are, and index pages are unchanged byte for byte. The pages in
value files are data pages in the same format, holding the entries
themselves. The only new page type is the continuation page, which holds the
rest of a value too large for one page.

This document says **key page** for the leaf in the tree and **data page** for
the page in a value file.

## On-disk formats

### Key page

A key page is not a new kind of page. It is a data page of the tree, in
today's `DataPage` format and with `PageType::Data`, in the place data pages
have today: under the lowest index level, with a logical `PageId`, an entry in
the page mapping and links to its neighbours. The page layout and the
encoding of an entry do not change. What differs is the type of the values it
holds, which `DataPageBuilder` and `DataPageIter` have to learn (see
[Value kind](#value-kind)).

The value-length field of a data-page entry carries four flag bits
(`ValLenBit`). Three of them already say how the value bytes are to be read:

| Overflow bit | Compression bits | Value type | Value bytes |
| --- | --- | --- | --- |
| 0 | `00`, `01`, `10` | normal | the value, possibly compressed |
| 1 | `00`, `01`, `10` | overflow | where the rest of the value is |
| 0 | `11` | very large | segment encoding (doc 09) |
| 1 | `11` | **pointer** (new) | position and size of a data-page entry |

The fourth bit, Expire, is independent of the type.

The last combination is unused today: `DataPageBuilder::Add` asserts that a
very large value is never also marked overflow. So the pointer type needs no
new bit and no change to the layout of the field, and a classic partition
never contains it. It is also the last free combination. One more value type
would need a fifth bit or a sub-type inside the value bytes.

The value bytes of a pointer:

```text
position(varint64) | entry_size(varint64)
```

- `position` is the position of the data page that holds the entry. It is a
  `FilePageId` in the value files (see [Append streams](#append-streams)). A
  data page in a value file has no logical `PageId` and no entry in the
  mapping table. It is never moved, so the indirection would buy nothing.
- `entry_size` is the number of bytes the entry occupies in the data stream.
  For an entry that fits in its data page it is the exact size of the
  data-page entry, as `DataPageBuilder::CalculateDelta` reports it when the
  entry is added. For an overflow entry it also covers the continuation pages
  (see [Overflow values](#overflow-values)). It drives space accounting.

The timestamp and the expire time are the fields every data-page entry has.
They belong to the key, not to the pointer, and the key page is the authority
for them: the write path and the read path decide from them without reading
the data page the pointer names. That data page repeats them, which keeps it
self-describing. In a batch-ordered page the timestamps are close together, so
the repeated copy costs about one to three bytes per entry.

A key page of a separated partition holds three of the four types:

- **Pointer**, for every value that is neither empty nor very large.
- **Normal, with length zero**, for an empty value. Nothing is written to a
  value file for it.
- **Very large**, exactly as a classic leaf holds it. The segment encoding
  sits in the key page and nothing is written to a value file, so the segment
  ids are at hand when the value is replaced or deleted.

The classic overflow type does not appear in a key page.

The type is per entry, so one page can mix them. Keeping small values in the
key page as normal values would need no format change. It is a policy the
first version does not use (see [Non-goals](#non-goals)).

Key pages are cached by the existing data-page cache, in the same pool and LRU
as index pages. A key page enters the cache when it is written
(`WriteTask::WritePage`) and when a read loads it (`LoadDataPage`). For the
key pages of a separated partition the cache is always on, whatever
`enable_data_page_cache` says.

### Value kind

The existing builder and iterator cannot handle a pointer entry as they are:

- `DataPageIter` decodes the overflow bit and the compression bits into two
  independent flags. A review tested a page that holds the pointer
  combination: the iterator finds the entry and reports both `IsOverflow` and
  `IsLargeValue` as true.
- `DataPageBuilder::Add` takes the same two flags as parameters and asserts
  that they are never set together.

Both get one mutually exclusive value in their place, `ValueKind`, with four
variants: normal, overflow, very large and pointer. It maps one to one to the
four rows of the table under [Key page](#key-page), so the bits on disk are
the same.

- The iterator reports the kind of the current entry. The builder takes the
  kind of the entry it adds.
- Compression stays a separate field. It applies to the normal and overflow
  kinds. A pointer and a very large value have both compression bits set and
  carry no compression type of their own.
- Every place that tests the two flags today switches on the kind. There are
  about twenty, in the read, scan and write paths (`read_task.cpp`,
  `scan_task.cpp`, `task.cpp`, `batch_write_task.cpp`), and they cover reads,
  scans, updates, expiry and truncation. A switch over four variants makes
  each of them say what it does with a pointer.
- In a binary without the feature the fourth variant is unknown, not pointer.
  That is the guard described under
  [Binaries without the feature](#binaries-without-the-feature), so the kind
  can be introduced first, in the classic code, with no format change.

### Data page

The page that holds the entries themselves, in a value file. It uses the same
`DataPage` format as a key page, with these differences in use:

- Its entries are normal or overflow. It never holds a pointer or a very
  large value.
- A page holds entries from one write task, sorted by key. One batch fills
  consecutive pages in key order.
- Data pages are not linked to each other. The previous and next page id
  fields stay in the header and are set to `MaxPageId`.
- A data page has no logical `PageId`. It is addressed by its file position
  and stays there until its file is deleted.
- Deletes write nothing to data pages.
- The last page of a batch is written partly filled. With batches much larger
  than a page this is one page among many.
- An entry whose value does not fit in a page is the last entry of its page,
  and its value continues in the pages that follow (see
  [Overflow values](#overflow-values)).

### Overflow values

A value that does not fit in a data page is not chained through overflow
pages. Its entry starts in a data page, and the value continues in the pages
that follow that page in the data stream.

```text
position   p                                p+1             p+2
           data page                        continuation    continuation
           [ entries ... | overflow entry ] [ value bytes ] [ value bytes ]
```

- **Which entries.** An entry is an overflow entry when it would not fit in an
  empty data page. That is the classic test (`DataPageBuilder::IsOverflowKV`).
  The entry carries the Overflow flag.
- **The entry.** An overflow entry is an ordinary data-page entry. Its value
  field holds the length of the whole value, then as much of the value as the
  page has room for. It is always the last entry of its page. A batch adds
  entries in key order, so the entry being added is also the last in key
  order, as the page format requires. When the page has no room for the
  entry's key and fixed fields, the page is closed and the entry starts the
  next one.
- **Continuation pages.** The rest of the value fills the pages that follow,
  in order. They are a new `PageType::Continuation` (value 4):

  ```text
  checksum(8B) | type(1B) | head_fp(8B) | value bytes | padding
  ```

  `head_fp` is the position of the data page that holds the entry. Only the
  last continuation page of a value can be partly filled.
- **The pointer** in the key page is like any other. Its position is the data
  page that holds the entry, and `entry_size = h + n * page_size`, where `h`
  is the size of the entry inside its data page and `n` the number of
  continuation pages. `h` is smaller than a page, so both come back by
  division. The pointer alone is enough to read the value and to retire it.
- **No logical ids.** Continuation pages are addressed by position, like data
  pages, and are not in the mapping table. `overflow_pointers` is not used.
- **Stored form.** The pages hold the value as it is stored, after
  compression, as overflow pages do today.

Compared with classic overflow pages:

| | Classic overflow pages | Continuation pages |
| --- | --- | --- |
| Address | a logical id per page, through the mapping | consecutive positions after the entry |
| Reading `n` pages | a round per 16 pages; each group must be read to learn the ids of the next | every position is known from the key entry, so the pages are read as ranges, with no round trip between them |
| Replacing or deleting | reads the entry, then one page per 16 to find the ids to free | arithmetic on the key entry, no read |
| Mapping entries | one per page | none |
| GC | moved as mapped pages | relocated with the entry by data-page GC |

**Across a file boundary.** A value can run past the end of its file, and a
value larger than a file covers several. This needs nothing special. The data
stream has its own file-id sequence (see [Append streams](#append-streams)),
so its positions are consecutive across files: the position after the last
page of one file is the first page of the next. A reader splits the value's
range of positions by file (see
[Range reads of the data stream](#range-reads-of-the-data-stream)).

With 8 MiB files, a 64 KiB value crosses a boundary about once in 128 times,
since it takes 16 of the file's 2,048 pages.

`head_fp` ties each continuation page back to its entry. A reader checks it on
every continuation page, so a wrong or stale position is reported as
corruption and never returned as value bytes. GC uses it when a victim file
begins in the middle of a value (see [Data-page GC](#data-page-gc)).

### Value flavors

| Value | Key-page entry | Data-page entry |
| --- | --- | --- |
| Empty | normal value of length zero | none |
| Fits in a data page | pointer | normal value |
| Larger than a data page | pointer; `entry_size` covers the continuation pages | overflow: value length and the first part of the value, the rest in continuation pages |
| Very large (segment files) | segment encoding (doc 09), as in a classic leaf | none |

Segment files work as they do today.

## Write path

`BatchWriteTask` keeps its shape. Its leaf merge loop (`ApplyOnePage`) runs on
key pages as it runs on data pages today, because a key page is a data page.
What changes is what an update puts into the leaf: a pointer. The entry itself
goes to a second `DataPageBuilder`, whose pages are appended to the value
files.

1. `MakeCowRoot`, as today.
2. Descend the index to the key page covering the first key of the batch. Key
   pages come from the cache; a miss loads the page with one read, and that
   read serves every batch key in the page.
3. Merge the key page's entries with the batch, in key order.

   | Case | Action |
   | --- | --- |
   | Key only in the key page | copy the entry to the output |
   | Key only in the key page, expire time passed | retire the entry, emit nothing |
   | Update, older timestamp than stored | ignore the change, copy the entry |
   | Update | retire the old entry, write the new one |
   | Delete | retire the old entry, emit nothing |
   | Insert | write the new entry |
   | Delete of a missing key | nothing |

   The stale-write check (`change_ts >= base_ts`) and the TTL change detection
   use the timestamp and expire time in the key entry. Neither reads a data
   page.

4. Writing a new entry appends it to the value-file builder and puts a
   pointer to it in the key page. Value compression is applied as today. The
   data page's position is the next position in the data stream, known when
   the page is started, so the pointer can name it before the page is written.
   Nothing else is appended to the data stream while a page is open, so
   nothing can take that position in the meantime. When the page fills it is
   written and a new one is started.

   An empty value and a very large value write nothing to the value files.
   The first goes into the key page as it is. The second goes there as its
   segment encoding, once its segments are written, as today.

   An overflow entry closes its page. The page is written, the continuation
   pages are written after it straight from the batch's value bytes, and the
   next entry starts a new page after them (see
   [Overflow values](#overflow-values)). The data stream is therefore written
   strictly in order.
5. Retiring an old entry depends on its type, and never reads from storage:
   - a pointer: its `entry_size` is subtracted from the live table (see
     [Space accounting](#space-accounting)). For an overflow entry the files
     and amounts follow from the position and `entry_size` in the pointer;
   - a very large value: its segments are freed (`DelLargeValue`), using the
     segment ids in the key page, as the classic leaf path does;
   - in either case, the TTL-tree change is queued if the entry had an expire
     time.
6. The merged entries are built into one or more new key pages. The first
   keeps the logical id of the page it replaces. Splits and removals propagate
   to the parent through the existing index stack, and the sibling links are
   updated (see [Key-page links and rebalancing](#key-page-links-and-rebalancing)).
7. The TTL batch is applied to the TTL tree (see [TTL](#ttl)).
8. `UpdateMeta` commits one manifest record with the mapping changes, the
   live-byte changes and the append-stream positions.

For a separated partition the write path no longer loads data pages for
merging, and it never splits, redistributes or links data pages. That work
moves to the key pages.

### Key-page links and rebalancing

Key pages are data pages of the tree, so the leaf code in `BatchWriteTask`
(`LeafLinkUpdate`, `LeafLinkInsert`, `LeafLinkDelete` and `FinishDataPage`)
applies to them as it is:

- A rewritten key page keeps its links.
- A page added by a split is linked after its left neighbour. The right
  neighbour's previous link changes, so that neighbour is rewritten too.
- A page left with no entries is unlinked and removed from its parent. Both
  neighbours are rewritten.
- When a split leaves a last page shorter than a quarter of the page size and
  the page before it is longer than three quarters, entries move from the
  earlier page to the later one until the two are about equal.

One rule is new. The classic leaf path never merges a short page into a
neighbour: a rewritten page is written back however short it is
(`FinishDataPage`), and a page is removed only when it has no entries left. A
classic leaf with 1 KiB values holds three entries, so deletes empty
it quickly. A key page holds 130 to 250, so deletes or expiries spread over
the key space would leave many short key pages and almost no empty ones, and
short key pages waste cache memory. Key pages therefore merge:

- When a rewritten key page ends up shorter than a quarter of the page size,
  it is combined with its left neighbour. If the two fit in three quarters of
  a page, the entries move into the left page and the short page is removed
  the way an empty page is. If the left page is longer than three quarters,
  the two are evened out as after a split, and the short page's separator in
  the parent is replaced. Otherwise the page is left as it is.
- **Same parent only.** The rule applies only when the left neighbour is a
  child of the same index page. A short key page that is the first child of
  its index page is left as it is.
- Only pages a batch rewrites are checked. Nothing sweeps the tree looking for
  short pages.

As implemented (`BatchWriteTask::CombineWithLeftPage`, called from
`FinishDataPage`):

- **Which pages.** The page that replaces a leaf the batch did not split, in
  any batch applied to the main tree: a user batch, the deletes of
  `CleanExpiredKeys`, and a relocation batch of data-page GC. Not checked:
  the page a partial truncate cuts, which does not go through the leaf merge;
  the leaves of the TTL tree, which empty from the left as time passes; and
  classic partitions.
- **The left neighbour** is the page before the leaf in the link list. When
  the batch has touched it, it is the unwritten page the task holds
  (`leaf_triple_[0]`). When it has not, the task looks at it in the cache
  first and takes a copy to rewrite only if the rule applies, so a short
  page with a neighbour of the wrong length costs a cache lookup and no
  write. If the neighbour is not cached, the lookup is a storage read.
- **The same-parent test is by key.** The left neighbour is a child of the
  index page on top of the stack exactly when its first key is not below
  that index page's left bound (`LeftBound(false)`). Looking at the page's
  own separator is not enough: a page with a separator of its own is not the
  first child in the old index page, but the batch may have removed every
  child before it, and then its left neighbour is under the index page
  before.
- **Merging** copies the regions of both pages into one page that keeps the
  left neighbour's id, separator and previous link. The short page then
  leaves the tree by the steps of an empty page: unlinked, freed, and
  deleted from the parent.
- **Evening out** is `Redistribute`, the function the split path uses. The
  short page's new separator is the shortest key above the last entry left
  in the neighbour and not above the page's new first entry. It replaces
  the old separator in the parent with an insertion and a deletion. The
  insertion sorts below the deletions the batch has already queued for
  pages it removed between the two, so it is placed before them: the
  parent's changes are applied as one merge in key order.
- **Counters.** `EloqStore::KeyPagesMerged()` and `KeyPagesEvened()` count
  the two outcomes over all shards since the store started.
- **Measured** (`tests/kv_separation.cpp`, 4 KiB pages, 7-byte keys, 482
  entries in a full key page). A partition of 40,000 keys loaded in key
  order has 78 key pages. One batch then deletes nine keys in ten, spread
  evenly: 65 pages merge and 13 are left. Without the rule all 78 would
  stay, at a tenth of their size.

The restriction to one parent is what keeps the rule local. The left
neighbour is found through the previous-page link, and the link crosses
index-page boundaries:

```text
              root [500]
             /          \
       index A          index B
          |                |
       key page L       key page R
        400-499          500-599
```

R is the first child of index B, so its lower bound, 500, is not stored in
index B. It is the separator in the root, as `BatchWriteTask::LeftBound`
shows by walking up the index stack. Moving keys between L and R in either
direction would have to change that separator:

- evening out moves 470 to 499 into R, and the root would still send those
  keys to index A;
- merging moves 500 to 599 into L, and the root would still send those keys
  to index B.

With one parent, both pages are children of the index page on top of the
stack, and the only separator involved is an entry of that page, which the
batch is rewriting anyway. The left neighbour is also still in the task's
hands: the leaf path holds the previous leaf unwritten while it finishes the
current one (`leaf_triple_`), or loads it if the batch did not touch it.

What stays short. A short key page is left as it is in two cases: it is the
first child of its index page, or its left neighbour is between about half
and three quarters of a page, too long to take its entries and not long
enough to give any. The page is checked again each time a batch rewrites
it, and the page after it merges into it when that page is rewritten short.
Index pages are not merged, in either layout: one that loses children stays
until it has none. Removing an empty page needs no such care and is not
restricted: a separator that is lower than the first key under it is still
correct.

Links are logical page ids, so a neighbour is rewritten only when a page is
added or removed, not each time a page's contents change. The neighbours are
key pages and come from the cache; in the classic layout the same step is a
storage read.

Data pages are not linked. Nothing walks them in key order: scans and `Floor`
move between key pages.

## Read path

1. `FindRoot`, then descend the index to the key page.
2. Search the key page.
   - Key absent: `NotFound`, with no storage read.
   - Empty value: returned from the key page, with no storage read.
   - Very large value: resolved from the segment encoding in the key page, as
     a classic leaf entry is. No data page is involved.
3. Otherwise the entry is a pointer. Read the data page at its position, with
   one read, and seek the key in it with `DataPageIter`. No mapping lookup is
   involved.
   Data pages of a separated partition are not cached, so this is always a
   storage read. For an overflow entry the continuation pages are read next,
   in a second read: `entry_size` gives their number and they sit at the
   positions after the data page, so they are one range of the data stream
   (see [Range reads of the data stream](#range-reads-of-the-data-stream)).
   The data page is read on its own first, as one page.
4. Resolve the value, decompressing it if needed, as today. An overflow value
   is assembled from its data-page entry and its continuation pages in order,
   after checking that each continuation page names this data page.

The read path does not look at the expire time. An entry whose expire time has
passed is read and returned like any other, together with its expire time, as
it is today (see [TTL](#ttl)).

`Floor` finds the floor key in the key pages. When the key sorts before every
entry of the page it lands on, it follows the previous-page link, as it does
with data pages today. It then follows the same steps.

### Range reads of the data stream

Reading the data stream needs a new I/O call. The existing batched read,
`IouringMgr::ReadPages`, does not fit:

- it takes at most 128 pages (`max_read_pages_batch`), and a 1 MiB overflow
  value already has 256;
- it resolves each position to a data file (`DataFileKey`), not to a value
  file;
- it submits one read request per page, each into a page buffer of its own.

The new call reads `n` consecutive pages of the data stream, starting at a
position, into one buffer.

- It resolves the value file of the position, with the branch and term from
  the value-file maxima of the branch ranges.
- It issues one request for a run of pages inside one file. A range that
  crosses a file boundary is split there.
- A long range is read in pieces of bounded size, the existing
  `non_page_io_batch_size`, 1 MiB by default, so the buffer does not grow with
  the value. An overflow value is assembled piece by piece.
- Each page in the buffer is verified by its checksum, and a continuation page
  also by its `head_fp`.
- The buffer is page-aligned memory of the caller, as direct I/O needs. A
  run whose destination lies in the registered page pool is a fixed read
  (`read_fixed`): that is the pool page a point read reads its data page
  into, when the page comes from the registered part of the pool. The other
  buffers are not registered with io_uring and get plain reads: the buffer a
  point read allocates for the continuation pages of one call, and the
  buffers a scan and a GC task keep for their lifetime. Every request uses a
  registered file descriptor.
  Measured for the point-read data page (400,000 reads/s, 1,000-byte values,
  key pages cached): the fixed read takes about 0.25 microseconds less
  kernel CPU time per read than the plain one, 4% of the process's kernel
  time, and latency is the same.

It has four users:

- **Point reads.** A data page is a range of one page. An overflow value is
  two ranges, read one after the other: its data page, then its continuation
  pages.
- **Scans.** The data page positions collected from a run of key entries are
  sorted, and adjacent positions are merged into ranges. Right after a bulk
  load most of them merge. The ranges of one run are read with all their
  requests in flight together (`ReadValueRanges`).
- **Data-page GC**, for the front-to-back read of a victim.
- **Relocation of an overflow value** by GC.

In cloud mode a value file that is not in the local cache is downloaded
first, as for any read.

## Scan

`ScanIterator` already walks leaves through an index stack. In the separated
layout the leaves it walks are key pages:

1. Position on the begin key in a key page. Key pages come from the page
   cache, one at a time; a miss loads the page and caches it. (A classic scan
   reads its leaves from storage in batches of `prefetch_page_num`. A key
   page holds the entries of many data pages, so there is nothing to batch.)
2. Take the next run of entries and collect the distinct data page positions
   they reference. A run ends with the key page, with what the request can
   still take (its entry and byte limits), or at 128 data pages. Entries
   whose expire time has passed are not skipped (see [TTL](#ttl)).
3. Read those pages as ranges of the data stream, merging adjacent
   positions, with all the ranges in flight together, and emit the entries
   in key order, seeking each key in its page. An overflow entry reads its
   continuation pages when it is emitted; only its first page is part of the
   run.

Right after a bulk load, neighbouring keys share data pages and the scan reads
about as many pages as today. After keys have been updated at random, a scan
approaches one page read per key. GC does not change that. It packs the
entries it moves in the order it reads them, and only the entries inside one
data page are sorted. Reading the pages of a run together does not lower that
count; it takes the wait out of it, since the reads no longer queue behind
each other.

Measured on 2026-12-24 with the benchmark tree (`interference_bench
--scan_len=100`; 128 partitions of 300,000 keys on eight NVMe disks, 16
shards, scans of 100 consecutive keys, single runs). "Scattered" is the
store after every key was rewritten about 1.6 times, 1 key in 50 per pass.
"Before" is the separated layout with one read per entry, which this scan
path replaced. Latencies are p50 / p99 in microseconds at 2,000 scans per
second; the rate is the highest reached with 64 scans in flight.

| 1 KiB values | Classic | Separated | Before |
| --- | --- | --- | --- |
| Read requests per scan, fresh | 30 | 1.3 | 106 |
| Latency, fresh | 469 / 746 | 163 / 425 | 3,394 / 5,807 |
| Scans per second, fresh | 63,700 | 79,200 | 12,400 |
| Read requests per scan, scattered | 30 | 60 | 106 |
| Latency, scattered | 577 / 867 | 488 / 962 | 7,539 / 9,286 |
| Scans per second, scattered | 62,100 | 27,800 | 7,700 |
| Latency during the scattered updates | 730 / 2,508 | 452 / 1,903 | not run |

| 200 B values | Classic | Separated | Before |
| --- | --- | --- | --- |
| Read requests per scan, fresh | 7.6 | 1.2 | 106 |
| Latency, fresh | 129 / 381 | 151 / 401 | 2,973 / 5,953 |
| Scans per second, fresh | 257,000 | 213,200 | 13,700 |
| Read requests per scan, scattered | 7.6 | 57 | 106 |
| Latency, scattered | 143 / 396 | 398 / 804 | 7,223 / 9,231 |
| Scans per second, scattered | 256,700 | 33,000 | 7,700 |
| Latency during the scattered updates | 166 / 676 | 315 / 926 | not run |

So a scan over freshly loaded data costs no more than in the classic layout.
Over scattered data it costs the device about twice the reads with 1 KiB
values and seven to eight times with 200 B values: at a moderate rate the
latency is about the same for 1 KiB values and two to three times higher for
200 B values, and the highest scan rate is 2.2 times and 7.8 times lower. A
workload that mostly scans small, randomly updated values is the one the
separated layout serves worst. The scattered runs at 2,000 scans per second
started with no key page cached: three quarters of their key page lookups
were misses, each a read of its own before the data pages.

Very large values end a scan with `LargeValueUnsupported`, as today.

## TTL

The TTL tree maps `expire_ts | key` to an empty value. An empty value is
stored in the key page itself, so in a separated partition the TTL tree holds
no pointers and writes nothing to value files. Its pages are the same as in a
classic partition, and its updates read nothing when they are cached.

- On update, the old expire time comes from the key entry, so the old TTL
  entry is deleted and the new one inserted without reading a data page.
- `CleanExpiredKeys` scans the TTL tree and deletes expired keys from both
  trees. A delete is a key-page change plus a live-byte decrement. It reads no
  data page.

The separated layout keeps the expiry semantics of the classic layout. A
review confirmed what the classic implementation does after a key has expired
and before any later write: a point read returns the value, a floor returns
the key and a scan includes the entry.

- **Reads do not filter.** Point reads, floors and scans never compare an
  expire time with the clock. An entry whose expire time has passed is
  returned like any other, with its value and its expire time, for as long as
  it is in the tree. Filtering is the caller's decision.
- **Writes remove.** The entry leaves the tree when a batch rewrites the page
  that holds it, because the leaf merge drops entries whose expire time has
  passed, or when `CleanExpiredKeys` deletes it. In a key page, dropping it
  retires it like a delete: the live bytes of a pointer are subtracted, the
  segments of a very large value are freed and the TTL entry is deleted.
- **The moment of removal is not defined**, in either layout, and it differs
  between them for the same workload. The classic layout drops the entry when
  its data page is rewritten, the separated layout when its key page is
  rewritten, and a key page covers many more keys. A caller must not depend on
  an expired entry being present or absent.

Filtering expired entries at read time was considered for the separated
layout and not taken. It would save the data-page read for an expired key, but
a read's result would then depend on the layout.

## Truncate and drop

- Truncate walks key pages instead of data pages. It applies the same
  retire-old-entry rule as the write path, so it reads no data pages. The key
  page that becomes the last one has its next link cleared, as the classic
  truncate does for data pages.
- Drop is unchanged: the manifest is deleted and file GC removes the files.

## Space accounting

Each separated partition keeps a **file live table**: `file_id -> live_bytes`
for every value file that still has live bytes. Garbage in a value file is the
bytes written to it minus its live bytes. A file leaves the table when its
live bytes reach zero.

| Event | Change |
| --- | --- |
| Data entry written | `+entry_size` on the file of its data page |
| Data entry retired (update, delete, expiry, truncate) | `-entry_size` on the file its data page is in |
| Data entry relocated by GC | `-entry_size` on the victim file, then the new copy's `+entry_size` on its destination file |

The `entry_size` of an overflow entry is split by file in every one of these
events. The part inside the data page counts on that page's file, and each
continuation page counts as one full page on the file it is in. The split
needs only the position and `entry_size` from the key entry (see
[Overflow values](#overflow-values)).

The table covers the data stream only. Files of the mapped stream are not in
it: their live pages are the mapped pages, which the page mapping already
records, and that is all mapped-page GC needs (see
[Garbage collection](#garbage-collection)).

Consequences:

- Data-page headers, restart arrays and the unused tail of a partly filled
  page are never counted as live, so they are garbage from the moment they are
  written. A freshly written value file is therefore never fully live. In a
  narrow case it starts out under the victim threshold; see
  [Fresh files that are already victims](#fresh-files-that-are-already-victims).
- A continuation page counts in full, header and padding included. GC cannot
  reclaim that padding, because a relocated value is padded again. If only the
  value bytes counted, a file full of live values slightly larger than a page
  would look half dead and be collected for nothing.
- Because `entry_size` is exact, a file is fully dead exactly when its live
  bytes reach zero. It leaves the table in the same commit, with no GC round
  and no read, and is then closed and deleted by file GC (see
  [Dead files](#dead-files)).
- A data page with no live entries stays in its file until the file dies or
  is collected.
- The table is what keeps a value file alive. File GC today retains a file
  because the mapping of some live `MappingSnapshot` references it. Data pages
  are not in the mapping, so each `MappingSnapshot` also carries the live
  table of its version, and file GC retains every file listed by a live
  snapshot, a branch manifest or an archive.

The table is persisted in the manifest. It cannot be rebuilt at replay: it is
derived from key entries, and key pages are loaded lazily, not at replay.

Changes are staged in the write task's copy-on-write metadata and committed in
the same manifest record as the mapping changes, so the table and the mapping
never disagree after a crash.

## Append streams

A separated partition appends to two streams, each with its own tail file:

- the **mapped stream**: every page that has a logical id and an entry in the
  page mapping, which is index pages and key pages. It is written to
  data files, the file class every partition uses today;
- the **data stream**: data pages and the continuation pages of overflow
  values, addressed by position. It is written to **value files**, a new file
  class with its own file-id sequence.

Each stream has its own kind of GC (see
[Garbage collection](#garbage-collection)).

The reason for two streams is that the file is the unit of GC, and key pages
and data entries die at very different rates. A key page is superseded as soon
as any one of its keys is updated. A data entry is superseded only when its
own key is updated. In one shared stream, a file would cross the garbage
threshold because its key pages died while nearly all of its values were still
live, and GC would have to relocate those values.

A worked example. It is arithmetic on an assumed workload, not a measurement,
except for the packing of data pages: a review measured that the existing
builder puts three uncompressed 1 KiB values in a 4 KiB page, which leaves a
fresh value file 76 percent live.

- A partition of 1,000,000 keys with 1 KiB values has about 5,000 key pages,
  at 200 entries each.
- A batch updates 10,000 keys chosen uniformly, which is 1 percent of the
  keys. It writes 3,334 data pages, about 1.33 KiB on disk per value. It also
  rewrites about 4,300 key pages, because 86 percent of the key pages hold at
  least one updated key.
- In one shared stream, key pages are therefore about 56 percent of every
  file. The next batch supersedes 86 percent of them. One batch after it was
  written, 49 percent of a file is dead key pages, while 99 percent of its
  values are still live. With the padding of its data pages, which never
  counts as live, about 60 percent of the file is not live. With
  `file_amplify_factor` 2 every file becomes a victim after a single batch,
  and GC relocates nearly every value once per batch.
- With two streams, a mapped-stream file, which holds almost only key pages,
  is 86 percent dead after one batch and 98 percent dead after two, and its
  few surviving pages are moved whole. A value file starts 76 percent live
  and loses 1 percent of its live bytes per batch. It falls under one half,
  and becomes a victim, after about 42 batches (`0.76 * 0.99^42` is about
  0.498).

The effect is weaker when the keys of a batch are clustered, because the batch
then rewrites few key pages for each data page it writes.

One stream would still be correct. Two streams are what keeps GC from copying
live values over and over.

Overflow values stay with the data. Their continuation pages are in the data
stream, right after their entries, and have no logical ids (see
[Overflow values](#overflow-values)). So the page mapping describes the mapped
stream and nothing else, the mapped stream holds only pages that are normally
cached, and no value bytes share a file with short-lived key pages.

Mechanics:

- **The mapped stream is unchanged.** It keeps the data files, their names and
  the `AppendAllocator` of the page mapper. Nothing else writes to data files,
  so the allocator's space statistics describe the mapped stream alone.
- **Value files are a third file class**, next to data files and segment
  files, and follow what segment files already do:
  - their own file-id sequence, so value file ids are consecutive;
  - their own name, `value_<id>_<branch>_<term>`;
  - a third kind in `TypedFileId`, which today tells data files from segment
    files by one bit. That encoding exists in memory only;
  - their own `AppendAllocator`, with no page mapper behind it, because the
    pages have no logical ids;
  - a third maximum in the branch file ranges, next to `max_file_id_` and
    `max_segment_file_id_`, so a value file id resolves to its branch and
    term;
  - a third in-flight watermark for file GC, next to the ones for data files
    and segment files (`first_unflushed_fp_id_` and
    `first_unflushed_seg_fp_id_`).
- **Positions.** A position in the data stream is
  `value_file_id * pages_per_file + page_in_file`. This is what key entries
  store. It has the type `FilePageId` but is unrelated to the positions in the
  page mapping, which address data files. Because value file ids are
  consecutive, so are positions: the one after the last page of a value file
  is the first page of the next value file. Value files have their own
  size, `value_pages_per_file_shift` (8 MiB by default), not the data files'
  `pages_per_file_shift`.
- `WriteTask` keeps one append aggregator per stream, each with its own
  record of the file it last appended to. Today a single aggregator is flushed
  whenever the next page is not contiguous with it; interleaved writes to two
  files would defeat it.
- **Write buffers.** Both aggregators take their buffers from the shard's
  write-buffer pool, and `AcquireWriteBuffer` waits when the pool is empty.
  Today a task submits its buffer before it asks for the next one, so a
  waiting task holds none and every buffer in use is released by a write
  completion. With two aggregators a task could wait for a buffer for one
  stream while it holds a partly filled buffer of the other. When every buffer
  of the pool is held that way, no write is in flight and none is ever
  released.
  - With one buffer in the pool, a single task blocks on itself at its first
    key-page write.
  - With the default pool of six buffers per shard, six write tasks running
    on the shard at once are enough. Write concurrency is unlimited by
    default, and 20 in cloud mode.

  The rule that prevents this: a task never waits for a write buffer while it
  holds one it has not submitted. When the pool is empty, the task first
  submits the buffer of its other stream and only then waits. A partly filled
  buffer can always be submitted early, because the stream's next buffer
  continues at the next offset. The cost is smaller writes, and only while
  the pool is exhausted.
- The manifest records the head of the data stream (see
  [Manifest and replay](#manifest-and-replay)). The head of the mapped stream
  is the data allocator's head, which the manifest already records.
- In cloud mode, each stream's partly filled tail file is uploaded at commit,
  so a commit can upload two tail files instead of one.
  `CloudStoreMgr::SyncFiles` today rejects a write task that leaves more than
  one dirty data file when the write-buffer pool is active. It counts data
  files only, so the check stands as it is for the mapped stream, and value
  files get the same rule. The second upload is accepted as a cost of the
  first version.
- **Upload state in cloud mode.** A write task has one upload state today
  (`WriteTask::UploadState`): the range it has appended to one file since
  that file's last upload. A write to a second file before the first is
  uploaded marks the state invalid
  (`CloudStoreMgr::OnFileRangeWritePrepared`), and the next upload fails.
  Interleaved writes to a data file and a value file would do that in every
  task. A task therefore keeps one upload state per stream, chosen by the file
  class, and the upload of a sealed file (`OnDataFileSealed`) is per stream
  too. Each state buffers up to one file, so the upload buffer memory of a
  cloud write task doubles. The manifest is written after both tails are
  uploaded, as it is written after the one today.
- **Cloud buffers.** The buffer of an upload state comes from the shard's
  cloud buffer pool (`AcquireCloudBuffer`), which also serves downloads and
  waits without a limit when it is exhausted. The pool is per shard and holds
  `direct_io_buffer_pool_size` buffers, 16 by default. Each buffer is sized to
  one data file, and to at least 8 MiB, so the pool is 128 MiB per shard with
  8 MiB files. A task keeps the buffer from its first write to the file until
  the file is uploaded, at a seal or at commit.
  With one state per stream, a task could hold the buffer of one stream and
  wait for the buffer of the other. The defaults are 16 cloud buffers and 20
  concurrent cloud write tasks per shard, so 16 tasks holding one buffer each
  would wait for ever, with no upload in flight to return a buffer. The
  write-buffer rule above does not help: submitting a write buffer is what
  asks for the cloud buffer. Three rules give the pool a progress guarantee:
  - **Both at once.** A task takes the upload buffers of both streams in one
    step. It waits until two are available and takes both, never one and then
    the other, so a task waiting for them holds none. A task that writes one
    stream only, such as a compaction that only moves mapped pages, takes one.
    (In the code every write task of a separated partition takes both;
    telling the one-stream tasks apart is left for later.)
  - **Cloud buffers before write buffers.** The task takes them before its
    first write buffer, so submitting a write buffer never waits on the cloud
    pool. The replacement after a seal is taken at the same point, before
    the write buffer for the next file, and the other stream's write buffer
    is submitted first if it is not yet: a task never waits for a cloud
    buffer while it holds a write buffer it has not submitted
    (`WriteTask::EnsureUploadBuffersBeforeWrite`).
  - **A reserve.** The pool has two kinds of users. An upload state keeps its
    buffer for most of a task and returns it only when the task gets as far
    as an upload. A download, or an upload in flight, keeps a buffer for one
    request and returns it on completion, whatever any task is doing. The
    reserve is a number of buffers that upload states may never take:
    together they hold at most the pool size less the reserve, and a request
    beyond that waits even if a buffer is free. At least that many buffers
    are then always free or with a user that returns them by itself, so a
    download never waits for a write task to finish. That matters because a
    write task that holds its upload buffers can itself need a download, for
    a key page whose file is not in the local cache. Without the reserve,
    every buffer could be with a write task that waits for a download. The
    reserve also covers the one wait that remains: after a seal, the buffer
    travels with the upload and the task asks for a replacement while it
    holds its other buffer.

  With these, whenever upload states hold their full share, at least one task
  holds both of its buffers and can run to its commit.

  An example with the default pool of 16 and a reserve of four: upload states
  hold at most 12 buffers, which is six tasks with two each. A seventh task
  waits before it starts, holding nothing. When one of the six needs a
  download, it takes one of the other four and returns it when the download
  completes.

  The price is cloud write concurrency: six tasks accumulate at a time,
  against 16 today. Doubling the pool to 32 brings that to 14, for another
  128 MiB per shard with 8 MiB files, and 44 buffers allow all 20 write
  tasks. The pool's default is not changed, because a buffer is as large as a
  data file and the default data file is 1 GiB; a separated store in cloud
  mode sets the pool for its own file sizes (value files are 8 MiB by
  default, data files are whatever `pages_per_file_shift` says). The reserve
  of four is a starting value. One is enough for progress, and more keeps
  downloads from queueing behind each other.

  As implemented (`KvOptions::CloudBufferReserve`,
  `CloudStoreMgr::AcquireUploadStateBuffers`):
  - The reserve is a quarter of the pool, at least one and at most four, so
    four with the default pool of 16. The pool must hold at least three
    buffers (two for one task, one in reserve); `kv_separation` with cloud
    storage and a smaller pool is not a valid configuration. A pool of 0
    has no limit and no reserve.
  - A buffer taken for an upload state counts against the upload states'
    share until it is back in the pool, also while it travels with the
    upload of a sealed file. That is stricter than the rule needs: the
    replacement a task asks for after a seal can wait for that upload. It
    keeps the accounting in one place.
  - The reserve exists only while `kv_separation` is on. A store without it
    takes and returns cloud buffers exactly as before.
  - A cloud buffer is sized to the larger of a data file and a value file.

GC output goes to the stream it came from, together with fresh writes:
relocated entries to the data stream, moved pages to the mapped stream. A
separate stream for GC output is not planned; see
[Alternatives considered](#alternatives-considered).

## Garbage collection

There are two kinds of GC. They differ in how they know what is live.

| | Mapped-page GC | Data-page GC |
| --- | --- | --- |
| Collects | index pages and key pages | data pages and continuation pages |
| Stream | mapped stream | data stream |
| Files | data files | value files |
| What is live | a page the page mapping points to | an entry its key entry points to |
| Per-file measure | mapped pages in the file, counted from the mapping | live bytes of the file, from the live table |
| Uses the page mapping | yes; it is the only input | no |
| How live content moves | whole pages; a mapping change | live entries are re-appended and their key pages rewritten |
| Code | the classic compaction, `DoCompactDataFile`, with one change | new |

Both run inside the existing compaction task (`BackgroundWrite::Compact`), in
the partition's write queue, so they are serialized with user batches and with
each other. A task runs data-page GC first, because it rewrites key pages and
so leaves garbage in the mapped stream. It then waits until those key-page
writes have completed. Mapped-page GC follows, then segment compaction as
today. The task commits once and ends with file GC.

After a commit, the partition is flagged for compaction through the existing
pending-compact mechanism when the trigger of either kind fires.

### Mapped-page GC

This is the classic append-mode compaction, applied to the mapped stream. It
needs no new accounting, and one change to how it finds a cached page.

- **Trigger.** The existing check (`MapperExceedsAmplification`): the space
  the mapped stream occupies exceeds `file_amplify_factor` times the number of
  mapped pages.
- **Victims.** The mapped positions are collected from the mapping table and
  sorted. A sealed file is compacted when its capacity in pages is more than
  `file_amplify_factor` times the number of mapped pages in it.
- **Move.** The mapped pages of a victim are written to the tail of the mapped
  stream and their mapping entries are updated. A page that is in the cache is
  written from memory with no read. Index and key pages are normally cached,
  so this GC reads little.

This GC knows nothing about the data stream. Value files are a different file
class with their own ids, so the mapping and the allocator's space statistics
cover the mapped stream alone.

The mapping table holds no data pages, so the collect-and-sort step is far
cheaper than it is in the classic layout.

`DoCompactDataFile` runs as it is, except for where it looks for the cached
copy of a page. Today it selects the pages to move from the task's
copy-on-write mapping, but takes the cached copy from the mapping the task
started from (`cow_meta_.old_mapping_`). In a classic compaction the two
agree, because the task rewrites nothing before the move. Here data-page GC
has rewritten key pages earlier in the same task, and the two can differ:

1. Data-page GC relocates a value and rewrites key page K. The mapping the
   task started from still refers to the old K.
2. That write fills the tail file of the mapped stream. The file is now sealed
   and holds few mapped pages, so it is a victim.
3. A reader holds the old K, so the cache keeps it.
4. Mapped-page GC selects K at its new position, finds the old K in the cache
   and writes that to the tail.
5. The task commits. K points into the victim value file again, and file GC
   later deletes that file.

Two rules prevent this:

- **Look up through the task's own mapping.** Mapped-page GC takes the cached
  copy of a page from the copy-on-write mapping, the one it selected the
  position from. For a page the task has not rewritten, that is the same
  cached page the old mapping holds. For a page the task has rewritten, it is
  the new version or nothing, never the old version.
- **Check the position.** A cached copy is used only when the position it
  records equals the position selected for the move. Otherwise the page is
  read from the selected position.

Mapped-page GC copies pages. To move the new K it needs the bytes of the new
K, from the cache or from K's position in the data file. Right after data-page
GC the new K may be in neither place:

- **Not in the cache.** A written key page becomes a cache entry of the
  copy-on-write mapping when its write completes, not when it is handed to the
  write path.
- **Not in the file.** The write may still be in the append buffer or in
  flight. A file counts as sealed once its last page is allocated, so a victim
  can hold such pages.

The task therefore waits for the key-page writes of data-page GC to complete
(`WaitWrite`) before mapped-page GC begins. The wait is for the same task to
be able to read its own pages back. It is not a sync: nothing becomes durable
or visible to another task before the commit, and value files are not
involved.

The reader in step 3 is not affected. It keeps the old K, and its snapshot
keeps the victim value file; see
[Crash consistency and concurrency](#crash-consistency-and-concurrency).

### Data-page GC

This GC never consults the page mapping. Its only input is the live table.

A value file is **sealed** when the head of the data stream has moved past
it, that is, when its file id is lower than the file id of `data_head`. The
file the head is in is the **active tail**. Nothing is stored per file to say
which it is, and a sealed file is never appended to again, because the head
only moves forward. The head leaves a file when the file's last page is
allocated, or early, on a term change or the creation of a branch (see
[Files sealed before they are full](#files-sealed-before-they-are-full)). This
is the test the classic compaction applies to data files, with the data
allocator's head (`DoCompactDataFile` stops at `CurrentFileId`).

Let `live(f)` be the live bytes of value file `f` and `size(f)` its size: the
full file for a sealed file, `pages_per_file` pages, and the bytes allocated
so far for the active tail.

- **Trigger.** The sum of `size` over the sealed value files in the table
  exceeds `file_amplify_factor` times the sum of their `live`. The active
  tail is left out: it can never be a victim, so garbage in it must not start
  a round that would find nothing to do.
- **Victims.** A sealed value file is a victim when
  `live(f) * file_amplify_factor < size(f)`. The active tail file is never a
  victim. Victims are chosen once, when the round starts, with the head as it
  is then. A file the round itself fills and seals is not a victim of that
  round.
- **One round at a time per shard.** A shard runs at most
  `max_compact_concurrency` rounds at a time (default 1). A partition that is
  due while the shard is at the limit waits its turn and keeps accepting
  writes. Rounds that run together share the shard's background I/O, so each
  holds back its partition's writes for longer: measured with 128 partitions
  due in the same second, the write rate fell from 120,000 to 88,000 keys/s
  for a second at a time without the limit and to 115,000 with it, for the
  same GC work. Decided 2026-12-23.
- **Scope.** A round takes every victim of the partition, lowest live ratio
  first, unless somebody is waiting once the partition is back under the
  trigger threshold: a write for this partition, or another partition for a
  round. Then it ends with the victims done so far. Either way it writes each
  key page at most once per round. With the key log, which spares it these
  writes, a round of the store's own collects at most `max_compact_value_files`
  files and then asks for the partition's next one. Decided 2026-12-27. With
  `max_write_tasks_per_disk` it also ends once it has had its turn on the disk
  (`Shard::CompactTurnIsOver`). Decided 2026-12-28.

One round:

1. **Read the victims.** Each victim file is read front to back with range
   reads; the file itself is the list of its pages. A data page counts when its
   header type says data page and its checksum holds. Any other page is
   skipped; step 4 decides whether that was safe. Continuation pages are not
   scanned for keys. They belong to the overflow entry before them, whose
   value length says how many there are, and they are read only if that entry
   turns out to be live.
2. **Find the live entries.** Each key in a page is looked up in its key page.
   An entry is live when the key page holds a pointer to this page's position
   for that key. A data page is never moved whole: its live share is known
   only after all of its keys have been looked up, and by then relocating the
   live ones is the simpler rule.
3. **Relocate the values.** The live entries of each read batch are packed
   into new data pages as they are read, with their original timestamps,
   expire times and encoded values. Entries are sorted inside a data page, as
   the page format requires; entries that do not fill a page are carried into
   the next read batch. There is no order across the data pages GC writes. For
   each entry the round keeps a location record: its key, the position of the
   victim page it came from, the position of its new data page and its new
   size. The values are not held.
4. **Reconcile each victim.** The round adds up the bytes of the live entries
   it finds in a victim, counted the way the live table counts them. Reading
   stops as soon as the sum reaches `live(f)`: nothing after that point is
   live. If the end of the file is reached with a smaller sum, the file holds
   live entries the round could not read. That victim is then not emptied
   (see [Files sealed before they are full](#files-sealed-before-they-are-full)).
5. **Rewrite the key pages.** When every victim has been read, the location
   records are sorted by key and applied through the merge path. The merge
   condition is identity, not timestamp: a key entry is re-pointed only if it
   still holds the victim page's position. Each key page involved is written
   once.
6. **Commit** one manifest record: the mapping changes of the rewritten key
   pages, the live-table changes and the removal of the victims from the
   table.

An overflow value is relocated with its entry. The entry is appended again as
an overflow entry that starts a data page of its own. That wastes nothing,
because the value fills the page, and it keeps the entry last in its page
without regard to the other entries the round is packing. The value is copied
from the old continuation pages into new ones as they are read. The round
holds one read batch of the value at a time, never the whole value. Two cases
involve more than one file:

- **The value runs past the end of the victim.** Its remaining pages are read
  from the value files that follow. Their live bytes drop by those pages, even
  if they are not victims.
- **The victim begins in the middle of a value**, with continuation pages
  whose entry is in an earlier value file. `head_fp` in their header names the
  data page that holds the entry.
  - If that file is a victim of this round, the pages are skipped. The value
    is handled when its entry is scanned.
  - If that file has left the live table, the value is dead.
  - Otherwise the round reads that one data page and checks its overflow
    entry like any other. If the entry is live, the whole value is relocated
    and the live bytes of every file it covers drop. Finding the entry costs
    at most one extra page read per victim. Relocating the value is a
    separate and larger cost; see [Cost](#cost).

A file whose live bytes reach zero never becomes a victim: it leaves the table
at that commit and needs no round. A round leaves each victim with no live
bytes, so it leaves the table too. Both kinds are closed and deleted as
described under [Dead files](#dead-files). The data pages the round writes
hold only live entries, so the file they land in normally does not start out
as a victim. The exception is described under
[Fresh files that are already victims](#fresh-files-that-are-already-victims).

### Files sealed before they are full

A sealed value file does not always hold `pages_per_file` written pages. Two
events move the allocator to a fresh file and leave the old tail partly
written:

- a term change, in cloud and standby modes, when the manifest is replayed by
  a process with another term;
- the creation of a branch, which starts the new branch's data stream at the
  next value file id, as it starts its mapped stream at the next data file id
  (`BackgroundWrite::CreateBranch`).

After a term change at 2 MiB of an 8 MiB file:

```text
[ 2 MiB committed pages | 6 MiB never written, or written and not committed ]
```

The file still takes 8 MiB on disk, because append-mode files are
preallocated (every one of them since 2026-12-23; before that, in local mode,
only the first file of a partition was, and appends to the others extended
them, which made reads of a file wait for the appends to it). The manifest does not record where the committed part of such a
file ends: `data_head` describes the new tail. GC does not need it.

- **Victim selection** goes by the full file. That is what `size(f)` is, and
  it is how the classic compaction treats a data file, whose capacity it
  compares with the mapped pages in it. A file sealed early looks emptier
  than its written part is, so it becomes a victim sooner, and relocating its
  live entries gives the preallocated space back.
- **Unwritten pages against damaged pages.** While it scans, the round cannot
  tell a page that was never written from a committed page that is damaged:
  both fail the page test and are skipped. Reconciliation (step 4) tells them
  apart where it matters. A skipped page that held nothing live changes
  nothing. A skipped page that held a live entry leaves the sum short of
  `live(f)`.
- **A victim that does not reconcile** is not emptied. Its location records
  are dropped, it stays in the live table with its live bytes unchanged, and
  the copies already appended for it are garbage in the new file. The round
  reports the file as corrupted, and later rounds leave it alone. The other
  victims of the round are unaffected.

Reconciliation is exact because the accounting is: `live(f)` is the sum of the
`entry_size` shares of the pointers that name file `f`, and the round adds up
the same shares for the entries it finds. It also guards the step that
cannot be undone, the deletion of a value file, against any other cause of a
live entry going unnoticed.

A page left by a task that did not commit can pass the page test. Its entries
are not live, because no key page points at its position, so it is treated
like any dead page.

Recording the committed end of each such file in the manifest was considered.
It would let the round stop at that point and name the damaged page. It was
not taken, because it adds manifest state that two more code paths have to
maintain, and reconciliation gives the safety without it.

### Cost

- Data-page GC reads are background reads, but sequential and batched. They
  are limited to victim files, except for a value that spans files (below).
  The liveness check reads a key page only if it is not cached.
- Relocation writes the live entries plus every key page that holds one of
  them. The live entries of one value file are scattered over the key space, so
  relocating a single file can write more key-page bytes than data bytes.
  Taking every victim in one round lets them share key-page rewrites, the way
  a large user batch does.
- Data-page GC memory is one read batch of pages plus one location record per
  relocated entry, which is the key and a few fixed-size fields. It does not
  grow with the value size.
- A live overflow value costs one key-page rewrite, like any entry, plus a
  copy of its pages. A dead one costs nothing: its continuation pages are
  skipped without being read.
- A live value that spans files is copied whole, including its pages in files
  that are not victims. A victim has at most two such values: one that enters
  it from an earlier file and one that leaves it at its end. Beyond its own
  live bytes, a victim therefore costs up to the parts of two values that lie
  outside it, each read and written again.
  - With values much smaller than a file this is small. A 64 KiB value adds at
    most 64 KiB per file boundary.
  - With values as large as a file or larger, it can exceed what the round
    gains. Take a live 20 MiB value whose last continuation page lies in an
    8 MiB victim that is otherwise dead. Emptying the victim reads and
    rewrites all 20 MiB, most of it from healthy files. The files the value
    covered completely die with the move, and the part it held in its head
    file becomes garbage there.
  - The first version does not avoid this. Values of that size are better
    stored as very large values, in segment files. The case shows up as low
    value-file reclamation efficiency and in the bytes read from files that
    are not victims (see [Observability](#observability)).
- Mapped-page GC writes each page it moves and nothing else. It reads only the
  pages that are not cached.
- A key page that data-page GC writes into a file mapped-page GC then compacts
  is written twice in one task. Only the file that was the tail of the mapped
  stream when the task began can be such a file, and it is a victim only when
  fewer than `1 / file_amplify_factor` of its pages are mapped.
- A compaction task holds the partition's write slot until it commits, so user
  batches for the partition wait behind it. It yields the shard thread to the
  low-priority queue as compaction does today.

### Dead files

A value file that leaves the live table is dead: nothing in the current
version references it. It still has to be closed and deleted. Data-page GC
does not do that, because a dead file is never a victim. A data file, which
holds the mapped stream, is dead when no mapping references it, as today.

- The partition keeps a **dead list**: value files that have left the table
  and are still on disk. The list is in memory only. After a restart it is
  empty, and the next file GC pass finds leftover files by listing the
  partition, as it does today.
- Deletion is the existing file GC (`WriteTask::RunFileGc`). It already
  handles data files and segment files as two classes, each with its own
  retained set. Value files become a third: listed by their name, retained
  when a live table lists them, and otherwise closed (`CloseFiles`) and
  removed the way the other classes are, locally and in object storage.
- A dead file can still be retained: by a reader's older snapshot, by a branch
  manifest, by an archive, or by the in-flight watermark that protects the
  active tail files. It then stays on the dead list and a later pass retries
  it.
- File GC runs at the end of every compaction task, as it does today. It is
  also requested on its own, without a compaction, when the dead list reaches
  one eighth of the partition's bytes on disk. Without that second trigger,
  dead value files would wait for the next compaction, and neither GC trigger
  counts them: they were never in the page mapping and are no longer in the
  table.
- One eighth is a starting value. A pass lists the partition's files, which in
  cloud mode is one request per thousand objects, so the threshold is
  proportional to the partition size to keep that cost per deleted byte
  constant.

### Fresh files that are already victims

This is a known limitation of data-page GC. It is not handled in the first
version.

The live table counts entry bytes, not pages. How much of a freshly written
value file counts as live therefore depends on how the entries pack into
pages. A review measured the existing `DataPageBuilder` with 10,000
uncompressed values of one size, 9-byte keys and 4 KiB pages:

| Value size | Entries per page | Live share of a fresh file |
| --- | --- | --- |
| 1,024 B | 3 | 75.97% |
| 2,020 B | 2 | 99.39% |
| 2,025 B | 1 | 49.98% |
| 2,030 B | 1 | 50.10% |

With `file_amplify_factor` at 2, a file is a victim when less than half of it
is live. The 2,025-byte files are under that line as soon as they are written,
with no update at all. Relocation packs the entries the same way, so the files
a round writes are victims again, and each round rewrites the whole partition
without gaining space.

The affected range is narrow:

- Two adjacent data pages always hold more than one page of entries, or the
  second page would not have been started. Apart from the partly filled page
  that ends each batch, a fresh file is therefore never much under half live.
- It falls under one half only by the page overhead, when nearly every page
  holds a single entry a few bytes short of half a page. In the measurement
  the affected value sizes lie between 2,020 and 2,030 bytes.
- A `file_amplify_factor` of 3 or more rules the case out.

The case is expected to be rare and is watched instead of prevented. In it a
round relocates at least as many value-file bytes as it reclaims, so the
value-file reclamation efficiency stays at or below 1 (see
[Observability](#observability)). If that is seen in production, the
accounting is revisited.

## Manifest and replay

A classic partition's manifest is unchanged. A separated partition appends one
section to the snapshot payload and one to each log payload, after the segment
sections. The presence of the section is what marks a partition as separated.

Snapshot section:

```text
layout_version(1B)
| data_head(varint64)
| branch_range_cnt(varint32)
| repeated { max_value_file_id(varint64) }
| live_tbl_bytes_len(4B)
| repeated { file_id_delta(varint64) | live_bytes(varint64) }
```

Log section:

```text
data_head(varint64)
| branch_range_cnt(varint32)
| repeated { max_value_file_id(varint64) }
| live_updates_bytes_len(4B)
| repeated { file_id(varint64) | live_bytes(varint64) }
```

- `data_head` is the next position of the data stream. The head of the mapped
  stream is the data allocator's `max_fp_id`, which the manifest records as it
  does today.
- The `max_value_file_id` list gives the highest value file id of each branch
  file range, in the order of `BranchFileMapping`. It is kept here and not in
  `BranchFileRange`, whose encoding every partition shares and which stays as
  it is. That keeps a classic partition's manifest unchanged.
- File ids in the live table are value file ids.
- Log entries carry absolute values, so replay overwrites and is idempotent. A
  reserved value removes a file from the table.
- Data pages and continuation pages add nothing to the mapping records. A
  commit records mapping changes for key and index pages only.
- The snapshot detects its optional segment section by the bytes remaining, so
  a separated partition always writes the segment section, even when it is
  empty.
- `Replayer` rebuilds the live table, the value-file allocator and the
  value-file maxima of the branch ranges along with the mapping. The
  cloud-mode rule that moves the allocator to a new file when the manifest
  term differs from the process term applies to both allocators.
- A table for a 100 GB partition with 8 MiB files has about 12,800 entries,
  roughly 70 KB in a snapshot.

Replay stays the single restore path, so cold open, reopen, cloud snapshot
install and archive restore all pick up the new section together.

Downgrade is not supported once a separated partition exists. The format
does not enforce that yet: a binary without this feature replays the manifest
without an error. See
[Binaries without the feature](#binaries-without-the-feature).

## Configuration and compatibility

| Option | Meaning |
| --- | --- |
| `kv_separation` (new, default off) | Partitions created while it is on use the separated layout. Requires `data_append_mode`. |
| `file_amplify_factor` (existing) | Trigger and victim threshold of both kinds of GC. |
| `enable_data_page_cache` (existing) | Key pages of a separated partition are always cached through this mechanism, whatever the option says. Data pages in value files are never cached. |
| `overflow_pointers` (existing) | No effect on separated partitions; overflow values use continuation pages. |
| `buffer_pool_size` (existing) | Must now hold the key pages; see [Memory and sizing](#memory-and-sizing). |
| `write_buffer_size`, `write_buffer_ratio` (existing) | A write task of a separated partition can hold two write buffers, one per stream, so the pool serves half as many tasks before writes get smaller. |
| `direct_io_buffer_pool_size` (existing) | In cloud mode a write task of a separated partition holds two cloud buffers, and a reserve is kept for downloads (a quarter of the pool, between one and four buffers). The pool has to be about twice the wanted write concurrency plus the reserve; 32 is the suggested value with 8 MiB files. It must be at least 3, or 0 for no limit. Its memory per shard is the buffer count times the larger of the two file sizes. |
| `pages_per_file_shift` (existing) | Size of data files only. In a separated partition they hold the index and key pages. The default stays 1 GiB: stores created with it depend on it. |
| `max_compact_concurrency` (new, default 1) | Compaction rounds one shard runs at a time, both layouts; 0 = no limit. See [Data-page GC](#data-page-gc). Decided 2026-12-23. |
| `max_compact_value_files` (new, default 16) | Value files one round collects, for the rounds the store starts itself and only with `key_log`; 0 = no limit. See [Data-page GC](#data-page-gc). Decided 2026-12-27. |
| `value_pages_per_file_shift` (new, permanent; ini key `value_file_size`) | Size of value files: 8 MiB by default (shift 11 with 4 KiB pages). The value file is the GC unit and, in cloud mode, the upload unit, so it is small; a larger value means fewer files per partition and longer GC rounds. Decided 2026-12-23. |

- The layout is fixed when a partition is created and recorded in its
  manifest. Both layouts can coexist in one store.
- Turning the option on or off later affects only partitions created
  afterwards.
- Request types, completion rules and the bindings are unaffected.

### Binaries without the feature

A current binary opens a separated partition without an error and then
misreads it in two places:

- **Manifest.** The snapshot and log decoders (`Replayer::DeserializeSnapshot`,
  `Replayer::ReplayLog`) ignore any bytes after their segment sections. A
  review confirmed this by replaying a snapshot and a log that carry the new
  sections. The binary drops the section, and with it the live table and the
  data stream head, the next time it rewrites the snapshot.
- **Entries.** `DataPageIter::DecodeEntry` reads the overflow bit and the
  compression bits independently, so it sees a pointer as an overflow value
  and a very large value at once. A read takes the very-large-value path and
  parses the pointer bytes as segment ids. A replace or delete takes the
  overflow path and frees the page ids it decodes from the pointer bytes.

One guard closes this, and it is in the code (the commit "refuse a manifest
with content this binary does not know", which applies to the classic code
alone). It protects only the binaries that carry it, so it must be in every
binary that goes to production, from the first one on, before a separated
partition can exist.

- **Unknown manifest content.** The decoders refuse a record that holds bytes
  after the last section they know: `Replay` returns
  `KvError::UnsupportedFormat` and the partition is not opened. Every use of
  a partition starts with a replay of its manifest (open, reopen, file GC,
  snapshot install), so such a binary reads, writes and deletes nothing of a
  separated partition. Two rules make this exact:
  - A separated partition's snapshot and log records always carry the
    separated layout section, from the first record on.
  - The section goes after the segment mapping section, which a separated
    partition always writes, empty if need be. That section has no tag, so a
    decoder takes whatever follows the branch metadata for it.

  A binary with the feature applies the same rule to its own section: a
  version it does not know, or bytes after the section, is refused with the
  same status.
- **Unknown value type.** Not implemented, and not needed for separated
  partitions: a binary with the manifest guard never decodes an entry of a
  partition it has refused. It stays available as a second line of defence
  (the decoder reports the pointer combination as an unknown type and never
  decodes it as another); its cost is the `ValueKind` change in the classic
  code.

File GC of such a binary leaves value files alone, because it acts only on the
file names it knows.

## Memory and sizing

The key-page entry size, from the encoding above:

| Field | Bytes | Note |
| --- | --- | --- |
| Shared and non-shared key lengths | 2 | |
| Key suffix | varies | bytes not shared with the previous key |
| Value length and flags | 1 | 2 when the pointer is 8 bytes or longer |
| Pointer: data page position | 3 to 5 | 3 while the partition's value files span under 8 GiB, 4 under 1 TiB |
| Pointer: entry size | 2 to 3 | 2 for entries under 16 KiB, 3 under 2 MiB |
| Timestamp delta | 5 to 6 | microsecond timestamps; 5 for gaps up to about 4.8 hours, 6 up to about 25 days |
| Expire time | 6 | only for keys with a TTL |
| Restart points | about 1 | amortized |

Everything except the key suffix comes to about 14 to 18 bytes, or 20 to 24
with a TTL. The suffix depends on the keys:

| Key shape | Suffix | Total per key, no TTL |
| --- | --- | --- |
| Sequential or dense keys | 1 to 2 | about 16 to 19 |
| Random 16 to 24 byte keys, 100M keys per partition | 12 to 13 | about 27 to 31 |
| Random 40 byte keys | 28 to 36 | about 42 to 54 |

What follows from that:

- With 1 KiB values and short keys, key pages are about 1.5 to 3 percent of
  the data size, with roughly 130 to 250 entries per page.
- Reusing the data-page entry costs about one byte per key against an entry
  designed for pointers, which could fold the size into the length field. Such
  an entry could also store the position as a delta against its neighbour,
  which would save two to four more bytes right after a bulk load, when
  neighbouring keys point at the same data page (see
  [Alternatives considered](#alternatives-considered)).
- A very large value's entry holds its segment encoding: 4 bytes, plus 4 per
  segment, plus the caller's metadata if there is any. With 256 KiB segments
  that is 20 bytes for a 1 MiB value and 164 for a 10 MiB value. Large
  metadata lowers the number of keys per key page, as it does in a classic
  leaf.
- With 100 byte values the same entries are 15 to 30 percent of the data size.
  The separated layout is not a good fit for small values.
- When key pages do not fit in the pool, the write path reads the missing ones
  and point reads on them take two I/Os. The layout still works, but the
  benefit shrinks toward the classic behaviour.
- The mapping table shrinks. It holds key and index pages only, so
  with 1 KiB values it has about one entry per 130 to 250 keys where the
  classic layout has one per three. The per-write-task copy of the
  mapping table and the manifest snapshot shrink with it.
- The write-buffer pool has to hold two buffers for every partition a shard
  writes at the same time. The pool is `write_buffer_ratio` (5 percent) of
  `buffer_pool_size` in buffers of `write_buffer_size` (1 MiB). When it is
  empty, a task that needs a buffer for one stream first submits the partly
  filled buffer of its other stream (see
  [Append streams](#append-streams)), so the two streams take turns and the
  writes get small. Measured on 2026-12-24 with `db_stress`, four partitions
  written at a time per shard, values of 100 to 6,000 bytes, 30 seconds:

  | Layout | `buffer_pool_size` (write buffers per shard) | Write requests | Mean size, data files | Mean size, value files | Written |
  | --- | --- | --- | --- | --- | --- |
  | Separated | 64 MiB (3) | 247,969 | 4.3 KB | 53.8 KB | 7.3 GB |
  | Separated | 1 GiB (51) | 21,426 | 474 KB | 900 KB | 18.1 GB |
  | Classic | 64 MiB (3) | 15,238 | 991 KB | none | 15.1 GB |

  With three buffers nearly every key page is a write of its own and the
  value stream is submitted about 54 KB at a time: about twelve times the
  write requests of the large pool and 40 percent of its write rate. A classic
  task holds one buffer and waits for it, so its writes stay whole. The
  default `buffer_pool_size` of 128 MiB gives six buffers: enough for three
  partitions written at once per shard, not more. Until the rule is changed
  (a key page could be written without a buffer when the pool is empty, so
  that the value stream keeps its buffer), a store with more partitions
  written at once needs a larger pool or a larger `write_buffer_ratio`.

## Cost comparison

Estimates for uncompressed 1 KiB values, where a data page holds 3 entries.

| Operation | Classic | Separated, key pages cached |
| --- | --- | --- |
| Update, one key per leaf | 4 KiB read, 4 KiB write | no read; about 1.33 KiB of data, a third of a page, plus up to 4 KiB of key page |
| Update, batch with locality | one leaf read and write per 3 keys | no read; data bytes plus one key page per 130 to 250 keys |
| Replace or delete an overflow value | one leaf read, plus one page read per 16 overflow pages of the old value | no read |
| Read an overflow value of n pages | the leaf, then a round of page reads per 16 pages | range reads of up to 1 MiB each, with no round trip between them |
| Replace or delete a very large value | one leaf read | no read |
| Point read, key present | 1 read | 1 read |
| Point read, key missing | 1 read | no read |
| Scan of n keys | about n / 3 page reads | between n / 3 and n page reads |
| Delete | leaf read and write | key page write |
| GC of a file that holds values | move live pages | relocate the live entries and rewrite their key pages |

Two smaller effects:

- Each batch ends with one partly filled data page. Batches are usually much
  larger than a page, so the padding is a small share of the bytes written. A
  workload of batches smaller than a page would instead leave most of each
  data page as padding and make GC run more often.
- Keys in a batch-ordered page share shorter prefixes than adjacent keys do,
  so data-page entries are slightly larger than in the classic layout.

## Crash consistency and concurrency

The model is unchanged.

- A write task works on copy-on-write metadata. Data pages, key pages and
  index pages are written first; the manifest record makes them visible. A
  crash before the record leaves unreferenced pages past the recorded stream
  heads, as today.
- The live table and the heads of both streams are in the same record as the
  mapping changes.
- Readers hold a `MappingSnapshot::Ref` and pin the key pages they use. The
  snapshot references old key-page versions through its mapping and value
  files through its copy of the live table, so both stay readable until the
  snapshot is released. File GC deletes a file only when nothing references
  it either way.
- GC and user writes on a partition never run at the same time, because both
  go through the partition's write queue.
- Every step of a task reads the tree through the task's own copy-on-write
  mapping, never through the mapping the task started from. A page rewritten
  earlier in the task is visible only there; see
  [Mapped-page GC](#mapped-page-gc).

## Store modes

- **Cloud.** Files are still append-only files of one partition, uploaded when
  sealed and at commit. Value files are uploaded, downloaded and evicted from
  the local cache like data files. The extra cost is the second tail file per
  commit. Reading a cold value downloads its file, as today.

  The second tail also brings a second local read. An object cannot be
  appended to, so every upload of a partly filled file sends the whole file,
  and `UploadFile` reads from the local file the part that earlier tasks
  wrote (`ReadFilePrefix`). That prefix is between nothing and almost a whole
  file, half a file on average when commits are small. With 8 MiB files a
  commit therefore reads about 4 MiB per stream on average and up to almost
  8 MiB: about 8 MiB and up to almost 16 MiB for the two streams, against 4
  and 8 today. These reads are sequential and happen once per commit, not
  once per key, so the reduction of random reads stands. They are still
  background reads on the local device, and they are counted on their own
  (see [Observability](#observability)).

  The rest of the cloud code treats value files as it treats data files:
  - the restore of the local cache at start drops the newest value file,
    like the newest data file, because it may hold appends the cloud never
    received;
  - prewarm downloads value files;
  - cloud file GC deletes the value files that neither a live snapshot, nor a
    manifest in the cloud, nor the in-flight guard keeps, and then their
    copies in the local cache;
  - deleting a branch deletes its value files.
- **Standby.** Replication must copy value files. There are two ways to
  replicate a local store. A push (`CheckpointPusher`) copies them: it sends
  the files of an archive, which include the value files in its live table, and
  follows the rule below for both tails. The rest of this item is about the
  other one, a replica that pulls, which does not copy them yet and refuses
  separated partitions. The rsync job of the
  standby service (`StandbyService::StartRsyncJob`) copies the files named
  `data_*` and nothing else, then the manifest. Left as it is, a standby
  would receive the manifest and the key pages without the value files they
  point to. The job includes `value_*` as well. The order stays files first
  and manifest last, so an installed manifest never names a value file that
  has not arrived.

  The job must also stop relying on rsync's quick check for files that can
  still change. The check skips a file whose size and modification time are
  the same as on the standby. An append-mode file is preallocated, so an
  append never changes its size, and rsync compares the time in whole
  seconds. An append in the same second as the write the standby last saw is
  therefore skipped, and if nothing writes to the file in a later second, the
  standby keeps the old contents for good. A review reproduced this with the
  job's `rsync -a --inplace` flags, and so did a local run with rsync 3.2.8
  on an 8 MiB preallocated file: the page appended after the first copy was
  still zero on the standby after the second. This is in the classic layout
  today, for the tail data file. The separated layout adds a second mutable
  tail, the tail value file.

  The rule: a file that can have changed since the standby's last copy is
  transferred without the quick check (`--ignore-times`). In each stream
  those are the file that was the tail in the standby's installed manifest
  and every file after it. Files before it were sealed and complete at the
  last copy and never change again. rsync still sends only the blocks that
  differ; the cost is reading one tail file per stream on both sides at each
  copy. Comparing times to the nanosecond (`--modify-window=-1`) narrows the
  window and does not close it, because two writes can carry the same
  timestamp.
- **Archives.** An archive manifest carries the live table and pins every file
  it references. Files emptied by GC remain until the archives that reference
  them are pruned.
- **Branches.** A new branch inherits the mapping, the live table and the
  branch file ranges, which now carry a value-file maximum, so a value file
  written by an ancestor resolves to that ancestor's branch and term. Its
  data stream starts at the next value file id, as its mapped stream starts
  at the next data file id, so the parent's tail value file is sealed early
  from the branch's point of view (see
  [Files sealed before they are full](#files-sealed-before-they-are-full)).
  The branch's GC may move its live entries out of a file an ancestor still
  uses; the file then stays for the ancestor, as file GC already ensures.

## Observability

**As implemented.** The list below is in the code as `KvSeparationStats`
(`include/kv_separation_stats.h`): one counter block per shard, read with
`EloqStore::GetKvSeparationStats()`, exported as `eloqstore_kvsep_*` metrics
when the engine is built into the transaction service, and logged by
`db_stress`. The field names and where each is counted are in
`docs/architecture/11-kv-separation.md` ("Metrics"). Where the code differs
from the list:

- Reads of write tasks are counted by the type of the page read (key page,
  index page, other), not by a reason code. In a separated partition all
  three are expected to stay at zero while the key pages fit in the cache.
- Written and live bytes are not kept per partition as metrics, which would
  be a time series per partition. A shard has two gauges, the size and the
  live bytes of the value files of its loaded partitions, and a counter of
  the bytes written to value files.
- The code keeps no dead list, only a count of the files that left the
  table since file GC was last asked for (see
  [Implementation status](#implementation-status)). The counters are the
  files that died, the files and bytes file GC deleted, the passes, and how
  many passes a commit asked for because dead files piled up; dead minus
  deleted is what waits.
- The round duration is a total in microseconds beside the number of rounds.

The list as designed:

- Key-page cache hits and misses, counted separately for the write path, the
  read path and GC.
- Storage reads issued by write tasks, by reason. A key-page miss is the only
  expected reason for a page read. In cloud mode a commit also reads the
  prefix of each tail file it uploads; those reads are counted separately, in
  requests and bytes, per stream.
- Range reads of the data stream: requests, pages, and ranges split at a file
  boundary, by user (point read, scan, GC).
- Overflow values: values and continuation pages written, and values that
  cross a file boundary.
- Per-partition written bytes and live bytes.
- Data-page GC: rounds, round duration, victim files, entries relocated, key
  pages rewritten, bytes read and written, and of the bytes read, those from
  files that are not victims.
- Efficiency of data-page GC, as two ratios over three counters. The counters
  are exported, so each ratio can be taken over any period.
  - **Reclaimed**: the size of the value files that rounds empty. These are
    the victims, and any other file that loses its last live bytes because a
    value reaching into it was relocated.
  - **Relocated**: the bytes of the data pages and continuation pages the
    rounds write to value files.
  - **Key pages**: the bytes of the key pages the rounds rewrite.

  **Value-file reclamation efficiency** is reclaimed divided by relocated. It
  says whether the value stream gains space. Above 1 it does. A ratio that
  stays at or below 1 means GC rewrites value files without gaining space,
  which is the signature of
  [Fresh files that are already victims](#fresh-files-that-are-already-victims).

  **Overall GC efficiency** is reclaimed divided by relocated plus key pages.
  It says what a reclaimed byte costs in writes. It can be below 1 in a round
  that does its job, when the live entries of a victim are spread over many
  key pages. A round that reclaims an 8 MiB victim by relocating 4 MiB of
  values and rewriting 6 MiB of key pages has an overall efficiency of 0.8
  and a value-file efficiency of 2: the value stream gained 4 MiB. The
  rewritten key pages are a write cost, and the garbage they leave is in the
  mapped stream, where mapped-page GC collects it.
- Mapped-page GC: files compacted, pages moved from the cache and pages read
  from storage, split into key and index pages.
- Dead files: files and bytes on the dead list, files deleted, file GC passes
  and what triggered them.
- Scan: data pages read per key returned.

## Testing

- **Formats.** Each of the four flag combinations decodes to exactly one
  `ValueKind`, and the builder writes each kind. Pointer values round-trip
  through `DataPageBuilder` and `DataPageIter`. A key page that mixes
  pointers, empty values and very large values, with restart points, TTL
  entries and maximum-length keys. A classic partition never writes the
  pointer combination, and reading one there is reported as corruption.
- **Differential.** The same randomized workload on a classic and a separated
  partition must return identical results for reads, floors and scans.
  Entries whose expire time has passed are left out of the comparison, because
  the two layouts remove them at different moments.
- **Expiry.** An entry whose expire time has passed is still returned by a
  point read, a floor and a scan, with its expire time, until a write to its
  key page or `CleanExpiredKeys` removes it. Removing it subtracts its live
  bytes.
- **Write cases.** Insert, update, delete, stale timestamp, TTL added, changed
  and removed, expired on arrival, key-page split, redistribution, merge and
  removal. A short key page that is the first child of its index page is left
  as it is, and every key on both sides of that index-page boundary is still
  found.
- **Key-page links.** After any workload, walking the next links from the
  first key page visits the same pages in the same order as an in-order walk
  of the index, and the previous links mirror them.
- **Overflow values.** Values from one byte over a page to several files long;
  an entry that starts in the middle of a data page and one that starts a
  page; a value that crosses a file boundary and one that covers several
  files; replacement and deletion with no storage read; the live bytes of
  every file a value covers; a continuation page with the wrong `head_fp` is
  reported as corruption.
- **File classes.** A data file and a value file with the same id coexist.
  File GC, the branch file ranges and the in-flight watermark treat the two
  classes separately, across restart, branch creation and a term change.
- **Very large values.** Replacement and deletion free the old segments with
  no storage read, and with no leak across restart.
- **Accounting.** After any workload, the live table equals a recount from the
  key pages. After a restart it equals the pre-crash committed state.
- **Data-page GC.** Dead data page, relocation of live entries, fully dead
  file without a read, concurrent readers holding old snapshots, abort in the
  middle of a round. For overflow values: a live value relocated, a dead one
  skipped without reading its pages, a value that runs into the next file, and
  a victim that begins in the middle of a value. A value larger than a file
  whose last page lies in a victim: it is relocated whole, the files it
  covered completely leave the table, and its head file loses its share.
- **Files sealed early.** After a term change and after a branch is created
  in the middle of a value file: the file is collected by its full size, the
  round stops reading once its live bytes are found, and every key still
  reads its value. A victim with a damaged page that held a live entry is not
  emptied and is reported; one whose damaged page held nothing live is
  collected.
- **GC efficiency.** In a scripted round, the three counters equal the size
  of the files the round empties, the bytes of the data and continuation
  pages written and the bytes of the key pages rewritten. A load of values
  just under half a page reports a value-file reclamation efficiency at or
  below 1. A round whose live entries are spread over many key pages reports
  an overall efficiency below 1 with a value-file efficiency above it.
- **Mapped-page GC.** Whole-page move of key and index pages, from the cache
  and from storage; both kinds in one compaction task. A key page that
  data-page GC rewrote is moved in the same task while a reader pins its old
  version, with the new version cached and with it not cached: the moved page
  is the new version, and every key still reads its value after the victim
  value file is deleted.
- **File retention.** A value file is kept while an old snapshot, a branch or
  an archive lists it in its live table, and is deleted after the last one is
  gone.
- **Dead files.** A file that dies without a GC round is closed and deleted
  once the dead-list threshold is reached; files left over by a crash are
  found by the next pass.
- **Manifest.** Replay of snapshot plus log, torn tail, rotation; a classic
  partition's manifest is byte-identical to today's.
- **Write buffers.** A pool of one buffer, and more concurrent write tasks
  on a shard than the pool has buffers: every task completes.
- **Range reads.** An overflow value of more than 128 pages. A range that
  crosses a file boundary. A scan whose data pages are adjacent reads them as
  one range, and one whose pages are scattered reads them one by one. A
  damaged page inside a range is reported.
- **Cloud uploads.** A task that writes both streams uploads both tails. A
  file of either stream that is sealed in the middle of a task is uploaded
  once.
- **Cloud buffers.** More concurrent cloud write tasks than half the cloud
  buffer pool, with files sealed in the middle of tasks and with downloads
  for key pages that are not in the local cache: every task completes.
- **Store modes.** Cloud, standby, archive restore and branch creation on a
  separated partition.
- **Standby.** A standby opened cold after the master has run data-page GC
  reads every key: the value files its manifest names are present, including
  those the round wrote. Two commits within the same second, with a copy to
  the standby between them and one after: the standby reads the values of
  the second commit, for the tail value file and for the tail data file. The
  same with the file sealed right after the second commit.
- **Unknown value type.** A page with a combination of flag bits the binary
  does not know: a point read returns the status, a scan steps over the
  entry, and a write that must rewrite the page fails without changing it.
- **Stress.** `db_stress` with the option on. As run on 2026-12-24 (debug
  build, 16 partitions on 4 shards, 20,000 keys each, 1 MiB value files,
  values of 100 to 6,000 bytes unless noted; every run ended with the tool's
  full verification):

  | Run | What it adds | Result |
  | --- | --- | --- |
  | Mixed reads, floors, scans and batches of 2,000 keys | the base case; 30 GB written, 206 GC rounds over 30,094 victim files | passed in 81 s (classic layout: 210 s) |
  | Batched mode: 320,000 batches of 10 keys, scans that must see a batch whole | small commits, 13,536 GC rounds | passed in 260 s (classic: 290 s) |
  | 2 MiB buffer pool | key pages evicted: 32,558 key-page misses on the write path, each one page read | passed |
  | Values up to 40,960 bytes, no limit on compaction rounds | 2.6 million overflow values, 50,852 of them across a file boundary; GC reading outside its victims | passed |
  | Kill points, 12 minutes in two loops | 37 crashes: 25 in buffered writes, 7 in GC after the relocation, 4 in the manifest write and sync, 1 at file creation | every restart verified |
  | SIGKILL after 5 to 25 seconds, 5 minutes | 18 kills | every restart verified |
  | Cloud mode, 4 partitions | uploads of both streams; 1,237 prefix reads of tail files | passed |

  No round left a victim unreconciled in any run.
- **Benchmarks.** Storage reads per page written during batch load, foreground
  read tail latency during batch writes, space amplification, GC write volume
  and GC efficiency, scan throughput before and after random updates, and
  key-page memory, each against the classic layout.

## Delivery phases

1. `ValueKind` in the classic code, with the fourth variant reported as
   unknown. No format change.
2. The value-file class, including its replication to standbys, and the
   manifest section. The pointer value type, overflow values, write path and
   read path behind the option, without GC. Differential tests.
3. File live table, both kinds of GC and dead-file deletion.
4. Scans and the TTL tree on key pages. Until then the TTL tree can stay in
   the classic layout, since it is a separate tree.
5. Metrics, benchmarks and threshold tuning.
6. Update `docs/architecture/` (05, 06, 08 and the glossary in 01) in the same
   changes that land the code.

## Implementation status

As of 2026-12-24, on the branch `feat/kv-separation`.

In the code, with tests (`tests/value_kind.cpp`, `tests/kv_separation.cpp`,
and the `[kv_separation]` cases of `tests/cloud.cpp`), for local and cloud
stores:

- `ValueKind`, with the pointer kind, in the builder, the iterator and every
  reader of the flag bits.
- The value-file class: `TypedFileId`, file names, branch file ranges,
  opening, creating, reading and writing.
- The `kv_separation` option and the per-partition layout.
- The manifest sections, replay, archives and branch snapshots.
- The write path: entries appended to data pages of value files, pointers in
  key pages, overflow values with continuation pages, retiring by arithmetic,
  the file live table.
- The read path: point reads, floors and scans resolve pointers, with range
  reads of the data stream.
- Scans that take key pages from the cache and read the data pages of a run
  of entries together, adjacent ones as one range.
- Key pages always cached.
- Two append aggregators and the write-buffer rule.
- File GC of value files: retention by the live tables of live snapshots and
  of manifests on disk, the in-flight guard, deletion.
- Data-page GC with reconciliation, the relocation of overflow values, and
  the mapped-page GC change, in one compaction task. A victim that does not
  reconcile is kept out of later rounds until the store restarts.
- The second file-GC trigger: file GC is requested by a commit when the value
  files that left the live table since the last request reach one eighth of
  the partition's value files.
- Value files with their own size (`value_pages_per_file_shift`, 8 MiB).
- A data-page GC round that ends early, once its partition is back under the
  trigger threshold, for a waiting write or a waiting partition; and at most
  `max_compact_concurrency` compaction rounds per shard (default 1).
- Every new data, value and segment file preallocated, and appends handed to
  io_uring's workers (both layouts).
- The manifest guard: a record with content the replayer does not know is
  refused with `UnsupportedFormat`, in the classic code and for the separated
  layout's own section.
- Cloud mode: one upload state per stream, the cloud buffer rules, uploads of
  sealed value files and of both tails before the manifest, downloads, the
  cache restore, prewarm, cloud file GC and branch deletion of value files.
- The options in the bindings: `kv_separation`, `value_pages_per_file_shift`
  and `max_compact_concurrency` in the C API, the Rust SDK and the Python
  SDK.
- The key-page merge rule: a key page that a batch leaves shorter than a
  quarter of a page merges into its left neighbour or takes entries from
  it, under one index page.
- The metrics under [Observability](#observability), the prefix-read
  counters of cloud mode among them: `KvSeparationStats`, 58 counters and
  gauges per shard.
- A scan's read-ahead stops at the end key of the scan. The counters showed
  the need: the stress tool's range scans read 5.0 data pages per entry
  returned, 1.27 with the bound.
- The separated layout in `db_stress` and its crash tests, with kill points
  in the buffered write path and in data-page GC; see
  [Testing](#testing) for what was run.

Not in the code yet:

- Replication of value files to a replica that pulls (`standby_master_addr`).
  The option is refused there until then. Pushed copies include them.
- Metrics per partition (the space gauges are per shard), and the benchmark
  tree's counters of device I/O by issuer and of scheduling
  (`eloqstore_qos_kvsep`), which were written for the benchmark and are not
  ported.

## Alternatives considered

| Alternative | Why not chosen |
| --- | --- |
| Limit write concurrency (`max_write_concurrency`) | Smooths the reads but does not remove them. Still worth setting. |
| Larger data-page cache | Classic leaves hold the values, so the leaf level cannot stay cached. |
| A purpose-built key page: its own page type and entry format | The entry could fold the size into the length field and store the position as a delta, saving about one byte per key and two to four more right after a bulk load. It needs a new page type, builder and iterator, and its own copy of the leaf write path, links and cache handling. A data page with pointer values reuses all of that and adds one value kind. |
| A logical id per value, with the value's location in the mapping table | Removes the key-page rewrite too, and makes GC a mapping-only change. Costs 8 bytes of resident mapping per key and a manifest proportional to the key count, and the mapping table's whole-table paths (copy per write task, fixed-size snapshot rotation) would have to change first. A candidate follow-up. |
| Logical ids for data pages, through the mapping table | Would let GC move a data page without touching its key pages. GC never moves a data page whole, so the indirection would go unused, and it costs one mapping entry per data page in resident memory, in the per-write-task copy and in every manifest snapshot. |
| Move mostly-live data pages whole during GC | With logical ids for data pages it would save the key-page rewrites for those pages. But the live share of a page is known only after every key in it has been looked up, and a page moved whole carries its garbage into the new file. Dropped for simplicity, and logical ids for data pages with it. |
| Classic overflow pages, chained and mapped | They need logical ids, so they belong in the mapped stream, where long-lived value bytes share files with short-lived key pages and are moved along by mapped-page GC. Reading takes a round per 16 pages, and replacing a value needs storage reads to find the pages to free. Replaced by continuation pages. |
| One file-id counter for both streams, in one file class | Keeps file names, `TypedFileId` and the branch file ranges as they are. But the data stream's files are then not consecutive in file id, so a value that crosses a file boundary has to find its next file in the live table or in an extra field of the key entry, and the mapped stream's allocator has to leave the other stream's files out of its space statistics. |
| Never let a value cross a file boundary | Seal the file early and start the value in a new one. Sealed files would differ in size, so the live table would need each file's written size, and a value larger than a file would have to cross anyway. With consecutive positions a crossing costs nothing. |
| A third append stream for GC output | Would keep long-lived relocated values apart from fresh writes, so they are not relocated again when the fresh part of a file dies. It helps only when updates are skewed, and the access pattern is not known in advance. Not planned. |
| Sort GC output by key across data pages | Would give range scans some locality among the entries one round moves. The round would have to hold the values in memory, and scans are not promised locality anyway. Not planned. |
| Deferred key-page flush, with data pages as the redo log | Avoids most key-page writes when updates are skewed. Needs dirty cached pages, a sequence number per key page, delete markers in data pages, and a replay that reads recent data pages. For uniform updates the redo window has to be a large share of the data to pay off. A candidate follow-up. |
| Never persist the index and rebuild it by scanning | Recovery cost grows with the data set, and partitions here are opened lazily and replayed for cloud and standby. |
| Delta chains or buffered index nodes | A point read would need more than one storage read. |

## Open questions

Three choices were made without data, to be checked by measurement:

1. **Two tail uploads per commit in cloud mode.** Accepted. Each upload also
   reads the tail file's prefix from the local file. If the cost shows up for
   small partitions, letting them share one stream is the fallback.
2. **Whole-partition GC rounds.** Settled 2026-12-23: user batches did stall
   behind GC (write stretches of 6 to 19 s with nothing completed), so a round
   now ends early for a waiting write or a waiting partition once its
   partition is back under the trigger threshold, and a shard runs one round
   at a time. See [Data-page GC](#data-page-gc).
3. **The dead-list threshold** of one eighth of the partition's bytes on disk.

One known gap is accepted for now, and one is settled:

1. **Fresh files that are already victims.** Values just under half a page
   make data-page GC rewrite a partition without gaining space; see
   [Fresh files that are already victims](#fresh-files-that-are-already-victims).
   The case is expected to be rare. A value-file reclamation efficiency that
   stays at or below 1 in production is the signal to revisit the accounting.
2. **Rejection by binaries without the feature.** Settled 2026-12-24 by the
   manifest guard; see
   [Binaries without the feature](#binaries-without-the-feature). What is
   left is a release rule, not code: the guard has to ship in every
   production binary before the option is turned on anywhere.
