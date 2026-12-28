# Key log: writing key pages back periodically

Status: design settled 2026-12-25. Implementation in progress; see
[Implementation status](#implementation-status).

Applies to partitions in the separated layout (`docs/architecture/11-kv-separation.md`).

## Problem

A commit rewrites every key page that holds a changed key. When updates are
spread over the key space, that is nearly every key page of the partition, for
a small share of the keys.

Measured with 40 million keys of 1 KB, 128 partitions and 100,000 updates per
second: a partition has about 1,250 key pages (5 MB) and 312,000 keys, and a
commit every 6 seconds changes about 4,700 of them. All partitions together
write 635 MB of key pages per checkpoint, about 105 MB/s, next to about
130 MB/s of values. In cloud mode it is more: a commit uploads the data files
it touched whole, so about 13 MB per partition and commit.

## Idea

A commit appends the changed key entries to a log and keeps the rewritten
pages in memory. The pages are written once the log has reached a size limit.

| | Without the log | With the log |
| --- | --- | --- |
| Every commit writes | values, key pages, index pages, manifest record | values, one log part, manifest record |
| Key and index pages are written | by every commit | by the commit that takes the log over its limit |
| Opening a partition | replays the manifest | replays the manifest, then applies the log |

An entry in the log is about 25 to 40 bytes: 140 KB per partition and commit
in the example, and about 3 MB/s in total.

## Terms

- **Base**: the tree as the data files hold it, that is, as of the last
  write-back: its roots and its page mapping. The manifest describes the base.
- **Log part**: the key changes of one commit, in one file or object.
- **Unwritten page**: a key page or index page that differs from the base and
  is only in memory.
- **Logged commit**: a commit that writes a log part and no key or index page.
- **Write-back**: a commit that writes every unwritten page and drops the log.

## Commit

A logged commit:

1. writes the values to the value files, as today;
2. writes its log part;
3. waits until both are durable (cloud mode: uploaded);
4. appends the manifest record, which lists the log parts and carries the
   value-file live table. It carries no page mapping change and the roots of
   the base;
5. installs the new root in memory.

The guarantee is the one of today: a commit that has completed is durable, and
one that has not leaves the previous manifest in force. In cloud mode the
part has to be in the object store before the manifest names it, because a
completed checkpoint lets the caller truncate its own log.

A write-back writes the pages and one manifest record with every mapping
change since the base, and an empty part list. It covers the whole partition
in one commit. Writing back single pages would not do: after a split the
entries of one old page are in two new ones, and writing only one of them
would lose the entries of the other.

### When a commit writes back

- The log, with this commit's part, would exceed the limit
  (`key_log_limit`; 0 stands for the size of the partition's key and index
  pages, at least 1 MB).
- The shard's unwritten pages exceed three quarters of its page cache, or no
  cache slot was free for a rewritten page. A commit holds the old and the new
  copy of every page it changes until it is durable. When all partitions of a
  shard commit at the same time and their changes touch most key pages, the
  cache therefore has to be more than 2.7 times as large as the key pages.
  With a smaller one, most commits write back and the log saves little.
- The task needs the base to match memory: truncation, compaction of data
  files, creation of a branch.
- The partition has no manifest yet, or the option is off while a log exists.

Partitions that were loaded together would all reach the limit in the same
checkpoint. The limit of a partition is therefore scaled by a factor between
0.5 and 1 that depends on the partition and on the number of the first part,
so the write-backs spread out.

## The log

### Parts

One commit writes one part, a file of its own:
`keylog_<number>_<branch>_<term>`. A part never changes once the manifest
names it. This is what the object store needs, since an object cannot be
appended to, and local mode uses the same form, so that there is one format,
one recovery path and no growing file to keep in step on a standby.

Numbers increase and are never reused, also across write-backs: the manifest
carries the next one. A part written by a commit that then failed or crashed
has a number the manifest does not list; the next commit of the same term
replaces it, and a new term writes under its own name.

In cloud mode a part is uploaded from memory and is not kept in the local
cache: it is read only when a partition is opened, all parts of the log at the
same time. The upload starts when the commit's values are in the object store,
because an upload holds a transfer buffer until it is done and a write task
may not wait for one while it holds others.

A part that the manifest lists and storage does not have is reported as
`ResourceMissing`, never as `NotFound`: callers read `NotFound` as "the
partition does not exist", and the next write would start an empty one.

### Format

```text
part    := checksum(8B) | version(1B) | body_len(4B) | body | padding to 4 KB
body    := section*
section := tree(1B) | entry_cnt(4B) | section_len(4B) | entry*
entry   := flags(1B) | shared_key_len(varint32) | rest_len(varint32) | rest
           | [ value_len(varint32) | value | ts_delta(zigzag varint64)
               | expire_ts(varint64) ]
flags   := bit 0 delete, bits 1-2 value kind, bits 3-4 compression
```

The checksum covers everything after it up to the padding. `tree` names the
main tree or the TTL tree. The bracketed fields are absent
for a delete. Entries of a section are in key order and share prefixes with
the entry before.

An entry is the state of the key after the change, exactly as the leaf holds
it: for most entries the pointer to the value. It does not say what the change
was, so applying a log twice gives the same tree, and only the last entry of a
key matters.

Every change of a leaf entry is logged where the leaf merge decides it:
inserts, updates, deletes, entries dropped because they expired, and pointers
changed by garbage collection. Splits, merges and index pages are not logged;
they follow from the entries.

### Manifest section

A manifest record ends with a new section, after the separated layout's:

```text
key log section := version(1B) | next_number(varint64) | part_cnt(varint32)
                   | per part: number(varint64) | term(varint64) | bytes(varint32)
```

It is the whole list in every record, so the last record decides. It is
written once a partition has used the log, and never for other partitions,
whose manifests stay as they are. A binary that does not know the section
refuses the partition (doc 06, "A manifest this binary does not fully
understand is refused").

## In memory

- An unwritten page is an ordinary cached page (`MemCachedPage`) that the
  mapping points to, marked as unwritten. It has no file page and is not on
  the eviction list.
- Every mapping snapshot that refers to an unwritten page holds a pin on it.
  A commit makes new copies of the pages it changes; the old copies go when
  the last snapshot that uses them does. Readers of an older snapshot keep
  what they started with.
- `RootMeta` keeps the base (mapping snapshot and roots) next to the current
  root while the log is not empty. The base snapshot also keeps the base's
  data files from being deleted. It lists no value files: base key pages may
  point to values that are gone, and nobody reads them, because every such
  entry has a newer state in the log.
- Dropping a partition's root from memory drops its unwritten pages. Nothing
  is lost: the next access opens it from the manifest and the log.

## Opening a partition

1. Replay the manifest: base roots, base mapping, value stream, part list.
2. Read the parts and keep the last entry of each key.
3. Apply them in one pass through the leaf merge, in a mode that takes an
   entry as it is: no timestamp check, no expiry, no change to the live table,
   which the manifest already has in its final state.

The result is in memory as unwritten pages. This happens inside
`PageManager::FindRoot`, before anyone sees the root.

The cost is reading up to one log and most of the partition's key pages,
about as much again. The first access to a partition after a restart or on a
new machine waits for that. This was accepted; `key_log_limit` trades it
against how often key pages are written.

Nearly all of that is computing, so the task stops every 100 us and goes on in
the shard's next round (`MaybeYieldToNextRound`). It keeps its class: a client's
read does not queue behind background work.

## Garbage collection and files

- **Value files**: a round moves entries and logs their new pointers. It no
  longer rewrites key pages on disk, so a round may be small: it collects at
  most `max_compact_value_files` files.
- **Data files** get garbage only from write-backs, so only a write-back asks
  for their compaction. A round that comes while pages are unwritten commits
  first: to the log when the data files are within their limit, and it leaves
  them alone, otherwise with a write-back, and it compacts them then.
- **Log parts**: file GC keeps the parts that the current root, another
  branch's manifest or an archive lists, and those not committed yet (numbers
  from `next_number` on). A write-back asks for a file GC pass. The part of a
  failed commit can stay until the log is used again, one file at most.
- **Archives** copy the base, the live table and the part list.
- **Branches** start from a write-back, so a branch has no parts of its
  parent.

## Standby

- **Object store shared with the owner**: a reopen reads the new manifest and
  applies the whole log to the base again. Most of the base's pages are in the
  cache; the parts are downloaded each time. When the base has not changed
  since the last reopen, it would be enough to read the parts that were added
  and to apply them to the pages in memory. That is not built.
- **Pushed copies** (`CheckpointPusher`): the parts are listed with the
  archive's files (`ArchivedFiles::key_log_parts_`) and sent once each, before
  the manifest. The backup applies them like any other log.

## Alternatives considered

| Alternative | Why not |
| --- | --- |
| The value files as the log | They hold key, value and timestamp already, but recovery would read all recent values, about 40 times as much, and deletes would need a marker. |
| The log inside the manifest | One write less per commit, but cloud mode uploads the manifest whole at every commit. |
| One growing log file | Cloud mode would upload it whole at every commit, and a standby would have to refresh its copy. |
| Write-back by time | The volume written and the recovery time would both depend on the load. The size of the log bounds them. |
| Writing back page by page | Breaks at splits, as described under [Commit](#commit), unless every page carries the log position it includes and the index is logged too. |

## Implementation status

| Part | State |
| --- | --- |
| Local mode: logged commits, write-back, recovery, file GC | done: `tests/key_log.cpp`; `tests/kv_separation.cpp` with `ELOQ_TEST_KEY_LOG` set; `db_stress --key_log` with kill points |
| Cloud mode: upload before the manifest, download on open, cloud GC | done: `tests/key_log.cpp`; `tests/cloud.cpp` and `tests/cloud_takeover.cpp` with `ELOQ_TEST_KEY_LOG` set |
| Standby with pushed copies | done: `tests/checkpoint_push.cpp`, also with `ELOQ_TEST_KEY_LOG` set |
| Standby: applying only the parts that were added | not started |
| Options of the data store service (`eloq_store_key_log`, `eloq_store_key_log_limit`) | done; there the log is on by default for stores with `eloq_store_kv_separation` (decided 2026-12-27), while `KvOptions::key_log` stays off by default |
| Metrics (doc 11, "Metrics") | done |
