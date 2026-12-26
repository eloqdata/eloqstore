# db_stress

`db_stress` is a stress/load tool for EloqStore. It drives mixed read/write
workloads across multiple tables/partitions and can run in local or cloud
mode. Append mode is recommended for realistic write-heavy tests.

## Build

```bash
cmake -B build
cmake --build build -j"$(nproc)"
```

Binary path: `build/db_stress/db_stress`

## Minimal run (append mode, local)

```bash
./build/db_stress/db_stress \
  --data_append_mode=true \
  --db_path=./data/stress_test \
  --n_tables=1 \
  --n_partitions=1 \
  --max_key=10000 \
  --keys_per_batch=2000 \
  --ops_per_partition=100000
```

This uses defaults from `include/kv_options.h` for the remaining storage
options. Data is created under `--db_path`.

## Minimal run (append mode, cloud)

```bash
./build/db_stress/db_stress \
  --data_append_mode=true \
  --cloud_store_path=mybucket/eloqstore-stress \
  --db_path=./data/stress_test \
  --n_tables=1 \
  --n_partitions=1 \
  --max_key=10000 \
  --keys_per_batch=2000 \
  --ops_per_partition=100000
```

`--cloud_store_path` enables cloud mode. Cloud defaults (provider/endpoint/keys)
come from `include/kv_options.h`. If you need custom credentials or endpoint,
use an ini file (see below).

## Configuration

There are two groups of knobs:

1) Workload flags (stress behavior)
- `--n_tables`, `--n_partitions`
- `--ops_per_partition`, `--keys_per_batch`, `--max_key`, `--active_width`
- `--shortest_value`, `--longest_value`
- `--write_percent`, `--point_read_percent`, `--floor_read_percent`
- `--num_readers_per_partition`, `--max_verify_ops_per_write`
- `--test_batched_ops_stress` (batched vs non-batched)
- `--syn_scan` (sync vs async scan)

2) Storage/KV options (EloqStore settings)
- Flags mapped from `include/kv_options.h`:
  - `--db_path`, `--cloud_store_path`, `--num_threads`
  - `--data_append_mode`, `--pages_per_file_shift`, `--data_page_size`
  - `--kv_separation`, `--value_pages_per_file_shift`,
    `--max_compact_concurrency` (see "Separated layout" below)
  - `--buffer_pool_size`, `--io_queue_size`, `--fd_limit`
  - `--manifest_limit`, `--init_page_count`
  - `--max_inflight_write` (`--max_write_batch_pages` is deprecated and
    ignored)
  - `--file_amplify_factor`, `--local_space_limit`, `--reserve_space_ratio`
  - `--overflow_pointers`, `--data_page_restart_interval`,
    `--index_page_restart_interval`

## Separated layout (key-value separation)

`--kv_separation=true` runs the test on partitions in the separated layout
(`docs/architecture/11-kv-separation.md`). It needs `--data_append_mode=true`.
The layout is fixed when a partition is created, so use an empty `--db_path`
when switching it on or off.

```bash
./build/db_stress/db_stress \
  --data_append_mode=true \
  --kv_separation=true \
  --value_pages_per_file_shift=8 \
  --db_path=./data/stress_test \
  --n_tables=4 \
  --n_partitions=4 \
  --max_key=20000 \
  --active_width=20000 \
  --keys_per_batch=2000 \
  --shortest_value=100 \
  --longest_value=40960 \
  --ops_per_partition=300
```

- `--value_pages_per_file_shift` is the size of a value file (8 is 1 MiB with
  4 KiB pages, the default 11 is 8 MiB). Small files make data-page GC and
  file GC run often. It is a permanent option: keep it the same for every
  run over the same data, as the crash tests do.
- `--shortest_value` and `--longest_value` decide which paths run: a value
  that fits in a page is an entry of a data page, a larger one is an
  overflow value with continuation pages, which can span value files.
- `--max_compact_concurrency` is the number of compaction rounds a shard
  runs at a time (0 means no limit).
- `--key_log=true` logs the changes to key pages instead of writing the pages
  at every commit (`docs/design/key_log.md`), and `--key_log_limit` is the size
  in bytes above which a partition's pages are written. Both may differ
  between two runs over the same data.
- The counters of the layout (`EloqStore::GetKvSeparationStats`) are logged
  as one `kv_separation stats:` line when the test ends, and every
  `--kv_separation_stats_interval_secs` seconds when that is not 0. They
  show what a run exercised: GC rounds and what they reclaimed, overflow
  values, merged key pages, deleted value files.

The crash tests pass the flags through:

```bash
python3 crash_test.py whitebox --data_append_mode=true --kv_separation=true \
  --value_pages_per_file_shift=8 --kv_separation_stats_interval_secs=30
```

## Crash tests in a short time

`crash_test.py` runs `db_stress` again and again over the same data; each
run starts by checking the database against the state the previous run
recorded.

- `whitebox`: a run dies at a kill point (debug builds only). Each run draws
  its odds between `--kill_odds_lower` (default 400000) and `--kill_odds`
  (default 800000): a kill point crashes the process once in
  `odds * weight` passes. The defaults suit runs of hours. For a loop that
  kills every few seconds use something like
  `--kill_odds_lower=2000 --kill_odds=8000`.
- `blackbox`: a run is killed with SIGKILL after a random time between
  `--interval_lower` (default 1000) and `--interval` seconds. For a short
  loop: `--interval_lower=5 --interval=25`.

In append mode every page is written from a write buffer, where the
`WriteBuffer` kill point is; data-page GC of the separated layout has the
kill points `ValueGc:Relocated` and `ValueGc:KeyPages`
(`docs/architecture/11-kv-separation.md`, "Stress and crash tests").
