# Large TiKV + Iceberg hybrid join: TiDB versus Spark (2026-12-28)

## Workload

Reproducible drivers: `tests/release-gate/benchmark_hybrid_join.py` (TiDB legacy/optimized) and `tests/release-gate/benchmark_spark_hybrid.py` (Spark JDBC + Iceberg).

A new 1,000,000-row TiKV table was created on the Lake TiDB instance:
`hybrid_perf.tikv_large_orders(id BIGINT PRIMARY KEY, region INT, status
TINYINT, payload VARCHAR(32))`, with an index on `(status,id)`. `status=0..99`
was assigned by `id % 100`. The Iceberg side is the existing real
`analytics.cancel_orders` table (10,000,005 rows, 14 Parquet files). Join key is
`id`; the TiKV side has a selective filter and is the build side when the key set
is bounded.

TiDB runs used `SET tidb_runtime_filter_mode='LOCAL'` and compared the legacy
and optimized hash-join paths. Spark runs used Spark 3.5.3 + Iceberg 1.5.2,
local[2], and a JDBC relation reading the same TiKV table from Lake TiDB plus
the same Iceberg REST Catalog/MinIO table. Each case had one warm-up and five
iterations. Timings include JDBC/client overhead; Spark startup is excluded.

## Runtime-filter capability result

There are two distinct mechanisms:

1. **Classic TiDB runtime filter:** not generated for this path. The runtime
   filter generator has a TiFlash hash-join precondition; this is a TiKV/Unistore
   + external Iceberg join. Setting `tidb_runtime_filter_mode=LOCAL` does not
   add a `runtime filter:` line to the plan.
2. **TiDB bounded external join-key collection:** works on the optimized hash
   join. For a bounded integer build-key set, the external connector receives
   `PUSHED_DOWN=join_key_collection`; Iceberg reads only eligible files/row
   groups. The connector contract bounds requests at 50,000 distinct keys or
   4 MiB.

Spark's physical plan for both selective cases shows
`BatchScan ... [filters=, groupedBy=] RuntimeFilters: []`; its Iceberg BatchScan
metrics report all 14 data files and zero skipped files. Thus Spark has no
runtime filter from the JDBC TiKV side into the Iceberg scan in this setup.

## Selectivity comparison

| TiKV filter | Matching keys/rows | TiDB legacy P50/P95 ms | TiDB optimized P50/P95 ms | Spark JDBC+Iceberg P50/P95 ms | Result | TiDB Iceberg scan | Spark Iceberg scan |
|---|---:|---:|---:|---:|---|---|---|
| `status=1` (1%) | 10,000 | 1,849.23 / 1,930.22 | **417.31 / 420.32** | 2,287.93 / 2,309.58 | 10,000 | join-key collection; 1/14 files, 1 row group, 72 MiB | 14/14 result files, 14 splits, 22,045,578B |
| `status<10` (10%) | 100,000 | 1,794.08 / 1,830.88 | 1,919.93 / 1,944.13 | 2,493.62 / 2,511.85 | 100,000 | key set exceeds bounded collection; full-scan fallback | 14/14 result files, no runtime filter |
| `status<90` (90%) | 900,000 | 4,573.14 / 4,810.05 | 6,121.90 / 6,498.93 | 6,229.53 / 6,284.67 | 900,000 | full-scan/fallback; build-side choice changes | 14/14 result files, no runtime filter |
| `status=1` + ORDER BY LIMIT 10 | 10,000 | 2,323.71 / 2,492.98 | **515.35 / 534.99** | 3,060.86 / 3,239.57 | same first 10 rows | join-key collection; 1 file | 14 files; no runtime filter |
| `status=1` + `SUM(id)` | 10,000 | 1,331.23 / 1,331.74 | **340.62 / 348.85** | 2,135.46 / 2,187.84 | 4,999,510,000 | join-key collection; 1 file | 14 files; no runtime filter |

The `status=1` case demonstrates the capability clearly: optimized TiDB is
about 4.4x faster than its legacy path and about 5.5x faster than Spark in this
single-node setup, while reducing the Iceberg side from 14 files to 1. This is
not a universal product-speed claim; it is a paired local measurement.

For `status<10`, the 100,000-key set exceeds the 50,000-key contract bound, so
TiDB conservatively falls back rather than sending an oversized collection.
For `status<90`, almost the whole key space matches; fallback is expected and
there is little pruning value.

## Plan and execution evidence

For `status=1`, TiDB `EXPLAIN ANALYZE` shows:

```text
HashJoin ... join-method:hash, build:left, probe:right,
  equal:[eq(hybrid_perf.tikv_large_orders.id, analytics.cancel_orders.id)]
IndexRangeScan ... idx_status_id ... range:[1,1]
IcebergTableFullScan ... external_task:
  rows:1048576, bytes:72 MB, selected_files:14, read_files:1,
  selected_row_groups:1, pruned_row_groups:14, state:succeeded
```

The information-schema scan metric is:

```text
selected_files=14, pruned_files=0, read_files=1,
rows=1048576, bytes=75497472,
pushed_down=join_key_collection, final_state=succeeded
```

`selected_files=14` means candidate files; `read_files=1` is the actual
object-store work. Spark's BatchScan for the same case reports
`resultDataFiles=14`, `skippedDataFiles=0`, `numSplits=14`,
`totalDataFileSize=22045578`, and `RuntimeFilters: []`.

## Correctness

All three selectivity cases returned the expected join counts (10,000,
100,000, 900,000). The TiDB optimized and legacy results matched each other;
Spark JDBC+Iceberg matched the same counts. This comparison did not change
snapshot semantics or apply unsupported delete/v4 content.

## Limitations

- Spark's TiKV side is accessed through JDBC, which includes JDBC transfer and
  local[2] scheduling overhead; a distributed Spark JDBC deployment may differ.
- This compares TiDB's bounded join-key collection to Spark's default Iceberg
  scan. Spark dynamic filtering/Bloom implementations were not added or tuned.
- Classic TiDB runtime-filter generation is not claimed for TiKV/Unistore; the
  demonstrated feature is the source-neutral external `join_key_collection`
  path.
- The Iceberg table has 14 files and 10M rows, but this remains a single-node
  benchmark, not a cluster throughput test.
