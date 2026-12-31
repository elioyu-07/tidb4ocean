# TiDB EXPLAIN ANALYZE analysis for large hybrid workloads (2026-12-28)

## Queries analyzed

All queries use `tidb_hash_join_version='optimized'`, an 8 GiB query quota,
and the 10M-row TiKV table plus the 10M-row Iceberg table:

1. Full join + `COUNT(*)` (10M intermediate rows).
2. `status<10` join + `COUNT(*)` (1M intermediate rows).
3. Full join + `GROUP BY join_group` (10M intermediate rows, 1K groups).
4. `status<10` join + ordered 1M-row result.

## Operator timing breakdown

### 1. Full join + COUNT

```text
HashAgg: 11.6s
HashJoin: 11.6s
  TiKV IndexFullScan: 7.69s (314 cop tasks, 15 max concurrency)
  build_hash_table: 9.28s (8.50s fetch + 674ms build)
  probe: 11.6s (4.64s probe + 6.92s fetch/wait)
  Iceberg FullScan: 1.70s, 14 files, 10,000,005 rows, 686.6 MiB
```

The dominant cost is TiKV fetch plus building/probing a 10M-entry hash table;
Iceberg object reads are not the bottleneck in this count query.

### 2. `status<10` join + COUNT

```text
HashAgg: 7.36s
HashJoin: 7.35s
  TiKV IndexRangeScan: 5.42s (36 cop tasks, 2 max concurrency)
  build_hash_table: 5.49s (5.43s fetch + 26ms build)
  probe: 9.31s (1.38s probe + 7.93s fetch/wait)
  Iceberg FullScan: 1.75s, 14 files, 10,000,005 rows, 686.6 MiB
```

The filter reduces the TiKV input to 1M rows, but it does not reduce the
Iceberg side because the join-key collection bound is exceeded. HashJoin fetch
and wait remains the largest component.

### 3. Full join + GROUP BY

```text
Sort: 10.6s (final output is only 1,000 groups)
HashAgg: 10.6s
Iceberg FullScan: 1.43s, 14 files, 686.6 MiB
```

The 10M-row join and aggregation dominate; the final sort is not the source of
large object-store cost. This is a good candidate for parallel hash aggregation
and partial aggregation before the join output is materialized.

### 4. `status<10` + ordered 1M-row result

```text
TopN: 9.68s, 1,000,000 rows
HashJoin: 8.99s
  TiKV IndexRangeScan: 5.52s (36 cop tasks)
  build_hash_table: 5.58s
  probe: 17.1s total / 15.3s fetch-wait
  Iceberg FullScan: 3.35s, 14 files, 1.51 GiB
```

This case is different: after the join, TopN/materialization and the larger
projected payload dominate. The connector correctly reads all files because
there is no safe bounded key collection, but it also has to decode the payload
for the 1M-row result.

## Critical plan issue found before P0: external stats were unknown

`EXPLAIN` repeatedly reports:

```text
stats:pseudo
stale-statistics:true
external-cost:unknown:rows
source-rows:0
```

The Iceberg table has exact manifest record counts and file sizes, but the
planner does not use them for join build-side costing in this Catalog alias
path. After `ANALYZE TABLE stress_perf.tikv_10m_orders`, TiKV estimates become
10,000,000, but the external side remains estimated at 10,000 rows. The default
plan then chooses `build:right` (Iceberg) even though it is also a 10M-row
side; one EXPLAIN ANALYZE run took **37.2s** and showed a 3-minute aggregate
cop-task wait. `STRAIGHT_JOIN` forces the TiKV build side and the filtered case
returns to **6.99s**.

This was the highest-priority correctness/performance issue: the already
available Iceberg manifest `record_count`/`file_size` facts had to reach the
planner's `source-rows`/`source-bytes` cost inputs for Catalog-native tables,
including aliases. Otherwise the optimizer could pick the wrong build side by
three orders of magnitude.

## P0 implementation and verification

P0 now loads manifest metrics at statement start and carries them through the
source-neutral `ExternalObjectContext` into `DataSource`, physical scans, and
join costing. The Catalog resolver uses the same Avro manifest loader as the
execution provider; missing metrics remain fail-closed and are not converted
to zero. The shared statistics cache is cloned before the pinned row count is
overlaid, so one Iceberg snapshot cannot mutate another table's stats.

With the rebuilt Lake image (`tidb4ocean/tidb:p0-stats-v4`), the same two
queries produce:

```text
full 10M x 10M:
HashJoin ... join-method:hash, build:left, probe:right,
  join-est-rows:7.992003996e+06
IcebergTableFullScan ...
  external-stats:rows=10000005,bytes=22045578,files-selected=14,files-pruned=0,unknown=

status<10 (1M TiKV rows):
HashJoin ... join-method:hash, build:left, probe:right,
  join-est-rows:1.268878686e+06
IcebergTableFullScan ...
  external-stats:rows=10000005,bytes=22045578,files-selected=14,files-pruned=0,unknown=
```

`external-cost:unknown:rows` and `external-cost:unknown:bytes` are gone, and
the optimizer consistently builds on the smaller TiKV side. `EXPLAIN ANALYZE`
also reports the pinned runtime facts (`rows=10000005`, `bytes=686.6 MB`,
14/14 files read). Two post-P0 timed runs were 12.19s/11.26s for the full
join and 9.81s/7.65s for the filtered join; the improvement is plan stability
and removal of the 37.2s wrong-build outlier rather than an Iceberg scan
shortcut (the 10M-key case still safely reads all 14 files).

## Optimization opportunities (ordered)

### P0 — wire manifest stats into join costing (implemented)

- `ExternalPlannerStats` is attached to the resolved Catalog-native `DataSource`
  and survives physical-plan construction for aliases.
- Pinned manifest rows/bytes replace the unknown join-cost inputs; explicit
  unknown reasons remain only when the provider cannot prove a metric.
- Unit coverage verifies known planner bytes are accepted and mixed-join
  EXPLAIN omits unknown-cost diagnostics when rows/bytes are pinned.
- Short-term operational workaround: use `STRAIGHT_JOIN`/a join hint when the
  Iceberg side is known large; this is not a substitute for planner stats.

### P1 — improve bounded join-key pushdown

- Current `join_key_collection` is bounded at 50,000 distinct keys / 4 MiB;
  1M and 10M key sets conservatively fall back to full Iceberg scans.
- Add a connector-neutral compressed range/min-max or Bloom-filter request for
  high-cardinality keys, with exact residual evaluation and pinned snapshot
  identity. Do not send a raw million-element `IN` list.
- Preserve fail-safe fallback when the filter cannot prove inclusion.

### P1 — pipeline and parallelism

- External diagnostics show only 2 reader workers on this stack; benchmark
  `external_scan_max_readers`/remote-request permits at 4–8 while respecting
  object-store and memory budgets.
- HashJoin build/probe has long fetch-and-wait periods. Tune batch size,
  concurrency, and pipelining; consider parallel hash build or spill for 10M
  keys.
- For GROUP BY, push partial aggregation before materializing the full join
  result where semantics allow.

### P2 — reduce result materialization cost

- The 1M-row ordered output spends ~9.7s in TopN and reads 1.51 GiB because
  payload is required. Keep projection narrow for count/group queries and avoid
  decoding payload columns until they are needed.
- Explore order-aware plans only when the TiKV index/order and join semantics
  prove they are safe; otherwise use parallel TopN/merge rather than a single
  large root TopN.

## General optimizations after P0

P0 makes the external row/byte facts available to planning; it is not itself
an Iceberg scan-speed optimization. Ignoring TiKV/TiDB optimizer and executor
internals, the reusable opportunities are reducing Iceberg files/bytes,
metadata work, and object-store round trips:

1. **Adaptive external runtime filtering (highest expected gain).** The current
   `join_key_collection` contract is bounded at 50,000 keys/4 MiB. A 10K-key
   selective join reduced Iceberg work from 14 files to 1 and measured about
   4.4x versus the legacy path (417 ms versus 1.85 s); the independent matrix
   measured roughly 6.3x (390 ms versus 2.47 s). The 100K/1M-key workloads
   intentionally fell back to all 14 files. A connector-neutral next step is
   an adaptive min/max range, Bloom/bitmap, or per-file key-summary request,
   followed by the existing exact residual check. Broad predicates (for
   example 90% of keys) should continue to reject the filter because there is
   little pruning value.
2. **Iceberg partitioning and sort/cluster layout.** The stress table is
   effectively unpartitioned, so every 10M-key query reads 14/14 files. Layout
   by common filter/join keys lets partition, file-bound, and row-group
   statistics prune before Parquet decode. The potential saving is proportional
   to files/bytes removed, but requires a rewrite and a paired same-snapshot
   benchmark; it is not claimed as a fixed percentage here.
3. **Manifest and metadata maintenance.** Compact long manifest chains and
   keep manifest lists partition-aware so planning does not inspect hundreds
   of stale/small manifests. Cache the pinned metadata, manifest list, and
   footer by `(table, snapshot, schema/spec)` with bounded TTL/size; never
   reuse facts across a snapshot change. This primarily removes catalog and
   object-store request overhead on repeated queries.
4. **Parquet file/row-group statistics.** Choose row-group sizes and target file
   sizes that match the workload, retain min/max/null/value counts for the
   join/filter columns, and enable Parquet Bloom filters where equality probes
   are common. Keep projection and predicate pushdown enabled; unknown or
   malformed statistics must retain the row group rather than risk false
   negatives. This is the main path to pruning bytes after a filter reaches
   the Iceberg connector.
5. **Object-storage read path.** Reuse HTTP connections, issue bounded
   concurrent range reads, prefetch adjacent row groups, and keep the S3
   endpoint physically close to the compute workers. A two-level cache (small
   manifest/footer cache plus bounded data-block cache) can help repeated
   scans; cache keys must include snapshot/file version and credentials must
   never be stored in diagnostics.
6. **Snapshot/file lifecycle.** Compact small files, rewrite data into the
   chosen partition/sort layout, expire unreachable snapshots, and remove
   orphan files according to the retention policy. Small-file amplification
   increases manifest parsing, open/HEAD requests, scheduling, and footer
   reads even when total data bytes are unchanged.

The recommended Iceberg-only order is adaptive filtering and table layout,
then file/row-group statistics plus manifest maintenance, followed by
object-store caching/prefetch and lifecycle compaction. Only the 4.4x/6.3x
selective-key measurements above are observed gains; all other items require a
paired benchmark before assigning a percentage.

### Mature engine references for adaptive filtering

Trino's [Dynamic filtering documentation](https://trino.io/docs/current/admin/dynamic-filtering.html)
describes the exact state machine we should borrow: collect distinct values up
to `max-distinct-values`/`max-size`; when those limits are exceeded, switch to
min/max range collection bounded by `range-row-limit`; push the resulting
predicate into the connector and use it for split/partition pruning. Trino
also documents that correlated, monotonic dimension keys make the coarser
min/max representation useful even when the distinct set is large.

The [Trino Iceberg connector reference](https://trino.io/docs/current/connector/iceberg.html)
adds `iceberg.domain-compaction-threshold` for compacting oversized OR/IN
domains and Parquet Bloom-filter column settings. Spark provides a related
reference in its [runtime Bloom-filter configuration](https://spark.apache.org/docs/latest/configuration.html)
(`spark.sql.optimizer.runtime.bloomFilter.*`) and adaptive/dynamic partition
pruning. These are reference designs, not claims that the current TiDB
connector already implements those exact knobs.

## Evidence and limitations

The detailed raw EXPLAIN ANALYZE transcript is `/tmp/explain-stress.log` from
this run; stable measurements and workload definitions are in
`spark-large-workloads.md/json`. The 37.2s wrong-build-side run is documented
as a diagnostic experiment, not included in the headline benchmark table.
All measurements are single-node and include local scheduling/result transfer.

## Current-main P0 rerun: task 15954 (2026-12-31)

The initial implementation already carried `ExternalPlannerStats` through the
Catalog resolver and physical scan, but EXPLAIN still preferred a stale
runtime diagnostic and labeled the mixed plan `stale-statistics:true`. The
current-main fix makes statement-pinned manifest rows/bytes authoritative for
join diagnostics and ignores pseudo statistics on native children when the
external side has pinned planner facts.

### Verification

- Focused external/Iceberg planner-stat tests: PASS.
- Focused planner EXPLAIN/join safety/memory-side tests: PASS.
- Lake image rebuilt as `tidb4ocean/tidb:join-costing-15954`
  (`sha256:4d10be8e432595f46e4717b4e66be17aebc1f35bcb79f0ee00746bcdd9537f60`).
- Pinned environment: Lake `:24000`, Catalog REST `:28181`, MinIO `:19010`,
  snapshot `2937385032606762685`, Iceberg `analytics.cancel_orders` with
  10,000,005 rows and 14 files.

### EXPLAIN plan facts

For the 10M TiKV + 10M Iceberg join:

```text
HashJoin ... join-method:hash, build:left, probe:right,
  stale-statistics:false, join-est-rows:7.992003996e+06,
  source-rows:10000005, source-bytes:22045578
```

For the filtered 1M TiKV + 10M Iceberg join (`status < 10`):

```text
HashJoin ... join-method:hash, build:left, probe:right,
  stale-statistics:false, join-est-rows:1.271660966e+06,
  source-rows:10000005, source-bytes:22045578
```

`EXPLAIN ANALYZE` confirmed the same build/probe choice and pinned source
facts at runtime. The full join returned 10,000,000 rows; the filtered join
returned 1,000,000 rows. Both Iceberg scans reported the pinned snapshot and
14/14 files, with no fabricated pruning claim.

### Implementation detail

`mixedJoinExplainInfo` now prefers `PhysicalTableScan.ExternalPlannerStats`
over `LastScanDiagnostic`, preventing an early-cancelled or previous query's
zero/partial diagnostic from overwriting statement-start manifest facts.
`physicalPlanHasStaleStats` only treats an external scan as stale when pinned
planner rows are absent; pseudo stats on native children no longer obscure the
external cost decision. Regression coverage was added for planner-stat
precedence, stale-stat suppression, and the Lake-enabled logical safety gate.
