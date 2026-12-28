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

P0 makes plan selection stable; it is not itself a scan-speed optimization.
The post-P0 profiles show the larger reusable opportunities are reducing
Iceberg bytes and removing TiKV/HashJoin wait:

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
3. **TiKV range execution and covering indexes.** In the filtered profile the
   TiKV IndexRangeScan is 5.79 s of a 7.94 s query. Keep `(status,id)` (or an
   equivalent covering index), verify there is no avoidable table lookup, and
   tune Distsql/range concurrency only within CPU/IO limits. This is a general
   TiKV optimization independent of Iceberg.
4. **HashJoin pipeline and memory behavior.** Full Join spends 8.15 s fetching
   the build side; the filtered Join spends 5.8 s. P0 now reliably chooses the
   smaller build side. Parallel hash build, larger batches, overlapped
   fetch/probe, and controlled spill can reduce this dominant segment, but must
   be validated against memory peaks and skew.
5. **External reader concurrency and metadata caching.** The external task is
   currently at reader concurrency 2 and manifest planning takes about 50–66
   ms. Testing 4–8 readers, async prefetch, and manifest/footer/object caches
   should help repeated or concurrent workloads; the standalone gain is capped
   by the roughly 2 s Iceberg share of these 8–12 s joins.
6. **Aggregation and large-result materialization.** The 10M-row Group By still
   takes about 11 s, so partial aggregation and early column reduction are
   candidates. The 1M-row ordered result reads about 1.5 GiB; late payload
   materialization, narrow projection, and parallel TopN help this shape, but
   cannot remove unavoidable result transfer.

The recommended implementation order is adaptive filtering/layout first,
then TiKV/HashJoin pipeline work, and finally reader concurrency/caching. Only
the 4.4x/6.3x selective-key measurements above are observed gains; all other
items require a paired benchmark before assigning a percentage.

## Evidence and limitations

The detailed raw EXPLAIN ANALYZE transcript is `/tmp/explain-stress.log` from
this run; stable measurements and workload definitions are in
`spark-large-workloads.md/json`. The 37.2s wrong-build-side run is documented
as a diagnostic experiment, not included in the headline benchmark table.
All measurements are single-node and include local scheduling/result transfer.
