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

## Critical plan issue: external stats are still unknown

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

This is the highest-priority correctness/performance issue: the already
available Iceberg manifest `record_count`/`file_size` facts must reach the
planner's `source-rows`/`source-bytes` cost inputs for Catalog-native tables,
including aliases. Otherwise the optimizer can pick the wrong build side by
three orders of magnitude.

## Optimization opportunities (ordered)

### P0 — wire manifest stats into join costing

- Ensure `ExternalPlannerStats` is attached to the resolved Catalog-native
  `DataSource` and survives physical-plan construction for aliases.
- Replace `stats:pseudo`, `source-rows:0`, and `external-cost:unknown:rows` with
  pinned manifest rows/bytes and explicit unknown reasons only when metrics are
  actually missing.
- Add an EXPLAIN regression test asserting build-side choice for 10M vs 1M
  and 10M vs 10M joins.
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

## Evidence and limitations

The detailed raw EXPLAIN ANALYZE transcript is `/tmp/explain-stress.log` from
this run; stable measurements and workload definitions are in
`spark-large-workloads.md/json`. The 37.2s wrong-build-side run is documented
as a diagnostic experiment, not included in the headline benchmark table.
All measurements are single-node and include local scheduling/result transfer.
