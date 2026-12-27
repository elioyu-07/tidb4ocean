# Join Plan Evidence

## Baseline mixed query (2026-12-26)

Snapshot: `2937385032606762685`; Iceberg fact table: 10,000,005 rows;
TiKV dimension: 10,000 rows, 100 groups, integer key `id=i*1000+1`. Protocol:
one warm-up plus three timed runs, persistent client, result rows compared exactly.

```sql
SELECT d.grp, COUNT(*) AS cnt,
       SUM(e.id * d.weight) AS weighted_id,
       SUM(LENGTH(e.payload)) AS payload_bytes
FROM hybrid_perf.dim_lookup d
JOIN lake.analytics.cancel_orders e ON e.id = d.id
WHERE e.id >= 1 AND e.id < 10000000
GROUP BY d.grp
ORDER BY cnt DESC, weighted_id DESC
LIMIT 10;
```

| Plan | P50/P95 ms | Result | Source work |
|---|---:|---|---|
| TiDB default IndexJoin | 4,504 / 9,945 | 10 rows, exact match | 9,999,999 rows, ~1.51 GB |
| TiDB `NO_INDEX_JOIN + HASH_JOIN` | 2,920 / 3,023 | 10 rows, exact match | 9,999,999 rows, ~1.51 GB |
| Spark 3.5.3 BroadcastHashJoin | 1,128 / 1,298 | 10 rows, exact match | vectorized BatchScan |

The hint isolates plan selection: HashJoin improves TiDB P50 by ~1.54x and P95
by ~3.29x. The next measurements will evaluate default cost-based selection,
join-key semi-join pushdown, and columnar join/aggregation without a hint.

## Phase 1 observation contract

For mixed plans, EXPLAIN now records the selected `join-method`, `build` and
`probe` sides, whether source metrics come from the external scan recorder,
`rejected-alternatives`, and the `stale-statistics` marker. Runtime source
rows/bytes remain connector-neutral scan diagnostics rather than guessed plan
values. The deterministic dimension fixture covers base, NULL, duplicate,
empty, skewed, and 50,001-key oversized variants for the follow-up matrix.

## Real environment rerun: planner guard and bounded key collection (2026-12-27)

This rerun used the running real stack, not a mock or synthetic connector:

- TiDB for Lake image rebuilt from the current checkout, Lake endpoint
  `127.0.0.1:24000` with `TIDB_LAKE_CAPABILITY=true`;
- Iceberg REST Catalog `127.0.0.1:28181`, MinIO S3 `127.0.0.1:19010`, bucket
  `warehouse`;
- Iceberg table `analytics.cancel_orders`, pinned snapshot
  `2937385032606762685`, 10,000,005 rows and 14 Parquet data files;
- real TiKV-backed `hybrid_perf.dim_lookup_selective` with 10,000 rows and
  contiguous keys `1..10000` (created in TiKV and analyzed before the run);
- Spark was not used for this focused rerun; the purpose was to validate the
  TiDB planner/executor path against the real Catalog/S3/TiKV services.

The mixed query was the same join/filter/group/order shape as the baseline,
with `dim_lookup_selective` as the dimension side. One warm-up plus three timed
runs per mode produced byte-for-byte identical result output (same SHA-256
digest `6ef2deb06f1ebf02b2f795326ff27174509bc02d7937339f5d5caf9c95b2cc7c`).

| Mode | P50/P95 wall ms | External rows | External bytes | Selected/pruned row groups | Plan fact |
|---|---:|---:|---:|---:|---|
| HashJoin, key collection disabled (`tidb_hash_join_version=legacy`) | 2,470 / 2,650 | 9,999,999 | 1.51 GB | 0 / 0 | HashJoin, build:right (TiKV), probe:left (Iceberg) |
| HashJoin, bounded key collection enabled (`optimized`) | 390 / 420 | 65,535 | 10.1 MB | 1 / 14 | HashJoin, build:right (TiKV), probe:left (Iceberg) |

The optimized run reduced source rows by **99.34%** and source bytes by
**99.35%**, with approximately **6.3x lower P50 wall time**. `EXPLAIN
ANALYZE` recorded `selected_files:14`, `read_files:1`,
`selected_row_groups:1`, `pruned_row_groups:14`, and the same pinned snapshot.
The runtime metrics row reports `PUSHED_DOWN: join_key_collection` and no
fallback reason.
The spread-key `dim_lookup` fixture intentionally remains a no-benefit case:
its keys overlap every row group, so negotiation correctly fails closed rather
than claiming a reduction that the source cannot prove.

The default (no hint) mixed plan now chooses HashJoin and reports
`rejected-alternatives:index_join(unknown_external_cost:rows)` instead of
silently selecting the unsafe IndexJoin. Explicit INL-family hints remain an
override. This confirms the real-environment gap was in plan selection and
source key-set selectivity, not the availability of the Catalog/S3/TiKV stack.

## Real spot matrix: LIMIT and non-selective key distribution (2026-12-27)

To extend the real-stack check beyond the grouped baseline, the same pinned
snapshot and TiKV service were used for two additional shapes. These are
single post-warm-up wall samples (not a replacement for the three-run P50/P95
acceptance protocol); result hashes are recorded to prevent comparing different
outputs.

### Mixed join with `ORDER BY ... LIMIT 100`

```sql
SELECT d.id, d.grp, e.payload
FROM hybrid_perf.dim_lookup_selective d
JOIN lake.analytics.cancel_orders e ON e.id = d.id
WHERE e.id >= 1 AND e.id < 10000000
ORDER BY e.id
LIMIT 100;
```

| Mode | Wall ms | Result SHA-256 | External rows/bytes |
|---|---:|---|---|
| HashJoin, key collection disabled (`legacy`) | 2,840 | `f7919600404e817834996e412c6d4d9b38fd76395a00cd04fc8e67f33c18a0b4` | 9,999,999 / 1.51 GB |
| HashJoin, bounded key collection (`optimized`) | 480 | same | 65,535 / 10.1 MB |

The optimized `EXPLAIN ANALYZE` reports `read_files:1`,
`selected_row_groups:1`, and `pruned_row_groups:14`; the result is byte-for-byte
identical to the legacy path.

### Spread keys (correct no-benefit/fail-closed case)

Using `hybrid_perf.dim_lookup` (keys spread across the fact files) with the
grouped baseline query produced a single optimized-path wall sample of 3,890ms
and result SHA-256
`8c918b96ad87b404a4f5c9506cff2ed11b469eb4b025d00ef422bbad68094794`.
`EXPLAIN ANALYZE` recorded 9,999,994 external rows and ~1.51GB, with
`read_files:9`, `selected_row_groups:10`, `pruned_row_groups:5`; no
`join_key_collection` acceptance was claimed. This is the expected fail-closed
behavior when the key distribution cannot provide a selective source filter.

### Duplicate and NULL build keys

As a real TiKV semantics check, `hybrid_perf.dim_lookup_dup` was populated with
5,000 rows (five duplicates for each key `1..1000`) plus 100 rows whose join
key is `NULL`. The same grouped query returned the same SHA-256 in both modes:
`1bf69baadba17c605ca7717b30e62bcfdad14554c5a393c5259d79499aa4228e`.

| Mode | Wall ms | External rows/bytes |
|---|---:|---|
| HashJoin, key collection disabled (`legacy`) | 3,030 | 9,999,999 / 1.51 GB |
| HashJoin, bounded key collection (`optimized`) | 540 | 65,535 / 10.1 MB |

The optimized `EXPLAIN ANALYZE` shows one file and one row group read (14 row
groups pruned). NULL keys were excluded by normal inner-join semantics and
duplicates were deduplicated for the source collection without changing the
result multiplicity.

## P2 columnar bridge real-stack smoke check (2026-12-27)

The Lake TiDB container was rebuilt from the P2 checkout (`f61c514`) and the
same pinned Catalog/S3/TiKV environment was restarted. The mixed grouped query
still returned the baseline digest
`6ef2deb06f1ebf02b2f795326ff27174509bc02d7937339f5d5caf9c95b2cc7c`; one
optimized wall sample was 550ms with the existing 65,535-row/10.1MB external
pruning facts. This confirms the new columnar HashJoin bridge preserves the
real key-collection path.

The bounded columnar TopN bridge was also exercised on the real Iceberg table:

```sql
SELECT e.id, e.payload
FROM lake.analytics.cancel_orders e
WHERE e.id >= 1 AND e.id < 10000000
ORDER BY e.id DESC
LIMIT 100;
```

It returned 100 rows with digest
`5cf098800c358010d43913bd64a5ef8079951825fc1d8466b1a670f3713e7a68`.
`EXPLAIN ANALYZE` showed the bounded `TopN` (offset 0/count 100) over the
columnar external scan; because no selective join-key predicate exists here,
the source correctly read 9,999,999 rows/1.51GB. The bridge bounds retained
rows to `offset+count` rather than materializing the complete sorted result.

## Spark comparison on the same real snapshot (2026-12-27)

For a direct comparison, Spark 3.5.3 (`local[4]`) used the same Iceberg REST
Catalog (`28181`), MinIO S3 (`19010`), and pinned `cancel_orders` snapshot. The
10K TiKV dimension was read through JDBC once and cached in Spark before the
timed runs (equivalent to a broadcast-side small relation). TiDB used the
rebuilt Lake container and a persistent MySQL client. Each engine had one
warm-up followed by three timed runs. The result digest was identical across
all runs: `6ef2deb06f1ebf02b2f795326ff27174509bc02d7937339f5d5caf9c95b2cc7c`.

| Engine/mode | P50 ms | P95 proxy ms* | Result SHA-256 |
|---|---:|---:|---|
| TiDB legacy HashJoin, no key collection | 2,594 | 2,703 | same |
| TiDB optimized HashJoin + bounded key collection | 411 | 536 | same |
| Spark 3.5.3 BroadcastHashJoin | 905 | 1,312 | same |

The optimized TiDB path is **6.3x faster than its own legacy baseline at P50**
(~5.0x at the P95 proxy) and measured **~2.2x faster than Spark at P50**
(~2.45x at the P95 proxy) for this selective mixed case. Spark's dimension
cache and the three-run sample are explicitly part of the setup; `P95 proxy`
is the maximum of three timed runs, not a production percentile claim.
