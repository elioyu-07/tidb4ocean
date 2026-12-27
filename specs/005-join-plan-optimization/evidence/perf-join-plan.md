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
