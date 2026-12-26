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
