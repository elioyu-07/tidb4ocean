# Research: Mixed Join Plan Optimization

## Current evidence

- Default mixed plan: Iceberg full scan → TiDB `IndexJoin` → row `HashAgg` → `TopN`; 9,999,999 external rows and ~1.51 GB read.
- `NO_INDEX_JOIN + HASH_JOIN` hint: same results, approximately 1.54x P50 improvement and 3.29x P95 improvement.
- Spark chooses `BroadcastHashJoin` + vectorized `BatchScan` + `HashAggregate` + `TakeOrderedAndProject`.
- Remaining gap after HashJoin is source scan/materialization and lack of join-key semi-join pushdown.

## Decisions

- Begin with inner equi-joins and integer keys.
- Keep all rewrites capability-negotiated and pinned to one snapshot/schema.
- Treat hints as diagnosis and emergency override, not the product solution.
- On unknown or stale statistics, choose a memory-bounded HashJoin with key pushdown disabled; fall back to existing plans only for unsupported semantics, connector limits, or cancellation. Explicit hints may override the stale-statistics choice and must be marked in diagnostics.
