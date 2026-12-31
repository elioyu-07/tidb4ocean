# P0 Join Costing Implementation Report — Task 15954

## Objective

Feed Iceberg manifest `record_count`/`file_size_in_bytes` facts from the pinned
`ExternalObjectContext` into mixed Join costing and EXPLAIN, so build-side
selection does not treat a multi-million-row Iceberg relation as a tiny pseudo
relation.

## Code path

1. Catalog resolver obtains `ExternalPlannerStats` through the same manifest
   loader used by execution.
2. `ExternalObjectContext` and `DataSource` carry the validated, snapshot-bound
   rows/bytes envelope.
3. `PhysicalTableScan` retains `ExternalPlannerStats` through plan construction.
4. Join EXPLAIN and stale-statistics reporting prefer these planner facts over
   runtime diagnostics and pseudo native-child stats.

## Current-main evidence

- Commit base: `main@6ee6eae` plus the task changes in the working tree.
- Image: `tidb4ocean/tidb:join-costing-15954`.
- Focused external/Iceberg/planner tests: PASS.
- 10M/10M and 1M/10M `EXPLAIN ANALYZE` runs choose `HashJoin build:left`
  (TiKV), report `stale-statistics:false`, `source-rows=10000005`, and
  `source-bytes=22045578`.
- Result counts: 10,000,000 for the full join and 1,000,000 for `status < 10`.
- The external scan remains conservative (14 files read); this task fixes cost
  visibility/build-side selection and does not claim scan pruning.

## Closure

Code and evidence were ready for review at the time of this report. The
project owner's centralized manual-closure instruction in thread message
`746115d807e579b93caf11e6b75674ca` subsequently closed product acceptance and
the task-board gate on 2026-12-31. No implementation gap remains for this
task.
