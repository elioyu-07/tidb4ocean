# Data Model: Mixed Join Plan Optimization

## JoinCostFact

- `relation_id`, `snapshot_id`, `row_count`, `ndv`, `row_width`, `scan_bytes`, `source_latency`, `freshness`, `confidence`.

## JoinKeySet

- `source_relation`, `key_type`, `values`, `distinct_count`, `bytes`, `null_count`, `snapshot_context`, `budget`, `state`.

## JoinDecision

- `method` (`hash`, `index`, `lookup`), `build_side`, `probe_side`, `estimated_cost`, `memory_budget`, `reason`, `fallback_reason`.

## JoinPushdownDiagnostic

- requested/accepted capability, key count/bytes, pruned files/row groups, residual predicate, snapshot/schema identity, and redacted fallback reason.
