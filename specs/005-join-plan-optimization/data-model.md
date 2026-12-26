# Data Model: Mixed Join Plan Optimization

## JoinCostFact

- `relation_id`, `snapshot_id`, `row_count`, `ndv`, `row_width`, `scan_bytes`, `source_latency`, `freshness`, `confidence`.

## JoinKeySet

- `source_relation`, `key_type`, `values`, `distinct_count`, `bytes`, `null_count`, `snapshot_context`, `budget`, `state`.
- Constraints: `values` contains deduplicated non-NULL keys; `distinct_count` MUST be ≤ 50,000; serialized `bytes` MUST be ≤ 4 MiB; any breach sets `state=fallback` for the whole request.

## JoinDecision

- `method` (`hash`, `index`, `lookup`), `build_side`, `probe_side`, `estimated_cost`, `memory_budget`, `reason`, `fallback_reason`, `rejected_alternatives`, `stale_statistics`.

## JoinPushdownDiagnostic

- requested/accepted capability, key count/bytes, pruned files/row groups, residual predicate, snapshot/schema identity, rejected alternatives, stale-statistics marker, and redacted fallback reason.
