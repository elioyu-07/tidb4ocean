# Data Model: Adaptive Iceberg Runtime Filtering

## PinnedSnapshotIdentity

Immutable identity used by every filter request and scan operation.

| Field | Meaning | Validation |
|---|---|---|
| `catalog` | Catalog identity | non-empty and authorized |
| `namespace/table` | Logical table identity | canonical and immutable for statement |
| `snapshot_id` | Iceberg snapshot | positive and matches manifest list |
| `schema_id/fingerprint` | Read schema identity | matches pinned metadata |
| `partition_spec_id` | Spec used for file partition values | task-local spec is validated |

A filter with a different identity is rejected; it is never silently refreshed or
rebound to a newer snapshot.

## DynamicFilterBudget

Configured per collection mode and carried with the statement-local decision.

| Field | Meaning |
|---|---|
| `mode` | pre-partitioned/broadcast or post-partitioned collection |
| `max_distinct_values` | upper bound for exact domain cardinality |
| `max_serialized_bytes` | upper bound for exact domain payload |
| `max_range_rows` | upper bound for min/max collection work |
| `wait_timeout` | maximum wait for filter completion before conservative scan |
| `max_ranges` | upper bound after domain compaction |
| `max_summary_bytes` | reserved bound for future Bloom/bitmap summary |

All limits are finite, validated, and visible in diagnostics by name/value class,
not by raw key contents.

## DynamicFilterDomain

A source-neutral candidate domain for one Join key.

- **Exact**: sorted, deduplicated values with null count tracked separately.
- **Range**: bounded inclusive min/max ranges; adjacent/overlapping ranges may be
  merged only when the merged range is a superset of the originals.
- **Summary (future)**: bounded Bloom/bitmap-like candidate summary. It may only
  answer “definitely absent”; it cannot be the residual Join predicate.
- **Empty**: build side proved no non-NULL keys; scan can return no candidates.
- **Unknown**: unsupported type, invalid metadata, timeout, or unavailable stats;
  retain the complete candidate set.

The domain includes key column binding, type identity, null count, budget mode,
and PinnedSnapshotIdentity.

## DynamicFilterDecision

State machine for one query/table pair:

```text
CollectExact
  ├─ within distinct + byte limits -> ExactReady
  └─ either limit crossed -> CollectRange
CollectRange
  ├─ supported/orderable and within range limits -> RangeReady
  ├─ too broad/ineffective -> FallbackFullScan
  └─ unsupported/invalid/timeout -> FallbackFullScan
ExactReady/RangeReady
  ├─ split pruning supported -> SplitApplied
  ├─ row-group pruning supported -> RowGroupApplied
  └─ neither supported -> FallbackFullScan (with reason)
```

The exact residual Join condition remains active in every state other than an
empty build domain. A late decision may only affect splits not yet started.

## DynamicFilterDiagnostics

Redacted facts exposed through EXPLAIN/runtime metrics:

- representation (`exact`, `range`, `summary`, `empty`, `unknown`);
- collection mode and transition/fallback reason;
- collection duration and completion/timeout state;
- distinct count, encoded size, range count (not raw keys);
- candidate/processed/skipped split counts;
- candidate/processed/skipped row-group counts;
- rows/bytes read and pinned snapshot identifier;
- whether split enumeration and row-group pruning each accepted the domain.

Credentials, signed URLs, object paths, SQL text and raw key values are excluded.
