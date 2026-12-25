# Data Model: External Scan Filter/Scan Optimization

## PushdownRequest

Statement-scoped request derived from SQL and the pinned External Table context.

| Field | Type | Rule |
|---|---|---|
| `projection` | ordered column IDs | Contains only columns required by upper operators; unknown columns fail planning. |
| `filter` | connector-neutral predicate tree | Carries SQL semantics; source conversion may accept a safe subset only. |
| `limit` | optional non-negative integer | A hint for source work reduction; upper SQL LIMIT remains authoritative. |
| `snapshot_context` | `PinnedSnapshotContext` reference | Must be the same context used for Catalog/schema resolution and scan splits. |

## CapabilitySet

Connector-declared operations that are safe for the current schema, provider, and
Snapshot. Capability negotiation is statement-scoped and must not be inferred from
an earlier table or query.

| Field | Type | Rule |
|---|---|---|
| `projection` | boolean | Accepted only when projected columns can be decoded with identical SQL types. |
| `filter` | boolean/operation set | Identifies the predicate forms the connector can evaluate without semantic drift. |
| `limit` | boolean | Accepted only when early source termination preserves result ownership and cleanup. |
| `metadata_pruning` | operation set | Partition, min/max, row-group, dictionary, Bloom, or page-index operations; each must be independently declared. |

## NegotiatedPushdown

The resolved contract between planner, connector, and residual SQL executor.

| Field | Type | Rule |
|---|---|---|
| `accepted_projection` | column IDs | Subset of `PushdownRequest.projection`; never includes unrequested columns. |
| `accepted_filter` | predicate tree/summary | Must be semantically implied by the requested filter; unsafe conversion is rejected. |
| `accepted_limit` | optional integer | Cannot weaken the upper SQL LIMIT or cause rows to be lost. |
| `residual_filter` | predicate tree | Complete predicate portion not proven safe at the source; empty only when fully accepted. |
| `fallback_reason` | classified code | Required when a requested operation is rejected or metadata is unavailable. |

## PruningDecision

One decision for each file or row group considered by the scan.

| Field | Type | Rule |
|---|---|---|
| `unit_id` | stable file/row-group ID | Must be tied to the pinned Snapshot and schema fingerprint. |
| `decision` | `selected`/`pruned`/`retained_uncertain` | `pruned` requires a sound metadata proof; uncertainty retains the unit. |
| `metadata_source` | partition/minmax/dictionary/bloom/page-index | Identifies the evidence without exposing credentials. |
| `predicate_fingerprint` | stable redacted digest | Allows diagnostics to correlate decisions without storing SQL secrets. |
| `reason` | classified reason | Explains selected/pruned/retained outcome and fallback. |

## PushdownDiagnostic

Redacted statement-level facts added to existing scan diagnostics.

| Field | Type | Rule |
|---|---|---|
| `requested_operations` | list | Projection/filter/limit requested by the planner. |
| `accepted_operations` | list | Operations actually accepted by the connector. |
| `residual_filter` | redacted summary | Reports residual work without credentials or signed URLs. |
| `selected_units` | integer | Units admitted after pruning. |
| `pruned_units` | integer | Units proven excluded. |
| `retained_uncertain_units` | integer | Units retained because metadata could not prove exclusion. |
| `rows`/`bytes` | counters | Actual rows/bytes delivered/read; must agree with common ScanMetrics. |
| `fallbacks` | classified counters | Rejected pushdown/metadata fallback events. |
| `phase_timings` | named durations | Metadata load, negotiation, pruning, read, residual, and close phases. |

## Lifecycle

1. Resolve one `PinnedSnapshotContext`.
2. Build `PushdownRequest` from the physical scan and upper operators.
3. Negotiate connector capabilities and split accepted/residual work.
4. Evaluate partition/file/row-group metadata into `PruningDecision`s.
5. Open only selected or uncertain units; apply accepted projection/filter/limit.
6. Evaluate complete residual filter before delivering successful rows.
7. Publish redacted `PushdownDiagnostic` and common runtime metrics.
8. On cancellation, early close, metadata failure, or unsafe mismatch, release all
   permits and either fall back safely or fail closed with no silent partial success.
