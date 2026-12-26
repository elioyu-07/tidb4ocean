# Feature Specification: Cost-Based Mixed TiKV + Iceberg Join Planning

**Feature Branch**: `005-join-plan-optimization`
**Created**: 2026-12-26
**Status**: Draft
**Input**: Mixed TiKV + Iceberg query benchmark showed the default `IndexJoin` plan is much slower than a hinted `HashJoin`; define a generic, correctness-preserving plan-selection and join-key pushdown path.

## User Scenarios & Testing

### User Story 1 - Choose the right join method (Priority: P1)

As a SQL user joining a small TiKV table with a large Iceberg table, I want the optimizer to choose HashJoin/IndexJoin based on cost and build the smaller side, so that I do not need a hint.

**Independent Test**: On the fixed 10M-row fact table + 10K-row TiKV dimension table, compare default EXPLAIN/EXPLAIN ANALYZE with `NO_INDEX_JOIN + HASH_JOIN`; verify the default plan chooses the lower-cost method and returns identical rows.

### User Story 2 - Reduce external rows before the join (Priority: P1)

As a SQL user with a small join-key relation, I want the key set reduced into a source-side semi-join/`IN` predicate when safe, so that Iceberg does not decode unrelated files or row groups.

**Independent Test**: Compare scan rows/bytes and result equivalence for a small, duplicate-heavy, NULL-containing, and over-threshold key relation. Unsupported or unsafe cases must fall back to ordinary HashJoin.

### User Story 3 - Keep the mixed plan columnar (Priority: P2)

As a SQL user combining join, aggregation, ordering, and LIMIT, I want columnar external batches to flow through supported HashJoin/HashAgg/TopN paths without repeated row materialization.

**Independent Test**: Compare row/columnar plans for COUNT/SUM/LENGTH and wide payload cases; verify identical rows, NULLs, ordering, cancellation, and memory bounds.

### User Story 4 - Explain and measure decisions (Priority: P1)

As an operator, I want EXPLAIN and scan metrics to state why a join method and pushdown decision were selected, so that regressions are diagnosable without relying on a hint.

**Independent Test**: EXPLAIN exposes estimated/actual rows, build/probe side, rejected alternatives, key-set size, pushdown acceptance, and fallback reason without secrets.

## Scope and Boundaries

- Initial scope: inner equi-joins with one TiKV/native relation and one pinned Iceberg/Parquet relation in single-TiDB execution.
- Safe first release: no outer/anti/semi join rewrites, no writes, no delete files, no time travel changes, no distributed Exchange.
- Existing connector capability negotiation, pinned snapshot, budgets, residual predicates, and fallback contracts remain authoritative.

## Functional Requirements

- **FR-001**: The optimizer MUST compare applicable IndexJoin, HashJoin, and existing join alternatives using row-count, NDV, row-width, scan, lookup, and memory estimates.
- **FR-002**: The optimizer MUST prefer a bounded build side and MUST respect join memory limits; it MUST not build a multi-GB external side solely because of a stale estimate.
- **FR-003**: Statistics missing or stale beyond the configured policy MUST cause a conservative plan or explicit fallback, never an unsafe rewrite.
- **FR-004**: Semi-join key reduction MUST preserve inner-join SQL semantics for NULLs, duplicate keys, empty key sets, and collations.
- **FR-005**: A connector MUST explicitly advertise collection/semi-join pushdown capability before receiving a key set; unsupported, oversized, or failed requests MUST fall back to HashJoin.
- **FR-006**: Key-set transport MUST be bounded by count, bytes, memory, and remote request budgets, with deterministic fallback reasons.
- **FR-007**: Pinned snapshot/schema identity MUST be attached to every source-side key-filter request; a newer snapshot MUST never be mixed into an existing statement.
- **FR-008**: Supported columnar join/aggregate paths MUST preserve rows, types, NULLs, ordering, cancellation, and early-close cleanup; unsupported expressions MUST use row fallback.
- **FR-009**: EXPLAIN and diagnostics MUST expose chosen method, build/probe side, estimates/actuals, key-set size, accepted/rejected pushdown, and fallback reason without SQL secrets or credentials.
- **FR-010**: The implementation MUST preserve existing plans when the feature is disabled and MUST pass native Lake-disabled regression tests.
- **FR-011**: Focused, negative, race, plan-equivalence, and real Catalog/S3 performance tests MUST be recorded before acceptance.

## Success Criteria

- **SC-001**: On the 10M + 10K benchmark, the default plan is no slower than the validated HashJoin hint within 10% P50 and returns identical 10-row results.
- **SC-002**: For a selective key-set case, source rows/bytes are measurably reduced while result equivalence remains exact; over-threshold and unsupported cases remain correct through fallback.
- **SC-003**: Mixed join/group/order/LIMIT plans show no unbounded memory, leaked permits, stale snapshot, or partial-result behavior under cancellation.
- **SC-004**: EXPLAIN/metrics make every method and pushdown decision auditable.
- **SC-005**: Native behavior remains unchanged with Lake Capability disabled.

## Edge Cases

- NULL and duplicate join keys; empty build side; key set larger than budget; stale statistics; skewed keys; wide payload columns; collation/type casts; outer/anti joins; connector without collection pushdown; cancellation during key materialization or source planning; snapshot refresh during execution.
