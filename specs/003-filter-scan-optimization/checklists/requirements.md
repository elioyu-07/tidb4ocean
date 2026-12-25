# Requirements Quality Checklist: External Scan Filter/Scan Optimization

**Purpose**: Validate scope, correctness, fallback semantics, and measurable evidence before planning implementation.
**Created**: 2026-12-25
**Feature**: [spec.md](../spec.md)

**Review Ownership**: This checklist is reviewer-owned. `[x]` means a human reviewer approved the requirement quality; it does not mean implementation is complete.

## Scope and boundaries

- [x] CHK001 The feature is explicitly single-TiDB and excludes worker assignment, Exchange, distributed Join/Aggregation, writes, deletes, time travel, and cross-storage transactions (FR-012; Assumptions).
- [x] CHK002 P3 is sequenced after the completed V1 bounded scan and before P4 distributed External Scan (Assumptions; North Star roadmap).
- [x] CHK003 User stories are independently testable and each provides user/operator value without requiring P4 infrastructure.

## Pushdown and correctness

- [x] CHK004 Capability negotiation is explicit for projection, predicate, and limit operations; unsupported operations have a defined fallback (FR-001/FR-002).
- [x] CHK005 The complete residual predicate is evaluated whenever pushdown is rejected or partial, including unsupported functions, casts, collations, and disjunctions (FR-003/FR-004).
- [x] CHK006 Acceptance scenarios cover SQL three-valued logic, NULL semantics, types, and `ORDER BY` behavior (US1/AC3; Edge Cases).
- [x] CHK007 Pruning requires validated pinned identity/schema/Snapshot context and cannot silently drop rows when metadata is stale or incompatible (FR-005/FR-008).
- [x] CHK008 Optional dictionary, Bloom, page-index, and row-group optimizations are fail-safe when metadata is absent or inconclusive (FR-006; Assumptions).

## Diagnostics and operability

- [x] CHK009 EXPLAIN/metrics distinguish accepted pushdown, residual filtering, selected/pruned/read units, and fallback without claiming unperformed work (FR-009; US3/AC1–AC3).
- [x] CHK010 Diagnostics expose enough source identity, Snapshot, rows, bytes, timings, and final state to compare optimized and complete-read journeys without secrets (SC-006).
- [x] CHK011 Cancellation, backpressure, LIMIT early close, and resource permits remain bounded during metadata planning and residual evaluation (FR-010; SC-005).

## Measurability and acceptance

- [x] CHK012 The deterministic acceptance matrix includes supported, partial, unsupported, empty-pruning, metadata-failure, cancellation, and Native-compatibility journeys (US1–US3; SC-001/SC-004/SC-007).
- [x] CHK013 At least one documented predicate reduces selected/read units or bytes against a complete-read reference, with baseline and delta recorded in the plan and release gate (SC-003).
- [x] CHK014 Correctness, race, CI, convergence, and real Catalog/object-storage evidence are required before product acceptance (FR-013; SC-008).
- [x] CHK015 Performance thresholds are measured in the plan rather than guessed in the spec (Assumptions; SC-003).

## Traceability and governance

- [x] CHK016 Every FR and SC has at least one acceptance scenario or task mapping planned before implementation (FR-013; Constitution V).
- [x] CHK017 The feature uses the existing V1 ScanSplit/PinnedSnapshot/budget/diagnostic seams without changing ownership semantics (Assumptions; Constitution III/VI).
- [x] CHK018 The feature follows the full Spec Kit path and keeps human review/product acceptance as gates (Constitution I/II/VII).

## Notes

- No unresolved `[NEEDS CLARIFICATION]` markers remain in `spec.md`.
- All 18 items were approved by the human reviewer on 2026-12-25; checked items indicate requirements quality approval.
- `$speckit-implement` must not modify these markers.
