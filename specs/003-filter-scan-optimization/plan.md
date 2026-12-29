# Implementation Plan: External Scan Filter/Scan Optimization

**Branch**: `003-filter-scan-optimization` | **Date**: 2026-12-25 | **Spec**: [spec.md](./spec.md)

## Summary

Add a bounded, single-TiDB optimization stage for Catalog-native Iceberg +
Parquet scans. The planner negotiates projection/filter/limit capabilities with
the connector, splits accepted operations from complete residual predicates,
uses validated partition/file/row-group metadata to prune safe work, and reports
truthful redacted diagnostics. Unsupported or uncertain operations retain the
unit and use TiDB residual evaluation; unsafe metadata fails closed. The
resulting pushdown/residual contract is deliberately stable for later P4
Distributed External Scan, but this feature does not assign work to workers.

## Technical Context

**Language/Version**: Go 1.25.12

**Primary Dependencies**: Existing TiDB executor/planner seams, `pkg/external`
capability and `BatchReader` contracts, Catalog-native Iceberg provider, Parquet
Arrow decoder/footer metadata, `context.Context`, existing scan budgets and
runtime diagnostics. No new runtime dependency is required.

**Storage**: Read-only Iceberg metadata from a Catalog and Parquet objects in the
configured object store; no write path changes.

**Testing**: Go focused/contract tests in `pkg/external`, `pkg/external/iceberg`,
`pkg/external/parquet`, `pkg/external/scan`, and `pkg/executor`; race tests;
deterministic fake Catalog/object-store fixtures; real Catalog + S3-compatible
acceptance with physically isolated Lake/Native instances.

**Target Platform**: Linux TiDB server, one physically isolated Lake instance;
Native instances remain outside the Lake scan budget.

**Project Type**: Database engine / Go library and executor integration.

**Performance Goals**: On a deterministic multi-file dataset, at least one
supported predicate must reduce selected/read units or bytes versus a
complete-read reference. Record baseline and optimized repetitions, medians,
work reduction, and resource ceilings; no guessed fixed latency percentage.

**Constraints**: Single TiDB only. No worker assignment, Exchange, distributed
Join/Aggregation, writes, delete files, time travel, cross-storage transactions,
or new connector. No secret in SQL, plans, diagnostics, logs, or contexts.
Native behavior must remain unchanged when Lake Capability is disabled.

**Scale/Scope**: Many files and row groups per statement, concurrent queries
competing for existing query/instance budgets, and cancellation during metadata,
read, residual, and early-close phases.

## Constitution Check

*GATE: must pass before Phase 0 research; re-check after Phase 1 design.*

- **Specification First**: PASS — `spec.md` defines three independently testable
  stories, FR-001–FR-013, SC-001–SC-008, and explicit P3/P4 boundaries.
- **Bounded Vertical Slices**: PASS — this is a single-TiDB P3 optimization slice;
  distributed execution is P4, not hidden in this feature.
- **Contract-First Deep Modules**: PASS — PushdownRequest, CapabilitySet,
  NegotiatedPushdown, PruningDecision, and diagnostics are defined in
  `data-model.md` and `contracts/` before implementation.
- **Test-First and Observable Behavior**: PASS — tests cover correctness,
  fallback, metadata failure, cancellation, cleanup, diagnostics, and Native
  compatibility; quickstart defines deterministic and real gates.
- **Traceability and Evidence**: PASS — plan outputs map to FR/US/SC and the
  future tasks will cite exact artifact locations and commands.
- **Compatibility, Security, Fail-Closed**: PASS — residual correctness is
  mandatory, metadata mismatch is fail-closed, secrets are redacted, and Native
  path is untouched when Lake Capability is disabled.
- **Human Quality Gates** (original planning record): PENDING HUMAN REVIEW — requirements checklist remains
  reviewer-owned and unchecked; this plan does not authorize implementation.

### US1 filtered LIMIT repair — Constitution v1.1.1 (2026-12-29)

[#39](https://github.com/elioyu-07/tidb4ocean/issues/39), T012–T019,
T046–T048, FR-001–004/010–011, [ADR-0002](../../docs/adr/0002-catalog-native-iceberg-access.md).
The human-reviewed [checklist](checklists/requirements.md) (18/18, Dec 25)
supersedes the original pending checklist notes for this scope. After reviewing
the late-match read and silent short write, the owner requested the conservative
bug fix on Dec 29 at 20:16 UTC+8. No new optimization, independent checklist
approval, merge or release acceptance is implied.

- **III, VI, VIII-B/D — Lake and Hybrid.** Predicate acceptance for pruning
  does not guarantee row selection before a decoder stops. Keep the complete
  SQL predicate and final OFFSET/LIMIT in TiDB. Decline raw-row bounds for
  filtered requests, including expressions with no text and runtime domains.
  Preserve unfiltered limits, pinned projection, pruning, budgets, errors and
  cancellation. No new key collection, storage format, switch or persistent
  state. A filtered scan may read more; do not roll back to silently incomplete
  results. Withhold affected queries if the fix cannot be deployed safely.
- **VIII-A/C — Native.** Only the external adapter knows about expression-only
  residuals; the common External Source seam owns negotiation. No shared
  planner, join, sort or native executor change is necessary. Check native
  results, warnings, plans, affected rows and connector traffic against
  the initial 8.5.8 snapshot with Lake off/on; keep performance acceptance
  distinct from functional tests.
- **IV, V, VII — Validation.** First reproduce SELECT and INSERT … SELECT
  with the only match at row 99. Check committed results from another session.
  Compare full reads, plain limits, offsets, no matches and filtered scans with
  a test provider and local Iceberg/Parquet. Exercise mixed queries, fallback,
  cancellation and failure; run focused race tests. Actual Catalog/S3/TiKV
  release evidence, resource comparisons and product acceptance remain gated.

## Project Structure

### Documentation (this feature)

```text
specs/003-filter-scan-optimization/
├── spec.md
├── plan.md
├── research.md
├── data-model.md
├── contracts/
│   ├── pushdown.md
│   ├── pruning.md
│   └── diagnostics.md
├── quickstart.md
├── checklists/requirements.md
└── tasks.md
```

### Source Code (repository root)

```text
pkg/external/
├── capabilities.go                 # capability negotiation and residual contract
├── external.go                     # common scan metrics/runtime seam
├── iceberg/
│   ├── catalog.go                  # Catalog planning and partition/file pruning
│   ├── manifest_avro.go            # manifest metadata and file/row-group facts
│   └── pruning.go                  # pruning decisions
├── parquet/
│   ├── reader.go                   # bounded metadata/data reads
│   └── arrow_decoder.go            # projection and row-group decode path
└── scan/
    ├── diagnostics.go              # redacted pushdown/pruning facts
    ├── budget.go                   # existing bounded resource ownership
    └── controller.go               # existing lifecycle/cancellation seam

pkg/executor/
├── builder.go                      # pinned context and request hand-off
├── external_table.go               # residual evaluation and runtime surfaces
└── infoschema_reader.go            # diagnostics rendering
```

**Structure Decision**: Extend the existing connector-neutral External Source,
Iceberg/Parquet adapter, and executor seams. Do not add a second optimizer or a
new worker scheduler; P4 will consume the finalized P3 contract.

## Architecture and Execution Flow

1. **Context** resolves one Catalog-native table and immutable
   `PinnedSnapshotContext` (identity, schema fingerprint, Snapshot, authorization).
2. **Request construction** derives `PushdownRequest` from required columns,
   filters, and upper LIMIT semantics.
3. **Capability negotiation** resolves accepted projection/filter/limit and
   complete `residual_filter`; the connector reports fallback reasons.
4. **Metadata planning** validates partition/file/row-group metadata against the
   pinned context, creates `PruningDecision`s, and retains uncertain units.
5. **Reader execution** opens only selected/retained units using existing bounded
   scan budgets, applies accepted operations, decodes, and evaluates residual
   predicates before successful delivery.
6. **Cancellation/close** stops metadata and reader work, releases all permits,
   and preserves fail-closed/error semantics from V1.
7. **Diagnostics** publishes requested/accepted/residual decisions, pruning
   counts, actual rows/bytes, timings, fallback events, and final state through
   existing EXPLAIN/metrics surfaces.

## Planned Modules and Touch-points

### Existing capability and executor seams

- `pkg/external/capabilities.go`: strengthen capability operation descriptions,
  safe negotiation, residual filter representation, and fallback reasons.
- `pkg/executor/builder.go` and external scan plan context: construct and carry
  `PushdownRequest` without reloading Catalog metadata.
- `pkg/executor/external_table.go`: preserve residual evaluation, early close,
  resource permits, and publish pushdown/pruning diagnostics.

### Iceberg and Parquet adapters

- `pkg/external/iceberg/catalog.go` and `pruning.go`: convert accepted predicates
  into partition/file decisions tied to `PinnedSnapshotContext`; retain safe
  fallback for unsupported transforms.
- `pkg/external/iceberg/manifest_avro.go`: expose file/row-group statistics needed
  for pruning without changing stable Snapshot/split identity.
- `pkg/external/parquet/reader.go`, `arrow_decoder.go`, and footer metadata seams:
  use projection, row-group statistics, dictionary/Bloom/page-index metadata when
  available; retain uncertain units and residual evaluation otherwise.

### Diagnostics and budgets

- `pkg/external/external.go` and `pkg/external/scan/diagnostics.go`: add redacted
  pushdown/residual/pruning facts to common ScanMetrics/runtime stats.
- Existing `pkg/external/scan/budget.go` and controller lifecycle: reuse permits,
  cancellation, backpressure, and early-close cleanup; no new worker scheduler.

### Tests and fixtures

- Capability negotiation and residual tests in `pkg/external/*_test.go`.
- Manifest/partition/file/row-group pruning tests in `pkg/external/iceberg/*_test.go`.
- Parquet metadata/projection/residual/corrupt-footer tests in
  `pkg/external/parquet/*_test.go`.
- Executor EXPLAIN/metrics/cancellation/Native-disabled tests in
  `pkg/executor/external_table_test.go` and focused integration tests.
- Real Catalog/object-store acceptance matrix from `quickstart.md`.

## Phase 0 — Research Outputs

Phase 0 is captured in [research.md](./research.md). It resolves the existing
capability seam, current provider behavior, safe predicate baseline, metadata
policy, measurement method, and explicit P4/out-of-scope boundary.

## Phase 1 — Design Outputs

- [data-model.md](./data-model.md): request, capabilities, negotiation,
  pruning decisions, diagnostics, and lifecycle.
- [contracts/pushdown.md](./contracts/pushdown.md): accepted/residual semantics,
  predicate baseline, failure, and cancellation.
- [contracts/pruning.md](./contracts/pruning.md): metadata proof, uncertainty,
  resource ownership, and P4 compatibility.
- [contracts/diagnostics.md](./contracts/diagnostics.md): truthful facts and
  redaction requirements.
- [quickstart.md](./quickstart.md): focused, race, deterministic, and real gates.

## Phase 2 — Implementation Sequence

Tasks will be generated by user story after requirements review:

1. Foundation: capability/negotiation and data-model tests.
2. US1: supported pushdown + complete residual correctness.
3. US2: partition/file/row-group pruning and safe metadata fallback.
4. US3: diagnostics, metrics, EXPLAIN, cancellation, early close, and evidence.
5. Polish: Native regression, race/CI, real Catalog/S3 gate, converge, and
   product acceptance.

## Constitution Re-check (post-design)

- **Specification First / bounded slice**: PASS — no P4 worker assignment or P5
  Exchange scope enters the design.
- **Contract-first**: PASS — all cross-module payloads and fallback semantics are
  documented before tasks.
- **Test-first / evidence**: PASS — each story has positive, negative,
  cancellation, cleanup, diagnostics, and compatibility journeys.
- **Security / fail-closed**: PASS — no secrets, no stale Snapshot metadata, no
  silent row loss, and no false pushdown claims.
- **Human gates** (original planning record): PENDING HUMAN REVIEW — reviewer-owned checklist must be
  approved before implementation is authorized.

## Complexity Tracking

No constitutional violations. The feature extends existing capability,
pruning, and diagnostic seams instead of introducing a new optimizer language or
worker scheduler; this keeps the P4 distributed contract stable and the rollback
surface small.
