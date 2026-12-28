# Implementation Plan: Parquet Vectorized Columnar Scan

**Branch**: `010-parquet-vectorized-columnar` | **Date**: 2026-12-28 | **Spec**: [spec.md](./spec.md)

**Note**: This template is filled in by the `$speckit-plan` command; its definition describes the execution workflow.

## Summary

Introduce a bounded, source-neutral columnar scan path for the existing Iceberg
Parquet reader. Reuse the current `ColumnarBatch`, ownership envelope,
row-group/page-index and `PageManager` seams, but replace the current
`[][]types.Datum`-backed vectors with typed, NULL-aware vectors where safe. Keep
row materialization as an explicit compatibility seam. Add batch filter,
late-materialization and partial aggregation adapters incrementally; every
unsupported type, delete-file condition, expression or resource failure falls
back to the existing correctness path.

## Technical Context

<!--
  ACTION REQUIRED: Replace the content in this section with the technical details
  for the project. The structure here is presented in advisory capacity to guide
  the iteration process.
-->

**Language/Version**: Go 1.25.12; existing Arrow Go v18 Parquet reader

**Primary Dependencies**: `pkg/external` batch ownership contracts, Arrow
Parquet reader, Iceberg connector, existing `PageManager`, TiDB executor
columnar seam

**Storage**: Iceberg REST Catalog plus S3-compatible Parquet objects; pinned
snapshot and delete-file metadata are authoritative

**Testing**: Go unit/contract/race tests under `pkg/external/...`, deterministic
Parquet fixtures, real Catalog/S3 release-gate SQL, EXPLAIN ANALYZE evidence

**Target Platform**: Linux TiDB server with Lake Capability enabled; Native path
must remain unchanged when disabled

**Project Type**: Internal database execution module and external-table connector

**Performance Goals**: On the pinned 10M-row acceptance snapshot, reduce
materialized projection bytes by at least 50% for <=10% selective scans; improve
full SUM/filtered SUM/simple GROUP BY P50 by at least 20% where batch mode is
applicable; impose <=5% P50 / <=10% P95 regression guardrails elsewhere

**Constraints**: bounded batch memory and remote-read budgets; preserve row order,
NULL/type semantics, pinned snapshots, delete files, cancellation, retries and
safe fallback; no Arrow-specific types in generic connector contracts

**Scale/Scope**: flat primitive Parquet columns first; bounded COUNT, SUM and
simple GROUP BY; 10M-row/14-file real snapshot plus deterministic multi-page,
dictionary, Bloom, Data Page V2, malformed-index and delete-file fixtures

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **I. Specification First**: PASS — human-approved `spec.md` and checklist;
  this plan keeps implementation details out of the spec's user-value claims.
- **II. Bounded Vertical Slices**: PASS — decoder/vector contract, filter and
  late materialization, aggregation, and diagnostics are separate slices.
- **III. Contract-First Deep Modules**: PASS — extend the existing batch envelope
  and columnar consumer seam; keep Arrow and Parquet internals behind adapters.
- **IV. Test-First and Observable Behavior**: PASS — each slice requires public
  seam tests, negative paths, cancellation/ownership checks and race coverage.
- **V. Traceability and Evidence**: PASS — tasks will cite FR/SC, and quickstart
  plus release-gate evidence will record commands and results.
- **VI. Compatibility, Security and Fail-Closed**: PASS — Lake-disabled behavior,
  snapshot/delete semantics, budgets and fallback are explicit.
- **VII. Human Quality Gates**: PASS — the requirements checklist was confirmed
  by the human reviewer; implementation and product acceptance remain gated.

## Project Structure

### Documentation (this feature)

```text
specs/010-parquet-vectorized-columnar/
├── plan.md              # This file ($speckit-plan command output)
├── research.md          # Phase 0 output ($speckit-plan command)
├── data-model.md        # Phase 1 output ($speckit-plan command)
├── quickstart.md        # Phase 1 output ($speckit-plan command)
├── contracts/           # Phase 1 output ($speckit-plan command)
└── tasks.md             # Phase 2 output ($speckit-tasks command - NOT created by $speckit-plan)
```

### Source Code (repository root)
<!--
  ACTION REQUIRED: Replace the placeholder tree below with the concrete layout
  for this feature. Delete unused options and expand the chosen structure with
  real paths (e.g., apps/admin, packages/something). The delivered plan must
  not include Option labels.
-->

```text
pkg/external/
├── external.go                  # source-neutral ColumnarBatch contract
├── batch.go / batch_adapter.go  # ownership and lifecycle seam
├── iceberg/                     # pinned snapshot/delete-file adapter
└── scan/                        # diagnostics and phase metrics

pkg/external/parquet/
├── arrow_decoder.go             # Arrow record batches -> typed column vectors
├── reader_runtime.go            # batch preservation, fallback and lifecycle
├── page_manager.go              # bounded range reads and page cache
├── index_reader.go              # footer/dictionary/Bloom/page metadata
└── columnar_*.go                # batch filter, late materialization, aggregate

pkg/executor/
└── external_table.go            # columnar consumer and aggregation seam

specs/010-parquet-vectorized-columnar/
├── contracts/                   # batch/filter/aggregate interfaces
├── data-model.md
├── research.md
└── quickstart.md

tests/release-gate/
└── benchmark_* / acceptance.sh  # real Catalog/S3 validation
```

**Structure Decision**: Deepen the existing `pkg/external` batch interface rather
than adding a parallel connector API. Keep Parquet-specific vector decoding and
page/index logic in `pkg/external/parquet`, Iceberg snapshot/delete behavior in
`pkg/external/iceberg`, and use the existing executor columnar seam for consumers.
No planner-wide vectorization or Spark runtime dependency is introduced in this
feature.

## Phase 0: Research Decisions

- OceanBase is the primary semantic reference because its Parquet iterator,
  dictionary/Bloom/page-index path, delete-file handling and page manager match
  this connector's responsibilities.
- Spark is the performance reference for keeping batches columnar through
  filter, projection and partial aggregation; whole-stage code generation is
  explicitly deferred.
- The current `ColumnarBatch` is a compatibility seam but stores Datum slices;
  the first implementation slice adds typed primitive vector storage while
  retaining one explicit row-materialization adapter.
- Page/index admission remains cost-aware and fail-closed; no page-level claim
  is accepted unless selected pages and transferred bytes are observable.

## Phase 1: Design Slices

1. Define vector, selection bitmap, NULL bitmap and ownership contracts; add
   negative/cancellation/race tests.
2. Convert Arrow primitive arrays directly into typed column vectors and preserve
   batch output through the Iceberg reader when the consumer is columnar.
3. Add batch filter/projection and late-materialization plans, reusing existing
   footer/index/page-range decisions and falling back for unsupported schemas.
4. Add batch partial COUNT/SUM/simple GROUP BY adapters with result-equivalence
   checks and explicit Decimal/unsupported-expression fallbacks.
5. Wire diagnostics, EXPLAIN phase metrics, memory budgets and release-gate
   evidence; run before/after/Spark comparisons.

## Complexity Tracking

No constitution violations require justification. The plan deepens existing
external batch and executor seams rather than adding a parallel project or
runtime dependency.
