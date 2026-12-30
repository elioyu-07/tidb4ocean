---
description: "Dependency-ordered tasks for P3 External Scan Filter/Scan Optimization"
---

# Tasks: External Scan Filter/Scan Optimization

**Input**: Design documents from `/specs/003-filter-scan-optimization/`

**Prerequisites**: `spec.md`, `plan.md`, `research.md`, `data-model.md`,
`contracts/`, `quickstart.md`, and human approval of the requirements checklist.

**Tests**: Required by the feature specification and constitution: write public
contract/failure/cancellation tests first, verify they fail, then implement the
minimum behavior.

**Organization**: Tasks are grouped by user story so each story is independently
testable after foundational contracts are complete.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Establish deterministic fixtures, ownership, and commands without
changing production behavior.

- [x] T001 [P] Add the P3 feature directory ownership, canonical limits, test commands, and real-gate placeholders to `specs/003-filter-scan-optimization/quickstart.md` per plan and FR-013.
- [x] T002 [P] Add deterministic Iceberg/Parquet fixtures containing partition values, file statistics, row-group statistics, NULLs, unsupported expressions, and metadata-failure cases under `pkg/external/iceberg/testdata/` and `pkg/external/parquet/testdata/`.
- [x] T003 [P] Add issue/PR traceability notes linking P3 artifacts to the North Star/#21 roadmap and the future P4 distributed scan boundary.

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Define connector-neutral request, negotiation, pruning, and diagnostic contracts before user-story implementation.

**⚠️ CRITICAL**: No user-story implementation begins until this phase and the human requirements checklist gate are complete.

### Contract tests first

- [x] T004 [P] Add `PushdownRequest`, `CapabilitySet`, and `NegotiatedPushdown` contract tests in `pkg/external/capabilities_test.go` covering `PushdownRequest.projection`, `PushdownRequest.filter`, `PushdownRequest.limit`, `PushdownRequest.snapshot_context`, `CapabilitySet.projection`, `CapabilitySet.filter`, `CapabilitySet.limit`, `CapabilitySet.metadata_pruning`, and `NegotiatedPushdown.residual_filter` per `data-model.md` and FR-001–FR-004.
- [x] T005 [P] Add pruning contract tests in `pkg/external/iceberg/pruning_test.go` for `PruningDecision.unit_id`, `PruningDecision.decision`, `PruningDecision.metadata_source`, `PruningDecision.predicate_fingerprint`, and `PruningDecision.reason` per `data-model.md` and FR-005–FR-008.
- [x] T006 [P] Add diagnostic redaction/truthfulness tests in `pkg/external/scan/diagnostics_test.go` for `PushdownDiagnostic.requested_operations`, `accepted_operations`, `residual_filter`, `selected_units`, `pruned_units`, `retained_uncertain_units`, `rows`, `bytes`, `fallbacks`, and `phase_timings` per `data-model.md`, `contracts/diagnostics.md`, and FR-009.
- [x] T007 [P] Add failure/cancellation/resource tests in `pkg/external/scan/controller_test.go` for metadata planning, pruning, residual evaluation, early close, and permit release per `contracts/pushdown.md`, `contracts/pruning.md`, and FR-010.

### Foundational implementation

- [x] T008 Implement connector-neutral predicate operation metadata and safe negotiation in `pkg/external/capabilities.go`, preserving `CapabilitySet` and `NegotiatedPushdown` field semantics from `data-model.md` and FR-001–FR-003.
- [x] T009 Implement redacted `PruningDecision` and `PushdownDiagnostic` models/validation in `pkg/external/scan/diagnostics.go` and `pkg/external/iceberg/pruning.go`, citing `data-model.md: PruningDecision.*` and `PushdownDiagnostic.*` for every constrained field.
- [x] T010 Extend classified errors in `pkg/external/scan/errors.go` for unsupported conversion, stale metadata, schema mismatch, residual evaluation failure, and metadata corruption per `contracts/pushdown.md` and FR-008.
- [x] T011 Expose a connector-neutral scan optimization adapter seam in `pkg/external/external.go` that accepts one `PushdownRequest` and pinned context without a second Catalog lookup, preserving existing `BatchReader` and Native compatibility per FR-004/FR-011.

**Checkpoint**: Requests, capability negotiation, pruning decisions, diagnostics, and failure semantics are stable and contract-tested.

## Phase 3: User Story 1 — Negotiate safe predicate and projection pushdown (Priority: P1) 🎯 MVP

**Goal**: Accept safe connector operations and preserve complete TiDB residual semantics for unsupported or partial predicates.

**Independent Test**: Run supported, partial, and unsupported predicates against the deterministic table and compare rows/types/NULLs/order with a complete-read reference.

### Tests for User Story 1 (write first; must fail before implementation)

- [x] T012 [P] [US1] Add capability negotiation tests in `pkg/external/capabilities_test.go` for simple comparisons, `IS NULL`/`IS NOT NULL`, conjunctions, projection, limit hints, unsupported functions/casts/collations/disjunctions, and complete `NegotiatedPushdown.residual_filter` (FR-001–FR-004; US1/AC1–AC2).
- [x] T013 [P] [US1] Add executor residual-correctness tests in `pkg/executor/external_table_test.go` for accepted, partial, and rejected predicates, including NULL and three-valued logic (FR-003/FR-004; US1/AC2).
- [x] T014 [P] [US1] Add Native-disabled compatibility tests in `pkg/executor/external_table_test.go` proving Native plans/results/resources are unchanged when Lake Capability is disabled (FR-011; US1/AC4).

### Implementation for User Story 1

- [x] T015 [US1] Implement safe predicate decomposition and connector capability negotiation in `pkg/external/capabilities.go`, citing `data-model.md: PushdownRequest.*`, `CapabilitySet.*`, and `NegotiatedPushdown.*` (FR-001–FR-004).
- [x] T016 [US1] Thread `PushdownRequest` and `NegotiatedPushdown` through `pkg/executor/builder.go` and `pkg/executor/external_table.go` using the immutable `PinnedSnapshotContext`, without reloading Catalog metadata (FR-002/FR-004).
- [x] T017 [US1] Apply accepted projection/filter/limit operations in `pkg/external/iceberg/catalog.go` and `pkg/external/parquet/reader.go`, retaining the complete residual predicate for TiDB evaluation when conversion is unsupported (FR-003–FR-006).
- [x] T018 [US1] Preserve SQL NULL/type/collation/order semantics in residual evaluation and early-close handling in `pkg/executor/external_table.go`, reusing V1 budgets and cancellation (FR-004/FR-010; US1/AC3).
- [x] T019 [US1] Run US1 focused, race, and Native regression tests; record supported/partial/unsupported result evidence and fallback classifications in the PR/Issue.

**Checkpoint**: US1 is independently demonstrable with safe pushdown and exact residual correctness.

## Phase 4: User Story 2 — Prune file and row-group work with trustworthy metadata (Priority: P1)

**Goal**: Use validated partition/file/row-group metadata to reduce remote work without silent row loss.

**Independent Test**: Compare complete-read and optimized runs on deterministic metadata, including stale/corrupt/uncertain cases.

### Tests for User Story 2 (write first; must fail before implementation)

- [x] T020 [P] [US2] Add Iceberg partition-transform/file-statistics pruning tests in `pkg/external/iceberg/pruning_test.go` covering selected, pruned, retained-uncertain, and empty decisions per `data-model.md: PruningDecision.*` and FR-005–FR-008.
- [x] T021 [P] [US2] Add Parquet row-group min/max, dictionary, Bloom, and page-index tests in `pkg/external/parquet/reader_test.go` proving uncertainty retains units and never drops rows (FR-006–FR-008; US2/AC1–AC3).
- [x] T022 [P] [US2] Add stale schema/Snapshot/metadata corruption tests in `pkg/external/iceberg/catalog_test.go` and `pkg/external/parquet/reader_test.go` for safe fallback versus classified fail-closed errors (FR-005/FR-008; US2/AC3).
- [x] T023 [P] [US2] Add cancellation/early-close/empty-pruning resource tests in `pkg/external/scan/controller_test.go` proving no pruned unit opens and all permits release (FR-007/FR-010; US2/AC4).

### Implementation for User Story 2

- [x] T024 [US2] Implement validated Iceberg partition/file pruning and `PruningDecision` emission in `pkg/external/iceberg/catalog.go`, `pruning.go`, and `manifest_avro.go`, citing `data-model.md: PruningDecision.*` and `PinnedSnapshotContext` (FR-005–FR-008).
- [x] T025 [US2] Implement Parquet footer/row-group metadata inspection and safe min/max/dictionary/Bloom/page-index pruning in `pkg/external/parquet/reader.go` and `arrow_decoder.go`, retaining uncertain units and residual evaluation (FR-006–FR-008).
- [x] T026 [US2] Integrate pruning admission with existing `pkg/external/scan/budget.go` and controller lifecycle so metadata reads, selected units, residual evaluation, cancellation, backpressure, and early close remain within query/instance limits (FR-010; SC-005).
- [x] T027 [US2] Add selected/pruned/read/retained-uncertain counters and fallback reasons to existing external metrics in `pkg/external/external.go` without secrets (FR-009; SC-006).
- [x] T028 [US2] Run US2 focused/race tests and record complete-read versus optimized work reduction on the deterministic matrix.

**Checkpoint**: US2 proves measurable scan-work reduction and safe metadata fallback independent of P4 worker assignment.

## Phase 5: User Story 3 — Explain pushdown, residual work, and scan benefit (Priority: P1)

**Goal**: Operators can verify truthfulness, diagnose fallbacks, and measure benefit.

**Independent Test**: Inspect EXPLAIN/metrics for full, partial, unsupported, empty, and failure journeys and compare with controller events/results.

### Tests for User Story 3 (write first; must fail before implementation)

- [x] T029 [P] [US3] Add EXPLAIN ANALYZE/runtime-stat tests in `pkg/executor/external_table_test.go` for requested/accepted/residual operations, selected/pruned/read units, fallback events, timings, and final state (FR-009; US3/AC1–AC3).
- [x] T030 [P] [US3] Add redaction tests in `pkg/external/external_test.go` and `pkg/external/scan/diagnostics_test.go` proving credentials, signed URLs, authorization headers, and raw provider payloads never appear (contracts/diagnostics.md; SC-006).
- [x] T031 [P] [US3] Add cancellation, metadata-error, residual-error, and partial-result tests in `pkg/executor/external_table_test.go` proving fail-closed metrics and cleanup (FR-008/FR-010; SC-004/SC-005).

### Implementation for User Story 3

- [x] T032 [US3] Extend `ScanDiagnostic` aggregation in `pkg/external/scan/diagnostics.go` and `pkg/external/external.go` with `PushdownDiagnostic.*` fields from `data-model.md`, preserving terminal diagnostics after Close (FR-009).
- [x] T033 [US3] Render truthful pushdown/residual/pruning/fallback facts in EXPLAIN/InfoSchema surfaces in `pkg/executor/infoschema_reader.go` and `pkg/executor/external_table.go` (FR-009; SC-006).
- [x] T034 [US3] Ensure metrics and runtime stats distinguish requested, accepted, actual read, pruned, and retained-uncertain units; suppress successful partial metrics on failure/cancellation (contracts/diagnostics.md; FR-008/FR-009).
- [x] T035 [US3] Run US3 focused/race tests and verify all diagnostics/redaction/cleanup evidence against quickstart journeys.

**Checkpoint**: US3 is independently operable and measurable with no false pushdown claims or secret leakage.

## Phase 6: Polish & Cross-Cutting Concerns

**Purpose**: Release evidence, documentation, CI, and traceability after all stories are green.

- [x] T036 [P] Update `specs/003-filter-scan-optimization/quickstart.md`, `GLOSSARY.md`, North Star links, and architecture ADR references for the P3/P4 boundary (FR-012/FR-013).
- [ ] T037 [P] Add focused CI/Bazel targets for capability, pruning, Parquet metadata, executor, diagnostics, and race suites in relevant `BUILD.bazel` and workflow files.
- [ ] T038 Run the deterministic acceptance matrix, Native regression, focused/race suites, and real Catalog/S3 journey; record baseline/optimized medians, work reduction, resource ceilings, and redaction evidence on the Issue/PR (SC-001, SC-002, SC-003, SC-004, SC-005, SC-006, SC-007, SC-008).
- [x] T039 Run `$speckit-analyze` after task generation, resolve every finding in the owning artifact, and record the read-only analysis report.
- [ ] T040 Run `$speckit-converge` after implementation, append any remaining traceable gaps, and obtain code review/product acceptance before declaring P3 complete.

## Dependencies & Execution Order

- **Phase 1 Setup**: T001–T003 can run in parallel; no production behavior changes.
- **Phase 2 Foundational**: T004–T007 are parallel red tests; T008–T011 implement the shared contract. This phase and the human checklist gate block all user stories.
- **Phase 3 US1**: T012–T014 are parallel red tests; implementation T015–T018 follows; T019 is the checkpoint.
- **Phase 4 US2**: T020–T023 are parallel red tests; implementation T024–T027 follows US1 negotiation; T028 is the checkpoint.
- **Phase 5 US3**: T029–T031 are parallel red tests; implementation T032–T034 follows US1/US2 facts; T035 is the checkpoint.
- **Phase 6 Polish**: T036–T040 follows all stories; product acceptance is required before P4 starts.

## Traceability

- **FR-001–FR-004** → T004, T008, T012–T019.
- **FR-005–FR-008** → T005, T010, T020–T028.
- **FR-009** → T006, T027, T029–T035.
- **FR-010–FR-011** → T007, T014, T018, T023, T026, T031, T034.
- **FR-012–FR-013** → T001, T003, T036–T040.
- **SC-001–SC-008** → T019, T028, T035, T038–T040.

## Phase 7: Convergence

The implementation is a substantial P3 slice, but the following release-gate
items remain intentionally explicit rather than being marked complete by local
unit tests:

- [x] T041 [US2] Wire planner-negotiated Iceberg predicates into production
  `Provider.PartitionPredicates`, and add a Catalog/object-store integration test
  proving partition decisions use the same pinned Snapshot/schema context.
- [x] T042 [US2] Implement real Parquet dictionary, Bloom, and page-index range
  reads/decoding; keep all malformed or absent indexes `retained_uncertain`.
  Canonical implementation ownership is `specs/009-parquet-index-pruning`; this
  task is satisfied by that shared implementation and must not be duplicated in
  the 003 feature.
- [ ] T043 [US2] Run the deterministic complete-read versus optimized matrix on
  the release stack and record baseline/optimized medians, selected/read work
  reduction, bytes, and resource ceilings in `evidence/`.
- [ ] T044 [US3] Add focused Bazel/CI targets for external capability, Iceberg,
  Parquet metadata, diagnostics, executor EXPLAIN, and race suites.
- [ ] T045 Run the real Catalog/S3 gate and finalize `$speckit-converge` plus
  product acceptance; do not start P4 worker assignment before this gate.

## MVP Strategy

1. Complete foundational contract and human checklist gate.
2. Deliver US1 negotiation/residual correctness as the first demonstrable slice.
3. Add US2 metadata pruning and work-reduction evidence.
4. Add US3 diagnostics and release gate.
5. Do not start P4 distributed worker assignment until this feature converges and is accepted.

## Phase 8: Convergence — US1 filtered LIMIT (#39)

- [x] T046 [US1] Reproduce late matches and silent short writes in executor SQL tests, and exercise safe and unsafe bounds in the negotiation tests (FR-001–004, SC-001).
- [x] T047 [US1] Prevent pre-filter truncation at the external adapter and capability boundary while preserving plain LIMIT and safe pruning (FR-002–004, FR-010).
- [x] T048 [US1] Recheck local Iceberg/Parquet, mixed and native SQL, cancellation, error and race cases. Record scope and limits on #39; T043–T045 remain release work.
