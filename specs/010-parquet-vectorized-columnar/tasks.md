---

description: "Task list for bounded Parquet vectorized columnar scan"
---

# Tasks: Parquet Vectorized Columnar Scan

**Input**: Design documents from `/specs/010-parquet-vectorized-columnar/`

**Prerequisites**: `plan.md`, `spec.md`, `research.md`, `data-model.md`, `contracts/`, and `quickstart.md`

**Tests**: Tests are required by the project constitution and the feature's quickstart. Each story writes public-seam tests before implementation and includes negative, cancellation, ownership, and compatibility coverage appropriate to its risk.

**Organization**: Tasks are grouped by user story so every slice can be implemented and validated independently.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Establish deterministic fixtures, baseline measurements, and feature-local test helpers without changing the disabled/native path.

- [X] T001 [P] Add a deterministic fixture manifest and helper builders for primitive, NULL, dictionary, Data Page V1/V2, multi-page, malformed-index, and delete-file cases in `pkg/external/parquet/columnar_fixtures_test.go` (FR-010).
- [X] T002 [P] Add the before/after/Spark SQL benchmark matrix, warm-up policy, result-hash capture, and metric columns to `tests/release-gate/benchmark_columnar.sh` (SC-001, SC-003, SC-004, SC-007).
- [X] T003 [P] Add feature-local test commands and expected evidence for the fast contract, focused race, deterministic fixture, and real Catalog/S3 runs to `specs/010-parquet-vectorized-columnar/quickstart.md` (FR-010).

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Define the source-neutral typed-vector, selection, ownership, read-plan, aggregate-state, and diagnostics seams before any story-specific adapter is implemented.

**⚠️ CRITICAL**: No user story implementation starts until this phase passes contract and race tests.

- [X] T004 [P] Write red contract tests for typed column vectors, selection validation, idempotent materialization/release, snapshot/schema identity, cancellation, and early-close behavior in `pkg/external/columnar_contract_test.go` (FR-001, FR-005, FR-010).
- [X] T005 Implement the source-neutral typed `ColumnVector` and `ColumnarBatch` contract in `pkg/external/columnar.go` and update `pkg/external/external.go` and `pkg/external/batch.go` to preserve row order, schema/projection mapping, NULL validity, byte accounting, and explicit ownership transitions; cite `data-model.md` `ColumnarBatch.RowCount`, `ColumnarBatch.Columns`, `ColumnarBatch.Projection`, `ColumnarBatch.Selection`, `ColumnarBatch.Nulls`, `ColumnarBatch.Bytes`, `ColumnarBatch.ownership state`, and `ColumnVector` fields (FR-001, FR-002, FR-008).
- [X] T006 Implement ordered `SelectionVector`, bounded `BatchReadPlan`, and aggregate identity/error types in `pkg/external/scan/columnar_model.go`; validate `SelectionVector` positions and batch/snapshot binding and retain rows on uncertain plans; cite `data-model.md` `SelectionVector`, `BatchReadPlan.pinned snapshot`, `BatchReadPlan.schema fingerprint`, `BatchReadPlan.eager filter columns`, `BatchReadPlan.delayed projection columns`, `BatchReadPlan.selected row-group/page ranges`, `BatchReadPlan.index proof and uncertainty state`, `BatchReadPlan.remote request/byte and memory budgets`, and `BatchReadPlan.fallback reason` (FR-003, FR-004, FR-005, FR-007).
- [X] T007 [P] Extend redacted scan diagnostics and phase counters in `pkg/external/scan/diagnostics.go` and `pkg/external/diagnostics.go`, preserving Lake-disabled behavior and excluding credentials, object paths, raw predicates, and unpinned snapshot data; cite `data-model.md` `ScanDiagnosticExtension` fields (FR-008, FR-009).
- [X] T008 Implement the foundational envelope adapters and release/cancellation hooks in `pkg/external/batch_adapter.go` and `pkg/external/reader_runtime.go`, ensuring exactly one payload, idempotent release, prompt cancellation, and no silent partial results; run `go test ./pkg/external/... -run 'Batch|Columnar|Runtime' -count=1` and focused race tests before opening story work (FR-001, FR-005, FR-010).

**Checkpoint**: Foundation is ready only when contract tests are green, race tests are clean, and all public seam failures are classified rather than silently ignored.

---

## Phase 3: User Story 1 - Batch Read and Typed Decode (Priority: P1) 🎯 MVP

**Goal**: Decode supported primitive Parquet columns into bounded typed batches, preserve them through the Iceberg reader, and retain a single explicit row-materialization compatibility seam.

**Independent Test**: On deterministic fixtures and a pinned snapshot, compare columnar and complete-read row hashes/types/NULLs, then cancel and early-close repeated scans while verifying release and bounded memory diagnostics.

### Tests for User Story 1 (write first and verify red)

- [X] T009 [P] [US1] Add decoder equivalence tests for boolean, signed/unsigned integer, floating point, binary/string, timestamp/decimal conversions, NULLs, dictionary/plain encoding, Data Page V1/V2, multi-row-group order, and batch-size boundaries in `pkg/external/parquet/columnar_decoder_test.go` (FR-002, FR-005, FR-010).
- [X] T010 [P] [US1] Add cancellation, timeout, early-close, idempotent-release, and Lake-disabled compatibility tests at the reader seam in `pkg/external/parquet/reader_runtime_columnar_test.go`, `pkg/external/batch_lifecycle_test.go`, and `pkg/executor/external_runtime_disabled_test.go` (FR-005, FR-008, FR-010, SC-006, SC-007).

### Implementation for User Story 1

- [X] T011 [US1] Implement typed primitive buffers, validity/NULL bitmaps, dictionary-code handling, byte accounting, and explicit materialization in `pkg/external/columnar.go` and `pkg/external/parquet/columnar_vectors.go`, citing `data-model.md` `ColumnVector.physical/logical type`, `ColumnVector.value buffer or dictionary codes`, `ColumnVector.NULL/validity bitmap`, `ColumnVector.row count and byte size`, `ColumnVector.dictionary/page provenance`, and `ColumnVector.ownership/release callback` (FR-002, FR-005).
- [X] T012 [US1] Replace the current per-value `Datum` conversion in the opted-in Arrow path with direct primitive-array-to-vector conversion in `pkg/external/parquet/arrow_decoder.go`, retaining row fallback for unsupported/nested/repeated types and preserving source row order (FR-002, FR-005, FR-008).
- [X] T013 [US1] Preserve typed columnar batches through the Iceberg Parquet reader and batch adapter in `pkg/external/parquet/reader_runtime.go`, `pkg/external/parquet/batch_adapter.go`, and `pkg/external/iceberg/scan_reader.go`; bind every batch to one pinned snapshot/schema and release remote/page resources on EOF, cancellation, retry, or early close (FR-001, FR-005).
- [X] T014 [US1] Add executor-side columnar consumption that requests row materialization only at an explicit compatibility seam in `pkg/executor/external_table.go` and `pkg/executor/external_batch_adapter_test.go`, proving disabled Lake Capability never enters the new path (FR-001, FR-008).
- [X] T015 [US1] Run `go test ./pkg/external/parquet ./pkg/external/iceberg ./pkg/executor -run 'Columnar|Arrow|Batch|Runtime' -count=1` and `go test -race ./pkg/external/parquet ./pkg/external/iceberg ./pkg/external/scan -count=1`; record result hashes, NULL/type equivalence, release counts, and memory limits in `specs/010-parquet-vectorized-columnar/quickstart.md` (FR-010, SC-001, SC-006).

**Checkpoint**: US1 is independently deliverable when typed decode and row fallback are result-equivalent, ownership tests pass, and Lake-disabled/native behavior is unchanged.

---

## Phase 4: User Story 2 - Filter-Column-First and Late Materialization (Priority: P1)

**Goal**: Decode filter columns first, build bounded selections, and read projected payload columns only for retained rows when safe; otherwise preserve all rows through a classified fallback.

**Independent Test**: On a real pinned snapshot with wide payload columns, compare high-selectivity, low-selectivity, and residual-filter results while proving unselected payload rows were not materialized and every index failure retained correctness.

### Tests for User Story 2 (write first and verify red)

- [X] T016 [P] [US2] Add filter-contract tests for SQL three-valued NULL logic, stable row order, selection idempotence, unsupported predicates, cancellation between batches, and discarded-buffer release in `pkg/external/parquet/columnar_filter_test.go` (FR-003, FR-005, FR-010).
- [X] T017 [P] [US2] Add late-materialization and read-plan tests for selective/wide projections, changing selectivity, missing or corrupt Dictionary/Bloom/PageIndex metadata, cost rejection, schema mismatch, delete-file snapshots, and safe complete/batch fallback in `pkg/external/parquet/late_materialization_test.go` and `pkg/external/iceberg/pinned_reader_columnar_test.go` (FR-003, FR-004, FR-005, FR-007, FR-010, SC-001, SC-002).

### Implementation for User Story 2

- [X] T018 [US2] Implement predicate evaluation over typed vectors and ordered selections in `pkg/external/parquet/columnar_filter.go`, retaining SQL NULL semantics and returning an unchanged/uncertain batch for unsupported expressions; cite `data-model.md` `SelectionVector.positions are within [0, RowCount)`, `SelectionVector.positions are strictly increasing`, `SelectionVector.applying a selection twice is idempotent`, and `SelectionVector.batch identity/snapshot binding` (FR-003, FR-005).
- [X] T019 [US2] Implement cost-aware `BuildReadPlan` and staged `Read` in `pkg/external/parquet/read_plan.go` and `pkg/external/parquet/reader_runtime.go`, reusing footer, Dictionary, Bloom, ColumnIndex, OffsetIndex, and `PageManager` proofs while retaining rows whenever metadata is absent, malformed, incompatible, or more expensive than the expected savings; cite `data-model.md` `BatchReadPlan` fields (FR-003, FR-004, FR-007).
- [X] T020 [US2] Wire filter-column-first and delayed projection-column reads through `pkg/external/parquet/reader.go`, `pkg/external/parquet/page_manager.go`, and `pkg/external/parquet/index_reader.go`, emitting selected/materialized row and byte counters and guaranteeing no wide-column materialization for rejected rows (FR-003, FR-004, FR-009, SC-002).
- [ ] T021 [US2] Integrate selections, residual predicates, pinned snapshots, and position/equality delete application in `pkg/external/iceberg/scan_reader.go` and `pkg/executor/external_table.go`, with explicit fallback for unsupported nested/repeated schemas, delete ambiguity, and resource-budget exhaustion (FR-005, FR-008).
- [ ] T022 [US2] Run deterministic and real-snapshot selective/range/residual tests plus focused race tests; capture selected pages, transferred bytes, materialized bytes, fallback reasons, and result hashes in `tests/release-gate/acceptance.sh` and `specs/010-parquet-vectorized-columnar/quickstart.md` (FR-010, SC-001, SC-002, SC-004, SC-006).

**Checkpoint**: US2 is independently deliverable when selective projections reduce measured materialization without data loss, and all optional-index failures fail closed to a safe path with diagnostics.

---

## Phase 5: User Story 3 - Batch Partial Aggregation and Observability (Priority: P2)

**Goal**: Keep supported COUNT, SUM, and simple GROUP BY on typed batches through partial aggregation and publish truthful phase, resource, and fallback diagnostics.

**Independent Test**: On the pinned snapshot, compare full SUM, filtered SUM, GROUP BY, and LIMIT aggregate hashes/rows with the row reference while verifying partial state identity checks and diagnostics for both accepted and fallback paths.

### Tests for User Story 3 (write first and verify red)

- [X] T023 [P] [US3] Add partial aggregate tests for COUNT, SUM, simple GROUP BY, NULL handling, overflow/Decimal fallback, unsupported expressions/types, delete-file ambiguity, merge identity mismatch, and cancellation in `pkg/executor/columnar_batch_agg_test.go` and `pkg/external/scan/columnar_aggregate_test.go` (FR-006, FR-005, FR-010).
- [ ] T024 [P] [US3] Add diagnostics/EXPLAIN tests for batch rows, selected/materialized columns, page/range work, aggregate rows/groups, phase timings, budgets, pinned snapshot association, redaction, and bounded fallback reasons in `pkg/external/scan/diagnostics_test.go`, `pkg/external/diagnostics_test.go`, and `pkg/executor/external_diagnostics_redaction_test.go` (FR-009, FR-010, SC-005).

### Implementation for User Story 3

- [X] T025 [US3] Implement `BatchAggregateState`, aggregate identity validation, classified fallback errors, and snapshot/schema/aggregate-safe merge in `pkg/external/scan/columnar_aggregate.go`, citing `data-model.md` `BatchAggregateState.aggregate expression identity`, `BatchAggregateState.aggregate input column/vector`, `BatchAggregateState.group key vector or hash state`, `BatchAggregateState.NULL and overflow semantics`, `BatchAggregateState.input row count and snapshot identity`, `BatchAggregateState.partial/final phase marker`, and `BatchAggregateState.fallback reason` (FR-005, FR-006).
- [X] T026 [US3] Implement typed COUNT/SUM/simple GROUP BY partial aggregation and final merge in `pkg/executor/columnar_group_agg.go` and `pkg/executor/columnar_batch_agg.go`, preserving TiDB NULL/Decimal semantics and returning a classified fallback rather than partial output for unsupported cases (FR-006, FR-008, SC-003).
- [X] T027 [US3] Wire the aggregate adapter through `pkg/executor/external_table.go` and `pkg/executor/columnar_group_agg.go`, keeping residual/row aggregation as the compatibility path and exposing batch-vs-row phase metrics in EXPLAIN ANALYZE (FR-006, FR-009).
- [X] T028 [US3] Extend scan diagnostic aggregation and redaction in `pkg/external/scan/diagnostics.go`, `pkg/external/diagnostics.go`, and `pkg/executor/external_table.go`, citing `data-model.md` `ScanDiagnosticExtension.batch count and average/max batch rows`, `ScanDiagnosticExtension.typed-vector decode rows/bytes`, `ScanDiagnosticExtension.selected and materialized columns`, `ScanDiagnosticExtension.selection density and late-materialization rows`, `ScanDiagnosticExtension.batch aggregate rows/groups`, `ScanDiagnosticExtension.batch fallback/admission reasons`, and `ScanDiagnosticExtension.phase timings and memory/resource-limit events` (FR-009, SC-005).
- [ ] T029 [US3] Run aggregate equivalence, cancellation, race, and EXPLAIN diagnostics tests and record P50/P95 full SUM, filtered SUM, GROUP BY, and LIMIT results against the row path and Spark baseline in `tests/release-gate/benchmark_columnar.sh` and `specs/010-parquet-vectorized-columnar/quickstart.md` (FR-010, SC-003, SC-004, SC-005, SC-006).

**Checkpoint**: US3 is independently deliverable when supported aggregates remain typed through partial/final merge, unsupported semantics fall back with no partial result, and diagnostics are truthful and redacted.

---

## Phase 6: Polish & Cross-Cutting Concerns

**Purpose**: Prove release-gate behavior, regression bounds, resource safety, and traceability across all stories.

- [ ] T030 [P] Add repeated 100-run cancellation, retry, early-close, memory-budget, and remote-permit leak checks to `tests/release-gate/columnar_resource_safety.sh` and `pkg/external/scan/resource_safety_test.go` (SC-006).
- [ ] T031 [P] Add enabled/disabled Lake Capability release journeys, delete-file snapshots, schema/snapshot mismatch, and object-store failure cases to `tests/release-gate/acceptance.sh` and `tests/release-gate/fixtures/columnar/README.md` (FR-005, FR-008, FR-010, SC-001, SC-007).
- [ ] T032 [P] Add benchmark guardrails that fail when non-beneficial equality/LIMIT/selective-range cases exceed 5% P50 or 10% P95 regression, and when selective projection misses the 50% materialized-byte target without a documented blocker, in `tests/release-gate/benchmark_columnar.sh` (SC-002, SC-004).
- [ ] T033 Run the complete feature validation from repository root: `go test ./pkg/external/... -count=1`, focused race tests, deterministic Parquet tests, `tests/release-gate/run.sh health`, `tests/release-gate/run.sh e2e`, and the three-way before/after/Spark matrix; attach exact commands, hashes, metrics, fallback reasons, and any blocker evidence to the feature Issue and `specs/010-parquet-vectorized-columnar/quickstart.md` (FR-010, SC-001, SC-003, SC-004, SC-005, SC-006, SC-007).
- [ ] T034 Review all changed contracts and diagnostics for source-neutral boundaries, redaction, rollback, and Lake-disabled compatibility, then update `specs/010-parquet-vectorized-columnar/plan.md`, `specs/010-parquet-vectorized-columnar/data-model.md`, `specs/010-parquet-vectorized-columnar/contracts/columnar-scan.md`, and `specs/010-parquet-vectorized-columnar/quickstart.md` with implementation evidence (FR-001, FR-008, FR-009, FR-010).

---

## Dependencies & Execution Order

### Phase Dependencies

- **Phase 1 (Setup)**: No code dependencies; fixture and benchmark helpers can start in parallel.
- **Phase 2 (Foundational)**: Depends on Phase 1 and blocks all story implementation.
- **Phase 3 (US1)**: Depends on Phase 2; is the MVP and provides typed batches to later stories.
- **Phase 4 (US2)**: Depends on Phase 2 and the typed-vector delivery from US1 (T011–T013); can start contract tests in parallel with late US1 implementation.
- **Phase 5 (US3)**: Depends on Phase 2 and the typed vectors from US1; aggregate wiring consumes selections/read plans from US2 when available.
- **Phase 6 (Polish)**: Depends on all enabled story checkpoints.

### User Story Dependencies

- **US1 (P1)**: Starts after Phase 2; no dependency on US2/US3. MVP scope.
- **US2 (P1)**: Starts after Phase 2; implementation depends on US1 typed vector delivery, but tests and plan validation can proceed in parallel.
- **US3 (P2)**: Starts after Phase 2; basic aggregate tests can proceed with US1, while executor integration depends on US2 selections for late-materialized aggregation.

### Within Each User Story

- Write the listed tests first and verify they fail before implementation.
- Implement source-neutral contracts before Parquet/Executor adapters.
- Keep row materialization as an explicit fallback seam.
- Run focused unit and race tests at each checkpoint before cross-story integration.

### Parallel Opportunities

- Phase 1: T001, T002, and T003 can run in parallel.
- Phase 2: T004, T006, and T007 can run in parallel; T005 and T008 follow the red tests.
- US1: T009 and T010 can run in parallel; T011 and T012 can be developed in parallel after T004/T005; T013/T014 follow the vector contract.
- US2: T016 and T017 can run in parallel; T018 and T019 can proceed in parallel after foundational models; T020/T021 integrate them.
- US3: T023 and T024 can run in parallel; T025 and T026 can proceed in parallel after T005/T006; T027/T028 integrate them.
- Polish: T030, T031, and T032 can run in parallel before T033.

## Parallel Example: User Story 1

```bash
# Start the independent red tests together:
Task: "T009 decoder equivalence tests in pkg/external/parquet/columnar_decoder_test.go"
Task: "T010 cancellation and disabled-path tests in pkg/external/parquet/reader_runtime_columnar_test.go and pkg/executor/external_runtime_disabled_test.go"

# After the vector contract is available, implement independent conversion pieces:
Task: "T011 typed primitive buffers in pkg/external/parquet/columnar_vectors.go"
Task: "T012 Arrow primitive-array conversion in pkg/external/parquet/arrow_decoder.go"
```

## Implementation Strategy

### MVP First (User Story 1 Only)

1. Complete Phase 1 setup and Phase 2 foundational contracts.
2. Complete US1 typed decode and ownership/lifecycle tests.
3. Stop and validate result equivalence, disabled-path compatibility, and resource cleanup.
4. Demo the batch decoder before enabling filter-first or aggregate execution.

### Incremental Delivery

1. Add US1 typed batches and explicit materialization.
2. Add US2 filter-column-first and late materialization with conservative fallback.
3. Add US3 partial COUNT/SUM/simple GROUP BY and truthful diagnostics.
4. Run Phase 6 release gate and three-way performance matrix; document blockers instead of claiming unsupported speedups.

### Rollback Strategy

- Keep `Columnar` opt-in and preserve row batches as the default until each slice passes its checkpoint.
- Disable batch admission or individual index/aggregate optimizations by classified reason when budgets, metadata, schema, delete semantics, or cancellation are unsafe.
- Lake Capability disabled must continue to bypass all new code paths.

## Notes

- Every task uses the strict `- [ ] T###` checklist form and includes a concrete repository path.
- `[P]` marks only tasks that can be worked in parallel without incomplete-file dependencies.
- `[US1]`, `[US2]`, and `[US3]` map directly to the user stories in `spec.md`.
- Data-model constraints are cited with `data-model.md` and exact `Entity.field` names in implementing tasks.
