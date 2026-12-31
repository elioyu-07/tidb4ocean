---
description: "Dependency-ordered implementation tasks for bounded parallel External Scan"
---

# Tasks: Bounded Parallel External Scan

**Input**: Design documents from `/specs/002-external-scan-parallel/`

**Prerequisites**: `plan.md`, `spec.md`, `research.md`, `data-model.md`, `contracts/`, `quickstart.md`, and the human-approved requirements checklist.

**Tests**: Included because the constitution requires test-first delivery and the feature spec requires positive, negative, cancellation, cleanup, compatibility and real-environment evidence.

**Organization**: Tasks are grouped by user story. Tests in each story are written first and must be red before the corresponding implementation task is considered complete.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Establish the package and deterministic fixtures without changing production behavior.

- [x] T001 [P] Create `pkg/external/scan/` package skeleton and `pkg/external/scan/BUILD.bazel` with Go/test targets matching repository conventions.
- [x] T002 [P] Add deterministic fake split readers, fake object-store failures and batch helpers in `pkg/external/scan/testutil_test.go`; keep secrets out of fixtures.
- [x] T003 [P] Add focused test commands and package ownership notes to `specs/002-external-scan-parallel/quickstart.md` and repository test documentation.
- [x] T004 [P] Capture the approved checklist commit and feature branch metadata in the PR description for traceability to Spec §FR-001–FR-014.

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Define the connector-neutral model, error vocabulary and resource primitives that every user story depends on.

**⚠️ CRITICAL**: No user story implementation may begin until this phase is complete and its contract tests are green.

### Contract tests first (must be red before implementation)

- [x] T005 [P] Add split validation contract tests in `pkg/external/scan/model_test.go` covering `ScanSplit.contract_version`, `ScanSplit.split_id`, `ScanSplit.source_identity`, `ScanSplit.virtual_object_id`, `ScanSplit.schema_fingerprint`, `ScanSplit.snapshot_id`, `ScanSplit.manifest_list`, `ScanSplit.range`, `ScanSplit.authorization_ref`, and `ScanSplit.result_owner` constraints from `data-model.md`.
- [x] T006 [P] Add typed-range tests in `pkg/external/scan/model_test.go` for `SplitRange.file`, `SplitRange.row_group`, `SplitRange.byte_range`, V1 file-only execution, and fail-closed rejection of unknown/future ranges.
- [x] T007 [P] Add `ScanController` state-transition and terminal-state tests in `pkg/external/scan/controller_test.go` for `planned`, `running`, `draining`, `succeeded`, `failed` and `cancelled` states from `data-model.md: ScanController.state`.
- [x] T008 [P] Add query/instance budget tests in `pkg/external/scan/budget_test.go` for `ResourceBudget.query`, `ResourceBudget.instance`, smaller-capacity admission, idempotent release and cancellation-safe acquisition.
- [x] T009 [P] Add split-attempt tests in `pkg/external/scan/retry_test.go` for `SplitAttempt.state`, `SplitAttempt.first_batch_delivered`, bounded attempts and classified transient/permanent errors.

### Foundational implementation

- [x] T010 Implement `ScanSplit`, `SplitRange`, `PinnedSnapshotContext`, `ExternalBatch`, `ScanController` state and `SplitAttempt` types in `pkg/external/scan/model.go`, citing every field and transition in `data-model.md` (`ScanSplit.*`, `PinnedSnapshotContext.*`, `ExternalBatch.*`, `ScanController.state`, `SplitAttempt.*`).
- [x] T011 Implement split identity/context/range validation and versioned serialization in `pkg/external/scan/model.go`, preserving `ScanSplit.split_id`, `ScanSplit.snapshot_id`, `ScanSplit.schema_fingerprint`, `ScanSplit.authorization_ref`, and `ScanSplit.result_owner` fail-closed rules.
- [x] T012 Implement query and Lake-instance permit accounting in `pkg/external/scan/budget.go`, including `ResourceBudget.query`, `ResourceBudget.instance`, reader/memory/queue/remote-request dimensions, context cancellation and idempotent release.
- [x] T013 Implement connector-neutral error classes and transient retry classification in `pkg/external/scan/errors.go`, mapping cancellation, mismatch, authorization, schema, Snapshot, permanent, transient and resource-limit outcomes.
- [x] T014 Add the controller/reader adapter interfaces in `pkg/external/scan/controller.go` and `pkg/external/external.go` without breaking existing `BatchReader`, `TableProvider` or `PinnedTableProvider` callers; document compatibility with Spec §FR-011–FR-013.
- [x] T015 Run `go test ./pkg/external/scan -count=1` and record the red-to-green foundational evidence in the PR before starting user-story implementation.

**Checkpoint**: Model, contracts, errors and two-level budget primitives are stable; user stories can proceed in dependency order.

---

## Phase 3: User Story 1 — Run an interactive Hybrid Query with bounded parallel scan (Priority: P1) 🎯 MVP

**Goal**: Scan multiple Iceberg-selected files concurrently inside one Lake TiDB instance while preserving row correctness, single-unit efficiency, unordered delivery and Native compatibility.

**Independent Test**: A deterministic multi-file Iceberg table queried through the Catalog-native path returns the same rows as a single-reader reference, uses more than one reader within limits, does not add parallel work for one file, and leaves Native behavior unchanged when Lake Capability is disabled.

### Tests for User Story 1 (write first; must fail before implementation)

- [x] T016 [P] [US1] Add controller contract tests in `pkg/external/scan/controller_test.go` for zero, one and many file `ScanSplit`s, concurrent completion and identical result sets (Spec §US1/AC1–AC2).
- [x] T017 [P] [US1] Add unordered-delivery tests in `pkg/external/scan/controller_test.go` proving no global reorder buffer and no stable row-order promise without `ORDER BY` (Spec §FR-014; `ScanController` state/ownership in `data-model.md`).
- [x] T018 [P] [US1] Add executor integration tests in `pkg/executor/external_table_test.go` for a multi-file fake provider, one-file fast path and Lake-disabled Native regression (Spec §US1/AC1–AC3).

### Implementation for User Story 1

- [x] T019 [US1] Implement the query-local scheduler and bounded worker lifecycle in `pkg/external/scan/controller.go`, using `ScanController.state`, `ScanSplit.split_id`, `ScanSplit.range` and `ExternalBatch` ownership rules from `data-model.md`.
- [x] T020 [US1] Implement completion-order batch delivery and queue ownership in `pkg/external/scan/controller.go`; do not sort batches and preserve `ExternalBatch` split/Snapshot tags.
- [x] T021 [US1] Adapt Iceberg manifest planning in `pkg/external/iceberg/catalog.go` and `pkg/external/iceberg/manifest_avro.go` to emit deterministic file-level `ScanSplit.range=file` values with stable `ScanSplit.split_id` and the pinned `PinnedSnapshotContext.snapshot_id`.
- [x] T022 [US1] Add single-split fast-path and controller integration in `pkg/executor/external_table.go`, preserving the existing direct reader behavior when only one eligible split exists.
- [x] T023 [US1] Add multi-split controller integration in `pkg/executor/external_table.go` and `pkg/executor/builder.go`, passing the immutable `ExternalObjectContext` without a second Catalog lookup.
- [x] T024 [US1] Run the independent US1 tests and the deterministic quickstart scenario; record rows, files, concurrency and resource evidence in PR #37 before moving to later stories.

**Checkpoint**: US1 is independently demonstrable as the V1 MVP.

---

## Phase 4: User Story 2 — Preserve one Snapshot across all scan units (Priority: P1)

**Goal**: Every split uses the same statement-start Catalog identity, schema and Pinned Snapshot; mismatch fails before data emission.

**Independent Test**: Change the remote Snapshot while splits are active and prove the statement remains on the original Snapshot; inject identity/schema/Snapshot mismatch and prove fail-closed behavior.

### Tests for User Story 2 (write first; must fail before implementation)

- [x] T025 [P] [US2] Add one-Snapshot multi-split tests in `pkg/external/iceberg/pinned_reader_test.go` and `pkg/external/scan/controller_test.go` asserting `PinnedSnapshotContext.snapshot_id` is identical for every split.
- [x] T026 [P] [US2] Add context/identity/schema mismatch tests in `pkg/external/catalog_context_test.go`, `pkg/external/catalog_reader_context_test.go` and `pkg/external/scan/model_test.go`, citing `ScanSplit.source_identity`, `ScanSplit.virtual_object_id`, `ScanSplit.schema_fingerprint` and `ScanSplit.snapshot_id`.
- [x] T027 [P] [US2] Add remote-Snapshot-change integration coverage in `pkg/executor/external_table_context_test.go` proving workers do not reload a newer Catalog snapshot.

### Implementation for User Story 2

- [x] T028 [US2] Thread `PinnedSnapshotContext` through every controller attempt in `pkg/external/scan/controller.go` and reject any `ScanSplit.snapshot_id`, schema or identity mismatch before reader open.
- [x] T029 [US2] Update `pkg/external/iceberg/catalog.go` and `pkg/external/iceberg/manifest_avro.go` to preserve manifest-list and schema fingerprints on every generated split; never refresh Catalog metadata during `Open`/`Next`.
- [x] T030 [US2] Update `pkg/executor/builder.go` and `pkg/executor/external_table.go` to restore and validate the exact `ExternalObjectContext` and authorization binding before creating the controller.
- [x] T031 [US2] Run US2 mismatch and snapshot-change tests plus `go test ./pkg/external/iceberg ./pkg/executor -run 'External|Iceberg|Snapshot|Context' -count=1` and attach evidence.

**Checkpoint**: Snapshot consistency and fail-closed identity semantics are independently proven.

---

## Phase 5: User Story 3 — Keep parallel work bounded (Priority: P1)

**Goal**: Query-level and Lake-instance-level budgets bound readers, queues, memory and remote requests under concurrent Lake queries and downstream backpressure.

**Independent Test**: Run slow readers, blocked consumers and concurrent queries; prove no configured dimension exceeds either query budget or aggregate Lake-instance hard cap.

### Tests for User Story 3 (write first; must fail before implementation)

- [x] T032 [P] [US3] Add query-budget tests in `pkg/external/scan/budget_test.go` for max readers, queued batches, bytes in flight, remote requests and scan deadline (Spec §FR-004; `ResourceBudget.query`).
- [x] T033 [P] [US3] Add concurrent-instance-budget tests in `pkg/external/scan/budget_test.go` for multiple Lake queries and `ResourceBudget.instance` aggregate hard caps.
- [x] T034 [P] [US3] Add backpressure tests in `pkg/external/scan/controller_test.go` for a blocked downstream consumer and bounded queue/memory permits (Spec §US3/AC2; `ExternalBatch` ownership).
- [x] T035 [P] [US3] Add object-store throttle/resource-limit tests in `pkg/external/parquet/reader_test.go` and `pkg/external/scan/controller_test.go` for classified backoff/failure without Native impact.

### Implementation for User Story 3

- [x] T036 [US3] Integrate `ResourceBudget.query` and `ResourceBudget.instance` acquisition/release with controller admission and worker lifecycle in `pkg/external/scan/budget.go` and `pkg/external/scan/controller.go`.
- [x] T037 [US3] Add queue byte accounting and downstream backpressure in `pkg/external/scan/controller.go`, releasing `ExternalBatch` permits exactly once after consume or terminal cleanup.
- [x] T038 [US3] Implement canonical scan configuration and safe defaults in `pkg/external/scan/config.go`; wire query-level overrides from `SessionVars` through `pkg/executor/external_table.go` and inject the Lake-instance hard cap from the Lake process configuration, documenting the exact cap names in `specs/002-external-scan-parallel/quickstart.md` (no alternate configuration seam).
- [x] T039 [US3] Ensure object-store request permits and Parquet range reads in `pkg/external/parquet/reader.go` honor controller cancellation and resource limits.
- [x] T040 [US3] Run US3 tests under blocked-consumer, slow-reader and concurrent-query scenarios; record peak reader, queue, memory and request counts.

**Checkpoint**: Aggregate Lake resource behavior is bounded and observable without changing Native instance behavior.

---

## Phase 6: User Story 4 — Cancel and retry without corrupting results (Priority: P1)

**Goal**: Cancellation is prompt and transient failures retry only before first delivery; all later failures are classified and fail closed without duplicate rows.

**Independent Test**: Cancel during planning/open/read/backpressure/delivery and inject pre-first-batch and post-delivery failures; prove cleanup and no partial success.

### Tests for User Story 4 (write first; must fail before implementation)

- [x] T041 [P] [US4] Add cancellation tests in `pkg/external/scan/controller_test.go` for planning, admission, reader open, reading, blocked delivery and remote request phases (Spec §US4/AC1). Evidence: `TestParallelControllerCancellationCoversPlanningAdmissionOpenReadDeliveryAndRemoteRequest` plus race test pass.
- [x] T042 [P] [US4] Add pre-first-batch retry tests in `pkg/external/scan/retry_test.go` for transient errors, bounded attempts and same `ScanSplit.snapshot_id` (Spec §FR-007; `SplitAttempt.first_batch_delivered`).
- [x] T043 [P] [US4] Add post-delivery failure tests in `pkg/external/scan/controller_test.go` proving the statement fails closed and does not replay a split after `ExternalBatch` ownership transfer.
- [x] T044 [P] [US4] Add permanent/authorization/credential/schema/Snapshot failure tests in `pkg/external/scan/errors_test.go` and `pkg/external/parquet/reader_test.go` for classified terminal errors and cleanup.

### Implementation for User Story 4

- [x] T045 [US4] Implement context propagation, sibling cancellation and idempotent close in `pkg/external/scan/controller.go`, `pkg/external/scan/budget.go` and `pkg/external/parquet/reader.go`.
- [x] T046 [US4] Implement `SplitAttempt.state`, `SplitAttempt.first_batch_delivered`, bounded retry and terminal transition logic in `pkg/external/scan/retry.go` and `pkg/external/scan/controller.go`.
- [x] T047 [US4] Enforce fail-closed statement state after post-delivery reader error in `pkg/external/scan/controller.go` and `pkg/executor/external_table.go`; never return a partial success.
- [x] T048 [US4] Add transient object-store classification and retry instrumentation in `pkg/external/parquet/reader.go` and `pkg/external/external.go` without logging credentials.
- [x] T049 [US4] Run US4 fault tests and verify every opened reader, queue slot, memory token and remote permit is released on all terminal paths.

**Checkpoint**: Reliability semantics are independently proven and no duplicate/partial result path remains.

---

## Phase 7: User Story 5 — Explain parallel scan cost and behavior (Priority: P1)

**Goal**: EXPLAIN ANALYZE and runtime metrics expose common scan facts, limits and failures without credentials or false parallel claims.

**Independent Test**: Explain one-split, multi-split, retry and cancellation queries and compare diagnostics with controller events and final state.

### Tests for User Story 5 (write first; must fail before implementation)

- [x] T050 [P] [US5] Add `ScanDiagnostic` redaction/completeness tests in `pkg/external/scan/diagnostics_test.go` covering `ScanDiagnostic.source_identity`, `snapshot`, `selected_files`, `read_files`, `split_count`, `active_work`, `queued_work`, `rows`, `bytes`, `concurrency`, `retries`, `cancellation`, `backpressure`, `resource_limit_events`, `phase_timings` and `final_state` constraints.
- [x] T051 [P] [US5] Add executor runtime-stat tests in `pkg/executor/external_table_test.go` for one-split no-parallel claim, multi-split concurrency, retry, cancellation and classified failure output (Spec §US5/AC1–AC3).
- [x] T052 [P] [US5] Add metrics snapshot tests in `pkg/external/external_test.go` proving credentials, tokens, signed URLs and authorization headers never enter `ScanMetrics` or runtime diagnostics.

### Implementation for User Story 5

- [x] T053 [US5] Implement `ScanDiagnostic` aggregation and redaction in `pkg/external/scan/diagnostics.go`, citing every field in `data-model.md: ScanDiagnostic.*`.
- [x] T054 [US5] Map controller/split counters and phase timings into `external.ScanMetrics`, `ScanRuntimeStats` and existing runtime-stat groups in `pkg/external/external.go` and `pkg/executor/external_table.go`.
- [x] T055 [US5] Extend EXPLAIN/InfoSchema rendering in `pkg/executor/infoschema_reader.go` and relevant explain code to expose source, Snapshot, files, rows, bytes, concurrency, retries, cancellation and resource events without secrets.
- [x] T056 [US5] Run US5 diagnostics tests and attach explain/runtime evidence for one-split, many-split, retry and cancellation journeys.

**Checkpoint**: Operators can explain bounded scan behavior and failure state without connector internals or secrets.

---

## Phase 8: Polish & Cross-Cutting Concerns

**Purpose**: Complete evidence, compatibility, documentation and release gates after all stories are green.

- [x] T057 [P] Update `docs/design/2026-12-24-catalog-native-iceberg-architecture.md`, `GLOSSARY.md` and the North Star links to reference the versioned ScanSplit/controller boundary without reintroducing per-table DDL.
- [x] T058 [P] Add focused Bazel targets and CI commands for `pkg/external/scan`, Iceberg, Parquet and executor contract tests in the relevant `BUILD.bazel` and workflow files.
- [x] T059 [P] Add real-environment setup and redacted evidence commands to `specs/002-external-scan-parallel/quickstart.md` and GitHub Issue #21.
- [x] T060 Run `$speckit-analyze` after tasks generation, resolve every finding in the owning artifact, and record the read-only analysis report in the PR.
- [x] T061 Run the full deterministic suite, Native regression suite and real Catalog/S3 acceptance journey; repeat the same V1 benchmark configuration against the single-reader reference, record throughput/latency deltas and exact limits/peak usage, and attach results to PR #37. Evidence: PR #37 / Issue #21 comments dated 2026-12-25; 20,000-row/160-split table, parallel median 1.74s vs single-reader 3.32s (47.6% lower latency), bounded concurrency=2, selected/read files=160, active/queued work drained to zero, and release gate 8/8 passed.
- [x] T062 Run `$speckit-converge` after implementation to append any remaining spec/plan/task gaps, then obtain code review and product acceptance before closing the feature.

**Checkpoint**: All requirements, implementation evidence, review and real-environment release gates are complete; only then may the feature be declared done.

---

## Dependencies & Execution Order

### Phase Dependencies

- **Phase 1 Setup**: no code dependencies; T001–T004 can run in parallel.
- **Phase 2 Foundational**: depends on setup; T005–T009 are parallel red tests, then T010–T014 implement the shared contract; T015 is the gate.
- **Phase 3 US1**: depends on Phase 2 and is the MVP. T016–T018 are parallel red tests; implementation follows in T019–T023.
- **Phase 4 US2**: depends on US1 controller integration because it validates the same controller with pinned context; its contract tests can be prepared in parallel.
- **Phase 5 US3**: depends on foundational budgets and US1 controller; budget tests can be prepared in parallel with US2.
- **Phase 6 US4**: depends on US1 controller and US3 permit lifecycle; fault tests can be prepared in parallel with US2/US3.
- **Phase 7 US5**: depends on US1–US4 event sources; diagnostic tests can be prepared while US4 is implemented.
- **Phase 8 Polish**: depends on all desired stories and the analyze report; converge is required after implementation.

### User Story Dependencies

- **US1 (P1/MVP)**: Phase 2 only.
- **US2 (P1)**: US1 controller + existing pinned-context seams.
- **US3 (P1)**: Phase 2 budget primitives + US1 controller.
- **US4 (P1)**: US1 controller + US3 permit lifecycle.
- **US5 (P1)**: US1–US4 metrics/events.

### Parallel Opportunities

- T001–T004 and T005–T009 can run in parallel because they touch separate files.
- T016–T018, T025–T027, T032–T035, T041–T044 and T050–T052 are parallel red-test groups.
- After Phase 2, one developer can own US1 while another prepares US2 contract tests and another prepares US3 budget tests; implementation merges in dependency order.
- Documentation/CI tasks T057–T059 are parallel after contracts stabilize.

## Parallel Example: User Story 1

```bash
# Write the red tests in parallel first:
Task: "T016 controller many-file result/reference tests in pkg/external/scan/controller_test.go"
Task: "T017 unordered completion-order tests in pkg/external/scan/controller_test.go"
Task: "T018 executor multi-file and Native-disabled tests in pkg/executor/external_table_test.go"

# Then implement in dependency order:
Task: "T019/T020 controller scheduler and delivery in pkg/external/scan/controller.go"
Task: "T021 Iceberg file-level ScanSplit generation"
Task: "T022/T023 executor integration"
```

## Implementation Strategy

### MVP First (User Story 1 Only)

1. Complete Setup and Foundational phases.
2. Implement US1 file-level bounded controller and Iceberg/Parquet hand-off.
3. Stop and validate US1 against deterministic multi-file and Native-disabled journeys.
4. Do not start P3/P4 MPP work; open a follow-up feature spec only after the V1 gate.

### Incremental Delivery

1. US1 proves bounded file-level parallel scan.
2. US2 proves immutable Snapshot/context ownership.
3. US3 proves query and instance resource isolation.
4. US4 proves cancellation/retry/no-partial-result semantics.
5. US5 proves explainability and redaction.
6. Polish runs analyze/converge and real-environment release gates.

### Notes

- Every task is a markdown checkbox with a sequential ID; story tasks carry `[USn]` and parallel tasks carry `[P]`.
- Tests must be red before the implementation task and must assert public behavior, not private call order.
- GitHub Issues are created only after tasks and `$speckit-analyze` are approved; PR #25 is the historical design review; PR #37 is the active implementation/release surface.

## Phase 9: Convergence

The first implementation pass delivered the diagnostics slice, but convergence found
remaining gaps against the approved contracts. These tasks are intentionally
append-only and must be completed before the feature can be declared converged.

- [x] T063 [US4] Add a `SplitAttempt` state machine to `pkg/external/scan/controller.go` and `pkg/external/scan/retry.go` so explicitly transient errors retry only before the first batch is delivered, with bounded attempts, same Snapshot, and post-delivery fail-closed semantics per FR-007/FR-009 (missing).
- [x] T064 [US3] Acquire and release `ResourceBytes` and `ResourceRemoteRequests` permits around batch ownership and object-store reads in `pkg/external/scan/controller.go` and `pkg/external/parquet/reader.go`; record classified backpressure/resource-limit events and prove cleanup under cancellation per FR-004/FR-005/FR-006 (partial).
- [x] T065 [US5] Make `DiagnosticRecorder` consume controller batch/file/row counters and preserve the terminal diagnostic after EOF or `Close`; update `pkg/external/external.go` and `pkg/executor/external_table.go` so final runtime stats are published after the reader is detached, per FR-010 and US5/AC1–AC3 (partial).
- [x] T066 [US5] Extend the redacted EXPLAIN/InfoSchema diagnostics surface to include source identity, pinned Snapshot, split/read counts, concurrency, retries, cancellation, resource events, and final state without credentials; add executor and infoschema regression tests per FR-010/VI (missing).
- [x] T067 [US4] Replace the legacy partial-result expectation in `pkg/executor/external_table_test.go` with a fail-closed assertion and add a post-delivery failure journey proving no partial success or split replay per FR-008/FR-009 and US4/AC5 (contradicts).

## Phase 10: Convergence — Catalog-native release-gate harness

- [x] T068 [P] Migrate `tests/release-gate/check-failures.sh` from legacy per-table DDL to Catalog-qualified SQL failure journeys (missing catalog, missing namespace/table, and unsupported provider with cleanup), preserving classified fail-closed assertions and V1 Catalog-native boundaries per FR-008/FR-010 and Constitution VI (contradicts). Evidence: `bash -n`, standalone checker, focused/race suites, and final-image `tests/release-gate/run.sh e2e` all passed on 2026-12-25.

## Ledger Reconciliation (2026-12-25)

The implementation/evidence review verified the checked tasks against the current code, focused/race tests, PR #37 comments, and the real Catalog/S3 gate. T002/T007/T009 test helpers are implemented in `parallel_controller_test.go` rather than the originally named files; this is a path drift, not an unimplemented behavior.

All implementation and evidence tasks are now checked after the ledger reconciliation; remaining closure gates are human review/product acceptance and PR merge.
## Manual closure (2026-12-31)

The implementation/evidence ledger was already complete. The remaining human-review/product-acceptance/merge note is closed under the project owner's explicit manual-closure instruction in thread message `746115d807e579b93caf11e6b75674ca`; no new implementation gap was found.
