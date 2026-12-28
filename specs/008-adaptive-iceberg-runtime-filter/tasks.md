---

description: "Task list for Trino-aligned adaptive Iceberg runtime filtering"
---

# Tasks: Adaptive Iceberg Runtime Filtering

**Input**: Design documents from `/specs/008-adaptive-iceberg-runtime-filter/`

**Prerequisites**: `plan.md`, `spec.md`, `research.md`, `data-model.md`,
`contracts/dynamic-filter.md`, and `quickstart.md`

**Tests**: Required by the project constitution and the feature specification;
write each contract/unit test first and observe it fail before implementation.

**Scope guard**: Tasks modify the source-neutral external filtering seam and the
Iceberg/Parquet scan path only. Do not change generic TiKV/TiDB optimizer rules,
Join algorithm selection, index behavior, or Native-disabled behavior.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Freeze the Trino reference and establish the reproducible fixture
matrix before implementation.

- [X] T001 Record the Trino Dynamic Filtering URLs, threshold semantics, supported scope, and non-goals in `specs/008-adaptive-iceberg-runtime-filter/research.md` and link them from `spec.md`.
- [X] T002 [P] Add the exact/range/spread-key SQL matrix and expected diagnostics fields to `specs/008-adaptive-iceberg-runtime-filter/quickstart.md`.
- [X] T003 [P] Inventory the existing `join_key_collection` capabilities, fallback reasons, pinned snapshot validation, manifest bounds, and Parquet row-group pruning seams in `pkg/external/capabilities.go`, `pkg/external/join_keys.go`, `pkg/external/iceberg/scan_reader.go`, and `pkg/external/parquet/reader_runtime.go`.

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Define and test the source-neutral domain contract before connector
or executor changes.

- [ ] T004 [P] Add failing contract tests for exact-domain limits, count/size transition, range limits, separate collection modes, identity mismatch, cancellation, timeout, and residual safety in `pkg/external/dynamic_filter_test.go` based on `contracts/dynamic-filter.md`.
- [X] T005 [P] Add failing data-model validation tests for `DynamicFilterBudget.max_distinct_values`, `max_serialized_bytes`, `max_range_rows`, `max_ranges`, `max_summary_bytes`, and `wait_timeout` in `pkg/external/dynamic_filter_test.go` citing `data-model.md §DynamicFilterBudget`.
- [X] T006 [P] Add failing diagnostics tests proving raw key values, credentials, signed URLs, SQL text, and object-store secrets are excluded while collection mode, duration, completion, candidates, processed/skipped splits, row groups, rows, bytes, and fallback reason are retained in `pkg/external/scan/diagnostics_test.go` citing `data-model.md §DynamicFilterDiagnostics`.
- [X] T007 Implement source-neutral `DynamicFilterDomain`, `DynamicFilterBudget`, `DynamicFilterDecision`, and `DynamicFilterDiagnostics` in `pkg/external/dynamic_filter.go`, including all constrained fields from `data-model.md §DynamicFilterBudget`, `§DynamicFilterDomain`, and `§DynamicFilterDecision`.
- [X] T008 Extend `pkg/external/capabilities.go`, `pkg/external/reader_runtime.go`, and `pkg/external/scan/diagnostics.go` with adaptive-domain capability negotiation, split/row-group acceptance flags, classified fallback reasons, and redacted diagnostics while preserving the existing exact `join_key_collection` adapter.
- [ ] T009 Run the foundational contract slice and record the red-to-green result in `specs/008-adaptive-iceberg-runtime-filter/evidence/foundation.md`.

**Checkpoint**: The source-neutral exact→range state machine, limits, identity,
residual, timeout, cancellation, and diagnostics contracts are green before
connector work begins.

## Phase 3: User Story 1 - Selective hybrid Join prunes Iceberg work (Priority: P1) 🎯 MVP

**Goal**: Preserve the existing exact key path and add Trino-style min/max range
fallback that prunes Iceberg splits and/or row groups without changing results.

**Independent Test**: Run exact 10K-key, contiguous over-limit, and complete-read
reference queries on the same snapshot; compare result hashes, files, bytes, and
split/row-group diagnostics.

### Tests for User Story 1 (write first)

- [X] T010 [P] [US1] Add failing exact-domain compatibility tests for the existing 50K/4MiB behavior, sorted deduplication, NULL exclusion, and pinned identity in `pkg/external/dynamic_filter_test.go` and `pkg/external/join_keys_test.go`.
- [X] T011 [P] [US1] Add failing range-transition tests for crossing either distinct-count or serialized-size limit, bounded min/max collection, adjacent-range compaction, and no unbounded payload in `pkg/external/dynamic_filter_test.go` citing `data-model.md §DynamicFilterDomain`.
- [X] T012 [P] [US1] Add failing Iceberg manifest pruning tests for exact domains and range domains across partition specs, file lower/upper bounds, missing metrics, and snapshot identity in `pkg/external/iceberg/dynamic_filter_test.go` and `pkg/external/iceberg/manifest_avro_test.go`.
- [ ] T013 [P] [US1] Add failing Parquet row-group tests for exact/range candidate pruning, unsupported/unorderable types, malformed statistics, and residual retention in `pkg/external/parquet/reader_test.go`.
- [ ] T014 [P] [US1] Add failing external-reader tests proving split-enumeration acceptance and row-group acceptance are recorded independently in `pkg/external/reader_runtime_test.go` and `pkg/external/scan/diagnostics_test.go`.

### Implementation for User Story 1

- [X] T015 [US1] Implement exact-domain and min/max-range collection transitions in `pkg/external/dynamic_filter.go`, keeping `DynamicFilterBudget.max_distinct_values`, `max_serialized_bytes`, `max_range_rows`, and `max_ranges` bounded as defined in `data-model.md §DynamicFilterBudget`.
- [X] T016 [US1] Add an adaptive-domain compatibility adapter around `JoinKeySet` in `pkg/external/join_keys.go` and `pkg/external/capabilities.go` so existing exact requests remain valid while range requests use the new contract.
- [X] T017 [US1] Translate exact/range domains to Iceberg manifest partition/file candidate pruning in `pkg/external/iceberg/provider.go` and `pkg/external/iceberg/scan_reader.go`, retaining candidates whenever bounds or partition-spec identity are unknown.
- [X] T018 [US1] Apply the accepted exact/range domain to Parquet row-group statistics in `pkg/external/parquet/reader_runtime.go`, retaining residual Join evaluation and never treating unknown statistics as exclusion proof.
- [X] T019 [US1] Thread adaptive domain installation through the existing external reader seam in `pkg/executor/external_table.go` and `pkg/executor/join/hash_join_v2.go` without changing Join algorithm selection or generic planner behavior.
- [X] T020 [US1] Run the deterministic US1 suite and record exact-domain, range-domain, complete-read hashes, files/bytes, split/row-group counters, and fallback reasons in `specs/008-adaptive-iceberg-runtime-filter/evidence/us1-adaptive-pruning.md`.

**Checkpoint**: US1 is independently demonstrable: exact behavior is preserved,
contiguous over-limit keys can use bounded ranges, spread keys remain safe, and
Iceberg files/row groups are pruned only when proven.

## Phase 4: User Story 2 - Large or unselective key sets degrade safely (Priority: P1)

**Goal**: Match Trino's bounded collection behavior for pre/post-partition modes,
wait timeout, low-selectivity ranges, unsupported types, and cancellation.

**Independent Test**: Cross each exact/range/summary/wait budget with clustered,
spread, low-selectivity, unsupported, and late-filter inputs; verify no unbounded
payload, no false-negative pruning, and complete-read-equivalent results.

### Tests for User Story 2 (write first)

- [X] T021 [P] [US2] Add failing tests for separate pre-partitioned and post-partitioned limits and mode-specific fallback reasons in `pkg/external/dynamic_filter_test.go` citing `data-model.md §DynamicFilterBudget.mode`.
- [ ] T022 [P] [US2] Add failing tests for range-too-broad/ineffective, low-selectivity, unorderable type, malformed statistics, delete-content, unsupported-version, and identity-mismatch fallback in `pkg/external/iceberg/dynamic_filter_test.go`.
- [ ] T023 [P] [US2] Add failing timeout and late-filter tests proving only not-started splits can consume a late domain and already-started work remains semantically valid in `pkg/external/reader_runtime_test.go` and `pkg/external/scan/parallel_controller_test.go`.
- [ ] T024 [P] [US2] Add failing cancellation/resource tests proving domain buffers, permits, split readers, and object-store requests release on timeout, cancellation, and connector failure in `pkg/external/scan/parallel_controller_test.go` and `pkg/executor/external_table_test.go`.

### Implementation for User Story 2

- [X] T025 [US2] Implement mode-specific collection budgets, range-row limits, usefulness checks, timeout state, and classified fallback in `pkg/external/dynamic_filter.go` and `pkg/external/capabilities.go`.
- [ ] T026 [US2] Implement bounded filter readiness and late-filter handling in `pkg/external/reader_runtime.go` and `pkg/external/scan/parallel_controller.go`, applying domains only to not-started splits and preserving conservative reads on timeout.
- [ ] T027 [US2] Ensure Iceberg provider rejects unsupported delete/version/schema/spec content before batch delivery and retains candidates for missing/contradictory bounds in `pkg/external/iceberg/provider.go` and `pkg/external/iceberg/scan_reader.go`.
- [ ] T028 [US2] Ensure Parquet range/summary candidate checks are monotonic and fail-closed for unsupported or malformed statistics in `pkg/external/parquet/reader_runtime.go`.
- [ ] T029 [US2] Run the deterministic US2 suite and record threshold crossings, memory/request bounds, timeout, cancellation, fallback, and result-equivalence evidence in `specs/008-adaptive-iceberg-runtime-filter/evidence/us2-safety.md`.

**Checkpoint**: US2 is independently demonstrable: every bounded/unsupported/
late/cancelled case either safely prunes candidates or falls back without partial
or incorrect results.

## Phase 5: User Story 3 - Runtime filter decisions are observable and snapshot-safe (Priority: P2)

**Goal**: Make the Trino-style collection and application lifecycle explainable,
redacted, and pinned to one Iceberg snapshot.

**Independent Test**: Inspect EXPLAIN/runtime diagnostics for each representation,
transition, completion/timeout, split/row-group application, and snapshot identity;
verify no secrets/raw keys and no cross-snapshot reuse.

### Tests for User Story 3 (write first)

- [ ] T030 [P] [US3] Add failing diagnostics tests for representation, collection mode, transition reason, collection duration, completion/timeout, split/row-group counters, rows/bytes, snapshot identity, and fallback reason in `pkg/external/scan/diagnostics_test.go`.
- [ ] T031 [P] [US3] Add failing EXPLAIN tests for exact, range, summary/unknown, split-only, row-group-only, and full-scan fallback states in `pkg/planner/core/explain_join_test.go` without importing Iceberg packages.
- [ ] T032 [P] [US3] Add failing snapshot/schema/spec rollover and alias tests proving a filter cannot be reused across pinned identities in `pkg/external/catalog_context_test.go`, `pkg/external/iceberg/catalog_statement_resolver_test.go`, and `pkg/external/scan/model_test.go`.

### Implementation for User Story 3

- [X] T033 [US3] Emit redacted dynamic-filter diagnostics from `pkg/external/reader_runtime.go` and `pkg/external/scan/diagnostics.go`, including `DynamicFilterDiagnostics` fields from `data-model.md §DynamicFilterDiagnostics`.
- [ ] T034 [US3] Thread `PinnedSnapshotIdentity` fields and filter readiness state through `pkg/external/catalog_context.go`, `pkg/external/iceberg/catalog_statement_resolver.go`, and `pkg/external/scan/model.go`, citing `data-model.md §PinnedSnapshotIdentity`.
- [ ] T035 [US3] Render representation, transition/fallback, completion, split/row-group application, and source rows/bytes in `pkg/planner/core/explain.go` through the existing source-neutral diagnostics seam only.
- [ ] T036 [US3] Run the deterministic US3 suite and record redaction, explain stability, snapshot pinning, and cancellation evidence in `specs/008-adaptive-iceberg-runtime-filter/evidence/us3-observability.md`.

**Checkpoint**: US3 is independently demonstrable: operators can explain every
filter decision without secrets, and one query cannot mix snapshots or schemas.

## Phase 6: Polish, Real Acceptance, Analyze, and Converge

**Purpose**: Validate the full matrix in the real environment and close only
when Spec-Kit gates are satisfied.

- [ ] T037 [P] Run the quickstart deterministic commands and focused dependency checks; record exact commands/results in `specs/008-adaptive-iceberg-runtime-filter/evidence/acceptance.md`.
- [ ] T038 Run the real Catalog/MinIO/Lake matrix from `quickstart.md` with exact 10K keys, contiguous >50K keys, spread >50K keys, timeout, cancellation, and complete-read references; record result hashes, selected/read files, row groups, rows/bytes, and collection diagnostics in `specs/008-adaptive-iceberg-runtime-filter/evidence/performance.md`.
- [ ] T039 [P] Run the focused race suite for `pkg/external/...`, `pkg/external/iceberg/...`, `pkg/external/parquet/...`, `pkg/external/scan/...`, and relevant executor packages; record failures separately from known repository baselines.
- [ ] T040 Run Spec-Kit Analyze against `spec.md`, `plan.md`, `tasks.md`, `contracts/`, and `data-model.md`; fix every finding in its owning artifact before implementation closure.
- [ ] T041 Run Spec-Kit Converge, append only traceable remaining tasks, refresh review context, and obtain code review/product acceptance before declaring the feature complete.

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No implementation dependency; freezes the Trino reference and workload matrix.
- **Foundational (Phase 2)**: Depends on Setup; blocks all user-story implementation.
- **US1 (Phase 3)**: Depends on Foundational; MVP exact→range pruning.
- **US2 (Phase 4)**: Depends on US1 domain types; hardens limits, timeout, fallback, and cleanup.
- **US3 (Phase 5)**: Depends on US1/US2 decision and diagnostics fields; can begin diagnostics tests after the foundational contract is stable.
- **Polish (Phase 6)**: Depends on all desired user stories and runs Analyze before Converge.

### User Story Dependencies

- **US1 (P1)**: Foundational only; MVP.
- **US2 (P1)**: US1 domain transition and connector pruning are required before safety hardening.
- **US3 (P2)**: Uses the decision/diagnostic structures from US1 and US2; no new pruning semantics.

### Parallel Opportunities

- T004–T006 can run in parallel because they touch separate contract/diagnostic test files.
- T010–T014 can run in parallel before US1 implementation.
- T021–T024 can run in parallel before US2 implementation.
- T030–T032 can run in parallel before US3 implementation.
- T037 and T039 can run in parallel after implementation; T040 must precede T041.

## Parallel Example: User Story 1

```text
Task T010: exact-domain compatibility tests in pkg/external/*_test.go
Task T011: exact→range transition tests in pkg/external/dynamic_filter_test.go
Task T012: Iceberg manifest pruning tests in pkg/external/iceberg/*_test.go
Task T013: Parquet row-group tests in pkg/external/parquet/reader_test.go
Task T014: split/row-group capability tests in pkg/external/scan/*_test.go
```

## Implementation Strategy

### MVP First (User Story 1 only)

1. Complete Setup and Foundational contract/data-model tests.
2. Implement exact-domain compatibility plus bounded min/max transition.
3. Implement Iceberg manifest/file and Parquet row-group pruning.
4. Stop at the US1 checkpoint and validate exact/range/complete-read equivalence.

### Incremental Delivery

1. Add US2 mode-specific limits, timeout, late-filter handling, and resource cleanup.
2. Add US3 diagnostics, EXPLAIN, snapshot pinning and redaction.
3. Run real acceptance, Analyze, Converge, code review and product acceptance.

## Notes

- `[P]` tasks touch independent files and may run in parallel.
- Every user-story task carries a `[US#]` label and an exact path.
- Tests must be written and observed failing before the corresponding implementation task.
- Do not broaden this feature into generic TiKV/TiDB optimizer or executor tuning.

## Requirement Traceability

| Requirement | Implementing tasks |
|---|---|
| FR-001 | T005, T015 |
| FR-002 | T004, T011, T015 |
| FR-003 | T011, T028 |
| FR-004 | T004, T012, T017, T032, T034 |
| FR-005 | T012, T013, T017, T018, T027, T028 |
| FR-006 | T004, T013, T018, T028 |
| FR-007 | T005, T011, T021, T025 |
| FR-008 | T022, T025, T027, T028, T029 |
| FR-009 | T006, T030, T033, T035 |
| FR-010 | T004, T024, T026 |
| FR-011 | T010, T016, T020 |
| FR-012 | T004, T011, T020, T029 |
| FR-013 | T011, T015 |
| FR-014 | T021, T025 |
| FR-015 | T014, T017, T018 |
| FR-016 | T023, T026 |
| FR-017 | T006, T014, T030, T033, T035 |
| FR-018 | T011, T015 |
| SC-001 | T010, T020, T038 |
| SC-002 | T020, T038 |
| SC-003 | T010, T012, T013, T020, T029, T038 |
| SC-004 | T005, T011, T021, T025, T029 |
| SC-005 | T006, T030, T033, T035, T038 |
| SC-006 | T022, T023, T024, T027, T029, T032, T038 |
