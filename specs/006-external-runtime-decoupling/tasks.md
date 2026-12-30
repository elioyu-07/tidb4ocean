---
description: "Dependency-ordered tasks for External Runtime Decoupling and Connector Boundary Hardening"
---

# Tasks: External Runtime Decoupling and Connector Boundary Hardening

**Input**: Design documents from `/specs/006-external-runtime-decoupling/`

**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/, quickstart.md

**Tests**: Required by the feature specification. Follow red → green → refactor for every contract and lifecycle slice.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Freeze behavior and establish review/dependency guardrails before code movement.

- [x] T001 [P] Record current Iceberg/Parquet, selective mixed-join, LIMIT, metadata COUNT, Lake-disabled, and process-registration behavior in `specs/006-external-runtime-decoupling/evidence/baseline.md`, including exact commands, snapshot, result equivalence, and known baseline failures.
- [x] T002 [P] Add `tests/release-gate/check-external-dependencies.sh` to fail when generic `pkg/planner` or `pkg/executor` code imports `pkg/external/iceberg` or `pkg/external/parquet`, while allowing tests and the `pkg/external` facade to import connectors.
- [x] T003 [P] Inventory legacy process-level registration/flag APIs, call sites, and rollback requirements in `specs/006-external-runtime-decoupling/evidence/compatibility-inventory.md` and cite each API that will receive an adapter.

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Define the stable ownership, runtime, and policy seams before story-specific migration.

**⚠️ CRITICAL**: No user story implementation may begin until these contracts and red tests exist.

- [x] T004 [P] Write red contract tests for the Batch Envelope state machine, single-owner release, row/columnar conversion, invalid shape, duplicate delivery, and post-release materialization in `pkg/external/batch_ownership_test.go` (data-model.md: `Batch Envelope.payload`, `Batch Envelope.state`, `Batch Envelope.owner`).
- [x] T005 [P] Write red runtime-scope tests for server/session/statement/worker inheritance, explicit dependency precedence, provider replacement isolation, and child-budget bounds in `pkg/external/runtime_scope_test.go` (data-model.md: `Runtime Scope.catalog registry`, `Runtime Scope.authorization binding`, `Runtime Scope.budget factory`).
- [x] T006 [P] Write red no-op/policy tests for native behavior, unknown/stale external cost, memory-bounded build-side choice, key-pushdown eligibility, and redacted rejected alternatives in `pkg/planner/core/external_plan_policy_test.go` (data-model.md: `External Plan Policy` fields and rules).
- [x] T007 Implement the canonical typed batch envelope, ownership token, conversion boundary, and idempotent release in `pkg/external/batch.go` and `pkg/external/batch_adapter.go` until T004 passes (data-model.md: `Batch Envelope.payload`, `Batch Envelope.row count`, `Batch Envelope.state`).
- [x] T008 Implement explicit `ExternalRuntime`, scoped child construction, lifecycle close, and dependency lookup in `pkg/external/runtime.go` and `pkg/external/runtime_scope.go` until T005 passes (data-model.md: `Runtime Scope.server identity`, `Runtime Scope.provider factory set`, `Runtime Scope.diagnostic sink`).
- [x] T009 Implement the no-op-capable `ExternalPlanPolicy` and typed decision object in `pkg/external/plan_policy.go` and `pkg/planner/core/external_plan_policy.go` until T006 passes (data-model.md: `External Plan Policy` and `Connector Capability Decision`).
- [x] T010 Add a compatibility adapter that delegates legacy process-level registration APIs to an explicit default runtime, marks deprecated paths, and prevents them from overriding an explicit scope in `pkg/external/legacy_runtime_adapter.go` and `pkg/external/external.go` (FR-012).
- [x] T011 Add redacted diagnostic sink ownership and statement lifecycle tests in `pkg/external/diagnostics_test.go`, then implement the sink in `pkg/external/diagnostics.go` so endpoint, warehouse, credential, and raw SQL values cannot be emitted (data-model.md: `Runtime Scope.diagnostic sink`, `Capability Decision`).
- [x] T012 Run the foundational contract slice and verify all new tests fail before implementation and pass afterward: `go test -tags=intest ./pkg/external ./pkg/planner/core -run 'Test(BatchOwnership|RuntimeScope|ExternalPlanPolicy|ExternalDiagnostics)' -count=1`.

**Checkpoint**: The canonical contracts and explicit runtime/policy seams are green; user stories can proceed in dependency order.

---

## Phase 3: User Story 1 - Add or replace a connector without changing SQL core (Priority: P1) 🎯 MVP

**Goal**: A deterministic mock and the Iceberg connector satisfy one source-neutral contract, while generic planner/executor code remains connector-agnostic.

**Independent Test**: Run the shared connector suite against the mock and Iceberg adapters, then run the dependency guard; swap provider implementations without changing planner/executor source.

### Tests for User Story 1 (TDD)

- [x] T013 [P] [US1] Write the shared connector contract suite in `pkg/external/connector_contract_test.go` for pinned context, projection/filter/limit negotiation, metadata count, join-key collection, EOF, cancellation, retry, classified fallback, and unsupported operations (contracts/connector-boundary.md).
- [x] T014 [P] [US1] Add mock-plus-Iceberg contract fixtures and provider factory isolation cases in `pkg/external/connector_contract_fixture_test.go` and `pkg/external/iceberg/connector_contract_test.go` (data-model.md: `Connector Contract`, `Pinned External Context`).

### Implementation for User Story 1

- [x] T015 [US1] Extract source-neutral provider, capability, pinned-context, and diagnostic interfaces from `pkg/external/external.go` into `pkg/external/provider.go`, `pkg/external/capabilities.go`, and `pkg/external/catalog_context.go` without changing exported behavior (FR-001, FR-006).
- [x] T016 [US1] Adapt the Iceberg provider behind the facade by separating REST transport, schema/context mapping, scan planning, and split reader responsibilities in `pkg/external/iceberg/rest_catalog.go`, `pkg/external/iceberg/schema_context.go`, `pkg/external/iceberg/scan_planner.go`, `pkg/external/iceberg/split_reader.go`, and `pkg/external/iceberg/provider.go` (contracts/connector-boundary.md).
- [x] T017 [US1] Adapt Parquet decode/read paths to the canonical batch envelope and source-neutral reader contract in `pkg/external/parquet/decoder.go`, `pkg/external/parquet/batch_adapter.go`, and `pkg/external/parquet/reader.go`, preserving row-group pruning and fallback semantics (FR-009).
- [x] T018 [US1] Move deterministic mock provider behavior to the same contract path in `pkg/external/mock_provider.go` and update `pkg/external/external_test.go` so tests do not rely on hidden global state (FR-010).
- [x] T019 [US1] Ensure unsupported, invalid, oversized, cancelled, and snapshot-mismatched requests return stable redacted fallback reasons through `pkg/external/capabilities.go` and `pkg/external/provider.go` (contracts/connector-boundary.md; FR-006).
- [x] T020 [US1] Run the independent US1 gate: `go test -tags=intest ./pkg/external ./pkg/external/iceberg ./pkg/external/parquet -run 'Test(ConnectorContract|CapabilityNegotiation|Pinned|Parquet|Mock)' -count=1` plus `tests/release-gate/check-external-dependencies.sh`.

**Checkpoint**: A connector can be replaced behind the facade, generic planner/executor imports remain clean, and all unsupported paths fall back safely.

---

## Phase 4: User Story 2 - Isolate catalog and provider state per server, session, and statement (Priority: P1)

**Goal**: Concurrent sessions and workers use explicit runtime dependencies without cross-context provider, authorization, snapshot, schema, diagnostic, or credential-reference leaks.

**Independent Test**: Interleave at least 100 statements over four runtime/session contexts with different catalogs, principals, providers, and snapshots; verify isolation and fail-closed worker restoration.

### Tests for User Story 2 (TDD)

- [x] T021 [P] [US2] Write the four-context/100-statement race isolation test in `pkg/external/runtime_isolation_test.go`, asserting provider, catalog, authorization, pinned snapshot, schema fingerprint, diagnostic, and budget separation (data-model.md: `Runtime Scope.*`, `Pinned External Context.*`).
- [x] T022 [P] [US2] Write worker restore negative tests in `pkg/external/runtime_worker_restore_test.go` for missing/unknown fields, catalog identity mismatch, authorization failure, schema mismatch, snapshot mismatch, cancellation, and no remote refresh (contracts/external-runtime.md).

### Implementation for User Story 2

- [x] T023 [US2] Thread `ExternalRuntime` construction and session ownership through `pkg/session/catalog_runtime.go`, `pkg/session/session.go`, and `pkg/session/bootstrap.go`, retaining native no-op behavior when Lake Capability is disabled (FR-003, FR-008).
- [x] T024 [US2] Replace provider/catalog/connector factory lookups that directly read process-global maps in `pkg/external/external.go`, `pkg/external/catalog_runtime.go`, and `pkg/external/catalog_resolver.go` with explicit runtime resolution, while keeping T010 compatibility adapters for legacy callers (contracts/external-runtime.md).
- [x] T025 [US2] Attach statement-owned pinned context, budget, capability decision, and diagnostic sink in `pkg/executor/external_table.go` and `pkg/external/scan/controller.go`, ensuring child scopes cannot outlive statement cancellation (data-model.md: `Pinned External Context`, `Runtime Scope.budget factory`).
- [x] T026 [US2] Harden worker restoration and authorization re-checks in `pkg/external/catalog_authorization_context.go`, `pkg/external/catalog_context.go`, and `pkg/external/scan/model.go`; reject all identity/schema/snapshot mismatches before source I/O (FR-005, contracts/external-runtime.md).
- [x] T027 [US2] Add migration/rollback behavior and deprecation warnings for legacy `RegisterProvider`, `RegisterConnector`, process feature flags, and profile registries in `pkg/external/legacy_runtime_adapter.go` and `docs/design/2026-12-24-catalog-native-delivery-checklist.md` (FR-012).
- [x] T028 [US2] Run the independent US2 gate with race detection: `go test -race -tags=intest ./pkg/external ./pkg/session ./pkg/executor -run 'Test(RuntimeIsolation|RuntimeWorker|CatalogRuntime|ExternalContext)' -count=1`.

**Checkpoint**: Explicit runtime ownership is the production path; legacy APIs only delegate through a bounded compatibility adapter.

---

## Phase 5: User Story 3 - Deliver each external batch exactly once with clear ownership (Priority: P1)

**Goal**: Row and columnar batches have one lifecycle owner across split scan, connector, and SQL operators, with no duplicate delivery, double release, leaked permits, or silent row loss.

**Independent Test**: Exercise success, residual fallback, LIMIT early close, cancellation, retry, and source failure through row and columnar paths and assert identical rows/types/NULLs/order plus exact cleanup.

### Tests for User Story 3 (TDD)

- [x] T029 [P] [US3] Add lifecycle tests for exactly-once delivery, idempotent release, cancellation racing EOF, early LIMIT close, retry with a fresh owner, and permit cleanup in `pkg/external/batch_lifecycle_test.go` (contracts/batch-ownership.md).
- [x] T030 [P] [US3] Add row/columnar equivalence and unsupported-conversion tests in `pkg/external/batch_conversion_test.go` and `pkg/executor/external_batch_adapter_test.go`, covering NULLs, types, order, residual filtering, and invalid column lengths (data-model.md: `Batch Envelope.row count`, `Batch Envelope.payload`).

### Implementation for User Story 3

- [x] T031 [US3] Replace duplicate low/high-level batch lifecycle logic with adapters around `pkg/external/batch.go`, `pkg/external/batch_adapter.go`, and `pkg/external/scan/model.go`, preserving the low-level controller's connector-neutral types (FR-004, contracts/batch-ownership.md).
- [x] T032 [US3] Update `parallelBatchConsumer` and `parallelBatchReader` in `pkg/external/external.go` to transfer ownership exactly once into the canonical envelope and release on every terminal path (success, error, cancellation, early close).
- [x] T033 [US3] Update Iceberg split and Parquet reader adapters in `pkg/external/iceberg/split_reader.go` and `pkg/external/parquet/batch_adapter.go` to attach validated split/snapshot/schema identity and never reuse released payloads (data-model.md: `Pinned External Context.*`).
- [x] T034 [US3] Route row-oriented executor consumers through one conversion boundary in `pkg/executor/external_table.go`, `pkg/executor/projection.go`, `pkg/executor/columnar_hash_join.go`, and `pkg/executor/columnar_topn.go` (FR-004, FR-005).
- [x] T035 [US3] Add cancellation, retry, memory-limit, backpressure, and early-close permit assertions to `pkg/external/scan/parallel_controller_test.go`, `pkg/external/external_test.go`, and `pkg/executor/external_table_test.go` (FR-005, SC-003).
- [x] T036 [US3] Re-run the existing columnar read benchmarks and add ownership/conversion allocation counters in `pkg/external/parquet/read_path_bench_test.go` and `specs/006-external-runtime-decoupling/evidence/ownership-benchmark.md`, keeping the selective/LIMIT/COUNT regression budget unchanged (SC-005).
- [x] T037 [US3] Run the independent US3 gate: `go test -race -tags=intest ./pkg/external/scan ./pkg/external ./pkg/external/iceberg ./pkg/external/parquet ./pkg/executor -run 'Test(Batch|Parallel|Columnar|ExternalTableReaderExec)' -count=1`.

**Checkpoint**: One batch ownership contract governs row and columnar execution, including cancellation and early termination.

---

## Phase 6: User Story 4 - Preserve native behavior while making decisions observable (Priority: P2)

**Goal**: Lake-specific decisions are policy-driven and explainable, while native plans/results/errors remain unchanged with Lake Capability disabled.

**Independent Test**: Compare Lake-enabled/disabled native plans and external diagnostics; verify no connector-specific imports from generic planner/executor and no secret-bearing fields in EXPLAIN/logs.

### Tests for User Story 4 (TDD)

- [x] T038 [P] [US4] Add native-disabled and feature-policy regression tests in `pkg/planner/core/external_plan_policy_native_test.go` and `pkg/executor/external_runtime_disabled_test.go`, asserting no connector/runtime initialization for native-only statements (FR-008).
- [x] T039 [P] [US4] Add EXPLAIN/runtime-metrics redaction tests in `pkg/planner/core/external_plan_policy_explain_test.go` and `pkg/executor/external_diagnostics_redaction_test.go` for endpoint, warehouse, credentials, authorization references, and raw SQL (FR-011, data-model.md: `Capability Decision`).

### Implementation for User Story 4

- [x] T040 [US4] Integrate `ExternalPlanPolicy` into generic join enumeration and cost decisions in `pkg/planner/core/exhaust_physical_plans.go`, `pkg/planner/core/external_stats.go`, and `pkg/planner/core/plan_cost_ver2.go`, with a native no-op implementation and explicit stale/unknown diagnostics (contracts/planner-policy.md).
- [x] T041 [US4] Route EXPLAIN and runtime metrics through the policy/diagnostic interfaces in `pkg/planner/core/explain.go`, `pkg/external/diagnostics.go`, and `pkg/executor/external_table.go`, preserving snapshot/schema/pruning/pushdown fields without secrets (FR-011).
- [x] T042 [US4] Complete the mechanical file split for `pkg/external/external.go`, `pkg/external/iceberg/catalog.go`, and `pkg/external/parquet/reader.go` into the plan.md ownership files, keeping exported compatibility shims and proving no semantic diff with focused tests (plan: Phase 3).
- [x] T043 [US4] Document compatibility, upgrade, rollback, and legacy API migration in `docs/adr/0002-catalog-native-iceberg-access.md`, `docs/design/2026-12-24-catalog-native-delivery-checklist.md`, and `specs/006-external-runtime-decoupling/evidence/compatibility-inventory.md` (FR-012).
- [x] T044 [US4] Run the independent US4 gate: `go test -tags=intest ./pkg/planner/core ./pkg/executor -run 'Test(ExternalPlanPolicy|Explain|NativeJoin|MockExternalTable|LakeCapability)' -count=1` and `tests/release-gate/check-external-dependencies.sh`.

**Checkpoint**: Generic planner/executor uses a policy seam, native behavior is unchanged when disabled, and external decisions are auditable and redacted.

---

## Phase 7: Polish & Cross-Cutting Concerns

**Purpose**: Complete release evidence and convergence without hiding unrelated repository baseline failures.

- [x] T045 [P] Run the full focused feature race matrix from `quickstart.md` and record exact results, exclusions, and unrelated baseline failures in `specs/006-external-runtime-decoupling/evidence/acceptance.md`.
- [x] T046 [P] Run `quickstart.md` contract, compatibility, dependency, and performance commands and update expected test names/paths after implementation in `specs/006-external-runtime-decoupling/quickstart.md`.
- [x] T047 Run the real Catalog/S3/TiKV journey with restart, worker restoration, authorization, cancellation, transient failure, and no-partial-results checks; record result equivalence, snapshot/schema identity, and redaction evidence in `specs/006-external-runtime-decoupling/evidence/acceptance.md` (SC-007).
- [x] T048 Run the canonical selective join, LIMIT, and metadata COUNT benchmark against the T001 baseline and record P50/P95-proxy deltas plus source rows/bytes in `specs/006-external-runtime-decoupling/evidence/performance.md` (SC-005).
- [x] T049 [P] Review all changed public contracts and update `GLOSSARY.md`, affected ADRs, and `specs/006-external-runtime-decoupling/contracts/` for terminology, ownership, compatibility, and redaction consistency (Constitution I, III, VI).
- [x] T050 Run Spec Kit analyze and converge against `specs/006-external-runtime-decoupling/spec.md`, `plan.md`, and `tasks.md`; append only traceable remaining tasks and do not declare product completion before owner acceptance (Constitution V, VII).
- [x] T051 Run `go test -race -tags=intest ./pkg/external/... ./pkg/planner/core ./pkg/executor` with documented skips for unrelated repository baseline failures, then attach review context and exact command results to the feature thread (SC-003, Constitution V).

---

## Dependencies & Execution Order

### Phase Dependencies

- **Phase 1 (Setup)**: No code dependency; T001–T003 may run in parallel.
- **Phase 2 (Foundational)**: Depends on Phase 1; T004–T006 are parallel red tests, then T007–T011 implement contracts, and T012 is the green checkpoint.
- **Phase 3 (US1)**: Depends on Phase 2; T013–T014 red contract tests precede T015–T019 implementation.
- **Phase 4 (US2)**: Depends on Phase 2 and the explicit facade from US1; T021–T022 red isolation tests precede T023–T027 migration.
- **Phase 5 (US3)**: Depends on Phase 2 and can begin after T015; T029–T030 red lifecycle tests precede T031–T036 implementation.
- **Phase 6 (US4)**: Depends on Phase 2 and the runtime/policy seams; T038–T039 red compatibility tests precede T040–T043 integration.
- **Phase 7 (Polish)**: Depends on all required story checkpoints; T050 must run after implementation and before product acceptance.

### User Story Dependencies

- **US1 (P1)**: Depends only on Foundational; recommended MVP.
- **US2 (P1)**: Depends on Foundational and the provider facade from US1; independently testable after T028.
- **US3 (P1)**: Depends on Foundational and may proceed in parallel with US2 once the canonical envelope exists; independently testable after T037.
- **US4 (P2)**: Depends on Foundational and policy seam; integrates with US1/US2/US3 but retains a native-only independent test.

### Parallel Opportunities

- Phase 1: T001, T002, T003.
- Phase 2 red tests: T004, T005, T006.
- US1 contract fixtures: T013, T014.
- US2 isolation tests: T021, T022.
- US3 lifecycle tests: T029, T030.
- US4 compatibility/redaction tests: T038, T039.
- Polish evidence: T045, T046, T049.

## Implementation Strategy

### MVP First (US1)

1. Complete T001–T012 foundational setup and contracts.
2. Complete T013–T020 so mock and Iceberg satisfy the same boundary.
3. Stop and validate dependency direction, connector fallback, and existing SQL behavior.

### Incremental Delivery

1. Add US2 runtime isolation and worker restore.
2. Add US3 batch ownership and lifecycle hardening.
3. Add US4 planner policy, redacted observability, and mechanical file split.
4. Run Phase 7 real-environment and performance evidence, then converge and seek product acceptance.

### Notes

- Every task has a checkbox, sequential ID, required story label where applicable, and at least one concrete repository path.
- Tasks citing data-model constraints use the canonical entity/field names (`Runtime Scope.*`, `Pinned External Context.*`, `Batch Envelope.*`, and `External Plan Policy`) rather than duplicating those definitions.
- Do not combine mechanical file moves with semantic changes in one commit; preserve rollback points after each phase.

## Phase 8: Convergence

- [x] T052 Re-run the canonical selective mixed-join benchmark with the paired persistent-client protocol from T001, investigate the observed +13% P50/+32% P95-proxy server-time sample, and restore the SC-005 5%/10% guardrails (SC-005).

## Phase 9: Convergence

- [x] T053 [US4] Keep native TopN on the row executor with Lake disabled or enabled; check the external input before selecting a columnar TopN and never treat an unsupported projection input as EOF (FR-008, FR-009, SC-004; `pkg/executor/builder.go`, `pkg/executor/columnar_topn.go`, `pkg/executor/projection.go`).
- [x] T054 [US4] Exercise projected TopN reads, prepared statements, affected rows and write results in `pkg/executor/external_table_test.go`, check the input contract in `pkg/executor/external_table_context_test.go`, and cover those paths in `.github/workflows/external-scan.yml` (FR-008, SC-004).

Focused verification: `go test -tags=intest ./pkg/executor -run 'Test(LakeCapabilityNativeTopNWithoutExternalInput|ColumnarLengthGroupedAggregation|ExternalColumnarTopNInput)' -count=1`.
Before the fix, both native variants returned no rows instead of id 2. After the fix, standalone Unistore servers with Lake off and on matched the original TiDB baseline (`6f40e5c`) for this case, including one affected row each for INSERT … SELECT, UPDATE and DELETE. This is not a distributed release gate.

## Phase 10: Convergence

- [x] T055 [US3] CRITICAL Reproduce the NULL and source-offset counterexamples via SQL and committed writes across row and columnar input in pkg/executor/external_table_topn_test.go; cover errors and cancellation per VI, VIII.5, FR-009/010 (missing).
- [x] T056 [US3] CRITICAL Correct typed NULL delivery, actual batch projection, typed vector consumption and invalid-batch cleanup at pkg/executor/external_table.go per VIII-D, FR-004/005/009 (contradicts).
- [x] T057 [US4] CRITICAL Restore TiDB TopN in pkg/executor/builder.go; retire the unplanned pkg/executor/columnar_topn.go bridge and replace its selection assertions while preserving the projection error contract per VIII.3, FR-008/009 (contradicts).
- [x] T058 [US4] Exercise native, external and mixed TopN, compare results/resources, and wire the regressions into .github/workflows/external-scan.yml per FR-010, SC-003/004 (partial).

## Phase 11: Convergence

- [x] T059 [US3] CRITICAL At the Iceberg split delivery boundary in pkg/external/iceberg/scan_reader.go, propagate the pinned schema paired with the snapshot; test incomplete and conflicting inputs in pinned_reader_test.go per ADR-0002, FR-005, VI, VIII-D (partial).

## Phase 12: Convergence — SQL correctness

- [x] T060 [US3] [#50](https://github.com/elioyu-07/tidb4ocean/issues/50) Reproduce scalar and grouped COUNT(NULL) and restrict row-count shortcuts in pkg/executor/builder.go (FR-009).
- [x] T061 [US3] [#51](https://github.com/elioyu-07/tidb4ocean/issues/51) Check positive/negative, NULL and grouped cross-batch integer SUM against TiDB and prevent partial overflow at aggregate dispatch (FR-004/009).
- [x] T062 [US4] [#52](https://github.com/elioyu-07/tidb4ocean/issues/52) Test preserved probe rows and restore unfiltered V2 execution without a plan decision in pkg/executor/join (FR-006/008/009).
- [x] T063 [US2] [#53](https://github.com/elioyu-07/tidb4ocean/issues/53) Test repeated EXECUTE and failed refresh, rebind catalog references in pkg/planner/core without stale plan reuse (FR-001/003/005/009).
- [x] T064 [US1] Run deterministic and local file-backed comparisons, race and native controls; record evidence and exclusions per issue (FR-010).

[Local SQL and regression evidence for T060–064](evidence/sql-correctness.md). Full release and performance gates remain separate.

## P0 repair — [#55](https://github.com/elioyu-07/tidb4ocean/issues/55) (2026-12-30)

- [x] T065 Reproduce namesake mutations and DML errors in pkg/executor/external_table_test.go (FR-001/005/009).
- [x] T066 Guard Catalog mutation targets in pkg/planner/core preprocessing without a second walk (FR-001/005/008).
- [x] T067 Compare SQL controls, rejections and local side effects; record exclusions (FR-009/010).

Evidence rerun for `ac62e923219ae52b9372fb6654b54fc25ed6d8a9` is recorded in
[`evidence/p0-convergence-2026-12-30.md`](evidence/p0-convergence-2026-12-30.md).
Issue closure and product acceptance remain separate gates.

## P1 compatibility and discovery repairs — 2026-12-30

- [x] T068 [#58](https://github.com/elioyu-07/tidb4ocean/issues/58) Reproduce and preserve native catalog identifier grammar with Lake off/on; fix only explicit external syntax.
- [x] T069 [#59](https://github.com/elioyu-07/tidb4ocean/issues/59) Reproduce Lake-off system-table/schema deltas and gate external metadata installation without Catalog work.
- [x] T070 [#60](https://github.com/elioyu-07/tidb4ocean/issues/60) Reproduce and retire the legacy Iceberg CREATE EXTERNAL TABLE entry with a classified pre-side-effect error.
- [x] T071 [#61](https://github.com/elioyu-07/tidb4ocean/issues/61) Reproduce Catalog SHOW/DESCRIBE/REFRESH discovery paths and implement explicit resolver/cache behavior with fail-closed errors.
- [x] T072 Run focused native/Lake-off, parser, resolver, REST and race checks; record evidence and exclusions per issue.
- [x] T073 [#62](https://github.com/elioyu-07/tidb4ocean/issues/62) Normalize legacy external-table INSERT/UPDATE/DELETE target errors at preprocessing while preserving read-source SELECT paths.
