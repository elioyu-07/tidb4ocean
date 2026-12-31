---
description: "Dependency-ordered tasks for P3 External Scan Read-Path Optimizations"
---

# Tasks: P3 External Scan Read-Path Optimizations

**Input**: Design documents from `/specs/004-scan-read-path-optimization/`

**Prerequisites**: `spec.md`, `plan.md`, `research.md`, `data-model.md`, `contracts/`, `quickstart.md`, and human approval of `checklists/requirements.md`.

**Tests**: Required by the constitution and feature specification. Write public-seam tests first, verify they fail, then implement the smallest behavior that makes them pass.

**Organization**: Tasks are grouped by user story so each story is independently testable after foundational contracts are complete.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Establish feature ownership, evidence paths, and test fixtures without changing default runtime behavior.

- [x] T001 [P] Add feature ownership, P3 boundary, and validation commands to `specs/004-scan-read-path-optimization/quickstart.md` per plan and FR-018–FR-019.
- [x] T002 [P] Add deterministic counting ObjectStore and stable/changed object-version fixtures in `pkg/external/parquet/page_manager_test.go` for range, cache, cancellation, and sparse-read scenarios.
- [x] T003 [P] Add the acceptance evidence template `specs/004-scan-read-path-optimization/evidence/perf-p3-read-path.md` with baseline/optimized, P50/P95, request, byte, cache, pruning, phase, and equivalence fields from `contracts/acceptance.md` (SC-005).

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Define source-neutral batch/read metrics and options before story-specific implementation.

**⚠️ CRITICAL**: No user-story implementation begins until this phase and the human requirements checklist gate are complete.

### Contract tests first

- [x] T004 [P] Add page-manager option/metric contract tests in `pkg/external/parquet/page_manager_test.go` for exact slicing, bounds, coalesce limits, prefetch limits, cancellation, and direct fallback per `contracts/page-manager.md` and FR-001–FR-004.
- [x] T005 [P] Add page-cache key/isolation/eviction contract tests in `pkg/external/parquet/page_manager_test.go` for version token, range/page size, scope, bounded bytes, LRU, corruption bypass, and hit/miss counters per `contracts/page-cache.md` and FR-005–FR-008.
- [x] T006 [P] Add optional batch lifecycle tests in `pkg/external/external_test.go` for columnar payload, one-time row materialization, release, cancellation, and row compatibility per `contracts/columnar-batch.md` and FR-013–FR-016.
- [x] T007 [P] Add bounded metadata-pruning equivalence tests in `pkg/external/parquet/reader_test.go` for threshold, worker cap, stable order, cancellation, and serial equivalence per `contracts/metadata-pruning.md` and FR-009–FR-012.

### Foundational implementation

- [x] T008 Define `ReadOptions`, `ReadMetrics`, and optional manager/cache seams in `pkg/external/parquet/page_manager.go`, citing `data-model.md: PrefetchWindow.*` and `RemotePage.*`, preserving existing direct `ObjectStore` behavior and the remote-request budget.
- [x] T009 Implement `ColumnarBatch`, `ExternalBatch.MaterializeRows`, and explicit release/ownership semantics in `pkg/external/external.go`, citing `data-model.md: ColumnarBatch.*`, without importing Arrow or changing existing row callers.
- [x] T010 Extend `ScanMetrics`/phase aggregation in `pkg/external/external.go` and `pkg/external/scan/diagnostics.go` for remote request, transferred bytes, cache hit/miss/eviction, prefetch, and metadata-worker facts without secrets (SC-001–SC-008).
- [x] T011 Add a feature-level error/fallback vocabulary in `pkg/external/parquet/page_manager.go` and existing classified error surfaces for cache corruption, unavailable version identity, unsupported columnar conversion, and metadata cancellation.

**Checkpoint**: Contracts, options, metrics, ownership, and failure semantics are stable and contract-tested.

## Phase 3: User Story 1 — Reduce remote range-read overhead (Priority: P1) 🎯 MVP

**Goal**: Reduce redundant remote range requests through bounded coalescing and read-ahead while preserving exact bytes and direct fallback.

**Independent Test**: Counting ObjectStore sequential/sparse/random/LIMIT/cancellation matrix compares optimized and direct modes for exact data, requests, bytes, and latency.

### Tests for User Story 1 (write first; must fail before implementation)

- [x] T012 [P] [US1] Add managed ReaderAt tests in `pkg/external/parquet/page_manager_test.go` for adjacent-range coalescing, sparse access, object-end slicing, duplicate in-flight suppression, and exact requested bytes (FR-001–FR-002; US1/AC1–AC3).
- [x] T013 [P] [US1] Add prefetch/cancellation tests in `pkg/external/parquet/page_manager_test.go` proving bounded following-page work stops on context cancellation, LIMIT/early close, and remote failure (FR-003–FR-004; US1/AC2–AC4).
- [x] T014 [P] [US1] Add Arrow decoder integration tests in `pkg/external/parquet/arrow_decoder_test.go` for read options disabled/enabled, existing footer-range compatibility, and phase/request metrics.

### Implementation for User Story 1

- [x] T015 [US1] Implement aligned bounded coalescing and exact slicing in `pkg/external/parquet/page_manager.go`, citing `data-model.md: RemotePage.offset`, `RemotePage.length`, and `PrefetchWindow.max_coalesce_bytes`, including object-size validation and direct-range fallback (FR-001–FR-004).
- [x] T016 [US1] Implement bounded asynchronous prefetch with in-flight de-duplication and `Close` cancellation in `pkg/external/parquet/page_manager.go` (FR-003; contracts/page-manager.md).
- [x] T017 [US1] Integrate the manager into `remoteReaderAtSeeker` and `ArrowDecoder` in `pkg/external/parquet/arrow_decoder.go` behind explicit read options, preserving retry and remote budget ownership.
- [x] T018 [US1] Record request/byte/prefetch phase facts through `pkg/external/external.go` without exposing object credentials or signed URLs (FR-002; FR-019).
- [x] T019 [US1] Run US1 focused and race tests and record deterministic baseline/optimized request/byte/latency evidence in `specs/004-scan-read-path-optimization/evidence/perf-p3-read-path.md` (SC-001).

**Checkpoint**: US1 is independently demonstrable with exact-read correctness and measurable request reduction.

## Phase 4: User Story 2 — Reuse validated remote pages safely (Priority: P1)

**Goal**: Reuse immutable pages across scans only when object version and isolation identity match, with bounded eviction.

**Independent Test**: Repeated stable-version and changed-version scans verify hits, misses, invalidation, eviction, isolation, and identical results.

### Tests for User Story 2 (write first; must fail before implementation)

- [x] T020 [P] [US2] Add version-provider tests in `pkg/external/parquet/page_manager_test.go` for stable ETag/content token, changed token, missing token, and malformed token behavior (FR-005–FR-006; US2/AC1–AC2, AC4).
- [x] T021 [P] [US2] Add bounded LRU and tenant-isolation tests in `pkg/external/parquet/page_manager_test.go` for entry/byte capacity, deterministic eviction, collision prevention, and metrics (FR-007; US2/AC3).
- [x] T022 [P] [US2] Add cache failure/corruption tests in `pkg/external/parquet/page_manager_test.go` proving remote refetch and no stale/partial result (FR-008; US2/AC4).

### Implementation for User Story 2

- [x] T023 [US2] Implement `PageCacheKey`, bounded LRU storage, byte/entry limits, and hit/miss/eviction metrics in `pkg/external/parquet/page_cache.go` per `data-model.md: PageCacheKey`, `PageCacheEntry.key`, `PageCacheEntry.page`, `PageCacheEntry.bytes`, `PageCacheEntry.last_used`, and `PageCacheEntry.state`.
- [x] T024 [US2] Add a trusted object-version seam and S3 `ETag`/version lookup adapter in `pkg/external/parquet/s3_store.go`, bypassing reuse when identity is unavailable.
- [x] T025 [US2] Integrate cache lookup/insert/invalidation into `pkg/external/parquet/page_manager.go` with scope/page-size/version keys and corruption-safe fallback (FR-005–FR-008).
- [x] T026 [US2] Expose cache metrics through `pkg/external/external.go` and preserve redaction/isolation in diagnostics (FR-007–FR-008).
- [x] T027 [US2] Run US2 focused/race tests and record stable-version hit and changed-version miss evidence in `specs/004-scan-read-path-optimization/evidence/perf-p3-read-path.md` (SC-002).

**Checkpoint**: US2 is independently demonstrable with bounded cache reuse and no stale/cross-tenant data.

## Phase 5: User Story 3 — Parallelize only safe metadata pruning (Priority: P2)

**Goal**: Reduce large-table metadata planning latency with bounded local workers while preserving serial-equivalent decisions and cleanup.

**Independent Test**: Small/medium/large metadata matrices compare serial and bounded-parallel decisions, worker cap, permits, and data-read behavior.

### Tests for User Story 3 (write first; must fail before implementation)

- [x] T028 [P] [US3] Add serial-threshold and worker-cap tests in `pkg/external/parquet/reader_test.go` for input-order decisions, one evaluation per unit, and no parallel overhead below threshold (FR-009–FR-012; US3/AC1–AC2).
- [x] T029 [P] [US3] Add cancellation/error/permit-release tests in `pkg/external/parquet/reader_test.go` and `pkg/external/scan/controller_test.go` for metadata worker cleanup and fail-closed behavior (FR-011; US3/AC3).
- [x] T030 [P] [US3] Add serial-versus-parallel equivalence tests in `pkg/external/parquet/reader_test.go` proving identical selected/pruned/uncertain/fallback diagnostics for one pinned context (FR-010; US3/AC4).

### Implementation for User Story 3

- [x] T031 [US3] Implement `PruneRowGroupsBounded` with serial threshold, bounded worker pool, stable output order, cancellation, and first-error handling in `pkg/external/parquet/metadata_pruner.go`, citing `data-model.md: MetadataWorkUnit.*` (FR-009–FR-012).
- [x] T032 [US3] Integrate bounded metadata pruning into `pkg/external/parquet/reader.go` using `PushdownOptions` while keeping data-page decoding outside worker functions.
- [x] T033 [US3] Reuse query/instance budget and diagnostic lifecycle in `pkg/external/scan/budget.go`, `controller.go`, and `pkg/external/parquet/reader.go`; ensure every terminal path releases permits (FR-011).
- [x] T034 [US3] Record metadata worker count, threshold, selected/pruned/uncertain counts, and fallback reasons in `pkg/external/external.go` diagnostics (FR-009–FR-012).
- [x] T035 [US3] Run US3 focused/race tests and record serial/parallel decision and latency evidence (SC-003).

**Checkpoint**: US3 is independently demonstrable with bounded metadata concurrency and serial-equivalent results.

## Phase 6: User Story 4 — Preserve a columnar batch through the scan seam (Priority: P2)

**Goal**: Retain an optional source-neutral columnar payload and defer row materialization without breaking row consumers.

**Independent Test**: Wide/narrow/NULL/mixed-type decoder tests compare columnar-enabled and row-compatible paths for identical values and lifecycle cleanup.

### Tests for User Story 4 (write first; must fail before implementation)

- [x] T036 [P] [US4] Add columnar payload tests in `pkg/external/external_test.go` for column count/row count, projection, one-time materialization, release, and repeated access (FR-013–FR-015; US4/AC1–AC2).
- [x] T037 [P] [US4] Add Arrow decoder columnar tests in `pkg/external/parquet/arrow_decoder_test.go` for wide, NULL-heavy, variable-width, and mixed-type records plus row equivalence (FR-013–FR-014; US4/AC1–AC3).
- [x] T038 [P] [US4] Add unsupported-type/cancellation/LIMIT/early-close tests in `pkg/external/parquet/arrow_decoder_test.go` and `pkg/external/external_test.go` (FR-015–FR-016; US4/AC3–AC4).

### Implementation for User Story 4

- [x] T039 [US4] Refactor `recordBatchToExternal` in `pkg/external/parquet/arrow_decoder.go` to optionally build `ColumnarBatch` buffers, citing `data-model.md: ColumnarBatch.row_count`, `ColumnarBatch.columns`, `ColumnarBatch.projection`, and `ColumnarBatch.bytes`, while preserving the existing row path and byte accounting.
- [x] T040 [US4] Add decoder `Columnar` read option and lifecycle release in `pkg/external/parquet/arrow_decoder.go`; ensure Arrow record references are released only after payload ownership ends.
- [x] T041 [US4] Update `pkg/external/parquet/reader.go` and `pkg/external/external.go` parallel consumer adapters to materialize rows only for row-only consumers and preserve columnar payload otherwise.
- [x] T042 [US4] Add unsupported-type and consumer fallback classification without row loss or duplication in `pkg/external/parquet/arrow_decoder.go` and common error surfaces (FR-016).
- [x] T043 [US4] Run US4 focused/race tests and record allocation/conversion evidence for at least one wide-batch scenario (SC-004).

**Checkpoint**: US4 is independently demonstrable with optional columnar output and unchanged row compatibility.

## Phase 7: User Story 5 — Prove the optimization on a real release path (Priority: P1)

**Goal**: Produce end-to-end baseline/optimized evidence through real Catalog and S3-compatible infrastructure and preserve Native behavior.

**Independent Test**: Run the quickstart matrix on a pinned Catalog snapshot, compare all required measurements, and pass result-equivalence/resource/Native gates.

### Tests and evidence for User Story 5

- [x] T044 [P] [US5] Add the acceptance-run parser/validator at `specs/004-scan-read-path-optimization/evidence/validate.py` that rejects missing required fields and result inequivalence per `contracts/acceptance.md` (citing `data-model.md: AcceptanceRun.*`).
- [x] T045 [P] [US5] Add the real Catalog/S3 execution command sequence at `specs/004-scan-read-path-optimization/evidence/run-real-catalog-s3.sh` for all eight quickstart scenarios, including warmups and repetitions.
- [x] T046 [P] [US5] Add Native-disabled regression coverage in `pkg/executor/external_table_test.go` proving plans/results/resources are unchanged with Lake Capability disabled (FR-018; US5/AC4).

### Implementation and release gate

- [x] T047 [US5] Wire request/cache/pruning/columnar phase metrics into the acceptance evidence producer in `pkg/external/external.go`, `pkg/external/parquet/reader.go`, and `pkg/external/parquet/arrow_decoder.go` (FR-017).
- [x] T048 [US5] Run focused, race, Bazel/CI, and Native regression suites; record exact commands/results in `specs/004-scan-read-path-optimization/evidence/perf-p3-read-path.md` (FR-019; SC-006–SC-007). Evidence: current-main rerun 2026-12-31, all focused/race/Native/dependency checks passed.
- [x] T049 [US5] Run the real Catalog/S3 matrix from `quickstart.md`, compare baseline/optimized P50/P95, requests, bytes, cache/pruning metrics, and result equivalence, and attach the evidence to the Issue/PR (FR-017–FR-019; SC-005–SC-007). Evidence: current-main 8/8 gate and before/after matrix recorded in `evidence/perf-p3-read-path.md`; request/cache columns are recorded as unavailable where the SQL surface omits them.
- [x] T050 [US5] Run `$speckit-analyze`, resolve every finding in the owning artifact, and update task/checklist traceability before converge (SC-008).

**Checkpoint**: US5 is complete only when real-environment evidence and Native regression pass.

## Phase 8: Polish & Cross-Cutting Concerns

**Purpose**: Documentation, review, convergence, and product acceptance.

- [x] T051 [P] Update `GLOSSARY.md`, North Star links, and relevant ADR references for page manager, versioned cache, columnar batch, and P3/P4 boundaries.
- [x] T052 [P] Add focused Bazel/CI targets for page manager/cache, metadata pruning, columnar decoder, diagnostics, and race suites in relevant `BUILD.bazel` and workflow files.
- [x] T053 Run `$speckit-converge`, append any remaining traceable gaps to `tasks.md`, and verify no unchecked implementation tasks remain without an explicit follow-up owner.
- [x] T054 Obtain code review and product acceptance, then close the feature Issue only after the real Catalog/S3 release gate is attached.

## Dependencies & Execution Order

### Phase Dependencies

- **Phase 1 Setup**: T001–T003 are documentation/fixture tasks and can run in parallel.
- **Phase 2 Foundational**: T004–T007 are parallel red tests; T008–T011 establish shared seams and block all user stories.
- **Phase 3 US1**: T012–T014 red tests precede T015–T018; T019 is the checkpoint.
- **Phase 4 US2**: T020–T022 red tests precede T023–T026; T027 is the checkpoint. US2 depends on the US1 manager seam.
- **Phase 5 US3**: T028–T030 red tests precede T031–T034; T035 is the checkpoint. US3 can proceed after foundation but integrates with US1 diagnostics.
- **Phase 6 US4**: T036–T038 red tests precede T039–T042; T043 is the checkpoint. US4 depends on the foundational batch contract but not on cache.
- **Phase 7 US5**: T044–T046 can start after the foundational metrics seam; T047–T049 depend on US1–US4 behavior and are the release gate.
- **Phase 8 Polish**: T051–T054 follow all desired stories and release evidence.

### User Story Dependencies

- **US1 (P1)**: after Phase 2; first MVP and prerequisite for page-cache integration.
- **US2 (P1)**: after Phase 2 and US1 manager seam.
- **US3 (P2)**: after Phase 2; independent metadata path but shares diagnostics/budgets.
- **US4 (P2)**: after Phase 2; independent decoder/batch path.
- **US5 (P1)**: after US1–US4 for complete evidence; Native regression can run earlier.

### Parallel Opportunities

- T004–T007 can run in parallel.
- T012–T014, T020–T022, T028–T030, T036–T038, and T044–T046 can each run in parallel.
- After Phase 2, US3 and US4 can be worked in parallel with US1 if shared-file conflicts are controlled.
- T051–T052 can run in parallel after implementation.

## Traceability

- **FR-001–FR-004** → T004, T008, T012–T019.
- **FR-005–FR-008** → T005, T011, T020–T027.
- **FR-009–FR-012** → T007, T028–T035.
- **FR-013–FR-016** → T006, T036–T043.
- **FR-017–FR-019** → T003, T010, T044–T054.
- **SC-001–SC-008** → T019, T027, T035, T043, T048–T054.

## Implementation Strategy

### MVP First (User Story 1 + 2)

1. Complete Phase 1 and Phase 2.
2. Deliver US1 exact-read coalescing/prefetch with direct fallback.
3. Deliver US2 versioned bounded cache.
4. Stop and validate request/byte/latency and result-equivalence evidence before widening scope.

### Incremental Delivery

1. Add US3 bounded metadata pruning and validate serial equivalence.
2. Add US4 optional columnar payload and validate row compatibility.
3. Run US5 real Catalog/S3 gate and Native regression.
4. Converge, review, and obtain product acceptance.

### Notes

- Every task has a checkbox, sequential ID, path, and story label where required.
- Tests are written before implementation and must demonstrate failure before green.
- `[P]` marks only tasks that can run in parallel without conflicting incomplete files.
- No task introduces P4 worker assignment, Exchange, distributed Join/Aggregation, writes, delete files, time travel, or cross-storage transactions.

## Phase 9: Convergence

The core bounded mechanisms and focused tests are implemented. The following release and contract gaps remain after convergence review:

- [x] T055 [US2] Validate cached page length/version metadata and add a corruption-injection test in `pkg/external/parquet/page_cache_test.go` proving discard/refetch with no stale bytes (FR-008; partial).
- [x] T056 [US3] Thread query/instance budget permits through `PruneRowGroupsBounded` and add cancellation/permit-release coverage in `pkg/external/parquet/metadata_pruner.go` and `pkg/external/scan/controller_test.go` (FR-011; partial).
- [x] T057 [US4] Add a columnar-aware consumer adapter so supported consumers can receive `ExternalBatch.Columnar` without `Reader` eagerly materializing every batch; retain row fallback and lifecycle tests in `pkg/external/parquet/reader.go` and `pkg/external/external_test.go` (FR-013–FR-015; partial).
- [x] T058 [US5] Propagate remote request, cache, prefetch, and metadata-worker counters into `pkg/external/scan/diagnostics.go` and EXPLAIN/runtime surfaces, not only `ScanMetrics` (FR-017; partial).
- [x] T059 [US5] Rebuild the changed Lake TiDB image, start MinIO with release fixtures, run `tests/release-gate/run.sh e2e` for the eight scenarios, and fill `specs/004-scan-read-path-optimization/evidence/perf-p3-read-path.md` with real baseline/optimized P50/P95, requests, bytes, cache/pruning metrics, and result equivalence (SC-005–SC-006; missing release evidence). Evidence: image `tidb4ocean/tidb:scan-read-path-004`, current-main 8/8 gate, and matrix recorded 2026-12-31.
- [x] T060 [US5] Run Native regression, Bazel/CI, and full focused/race commands on the rebuilt image; record exact results and classify unrelated environment failures in the evidence file (SC-006–SC-007; missing release evidence). Evidence: focused/race/Native/dependency commands and Bazel labels passed on 2026-12-31.
- [x] T061 Run `$speckit-converge` again after T055–T060, obtain code review/product acceptance, and close the feature only when no unchecked convergence task or release-gate gap remains (SC-008; missing acceptance).
