---

description: "Task list template for feature implementation"
---

# Tasks: Production Parquet Dictionary, Bloom, and Page-Index Pruning

**Input**: Design documents from `/specs/009-parquet-index-pruning/`

**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/

**Tests**: Required by FR-012. Every story adds red tests before its implementation.

**Organization**: Tasks are grouped by user story so each slice is independently
implementable and testable.

## Phase 1: Setup

**Purpose**: Prepare deterministic fixtures and acceptance artifacts without
changing the default scan behavior.

- [X] T001 [P] Add deterministic Parquet fixtures for dictionary, Bloom, ColumnIndex, and OffsetIndex variants in `pkg/external/parquet/testdata/` and document fixture provenance in `evidence/acceptance.md`.
- [X] T002 [P] Add the acceptance evidence schema and validator in `specs/009-parquet-index-pruning/evidence/acceptance.md` and `specs/009-parquet-index-pruning/evidence/validate.py`.
- [X] T003 [P] Add focused test/build target notes to `specs/009-parquet-index-pruning/quickstart.md` without changing existing CI behavior.

## Phase 2: Foundational contracts (blocking)

**Purpose**: Establish the small Parquet-module interfaces and validation rules
that all stories consume.

- [X] T004 [P] Add normalized index types and validation helpers in `pkg/external/parquet/index_reader.go`, covering every constrained field in `data-model.md` (`IndexMetadataSet.column_ordinal`, `IndexMetadataSet.dictionary`, `IndexMetadataSet.bloom`, `IndexMetadataSet.column_pages`, `IndexMetadataSet.offset_pages`, `IndexMetadataSet.validated`, and `PageIndexEntry.*`).
- [X] T005 [P] Add contract tests in `pkg/external/parquet/index_reader_test.go` for negative ordinals, non-monotonic pages, offset overflow, short ranges, incompatible types, and identity mismatch; assert classified uncertainty or terminal errors per `contracts/index-reader.md`.
- [X] T006 [P] Add normalized decision and page-range lifecycle tests in `pkg/external/parquet/page_selection_test.go` for every constrained `IndexPruningDecision.*` and `PageReadRange.*` field from `data-model.md`.
- [X] T007 Define the internal index-reader and page-selection interfaces in `pkg/external/parquet/index_reader.go` and `pkg/external/parquet/page_selection.go`; keep Arrow metadata types private and preserve the existing `ObjectStore`/`PageManager` seam.

**Checkpoint**: Foundational contracts and red tests exist; no user story implementation starts before validation rules are green.

## Phase 3: User Story 1 — Dictionary and Bloom equality pruning (Priority: P1) 🎯 MVP

**Goal**: Use validated dictionary and Bloom metadata for safe negative equality/`IN` pruning.

**Independent Test**: Equality/`IN` queries with dictionary hit/miss, Bloom hit/miss, absent indexes, and malformed indexes return the complete-read result while diagnostics and remote work reflect only proven pruning.

### Tests for User Story 1 (write first, observe red)

- [X] T008 [P] [US1] Add real-fixture tests in `pkg/external/parquet/index_reader_test.go` that decode dictionary pages for supported physical/logical types and reject unsupported encodings without pruning.
- [X] T009 [P] [US1] Add Bloom reader tests in `pkg/external/parquet/index_reader_test.go` for valid XXH64 filters, false positives, missing filters, malformed headers, and short reads; assert positive/unknown results retain candidates.
- [X] T010 [P] [US1] Add pruning integration tests in `pkg/external/parquet/reader_test.go` for equality and `IN` dictionary/Bloom misses, hits, NULL behavior, residual predicates, and result equivalence.

### Implementation for User Story 1

- [X] T011 [US1] Implement the Arrow-backed dictionary adapter in `pkg/external/parquet/index_reader.go`, normalize typed dictionary values into `IndexMetadataSet.dictionary`, and cite `data-model.md: IndexMetadataSet.dictionary` in the implementation comments.
- [X] T012 [US1] Implement the Arrow-backed Bloom adapter in `pkg/external/parquet/index_reader.go`, validate header/hash/size and expose only conservative `MayContain`; populate `IndexMetadataSet.bloom` and `IndexMetadataSet.validated` per `data-model.md`.
- [X] T013 [US1] Integrate dictionary/Bloom negative proofs into `PruneRowGroups` in `pkg/external/parquet/reader.go`, preserving min/max and residual fallback for every positive/unknown result.
- [X] T014 [US1] Add redacted dictionary/Bloom pruning decisions to existing scan metrics/diagnostics, populating `IndexPruningDecision.source`, `decision`, `unit_kind`, `predicate_kind`, and `reason` from `data-model.md` without paths or SQL.
- [X] T015 [US1] Add an end-to-end `ArrowDecoder`/`Reader` test in `pkg/external/parquet/arrow_decoder_test.go` proving dictionary/Bloom pruning reduces remote work without changing rows, types, NULLs, or ordering.

**Checkpoint**: US1 is independently demonstrable and safe; no page-index work is required to use dictionary/Bloom pruning.

## Phase 4: User Story 2 — Page-index selection and range decoding (Priority: P1)

**Goal**: Use ColumnIndex and OffsetIndex to fetch/decode only eligible pages.

**Canonical ownership**: This feature owns the shared Parquet dictionary, Bloom,
ColumnIndex, OffsetIndex, and page-range implementation. `specs/003` T042 reuses
this implementation and must not introduce a second optimizer or decoder path.

**Independent Test**: A multi-page fixture with disjoint bounds returns exactly the complete-read rows while indexed mode reports fewer selected pages/bytes than the row-group-only reference.

### Tests for User Story 2 (write first, observe red)

- [X] T016 [P] [US2] Add ColumnIndex/OffsetIndex decoding tests in `pkg/external/parquet/index_reader_test.go` for Data Page V1/V2, compressed pages, NULL-only pages, absent indexes, and typed bounds.
- [X] T017 [P] [US2] Add malformed page metadata tests in `pkg/external/parquet/index_reader_test.go` for reversed bounds, non-monotonic `first_row`, overlapping/out-of-bounds `compressed_offset`/`compressed_size`, and incomplete offsets.
- [X] T018 [P] [US2] Add selector property tests in `pkg/external/parquet/page_selection_test.go` proving unknown pages remain eligible, selected pages preserve order, and coalescing respects `PageReadRange.offset`, `length`, `row_start`, and `row_end` constraints from `data-model.md`.
- [x] T019 [P] [US2] Add decoder equivalence tests in `pkg/external/parquet/arrow_decoder_test.go` for sparse range matches, projection columns without indexes, residual filters, LIMIT early close, and short range responses.

### Implementation for User Story 2

- [X] T020 [US2] Implement Arrow ColumnIndex/OffsetIndex normalization in `pkg/external/parquet/index_reader.go`, populating `IndexMetadataSet.column_pages`/`offset_pages` and every constrained `PageIndexEntry` field from `data-model.md`.
- [X] T021 [US2] Implement predicate-to-page selection in `pkg/external/parquet/page_selection.go`, returning `IndexPruningDecision` values and validated `PageReadRange` values according to `contracts/page-selection.md`.
- [X] T022 [US2] Add a narrow internal page-selection adapter around the Arrow column/page reader in `pkg/external/parquet/page_decoder.go` (the smallest existing seam), using OffsetIndex row/page locations to skip non-contiguous pages without exposing Arrow types to callers.
- [X] T023 [US2] Integrate selected page ranges with `remoteReaderAtSeeker` and `PageManager` in `pkg/external/parquet/page_decoder.go`/`page_manager.go`, enforcing request coalescing, remote-byte budgets, cancellation, and ownership transitions for `PageReadRange.ownership`.
- [X] T024 [US2] Preserve projection/residual columns and physical row order in the selected-page decoder; add fallback to row-group/complete reads when any required column has uncertain page metadata.
- [X] T025 [US2] Add page-level selected/pruned/uncertain counts and remote range metrics to `pkg/external/parquet/reader_runtime.go` and the existing diagnostics adapter, citing `IndexPruningDecision.unit_kind=page` and `PageReadRange.*`.

**Checkpoint**: US2 is independently demonstrable against a row-group-only reference, including sparse matches and malformed-index fallback.

## Phase 5: User Story 3 — Bounded, observable, and compatible operation (Priority: P2)

**Goal**: Harden lifecycle, diagnostics, and Native compatibility across all index paths.

**Independent Test**: Valid, absent, corrupt, cancelled, timed-out, early-closed, and budget-exhausted scans complete via safe fallback or classified error with no leaked resources or false pruning.

### Tests for User Story 3 (write first, observe red)

- [x] T026 [P] [US3] Add lifecycle tests in `pkg/external/parquet/page_manager_test.go` and `pkg/external/scan/controller_test.go` for cancellation, timeout, retry exhaustion, backpressure, LIMIT close, permit release, and no silent partial result.
- [X] T027 [P] [US3] Add diagnostics redaction/completeness tests in `pkg/external/diagnostics_test.go` or the nearest existing diagnostics test seam for index source, selected/pruned/uncertain units, bytes, requests, and fallback reasons.
- [x] T028 [P] [US3] Add Native-disabled and existing Iceberg snapshot/schema identity regression tests in `pkg/executor/external_table_test.go` and `pkg/external/iceberg/provider_context_test.go`.
- [X] T029 [P] [US3] Add race coverage commands/tests for `pkg/external/parquet`, `pkg/external/scan`, `pkg/external/iceberg`, and affected executor packages.

### Implementation for User Story 3

- [X] T030 [US3] Thread additive index diagnostics through `pkg/external/external.go`, `pkg/external/scan/diagnostics.go`, and `pkg/executor/external_table.go` while preserving redaction and terminal-state semantics.
- [x] T031 [US3] Audit and harden all optimized-read failure paths in `pkg/external/parquet/arrow_decoder.go`, `page_manager.go`, and `reader_runtime.go` so uncertainty falls back before rows are delivered and all `PageReadRange.ownership` states release resources.
- [ ] T032 [US3] Add focused CI/Bazel targets and workflow entries for index-reader, page-selection, Arrow decoder, diagnostics, and race suites in relevant `BUILD.bazel` and CI files.
- [ ] T033 [US3] Add real fixture/object-store acceptance SQL and comparison scenarios to `tests/release-gate/` and populate `specs/009-parquet-index-pruning/evidence/acceptance.md` with result hashes, P50/P95, requests, bytes, and page decisions. (Same-snapshot three-way timing evidence is recorded; release-gate page/request attribution remains pending.)

**Checkpoint**: All three stories pass focused, race, Native-disabled, and real-environment safety checks.

## Phase 6: Polish, Analyze, Converge, and Acceptance

- [X] T034 [P] Run `go test ./pkg/external/parquet/... ./pkg/external/iceberg/... ./pkg/external/scan/...` and affected executor tests; record exact commands/results in `evidence/acceptance.md`.
- [X] T035 [P] Run `go test -race` for the focused packages and update evidence with classified unrelated baseline failures.
- [ ] T036 Run `python3 specs/009-parquet-index-pruning/evidence/validate.py` and the real Catalog/S3 release gate after rebuilding the Lake image; verify result equivalence and redaction/resource checks.
- [X] T037 Run `$speckit-analyze` against spec/plan/tasks/contracts/data-model, resolve every finding in its owning artifact, and record `evidence/analyze-report.md`.
- [ ] T038 Run `$speckit-converge`, append only traceable follow-up tasks, refresh review context, and obtain code review/product acceptance before closing the feature.

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No production dependency; fixture/evidence scaffolding can run in parallel.
- **Foundational (Phase 2)**: Blocks all user stories; contracts and validation tests must be green first.
- **US1 (Phase 3)**: Depends on Foundational; delivers the MVP dictionary/Bloom path.
- **US2 (Phase 4)**: Depends on Foundational and can proceed in parallel with US1 after the shared index adapter is stable; decoder integration consumes US1's metadata contracts.
- **US3 (Phase 5)**: Depends on US1/US2 diagnostics and lifecycle behavior.
- **Polish (Phase 6)**: Depends on all stories and real acceptance evidence.

### User Story Dependencies

- **US1** is the MVP and requires only Foundational contracts.
- **US2** reuses the same `IndexMetadataSet` but is independently testable with page-index fixtures.
- **US3** consumes both stories' decisions and protects existing scan/Native contracts.

### Parallel Opportunities

- T001–T003 can run in parallel.
- T004–T006 can run in parallel before T007 integrates the interfaces.
- T008–T010 can run in parallel; T011 and T012 can then proceed in parallel.
- T016–T019 can run in parallel; T020 and T021 can proceed after the adapter tests are red.
- T026–T029 can run in parallel after US1/US2 lifecycle seams are stable.
- T034 and T035 can run in parallel after implementation; T036 follows the rebuilt release image.

## Parallel Example: User Story 1

```text
Task T008: dictionary fixture/decoding red tests in pkg/external/parquet/index_reader_test.go
Task T009: Bloom header/membership red tests in pkg/external/parquet/index_reader_test.go
Task T010: equality/IN pruning integration red tests in pkg/external/parquet/reader_test.go
```

## Implementation Strategy

### MVP First (User Story 1 only)

1. Complete Setup and Foundational contracts.
2. Implement dictionary and Bloom adapters with negative-only proofs.
3. Validate equality/IN result equivalence and remote-work reduction.
4. Stop at the US1 checkpoint for review before page-selection work.

### Incremental Delivery

1. Add US1 dictionary/Bloom pruning.
2. Add US2 page-index selection and bounded range decoding.
3. Add US3 lifecycle, diagnostics, Native compatibility, and release evidence.
4. Analyze, converge, review, and obtain product acceptance.

### Notes

- `[P]` marks only tasks that can run in parallel without conflicting incomplete files.
- Every task includes an exact path and user-story label where required.
- Tests must be written and observed failing before the corresponding implementation task is considered complete.
- Index metadata is an optimization; residual SQL evaluation and complete-read equivalence remain correctness authorities.
