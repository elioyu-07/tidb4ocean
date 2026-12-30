---

description: "Dependency-ordered tasks for Iceberg table semantics and metadata-aware planning"
---

# Tasks: Iceberg Table Semantics and Metadata-Aware Planning

**Input**: Design documents from `/specs/007-iceberg-table-semantics/`

**Prerequisites**: `spec.md`, approved `checklists/requirements.md`, `plan.md`,
`research.md`, `data-model.md`, `contracts/`, and `quickstart.md`.

**Traceability**: Every task cites the owning user story and/or FR/SC. Tests
must be written first and observed failing before the minimal implementation is
added.

## Phase 1: Setup and Baseline

**Purpose**: Freeze current behavior and establish fixture/evidence ownership.

- [x] T001 [P] Record the current external/planner/executor focused baseline,
  dependency-boundary result, current commit, and known unrelated repository
  failures in `specs/007-iceberg-table-semantics/evidence/baseline.md` (FR-012,
  SC-007).
- [x] T002 [P] Inventory the existing Iceberg REST, manifest, Parquet, and real
  release fixtures in `pkg/external/iceberg/testdata/`,
  `pkg/external/parquet/testdata/`, and `tests/release-gate/fixtures/`; identify
  the missing two-spec, field-rename, metric-unknown, delete-content, and
  unsupported-v4 cases (SC-001–SC-004).
- [x] T003 [P] Add an ownership/compatibility note to
  `specs/007-iceberg-table-semantics/quickstart.md` and the affected design/ADR
  links stating that specs 003/005/006 remain authoritative for generic scan,
  join, runtime, and batch behavior (FR-008, Constitution II/III).

**Checkpoint**: Baseline and scope are reproducible; no production behavior is
changed by Phase 1.

## Phase 2: Foundational Contract Tests and Models

**Purpose**: Define the metadata identity, unknown-value, and fail-closed
contracts before connector integration. This phase blocks user-story work.

### Contract tests first (must fail before implementation)

- [x] T004 [P] Add Iceberg metadata model tests in
  `pkg/external/iceberg/metadata_model_test.go` for format v1-v3 validation,
  schema field-ID uniqueness, partition-spec/source-field bindings, current
  snapshot/manifest identity, and unsupported v4/content errors (FR-001,
  FR-014).
- [x] T005 [P] Add field-ID binding tests in
  `pkg/external/iceberg/schema_context_test.go` for rename, reorder, add/drop,
  duplicate IDs, missing IDs, and ordinal-only mapping rejection (FR-002,
  SC-003).
- [x] T006 [P] Add inclusive projection contract tests in
  `pkg/external/iceberg/partition_projection_test.go` for identity,
  truncate, bucket, year/month/day/hour, void/unknown transforms, NULL/NaN,
  negative values, timezone boundaries, and multiple partition specs (FR-003,
  SC-001, SC-009).
- [x] T007 [P] Add manifest metrics tests in
  `pkg/external/iceberg/metadata_metrics_test.go` for record/file size,
  value/null/NaN counts, field-ID keyed lower/upper bounds, malformed bytes,
  overflow, and explicit unknown values (FR-004/FR-005, SC-005).
- [x] T008 [P] Add source-neutral planner facts tests in
  `pkg/external/external_stats_test.go` and
  `pkg/planner/core/external_stats_test.go` for known rows/bytes, unknown
  reasons, provenance, pinned identity, and conservative fallback without a
  concrete connector import (FR-008, SC-005).
- [x] T009 [P] Add unsupported metadata tests in
  `pkg/external/iceberg/unsupported_metadata_test.go` proving active delete
  content, v4/root-manifest content, invalid spec/schema/snapshot identity, and
  duplicate live files fail before a batch is delivered (FR-006, FR-010,
  FR-014).

### Foundational implementation

- [x] T010 Implement validated Iceberg metadata/partition/schema model types in
  `pkg/external/iceberg/metadata_model.go` and `pkg/external/iceberg/schema_context.go`
  until T004/T005 pass (data-model: IcebergTableMetadata,
  IcebergFieldBinding, IcebergPartitionSpec).
- [x] T011 Implement stable unsupported-metadata error classes and validation
  helpers in `pkg/external/iceberg/errors.go`; ensure redacted errors contain no
  endpoint, path, secret, signed URL, or SQL (FR-009/FR-010/FR-014).
- [x] T012 Define the source-neutral external statistics envelope and validation
  in `pkg/external/external_stats.go`, with planner adapter tests/changes kept
  in `pkg/planner/core/external_stats.go` (FR-004/FR-005/FR-008).
- [x] T013 Run the foundational contract slice and record the red-to-green
  transition in `specs/007-iceberg-table-semantics/evidence/foundation.md`:
  `go test ./pkg/external/iceberg ./pkg/external ./pkg/planner/core -run
  'Test(IcebergMetadata|FieldID|PartitionSpec|InclusiveProjection|ManifestMetrics|ExternalStats|Unsupported)' -count=1`.

**Checkpoint**: Models, errors, and source-neutral stats contracts are stable;
user stories can proceed in dependency order.

## Phase 3: User Story 1 — Prune Iceberg Files with Correct Partition Semantics (P1)

**Goal**: Use the partition spec that wrote each manifest and apply only
inclusive, field-ID-aware pruning while preserving complete SQL residuals.

**Independent Test**: Run the deterministic transform matrix and compare every
optimized query with a complete-read reference; verify selected/pruned/uncertain
files and no false-negative pruning.

### Tests first

- [x] T014 [P] [US1] Extend `pkg/external/iceberg/partition_projection_test.go`
  with multi-spec snapshots, spec evolution, bucket hash vectors, truncate
  negative vectors, temporal transform boundaries, and unsupported-transform
  retention (FR-003, SC-001, SC-009).
- [x] T015 [P] [US1] Add manifest-task identity tests in
  `pkg/external/iceberg/manifest_avro_test.go` for writing `partition-spec-id`,
  schema ID, content, live status, duplicate-file detection, and field-ID keyed
  partition tuples (FR-001/FR-002/FR-006).
- [x] T016 [P] [US1] Add provider integration tests in
  `pkg/external/iceberg/catalog_test.go` and `pinned_reader_test.go` proving
  inclusive projection prunes only safe files, retains complete residuals, and
  never reloads a newer snapshot (FR-003/FR-006/FR-007).

### Implementation

- [x] T017 [US1] Extend `pkg/external/iceberg/rest_catalog.go` metadata types and
  REST decoding to retain format version, all schemas, partition specs,
  partition fields/transforms, default/current spec IDs, and snapshot schema/
  manifest references (FR-001, FR-014).
- [x] T018 [US1] Implement Iceberg field-ID binding and logical-column mapping in
  `pkg/external/iceberg/schema_context.go`; preserve IDs through rename/reorder
  and reject ambiguous/ordinal-only mappings (FR-002, SC-003).
- [x] T019 [US1] Implement transform parsing/evaluation and inclusive predicate
  projection in `pkg/external/iceberg/partition_spec.go` and
  `pkg/external/iceberg/partition_projection.go`, including Iceberg bucket and
  truncate semantics and conservative unknown handling (FR-003).
- [x] T020 [US1] Extend `pkg/external/iceberg/manifest_avro.go` and
  `pkg/external/iceberg/scan_reader.go` to preserve writing spec ID, schema ID,
  content type, and field-ID keyed partition values on every `ScanTask` (FR-001,
  FR-002, FR-006).
- [x] T021 [US1] Update `pkg/external/iceberg/provider.go` planning to select the
  correct spec per manifest, apply inclusive projection before opening Parquet,
  retain unsupported predicates as residual SQL, and emit redacted metadata
  decisions (FR-003/FR-007/FR-009).
- [x] T022 [US1] Run the US1 independent gate and record result equivalence,
  file counts, and decisions in `specs/007-iceberg-table-semantics/evidence/us1-partition.md`.

**Checkpoint**: User Story 1 is independently demonstrable: safe partition
pruning works for multiple specs and all uncertain cases remain correct.

## Phase 4: User Story 2 — Map Field IDs and Feed Manifest Metrics to Planning (P1)

**Goal**: Normalize Iceberg data-file metrics and expose rows/bytes/provenance to
existing planner policy without connector-specific dependencies.

**Independent Test**: Use field-ID keyed metrics and a renamed field; compare
normalized facts, EXPLAIN, and planner fallback with an independent metadata
reference.

### Tests first

- [x] T023 [P] [US2] Add Avro metric decoding fixtures/tests in
  `pkg/external/iceberg/metadata_metrics_test.go` for field-ID maps,
  single-value bound decoding, file size, record count, null/NaN/value counts,
  missing metrics, and malformed metrics (FR-004/FR-005, SC-003/SC-005).
- [x] T024 [P] [US2] Add planner integration tests in
  `pkg/planner/core/external_stats_test.go` and
  `pkg/planner/core/explain_join_test.go` proving known rows/bytes improve
  external cost inputs, unknown metrics select conservative behavior, and
  provenance/unknown reasons appear in EXPLAIN (FR-008/FR-009, SC-005).
- [x] T025 [P] [US2] Add field-evolution execution tests in
  `pkg/external/iceberg/provider_context_test.go` and
  `pkg/external/parquet/reader_test.go` for renamed/reordered fields, missing
  optional columns, and no ordinal misbinding (FR-002, SC-003).

### Implementation

- [x] T026 [US2] Implement type-aware Iceberg metric normalization in
  `pkg/external/iceberg/metadata_metrics.go`, preserving unknown states and
  metric provenance (FR-004/FR-005).
- [x] T027 [US2] Extend `pkg/external/iceberg/manifest_avro.go` and
  `pkg/external/iceberg/scan_reader.go` to decode/attach normalized metrics,
  preserve field IDs, and reject invalid counts/duplicate live files (FR-004,
  FR-006).
- [x] T028 [US2] Connect normalized planner facts to statement/physical plan
  construction through the source-neutral seam in
  `pkg/external/catalog_context.go`,
  `pkg/planner/core/operator/logicalop/logical_datasource.go`, and
  `pkg/planner/core/physical_plans.go`; avoid serializing raw paths or large
  metric maps into worker context (FR-008, FR-009).
- [x] T029 [US2] Update `pkg/planner/core/external_stats.go` and
  `pkg/planner/core/explain.go` to consume rows/bytes/provenance/unknown reasons
  without importing concrete Iceberg/Parquet packages and without treating
  unknown values as zero (FR-008/FR-009, SC-005/SC-006).
- [x] T030 [US2] Run the US2 independent gate and record planner/EXPLAIN results
  in `specs/007-iceberg-table-semantics/evidence/us2-metrics.md`.

**Checkpoint**: User Story 2 is independently demonstrable: field-ID metrics
are normalized and consumed by generic planner policy with conservative fallback.

## Phase 5: User Story 3 — Fail Closed and Explain Metadata Decisions (P1)

**Goal**: Unsupported content, identity mismatches, and lifecycle races never
produce misleading rows; all safe uncertainty is observable.

**Independent Test**: Exercise delete manifests, v4 content, malformed metadata,
cancellation, early LIMIT close, and Native-disabled queries; verify classified
errors, no partial results, cleanup, and redaction.

### Tests first

- [x] T031 [P] [US3] Add delete/v4 fail-closed tests in
  `pkg/external/iceberg/manifest_avro_test.go`,
  `pkg/external/iceberg/unsupported_metadata_test.go`, and
  `pkg/executor/external_table_test.go` (FR-010/FR-014, SC-004).
- [x] T032 [P] [US3] Add identity/snapshot/schema/spec mismatch tests in
  `pkg/external/iceberg/pinned_reader_test.go`,
  `pkg/external/scan/model_test.go`, and
  `pkg/executor/external_table_context_test.go` (FR-006, SC-004).
- [x] T033 [P] [US3] Add cancellation, early-close, race, and native-disabled
  tests in `pkg/external/scan/parallel_controller_test.go`,
  `pkg/external/iceberg/provider_context_test.go`, and
  `pkg/executor/external_runtime_disabled_test.go` (FR-011/FR-012, SC-007).
- [x] T034 [P] [US3] Add diagnostics redaction tests for field IDs, metric
  provenance, fallback classes, and unsupported metadata in
  `pkg/external/scan/diagnostics_test.go`,
  `pkg/external/diagnostics_test.go`, and
  `pkg/planner/core/explain_join_test.go` (FR-009, SC-006).

### Implementation

- [x] T035 [US3] Implement delete/content/version validation in
  `pkg/external/iceberg/manifest_avro.go` and provider planning so active
  position/equality deletes or v4/root-manifest forms return stable errors before
  any batch is delivered (FR-010/FR-014).
- [x] T036 [US3] Thread spec/schema/snapshot identity validation through
  `pkg/external/iceberg/provider.go`, `pkg/external/iceberg/scan_reader.go`,
  `pkg/external/scan/model.go`, and executor context restoration; never refresh
  or substitute metadata after mismatch (FR-006).
- [x] T037 [US3] Preserve existing cancellation, retry, backpressure, batch
  ownership, early-close, and Lake-disabled paths while attaching metadata
  decisions; prove all permits/readers release on terminal errors (FR-011/FR-012).
- [x] T038 [US3] Expose redacted metadata decisions and stable fallback/error
  classes in EXPLAIN/runtime diagnostics, including selected/pruned/uncertain
  units and provenance (FR-009, SC-006).
- [x] T039 [US3] Run the US3 independent gate and record fault/lifecycle/native
  evidence in `specs/007-iceberg-table-semantics/evidence/us3-safety.md`.

**Checkpoint**: User Story 3 is independently demonstrable: unsafe metadata
fails closed, safe uncertainty falls back correctly, and diagnostics are useful.

## Phase 6: Polish, Real Acceptance, and Convergence

- [x] T040 [P] Add/refresh deterministic fixtures and expected hashes under
  `pkg/external/iceberg/testdata/` and update `tests/release-gate/fixtures/README.md`
  for two partition specs, field evolution, metrics, and unsupported content
  (SC-001–SC-004).
- [x] T041 [P] Update `docs/design/2026-12-24-catalog-native-iceberg-architecture.md`,
  `GLOSSARY.md`, and affected ADR links with field-ID, partition-spec, metric
  provenance, and v1-v3 boundary terminology (Constitution V/VI).
- [x] T042 Run the complete focused/race/dependency quickstart commands and
  record exact results and unrelated baseline exclusions in
  `specs/007-iceberg-table-semantics/evidence/acceptance.md` (FR-013, SC-007).
- [x] T043 Run the real Catalog/S3/TiKV release journey from `quickstart.md` with
  transform pruning, metric/EXPLAIN evidence, field rename/reorder, cancellation,
  Native-disabled checks, and unsupported delete/v4 checks; record P50/P95,
  files, rows, bytes, requests, and result hashes in
  `specs/007-iceberg-table-semantics/evidence/performance.md` (FR-013, SC-001/SC-002/SC-007).
- [x] T044 Run Spec Kit analyze against `spec.md`, `plan.md`, `tasks.md`,
  contracts, and data model; resolve every finding in its owning artifact and
  record the report in `specs/007-iceberg-table-semantics/evidence/analyze-report.md`
  (Constitution V/VII).
- [ ] T045 Run Spec Kit converge, append only traceable remaining tasks, refresh
  review context, obtain code review and product acceptance, and close the
  feature only when all release gates are satisfied (SC-008, Constitution VII).

## Dependencies & Execution Order

### Phase Dependencies

- **Phase 1**: No implementation dependency; freezes the baseline.
- **Phase 2**: Depends on Phase 1 and blocks all user stories.
- **Phase 3 (US1)**: Depends on Phase 2; establishes field/spec/pruning facts.
- **Phase 4 (US2)**: Depends on Phase 2 and the metadata identity from US1;
  planner integration starts after normalized model contracts are green.
- **Phase 5 (US3)**: Depends on US1/US2 metadata outputs and protects their
  unsafe/error paths.
- **Phase 6**: Depends on all desired user stories and focused gates.

### User Story Dependencies

- **US1** is the MVP and must complete before real multi-spec acceptance.
- **US2** consumes US1 field/spec identity but remains independently testable
  with deterministic metadata fixtures.
- **US3** consumes both outputs to enforce fail-closed behavior and diagnostics.

### Parallel Opportunities

- T004–T009 can run in parallel because they are test-only files.
- T014–T016 can run in parallel after Phase 2.
- T023–T025 can run in parallel before US2 implementation.
- T031–T034 can run in parallel before US3 implementation.
- T040–T041 can run in parallel with evidence preparation after implementation.

## Implementation Strategy

### MVP First (US1)

1. Complete baseline and foundational contracts.
2. Implement field-ID/spec/transform semantics and validate US1 independently.
3. Stop for a checkpoint review before planner metrics integration.

### Incremental Delivery

1. US1 reduces scan work safely and proves inclusive projection.
2. US2 adds planner-quality rows/bytes facts and EXPLAIN provenance.
3. US3 hardens unsupported semantics, cancellation, redaction, and Native
   compatibility.
4. Run the real release journey, analyze, converge, review, and acceptance.

### TDD Rule

For every implementation task, add the corresponding test task first, run it
red, implement the smallest change, run it green, then refactor without changing
observable semantics. Do not mark a task complete from a code diff alone; attach
exact command/result evidence.

## P0 repair — [#56](https://github.com/elioyu-07/tidb4ocean/issues/56) (2026-12-30)

- [x] T046 Reproduce old-file misbinding at the reader boundary in pkg/external with real Parquet, including negative controls (FR-001/002/006).
- [x] T047 Bind pinned IDs through pkg/external/iceberg and map file projections and predicates in pkg/external/parquet (FR-002/006/007).
- [ ] T048 Compare evolved scans, filters and Hybrid results; record evidence and exclusions (SC-003/004).

T046/T047 focused evidence is recorded in `evidence/p0-field-id.md`. T048 remains
open until the mixed-file/reused-field SQL and Hybrid comparison is reproducible
from a checked-in command or fixture rather than an untracked local audit script.
