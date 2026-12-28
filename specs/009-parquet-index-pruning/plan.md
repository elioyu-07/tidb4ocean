# Implementation Plan: Production Parquet Dictionary, Bloom, and Page-Index Pruning

**Branch**: `009-parquet-index-pruning` | **Date**: 2026-12-28 | **Spec**: [spec.md](./spec.md)

## Summary

Add production readers for optional Parquet dictionary, Bloom, ColumnIndex, and
OffsetIndex metadata behind the existing `pkg/external/parquet` seam. Normalize
validated metadata into connector-neutral decisions, use only negative proofs
for dictionary/Bloom and inclusive page bounds for page selection, and route
selected ranges through the existing cancellable/budgeted `ObjectStore` and
`PageManager` paths. Preserve complete SQL residual evaluation and fail-open
fallback whenever optional metadata is absent or cannot be trusted.

## Technical Context

**Language/Version**: Go 1.25.12

**Primary Dependencies**: Apache Arrow Go Parquet v18.0.0 (repository replacement
`github.com/joechenrh/arrow-go/v18`), existing TiDB external scan and diagnostics
packages, S3-compatible `ObjectStore`, `PageManager`, and `pqarrow` decoder.

**Storage**: Remote Parquet objects accessed through the existing `ObjectStore`
`Size`/`ReadRange` interface; no new persistent storage.

**Testing**: Go focused tests, deterministic generated Parquet fixtures, race
tests, existing executor/Native regression, and real REST Catalog plus
S3-compatible release-gate journeys.

**Target Platform**: Linux TiDB server, single physically isolated Lake TiDB
instance, S3-compatible object storage.

**Project Type**: Go database/external-source connector module.

**Performance Goals**: For selective equality/range predicates, reduce remote
bytes, requests, decoded pages, or row groups versus the row-group-only
reference while preserving identical results. No fixed speedup is promised;
release evidence records measured P50/P95 and work deltas.

**Constraints**: No false-negative pruning; unknown/malformed indexes retain
work; existing snapshot/schema/residual contracts remain authoritative; retries,
cancellation, memory, remote-request, and backpressure budgets remain bounded;
Lake Capability disabled leaves Native behavior unchanged.

**Scale/Scope**: Existing single-TiDB Iceberg/Parquet scan path and its current
file/row-group/page manager. No distributed External Scan, writes, delete files,
time travel, or index writing.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **I. Specification First**: PASS — approved `spec.md` and requirements
  checklist precede this plan.
- **II. Bounded Vertical Slices**: PASS — three independently testable stories
  share one feature directory and existing scan seam.
- **III. Contract-First Deep Modules**: PASS — index-reader and page-selection
  contracts define inputs, outputs, fallback, lifecycle, and compatibility before
  implementation.
- **IV. Test-First Observable Behavior**: PASS — each story has red-test,
  focused, negative, lifecycle, and race evidence tasks planned.
- **V. Traceability and Evidence**: PASS — requirements map to contracts,
  tasks, diagnostics, and a real release evidence table.
- **VI. Compatibility/Safety/Fail-Closed**: PASS — no index is a source of truth;
  unsupported metadata falls back, identity mismatches fail closed, and Native
  behavior is explicitly protected.
- **VII. Human Quality Gates**: PASS — spec was approved; plan review remains a
  gate before tasks and implementation.

## Project Structure

### Documentation (this feature)

```text
specs/009-parquet-index-pruning/
├── spec.md
├── plan.md
├── research.md
├── data-model.md
├── contracts/
│   ├── index-reader.md
│   └── page-selection.md
├── quickstart.md
├── checklists/requirements.md
├── evidence/
│   ├── acceptance.md
│   └── validate.py
└── tasks.md                 # generated after plan approval
```

### Source Code (repository root)

```text
pkg/external/parquet/
├── reader.go                 # normalized metadata and pruning contracts
├── arrow_decoder.go          # Arrow reader adapter and selected-page decode seam
├── reader_runtime.go         # scan integration and diagnostics propagation
├── page_manager.go           # bounded remote range/cache behavior
├── index_reader.go           # planned internal Arrow index adapter
├── page_selection.go         # planned predicate-to-page/range selection
├── index_reader_test.go
├── page_selection_test.go
├── arrow_decoder_test.go
└── testdata/                 # generated/indexed/corrupt Parquet fixtures

pkg/external/iceberg/
├── provider.go               # existing pinned context and scan planning integration
└── dynamic_filter_test.go    # existing runtime-filter compatibility coverage

pkg/external/scan/
└── diagnostics.go            # existing redacted scan facts; only additive fields

tests/release-gate/
└── ...                       # existing Catalog/object-store acceptance harness
```

**Structure Decision**: Keep all Parquet-specific parsing, validation, page
selection, and Arrow adaptation in the existing `pkg/external/parquet` deep
module. Iceberg and generic scan packages consume normalized decisions and
existing contracts; they do not import Arrow metadata types or parse Parquet
Thrift structures.

## Implementation Phases

### Phase 0 — Research and compatibility confirmation

- Confirm Arrow replacement APIs for ColumnIndex, OffsetIndex, Bloom, and
  dictionary pages; document supported Data Page V1/V2 and compression forms.
- Confirm whether the high-level Arrow reader can honor non-contiguous page
  selections; if not, choose the smallest internal page-selection adapter at the
  Parquet seam.
- Define exact redacted diagnostics and evidence fields before implementation.

### Phase 1 — Index metadata adapter (US1 foundation)

- Add test-first real-fixture coverage for dictionary pages, Bloom filters,
  ColumnIndex/OffsetIndex, absent metadata, malformed ranges, and type mismatch.
- Implement normalized `IndexMetadataSet` loading through Arrow and
  `remoteReaderAtSeeker`/`PageManager` with bounded reads and classified errors.
- Replace the current unavailable Bloom placeholder only when a validated filter
  can be supplied; retain conservative behavior otherwise.

### Phase 2 — Equality/IN pruning (US1)

- Integrate dictionary and Bloom negative proofs with existing row-group
  predicate evaluation and diagnostics.
- Preserve min/max and residual fallback ordering; add equality/IN result and
  remote-work equivalence tests.

### Phase 3 — Page selection and range decoding (US2)

- Normalize page bounds and offsets into validated `PageIndexEntry` values.
- Implement safe predicate-to-page selection, coalescing only within existing
  request/memory budgets.
- Integrate selected ranges with the decoder without dropping projection or
  residual columns; preserve physical row order and support early LIMIT close.
- Add Data Page V1/V2, compressed page, sparse match, malformed index, and
  partial-range tests.

### Phase 4 — Diagnostics, lifecycle, and release gate (US3)

- Add additive redacted page/index facts to scan diagnostics and EXPLAIN.
- Exercise cancellation, timeout, retries, backpressure, cache, memory and
  remote-request budgets, race tests, and Native-disabled regression.
- Run the real Catalog/object-storage matrix and populate acceptance evidence.

### Phase 5 — Analyze, Converge, and product acceptance

- Run Spec-Kit analyze after task generation and resolve every finding in its
  owning artifact.
- Run implement one bounded phase at a time, then append-only converge.
- Obtain code review and product acceptance before claiming P3 closure.

## Complexity Tracking

No constitution violations are expected. The plan adds two internal modules
inside the existing Parquet deep module rather than widening generic planner or
executor interfaces.
