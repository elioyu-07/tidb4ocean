# Implementation Plan: P3 External Scan Read-Path Optimizations

**Branch**: `004-scan-read-path-optimization` | **Date**: 2026-12-26 | **Spec**: [spec.md](./spec.md)

## Summary

Implement five OceanBase-inspired improvements behind existing TiDB External Scan seams: a bounded statement-scoped range/page manager, version-aware bounded page cache, bounded local metadata pruning, an optional columnar batch payload with row compatibility, and a real Catalog/S3 acceptance gate. The default path remains unchanged unless optimization options are explicitly enabled. All work is P3 single-TiDB; no P4 worker assignment or distributed execution is introduced.

## Technical Context

**Language/Version**: Go 1.25.12

**Primary Dependencies**: Existing `pkg/external` contracts, `pkg/external/parquet` Arrow Parquet reader and `ObjectStore`, `pkg/external/iceberg` Catalog provider, `pkg/external/scan` budgets/controller/diagnostics, TiDB `types.Datum`, `context.Context`, AWS SDK v2 S3 adapter. No new runtime dependency.

**Storage**: Read-only Iceberg metadata from Catalog and Parquet objects in configured S3-compatible object storage; in-process bounded page cache only in this slice.

**Testing**: Go focused tests, contract tests, race tests, existing executor/Native regression, deterministic counting ObjectStore fixtures, and real Catalog/S3-compatible acceptance evidence.

**Target Platform**: Linux TiDB server in one physically isolated Lake instance; Native instances must remain unchanged with Lake Capability disabled.

**Project Type**: Database engine / Go library and executor integration.

**Performance Goals**: Reduce remote request count, read-phase latency, and repeated-scan bandwidth for sequential/repeated scenarios where the optimization is applicable; report measured P50/P95 deltas rather than assuming a fixed percentage. Keep active metadata workers and cache bytes within configured limits.

**Constraints**: Exact byte-range and SQL-result semantics; bounded coalescing, prefetch, cache, workers, memory, retries, and cancellation; no stale/cross-tenant cache reuse; no silent partial result; no secrets in keys/diagnostics; no P4 worker assignment, Exchange, distributed Join/Aggregation, writes, delete files, time travel, or cross-storage transactions.

**Scale/Scope**: Parquet objects with many row groups, sequential and sparse reads, repeated statements, concurrent tenants/queries, cancellation/early close, and metadata lists from small to large enough to justify bounded local parallelism.

## Constitution Check

*GATE: pass before Phase 0 research; re-check after Phase 1 design.*

- **Specification First**: PASS — `spec.md` defines five independently testable stories, FR-001–FR-019, SC-001–SC-008, and explicit P3/P4 boundaries.
- **Bounded Vertical Slices**: PASS — page management/cache, metadata pruning, columnar compatibility, and acceptance each have a bounded story and can be demonstrated independently.
- **Contract-First Deep Modules**: PASS — page manager, page cache, metadata pruning, columnar batch, and acceptance contracts are documented before implementation.
- **Test-First and Observable Behavior**: PASS — every story has deterministic correctness, negative, cancellation/cleanup, and measurement journeys; diagnostics include requests, bytes, cache, pruning, and phase data.
- **Traceability and Evidence**: PASS — plan, data model, contracts, quickstart, tasks, tests, and evidence paths will map each FR/SC to implementation work.
- **Compatibility, Security, and Fail-Closed**: PASS — optimization is opt-in, row compatibility remains, cache keys require version/isolation, uncertain metadata is retained, and failures cannot silently return partial rows.
- **Human Quality Gates**: PASS — requirements checklist was reviewed and approved by the human before planning; implementation remains gated by task/analyze/converge and product acceptance.

## Project Structure

### Documentation (this feature)

```text
specs/004-scan-read-path-optimization/
├── spec.md
├── plan.md
├── research.md
├── data-model.md
├── contracts/
│   ├── page-manager.md
│   ├── page-cache.md
│   ├── metadata-pruning.md
│   ├── columnar-batch.md
│   └── acceptance.md
├── quickstart.md
├── checklists/requirements.md
├── evidence/perf-p3-read-path.md
└── tasks.md
```

### Source Code (repository root)

```text
pkg/external/
├── external.go                         # optional ColumnarBatch and batch lifecycle
├── parquet/
│   ├── arrow_decoder.go                # read options, managed ReaderAt, columnar output
│   ├── page_manager.go                 # bounded coalescing/prefetch and metrics
│   ├── page_cache.go                   # versioned bounded LRU
│   ├── reader.go                       # bounded metadata pruning integration
│   └── *_test.go                       # public-seam and failure tests
├── iceberg/
│   └── catalog.go                      # pinned metadata planning integration (if needed)
└── scan/
    ├── budget.go                       # reuse resource permits
    ├── controller.go                   # lifecycle/cancellation reuse
    └── diagnostics.go                  # request/cache/pruning metrics

specs/004-scan-read-path-optimization/
└── evidence/perf-p3-read-path.md       # baseline/optimized release evidence
```

**Structure Decision**: Extend the existing External Source and Parquet adapter seams. Keep page/cache implementation in `pkg/external/parquet`; keep the common `ColumnarBatch` contract in `pkg/external` without importing Arrow. Reuse existing scan budgets/controller instead of adding a second scheduler.

## Architecture and Execution Flow

1. **Read options** are statement-scoped and default to direct range reads, zero prefetch, and no cache.
2. **Arrow decoder** builds a managed `ReaderAtSeeker` when options are enabled. The manager aligns and coalesces bounded page ranges, consults a versioned cache, and optionally schedules a bounded following-page prefetch. It records remote request/byte/cache metrics in the existing scan phase context.
3. **Footer/data reads** retain exact `ReadAt` semantics. Retry and remote-request budget acquisition remain in the existing path; manager failures bypass safely or return classified errors according to the contract.
4. **Metadata pruning** inspects one footer/snapshot and invokes a serial or bounded worker helper based on unit count and configured threshold. Results are restored to input order and passed to the existing row-group decoder; data pages are not opened by metadata workers.
5. **Columnar output** is opt-in at the decoder. The `ExternalBatch` can carry a source-neutral columnar payload; row consumers call one materialization method and continue receiving the existing `Rows` view. Release/cancellation closes the payload owner.
6. **Diagnostics/evidence** aggregate request, byte, cache, pruning, conversion, and phase timings. The real acceptance matrix compares baseline and optimized modes against one pinned Catalog snapshot and reference results.

## Phase 0 — Research Outputs

Phase 0 is captured in [research.md](./research.md). It records code-level findings and decisions for range management, cache identity, metadata concurrency, columnar compatibility, and real acceptance. No unresolved `NEEDS CLARIFICATION` remains.

## Phase 1 — Design Outputs

- [data-model.md](./data-model.md): RemotePage, PageCacheEntry/Key, PrefetchWindow, MetadataWorkUnit, ColumnarBatch, AcceptanceRun.
- [contracts/page-manager.md](./contracts/page-manager.md): exact byte semantics, bounds, cancellation, and ownership.
- [contracts/page-cache.md](./contracts/page-cache.md): versioned key, isolation, capacity, eviction, and failure behavior.
- [contracts/metadata-pruning.md](./contracts/metadata-pruning.md): serial threshold, worker cap, order, cancellation, and P3 boundary.
- [contracts/columnar-batch.md](./contracts/columnar-batch.md): optional payload, lazy row view, fallback, and release.
- [contracts/acceptance.md](./contracts/acceptance.md): real Catalog/S3 evidence fields and pass gate.
- [quickstart.md](./quickstart.md): focused, race, deterministic, and real release commands.

## Phase 2 — Implementation Sequence

1. Foundation: read options, metrics, page/cache contracts, and red tests.
2. US1: bounded page manager with exact slicing, coalescing, prefetch, cancellation, and direct fallback.
3. US2: version provider and bounded LRU page cache with isolation/invalidation.
4. US3: bounded metadata-pruning helper and Reader integration using existing budgets.
5. US4: optional ColumnarBatch payload, Arrow decoder path, compatibility materialization, and lifecycle tests.
6. US5: acceptance harness/evidence, Native regression, race/CI, and release gate.

## Constitution Re-check (post-design)

- **Specification First / bounded slice**: PASS — all requested mechanisms are bounded and explicitly exclude P4 distributed execution.
- **Contract-first**: PASS — contracts define inputs, outputs, errors, cancellation, ordering, ownership, and compatibility before code.
- **Test-first / evidence**: PASS — tasks will add public-seam red tests and real acceptance evidence.
- **Security / fail-closed**: PASS — version/isolation keys, redaction, safe bypass, and no silent partial results are explicit.
- **Human gates**: PASS — requirements checklist is human-approved; implementation still requires analyze findings to be resolved and converge/product acceptance before closure.

## Complexity Tracking

No constitution violations. The optional columnar payload is a compatibility extension rather than a replacement contract, and page/cache/metadata work stays behind existing seams.
