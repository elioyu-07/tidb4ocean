# Feature Specification: P3 External Scan Read-Path Optimizations

**Feature Branch**: `004-scan-read-path-optimization`

**Created**: 2026-12-26

**Status**: Accepted (2026-12-31 manual closure)

**Input**: User description: "Use Spec Kit to complete the OceanBase-inspired page management, versioned page cache, bounded metadata pruning, columnar batch, and real Catalog/S3 acceptance improvements for the P3 single-TiDB external scan."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Reduce remote range-read overhead (Priority: P1)

As a SQL user scanning an Iceberg/Parquet external table, I want adjacent remote reads to be combined and useful following pages fetched within a bounded window, so that latency and request count decrease without changing rows or bytes returned.

**Why this priority**: The current reader performs one remote range request for many Arrow reads and has no read-ahead. This is the most isolated optimization and can improve scans without changing SQL or connector contracts.

**Independent Test**: Run the same deterministic multi-row-group queries against a counting S3-compatible store with read-path optimization disabled and enabled. Compare request count, transferred bytes, phase latency, result rows, NULLs, and ordering.

**Acceptance Scenarios**:

1. **Given** adjacent reads within one object, **When** the decoder requests them, **Then** the reader may serve them from one bounded combined range without changing the requested byte contents.
2. **Given** sequential page consumption, **When** the current page is read, **Then** a bounded number of following pages may be fetched asynchronously and no unbounded work is started.
3. **Given** a sparse or random access pattern, **When** pages are requested, **Then** the reader avoids fetching unrelated ranges and returns the exact requested bytes.
4. **Given** a remote read error or cancellation, **When** a merged or prefetched request is in flight, **Then** all work stops promptly and no partial query result is delivered.

### User Story 2 - Reuse validated remote pages safely (Priority: P1)

As an operator running repeated queries over stable external objects, I want previously fetched pages reused while object versions remain unchanged, so that repeated scans consume less remote bandwidth and latency without serving stale data.

**Why this priority**: Page management removes redundant requests within one read. A version-aware cache removes redundant requests across statements and is the next directly reusable OceanBase mechanism.

**Independent Test**: Execute repeated scans against an object store that exposes stable and changed object versions. Verify cache hits for the same version, misses after version changes, bounded capacity/eviction, tenant isolation, and identical query results.

**Acceptance Scenarios**:

1. **Given** the same object version and page range was fetched previously, **When** a later scan requests it, **Then** the page can be served from cache without a remote read.
2. **Given** an object content/version token changes, **When** a later scan requests the same range, **Then** the old page is not reused.
3. **Given** cache capacity or tenant limits are reached, **When** a new page is inserted, **Then** eviction is bounded and observable; the query remains correct.
4. **Given** cache metadata is unavailable or malformed, **When** a scan runs, **Then** the reader bypasses the cache safely rather than guessing object identity.

### User Story 3 - Parallelize only safe metadata pruning (Priority: P2)

As an operator scanning many files or row groups, I want metadata inspection and pruning to use bounded local concurrency, so that planning latency improves while remote data reads, resource budgets, snapshot identity, and result ordering remain safe.

**Why this priority**: The repository already has a bounded scan controller and budgets. Reusing those lifecycle rules for manifest/footer/row-group metadata avoids introducing an unbounded worker model while improving large-table planning.

**Independent Test**: Run small, medium, and large deterministic tables with metadata pruning enabled. Verify the small table stays serial, the large table uses at most the configured worker count, all selected/pruned decisions match serial reference decisions, permits are released on cancellation, and data-page reads are not started solely by metadata workers.

**Acceptance Scenarios**:

1. **Given** a table below the configured parallelism threshold, **When** metadata is inspected, **Then** it runs serially with no extra worker overhead.
2. **Given** a table above the threshold, **When** metadata is inspected, **Then** at most the configured number of local workers run and every unit is classified exactly once.
3. **Given** concurrent metadata work is cancelled or one unit fails, **When** the statement closes, **Then** workers stop, permits release, and no silent partial result is returned.
4. **Given** the same pinned Catalog snapshot and schema, **When** serial and bounded-parallel pruning run, **Then** they produce identical decisions and diagnostics.

### User Story 4 - Preserve a columnar batch through the scan seam (Priority: P2)

As a SQL user scanning wide or large Parquet batches, I want the scan path to retain columnar values until a consumer actually needs row materialization, so that conversion and allocation overhead decrease without changing the existing row-oriented compatibility path.

**Why this priority**: OceanBase's vector batches avoid repeated row construction, but this repository's public batch contract is row-oriented. An optional compatibility path is required before any executor-wide switch.

**Independent Test**: Run wide, narrow, NULL-heavy, and mixed-type Parquet scans through the columnar-enabled and row-compatible paths. Verify identical rows/types/NULLs/order, lower conversion/allocation work for the enabled path, cancellation/early-close cleanup, and automatic fallback for unsupported types or consumers.

**Acceptance Scenarios**:

1. **Given** a connector and consumer that support columnar batches, **When** a scan runs, **Then** the batch remains columnar across the source seam until an explicit row conversion is requested.
2. **Given** a consumer that only supports row batches, **When** a scan runs, **Then** the reader falls back to the existing row contract with identical results.
3. **Given** an unsupported type or conversion error, **When** a columnar batch is produced, **Then** the reader fails closed or uses the safe row fallback according to the classified policy; it never drops rows.
4. **Given** a LIMIT, cancellation, or early close, **When** a columnar batch is partially consumed, **Then** buffers are released and no background conversion continues.

### User Story 5 - Prove the optimization on a real release path (Priority: P1)

As a release owner, I want a repeatable real Catalog and S3-compatible acceptance journey that compares baseline and optimized scans, so that performance claims are backed by end-to-end evidence rather than synthetic benchmarks.

**Why this priority**: The optimization is not complete until correctness, resource bounds, and performance are demonstrated through the same Catalog/object-store path used in production.

**Independent Test**: Run the documented acceptance matrix against a physically isolated Lake TiDB, real Catalog, and S3-compatible object store. Record baseline versus optimized P50/P95 latency, request count, bytes, cache hit/miss, phase timing, rows, and pruning decisions, then compare results with a reference query.

**Acceptance Scenarios**:

1. **Given** a real Catalog snapshot and Parquet objects, **When** the matrix runs, **Then** every query records catalog/manifest/footer/read/decode/convert phases and exact result equivalence.
2. **Given** optimization disabled and enabled for the same snapshot, **When** the matrix runs, **Then** the report includes comparable repetitions, medians/percentiles, remote requests, transferred bytes, and cache statistics.
3. **Given** a metadata failure, version change, cancellation, or early close, **When** the acceptance journey runs, **Then** it records classified fallback/error behavior and verifies no partial result or leaked resource.
4. **Given** a Native TiDB instance with Lake Capability disabled, **When** the regression journey runs, **Then** native plans/results/resources remain unchanged.

### Edge Cases

- A merged range crosses an object boundary, footer boundary, compressed page boundary, or requested range end.
- Prefetch is wasted because of random access, query cancellation, LIMIT early close, or a consumer that stops early.
- Object ETag/content digest/Last-Modified is absent, weak, or changes during a scan.
- Cache entries from different tenants, credentials, endpoints, page sizes, or object versions collide.
- A cache is full, an insertion races with eviction, or an entry is corrupt/truncated.
- Metadata workers encounter malformed footer/index data, duplicate work, or one slow remote request.
- The same query is run with different projections, residual filters, limits, or pinned snapshots.
- Columnar values include NULLs, nested/unsupported types, variable-width strings, or very wide rows.
- A query is cancelled during coalesced read, prefetch, cache lookup, metadata planning, conversion, or early close.
- A real acceptance environment has unavailable credentials, stale Catalog metadata, or non-production object-store behavior.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The scan reader MUST preserve exact byte-range semantics when combining adjacent remote reads; no byte outside the requested object range may be returned.
- **FR-002**: The scan reader MUST bound range coalescing by a configurable maximum size and MUST expose request-count and transferred-byte diagnostics.
- **FR-003**: The scan reader MUST bound prefetch by a configurable window, avoid duplicate in-flight fetches, and stop prefetch promptly on cancellation, early close, or LIMIT completion.
- **FR-004**: The scan reader MUST retain a safe serial/range-read fallback when coalescing or prefetch is disabled, unsupported, or fails.
- **FR-005**: A page cache MUST bind every entry to an object identity token, byte range/page size, and tenant or credential isolation context before reuse.
- **FR-006**: The page cache MUST reject or bypass entries whose object version token, range, page size, or isolation context does not match the request.
- **FR-007**: The page cache MUST have bounded capacity, deterministic eviction behavior, and hit/miss/eviction diagnostics; it MUST not grow without limit.
- **FR-008**: Cache failures, corruption, and unavailable version metadata MUST preserve correctness through bypass or a classified fail-closed error according to policy; stale data MUST never be returned silently.
- **FR-009**: Metadata pruning MUST use bounded local concurrency only for Catalog/manifest/footer/row-group metadata work and MUST NOT start unbounded data-page reads.
- **FR-010**: Metadata pruning MUST produce the same selected, pruned, retained-uncertain, and fallback decisions as the serial reference for one pinned snapshot and schema.
- **FR-011**: Metadata workers MUST honor existing query/instance budgets, cancellation, backpressure, retries, and early-close cleanup, and MUST release all permits on every terminal path.
- **FR-012**: Metadata pruning MUST use a serial path for inputs below a configured threshold and MUST cap active workers at the configured limit for larger inputs.
- **FR-013**: The scan seam MUST support an optional columnar batch representation without removing the existing row-oriented batch contract.
- **FR-014**: Columnar and row-oriented paths MUST return identical rows, SQL types, NULL semantics, ordering semantics, and error classification for equivalent inputs.
- **FR-015**: Columnar buffers MUST have explicit ownership and release rules across decoder, reader, executor, cancellation, LIMIT, and early close; no buffer may outlive its owner.
- **FR-016**: Unsupported columnar types, consumers, or conversions MUST use a safe row fallback or classified fail-closed error; they MUST never silently drop or duplicate rows.
- **FR-017**: The feature MUST provide a real Catalog/object-store acceptance matrix that records baseline and optimized P50/P95 latency, remote requests, transferred bytes, cache hit/miss/eviction, phase timings, pruning decisions, rows, and result equivalence.
- **FR-018**: The feature MUST preserve Native behavior when Lake Capability is disabled and MUST remain single-TiDB; worker assignment, Exchange, distributed Join/Aggregation, writes, delete files, time travel, and cross-storage transactions are out of scope.
- **FR-019**: Focused correctness, negative, cancellation, race, compatibility, and real-environment acceptance evidence MUST be recorded before product acceptance.

### Key Entities *(include if feature involves data)*

- **RemotePage**: One bounded byte range from one immutable object version, with ownership and size metadata.
- **PageCacheEntry**: A cached RemotePage keyed by object identity, range/page size, and isolation context, with bounded lifetime and eviction state.
- **PrefetchWindow**: Statement-scoped limits and in-flight state governing read-ahead work.
- **MetadataWorkUnit**: One Catalog, manifest, footer, or row-group metadata unit with a pinned snapshot/schema identity and one pruning decision.
- **ColumnarBatch**: A typed, column-oriented batch with explicit buffer ownership, row count, projection, and optional row materialization.
- **AcceptanceRun**: A repeatable baseline/optimized execution record containing environment identity, query scenario, phase timings, remote work, cache metrics, pruning metrics, and result-equivalence status.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: On the deterministic range-read matrix, optimized scans return byte-identical requested ranges and identical SQL results while reducing remote request count or read phase latency for at least one sequential scenario.
- **SC-002**: Across repeated scans of unchanged objects, the page cache records measurable hits and no stale-version hit; cache capacity, eviction, and tenant isolation remain within configured bounds.
- **SC-003**: For large metadata inputs, bounded-parallel pruning completes with active workers never exceeding the configured limit and produces decisions identical to the serial reference; small inputs do not regress beyond the configured serial threshold.
- **SC-004**: For supported columnar batches, optimized and row-compatible paths return identical rows, types, NULLs, ordering, errors, and cancellation behavior, with a recorded reduction in row-materialization work on at least one wide-batch scenario.
- **SC-005**: The real Catalog/S3 acceptance matrix records baseline and optimized P50/P95, requests, bytes, cache metrics, phase timings, pruning metrics, and result equivalence for every scenario, with no undocumented synthetic-only claim.
- **SC-006**: Cancellation, LIMIT, early close, remote failure, cache corruption, metadata failure, and unsupported type journeys release all resources and never deliver silent partial results.
- **SC-007**: Native regression checks remain green with Lake Capability disabled, and the feature introduces no P4 distributed execution behavior.
- **SC-008**: Spec Kit checklist, task traceability, focused tests, race tests, converge report, code review, and product acceptance are complete before the feature is declared done.

## Assumptions

- The feature targets the existing Catalog-native Iceberg + Parquet reader and S3-compatible ObjectStore seam in one physically isolated Lake TiDB.
- The existing query/instance budgets, cancellation, diagnostics, pinned snapshot, projection/filter/limit, and residual-filter contracts remain authoritative.
- Coalescing and prefetch defaults are measured and tuned from the current real S3 baseline; this specification does not assume a fixed speedup.
- Object version identity uses the strongest token available from the configured store; when no trustworthy token exists, cache reuse is bypassed.
- The columnar path is optional and compatibility-preserving; a full executor-wide migration is a follow-up if evidence justifies it.
- Metadata parallelism is local and bounded; P4 worker assignment and distributed exchange are explicitly excluded.
- MinIO/S3-compatible deterministic fixtures provide fast feedback, but the real Catalog/S3 acceptance journey is required for release.
