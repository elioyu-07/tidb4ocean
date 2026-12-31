# Feature Specification: Production Parquet Dictionary, Bloom, and Page-Index Pruning

**Feature Branch**: `009-parquet-index-pruning`

**Created**: 2026-12-28

**Status**: Accepted (2026-12-31 manual closure)

**Input**: User description: "Implement production Parquet dictionary filtering, Bloom-filter pruning, and page-index range reads for the single-TiDB Iceberg scan path."

## Scope and Product Boundary

This feature closes the remaining P3 scan-optimization gap for the existing
Catalog-native, read-only Iceberg/Parquet path. It makes optional Parquet
indexes usable by production scans instead of relying only on row-group footer
statistics. The feature changes scan work, not table contents or SQL semantics.

The feature does not add Iceberg writes, row-level delete-file application,
time travel, Parquet index writing, distributed External Scan, or distributed
Join/Aggregation. A missing, malformed, unsupported, or stale index is never a
reason to exclude data; the scan retains uncertain work or falls back to the
existing complete-read path.

## User Scenarios & Testing

### User Story 1 - Prune equality work with dictionary and Bloom metadata (Priority: P1)

As an interactive Hybrid Query user, I want equality and `IN` predicates to use
available Parquet dictionary and Bloom metadata, so that files and column
chunks that cannot contain a requested value are not downloaded or decoded.

**Why this priority**: Equality predicates are common in joins and point lookups;
remote object-store bytes and decode CPU are often the dominant cost for these
queries.

**Independent Test**: Run equality and `IN` predicates against a deterministic
Parquet table containing positive matches, definite dictionary misses, Bloom
misses, and absent indexes. Compare every result with a complete-read reference
and record selected work, remote bytes, and index decisions.

**Acceptance Scenarios**:

1. **Given** a valid dictionary that contains no value from an equality or `IN`
   predicate, **When** the scan plans the column chunk, **Then** that work is
   pruned and the result matches a complete-read reference.
2. **Given** a valid Bloom filter that reports a value as absent, **When** the
   scan plans an equality predicate, **Then** the affected work is pruned; a
   positive Bloom result remains eligible for reading.
3. **Given** a missing, malformed, or unsupported dictionary/Bloom index,
   **When** the same predicate runs, **Then** the scan retains the work and
   returns the complete correct result with a classified uncertainty reason.

---

### User Story 2 - Prune and fetch only matching pages (Priority: P1)

As an interactive Hybrid Query user, I want range and equality predicates to
use page-level bounds and offsets, so that a large row group does not require
reading and decoding pages that cannot match.

**Why this priority**: Page-level pruning is the main remaining opportunity when
row-group statistics are too coarse, particularly for wide remote files and
selective range predicates.

**Independent Test**: Run range and equality predicates against a table whose
row groups contain multiple pages with disjoint bounds. Compare a page-index
run with a row-group-only reference for result equivalence, selected pages,
remote range requests, and transferred bytes.

**Acceptance Scenarios**:

1. **Given** a valid page index with compatible bounds and offsets, **When** a
   predicate excludes some pages, **Then** only eligible pages are fetched and
   decoded, while all matching rows are returned.
2. **Given** a page with unknown bounds or an index with incomplete offsets,
   **When** the scan plans the row group, **Then** that page remains eligible
   rather than being silently discarded.
3. **Given** a file using a supported Parquet data-page encoding or compression,
   **When** only a subset of pages is selected, **Then** decoding and row
   ordering remain equivalent to a complete read.

---

### User Story 3 - Operate an observable, bounded, and compatible scan (Priority: P2)

As an operator, I want index-assisted pruning to be bounded, cancellable, and
visible in diagnostics, so that performance gains can be verified and failures
are safe to investigate.

**Why this priority**: Remote range reads and optional indexes introduce new
I/O, memory, and failure paths. They must not weaken the existing snapshot,
residual-predicate, resource, or Native compatibility contracts.

**Independent Test**: Exercise valid, absent, corrupt, version-incompatible,
slow, cancelled, and early-closed scans through the existing external-scan
seams. Verify no leaked permits/readers, no partial successful result, truthful
diagnostics, and unchanged Native behavior with Lake Capability disabled.

**Acceptance Scenarios**:

1. **Given** an index-assisted scan, **When** EXPLAIN or runtime diagnostics are
   inspected, **Then** they identify the pruning source, selected/pruned/
   uncertain units, remote bytes/requests, and fallback reason without paths or
   secrets.
2. **Given** an index read that times out, is cancelled, or exceeds a query or
   instance budget, **When** the scan terminates, **Then** all readers and
   permits are released and the query either completes via the safe fallback or
   returns a classified error without partial success.
3. **Given** Lake Capability is disabled, **When** a Native query runs, **Then**
   Native plans, results, diagnostics, and resource behavior remain unchanged.

---

### Edge Cases

- Dictionary, Bloom, or page-index metadata is absent, truncated, malformed,
  encoded with an unsupported type, or inconsistent with the column chunk.
- Bloom filters return false positives; they must never be treated as proof that
  a value exists or as a reason to remove a candidate on a positive result.
- Page bounds are missing, reversed, contain NULL-only pages, or use a type that
  cannot be compared safely with the predicate.
- ColumnIndex and OffsetIndex disagree, offsets cross a page or object boundary,
  or an object store returns a short/partial range response.
- A predicate is unsupported or only partially represented by index metadata;
  the complete SQL residual predicate remains authoritative.
- A pinned Iceberg snapshot, schema fingerprint, partition spec, or source
  identity changes while index work is in flight.
- Cancellation, retry, LIMIT early close, backpressure, and concurrent queries
  contend for remote-request or memory budgets.

## Requirements

### Functional Requirements

- **FR-001**: The scan MUST preserve complete-read SQL semantics for every
  supported predicate and projection; index metadata may only remove work that
  is proven unable to contribute rows.
- **FR-002**: The connector MUST discover and validate available dictionary
  metadata and use it only for negative pruning proofs for equality and `IN`
  predicates.
- **FR-003**: The connector MUST discover and validate Bloom filters and use a
  negative membership result as a pruning proof; a positive result MUST retain
  the candidate.
- **FR-004**: The connector MUST read and validate page-level bounds and offsets
  when available, and MUST select pages conservatively for equality and range
  predicates.
- **FR-005**: The scan MUST fetch and decode only selected page ranges when the
  page index proves that other pages cannot match, while preserving row order
  and all required columns for residual evaluation.
- **FR-006**: Missing, malformed, incompatible, or ambiguous index metadata MUST
  retain the affected row group/page or use the existing complete-read path;
  it MUST NOT silently drop rows.
- **FR-007**: Index metadata and range reads MUST honor the existing pinned
  source identity, schema fingerprint, snapshot, partition-spec, projection,
  residual-predicate, and dynamic-filter contracts.
- **FR-008**: Remote index and page reads MUST use bounded retries, cancellation,
  backpressure, and query/instance resource budgets, releasing all resources on
  success, error, cancellation, and early close.
- **FR-009**: EXPLAIN and runtime diagnostics MUST report index source,
  selected/pruned/uncertain files, row groups, pages, remote requests, bytes,
  and fallback reasons without exposing credentials, signed URLs, raw paths, or
  raw SQL.
- **FR-010**: The implementation MUST remain compatible with the existing
  read-only Iceberg v1-v3 and Parquet scan contracts; unsupported file/index
  forms MUST fail closed or fall back safely before rows are returned.
- **FR-011**: Lake Capability disabled MUST leave Native planning, execution,
  diagnostics, and resource behavior unchanged.
- **FR-012**: The feature MUST include deterministic positive/negative tests,
  malformed-index tests, cancellation and lifecycle tests, race coverage, and a
  real Catalog/object-storage acceptance journey with result-equivalence
  evidence.

### Key Entities

- **ColumnIndexMetadata**: Optional page-level bounds, NULL information, and
  ordering facts for one Parquet column chunk.
- **OffsetIndexMetadata**: Optional page locations and compressed/uncompressed
  offsets used to issue bounded object-store range reads.
- **DictionaryMetadata**: Optional distinct-value metadata associated with a
  column chunk and used for negative equality/`IN` pruning.
- **BloomFilterMetadata**: Optional validated membership structure for a column
  chunk with a conservative `may-contain` result.
- **IndexPruningDecision**: A redacted selected, pruned, or uncertain decision
  tied to a predicate, source identity, snapshot, schema, and scan unit.
- **PageReadRange**: A validated byte range selected for decoding one or more
  eligible data pages, with ownership and cancellation state.

## Success Criteria

### Measurable Outcomes

- **SC-001**: For every deterministic equality, `IN`, range, NULL, unsupported,
  malformed, and mixed-predicate scenario, index-assisted and complete-read
  queries return identical rows, types, NULLs, and ordering.
- **SC-002**: At least one equality/`IN` scenario proves a dictionary or Bloom
  negative result prunes eligible work and reduces remote bytes or decoded
  units versus the row-group-only reference, with the reduction recorded in
  diagnostics.
- **SC-003**: At least one selective range scenario proves page-index pruning
  reduces fetched pages and transferred bytes versus the row-group-only
  reference, with no increase in returned-result discrepancies.
- **SC-004**: Absent, malformed, incompatible, and false-positive index cases
  produce no false-negative rows and expose a classified uncertainty/fallback
  reason in diagnostics.
- **SC-005**: Cancellation, timeout, early close, and budget exhaustion release
  all readers, permits, and remote work; no accepted query returns a silent
  partial result.
- **SC-006**: Focused and race suites pass, and the real Catalog/object-storage
  acceptance matrix records P50/P95 latency, remote requests, transferred
  bytes, selected/pruned/uncertain units, and result equivalence.
- **SC-007**: Native regression behavior remains unchanged with Lake Capability
  disabled, and no credentials or raw object-store paths appear in plans,
  diagnostics, or ordinary logs.

## Assumptions

- The feature runs behind the existing single-TiDB External Scan and Parquet
  reader seams; it does not introduce distributed execution.
- Optional indexes are produced by external Parquet writers. This feature reads
  them but does not write or maintain them.
- The existing complete-read path remains the correctness fallback when an
  index cannot be trusted.
- The first release targets the Parquet encodings, logical types, compression,
  and object-store adapters already accepted by the current reader; unsupported
  combinations are classified and retained/fallback rather than guessed.
- Existing Iceberg snapshot pinning, residual SQL filtering, retry policy,
  diagnostics redaction, and Lake/Native isolation remain authoritative.
- Performance claims are measured against the same pinned snapshot and fixture
  with a row-group-only reference; no fixed speedup is promised in advance.
