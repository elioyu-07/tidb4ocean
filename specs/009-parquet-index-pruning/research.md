# Research: Production Parquet Index Pruning

## 1. Existing scan seam

**Decision**: Extend the existing `pkg/external/parquet` deep module rather than
adding index logic to generic planner or executor code.

**Evidence**:

- `ObjectStore` exposes only `Size` and bounded `ReadRange` operations.
- `ReadFooter` reads the Parquet footer through the same range seam.
- `remoteReaderAtSeeker` adapts `ObjectStore` to Arrow's `ReaderAtSeeker` and
  already records remote-read phases.
- `PageManager` provides bounded, cancellable, cache-aware `ReadAt` behavior.
- `InspectRowGroups` currently normalizes footer min/max/null-count statistics;
  dictionary, Bloom, and page metadata are only represented by test-injection
  fields or an unavailable Bloom placeholder.
- `RowGroupDecoder` is the existing optional decoder seam for avoiding complete
  row-group reads. The generic external scan contracts must remain unchanged.

**Rationale**: Keeping source-specific metadata and byte-range behavior inside
this module preserves the existing connector-neutral planner/executor seams and
makes the feature testable with deterministic `ObjectStore` adapters.

## 2. Arrow Parquet reader capabilities

**Decision**: Reuse the repository's pinned Arrow Parquet implementation behind
an internal adapter. Do not parse Parquet Thrift structures in TiDB code unless
the adapter proves an upstream capability is unavailable.

**Evidence**:

- `go.mod` requires `github.com/apache/arrow-go/v18 v18.0.0` with the repository
  replacement `github.com/joechenrh/arrow-go/v18`.
- Arrow's `file.Reader` exposes `GetPageIndexReader()` and
  `GetBloomFilterReader()`.
- `metadata.RowGroupPageIndexReader` exposes typed `GetColumnIndex` and
  `GetOffsetIndex` readers; column chunks expose index locations.
- `metadata.RowGroupBloomFilterReader` exposes typed column Bloom filters and
  validates the Parquet Bloom header/hash/size before use.
- Arrow page readers expose dictionary-page access and
  `SeekToPageWithRow`; the high-level `pqarrow` record reader accepts row-group
  selection but does not expose arbitrary predicate-driven page selection.

**Rationale**: The upstream adapter already handles typed statistics,
compression, page encodings, and format validation. The TiDB module should
normalize those results into small internal contracts and keep Arrow types out
of generic code.

## 3. Page selection strategy

**Decision**: Represent page-index pruning as a validated page selection with
row intervals and byte locations. Use the existing Arrow page reader where it
can honor the selection; add a narrow internal page-selection adapter only where
the high-level reader cannot skip non-contiguous pages.

**Rationale**: ColumnIndex proves whether a page can match; OffsetIndex gives the
first-row and compressed-page locations needed to avoid downloading unrelated
ranges. A selection must retain any page with unknown bounds, preserve row
order, and include all columns required by projection and residual evaluation.
The interface should not expose Arrow's concrete page-index types to callers.

**Alternatives considered**:

- *Use only row-group pruning*: rejected because it leaves the P3 page-level
  remote-byte opportunity unimplemented.
- *Download an entire column chunk and filter after decode*: rejected because it
  defeats the object-store bandwidth goal.
- *Expose Arrow metadata objects through planner/executor*: rejected because it
  couples generic code to one Parquet library and complicates compatibility.

## 4. Dictionary and Bloom semantics

**Decision**: Use dictionary and Bloom only as negative proofs for equality and
`IN` predicates. A dictionary miss or Bloom `MayContain=false` may prune; a
positive/unknown result retains the candidate.

**Rationale**: Bloom filters are probabilistic and can have false positives but
must not have false negatives. Dictionary metadata is safe for equality only
when its type and encoding are validated. Range predicates continue to use
bounds/page indexes.

## 5. Error, fallback, and resource policy

**Decision**: Treat missing or malformed optional indexes as uncertainty and
fall back to existing row-group or complete-read behavior. Treat object-store,
index decode, cancellation, and budget failures through existing classified
errors and resource-release paths.

**Rationale**: Indexes are an optimization, not a source of truth. The existing
fail-closed and no-silent-partial-result contracts are preserved while avoiding
availability regressions for files written without optional indexes.

## 6. Test and acceptance strategy

**Decision**: Use generated Parquet fixtures with page indexes and Bloom filters,
plus corruption and absence variants, and compare every optimized run with a
row-group-only or complete-read reference on the same pinned object.

**Required evidence**:

- equality/`IN` dictionary and Bloom negative pruning;
- range/equality page-index selection with Data Page V1 and V2 where supported;
- absent, malformed, false-positive, and incompatible metadata;
- cancellation, timeout, early close, retries, budgets, and race coverage;
- real REST Catalog + S3-compatible object-store acceptance with rows, result
  hashes, selected/pruned/uncertain units, requests, bytes, and P50/P95.

No fixed speedup is promised; the release gate records measured deltas against
an identical row-group-only reference.
