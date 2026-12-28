# Research: Parquet Vectorized Columnar Scan

## Decision 1: Use OceanBase as the semantic/integration reference

**Decision**: Model the first implementation slices after OceanBase's external
Parquet iterator, while keeping the implementation source-neutral and in Go.

**Rationale**: The OceanBase source already has the same responsibilities as
this feature: Iceberg format detection and delete-file handling,
row-group/footer pruning, Dictionary/Bloom/PageIndex readers, page-range/cache
management, batch `ReadBatch` decoding, late materialization and batch
aggregation. This reduces semantic risk around NULLs, type conversion,
snapshot identity and safe fallbacks.

**Evidence inspected**:

- `src/sql/engine/table/ob_parquet_table_row_iter.{h,cpp}`
- `src/sql/engine/table/parquet/ob_parquet_page_mgr.{h,cpp}`
- `src/storage/access/ob_vector_store.{h,cpp}`
- `src/storage/access/ob_pushdown_aggregate_vec.{h,cpp}`

**Alternatives considered**: Reimplementing an independent reader contract was
rejected because it would duplicate Iceberg/delete/index ownership and create a
second compatibility seam.

## Decision 2: Use Spark as the performance reference, not a runtime dependency

**Decision**: Borrow Spark's execution shape—columnar batch, filter pushdown,
projection after selection, partial aggregate before exchange—but do not add a
Spark process or JVM dependency.

**Rationale**: The measured Spark plan uses `BatchScan -> Filter -> Project ->
HashAggregate(partial) -> Exchange -> HashAggregate(final)`. Its advantage is
keeping typed column batches through decode and aggregation, not merely reading
more Parquet indexes. The current TiDB plan materializes rows and casts SUM
inputs to Decimal, so preserving a batch through the existing executor seam is
the highest-leverage adaptation.

**Alternatives considered**: Whole-stage code generation is deferred. It would
expand the planner/executor scope and is not required to prove the first
columnar decode and aggregate slices.

## Decision 3: Deepen the existing ColumnarBatch seam

**Decision**: Extend `external.ColumnarBatch`/`BatchEnvelope` rather than create
an Arrow-specific public contract. Add typed primitive vector storage behind the
existing ownership and materialization interface.

**Rationale**: The repository already preserves optional columnar batches,
supports one explicit materialization seam, and tests release/ownership. The
current representation (`[][]types.Datum`) still pays per-value conversion and
cannot deliver the desired CPU/memory improvement; typed vectors can be added
without forcing row consumers to change.

**Alternatives considered**:

- Exposing `arrow.Array` publicly was rejected because it leaks connector
  dependencies into generic external contracts.
- Replacing row batches immediately was rejected because residual/filter and
  existing consumers need an incremental compatibility path.

## Decision 4: Gate optimization by selectivity and resource cost

**Decision**: Keep footer/index/page admission cost-aware. Batch filter,
late-materialization and partial aggregation may be selected only when the
schema, predicate and resource budget are supported; otherwise use the existing
safe path and record a reason.

**Rationale**: The previous index-only implementation regressed when it loaded
optional metadata without reducing pages. The same failure mode applies to
batch setup. Diagnostics must show both work saved and work skipped.

## Decision 5: Validate at three seams

**Decision**: Test (1) Parquet decoder -> ColumnarBatch, (2) Iceberg reader ->
executor columnar consumer, and (3) end-to-end SQL/release gate.

**Rationale**: Unit fixtures provide deterministic type/null/index coverage;
reader/executor contract tests catch ownership and fallback errors; real
Catalog/S3 tests catch snapshot, remote-range and delete-file behavior that
fixtures cannot represent.
