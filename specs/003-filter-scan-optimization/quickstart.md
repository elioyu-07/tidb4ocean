# Quickstart: Validate External Scan Filter/Scan Optimization

This guide validates P3 in one physically isolated Lake TiDB. It does not start
P4 worker assignment or Exchange.

## 1. Focused deterministic tests

From the repository root:

```bash
export SPECIFY_FEATURE_DIRECTORY=specs/003-filter-scan-optimization
go test ./pkg/external/... ./pkg/executor/... \
  -run 'External|Iceberg|Parquet|Scan|Catalog|Pushdown|Prun' -count=1
```

The suite must cover capability negotiation, complete residual evaluation,
NULL/three-valued logic, unsupported functions/casts/collations, partition and
row-group pruning, empty pruning, stale metadata, cancellation, early close,
resource cleanup, diagnostics truthfulness, and Native-disabled compatibility.

Canonical bounded-scan defaults for local runs are: **4 readers**, **8 queued
batches**, **256 MiB bytes in flight**, and **8 concurrent remote requests**.
Tests may lower these limits through the existing session/runtime budget seam;
they must not raise limits to hide permit or cancellation failures.

## 2. Race and focused scan checks

```bash
go test -race ./pkg/external/... \
  -run 'Test.*(Pushdown|Prun|Scan|External)' -count=1
```

Expected evidence includes no data race in shared diagnostics/budget accounting,
no permit leak after cancellation, and no reader opened for a proven-pruned unit.

## 3. Deterministic acceptance matrix

Use one pinned Catalog-native Iceberg table with multiple files and deterministic
partition/file/row-group metadata. Run the same result query for:

1. supported equality/range + projection;
2. partial pushdown with a residual predicate;
3. unsupported function/cast/collation/disjunction;
4. partition and row-group pruning;
5. empty pruning;
6. stale/corrupt metadata;
7. cancellation during planning/pruning/read/residual evaluation;
8. LIMIT early close;
9. Native query with Lake Capability disabled.

For each run record result equality, selected/pruned/read units, retained-uncertain
units, rows, bytes, pushdown/residual decisions, fallback/error classification,
phase timings, cleanup state, and absence of secrets.

## 4. Real Catalog/object-storage gate

Use the existing release stack with two physically isolated TiDB instances,
Iceberg REST Catalog, S3-compatible object storage, and a deterministic Parquet
table. Run representative filter/projection queries through the Catalog-native
path and compare them with a complete-read reference.

Acceptance requires:

- identical rows/types/NULLs for all supported, partial, and unsupported journeys;
- at least one supported predicate reduces selected/read files, row groups, or
  bytes versus the complete-read reference;
- EXPLAIN/metrics report truthful pushdown/residual/pruning facts and no secrets;
- stale or corrupt metadata either falls back safely or fails closed;
- cancellation, early close, budgets, and Native regression remain green.

A fixed latency percentage is not required. Record repetitions, baseline,
optimized median, work reduction, and resource ceilings in the Issue/PR.

## 5. Current implementation boundary

The implementation in this feature directory is the P3 single-TiDB slice of
the North Star roadmap (`specs/001-tidb-for-lake-north-star/spec.md`). It owns
predicate negotiation, residual evaluation, Iceberg partition/file pruning,
Parquet row-group metadata, and redacted scan evidence. Worker assignment,
Exchange, distributed joins/aggregations, and cross-worker reassignment remain
P4/P5 work and must not be added to this feature.

The local acceptance evidence is recorded in
`specs/003-filter-scan-optimization/evidence/us1-us2.md`.
