# Quickstart: Vectorized Columnar Scan

This guide validates the feature through deterministic tests and the real
Iceberg REST/MinIO stack. It does not replace the release gate.

## Prerequisites

- Go 1.25.12 and repository dependencies available.
- Deterministic Parquet fixtures under `pkg/external/parquet/testdata/`.
- For end-to-end checks: the `tiocean-full` REST Catalog/MinIO/TiDB stack and
  the pinned `analytics.cancel_orders` snapshot.

## Fast contract checks

```bash
go test ./pkg/external/... -count=1
go test -race ./pkg/external/parquet ./pkg/external/iceberg ./pkg/external/scan -count=1
```

Expected: all tests pass, including columnar ownership, cancellation, fixture
type conversion, index fallback and decoder equivalence tests.

## Deterministic columnar decoder checks

```bash
go test ./pkg/external/parquet -run 'Columnar|Page|Dictionary|Bloom|Delete' -count=1
```

Expected:

- columnar and row materialization produce identical rows and NULLs;
- dictionary/page selections retain row order;
- malformed or unsupported metadata falls back without data loss;
- release is idempotent and no batch can be materialized after release.

## Real Catalog/S3 checks

Start or reuse the full stack with the repository's configured ports, then run
the canonical release journey:

```bash
tests/release-gate/run.sh health
tests/release-gate/run.sh e2e
```

Run the three-way SQL matrix with one warm-up and three timed executions per
case:

```sql
SET CATALOG = lake;
SELECT COUNT(*), SUM(id) FROM analytics.cancel_orders WHERE id >= 50000;
SELECT SUM(id) FROM analytics.cancel_orders;
SELECT id % 10, COUNT(*), SUM(id)
FROM analytics.cancel_orders
WHERE id >= 50000
GROUP BY id % 10 ORDER BY id % 10;
```

For each query capture result hash, rows, bytes, selected/materialized columns,
selected/pruned pages, phase timings, batch aggregate state and fallback reason.
Compare with the pre-feature row path and Spark 3.5.3 using the same snapshot;
do not claim a speedup when page bytes or materialization counters are absent.

## Acceptance checklist

1. `go test` and focused race pass.
2. Result hashes match complete-read reference for all enabled scenarios.
3. Delete-file/snapshot, cancellation and early-close paths pass.
4. Batch memory and remote budgets remain bounded under repeated runs.
5. Lake-disabled/native regression passes.
6. Release-gate evidence records before/after metrics and any documented
   fallback or blocker.

## Phase evidence ledger

Record each completed phase with the exact command and result summary. The
implementation keeps the batch path opt-in, so a failed phase can be disabled
without changing the native path:

```bash
# Setup and foundational seam
./tests/release-gate/benchmark_columnar.sh
go test ./pkg/external -run 'TestColumnarFixtureManifestIsComplete|TestTypedColumnar' -count=1

# US1 typed decode
go test ./pkg/external/parquet -run 'Columnar|Arrow' -count=1
go test -race ./pkg/external/parquet ./pkg/external/scan -count=1
```

For every command, note whether it passed, the result hash (when applicable),
and any environment-only blocker separately from a product failure.

### Selective/residual release-gate variables

The real-stack acceptance journey can add the feature matrix without changing
its required Catalog registration contract:

```bash
COLUMNAR_SELECTIVE_SQL='SELECT id,payload FROM lake_orders WHERE id >= 50000'
COLUMNAR_RESIDUAL_SQL='SELECT id,payload FROM lake_orders WHERE complex_predicate'
COLUMNAR_METRICS_SQL='SELECT * FROM information_schema.tidb_external_scan_metrics'
COLUMNAR_HASH_CMD='tests/release-gate/benchmark_columnar.sh'
tests/release-gate/run.sh e2e
```

The supplied SQL must use the same pinned snapshot as the before/after/Spark
matrix. Record result hashes, selected pages, transferred bytes,
materialized bytes, and fallback reasons; an absent counter is a blocker, not a
claimed performance win.

## Current implementation evidence (2026-12-28)

Completed local evidence:

```bash
go test ./pkg/external/... -count=1
go test -tags=intest ./pkg/executor -run 'TestColumnar|TestExternalBatch|Test.*GroupedAggregation' -count=1
go test -race ./pkg/external ./pkg/external/parquet ./pkg/external/scan -run 'Columnar|ReadPlan|Selection|Batch|Runtime' -count=1
tests/release-gate/columnar_resource_safety.sh
tests/release-gate/benchmark_columnar.sh
```

These cover typed decode, ownership/cancellation, filter selection, read-plan
fallback, typed partial aggregation, diagnostics redaction, and repeated budget
release.

The completed real-environment evidence, including the exact Catalog/S3 gate
command, EXPLAIN ANALYZE row-group/page decisions, result hashes, fallback
reasons, and the three-way TiDB-before/TiDB-after/Spark matrix, is recorded in
[`evidence/real-gate-2026-12-28.md`](evidence/real-gate-2026-12-28.md).

`tests/release-gate/acceptance.sh` supports the optional
`COLUMNAR_EVIDENCE_FILE=/path/to/file` variable. When set, the selective,
residual, EXPLAIN, scan-metrics, and result-hash output is tee'd to that file
for T022/T029 review. The current metrics surface exposes source/transferred
bytes and row-group decisions, but not typed-vector materialized bytes; this is
recorded as an observability blocker rather than a claimed performance win.
