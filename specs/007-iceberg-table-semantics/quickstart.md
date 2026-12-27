# Quickstart: Iceberg Table Semantics and Metadata-Aware Planning

This quickstart validates the Iceberg v1-v3 metadata path without changing
Native behavior. Run from the repository root with the feature directory active:

```bash
export SPECIFY_FEATURE_DIRECTORY="$PWD/specs/007-iceberg-table-semantics"
```

## 1. Baseline before implementation

Record the current focused green slices before changing production code:

```bash
go test ./pkg/external/... -count=1

go test -tags=intest ./pkg/planner/core ./pkg/executor \
  -run 'Test(ExternalPlanPolicy|Explain|NativeJoin|ExternalTableReaderExec|Columnar|MockExternalTable)' \
  -count=1

bash tests/release-gate/check-external-dependencies.sh
git status --short --branch
```

Known unrelated repository-wide planner/executor baseline failures remain
outside this feature; record them separately rather than broadening this gate.

## 2. Deterministic metadata contract suite

After implementation, run the Iceberg-specific model and transform tests:

```bash
go test ./pkg/external/iceberg -run \
  'Test(IcebergMetadata|FieldID|PartitionSpec|InclusiveProjection|Transform|ManifestMetrics|Unsupported)' \
  -count=1

go test ./pkg/external/iceberg ./pkg/external/scan ./pkg/external \
  -run 'Test(External|Iceberg|Metadata|Snapshot|Manifest|Pruning)' \
  -count=1
```

The deterministic fixture matrix must include:

- identity, truncate, bucket, year/month/day/hour transforms;
- two partition specs in one snapshot;
- field rename/reorder with the same field ID;
- known, missing, malformed, and overflowed metrics;
- NULL, NaN, negative truncate, and timezone-boundary values;
- unsupported delete content and v4/root-manifest content;
- complete-read reference results for every optimized query.

## 3. Planner, diagnostics, and lifecycle gates

```bash
go test -tags=intest ./pkg/planner/core ./pkg/executor \
  -run 'Test(ExternalIceberg|ExternalPlanPolicy|Explain|NativeJoin|LakeCapability)' \
  -count=1

go test -race -tags=intest ./pkg/external/... ./pkg/planner/core ./pkg/executor \
  -run 'Test(Iceberg|External|Metadata|Pruning|Batch|Parallel|NativeJoin)' \
  -count=1

bash tests/release-gate/check-external-dependencies.sh
```

Verify that diagnostics include source identity, snapshot, schema fingerprint,
partition spec ID, selected/pruned/uncertain units, rows, bytes, provenance, and
fallback class, without credentials, endpoints, signed URLs, paths, or raw SQL.

## 4. Real Catalog/object-storage journey

Use the existing real `tiocean-full` stack (Iceberg REST, MinIO, Lake TiDB, and
independent Native TiDB) and a fixture containing at least two partition specs,
field rename/reorder, and known/missing metrics. Keep the Native instance
physically isolated.

```bash
COMPOSE_PROJECT_NAME=tiocean-full \
MINIO_PORT=19010 ICEBERG_REST_PORT=28181 \
LAKE_TIDB_PORT=24000 NATIVE_TIDB_PORT=24001 \
EXTERNAL_CATALOG_DDL="DROP EXTERNAL CATALOG IF EXISTS lake; CREATE EXTERNAL CATALOG lake WITH (provider='iceberg-rest', credential_profile='lake_s3', owner='root');" \
CATALOG_DISCOVERY_SQL="SET CATALOG = lake; SELECT * FROM analytics.cancel_orders LIMIT 1;" \
  tests/release-gate/run.sh e2e
```

The feature-specific evidence must additionally record:

- selected/pruned/read files and bytes for a transform predicate;
- normalized record/file metrics and planner unknown reasons;
- result equivalence against the complete-read reference;
- snapshot/schema/spec identity in EXPLAIN;
- unsupported delete/v4 behavior with no partial result;
- cancellation and early LIMIT resource cleanup;
- Native query behavior while Lake Capability is disabled.

## 5. Performance evidence

Use one warm-up and repeated persistent-client runs on the same snapshot and
object-store volume. Compare complete-read and metadata-aware paths for:

1. a partition-transform predicate;
2. a file-bounds predicate;
3. a mixed TiKV + Iceberg join that consumes external row/byte estimates;
4. LIMIT and metadata COUNT compatibility cases.

Report P50/P95-proxy, selected/pruned/read files, source rows/bytes, S3 request
counts, and result hashes. Do not claim a fixed percentage until the paired
baseline is recorded.

## 6. Expected gate

The feature is ready for Converge only when:

- deterministic and race suites pass;
- dependency boundary check passes;
- every pruned unit has an inclusive proof;
- unknown/malformed metadata retains work or fails closed;
- delete/v4 unsupported cases never return misleading rows;
- real Catalog/object-storage journey passes with exact evidence;
- Native-disabled regression remains green;
- review context, analyze report, and product acceptance are recorded.

## Ownership boundaries

Spec 003 owns generic pushdown/residual and Parquet pruning; spec 005 owns join
algorithms and key collection; spec 006 owns runtime/batch/connector boundaries.
Feature 007 only supplies Iceberg-native field/spec/metric facts through those
source-neutral seams.
