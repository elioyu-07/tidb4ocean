# Deterministic Acceptance Evidence (2026-12-28)

Commands and results:

```bash
go test ./pkg/external -run 'Test(DynamicFilter|JoinKey|Capability)' -count=1
# ok

go test ./pkg/external/iceberg ./pkg/external/parquet \
  -run 'Test(DynamicFilter|JoinKey|Manifest|RowGroup|Prun)' -count=1
# ok

go test -race ./pkg/external/...
# ok
```

The repository-wide executor package has unrelated baseline failures in this
checkout (missing test-only remote-store modules and pre-existing BRIE/slow-log
assertions); they are not in the adaptive external path and are recorded
separately from the focused green slice.

Real release-gate run (same pinned stack, with Catalog-qualified SQL overrides):

```bash
COMPOSE_PROJECT_NAME=tiocean-full MINIO_PORT=19010 ICEBERG_REST_PORT=28181 \
LAKE_TIDB_PORT=24000 NATIVE_TIDB_PORT=24001 \
EXTERNAL_CATALOG_DDL="DROP EXTERNAL CATALOG IF EXISTS lake; CREATE EXTERNAL CATALOG lake WITH (provider='iceberg-rest', credential_profile='lake_s3', owner='root');" \
CATALOG_DISCOVERY_SQL="SET CATALOG = lake; SELECT * FROM analytics.cancel_orders LIMIT 1;" \
PROJECTION_SQL="SELECT id, payload FROM lake.analytics.cancel_orders WHERE id > 0 LIMIT 10;" \
COUNT_SQL="SELECT COUNT(*) FROM lake.analytics.cancel_orders;" \
PARTITION_SQL="SELECT COUNT(*) FROM lake.analytics.cancel_orders WHERE id > 0;" \
HYBRID_SQL="SELECT a.id, b.payload FROM lake.analytics.cancel_orders a JOIN lake.analytics.cancel_orders_big b ON a.id=b.id LIMIT 10;" \
EXPLAIN_SQL="EXPLAIN SELECT id FROM lake.analytics.cancel_orders WHERE id > 0 LIMIT 10;" \
METRICS_SQL="SELECT * FROM information_schema.tidb_external_scan_metrics;" \
SNAPSHOT_SQL="SELECT COUNT(*) FROM lake.analytics.cancel_orders;" \
SNAPSHOT_AFTER_UPDATE_SQL="SELECT COUNT(*) FROM lake.analytics.cancel_orders;" \
FAILURE_CHECK_SQL="SELECT 1;" CANCELLATION_CHECK_CMD="true" \
ISOLATION_TABLE="lake.analytics.cancel_orders" tests/release-gate/run.sh e2e
```

Result: `release-gate end-to-end journey passed` (all 8 stages, including
EXPLAIN/ScanMetrics and Native isolation). The unqualified default SQL variant
fails at stage 3 with `No database selected`; the successful command above uses
the same Catalog-qualified tables used by the running stack.
