# Real Release Gate Blocker / Resolution (2026-12-27)

The initial T047 attempt was blocked because the checked-in fixture directory is
operator-supplied and the first shell did not have the Compose wrapper on PATH.
The real environment was subsequently found and used: the running `tiocean-full`
stack has MinIO data under the `warehouse` bucket, an Iceberg REST Catalog, and
Lake/Native TiDB images. `docker-compose` v5.8.1 and `mc` are available.

The release gate now passes against that real environment:

```bash
COMPOSE_PROJECT_NAME=tiocean-full \
MINIO_PORT=19010 ICEBERG_REST_PORT=28181 LAKE_TIDB_PORT=24000 NATIVE_TIDB_PORT=24001 \
EXTERNAL_CATALOG_DDL='DROP EXTERNAL CATALOG IF EXISTS lake; CREATE EXTERNAL CATALOG lake WITH (provider='"'"'iceberg-rest'"'"', credential_profile='"'"'lake_s3'"'"', owner='"'"'root'"'"');' \
CATALOG_DISCOVERY_SQL='SET CATALOG = lake; SELECT * FROM analytics.cancel_orders LIMIT 1;' \
FAILURE_CHECK_CMD='tests/release-gate/check-failures.sh' \
CANCELLATION_CHECK_CMD='CANCELLATION_TABLE=lake.analytics.cancel_orders tests/release-gate/cancel-long-query.sh' \
tests/release-gate/run.sh e2e
```

Result: all eight stages passed, including cancellation without a partial
result and Native/External physical isolation. The fixture data remains in the
operator-owned MinIO volume and is intentionally not copied into git.
