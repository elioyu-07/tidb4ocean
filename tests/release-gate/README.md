# Real-environment release gate

This directory contains the repeatable environment and the end-to-end journey
for issue #11. It is deliberately separate from the fast unit and embedded E2E
tests.

## Prerequisites

- Docker Engine and Docker Compose v2;
- the MinIO client (`mc`) on the host (the default MinIO image is
  `cgr.dev/chainguard/minio`, so fixture upload is host-side);
- network access to the pinned MinIO, Iceberg REST Catalog, and TiDB images;
- a release fixture containing a real Parquet object and its Iceberg metadata;
- a TiDB image that includes the TiDB for Lake connector registration hook.

When Docker Hub is unavailable, build the current checkout into a local image
instead of pulling `pingcap/tidb`:

```bash
tests/release-gate/build-local-images.sh
```

The Compose defaults use `tidb4ocean/tidb:local` for both TiDB instances after
this step. Set `LAKE_TIDB_IMAGE` and `NATIVE_TIDB_IMAGE` explicitly to use an
internal registry image.

Build the Apache Iceberg REST fixture locally when Docker Hub is unavailable:

```bash
tests/release-gate/build-iceberg-rest-image.sh
```

This creates `apache/iceberg-rest-fixture:local`, the Compose default. Set
`ICEBERG_SRC_DIR` to reuse an existing Iceberg checkout or
`ICEBERG_REST_IMAGE` to select an internal image.

The default upstream TiDB image is useful for topology smoke tests. For the
full gate, set `LAKE_TIDB_IMAGE` and `NATIVE_TIDB_IMAGE` to the release image
that wires `iceberg.NewConnectorFactoryWithReader` with a configured
`parquet.S3ObjectStore`.

## Start and stop

```bash
tests/release-gate/run.sh up
tests/release-gate/run.sh health
tests/release-gate/run.sh down
```

`run.sh up` uploads every file under `fixtures/` to the configured bucket using
the host's `mc` client. It does not invent metadata or silently create a fake
table. The default MinIO image is `cgr.dev/chainguard/minio:latest`, which is
reachable on this host; override `MINIO_IMAGE` if your mirror provides a
pinned build.

## Run the journey

`acceptance.sh` requires the deployment-specific Catalog-native registration
command (`EXTERNAL_CATALOG_DDL`). The per-table `EXTERNAL_TABLE_DDL` path is
disabled by default and is available only for an explicitly marked rollback
run with `ALLOW_LEGACY_EXTERNAL_TABLE_DDL=1`. The gate also requires explicit checks for failure classification and
cancellation. Use
`FAILURE_CHECK_CMD` when the check must assert expected SQL failures; the
command must exit zero only after validating the error class. For example:

The repository-provided `check-failures.sh` uses Catalog-qualified queries for
missing Catalog/namespace and unsupported-provider failures; it does not invoke
the legacy per-table DDL path.

```bash
EXTERNAL_CATALOG_DDL='CREATE EXTERNAL CATALOG lake ...' \
CATALOG_DISCOVERY_SQL='SET CATALOG = lake; SELECT ...' \
FAILURE_CHECK_CMD='tests/release-gate/check-failures.sh' \
CANCELLATION_TABLE='test.cancel_orders' \
CANCELLATION_CHECK_CMD='CANCELLATION_TABLE=test.cancel_orders tests/release-gate/cancel-long-query.sh' \
ISOLATION_TABLE='test.lake_orders' \
tests/release-gate/run.sh e2e
```

All other SQL statements can be overridden with the variables documented in
`acceptance.sh`. Every stage is fail-fast; a missing stage is an error rather
than a skipped check.
