# TiDB for Lake Release Gate

Issue #11 is the real-environment acceptance journey for the TiDB for Lake
MVP. The gate must run against a real TiDB process, an Iceberg REST Catalog,
S3-compatible storage containing Parquet data, and a Native TiDB table.

## Runtime wiring

The TiDB process must register connector factories during startup. The factory
seam keeps Catalog endpoints and credentials in server-side configuration;
The Catalog-native path stores only named Catalog and Credential references;
the legacy `CREATE EXTERNAL TABLE` path is transitional and is not the target
release surface.

```go
external.RegisterConnector("iceberg", iceberg.NewConnectorFactory(
    configuredCatalog,
    configuredManifestLoader,
))
```

The factory fallback is used when a table-ID provider is not registered. This
is the path required by a real SQL client connecting to a running TiDB server.

## Required journey

1. Configure and validate Catalog and Credential Profiles.
2. Register an External Catalog through SQL, set the session Catalog, discover
   a namespace/table, and verify the Catalog-native metadata surface.
3. Run projection, filter, `LIMIT`, `COUNT(*)`, partition pruning, and a
   Native/External hybrid join against real data.
4. Verify `EXPLAIN` source identity, snapshot, pruning, pushed-down and
   residual decisions; verify ScanMetrics selected/pruned/read files, rows,
   bytes, and snapshot ID.
5. Advance the Iceberg snapshot and verify statement-level snapshot stability
   and visibility for a later statement.
6. Exercise invalid credentials, unavailable Catalog/S3, schema mismatch,
   transient retry exhaustion, and cancellation.
7. Run the same journey against separate Lake and Native TiDB instances to
   verify physical isolation.

## Environment runner

`tests/release-gate/docker-compose.yml` provisions the real-environment
topology used by this gate:

- MinIO (`cgr.dev/chainguard/minio` by default) as the S3-compatible object
  store;
- an Iceberg REST Catalog configured to use that store;
- one Lake TiDB instance with the Lake capability enabled; and
- one independent Native TiDB instance for the physical-isolation check.

The Iceberg connector can now be wired to the production Arrow-backed decoder
with `iceberg.NewConnectorFactoryWithReader`. Pass an S3-backed
`parquet.ObjectStore`, `parquet.ArrowDecoder{Store: store, Retries: 2}`, and
the same retry budget to the factory. The decoder performs Arrow reads through
the object-store range API and returns TiDB-owned `ExternalBatch` values.

Put the release fixture (Parquet objects plus the Iceberg metadata/manifests)
under `tests/release-gate/fixtures/`, then run:

```bash
tests/release-gate/run.sh up
EXTERNAL_CATALOG_DDL='CREATE EXTERNAL CATALOG ...' tests/release-gate/run.sh e2e
tests/release-gate/run.sh down
```

The e2e command also requires `CATALOG_DISCOVERY_SQL`, for example
`SET CATALOG = lake; SELECT ...`, so the journey proves session Catalog selection
and remote discovery rather than only local registration.

The `acceptance.sh` script intentionally requires the deployment-specific SQL
and failure/cancellation checks through environment variables. It exits nonzero
when a stage is not supplied, so an incomplete run cannot be mistaken for a
green release gate. Override `*_IMAGE` variables when validating a locally
built TiDB image or a pinned Catalog/MinIO image. Unit and embedded E2E tests
cover the contracts; they are not a substitute for this gate.

The gate requires `EXTERNAL_CATALOG_DDL`; the legacy per-table
`EXTERNAL_TABLE_DDL` path is disabled unless an explicit rollback run sets
`ALLOW_LEGACY_EXTERNAL_TABLE_DDL=1`.
