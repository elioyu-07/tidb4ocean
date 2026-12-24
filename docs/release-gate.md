# TiDB for Lake Release Gate

Issue #11 is the real-environment acceptance journey for the TiDB for Lake
MVP. The gate must run against a real TiDB process, an Iceberg REST Catalog,
S3-compatible storage containing Parquet data, and a Native TiDB table.

## Runtime wiring

The TiDB process must register connector factories during startup. The factory
seam keeps Catalog endpoints and credentials in server-side configuration;
`CREATE EXTERNAL TABLE` stores only named profile references.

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
2. Register an External Table through SQL, then verify `SHOW CREATE TABLE`.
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

## Current prerequisites

The release gate still needs a production Parquet decoder and an environment
runner that provisions the real Catalog/S3/TiDB instances. Unit and embedded
E2E tests cover the contracts; they are not a substitute for this gate.
