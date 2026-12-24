# TiDB for Lake MVP: S3, Parquet, and Iceberg Hybrid Queries

## Problem Statement

TiDB users need to query data that already lives in a lakehouse without copying it into native TiDB storage first. The first target is read-only hybrid querying over S3-backed Parquet files described by an Iceberg REST Catalog, including joins between lake data and native TiDB tables.

The capability must be extensible to additional table formats such as Hudi. TiDB Core must therefore depend on a common External Source model rather than on S3, Parquet, Iceberg, or Hudi details. When the Lake Capability is disabled, native TiDB behavior must remain unchanged.

The feature is intended for a production user journey, not only a connector demo. An administrator must be able to register an External Catalog and Credential Profile, discover its namespaces/tables through Catalog-native SQL, query and join them using ordinary SQL, inspect the plan and scan diagnostics, and receive actionable errors when configuration, schema, network, or cancellation conditions occur.

## Solution

Add a read-only Lake Capability that exposes a Catalog-native External Table SQL object. The object identifies a Connector, server-side Catalog Profile, Catalog namespace, and Catalog table. It does not place S3 endpoints, warehouse paths, manifests, or secret values in SQL.

At statement start, the Connector loads the current Iceberg table metadata and schema from the configured Catalog and fixes one latest snapshot for the statement. It plans the scan from Iceberg manifests, applies supported partition/file pruning, and reads selected Parquet columns and row groups from S3. The TiDB planner and executor consume the source through a common Connector seam and continue to perform joins, filters, and aggregations using normal TiDB operators.

The first Connector runs in-process, but its seam is designed so an out-of-process Connector can be introduced later. Connectors return a TiDB-owned columnar ExternalBatch contract; the Lake executor converts those batches to TiDB chunks. A future Connector must implement the same TableProvider, BatchReader, capability, error, cancellation, and diagnostic contracts.

Lake and Native workloads are physically isolated with separate TiDB instances when required. Cross-workload resource scheduling inside one TiDB instance is outside this MVP.

## User Stories

1. As a platform administrator, I want to configure a named Catalog Profile, so that SQL does not contain environment-specific REST endpoints or warehouse settings.
2. As a platform administrator, I want to configure a named Credential Profile, so that S3 secrets are stored and rotated outside SQL text and query logs.
3. As a platform administrator, I want to validate Catalog and credential connectivity, so that a bad deployment is detected before users submit queries.
4. As a database administrator, I want to register an External Catalog, so that its namespaces and tables can be discovered without one local DDL object per remote table.
5. As a database administrator, I want Catalog registration to reference Connector, remote Catalog identity, and Credential Profile, so that discovery is independent of a particular object-store path or copied table list.
6. As a database administrator, I want the Catalog schema to be authoritative, so that users do not maintain a second, conflicting column definition in TiDB.
7. As a database administrator, I want to inspect and manage External Catalogs and discovered tables through normal metadata surfaces, so that lake objects are discoverable alongside Native Tables.
8. As a SQL user, I want to query an External Table with ordinary SELECT syntax, so that I do not learn a separate query language.
9. As a SQL user, I want to join an External Table with a Native Table, so that I can combine lake history with current transactional data.
10. As a SQL user, I want projection pushdown, so that unused Parquet columns are not read from S3.
11. As a SQL user, I want filter pushdown, so that supported predicates reduce data transferred from the lake.
12. As a SQL user, I want LIMIT pushdown, so that exploratory queries can stop external work early when the source can honor the limit.
13. As a SQL user, I want Iceberg partition pruning, so that manifests and files that cannot contribute rows are skipped.
14. As a SQL user, I want COUNT(*) to work on an External Table, so that basic data validation and reporting are possible.
15. As a SQL user, I want unsupported pushdowns to remain correct, so that a Connector never changes query results merely because it lacks an optimization.
16. As a SQL user, I want each statement to use one fixed Iceberg snapshot, so that parallel scan tasks do not mix table versions.
17. As a SQL user, I want a newly committed Iceberg snapshot to be visible to subsequent statements, so that normal lake updates become queryable without re-registering the External Table.
18. As a SQL user, I want schema incompatibilities to fail clearly, so that I do not receive silently corrupted or mis-typed results.
19. As a SQL user, I want to cancel a long-running lake query, so that an accidental scan does not continue after I no longer need it.
20. As a SQL user, I want transient object-store failures to receive bounded retries, so that short network interruptions do not fail every query immediately.
21. As a SQL user, I want permanent configuration, credential, and schema errors to fail fast, so that the error is actionable rather than hidden behind retries.
22. As a SQL user, I want no silent partial results, so that a failed external read cannot be mistaken for a complete answer.
23. As a SQL user, I want EXPLAIN to show the Connector, Catalog table, fixed snapshot, pruning, and pushdown decisions, so that I can understand how the query will run.
24. As an operator, I want execution metrics to show files, rows, and bytes selected/read, so that I can diagnose lake query cost and effectiveness of pruning.
25. As an operator, I want common diagnostic fields across Connectors, so that adding Hudi does not require learning a new operational vocabulary.
26. As a developer, I want a mock External Source to satisfy the same Connector contract, so that planner and executor behavior can be tested without S3.
27. As a developer, I want Iceberg and future Hudi Connectors to implement the same TableProvider and BatchReader seams, so that TiDB Core does not accumulate source-specific branches.
28. As a developer, I want the Connector to return a stable columnar ExternalBatch, so that executor implementation details do not leak into every Connector.
29. As a developer, I want Connector capabilities to be explicit, so that the planner only pushes operations that the source can implement correctly.
30. As a release owner, I want a real-environment end-to-end acceptance journey, so that passing unit tests cannot hide deployment, credential, Catalog, S3, or interoperability failures.
31. As a release owner, I want the Lake Capability disabled to preserve native TiDB behavior, so that existing Native Table users are not forced onto the new path.
32. As a release owner, I want Lake and Native workloads to run in separate TiDB instances when needed, so that physical deployment isolation protects native workloads.

## Implementation Decisions

- The feature is a Lake Capability with a common External Source model.
- The first release is read-only and supports one Iceberg REST Catalog, S3-backed Parquet, latest snapshot at statement start, and joins between External Tables and Native Tables.
- The first Connector is an in-process module. The common seam must not prevent a future out-of-process implementation.
- The user-facing registration object is an External Catalog. `CREATE EXTERNAL CATALOG`, `SET CATALOG`, and `catalog.namespace.table` are the primary SQL model; the remote Catalog, not a copied local table list, owns namespace/table discovery.
- Catalog endpoint, warehouse, TLS, and authentication are server-side Catalog Profile configuration. S3 secrets are server-side Credential Profile configuration. Neither is embedded in SQL, plans, or ordinary query logs.
- The Iceberg Catalog schema is authoritative. Registration loads and maps the schema into TiDB types; the DDL does not require duplicate column declarations.
- Each statement loads the Catalog table metadata at statement start and fixes one snapshot for all external scan tasks in that statement. The External Catalog stores registration identity and profiles, not a permanent file list or duplicated table schema.
- The Connector is split into two seams:
  - `TableProvider` loads schema and snapshot metadata and creates scan tasks from projection, filter, limit, and source-specific pruning requirements.
  - `BatchReader` opens one scan task, returns columnar ExternalBatch values, supports cancellation, and closes all readers and network resources.
- ExternalBatch is a TiDB-owned columnar contract with schema, column vectors, row count, memory accounting, end-of-stream, and error behavior. The Lake executor converts it to TiDB chunks.
- Each Connector publishes a capability set. The planner pushes down only declared capabilities; unsupported predicates remain in TiDB execution for correctness.
- Iceberg planning reads the fixed snapshot's manifest list and manifests, performs partition/file pruning, and then reads selected Parquet footers, columns, row groups, and trustworthy statistics from S3.
- The Lake physical plan and executor expose common EXPLAIN and metrics fields: source identity, Catalog table, snapshot ID, pruning decisions, pushdown decisions, selected files, rows, and bytes. Connector-specific fields are additive.
- Catalog, credential, and schema errors fail the statement. Transient object-store errors may use bounded exponential-backoff retries. Cancellation stops external work promptly. The executor never returns silent partial results.
- Cross-storage transaction consistency is not provided in the MVP. TiKV and Iceberg follow their own read snapshot semantics; no global transaction spans them.
- Lake and Native workloads can use separate TiDB instances for physical isolation. A shared resource scheduler inside one TiDB instance is out of scope.
- The Lake Capability is disabled by default unless explicitly configured. Native Table compilation, execution, and behavior must remain unchanged when it is disabled.
- The implementation should reuse existing TiDB parser, table metadata, InfoSchema, logical/physical plan, and executor lifecycle contracts. Existing object-storage abstractions may be reused behind the Connector, but S3 details must not become TiDB Core concepts.

## Testing Decisions

### Test quality

Tests assert observable behavior at the highest practical seam. They verify SQL results, plan diagnostics, snapshot selection, pushdown decisions, error classes, cancellation, and resource cleanup. They do not assert private helper call order or a particular internal data structure.

### Development tests

- Parser tests cover valid and invalid External Table DDL and round-trip restoration.
- Metadata/InfoSchema tests cover creation, lookup, visibility, schema mapping, profile references, and unsupported mutation operations for read-only tables.
- Planner tests use a mock TableProvider to verify schema propagation, capability-aware pushdown, partition/file pruning metadata, join planning, and EXPLAIN fields.
- Executor tests use a mock BatchReader to verify Open/Next/Close, columnar batch conversion, cancellation, bounded retry behavior, memory/error propagation, and no partial-success behavior.
- Connector contract tests are shared by the mock Connector and Iceberg Connector. They cover fixed snapshot identity, projection/filter/limit requests, capability declarations, batch boundaries, EOF, cancellation, and classified failures.
- Iceberg metadata tests use deterministic REST responses and manifest fixtures to verify snapshot loading, manifest pruning, schema mapping, and selected-file planning without requiring a live S3 deployment.
- Parquet reader tests use deterministic files covering projection, row groups, statistics, logical types, unsupported types, and S3 range reads.
- Native regression tests demonstrate that disabling the Lake Capability leaves representative Native Table plans and results unchanged.

### Real-environment release gate

A release candidate must pass an end-to-end user journey in a real environment containing TiDB, a real Iceberg REST Catalog, real S3-compatible object storage, real Parquet data, and a Native Table:

1. Provision or select the Catalog and object storage and configure a Catalog Profile and Credential Profile.
2. Verify connectivity and permissions using the product's supported administrative path.
3. Register an External Table through SQL.
4. Query the External Table with projection, filter, LIMIT, COUNT(*), and partition-prunable predicates.
5. Run a Hybrid Query joining the External Table with a Native Table.
6. Inspect EXPLAIN and execution metrics for source identity, snapshot, pruning, pushdown, files, rows, and bytes.
7. Commit or expose a newer Iceberg snapshot and verify that a subsequent statement sees it while one statement remains on one snapshot.
8. Exercise invalid credentials, unavailable Catalog/S3, incompatible schema, cancellation, and transient network failure; verify actionable errors, bounded retries, prompt cancellation, and no silent partial results.
9. Verify that a separate Native TiDB instance continues normal Native Table behavior while the Lake instance performs external scans.

This real-environment, full-journey test is a release gate. Mock and integration tests are necessary for fast feedback but cannot replace it.

## Out of Scope

- INSERT, UPDATE, DELETE, MERGE, CTAS, or any other Lake write path.
- Cross-storage transactions, atomic commits, or a global snapshot spanning TiKV and Iceberg.
- Iceberg time travel or user-selected historical snapshots.
- Iceberg delete files, row-level deletes, and rewrite semantics.
- Iceberg schema evolution support beyond detecting and reporting incompatible changes.
- Hudi, Delta Lake, Hive, or other Connectors in the first release; the common seam must reserve room for them.
- Direct S3 path/manifest table identity in the SQL surface.
- Per-query credentials or secret values in SQL.
- A shared Lake/Native resource scheduler inside one TiDB instance.
- An out-of-process Connector implementation in the first release.
- Cost-model perfection, aggregation pushdown beyond the MVP COUNT(*) behavior, runtime filters, or broad adaptive execution work.
- Silent partial results, best-effort scans that hide missing data, or indefinite retries.

## Further Notes

The research report at `docs/research/tidb_for_lake_mvp_research.md` records primary-source findings for TiDB v8.5.8, Iceberg 1.9.1, and the Parquet format. ADR-0001 records the original External Source boundary; ADR-0002 supersedes its per-table Iceberg registration surface with Catalog-native access. Both documents are inputs to implementation tickets and should remain consistent with this spec.
