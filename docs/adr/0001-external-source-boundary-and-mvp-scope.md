# ADR-0001: External Source Boundary and MVP Scope

- **Status:** Superseded by [ADR-0002](./0002-catalog-native-iceberg-access.md)
- **Date:** 2026-12-23

This ADR records the original External Table MVP boundary. The Catalog-native SQL surface and dynamic namespace/table model are now governed by ADR-0002; the Connector, read-only, snapshot, and common External Source contracts below remain useful where they do not conflict.

## Context

TiDB for Lake must support an initial S3 + Parquet + Iceberg path while leaving room for additional table formats such as Hudi. The first release must not couple TiDB Core to any one storage system, file format, or table format, and it must preserve native TiDB behavior when the Lake capability is disabled.

## Decision

1. TiDB Core will depend on a common **External Source** model rather than on S3, Parquet, Iceberg, or Hudi specifics.
2. A **Connector** owns the source-specific integration and presents that source through the common model.
3. The first MVP is read-only and supports:
   - one Iceberg REST Catalog;
   - S3-backed Parquet data;
   - the latest table Snapshot at query start;
   - Hybrid Queries that join external data with Native Tables.
4. The MVP excludes writes, cross-storage transactions, time travel, delete files, and schema evolution. The design must leave explicit extension points for them.
5. When the Lake Capability is disabled, native TiDB compilation, execution, and behavior remain unchanged.
6. The MVP Connector runs as an in-process module behind the common boundary. The boundary must remain replaceable so an out-of-process Connector can be introduced later without changing the External Source contract.
7. Users access external data through an explicit **External Table** SQL object rather than direct Catalog addressing in every query.
8. The MVP exposes a `CREATE EXTERNAL TABLE` SQL DDL for registration. Its semantics are Catalog-native: the DDL references connector, Catalog, namespace, and table identity; it does not expose an S3 path or manifest location as the table identity. Credentials remain in server-side configuration and are not embedded in SQL text.
9. The MVP query contract includes projection pushdown, filter pushdown, LIMIT pushdown, Iceberg partition pruning, `COUNT(*)`, and inner joins between External Tables and Native Tables.
10. External Tables reference a server-side Credential Profile by name. Secret values never appear in SQL text, query plans, or ordinary query logs.
11. Hybrid Queries do not provide cross-storage transaction consistency in the MVP. Each source follows its own read snapshot semantics; no global transaction spans TiKV and Iceberg.
12. Catalog connection details are kept in a server-side named Catalog Profile. External Table DDL references the profile name; endpoint, warehouse, TLS, and catalog authentication are not embedded in SQL.
13. The Iceberg Catalog schema is authoritative for External Tables. `CREATE EXTERNAL TABLE` identifies the Catalog table and does not require a duplicate column declaration in the DDL.
14. Each query loads the Catalog table metadata at statement start and fixes one Iceberg snapshot for all external scan tasks in that query. The External Table stores identity and profiles, not a permanent file list.
15. Catalog, credential, and schema errors fail the statement. Transient object-store failures may use bounded exponential-backoff retries; cancellation stops external work promptly, and the executor never returns silent partial results.
16. The MVP uses separate TiDB instances for Lake and Native workloads when physical resource isolation is required. Cross-workload resource scheduling inside one TiDB instance is out of scope.
17. Lake physical plans and executors expose a uniform diagnostic contract in `EXPLAIN` and execution metrics: source identity, fixed snapshot ID, pruning/pushdown decisions, files selected, and bytes/rows read. Connector-specific details are additive, not replacements for the common fields.
18. Connectors exchange data with the executor through a TiDB-owned columnar `ExternalBatch` contract. The executor converts batches to TiDB chunks; Connectors do not depend directly on executor chunk internals.
19. The common Connector seam is split into `TableProvider` (schema, snapshot, and scan planning) and `BatchReader` (Open/Next/Close/cancel for one scan task).
20. Each Connector publishes a capability set. The planner pushes down only capabilities declared by that Connector; unsupported predicates remain in TiDB execution for correctness.

## Rationale

This boundary validates the highest-risk path—external scan plus Hybrid Query—without making the first release responsible for every table-format semantic. It also makes adding a future Connector an extension of the common model instead of a change to TiDB Core.

## Consequences

- The first vertical slice can use a mock External Source before the Iceberg Connector is complete.
- The query path needs an explicit boundary between TiDB planning/execution and source-specific integration.
- In-process execution keeps the MVP operationally small, so the module boundary must be strict about dependencies, errors, cancellation, and resource accounting.
- The External Table surface gives permissions, schema, Snapshot selection, and lifecycle management a stable SQL object to attach to.
- SQL DDL provides a native registration workflow, while a future control-plane API can create the same External Table metadata.
- The External Table DDL is a TiDB registration object over a Catalog table, not a Hive-style directory-backed table definition.
- The initial pushdown contract is intentionally narrow; aggregation and runtime-filter pushdown remain later optimization work.
- Credential rotation can happen at the Credential Profile without rewriting External Table definitions or application SQL.
- Catalog endpoint and environment changes can happen at the Catalog Profile without rewriting External Table definitions or application SQL.
- Schema duplication is avoided: the Connector maps the Catalog schema into TiDB types and reports incompatible schema changes explicitly.
- A new Iceberg snapshot becomes visible to subsequent statements without changing the External Table definition; one statement never mixes snapshots.
- Failure handling is explicit: callers can distinguish configuration/schema failures from bounded transient-read exhaustion and cancellation.
- Deployment topology, rather than a shared in-process resource pool, provides physical isolation between Lake and Native workloads.
- Operators can verify the same scan facts for Iceberg and future Connectors without learning a different diagnostic vocabulary.
- A stable batch contract and split planning/reading seam allow future Connectors without exposing TiDB executor internals or creating one large source-specific interface.
- Capability negotiation preserves correctness when different table formats support different pushdown operations.
- Snapshot semantics and unsupported table-format features must be visible in user-facing behavior and documentation.
- Additional source support is not free: each Connector must satisfy the common model and its behavioral tests.

