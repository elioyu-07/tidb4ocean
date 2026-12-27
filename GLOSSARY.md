# Domain Glossary

This glossary defines the Catalog-native external data model used by TiDB for Lake. It distinguishes local registration objects from remote Iceberg objects so SQL naming, permissions, caching, and execution can share one vocabulary.

## External Source

A data system outside TiDB's native transactional storage that exposes table data for querying.

## Native Table

A table stored in TiDB's native transactional storage and governed by TiDB's existing transaction and consistency behavior.

## External Catalog

A persisted TiDB registration that names and configures one remote **Catalog** without copying that Catalog's namespaces or tables into TiDB. Dropping an External Catalog removes the local registration, not remote data.

## External Table

A logical table exposed by an **External Catalog** through a Catalog-qualified name; its schema and current **Snapshot** come from the remote **Catalog** rather than from a separately maintained local table definition.

_Avoid_: external-table registration, table alias (unless explicitly discussing a future compatibility alias)

## Catalog Identity

The stable tuple of External Catalog, namespace path, and table name that identifies one remote table independently of a query, worker, or metadata refresh.

## Namespace

A hierarchical name in a remote **Catalog** that groups tables and is presented as a logical database in SQL. A multi-level namespace remains one reversible namespace path; it is not silently split into unrelated local databases.

## Virtual Object ID

A stable TiDB identifier derived from a **Catalog Identity** for planning, schema lookup, and distributed execution. It is not a remote Iceberg identifier and must remain stable across statements and workers.

## Lake Query

A query that reads data from one or more External Sources.

## Hybrid Query

A SQL query that combines data from an External Source with one or more Native Tables.

## Catalog

The remote metadata authority that identifies namespaces and tables and resolves their schema, table history, and current **Snapshot**.

## Connector

The integration that makes one External Source available through the common External Source model.

## Table Format

The table-level contract that defines logical tables, metadata, snapshots, and table history. Iceberg and Hudi are table formats.

## File Format

The physical encoding used to store table records. Parquet is a file format.

## Pushdown

The execution of a query operation as close as possible to the data source so less data crosses the source boundary.

## Partition Pruning

The elimination of external table partitions that cannot contribute rows to a query.

## Snapshot

A consistent view of a table's data at a point in that table's history.

## Pinned Snapshot

The **Snapshot** selected once while a statement is planned and then used unchanged by every external scan task in that statement.

## Catalog Metadata Cache

A bounded local view of Catalog namespaces, table schemas, and snapshots with an explicit freshness policy. A stale entry may remain visible for diagnosis, but a failed refresh cannot silently authorize a query to read stale metadata.

## External Object Context

The immutable, serializable identity and pinned metadata needed to resolve an external database or table on a worker. It carries references and snapshot facts, never raw credentials or mutable cache state.

## Catalog Usage

The permission to discover and resolve an **External Catalog** and its **Namespace** metadata.

## External Select

The permission to read rows from a Catalog-qualified **External Table** after **Catalog Usage** has been granted.

## Credential Profile

A server-side named reference to the credentials used to access an External Source. SQL refers to the name, never to the secret value.

## Control Plane

The part of the product that manages External Source registration, Catalog metadata, credentials, access policy, and health state.

## Data Plane

The part of the product that plans and executes Lake Queries, including external scans, pushdown, batching, and resource controls.

## Lake Capability

The optional product capability that enables Lake Queries and Hybrid Queries. When disabled, Native Tables retain their existing behavior.

## ScanSplit

A versioned, connector-neutral unit of External Scan work tied to one Pinned Snapshot.
V1 executes file ranges; the contract is shaped for future row-group or byte ranges.

## Scan Controller

The query-local owner of ScanSplit validation, bounded reader scheduling, queue and
memory permits, backpressure, retry/cancellation, and the final fail-closed scan state.

## External Batch

A bounded batch emitted by one ScanSplit with split/Snapshot identity and explicit
memory ownership. Delivery transfers ownership exactly once to the consumer.

## Columnar Batch

An optional External Batch representation that keeps projected values in typed
columns until a row-oriented consumer requests materialization. It has explicit
ownership and release semantics and must remain equivalent to the row view.

## Range/Page Manager

A statement-scoped data-plane component that preserves exact remote byte-range
semantics while combining adjacent ranges and issuing bounded read-ahead. It is
not a whole-object downloader and stops work on cancellation or early close.

## Versioned Page Cache

A bounded local cache of remote pages keyed by object identity/version, aligned
range, page size, and isolation scope. Missing or weak version identity bypasses
reuse; stale or cross-tenant pages must never be returned.

## Resource Budget

The query-local and Lake-instance limits for readers, queued batches, bytes in flight,
remote requests, and scan time. Effective admission uses the smaller available capacity.

## Scan Diagnostic

Redacted plan/runtime facts for an External Scan: Catalog identity, Snapshot, files,
rows, bytes, concurrency, retries, cancellation, resource events, phase timings, and
terminal state. Credentials, signed URLs, and authorization headers are excluded.

## Pruning Decision

A statement-scoped, redacted decision for one file or Parquet row group. It records
whether the unit was selected, pruned, or retained as uncertain, the metadata source
used as proof, and the pinned Snapshot/schema binding. Uncertain metadata never
excludes rows.

## Retained Uncertain

A metadata-pruning outcome meaning that the available partition, statistics,
dictionary, Bloom, or page-index evidence could not safely prove exclusion. The unit
remains eligible for normal reading and residual SQL evaluation.

## External Runtime Scope

The explicit server/session/statement/worker owner of connector factories, Catalog
resolution, authorization, budgets, pinned context, and redacted diagnostics. A
child scope inherits only documented values and cannot leak mutable state into a
different session or statement.

## Batch Ownership

The lifecycle contract that gives one reader/controller authority over an External
Batch payload. Delivery, row/columnar conversion, and release are monotonic and
at-most-once; cancellation and early close must not duplicate or silently drop
rows.

## External Plan Policy

The source-neutral planner decision boundary for external scan cost quality,
join method/build side, pushdown eligibility, stale-statistics handling, and
redacted rejected alternatives. It is a no-op for native-only planning.

## Iceberg Partition Spec

The versioned Iceberg mapping from source field IDs to partition field IDs and
transforms. A manifest must be planned with the spec that wrote its data file;
the table default spec is not sufficient when partition evolution exists.

## Iceberg Field ID

The stable identity of an Iceberg schema field. Names and ordinals may change,
but manifest metrics and file projection remain keyed by field ID.

## Inclusive Projection

A partition predicate that may retain false-positive files but must never prune
a file containing a row that satisfies the original SQL predicate.

## Data-File Metrics

Manifest facts such as record count, file size, value/null counts, and typed
lower/upper bounds. Missing metrics are unknown and cannot be treated as zero.
