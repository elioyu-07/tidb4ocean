# Catalog-Native Iceberg Architecture

## Purpose

This document turns ADR-0002 into deep modules and explicit seams for the P0 Catalog-native Iceberg path. It is a design artifact, not an implementation plan disguised as a public API: the interfaces below define caller-visible contracts, while storage formats, HTTP clients, and schema-cache data structures remain inside their modules.

The executable delivery ledger for this architecture is
`docs/design/2026-12-24-catalog-native-delivery-checklist.md`. It maps the
completed seams and remaining Catalog DDL, name-resolution, InfoSchema,
migration, and release-gate slices back to the MVP Epic.

## Domain invariants

1. An **External Catalog** is a local registration; a **Catalog** is the remote metadata authority. Remote namespaces and tables are discovered, not copied as permanent local DDL objects.
2. A table is identified by one canonical **Catalog Identity**: `(external catalog UUID, namespace path, table name)`. The identity is independent of a query, worker, cache entry, or refresh cycle.
3. A multi-level Iceberg namespace is one reversible **Namespace** path presented as one logical SQL database. Encoding must be deterministic and collision-free; joining segments with an unescaped dot is not sufficient.
4. Schema, metadata location, and snapshot are authoritative at the remote Catalog. A query sees one **Pinned Snapshot**, never a mixture produced by concurrent refreshes.
5. Secrets are referenced by name and resolved only inside the catalog/credential adapter. They never cross the SQL, plan, diagnostic, or worker-context interface.
6. A worker can execute only an authorized, immutable **External Object Context**. It must not discover a different table or silently substitute a newer snapshot while restoring a plan.

## Module map and seams

The modules below are deliberately deep: callers learn a small interface while each module owns validation, retries, error translation, and lifecycle rules. The existing Iceberg reader remains an Adapter behind the new Catalog seams rather than becoming a second resolver.

### 1. `CatalogRegistry` — persisted local catalog registration

**Seam:** TiDB control-plane metadata and SQL DDL.

**Interface:** resolve a catalog by name/ID, enumerate catalogs visible to a principal, and mutate local registration (`create`, `alter`, `drop`). A returned descriptor contains provider type, catalog UUID, encrypted/indirect connection properties, owner, credential-reference names, version, and cache policy; it never contains a raw secret.

**Invariants:** names are unique per tenant; UUID and version are stable; `drop` invalidates local cache only; no registry operation calls a remote Iceberg drop. The registry rejects plaintext secret properties before persistence.

**Adapters:** TiDB system-table metadata for production; an in-memory registry for parser/resolver tests. The REST provider is not a registry implementation.

### 2. `CatalogResolver` — SQL identity to immutable table view

**Seam:** parser/planner/InfoSchema callers to catalog metadata.

**Interface:** resolve a catalog-qualified table or namespace using session defaults and explicit identifiers, returning an immutable `ResolvedExternalTable`/`ResolvedNamespace` view. The view includes Catalog Identity, Virtual Object ID, mapped logical database name, authoritative schema, metadata location, schema ID, Pinned Snapshot, credential reference, and provider capabilities.

**Resolution contract:** explicit `catalog.namespace.table` wins; `SET CATALOG` supplies only the session default; without a default catalog, two-part names retain native TiDB semantics. `USE db` selects a namespace in the current catalog, not a new local registration.

**Failure contract:** unknown catalog/namespace/table, unsupported type, unauthorized discovery, stale/unavailable refresh, and missing snapshot are classified errors. No resolver result is returned with a partially populated identity.

### 3. `CatalogProvider` — remote catalog protocol

**Seam:** `CatalogResolver` to a provider-specific remote Catalog.

**Interface:**

```text
ListNamespaces(ctx) -> namespace paths
ListTables(ctx, namespace path) -> remote table identities
LoadTable(ctx, namespace path, table) -> authoritative table metadata
Capabilities() -> provider capabilities
```

The provider owns REST `/v1/config` prefix negotiation, multi-level namespace encoding, pagination, HTTP status/error translation, credential injection, and bounded retry policy. `LoadTable` returns metadata sufficient to pin schema, metadata location, snapshot, and manifest list; it does not return a mutable reader.

**Adapters:** Iceberg REST is the P0 adapter. A provider registry may later add JDBC/Hive/other catalogs without changing resolver or executor interfaces. The current `pkg/external/iceberg.RESTCatalog` is the starting implementation but must be extended beyond its minimal single-namespace load-table path.

### 4. `CatalogMetadataCache` — freshness and refresh policy

**Seam:** internal seam of `CatalogResolver`, replaceable in tests.

**Interface:** get metadata by Catalog Identity with a freshness mode (`normal`, `force refresh`, `diagnostic stale`) and invalidate by catalog/namespace/table. The cache records fetched-at, remote version/schema/snapshot, last successful error, and source of freshness.

**Invariants:** default TTL is five minutes; expiry triggers lazy reload; explicit refresh invalidates matching entries. Last-known metadata may be shown for diagnostics only. Query planning is fail-closed when a refresh cannot produce a usable authorized snapshot; it never silently executes from stale metadata.

### 5. `VirtualSchemaMaterializer` — remote objects as TiDB schema views

**Seam:** resolver to InfoSchema/schema-guard consumers.

**Interface:** materialize a namespace view or table view from a resolved immutable metadata record, including logical database/table names, columns, field IDs, type mapping, visibility, and Virtual Object ID. It does not own remote HTTP, permissions, or scan execution.

**Stable ID rule:** derive Virtual Object ID from a versioned canonical encoding of `(catalog UUID, namespace segments, table name)` using the external-object ID range. The implementation must use collision detection and a format/version byte; statement-local incrementing mock IDs are not acceptable identities. The canonical namespace encoding must preserve segment boundaries and name-case semantics.

**Schema rule:** Iceberg field IDs remain authoritative, including nested/list/map fields. Unsupported or unsafe types fail materialization; they are not silently converted to strings or NULL.

### 6. `ExternalObjectContext` — distributed plan payload

**Seam:** planner/driver to worker schema restoration and external scan setup.

**Interface:** immutable serialization/deserialization of one or more resolved external objects. Each object carries Catalog UUID/name, namespace path, table name, Virtual Object ID, mapped database ID/name, schema ID/fingerprint, metadata location, Pinned Snapshot ID, manifest-list reference, provider type, and credential-reference name. It carries no secret, mutable cache pointer, or “latest snapshot” marker.

**Restore contract:** worker validates local Catalog Usage/External Select for each object, reconstructs the schema view through the resolver/materializer, verifies identity and schema fingerprint, and binds the exact pinned snapshot before opening a reader. Missing authorization, identity mismatch, or snapshot mismatch fails the task; the worker does not fall back to a fresh latest snapshot.

### 7. Existing `TableProvider`/`BatchReader` seam — execution Adapter

**Seam:** planner/executor to source-specific file scan.

The existing `TableProvider`/`BatchReader` and `ExternalBatch` contracts remain the execution seam. A Catalog-native planner supplies the immutable resolved context to the Iceberg provider; the provider plans manifests and builds Parquet readers from that context. Projection/filter/partition pruning, EXPLAIN fields, runtime metrics, cancellation, and no-partial-results behavior remain behind this seam.

The reader must not perform a second unpinned Catalog lookup during `Open` or `Next`. If a compatibility adapter needs remote I/O, it receives the already pinned metadata and may refresh only to validate the same identity/snapshot, never to replace it.

### 8. Bounded Parallel External Scan boundary (V1)

The versioned `pkg/external/scan` contract is the sole owner of bounded local
parallelism. `ScanSplit` is a connector-neutral, file-level V1 unit with a typed
range shape reserved for future row-group/byte ranges; `ScanController` owns split
validation, query/instance admission, unordered batch delivery, backpressure,
pre-first-batch retry, cancellation, and fail-closed terminal state. Iceberg and
Parquet adapters open exactly one validated split and never create a second Catalog
identity. This boundary is intentionally reusable by the later distributed External
Scan/Exchange features without expanding V1 into MPP.

## Cross-module contracts

### Permissions

`Catalog Usage` is checked before namespace/table discovery; `External Select` is checked before planning and again during worker restoration. Remote Catalog ACLs are not implicitly treated as TiDB grants. The minimum fail-closed checks are required for the first Catalog-native query path; full `GRANT`/`SHOW` syntax and inheritance surfaces can land in the P1 discovery slice.

Catalog DDL uses a separate local control-plane policy: `SUPER` is the cluster
administrator override, global `CREATE` is required to register a Catalog, and
the descriptor `owner` may alter or drop that Catalog. A missing privilege
manager is denied for user SQL; only trusted restricted/internal sessions may
bypass this check. This policy never grants remote namespace/table access—those
operations still require Catalog Usage and External Select.

### Snapshot and schema consistency

The planner resolves schema and current snapshot once, creates one `External Object Context`, and passes it to all scan tasks. A later remote commit affects only a later statement or an explicit refresh. An incompatible schema change causes a classified planning/restore error; it never silently remaps columns by ordinal.

### Error classes

Adapters translate failures into stable classes: catalog-not-found, namespace/table-not-found, permission-denied, catalog-unavailable, metadata-invalid, unsupported-type, snapshot-unavailable, stale-refresh, context-mismatch, and cancelled. Callers can render these without inspecting REST or object-store strings.

### Diagnostics

EXPLAIN and runtime metrics consume the resolved context and report Catalog Identity, snapshot ID, schema ID/fingerprint, pruning/pushdown decisions, selected/read files, rows, bytes, and refresh/cache state. Credential values are never rendered.

## Delivery slices

### P0 — Catalog-native read path

1. Persist External Catalog descriptors and credential references; add `CREATE/DROP/SET EXTERNAL CATALOG` parsing and resolver hooks.
2. Implement deterministic namespace mapping, Virtual Object ID, dynamic schema materialization, and resolver precedence.
3. Extend Iceberg REST adapter for config/prefix, namespace paths, load-table schema/snapshot, and classified errors.
4. Add five-minute cache + explicit refresh + fail-closed planning; create immutable External Object Context and pin snapshot at statement planning.
5. Reuse the current Iceberg reader/provider through the context; add EXPLAIN/metrics and minimum permission checks.
6. Remove the public Iceberg `CREATE EXTERNAL TABLE` path and migrate tests/docs to Catalog-native SQL.

### P1 — discovery and distributed hardening

Add SHOW/DESCRIBE surfaces, complete grant/inheritance syntax, worker recovery tests, time travel, cross-source JOIN correctness, cache observability, and broader nested type coverage.

### P2 — product convergence

Make Catalog-native SQL, API examples, release gates, and user documentation the only primary Iceberg path. Any raw Parquet/CSV/ORC registration is a separately scoped feature, not an implicit Iceberg compatibility alias.

## Prototype acceptance criteria

Before TDD implementation begins, a prototype should prove the narrowest vertical seam without changing production SQL behavior: resolve `catalog.namespace.table` against a fake registry/provider, materialize a deterministic Virtual Object ID and schema, create an immutable External Object Context with one snapshot, and feed that context to the existing mock/ Iceberg reader. Tests must prove explicit catalog precedence, namespace round-trip, snapshot non-drift, no secret serialization, fail-closed refresh, and worker identity/permission rejection.

### Prototype verdict (2026-12-24)

The throwaway browser/Node prototype was captured in an external checkout (commit `02fe92800069dcaaa7d0db42fca6dd9319b24340`; the local checkout path is intentionally omitted). Running the embedded logic with Node produced all invariant checks: explicit catalog resolution selected `lake.analytics/sales.orders`; the length-prefixed namespace encoding round-tripped without segment collisions; the Virtual Object ID stayed stable; a refresh advanced the remote snapshot without changing the already-created context; a failed refresh rejected a new plan (fail-closed); and the serialized context contained only `credentialRef`, not the secret. This validates the state shape and leaves the production implementation to TDD at the seams above.

### First TDD tracer bullet

Issue #17 implements the first production seam in `pkg/external/catalog_context.go` with behavior tests in `pkg/external/catalog_context_test.go`. The slice now provides validated Catalog Identity, reversible namespace keys, versioned stable Virtual Object IDs, and JSON round-tripping for pinned External Object Context with unknown-field rejection. It intentionally does not change SQL parsing, persistence, or the existing reader; `go test ./pkg/external/...` is the green proof for this seam.

### REST provider tracer bullet

The next Issue #17 slice extends `pkg/external/iceberg.RESTCatalog` with the `CatalogProvider` seam: explicit `/v1/config` prefix discovery, multi-level namespace paths, paginated namespace/table listing, metadata-location capture, and a classified empty-current-snapshot error. Existing single-namespace `LoadTable` callers remain compatible; SQL and persistence are still intentionally untouched.

### Pinned reader tracer bullet

`external.PinnedTableProvider` and `iceberg.Provider.NewReaderWithContext` now form the execution hand-off for an immutable `ExternalObjectContext`. The pinned path validates identity and snapshot, plans manifests from the context's manifest list, and never invokes `CatalogLoader`; the legacy `NewReader` path remains available until the planner/executor starts supplying contexts universally.

### Resolver-to-reader hand-off

`external.NewReaderWithObjectContext` now resolves the provider and requires the `PinnedTableProvider` seam. A legacy provider returns a classified error instead of falling back to an unpinned read, making the snapshot-consistency invariant enforceable at the common execution seam. The executor still needs a later slice to construct and pass contexts from the actual plan.

### Executor hand-off tracer bullet

`ExternalTableReaderExec.SetObjectContext` stores a validated statement context, and `openReader` chooses `NewReaderWithObjectContext` when it is present. The existing builder continues to leave the field unset for the legacy path, so current SQL behavior is unchanged while a Catalog-native planner can opt into fail-closed pinned execution.

### Physical-plan context tracer bullet

`PhysicalTableScan.ExternalObjectContext` is now the plan seam for Catalog-native metadata. `SetExternalObjectContext` validates and copies the context, and the executor builder uses `newExternalTableReaderExecFromPlan` to install it automatically. The current planner does not populate the field yet; the next slice will bind `ResolvedExternalTable` output to this plan seam.

### Resolver-to-context tracer bullet

`NewExternalObjectContextFromResolvedTable` now converts a `ResolvedExternalTable` plus statement-start metadata into the worker payload. It verifies Catalog UUID, logical database, and Virtual Object ID consistency and fills provider/credential references from the persisted descriptor, preventing a plan caller from substituting a different adapter or credential.

### Logical-to-physical plan tracer bullet

`logicalop.DataSource.BindResolvedExternalTable` stores the constructed context on the logical external scan; `GetPhysicalScan4LogicalTableScan` copies it to `PhysicalTableScan`, and the existing builder/reader hand-off then enforces pinned execution. This closes the Resolver → logical plan → physical plan → reader path for mock callers while leaving SQL name resolution as the next integration seam.

### Iceberg metadata tracer bullet

`iceberg.Provider.ResolveContextInput` now turns one REST/`CatalogLoader` metadata load into schema fingerprint, metadata location, snapshot ID, and manifest-list facts. The resulting input can be passed to `NewExternalObjectContextFromResolvedTable`; later Catalog refreshes do not alter the context or reader created from that statement-start record.

### Planner statement-hook tracer bullet

`CatalogStatementResolver` is an optional `PlanContext` value keyed by `CatalogStatementResolverKey`. When present, `logicalop.DataSource.BindExternalObjectContextFromStatementHook` resolves and binds context at physical-scan construction; `GetPhysicalScan4LogicalTableScanWithContext` propagates resolver errors instead of silently producing an unpinned Catalog-native plan. With no hook, the legacy path remains unchanged.

### REST Catalog statement-resolver adapter tracer bullet

`iceberg.CatalogStatementResolverAdapter` now bridges the generic local
`CatalogResolver` to an Iceberg `CatalogProvider` factory. It takes the
catalog-qualified identity from `TableInfo`, applies explicit-catalog/session
default precedence and local Usage/Select checks, loads one REST table metadata
record (including multi-level namespace paths), and returns the immutable
`ExternalObjectContextInput` facts used by the planner hook. The adapter never
places endpoint or credential values in the context; a provider-factory error,
authorization failure, missing table, or invalid snapshot fails planning closed.

### Catalog metadata cache tracer bullet

`iceberg.CatalogMetadataCache` now provides the resolver adapter's freshness
seam with a five-minute default TTL, defensive metadata copies, per-table and
per-Catalog invalidation, and synchronous reload on expiry. Query planning
never falls back to a stale entry when the remote refresh fails; an explicit
refresh invalidates the entry first and returns the provider error. The cache
stores only validated Iceberg metadata and remains independent of credentials
or mutable reader state.

### Worker authorization restore tracer bullet

`ExternalObjectContext` now carries the resolved local Catalog name in
addition to the stable UUID identity. `WithCatalogAuthorization` attaches the
worker's local Usage/External Select checker to the execution context, and
`NewReaderWithObjectContext` rechecks both permissions before opening a pinned
reader. A missing or mismatched Catalog descriptor fails closed; no worker
authorization path falls back to a newer remote snapshot.

### Catalog persistence registry tracer bullet

`external.CatalogStore` and `PersistentCatalogRegistry` now define the
control-plane persistence seam for local External Catalog descriptors. The
memory store models a system-table adapter with create/get/update/drop/list,
stable UUIDs, optimistic versions, deterministic listing, and no secret
fields. Dropping a descriptor invalidates the local metadata cache by UUID and
never invokes a remote Iceberg mutation; the existing `CatalogRegistry` lookup
contract remains unchanged for query planning.

`external.SQLCatalogStore` further adapts that seam to a narrow
secret-free `CatalogRowBackend`, so the eventual TiDB system-table executor can
own transactions and SQL error translation without introducing a dependency
cycle into `pkg/external`.

The first system-table slice now defines the reserved
`mysql.tidb_external_catalog` schema, bootstrap/upgrade creation, and a
parameterized `RestrictedSQLCatalogRowBackend`; runtime control-plane wiring
and a real session integration gate remain in C1.

## Iceberg metadata-aware planning boundary (Feature 007)

Iceberg v1-v3 metadata is treated as a planning contract, not an opaque file
list. Manifest tasks retain the writing partition-spec ID, schema field IDs,
content type, and optional data-file metrics. Partition pruning uses Iceberg's
inclusive projection: unknown transforms or metrics retain work, while identity,
truncate, bucket, and temporal transforms may prove exclusion only after field,
snapshot, schema, and spec validation. Planner consumers receive only
source-neutral rows/bytes/provenance facts; they do not import Iceberg or Parquet
packages. Active delete files and unsupported v4/root-manifest content fail
closed until their own feature specifications define row semantics.
