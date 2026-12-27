# ADR-0002: Catalog-Native Iceberg Access

- **Status:** Accepted
- **Date:** 2026-12-24

TiDB for Lake must expose Iceberg tables without requiring one local registration per remote table. We adopt a persisted **External Catalog** as the local registration and make `CREATE EXTERNAL CATALOG`, `SET CATALOG`, and `catalog.namespace.table` the primary SQL model. Namespaces are discovered dynamically and presented as logical databases; table schemas and snapshots remain authoritative in the remote Catalog and are materialized only for the current resolution/plan.

## Decision

1. Persist External Catalog identity, provider type, connection properties, owner, version, and credential references in TiDB metadata. Never persist raw secrets in SQL-visible metadata, plans, logs, or worker context. The control-plane store exposes optimistic version checks and local-only drop invalidation.
2. Resolve a Catalog-qualified table through the stable **Catalog Identity** `(external catalog, namespace path, table name)`. A multi-level namespace is one reversible path mapped to one logical database name; it must not be silently split or collide with another path.
3. Pin the Catalog schema, metadata location, and latest valid Iceberg snapshot once at statement planning. Every external task in that statement consumes the same immutable pinned snapshot; refreshes affect only later statements.
4. Keep the existing `TableProvider`/`BatchReader` execution seam and adapt the Iceberg REST provider behind it. Catalog modules own identity, metadata, cache, permissions, and snapshot context; the reader continues to own file planning, pruning, decoding, and batches.
5. Use a stable **Virtual Object ID** derived from Catalog Identity for local schema lookup and distributed references. OceanBase-style statement-local mock IDs are not the stable identity.
6. Make Catalog cache freshness explicit: default five-minute TTL, lazy reload, `REFRESH EXTERNAL CATALOG`/table invalidation, last-known metadata for diagnostics only, and fail-closed query planning when refresh cannot produce an authorized current snapshot.
7. Enforce local `Catalog Usage` and `External Select` permissions at discovery/planning and again when a worker restores External Object Context. `DROP EXTERNAL CATALOG` removes only local metadata/cache and never mutates remote Iceberg data.
8. Do not retain `CREATE EXTERNAL TABLE` as the Iceberg public registration path. Its current reader/provider implementation is refactored behind Catalog-native resolution; compatibility for non-Iceberg raw files, if later needed, is a separate product decision rather than an Iceberg alias.

## Considered Options

- **Keep per-table `CREATE EXTERNAL TABLE` as the primary model:** rejected because it duplicates remote Catalog identity, requires re-registration for discovery, and creates a second permission/cache/snapshot model.
- **Copy remote namespaces/tables into permanent local schemas:** rejected because it turns dynamic Iceberg metadata into stale duplicated state and makes refresh/snapshot ownership ambiguous.
- **Use OceanBase's statement-local mock IDs as stable IDs:** rejected because those IDs are allocated per schema-guard statement and are not stable across workers or statements.

## Consequences

- SQL resolution, SHOW/DESCRIBE, permissions, and execution share one Catalog resolver instead of maintaining table-registration and Catalog-discovery paths.
- The first vertical slice must add Catalog persistence, resolver/context plumbing, cache invalidation, and worker restoration before removing the old external-table DDL.
- The REST provider must follow Iceberg REST config/prefix, multi-level namespace, pagination, empty-table, and error semantics; the current minimal load-table client is not sufficient by itself.
- P0 remains read-only latest-snapshot Iceberg. Time travel, richer discovery surfaces, and cross-Catalog JOIN optimization remain later slices while reusing the same pinned-snapshot contract.

## P3 scan-optimization follow-up

The P3 feature reuses this ADR's pinned schema/metadata/snapshot context. It may
prune Iceberg files or Parquet row groups only when metadata is validated against
that context; uncertain metadata is retained for residual evaluation. P3 remains
single-TiDB and does not assign splits to workers. Distributed assignment and
reassignment are explicitly deferred to the P4 contract.

The P3 read path may coalesce bounded remote ranges, prefetch within a finite
window, and reuse pages only with a trusted object-version/isolation key. These
optimizations are compatibility-preserving and retain the direct range-read
fallback. An optional columnar batch is an adapter seam; it does not replace the
row-oriented contract until a later reviewed migration.

## Runtime ownership migration note (2026-12-27)

Catalog-native execution now has an explicit server/session/statement runtime
scope for provider, authorization, pinned context, budget, and diagnostics. The
existing process-level registration helpers remain compatibility adapters during
migration; an explicit scope takes precedence. Removing those adapters requires
an upgrade/rollback decision and release evidence, and does not change the
Catalog-native SQL or Lake-disabled native contract.
