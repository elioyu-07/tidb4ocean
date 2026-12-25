# Research: External Scan Filter/Scan Optimization

**Feature**: `003-filter-scan-optimization`
**Date**: 2026-12-25

## Research questions and decisions

### R1. What pushdown seam already exists?

**Decision**: Reuse the connector-neutral `CapabilitySet`, `PushdownRequest`, and
`NegotiatedPushdown` seam in `pkg/external/capabilities.go`. The planner requests
projection/filter/limit; the connector accepts only operations it can execute
correctly; the complete rejected predicate remains residual work in TiDB.

**Evidence**: `pkg/external/capabilities.go` defines projection, filter, and limit
capabilities plus residual filter reporting. `specs/002-external-scan-parallel/
contracts/reader-adapter.md` already requires pushdown to be an optimization and
residual correctness to be mandatory.

### R2. What does the current Iceberg provider actually push down?

**Decision**: Treat Catalog/manifest partition pruning and Parquet projection as
existing baseline behavior. The current provider reports `partition-pruning` as
pushed and `sql-filter` as residual; this feature must not claim broad SQL filter
pushdown until it is measured and exposed.

**Evidence**: `pkg/external/iceberg/catalog.go` reports `PushedDown:
partition-pruning` and `Residual: sql-filter`; `pkg/external/iceberg/pruning.go`
prunes manifest tasks before file open; `pkg/external/parquet/arrow_decoder.go`
accepts projection columns.

### R3. Which predicate grammar is safe for the first optimization slice?

**Decision**: Begin with connector-declared simple comparisons against literals,
`IS NULL`/`IS NOT NULL`, conjunctions, and predicates expressible through the
Iceberg partition transform or Parquet statistics. Unsupported functions, unsafe
casts/collations, correlated expressions, and unsupported disjunctions remain
residual. A connector may advertise a narrower safe subset.

**Rationale**: This gives a deterministic, testable baseline while preserving
three-valued SQL semantics. It avoids inventing a source-specific expression
language in TiDB Core.

### R4. Which file-format metadata may be used?

**Decision**: Use metadata only when it is available and validated against the
statement's pinned schema/Snapshot. Min/max and partition metadata are baseline;
dictionary, Bloom, page-index, and row-group statistics are optional optimizers.
If metadata is absent, corrupt, stale, or inconclusive, retain the unit and apply
residual filtering or return a classified fail-closed error when validation is
unsafe.

**Evidence**: `PinnedSnapshotContext` and schema fingerprints are already carried
by V1 scan contracts. Parquet's reader seam can expose footer and row-group
metadata without changing SQL semantics.

### R5. How should benefit be measured?

**Decision**: Measure against the same complete-read reference on a deterministic
multi-file table. Record selected/pruned/read files and row groups, rows, bytes,
phase timings, latency, and result equality. Do not choose a fixed percentage in
the spec; the plan and real gate set the baseline and document the measured delta.

**Rationale**: Object-store cache and network variance make a guessed threshold
unreliable. The required signal is that at least one supported predicate reduces
remote work without violating correctness or limits.

### R6. What is deliberately not part of this feature?

**Decision**: Keep this feature single-TiDB. It does not add worker assignment,
Exchange, distributed Join/Aggregation, adaptive runtime filters, writes, delete
files, time travel, cross-storage transactions, or new connectors. P4 reuses the
final pushdown/residual contract for distributed workers.
