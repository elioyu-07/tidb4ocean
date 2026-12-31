# Feature Specification: Iceberg Table Semantics and Metadata-Aware Planning

**Feature Branch**: `007-iceberg-table-semantics`

**Created**: 2026-12-28

**Status**: Accepted (2026-12-31 manual closure)

**Input**: Use Iceberg partition transforms, field IDs, and manifest data-file
metrics in TiDB planning and execution without changing Native behavior.

## Clarifications

### Session 2026-12-28

- Q: Is this feature a new reader or a completion of Iceberg semantics on the
  existing external scan path? → A: It completes Iceberg-aware metadata
  planning and reuses the existing `ScanSplit`, pinned snapshot, pushdown,
  residual, diagnostics, and planner-policy contracts.
- Q: Is the first slice required to support Iceberg writes, delete files, time
  travel, or full schema evolution? → A: No. This slice is read-only and uses
  the latest valid snapshot at statement start. Delete files, historical
  snapshot selection, and write/commit semantics are separate features; a
  table whose correctness requires unsupported delete semantics must fail
  closed rather than return misleading rows.
- Q: What should happen for an unknown partition transform or incomplete
  metadata? → A: Keep the affected file/row group eligible and evaluate the
  complete SQL residual, or return a classified fail-closed error when the
  identity/schema/snapshot cannot be validated. Metadata uncertainty must
  never silently remove data.
- Q: Does this replace the existing filter optimization or join planning
  features? → A: No. It supplies Iceberg-native, field-ID-aware metadata to the
  existing source-neutral pruning and planner seams. New Parquet pruning
  algorithms and new join algorithms are out of scope.
- Q: Which Iceberg metadata versions are in the first slice? → A: Iceberg
  v1-v3 table metadata and Avro manifest-list/manifest planning over Parquet.
  Iceberg v4 root manifests, content statistics, column files, or unknown
  content formats are classified as unsupported rather than guessed.

## User Scenarios & Testing

### User Story 1 - Prune Iceberg files using the table's partition semantics (Priority: P1)

As a SQL user querying an Iceberg table, I want predicates on partitioned
columns to use the table's declared partition transforms, so that TiDB skips
files that cannot contain matching rows while preserving SQL results.

**Why this priority**: File-level pruning is the highest-return use of Iceberg
metadata for interactive Hybrid Query. It reduces object-store work before a
Parquet reader is opened.

**Independent Test**: Query a deterministic Iceberg table containing identity,
truncate, bucket, and date/time transform partitions. Compare the optimized
path with a complete-read reference for rows, types, NULLs, and ordering; verify
that only files proven irrelevant are pruned and the decision is reported.

**Acceptance Scenarios**:

1. **Given** a valid partition spec and a predicate that excludes a partition
   value, **When** the statement is planned, **Then** the corresponding files
   are not opened and diagnostics identify the transform-based decision.
2. **Given** a transform or value that cannot be evaluated safely, **When** the
   statement is planned, **Then** the file remains eligible and TiDB evaluates
   the complete residual predicate.
3. **Given** a partitioned Iceberg table and Lake Capability disabled, **When**
   a Native query runs, **Then** the Native plan and result are unchanged.

### User Story 2 - Preserve schema identity and use manifest metrics (Priority: P1)

As a planner and operator, I want manifest partition values and data-file
metrics to be mapped through Iceberg field IDs and the pinned schema, so that
cost estimates and EXPLAIN facts remain correct when column names or ordering
change.

**Why this priority**: Iceberg metadata is keyed by stable field IDs, not by a
fragile positional convention. Correct mapping is required before metadata can
drive cost-based planning.

**Independent Test**: Use manifests whose partition and bounds maps are keyed
by field ID, including a renamed field and missing optional metrics. Verify the
normalized file metadata, estimated rows/bytes, and EXPLAIN output against an
independent Iceberg metadata reference.

**Acceptance Scenarios**:

1. **Given** a current Iceberg schema and manifest metrics keyed by field ID,
   **When** metadata is materialized, **Then** bounds, partition values, and
   column statistics resolve to the correct logical columns.
2. **Given** missing or unknown metrics, **When** the planner requests costs,
   **Then** the value is marked unknown and the planner uses its conservative
   fallback rather than treating it as zero.
3. **Given** a field rename that preserves its Iceberg field ID, **When** the
   table is queried, **Then** values are read under the new name without
   ordinal-based misbinding.

### User Story 3 - Make metadata-driven planning observable and safe (Priority: P1)

As an operator, I want to see which Iceberg metadata was used and why a file
was selected, pruned, or retained as uncertain, so that performance and
correctness decisions are auditable.

**Why this priority**: Metadata optimizations are safe only when their proof,
fallback, and pinned identity are visible in diagnostics.

**Independent Test**: Run supported, unsupported, malformed, stale, and empty
pruning cases. Verify EXPLAIN/metrics expose source, snapshot, schema
fingerprint, selected/pruned/uncertain units, rows, bytes, and fallback reason
without paths, credentials, signed URLs, or raw SQL.

**Acceptance Scenarios**:

1. **Given** a valid pruning decision, **When** EXPLAIN ANALYZE is inspected,
   **Then** it reports the metadata source, transform/field identity, and
   selected/pruned units tied to the statement snapshot.
2. **Given** an invalid transform, field-ID mismatch, or stale schema, **When**
   the query runs, **Then** it retains safe work or returns a classified
   fail-closed error; it never returns a silent partial result.
3. **Given** a manifest that contains delete files not supported by this
   feature, **When** the table is queried, **Then** execution reports a stable
   unsupported-semantics error instead of returning rows that may be deleted.

## Edge Cases

- A partition spec uses an unknown transform, a transform version the connector
  does not understand, or a transform value with an incompatible type.
- A manifest partition or bounds map is keyed by field ID while the current
  schema has renamed, dropped, or reordered columns.
- A partition value is NULL, NaN, truncated, bucketed, or derived from a
  timestamp with a timezone boundary.
- A data file has absent, malformed, stale, or overflowed lower/upper bounds,
  record counts, sizes, or null counts.
- The manifest list references a newer snapshot after statement planning;
  every decision must remain tied to the original pinned snapshot.
- A manifest contains position/equality delete files, which are detected but
  not applied in this feature.
- Metadata planning is cancelled, a remote object read fails transiently, or a
  downstream LIMIT closes the scan before all planned files are opened.

## Requirements

### Functional Requirements

- **FR-001**: The system MUST load the Iceberg partition spec, schema field
  IDs, current snapshot, and manifest-list identity into one validated,
  statement-scoped context.
- **FR-002**: The system MUST normalize manifest partition values and
  data-file metrics through Iceberg field IDs and the pinned schema; it MUST
  not infer a field mapping solely from column ordinal or an ambiguous name.
- **FR-003**: The system MUST evaluate the initial supported transforms
  (identity, bucket, truncate, year, month, day, and hour where the source type
  is compatible) using an Iceberg inclusive projection for the partition spec
  that wrote each manifest. Unknown or unsupported transforms MUST retain the
  file as uncertain rather than exclude it.
- **FR-004**: The system MUST expose normalized data-file metrics including
  record count, file size when available, lower/upper bounds, value counts, and
  null counts to the existing source-neutral scan/planner seam.
- **FR-005**: Missing or invalid metrics MUST be represented as unknown. The
  planner MUST use a conservative fallback and MUST NOT treat missing values as
  zero work or zero rows.
- **FR-006**: Every pruning and cost decision MUST validate and carry the
  Catalog identity, schema fingerprint, and pinned snapshot. A mismatch MUST
  fail closed before data is returned.
- **FR-007**: The feature MUST preserve the complete SQL residual predicate
  whenever an Iceberg metadata predicate is unsupported, partial, or uncertain;
  optimized and complete-read paths MUST return equivalent SQL results.
- **FR-008**: The feature MUST feed normalized Iceberg metrics into the
  existing external statistics and planner-policy interfaces without adding a
  direct Iceberg or Parquet dependency to generic planner/executor code.
- **FR-009**: EXPLAIN and runtime diagnostics MUST report metadata source,
  transform/field identity, selected/pruned/uncertain units, rows, bytes,
  snapshot/schema identity, and fallback reason without secrets or remote file
  paths.
- **FR-010**: A table containing unsupported position/equality delete semantics
  MUST fail closed with a stable classified error; this feature MUST NOT claim
  delete-file correctness without applying the deletes.
- **FR-011**: Cancellation, bounded retries, backpressure, early LIMIT close,
  and batch ownership MUST reuse the existing external scan contracts and MUST
  release all resources on every terminal path.
- **FR-012**: Lake Capability disabled MUST leave Native planning, execution,
  diagnostics, and resource behavior unchanged.
- **FR-013**: The feature MUST include deterministic contract tests, negative
  metadata tests, race/lifecycle coverage, and a real Catalog/object-storage
  acceptance journey before product acceptance.
- **FR-014**: The feature MUST accept only the supported Iceberg v1-v3
  metadata/manifest forms defined by the plan. v4 root-manifest/content-file
  forms or unknown manifest content MUST return a stable unsupported-format
  error before rows are returned.

### Key Entities

- **IcebergPartitionSpec**: The versioned set of source field IDs and
  transforms that produces partition values for data files.
- **IcebergFieldBinding**: The stable mapping from an Iceberg field ID to its
  current logical name, type, nullability, and TiDB column position.
- **IcebergDataFileMetrics**: Normalized record count, file size, value/null
  counts, and lower/upper bounds for one data file, with explicit unknown
  states.
- **IcebergMetadataDecision**: A redacted selected, pruned, or uncertain
  decision tied to one file, field/transform, schema fingerprint, and snapshot.
- **PinnedSnapshotContext**: The existing immutable Catalog identity, schema,
  snapshot, and manifest-list context shared by planning and execution.

## Success Criteria

### Measurable Outcomes

- **SC-001**: For every supported transform in the deterministic matrix,
  optimized and complete-read queries return identical rows, types, NULLs, and
  ordering where ORDER BY is present.
- **SC-002**: At least one partition-transform case and one file-bound case
  reduce selected/read files or bytes versus the complete-read reference, with
  exact counts recorded in evidence.
- **SC-003**: Field-ID keyed metadata, including a renamed field, resolves to
  the same logical columns as the independent Iceberg reference; no case is
  accepted when it relies only on ordinal matching.
- **SC-004**: Unknown, malformed, stale, or incompatible metadata causes safe
  retention/fallback or a classified fail-closed error in every test case; no
  silent row loss is observed.
- **SC-005**: Normalized metrics are visible to the existing planner policy and
  EXPLAIN, and missing metrics produce a conservative unknown-cost decision.
- **SC-006**: Diagnostics expose selected/pruned/uncertain units, rows, bytes,
  metadata source, and pinned identity without credentials or remote paths.
- **SC-007**: Native regression and Lake-disabled tests remain green, and the
  real Catalog/object-storage journey proves result equivalence and resource
  cleanup.
- **SC-008**: Spec Kit checklist, analyze, converge, code review, and product
  acceptance are complete before the feature is declared done.
- **SC-009**: Every pruned file in the acceptance matrix has an inclusive
  projection proof tied to its writing partition-spec ID; no false-negative
  pruning is observed across multiple specs in one snapshot.

## Assumptions

- The existing `pkg/external/scan`, capability negotiation, residual predicate,
  runtime-scope, and diagnostics contracts remain authoritative.
- The feature targets the current REST Catalog + object storage + Parquet read
  path in one physically isolated Lake TiDB instance.
- Initial transform support is limited to the transforms listed in FR-003;
  future or connector-specific transforms retain work conservatively.
- The first slice supports Iceberg v1-v3 metadata and Avro manifests only;
  unknown or v4 content forms fail closed until separately specified.
- This feature does not add Iceberg writes, commit protocols, historical
  snapshot selection, delete application, or broad type-evolution behavior.
- Existing filter optimization (spec 003) and mixed-join planning (spec 005)
  remain separate consumers; this feature supplies their missing Iceberg-native
  field/transform/metric facts rather than replacing their algorithms.
- Numeric latency thresholds are established from a measured complete-read
  baseline in the plan and are not guessed in this specification.

## Relationship to Existing Features

- **Spec 003 — External Scan Filter/Scan Optimization**: owns generic
  pushdown, residual evaluation, Parquet row-group pruning, and scan
  diagnostics. This feature makes the Iceberg partition/field/metric inputs to
  those contracts authoritative and field-ID aware.
- **Spec 005 — Cost-Based Mixed TiKV + Iceberg Join Planning**: owns join
  method selection and join-key collection. This feature supplies normalized
  Iceberg statistics through the existing source-neutral planner seam.
- **Spec 006 — External Runtime Decoupling**: owns runtime scope and connector
  boundaries. This feature does not change those ownership contracts.

## Out of Scope

- Iceberg position/equality delete application, write/commit, compaction, or
  metadata table maintenance.
- User-selectable time travel, branches, tags, or snapshot rollback.
- New Parquet decoding, page-index, Bloom, or dictionary algorithms.
- Distributed External Scan, Exchange, or distributed Hybrid Join/Aggregation.
- Hudi, Delta Lake, Hive, or non-Iceberg connectors.
