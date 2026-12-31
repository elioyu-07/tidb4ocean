# Feature Specification: External Scan Filter/Scan Optimization

**Feature Branch**: `003-filter-scan-optimization`

**Created**: 2026-12-25

**Status**: Accepted (2026-12-31 manual closure)

**Input**: User description: "Optimize External Scan filter pushdown and residual evaluation before distributed scan"

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Negotiate safe predicate and projection pushdown (Priority: P1)

As a SQL user, I want predicates and projections that a Lake connector can
execute correctly to reduce remote scan work, while unsupported expressions keep
normal TiDB semantics.

**Why this priority**: Scan pushdown is the next performance increment after
single-TiDB bounded parallelism and must be correct before the scan contract is
reused by distributed workers.

**Independent Test**: Run supported and unsupported SELECT predicates against a
deterministic multi-file Iceberg/Parquet table. Verify that the connector's
accepted operations are observable, unsupported predicates remain residual work,
and both paths return the same rows, types, NULLs, and ordering semantics as an
independent reference query.

**Acceptance Scenarios**:

1. **Given** a predicate/projection supported by the connector, **When** a query
   is planned, **Then** the accepted pushdown is recorded and the scan reads no
   columns or data units outside the negotiated scope.
2. **Given** a predicate that is unsupported or only partially supported,
   **When** the query runs, **Then** TiDB evaluates the complete residual
   predicate and returns the same result as the reference query.
3. **Given** a query with `ORDER BY`, **When** filter pushdown changes completion
   order or selected files, **Then** the upper SQL ordering operator still
   provides the requested order.
4. **Given** Lake Capability is disabled, **When** a Native Table query runs,
   **Then** its plan, result, and resource behavior remain unchanged.

### User Story 2 - Prune file and row-group work with trustworthy metadata (Priority: P1)

As an operator, I want partition and file-format metadata to eliminate work
before remote reads, so that interactive Lake queries use less latency, bandwidth,
and memory without changing results.

**Why this priority**: Predicate negotiation alone is not useful unless accepted
predicates are translated into measurable file/row-group pruning decisions.

**Independent Test**: Run a fixed query set over a table whose files and row
groups have deterministic partition values and statistics. Compare selected
files, pruned files, row groups, rows, bytes, and latency with pruning enabled and
with a reference path that reads all eligible data.

**Acceptance Scenarios**:

1. **Given** an eligible partition transform or file statistic, **When** a query
   predicate excludes a data unit, **Then** that unit is not opened and the
   pruning decision is reflected in diagnostics.
2. **Given** row-group statistics, dictionary, Bloom, or page-index metadata that
   cannot prove exclusion, **When** a query runs, **Then** the reader retains the
   unit and residual evaluation preserves correctness.
3. **Given** missing, corrupt, stale, or incompatible metadata, **When** a query
   runs, **Then** the system fails closed or falls back to a safe complete read
   according to the classified error policy; it never silently drops rows.
4. **Given** an empty pruning result, **When** a query runs, **Then** it returns
   an empty result with successful, explainable diagnostics and no remote file
   reads.

### User Story 3 - Explain pushdown, residual work, and scan benefit (Priority: P1)

As an operator, I want EXPLAIN ANALYZE and metrics to distinguish accepted
pushdown, residual filtering, and actual pruning, so that I can diagnose latency
and verify that a connector is not claiming work it did not perform.

**Why this priority**: Production rollout requires evidence of scan behavior and
safe fallback, not only faster timings.

**Independent Test**: Run one query with full pushdown, one with partial
pushdown, one with no pushdown, one with empty pruning, and one with metadata
failure. Compare EXPLAIN/metrics with controller events and final results.

**Acceptance Scenarios**:

1. **Given** a query with accepted and residual predicates, **When** EXPLAIN
   ANALYZE is inspected, **Then** it identifies both portions without exposing
   credentials, signed URLs, or authorization headers.
2. **Given** a scan with pruning, **When** metrics are inspected, **Then** they
   report selected/pruned/read units, rows, bytes, pushdown/residual decisions,
   and phase timings consistently.
3. **Given** a connector that rejects an operation, **When** the query runs,
   **Then** diagnostics show the rejection/fallback and do not claim pushdown or
   pruning that did not occur.

### Edge Cases

- A predicate references a missing, renamed, nested, or incompatible column.
- SQL three-valued logic (NULL comparisons, `IS NULL`, and `IS NOT NULL`) differs
  from a source metadata shortcut.
- A predicate contains unsupported functions, casts, collation behavior, OR
  branches, or correlated expressions.
- Partition transforms or file statistics are absent, malformed, stale, or use
  a schema fingerprint different from the pinned statement context.
- Row-group metadata says a unit may be excluded but the decoder cannot apply
  the required projection or predicate safely.
- A query is cancelled during metadata planning, pruning, remote open, or
  residual evaluation.
- A LIMIT or downstream early close stops consumers while pruning workers are
  still active.
- The same table is queried concurrently with different predicates and resource
  budgets.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST negotiate projection, predicate, and limit
  operations against an explicit connector capability set before using them.
- **FR-002**: The system MUST represent accepted pushdown and residual work as
  separate, inspectable decisions for every External Scan statement.
- **FR-003**: The system MUST evaluate the complete residual predicate in TiDB
  whenever a connector rejects or only partially accepts a predicate.
- **FR-004**: The system MUST preserve result identity, SQL types, NULL semantics,
  and ordering semantics regardless of whether pushdown is accepted.
- **FR-005**: The system MUST use Iceberg partition/file metadata and Parquet
  row-group metadata only when the pinned schema and Snapshot context validate
  them for the statement.
- **FR-006**: The system MUST support safe pruning using available partition
  transforms and file/row-group statistics, including min/max metadata; optional
  dictionary, Bloom, and page-index pruning MUST be fail-safe when unavailable.
- **FR-007**: The system MUST NOT open a data file or row group proven to be
  excluded by a valid pushed predicate, and MUST count that exclusion in
  diagnostics.
- **FR-008**: The system MUST fall back to a complete read or return a
  classified fail-closed error when metadata or pushdown evaluation is unsafe;
  it MUST never silently drop rows.
- **FR-009**: The system MUST expose pushed predicates, residual predicates,
  selected/pruned/read units, rows, bytes, phase timings, and fallback/errors in
  EXPLAIN ANALYZE or runtime metrics without secrets.
- **FR-010**: The system MUST preserve bounded query and Lake-instance resource
  budgets, cancellation, backpressure, and early-close cleanup while pruning or
  residual evaluation is active.
- **FR-011**: The system MUST preserve Native execution behavior when Lake
  Capability is disabled.
- **FR-012**: The feature MUST remain single-TiDB and must not introduce worker
  assignment, Exchange, distributed Join/Aggregation, writes, delete files,
  time travel, or cross-storage transactions.
- **FR-013**: The feature MUST provide focused correctness, negative, cancellation,
  compatibility, diagnostics, and real Catalog/object-storage acceptance evidence
  before product acceptance.

### Key Entities

- **PushdownRequest**: The statement's requested projection, predicate, and limit
  operations, tied to one pinned External Table context.
- **CapabilitySet**: Connector-declared operations that can be executed
  correctly, including projection, filter, and limit support.
- **NegotiatedPushdown**: Accepted operations plus the complete residual filter
  TiDB must evaluate after the source scan.
- **PruningDecision**: A statement-scoped record of why a file or row group was
  selected, excluded, or retained, including metadata source and confidence.
- **PinnedSnapshotContext**: The Catalog identity, schema fingerprint, and
  Snapshot authority shared by planning, pruning, and reading.
- **ScanDiagnostic**: Redacted runtime facts for pushdown/residual decisions,
  selected/pruned/read units, rows, bytes, timings, failures, cancellation, and
  final state.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: For every supported and unsupported predicate in the deterministic
  acceptance matrix, optimized and reference queries return identical rows,
  types, NULLs, and ordered results where `ORDER BY` is present.
- **SC-002**: Every query in the matrix reports an explicit accepted pushdown and
  residual decision; no query claims an operation the connector rejected or did
  not execute.
- **SC-003**: On the documented multi-file dataset, at least one supported
  predicate reduces selected/read units or bytes versus the complete-read
  reference, with the exact delta recorded in the phase plan and release gate.
- **SC-004**: Invalid, stale, or incompatible metadata never causes a silent row
  loss; each journey either returns the complete correct result or a classified
  fail-closed error.
- **SC-005**: Pruning and residual evaluation remain within configured reader,
  queue, memory, remote-request, and cancellation limits, including blocked
  consumers and early close.
- **SC-006**: EXPLAIN ANALYZE and runtime metrics expose source identity, pinned
  Snapshot, pushdown/residual decisions, selected/pruned/read units, rows, bytes,
  timings, fallbacks, and final state without credentials or signed URLs.
- **SC-007**: Native regression and physically isolated Lake/Native release
  checks remain green with Lake Capability disabled or enabled.
- **SC-008**: Focused tests, race tests, CI, convergence, and a real
  Catalog/object-storage release journey pass before the feature is declared
  complete.

## Assumptions

- The feature runs only on the Catalog-native Iceberg + Parquet read path in one
  physically isolated Lake TiDB instance.
- Existing V1 `ScanSplit`, `PinnedSnapshotContext`, budget, cancellation,
  diagnostics, and residual-filter seams are reused; this feature does not change
  their ownership semantics.
- The initial supported predicate grammar defaults to connector-declared simple
  comparisons, NULL checks, conjunctions, and partition-transform predicates.
  Unsupported functions, unsafe casts/collations, and unsupported disjunctions
  remain residual unless a connector explicitly declares safe support.
- Numeric latency and throughput thresholds are established from a measured
  pre-feature complete-read baseline in the plan, not guessed in this spec.
- Dictionary, Bloom, page-index, and row-group metadata are optional; absence or
  uncertainty must preserve correctness through retention or residual evaluation.
- P3 is intentionally single-TiDB. Distributed worker assignment is the P4
  feature and will reuse the finalized pushdown/residual contract.
- Writes, deletes, time travel, cross-storage transactions, and non-Iceberg
  connectors remain out of scope.
