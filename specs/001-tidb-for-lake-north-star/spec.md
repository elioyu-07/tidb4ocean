# Feature Specification: TiDB for Lake North Star

**Feature Branch**: `001-tidb-for-lake-north-star`

**Created**: 2026-12-25

**Status**: Draft

**Input**: Product and engineering reset for TiDB for Lake, using Spec Kit as the
project development method and defining the product path from Catalog-native
Iceberg queries to distributed lake execution.

## Clarifications

### Session 2026-12-25

- Q: 第一个可对外发布的版本，产品承诺应到哪一层？ → A: 第一版包含
  Catalog-native、Hybrid Query 和单 TiDB 内并行扫描；分布式 MPP 后续交付。
- Q: V1 的用户入口，是否以 External Catalog + SET CATALOG +
  catalog.namespace.table 作为唯一主路径？ → A: 旧 per-table DDL 移除，V1
  只保留 Catalog-native 主路径。
- Q: V1 是否明确限定为只读 Iceberg 表、Parquet 文件和 Catalog 查询？ → A:
  是。V1 只读 Iceberg + Parquet + Catalog-native 查询；写入、删除文件、time
  travel 和跨存储事务分别作为后续 feature spec。
- Q: V1 主要服务哪类 Lake Query 用户场景？ → A: 以生产交互式 Hybrid Query
  为主，同时支持受控的中等规模批量查询；不承诺替代 Spark/Trino 的超大批处理。
- Q: V1 是否继续采用 Lake 与 Native 分离部署的方式，以保护 Native 工作负载？
  → A: 是，使用物理隔离的 TiDB 实例；单实例共享资源调度不作为 V1 隔离方案。

**Version boundary**: The first release includes Catalog-native External Table
semantics, read-only Hybrid Query, and bounded parallel External Scan within one
TiDB instance. Cross-TiDB distributed External Scan, Exchange, and distributed
Join/Aggregation are later releases; their contracts must remain compatible with
the first release but are not first-release acceptance gates. The only V1
registration and resolution path is External Catalog plus Catalog-qualified
names; per-table external-table DDL is removed rather than retained as a
compatibility entry. V1 is read-only Iceberg + Parquet + Catalog-native query;
writes, delete files, time travel, and cross-storage transactions are later
feature specifications. V1 prioritizes production interactive Hybrid Query and
supports controlled medium-scale batch queries; it does not promise to replace
Spark or Trino for very large batch processing.
Lake and Native workloads use physically separate TiDB instances in V1; shared
resource scheduling inside one instance is a later production feature.

## User Scenarios & Testing

This document is the North Star product charter. It defines the intended
product journey and release boundaries; each numbered phase will receive its own
bounded Spec Kit feature before implementation.

### User Story 1 - Register and discover a Lake (Priority: P1)

As a platform administrator, I want to register an External Catalog and discover
its namespaces and tables, so that users can access Lake data through normal
TiDB metadata surfaces without copying remote objects into native storage.

**Why this priority**: A remote table cannot be a database feature until it has a
stable identity, discoverability, and administrative lifecycle.

**Independent Test**: In a clean Lake-enabled deployment, an administrator can
register a Catalog, inspect visible namespaces/tables, and receive classified
errors for invalid configuration or authorization.

**Acceptance Scenarios**:

1. **Given** a valid Catalog and Credential Profile, **When** an administrator
   registers the Catalog, **Then** the registration is visible through normal
   metadata surfaces and contains no raw secret.
2. **Given** an unknown or unauthorized Catalog, **When** it is discovered or
   queried, **Then** the operation fails with an actionable classified error.
3. **Given** a dropped local registration, **When** the remote Catalog is
   inspected, **Then** remote data remains unchanged.

### User Story 2 - Query an External Table with database semantics (Priority: P1)

As a SQL user, I want to query an Iceberg External Table with ordinary SQL, so
that Lake data behaves like a database table rather than a file-reading demo.

**Why this priority**: Database-native SQL semantics are the core product
wedge over standalone Lake engines.

**Independent Test**: A user can run SELECT, projection, supported filters,
LIMIT, and COUNT(*) against an External Table and obtain the same result as an
independent reference reader.

**Acceptance Scenarios**:

1. **Given** a visible External Table, **When** a user runs a normal SELECT,
   **Then** rows and types follow the Catalog schema and TiDB SQL semantics.
2. **Given** a predicate or projection that can reduce remote work, **When** the
   query runs, **Then** only compatible pruning or pushdown is applied and the
   result remains correct when optimization is unsupported.
3. **Given** an unsupported or unsafe source type, **When** the table is
   materialized, **Then** planning fails clearly instead of silently coercing
   values.

### User Story 3 - Pin one snapshot per statement (Priority: P1)

As a SQL user, I want each statement to use one pinned Snapshot, so that
parallel scan tasks never mix versions while the remote table changes.

**Why this priority**: Snapshot consistency is required for trustworthy query
results and is the fundamental contract between Catalog metadata and execution.

**Independent Test**: Commit a newer remote Snapshot while a statement is
running; the running statement observes one Snapshot and a later statement can
observe the newer Snapshot.

**Acceptance Scenarios**:

1. **Given** a statement that has started planning, **When** a newer Snapshot is
   committed remotely, **Then** every task in the running statement continues to
   use the original pinned Snapshot.
2. **Given** a completed remote Snapshot commit, **When** a new statement starts,
   **Then** the new statement can resolve the newer Snapshot according to the
   configured freshness policy.
3. **Given** a worker receives an identity, schema, or Snapshot mismatch,
   **When** it restores the execution context, **Then** the worker fails closed
   and never substitutes a newer Snapshot.

### User Story 4 - Run a Hybrid Query (Priority: P1)

As a SQL user, I want to join an External Table with a Native Table using normal
SQL, so that historical Lake data and current transactional data can be
combined without an export pipeline.

**Why this priority**: Hybrid Query is the primary user-visible value of making
Lake data a first-class TiDB object.

**Independent Test**: A deterministic dataset can be queried with an inner join
between an External Table and a Native Table, with results checked against an
independent reference query.

**Acceptance Scenarios**:

1. **Given** one External Table and one Native Table, **When** a user runs an
   inner join, **Then** the query returns correct rows and preserves each
   source's declared type and NULL semantics.
2. **Given** an unsupported source optimization, **When** the join runs, **Then**
   TiDB retains a correct execution path instead of dropping or duplicating
   rows.
3. **Given** Lake Capability is disabled, **When** the same Native Table query
   runs, **Then** existing Native behavior is unchanged.

### User Story 5 - Understand and operate a Lake Query (Priority: P1)

As an operator, I want plans, execution information, metrics, and errors to
explain a Lake Query, so that I can control cost and diagnose failures without
reading connector-specific internals.

**Why this priority**: Production adoption requires explainability and safe
operations, not only successful demo queries.

V1 prioritizes production interactive Hybrid Query. Medium-scale batch queries
are supported when they fit configured resource limits; replacing general
purpose very-large-scale batch engines is outside the V1 promise.

**Independent Test**: Run a representative query and inspect EXPLAIN,
EXPLAIN ANALYZE, metrics, cancellation, and classified failure output.

**Acceptance Scenarios**:

1. **Given** a Lake Query, **When** the plan is displayed, **Then** it identifies
   the Catalog table, pinned Snapshot, pruning decisions, and pushdown decisions
   without exposing credentials.
2. **Given** a running query, **When** the user cancels it, **Then** external
   work stops promptly and no silent partial result is returned.
3. **Given** transient and permanent remote failures, **When** the query runs,
   **Then** transient errors receive bounded retries and permanent errors fail
   fast with actionable classification.

### User Story 6 - Scale External Scan within one TiDB (Priority: P2)

As an operator, I want a large External Table scan to use bounded parallelism
within a TiDB instance, so that throughput is not limited by one file or one
reader while memory and remote bandwidth remain controlled.

**Why this priority**: This is the first performance increment and creates the
stable split contract needed for later distributed execution.

**Independent Test**: Run the same query against a multi-file table with one
reader and bounded parallel readers; verify identical results, controlled
resource usage, and measurable throughput improvement.

**Acceptance Scenarios**:

1. **Given** multiple scan units, **When** a query runs, **Then** work is divided
   into retryable ScanSplits and executed concurrently within configured limits.
2. **Given** backpressure or memory pressure, **When** readers produce data,
   **Then** the system limits outstanding work without unbounded buffering.
3. **Given** one split fails transiently, **When** retry policy permits, **Then**
   that split is retried without mixing Snapshots or returning duplicate rows.

### User Story 7 - Optimize External Scan filtering (Priority: P3)

As a SQL user, I want supported predicates and projections to reduce Lake scan
work before rows reach TiDB operators, so that interactive queries spend less
time and bandwidth reading remote data while preserving complete SQL semantics.

**Why this priority**: V1 already provides basic partition pruning and
projection. The next bounded increment should make scan-level filtering
explicit and measurable before introducing worker-to-worker coordination.

**Independent Test**: Run the same single-TiDB query with supported and
unsupported predicates against a deterministic multi-file table; verify that
supported predicates reduce files, row groups, rows, or bytes read, while the
complete residual predicate produces identical results when pushdown is absent
or partial.

**Acceptance Scenarios**:

1. **Given** a predicate and projection supported by the connector, **When** a
   query runs, **Then** the planner records the accepted pushdown and the scan
   reads no more data than the negotiated scope requires.
2. **Given** a predicate that is unsupported or only partially supported,
   **When** the query runs, **Then** TiDB evaluates the complete residual
   predicate and returns the same rows as the reference query.
3. **Given** Parquet row-group statistics, dictionary, Bloom, or page-index
   metadata, **When** the connector can use it safely, **Then** eligible work is
   pruned and EXPLAIN/metrics report the decision without exposing credentials.
4. **Given** Lake Capability is disabled, **When** a Native Table query runs,
   **Then** its plan, result, and resource behavior remain unchanged.

### User Story 8 - Scale External Scan across TiDB workers (Priority: P4)

As an operator, I want external scan work to be distributed across multiple
TiDB workers, so that the product ultimately provides MPP-scale Lake Query
throughput without moving the source data into TiDB storage.

**Why this priority**: Distributed External Scan is the first MPP capability
that materially expands the product's scale while preserving the no-copy value.
It is a North Star destination and a later release, not a V1 release gate.

**Independent Test**: In the distributed release, run a fixed large table query
with one and multiple workers; verify result identity, split ownership,
cancellation, worker failure behavior, and a documented throughput/efficiency
curve. V1 verifies the contracts needed to reach this test without changing
single-node semantics.

**Acceptance Scenarios**:

1. **Given a coordinator and eligible workers, **When** a query starts, **Then**
   ScanSplits are assigned exactly according to the statement Snapshot and
   worker authorization context.
2. **Given a worker failure, **When** an idempotent split can be reassigned,
   **Then** the query either completes without duplicate rows or fails with an
   explicit classified error; it never returns silent partial data.
3. **Given a query cancellation or timeout, **When** the coordinator stops,
   **Then** all worker reads and channels are cancelled and resources are
   released.

### User Story 9 - Execute distributed Hybrid Join and Aggregation (Priority: P5)

As an operator, I want Hybrid Query joins and aggregations to scale across
workers, so that distributed External Scan is not limited to returning all rows
to one coordinator.

**Why this priority**: General MPP is a later capability after External Scan
semantics and split scheduling are proven.

**Independent Test**: Run a representative join and aggregation with one and
multiple workers, comparing results and documenting broadcast/hash repartition
behavior, resource limits, and failure handling.

**Acceptance Scenarios**:

1. **Given a small Native relation, **When** a join is planned, **Then** the
   system may broadcast it and preserve correct join semantics.
2. **Given two large relations, **When** a repartitioned join or aggregation is
   selected, **Then** rows are exchanged according to a documented partition
   contract and no rows are lost or duplicated.
3. **Given an exchange or worker failure, **When** recovery is not safe,
   **Then** the query fails closed with diagnostics identifying the failed
   fragment or channel.

### User Story 10 - Govern and evolve the Lake capability (Priority: P6)

As a platform owner, I want explicit capability rollout, resource governance,
compatibility rules, and release gates, so that Lake features can evolve without
putting Native workloads or user data at risk.

**Why this priority**: A production data platform needs controlled adoption and
rollback, not only feature completeness.

**Independent Test**: Enable and disable the capability, exercise quotas and
permissions, run compatibility and failure suites, and verify the real
Catalog/object-storage release journey.

**Acceptance Scenarios**:

1. **Given Lake Capability is disabled, **When** a Native workload runs, **Then**
   its plans, results, and resource behavior remain compatible.
2. **Given a tenant or workload exceeds its configured limits, **When** the query
   runs, **Then** admission, throttling, or rejection is observable and bounded.
3. **Given a release candidate, **When** the real-environment gate runs, **Then**
   Catalog, object storage, Parquet data, Native Table joins, Snapshot stability,
   cancellation, permissions, and failure classification are all verified.

## Edge Cases

- Catalog discovery, metadata refresh, or authorization fails while planning.
- A remote Snapshot changes while multiple scan tasks are running.
- Catalog schema, field IDs, logical types, or partition transforms are
  incompatible with TiDB semantics.
- A Parquet file, row group, or object-store range read is corrupt or missing.
- Object storage returns transient throttling, timeout, or permanent denial.
- A split is retried or reassigned after a worker failure.
- A coordinator, worker, or exchange channel is cancelled at each lifecycle
  phase.
- Duplicate or out-of-order data is observed after retry or repartition.
- A query exceeds memory, bandwidth, concurrency, or tenant limits.
- The Lake Capability is disabled or rolled back while Native workloads remain
  active.

## Requirements

### Functional Requirements

- **FR-001**: The product MUST expose a stable External Catalog and External
  Table identity independent of remote file paths, query sessions, or workers.
- **FR-002**: The product MUST keep credentials and raw secret values outside SQL,
  plans, worker contexts, ordinary logs, and diagnostics.
- **FR-003**: The product MUST resolve one authoritative schema and one Pinned
  Snapshot for every statement that reads an External Table.
- **FR-004**: The product MUST expose External Tables through ordinary SQL and
  normal metadata/permission surfaces using the Catalog-native path; the V1
  product MUST NOT expose per-table external-table registration DDL.
- **FR-005**: The product MUST preserve correct results when projection, filter,
  LIMIT, partition pruning, or source-specific pushdown is unsupported.
- **FR-006**: The product MUST support read-only Hybrid Queries that combine an
  External Table with a Native Table using ordinary SQL.
- **FR-007**: The product MUST classify configuration, authorization, schema,
  Snapshot, remote-read, cancellation, and resource errors distinctly enough for
  an operator to take corrective action.
- **FR-008**: The product MUST apply bounded retries only to explicitly transient
  operations and MUST never return silent partial results.
- **FR-009**: The product MUST expose common plan and runtime diagnostics for
  source identity, Snapshot, pruning, pushdown, files, rows, bytes, retries,
  fragments, exchanges, and resource usage as each phase becomes available.
- **FR-010**: The product MUST provide a connector-neutral ScanSplit contract
  before distributed External Scan is implemented.
- **FR-011**: The product MUST provide a fragment and exchange contract before
  distributed Hybrid Join or Aggregation is enabled.
- **FR-012**: Scan tasks and exchange work MUST be cancellable, bounded by
  resource policy, and safe to retry or fail with explicit semantics.
- **FR-013**: Lake Capability rollout MUST preserve Native Table behavior when the
  capability is disabled.
- **FR-014**: Every release phase MUST have a bounded Spec Kit feature, explicit
  acceptance, focused tests, CI evidence, and a real-environment release gate
  appropriate to its risk.
- **FR-015**: Product requirements MUST be traceable through a North Star,
  bounded feature spec, plan/contracts, tasks, implementation, review, CI, and
  product acceptance.

### Key Entities

- **External Catalog**: A local registration that names and governs access to a
  remote Catalog without copying its namespaces or tables.
- **Catalog Identity**: The stable identity of one remote table, independent of
  a query or worker.
- **External Table**: A logical table exposed through an External Catalog with
  remote schema and Snapshot authority.
- **Pinned Snapshot**: The immutable table view selected once for a statement.
- **External Object Context**: The immutable, serializable identity, schema,
  Snapshot, and authorization facts needed by a worker.
- **ScanSplit**: A retryable connector-neutral unit of External Table scan work.
- **Fragment**: A bounded execution subgraph assigned to a worker.
- **Exchange Channel**: A local or remote data path that moves rows between
  fragments with backpressure, cancellation, and metrics.
- **Hybrid Query**: A query combining an External Source with one or more Native
  Tables.
- **Lake Capability**: The optional product capability that enables Lake and
  Hybrid Queries without changing Native Table behavior when disabled.

## Success Criteria

### Measurable Outcomes

- **SC-001**: An administrator can complete Catalog registration, discovery,
  External Table query, and Hybrid Query using only supported SQL and
  administrative surfaces; no query text contains a raw secret or remote file
  path as the table identity.
- **SC-002**: Independent reference checks show identical results for all P1
  journeys, including projection, filters, LIMIT, COUNT(*), joins, NULLs, types,
  and Snapshot stability.
- **SC-003**: Every P1 query exposes enough plan and runtime information to
  identify Catalog, table, Snapshot, pruning, pushdown, selected files, rows,
  bytes, and classified failures without inspecting source-specific internals.
- **SC-004**: Cancellation, permanent failure, authorization failure, schema
  mismatch, and Snapshot mismatch produce no silent partial result in the
  release-gate environment.
- **SC-005**: Bounded parallel scan demonstrates a documented throughput gain on
  a multi-file dataset without violating result identity, memory limits, or
  remote bandwidth limits.
- **SC-005a**: Representative production interactive Hybrid Queries complete
  within the latency and resource targets defined by the V1 plan, while
  medium-scale batch queries remain bounded by explicit admission and resource
  limits.
- **SC-005b**: A V1 release-gate deployment demonstrates that Lake and Native
  workloads on physically separate TiDB instances do not share execution
  resources, and Native regression behavior remains unchanged while Lake scans
  run.
- **SC-006**: Distributed External Scan demonstrates a documented scale curve
  across one and multiple workers, with split ownership, cancellation, worker
  failure, and retry behavior verified by automated tests.
- **SC-007**: Distributed Hybrid Join/Aggregation demonstrates a documented
  result-preserving scale curve for broadcast and repartition plans before the
  capability is advertised as general MPP.
- **SC-008**: Disabling Lake Capability leaves the Native regression suite green
  and preserves representative Native Table plans and results.
- **SC-009**: Each release phase has a passing Spec Kit quality checklist,
  analyze report, converge report, CI evidence, and product acceptance record.

## Assumptions

- V1 is read-only Iceberg through a configured Catalog with Parquet data in
  object storage. Writes, delete files, time travel, and cross-storage
  transactions are separate future features.
- The first Catalog and object-storage combinations are selected in the bounded
  feature specs; this North Star does not freeze provider-specific configuration.
- The first phase supports the latest valid Snapshot at statement start. Time
  travel, writes, row-level deletes, and cross-storage transactions require
  separate specifications.
- Existing C1-C7 Catalog-native work is a baseline to be re-verified, not
  regenerated as new implementation work.
- Lake and Native workloads are deployed on physically separate TiDB instances
  for V1 isolation; shared resource scheduling within one instance is deferred.
- Numeric throughput, latency, cost, and concurrency targets are established in
  each phase's plan from measured baseline data rather than guessed here.
- Native TiDB behavior remains the compatibility baseline while Lake Capability
  is disabled.

## North Star Boundaries

This charter is not a direct implementation task list. MPP is an explicit North
Star destination, while V1 is bounded to Catalog-native semantics, Hybrid Query,
and single-node External Scan parallelism. The V1 ScanSplit/ScanController contract
is the versioned boundary that later distributed External Scan and Exchange features
reuse without changing V1 result ownership or failure semantics. After review, each phase must receive
a bounded Spec Kit feature directory with its own clarification,
plan, contracts, checklist, tasks, analysis, implementation, convergence, and
release evidence. Product scope changes update this charter first; technical
choices belong in the phase plan and ADRs.

## Closure status

This document intentionally remains `Draft`: it is a roadmap charter rather
than an implementation task list. The delivered implementation is tracked by
the bounded feature specs 002–010, each of which has its own tasks, evidence,
convergence record, and acceptance status. The Draft status therefore does not
represent an unclosed code task. A future product decision may promote this
charter to an accepted scope baseline without changing the completed feature
specs.

### Roadmap sequencing

The post-V1 roadmap deliberately separates scan efficiency from distributed
coordination. Filter pushdown is a single-TiDB scan concern and must be made
correct, observable, and measurable before its contract is reused by workers.

- **P0** — Product semantics, domain model, and North Star approval.
- **P1** — Catalog-native Iceberg baseline and read-only Hybrid Query (complete).
- **P2** — Bounded parallel External Scan within one physically isolated TiDB
  instance (complete).
- **P3** — External Scan filter/scan optimization: predicate negotiation,
  residual filtering, partition and row-group pruning, Parquet statistics,
  dictionary/Bloom/page-index use, bounded range/page management, versioned
  page reuse, optional columnar batches, and scan-level evidence.
- **P4** — Distributed External Scan across TiDB workers: coordinator/worker
  assignment, split ownership, safe reassignment, cancellation, failure
  handling, and cross-worker resource governance.
- **P5** — Exchange plus distributed Hybrid Join and Aggregation.
- **P6** — Production governance, recovery, performance tuning, and release
  gates.

Each roadmap stage remains a separate bounded Spec Kit feature. P3 must not be
folded into P4, and P5 must not be treated as part of the first distributed
scan slice.

## Out of Scope

- Lake writes such as INSERT, UPDATE, DELETE, MERGE, CTAS, or metadata commits.
- Cross-storage transactions or one global transaction spanning Native Tables
  and Iceberg.
- Historical Snapshot selection, row-level delete files, and broad schema
  evolution support in the first release.
- Hudi, Delta Lake, Hive, or other connectors before the common contract is
  proven by the first Iceberg path.
- Per-table external-table DDL as a compatibility, rollback, or alternate
  registration path.
- Treating object storage as a SQL execution engine.
- Replacing TiDB's Native execution path or requiring Lake Capability for Native
  workloads.
- Copying all Lake data into native storage as a prerequisite for querying.
- Implementing full adaptive MPP, query recovery, or every optimizer rule in the
  first distributed scan phase.

## Further Notes

The project constitution at .specify/memory/constitution.md defines the
research, testing, review, and release process for this charter and its bounded
feature specs. The repository GLOSSARY and accepted ADRs remain the domain and
architecture references. This draft must be reviewed before any plan or task
artifacts are generated.
