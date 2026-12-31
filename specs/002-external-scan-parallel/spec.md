# Feature Specification: Bounded Parallel External Scan

**Feature Branch**: `002-external-scan-parallel`

**Created**: 2026-12-25

**Status**: Accepted (2026-12-31 manual closure)

**Input**: Deliver the first V1 performance slice from the TiDB for Lake North
Star: bounded parallel scanning of read-only Iceberg + Parquet External Tables
inside one physically isolated TiDB instance.

## Clarifications

### Session 2026-12-25

- Q: 是否同意 V1 执行采用文件级 ScanSplit，但 ScanSplit 契约从第一天支持
  file/row-group/range 三类范围，未来 P3/P4 复用同一契约？ → A: 是。V1
  只实现 file range，但契约、ID、重试、取消、去重和测试按未来多级 split
  设计。
- Q: ScanSplit 默认是否允许无序返回，由 SQL 的 `ORDER BY` 负责最终排序？
  → A: 是。并行扫描不承诺 split 之间的返回顺序；只有 SQL 明确包含
  `ORDER BY` 时，才由上层排序算子提供结果顺序。
- Q: 一个 ScanSplit 发生瞬态错误时，是否只允许在首个 batch 交付前重试？
  → A: 是。首个 batch 交付后若再次失败，直接 fail-closed，不重跑整个
  split；V1 不做已交付后的断点重试。
- Q: 资源预算是否同时受单查询上限和 Lake 实例总上限约束？
  → A: 是。每条查询有自己的预算，Lake 实例还有总硬上限；实际可用预算
  取两者较小值。Native 实例物理隔离，不参与这层共享调度。

**Evolution boundary**: V1 schedules one file per ScanSplit. The ScanSplit
contract is range-shaped and versioned so a later release can schedule a
row-group or byte/range sub-split without changing Snapshot, retry, cancellation,
deduplication, or result-ownership semantics.

**Ordering boundary**: ScanSplit completion and batch delivery order are
intentionally unspecified. The scan controller MUST NOT add a global reorder
buffer merely to make parallel output appear stable. `ORDER BY` remains an
upper SQL-operator responsibility; retries and different worker completion
orders MUST not change the result set or violate at-most-once ownership.

**Retry boundary**: A split may be retried only while it has delivered no batch
to the downstream consumer. Once any batch from a split is delivered, a later
read failure MUST fail the statement closed rather than replaying the split.
Checkpointed retry after delivery requires a separate sub-range/offset and
deduplication protocol and is outside V1.

**Resource boundary**: Each Lake query has a query-local budget, while the
physically isolated Lake instance enforces a hard aggregate cap across all
concurrent Lake queries. Admission and scheduling use the smaller available
budget at each level. Native workloads are outside this budget because they run
in a separate instance.

## User Scenarios & Testing

### User Story 1 - Run an interactive Hybrid Query with bounded parallel scan (Priority: P1)

As a SQL user, I want a Catalog-native External Table scan to read multiple
remote data units concurrently, so that an interactive Hybrid Query does not
wait for one file or one reader at a time.

**Why this priority**: Bounded local parallelism is the first performance
capability promised by V1 and directly supports the product's interactive
Hybrid Query focus.

**Independent Test**: Run a representative External Table SELECT and a Hybrid
Query against a deterministic multi-file Iceberg table with parallel scanning
enabled; compare results with a single-reader reference and record scan timing,
rows, bytes, and resource usage.

**Acceptance Scenarios**:

1. **Given** a visible Catalog-native External Table with multiple eligible data
   units, **When** a user runs a supported SELECT or Hybrid Query, **Then** the
   scan executes more than one unit concurrently within configured limits and
   returns the same rows as the reference query.
2. **Given** a query whose selected data fits one scan unit, **When** it runs,
   **Then** the executor does not create unnecessary parallel work and preserves
   the same result and error semantics.
3. **Given** Lake Capability is disabled, **When** the same Native Table workload
   runs, **Then** its plan, result, and resource behavior remain unchanged.
4. **Given** a query without `ORDER BY`, **When** parallel scan units complete in
   different orders, **Then** the query remains correct without promising a
   stable row order; when `ORDER BY` is present, the upper SQL operator provides
   the requested final order.
5. **Given** multiple Lake queries run concurrently, **When** their scan work is
   admitted, **Then** each query stays within its own budget and their aggregate
   readers, memory, queues, and remote requests stay within the Lake instance
   hard cap.

### User Story 2 - Preserve one Snapshot across all scan units (Priority: P1)

As a SQL user, I want every parallel scan unit to use the statement's Pinned
Snapshot, so that concurrency never produces a mixed-version result.

**Why this priority**: Parallelism is only safe if it preserves the database
semantics already established by the North Star and Catalog-native baseline.

**Independent Test**: Start a scan, commit a newer remote Snapshot while units
are active, and verify that all units finish against the original Snapshot;
then verify that a subsequent statement can resolve the newer Snapshot.

**Acceptance Scenarios**:

1. **Given** a statement with a Pinned Snapshot, **When** scan units are created,
   **Then** every unit carries the same immutable Snapshot identity.
2. **Given** a remote Snapshot changes during execution, **When** active units
   finish, **Then** their result does not include files from the newer Snapshot.
3. **Given** a unit receives an identity, schema, or Snapshot mismatch, **When**
   it is opened, **Then** it fails closed and the query never returns a silent
   partial result.

### User Story 3 - Keep parallel work bounded (Priority: P1)

As an operator, I want concurrency, memory, outstanding batches, and remote
bandwidth to remain bounded, so that an interactive Lake Query cannot exhaust a
TiDB instance or overwhelm object storage.

**Why this priority**: Bounded resource behavior is required for production
interactive queries and physical Lake/Native workload isolation.

**Independent Test**: Run a multi-file scan under configured concurrency and
memory limits, inject slow readers and backpressure, and verify that active
work, queued work, memory, and remote requests stay within the declared limits.

**Acceptance Scenarios**:

1. **Given** configured concurrency and memory limits, **When** a query scans
   many units, **Then** active readers and buffered batches never exceed those
   limits.
2. **Given** a slow downstream Join or consumer, **When** scan readers produce
   batches, **Then** backpressure limits production instead of allowing
   unbounded buffering.
3. **Given** an object-storage throttle or bandwidth limit, **When** the scan
   runs, **Then** request concurrency backs off or fails with a classified error
   without affecting Native workloads in another instance.

### User Story 4 - Cancel and retry without corrupting results (Priority: P1)

As a SQL user, I want cancellation and transient read retry to behave
predictably, so that an accidental interactive scan stops promptly and a short
remote interruption does not force an immediate failure.

**Why this priority**: Cancellation and failure semantics are part of database
reliability; parallel readers multiply the number of resources that must stop
and the number of failure paths that must remain correct.

**Independent Test**: Cancel scans at planning, opening, reading, backpressure,
and result-consumption phases; separately inject transient and permanent remote
failures and verify bounded retries, cleanup, and result behavior.

**Acceptance Scenarios**:

1. **Given** a running parallel scan, **When** the user cancels it, **Then** all
   readers, queues, and remote requests stop promptly and no partial result is
   returned as success.
2. **Given** a transient failure on one unit, **When** retry policy permits,
   **Then** only the failed unit is retried against the same Snapshot and its
   rows are emitted at most once.
3. **Given** a permanent failure, exhausted retries, or an invalid credential,
   **When** the query runs, **Then** the query fails with a classified error and
   releases all other scan resources.
4. **Given** a transient failure before a split delivers its first batch,
   **When** retry policy permits, **Then** that split is retried against the same
   Snapshot and emits rows at most once.
5. **Given** a read failure after any batch from a split was delivered,
   **When** the failure occurs, **Then** the statement fails closed and does not
   replay the split or return a partial success.

### User Story 5 - Explain parallel scan cost and behavior (Priority: P1)

As an operator, I want EXPLAIN ANALYZE and metrics to show how parallel scan
work behaved, so that I can diagnose latency, remote cost, and resource limits
without reading connector-specific internals.

**Why this priority**: Interactive production use requires evidence that the
system is doing bounded parallel work and where time or bytes were spent.

**Independent Test**: Run a representative query and verify plan and runtime
fields for selected units, active/queued work, rows, bytes, timing, retries,
cancellation, and limit/backpressure events.

**Acceptance Scenarios**:

1. **Given** a parallel External Scan, **When** EXPLAIN ANALYZE is inspected,
   **Then** it reports source identity, Snapshot, selected units, rows, bytes,
   concurrency, and phase timing without exposing credentials.
2. **Given** a retry or cancellation, **When** runtime metrics are inspected,
   **Then** the event is visible with a classified reason and final query state.
3. **Given** a single-unit scan, **When** it is explained, **Then** diagnostics
   do not claim parallel work that did not occur.

## Edge Cases

- A table resolves to zero eligible units after pruning.
- One large unit takes much longer than all other units.
- A unit is retried after a partial network read but before a batch is emitted.
- A unit fails after it has already delivered one or more batches downstream.
- A remote Snapshot changes after planning but before a unit opens.
- Object storage throttles requests while the downstream operator is blocked.
- Multiple Lake queries compete for the same instance-level scan budget.
- Memory accounting reaches the configured limit while readers are active.
- Cancellation arrives while opening a reader, waiting in a queue, or emitting a
  batch.
- A Catalog, credential, schema, or Snapshot mismatch is discovered on open.
- The same query is run with Lake Capability enabled and disabled.
- A physically separate Native instance is busy while the Lake instance scans.
- Parallel scan units complete in an order different from planning order, both
  with and without an explicit `ORDER BY`.

## Requirements

### Functional Requirements

- **FR-001**: The product MUST execute eligible External Table scan units with
  bounded concurrency inside one TiDB instance.
- **FR-002**: The product MUST preserve one immutable Pinned Snapshot across all
  scan units in a statement.
- **FR-003**: Each scan unit MUST carry a stable ID, source identity, schema,
  Snapshot, authorization context, and a typed range that can represent a file,
  row-group, or byte/range sub-split; mismatches MUST be rejected before data is
  emitted.
- **FR-004**: The product MUST bound active readers, queued batches, memory, and
  remote request concurrency using explicit configuration or safe defaults at
  both the query level and the aggregate Lake-instance level; effective work
  MUST respect the smaller available budget.
- **FR-005**: The product MUST apply backpressure when downstream operators or
  resource limits cannot accept more data.
- **FR-006**: The product MUST stop readers, queues, and remote requests promptly
  on query cancellation or timeout.
- **FR-007**: The product MUST retry only explicitly transient unit failures
  before that unit delivers its first batch, with a bounded policy and
  at-most-once result emission for each unit; a failure after delivery MUST fail
  the statement closed rather than replaying the unit.
- **FR-008**: Permanent failures, exhausted retries, authorization failures,
  schema mismatches, and Snapshot mismatches MUST fail the query closed.
- **FR-009**: The product MUST never return a silent partial result after a scan
  failure or cancellation.
- **FR-010**: EXPLAIN ANALYZE and runtime metrics MUST expose common scan facts:
  source identity, Snapshot, selected units, rows, bytes, timing, concurrency,
  retries, cancellation, and resource-limit events.
- **FR-011**: The implementation MUST preserve the connector-neutral, versioned
  ScanSplit contract required by the North Star, including stable IDs,
  idempotent result ownership, and typed ranges, so later distributed External
  Scan can reuse it without changing V1 result or failure semantics.
- **FR-012**: Lake Capability disabled behavior MUST remain unchanged for Native
  workloads.
- **FR-013**: V1 MUST support only read-only Iceberg + Parquet through the
  Catalog-native path; per-table external-table DDL is not part of this feature.
- **FR-014**: V1 MUST treat ScanSplit completion and batch delivery order as
  unspecified. The scan controller MUST NOT impose global ordering; when SQL
  contains `ORDER BY`, the upper SQL operator MUST provide the final order.

### Key Entities

- **ScanSplit**: One retryable, connector-neutral unit of External Table scan
  work tied to one Pinned Snapshot.
- **Scan Controller**: The query-local owner of split scheduling, bounded
  concurrency, queues, backpressure, cancellation, and final scan state.
- **External Batch**: A bounded batch of rows produced from one or more splits
  with memory accounting and result-order semantics.
- **Resource Budget**: The configured limits for readers, memory, queued batches,
  remote requests, and scan time.
- **Scan Diagnostic**: The common plan and runtime facts exposed to operators.

## Success Criteria

### Measurable Outcomes

- **SC-001**: A representative interactive Hybrid Query over a multi-file table
  returns identical results with bounded parallel scan and a single-reader
  reference execution.
- **SC-002**: On the same documented V1 benchmark dataset and configuration,
  repeated parallel-scan runs MUST show an observable positive change in at least
  one core metric (throughput or latency) versus the single-reader reference,
  while never exceeding configured reader, memory, queue, or remote-request
  limits. V1 does not require a fixed percentage because object-store and network
  variance are environment-dependent; the baseline, repetitions and measured
  delta MUST be recorded as release evidence.
- **SC-003**: Snapshot-change, retry, cancellation, permanent-failure, and
  mismatch tests produce no silent partial results and release all scan
  resources.
- **SC-004**: EXPLAIN ANALYZE and metrics identify selected units, Snapshot,
  rows, bytes, timing, retries, cancellation, and resource-limit events for the
  representative query.
- **SC-005**: Native regression tests remain green with Lake Capability disabled,
  and a physically separate Native instance remains unaffected while Lake scans
  run.
- **SC-006**: The ScanSplit and scan execution contracts are documented and
  versioned so a later distributed External Scan feature can reuse them without
  changing V1 result or failure semantics.

## Assumptions

- The North Star release boundary is approved: V1 prioritizes interactive Hybrid
  Query, supports controlled medium-scale batch queries, and does not replace
  Spark or Trino for very large batch processing.
- The first implementation runs inside one physically isolated TiDB instance;
  cross-TiDB worker assignment and Exchange are later features.
- Iceberg Catalog resolution, pinned Snapshot context, Parquet decoding, and
  Catalog-native SQL semantics already exist or are supplied by the Catalog
  baseline.
- Scan throughput, latency, memory, bandwidth, and concurrency targets are set
  from a measured V1 benchmark during planning, not guessed in this spec.

## Out of Scope

- Cross-TiDB distributed External Scan, worker assignment, or Exchange.
- Distributed Join/Aggregation, runtime filters, or adaptive MPP.
- Lake writes, delete files, time travel, and cross-storage transactions.
- Per-table external-table DDL or a second registration/identity model.
- Replacing Spark or Trino for very large batch processing.
- Shared Lake/Native resource scheduling inside one TiDB instance.
- Connector formats other than the approved V1 Iceberg + Parquet path.
- Query recovery beyond bounded split retry and explicit failure.

## Further Notes

This bounded feature is derived from the TiDB for Lake North Star. Its plan must
turn the requirements above into contracts, research, quickstart scenarios,
and a dependency-ordered task list before implementation begins.
