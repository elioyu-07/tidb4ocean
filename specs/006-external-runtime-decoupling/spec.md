# Feature Specification: External Runtime Decoupling and Connector Boundary Hardening

**Feature Branch**: `006-external-runtime-decoupling`

**Created**: 2026-12-27

**Status**: Accepted (2026-12-31 manual closure)

**Input**: User description: "Refactor the current TiDB for Lake implementation so connector boundaries, runtime state, batch ownership, and planner/executor integration are decoupled enough for additional connectors and cluster operation, while preserving current behavior."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Add or replace a connector without changing SQL core (Priority: P1)

As a connector developer, I want to implement the external-source contract behind a stable boundary, so that adding or replacing a source does not require edits to generic SQL planning, execution, or native-storage code.

**Why this priority**: The product value depends on extending beyond one Iceberg/Parquet path without multiplying source-specific branches and regression risk.

**Independent Test**: A deterministic mock connector and the existing Iceberg connector both execute the same projection, filter, limit, snapshot, cancellation, and fallback contract tests; generic planner/executor behavior is unchanged when the connector implementation is swapped.

**Acceptance Scenarios**:

1. **Given** a connector that implements the documented external-source contract, **when** it is registered for a query, **then** generic SQL planning and execution can use it without importing or naming another concrete connector.
2. **Given** an unsupported source operation, **when** the connector declines the capability, **then** the query uses the existing safe fallback and reports a stable reason without source-specific SQL behavior.

---

### User Story 2 - Isolate catalog and provider state per server, session, and statement (Priority: P1)

As a database operator, I want concurrent sessions and workers to use different catalogs, credentials, snapshots, and feature settings without leaking state into one another, so that multi-tenant and multi-node deployments remain predictable.

**Why this priority**: Process-global registries and flags can make a single-node prototype work while causing cross-session or cross-node correctness and security failures in a product deployment.

**Independent Test**: Run concurrent sessions with different catalog identities, authorization principals, pinned snapshots, and connector providers; verify each result and diagnostic references only its own context, including after cancellation, refresh, and worker restoration.

**Acceptance Scenarios**:

1. **Given** two sessions configured for different catalogs or credentials, **when** they execute the same external table name concurrently, **then** neither session observes the other session's provider, authorization, snapshot, or diagnostic state.
2. **Given** a worker restores an external plan, **when** its context is missing, mismatched, expired, or unauthorized, **then** execution fails closed without refreshing or substituting a different snapshot.

---

### User Story 3 - Deliver each external batch exactly once with clear ownership (Priority: P1)

As a query executor, I want one explicit batch and buffer ownership contract across scan, connector, and SQL operators, so that materialization, cancellation, early LIMIT termination, and error cleanup cannot double-release, leak, duplicate, or silently drop rows.

**Why this priority**: The current seam has both low-level and high-level batch representations; lifecycle ambiguity becomes a correctness and memory risk as columnar execution and parallel scans expand.

**Independent Test**: Exercise row and columnar batches through normal completion, residual fallback, LIMIT early close, cancellation, retry, and source failure; verify each batch is delivered at most once, released exactly once, and all permits/readers are closed.

**Acceptance Scenarios**:

1. **Given** a columnar batch consumed by a columnar-aware operator, **when** the operator completes or is cancelled, **then** buffers are released once and no later materialization is possible.
2. **Given** a row-only consumer or unsupported expression, **when** a columnar batch crosses the compatibility boundary, **then** conversion occurs at one defined ownership boundary and produces exactly the same rows, types, NULLs, and ordering.

---

### User Story 4 - Preserve native behavior while making decisions observable (Priority: P2)

As an operator, I want external planning decisions and fallbacks to be explainable without exposing credentials, while native TiDB behavior remains unchanged when Lake Capability is disabled.

**Why this priority**: Safe rollout requires diagnosing connector behavior independently from core TiDB and rolling back without changing native workloads.

**Independent Test**: Compare Lake-enabled and Lake-disabled plans, metrics, errors, and results for native tables and external tables; inspect normalized EXPLAIN and diagnostics for stable, secret-free fields.

**Acceptance Scenarios**:

1. **Given** Lake Capability is disabled, **when** native SQL is planned and executed, **then** no external runtime state or connector implementation is required and existing native behavior is preserved.
2. **Given** an external plan accepts or rejects a capability, **when** an operator inspects EXPLAIN or runtime diagnostics, **then** the selected method, fallback reason, source identity, and snapshot/schema identity are visible without endpoint or secret values.

### Edge Cases

- Concurrent sessions use the same catalog name with different principals or credential profiles.
- A catalog/provider is replaced or removed while a statement is running.
- A statement is cancelled after a batch is delivered but before EOF, or after a retry begins.
- A connector returns an invalid, duplicate, or partially materialized batch.
- A pinned snapshot or schema fingerprint mismatches during worker restoration.
- Lake Capability is toggled while native-only statements are executing.
- A connector supports rows but not columnar batches, or supports columnar batches but not a requested operator.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST expose a stable, source-neutral external-source contract for table identity, pinned snapshot/schema context, capabilities, pushdown requests, batch delivery, cancellation, and classified fallback errors.
- **FR-002**: Generic SQL planner and executor components MUST depend on source-neutral contracts or policy interfaces and MUST NOT require direct knowledge of Iceberg, Parquet, object-store paths, or connector-specific credentials.
- **FR-003**: External catalog, connector, provider, feature, authorization, and diagnostic state MUST have an explicit server/session/statement ownership scope; mutable process-global state MUST NOT determine another session's query behavior.
- **FR-004**: The system MUST define one batch payload and ownership contract that covers row and columnar representations, conversion, release, retry, cancellation, and early-close behavior.
- **FR-005**: Every external batch MUST be delivered at most once, released exactly once, and tied to one validated pinned snapshot and schema context; lifecycle violations MUST fail closed rather than return partial results.
- **FR-006**: Connector capability negotiation MUST remain explicit and negative-safe: unsupported, invalid, oversized, cancelled, or mismatched requests MUST fall back with stable redacted reasons.
- **FR-007**: Catalog resolution, authorization, provider creation, and scan diagnostics MUST be injectable at the owning runtime/session boundary and must not rely on test-only global registries in production paths.
- **FR-008**: Lake-disabled native behavior MUST remain unchanged, including plans, results, errors, and resource usage within the existing regression tolerance.
- **FR-009**: Refactoring MUST preserve current Catalog-native SQL behavior, Iceberg snapshot consistency, LIMIT/COUNT/predicate pushdown semantics, join-key fallback semantics, and columnar row equivalence.
- **FR-010**: The implementation MUST provide contract-level tests for at least two connector implementations or a production connector plus deterministic mock, including concurrent sessions, race/cancellation, ownership, fallback, and native-disabled paths.
- **FR-011**: The implementation MUST provide a dependency review or automated check demonstrating that generic planner/executor packages do not import concrete connector packages.
- **FR-012**: The implementation MUST document compatibility, migration, and rollback behavior for existing process-level registration APIs and any persisted catalog/runtime descriptors.

### Key Entities

- **External Source Contract**: The source-neutral identity, capability, request, batch, lifecycle, and error boundary consumed by TiDB.
- **Runtime Scope**: The server-, session-, statement-, or worker-owned container for provider, catalog, authorization, feature, budget, and diagnostic dependencies.
- **Pinned External Context**: The immutable catalog identity, virtual object, schema fingerprint, snapshot, and manifest identity used by one statement.
- **Batch Ownership Token**: The single lifecycle authority for a row or columnar payload, including conversion and release state.
- **Connector Capability Decision**: The redacted record of requested, accepted, residual, and fallback operations.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: A new deterministic connector implementation can pass the shared external contract suite without any source-specific change to generic planner or executor packages.
- **SC-002**: In a concurrent isolation test with at least 100 interleaved statements across at least four runtime/session contexts, there are zero cross-context provider, authorization, snapshot, schema, diagnostic, or credential-reference leaks.
- **SC-003**: Focused race and lifecycle tests report zero duplicate deliveries, double releases, leaked scan permits, leaked readers, or silent partial results across success, cancellation, retry, fallback, and early-close paths.
- **SC-004**: Lake-disabled native regression suites remain green, and native query plans/results/errors show no externally observable change attributable to the refactor.
- **SC-005**: The canonical external benchmark shows no more than 5% P50 regression and no more than 10% P95-proxy regression for the existing selective join, LIMIT, and metadata COUNT paths.
- **SC-006**: A dependency review finds no direct import of concrete connector packages from generic planner or executor packages, and every runtime dependency has a documented owner scope.
- **SC-007**: Existing Catalog-native acceptance journeys remain result-equivalent and secret-free, with all fallback and mismatch errors classified and actionable.

## Assumptions

- The current Iceberg REST + S3-compatible Parquet path and Catalog-native SQL surface are the behavioral baseline; this feature does not add a new connector or query language.
- Version one targets read-only external queries and prepares runtime boundaries for cluster/distributed restoration; distributed query execution itself remains out of scope.
- Existing public SQL and native TiDB behavior must remain compatible; process-level registration APIs may be deprecated only with an explicit migration and rollback path.
- Contract tests may use a deterministic mock, but release evidence must continue to use the real Catalog/object-storage journey.
- Performance thresholds compare the same snapshot, SQL shapes, and benchmark protocol already recorded by the project.
