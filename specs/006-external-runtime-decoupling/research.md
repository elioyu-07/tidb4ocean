# Research: External Runtime Decoupling and Connector Boundary Hardening

## Decision 1: Keep a stable TiDB-owned external contract and hide concrete connectors behind adapters

- **Decision**: Treat `pkg/external` as the compatibility facade consumed by planner and executor. Connector packages implement the facade through capability, provider, pinned-context, split-plan, and batch-reader interfaces. Do not let generic planner/executor code import `pkg/external/iceberg` or `pkg/external/parquet`.
- **Rationale**: The current dependency graph already has the desired direction (`planner/executor -> external/scan`; `iceberg -> external/parquet -> external`). Preserving that direction avoids a broad API break while making the boundary enforceable and testable.
- **Alternatives considered**:
  - Move all interfaces into a new top-level package immediately: rejected for the first slice because it would create a large compatibility migration and obscure behavioral regressions.
  - Allow planner/executor to call connector-specific helpers: rejected because every new connector would add source branches to TiDB Core.

## Decision 2: Use explicit runtime instances with a compatibility adapter for legacy process APIs

- **Decision**: Introduce an `ExternalRuntime`/`CatalogRuntime` owner with server, session, statement, and worker scopes. Provider factories, catalog registry, authorization callbacks, feature policy, diagnostics, and budgets are resolved from the owner context. Keep existing process-level registration functions as deprecated adapters that delegate to a default runtime during migration.
- **Rationale**: Current `sync.Map` registries and process-wide atomic flags are convenient for the first vertical slice but cannot guarantee isolation across sessions, tenants, or nodes. An instance owner makes lifecycle and test cleanup explicit while preserving a rollback path.
- **Alternatives considered**:
  - Remove the legacy globals in one change: rejected because existing SQL/bootstrap wiring and tests use them, and a staged migration is safer.
  - Put all state in `context.Context` values without an owner object: rejected because it hides required dependencies and makes construction/cleanup difficult to audit.

## Decision 3: Define one batch envelope and one ownership authority

- **Decision**: Establish a canonical batch envelope with a typed row/columnar payload, immutable source identity, and an explicit lifecycle owner. Low-level split controllers and high-level SQL readers use adapters around the same ownership rules; conversion happens once at a documented boundary.
- **Rationale**: The current `scan.ExternalBatch` (`Rows any`) and `external.ExternalBatch` (TiDB rows/columnar buffers) duplicate payload and release semantics. A single authority reduces double-release, stale materialization, and cancellation races.
- **Alternatives considered**:
  - Keep both batch types and add more conversion checks: rejected because the ambiguity is structural, not only validation-related.
  - Make scan depend directly on TiDB `Datum`: rejected because it would couple the low-level controller to SQL execution types and make future connector/runtime reuse harder.

## Decision 4: Isolate Lake-specific planning through a policy interface, not a second planner

- **Decision**: Add an external-plan policy seam that generic planner code can query for capability, cost quality, build-side preference, candidate rejection, and diagnostics. Keep the existing join enumeration and physical-plan types; move Lake-specific decision logic into an adapter/file boundary.
- **Rationale**: The current behavior is correct but Lake checks are embedded in generic files such as `exhaust_physical_plans.go`, `explain.go`, and `plan_cost_ver2.go`. A policy seam preserves one optimizer while reducing source-specific conditionals and making native-disabled behavior a default no-op.
- **Alternatives considered**:
  - Create a separate Lake planner: rejected because it would duplicate join enumeration and drift from native TiDB behavior.
  - Leave all branches in generic planner and rely on naming: rejected because future connectors and feature flags would continue increasing coupling.

## Decision 5: Split large implementation files without changing package-level behavior first

- **Decision**: Separate REST transport, schema/context mapping, manifest/scan planning, split reader, batch adaptation, and diagnostics into focused files while retaining package APIs. Do not combine this mechanical split with semantic changes in the same commit.
- **Rationale**: `iceberg/catalog.go` and `external/external.go` currently combine several lifecycles. File-level separation lowers review and ownership cost without forcing an immediate import-path migration.
- **Alternatives considered**:
  - Repackage every type in one change: rejected because import churn would mask lifecycle regressions.
  - Leave files unchanged: rejected because the current files make ownership and test boundaries difficult to discover.

## Decision 6: Validate with contract, isolation, lifecycle, compatibility, and real-environment evidence

- **Decision**: Use shared connector contract tests, race tests, concurrent session isolation tests, Lake-disabled regression tests, benchmark guardrails, and the existing real Catalog/S3/TiKV journey. Add a dependency check that rejects concrete connector imports from generic planner/executor packages.
- **Rationale**: Decoupling is a behavioral and operational property; unit tests alone cannot prove state isolation, no leaks, or no performance regression.
- **Alternatives considered**:
  - Rely only on compile-time package boundaries: rejected because global state and ownership bugs compile successfully.
  - Rely only on the real environment: rejected because contract and cancellation failures need fast deterministic feedback.
