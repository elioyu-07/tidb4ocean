# Implementation Plan: External Runtime Decoupling and Connector Boundary Hardening

**Branch**: `006-external-runtime-decoupling` | **Date**: 2026-12-27 | **Spec**: [spec.md](./spec.md)

## Summary

Refactor the existing TiDB for Lake external-source path into a stable, connector-
neutral contract with explicit runtime ownership and one batch lifecycle. The
implementation preserves the current Catalog-native Iceberg/Parquet behavior and
Lake-disabled native behavior while reducing coupling in four bounded slices:

1. establish one typed batch/ownership contract and shared connector tests;
2. introduce server/session/statement/worker runtime injection with a compatibility
   adapter for process-level registration APIs;
3. isolate Lake-specific planner policy behind a no-op-capable interface and split
   large connector/runtime files without changing public behavior;
4. validate isolation, lifecycle, compatibility, performance, migration, and real
   Catalog/S3/TiKV behavior before convergence.

The first release does not add a connector, new SQL semantics, Iceberg writes,
or distributed query execution. It makes the existing path safer to extend and
ready for those later features.

## Technical Context

**Language/Version**: Go 1.25.12 (existing repository toolchain)

**Primary Dependencies**: Existing TiDB planner/executor/session packages; Apache Arrow Go v18 and existing Iceberg REST/S3/Parquet adapters. No new external dependency is required.

**Storage**: Existing `mysql.tidb_external_catalog` descriptor table and server-side catalog/credential profiles. No new user data table or remote storage format.

**Testing**: `go test`, focused `-tags=intest` planner/executor/external suites, `-race`, contract tests, dependency checks, and the existing real Catalog/S3/TiKV release journey. Performance evidence uses the established selective join, LIMIT, and metadata COUNT protocol.

**Target Platform**: Linux TiDB server/container; single-TiDB execution for this feature, with runtime/worker contracts prepared for later distributed restore.

**Project Type**: Distributed SQL database planner/executor extension with a read-only external data connector seam.

**Performance Goals**: No more than 5% P50 or 10% P95-proxy regression on the current selective join, LIMIT, and metadata COUNT paths; no additional row/columnar materialization in supported paths; zero cross-context leaks or unreleased scan permits.

**Constraints**: Preserve native behavior when Lake Capability is disabled; preserve SQL/result/snapshot semantics; fail closed on identity, authorization, schema, capability, ownership, and budget violations; never expose credentials or endpoints in plans/logs/diagnostics; retain a rollback path for legacy process registration APIs.

**Scale/Scope**: At least four concurrent runtime/session contexts and 100 interleaved statements in isolation tests; deterministic mock plus production Iceberg connector in shared contract tests; current 10M-row/10K-row real benchmark for compatibility and performance guardrails.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **I. Specification First**: PASS — approved feature spec with user stories, FRs, SCs, assumptions, and bounded scope exists.
- **II. Bounded Vertical Slices**: PASS — batch contract, runtime ownership, planner policy, and validation are independently demonstrable phases.
- **III. Contract-First Deep Modules**: PASS — runtime, batch, connector, and planner-policy contracts are documented before implementation.
- **IV. Test-First and Observable Behavior**: PASS — each phase starts with contract/isolation/lifecycle tests and preserves redacted diagnostics.
- **V. Traceability and Evidence**: PASS — spec, plan, data model, contracts, quickstart, tasks, review, and release evidence are required artifacts.
- **VI. Compatibility, Security, and Fail-Closed Behavior**: PASS — native-disabled compatibility, secret exclusion, pinned identity, bounded retry/cancellation, and rollback are explicit.
- **VII. Human Quality Gates**: PASS for planning — product owner confirmed scope in the review thread; checklist remains the approval record and implementation still requires human review/convergence.

### Native TopN regression review — v1.1.1 (2026-12-29)

[Issue #47](https://github.com/elioyu-07/tidb4ocean/issues/47) · US4,
T053–T054 · FR-008/009, SC-004 · [ADR-0002](../../docs/adr/0002-catalog-native-iceberg-access.md).
The earlier planning checks above are historical. **Review pending (VII)**:
this is a reassessment of an existing patch, not approval to resume product
implementation, merge or release.

- **Native (VI, VIII-A/D).** A projected native input must retain TiDB's
  ordinary TopN with Lake off or on. The shared builder currently diverts it
  before any read. A Connector cannot intercept a native-only query; a later
  plan step cannot restore rows lost to a false EOF. Reject unsuitable input
  at this selection point and distinguish unsupported input from completion.
  No new setting, storage format, credential, or migration is involved.
- **Lake and Hybrid (VIII-B/C/D).** The patch narrows an existing fast path;
  it must not enable new shapes. It does not move predicates, change join-key
  collection, or add waits. Test an eligible external reader and projection,
  fallback for a computed key, a mixed join, cancellation and read failure.
  Exercise the deterministic provider and check for concrete format imports.
- **Evidence (IV–VI).** Compare the pre-Lake repository snapshot
  `6f40e5c`, main and the candidate on isolated Unistore servers. Check
  plans, errors, warnings, ordered rows, prepared reuse, affected rows and
  committed table contents. Compare time and allocations on the same native
  workload and monitor Catalog/object-store requests. SC-005's external
  thresholds are not a substitute for a native performance gate.
- **Open review (VIII.3).** The existing external optimization is still
  inferred by the executor builder, not explicitly selected by the planner.
  The native fix is not evidence of planner opt-in. Require a reviewed
  disposition and evidence of explicit selection or default to ordinary
  TopN before acceptance. No new optimization or Table Format is proposed.
  Real-environment acceptance and human review remain separate gates.

## Project Structure

### Documentation (this feature)

```text
specs/006-external-runtime-decoupling/
├── spec.md
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/
│   ├── external-runtime.md
│   ├── batch-ownership.md
│   ├── connector-boundary.md
│   └── planner-policy.md
├── checklists/requirements.md
└── tasks.md                 # generated by $speckit-tasks
```

### Source Code (repository root)

```text
pkg/external/
├── external.go              # compatibility facade; split into focused files
├── capabilities.go          # capability negotiation and fallback vocabulary
├── provider.go              # source-neutral provider contracts
├── catalog_*.go             # catalog identity, store, resolver, authorization
├── runtime_scope.go          # explicit runtime/session/statement ownership
├── reader_runtime.go         # connector/runtime compatibility adapter
├── batch_*.go               # canonical batch envelope and ownership adapter
└── diagnostics_*.go         # redacted runtime/scan diagnostic sink

pkg/external/scan/
├── model.go                 # pinned identity and split contract
├── controller.go            # bounded lifecycle controller
├── budget.go / retry.go     # query/runtime limits and retry policy
└── diagnostics.go           # connector-neutral diagnostics

pkg/external/iceberg/
├── rest_catalog.go          # REST transport and namespace/table discovery
├── scan_reader.go           # schema mapping, manifest planning, split readers
└── provider.go              # provider facade and capability implementation

pkg/external/parquet/
├── reader.go                # compatibility facade
├── reader_runtime.go        # reader lifecycle/orchestration and decode
├── metadata_pruner.go       # metadata predicates and pruning
└── batch_adapter.go         # canonical batch ownership bridge

pkg/planner/core/
├── external_plan_policy.go  # no-op-capable planner policy seam
├── external_stats.go        # external cost/statistics adapter
├── exhaust_physical_plans.go
├── explain.go
└── physical_plans.go

pkg/executor/
├── external_batch_adapter.go
├── external_table.go        # SQL-facing external scan lifecycle facade
├── columnar_hash_join.go
├── columnar_topn.go
└── builder.go / projection.go

tests/release-gate/
└── fixtures/                # existing real-environment gate inputs; no secrets
```

**Structure Decision**: Keep `pkg/external` as the stable TiDB-owned compatibility
facade initially, split responsibilities into focused files, and add explicit
runtime/policy/ownership seams before considering import-path package migrations.
Connector packages remain below `pkg/external` and generic planner/executor code
must not import them directly. This minimizes API churn while making dependency
direction and lifecycle ownership auditable.

## Phased Design

### Phase 0: Baseline and guardrails

- Freeze current public contract behavior, benchmark results, and Lake-disabled
  native results.
- Add dependency/import checks and lifecycle counters before moving code.
- Record the legacy process API compatibility surface and migration/rollback rules.

### Phase 1: Canonical contract and ownership

- Define the canonical batch envelope and ownership state transitions from
  [batch-ownership.md](./contracts/batch-ownership.md).
- Adapt `pkg/external/scan` and TiDB executor batches to one ownership authority;
  keep conversion at one boundary.
- Add shared mock/Iceberg contract tests for positive, negative, cancellation,
  retry, early-close, NULL, residual, and snapshot mismatch paths.

### Phase 2: Runtime instance injection

- Add server/session/statement/worker runtime owners per
  [external-runtime.md](./contracts/external-runtime.md).
- Migrate provider/catalog/authorization/diagnostic/budget lookups to explicit
  runtime dependencies.
- Keep process-level functions as deprecated compatibility adapters and verify
  they cannot override an explicit runtime.

### Phase 3: Planner/executor and connector file boundaries

- Add the no-op-capable external plan policy from
  [planner-policy.md](./contracts/planner-policy.md), moving Lake-specific
  candidate filtering/cost decisions behind the policy seam.
- Split Iceberg REST/provider/planning/reader responsibilities and split the
  external reader/batch/diagnostic implementation without semantic changes.
- Keep unsupported operations and native-disabled paths on the existing fallback.

### Phase 4: Compatibility, performance, and release evidence

- Run race/isolation/lifecycle suites and dependency checks.
- Re-run selective join, LIMIT, metadata COUNT, and Lake-disabled benchmarks with
  the stated regression budgets.
- Run the real Catalog/S3/TiKV journey, including restart/worker restoration,
  authorization, cancellation, transient failure, and no-partial-results.
- Document migration, rollback, deprecated API behavior, and operator diagnostics.

## Complexity Tracking

No constitution violation is proposed. The compatibility adapter is intentionally
kept during migration because removing process-level APIs in one change would
break existing bootstrap/tests and obscure behavior regressions; it is bounded by
explicit ownership and a deprecation/rollback task.
