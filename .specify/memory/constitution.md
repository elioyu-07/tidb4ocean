# TiDB for Lake Development Constitution

This constitution defines the project development method used by Spec Kit. It is
an adapter for the repository's domain rules; GLOSSARY.md, accepted ADRs, and
product specifications remain the authoritative sources for terminology,
architecture decisions, and product scope.

## Core Principles

### I. Specification First

Every product change starts with a versioned feature specification that states
user value, scenarios, acceptance, assumptions, and out of scope. The
specification describes what and why; technical choices belong in the plan and
contracts. Production features use the full Spec Kit path:
constitution → specify → clarify → plan → checklist → tasks → analyze →
implement → converge.

### II. Bounded Vertical Slices

A feature is divided into bounded slices that are independently demonstrable,
testable, and reviewable. One feature directory owns the current spec, plan,
research, contracts, quickstart, checklist, and tasks. Large initiatives use a
North Star product scope plus multiple bounded feature specs; they do not create
one unbounded implementation task list.

### III. Contract-First Deep Modules

Cross-module behavior is defined at a small, stable interface before adapters
are implemented. Contracts must state inputs, outputs, errors, cancellation,
timeouts, retry/idempotency, ordering, resource ownership, and compatibility.
Provider and consumer contract tests include negative paths. Source-specific
details remain behind the External Source/Connector seams.

### IV. Test-First and Observable Behavior

Tests are written at the highest practical public seam and go red before the
minimal implementation is written. The loop is red → green → refactor. Tests
assert user-visible behavior, not private call order or data structures. Every
slice includes positive and negative paths, cancellation, resource cleanup, and
compatibility coverage appropriate to its risk.

### V. Traceability and Evidence

Every requirement traces through spec → plan → task → implementation → review →
CI → product acceptance. GitHub Issues hold ownership, dependencies,
checkpoints, and evidence; Spec Kit artifacts hold intent and design; ADRs hold
hard-to-reverse decisions; PRs hold diff and review evidence. A claim of done
must include the exact commands, scope, and results that establish it.

### VI. Compatibility, Security, and Fail-Closed Behavior

Disabling Lake Capability MUST preserve all existing native TiDB behavior.
With Lake enabled or disabled, native-only statements MUST retain their
native behavior and perform no Lake-specific work.

Secrets never enter SQL, plans, worker contexts, logs, or ordinary
diagnostics. Identity, schema, snapshot, authorization, and version mismatches
fail closed. Retries are bounded and classified; cancellation is prompt; no
query may return silent partial results. Compatibility and rollback are explicit
in every plan that changes a public or persistent contract.

### VII. Human Quality Gates

Requirements-quality checklists are reviewed and marked by a human; an
implementation agent never self-approves them. Analyze is read-only and its
findings are fixed in the owning artifact before implementation. Implement runs
only approved tasks and may be scoped to one phase. Converge is append-only and
must reach Converged before a feature is declared complete. Code review checks
both documented standards and specification fidelity. Product acceptance is
required before closing the Issue or release gate.

### VIII. Native-Safe Query Architecture

TiDB MAY gain new capabilities. Queries that do not use them MUST NOT pay
for their setup, data collection, memory or synchronization.

1. **One plan, per-table access.** TiDB MUST plan the whole statement, including
   Hybrid Queries. Each table supplies its own access paths; TiDB chooses how
   to combine them and retains common join, aggregation and sort semantics.
2. **Keep format knowledge in connectors.** The SQL core MUST use common
   statistics, capabilities, costs and batch interfaces. Catalog and Connector
   modules own remote identity, permissions, Pinned Snapshots and file access.
   Adding a Table Format MUST NOT require format branches in shared operators.
3. **Opt in by plan.** The planner MUST establish support, correctness and
   expected benefit before selecting an optional optimization. Without that
   decision the executor MUST NOT allocate its buffers, collect keys or wait
   for filters. A Lake switch or method's presence alone is not a decision.
   General optimizations MUST be reviewed independently and MUST NOT be
   activated by enabling Lake.
4. **Minimize native changes.** Prefer the Connector, then a separate plan
   step. Before changing a native operator, the plan MUST explain why neither
   suffices. Expose only a reusable capability, not a format-specific branch.
   Keep the original path when the capability is not selected.
5. **Optional speed, mandatory correctness.** Unsupported optimizations MUST
   preserve a complete, correct baseline path, including residual SQL checks.
   If completeness or identity cannot be established, fail the statement.
   Unsupported operations and read failures MUST NOT masquerade as end of data.

**Query Architecture & Isolation Boundaries**

This example shows a Hybrid Query with an optional runtime filter. The
vertical divider marks the External Source interface. The filter direction
illustrates one plan, not a required join order.

```text
 TiDB  /  SQL ENGINE                     ╎   LAKE  /  CONNECTOR
                                         ╎
 ┌───────────────────────────────────┐   ╎   ┌──────────────────────────┐
 │ [A] Planner & Optimizer           │───┼──▶│ Catalog & Authorization  │
 │     One plan, per-table access    │◀──┼───│ Stats & capabilities     │
 └───────┬──────────────────┬────────┘   ╎   └────────────┬─────────────┘
         │                  │            ╎                │ Pinned snapshot
         ▼                  ▼            ╎                ▼
 ┌───────────────┐  ┌────────────────┐   ╎   ┌──────────────────────────┐
 │ Native Scan   │  │ [B] External   │───┼──▶│ Split Planner            │
 │ TiKV          │  │     Scan       │◀──┼───│ Pushdown decision        │
 └───────┬───────┘  └───────┬────────┘   ╎   └────────────┬─────────────┘
         │                  │            ╎                │ Scan splits
         │                  │            ╎                ▼
         │                  │            ╎   ┌──────────────────────────┐
         ├╌╌ [C] Join keys  │ ╌╌╌╌╌╌╌╌╌╌╌┼╌╌▶│ Iceberg / Parquet        │
         │                  │            ╎   │ File & row group pruning │
         │          ┌───────┴────────┐   ╎   ├──────────────────────────┤
         │          │ [D] Batch      │◀──┼───│ Batch Reader             │
         │          │     Adapter    │   ╎   │ Batch / EOF / Error      │
         │          └───────┬────────┘   ╎   └──────────────────────────┘
         │                  │            ╎
         └─────────┬────────┘            ╎   ───▶  Plan / data flow
                   ▼                     ╎   ╌╌╌▶  Optional filter
 ┌───────────────────────────────────┐   ╎
 │ Join  ·  Aggregate  ·  Sort       │   ╎   No format-specific logic
 └───────────────────────────────────┘   ╎   in shared SQL operators.
```

**Review gates.** Reject a change that violates any of these boundaries:

- **A · Planning.** Native-only statements MUST NOT invoke the Lake connector,
  even when Lake is enabled. The optimizer consumes estimates and capabilities,
  never Iceberg manifests.
- **B · Predicate ownership.** TiDB MUST evaluate every predicate the
  connector cannot fully enforce.
- **C · Runtime filtering.** Without an explicit plan decision, there MUST be
  no extra key collection, buffer allocation or waiting. Removing the filter
  MUST NOT change the result.
- **D · Batch delivery.** Only a completed read may signal EOF. Unsupported
  operations require a safe fallback or an explicit error. Incomplete reads
  MUST fail.

**Extension rule.** Add a Table Format behind the Connector interface. Any
proposed change to a shared operator MUST explain why neither the Connector
nor a separate plan step is sufficient.

## Project Constraints

- Use the domain vocabulary in GLOSSARY.md and preserve accepted ADR decisions.
- Treat Iceberg, Parquet, Catalog, External Table, Hybrid Query, Pinned Snapshot,
  and future MPP contracts as explicit domain concepts, not source-specific
  branches scattered through TiDB Core.
- Keep external scan tasks versioned, connector-neutral and tied to a Pinned
  Snapshot so a future worker can validate them. This does not require
  distributed execution in V1.
- Use real Catalog/object-storage environments for release gates; mocks and
  deterministic fixtures are necessary fast feedback but never substitute for
  the real-environment acceptance journey.
- Keep Spec Kit feature state explicit through SPECIFY_FEATURE_DIRECTORY when
  multiple agents or sessions are active. Git branches do not select the active
  feature.
- Install only reviewed, pinned Spec Kit extensions, presets, workflows, or
  bundles. Community catalog presence is not an audit or endorsement.

## Development Workflow and Quality Gates

### Agent Entry Check

Before starting or resuming repository work, every agent MUST read the current
constitution and identify the applicable principles and accepted ADRs. If the
constitution is unavailable or a conflict is unresolved, stop and report it.
Read-only reviews report violations; they do not authorize implementation.

Before product implementation, the feature plan's **Constitution Check** MUST
record the constitution version, affected query paths, module boundaries,
justification for native changes, and how each acceptance check below will be
verified. Explain any non-applicable check. A missing, stale or failing check
blocks implementation until corrected and reviewed under VII.

### Delivery

1. Establish or update the feature specification and clarify its open decisions.
2. Produce the implementation plan, contracts, research, data model, and
   quickstart; run the requirements checklist and resolve all findings.
3. Generate dependency-ordered tasks and run analyze until spec, plan, and tasks
   agree.
4. Implement one bounded phase at a time with TDD and the repository's focused
   tests.
5. Run converge, then review the complete artifact and code diff. Repeat
   implement/converge when tasks are appended.
6. Run repository CI, integration tests, fault tests, and the applicable real
   environment release gate. Record evidence on the Issue and PR.
7. Update the affected specification, ADR, glossary, checklist, and follow-up
   tasks before product acceptance and closure.

### Architecture Acceptance

At convergence and review, provide evidence for each applicable check, not
just a claim that tests passed. Missing evidence blocks acceptance.

1. **Native isolation.** Compare representative Native Table workloads on
   the same-version native TiDB baseline and this fork with Lake off and on.
   Check results, affected rows, errors and plans. Verify no Lake-only work
   runs and compare resource use against documented regression tolerances.
2. **Hybrid equivalence.** Compare results with each new optimization enabled
   and disabled, including rejection and fallback. Verify incomplete reads
   fail explicitly rather than return successful partial results.
3. **Format independence.** Use a second Connector or deterministic test
   double to demonstrate that a new Table Format can use the same contracts
   without modifying shared join, aggregation or sort code.

## Governance

This constitution is the Spec Kit process authority for the repository. Detailed
repository and domain rules remain in the linked guidance documents and ADRs;
when they conflict, resolve the conflict in an explicit constitution or ADR
amendment before implementation. Amendments require a reviewed change, a
semantic version bump, an impact report, and migration notes for active feature
artifacts. Every PR and converge pass must check constitutional compliance.
Use a major bump for incompatible changes, a minor bump for new principles
or expanded guidance, and a patch bump for clarifications. Active features
MUST refresh their existing Constitution Check before resuming implementation
under a new version. Preserve historical evidence and human review records.

**Version**: 1.1.1 | **Ratified**: 2026-12-25 | **Last Amended**: 2026-12-29
