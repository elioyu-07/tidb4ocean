<!--
Sync Impact Report
- Version change: 0.0.0 placeholder -> 1.0.0
- Added principles: spec-first delivery, bounded slices, contract-first design,
  test-first implementation, traceability/evidence, compatibility/safety, human gates
- Added sections: Project constraints; Development workflow and quality gates
- Removed sections: generated placeholder sections
- Follow-up: migrate legacy process documents to point here before committing this setup
-->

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

Existing native TiDB behavior remains unchanged when the Lake Capability is
disabled. Secrets never enter SQL, plans, worker contexts, logs, or ordinary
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

## Project Constraints

- Use the domain vocabulary in GLOSSARY.md and preserve accepted ADR decisions.
- Treat Iceberg, Parquet, Catalog, External Table, Hybrid Query, Pinned Snapshot,
  and future MPP contracts as explicit domain concepts, not source-specific
  branches scattered through TiDB Core.
- Use real Catalog/object-storage environments for release gates; mocks and
  deterministic fixtures are necessary fast feedback but never substitute for
  the real-environment acceptance journey.
- Keep Spec Kit feature state explicit through SPECIFY_FEATURE_DIRECTORY when
  multiple agents or sessions are active. Git branches do not select the active
  feature.
- Install only reviewed, pinned Spec Kit extensions, presets, workflows, or
  bundles. Community catalog presence is not an audit or endorsement.

## Development Workflow and Quality Gates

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

## Governance

This constitution is the Spec Kit process authority for the repository. Detailed
repository and domain rules remain in the linked guidance documents and ADRs;
when they conflict, resolve the conflict in an explicit constitution or ADR
amendment before implementation. Amendments require a reviewed change, a
semantic version bump, an impact report, and migration notes for active feature
artifacts. Every PR and converge pass must check constitutional compliance.

**Version**: 1.0.0 | **Ratified**: 2026-12-25 | **Last Amended**: 2026-12-25
