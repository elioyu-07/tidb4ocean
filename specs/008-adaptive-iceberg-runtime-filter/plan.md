# Implementation Plan: Adaptive Iceberg Runtime Filtering

**Branch**: `008-adaptive-iceberg-runtime-filter` | **Date**: 2026-12-28 | **Spec**: [spec.md](./spec.md)

## Summary

Extend the existing bounded `join_key_collection` seam into a Trino-style,
source-neutral dynamic-filter domain. The collector keeps exact distinct values
while both distinct-count and encoded-size budgets hold; when either budget is
crossed it switches to bounded min/max ranges, applies independent collection
limits for pre-partitioned versus post-partitioned build streams, and records
whether the Iceberg connector used the filter during split enumeration and/or
Parquet row-group reads. The connector remains fail-closed: unknown statistics,
unsupported types, ineffective ranges, timeout, or invalid pinned identity keep
candidate work and preserve the exact residual Join predicate.

This plan changes the external filtering seam and Iceberg/Parquet scan path only.
It does not change generic TiKV/TiDB optimizer rules, Join algorithm selection,
index behavior, or native behavior when Lake Capability is disabled.

## Technical Context

**Language/Version**: Go 1.25.12

**Primary Dependencies**: Existing TiDB external connector, Iceberg REST/manifest
provider, Parquet reader, pinned snapshot/scan diagnostics, and current bounded
`join_key_collection` negotiation.

**Storage**: Iceberg REST Catalog metadata, manifest lists/manifests, Parquet
files in object storage, and statement-pinned snapshot context.

**Testing**: Go unit/contract tests, `-tags=intest` planner/executor focused tests,
real REST Catalog + MinIO + Lake TiDB release-gate workload, and paired complete-
read versus dynamic-filter result/scan-metric comparisons.

**Target Platform**: Linux TiDB for Lake server and external Iceberg readers.

**Project Type**: Database engine external-source connector and scan runtime.

**Performance Goals**: Preserve the existing selective 10K-key path (14 candidate
files, 1 file read) and add at least one reproducible over-limit clustered-key
case that reduces Iceberg files or bytes by 50% or more, while keeping filter
collection bounded. Wide/dispersed key sets may safely fall back with no claimed
gain.

**Constraints**: No false-negative pruning; no unbounded key/range/Bloom payload;
all requests carry one pinned snapshot/schema/spec identity; bounded collection
and wait budgets; no credentials, signed URLs, or raw key lists in diagnostics;
Native TiDB behavior remains unchanged when Lake Capability is disabled.

**Scale/Scope**: One statement-pinned Iceberg snapshot, current Catalog-native
inner equi-join seam, integer exact-key compatibility first, configurable
pre/post-partition collection budgets, split and row-group pruning, and optional
future Bloom/bitmap extension. Other Trino join types are explicitly out of
scope for the first slice.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **Specification First**: PASS — `spec.md` and reviewer-approved requirements
  checklist exist before this plan.
- **Bounded Vertical Slices**: PASS — P1 exact→range adaptive filtering is the
  MVP; P2 diagnostics/safety and optional probabilistic filters remain separate.
- **Contract-First Deep Modules**: PASS — the dynamic domain contract is defined
  in `contracts/dynamic-filter.md`; Iceberg-specific translation stays behind
  connector capabilities.
- **Test-First and Observable Behavior**: PASS — tasks require red contract,
  unit, integration, cancellation, and real-environment tests before minimal
  implementation; diagnostics are part of acceptance.
- **Traceability and Evidence**: PASS — requirements map to plan, data model,
  contract, tasks, quickstart and evidence updates.
- **Compatibility/Safety/Fail-Closed**: PASS — residual Join remains exact,
  unknown metadata retains candidates, limits are bounded, and pinned identity
  is mandatory.
- **Human Quality Gates**: PASS — checklist approval was given in the feature
  thread; Analyze and Converge remain explicit gates before closure.

## Phase 0: Research decisions

Research is recorded in [research.md](./research.md). The key decisions are:

1. Follow Trino's exact distinct-domain → min/max range transition rather than
   growing an `IN` list indefinitely.
2. Keep separate pre-partitioned and post-partitioned collection budgets, while
   allowing the first implementation to expose the mode through the existing
   single-node seam.
3. Treat split enumeration and worker row-group pruning as separate capabilities
   and metrics.
4. Bound filter readiness wait; late filters affect only not-started splits.
5. Use key/layout correlation and domain compaction to decide whether a range is
   useful, but never trade away residual correctness.

## Phase 1: Design and contracts

### Data model

See [data-model.md](./data-model.md). The central entities are:

- `DynamicFilterDomain`: exact values, min/max ranges, or future summary;
- `DynamicFilterBudget`: distinct/bytes/range/wait limits with collection mode;
- `DynamicFilterDecision`: selected representation, transition/fallback reason,
  pinned identity and readiness state;
- `DynamicFilterDiagnostics`: collection and split/row-group application facts;
- `PinnedSnapshotIdentity`: immutable table/snapshot/schema/spec binding.

### Source-neutral contract

See [contracts/dynamic-filter.md](./contracts/dynamic-filter.md). The contract
adds a domain request to the existing external pushdown negotiation without
making generic planner code import Iceberg. It defines state transitions,
capability negotiation, residual semantics, timeout, cancellation, identity,
redaction, and compatibility behavior.

### Repository structure

```text
pkg/external/
├── dynamic_filter.go                 # source-neutral domain/budget/decision types
├── capabilities.go                  # capability negotiation and fallback classes
├── join_keys.go                      # exact-domain compatibility and conversion
├── reader_runtime.go                 # negotiated domain diagnostics and lifecycle
└── scan/diagnostics.go               # collection/split/row-group counters

pkg/external/iceberg/
├── provider.go                       # capability declaration and domain translation
├── scan_reader.go                    # manifest/file pruning with range domain
├── manifest_avro.go                  # existing metrics/bounds source
└── dynamic_filter_test.go            # Iceberg-specific contract/integration cases

pkg/external/parquet/
├── reader_runtime.go                 # range/domain row-group pruning
└── reader_test.go                    # exact/range/unknown statistics cases

pkg/executor/
├── external_table.go                 # install negotiated dynamic domain
└── join/hash_join_v2.go              # bounded build-side domain collection seam

specs/008-adaptive-iceberg-runtime-filter/
├── spec.md
├── plan.md
├── research.md
├── data-model.md
├── contracts/dynamic-filter.md
├── quickstart.md
└── tasks.md
```

**Structure Decision**: Keep representation and lifecycle in `pkg/external`;
translate only at `pkg/external/iceberg` and `pkg/external/parquet`; retain the
existing executor hook as the producer of build-side values. No new generic
optimizer package or Iceberg import is introduced into planner core.

## Phase 1 Constitution Re-check

- Source-neutral boundary remains intact: PASS.
- Trino semantics are captured without claiming unsupported join operators: PASS.
- Unknown/malformed metadata and late filters fail closed: PASS.
- Existing `join_key_collection` and Native-disabled behavior remain compatible:
  PASS.
- Real Catalog/object-storage validation is included in quickstart and tasks:
  PASS.

## Implementation sequence

1. Add contract/data-model tests that fail for exact→range transitions, two
   budget modes, timeout, identity mismatch, compaction and residual safety.
2. Implement source-neutral domain/budget/decision types and negotiation while
   preserving the existing exact key API as a compatibility adapter.
3. Add Iceberg manifest/file-bound range pruning and Parquet row-group range
   application; keep unknown stats as retained candidates.
4. Thread filter readiness, timeout, cancellation and diagnostics through the
   existing external reader/executor seam without changing Join selection.
5. Run deterministic suites, then the real Catalog/MinIO/Lake workload matrix;
   record result hashes, files/bytes read, decision state, collection duration,
   split and row-group counters.
6. Run Analyze, fix findings, then Converge and refresh review context.

## Complexity Tracking

No constitution violations. Bloom/bitmap remains a later extension rather than
an MVP dependency so the first slice can be proven with exact/range semantics,
bounded resources and Trino-aligned behavior.
