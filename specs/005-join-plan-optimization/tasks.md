---
description: "Dependency-ordered tasks for cost-based mixed TiKV + Iceberg join planning"
---

# Tasks: Cost-Based Mixed TiKV + Iceberg Join Planning

**Prerequisites**: `spec.md`, `plan.md`, `research.md`, `data-model.md`, `contracts/`, and human approval of `checklists/requirements.md`.

## Phase 1 - Setup and baseline

- [x] T001 [P] Record the 10M + 10K mixed SQL, snapshot, environment, and default/Hint plans in `evidence/perf-join-plan.md`.
- [x] T002 [P] Add a deterministic TiKV dimension fixture with NULL, duplicate, empty, skewed, and oversized key variants.
- [x] T003 [P] Add EXPLAIN/metrics fields for join method, build/probe side, estimated/actual rows, source bytes, rejected alternatives, and stale-statistics marker, citing `JoinDecision.rejected_alternatives` and `JoinDecision.stale_statistics`.

## Phase 2 - Contract tests and cost inputs

- [x] T004 [P] Add planner tests for IndexJoin vs HashJoin alternatives and hint-equivalence.
- [x] T005 [P] Add statistics freshness/unknown-cost tests for external scan bytes, row counts, NDV, and row width.
- [x] T006 [P] Define bounded `JoinKeySet` (`distinct_count` ≤ 50,000; serialized `bytes` ≤ 4 MiB) and connector collection-pushdown request contracts with pinned snapshot/schema identity.
- [x] T007 [P] Add contract tests for NULL, duplicates, empty sets, over-budget sets, unsupported connectors, cancellation, and fallback reasons.

## Phase 3 - Default plan selection (P1)

- [x] T008 Implement external scan cost calibration and stale-statistics handling.
- [x] T009 Implement memory-aware inner equi-join method/build-side selection behind the planner feature gate/session switch, preserving existing hints, stale-statistics fallback, and rollback behavior.
- [x] T010 Add plan regression tests proving default mixed plans choose HashJoin when the small-side cost wins and keep IndexJoin when it wins.
- [x] T011 Benchmark default plan against Hint HashJoin and update evidence.

## Phase 4 - Semi-join key reduction (P1)

- [x] T012 Implement bounded key extraction/deduplication from the small build side.
- [x] T013 Extend connector capability negotiation with source-side collection/semi-join predicate pushdown (not a logical SEMI JOIN rewrite) and Iceberg/Parquet implementation for integer keys, behind its own feature gate/session switch.
- [x] T014 Integrate source key filtering with pinned snapshot, row-group pruning, budgets, and diagnostics.
- [x] T015 Add correctness/gate tests for NULL/duplicate/empty keys, selective cases meeting the ≥50% rows+bytes threshold, below-threshold cases that remain correct but are not default-enabled, oversized keys, and unsupported connector fallback.
- [x] T016 Benchmark scan rows/bytes and end-to-end latency against HashJoin without key pushdown.

## Phase 5 - Columnar mixed pipeline (P2)

- [x] T017 Add supported columnar HashJoin/HashAgg/TopN bridge for integer keys and COUNT/SUM/LENGTH.
- [x] T018 Add row fallback for unsupported expressions, collation/type casts, and wide/variable columns.
- [x] T019 Add cancellation, LIMIT, configured-memory-limit/allocator-overhead, permit-release, and early-close lifecycle tests; memory-limit breach must fall back or abort without partial results.
- [x] T020 Rerun mixed SQL matrix and verify result/plan equivalence.

## Phase 6 - Acceptance and converge

- [x] T021 Run feature-scoped focused, race, native-disabled, feature-gate on/off, rollback, and planner/executor regression slices; record unrelated repository-wide baseline failures separately instead of attributing them to this feature.
- [x] T022 Run real Catalog/S3 mixed matrix with P50/P95, source rows/bytes, build/probe, and fallback evidence.
- [x] T023 Run spec analysis/converge, resolve findings, refresh review context, and obtain product acceptance.
