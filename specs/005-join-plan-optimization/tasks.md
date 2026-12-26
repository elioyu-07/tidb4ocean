---
description: "Dependency-ordered tasks for cost-based mixed TiKV + Iceberg join planning"
---

# Tasks: Cost-Based Mixed TiKV + Iceberg Join Planning

**Prerequisites**: `spec.md`, `plan.md`, `research.md`, `data-model.md`, `contracts/`, and human approval of `checklists/requirements.md`.

## Phase 1 - Setup and baseline

- [ ] T001 [P] Record the 10M + 10K mixed SQL, snapshot, environment, and default/Hint plans in `evidence/perf-join-plan.md`.
- [ ] T002 [P] Add a deterministic TiKV dimension fixture with NULL, duplicate, empty, skewed, and oversized key variants.
- [ ] T003 [P] Add EXPLAIN/metrics fields for join method, build/probe side, estimated/actual rows, and source bytes.

## Phase 2 - Contract tests and cost inputs

- [ ] T004 [P] Add planner tests for IndexJoin vs HashJoin alternatives and hint-equivalence.
- [ ] T005 [P] Add statistics freshness/unknown-cost tests for external scan bytes, row counts, NDV, and row width.
- [ ] T006 [P] Define bounded `JoinKeySet` and connector collection-pushdown request contracts with pinned snapshot/schema identity.
- [ ] T007 [P] Add contract tests for NULL, duplicates, empty sets, over-budget sets, unsupported connectors, cancellation, and fallback reasons.

## Phase 3 - Default plan selection (P1)

- [ ] T008 Implement external scan cost calibration and stale-statistics handling.
- [ ] T009 Implement memory-aware inner equi-join method/build-side selection, preserving existing hints and fallback.
- [ ] T010 Add plan regression tests proving default mixed plans choose HashJoin when the small-side cost wins and keep IndexJoin when it wins.
- [ ] T011 Benchmark default plan against Hint HashJoin and update evidence.

## Phase 4 - Semi-join key reduction (P1)

- [ ] T012 Implement bounded key extraction/deduplication from the small build side.
- [ ] T013 Extend connector capability negotiation with collection/semi-join pushdown and Iceberg/Parquet implementation for integer keys.
- [ ] T014 Integrate source key filtering with pinned snapshot, row-group pruning, budgets, and diagnostics.
- [ ] T015 Add correctness tests for NULL/duplicate/empty/oversized keys and unsupported connector fallback.
- [ ] T016 Benchmark scan rows/bytes and end-to-end latency against HashJoin without key pushdown.

## Phase 5 - Columnar mixed pipeline (P2)

- [ ] T017 Add supported columnar HashJoin/HashAgg/TopN bridge for integer keys and COUNT/SUM/LENGTH.
- [ ] T018 Add row fallback for unsupported expressions, collation/type casts, and wide/variable columns.
- [ ] T019 Add cancellation, LIMIT, memory, and early-close lifecycle tests.
- [ ] T020 Rerun mixed SQL matrix and verify result/plan equivalence.

## Phase 6 - Acceptance and converge

- [ ] T021 Run focused, race, native-disabled, and full planner/executor regression suites.
- [ ] T022 Run real Catalog/S3 mixed matrix with P50/P95, source rows/bytes, build/probe, and fallback evidence.
- [ ] T023 Run spec analysis/converge, resolve findings, refresh review context, and obtain product acceptance.
