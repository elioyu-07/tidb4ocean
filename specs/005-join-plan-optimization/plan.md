# Implementation Plan: Cost-Based Mixed TiKV + Iceberg Join Planning

**Branch**: `005-join-plan-optimization` | **Date**: 2026-12-26 | **Spec**: [spec.md](./spec.md)

## Summary

Introduce a staged, generic join-planning path: first make join choice observable and cost-calibrated; then make the default planner choose a bounded HashJoin when appropriate; then add a capability-negotiated, bounded semi-join key pushdown; finally preserve columnar batches through supported join/aggregate/TopN operators. Hints remain diagnostics, not production requirements.

## Technical Context

**Language**: Go 1.25.12
**Primary areas**: `pkg/planner/core`, `pkg/executor`, `pkg/external`, `pkg/external/iceberg`, `pkg/external/parquet`.
**Existing seams**: pinned `ExternalObjectContext`, `CapabilitySet`/`PushdownRequest`, `ColumnarBatch`, scan budgets/diagnostics, residual-filter fallback.
**Out of scope**: P4 distributed execution, worker assignment, Exchange, writes, delete files, time travel, logical outer/anti/semi-join rewrites. The in-scope inner equi-join may issue a capability-negotiated source-side collection predicate.

## Constitution Check

- Specification first: PASS — user stories, FRs, SCs, and boundaries are explicit.
- Bounded vertical slices: PASS — plan choice, key reduction, columnar flow, and observability have independent checkpoints.
- Contract-first: PASS — capability and key-set contracts precede implementation.
- Test-first: PASS — public plan/contract tests precede planner and executor changes.
- Fail-closed/security: PASS — snapshot identity, budgets, NULL semantics, and connector fallback are mandatory.

## Design

1. **Plan observation**: capture join alternatives, estimates, actual rows, build/probe side, and source bytes in EXPLAIN/metrics.
2. **Cost calibration**: add external scan cost terms for manifest/footer/remote bytes/decode and TiKV lookup/build costs; mark pseudo/stale statistics.
3. **Join selection**: for inner equi-joins, compare IndexJoin and HashJoin; enforce memory-aware build-side choice, preserve hint override for diagnostics, and keep planner default selection behind its own feature gate/session switch.
4. **Semi-join reduction**: materialize a bounded, deduplicated key vector from the small side; negotiate a connector collection predicate tied to pinned snapshot/schema; fallback on unsupported/oversized/unsafe requests. This is a source predicate, not a logical SEMI JOIN rewrite.
5. **Columnar continuation**: keep source column batches through supported HashJoin/HashAgg/TopN; unsupported expressions materialize rows through the existing compatibility path.
6. **Evidence**: rerun the mixed benchmark and full regression matrix, including NULL/duplicates/empty/oversized key sets and cancellation.

## Rollout

- Feature gate planner default selection and collection pushdown separately; each gate has a session/diagnostic switch and rollback path.
- Start with inner equi-join + integer key only.
- Enable by default only after plan-equivalence and benchmark gates pass.
- Keep a session/diagnostic switch to disable each optimization independently.
