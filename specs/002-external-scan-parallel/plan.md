# Implementation Plan: Bounded Parallel External Scan

**Branch**: `spec/002-external-scan-parallel` | **Date**: 2026-12-25 | **Spec**: [spec.md](./spec.md)

## Summary

在单个物理隔离的 Lake TiDB 实例内，把当前一次只驱动一个 `BatchReader` 的
External Table 执行路径升级为 query-local 的 bounded Scan Controller。Iceberg
在 statement start 固定一个 Snapshot 并把选中的 Parquet 文件转换为稳定的
file-level `ScanSplit`；Controller 以查询预算和实例总预算中较小者为准，按无序
完成顺序调度有限 reader、对下游施加背压、在首个 batch 交付前执行有界重试、在
取消/错误时 fail-closed。reader 继续负责 Parquet projection/predicate pushdown
和 residual filter 兜底。ScanSplit 契约从第一天采用 versioned typed range，未来
P3/P4 可以复用为 row-group/range split，而不改变 Snapshot、结果所有权和错误
语义。

## Technical Context

**Language/Version**: Go 1.25.12

**Primary Dependencies**: TiDB executor/planner seams, existing `pkg/external`
`TableProvider`/`BatchReader`, Iceberg REST provider, Parquet Arrow decoder,
`context.Context`, bounded channels/semaphores, TiDB `chunk` and runtime-stats APIs.
No new external runtime dependency is needed.

**Storage**: Read-only Iceberg metadata in a Catalog and Parquet objects in the
configured object store; no TiDB/TiKV write path is changed.

**Testing**: Go unit/contract tests under `pkg/external/scan`, `pkg/external/iceberg`,
`pkg/external/parquet`, and `pkg/executor`; deterministic fake Catalog/object store
fixtures; existing executor regression tests; real Catalog + S3-compatible release
journey described in `quickstart.md`.

**Target Platform**: Linux TiDB server, one physically isolated Lake instance for
this feature. Native instances remain outside the Lake scan budget.

**Project Type**: Database engine / Go library and executor integration.

**Performance Goals**: On the same V1 benchmark dataset and configuration, repeated
runs MUST show an observable positive change in at least one core metric (throughput
or latency) over the single-reader reference, while never exceeding configured query
or Lake-instance limits for readers, queued batches, memory, remote requests, or scan
time. No fixed percentage is imposed; the baseline, repetitions and measured delta
are release evidence because object-store/network variance is environment-dependent.

**Constraints**: V1 is read-only Iceberg + Parquet, Catalog-native only, file-level
splits, no cross-TiDB workers, no Exchange, no distributed Join/Agg, no write/delete
files/time travel/cross-storage transaction. Native behavior must be unchanged when
Lake Capability is disabled. No secrets in split, plan, diagnostics, logs, or worker
payloads.

**Scale/Scope**: One statement may scan many files and many statements may compete
for one Lake-instance budget. V1 intentionally bounds work instead of promising
unbounded parallelism or Spark/Trino-scale batch processing.

## Constitution Check

*GATE: must pass before Phase 0 research; re-checked after Phase 1 design.*

- **Specification First**: PASS — this plan is owned by `specs/002-external-scan-parallel/spec.md`, which records four resolved clarifications and explicit out-of-scope items.
- **Bounded Vertical Slices**: PASS — one bounded V1 feature; cross-instance MPP and Exchange remain later feature specs.
- **Contract-First Deep Modules**: PASS — `ScanSplit`, `ScanController`, `ExternalBatch`, `ResourceBudget`, and diagnostics are defined in `data-model.md` and `contracts/` before implementation.
- **Test-First and Observable Behavior**: PASS — contract and failure-path tests are prerequisites; metrics and EXPLAIN evidence are part of acceptance.
- **Traceability and Evidence**: PASS — tasks will cite FR/US/AC IDs and GitHub Issues will carry checkpoints and commands.
- **Compatibility, Security, Fail-Closed**: PASS — disabled Lake path remains untouched; identity/schema/Snapshot/authorization mismatch and post-delivery failure fail closed; secrets are excluded.
- **Human Quality Gates**: PASS with required gate — checklist findings must be reviewed by a human before task generation; this plan does not self-approve checklist output.

## Architecture and Execution Flow

1. **Statement planning** resolves the Catalog-native table and pins one immutable
   `ExternalObjectContext` (Catalog identity, schema fingerprint, Snapshot and
   manifest-list reference). The planner creates deterministic file-level splits.
2. **Admission** requests a query-local budget from the Lake-instance budget. The
   effective limits are the smaller of query and remaining instance capacity.
3. **Controller** owns split lifecycle, bounded worker/reader count, queue capacity,
   memory tokens, remote request permits, cancellation, retry classification,
   at-most-once ownership, and terminal state.
4. **Workers** open a reader for exactly one split. The reader applies projection and
   predicate pushdown, row-group/statistics pruning, and decoding. Any unsupported
   pushdown is followed by a complete residual filter in the TiDB execution path.
5. **Delivery** sends bounded `ExternalBatch` values over a controller-owned queue.
   Delivery order is intentionally unspecified. `ORDER BY` is an upper SQL operator.
6. **Failure/close** cancels sibling work, drains/releases all permits, closes
   readers and remote requests, and returns a classified error; no partial result is
   reported as success.
7. **Diagnostics** aggregate split and controller facts into existing ScanMetrics,
   runtime stats, and EXPLAIN without credentials.

## Planned Modules and Touch-points

### New deep module: `pkg/external/scan`

- `model.go`: versioned `ScanSplit`, typed `SplitRange` (`file`, `row_group`,
  `byte_range`), stable split ID, pinned identity, schema fingerprint, authorization
  reference, and result-ownership token.
- `budget.go`: query and instance budgets; admission, reader/memory/queue/remote
  request permits; smaller-budget rule; safe defaults and release on all paths.
- `controller.go`: query-local scheduler, bounded worker lifecycle, unordered batch
  delivery, cancellation, terminal state, and fail-closed result ownership.
- `retry.go`: transient classification and pre-first-delivery retry boundary.
- `diagnostics.go`: split/controller counters and mapping to common `ScanMetrics` /
  runtime stats.
- contract tests for ordering, backpressure, cancellation, retry, mismatch, budget,
  and no-silent-partial-result behavior.

### Existing seam adaptations

- `pkg/external/iceberg/manifest_avro.go` and `catalog.go`: turn selected files into
  deterministic file-level `ScanSplit`s tied to one `ExternalObjectContext`; preserve
  current manifest and partition pruning.
- `pkg/external/parquet/reader.go` and decoder seam: open one split at a time,
  preserve projection/row-group pruning, classify transient object-store failures,
  and expose source metrics without secrets.
- `pkg/external/external.go`: add connector-neutral split/controller interfaces and
  common error/diagnostic vocabulary while keeping `BatchReader` compatibility.
- `pkg/external/scan/config.go`: own the canonical scan configuration. The executor
  passes query overrides from `SessionVars`; the Lake process injects instance hard
  caps through this same configuration owner. No alternate configuration seam is
  permitted.
- `pkg/executor/external_table.go`: replace direct single-reader pull with controller
  integration, propagate context cancellation, consume unordered batches, apply
  residual filters, and publish aggregate metrics. The legacy path remains unchanged
  when Lake Capability is disabled.
- `pkg/executor/builder.go` and physical-plan context seams: pass the immutable pinned
  context and pushdown specification to the controller without reloading Catalog
  metadata.

### Tests and fixtures

- `pkg/external/scan/*_test.go`: deterministic fake readers/stores for all controller
  state transitions and resource limits.
- `pkg/external/iceberg/*_test.go`: stable split IDs, one Snapshot for all splits,
  deterministic pruning, mismatch rejection.
- `pkg/external/parquet/*_test.go`: projection/predicate hand-off, reader metrics,
  transient retry and cancellation.
- `pkg/executor/external_table_test.go` and focused new tests: unordered delivery,
  residual filtering, cancellation, no partial success, metrics, and Native disabled
  regression.
- Real-environment fixture: Iceberg REST Catalog + S3-compatible object store +
  Parquet files + physically separate Native/Lake TiDB instances.

## Phase 0 — Research Outputs

Phase 0 is captured in [research.md](./research.md). It resolves the implementation
unknowns from the current codebase and OceanBase comparison before contracts are
implemented.

## Phase 1 — Design Outputs

- [data-model.md](./data-model.md): entities, validation and state transitions.
- [contracts/scan-split.md](./contracts/scan-split.md): split and controller contract.
- [contracts/reader-adapter.md](./contracts/reader-adapter.md): reader/pushdown,
  retry, residual filter and batch ownership contract.
- [contracts/diagnostics.md](./contracts/diagnostics.md): EXPLAIN/runtime facts and
  redaction contract.
- [quickstart.md](./quickstart.md): deterministic and real-environment validation.

## Constitution Re-check (post-design)

- **Specification First / bounded slice**: PASS — design does not expand V1 into
  cross-instance MPP or writes.
- **Contract-first**: PASS — all cross-module payloads and lifecycle boundaries are
  documented before tasks.
- **Test-first / evidence**: PASS — each contract has positive, negative,
  cancellation, cleanup and compatibility scenarios; quickstart records commands and
  expected evidence.
- **Security / fail-closed**: PASS — contracts forbid secrets, snapshot drift,
  silent partial results, and post-delivery replay.
- **Human gates**: PENDING HUMAN REVIEW — checklist must be generated and reviewed
  before `$speckit-tasks`; implementation is not authorized by this plan alone.

## Complexity Tracking

No constitutional violations. The `pkg/external/scan` module is required to keep
scheduling, resource ownership, retry and cancellation semantics out of the
connector-specific Iceberg/Parquet adapters; a direct goroutine fan-out in the
executor was rejected because it would duplicate those rules and make P3/P4 split
contracts unstable.
