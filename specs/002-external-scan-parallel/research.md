# Research: Bounded Parallel External Scan

## Decision 1 — Keep a connector-neutral ScanSplit contract

**Decision:** Introduce a versioned, typed split contract with `file`, `row_group`,
and `byte_range` ranges. V1 only emits one file per split.

**Rationale:** The North Star requires a reusable seam before distributed External
Scan. A file-level split is the natural V1 unit and matches current Iceberg manifest
planning, while a range-shaped contract avoids rewriting Snapshot, retry, cancellation,
and result ownership when P3/P4 add finer-grained work.

**Alternatives considered:**
- A Parquet-specific file path passed directly to the executor — rejected because it
  leaks connector details and cannot evolve to row groups or other formats.
- A row-group split in V1 — rejected because it adds planning/reader complexity before
  the bounded file slice is proven.
- A byte-only range — rejected because row-group and file identity are semantically
  useful for diagnostics and idempotency.

## Decision 2 — Query-local controller plus Lake-instance hard cap

**Decision:** Every statement owns one `ScanController`; a physically isolated Lake
instance owns an aggregate budget. Effective permits are the smaller of the query
budget and remaining instance capacity. Native instances are not part of this
scheduler.

**Rationale:** A query-only semaphore cannot prevent concurrent Lake queries from
exhausting the instance. A global scheduler without query ownership makes cancellation,
cleanup, and result ownership difficult to prove. Two levels give bounded behavior
without introducing cross-instance MPP.

**Alternatives considered:**
- Unbounded goroutine per file — rejected due to memory, object-store throttling and
  cancellation risk.
- Query-only budget — rejected because multiple queries can collectively overload Lake.
- Shared Lake/Native scheduler — rejected by the product decision to use physically
  isolated instances.

## Decision 3 — Unordered delivery and SQL-level ordering

**Decision:** Split completion and batch delivery order are unspecified. The controller
must not globally reorder batches; `ORDER BY` remains an upper SQL operator.

**Rationale:** OB's lake granule model assigns file tasks to workers and does not make
file completion order a user-visible order guarantee. Avoiding a reorder buffer keeps
memory bounded and preserves the interactive-query goal.

**Alternatives considered:**
- Planning-order delivery — rejected because it requires buffering slower splits and
  reduces parallelism.
- Stable file-path order — rejected because it is neither SQL semantics nor useful for
  MPP evolution.

## Decision 4 — Retry only before first delivery

**Decision:** Retry explicitly transient failures only while a split has delivered no
batch. A failure after any delivery fails the statement closed; V1 does not replay a
whole split or implement offset checkpoints.

**Rationale:** Replaying after delivery can duplicate rows unless the reader supplies a
stable sub-range checkpoint and deduplication protocol. Fail-closed is consistent with
North Star no-silent-partial-results and is simple to test.

**Alternatives considered:**
- Retry a whole split after any failure — rejected due to duplicate rows.
- Best-effort continue with remaining splits — rejected because it returns a silent
  partial result.
- Offset checkpointing in V1 — rejected as a separate, higher-risk feature.

## Decision 5 — Pushdown is an optimization; residual evaluation is correctness

**Decision:** Planner supplies projection and supported predicate pushdown to the
reader. The reader may prune files/row-groups/pages and decode fewer columns. TiDB
still evaluates the complete residual filter when reader-side pushdown is absent or
partial.

**Rationale:** This is the behavior needed for connector neutrality and fail-safe
correctness. External data is not computed by object storage; OB's reader/worker does
the local file pruning and decoding after the file is fetched.

**OceanBase evidence:** `src/sql/engine/px/ob_external_table_granule_handler.cpp`
creates one `ObFileScanTask` per lake file and assigns granules to PX workers through
QC/SQC. `src/sql/engine/table/ob_parquet_table_row_iter.cpp` applies row-group
min/max, Bloom, dictionary and page-index pruning; `ob_external_table_pushdown_filter.*`
contains pushdown expression handling. The MPP layer distributes tasks; the reader
layer performs pushdown and residual correctness.

**Alternatives considered:**
- Treat pushdown as mandatory — rejected because unsupported predicates must remain
  correct.
- Claim storage-side SQL execution — rejected because object storage only serves
  bytes; the TiDB reader evaluates/prunes them.

## Decision 6 — Preserve current Go seams and avoid a new runtime dependency

**Decision:** Build the controller as an internal Go module under `pkg/external/scan`,
using `context.Context`, bounded channels/semaphores, existing `BatchReader`, `chunk`,
and runtime stats.

**Rationale:** Current code already has validated Catalog context, `TableProvider` /
`PinnedTableProvider`, Parquet range reads, and executor metrics. Reusing these seams
reduces migration risk and keeps Native execution untouched.

**Alternatives considered:**
- Rebuild the reader stack around a new execution framework — rejected for V1 scope.
- Put all scheduling into `pkg/executor/external_table.go` — rejected because it
  couples SQL executor lifecycle to connector-specific resource and retry rules.

## Known risks and follow-ups

- A single very large Parquet file can remain a long tail under file-level splitting;
  P3/P4 may emit row-group/range splits through the same contract.
- Exact throughput target is intentionally measured from the deterministic benchmark
  and recorded in the Issue/PR rather than guessed in this plan.
- P3 cross-TiDB worker assignment and P4 Exchange/distributed Join-Agg require new
  feature specs; they must not be smuggled into this implementation.
