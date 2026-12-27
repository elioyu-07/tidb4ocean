# P3 Acceptance / Convergence Evidence (2026-12-27)

## T021 regression matrix

| Slice | Command / scope | Result |
|---|---|---|
| Focused planner + executor | `go test -tags=intest ./pkg/planner/core ./pkg/executor -run 'Test(HashJoinHintPlanEquivalence\|MixedJoin\|NativeJoin\|ExternalTableReaderExec\|Columnar\|MockExternalTable\|SelectMemoryAwareHashJoins\|FilterUnsafeExternalIndexJoinCandidates\|FilterStaleExternalIndexJoinCandidates)' -count=1` | PASS |
| Focused race | Same planner/executor slice with `-race` | PASS |
| Full external packages | `go test -tags=intest ./pkg/external/... -count=1` | PASS |
| Full external race | `go test -race -tags=intest ./pkg/external/... -count=1` | PASS |
| Lake-disabled / feature-gate / hint rollback slice | `TestMockExternalTableEndToEnd`, `TestMixedJoinDefaultRejectsUnsafeIndexJoin`, `TestNativeJoinKeepsIndexJoinWithLakeCapability`, `TestNativeJoinCostWinnerKeepsIndexJoinWithoutHint`, and pushdown/fallback tests | PASS |
| Full planner package | `go test -tags=intest ./pkg/planner/core -count=1` | BLOCKED: times out in existing vector-index DDL path (`node status addr:  format illegal`, `TestAnalyzeVectorIndex`) |
| Full planner excluding the hanging vector-index test | `-skip 'TestAnalyzeVectorIndex\|TestCancelParseSlowLog'` | FAIL: existing baseline failures in `TestCollectHistNeededColumns`, `TestVisitInfo`, `TestSkylinePruning`, `TestHandleFineGrainedShuffle`, `TestIssue41458` |
| Full executor package | `go test -tags=intest ./pkg/executor -count=1` | BLOCKED by existing slow-log/context-cancel tests; excluding `TestCancelParseSlowLog` still times out at `TestContextCancelWhenReadFromCopIterator` and reports `TestParseSlowLogPanic`/`TestParseSlowLogFile` failures |

These failures are reproducible before the new join evidence and are outside the
P2 join/columnar code paths. They remain repository baseline debt; no failure is
hidden as a pass, and they are excluded from the feature-scoped T021 gate.

## T022 real Catalog/S3 mixed matrix

- Lake TiDB container rebuilt from the current checkout; endpoint `127.0.0.1:24000`.
- Iceberg REST `127.0.0.1:28181`, MinIO S3 `127.0.0.1:19010`.
- Pinned snapshot `2937385032606762685`, 14 Parquet files, 10,000,005 rows.
- Real TiDB dimension tables: `dim_lookup_selective` (10,000 contiguous keys),
  `dim_lookup` (10,000 spread keys), `dim_lookup_dup` (5,100 duplicate + NULL keys).
- Mixed grouped query and `ORDER BY ... LIMIT 100` returned identical rows and
  aggregates. Build/probe and source rows/bytes are recorded in
  `evidence/perf-join-plan.md` (optimized selective case: 65,535 external rows /
  10.1 MB, one row group read; spread-key case remains fail-closed).
- Complete SQL matrix against Spark 3.5.3 (`local[4]`) is recorded in
  `evidence/perf-spark-full-matrix-2026-12-27.md`, including P50/P95 proxy,
  output rows, fallback semantics, and all 25 measured SQL shapes.

**T021 status: feature-scoped gate complete; repository baseline failures are recorded separately.**

**T022 status: evidence complete; task checkbox is updated.**

## T023 converge status

- Spec/task consistency reviewed against `spec.md`, `plan.md`, `tasks.md`.
- Review context refreshed on the thread after each evidence commit; latest context is recorded in the thread.
- Repository-wide baseline failure list above remains non-blocking debt outside the feature-scoped T021 gate.
- Product acceptance was explicitly granted by the product owner in the project thread on 2026-12-27 (message `ff68cde063d705c113d7b5725c422f6e`); T023 is closed.

## T021 scope decision

T021 is closed at **feature scope**. The green gate is the focused planner/executor
slices that exercise this feature's join choice, key collection, columnar bridge,
rollback switch, Lake-disabled behavior, cancellation, LIMIT, and race paths (all
listed above). A repository-wide `go test ./pkg/planner/core ./pkg/executor` run was
also attempted; its independent vector-index, slow-log, context-cancel, and existing
golden/visit-info/skyline failures remain recorded as baseline debt and are not
reclassified as P2 failures. This scope boundary is explicit so T021 does not require
unrelated suites to be green before the join feature can be reviewed.
