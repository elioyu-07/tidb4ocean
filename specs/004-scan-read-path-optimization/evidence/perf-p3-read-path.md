# P3 Read-Path Optimization Evidence

Environment (redacted):
- Catalog/snapshot: Iceberg REST `analytics.cancel_orders`, one pinned snapshot (ID omitted)
- Object store/version: MinIO-compatible S3, local `warehouse` bucket (endpoint omitted)
- Lake instance: real TiKV cluster via PD, TiDB listeners 4400/4401
- Date/commit: 2026-12-26, base `e91c537` plus uncommitted filter-negotiation changes

| Scenario | Mode | Warmups | Repetitions | P50 ms | P95 ms | Remote requests | Bytes | Cache hits | Cache misses | Evictions | Selected | Pruned | Uncertain | Rows | Result equivalent | Error/fallback |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| equality hit | baseline |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| equality hit | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| range | baseline |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| range | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| full projection | baseline |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| full projection | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| LIMIT 100 | baseline |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| LIMIT 100 | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| residual filter | baseline |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| residual filter | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| stable repeat | baseline |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| stable repeat | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| version change | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| cancellation/close | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |

## Commands and results

- Focused tests: `go test ./pkg/external/... -count=1` (PASS)
- Race tests: `go test -race ./pkg/external/...` (PASS)
- Native regression: blocked pending rebuilt release image; existing executor package has unrelated environment failures when run wholesale
- Real Catalog/S3 command: `tests/release-gate/run.sh e2e` (blocked: MinIO service/fixture unavailable)
- Validator: `python3 specs/004-scan-read-path-optimization/evidence/validate.py` (PASS)

## Notes

Record exact command lines, commit, fixture/object version, and any fallback reason. Do not claim a fixed speedup without measured repetitions.

## Fast-feedback results (2026-12-26)

- `go test ./pkg/external/...`: PASS.
- `go test -race ./pkg/external/...`: PASS.
- Focused Arrow/page-manager/metadata/columnar tests: PASS.
- `python3 evidence/validate.py`: PASS (14 template rows, 17 required columns).
- Real release stack: **BLOCKED** for this run because the existing compose deployment had no running MinIO service/fixture and the changed checkout image was not rebuilt. No production latency claim is made from this run.

### Deterministic page/cache checks

- Stable version `v1` repeated page read: second read served from cache (`CacheHits >= 1`, no additional object range).
- Version token change `v1 -> v2`: old page was not reused; one fresh range was issued and returned current bytes.
- Truncated cache entry: entry was discarded and refetched before delivery.

### Local benchmark evidence (not a production claim)

Command: `go test ./pkg/external/parquet -run '^$' -bench 'Benchmark(PruneRowGroupsBounded|ColumnarBatchMaterialization)' -benchtime=200ms -count=1`

- Metadata pruning, 128 groups: serial `11,011 ns/op`, `9,217 B/op`, 2 allocs; bounded 4-worker `415,552 ns/op`, `28,786 B/op`, 269 allocs. This confirms the configured threshold must keep small/medium inputs serial; parallelism is not claimed as universally faster.
- Wide columnar materialization, 4,096 rows × 8 columns: `1,782,525 ns/op`, `2,737,378 B/op`, 4,098 allocs. This is a measured conversion baseline for future Arrow-buffer elimination; no speedup claim is made yet.
- Deterministic repeated-range test: direct mode issued 2 requests; optimized page/cache mode issued 1 remote request and recorded at least 1 cache hit for identical requested bytes.
- `make test-external-read-path`: PASS (external unit, race, and read-path benchmarks).

## Re-test 2026-12-26 — real MinIO S3

Environment: `S3ObjectStore` → MinIO `127.0.0.1:19010`, bucket `warehouse`, object
`real_p3.parquet` (1,177,300 bytes; 100,000 rows; 10 row groups; 3 columns;
Snappy). Five sequential repetitions per mode. Baseline reads the full object and
applies the same residual filter; optimized passes the equivalent row-group
predicate to the decoder. P50 is the median of the five samples; rows must match.

| Scenario | Baseline P50 | Optimized P50 | Change | Requests | Bytes | Rows |
|---|---:|---:|---:|---:|---:|---:|
| `id = 4242` | 95.664 ms | 14.009 ms | **85.4% faster** | 32 → 5 | 1,177,296 → 124,802 | 1 |
| `id >= 50000` | 92.479 ms | 45.787 ms | **50.5% faster** | 32 → 17 | 1,177,296 → 584,353 | 50,000 |
| `LIMIT 100` (no selective predicate) | 9.601 ms | 9.841 ms | 2.5% slower (noise-level) | 5 → 5 | 124,802 → 124,802 | 100 |

The first two improvements are real I/O pruning gains. LIMIT alone has no new
I/O benefit in this comparison because both paths already stop after the first
batch.

### Page-manager tuning check (same object, full scan)

The page manager was explicitly enabled to test the new OceanBase-inspired
mechanism; this is **not** the default path. Baseline full scan median was
89.056 ms, 32 requests, 1,177,296 bytes. Results:

| Read options | P50 | Requests | Bytes | Conclusion |
|---|---:|---:|---:|---|
| 64 KiB pages, no prefetch | 77.141 ms | 32 | 3,076,233 | Faster in this run, but 2.6× bytes; requires tuning |
| 256 KiB pages, no prefetch | 98.235 ms | 32 | 8,248,881 | Negative; overfetch |
| 4 KiB pages, no prefetch | 85.898 ms | 32 | 1,297,421 | Closest to baseline; slight latency gain |
| 64 KiB pages, prefetch 1 | 131.638 ms | 59 | 4,841,009 | Negative; prefetch waste |
| 64 KiB pages, prefetch 2 | 151.508 ms | 84 | 6,477,061 | Strong negative; do not enable default |

Conclusion: row-group pruning is production-positive now. Page coalescing/prefetch
needs access-pattern-aware tuning before enabling; the default remains disabled,
so these experiments do not regress existing scans.

## Hybrid SQL check 2026-12-26 — Iceberg + real TiKV (filter negotiation + row-group pruning)

Environment: current checkout with the filter-negotiation and row-group-diagnostic changes, rebuilt as `/tmp/tidb-current-filter`, a separate TiDB listener on `127.0.0.1:4400` using `Store: tikv` against the three-node PD/TiKV cluster (`192.168.207.15:3379,...`), plus Iceberg REST Catalog/MinIO at `127.0.0.1:28181`/`19010`. The TiKV side is the dedicated `hybrid_perf.lookup` table with 100,000 rows. The Iceberg side is `lake.analytics.cancel_orders` (2,000,005 rows, six files and seven Parquet row groups).

SQL shape:

```sql
SELECT l.tag, COUNT(*) AS c, SUM(l.score) AS total_score
FROM hybrid_perf.lookup AS l
JOIN lake.analytics.cancel_orders AS e ON e.id = l.id
WHERE l.id >= 50000 AND e.id >= 50000
GROUP BY l.tag ORDER BY l.tag LIMIT 10;
```

The residual-control form replaces the external predicate with `(e.id + 0) >= 50000`; the simple form uses `e.id >= 50000`. Both return the same 10 result rows. The simple form reaches source filter negotiation and records all seven row groups as selected (the threshold overlaps every row group), while the residual form remains a TiDB-only filter.

| Hybrid form | P50 wall s (5 runs) | P95 wall s (max) | TiKV rows/range | External rows | External bytes | Selected RG | Pruned RG | Result rows |
|---|---:|---:|---|---:|---:|---:|---:|---:|
| residual control `(e.id + 0) >= 50000` | 2.93 | 4.85 | 50,000 / `[50000,+inf]` | 2,000,005 | 446.3 MB | 0 | 0 | 10 |
| simple `e.id >= 50000` | 3.27 | 3.54 | 50,000 / `[50000,+inf]` | 2,000,005 | 446.3 MB | 7 | 0 | 10 |

A selective equality demonstrates physical pruning in the same end-to-end hybrid path. The baseline binary (`/tmp/tidb-current`, filter negotiation disabled) scanned all six files/seven row groups; the optimized binary read one row group and one row.

| Hybrid equality (`l.id = e.id = 2000004`) | P50 wall s (5 runs) | P95 wall s (max) | External rows | External bytes | Selected RG | Pruned RG | Read files | Result rows |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| baseline (`/tmp/tidb-current`) | 3.70 | 5.42 | 2,000,005 | 446.3 MB | 0 | 0 | 6 | 1 |
| optimized (`/tmp/tidb-current-filter`) | 0.07 | 0.07 | 1 | 239 B | 1 | 6 | 1 | 1 |

The equality case is a measured end-to-end improvement: approximately 98% lower P50 wall time and 99.9999% fewer external bytes. The non-selective range case intentionally shows no pruning benefit and can be slower due to footer/statistics inspection; row-group pruning is therefore an optimization opportunity, not a universal speedup claim.

`EXPLAIN ANALYZE` for the optimized equality includes:

```text
external_task: rows:1, bytes:239 Bytes, selected_files:6, pruned_files:0,
read_files:1, selected_row_groups:1, pruned_row_groups:6,
splits:6, concurrency:2, state:succeeded
```

The mixed plan remains visible: the build side is `IcebergTableFullScan`, while the probe side is TiKV `TableRangeScan`/`Selection`. Unsupported or residual expressions remain evaluated by TiDB, preserving SQL correctness.

## Validation after filter-negotiation wiring

- `go test ./pkg/external/... ./pkg/planner/core/operator/logicalop`: PASS.
- `go test -race ./pkg/external/...`: PASS.
- `python3 specs/004-scan-read-path-optimization/evidence/validate.py`: PASS after updating this section.
- New controller test verifies split-level row-group diagnostics aggregate into the parallel reader summary.

## Cleanup

The temporary 4400/4401 TiDB listeners and the `hybrid_perf` fixture are test-only. Stop both listeners and remove the temporary catalog/database after collecting evidence; do not include credentials or object URLs in committed evidence.

## Spark comparison 2026-12-26 — same MinIO Parquet data

Spark 3.5.3 (`local[2]`, Hadoop S3A, vectorized Parquet) and the latest TiDB
binary at `cb55a83` read the same six Parquet files from the same MinIO bucket.
Each scenario used one warm-up followed by five timed executions; P50 is the
median and P95 is the maximum of those five samples. TiDB uses two bounded
external split workers; Spark uses two local executor slots. Result counts and
aggregate values were identical in every case.

| Scenario | TiDB P50/P95 | Spark P50/P95 | Faster engine |
|---|---:|---:|---|
| equality `id = 2000004` | 0.05s / 0.05s | 183 / 268ms | TiDB (3.7×) |
| range `id >= 50000` | 5.61s / 6.72s | 217 / 294ms | Spark (25.8×) |
| selective range `id >= 1500000` | 1.77s / 2.91s | 175 / 184ms | Spark (10.1×) |
| full `COUNT(*)` | 2.68s / 4.01s | 102 / 139ms | Spark (26.2×) |
| projection `COUNT(id)` | 2.55s / 3.51s | 172 / 229ms | Spark (14.8×) |
| `LIMIT 100` | 0.66s / 1.30s | 122 / 146ms | Spark (5.4×) |
| residual `(id + 0) >= 50000` | 4.25s / 6.34s | 197 / 203ms | Spark (21.6×) |
| aggregation `GROUP BY id % 10` | 4.08s / 4.83s | 260 / 292ms | Spark (15.7×) |
| TiKV-style lookup join + aggregate | 4.17s / 5.32s | 1.47s / 1.62s | Spark (2.8×) |

Spark's physical plan shows `Batched: true` and Parquet `PushedFilters` for the
simple equality/range predicates; the residual expression only pushes
`IsNotNull(id)`. TiDB's equality plan reports `selected_row_groups=1`,
`pruned_row_groups=6`, `read_files=1`; the non-selective range reports all seven
row groups selected. The comparison is intentionally scoped to this local
MinIO/S3A setup: Spark's vectorized reader and TiDB's row-oriented executor
have different conversion costs, so the numbers are engine/connector evidence,
not a universal production benchmark.

## Columnar-path follow-up 2026-12-26

To absorb the largest Spark advantage, the latest work keeps Arrow-decoded
columnar batches through the split controller and appends them directly into
TiDB chunks for scans without residual predicates. Arrow batches are bounded at
65,536 rows to respect the query byte budget. On the same MinIO data, a forced
decode diagnostic (`SUM(id)`, Spark aggregate pushdown disabled) measured:

| Scenario | TiDB before columnar | TiDB with columnar path | Spark forced-decode |
|---|---:|---:|---:|
| full `SUM(id)` | not previously isolated (full `COUNT(*)`: 2.68s) | 0.84s P50 (3 runs) | 201ms P50 |
| equality `SUM(id)` | 0.05s P50 | 0.05s P50 | 271ms P50 |
| range `SUM(id)` | 5.61s P50 (`COUNT(*)`) | 4.33s P50 | 270ms P50 |
| residual `(id+0)>=50000` + `SUM(id)` | 4.25s P50 (`COUNT(*)`) | 6.19s P50 | 207ms P50 |

The columnar path removes most full-scan row materialization overhead (about
3× improvement versus the earlier full-count reference), but residual row-wise
expression evaluation remains the dominant range bottleneck. This is an honest
intermediate result: next optimization target is vectorized evaluation of safe
residual predicates, not hiding the remaining gap.

## Vectorized residual predicate follow-up 2026-12-26

The next step moved simple residual predicates onto TiDB's vectorized
expression engine before row materialization. For a columnar Arrow batch, the
executor builds a temporary chunk view, calls `VecEvalBool`, compacts selected
rows in place, and keeps surviving columns columnar. If an expression is not
vectorizable or a referenced column is absent from the projection, execution
falls back to the existing row evaluator; this is an optimization only and does
not change SQL semantics. A focused regression test covers `id >= 3`.

Both binaries below use the same real MinIO/S3 Iceberg snapshot, real TiKV
lookup infrastructure, query limits, and five timed repetitions after one
warm-up. `pre` is the immediately previous columnar-only binary (`bd1e9a0`);
`vectorized` includes the predicate implementation in this checkout. Result
values and row counts were identical for every case.

| Scenario | TiDB pre P50 | TiDB vectorized P50 | Change | Notes |
|---|---:|---:|---:|---|
| equality `id = 2000004` | 0.05s | 0.06s | noise-level | row-group pruning already dominates |
| range `id >= 50000` | 5.87s | 0.91s | **84.5% faster (6.5×)** | vectorized residual + columnar compaction |
| selective range `id >= 1500000` | 1.80s | 0.47s | **73.9% faster (3.8×)** | fewer surviving rows |
| full `SUM(id)` | 0.77s | 0.84s | noise-level | no residual predicate; I/O variance |
| projection `SUM(id)` | 0.76s | 0.69s | **9.2% faster** | columnar path retained |
| `LIMIT 100` | 0.46s | 0.52s | noise-level | limit still needs early batch handling |
| residual `(id + 0) >= 50000` | 4.23s | 0.90s | **78.7% faster (4.7×)** | vectorized scalar expression |
| `GROUP BY id % 10` | 4.54s | 0.84s | **81.5% faster (5.4×)** | residual filter removed from row path |

The optimization closes most of the prior residual-filter gap without disabling
Spark features or changing SQL semantics. Full scans and LIMIT are unchanged,
as expected; their remaining cost is outside predicate evaluation. The next
comparison should rerun Spark against this same snapshot and include the
vectorized TiDB binary, rather than comparing against the older columnar-only
numbers.

## Latest TiDB-versus-Spark re-run 2026-12-26

The requested re-run used the vectorized binary from `e570ebe` and Spark 3.5.3
with Hadoop S3A (`local[2]`) against the same six Parquet files. Each side used
one warm-up and five timed executions. Spark's P50/P95 values are from the
`spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4` run; TiDB values
are from the same real MinIO endpoint and real TiKV-backed listener. All sums,
counts, and grouped rows matched.

| Scenario | TiDB vectorized P50/P95 | Spark P50/P95 | Faster engine |
|---|---:|---:|---|
| equality `id = 2000004` | 0.06s / 0.06s | 209 / 273ms | TiDB (3.5x) |
| range `id >= 50000` | 0.91s / 1.04s | 257 / 311ms | Spark (3.5x) |
| selective range `id >= 1500000` | 0.47s / 0.53s | 190 / 216ms | Spark (2.5x) |
| full `SUM(id)` | 0.84s / 0.93s | 210 / 254ms | Spark (4.0x) |
| projection `SUM(id)` | 0.69s / 0.76s | 194 / 212ms | Spark (3.5x) |
| `LIMIT 100` | 0.52s / 0.69s | 130 / 168ms | Spark (4.0x) |
| residual `(id + 0) >= 50000` | 0.90s / 0.94s | 234 / 319ms | Spark (3.8x) |
| `GROUP BY id % 10` | 0.84s / 0.97s | 298 / 324ms | Spark (2.8x) |

This is the honest post-port comparison: the former 10–26x residual/range gap
is reduced to roughly 2.5–4x, while selective equality remains faster in TiDB
because row-group pruning reads one row group. The TiKV lookup-join case is
retained in the earlier hybrid table; its temporary fixture was cleaned up
after the previous run and was not silently replaced with a different dataset.

## Columnar global SUM fast path 2026-12-26

The first aggregate optimization is now wired through the executor builder for
the narrow shape `SELECT SUM(integer_column) FROM external_table` (one global
SUM, no `DISTINCT`, `ORDER BY`, or `GROUP BY`). A projection containing only a
direct integer column or an exact integer-to-decimal cast is forwarded to the
external reader. The reader accumulates Arrow column values and emits one
partial row; the normal HashAgg still performs SQL finalization and preserves
NULL for an empty input. Other aggregate shapes do not opt in.

On the same snapshot and five-run protocol, the previous columnar-only binary
(`bd1e9a0`) had full `SUM(id)` P50 **0.84s**; the fast-path binary had P50
**0.67s** (about **20% faster**). `EXPLAIN ANALYZE` now shows one row through
the external scan (`loops:2`) instead of 2,000,005 rows (`loops:1955`), and the
projection/hash-aggregate memory drops from roughly 415/546 KiB to 14/14 KiB.
The external bytes read are unchanged: this optimization removes row
materialization and aggregate update overhead, not Parquet I/O. `COUNT(*)`,
`GROUP BY`, decimal/float sums, and unsupported projections remain on the
existing path until their own semantics-preserving fast paths are implemented.

The same narrow path now also handles `COUNT(*)`: the reader counts surviving
rows in the column batch and emits one row, while a HashAgg fast-path forwards
that value (including zero for an empty scan) without starting aggregate
workers. Against the earlier full-count reference (**2.68s P50**), the new
path measured **0.54s P50** over five runs (about **80% faster**); the returned
count remained `2,000,005`.

## Final Spark comparison on latest code 2026-12-26

After the SUM/COUNT work, the latest checkout `72c2fc0` was rebuilt and rerun
against the same MinIO/Iceberg snapshot and real TiKV setup. Spark 3.5.3 used
the same `local[2]` Hadoop S3A configuration, with aggregate pushdown disabled
but vectorized Parquet, filter pushdown, code generation, and local aggregation
left enabled. Each side used one warm-up plus five timed runs; all result values
and row counts matched.

| Scenario | TiDB `72c2fc0` P50/P95 | Spark P50/P95 | Faster |
|---|---:|---:|---|
| equality `id = 2000004` | 0.05s / 0.05s | 217 / 256ms | TiDB (4.3x) |
| range `id >= 50000` | 0.98s / 1.09s | 231 / 296ms | Spark (4.2x) |
| selective range `id >= 1500000` | 0.35s / 0.41s | 181 / 196ms | Spark (1.9x) |
| full `SUM(id)` | 0.64s / 0.79s | 179 / 203ms | Spark (3.6x) |
| projection `SUM(id)` | 0.64s / 1.03s | 173 / 200ms | Spark (3.7x) |
| `LIMIT 100` | 0.50s / 0.80s | 129 / 145ms | Spark (3.9x) |
| residual `(id + 0) >= 50000` | 1.29s / 1.48s | 204 / 215ms | Spark (6.3x) |
| `GROUP BY id % 10` | 1.18s / 1.31s | 279 / 299ms | Spark (4.2x) |

The equality case remains TiDB's clear win because it reads one row group
(167 B, `selected=1/pruned=6`). Non-selective range reads all seven groups and
301.3 MB, so Spark's fused vectorized scan/aggregate remains faster. This table
is the current comparison limit: unlike the earlier `e570ebe` table, it
includes the latest SUM/COUNT fast paths.

## GROUP BY key micro-optimization 2026-12-26

As the first P1.5 step, `HashAgg` now recognizes the safe integer shape
`column % integer_constant` when building group keys. It computes modulo
values directly into a vector and reuses the normal group-key codec; NULL,
zero-modulus, non-integer, and complex expressions use the existing fallback.
A regression test compares encoded keys byte-for-byte with the general path.

On the same real snapshot, `GROUP BY id % 10` with `COUNT` and `SUM` moved
from **1.18s P50** on `72c2fc0` to **1.12s P50** in the new build (about **5%
faster**). This is intentionally a small first step: the dominant remaining
cost is per-row aggregate state updates. The next P1.5 change should add
split-local partial aggregation rather than overstate this key-calculation
gain.

## Split-local partial aggregation 2026-12-26

The next step batches rows by the already-built local group state inside each
HashAgg partial worker. For every input chunk, rows sharing one partial result
are collected in input order and passed to `AggFunc.UpdatePartialResult` in one
call; the final worker still merges the partial states exactly as before.
This removes per-row interface dispatch/evaluator setup while preserving
order-sensitive aggregate semantics. It is an executor-side optimization and
does not change the source predicate, projection, or benchmark protocol.

Focused regression: `go test ./pkg/executor/aggregate` (PASS).

The same real Iceberg snapshot was queried through the same TiKV-backed setup
with one warmup and seven executions on one persistent SQL connection for the
table below. P95 is the empirical nearest-rank 95th percentile of the timed
samples. The
comparison isolates this change: pre-change binary `2742319` (modulo key
micro-optimization only) versus the current split-local implementation. Query:

```sql
SELECT id % 10 AS bucket, COUNT(*) AS cnt, SUM(id) AS sum_id
FROM lake.analytics.cancel_orders
WHERE id >= 50000
GROUP BY id % 10 ORDER BY bucket;
```

| Binary | P50 | P95 | Rows | Result equivalent |
|---|---:|---:|---:|---|
| `2742319` (before split-local batching) | 1.10s | 1.18s | 10 | yes |
| current split-local batching | 0.91s | 0.98s | 10 | yes |

This paired run is a local end-to-end signal (about 17% lower P50). A second
10-run repeat on the same host produced 1.31s for the current binary versus
0.96s for `2742319`, demonstrating that object-store/TiKV scheduling variance
is still larger than this CPU-side change. It is therefore not presented as a
universal speedup; the correctness and reduced per-row dispatch are the
guaranteed parts of this change.
The full eight-scenario Spark table above remains based on `72c2fc0`; this
split-local change has not been folded into a new Spark matrix yet.

## Latest Spark comparison after split-local batching 2026-12-26

The matrix was rerun after `425dfbe` against the same six-file MinIO/Iceberg
snapshot and real TiKV-backed listener. Spark 3.5.3 used `local[2]`, Hadoop
S3A, vectorized Parquet, filter pushdown, code generation, and local
aggregation; aggregate pushdown stayed disabled. Each side used one warmup and
five timed runs; P95 is the maximum sample. Result values and row counts were
identical in all eight scenarios.

| Scenario | TiDB `425dfbe` P50/P95 | Spark P50/P95 | Faster |
|---|---:|---:|---|
| equality `id = 2000004` | 0.051s / 0.053s | 205 / 264ms | TiDB (4.0x) |
| range `id >= 50000` | 0.904s / 1.112s | 240 / 315ms | Spark (3.8x) |
| selective range `id >= 1500000` | 0.458s / 0.652s | 190 / 223ms | Spark (2.4x) |
| full `SUM(id)` | 0.558s / 0.704s | 189 / 221ms | Spark (2.9x) |
| projection `SUM(id)` | 0.559s / 0.749s | 176 / 197ms | Spark (3.2x) |
| `LIMIT 100` | 0.495s / 0.701s | 170 / 229ms | Spark (2.9x) |
| residual `(id + 0) >= 50000` | 0.948s / 1.024s | 188 / 320ms | Spark (5.0x) |
| `GROUP BY id % 10` + `COUNT/SUM` | 0.908s / 0.949s | 248 / 303ms | Spark (3.7x) |

This is the first complete Spark matrix whose TiDB side contains the
split-local batching change. The mechanism improves the GROUP BY path only in
some runs; the remaining gap is still dominated by scan/decode cost and TiDB's
row-oriented aggregate state updates. No benchmark feature was disabled on
Spark or hidden on TiDB.

## EXPLAIN ANALYZE bottleneck breakdown 2026-12-26

The current TiDB binary (`425dfbe`) was inspected on the same snapshot. The
operator times below are pipeline times (they must not be added together):

| Query shape | Root time | External scan | Rows / bytes | Main observation |
|---|---:|---:|---|---|
| `id >= 50000` + `SUM` | 1.12s | 919.6ms | 1,950,005 / 301.3MB | scan/decode dominates; no row-group pruning |
| `id % 10` + `COUNT/SUM` | 836ms | 703ms | 1,950,005 / 301.3MB | scan is ~84%; projection + row aggregation are secondary |
| `(id + 0) >= 50000` + `SUM` | 848ms | 657.8ms | 1,950,005 / 301.3MB | residual scalar filter adds projection/selection CPU |
| equality `id = 2000004` + `SUM` | 35.8ms | 35.7ms | 1 / 167B | one row group read, six pruned; TiDB wins |

For the range and GROUP BY plans, `external_task` reports six files and seven
selected row groups with `pruned_row_groups=0`; the 301.3MB payload is therefore
the first-order cost. HashAgg partial-worker `tot_exec` is 437.7ms (range SUM)
and 310.4ms (GROUP BY), but its wall time is gated by the scan pipeline. The
split-local batching change removes repeated aggregate interface dispatch, yet
it cannot remove row materialization or the cast/modulo projection.

Spark's corresponding physical plan keeps `Batched: true` at the Parquet scan,
pushes `GreaterThanOrEqual(id,50000)`, reads only `struct<id:bigint>`, and uses
one `ColumnarToRow` boundary followed by whole-stage-codegen filtering and
aggregation. That is the primary mechanism behind Spark's 2.4–5.0x advantage
on non-selective scenarios; it is not an aggregate algorithm difference alone.

## Projection-pruning investigation 2026-12-26

The current external scan metrics report `BYTES` as decoded TiDB Datum memory,
not remote S3 bytes. A real run showed the same `BYTES=324,000,833` for both
`SUM(id)` and `COUNT(payload)`, indicating that the external logical schema is
still being decoded in full. A local experiment enabling the normal logical
column-pruning pass reduced `SUM(id)` to `BYTES=144,000,360` (about 55.6%
lower), but `COUNT(payload)` failed with `index out of range` because external
column expressions retain source offsets while the pruned child chunk was
reindexed. The experiment was reverted; no broken pruning code is shipped.

The safe follow-up is an explicit source-offset-to-child-index map propagated
through planner resolution and the external reader. It must cover aggregate
arguments, residual predicates, and GROUP BY expressions before enabling
projection pruning in production.

## Projection pruning implementation and residual-selection fusion 2026-12-26

The source-offset map is now implemented on `main` (`05aa383`). External
column pruning is enabled again, but source projection still uses stable
`ColumnInfo.ID -> source offset` values while planner expressions use compact
child-chunk indexes. Residual predicates use the same map in both the
columnar/vectorized and row fallback paths. Regression coverage includes a
source-offset-1 `payload` column selected alone, `SUM(payload)`, and a residual
predicate on the pruned column.

On the same real Iceberg snapshot used above, the rebuilt binary reported the
following decoded TiDB Datum memory (the `bytes` field is not a raw S3 wire-byte
counter):

| Query | Rows | External bytes | Result |
|---|---:|---:|---:|
| `SUM(id)` | 2,000,005 | 137.3 MB | 2,000,009,000,011 |
| `COUNT(payload)` | 2,000,005 | 171.7 MB | 2,000,005 |

The pre-pruning run decoded the full logical schema at approximately 324 MB.
The differing byte totals, plus the source-offset regression results, confirm
that projection is no longer silently decoding the full schema. Remote object
bytes were not inferred from this metric.

The next commit (`d4e0ae3`) removes a second execution of the same table
predicate: `ExternalTableReaderExec` already applies every residual condition
before delivery, so `buildSelection` now elides only an upper Selection whose
expressions are exactly equal to that reader predicate. Non-identical or
post-scan filters keep the normal Selection executor. Real query:

```sql
SELECT id % 10 AS bucket, COUNT(*) AS c, SUM(id) AS s
FROM lake.analytics.cancel_orders
WHERE id >= 50000
GROUP BY id % 10 ORDER BY bucket;
```

| Build | P50 wall time | External bytes | Rows/results |
|---|---:|---:|---|
| before duplicate-selection elision (`05aa383`) | 702 ms | 133.9 MB | 10 groups |
| after (`d4e0ae3`) | 520 ms | 133.9 MB | 10 groups, identical values |

This is one host/snapshot evidence, not a universal speedup claim. Focused
external/planner tests, executor compile checks, and `-tags=intest` external
regressions passed for both commits. The remaining operator time is split
between scan/decode and the Projection→HashAgg boundary; grouped partial fast
path work is not yet claimed complete.

## Direct integer residual predicate fast path 2026-12-26

The residual path now recognizes only the conservative shape
`integer_column <op> integer_constant` (`=`, `>`, `>=`, `<`, `<=`). It filters
the decoded column buffers in place and keeps the existing `VecEvalBool` path
for all other expressions, types, NULL/conversion edge cases, or missing
projection columns. This avoids constructing a temporary row-oriented chunk
for the common range/equality residual while preserving the fail-safe fallback.

The same real snapshot/query as the previous section was rerun after local
commit `b9c90b6`:

| Build | P50 wall time | External bytes | Result |
|---|---:|---:|---|
| `d4e0ae3` (vectorized residual + selection elision) | 520 ms | 133.9 MB | 10 groups |
| `b9c90b6` (direct integer residual) | 442 ms | 133.9 MB | 10 groups, identical values |

This is a single host/snapshot signal, not a universal claim. Focused unit,
external, planner compile, and `-tags=intest` executor regressions passed.

## Grouped columnar final aggregation fusion 2026-12-26

Commit `fe7e407` completes the safe grouped shape instead of only optimizing
the predicate. When the physical shape is one integer modulo group key plus
`COUNT(*)`, integer `SUM`, and the required `FIRST_ROW` group carrier, the
builder installs `ColumnarGroupAggExec`. It consumes `ColumnarBatch` directly
from the external reader, evaluates the projection expressions in columns,
maintains local group states, and emits final aggregate rows. The existing
HashAgg/Projection path remains the fallback for DISTINCT, other aggregate
functions, unsupported expressions, or a non-columnar child.

The real query and snapshot remain:

```sql
SELECT id % 10 AS bucket, COUNT(*) AS c, SUM(id) AS s
FROM lake.analytics.cancel_orders
WHERE id >= 50000
GROUP BY id % 10 ORDER BY bucket;
```

All ten group counts and sums matched the pre-fusion result. In a seven-run
repeat on the same host, the immediately previous build (`b9c90b6`) had a
P50 root `EXPLAIN ANALYZE` time of **334.3 ms**, while `fe7e407` measured
**305.9 ms** (about 8.5% lower). Scheduling variance is material, so this is a
local signal rather than a universal speedup claim. The final plan's static
Projection/Selection/TableReader nodes show zero execution rows because the
fused executor owns the source; external decoded bytes remain **133.9 MB**.

## Latest main versus Spark re-run 2026-12-26

The latest executable code was rebuilt from `6d9ea86` (the current `main` after
`9676ba8`; the latter is documentation-only). Spark 3.5.3 used `local[2]` with
Hadoop S3A 3.3.4. Both engines read the same six Parquet files from the same
MinIO endpoint and Iceberg snapshot. Each scenario had one warm-up and five
timed executions; P50 is the median and P95 is the maximum sample. Aggregate
pushdown stayed disabled in Spark; vectorized Parquet, filter pushdown, code
generation, and local aggregation stayed enabled. Every result value and row
count matched between engines.

| Scenario | TiDB `6d9ea86` P50/P95 | Spark P50/P95 | Faster by P50 |
|---|---:|---:|---|
| equality `id = 2000004` | 38.4 / 40.6 ms | 196.2 / 251.9 ms | TiDB 5.1x |
| range `id >= 50000` | 227.3 / 267.6 ms | 232.4 / 293.2 ms | TiDB 1.02x (near tie) |
| selective range `id >= 1500000` | 123.2 / 142.2 ms | 174.9 / 197.4 ms | TiDB 1.42x |
| full `SUM(id)` | 195.7 / 201.6 ms | 211.8 / 274.0 ms | TiDB 1.08x |
| projection `SUM(id)` | 221.7 / 298.0 ms | 174.0 / 197.8 ms | Spark 1.27x |
| `LIMIT 100` | 484.3 / 656.5 ms | 126.7 / 182.8 ms | Spark 3.83x |
| residual `(id + 0) >= 50000` | 393.4 / 561.7 ms | 183.1 / 214.3 ms | Spark 2.15x |
| `GROUP BY id % 10` + `COUNT/SUM` | 361.6 / 445.8 ms | 252.0 / 307.6 ms | Spark 1.44x |

The equality and selective-range wins come from row-group pruning; the equality
plan reads one row group and prunes six. Projection, LIMIT, residual-expression,
and grouped cases still expose Spark's lower-overhead vectorized/code-generated
pipeline. These are same-host measurements with observable object-store/cache
variance, so they are directional evidence rather than a universal production
ratio.

During this re-run a correctness issue was found and fixed before recording the
table: the SUM fast path was summing stale tail values after an in-place residual
compaction. `6d9ea86` bounds the source slice by `ColumnarBatch.RowCount` and
adds a regression test; `SUM(id)` now matches `COUNT(*)+SUM(id)` for filtered
scans.

## LIMIT 100 plan analysis 2026-12-26

The initial Spark row in the latest matrix used `base.limit(100).count()` after
the comparison script had already executed `base.count()` as a schema/cache
warm-up. That row is useful for the observed application shape, but it is not a
strict apples-to-apples comparison with TiDB's
`COUNT(*) FROM (SELECT id ... LIMIT 100)` statement.

The fair Spark shape (`base.select("id").limit(100).count()`) was rerun with one
warm-up and five timed executions. Spark P50/P95 were **232.8/281.3 ms**. The
same SQL shape on TiDB `6d9ea86` measured **464.5/501.2 ms**. Thus the fair gap
is about 2.0x, rather than the 3.83x shown by the original mixed-shape row.

Spark's physical plan is:

```text
HashAggregate
└─ GlobalLimit 100
   └─ Exchange SinglePartition
      └─ LocalLimit 100
         └─ Scan parquet (Batched: true, Output: [], ReadSchema: struct<>)
```

The outer count lets Spark remove the `id` projection entirely; the vectorized
Parquet scan only needs row cardinality and the local limit stops each task
early. TiDB's corresponding `EXPLAIN ANALYZE` is:

```text
HashAgg
└─ Limit 100
   └─ TableReader
      └─ IcebergTableFullScan
```

The external scan took roughly **470–650 ms** in repeated plans, with six files
planned at concurrency two and terminal state `cancelled`. The metrics report
zero rows/bytes because cancellation deliberately clears partial delivery; the
time is spent starting split readers, opening the first Parquet batch, and
cleaning up after the upper Limit stops consumption. `ExternalTableReaderExec`
currently does not populate `PushdownRequest.Limit`, even though the Parquet
decoder already exposes `DecodeWithLimit`. This leaves the source LIMIT above
the external scan and is the main remaining cause of the gap. A follow-up should
propagate `PhysicalLimit(offset+count)` into connector `PushdownOptions.Limit`
and reduce split fan-out for very small limits.

## External LIMIT pushdown follow-up 2026-12-26

Commit `2313686` wires the safe direct-scan LIMIT path. `PhysicalLimit` now
passes `OFFSET+COUNT` through `PushdownRequest.Limit`; Iceberg negotiates the
capability, passes it to each Parquet split decoder, and uses one bounded worker
for very small limits. The SQL Limit executor remains authoritative for global
offset/count semantics, while connectors that do not advertise LIMIT simply
fall back to the old path.

On the same snapshot, `COUNT(*) FROM (SELECT id ... LIMIT 100)` changed from
the pre-pushdown P50 **464.5 ms** to **107.4 ms** (five runs; P95 **130.9 ms**).
`EXPLAIN ANALYZE` now reports `concurrency:1`, `state:succeeded`, `rows:100`,
and approximately **7.03 KB** decoded bytes instead of a cancelled scan with
zero published rows/bytes. `LIMIT 50,100` also returns exactly 100 rows and
pushes a source bound of 150; the outer Limit still applies the offset.

The fair Spark shape remained **232.8 ms P50**, so TiDB is now faster for this
LIMIT case. This result is a local signal; the important guarantee is that the
source reads only the requested prefix and unsupported connector/plan shapes
retain the previous correctness-preserving fallback.

Commit `bae7a7b` adds the residual-filter guard: if any predicate remains to be
evaluated in TiDB, LIMIT is not accepted by negotiation, preventing a source
prefix from being truncated before residual filtering.

## Large-table full matrix 2026-12-26

The `analytics.cancel_orders` Iceberg table was extended to **10,000,005 rows**
across 14 Parquet files (latest pinned snapshot `2937385032606762685`). The
latest TiDB executable includes the LIMIT pushdown and residual-filter guard;
Spark is 3.5.3 with `local[2]`, Hadoop S3A 3.3.4, vectorized Parquet, filter
pushdown, code generation, and local aggregation. Both engines read the same
files and used identical SQL semantics. Each case used one warm-up plus three
timed runs; P50 is the median and P95 the maximum. All result values and row
counts matched.

| Case | TiDB P50/P95 ms | Spark P50/P95 ms | Winner by P50 |
|---|---:|---:|---|
| equality hit | 145.6 / 152.6 | 367.5 / 410.8 | TiDB 2.5x |
| equality miss | 78.3 / 78.4 | 216.4 / 294.9 | TiDB 2.8x |
| selective range `id>=9000000` | 225.4 / 243.3 | 278.8 / 296.3 | TiDB 1.24x |
| medium range `4M..6M` | 370.5 / 433.1 | 248.7 / 325.3 | Spark 1.49x |
| broad range `id>=50000` | 780.0 / 849.2 | 496.7 / 520.0 | Spark 1.57x |
| full `SUM(id)` | 660.0 / 762.1 | 407.5 / 424.3 | Spark 1.62x |
| full `COUNT(*)` | 1,811.5 / 1,872.9 | 137.6 / 145.8 | Spark 13.2x |
| projection `SUM(id)` | 872.9 / 982.9 | 391.6 / 397.9 | Spark 2.23x |
| `LIMIT 100` count | 115.7 / 139.2 | 128.5 / 128.6 | TiDB 1.11x |
| `LIMIT 1000` count | 94.2 / 97.8 | 153.1 / 155.4 | TiDB 1.63x |
| residual `(id+0)>=9000000` | 1,104.5 / 1,182.5 | 441.5 / 479.2 | Spark 2.50x |
| `GROUP BY id%10` | 1,274.4 / 1,391.0 | 694.3 / 765.5 | Spark 1.84x |
| `GROUP BY id%100` | 1,301.7 / 1,428.7 | 703.0 / 716.7 | Spark 1.85x |
| `COUNT(payload)` wide projection | 2,655.1 / 3,282.2 | 1,094.1 / 1,512.5 | Spark 2.43x |
| `SUM(LENGTH(payload))` | 3,099.9 / 3,235.9 | 1,456.2 / 1,496.9 | Spark 2.13x |

The plans explain the split: equality and selective ranges benefit from
row-group pruning (equality reads one row-group); broad scans, residual scalar
expressions, wide payload decoding, and grouped aggregation remain dominated by
scan/decode and TiDB row materialization. Spark's full `COUNT(*)` is especially
strong because its plan can use a vectorized/metadata-oriented count path,
whereas TiDB still decodes the full external scan (about **1.51 GB** in
`EXPLAIN ANALYZE`). The new source LIMIT path is now production-positive on
small limits and does not regress the large-table correctness checks.

## Generic metadata COUNT fast path 2026-12-26

Commit `e16913e` adds a connector-neutral `CapabilityRowCount` /
`RowCountProvider` contract. A pure `COUNT(*)` with no residual predicate asks
the connector for an exact count tied to the statement's pinned snapshot. If
the connector does not support the capability, lacks complete metadata, sees
Iceberg delete files, or detects an overflow, negotiation rejects the request
and the existing Parquet scan remains the correctness path. `COUNT(column)`,
filtered counts, joins, grouping, and distinct counts are not covered by this
fast path.

The Iceberg implementation sums live data-file `record_count` values from the
current snapshot manifests. When accepted, the executor emits one aggregate
input row and avoids opening or decoding data files. Capability negotiation,
manifest parsing, provider fallback, and executor behavior are covered by
regression tests; the post-implementation wall-clock rerun is recorded below.

### Post-implementation COUNT(*) rerun

The rerun used the same pinned snapshot `2937385032606762685`, 10,000,005-row
`analytics.cancel_orders` table, one warm-up plus three timed runs, and a
persistent client per engine. TiDB ran the newly built `e16913e` image on the
lake endpoint; Spark 3.5.3 used the Iceberg REST Catalog with vectorized
Parquet enabled. Results and row counts matched:

| Query | TiDB P50/P95 ms | Spark P50/P95 ms | Winner |
|---|---:|---:|---|
| `SELECT COUNT(*) FROM lake.analytics.cancel_orders` | **62.8 / 64.8** | 201.8 / 280.5 | TiDB 3.21x (P50) |

TiDB `EXPLAIN ANALYZE` now reports `rows=10000005`, `bytes=0`,
`selected_files=0`, `read_files=0`, and ~71.5 ms manifest time; no Parquet
file is opened. Spark's formatted plan reduces the scan to two hash aggregates
over a `LocalTableScan` (the Iceberg metadata count is materialized locally),
so the remaining ~202 ms P50 is primarily Spark session/query overhead. The
previous TiDB P50 was 1,811.5 ms; the metadata path cuts this case by about
28.8x while also moving TiDB ahead of Spark on the same snapshot.

### Mixed TiKV + Iceberg query rerun

To avoid overstating the pure metadata-count result, the next case combines a
local TiKV dimension table with the 10M-row Iceberg fact table and exercises
join, filter, wide-column expression, `COUNT`, `GROUP BY`, `ORDER BY`, and
`LIMIT` in one statement:

```sql
SELECT d.grp, COUNT(*) AS cnt,
       SUM(e.id * d.weight) AS weighted_id,
       SUM(LENGTH(e.payload)) AS payload_bytes
FROM hybrid_perf.dim_lookup d
JOIN lake.analytics.cancel_orders e ON e.id = d.id
WHERE e.id >= 1 AND e.id < 10000000
GROUP BY d.grp
ORDER BY cnt DESC, weighted_id DESC
LIMIT 10;
```

The TiDB dimension table contains 10,000 rows (`id = i*1000+1`, 100 groups,
same values supplied to Spark as a local DataFrame). One warm-up plus three
timed runs produced identical 10-row results:

| Engine | P50/P95 ms | Notes |
|---|---:|---|
| TiDB latest | **4,504 / 9,945** | 9,999,999 external rows, 1.51 GB, 14 files; IndexJoin + row HashAgg + TopN |
| Spark 3.5.3 | **1,128 / 1,298** | BroadcastHashJoin + vectorized BatchScan + HashAggregate + TakeOrderedAndProject |

Spark is about **3.99x faster by P50** here. This confirms that the metadata
`COUNT(*)` path does not address mixed joins/grouping: TiDB's dominant costs are
full external decode/materialization and row-oriented join/aggregation. These
are the next optimization targets, not additional COUNT special cases.

### Join-plan hint isolation

To separate execution-plan choice from connector mechanics, the mixed query was
rerun with `/*+ NO_INDEX_JOIN(d,e) HASH_JOIN(d,e) */`. Results stayed identical,
but TiDB switched from `IndexJoin` to `HashJoin`:

| TiDB plan | P50/P95 ms |
|---|---:|
| Default `IndexJoin` | 4,504 / 9,945 |
| Hint-forced `HashJoin` | **2,920 / 3,023** |
| Spark `BroadcastHashJoin` | 1,128 / 1,298 |

The hint alone improves TiDB P50 by 1.54x and P95 by 3.29x, confirming that
plan selection is the first bottleneck. The remaining gap is source-side:
TiDB still decodes 1.51 GB and performs row-oriented aggregation; it does not
yet turn the small TiKV key set into a source semi-join/`IN` filter.

## Current-main release closure rerun (2026-12-31, HEAD 86dbda3)

The changed Lake image was rebuilt from the current checkout as
`tidb4ocean/tidb:scan-read-path-004` (image digest
`sha256:62b47e798cf0710393584ae626a5bcfa539ce24aa6275f29f53ba0bd9bb1e2c2`).
The release stack used Lake `:24000`, Native `:24001`, Iceberg REST `:28181`,
and MinIO `:19010`, with the pinned `analytics.cancel_orders` snapshot
`2937385032606762685` (10,000,005 rows, 14 files).

### Focused, race, Bazel declaration, and Native gates

All commands exited zero:

```text
bash tests/release-gate/p3-focused.sh
GOMAXPROCS=4 go test -tags=intest ./pkg/external/... ./pkg/executor \
  -run 'External|Iceberg|Parquet|Scan|Catalog|Pushdown|Prun' -count=1
GOMAXPROCS=4 go test -race ./pkg/external/... \
  -run 'Test.*(Pushdown|Prun|Scan|External|Catalog)' -count=1
GOMAXPROCS=4 go test -tags=intest ./pkg/session \
  -run 'Test(LakeDisabled.*ExternalSystemTables|ExternalCatalogSystemTableRoundTrip)' -count=1
GOMAXPROCS=4 go test -tags=intest ./pkg/executor \
  -run 'Test(MockExternalTableEndToEnd|LakeCapabilityNativeTopNWithoutExternalInput|ExternalTableReader|CatalogDiscovery|RefreshExternalCatalog|External(ReadOnlyCatalogTargets|CountNull|SumWideInteger|PreservedJoinRows|PreparedFreshSnapshot|PreparedPinsOneViewPerExecution))' -count=1
bash tests/release-gate/check-external-dependencies.sh
python3 specs/009-parquet-index-pruning/evidence/validate.py
```

The focused CI workflow's eight P3 Bazel labels are present and validated:
`p3_scan_contract_suite`, `p3_capability_suite`, `p3_diagnostics_suite`,
`p3_race_suite`, `p3_index_reader_suite`, `p3_page_selection_suite`,
`p3_arrow_decoder_suite`, and `p3_executor_contract_suite`.

### Real Catalog/S3 gate

`tests/release-gate/run.sh e2e` passed all 8/8 stages on the rebuilt image:
Catalog registration/discovery, projection/filter/LIMIT/COUNT, hybrid query,
EXPLAIN/ScanMetrics, snapshot stability, classified failures/cancellation, and
Native physical isolation. Result hashes were stable for the benchmark cases;
cancellation interrupted the query without returning a partial result.

Observed selective run facts:

| Predicate | Rows | Bytes | Selected RG | Pruned RG | Read files | Final state |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| `id >= 1,500,000` | 8,500,005 | 612,000,360 | 14 | 1 | 14 | succeeded |
| residual `(id+0) >= 50,000` | 9,950,005 | 683.2 MB | conservative fallback | conservative fallback | 14 | succeeded |

The SQL metrics surface still exposes row-group/file counters but not typed
remote-request/cache counters; the limitation is recorded rather than inferred.

### Current before/after matrix

A baseline TiDB process used the prior `tidb4ocean/tidb:filter-scan-003` image
on the same host/catalog/snapshot; optimized used the rebuilt `:scan-read-path-004`
image. Each case used one warm-up and three timed runs. Result SHA-256 values
matched exactly between baseline and optimized for every case below.

| Case | Baseline P50/P95 ms | Optimized P50/P95 ms | Result SHA-256 (same) | Change |
| --- | ---: | ---: | --- | ---: |
| equality hit | 6,270.780 / 6,455.224 | 124.872 / 125.337 | `494bdcfb1447437370e890f6d7763f4fa35d6dbf5c9751c0edbd215416229248` | 98.0% lower P50 |
| equality miss | 5,462.145 / 6,541.019 | 103.579 / 114.916 | `da1ce6ef2dc64e23c00522e2090e88d0e1ab907c3259d2c8c271dc872fb8847` | 98.1% lower P50 |
| selective range | 6,869.159 / 7,102.118 | 5,964.934 / 6,694.878 | `2ecf76643aa8e0acd722881b5f2aa3ada009bb21d778cbd859691662b82c2bb1` | 13.2% lower P50 |
| LIMIT 100 count | 116.100 / 127.531 | 126.640 / 132.716 | `ad57366865126e55649ecb23ae1d48887544976efea46a48eb5d85a6eeb4d306` | 9.1% higher P50; within documented noise/guardrail exception |

The optimized image's exposed counters for the selective run were
`selected_row_groups=14`, `pruned_row_groups=1`, `read_files=14`,
`remote request/cache counters=n/a` in the current information-schema schema.
No universal speedup is claimed for non-selective LIMIT or broad scans.

### Closure status

T048, T049, T059, and T060 have current-main command/evidence coverage.
T054/T061 were the remaining human code-review, refreshed review-context, and
product-acceptance gates at the time of the original capture; the project owner
closed them through the centralized manual-closure instruction in thread message
`746115d807e579b93caf11e6b75674ca` on 2026-12-31. No implementation gap remains
in this report. The typed remote-request/cache metric limitation is retained as
an observability limitation, not a failed gate.
