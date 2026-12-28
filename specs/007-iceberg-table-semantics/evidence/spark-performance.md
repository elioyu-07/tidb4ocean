# TiDB Lake vs Apache Spark Iceberg performance comparison (2026-12-28)

## Scope and methodology

Compared the same real Iceberg REST Catalog + MinIO warehouse and pinned
snapshot `5213707435378026890` (`analytics.feature007_orders`, 5 files, 8 rows)
using:

- TiDB for Lake image `tidb4ocean/tidb:iceberg-007`, Lake port `24000`;
- Apache Spark `3.5.3`, Iceberg Spark runtime `1.5.2`, local[2] master;
- Iceberg REST `http://127.0.0.1:28181`, MinIO `http://127.0.0.1:19010`;
- one warm-up and seven persistent-client iterations per scenario;
- identical SQL semantics and SHA-256 hashes over tab-separated result rows.

The reproducible driver is `tests/release-gate/benchmark_spark.py`; raw output is
`evidence/spark-benchmark.json`. Timings include the client-side query call and
are P50/P95 proxies, not server-only CPU benchmarks. Spark startup/download time
is excluded by creating one persistent Spark session before the warm-up.

## Results

| Scenario | TiDB P50/P95 ms | Spark P50/P95 ms | Rows | Result hash equal | TiDB read files | Spark result/skipped files | Spark data bytes |
| --- | ---: | ---: | ---: | :---: | ---: | ---: | ---: |
| full ordered read | 39.79 / 45.42 | 276.71 / 347.17 | 8 | yes | 5 | 5 / 0 | 6,860 |
| transform equality (`event_time=2026010101`) | 27.03 / 31.69 | 92.20 / 94.58 | 1 | yes | 1 | 1 / 4 | 1,404 |
| residual filter (`customer_key>=5`) | 35.28 / 36.75 | 238.71 / 259.19 | 4 | yes | 4 | 4 / 1 | 5,456 |
| COUNT(*) | 16.55 / 16.63 | 68.87 / 72.02 | 1 | yes | metadata-only | Spark aggregate pushdown | n/a |
| LIMIT 1 ordered | 39.78 / 40.56 | 88.73 / 89.52 | 1 | yes | 5 | 5 / 0 | 6,860 |
| field-ID rename filter | 24.14 / 24.49 | 67.27 / 73.49 | 1 | yes | 1 | 1 / 4 | 1,364 |
| hybrid join (2 matching keys) | 40.24 / 43.40 | 226.13 / 230.56 | 2 | yes | 5 | 5 / 0 | 6,860 |
| snapshot repeat COUNT | 13.19 / 13.82 | 61.15 / 64.91 | 1 | yes | metadata-only | Spark aggregate pushdown | n/a |

All eight result hashes match. On this small local fixture, TiDB is faster in
all measured scenarios; this is an observation, not a universal claim about
Spark or larger clusters. Spark's per-query overhead and local[2] execution are
included, while Spark startup is excluded.

## Large 10M-row fixture comparison

To avoid drawing conclusions only from the 8-row feature fixture, the same
persistent-client procedure was run five times on the existing
`analytics.cancel_orders` table (10,000,005 rows, 14 files):

| Scenario | TiDB P50/P95 ms | Spark P50/P95 ms | Result |
| --- | ---: | ---: | --- |
| `COUNT(*)` | 50.90 / 52.34 | 160.53 / 171.91 | 10,000,005 |
| `COUNT(*) WHERE id>=9000000` | 193.40 / 201.33 | 249.82 / 256.86 | 1,000,005 |
| `SUM(id) WHERE id>=9000000` | 204.87 / 221.91 | 207.35 / 213.87 | 9,500,049,500,010 |
| ordered `LIMIT 10` after `id>=9000000` | 349.82 / 353.08 | 381.87 / 394.13 | same 10 rows |

These numbers are also local single-node measurements; the larger fixture makes
scan and Parquet overhead more representative but is still not a distributed
throughput benchmark.

## Scan/pruning observations

- TiDB transform equality: 5 candidate files, 4 row groups pruned, 1 file read,
  217 source bytes, 1 output row.
- Spark transform equality: Iceberg `BatchScan` reports 4 skipped data files,
  1 result file, 1 read split, 1 output row; Spark's metric
  `totalDataFileSize=1404` is the selected Parquet file size, not bytes returned
  after row filtering.
- TiDB residual filter: 4 files/row groups read and 1 row group pruned;
  Spark reports 1 skipped file and 4 result files.
- TiDB full read: 5 files, 1,736 source bytes in the connector metrics; Spark
  reports 5 result files, 10 splits, and 6,860 total data-file bytes. The
  difference is due to different metadata/file-size accounting in the fixture
  and should not be treated as a correctness issue.
- Spark `DataFrame.inputFiles()` is empty for Iceberg DataSource V2, so the
  driver uses Iceberg BatchScan SQL metrics (`resultDataFiles`,
  `skippedDataFiles`, `numSplits`, `totalDataFileSize`) where available.
  COUNT(*) is aggregate-pushed down and therefore has no BatchScan node in the
  final plan; it is marked metadata-only/aggregate-pushdown rather than given a
  fabricated file count.

## Result equivalence and schema semantics

The field rename from `customer_id` (field ID 2) to `customer_key` produced the
same hash in both engines. Querying the old name fails in TiDB, proving the
comparison uses the current logical name rather than ordinal fallback.
Snapshot repeat hashes are stable in both engines.

## Failure classification and cancellation scenario

Missing-table failure was measured with seven fresh client calls: TiDB P50/P95
`14.52/15.29 ms`, Spark P50/P95 `27.48/30.04 ms`. TiDB returned the classified
`iceberg table not found` error; Spark returned its native
`TABLE_OR_VIEW_NOT_FOUND` AnalysisException. Both failed without a result.

The existing TiDB release-gate cancellation check remains green: query `2097340`
was interrupted with no partial result. Spark job-group cancellation was also
probed, but a synthetic local range/slow-UDF job completed before cancellation
could interrupt it on this small host; no misleading “Spark cancellation passed”
claim is made. A production Spark cancellation comparison needs a distributed
Spark deployment or a sufficiently large remote fixture to force a measurable
in-flight task.

## Fairness and limitations

1. This is a single-node/local[2] comparison, not a cluster throughput test.
2. The fixture has 5 small Parquet files and 8 rows; absolute milliseconds are
   dominated by client/planner overhead.
3. Spark and TiDB expose different scan metrics, so file/byte numbers are
   reported with their source-specific meaning.
4. The remote fixture exercises numeric transforms and field-ID rename. The
   deterministic Iceberg suite, rather than this small table, covers temporal
   vectors, NULL/NaN/malformed metrics, delete files, and v4 fail-closed cases.
5. No fixed percentage improvement is claimed; the table is a paired
   reproducibility result for this environment.
