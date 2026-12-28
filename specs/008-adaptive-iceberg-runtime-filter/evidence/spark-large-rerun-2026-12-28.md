# Large-data TiDB Lake vs Spark multi-scenario rerun (2026-12-28)

## Setup

- Same pinned Iceberg REST/MinIO snapshot `2937385032606762685`:
  `analytics.cancel_orders_big`, 10,000,005 rows, 14 Parquet files.
- TiKV side: `stress_perf.tikv_10m_orders`, 10,000,000 rows.
- TiDB Lake: `127.0.0.1:24000`, optimized hash join, 8 GiB query quota.
- Spark: local[2], JDBC TiKV source split into 8 ranges, Iceberg 1.5.2 REST + S3FileIO.
- One warm-up plus two timed repetitions per case. Result row counts were checked.
- Raw values: `spark-large-rerun-2026-12-28.json`.

Spark invocation required the local JDBC/Iceberg/AWS jars and `AWS_REGION=us-east-1`:

```bash
JDBC=/home/yoy/.ivy2/cache/com.mysql/mysql-connector-j/jars/mysql-connector-j-8.4.0.jar
ICE=/home/yoy/.ivy2/cache/org.apache.iceberg/iceberg-spark-runtime-3.5_2.12/jars/iceberg-spark-runtime-3.5_2.12-1.5.2.jar
AWS=/home/yoy/.ivy2/cache/org.apache.iceberg/iceberg-aws-bundle/jars/iceberg-aws-bundle-1.5.2.jar
AWS_REGION=us-east-1 PYSPARK_SUBMIT_ARGS="--jars $JDBC,$ICE,$AWS pyspark-shell" \
  python3 tests/release-gate/benchmark_spark_large.py
```

## Results

| Scenario | Result rows | TiDB P50/P95 (ms) | Spark P50/P95 (ms) | Spark/TiDB P50 | TiDB Iceberg work |
|---|---:|---:|---:|---:|---|
| Full 10M join + COUNT | 1 | 12,226.8 / 12,599.5 | 18,343.8 / 18,735.4 | 1.50x | 14/14 files, 720,000,360 B |
| `status<10` + COUNT (1M join rows) | 1 | 7,850.7 / 8,060.4 | 16,775.9 / 16,944.5 | 2.14x | 14/14 files, 720,000,360 B |
| Full join + GROUP BY (1,000 groups) | 1,000 | 12,684.3 / 12,976.1 | 28,033.8 / 28,322.7 | 2.21x | 14/14 files, 720,000,360 B |
| `status<10` + ordered 1M-row result | 1,000,000 | 12,665.6 / 12,833.2 | 24,405.0 / 24,628.8 | 1.93x | 14/14 files, 720,000,360 B |

## Interpretation

- Every result count matched between TiDB and Spark in this rerun.
- These oversized build-side domains exceed the bounded exact-key budget, so TiDB
  safely retained all 14 Iceberg files; the `dynamic_filter` label does not imply
  physical pruning in this low-selectivity/full-range matrix.
- Spark's JDBC + Iceberg path also read all 14 files and does not report a
  runtime filter from the JDBC TiKV side (`RuntimeFilters: []` in the paired
  physical-plan evidence).
- The earlier bounded 10K-key case remains the selective capability comparison:
  TiDB `join_key_collection` reads 1/14 files, while Spark reads 14/14. This
  rerun intentionally stresses the large-domain fallback and large-result paths.

## Limitations

Single-node/local[2] measurements include JDBC and client result-transfer costs;
this is not a distributed-cluster throughput claim. Two timed repetitions are
for regression comparison, not a production percentile.
