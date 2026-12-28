# Tens-of-millions hybrid workload comparison (2026-12-28)

## Data scale

Created a new TiKV table `stress_perf.tikv_10m_orders` with **10,000,000
rows** (`id` 0–9,999,999; status `id % 100`; indexes on `(status,id)` and
`(join_group,id)`). The Iceberg side is registered under
`analytics.cancel_orders_big` and contains **10,000,005 rows / 14 Parquet
files** from the real REST Catalog + MinIO snapshot
`2937385032606762685`. Both sides therefore have at least ten million rows and
an exact 10M-key overlap.

The stress queries used TiDB Lake (`24000`, optimized hash join, 8 GiB query
quota) and Spark 3.5.3 + Iceberg 1.5.2 (`local[2]`, JDBC TiKV source partitioned
into eight JDBC ranges). Each engine had one warm-up and two timed repetitions;
times include query/JDBC result transfer but exclude Spark startup.

## Results

| Scenario | Intermediate join rows | Result rows | TiDB P50/P95 | Spark P50/P95 | TiDB Iceberg scan | Spark Iceberg scan |
|---|---:|---:|---:|---:|---|---|
| Full 10M × 10M join + `COUNT(*)` | 10,000,000 | 1 | **12.63s / 13.27s** | 20.69s / 22.40s | 14/14 files, 10,000,005 rows, 686.6 MiB | BatchScan all 14 files; no runtime filter |
| `status<10` (10% TiKV) + `COUNT(*)` | 1,000,000 | 1 | **7.72s / 7.74s** | 9.66s / 10.07s | 14/14 files, 10,000,005 rows, 686.6 MiB | BatchScan all 14 files; no runtime filter |
| Full join + `GROUP BY join_group` | 10,000,000 | 1,000 groups | **10.99s / 11.40s** | 30.58s / 31.86s | 14/14 files | BatchScan all 14 files |
| `status<10` + ordered 1M-row result | 1,000,000 | **1,000,000** | **13.04s / 13.13s** | 16.20s / 16.21s | 14/14 files | BatchScan all 14 files |

The large-result case streamed one million joined rows from each engine (not
just a count), proving a genuinely large result set. The grouped case processed
10 million join rows and reduced them to 1,000 output groups.

## Runtime-filter and scan observations

- These 10M-key cases exceed the connector's bounded 50,000-key collection
  limit. TiDB therefore did not use `join_key_collection`; `EXPLAIN ANALYZE`
  reports `selected_files=14`, `read_files=14`, `pruned_files=0` for
  `cancel_orders_big`.
- The filtered 1M-key case still exceeds the bounded collection limit, so it
  also conservatively scans all 14 Iceberg files. This is expected safety
  behavior, not a missed false-negative pruning opportunity.
- Spark's JDBC + Iceberg physical plan has
  `BatchScan ... RuntimeFilters: []`; all 14 data files are returned to the
  scan for both full and filtered joins. No dynamic filtering from the JDBC
  TiKV side is claimed.
- The earlier 10K-key case remains the bounded-runtime-filter comparison: it
  uses TiDB `join_key_collection` and reads 1/14 files. This stress run shows
  the opposite, intentionally oversized case and its fallback cost.

## Correctness and resource notes

- TiDB counts: full join = 10,000,000; `status<10` join = 1,000,000.
- Group-by returned exactly 1,000 groups.
- The large-result query returned exactly 1,000,000 rows per engine.
- TiDB's full-scan external task reports 14 splits, 686.6 MiB read, and
  `state:succeeded`; no cancellation or partial-result behavior was observed.
- Spark JDBC reads are partitioned over eight ranges to avoid a single JDBC
  partition serializing all 10M TiKV rows.

## Limits and interpretation

This is a single-node stress comparison, not a distributed-cluster benchmark.
Absolute latency includes JDBC transfer and local[2] Spark scheduling. The
Iceberg alias table shares the real `cancel_orders` snapshot/data files rather
than duplicating object bytes; it is a separate Catalog table name over the same
10M-row metadata for repeatable comparisons. The stress workload deliberately
exercises the safe fallback path for oversized join-key collections.

Raw measurements and drivers are in `spark-large-workloads.json`,
`tests/release-gate/benchmark_hybrid_large.py`, and
`tests/release-gate/benchmark_spark_large.py`.
