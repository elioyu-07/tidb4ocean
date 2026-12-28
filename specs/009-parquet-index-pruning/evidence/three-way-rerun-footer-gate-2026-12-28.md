# Three-way rerun after footer-statistics gate (2026-12-28)

This rerun compares the same SQL workload before the optional-index feature,
after the footer-statistics gate, and Spark.

## Protocol

- Iceberg REST + MinIO: the existing local stack (`127.0.0.1:28181` and
  `127.0.0.1:19010`).
- Pinned table: `analytics.cancel_orders`, snapshot
  `2937385032606762685`, 10,000,005 rows across 14 Parquet files.
- TiDB before: `tidb4ocean/tidb:adaptive-filter-v1`.
- TiDB after: `tidb4ocean/tidb:stats-gate2`, built from commit `223015f`.
- Spark: 3.5.3 with Iceberg 1.5.2, vectorized Parquet and filter pushdown.
- Every case used one warm-up and three timed executions. P50 is the median;
  P95 proxy is the maximum of the three samples. These are same-host local
  measurements, not an SLA.
- Every result hash matched across before/after/Spark for the corresponding
  case.

## P50 / P95 proxy (milliseconds)

| Scenario | TiDB before | TiDB after | Spark | After / before |
|---|---:|---:|---:|---:|
| equality hit `id=2000004` | 113.4 / 121.7 | 121.4 / 129.5 | 197.2 / 202.4 | 1.07x |
| equality miss `id=-1` | 112.8 / 123.8 | 120.0 / 120.8 | 114.4 / 127.4 | 1.06x |
| broad range `id>=50000` | 1272.2 / 1294.3 | 1401.2 / 1515.7 | 342.5 / 343.7 | 1.10x |
| selective range `id>=1500000` | 1065.7 / 1131.7 | 1167.4 / 1311.1 | 295.3 / 342.3 | 1.10x |
| full `SUM(id)` | 785.6 / 868.9 | 732.9 / 767.0 | 303.8 / 305.8 | 0.93x |
| projection `SUM(id), id>=50000` | 811.6 / 983.9 | 805.6 / 929.8 | 305.8 / 335.1 | 0.99x |
| `LIMIT 100` count | 201.8 / 214.6 | 161.0 / 166.2 | 146.9 / 152.6 | 0.80x |
| residual `(id+0)>=50000` | 882.6 / 934.7 | 904.4 / 977.1 | 235.1 / 252.2 | 1.02x |
| `GROUP BY id%10` | 1129.6 / 1266.9 | 1445.1 / 1494.9 | 440.6 / 481.0 | 1.28x |

## Interpretation

The gate removes the large fixed regression seen when every row group loaded
all optional indexes, but it does **not** make TiDB universally faster than the
pre-feature path. On this snapshot it is roughly neutral to slightly slower on
most filtered scans, faster on full SUM and LIMIT, and still behind Spark on
wide/range/residual/grouped workloads. Spark remains 1.1–4.1x faster than the
gated TiDB on the latter cases. The next optimization target is therefore the
decoder/materialization path and a byte-aware index admission policy, not
claiming the current index feature as a blanket speedup.
