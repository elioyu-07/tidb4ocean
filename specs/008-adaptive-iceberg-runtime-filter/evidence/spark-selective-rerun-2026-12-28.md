# Selective hybrid TiDB vs Spark rerun (2026-12-28)

This rerun complements the oversized-domain matrix in
`spark-large-rerun-2026-12-28.md`.

## Workload and method

- TiKV: `hybrid_perf.tikv_large_orders`, 1,000,000 rows, status distribution
  `id % 100`.
- Iceberg: `analytics.cancel_orders`, snapshot `2937385032606762685`,
  10,000,005 rows / 14 files.
- Cases: `status=1` (10K keys), `status<10` (100K), `status<90` (900K).
- One warm-up plus five timed runs. Spark used the same JDBC + Iceberg
  `local[2]` setup and jars documented in the large rerun.
- Raw values: `spark-selective-rerun-2026-12-28.json`.

## Results

| Case | Result | TiDB optimized P50/P95 | Spark P50/P95 | Spark/TiDB P50 | TiDB legacy P50/P95 |
|---|---:|---:|---:|---:|---:|
| `status=1` | 10,000 | 407.8 / 414.3 ms | 2,189.7 / 2,340.7 ms | 5.37x | 1,606.5 / 1,640.7 ms |
| `status<10` | 100,000 | 744.2 / 763.6 ms | 2,520.3 / 2,541.7 ms | 3.39x | 1,985.0 / 2,194.5 ms |
| `status<90` | 900,000 | 3,402.7 / 3,420.1 ms | 6,789.1 / 7,041.5 ms | 1.99x | 4,651.0 / 4,738.2 ms |

All result counts matched between engines. Optimized TiDB was faster than its
legacy path in all three cases and faster than Spark in this local setup.

## Runtime-filter evidence

`EXPLAIN ANALYZE` was rerun for all three TiDB cases. Each reported:

```text
selected_files:14, read_files:1, bytes:72 MB,
selected_row_groups:1, pruned_row_groups:14, state:succeeded
```

The 10K case uses the exact `join_key_collection` path. The 100K and 900K
cases use adaptive `dynamic_filter` range negotiation; their bounded min/max
candidate range is still selective against this snapshot's file/row-group
bounds, so they also read only one file. Spark's paired physical-plan evidence
continues to show `RuntimeFilters: []` and all 14 Iceberg files selected.

These are single-node/local[2] measurements including JDBC/client transfer;
ratios are workload-specific and not production SLA claims.
