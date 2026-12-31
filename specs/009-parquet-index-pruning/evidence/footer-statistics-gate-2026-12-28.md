# Footer-statistics index gate follow-up (2026-12-28)

This is a focused follow-up after the first three-way matrix showed that
loading optional indexes for every row group regressed selective equality
queries. The change uses the Parquet footer's row-group min/max/null-count as a
cheap first pass, then loads Dictionary/Bloom/ColumnIndex/OffsetIndex only for
a bounded candidate set (at most four row groups, or at most half of the file).
Predicate columns are the only columns enriched.

## Protocol

- Iceberg REST + MinIO stack at the existing local endpoints.
- Pinned `analytics.cancel_orders` snapshot `2937385032606762685` (10,000,005
  rows, 14 Parquet files).
- Same client, host, SQL, and stack for both images.
- One warm-up followed by five timed executions per case; P50 is the median.
- `index-current2` is the pre-gate implementation; `stats-gate` is the current
  checkout built after the footer-statistics gate change.
- Results are correctness-equivalent; this is a local directional sample, not
  an SLA claim.

| Scenario | Pre-gate P50 (ms) | Footer-gated P50 (ms) | Relative change |
|---|---:|---:|---:|
| equality hit `id=2000004` | 288.1 | 130.5 | 54.7% lower |
| equality miss `id=-1` | 197.2 | 121.8 | 38.2% lower |
| selective range `id>=1500000` | 1159.6 | 1178.0 | 1.6% higher |
| broad range `id>=50000` | 1273.2 | 1336.7 | 5.0% higher |

The gate removes the large fixed cost for equality predicates while keeping
range scans approximately flat in this run. Broad ranges intentionally skip
optional indexes because the footer leaves almost all row groups as candidates;
the runtime diagnostics record this as `optional_index_gate_skipped`.

At the time of this historical capture, the full matrix still needed to be
rerun after the change. The current-checkout matrix and 8-stage release gate
are recorded in `evidence/acceptance.md` and supersede that pending note. No
page-level byte claim is made because the SQL metrics view does not expose
typed page counters in this deployment.
