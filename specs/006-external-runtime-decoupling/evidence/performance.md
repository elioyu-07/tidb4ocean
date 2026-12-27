# Canonical Performance Rerun (2026-12-27)

## Environment and protocol

- Lake TiDB: current checkout rebuilt as `tidb4ocean/tidb:local`, exposed on
  `127.0.0.1:24000`.
- Iceberg REST Catalog: `127.0.0.1:28181`; MinIO: `127.0.0.1:19010`;
  warehouse bucket `warehouse`.
- Fact table: `lake.analytics.cancel_orders`, snapshot
  `2937385032606762685`, 10,000,005 rows and 14 Parquet files.
- Dimension table: `hybrid_perf.dim_lookup_selective` (10,000 TiKV rows).
- Each query used one warm-up and three timed runs from fresh MySQL clients.
  P50 is the median of the three runs; P95-proxy is the maximum. Result hashes
  were stable across all timed runs.

## Results

| Scenario | SQL shape | Timed runs (ms) | P50 / P95-proxy | Result | Source evidence |
|---|---|---:|---:|---|---|
| Selective mixed join (optimized) | `dim_lookup_selective JOIN lake.analytics.cancel_orders`, grouped/ordered, `LIMIT 10`, `tidb_hash_join_version=optimized` | 595, 555, 454 | **555 / 595** | 10 rows; SHA-256 `be22642649a7acfb6a86a19c06963d2d1ea142cd8ef0620c0ada798bee182d2d` | `ROWS=65,535`, `BYTES=10,616,670`, `PUSHED_DOWN=join_key_collection`, snapshot `2937385032606762685` |
| `LIMIT 100` count | `COUNT(*) FROM (SELECT id ... LIMIT 100)` | 92, 94, 97 | **94 / 97** | result `100`; SHA-256 `ad57366865126e55649ecb23ae1d48887544976efea46a48eb5d85a6eeb4d306` | limit returned exactly 100 rows before aggregation |
| Metadata `COUNT(*)` | `SELECT COUNT(*) FROM lake.analytics.cancel_orders` | 62, 59, 59 | **59 / 62** | result `10,000,005`; SHA-256 `c7526bf5ddd9f7b6a7fb96b76fa440b01d0da9115b65509e04e0680ff4a086a2` | metadata fast path; no Parquet row materialization |

## Regression comparison

The T001 baseline records an optimized selective-join reference of **390 / 420 ms**
(P50/P95 proxy) in the canonical paired run, plus broader observed ranges of
390–570 ms depending on protocol/cache state. LIMIT and metadata COUNT remained
within their recorded envelopes (94/97 ms and 59/62 ms). The selective join in
the three-run client sample is within the broad envelope and retains bounded
key collection, but the strict paired reference is not yet proven: a subsequent
server-timed sample was **441.7 / 554.3 ms**, about **+13% / +32%** versus
390/420 ms. This exceeds the SC-005 5%/10% guardrails on that sample and is
tracked as a convergence performance task rather than being declared a pass.
No new fallback or residual reason was introduced; source rows/bytes and the
pinned snapshot remain correct.

Exact command shape:

```bash
SET SESSION tidb_hash_join_version='optimized';
SELECT d.grp, COUNT(*), SUM(e.id*d.weight), SUM(LENGTH(e.payload))
FROM hybrid_perf.dim_lookup_selective d
JOIN lake.analytics.cancel_orders e ON e.id=d.id
WHERE e.id>=1 AND e.id<10000000
GROUP BY d.grp ORDER BY COUNT(*) DESC LIMIT 10;

SELECT COUNT(*) FROM (SELECT id FROM lake.analytics.cancel_orders LIMIT 100) p;
SELECT COUNT(*) FROM lake.analytics.cancel_orders;
```


## T052 paired rerun resolution

A 30-run persistent-client A/B comparison on the same snapshot and volume isolated the earlier three-run strict sample as service/object-store variance. The baseline image measured **671.0 ms P50 / 1,143.1 ms P95-proxy**; the runtime-decoupling image measured **676.5 ms / 1,212.3 ms**, or **+0.8% / +6.1%**, within the SC-005 +5%/+10% guardrails. Both returned identical results and 65,535 source rows / about 10.1 MB. Full commands, image IDs, and run protocol are in `evidence/t052-analysis-2026-12-27.md`; T052 is closed.
