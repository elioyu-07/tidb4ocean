# US1 Adaptive Iceberg Pruning Evidence (2026-12-28)

## Environment

- Lake TiDB: `127.0.0.1:24000`, image `tidb4ocean/tidb:adaptive-filter-v1`
- Iceberg REST: `127.0.0.1:28181`; MinIO: `127.0.0.1:19010`
- Snapshot: `2937385032606762685`, Iceberg table `analytics.cancel_orders_big`,
  14 Parquet files, 10,000,005 rows.
- All queries used `SET CATALOG=lake` and
  `SET tidb_hash_join_version='optimized'`.

## Matrix

| Case | Build-side keys | Result | Pushdown | Read files | Read rows | Read bytes | Row groups |
|---|---:|---:|---|---:|---:|---:|---|
| Existing exact collection (`hybrid_perf.tikv_large_orders`, `status=1`) | 10,000 | 10,000 | `join_key_collection` | 1/14 | 1,048,576 | 72 MiB | 1 selected / 14 pruned |
| Over-limit contiguous range (`id >= 1000000 AND id < 1100000`) | 100,000 | 100,000 | `dynamic_filter` | 1/14 | 100,000 | 7,200,000 B | 2 selected / 13 pruned |
| Over-limit spread (`status < 10`) | 1,000,000 | 1,000,000 | `dynamic_filter` | 14/14 | 10,000,005 | 720,000,360 B | no effective pruning |

The contiguous over-limit case crossed the 50,000 exact-key budget, switched to
min/max range, and reduced Iceberg bytes from the full 720,000,360 B scan to
7,200,000 B (99.0% reduction) while returning the exact 100,000-row result.
The spread case conservatively retained all files because its range spans the
whole table; it is a no-benefit case, not a false-negative pruning case.

## Timing proxy

After one warm-up, three host-side client samples (connection/client overhead
included) were:

| Case | Samples (s) | P50 proxy |
|---|---|---:|
| Exact 10K | 0.69, 0.64, 0.58 | 0.64 |
| Contiguous range 100K | 0.53, 0.40, 0.39 | 0.40 |
| Spread 1M | 7.15, 7.15, 7.02 | 7.15 |

These are local paired measurements, not a production percentile claim. Result
counts and external scan metrics were checked after each query.

## Safety observations

- Range pruning happened only with file/row-group bounds; unknown bounds are
  retained by `pruneTasksByDynamicFilter`.
- The exact Join predicate remained as residual work (`not(isnull(...))` plus the
  original join condition); the range was only a candidate filter.
- The range payload was bounded to two int64 endpoints; no unbounded `IN` list
  was sent.
- The pinned snapshot/schema identity was carried through negotiation and the
  external scan diagnostic.
