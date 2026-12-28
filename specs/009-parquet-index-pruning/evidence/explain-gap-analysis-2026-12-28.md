# EXPLAIN ANALYZE gap analysis (2026-12-28)

The three-way rerun showed that the footer gate removed the previous fixed
index-loading regression but did not make broad scans or aggregation faster.
`EXPLAIN ANALYZE` explains why: the before/after TiDB plans are effectively the
same, and the gated path does not reduce page reads on this snapshot.

## TiDB source work (before and after)

For `id >= 50000`, both images report the same external work:

```
IcebergTableFullScan
  rows: 9,950,005
  bytes: 683.2 MB
  selected_files: 14, read_files: 14
  selected_row_groups: 15, pruned_row_groups: 0
  selected_pages: 0, pruned_pages: 0
```

For `id >= 1500000`, both images again report the same work:

```
rows: 8,500,005, bytes: 583.6 MB
selected_files: 14, read_files: 14
selected_row_groups: 14, pruned_row_groups: 1
selected_pages: 0, pruned_pages: 0
```

For equality hit `id = 2000004`, both images read one row group and only 72
bytes (`selected_row_groups=1`, `pruned_row_groups=14`, `selected_pages=0`).
The new path therefore performs optional-index inspection without lowering the
data bytes in this snapshot; its equality latency is slightly higher (about
7%) than the already-effective footer row-group path.

The SQL operator tree is also unchanged before/after: `IcebergTableFullScan →
TableReader → Selection → Projection → HashAgg` (with extra Sort/Projection
operators for GROUP BY). The feature changes connector metadata work, not the
planner's physical operator choice.

## Why Spark is faster on broad/grouped scans

Spark's formatted plan is:

```
BatchScan lake.analytics.cancel_orders [filters=id >= 50000]
  -> Filter
  -> Project (id % 10)
  -> HashAggregate (partial)
  -> Exchange
  -> HashAggregate (final)
```

The TiDB GROUP BY plan has the same logical stages but additionally materializes
multiple row-oriented projections, casts `id` to `decimal(20,0)` for `SUM`, and
keeps a `firstrow(id)` aggregate value before sorting. Spark's Parquet
`BatchScan` uses the vectorized column reader and performs columnar partial
aggregation before the exchange. Thus both engines can read a similar amount of
source data, but TiDB pays more per-row decode/materialization and decimal
aggregation cost.

## Consequence

The next performance work should not add more index types blindly. It should:

1. make page-index files present/useful on the production snapshot (or expose
   why `selected_pages=0`),
2. add a byte-aware admission policy for page-index loading, and
3. reduce the TiDB row materialization/decimal aggregation gap (or add a
   columnar scan-to-aggregation path).
