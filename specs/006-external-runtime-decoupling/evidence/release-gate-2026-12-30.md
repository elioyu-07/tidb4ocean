# Current-candidate real-environment rerun (2026-12-30)

Candidate `0f142a5eb14241deb1f11f9294511f33f08a0b69` was built as a local
`tidb-server` binary and run in an isolated Unistore container connected to the
existing real Iceberg REST Catalog and MinIO warehouse. The warehouse table was
`analytics.cancel_orders` (10,000,005 rows, snapshot
`2937385032606762685`).

## Passed stages

- `CREATE EXTERNAL CATALOG` registration and Catalog discovery;
- projection/filter, `LIMIT 100`, metadata `COUNT(*)`, and EXPLAIN source/snapshot
  identity;
- Native/External JOIN against a native dimension table;
- restart of the candidate container followed by the same row count/snapshot;
- independent Native TiDB instance did not expose the external table.

## Blocking discrepancy

`REFRESH EXTERNAL CATALOG lake` returns parser error 1064 from the real server
connection (`line 7 near "REFRESH EXTERNAL CATALOG lake"`). The same statement
passes `pkg/parser` and the in-process testkit executor test, so this is an
unresolved production server-entry discrepancy. The release gate is therefore
**not declared green** until the discrepancy is reproduced/fixed and rerun.

Cancellation/transient-failure stages were not reclassified as passes in this
rerun. Product acceptance remains separate.
