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

## REFRESH parser discrepancy — fixed in d093a34

The production-only parser failure was reproduced across the real server
connection and traced to `REFRESH` being declared as an unreserved/identifier
candidate. The grammar now classifies `REFRESH` as a reserved statement token,
and the generated parser/keyword tables were regenerated in commit `d093a34`.
The parser package regression passes:

```bash
(cd pkg/parser && go test . -count=1)  # PASS
```

A fresh `tidb-server` built from `d093a34` was started against the same Unistore
volume and real REST Catalog/MinIO stack. `REFRESH EXTERNAL CATALOG lake` now
reaches execution and returns the expected semantic error (`external catalog
not found: lake`) instead of parser error 1064, proving the server-entry path is
fixed. A configured-catalog REFRESH and the remaining release-gate stages still
need to be rerun before declaring the gate green.

Cancellation/transient-failure stages were not reclassified as passes in this
rerun. Product acceptance remains separate.
