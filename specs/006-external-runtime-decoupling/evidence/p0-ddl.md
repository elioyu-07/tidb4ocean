# P0-1 DDL/DML Catalog write isolation

Owner authorization: architecture thread 1ad9287d9e78b5f28c84aaeeed19d994 (2026-12-30).

The SQL preprocessor rejects every Catalog-qualified mutation target before Catalog materialization/name shortening. This covers DDL, DML, multi-target, temporary and prepared statements; INSERT INTO native SELECT ... FROM catalog.namespace.table remains a read-source path. Native namesake data and Catalog resolver request counts remain unchanged.

## Red/green evidence

- Red reproduction: pkg/executor/external_table_test.go TestExternalReadOnlyCatalogTargets.
- Green: go test -tags=intest ./pkg/executor -run '^TestExternalReadOnlyCatalogTargets$' -count=1 (pass).
- Focused suite: go test -tags=intest ./pkg/executor -run External|Iceberg|Parquet|Scan|Catalog|ColumnarLengthGroupedAggregation|ColumnarMixedJoinGroupByLimitCorrectness|TopNRequiredRows -count=1 (pass).
- Local matrix: identity.py repeated 3 times; all six write operations return read-only and preserve native rows/schema and Lake row count.

## Convergence rerun (2026-12-30)

Candidate commit: `ac62e923219ae52b9372fb6654b54fc25ed6d8a9` (parent
`53b538a510c202daeb42281d394c15c5480dbfa3`). The following commands were run
against the candidate and passed:

```bash
go test -tags=intest ./pkg/executor -run '^TestExternalReadOnlyCatalogTargets$' -count=1
go test -tags=intest ./pkg/executor -run 'External|Catalog|Iceberg|Parquet|Scan|Refresh' -count=1
```

The regression covers ALTER/TRUNCATE/DROP/RENAME, INSERT/REPLACE/UPDATE/DELETE,
multi-target and temporary targets, prepared mutation, preservation of a
same-named native table, and `INSERT INTO native SELECT external` as a permitted
read-source path. Product acceptance and the real release journey remain open.
