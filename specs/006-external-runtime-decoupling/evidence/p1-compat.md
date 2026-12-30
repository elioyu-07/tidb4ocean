# P1 compatibility and Catalog discovery evidence

Owner authorization: architecture thread b42de76d0bb056fa1775bd2a513d90ec (2026-12-30).
Issues: #58, #59, #60, #61, #62.

## Implemented

- Native catalog is an identifier while explicit CREATE/ALTER/DROP/SET/REFRESH EXTERNAL CATALOG syntax remains available.
- Lake-disabled bootstrap does not create the persistent mysql.tidb_external_catalog table. Existing INFORMATION_SCHEMA virtual scan metrics remain a process-level compatibility surface; external query execution is still capability-gated.
- Iceberg/iceberg-rest CREATE EXTERNAL TABLE is rejected before side effects with a classified error; mock/non-Iceberg transitional tests remain supported.
- SHOW/DESCRIBE/SHOW COLUMNS/SHOW CREATE against Catalog-qualified materialized tables use resolved metadata; REFRESH EXTERNAL CATALOG clears session materializations and validates the descriptor.
- Legacy external INSERT/UPDATE/DELETE targets return ErrExternalTableReadOnly before execution; SELECT and INSERT INTO native SELECT external reads remain valid.

## Validation

- cd pkg/parser && go test . (pass).
- go test -tags=intest ./pkg/executor -run 'External|Catalog|Iceberg|Parquet|Scan' -count=1 (pass).
- Focused tests: native catalog keyword, Lake-off bootstrap, legacy Iceberg rejection, Catalog discovery, refresh invalidation and DML classification (pass).
- go test -tags=intest ./pkg/session -run 'Test(LakeDisabledDoesNotInstallExternalSystemTables|ExternalCatalogSystemTableRoundTrip)' -count=1 (pass).
- go test ./pkg/external/... (pass).
- bash tests/release-gate/check-external-dependencies.sh (PASS).

The pre-existing planner Join assertion and native metadata test failures remain outside these P1 issues and are not claimed fixed.
