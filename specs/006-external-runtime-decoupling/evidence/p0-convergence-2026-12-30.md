# P0 and architecture convergence rerun (2026-12-30)

## Candidate

- Base: `main@53b538a510c202daeb42281d394c15c5480dbfa3`
- Candidate: `ac62e923219ae52b9372fb6654b54fc25ed6d8a9`
- Scope: P0 write-target isolation (#55), field-ID decoder/provider wiring (#56),
  Lake-off persisted system-table visibility, and Catalog metadata-cache refresh
  invalidation.

## Commands and results

```bash
(cd pkg/parser && go test .)                                      # PASS
go test -tags=intest ./pkg/executor \
  -run 'External|Catalog|Iceberg|Parquet|Scan|Refresh' -count=1    # PASS
go test -tags=intest ./pkg/session \
  -run 'Test(LakeDisabled.*ExternalSystemTables|ExternalCatalogSystemTableRoundTrip)' -count=1  # PASS
go test -race ./pkg/external/...                                  # PASS
bash tests/release-gate/check-external-dependencies.sh             # PASS
```

The P0 target test and field-ID decoder tests were also rerun directly:

```bash
go test -tags=intest ./pkg/executor \
  -run '^TestExternalReadOnlyCatalogTargets$' -count=1              # PASS
go test ./pkg/external/parquet \
  -run 'TestArrowDecoder(Maps|Rejects)' -count=1                    # PASS
```

## Code-level corrections in this candidate

- Lake-off InfoSchema filtering now hides a persisted
  `mysql.tidb_external_catalog` table as well as the optional metrics table;
  the regression starts with Lake enabled, then disables it in the same store.
- The server wires one five-minute `CatalogMetadataCache` into each resolver
  adapter from a shared server cache. `REFRESH EXTERNAL CATALOG` invalidates the
  descriptor UUID before clearing session materializations and uses the DDL
  context for cancellation.

## Remaining gates

- T048 is covered by the checked-in
  `pkg/executor/external_field_id_sql_test.go` SQL projection/filter/Hybrid JOIN
  regression, in addition to the decoder-level mixed-layout and same-name/new-ID
  tests.
- Catalog-materialized Iceberg tables continue to support SHOW CREATE for
  metadata inspection. Replayability is not a release-gate requirement because
  the table is owned by the external Catalog rather than local DDL.
- Current-main real Catalog/S3/TiKV release evidence and human product
  acceptance have not been rerun after this candidate.
