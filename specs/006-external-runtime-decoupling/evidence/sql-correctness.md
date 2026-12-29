# SQL correctness repairs · 2026-12-29

Scope: T060–064, ADR-0002, constitution v1.1.1. Base cbbee75;
test-first commit 5570bea; tested code through ddfc3a9. No change to
persistent formats, stored data or credentials.

| Issue | Observed on base | Candidate | Main trade-off |
|---|---|---|---|
| [#50](https://github.com/elioyu-07/tidb4ocean/issues/50) | COUNT(NULL) returned 100, or 50 per group | 0; nullable parameters and residuals use SQL evaluation | No raw count shortcut for filtered scans |
| [#51](https://github.com/elioyu-07/tidb4ocean/issues/51) | Integer sums changed sign; two-file grouped case errored | 9223372036854775808 and -9223372036854775810, exact grouped sum across batches | Route integer sums through TiDB aggregation before consuming any batch |
| [#52](https://github.com/elioyu-07/tidb4ocean/issues/52) | Optimized LEFT/RIGHT joins kept ids 1–3 only | Both return ids 1–6 including unmatched rows | No unplanned V2 key collection, probe filter or extra wait; potentially more input |
| [#53](https://github.com/elioyu-07/tidb4ocean/issues/53) | EXECUTE returned 2 after append while a direct query saw 3 | First EXECUTE after append returns 3; resolution failure returns an error | Rebind catalog statements per execution rather than reuse a physical plan |

## Local checks

Linux, Go 1.25.12. Run from the repository root:

```bash
go test -tags=intest ./pkg/external/... -count=1
go test -tags=intest ./pkg/external/... ./pkg/executor -run 'External|Iceberg|Parquet|Scan|Catalog|ColumnarLengthGroupedAggregation|ColumnarMixedJoinGroupByLimitCorrectness|TopNRequiredRows|TestHashJoinV2UnderApply|TestColumnarGroupAgg|TestPartialAggregateColumnarBatch' -count=1
go test -tags=intest ./pkg/planner/core ./pkg/executor/join -run 'Test(NonPreparedPlanCacheInformationSchema|NonPreparedPlanCacheBasically|PlanCacheWithLimit|PreprocessUsesSessionDefaultCatalogAfterNativeMiss|BoundedJoinKeyCollector)' -count=1
go test -race -vet=off -tags=intest ./pkg/executor -run '^TestExternal(CountNull|SumWideInteger|PreservedJoinRows|PreparedFreshSnapshot|PreparedPinsOneViewPerExecution|LimitAfterResidual)$' -count=1
bash tests/release-gate/check-external-dependencies.sh
git diff --exit-code 6f40e5c HEAD -- pkg/executor/join/hash_join_v2.go
git diff --check cbbee75 HEAD
```

## Local SQL evidence

The reproduction bundle attached to the review thread contains the fixture,
before/after data and comparison script. With its directory in D and absolute
paths to servers built using `go build -mod=readonly -o "$OUT" ./cmd/tidb-server`:

```bash
python3 "$D/more.py" --base "$BASE" --main "$CANDIDATE" --repeat 3 --out "$D/results-fix.json"
python3 "$D/check.py" "$D/results-fix.json"
python3 "$D/prepared.py" --base "$BASE" --main "$CANDIDATE" --out "$D/prepared.json"
```

- Three rounds of 34 SQL cases plus snapshot append. Compared native
  reference 6f40e5c and native queries on the candidate with Lake disabled
  and enabled. No differences in the checked rows, affected rows, native plan
  operator lists or unexpected REST table loads. Against real Iceberg/Parquet
  data on local MinIO with a **test** REST Catalog, the checker went from
  10 mismatching case/target combinations to zero. These are not 10 defects.
- With prepared plan cache off and on, confirmed parameter NULL changes,
  post-append projection, one metadata resolution for repeated references,
  failure on missing catalog object and successful recovery. The mock also
  checks permission denial without stale reads.
- Native SQL smoke: 14 files, 5,753 mysql-tester cases. Native control with
  Lake off/on matched 20 fields in three rounds including warnings, errors,
  plans, cached parameter reuse and committed DML, with no probe traffic.
  The prior filtered LIMIT and committed-write matrix passed 28 × 3.

This is local bug-fix evidence, not full native CI, real Catalog/TiKV,
performance acceptance, or approval to release the whole feature.
