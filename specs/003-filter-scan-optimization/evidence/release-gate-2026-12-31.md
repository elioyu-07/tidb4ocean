# 003 Filter/Scan Optimization — convergence evidence (2026-12-31)

## Scope and environment

- Lake TiDB: `127.0.0.1:24000` (Lake Capability enabled)
- Native TiDB: `127.0.0.1:24001` (physically isolated)
- Iceberg REST Catalog: `127.0.0.1:28181`
- MinIO S3: `127.0.0.1:19010`
- Pinned table: `lake.analytics.cancel_orders`
- Pinned Snapshot: `2937385032606762685`
- Lake image rebuilt from this checkout as `tidb4ocean/tidb:filter-scan-003`
  before the final gate and matrix runs.

The release stack was already running from the checked-in compose topology.
No credentials, signed URLs, or endpoint secrets were written to this file.

## Focused and compatibility gates

The following commands exited zero:

```text
GOMAXPROCS=4 go test -tags=intest -p 2 ./pkg/external/... ./pkg/executor \
  -run 'External|Iceberg|Parquet|Scan|Catalog|Pushdown|Prun' -count=1
GOMAXPROCS=4 go test -race -p 2 ./pkg/external/... \
  -run 'Test.*(Pushdown|Prun|Scan|External|Catalog)' -count=1
GOMAXPROCS=4 go test -tags=intest -p 2 ./pkg/session \
  -run 'Test(LakeDisabled.*ExternalSystemTables|ExternalCatalogSystemTableRoundTrip)' -count=1
bash tests/release-gate/check-external-dependencies.sh
python3 specs/009-parquet-index-pruning/evidence/validate.py
```

The untagged executor package is intentionally not used as the acceptance
command: this repository requires `-tags=intest` for executor integration
tests.

## Catalog/S3 release journey

`tests/release-gate/run.sh e2e` completed all eight stages with Catalog-native
registration, discovery, projection/filter/LIMIT/COUNT, hybrid query, EXPLAIN,
scan metrics, snapshot repeat, classified failures, cancellation, and Native
physical-isolation checks.

Observed results:

- Catalog discovery returned rows from `analytics.cancel_orders`.
- `COUNT(*)` returned `10,000,005`; the `id >= 50,000` predicate returned
  `9,950,005`.
- EXPLAIN reported the pinned Catalog, Snapshot, schema fingerprint and
  external source identity.
- Metrics for `id >= 1,500,000` reported `14` selected files, `14` read files,
  `14` selected row groups and `1` pruned row group, with final state
  `succeeded`.
- Missing Catalog/namespace/provider failures were classified by
  `check-failures.sh`.
- Cancellation interrupted the long-running external query without returning a
  partial result.
- The external table was not visible from the Native TiDB instance.

## Complete-read versus optimized matrix

The matrix used one warm-up and three timed executions per case. Complete-read
uses an unsupported `abs(id)` predicate so the full candidate set is retained;
optimized uses the equivalent simple predicate. Result hashes are identical in
each pair.

| case | complete-read P50/P95 (ms) | optimized P50/P95 (ms) | complete-read work | optimized work |
| --- | ---: | ---: | --- | --- |
| equality hit | 7,244.868 / 8,225.158 | 135.372 / 136.159 | 14 files, 14 read, 0 selected/pruned RG | 14 files, 1 read, 1 selected/14 pruned RG |
| selective range | 7,583.892 / 8,661.179 | 6,133.214 / 7,277.271 | 14 files, 14 read, 0 selected/pruned RG | 14 files, 14 read, 14 selected/1 pruned RG |
| LIMIT 100 | 230.310 / 246.107 | 234.724 / 243.134 | complete-read result hash | optimized result hash |

The runtime `BYTES` field is recorded by the current metrics surface as
transferred/materialized bytes and does not always distinguish complete-read
from row-group work on this fixture. The stronger work-reduction signal is the
selected/read file and row-group counters; the existing MinIO range-read matrix
in `perf-p3-real-s3-expanded.md` records byte/request deltas (for example,
`id=4242`: `33→6` requests and `1,177,296→124,802` bytes).

## Bazel/CI entry points

The focused CI workflow now covers the 003 path and verifies stable Bazel
labels:

- `//pkg/external/scan:p3_capability_suite`
- `//pkg/external/scan:p3_diagnostics_suite`
- `//pkg/external/scan:p3_race_suite`
- `//pkg/external/scan:p3_scan_contract_suite`
- `//pkg/executor:p3_executor_contract_suite`

The workflow runs the corresponding `go test` focused and race matrices because
the current checkout does not provide a local Bazel binary. Bazel execution is
therefore CI-owned; target declarations and CI verification are present.

## Convergence result

- P0 correctness, residual evaluation, lifecycle cleanup, Native compatibility,
  real Catalog/S3 journey, performance matrix, and CI target wiring are covered.
- Avro manifest planning now resolves field-ID keyed partition/file-bound maps
  through the pinned schema instead of relying on stale names or ordinals.
- Parquet row-group predicates now remap logical Iceberg ordinals through each
  file footer's field IDs; missing/duplicate IDs conservatively fall back to a
  complete read instead of pruning the wrong physical column.
- Final closure: the former human code-review/product-acceptance gate was
  closed by the project owner's centralized manual-closure instruction in
  thread message `746115d807e579b93caf11e6b75674ca` on 2026-12-31. The
  implementation and current-main release evidence above are accepted; this
  report has no remaining implementation gate.
