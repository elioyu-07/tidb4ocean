# Acceptance Evidence: Production Parquet Index Pruning

This table is filled during implementation and the real Catalog/object-storage
release gate. Every indexed run must have an equivalent complete-read or
row-group-only reference on the same pinned snapshot.

| Scenario | Mode | Warmups | Repetitions | P50 ms | P95 ms | Remote requests | Bytes | Selected pages | Pruned pages | Uncertain pages | Rows | Result equivalent | Error/fallback |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| equality dictionary miss | reference |  |  |  |  |  |  |  |  |  |  |  |  |
| equality dictionary miss | indexed |  |  |  |  |  |  |  |  |  |  |  |  |
| equality Bloom miss | reference |  |  |  |  |  |  |  |  |  |  |  |  |
| equality Bloom miss | indexed |  |  |  |  |  |  |  |  |  |  |  |  |
| selective range page index | reference |  |  |  |  |  |  |  |  |  |  |  |  |
| selective range page index | indexed |  |  |  |  |  |  |  |  |  |  |  |  |
| absent/malformed index | indexed |  |  |  |  |  |  |  |  |  |  |  |  |
| cancellation/early close | indexed |  |  |  |  |  |  |  |  |  |  |  |  |

## Local focused validation (2026-12-28)

- `go test ./pkg/external/... -count=1`: PASS.
- `go test -race ./pkg/external/...`: PASS.
- Executor focused run was attempted; the repository's existing `--tags=intest`
  guard blocked `pkg/executor` without the required tag, unrelated to this
  feature's external-package tests.
- Real Catalog/S3 measurements and indexed fixture result hashes remain pending
  until the release image and object-store stack are available.

## Deterministic real-index fixture (2026-12-28)

- Fixture: `pkg/external/parquet/testdata/indexed_dictionary_bloom_page_index.parquet`.
- `TestLoadIndexMetadataReadsRealDictionaryBloomAndPageIndexFixture`: PASS;
  dictionary values, Bloom filter, ColumnIndex, and OffsetIndex were decoded.
- `TestArrowDecoderDecodePageRangesUsesRealFixture`: PASS; selected rows 0..9
  matched the complete decoder result.
- `go test -race ./pkg/external/...`: PASS after the fixture integration.

- `TestReaderUsesDictionaryMissBeforeDecode`: PASS; sparse fixture values
  `{0,100}` with predicate `50` was pruned before decode and returned EOF with
  `PrunedFiles=1`.

- Fixture: `pkg/external/parquet/testdata/indexed_multi_page.parquet` (100,000
  deterministic int64 rows, dictionary encoding, 128-byte data pages, Snappy,
  ColumnIndex and OffsetIndex written by PyArrow 26.0.1).
- `TestMultiPageFixtureSelectionAndDecodeAvoidsDisjointBounds`: PASS; selecting
  equality `5` retained only pages whose bounds could contain the value and
  decoded rows remained below the disjoint `100..109` range.
- `indexed_multi_page_v2.parquet` and `TestLoadIndexMetadataReadsDataPageV2Fixture`:
  PASS; Data Page V2 ColumnIndex/OffsetIndex normalization and selection were
  validated with the same disjoint-range fixture.

## Decoder equivalence and ownership regression (2026-12-30)

- `TestArrowDecoderPageRangesMatchCompleteReadForSparsePages`: PASS; sparse
  page-range rows equal the complete-read reference.
- `TestReaderFallbackProjectionResidualFilterAndLimit`: PASS; a predicate on
  an unprojected column with no page index falls back to row-group decoding,
  applies the residual filter, and returns the requested matching LIMIT rows.
  The test caught and fixed an unsafe decoder-side LIMIT pushdown that could
  return EOF after filtering the first unqualified candidate rows.
- `TestArrowDecoderShortPageRangeResponseFailsClosed`: PASS; a truncated remote
  range returns `io.ErrUnexpectedEOF` rather than partial rows.
- `TestArrowDecoderReleasesPageRangeOwnershipOnSuccess`: PASS; selected ranges
  transition to terminal `released` ownership on success and failure, and a
  released range cannot be reused.

## Lifecycle and compatibility regression (2026-12-30)

- `TestPageManagerCancellationStopsInFlightRead`: PASS; an in-flight remote
  range read exits on context cancellation and `PageManager.Close` drains the
  manager without a stuck goroutine.
- `TestParallelControllerCancellationCoversPlanningAdmissionOpenReadDeliveryAndRemoteRequest`:
  PASS across all cancellation phases.
- `TestParallelControllerRetriesTransientUntilExhausted`: PASS; retries are
  bounded, no batch is delivered after exhaustion, and reader permits return to
  zero. `TestParallelControllerRecordsBackpressureWhenReaderBudgetIsContended`
  and `TestParallelControllerDoesNotRetryAfterDelivery` also pass.
- `TestReaderLimitDoesNotOpenLaterFiles`,
  `TestReaderCloseReleasesUndeliveredTypedBatches`, and
  `TestPruneRowGroupsBoundedReleasesBudgetPermits`: PASS; LIMIT/early-close and
  budget terminal paths release owned work without silent partial delivery.
- Native/snapshot compatibility tests pass:
  `TestLakeDisabledDoesNotInstallExternalSystemTables`,
  `TestLakeDisabledHidesExistingExternalSystemTables`,
  `TestExternalTableReaderExecKeepsPinnedSnapshotWhenProviderChanges`,
  `TestProviderBuildsContextInputFromOnePinnedMetadataLoad`, and
  `TestProviderContextInputRejectsDifferentIdentity`.

## Optimized-read failure-path hardening (2026-12-30)

- `TestReaderFallsBackToRowGroupsAfterPageRangeError`: PASS; a page-range
  decoder error is classified as an optimization fallback, row-group decoding
  still returns rows, and the fallback is visible in scan metrics.
- `TestReaderResidualFilterErrorReleasesDecodedBatches`: PASS; residual
  evaluation failure releases every decoded but undelivered columnar batch.
- `TestArrowDecoderShortPageRangeResponseFailsClosed` and
  `TestArrowDecoderReleasesPageRangeOwnershipOnSuccess`: PASS; short reads do
  not produce partial rows and every selected range reaches terminal released
  ownership, including error paths and reuse rejection.
- `TestPageManagerCancellationStopsInFlightRead`: PASS; remote read
  cancellation exits promptly without leaving an in-flight manager operation.

The corresponding changes release decoded batches on decode/identity/
materialization/residual errors, release rejected or LIMIT-skipped batches after
row filtering, and preserve caller ownership for plain scans that return a
batch successfully.

Focused commands:

```bash
GOMAXPROCS=4 go test -p 2 ./pkg/external/parquet ./pkg/external/scan ./pkg/external/iceberg -count=1
GOMAXPROCS=4 go test -race -p 2 ./pkg/external/parquet ./pkg/external/scan ./pkg/external/iceberg -count=1
GOMAXPROCS=4 go test -tags=intest -p 2 ./pkg/executor -run 'External|Catalog|Iceberg|Parquet|Scan|Refresh|FieldID|TopN|Columnar' -count=1
GOMAXPROCS=4 go test -tags=intest -p 2 ./pkg/session -run 'Test(LakeDisabled.*ExternalSystemTables|ExternalCatalogSystemTableRoundTrip)' -count=1
bash tests/release-gate/check-external-dependencies.sh
```

All commands passed on the P0 safety branch. Real Catalog/S3 performance and
release-gate evidence was subsequently captured in the current-checkout section
below and accepted during the 2026-12-31 manual closure.

- `tests/release-gate/run.sh e2e` (2026-12-28): BLOCKED with exit 7; the
  compose deployment had REST Catalog and TiDB containers but no available
  MinIO/S3 fixture service for that historical run. The current-checkout
  release-gate capture below supersedes this blocked attempt.

## Same-snapshot three-way comparison (2026-12-28)

After rebuilding the Lake binary from this feature `HEAD`, the existing full
stack was restarted against the pinned `analytics.cancel_orders` snapshot
(`2937385032606762685`, 10,000,005 rows). TiDB reference used the prior
`tidb4ocean/tidb:adaptive-filter-v1` image; indexed used the rebuilt
`tidb4ocean/tidb:index-current` image. Both used one warm-up plus three timed
runs. Spark 3.5.3 used the same REST Catalog/MinIO snapshot with five timed
runs. These are local same-host measurements, not an SLA claim.

| Scenario | TiDB reference P50/P95 ms | TiDB indexed P50/P95 ms | Spark P50/P95 ms | Result hash equal | Indexed vs reference |
|---|---:|---:|---:|---|---:|
| equality hit `id=2000004` | 116.0 / 122.0 | 328.6 / 349.1 | 193.9 / 235.8 | yes | 2.83x slower |
| equality miss `id=-1` | 112.3 / 119.2 | 217.4 / 228.8 | 130.1 / 150.8 | yes | 1.94x slower |
| broad range `id>=50000` | 640.0 / 679.9 | 795.0 / 865.7 | 431.7 / 456.1 | yes | 1.24x slower |
| selective range `id>=1500000` | 553.3 / 565.4 | 802.5 / 978.3 | 346.0 / 396.8 | yes | 1.45x slower |
| full `SUM(id)` | 801.4 / 833.0 | 659.9 / 773.2 | 342.2 / 489.9 | yes | 0.82x (faster) |
| projection `SUM(id), id>=50000` | 732.0 / 830.5 | 970.2 / 1210.6 | 352.0 / 378.6 | yes | 1.33x slower |
| `LIMIT 100` count | 119.8 / 124.7 | 195.3 / 221.2 | 184.4 / 198.6 | yes | 1.63x slower |
| residual `(id+0)>=50000` | 838.7 / 962.5 | 910.3 / 1038.0 | 320.0 / 404.2 | yes | 1.09x slower |
| `GROUP BY id%10` | 963.7 / 1010.3 | 1410.4 / 1428.5 | 508.2 / 524.0 | yes | 1.46x slower |

The indexed run is therefore **not a universal performance win on this existing
snapshot**: most cases pay index inspection/adapter overhead, while full SUM
was faster in this sample. Result hashes matched for every case. The current
SQL metrics view exposes row-group/file counters but not typed page-level
counters in this deployment; that observability limitation remains documented,
and no page request/byte attribution is claimed.

## Current checkout release-gate capture (2026-12-31)

The Lake image was rebuilt from the current checkout as
`tidb4ocean/tidb:filter-scan-003` and the existing Catalog/MinIO stack was
restarted against the pinned `analytics.cancel_orders` snapshot
(`2937385032606762685`). The new `tests/release-gate/parquet-index-pruning.sh`
scenario runner performed one warm-up and three timed repetitions per case.
The full `tests/release-gate/run.sh e2e` journey also passed all eight stages
(Catalog discovery, filter/projection/LIMIT/COUNT, hybrid query, EXPLAIN,
metrics, cancellation/failure classification, and Native isolation).
Result hashes matched between each complete-read/indexed pair:

| Scenario | Mode | P50/P95 ms | Result SHA-256 | Files read | Selected/pruned RG | Final state |
|---|---|---:|---|---:|---:|---|
| selective range `id>=1500000` | complete-read | 7704 / 8167 | `85362be4587df6c20f04d0d2e09a48e5f88a6ba59da210d53b2c5705290d42e4` | 14 | 0 / 0 | succeeded |
| selective range `id>=1500000` | indexed | 5960 / 5982 | `85362be4587df6c20f04d0d2e09a48e5f88a6ba59da210d53b2c5705290d42e4` | 14 | 14 / 1 | succeeded |
| equality miss `id=12345678` | complete-read | 5554 / 5611 | `27a786ccae3a8c68f63139a3ad532a119d0d943c3a92d3130e75b1633e510041` | 14 | 0 / 0 | succeeded |
| equality miss `id=12345678` | indexed | 101 / 108 | `27a786ccae3a8c68f63139a3ad532a119d0d943c3a92d3130e75b1633e510041` | 0 | 0 / 15 | succeeded |
| residual `ABS(id)>=50000` | complete-read | 7664 / 7972 | `bc35f1f95b6b51016cb142a39c2b2c596db814e2ea71411127d8bfde1772100f` | 14 | 0 / 0 | succeeded |
| `LIMIT 100`, indexed | indexed | 247 / 249 | `eea8254c7500ba3de996aa8ad6af399183f04e17d4a8102fde539dbc93a90012` | 0 | 0 / 0 | cancelled/early-close |

The deployment exposes file/row-group counters but not typed page request
counters in `tidb_external_scan_metrics`; page-level columns remain `n/a` in
this capture. The indexed equality miss demonstrates an empty-pruning result
with zero data files read, and the LIMIT row records the intentional
cancellation/early-close path rather than a successful full scan.

Commands:

```bash
INDEX_PRUNING_TABLE=lake.analytics.cancel_orders LAKE_TIDB_PORT=24000 \
  tests/release-gate/parquet-index-pruning.sh
python3 specs/009-parquet-index-pruning/evidence/validate.py
```

### Reader-reuse follow-up

Commit `c8bd67c` reuses one Arrow ParquetReader across optional-index loads in a
file. Spot checks after the change measured equality hit 329 ms P50, equality
miss 215 ms P50, and full SUM 614 ms P50; this did not materially change the
selective equality overhead, so the full matrix above remains the conservative
three-way comparison and further profiling is required.
