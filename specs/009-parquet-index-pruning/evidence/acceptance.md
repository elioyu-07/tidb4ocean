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

- `tests/release-gate/run.sh e2e` (2026-12-28): BLOCKED with exit 7; the
  compose deployment has REST Catalog and TiDB containers but no available
  MinIO/S3 fixture service for this feature's object-store journey. No release
  latency or end-to-end result claim is made from this run.
