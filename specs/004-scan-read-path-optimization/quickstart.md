# Quickstart: P3 External Scan Read-Path Optimizations

## Prerequisites

- Go toolchain and repository dependencies available.
- Lake Capability enabled only for External Table tests.
- Deterministic Parquet fixtures and counting ObjectStore tests.
- A physically isolated Lake TiDB, real Catalog, and S3-compatible object store for the release gate.

## Focused checks

```bash
go test ./pkg/external/parquet -run 'Test(Page|Cache|Columnar|Reader)' -count=1
go test ./pkg/external/iceberg ./pkg/external/scan ./pkg/executor -run 'External|Prun|Scan' -count=1
go test -race ./pkg/external/parquet ./pkg/external/scan ./pkg/external/iceberg
```

Expected: exact-range semantics, cache invalidation/isolation, serial/parallel pruning equivalence, columnar/row equivalence, cancellation and cleanup tests pass.

## Deterministic range/cache matrix

Run sequential, sparse, random, LIMIT, repeated-version, version-change, cache-full, and cancellation cases against a counting ObjectStore. Compare optimization disabled/enabled for request count, transferred bytes, phase timing, and result equivalence. See [page-manager.md](contracts/page-manager.md) and [page-cache.md](contracts/page-cache.md).

## Real Catalog/S3 matrix

For each SQL shape below, run baseline and optimized modes with warmups and repeated measurements against one pinned Catalog snapshot:

1. equality hit in one row group;
2. range crossing multiple row groups;
3. full scan with projection;
4. LIMIT 100;
5. residual filter not accepted by the connector;
6. repeated scan of an unchanged object (cache hit);
7. object version change (cache miss/invalidation);
8. metadata failure/cancellation/early close.

Record the fields required by [acceptance.md](contracts/acceptance.md) in `evidence/perf-p3-read-path.md`. Do not claim a fixed speedup; report P50/P95, requests, bytes, cache metrics, pruning counts, and result equivalence.

## Native compatibility

Run the same Native regression suite with Lake Capability disabled and verify plans, results, and resource behavior are unchanged.
