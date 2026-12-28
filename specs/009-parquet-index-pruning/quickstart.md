# Quickstart: Production Parquet Index Pruning

This guide validates dictionary, Bloom, and page-index pruning against a
complete-read or row-group-only reference on the same pinned object.

## Prerequisites

- repository checkout at the feature branch/commit;
- Go toolchain and existing TiDB test dependencies;
- deterministic Parquet fixtures with dictionary/Bloom/page-index variants;
- for release acceptance, isolated REST Catalog, MinIO/S3-compatible storage,
  TiKV, and Lake TiDB services.

## Focused validation

```bash
go test ./pkg/external/parquet/... -count=1
go test ./pkg/external/iceberg/... ./pkg/executor/... -run 'External|Iceberg|Parquet' -count=1
python3 specs/009-parquet-index-pruning/evidence/validate.py
```

Expected: equality/IN and range scenarios match complete-read rows, and
indexed scenarios report selected/pruned/uncertain units and remote work.

## Race and lifecycle validation

```bash
go test -race ./pkg/external/parquet/... ./pkg/external/iceberg/... ./pkg/external/scan/...
```

Exercise cancellation, timeout, early close, retries, malformed indexes, and
budget exhaustion. Expected: no leaked readers/permits and no silent partial
result.

## Real Catalog/object-storage gate

Use the repository release-gate harness after rebuilding the changed Lake image:

```bash
tests/release-gate/run.sh e2e
```

Record for each baseline/indexed pair: pinned snapshot, result hash, P50/P95,
remote requests, transferred bytes, selected/pruned/uncertain files/row groups/
pages, cache metrics, fallback reason, and Native-disabled regression status.
The gate passes only when result equivalence is true and all redaction/resource
checks pass. Do not claim a fixed speedup; report measured deltas.
