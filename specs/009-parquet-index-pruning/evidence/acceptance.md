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
