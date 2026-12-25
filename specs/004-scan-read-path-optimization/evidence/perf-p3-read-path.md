# P3 Read-Path Optimization Evidence

Environment (redacted):
- Catalog/snapshot:
- Object store/version:
- Lake instance:
- Date/commit:

| Scenario | Mode | Warmups | Repetitions | P50 ms | P95 ms | Remote requests | Bytes | Cache hits | Cache misses | Evictions | Selected | Pruned | Uncertain | Rows | Result equivalent | Error/fallback |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| equality hit | baseline |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| equality hit | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| range | baseline |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| range | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| full projection | baseline |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| full projection | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| LIMIT 100 | baseline |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| LIMIT 100 | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| residual filter | baseline |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| residual filter | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| stable repeat | baseline |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| stable repeat | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| version change | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |
| cancellation/close | optimized |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |  |

## Commands and results

- Focused tests: `go test ./pkg/external/... -count=1` (PASS)
- Race tests: `go test -race ./pkg/external/...` (PASS)
- Native regression: blocked pending rebuilt release image; existing executor package has unrelated environment failures when run wholesale
- Real Catalog/S3 command: `tests/release-gate/run.sh e2e` (blocked: MinIO service/fixture unavailable)
- Validator: `python3 specs/004-scan-read-path-optimization/evidence/validate.py` (PASS)

## Notes

Record exact command lines, commit, fixture/object version, and any fallback reason. Do not claim a fixed speedup without measured repetitions.

## Fast-feedback results (2026-12-26)

- `go test ./pkg/external/...`: PASS.
- `go test -race ./pkg/external/...`: PASS.
- Focused Arrow/page-manager/metadata/columnar tests: PASS.
- `python3 evidence/validate.py`: PASS (14 template rows, 17 required columns).
- Real release stack: **BLOCKED** for this run because the existing compose deployment had no running MinIO service/fixture and the changed checkout image was not rebuilt. No production latency claim is made from this run.

### Deterministic page/cache checks

- Stable version `v1` repeated page read: second read served from cache (`CacheHits >= 1`, no additional object range).
- Version token change `v1 -> v2`: old page was not reused; one fresh range was issued and returned current bytes.
- Truncated cache entry: entry was discarded and refetched before delivery.
