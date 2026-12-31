# Spec 004 Convergence Report (2026-12-31)

## Scope

This rerun covers the remaining release evidence for
`specs/004-scan-read-path-optimization` at current `main@86dbda3`:
focused/race suites, Native-disabled compatibility, dependency-boundary checks,
Bazel target declarations, rebuilt release image, and the real Catalog/S3 gate.

## Results

- `bash tests/release-gate/p3-focused.sh`: PASS.
- Focused `-tags=intest` external/executor matrix: PASS.
- Focused external race matrix: PASS.
- Lake-disabled session and Native compatibility executor slices: PASS.
- `bash tests/release-gate/check-external-dependencies.sh`: PASS.
- `python3 specs/009-parquet-index-pruning/evidence/validate.py`: PASS.
- All eight P3 Bazel labels are declared and verified by the CI workflow.
- Lake image `tidb4ocean/tidb:scan-read-path-004` was rebuilt from this checkout.
- `tests/release-gate/run.sh e2e`: **8/8 stages passed** on the pinned
  Catalog/S3/TiKV stack, including cancellation without partial output and
  Native physical isolation.
- Before/after P50/P95, result hashes, row-group decisions, and metrics-surface
  limitations are recorded in `evidence/perf-p3-read-path.md`.

## Convergence decision

No new implementation gap was found in the focused or real-environment rerun.
The SQL metrics schema exposes file/row-group counters but not typed remote
request/cache counters; this is recorded as an observability limitation rather
than an invented value. Non-selective LIMIT is intentionally not claimed as a
speedup.

Review context `rcx_yv7e747rhrqqyn` is attached to the feature thread. The
project owner subsequently authorized centralized manual closure; T054/T061 are
closed with the documented metrics limitation retained.
## Manual closure

Under the project owner's explicit instruction in thread message `746115d807e579b93caf11e6b75674ca`, the attached review context and current-main evidence are accepted for the task ledger. T054/T061 are closed; the observability limitation remains documented and is not treated as a fabricated metric.

## P1 observability follow-up (2027-01-01)

The previously unavailable typed page/request/cache fields are now exposed by
`information_schema.tidb_external_scan_metrics`: selected/pruned/uncertain
pages, remote requests/bytes, prefetches, cache hits/misses/evictions, and
metadata worker/threshold values. The existing 2026-12-31 capture remains a
historical `n/a` snapshot from the older image; no values are retroactively
invented for it. Focused executor coverage verifies the new columns and their
source-metric propagation.
