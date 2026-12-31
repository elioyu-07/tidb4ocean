# Spec Kit Converge Report (2026-12-27)

## Finding

| ID | Gap type | Severity | Source | Evidence | Remaining work |
|---|---|---|---|---|---|
| F1 | resolved | HIGH | SC-005 | Initial strict three-run sample was +13%/+32% against the T001 reference. | T052 30-run persistent-client A/B isolated service/object-store variance; runtime decoupling is +0.8% P50/+6.1% P95-proxy, within guardrails. |

The real Catalog/S3/TiKV journey, runtime isolation, lifecycle, redaction,
dependency, and native-disabled requirements are implemented and evidenced.
Converge appended only T052 under Phase 8; no other missing or contradictory
requirements were found. At the time of this historical report, product
acceptance was the only remaining gate for the strict SC-005 decision; that
gate was subsequently closed by the manual-closure addendum below.

## Post-PR #57/#63 convergence update (2026-12-30)

The 12-27 convergence record is historical. Candidate
`ac62e923219ae52b9372fb6654b54fc25ed6d8a9` adds the Lake-off persisted-table
visibility regression, shared Catalog metadata-cache wiring, and REFRESH cache
invalidation; focused parser/executor/session/external/race/dependency checks
pass. T065–T067 and T046–T048 are now evidenced and checked off, including the
checked-in mixed-file/reused-field SQL+Hybrid comparison.

Historical note (superseded by the closure addendum below): this update did not
declare release readiness while the current-main real Catalog/S3/TiKV journey
and human product acceptance were still outstanding. SHOW CREATE remains
supported for Catalog-table metadata display.

## Current-main release rerun and manual closure (2026-12-31)

From the current checkout (`main@c4307b8`), the rebuilt Lake stack reran
`tests/release-gate/run.sh e2e` with the Catalog-qualified 8-stage journey; all
8/8 stages passed, including classified failures, cancellation without a
partial result, and Native physical isolation. Focused parser/executor/session
checks and the dependency-boundary check remain green in the existing evidence.

The project owner explicitly authorized centralized manual closure in thread
message `746115d807e579b93caf11e6b75674ca`; the current-main release and
product-acceptance gate are therefore closed in the task ledger.
