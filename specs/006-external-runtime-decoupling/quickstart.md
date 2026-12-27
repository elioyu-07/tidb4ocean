# Quickstart: Validate External Runtime Decoupling

This guide validates the refactor after implementation. It intentionally reuses
existing project fixtures and the real Catalog/S3/TiKV release journey.

## Prerequisites

- Go 1.25.12 and the repository toolchain.
- A clean checkout with the active feature directory set to
  `specs/006-external-runtime-decoupling`.
- For real acceptance: TiDB Lake, TiDB Native/TiKV, Iceberg REST Catalog, and
  S3-compatible storage configured as documented by the existing release gate.
  Do not commit credentials or fixture payloads.

## 1. Contract and lifecycle tests

```bash
go test -tags=intest ./pkg/external ./pkg/external/scan ./pkg/external/iceberg ./pkg/external/parquet -count=1
go test -race -tags=intest ./pkg/external/... -count=1
```

Expected: connector capability, pinned context, batch ownership, cancellation,
retry, early-close, and redacted fallback tests pass.

## 2. Planner/executor compatibility

```bash
go test -tags=intest ./pkg/planner/core ./pkg/executor \
  -run 'Test(HashJoinHintPlanEquivalence|MixedJoin|NativeJoin|ExternalTableReaderExec|Columnar|MockExternalTable|SelectMemoryAwareHashJoins|FilterUnsafeExternalIndexJoinCandidates|FilterStaleExternalIndexJoinCandidates)' \
  -count=1
```

Expected: external policy decisions remain equivalent, Lake-disabled native tests
remain green, and unsupported operations use the documented fallback.

## 3. Isolation and dependency checks

Run the feature's concurrent-session suite with at least four runtime/session
contexts and 100 interleaved statements, then run the repository dependency check:

```bash
go test -race -tags=intest ./pkg/external ./pkg/planner/core ./pkg/executor \
  -run 'Test(ExternalRuntime|CatalogRuntime|BatchOwnership|ExternalContext|MixedJoin)' \
  -count=1

# The implementation's dependency check must fail if generic planner/executor
# imports pkg/external/iceberg or pkg/external/parquet.
./tests/release-gate/check-external-dependencies.sh
```

Expected: zero cross-context provider/authorization/snapshot/diagnostic leaks,
zero duplicate deliveries or double releases, and no concrete connector import
from generic planner/executor packages.

## 4. Performance guardrail

Re-run the existing 10M Iceberg + 10K TiKV benchmark with one warm-up and three
timed runs for selective mixed join, `LIMIT 100`, and metadata `COUNT(*)`.
Compare against the recorded baseline in `specs/005-join-plan-optimization`:

- P50 regression <= 5%;
- P95-proxy regression <= 10%;
- result rows and aggregates exactly equal;
- no new residual/fallback reason for a previously accepted operation.

## 5. Real release journey

Use the existing `run.sh e2e` release gate with the required
`CREATE EXTERNAL CATALOG` / `SET CATALOG` discovery path. Verify catalog
registration, authorization, snapshot stability, projection/filter/LIMIT/COUNT,
hybrid join, EXPLAIN/metrics, restart/worker restoration, transient failure,
cancellation, and no silent partial results.

The gate must report the pinned catalog/snapshot/schema identity and redact
endpoints, warehouse paths, and credentials.
