# External Runtime Decoupling Baseline (2026-12-27)

## Scope

Baseline is the current `origin/main` checkout before runtime/batch boundary
refactoring. The behavioral reference is the pinned 10M-row Iceberg snapshot and
the existing Catalog/S3/TiKV release journey.

## Existing focused gate

```bash
go test -tags=intest ./pkg/planner/core ./pkg/executor \
  -run 'Test(HashJoinHintPlanEquivalence|MixedJoin|NativeJoin|ExternalTableReaderExec|Columnar|MockExternalTable|SelectMemoryAwareHashJoins|FilterUnsafeExternalIndexJoinCandidates|FilterStaleExternalIndexJoinCandidates)' \
  -count=1
```

Observed before this feature: PASS for planner and executor focused slices.

## Performance reference

- Selective TiKV + Iceberg join: external work about 65,535 rows / 10.1 MB on
  the optimized key-collection path; P50 about 0.39–0.57 s depending on the
  controlled comparison protocol.
- `COUNT(*)` metadata path: P50 about 50–63 ms on the recorded snapshot.
- LIMIT 100/1000 count paths: P50 about 80–95 ms.

The canonical comparison and snapshot details remain in
`specs/005-join-plan-optimization/evidence/perf-join-plan.md` and
`perf-spark-full-matrix-2026-12-27.md`.

## Compatibility reference

- Lake Capability disabled: native planner/executor behavior remains unchanged.
- Catalog-native plans pin one snapshot/schema context per statement.
- Unsupported pushdown and stale/unknown external cost fail closed to ordinary
  SQL execution.
- Existing process-level provider, connector, profile, and diagnostic registries
  are still used by compatibility tests and are the migration surface for this
  feature.

## Known repository baseline debt

The previous feature acceptance records unrelated planner golden, vector-index
DDL environment, slow-log, and context-cancel failures. Those are not attributed
to this refactor unless a focused regression reproduces them in the changed path.
