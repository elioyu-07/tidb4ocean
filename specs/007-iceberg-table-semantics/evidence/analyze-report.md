# Spec Kit Analyze Report: Iceberg Table Semantics and Metadata-Aware Planning

**Date:** 2026-12-28  
**Phase:** Final implementation/evidence analysis (T044)  
**Status:** Findings resolved. Product acceptance was the T045 human gate at
the time of this report and was subsequently closed by the manual-closure
addendum in `evidence/converge-report.md` on 2026-12-31.

## Inputs checked

- `spec.md`, `plan.md`, `data-model.md`, `research.md`;
- all four contracts under `contracts/`;
- `quickstart.md`, `tasks.md`, and the requirements checklist;
- implementation changes under `pkg/external`, `pkg/external/iceberg`, and
  planner/executor integration points;
- deterministic evidence (`foundation`, `us1`, `us2`, `us3`, `acceptance`) and
  the real journey in `evidence/performance.md`.

The prerequisite script completed successfully:

```text
bash .specify/scripts/bash/check-prerequisites.sh --require-spec --require-tasks --include-tasks
FEATURE_DIR: .../specs/007-iceberg-table-semantics
research.md, data-model.md, contracts/, quickstart.md, tasks.md: present
```

## Traceability findings

| Requirement | Owning implementation/tests | Evidence | Result |
| --- | --- | --- | --- |
| FR-001/FR-002 | metadata model, schema context, manifest task identity | `foundation.md`, `us1-partition.md`, `performance.md` | resolved |
| FR-003/FR-007 | partition transforms and inclusive projection | `partition_projection_test.go`, `us1-partition.md`, `performance.md` | resolved |
| FR-004/FR-005/FR-008 | normalized metrics + source-neutral planner stats | `metadata_metrics_test.go`, planner tests, `us2-metrics.md` | resolved |
| FR-006/FR-009 | pinned identity and redacted EXPLAIN/diagnostics | planner/executor tests, `us2-metrics.md`, `us3-safety.md` | resolved |
| FR-010/FR-014 | delete/content/version validation | unsupported metadata tests, `us3-safety.md` | resolved |
| FR-011/FR-012 | existing cancellation, close, and Native-disabled paths | executor/race suites, `us3-safety.md`, `performance.md` | resolved |
| FR-013 | deterministic, race, dependency, and real release gates | `acceptance.md`, `performance.md` | resolved |

All FR-001–FR-014 identifiers occur in `tasks.md` and at least one owning
artifact. All SC-001–SC-009 identifiers have deterministic or real evidence;
SC-008 additionally requires the review and product-acceptance actions tracked
by T045.

## Safety and boundary findings

1. Iceberg-specific decoding and transform semantics remain under
   `pkg/external/iceberg`; generic planner/executor files consume only
   `ExternalPlannerStats` and pinned context. The dependency-boundary script
   passes.
2. Unknown transforms/metrics retain work or trigger conservative planner
   fallback. Invalid identity, duplicate live files, active deletes, v4/root
   content, and malformed metadata fail closed before a batch.
3. EXPLAIN/metrics carry snapshot, schema fingerprint, selected/pruned/read
   units, rows/bytes and fallback facts without endpoints, credentials, signed
   URLs, or raw object paths.
4. The real Lake/Native stack was rebuilt from `tidb4ocean/tidb:iceberg-007`;
   the Native instance does not resolve the external table.

## Evidence consistency finding

The real operator fixture now has two writing partition specs and a field-ID
rename in one table history. It uses numeric Iceberg types because those are
the types currently accepted by the production reader. Temporal transform
vectors, NULL/NaN bounds, malformed metrics, and unsupported delete/v4 forms
remain covered by deterministic contract tests; the real evidence explicitly
does not claim a remote delete/v4 fixture. This is consistent with the
specification's fail-closed/out-of-scope rules and is recorded in
`evidence/performance.md` rather than hidden.

## Automated checks

```text
go test ./pkg/external/... -count=1                                  PASS
go test -tags=intest ./pkg/planner/core ./pkg/executor <focused>      PASS
go test -race -tags=intest ./pkg/external/... <feature regex>         PASS
bash tests/release-gate/check-external-dependencies.sh               PASS
git diff --check                                                     PASS
tests/release-gate/run.sh e2e (tiocean-full, feature007 fixture)      PASS
```

One broad planner regex still reports the pre-existing
`TestExternalJoinSafetyFilterGatePreservesHintsAndNativePlans` baseline
failure; it is excluded from the feature-focused command and is not changed by
this feature. No new finding remains unresolved in the Spec Kit artifacts.
