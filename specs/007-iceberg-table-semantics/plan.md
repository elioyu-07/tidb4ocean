# Implementation Plan: Iceberg Table Semantics and Metadata-Aware Planning

**Branch**: `007-iceberg-table-semantics` | **Date**: 2026-12-28 | **Spec**: [spec.md](./spec.md)

## Summary

Complete the Iceberg-native metadata path that the existing TiDB for Lake
reader already begins to use. The implementation will retain Iceberg schema and
partition field IDs, preserve the manifest writing partition-spec ID and
Iceberg v1-v3 data-file metrics, evaluate only inclusive partition projections,
and expose normalized row/byte facts through the existing source-neutral planner
and diagnostics seams. Unknown or unsupported metadata remains eligible or
fails closed; it never silently removes rows.

This feature does not create a new reader. It extends the current REST Catalog →
Iceberg metadata → manifest → ScanSplit → Parquet path and reuses the contracts
from specs 003, 005, and 006.

## Technical Context

**Language/Version**: Go 1.25.12

**Primary Dependencies**: Existing Apache Avro v2.27 manifest decoder, Arrow Go
v18 Parquet reader, AWS S3-compatible object-store adapter, TiDB planner,
executor, and external scan contracts. No new third-party dependency is planned.

**Storage**: Iceberg REST Catalog metadata and Avro manifest list/manifests over
S3-compatible object storage; no new local persistence. Statement plans carry
only validated identity/context and bounded facts, never secrets or raw paths in
diagnostics.

**Testing**: Go unit/contract tests, `-tags=intest` planner/executor slices,
`-race` lifecycle tests, deterministic Iceberg metadata fixtures, dependency
boundary checks, and the existing real Catalog/MinIO/TiDB release journey.

**Target Platform**: Linux TiDB server, one physically isolated Lake TiDB
instance for this feature. Native TiDB remains an unchanged compatibility path.

**Project Type**: Database engine / connector and planner integration.

**Performance Goals**: Demonstrate measurable file/byte reduction for at least
one supported partition-transform and one file-metric case against the complete-
read reference. Establish latency and byte thresholds from the measured baseline
rather than inventing a fixed percentage in this plan.

**Constraints**: Iceberg v1-v3 metadata and Avro manifests only; latest valid
snapshot at statement start; inclusive pruning only; no delete application,
time travel, writes, distributed execution, or direct concrete connector imports
from generic planner/executor code. Native behavior must remain unchanged when
Lake Capability is disabled.

**Scale/Scope**: Multiple partition specs in one snapshot, file-level V1
ScanSplits, 10M-row/14-file real fixture compatibility, deterministic fixtures
for field rename/reorder and missing metrics, and bounded metadata planning.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

| Principle | Plan evidence | Status |
|---|---|---|
| I. Specification First | `spec.md` and the human-reviewed requirements checklist exist before this plan. | PASS |
| II. Bounded Vertical Slices | Scope is one Iceberg metadata-aware planning slice; deletes, time travel, writes, and distributed execution are separate features. | PASS |
| III. Contract-First Deep Modules | Contracts for metadata identity, inclusive pruning, normalized metrics, and unsupported formats are produced before implementation tasks. | PASS |
| IV. Test-First and Observable Behavior | Each phase starts with red contract/negative tests and requires result, diagnostics, cancellation, and cleanup evidence. | PASS |
| V. Traceability and Evidence | Tasks will cite FR/SC IDs and record focused plus real-environment commands in evidence files. | PASS |
| VI. Compatibility, Security, and Fail-Closed | Unknown metadata retains work or fails closed; no secrets/paths in diagnostics; Native-disabled path remains unchanged. | PASS |
| VII. Human Quality Gates | Product owner approved proceeding to Plan in the feature thread; checklist records that approval. Plan review and product acceptance remain separate gates. | PASS |

### P0 repair #56 — Constitution v1.1.1 (2026-12-30)

I–III, VII: bounded correction under ADR-0002 and the existing
[human-reviewed requirements](checklists/requirements.md). Owner requested
the reviewed P0 fixes in the architecture thread (1ad9287d9e78b5f28c84aaeeed19d994).
No new product scope, persisted contract or acceptance sign-off.

VI–VIII (A–D): Carry ordered, statement-local field identity from the pinned schema through
the provider to each split. Validate each flat Parquet footer before using
physical ordinals. Project by field ID; missing optional columns without a
default become NULL. Reject missing required, ambiguous or unsupported mappings
as errors, never EOF. Remap safe pruning; retain work if uncertain. Test real
Parquet with reordered and mixed files, name reuse, projected filters,
incomplete identity and Hybrid output. No native engine change.
Keep one TiDB plan, residual checks, ownership and cancellation. No new
optimization, runtime filter, wait or format logic in shared operators.
Rollback must withhold affected queries rather than restore unsafe behavior.

IV–V, VIII: red/green boundary tests, native baseline vs fork off/on (plans,
errors, rows, affected rows, Catalog activity), local Lake and Hybrid SQL
comparisons including fallback, failure and mock provider, focused race
and dependency checks. Real deployment, performance/resource tolerances
and human product acceptance remain separate; not claiming release readiness.

## Existing-Feature Boundaries

- **Spec 003** remains the owner of generic pushdown negotiation, residual
  evaluation, Parquet row-group/page/dictionary/Bloom algorithms, and scan
  diagnostics. This feature supplies Iceberg-native inputs to those seams.
- **Spec 005** remains the owner of join method selection, join-key collection,
  and mixed columnar execution. This feature supplies normalized Iceberg row/
  byte facts and provenance; it does not redesign join costing.
- **Spec 006** remains the owner of runtime scopes, batch ownership, connector
  boundaries, and dependency guards. This feature carries the existing pinned
  context and lifecycle contracts forward.

## Phase 0 — Baseline and Research (complete before implementation)

1. Preserve the current focused external/planner/executor test baseline and the
   existing real Catalog/S3/TiKV release evidence.
2. Use the official Iceberg format specification to freeze v1-v3 semantics for
   partition specs, transforms, field IDs, manifest metrics, and delete/content
   classification. The findings are in `research.md`.
3. Record the current gaps as explicit acceptance tests: missing partition-spec
   IDs, string-keyed metrics, incomplete transform semantics, absent metric
   provenance, and delete manifests that are detected but not applied.

**Exit evidence**: `research.md`, baseline commands/results, and no production
code changes attributed to this phase.

## Phase 1 — Contract and Data-Model Foundation

1. Define the connector-neutral metadata facts and Iceberg-specific adapter
   models in `data-model.md` and `contracts/`.
2. Add red tests for field-ID bindings, multiple partition specs, transform
   parameters, metric unknown states, inclusive projection, unsupported content,
   and snapshot/schema identity validation.
3. Decide the compatibility encoding for `partition-spec-id` and manifest
   metadata on V1 `ScanTask`/`ScanSplit` without breaking existing splits; a
   versioned optional field is preferred over silently changing existing IDs.
4. Define stable error classes for unsupported v4/root-manifest content,
   delete semantics, invalid field IDs, malformed metrics, and context mismatch.

**Exit evidence**: contract tests demonstrate the expected failures before
implementation and green after only the minimal model/validation code lands.

## Phase 2 — Iceberg Schema, Partition Specs, and Inclusive Projection

1. Extend REST table metadata to retain format version, all schema field IDs,
   partition specs, partition field IDs/names/transforms, default/current spec
   identifiers, and snapshot-to-spec metadata needed by manifest planning.
2. Implement a field-ID binding layer that maps Iceberg source IDs to current
   logical columns and never falls back to ordinal-only matching.
3. Implement inclusive projection for identity, truncate, bucket, and
   year/month/day/hour transforms where types and parameters are validated.
   Unknown transforms, void transforms, missing specs, and ambiguous values
   retain files as uncertain.
4. Preserve the writing partition-spec ID on each manifest/task so one snapshot
   containing multiple partition specs is planned with the correct transform.
5. Keep the full SQL predicate as residual TiDB work whenever the projection is
   partial or uncertain.

**Exit evidence**: deterministic transform matrix, renamed/reordered field
cases, negative metadata cases, and result-equivalence tests.

## Phase 3 — Manifest Metrics and Planner Facts

1. Extend Avro manifest decoding to retain content type, spec ID, file format,
   record count, file size, value/null/NaN counts, and lower/upper bounds as
   field-ID keyed, type-aware optional metrics.
2. Decode Iceberg single-value bounds defensively; malformed or unavailable
   metrics become explicit unknown values, not zeroes.
3. Build a source-neutral statistics envelope containing estimated rows,
   estimated bytes, metric provenance, freshness/pinned identity, and unknown
   reasons. Keep raw object paths and credentials out of the envelope and
   diagnostics.
4. Feed the envelope through the existing external statistics/planner-policy
   seam so generic planner code can consume rows/bytes without importing
   `pkg/external/iceberg` or `pkg/external/parquet`.
5. Render metric provenance and pruning counts in EXPLAIN/runtime diagnostics;
   do not claim a metric or pruning operation that was not actually used.

**Exit evidence**: planner tests with known/unknown metrics, EXPLAIN assertions,
conservative fallback tests, and dependency-boundary guard pass.

## Phase 4 — Unsupported Semantics and Lifecycle Safety

1. Detect active position/equality delete content and unsupported v4/root-manifest
   forms before returning rows. Return stable classified errors rather than
   silently scanning only data files.
2. Validate every decision against Catalog identity, schema fingerprint,
   snapshot, manifest list, and writing partition-spec ID.
3. Reuse existing cancellation, retry, backpressure, early-close, batch
   ownership, and Lake-disabled behavior; add race tests where metadata planning
   and reader cancellation overlap.
4. Verify diagnostics redaction for field IDs, metric provenance, and fallback
   reasons; no endpoint, warehouse, signed URL, credential, or raw SQL may
   appear.

**Exit evidence**: negative/fault/race suite, native-disabled suite, and no-
partial-results assertions.

## Phase 5 — Real Acceptance and Convergence

1. Add deterministic fixtures for at least two partition specs in one snapshot,
   field rename/reorder, identity/truncate/bucket/date transforms, known/missing
   metrics, and unsupported delete/v4 content.
2. Run focused external/planner/executor tests, race tests, dependency guard,
   and the existing real REST Catalog + MinIO + Lake TiDB release journey.
3. Compare optimized and complete-read results, selected/pruned/read files,
   rows, bytes, snapshot/schema identity, and failure classification.
4. Run Spec Kit analyze and converge, append only traceable gaps, refresh review
   context, and obtain code review plus product acceptance.

**Exit evidence**: `quickstart.md` commands, acceptance/performance/analyze/
converge evidence, review context, and all SC gates satisfied.

## Project Structure

### Documentation (this feature)

```text
specs/007-iceberg-table-semantics/
├── spec.md
├── research.md
├── plan.md
├── data-model.md
├── quickstart.md
├── checklists/requirements.md
├── contracts/
│   ├── iceberg-metadata.md
│   ├── partition-pruning.md
│   ├── file-metrics.md
│   └── unsupported-metadata.md
└── tasks.md
```

### Source Code (repository root)

```text
pkg/external/iceberg/
├── rest_catalog.go          # v1-v3 table metadata, schemas, partition specs
├── provider.go              # pinned context and source-neutral provider facts
├── manifest_avro.go         # manifest list/entry decoding and metrics
├── partition_spec.go        # partition field IDs and transform semantics
├── partition_projection.go  # inclusive projection and safe decisions
├── metadata_metrics.go     # normalized data-file metrics
└── ..._test.go              # contract, negative, and fixture tests

pkg/external/
├── catalog_context.go       # pinned identity/schema/snapshot facts
├── scan/                    # connector-neutral split and diagnostics contract
└── ...                      # source-neutral statistics/planner seam

pkg/planner/core/
├── external_stats.go        # consume normalized external rows/bytes facts
├── physical_plans.go        # preserve plan-local Iceberg facts if needed
└── ..._test.go              # planner/explain/native-disabled tests

pkg/executor/
└── external_table.go        # pass pinned context/metadata decisions safely

tests/release-gate/
└── ...                      # real Catalog/object-storage acceptance journey
```

**Structure Decision**: Keep Iceberg-specific decoding and transform semantics
inside `pkg/external/iceberg`; expose only source-neutral metrics, decisions, and
pinned context to generic planner/executor code. Extend existing files only when
their ownership remains singular; create the listed files when a new ownership
boundary prevents another monolith.

## Complexity Tracking

No constitution violations are planned. The feature adds a small metadata model
and adapter seam because Iceberg's field-ID/spec/content rules cannot be safely
represented by the current string-keyed `ScanTask` maps. A simpler “keep using
map[string]any” approach was rejected because it cannot distinguish multiple
partition specs or prove inclusive pruning after schema evolution.

## Re-check After Phase 1 Design

- Contract-first: the data model and four contracts are required before any
  production implementation task.
- Source isolation: generic planner/executor continues to consume only external
  interfaces and does not import concrete Iceberg/Parquet packages.
- Fail-closed: unsupported content, invalid IDs, malformed metrics, and
  snapshot/schema mismatch are classified before rows are returned.
- Test-first: each implementation phase has red contract/negative tests and an
  independent acceptance command.
