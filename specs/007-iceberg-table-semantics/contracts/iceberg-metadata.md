# Contract: Iceberg Metadata Identity and Version Boundary

## Purpose

Define the minimum Iceberg metadata required before TiDB may plan an external
scan. The contract is adapter-facing; generic planner/executor code consumes
only the pinned context and source-neutral facts.

## Input

- REST Catalog table metadata and the metadata JSON referenced by the Catalog.
- Iceberg format version 1, 2, or 3.
- Current schema, all partition specs referenced by the current snapshot, and
  current snapshot/manifest-list identity.
- Avro manifest-list and manifest records for that snapshot.

## Output

A validated immutable metadata view containing:

- Catalog identity, schema ID/fingerprint, and snapshot ID;
- field-ID keyed schema bindings;
- partition specs keyed by `spec_id` and transform parameters;
- manifest tasks carrying the writing `partition_spec_id`, schema/content type,
  live entry status, and normalized optional metrics;
- stable source-neutral planner stats and redacted metadata decisions.

## Required validation

1. Format version is 1, 2, or 3; v4/root-manifest/content-file forms return
   `unsupported_iceberg_format_version` or `unsupported_manifest_content`.
2. Current schema and every referenced source field ID resolve uniquely.
3. Every manifest task has a valid snapshot ID and writing partition spec ID.
4. Only live data entries are executable; delete content is rejected by the
   unsupported-semantics contract before rows are returned.
5. Metric keys are field IDs; values are decoded according to the bound Iceberg
   type. Missing metrics are unknown, not zero.
6. Duplicate live data-file identity, invalid counts, overflow, and malformed
   bounds return a classified metadata error.

## Snapshot and refresh

The metadata view is statement-scoped. A Catalog refresh after planning may be
used by a later statement but cannot replace this view or any split's snapshot,
schema, manifest-list, or partition-spec identity.

## Compatibility

Existing V1 `ExternalObjectContext` and `ScanSplit` callers remain valid. New
spec/metrics fields are versioned or optional; a missing field is rejected when
it is required to prove a pruning decision, and otherwise yields an uncertain
fallback. No concrete Iceberg package may be imported by generic planner or
executor production files.
