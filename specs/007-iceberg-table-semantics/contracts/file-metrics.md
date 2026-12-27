# Contract: Iceberg Data-File Metrics and Planner Facts

## Purpose

Normalize Iceberg manifest metrics into source-neutral planner and diagnostics
facts without treating missing metadata as zero or exposing sensitive values.

## Inputs

Per live data file:

- record count and file size;
- value/null/NaN count maps keyed by field ID;
- lower/upper bound maps keyed by field ID;
- manifest/manifest-list provenance;
- pinned snapshot, schema fingerprint, and writing partition spec ID.

## Output envelope

The adapter emits `ExternalPlannerStats` with optional rows/bytes, selected and
pruned file counts, metric provenance, and stable unknown reasons. It may also
emit `IcebergMetadataDecision` records for file-bound proofs.

## Rules

1. Non-negative known counts and sizes are accepted; negative/overflowed values
   are classified invalid.
2. A missing metric remains unknown. Unknown rows/bytes force conservative
   planner behavior and must be visible as an unknown reason.
3. Bounds are decoded with the Iceberg field type. Invalid bytes are not guessed
   or coerced to a different type.
4. Planner stats are immutable planning facts. Runtime rows/bytes counters may
   add observations but cannot rewrite metric provenance.
5. Generic planner code consumes only the source-neutral envelope and existing
   policy interfaces. It must not import Iceberg/Parquet packages.
6. EXPLAIN may expose row/byte estimates, selected/pruned counts, provenance,
   and unknown reasons; it must not expose object paths, URLs, credentials,
   signed requests, or raw SQL.

## Planner compatibility

Known row count and file bytes can improve external scan cost and mixed-join
method selection. Missing NDV, row width, or stale freshness remains unknown and
continues to use the conservative policy from spec 005. This contract does not
change join-key limits or join algorithms.
