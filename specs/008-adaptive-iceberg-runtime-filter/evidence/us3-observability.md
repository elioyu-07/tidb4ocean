# US3 Observability Evidence (2026-12-28)

Dynamic diagnostics now expose representation, collection mode, transition and
fallback reason, collection counters, completion/timeout, split and row-group
stage acceptance, candidate/processed/skipped units, rows/bytes and pinned
snapshot ID. `Redacted()` hashes residual SQL and never includes raw keys,
credentials, signed URLs, object paths, or SQL text. EXPLAIN renders only the
safe representation/mode/stage/fallback facts through the source-neutral seam.

Snapshot/schema/partition-spec fields are carried by `PinnedSnapshotContext`,
`ScanSplit`, and `ExternalObjectContext`; split validation rejects rollover or
cross-schema/spec reuse before a reader opens.
