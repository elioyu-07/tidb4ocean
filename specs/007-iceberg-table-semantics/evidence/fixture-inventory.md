# Fixture Inventory (2026-12-28)

## Existing deterministic fixtures

- Iceberg OCF manifest list/manifest: `pkg/external/iceberg/testdata/manifest-list.avro`, `manifest.avro`.
- Iceberg metadata JSON: `pkg/external/iceberg/testdata/p3-metadata.json`.
- Parquet row-group metadata: `pkg/external/parquet/testdata/p3-row-groups.json`.
- Real release fixture contract: `tests/release-gate/fixtures/README.md` (the
  real `tiocean-full` warehouse is mounted at acceptance time).

## Gaps for feature 007

- Two live partition specs in one snapshot and manifest `partition-spec-id`.
- Field rename/reorder preserving Iceberg field ID.
- Identity/truncate/bucket/year/month/day/hour transform vectors.
- Known/missing/malformed/overflowed file metrics and field-ID bound bytes.
- Active position/equality delete content and unsupported v4/root-manifest input.
- Complete-read reference hashes for every optimized query.

These gaps are covered by T014–T016, T023–T025, T031, and T040; no fixture is
allowed to claim pruning without an independent complete-read reference.
