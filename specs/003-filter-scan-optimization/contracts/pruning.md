# Contract: Metadata Pruning

## Decision rules

- Partition and file/row-group metadata may prune a unit only when the proof is
  sound for the pinned schema and Snapshot.
- Min/max, dictionary, Bloom, and page-index metadata are optimizations; absence
  or uncertainty retains the unit and relies on residual filtering.
- A pruned unit must not be opened or counted as read. A retained uncertain unit
  is eligible for normal reading and must be counted separately.
- Empty pruning returns an empty successful result with zero data-file reads.

## Validation

Each decision carries a stable unit ID, pinned Snapshot/schema binding,
metadata source, predicate fingerprint, and classified reason. Stale or
incompatible metadata cannot be used to exclude rows.

## Resource ownership

Pruning and metadata reads consume the same bounded remote-request, memory, and
queue permits as normal scan work. Cancellation, errors, and early close release
permits exactly once.

## Compatibility

The contract is single-TiDB and reuses V1 `ScanSplit`/`PinnedSnapshotContext`
ownership. P4 distributed workers may execute the same decisions only after this
P3 contract is accepted; this contract does not assign work to workers.
