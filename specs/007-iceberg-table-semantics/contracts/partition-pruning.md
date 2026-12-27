# Contract: Inclusive Iceberg Partition Projection

## Purpose

Convert a TiDB predicate into a safe partition predicate using the transform
from the partition spec that wrote each manifest.

## Inputs

- Complete SQL predicate and the connector-approved simple conjuncts.
- Pinned schema field bindings.
- One `IcebergPartitionSpec` and one manifest partition tuple.
- Transform parameters and source type.

## Outputs

For every file/task, emit one `IcebergMetadataDecision`:

- `pruned` only when the inclusive projection proves no matching row can exist;
- `selected` when the projected partition may match;
- `retained_uncertain` when a transform, value, field binding, or metric is not
  safe to evaluate.

The complete SQL predicate remains a TiDB residual whenever projection is
partial or uncertain.

## Transform rules

- `identity`: compare the partition value using source SQL NULL semantics.
- `truncate[W]`: apply Iceberg positive-remainder/truncation semantics before
  comparison; negative values and invalid widths are covered by tests.
- `bucket[N]`: use Iceberg's specified Murmur3 x86 32-bit hash, seed zero,
  discarded sign bit, and modulo N; invalid N or unsupported source type is
  uncertain.
- `year`, `month`, `day`, `hour`: project timestamp/date predicates using the
  Iceberg epoch-based result unit and preserve timezone/type boundaries.
- `void`, unknown, or unsupported transforms: never prove exclusion.

## Safety rules

1. The projection must be inclusive: false positives are allowed, false
   negatives are forbidden.
2. A partition value NULL, NaN, missing field, missing spec, or incompatible
   type retains the file unless a separate valid proof excludes it.
3. A projection is valid only when schema fingerprint, snapshot ID, and writing
   spec ID match the pinned context.
4. A pruned decision records field IDs/spec ID and a redacted reason; it never
   records a path, endpoint, credential, or raw SQL expression.
5. Empty eligible-file output is a successful empty scan only after every input
   file has a valid pruning proof.

## Failure behavior

Unknown transform/value → retain and residual-evaluate.

Identity/schema/snapshot/spec mismatch → classified fail-closed error before
rows are returned.
