# Contract: Optional Parquet Index Reader

## Purpose

Read optional dictionary, Bloom, ColumnIndex, and OffsetIndex metadata for a
pinned Parquet object without making generic planner/executor code depend on
Arrow or Parquet implementation types.

## Inputs

- `context.Context` with cancellation and existing remote-request/memory
  budgets;
- immutable object key and object size;
- pinned schema/column ordinal and logical type;
- optional predicate that may be equality, `IN`, range, or NULL;
- `ObjectStore` range-read adapter and bounded retry policy.

## Outputs

- validated `IndexMetadataSet` and zero or more `PageIndexEntry` values;
- a classified `uncertain` result when an optional index is absent or cannot be
  trusted;
- a classified terminal error for cancellation, authorization, object-read,
  or identity mismatch.

## Invariants

1. A positive Bloom result never prunes.
2. Missing or malformed optional metadata never prunes.
3. Returned offsets are ordered, non-overlapping, and within object size.
4. The result is tied to the supplied snapshot and schema identity.
5. The reader releases all temporary buffers and permits on every terminal path.

## Compatibility

The adapter supports the Parquet forms already accepted by the repository's
Arrow reader. Unsupported physical/logical types, encrypted indexes without a
configured decryptor, and incompatible encodings return uncertainty or a
classified fallback; callers must not guess.
