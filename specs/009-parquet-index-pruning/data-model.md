# Data Model: Production Parquet Index Pruning

## IndexMetadataSet

Metadata available for one Parquet column chunk after validation.

| Field | Type | Constraints |
|---|---|---|
| `column_ordinal` | integer | Non-negative physical column ordinal in the pinned schema. |
| `dictionary` | optional typed values | Only values decoded with the column's physical/logical type; absence is unknown. |
| `bloom` | optional membership adapter | Must validate header, hash strategy, size, and object range before use. |
| `column_pages` | optional ordered page bounds | One entry per page when ColumnIndex is present; unknown pages remain eligible. |
| `offset_pages` | optional ordered page locations | Locations must be non-negative, ordered, non-overlapping, and within object size. |
| `source` | enum | `footer`, `dictionary`, `bloom`, `page_index`, or `unknown`. |
| `validated` | boolean | False metadata cannot produce a prune decision. |

## PageIndexEntry

Normalized metadata for one data page.

| Field | Type | Constraints |
|---|---|---|
| `page_ordinal` | integer | Starts at zero and is stable within a column chunk. |
| `first_row` | integer | Non-negative and monotonic across pages. |
| `compressed_offset` | integer | Non-negative object offset. |
| `compressed_size` | integer | Positive and bounded by object size. |
| `has_min_max` | boolean | False means the page is uncertain, not empty. |
| `min`, `max` | typed scalar | Present only when `has_min_max`; comparable under the pinned type. |
| `null_only` | boolean | Null-only pages remain eligible for `IS NULL` and residual semantics. |

## IndexPruningDecision

A diagnostics-safe decision for one scan unit.

| Field | Type | Constraints |
|---|---|---|
| `source` | enum | `dictionary`, `bloom`, `page_index`, `footer`, `fallback`. |
| `decision` | enum | `selected`, `pruned`, or `uncertain`. |
| `unit_kind` | enum | `file`, `row_group`, `column_chunk`, or `page`. |
| `unit_ordinal` | integer | Local ordinal; never a path or credential. |
| `predicate_kind` | enum | Equality, IN, range, NULL, residual, or unknown. |
| `reason` | redacted string | Stable reason class; no raw SQL or object path. |
| `snapshot_id` | string | Must match the pinned external object context. |
| `schema_fingerprint` | string | Must match the pinned schema. |

## PageReadRange

A remote read selected for one or more eligible pages.

| Field | Type | Constraints |
|---|---|---|
| `offset` | integer | Non-negative object offset. |
| `length` | integer | Positive, bounded, and validated against object size. |
| `row_start`, `row_end` | integer | Inclusive/exclusive row interval tied to OffsetIndex. |
| `column_ordinal` | integer | Must match the selected column chunk. |
| `ownership` | enum | `queued`, `in_flight`, `delivered`, `released`. |
| `snapshot_id` | string | Must remain equal to the statement's pinned snapshot. |

## ScanIndexContext

Statement-scoped context shared by metadata planning and decoding.

- Source identity, schema fingerprint, snapshot ID, manifest list, and
  authorization binding are immutable.
- Predicates are source-neutral and retain the complete SQL residual.
- Index decisions are hints for work elimination only; residual evaluation is
  the result authority.
- Remote requests, bytes, memory, retries, and cancellation use existing query
  and instance budgets.

## State transitions

`discovered → validating → usable | uncertain → selected/pruned → released`.

Any validation, identity, cancellation, or budget failure transitions to
`uncertain` or a classified terminal error; no path returns a partial success.
