# Data Model: Bounded Parallel External Scan

## ScanSplit

A connector-neutral, retryable unit of external scan work.

| Field | Type | Rule |
|---|---|---|
| `contract_version` | integer | Supported version; unknown versions fail closed. |
| `split_id` | string | Stable, deterministic and unique within the pinned statement. |
| `source_identity` | Catalog identity | Catalog UUID/name, namespace path and table; no endpoint/secret. |
| `virtual_object_id` | integer | Must match the pinned external object. |
| `schema_fingerprint` | string | Must match the statement context before open. |
| `snapshot_id` | string/int | Must equal the statement's Pinned Snapshot. |
| `manifest_list` | string | Snapshot-bound manifest reference. |
| `range` | typed `SplitRange` | V1 uses `file`; contract also defines `row_group` and `byte_range`. |
| `authorization_ref` | named reference | Identifies server-side credential/authorization profile; never raw secret. |
| `result_owner` | token | Idempotency/at-most-once ownership token for delivery. |

### SplitRange variants

- `file`: canonical object URI/key plus optional file size/format.
- `row_group`: file identity plus row-group ordinal and row span.
- `byte_range`: file identity plus validated inclusive/exclusive byte offsets.

V1 validates and executes only `file`; it rejects a future range kind rather than
silently treating it as a whole file.

## PinnedSnapshotContext

Immutable statement-level context shared by all splits: Catalog identity, virtual object
ID, schema ID/fingerprint, metadata location, Snapshot ID, manifest list, provider type,
credential reference and authorization binding. It is created once at planning and is
not refreshed by workers.

## ScanController

Query-local owner of scheduling and terminal state.

| State | Meaning |
|---|---|
| `planned` | Splits validated; no reader opened. |
| `running` | Workers may own permits and deliver batches. |
| `draining` | Cancellation/error/EOF prevents new work; existing readers close. |
| `succeeded` | All splits completed and all batches delivered. |
| `failed` | Classified error recorded; no success result may be returned. |
| `cancelled` | Context cancellation/timeout recorded; no partial success. |

Allowed transitions: `planned → running`; `running → draining`; `draining → succeeded`
only when every split completed successfully; `running/draining → failed` on terminal
error; `running/draining → cancelled` on cancellation. Terminal states are immutable.

## ExternalBatch

A bounded batch produced by one split. It carries rows/columnar data, split ID,
Snapshot ID and memory-accounting size. The controller marks ownership before delivery
and releases the queue/memory permit after the consumer acknowledges or consumes it.
No batch may be delivered from an unvalidated split.

## ResourceBudget

Two-level budget:

- Query budget: max active readers, queued batches, bytes in flight, remote requests,
  and scan deadline.
- Lake-instance budget: aggregate hard caps for the same dimensions across Lake
  queries.

Admission uses the smaller available capacity. Every acquire has context cancellation;
every release is deferred and idempotent. A budget exhaustion event is observable and
must apply backpressure rather than unbounded buffering.

## SplitAttempt

Per-split lifecycle record: attempt number, state (`pending`, `opening`, `reading`,
`delivered`, `complete`, `retryable_error`, `terminal_error`), rows/bytes, first-batch
flag, retry count and classified error. Retry is legal only before `first_batch_delivered`
is true. After delivery, any read error transitions the controller to `failed`.

## ScanDiagnostic

Redacted common facts: source identity, Snapshot, selected/read/pruned files, split
count, active/queued work, rows, bytes, concurrency, retries, cancellation, backpressure
and resource-limit events, phase timings and final state. It excludes credentials,
object-store authorization headers and raw secret values.
