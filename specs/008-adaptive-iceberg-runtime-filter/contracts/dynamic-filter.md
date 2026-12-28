# Contract: Source-Neutral Adaptive Dynamic Filter

## Purpose

Define the contract between a build-side Join key collector, an external scan
reader, and the Iceberg connector. This contract follows Trino Dynamic Filtering
semantics while keeping the representation source-neutral.

## Request

A request contains:

- one `PinnedSnapshotIdentity`;
- source column binding and Join key type;
- collection mode (`pre_partitioned` or `post_partitioned`);
- `DynamicFilterBudget`;
- a stream or bounded batch of build-side key values;
- a cancellation context and readiness deadline.

The producer must deduplicate values, track NULLs separately, and stop exact
collection when either distinct-count or serialized-size limit is crossed.

## State transitions

1. `CollectExact`: collect sorted/deduplicated values under both exact limits.
2. `CollectRange`: on the first exact-limit crossing, discard/stop growing the
   exact payload and collect min/max values subject to range row/count limits.
3. `Ready`: publish one immutable exact or range domain with pinned identity.
4. `Fallback`: publish a classified reason and no restrictive candidate filter
   when type, identity, statistics, usefulness, resource, or timeout checks fail.

A connector must not receive an unbounded exact list. A range may be compacted
only by merging adjacent/overlapping ranges into a superset.

## Connector negotiation

The connector advertises independently whether it can apply a domain during:

- **split enumeration**: prune manifest/partition/data-file candidates before
  creating scan splits;
- **row-group read**: apply the same candidate domain to Parquet row-group
  statistics after a file is selected.

The response records accepted stages separately. If a stage is unsupported, the
connector retains candidate work and records a fallback/unsupported reason; it
must not claim pruning that did not occur.

## Safety and residual semantics

- The request and response must validate the same snapshot/schema/spec identity.
- Missing, malformed, contradictory, or unsupported Iceberg statistics retain a
  candidate unit.
- Min/max ranges and summaries are candidate filters only; the exact Join
  predicate remains the residual authority.
- NULL build keys are excluded from equality candidate domains according to SQL
  inner-join semantics.
- A false positive may cause extra reads; a false negative is prohibited.
- Delete content, unsupported format/version, or identity mismatch fails closed
  before a partial result is delivered.

## Readiness and cancellation

The scan may wait for a dynamic filter only up to `wait_timeout`. If the filter
is incomplete at the deadline, it proceeds conservatively. A filter arriving
later may be applied only to not-started splits. Cancellation terminates
collection, split enumeration, and reader work and releases all owned buffers,
permits and requests.

## Diagnostics

The implementation must expose representation, collection mode, threshold
transition, completion/timeout, collection duration, candidate/processed/skipped
splits and row groups, rows/bytes read, and fallback reason. It must never expose
raw values, credentials, signed URLs, SQL text or object-store secrets.

## Compatibility

Existing exact `join_key_collection` requests remain valid through an adapter to
`Exact` domains. Connectors without adaptive-domain support continue to receive
the current exact request or full-scan fallback. Native TiDB and Lake-disabled
paths are unchanged.
