# Contract: Diagnostics and Metrics

## Required facts

EXPLAIN ANALYZE/runtime stats expose source identity, Snapshot ID, schema fingerprint,
selected/pruned/read files, split count, active and queued work, rows, bytes,
concurrency, retries, cancellation, backpressure/resource-limit events, phase timings
and final state.

A one-split execution must not claim parallel work. Unordered delivery must not be
rendered as an ordering guarantee.

## Redaction

Diagnostics may include stable Catalog/table identity and object names needed for
operations, but never raw credentials, access tokens, signed URLs, authorization
headers, or secret configuration values.

## Failure evidence

A failed/cancelled query reports the classified reason and cleanup state. It must not
publish a successful partial-result metric or hide a post-delivery split failure.
