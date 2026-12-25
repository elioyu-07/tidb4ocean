# Contract: Pushdown and Pruning Diagnostics

## Required facts

EXPLAIN ANALYZE and runtime metrics expose requested/accepted operations,
residual-filter summary, selected/pruned/retained-uncertain units, rows, bytes,
phase timings, fallback counts, classified failures, cancellation, and final
state. Common Catalog identity, schema, and pinned Snapshot remain visible.

## Truthfulness

Diagnostics must distinguish requested work from accepted work and actual reads.
A rejected predicate cannot appear as pushed down; a pruned unit cannot appear as
read; and an empty pruning result must report zero data-file reads.

## Redaction

Never expose credentials, authorization headers, access tokens, signed URLs, raw
secret configuration, or unredacted provider payloads. Predicate fingerprints
and summaries must be sufficient for operations without leaking secrets.

## Failure evidence

Metadata failures, fallback decisions, cancellation, and residual-evaluation
errors are classified and retained after reader close. No successful partial
result or misleading performance metric may be published.
