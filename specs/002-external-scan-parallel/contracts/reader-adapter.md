# Contract: Reader Adapter and Pushdown

## Reader input

A reader receives exactly one validated `ScanSplit`, the immutable pinned context,
projection columns, supported predicate pushdown, resource permits and cancellation
context. It must not perform a second Catalog lookup or select a newer Snapshot.

## Pushdown semantics

The adapter may apply file/partition, Parquet row-group statistics, Bloom, dictionary,
page-index, projection and other source-compatible pruning. Pushdown is an optimization:
if conversion is unsupported or fails, the complete residual predicate is evaluated in
TiDB before rows are considered successful.

The reader reports what was pushed down and what remained residual for diagnostics. It
never logs credentials.

## Batch semantics

Returned batches are bounded and tagged with split ID/Snapshot ID. Empty internal reads
must not create a caller-visible infinite zero-row loop. The adapter returns EOF only
after all rows for its split are delivered. A batch is immutable after ownership is
transferred to the controller.

## Error semantics

Errors are classified as transient, permanent, authorization, schema mismatch,
Snapshot mismatch, cancellation or resource limit. Only transient errors before the
first delivery are retryable. Reader `Close` is required after every open attempt,
including cancellation and terminal failure.
