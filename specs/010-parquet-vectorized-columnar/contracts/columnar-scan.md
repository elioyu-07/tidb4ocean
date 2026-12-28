# Columnar Scan Contract

This contract extends the existing `external.ExternalBatch`/
`external.BatchEnvelope` seam. It is source-neutral; Parquet/Arrow details stay
behind the Parquet adapter.

## Delivery

```text
Decode(ctx, key, footer, projection) -> []ExternalBatch, error
```

Each returned batch MUST contain exactly one payload (`Rows` or `Columnar`), a
pinned snapshot identity, a schema fingerprint and byte accounting. A
`Columnar` payload prefers source-neutral typed primitive vectors; a Datum row
view is created only by the explicit materialization adapter. The decoder
MUST preserve source row order and MUST NOT return rows from a different object
version.

## Columnar consumer

```text
NextColumnar(ctx) -> *ColumnarBatch, error
```

- `io.EOF` means all prior batches were fully delivered.
- `context.Canceled`/deadline errors stop further delivery and release the
  current batch.
- A consumer that needs rows calls the one explicit materialization adapter;
  materialization is idempotent before release.
- `Release` is idempotent and invalidates all owned vector buffers.

## Batch filter

```text
Filter(batch, predicate, budget) -> (filteredBatch, SelectionStats, error)
```

The filter MUST retain NULL and SQL three-valued logic semantics, preserve order,
and return an unchanged/uncertain batch when the predicate is unsupported. A
selected typed batch may compact vectors without materializing rejected rows. It
MUST release discarded buffers and honor cancellation between batches.

## Late materialization

```text
BuildReadPlan(schema, predicate, projection, indexes, budget) -> ReadPlan
Read(plan) -> ColumnarBatch
```

The plan MAY read eager filter columns first and delayed columns only for
selected rows. If page/index metadata is absent, malformed or too expensive,
the plan MUST retain the rows and use a safe complete/batch read. Read plans are
bound to one pinned snapshot and cannot be reused across snapshots.

## Batch aggregation

```text
PartialAggregate(batch, aggregateSpec) -> BatchAggregateState, error
MergeAggregate(states...) -> result, error
```

Initial supported operations are COUNT, SUM and simple GROUP BY. Unsupported
types, Decimal overflow, delete-file ambiguity or expression semantics MUST
return a classified fallback signal rather than a partial result. Merge MUST
reject mismatched snapshot/schema/aggregate identities.

## Diagnostics

Every accepted batch mode MUST publish redacted counts for batch rows, selected
columns, materialized rows, page/range work, aggregate work, memory/remote
budgets and fallback reasons. Diagnostics are advisory and never replace result
validation.
