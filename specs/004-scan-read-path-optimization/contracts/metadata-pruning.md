# Contract: Bounded Metadata Pruning

## Inputs

A pinned snapshot/schema context, ordered metadata work units, pruning predicates, worker limit, serial threshold, query budget, and cancellation context.

## Outputs

One decision per input unit in original order, with selected/pruned/retained-uncertain/fallback counts and classified errors.

## Rules

1. Inputs below the threshold use the serial path.
2. Inputs at or above the threshold use at most `worker_limit` local workers.
3. Every unit is evaluated once; output order is stable even when work completes out of order.
4. Workers may inspect metadata only; they must not open data pages as a side effect.
5. Cancellation, early close, and first non-retryable error stop workers and release all permits.
6. For one pinned context, serial and bounded-parallel decisions are equivalent.

## Compatibility

This contract is P3 local concurrency. It does not assign work to remote workers, introduce Exchange, or alter distributed Join/Aggregation semantics.
