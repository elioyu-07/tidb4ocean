# Contract: Range/Page Manager

## Purpose

Provide exact `ReadAt` semantics while reducing redundant remote requests through bounded range coalescing and read-ahead.

## Inputs

- object key and immutable object size;
- requested offset and length;
- statement context, cancellation, retry policy, and read options.

## Outputs

- exactly the requested bytes, or a classified error;
- request/byte/prefetch counters that can be aggregated into scan diagnostics.

## Rules

1. Offset and length outside the object are rejected or return EOF according to existing `io.ReaderAt` semantics.
2. Coalescing may fetch a superset only inside the same object and configured maximum range.
3. Prefetch is bounded by `max_prefetch_pages`, de-duplicates in-flight keys, and is cancelled by statement close, context cancellation, or LIMIT completion.
4. A cache or prefetch failure cannot change returned bytes; the manager retries only through the existing bounded retry policy and then falls back or returns a classified error.
5. The manager never returns bytes from another object, version, tenant, or request range.
6. The direct-range path remains available when options are disabled.

## Resource ownership

The statement-scoped manager owns in-flight prefetches and releases them on `Close`. Cached page bytes are owned by the bounded cache until eviction; returned slices are copied or reference-counted so eviction cannot mutate a caller's data.
