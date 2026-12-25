# Data Model: P3 External Scan Read-Path Optimizations

## RemotePage

A bounded byte range fetched from one immutable object version.

| Field | Type | Constraints |
|---|---|---|
| object_key | string | required; connector-resolved key, never a secret |
| version_token | string | required for cache reuse; empty means non-cacheable |
| offset | int64 | aligned, non-negative |
| length | int64 | positive and within object size |
| data | bytes | exactly `length` bytes; owned by the page/cache entry |
| scope | string | tenant/credential isolation scope; required for shared cache |

## PageCacheEntry

A bounded LRU entry for a `RemotePage`.

| Field | Type | Constraints |
|---|---|---|
| key | PageCacheKey | object key, version token, offset, page size, scope |
| page | RemotePage | immutable after insertion |
| bytes | int64 | equals page data length; contributes to capacity |
| last_used | time | updated on hit for LRU ordering |
| state | enum | resident or evicted; evicted entries are never returned |

## PageCacheKey

The identity tuple used to decide whether a cached page can be reused. A key MUST include object key, trusted version token, aligned offset, page size, and isolation scope.

## PrefetchWindow

Statement-scoped limits for read-ahead.

| Field | Type | Constraints |
|---|---|---|
| page_size | int64 | positive |
| max_coalesce_bytes | int64 | positive and finite |
| max_prefetch_pages | int | non-negative and finite |
| max_cache_bytes | int64 | non-negative; zero disables cache |
| enabled | bool | explicit opt-in |

## MetadataWorkUnit

One metadata item evaluated against a pinned snapshot/schema.

| Field | Type | Constraints |
|---|---|---|
| ordinal | int | unique within one input list |
| kind | enum | manifest, file, footer, row_group |
| snapshot_id | string | must match pinned context |
| schema_fingerprint | string | must match pinned context |
| metadata | opaque | connector-owned, never exposed in diagnostics |
| decision | enum | selected, pruned, retained_uncertain, fallback |
| reason | string | redacted diagnostic reason |

## ColumnarBatch

Optional typed column-oriented payload carried by `ExternalBatch`.

| Field | Type | Constraints |
|---|---|---|
| row_count | int | non-negative |
| columns | ordered column buffers | one buffer per projected column; all lengths equal row_count |
| projection | []int | physical columns represented by the buffers |
| bytes | int64 | estimated owned bytes, non-negative |
| owner | batch lifecycle | exactly one owner until materialized/released |
| materialized_rows | optional row view | created at most once and released with the batch |

## AcceptanceRun

A repeatable baseline/optimized evidence record.

| Field | Type | Constraints |
|---|---|---|
| environment | redacted identity | Catalog/object-store version and isolation only |
| scenario | string | stable SQL-shape identifier |
| mode | enum | baseline or optimized |
| repetitions | int | positive; warmup count recorded separately |
| p50_ms, p95_ms | duration | measured, not guessed |
| remote_requests, bytes | int64 | non-negative |
| cache_hits, cache_misses, evictions | int64 | non-negative |
| pruning_decisions | counts | selected/pruned/uncertain/fallback |
| result_equivalent | bool | required true for acceptance |
| error | classified | empty on success; no credentials or URLs |
