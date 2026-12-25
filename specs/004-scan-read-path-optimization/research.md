# Research: P3 External Scan Read-Path Optimizations

## Decision 1: Keep optimization behind the existing Parquet ObjectStore seam

- **Decision**: Add a statement-scoped range/page manager above the existing `ObjectStore.ReadRange` contract. It is enabled through explicit decoder/read options and preserves the current direct-range path as the default.
- **Rationale**: `pkg/external/parquet/arrow_decoder.go` currently uses `remoteReaderAtSeeker.ReadAt`, which maps each Arrow read to one `ObjectStore.ReadRange` call. A wrapper can coalesce, cache, and prefetch without changing SQL planning or the `BatchReader` lifecycle. Existing footer tests that assert exact ranges remain stable when optimization is disabled.
- **Alternatives considered**: Replacing the S3 client, changing Arrow's reader, or adding a second object-store abstraction were rejected because they widen the compatibility surface and duplicate retry/budget handling.

## Decision 2: Use aligned bounded pages and exact slicing

- **Decision**: Page-manager reads are aligned to a configurable page size, fetch at most a configured coalesced range, then return only the requested slice. Prefetch uses a bounded number of following pages and de-duplicates in-flight fetches.
- **Rationale**: OceanBase's page manager combines ranges and prefetches with fixed upper bounds. Alignment makes cache keys stable and guarantees exact byte-range semantics; bounded windows prevent sequential scans from turning into unbounded read-ahead.
- **Alternatives considered**: Whole-object caching was rejected because large Parquet objects exceed query memory limits; unbounded read-ahead was rejected because random access and LIMIT would waste bandwidth.

## Decision 3: Version-aware bounded LRU page cache

- **Decision**: Cache entries are keyed by object key, trusted version token, aligned page offset, page size, and isolation scope. Cache capacity and entry bytes are bounded; unavailable or weak object identity bypasses reuse.
- **Rationale**: OceanBase binds page-cache keys to URL/content identity and tenant. S3 `ETag`/version metadata is the strongest available token; when no trustworthy token exists, correctness requires bypass rather than guessing. An in-process LRU is the smallest safe first slice.
- **Alternatives considered**: A global unbounded map and keying only by URL were rejected because they permit stale data, cross-tenant reuse, and memory growth. Disk cache is deferred until the in-memory contract is proven.

## Decision 4: Parallelize metadata decisions, not data reads

- **Decision**: Reuse existing scan budgets and lifecycle rules, and add a bounded helper that evaluates row-group metadata in parallel only when the number of units exceeds a threshold. It preserves input-order decisions and falls back to serial work for small inputs.
- **Rationale**: The repository already has `pkg/external/scan/ParallelController` for bounded split execution. Metadata pruning is local to one pinned snapshot and does not need P4 worker assignment. Keeping the helper connector-neutral avoids introducing a second scheduler.
- **Alternatives considered**: Parallel data-page reads and a new worker-assignment model were rejected as P4 scope and as a source of remote-request amplification.

## Decision 5: Add an optional columnar batch payload with lazy row materialization

- **Decision**: Extend the TiDB-owned batch contract with an optional columnar payload and explicit materialization/release methods. Existing `Rows [][]Datum` remains valid; consumers that do not understand the payload continue to use row materialization.
- **Rationale**: OceanBase keeps Arrow/vector batches columnar, while the current seam converts every Arrow record to rows. A compatibility-preserving optional payload lets decoder-level consumers avoid immediate row-slice allocation and creates a migration seam without forcing executor-wide changes.
- **Alternatives considered**: Replacing `Rows` immediately was rejected because executor, parallel reader, mocks, and downstream connectors all depend on the row contract. A new Arrow dependency in the common external package was rejected to keep source-specific types behind the Parquet adapter.

## Decision 6: Treat real Catalog/S3 evidence as a release gate

- **Decision**: Keep deterministic memory/MinIO tests for fast feedback and add a documented real Catalog + S3-compatible acceptance matrix that records baseline and optimized phases, requests, bytes, cache metrics, pruning decisions, and result equivalence.
- **Rationale**: Existing evidence uses MinIO and a counting store but does not prove production Catalog behavior. The constitution requires a real environment for release claims.
- **Alternatives considered**: Synthetic benchmarks alone were rejected because they cannot expose Catalog refresh, object-version, auth, or remote-range behavior.

## Resolved unknowns

- Default optimization mode: **off unless explicitly enabled in read options**, preserving Native and existing connector behavior.
- Cache version source: **trusted object version token; bypass if unavailable**.
- Metadata parallelism: **local bounded workers with serial threshold and existing budget/cancellation semantics**.
- Columnar migration: **optional compatibility path first; no executor-wide default switch in this feature**.
- Performance target: **measure request/byte/phase deltas and P50/P95 on the acceptance matrix; do not promise a fixed percentage**.
