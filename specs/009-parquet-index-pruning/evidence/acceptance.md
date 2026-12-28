# Acceptance Evidence: Production Parquet Index Pruning

This table is filled during implementation and the real Catalog/object-storage
release gate. Every indexed run must have an equivalent complete-read or
row-group-only reference on the same pinned snapshot.

| Scenario | Mode | Warmups | Repetitions | P50 ms | P95 ms | Remote requests | Bytes | Selected pages | Pruned pages | Uncertain pages | Rows | Result equivalent | Error/fallback |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| equality dictionary miss | reference |  |  |  |  |  |  |  |  |  |  |  |  |
| equality dictionary miss | indexed |  |  |  |  |  |  |  |  |  |  |  |  |
| equality Bloom miss | reference |  |  |  |  |  |  |  |  |  |  |  |  |
| equality Bloom miss | indexed |  |  |  |  |  |  |  |  |  |  |  |  |
| selective range page index | reference |  |  |  |  |  |  |  |  |  |  |  |  |
| selective range page index | indexed |  |  |  |  |  |  |  |  |  |  |  |  |
| absent/malformed index | indexed |  |  |  |  |  |  |  |  |  |  |  |  |
| cancellation/early close | indexed |  |  |  |  |  |  |  |  |  |  |  |  |
