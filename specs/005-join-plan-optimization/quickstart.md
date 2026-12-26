# Quickstart: Join Plan Optimization

1. Start the pinned Lake TiDB, Iceberg REST Catalog, and MinIO environment used by the existing P3 evidence.
2. Create `hybrid_perf.dim_lookup` with 10K rows and fixed integer keys.
3. Run the mixed SQL in `evidence/perf-join-plan.md` with default planning and with `NO_INDEX_JOIN + HASH_JOIN`.
4. Capture `EXPLAIN ANALYZE`, result rows, source rows/bytes, P50/P95, and fallback diagnostics.
5. Repeat after each phase with the same snapshot and client warm-up protocol.

Acceptance requires identical results and no resource leak before comparing speed.
