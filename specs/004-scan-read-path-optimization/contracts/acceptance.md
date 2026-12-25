# Contract: Real Catalog/S3 Acceptance Evidence

Each acceptance scenario records:

- pinned Catalog/snapshot identity and redacted environment;
- baseline and optimized mode;
- SQL-shape identifier and dataset shape;
- repetitions, warmups, P50/P95 latency;
- remote request count, transferred bytes, phase timings;
- cache hit/miss/eviction and pruning decisions;
- row count, result-equivalence status, and classified error/fallback.

A scenario passes only when optimized and reference results are equivalent, no silent partial result occurs, resource limits are respected, and all required measurements are present. Synthetic or MinIO-only evidence is fast feedback but cannot alone close the release gate.
