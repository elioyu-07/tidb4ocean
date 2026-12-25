# Quickstart: Validate Bounded Parallel External Scan

This guide validates the V1 contract without requiring MPP or write support.

## 1. Local deterministic checks

From the repository root:

```bash
export SPECIFY_FEATURE_DIRECTORY=specs/002-external-scan-parallel
go test ./pkg/external/... ./pkg/executor/... \
  -run 'External|Iceberg|Parquet|Scan|Catalog' -count=1
```

Expected evidence:

- file-level splits have stable IDs and one pinned Snapshot;
- unordered delivery is accepted without a reorder buffer;
- query/instance budgets bound readers, queues and memory;
- transient pre-first-batch failures retry once within policy;
- post-delivery failures, mismatches and cancellation fail closed and close all readers;
- pushdown is observable but residual filtering preserves correctness;
- Lake-disabled Native regression tests remain green.

## 2. Focused controller tests

```bash
go test ./pkg/external/scan -count=1 -v
```

The suite must cover: zero splits, one split, many splits, slow/fast completion,
backpressure, query budget smaller than instance capacity, instance budget contention,
retry boundary, cancellation during open/read/delivery, permanent failure and cleanup.

## 3. Real-environment acceptance

Prepare two physically isolated TiDB instances (Lake and Native), an Iceberg REST
Catalog, S3-compatible object storage, and a deterministic multi-file Parquet table
with at least one partition-prunable predicate. Configure the Lake instance's Catalog
and credential profiles without placing secrets in SQL.

Run a representative SELECT and Hybrid Query through the Catalog-native path:

```sql
SELECT region, COUNT(*)
FROM lake.analytics.events
WHERE region = 'us'
GROUP BY region;

SELECT e.id, n.status
FROM lake.analytics.events AS e
JOIN native.orders AS n ON n.id = e.id
ORDER BY e.id;
```

Validate:

1. Results match a single-reader/reference query.
2. EXPLAIN ANALYZE shows selected/pruned files, bounded concurrency, rows, bytes and
   phase timings; it does not expose credentials.
3. Reordering file completion does not change unordered result-set correctness; the
   explicit `ORDER BY` query is sorted by the upper SQL operator.
4. Changing the remote Snapshot during execution does not mix versions.
5. Inject a transient pre-first-batch object-store error and observe bounded retry;
   inject a post-delivery error and observe fail-closed with no partial success.
6. Cancel during opening, backpressure and reading; all readers/requests stop and
   permits return to the budget.
7. Run concurrent Lake queries and verify aggregate limits; run Native workload in the
   separate instance and verify its plan/result/resource behavior is unchanged.

Repeat the parallel run and single-reader reference with the same configuration and
dataset. Record the repetitions and the observed throughput/latency delta (at least
one core metric must improve; no fixed percentage is required), plus configuration
identifiers (not secrets), peak readers, queued batches, memory, remote requests,
retries, errors and cleanup evidence on GitHub Issue #21 / PR #25 before release
review.
