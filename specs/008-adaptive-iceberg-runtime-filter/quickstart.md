# Quickstart: Adaptive Iceberg Runtime Filtering

## Scope

This guide validates only the Iceberg dynamic-filter path. It does not benchmark
or modify generic TiKV/TiDB optimizer behavior.

## 1. Deterministic contract tests

From the repository root:

```bash
go test ./pkg/external -run 'Test(DynamicFilter|JoinKey|Capability)' -count=1
go test ./pkg/external/iceberg ./pkg/external/parquet \
  -run 'Test(DynamicFilter|JoinKey|Manifest|RowGroup|Prun)' -count=1
go test -tags=intest ./pkg/executor \
  -run 'Test(ExternalTableReaderExec|HashJoin|Columnar)' -count=1
```

The tests must cover exact-domain collection below both limits, transition on
count or serialized bytes, range compaction, unorderable types, NULL/duplicate
keys, missing/malformed statistics, identity mismatch, timeout, cancellation,
and split versus row-group capability reporting.

## 2. Real Catalog/object-storage setup

Use the existing `tiocean-full` stack and pinned snapshot from the previous
Iceberg evidence:

```bash
COMPOSE_PROJECT_NAME=tiocean-full \
MINIO_PORT=19010 ICEBERG_REST_PORT=28181 \
LAKE_TIDB_PORT=24000 NATIVE_TIDB_PORT=24001 \
EXTERNAL_CATALOG_DDL="DROP EXTERNAL CATALOG IF EXISTS lake; CREATE EXTERNAL CATALOG lake WITH (provider='iceberg-rest', credential_profile='lake_s3', owner='root');" \
CATALOG_DISCOVERY_SQL="SET CATALOG = lake; SELECT * FROM analytics.cancel_orders LIMIT 1;" \
  tests/release-gate/run.sh e2e
```

## 3. Paired runtime-filter matrix

Warm each query once, then run at least three repetitions with the same pinned
snapshot and capture result hashes plus external scan diagnostics.

```sql
SET CATALOG=lake;
SET tidb_hash_join_version='optimized';

-- Exact domain: 10K keys, existing join_key_collection path.
SELECT COUNT(*)
FROM hybrid_perf.tikv_large_orders k
JOIN analytics.cancel_orders e ON e.id=k.id
WHERE k.status=1;

-- Range transition candidate: >50K contiguous keys.
SELECT COUNT(*)
FROM stress_perf.tikv_10m_orders k
JOIN analytics.cancel_orders_big e ON e.id=k.id
WHERE k.id >= 1000000 AND k.id < 1100000;

-- Spread/low-selectivity fallback candidate.
SELECT COUNT(*)
FROM stress_perf.tikv_10m_orders k
JOIN analytics.cancel_orders_big e ON e.id=k.id
WHERE k.status < 10;
```

For each case compare against a complete-read reference. Record:

- filter representation and transition/fallback reason;
- collection duration, completion/timeout and budget mode;
- candidate/processed/skipped files and row groups;
- Iceberg rows/bytes read and result hash;
- whether pruning occurred during split enumeration, row-group reads, or both.

Expected behavior: the 10K case preserves the existing 1/14-file result; the
contiguous over-limit case is eligible for min/max range pruning if file bounds
are correlated; the spread case may safely full-scan because the range is too
broad. All result hashes must match complete-read references.

## 4. Safety gate

Run negative cases for missing/malformed file statistics, unsupported key types,
NULL/duplicate keys, snapshot mismatch, delete content, cancellation, and a
filter that arrives after one split has started. Verify no partial result,
resource cleanup, redacted diagnostics, and Native TiDB isolation.

## 5. Evidence

Append measurements to the feature evidence file only after the paired matrix is
repeatable. Do not claim a fixed percentage unless the same snapshot, object
volume, warm-up, repetition count, and result hash are recorded for both paths.
