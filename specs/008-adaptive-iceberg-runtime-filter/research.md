# Research: Trino Dynamic Filtering as the Iceberg Runtime-Filter Reference

**Date**: 2026-12-28  
**Feature**: `008-adaptive-iceberg-runtime-filter`

## Decision summary

Use Trino Dynamic Filtering as the normative reference for the first adaptive
state machine, not merely as a general inspiration:

```text
build-side key collection
  ├─ within distinct-value AND serialized-size limits
  │    -> exact distinct-value domain
  └─ either limit exceeded
       -> min/max range collection (bounded by range-row limit)
            -> connector split pruning + row-group pruning
            -> residual Join predicate remains authoritative
```

The Iceberg feature is intentionally narrower than Trino's complete planner
surface: the first slice covers the existing Catalog-native Iceberg inner
/equi-join seam. It does not claim support for every join type or comparison
operator that Trino supports.

## Trino behavior to reproduce

Source: [Trino Dynamic Filtering](https://trino.io/docs/current/admin/dynamic-filtering.html)

1. **Collection is runtime, not a static SQL rewrite.** Trino collects candidate
   build-side Join values while the build side is processed.
2. **Two threshold families exist.** Trino separates limits used before build
   partitioning (broadcast/fault-tolerant collection) from limits used after
   build partitioning (partitioned collection). Each family has distinct-value,
   serialized-size, and range-row limits.
3. **Exact-to-range transition is explicit.** While distinct-value and size
   limits hold, Trino retains an exact distinct-value structure. When either
   limit is exceeded, it switches to min/max collection per column. The range
   representation is deliberately coarser and has its own bound.
4. **Connector pushdown has two stages.** A connector may use the filter while
   enumerating splits/partitions, and may also use it inside workers for
   Parquet/ORC stripe or row-group pruning. These capabilities are independent
   and must be reported independently.
5. **Split enumeration can wait, but only with a bound.** Trino coordinates
   dynamic filters before/while split enumeration and exposes completion and
   collection timing. A late filter must not invalidate already-started work.
6. **Data layout affects usefulness.** Trino explicitly recommends dimension
   keys correlated with data columns and monotonic/range-friendly layouts;
   otherwise a min/max filter can be too broad to prune.
7. **Domain compaction is a safety/performance feature.** Large predicate
   domains can be compacted instead of pushing a huge OR/IN list directly to a
   source. Compaction must only enlarge the candidate set.
8. **Observability is first class.** Trino exposes dynamic filter completion,
   collection duration, domain/range shape and split processing metrics through
   query information and EXPLAIN ANALYZE.

## Iceberg-specific mapping

| Trino concept | Iceberg implementation seam | Required safety rule |
|---|---|---|
| Exact distinct-value domain | Existing bounded `join_key_collection` request | Deduplicate and cap values/bytes |
| Min/max dynamic domain | New connector-neutral range request translated to Iceberg file/row-group bounds | Unsupported/unorderable types fall back |
| Split/partition pruning | Manifest list, partition tuple and data-file bounds | Missing stats retain candidate |
| Worker scan pushdown | Parquet row-group predicate and column statistics | Residual Join remains exact |
| Dynamic-filter wait | Statement-local filter readiness with timeout | Late filter only affects not-started splits |
| Domain compaction | Adjacent-range merging before connector request | Never create false exclusion |
| Dynamic-filter stats | EXPLAIN/runtime scan diagnostics | No raw key list, credentials or signed URL |

## Explicit non-goals for this slice

- No change to generic TiKV/TiDB optimizer or executor behavior.
- No claim that all Trino join types (`<`, `<=`, `>`, `>=`, `IS NOT DISTINCT
  FROM`, semi-join) are supported by the first Iceberg slice.
- No unbounded `IN` list, exact-key payload, or cross-query learned filter.
- No use of Bloom false negatives; Bloom/bitmap remains optional until its
  connector contract and tests are independently specified.

## Acceptance implications

The test matrix must include:

- exact-domain collection below both limits;
- transition when either distinct-value or serialized-size limit is crossed;
- min/max range limits and adjacent-range compaction;
- connector split pruning versus row-group pruning as separate outcomes;
- timeout/late-filter behavior;
- correlated versus spread key layout;
- unsupported/unorderable types and missing/malformed Iceberg statistics;
- EXPLAIN/runtime evidence for collection time, completion, candidates,
  processed/skipped splits, row groups, bytes and fallback reason.

## Additional reference

The [Trino Iceberg connector reference](https://trino.io/docs/current/connector/iceberg.html)
provides `iceberg.domain-compaction-threshold` and Parquet Bloom-filter column
settings. Spark's [runtime Bloom-filter configuration](https://spark.apache.org/docs/latest/configuration.html)
(`spark.sql.optimizer.runtime.bloomFilter.*`) is a secondary reference for
bounded probabilistic filtering, not the primary state machine for this slice.
