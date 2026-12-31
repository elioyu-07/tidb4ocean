# Feature Specification: Cost-Based Mixed TiKV + Iceberg Join Planning

**Feature Branch**: `005-join-plan-optimization`
**Created**: 2026-12-26
**Status**: Accepted (2026-12-31 manual closure)
**Input**: Mixed TiKV + Iceberg query benchmark showed the default `IndexJoin` plan is much slower than a hinted `HashJoin`; define a generic, correctness-preserving plan-selection and join-key pushdown path.

## Clarifications

### Session 2026-12-26

- Q: 对“选择性 join-key 下推”这一验收场景，要求源端读取行数/字节至少降低到什么程度才算达标？ → A: 选择性案例中源端 rows 与 bytes 均至少下降 50%，结果必须完全一致；低于 50% 时保留正确性但不作为默认开启门槛。
- Q: 首版 join-key 下推的单次 key-set 上限应采用什么预算？ → A: 最多 50,000 个去重 key 且序列化后不超过 4 MiB；任一超限即整批 fallback，不尝试部分下推。
- Q: 当外部统计信息缺失或已超过新鲜度策略时，默认计划应如何选择 join 方法？ → A: 采用保守的内存有界 HashJoin（优先已知较小侧），同时禁用 key-set 下推；用户显式 hint 仍可覆盖并保留诊断标记。
- Q: 除了 P50，默认计划相对 Hint HashJoin 的 P95 延迟应设什么验收上限？ → A: P95 不得比 Hint HashJoin 高 20%，且结果必须完全一致。

## User Scenarios & Testing

### User Story 1 - Choose the right join method (Priority: P1)

As a SQL user joining a small TiKV table with a large Iceberg table, I want the optimizer to choose HashJoin/IndexJoin based on cost and build the smaller side, so that I do not need a hint.

**Independent Test**: On the fixed 10M-row fact table + 10K-row TiKV dimension table, compare default EXPLAIN/EXPLAIN ANALYZE with `NO_INDEX_JOIN + HASH_JOIN`; verify the default plan chooses the lower-cost method and returns identical rows.

### User Story 2 - Reduce external rows before the join (Priority: P1)

As a SQL user with a small join-key relation, I want the key set reduced into a source-side semi-join/`IN` predicate when safe, so that Iceberg does not decode unrelated files or row groups.

**Independent Test**: Compare scan rows/bytes and result equivalence for a small, duplicate-heavy, NULL-containing, and over-threshold key relation. The selective case must reduce both source rows and bytes by at least 50%; unsupported or unsafe cases must fall back to ordinary HashJoin.

### User Story 3 - Keep the mixed plan columnar (Priority: P2)

As a SQL user combining join, aggregation, ordering, and LIMIT, I want columnar external batches to flow through supported HashJoin/HashAgg/TopN paths without repeated row materialization.

**Independent Test**: Compare row/columnar plans for COUNT/SUM/LENGTH and wide payload cases; verify identical rows, NULLs, ordering, cancellation, and memory bounds.

### User Story 4 - Explain and measure decisions (Priority: P1)

As an operator, I want EXPLAIN and scan metrics to state why a join method and pushdown decision were selected, so that regressions are diagnosable without relying on a hint.

**Independent Test**: EXPLAIN exposes estimated/actual rows, build/probe side, rejected alternatives, key-set size, pushdown acceptance, and fallback reason without secrets.

## Scope and Boundaries

- Initial scope: inner equi-joins with one TiKV/native relation and one pinned Iceberg/Parquet relation in single-TiDB execution.
- Safe first release: no logical outer/anti/semi join rewrites, no writes, no delete files, no time travel changes, and no distributed Exchange. A capability-negotiated source-side collection predicate for the in-scope inner equi-join is allowed.
- Existing connector capability negotiation, pinned snapshot, budgets, residual predicates, and fallback contracts remain authoritative.

## Functional Requirements

- **FR-001**: The optimizer MUST compare applicable IndexJoin, HashJoin, and existing join alternatives using row-count, NDV, row-width, scan, lookup, and memory estimates.
- **FR-002**: The optimizer MUST prefer a bounded build side and MUST respect the configured join memory limit; it MUST not build a multi-GB external side solely because of a stale estimate, and a memory-limit breach MUST abort the optimization or fall back without partial results.
- **FR-003**: Statistics missing or stale beyond the configured policy MUST select a conservative, memory-bounded HashJoin using the known smaller side when possible and MUST disable key-set pushdown; explicit user hints may override this choice but diagnostics MUST mark the stale-statistics condition.
- **FR-004**: Semi-join key reduction MUST preserve inner-join SQL semantics for NULLs, duplicate keys, empty key sets, and collations.
- **FR-005**: A connector MUST explicitly advertise collection/semi-join pushdown capability before receiving a key set; unsupported, oversized, or failed requests MUST fall back to HashJoin.
- **FR-006**: Key-set transport MUST be bounded by 50,000 deduplicated keys and 4 MiB serialized bytes per request, in addition to memory and remote request budgets, with deterministic fallback reasons; any count/bytes limit breach MUST trigger whole-request fallback rather than partial pushdown.
- **FR-007**: Pinned snapshot/schema identity MUST be attached to every source-side key-filter request; a newer snapshot MUST never be mixed into an existing statement.
- **FR-008**: Supported columnar join/aggregate paths MUST preserve rows, types, NULLs, ordering, cancellation, and early-close cleanup; unsupported expressions MUST use row fallback.
- **FR-009**: EXPLAIN and diagnostics MUST expose chosen method, build/probe side, estimates/actuals, rejected alternatives, stale-statistics condition, key-set size, accepted/rejected pushdown, and fallback reason without SQL secrets or credentials.
- **FR-010**: The implementation MUST preserve existing plans when the feature is disabled and MUST pass native Lake-disabled regression tests.
- **FR-011**: Focused, negative, race, plan-equivalence, and real Catalog/S3 performance tests MUST be recorded before acceptance.

## Success Criteria

- **SC-001**: On the 10M + 10K benchmark, the default plan is no slower than the validated HashJoin hint within 10% P50 and 20% P95, and returns identical 10-row results.
- **SC-002**: For a selective key-set case, source rows and bytes each decrease by at least 50% while result equivalence remains exact; cases below that threshold, over-threshold sets, and unsupported connectors remain correct through fallback and are not default-enabled.
- **SC-003**: Mixed join/group/order/LIMIT plans keep peak join memory at or below the configured join memory limit (allowing only documented allocator overhead), release all permits on success/error/cancellation, and show no stale snapshot or partial-result behavior.
- **SC-004**: EXPLAIN/metrics make every method and pushdown decision auditable.
- **SC-005**: Native behavior remains unchanged with Lake Capability disabled.

## Edge Cases

- NULL and duplicate join keys; empty build side; key set larger than budget; stale statistics; skewed keys; wide payload columns; collation/type casts; outer/anti joins; connector without collection pushdown; cancellation during key materialization or source planning; snapshot refresh during execution.
