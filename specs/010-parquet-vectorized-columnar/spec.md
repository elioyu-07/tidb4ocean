# Feature Specification: Parquet Vectorized Columnar Scan

**Feature Branch**: `010-parquet-vectorized-columnar`

**Created**: 2026-12-28

**Status**: Accepted (2026-12-31 manual closure)

**Input**: User description: "以 OceanBase 的 Iceberg/Parquet 语义实现为主参考，吸收 Spark 的 columnar batch、向量化解码、late materialization 和 partial aggregation 思路，补齐 tidb4ocean 的 Parquet 向量化解码与列式聚合路径。"

## User Scenarios & Testing

### User Story 1 - 批量读取 Parquet 数据 (Priority: P1)

作为 Lake 查询用户，我希望 Parquet 外部表的扫描以批为单位读取和解码，而不是把每个值立即物化为独立行对象，从而降低 CPU、分配和内存带宽开销。

**Why this priority**: 所有过滤、投影和聚合场景都依赖这一基础能力；没有稳定的批量读取，后续优化只能停留在索引层。

**Independent Test**: 在固定 Iceberg snapshot 上执行投影查询，验证结果与逐行参考路径一致，并通过诊断确认批量读取、批量解码和有界内存生效。

**Acceptance Scenarios**:

1. **Given** 一个包含基础类型、NULL、字典编码和多 row-group 的 Parquet 文件，**When** 执行投影扫描，**Then** 输出行顺序、类型、NULL 语义和结果值与完整参考读取完全一致。
2. **Given** Lake Capability 关闭，**When** 执行同一查询，**Then** 现有 native TiDB 行为不变，且不会进入新路径。
3. **Given** 扫描被取消、超时或批次消费端提前关闭，**When** 读取正在进行，**Then** 远程读取、缓冲区和批次所有权被及时释放，查询不返回静默部分结果。

### User Story 2 - 过滤列优先与延迟物化 (Priority: P1)

作为执行引擎，我希望先批量解码过滤列，只有候选行确定后再读取和物化投影列，从而减少宽表和低选择性查询中的无效解码。

**Why this priority**: 当前 EXPLAIN ANALYZE 显示宽范围和 GROUP BY 仍读取数百 MB 并进行行式物化；延迟物化是缩小这一差距的核心手段。

**Independent Test**: 使用包含过滤列和宽 payload 列的真实 snapshot，分别执行高选择性、低选择性和 residual filter 查询，验证结果等价、投影列按需读取，并记录输入行、输出行、读取字节和回退原因。

**Acceptance Scenarios**:

1. **Given** 过滤条件只命中少量行，**When** 查询同时投影宽列，**Then** 未命中的行不会触发宽列物化，结果与完整读取一致。
2. **Given** 过滤表达式无法安全下推或选择性不足，**When** 执行扫描，**Then** 系统选择安全的完整/批量读取路径，而不错误丢弃数据。
3. **Given** Dictionary、Bloom 或 PageIndex 缺失、损坏或类型不兼容，**When** 读取过滤列，**Then** 仅关闭对应优化并保留受影响数据，诊断中记录明确回退原因。

### User Story 3 - 批量聚合与可观测性 (Priority: P2)

作为分析用户和运维人员，我希望 COUNT、SUM、GROUP BY 等常见分析在批量数据上进行部分聚合，并能看到批量路径是否真正生效，以便稳定获得性能收益而不是依赖猜测。

**Why this priority**: Spark 与 OceanBase 的主要优势来自列式批量聚合；没有这一层，向量化解码仍会在 SQL 层重新退化为逐行 Datum。

**Independent Test**: 在同一 snapshot 上运行 full SUM、过滤 SUM、GROUP BY 和 LIMIT 聚合，与逐行参考结果逐项比较，同时检查批量聚合、物化、读取字节、页选择和回退指标。

**Acceptance Scenarios**:

1. **Given** 聚合表达式和输入类型在批量路径支持范围内，**When** 执行 COUNT/SUM/GROUP BY，**Then** 使用批量 partial aggregation 并返回与参考路径一致的结果。
2. **Given** 表达式、类型、删除文件或快照语义超出批量聚合支持范围，**When** 执行查询，**Then** 安全回退到已验证路径且结果不变。
3. **Given** 查询完成，**When** 查看 EXPLAIN ANALYZE 或外部扫描诊断，**Then** 可区分批量解码、延迟物化、聚合、远程读取和回退阶段，并能关联 pinned snapshot。

### Edge Cases

- Parquet 文件没有可用 page index、dictionary 或 Bloom 时，必须保留正确性并退回到 footer/row-group 或完整批量读取。
- 同一 snapshot 含 position/equality delete file 时，批量路径必须先应用删除语义，不能复活已删除行。
- NULL、重复值、字典编码回退到 plain encoding、Data Page V1/V2、嵌套/重复字段和不支持的物理类型必须显式选择支持或安全回退。
- 过滤选择性在扫描过程中变化时，不得在已物化批次上产生重复、遗漏或乱序；自适应模式切换必须有界且可取消。
- 批次超过内存预算、远程 range read 失败、快照/Schema 不匹配或对象版本变化时，必须 fail closed，并释放已取得的资源。

## Requirements

### Functional Requirements

- **FR-001**: System MUST expose a stable batch-oriented external scan contract that preserves row order, schema, NULL semantics, snapshot identity and ownership through decode, filter, projection and aggregation stages.
- **FR-002**: System MUST decode supported primitive Parquet columns in bounded batches and MUST avoid mandatory per-value row materialization before the consumer requires rows.
- **FR-003**: System MUST support filter-column-first evaluation and delayed projection-column materialization when the filter and schema are safely supported.
- **FR-004**: System MUST reuse existing footer, Dictionary, Bloom, ColumnIndex and OffsetIndex proofs conservatively; optional index failures MUST degrade to a safe batch/full-read path rather than return partial data.
- **FR-005**: System MUST preserve Iceberg pinned-snapshot and delete-file semantics for every batch mode, including cancellation, retry and early close.
- **FR-006**: System MUST support batch partial aggregation for the initial COUNT, SUM and simple GROUP BY scope, with explicit fallback for unsupported expressions, types or semantics.
- **FR-007**: System MUST apply a bounded admission policy that avoids enabling batch/index work when its estimated cost exceeds the expected scan savings.
- **FR-008**: System MUST keep Lake-disabled/native TiDB behavior unchanged and MUST prevent source-specific batch details from leaking into generic planner contracts.
- **FR-009**: System MUST expose truthful diagnostics for batch mode, selected/pruned row groups/pages, rows and bytes read/materialized, phase timing, memory/resource limits and fallback reasons.
- **FR-010**: System MUST provide deterministic fixtures, negative-path tests, cancellation tests, race coverage and a real Catalog/object-storage acceptance journey for every enabled batch mode.

### Key Entities

- **Columnar Batch**: A bounded set of rows represented by typed column vectors, selection state, NULL information, row order and ownership metadata.
- **Read Plan**: The selected source row/page ranges, eager filter columns, delayed projection columns and resource budget for one batch.
- **Batch Aggregate State**: Partial COUNT/SUM/GROUP BY state associated with a pinned snapshot and a bounded input batch.
- **Scan Diagnostic**: Redacted runtime facts describing batch mode, source work, materialization, aggregation, resource usage and fallback decisions.

## Success Criteria

### Measurable Outcomes

- **SC-001**: On the pinned 10-million-row Iceberg acceptance snapshot, all batch-enabled scenarios return result hashes and row counts identical to the complete-read reference, including snapshots containing delete files.
- **SC-002**: For a selective projection that retains at most 10% of rows, the batch path reduces materialized output-column bytes by at least 50% versus the current row-oriented path while staying within the configured memory budget.
- **SC-003**: For full SUM, filtered SUM and simple GROUP BY on the acceptance snapshot, the batch path improves P50 latency by at least 20% versus the current row-oriented path, or records a documented blocker with phase-level evidence.
- **SC-004**: For equality, LIMIT and selective-range queries, the feature introduces no more than 5% P50 and 10% P95 regression versus the validated pre-feature path when the batch path is not demonstrably beneficial.
- **SC-005**: At least 95% of batch-enabled acceptance runs expose non-zero batch/phase diagnostics, and every fallback run identifies a bounded reason without leaking credentials or object paths.
- **SC-006**: Cancellation, retry, early-close and resource-budget tests complete without leaked readers, goroutines, buffers or remote permits across 100 repeated runs.
- **SC-007**: The real Catalog/object-storage release gate passes with batch mode enabled and disabled, and the disabled run is behaviorally equivalent to the pre-feature native path.

## Assumptions

- The initial implementation targets flat primitive Parquet columns and a bounded set of aggregate expressions; nested/repeated schemas may remain on the safe fallback path.
- Existing Iceberg catalog, snapshot pinning, delete-file, projection/filter negotiation and footer/index contracts remain authoritative.
- OceanBase implementation details are design references, not dependencies; Spark measurements define a performance comparison point, not a runtime dependency.
- The acceptance environment provides a reproducible REST Catalog and S3-compatible object store with the pinned 10-million-row snapshot.
- A batch consumer may still request row materialization at an explicit seam; this feature does not require immediate whole-engine code generation.
