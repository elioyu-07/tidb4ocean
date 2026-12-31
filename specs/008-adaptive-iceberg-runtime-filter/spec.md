# Feature Specification: Adaptive Iceberg Runtime Filtering

**Feature Branch**: `008-adaptive-iceberg-runtime-filter`

**Created**: 2026-12-28

**Status**: Accepted (2026-12-31 manual closure)

**Input**: User description: "为 Iceberg 混合 Join 增加真正可自适应的 runtime filter：小规模 key 使用精确 key 集合，超过集合上限时根据 key 的规模和分布切换为范围或摘要过滤；始终保持结果正确，并参考成熟引擎的动态过滤机制。"

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Selective hybrid Join prunes Iceberg work (Priority: P1)

作为执行混合查询的用户，我希望 Join 另一侧产生的 key 能在 Iceberg 扫描开始前动态过滤文件和 row group，从而避免读取明显不匹配的数据。

**Why this priority**: 选择性 Join 是当前最明确的性能收益场景；已有小 key 集合路径证明可将 14 个文件缩减到 1 个，下一步需要覆盖超过固定集合上限的场景。

**Independent Test**: 使用相同快照和相同结果校验，分别运行小 key、集中范围的大 key、离散大 key 三类 Join，比较结果、读取文件数、读取字节数和过滤决策。

**Acceptance Scenarios**:

1. **Given** build side 产生少量、可编码的 Join key，**When** Iceberg 扫描规划开始，**Then** 系统使用精确 key 过滤并跳过不匹配的文件或 row group。
2. **Given** build side 产生超过精确 key 集合限制但 key 集中在少数连续范围，**When** Iceberg 扫描规划开始，**Then** 系统使用范围过滤并保留精确 Join 条件，结果与完整扫描一致。
3. **Given** 过滤能够证明只保留少量文件，**When** 查询完成，**Then** 诊断信息能说明候选、跳过和实际读取的文件/字节数量。

### User Story 2 - Large or unselective key sets degrade safely (Priority: P1)

作为数据平台用户，我希望 key 很多、分布离散或选择性很低时，系统不会生成无界的过滤请求，也不会因为近似过滤漏掉正确结果。

**Why this priority**: 大 key 集合是千万级混合 Join 的常见形态；安全退化比不受控的内存、网络和错误剪枝更重要。

**Independent Test**: 构造超过 key 数量、过滤 payload 大小、范围数量和低选择率阈值的测试，确认系统在受控资源内选择摘要过滤或完整扫描，并验证结果等价。

**Acceptance Scenarios**:

1. **Given** key 集合超过精确集合阈值，**When** key 分布适合范围表示，**Then** 系统切换到有界范围表示，不发送无界的精确列表。
2. **Given** key 集合离散、范围过宽或无法从 Iceberg 统计证明剪枝安全，**When** 过滤决策完成，**Then** 系统拒绝该过滤或选择摘要过滤，并保留完整扫描作为安全回退。
3. **Given** 某种概率摘要过滤被启用且存在误报，**When** 扫描返回数据，**Then** 误报只导致额外读取，不能导致正确行被跳过；最终 Join 条件仍被精确校验。

### User Story 3 - Runtime filter decisions are observable and snapshot-safe (Priority: P2)

作为运维和排障人员，我希望知道系统为什么选择某种过滤表示、何时放弃过滤以及过滤作用于哪个 Iceberg 快照，同时不暴露敏感信息。

**Why this priority**: 动态决策只有在可解释、可比较、可回归时才能安全上线和持续调优。

**Independent Test**: 对每种过滤表示、阈值切换、缺失统计、快照变化和取消路径检查诊断信息与资源清理结果。

**Acceptance Scenarios**:

1. **Given** 一个已固定快照的查询，**When** 过滤决策被记录，**Then** 诊断包含过滤类型、key/范围规模、候选/跳过/读取单元、未知原因和快照标识。
2. **Given** 快照、schema 或 partition spec 在查询期间发生变化，**When** 扫描继续执行，**Then** 已创建的过滤只作用于原固定快照，不能混用新快照的统计。
3. **Given** 查询被取消或过滤协商失败，**When** 执行结束，**Then** 所有过滤缓冲、并发读取和临时资源被释放，且不会返回部分误导结果。

### Edge Cases

- Join key 包含 NULL、重复值、负数、极大值、类型转换或不可排序类型。
- key 集合刚好达到精确集合、payload、范围数量或 Bloom 大小上限。
- key 范围跨越多个 partition spec，或字段发生 rename/reorder。
- Iceberg manifest、file statistics、row-group statistics 缺失、格式错误或互相矛盾。
- 查询开始后才产生过滤，部分 split 已经开始读取。
- 当前快照包含 delete content、unsupported format version 或无法验证的 schema/identity。
- 过滤选择率接近 0% 或 100%，以及 key 分布高度倾斜。

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: 系统 MUST 在固定 Iceberg 快照范围内收集 Join key 的规模、编码大小和可用分布信息，并使用有界内存。
- **FR-002**: 系统 MUST 支持至少两级过滤表示：有界精确 key 集合，以及有界范围表示；过滤表示的选择 MUST 由可配置阈值和实际 key 特征决定。
- **FR-003**: 系统 SHOULD 支持对无法有效范围化的较大 key 集合使用有界 Bloom/bitmap 或等价摘要；摘要仅可用于安全候选剪枝。
- **FR-004**: 系统 MUST 在过滤表示切换时保持快照、schema、partition spec 和 Join key 类型一致，不得跨快照或跨 schema 复用过滤。
- **FR-005**: 系统 MUST 使用 Iceberg manifest、data-file 和 row-group 统计执行候选剪枝；缺失、格式错误或无法证明安全的统计 MUST 保留候选数据。
- **FR-006**: 系统 MUST 保留精确 Join 条件作为 residual 校验；任何近似过滤的误报只能增加读取，不能产生漏读。
- **FR-007**: 系统 MUST 对过滤请求设置 key 数量、编码大小、范围数量、摘要大小和协商等待时间上限，禁止生成无界请求。
- **FR-008**: 系统 MUST 在过滤收益不足、类型不支持、统计不可用、超过资源上限或协商超时时安全回退到完整 Iceberg 扫描。
- **FR-009**: 系统 MUST 记录过滤类型、决策原因、阈值结果、快照标识、候选/跳过/读取文件与 row group 数、读取 rows/bytes 和回退原因；诊断不得包含凭证、签名 URL 或原始 key 列表。
- **FR-010**: 系统 MUST 保证过滤协商、扫描、取消和失败路径释放全部临时内存、并发许可和对象存储请求资源。
- **FR-011**: 系统 MUST 保持现有小 key `join_key_collection` 结果语义不变，并对精确集合、范围、摘要和完整扫描返回相同的正确结果。
- **FR-012**: 系统 MUST 提供可复现的阈值配置与决策测试，使 key 刚好跨越阈值时的表示切换、回退和诊断稳定可验证。
- **FR-013**: 过滤收集器 MUST 先在 `max-distinct-values` 与 `max-size` 限制内维护去重的精确值域；任一限制被超过时 MUST 切换为按 Join key 列收集 min/max range，而不是继续扩大精确值列表。
- **FR-014**: 系统 MUST 为未分区/广播式收集和已分区收集分别记录并应用 collection limits（distinct values、serialized size、range rows），避免把一个执行阶段的阈值错误套用到另一个阶段。
- **FR-015**: 系统 MUST 支持在 Iceberg split 枚举阶段使用动态过滤跳过不匹配的 partition/data file，并在 worker 读取阶段将同一过滤继续下推到 Parquet row group；连接器不支持某一阶段时必须显式记录“不支持”并保留安全读取路径。
- **FR-016**: 系统 MUST 为等待 build-side dynamic filter 设置有界等待时间；过滤未完成时可以先以保守方式枚举/读取，过滤完成后只能作用于尚未开始的 split，不能改变已返回的数据语义。
- **FR-017**: 系统 MUST 对过滤收集和应用记录 collection duration、filter completion、split candidates/processed/skipped、row groups skipped 和最终读取规模，使诊断能回答“是否收集、是否下推、是否真正剪枝”。
- **FR-018**: 系统 MUST 对大 OR/IN domain 做安全 compaction（优先合并相邻范围）；压缩后的 domain 只能扩大候选集合，不能缩小到可能漏读的范围。

### Key Entities

- **Runtime Filter Decision**: 一次固定快照查询中的过滤选择，包含表示类型、阈值结果、快照/schema/partition identity、范围或摘要规模、回退原因和安全状态。
- **Exact Key Set**: 有界、去重后的 Join key 集合，用于精确候选剪枝。
- **Range Filter**: 对可排序 key 的有界范围集合，允许额外读取但不得漏读。
- **Probabilistic Filter Summary**: 有界 Bloom/bitmap 或等价摘要，只用于候选判断，不替代 residual Join。
- **Iceberg Scan Unit**: manifest、data file 或 row group 级别的候选读取单元及其统计。
- **Pinned Snapshot Identity**: table、snapshot、schema 和 partition spec 的不可变组合。

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: 对已有小 key 基准，结果与完整扫描 100% 一致，且保留现有 14 个候选文件中读取 1 个文件的能力。
- **SC-002**: 对超过精确 key 上限但具备集中范围的基准，系统在不增加结果延迟错误的前提下，至少有一个可重复场景将读取文件或字节减少 50% 以上；若无法达到，必须记录可解释的安全回退原因。
- **SC-003**: 任何精确集合、范围、摘要和完整扫描路径的结果集合与完整扫描参考结果 100% 等价，包含 NULL、重复 key 和边界值。
- **SC-004**: 过滤请求的 key 数量、编码大小、范围数量和摘要大小始终不超过配置上限；压测期间不出现因过滤器无限增长导致的内存或请求失败。
- **SC-005**: 95% 的已完成查询可以从诊断中识别过滤表示、选择/回退原因、固定快照和实际读取规模，且诊断不包含敏感凭证或原始 key 列表。
- **SC-006**: 快照、schema、partition spec、delete content 或统计不可信的负面用例全部安全回退或返回分类错误，不产生部分或错误结果。

## Assumptions

- 现有 `join_key_collection` 是第一阶段精确过滤能力，结果语义和 residual 校验可复用。
- Iceberg manifest、data-file 和 Parquet row-group 统计可能缺失或不完整，未知状态必须保持保守行为。
- 第一阶段优先实现精确集合到 min/max range 的两级状态机；Bloom/bitmap 作为可选后续表示，除非测试证明其收益和安全边界明确。
- Trino 的 distinct-values → min/max 机制是第一阶段的规范参考；第一阶段只承诺当前 Iceberg inner equi-join seam，Trino 支持的其他 Join 类型/比较运算需单独声明兼容性，不默认扩 scope。
- 过滤收益依赖 build-side key 与 Iceberg 文件/分区组织的相关性；key 分布宽、范围重叠大时，系统应像 Trino 一样保留过滤但接受低收益或安全回退，而不是强行生成超大 predicate。
- 过滤仅作用于一个 statement-pinned snapshot；快照刷新、跨查询学习和跨租户共享过滤不在本特性范围内。
- 本特性只覆盖 Iceberg 扫描与过滤协商，不改变 TiKV/TiDB 通用 Join、索引或执行器策略。
- 结果正确性、取消清理、敏感信息脱敏和 Native TiDB 隔离仍沿用现有外部扫描契约。
