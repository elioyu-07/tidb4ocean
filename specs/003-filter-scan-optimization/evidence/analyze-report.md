# Spec Kit 分析报告（只读）

执行前置检查：

```text
.specify/scripts/bash/check-prerequisites.sh --json --require-spec --require-tasks --include-tasks
FEATURE_DIR=specs/003-filter-scan-optimization
```

## 通过项

- `spec.md`、`plan.md`、`data-model.md`、contracts 与 `tasks.md` 均存在，FR/SC
  追踪覆盖 P3 单 TiDB 边界。
- T004–T036 的契约、实现、测试和脱敏诊断路径已在代码中有对应落点。
- Native disabled、取消、早关闭、资源预算和残余谓词路径保留 V1 语义。

## 收敛发现

1. Parquet dictionary、Bloom 和 page-index 的 canonical 实现已在
   `specs/009-parquet-index-pruning` 完成真实对象读取、范围解码和
   `retained_uncertain` fallback；003-T042 复用该实现，不再维护第二套优化器。
   其对应 focused/race/ownership 证据位于
   `specs/009-parquet-index-pruning/evidence/acceptance.md`。
2. Iceberg `PlanParallelScanWithPushdown` 已将安全简单谓词转换为
   `PartitionPredicates`；仍需要真实 Catalog 端到端证明，并补齐 manifest
   bounds 的字段 ID→列名解析。
3. 本地 focused/race 与 `-tags=intest` executor 测试通过，但真实 Catalog/S3
   性能基线、work-reduction 中位数和资源上限仍需 release-gate 环境采集。
4. Bazel focused target 与 `$speckit-converge` 后的产品评审仍是发布前工作。

## Convergence rerun (2026-12-31)

- T037/T044 的 focused CI/Bazel labels 已补齐，workflow 同时执行 external/
  executor contract、race 与证据校验。
- T038/T043 已在固定 Catalog/S3 stack 上重跑：Catalog-native 八阶段 journey
  通过，complete-read/optimized 矩阵结果 hash 一致，并记录了文件/行组工作量、
  P50/P95、Snapshot、资源和取消证据；详见
  `evidence/release-gate-2026-12-31.md`。
- Avro manifest loader 新增 pinned-schema field-ID resolver，partition 与
  lower/upper bound map 不再依赖数字 key 直接匹配列名；新增回归测试覆盖字段
  rename/reorder 语义。Parquet row-group predicates 也会按每个文件 footer
  的 field ID 重映射；ID 缺失/重复时保守回退完整读。
- 仍需人工代码审查与产品验收后，才能把 T040/T045 视为最终关闭；本轮没有
  代替人工审批或虚报发布通过。

以上发现不修改原始 spec/plan；对应剩余工作追加到 `tasks.md` 的 Convergence 阶段。
