# P3 验收证据（US1/US2）

## 执行命令

```bash
go test ./pkg/external/... -count=1
go test ./pkg/external/... -race -count=1
```

两条命令均通过。`pkg/executor` 的完整包测试在当前 checkout 仍受仓库既有
`--tags=intest` 门禁约束；Native/Lake 定向测试已在带该 tag 的 CI 任务中执行。

## US1 结果

| 场景 | 结果 | 回退分类 |
| --- | --- | --- |
| 投影/简单比较/limit | accepted | 无 |
| AND 中部分谓词可下推 | accepted + residual | `filter_partial` |
| 函数、CAST、collation、OR | residual | `filter_unsupported` |
| Lake Capability 关闭 | Native 路径不变 | `capability_disabled` |

残余谓词仍由 TiDB 评估；源端只接收 `CapabilitySet` 明确声明的操作。

## US2 结果

- Iceberg 分区/文件边界缺失或类型不兼容时保留 `retained_uncertain`，不做排除。
- Parquet min/max、dictionary、Bloom、page-index 仅用于负向证明；无法证明时保留行组。
- 被证明排除的文件/行组不会打开；空结果返回成功且零数据页读取。
- 页脚/元数据损坏归类为 `ErrMetadataCorrupt`，调用方可选择完整读取或 fail-closed。
- `ScanMetrics` 额外发布 `SelectedRowGroups`、`PrunedRowGroups`、
  `RetainedUncertainRowGroups` 和脱敏 `Fallbacks` 计数。

该证据覆盖 P3 单 TiDB 边界；P4 worker assignment、Exchange 和分布式执行不在本阶段。
