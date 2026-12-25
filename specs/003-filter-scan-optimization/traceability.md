# P3 追踪关系

| P3 产物 | 追踪目标 |
| --- | --- |
| `spec.md` / `plan.md` | North Star `specs/001-tidb-for-lake-north-star/spec.md` 的 P3 External Scan 优化阶段 |
| `contracts/pushdown.md` | FR-001–FR-004：能力协商、投影/过滤/limit 与完整残余谓词 |
| `contracts/pruning.md` | FR-005–FR-008：Pinned Snapshot 下的分区/文件/行组安全裁剪 |
| `contracts/diagnostics.md` | FR-009–FR-010：脱敏诊断、预算、取消和 fail-closed |
| `tasks.md` / `evidence/` | 路线图 Issue #21 / PR 追踪（由项目评审系统绑定具体链接） |

P4 边界：worker assignment、Exchange、跨 TiDB 重新分配和分布式
Join/Aggregation 不属于本目录；P4 只能复用本阶段已经验收的
`PushdownRequest`、`NegotiatedPushdown`、`PruningDecision` 和
`PinnedSnapshotContext` 合约。
