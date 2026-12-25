# P3 与 P3 前基线性能对比（可复现微基准）

## 基线与环境

- P3 前基线：`fe04d4d`（requirements checklist 合并点）
- 当前 P3：`2828172`
- CPU：`Hygon C86-4G (OPN:5480)`；Go benchmark，`-benchtime=200ms -count=3`
- 数据：固定 10,000 行、两列整数、内存 ObjectStore/Decoder；每次迭代重新打开 Reader。
- 场景标签对应 SQL 形状：全表扫描、投影、等值过滤、范围过滤、LIMIT、部分/残余过滤。

命令：

```bash
go test ./pkg/external/parquet -run '^$' \
  -bench '^BenchmarkP3SQLShapes$' -benchtime=200ms -count=3
```

基线 checkout 使用同一 benchmark harness；由于基线没有 P3 pushdown API，兼容 shim
让 filter/limit 走完整读取，代表 P3 前“上层再过滤”的行为。

## 中位数结果

| SQL 形状 | P3 ns/op | P3 前 ns/op | P3 输出 rows/op | 基线 rows/op | 结论 |
|---|---:|---:|---:|---:|---|
| full scan | 284,248 | 158,611 | 10,000 | 10,000 | P3 当前本地 Reader 额外计数/生命周期开销，纯内存场景变慢 |
| projection | 301,945 | 176,143 | 10,000 | 10,000 | 投影路径本地开销增加；未计远端列读取节省 |
| filter equality | 139,672 | 158,518 | 1 | 10,000 | 约 11.9% 更快，同时输出行数下降 99.99% |
| filter range | 243,597 | 156,956 | 5,000 | 10,000 | 本地逐行过滤成本高于基线；真实远端下推仍可节省传输 |
| LIMIT 100 | 72,463 | 161,467 | 100 | 10,000 | 约 55.1% 更快，提前终止有效 |
| partial residual | 260,422 | 158,831 | 5,000 | 10,000 | 残余过滤 CPU 成本明显；需真实 Parquet/对象存储测量总收益 |

## 解释与限制

1. 该结果是**确定性 source microbenchmark**，不是 Catalog/S3 端到端结果；它
   主要衡量 Reader 的过滤、投影、LIMIT 和生命周期成本。
2. P3 的收益在远端场景应体现为读取字节、文件/行组和网络请求减少；当前内存
   Decoder 不模拟远端压缩/列裁剪，因此 full/projection/range 不能据此宣称最终
   端到端变快。
3. 可确认的正向信号是：等值过滤和 LIMIT 已减少输出工作；下一步 T043 需要在
   真实 Catalog/S3 acceptance stack 记录延迟、bytes、remote requests 和行组
   裁剪中位数，作为产品性能结论。
