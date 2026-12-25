# P3 与 P3 前基线性能对比（可复现微基准）

## 基线与环境

- P3 前基线：`fe04d4d`（requirements checklist 合并点）
- 初始 P3：`2828172`；普通扫描 fast path 修复：`cd10424`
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

## 初始中位数结果（`2828172`，修复前）

| SQL 形状 | P3 ns/op | P3 前 ns/op | P3 输出 rows/op | 基线 rows/op | 结论 |
|---|---:|---:|---:|---:|---|
| full scan | 284,248 | 158,611 | 10,000 | 10,000 | P3 当前本地 Reader 额外计数/生命周期开销，纯内存场景变慢 |
| projection | 301,945 | 176,143 | 10,000 | 10,000 | 投影路径本地开销增加；未计远端列读取节省 |
| filter equality | 139,672 | 158,518 | 1 | 10,000 | 约 11.9% 更快，同时输出行数下降 99.99% |
| filter range | 243,597 | 156,956 | 5,000 | 10,000 | 本地逐行过滤成本高于基线；真实远端下推仍可节省传输 |
| LIMIT 100 | 72,463 | 161,467 | 100 | 10,000 | 约 55.1% 更快，提前终止有效 |
| partial residual | 260,422 | 158,831 | 5,000 | 10,000 | 残余过滤 CPU 成本明显；需真实 Parquet/对象存储测量总收益 |

## Fast path 修复后复测（`cd10424`）

`cd10424` 对无 filter/limit 的普通扫描直接返回 decoder batch，避免逐行复制。相同命令
下的 3 次中位数如下（机器有波动，取近似值）：

| SQL 形状 | 修复后 P3 ns/op | P3 前 ns/op | 变化 |
|---|---:|---:|---:|
| full scan | ~152,607 | 158,611 | 约快 3.8% |
| projection | ~148,424 | 176,143 | 约快 15.7%（fake decoder 未真正裁列） |
| filter equality | ~141,002 | 158,518 | 约快 11.0% |
| filter range | ~252,100 | 156,956 | 仍较慢（Reader 层逐行过滤） |
| LIMIT 100 | ~68,798 | 161,467 | 约快 57.4% |
| partial residual | ~260,672 | 158,831 | 仍较慢（Reader 层逐行过滤） |

## 解释与限制

1. 该结果是**确定性 source microbenchmark**，不是 Catalog/S3 端到端结果；它
   主要衡量 Reader 的过滤、投影、LIMIT 和生命周期成本。
2. P3 的收益在远端场景应体现为读取字节、文件/行组和网络请求减少；当前内存
   Decoder 不模拟远端压缩/列裁剪，因此 full/projection/range 不能据此宣称最终
   端到端变快。
3. **基线语义限制**：P3 前的 filter/range/LIMIT 行数仍是 10,000，表示兼容 shim
   只做完整读取，没有把上层过滤/Limit 的 CPU 计入；P3 则已经执行了过滤并只输出
   5,000/100 行。因此范围/残余的“变慢”不是严格同语义对比，不能直接判定产品整体
   负优化。下一版基线必须执行同一个上层 filter/limit，再比较总 CPU、输出行数、读取
   字节和远端请求。
4. 可确认的正向信号是：等值过滤和 LIMIT 已减少输出工作；下一步 T043 需要在
   真实 Catalog/S3 acceptance stack 记录延迟、bytes、remote requests 和行组
   裁剪中位数，作为产品性能结论。
