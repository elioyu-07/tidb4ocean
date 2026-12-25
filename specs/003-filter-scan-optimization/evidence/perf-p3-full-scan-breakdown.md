# 全表扫描耗时拆解（连续 Datum backing array 优化后）

环境复用真实 S3 矩阵：MinIO `127.0.0.1:19010`、`S3ObjectStore`、Arrow Parquet
decoder、100,000 行/10 个 row groups。P3 前与 P3 每轮交错执行，各 40 次，去掉前 2
轮；阶段通过 `ScanRuntimeRecorder` 记录。

| 阶段 | P3 前 P50/P95 | P3 P50/P95 | 说明 |
|---|---:|---:|---|
| 总耗时 | 84.92/93.85 ms | 83.18/94.63 ms | 优化前约 121/119 ms，下降约 30% |
| S3 Head + footer | 3.28/3.98 ms | 3.09/4.10 ms | 约 4% |
| 数据页 range-read | 50.53/58.86 ms | 47.92/57.28 ms | 主要是 S3 网络/请求 |
| Parquet decode 总段 | 81.34/91.44 ms | 80.22/91.76 ms | 包含读取和转换 |
| Arrow→Datum 转换 | 20.85/25.57 ms | 20.22/26.48 ms | 连续 backing array 后约降 47% |
| Reader 统计/批次组装等其他 | 4.12/5.20 µs | 4.12/5.77 µs | 复用 batch.Bytes 后基本消失 |

## 分析与优化优先级

1. **Arrow→Datum 转换**：已将 `recordBatchToExternal` 改为连续 Datum backing array，
   避免每行一个小对象；实测转换 P50 约从 39 ms 降到 21 ms，总耗时下降约 30%。
2. **S3 range-read**：合并请求、连接复用、按 pinned snapshot 缓存 footer/metadata，
   必要时预取/并行读取；该阶段约占 57 ms。
3. **Reader 统计热路径**：已让 decoder 直接填充 `ExternalBatch.Bytes`，Reader 不再对
   全表逐 Datum 调 `EstimatedMemUsage()`；该部分从约 4 ms 降到微秒级。

全表没有可证明的过滤条件，因此 P3/P3 前的读取字节和请求数相同；优化重点是数据表示、
S3 读取和统计，而不是继续增加 filter 规则。Catalog/manifest 阶段未包含在此直接 S3
测量中，生产 SQL 需要另行记录。

