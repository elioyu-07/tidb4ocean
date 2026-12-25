# 全表扫描耗时拆解

环境复用真实 S3 矩阵：MinIO `127.0.0.1:19010`、`S3ObjectStore`、Arrow Parquet
decoder、100,000 行/10 个 row groups。P3 前与 P3 每轮交错执行，各 40 次，去掉前 2
轮；阶段通过 `ScanRuntimeRecorder` 记录。

| 阶段 | P3 前 P50/P95 | P3 P50/P95 | 说明 |
|---|---:|---:|---|
| 总耗时 | 120.83/136.10 ms | 118.88/132.31 ms | 基本持平 |
| S3 Head + footer | 3.94/5.45 ms | 3.91/5.18 ms | 约 3% |
| 数据页 range-read | 57.11/70.05 ms | 54.76/65.41 ms | 主要是 S3 网络/请求 |
| Parquet decode 总段 | 111.18/127.20 ms | 109.62/124.31 ms | 包含读取和转换 |
| Arrow→Datum 转换 | 39.46/46.69 ms | 40.16/46.71 ms | 约三分之一总耗时 |
| Reader 统计/批次组装等其他 | 4.13/6.99 ms | 3.96/5.95 ms | 逐 Datum 统计、切 batch 等 |

## 分析与优化优先级

1. **Arrow→Datum 转换**：`recordBatchToExternal` 当前逐行、逐列创建
   `[][]Datum`；可评估列式/批量表示，或在全表场景避免不必要的 Datum 转换。
2. **S3 range-read**：合并请求、连接复用、按 pinned snapshot 缓存 footer/metadata，
   必要时预取/并行读取；该阶段约占 57 ms。
3. **Reader 统计热路径**：`EstimatedMemUsage()` 逐 Datum 扫描约 4 ms，可让 decoder
   直接提供 rows/bytes，避免 Reader 重复遍历。

全表没有可证明的过滤条件，因此 P3/P3 前的读取字节和请求数相同；优化重点是数据表示、
S3 读取和统计，而不是继续增加 filter 规则。Catalog/manifest 阶段未包含在此直接 S3
测量中，生产 SQL 需要另行记录。

