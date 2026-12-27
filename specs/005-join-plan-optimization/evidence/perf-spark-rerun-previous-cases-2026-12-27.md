# 既有 SQL 用例重跑：TiDB optimized 与 Spark 3.5.3（2026-12-27）

## 目的与口径

本报告重跑此前 `perf-spark-full-matrix-2026-12-27.md` 中的 25 个 SQL 用例，确认最新 P2 代码在原有场景上没有回归，并重新给出与 Spark 的公平对比。

- Iceberg snapshot：`2937385032606762685`
- 事实表：`analytics.cancel_orders`，14 个 Parquet 文件，10,000,005 行
- TiDB Lake：`127.0.0.1:24000`，每条 SQL 显式 `SET SESSION tidb_hash_join_version='optimized'`
- Spark：3.5.3 `local[4]`，真实同一 REST Catalog/MinIO snapshot；Parquet vectorized reader、filter pushdown、AQE 开启
- 公平性：Spark `spark.sql.exchange.reuse=false`；每个计时动作重新构建 DataFrame；TiDB/Spark 均为 1 次 warm-up + 3 次计时
- `P50/P95 proxy`：3 次计时的中位数/最大值，最大值不是生产 P95
- 每个场景都核对结果；数值类型统一为十进制字符串比较。没有 `ORDER BY` 的 `LIMIT` 查询只比较行数（返回哪 10/100 行本身不具确定性）。

## 结果矩阵（毫秒）

| 场景 | TiDB P50/P95 proxy | Spark P50/P95 proxy | P50 更快方 | 输出行数（TiDB/Spark） | 结果 |
|---|---:|---:|---|---:|---|
| `eq_hit` | 72.3/73.6 | 436.2/445.8 | TiDB 6.03× | 1/1 | 值等价 |
| `eq_miss` | 68.9/73.6 | 308.2/345.4 | TiDB 4.47× | 1/1 | 值等价 |
| `count_selective` | 499.7/504.9 | 427.2/466.6 | Spark 1.17× | 1/1 | 值等价 |
| `range_selective` | 208.0/209.4 | 337.7/337.9 | TiDB 1.62× | 1/1 | 值等价 |
| `range_medium` | 428.1/494.7 | 358.0/371.3 | Spark 1.20× | 1/1 | 值等价 |
| `count_broad` | 586.0/629.0 | 411.4/434.8 | Spark 1.42× | 1/1 | 值等价 |
| `range_broad` | 999.7/1076.7 | 403.1/412.1 | Spark 2.48× | 1/1 | 值等价 |
| `full_count` | 48.7/50.2 | 221.0/246.0 | TiDB 4.53× | 1/1 | 值等价 |
| `count_id` | 857.2/876.2 | 541.2/616.7 | Spark 1.58× | 1/1 | 值等价 |
| `count_payload` | 1281.7/1293.2 | 661.5/696.3 | Spark 1.94× | 1/1 | 值等价 |
| `full_sum` | 637.7/663.1 | 410.8/446.1 | Spark 1.55× | 1/1 | 值等价 |
| `sum_length_payload` | 1483.5/1719.2 | 871.2/871.4 | Spark 1.70× | 1/1 | 值等价 |
| `limit100_count` | 93.3/106.3 | 281.1/295.8 | TiDB 3.01× | 1/1 | 值等价 |
| `limit1000_count` | 95.3/96.0 | 274.0/290.4 | TiDB 2.87× | 1/1 | 值等价 |
| `select_limit10` | 93.5/105.7 | 192.0/202.3 | TiDB 2.05× | 10/10 | 行数一致；无 ORDER BY，不比较具体行 |
| `select_limit100` | 87.7/88.1 | 198.6/218.5 | TiDB 2.27× | 100/100 | 行数一致；无 ORDER BY，不比较具体行 |
| `residual_count` | 854.8/908.3 | 599.0/667.7 | Spark 1.43× | 1/1 | 值等价 |
| `residual_sum` | 954.0/967.3 | 498.8/508.8 | Spark 1.91× | 1/1 | 值等价 |
| `group10` | 1030.2/1053.5 | 698.7/724.1 | Spark 1.47× | 10/10 | 值等价 |
| `group100` | 999.2/1048.9 | 689.1/751.7 | Spark 1.45× | 100/100 | 值等价 |
| `group10_limit2` | 938.4/996.5 | 568.9/575.3 | Spark 1.65× | 2/2 | 值等价 |
| `mixed_selective` | 584.7/676.0 | 1203.2/1745.7 | TiDB 2.06× | 10/10 | 值等价 |
| `mixed_spread` | 2992.4/3782.1 | 1135.5/1435.2 | Spark 2.64× | 10/10 | 值等价；按预期 fail-closed |
| `mixed_duplicate_null` | 508.5/524.5 | 1017.2/1238.8 | TiDB 2.00× | 10/10 | 值等价；重复/NULL 语义一致 |
| `mixed_topn100` | 422.4/555.2 | 903.0/971.0 | TiDB 2.14× | 100/100 | 值等价 |

## 结论

1. 25 个既有场景均成功重跑；有确定性输出的 23 个场景值等价，两个无 `ORDER BY` 的 `LIMIT` 场景行数一致（具体返回行允许不同）。
2. 选择性等值、选择性范围、纯 `COUNT(*)`、小 LIMIT 仍是 TiDB 优势场景。
3. 宽范围、`COUNT(id/payload)`、`SUM/LENGTH`、残余表达式、GROUP BY 仍是 Spark 优势场景，说明差距主要来自列式扫描/代码生成/列式聚合与 TiDB 行物化开销，而不是 join-key collection 机制失效。
4. `mixed_selective` 使用 optimized + bounded join-key collection 后 TiDB 约 2.06× faster；`mixed_spread` 因 key 分散保持 fail-closed，Spark 约 2.64× faster；`mixed_duplicate_null` 仍保持结果语义一致且 TiDB 约 2× faster。
5. 这些是同机真实环境方向性数据；缓存、调度和对象存储状态会造成波动，不能替代生产压测。
