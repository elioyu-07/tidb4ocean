# Spark 原生全优化口径复核（2026-12-27）

## 目的

响应“不能为了对比而劣化 Spark”的要求，补跑代表场景时保留 Spark 原生优化，不关闭 exchange reuse 或其他执行能力。此前关闭 exchange reuse 的受控矩阵仅用于隔离跨动作复用的影响，不作为唯一生产口径。

## 配置与口径

- Iceberg snapshot：`2937385032606762685`，14 个 Parquet 文件，10,000,005 行
- TiDB：`127.0.0.1:24000`，每条 SQL `SET SESSION tidb_hash_join_version='optimized'`
- Spark：3.5.3 `local[4]`
- 保留：`spark.sql.exchange.reuse=true`（默认）、AQE、Parquet vectorized reader、filter pushdown、BroadcastHashJoin、whole-stage codegen
- 每个场景 1 次 warm-up + 3 次计时；P50 为中位数
- 本轮是代表场景复核，不替代 25-case 全矩阵

## 结果（P50，毫秒）

| 场景 | TiDB optimized | Spark 原生全优化 | 更快 |
|---|---:|---:|---|
| 宽范围 `COUNT+SUM (id>=50000)` | 1092 | 443 | Spark 2.47× |
| `GROUP BY id%10` | 1013 | 554 | Spark 1.83× |
| `mixed_selective`（连续 key） | 522 | 1007 | TiDB 1.93× |
| `mixed_spread`（分散 key） | 3218 | 893 | Spark 3.60× |

## 结论

保留 Spark 原生优化后，结论仍稳定：选择性 mixed join 由 TiDB 的 bounded join-key pruning 获益并领先；宽扫描、GROUP BY、分散 key 由 Spark 的列式扫描/代码生成/列式聚合领先。对比时不关闭 Spark 特性，TiDB 只通过自身能力获得收益。
