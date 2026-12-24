# Catalog-native Iceberg 方案一手证据报告

**研究日期：** 2026-12-24  
**范围：** `/home/yoy/repo/oceanbase`、`/home/yoy/repo/tidb4ocean` 当前源码；OceanBase 官方文档；Apache Iceberg 官方规范/源码。仅记录可追溯的一手证据，不修改业务代码。

## 结论摘要

1. **OceanBase 已实现一等 Catalog-native 路径。** MySQL 语法直接提供 `CREATE EXTERNAL CATALOG ... PROPERTIES`、`SET CATALOG`，三段式 `catalog.database.table` 在解析器中被编码并在 resolver 中映射到外部 Catalog/database/table。证据：`/home/yoy/repo/oceanbase/src/sql/parser/sql_parser_mysql_mode.y:5261-5296,16323-16361`；`/home/yoy/repo/oceanbase/src/sql/resolver/ddl/ob_catalog_resolver.cpp:152-181`；`/home/yoy/repo/oceanbase/src/sql/resolver/ob_stmt_resolver.cpp:190-286`。
2. **OceanBase REST Catalog 实现了动态 namespace/table 元数据加载。** REST `/v1/{prefix}namespaces`、`/tables` 端点返回 namespace/table；load-table 响应中的 `metadata-location`、Iceberg metadata 与可选 vended credentials 被转换成 `ObIcebergTableMetadata`。证据：`src/share/catalog/rest/ob_rest_catalog.h:19-72`、`src/share/catalog/rest/ob_rest_catalog.cpp:65-120,158-255`。
3. **tidb4ocean 当前实现是 `CREATE EXTERNAL TABLE` 注册对象 + Connector seam，而不是 Catalog DDL。** DDL 保存 connector/profile/namespace/table 引用；无列时从 Connector `Schema` 动态解析。证据：`pkg/parser/parser.y:4535-4628`、`pkg/parser/ast/ddl.go:1107-1121,1137-1212,1260-1274`、`pkg/ddl/create_table.go:774-841`、`pkg/external/external.go:62-85,264-345`。
4. **Iceberg Provider 已有 REST load、schema 映射、manifest planning 和快照字段，但快照在 `NewReader`（执行侧）加载，而非已证明的 planner-time pin。** 证据：`pkg/external/iceberg/catalog.go:66-114,179-256`。因此不能把现状描述为“规划时固定 snapshot”；需在目标方案中明确 statement-start pin 和跨 worker 传递。
5. **OceanBase 的 external-object context 证明了分布式恢复 seam。** context 序列化 tenant/catalog/database/table 名称与 ID；worker 先恢复 database，再恢复 table，通过 Catalog 重新取 schema，最后覆写语句级 mock ID。证据：`src/share/external_table/ob_external_object_ctx.h:20-70`、`.cpp:15-126`、`src/sql/ob_sql_context.cpp:556-623`。这些 ID 由 `get_next_mocked_schema_id()` 从 `OB_MIN_EXTERNAL_OBJECT_ID` 递增（`src/sql/ob_sql_context.cpp:336-351`、`src/sql/ob_sql_context.h:537`），是语句级 mock ID，不是稳定用户可见 virtual ID。

## 1. OceanBase：Catalog DDL、SET CATALOG 与三段式解析

### 1.1 CREATE EXTERNAL CATALOG / SET CATALOG 语法

* 解析器产生 `T_CREATE_CATALOG`：`CREATE EXTERNAL CATALOG [IF NOT EXISTS] relation_name PROPERTIES (...)`。`src/sql/parser/sql_parser_mysql_mode.y:5261-5270`。
* `DROP CATALOG` 和 `SET CATALOG relation_name` 也是独立语法节点。`src/sql/parser/sql_parser_mysql_mode.y:5279-5296`。
* 属性列表至少包含 `TYPE`、访问凭证/endpoint、`WAREHOUSE`、`URI`、`PREFIX`、OAuth2/SigV4 等分支；语法动作对 ACCESSID/ACCESSKEY/STSTOKEN/ENDPOINT 标记敏感数据。`src/sql/parser/sql_parser_mysql_mode.y:10085-10265`（尤其 `10097-10133`）。
* resolver 验证 parse tree、解析 catalog 名称和 properties；REST 类型调用 `ObRestCatalogProperties::resolve_catalog_properties` 并加密后持久化。`src/sql/resolver/ddl/ob_catalog_resolver.cpp:105-123,217-285`。REST 最低数据版本检查在 `266-275`（要求 `DATA_VERSION_4_5_1_0`）。
* OceanBase 官方文档给出同一产品路径的 SQL 示例：`CREATE EXTERNAL CATALOG iceberg_rest PROPERTIES (TYPE = 'REST', URI = '<rest_catalog_api_endpoint>', WAREHOUSE = '<warehouse_name_or_path>')`；切换使用 `SET CATALOG iceberg_hms; USE analytics_db;`；也可直接查询 `iceberg_hms.analytics_db.events`。官方 URL：[通过Catalog加载Iceberg表](https://www.oceanbase.com/docs/common-oceanbase-database-standalone-1000000006338116)，[CREATE EXTERNAL CATALOG](https://www.oceanbase.com/docs/common-oceanbase-database-cn-1000000005286499)。

### 1.2 三段式名称与 namespace/database 映射

* OceanBase parser 对 `catalog.database.table` 建立四子节点（database、table、dblink、catalog），并在注释中明确 `$1` 是 catalog：`src/sql/parser/sql_parser_mysql_mode.y:16348-16361`。
* `resolve_db_and_catalog_info` 先解析 catalog node；若为外部 catalog，读取 Catalog schema/type 并检查该语句是否支持；显式 database 再按该 catalog 调用 `cvt_db_name_to_org`。`src/sql/resolver/ob_stmt_resolver.cpp:190-257`。
* 普通表解析随后调用 `get_catalog_id_name`、`get_database_id(tenant,catalog,db)`；不存在 catalog/database 分别报错。`src/sql/resolver/dml/ob_dml_resolver.cpp:12612-12624`。
* `SET CATALOG` resolver 获取 catalog ID、检查 catalog access，并写入 session；`src/sql/resolver/ddl/ob_catalog_resolver.cpp:152-181`。初始化 database 时外部 catalog 使用 mocked db ID（`OB_MIN_EXTERNAL_OBJECT_ID + 1`），再更新 current catalog/default database：`src/observer/mysql/obmp_init_db.cpp:246-263`。

**对 tidb4ocean 的含义。** 当前 TiDB grammar 只接受 `CREATE EXTERNAL TABLE local_name ... WITH (connector,catalog_profile,namespace,table,credential_profile)`，而不是 `SET CATALOG` 或查询中的 `catalog.database.table`：`pkg/parser/parser.y:4535-4628`、`pkg/parser/ast/ddl.go:1113-1121,1187-1212`。因此三段式语义不能直接假设已存在；若迁移到 Catalog-native 方案，应新增 catalog context/name resolution，且按冻结决策删除旧公共 `CREATE EXTERNAL TABLE` 表面，而不是同时保留两套易混淆入口。

## 2. OceanBase REST Catalog、动态 schema/materialize

* `ObIExternalCatalog` 的抽象要求列举 namespace/table、获取 namespace schema、获取 lake table metadata、统计信息、分区和最新 schema version：`src/share/catalog/ob_external_catalog.h:83-149`。
* Catalog factory 根据持久化 properties 解析类型并实例化 `ObRestCatalog`：`src/share/catalog/ob_catalog_meta_getter.cpp:273-349`。
* REST endpoint 常量包括 `/v1/config`、`/v1/{prefix}namespaces`、`/v1/{prefix}namespaces/{ns}`、`.../tables`、`.../tables/{table}`：`src/share/catalog/rest/ob_rest_catalog.h:56-72`。
* `list_namespace_names`/`list_table_names` 使用 GET 并填充名字数组；namespace GET 404 转成 `OB_ERR_BAD_DATABASE`：`src/share/catalog/rest/ob_rest_catalog.cpp:65-155`。
* table GET 在 vended credential 开启时发送 `X-Iceberg-Access-Delegation: vended-credentials`；从响应 metadata location/access info 构造 `ObIcebergTableMetadata` 并保存 namespace/table identity：`src/share/catalog/rest/ob_rest_catalog.cpp:158-255`。
* `ObILakeTableMetadata::build_table_schema` 将动态 metadata 转成 `ObTableSchema`，覆写 tenant/catalog/database/table ID，设置 `EXTERNAL_TABLE`，并附加隐藏 file-id/line-number 列：`src/share/catalog/ob_external_catalog.cpp:82-145`。
* Iceberg 实现 `do_build_table_schema` 根据可选 `schema_id`/`snapshot_id` 或 current IDs 选择 schema，设置 schema version、lake snapshot ID、文件格式和 location：`src/sql/table_format/iceberg/ob_iceberg_table_metadata.cpp:224-283`。
* Iceberg time-travel resolver 支持 snapshot ID、timestamp、branch/tag 到 `(schema_id,snapshot_id)` 的解析：`src/sql/table_format/iceberg/ob_iceberg_table_metadata.cpp:387-457`。
* Cached metadata getter 以最新 schema version 判断缓存有效性；失效时重新从远端 Catalog fetch，非 ODPS lake metadata 不做深拷贝缓存：`src/share/catalog/ob_cached_catalog_meta_getter.cpp:220-277`。这说明 dynamic schema/materialize 需要 TTL/失效策略，不能把首次 schema 永久固化。

## 3. 分布式 external object context 恢复

* `ObExternalObject` 序列化 tenant/catalog/database/table ID 与 database/table name；context 保存对象数组并提供 `add_*`、`get_*`：`src/share/external_table/ob_external_object_ctx.h:20-70`、`src/share/external_table/ob_external_object_ctx.cpp:15-126`。
* context 反序列化后重新复制字符串，保证 worker allocator 生命周期：`ob_external_object_ctx.cpp:103-126`。
* `recover_schema_from_external_objects` 明确先恢复 database schema，再恢复 table schema；每个对象通过 Catalog 重新取得 schema，随后覆写原语句中的 mock database/table ID：`src/sql/ob_sql_context.cpp:556-623`。
* scan/virtual-table 路径调用该恢复函数：`src/share/ob_virtual_table_iterator.cpp:629-634`；DAS scan 将 `external_object_ctx_` 放进 scan param：`src/sql/das/ob_das_scan_op.cpp:462`。
* `get_next_mocked_schema_id()` 只是递增计数器（reset 时从 `OB_MIN_EXTERNAL_OBJECT_ID` 开始）：`src/sql/ob_sql_context.h:537`、`src/sql/ob_sql_context.cpp:336-351`。**风险：** 该 ID 适合作为 statement/worker 内部引用，不应当当作跨 statement、跨集群稳定 external object ID；稳定身份必须由 catalog/profile + namespace/table 派生并持久化。

## 4. Apache Iceberg 一手规范与 REST 行为

* 表 metadata 的 `current-schema-id`、schemas、`current-snapshot-id`、snapshots 是规范定义的表状态；snapshot 通过 manifest list 指向 manifest 文件，读者应在一次查询中固定读取的 metadata/snapshot。规范：[Table metadata](https://iceberg.apache.org/spec/#table-metadata)、[Snapshots](https://iceberg.apache.org/spec/#snapshots)、[Manifest lists](https://iceberg.apache.org/spec/#manifest-lists)、[Manifests](https://iceberg.apache.org/spec/#manifests)。
* Iceberg schema field IDs 是演进和读写列对应的权威标识，不能只按列名或 ordinal 映射；nested struct/list/map 也有 field IDs。规范：[Schema](https://iceberg.apache.org/spec/#schemas)、[Schema evolution](https://iceberg.apache.org/spec/#schema-evolution)。
* REST Catalog 规范定义 `/v1/config`、namespace/table list/load/create/update/drop 及 commit 端点，支持 server-selected prefix、namespace 多级分隔符、分页 token 和 HTTP 错误语义；实现必须以当前 REST OpenAPI 为准：[REST Catalog specification](https://iceberg.apache.org/rest-catalog-spec/)、[official OpenAPI YAML](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml)。
* Iceberg REST load-table 响应中的 metadata location 由 Catalog 负责解析/返回；客户端再读取 table metadata。Catalog commit 使用 requirements/updates 的原子提交语义，不能把 metadata.json 直接覆盖当作安全 commit。规范：[REST Catalog commits](https://iceberg.apache.org/rest-catalog-spec/#commit-table)、[Optimistic concurrency](https://iceberg.apache.org/spec/#optimistic-concurrency)。
* Manifest list/manifest 是 Avro object container files；manifest entries 的 `data_file.file_path`、partition、metrics 用于文件选择和 pruning。tidb4ocean 已有本地研究笔记对此作了字段级引用：`docs/research/iceberg_manifest_avro.md`（规范链接含 manifest lists/manifests/data files）。

**实现风险核对：** 当前 `pkg/external/iceberg/catalog.go:66-114` 只处理单个 `namespace` 字符串并拼接 `/v1/namespaces/{ns}/tables/{table}`；需核对并实现 REST 规范的 multi-level namespace separator、`/v1/config` server prefix、分页及 empty-table（无 current snapshot）行为。当前 Go `Field` 仅有 ID/name/required/type 字段（`catalog.go:37-59`），nested types、logical types、field-ID 保真度仍需扩展。

## 5. tidb4ocean 当前 external reader seam

* `TableProvider` 负责从 `TableInfo` 创建 `BatchReader`；`BatchReader` 是 Open/Next/Close 且要求 context cancellation；`ExternalBatch` 是 TiDB-owned 数据交换对象。`pkg/external/external.go:46-85`。
* ConnectorFactory、provider registry、`ResolveSchema`/`NewReader` 运行时路径：`pkg/external/external.go:264-345`。这是将 REST/Iceberg 实现接到 TiDB executor 的窄 seam。
* `BuildTableInfoWithStmt` 在 Lake capability 关闭时 fail-closed；校验 profile 引用；若 DDL 未给列则调用 `external.ResolveSchema` 将 Catalog schema 映射为 TiDB columns：`pkg/ddl/create_table.go:774-841`。
* RESTCatalog `LoadTable` 发 GET `/v1/namespaces/{namespace}/tables/{table}`，验证 HTTP status、schemas 和 current snapshot，并建立 snapshot→manifest-list 映射：`pkg/external/iceberg/catalog.go:66-114`。
* `Provider.Schema` 使用 current schema 字段 ID/name/type 映射 TiDB `ColumnInfo`：`catalog.go:179-206`。
* `Provider.NewReader` 在 reader 创建时加载 metadata、固定 current snapshot、调用 ManifestLoader、执行 partition prune，并可委托 ObjectStore/Parquet decoder：`catalog.go:208-256`；`ScanTask` 携带 snapshot ID/manifest/data files：`catalog.go:267-270`。
* 运行期 executor 接缝位于 `pkg/executor/external_table.go:28-234`，builder 注册在 `pkg/executor/builder.go:3878`；EXPLAIN 输出 external connector/catalog/namespace/table 在 `pkg/planner/core/explain.go:275`。
* 设计文档明确 Catalog-native identity、server-side profiles、authoritative schema、statement snapshot 和 TableProvider/BatchReader：`docs/design/2026-12-23-tidb-for-lake-mvp-spec.md:5-17,23-51,56-76`；ADR 同样记录：`docs/adr/0001-external-source-boundary-and-mvp-scope.md:12-35`。

## 6. 与现有 tidb4ocean 决策的冲突、迁移要求和冻结风险

### 已有事实与目标决策冲突

1. **公共 SQL 表面：** 当前代码/ADR 选择 `CREATE EXTERNAL TABLE`（`docs/adr/0001...:22-29`）；OceanBase 事实基线是 Catalog 对象 + `SET CATALOG` + 三段式表引用。冻结决策要求删除旧公共 `CREATE EXTERNAL TABLE` 表面，而不是保留别名；应迁移为 Catalog DDL/context 后再接入现有 provider seam。
2. **Catalog 持久化与动态对象：** 当前 Go `TableInfo` 保存 profile/namespace/table，但没有 OceanBase 式 cluster Catalog schema、database/table 动态 materialization 和 session current catalog。目标需持久化 Catalog profile、credential 引用、namespace/table identity，并以 TTL（5 分钟，fail-closed）+ `REFRESH` 重新加载；`DROP` 只删除本地注册，不删除远端表。
3. **snapshot pin：** 当前 `NewReader` 才调用 `LoadTable`（`catalog.go:208-224`），无法证明 planner 生成计划时已 pin snapshot。目标需 statement start 读取一次 metadata/snapshot，将不可变 snapshot ID/metadata location/manifest plan 序列化进所有 worker task；后续 Catalog refresh 只能影响下一 statement。
4. **权限：** 当前 profile validation 只检查 profile 是否存在（`profiles.go:86-103`）；未见 Catalog `USAGE`/table `SELECT` 默认拒绝、credential secret 不回显、跨租户授权模型。目标应 fail-closed，默认拒绝并显式授权。
5. **REST 完整性：** 当前 Provider 仅实现 load-table 最小 GET；需补 config/prefix、多级 namespace、分页、empty table/no snapshot、HTTP 401/403/409 与 commit（如未来写入）语义，不能依赖二手实现猜测。

### 建议迁移顺序（不改变本报告中的事实）

1. 先实现持久化 Catalog/credential profiles 与权限（secret 仅引用）；引入 `CREATE EXTERNAL CATALOG`/`SET CATALOG` 和三段式 resolver，保留 `TableProvider`/`BatchReader` 作为执行 seam。
2. 用 Catalog namespace/database 动态 materialization 生成本地 schema view，采用 external-object context 在 worker 恢复；stable identity 使用 profile+namespace+table，而不是 `get_next_mocked_schema_id`。
3. 将 REST provider 扩展到官方 REST spec 的 config/prefix/namespace/pagination/error 行为；schema 映射保留 Iceberg field IDs 和 nested types。
4. 在 statement start pin snapshot + schema，构造 immutable scan context，传递到所有 workers；TTL=5m fail-closed，提供显式 `REFRESH`。
5. 删除旧公共 `CREATE EXTERNAL TABLE` 入口（按冻结产品决策），仅保留 Catalog-native registration/query；DROP 不调用远端 drop。

## 7. 主要一手来源索引

* OceanBase parser/resolver/catalog source: paths cited above under `/home/yoy/repo/oceanbase`.
* OceanBase official docs: [Catalog加载Iceberg](https://www.oceanbase.com/docs/common-oceanbase-database-standalone-1000000006338116), [CREATE EXTERNAL CATALOG](https://www.oceanbase.com/docs/common-oceanbase-database-cn-1000000005286499), [Catalog与外部表](https://www.oceanbase.com/docs/common-oceanbase-database-standalone-1000000006338115).
* Apache Iceberg: [Table spec](https://iceberg.apache.org/spec/), [REST Catalog spec](https://iceberg.apache.org/rest-catalog-spec/), [REST OpenAPI](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml).
* tidb4ocean source/design: paths cited above under `/home/yoy/repo/tidb4ocean`; release gate `docs/release-gate.md:3-18,23-37,50-54`。
