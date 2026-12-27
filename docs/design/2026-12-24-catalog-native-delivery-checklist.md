# Catalog-native Iceberg Feature Delivery Checklist

本清单把 Catalog-native 基线、ADR-0002 和已经完成的垂直分片收敛成可执行的
历史交付账本。它不是新的产品范围；新的 Product Epic 和 Spec Kit North Star
负责产品真相，Issue/PR 必须引用本清单中对应的历史阶段和验收条件。

## 已完成的基础切片

| 阶段 | 结果 | 证据 |
| --- | --- | --- |
| Identity/context | Catalog Identity、可逆 namespace、稳定 Virtual Object ID、External Object Context | `pkg/external/catalog_context*.go` |
| REST provider | REST prefix、多级 namespace、分页、metadata/snapshot/manifest 读取 | `pkg/external/iceberg/catalog_provider_test.go` |
| Pinned execution | Provider → pinned reader → executor hand-off，禁止 snapshot drift | `pkg/external/iceberg/pinned_reader_test.go` |
| Planner hook | Statement-start resolver hook，错误向上返回，不生成 unpinned plan | `pkg/external/catalog_plan_hook.go`、planner tests |
| REST resolver adapter | Catalog-qualified identity → REST metadata → pinned context | `pkg/external/iceberg/catalog_statement_resolver*.go` |
| Metadata freshness | 5 分钟 TTL、refresh/invalidate、失败刷新 fail-closed | `pkg/external/iceberg/catalog_metadata_cache*.go` |
| Worker safety | Catalog name、Usage/External Select 二次校验、缺少授权拒绝 | `pkg/external/catalog_authorization_context.go` |
| Registry seam | CatalogStore、PersistentCatalogRegistry、SQLCatalogStore、版本冲突 | `pkg/external/catalog_store*.go` |

以上切片已在 `f12f81f` 固化；后续研发流程以 `.specify/memory/constitution.md`
和 Spec Kit bounded feature artifacts 为准。

## 下一组必须完成的实现切片

### C1. TiDB system-table Catalog backend (complete)

**目标：** 用真实 system table/受限 SQL 执行器实现 `CatalogRowBackend`，替换只用于
测试的 memory backend。

**范围：** 表结构/迁移、事务边界、唯一 name、稳定 UUID、owner/version、credential
reference、分类错误；DROP 只删除本地行并失效本地 cache。

**当前进度：** 已加入 `mysql.tidb_external_catalog` bootstrap/migration DDL、
`RestrictedSQLCatalogRowBackend`、参数化 SQL 测试，并在每个 TiDB session 注入
`SQLCatalogStore`/`PersistentCatalogRegistry` 构造链。真实 testkit system-table
round-trip（create/get/update/drop）已通过：
`go test -tags=intest ./pkg/session -run TestExternalCatalogSystemTableRoundTrip -count=1`。
CatalogResolver 绑定实际 SQL name-resolution 属于 C3，不阻塞 C1 关闭。

**验收：** 重启后 descriptor 可加载；并发 create/update 有唯一性和版本冲突；任何
查询结果、日志和行数据都不含 raw secret；远端 REST Catalog 不收到 drop 请求。

### C2. Catalog DDL control plane (complete)

**目标：** 增加 `CREATE/ALTER/DROP EXTERNAL CATALOG` AST、parser、executor 和
权限检查。

**范围：** 只管理本地 descriptor；连接性验证可单独作为显式管理操作；不得在 DDL
中写 endpoint/warehouse/secret 明文。

**当前进度：** `CREATE/ALTER/DROP EXTERNAL CATALOG` AST/grammar/restore round-trip
与 executor 已接通；executor 生成服务端 UUID、写入 session registry、实现
IF NOT EXISTS/IF EXISTS、乐观 version update，并拒绝 endpoint/warehouse/secret
等明文 option。权限策略已收口：`SUPER` 可管理全部 Catalog；具备全局 `CREATE`
权限的用户可注册 Catalog；descriptor `owner` 可 ALTER/DROP 自己的 Catalog；
缺失权限上下文对用户 SQL fail-closed，受限 SQL 仅用于受信任的 bootstrap/internal
路径。`intest` integration test 已覆盖完整 DDL→system table round-trip、owner
mismatch 和无权限拒绝。

**验收：** parser restore round-trip；重复/未知/无权限/版本冲突有稳定错误；DROP
后本地 resolver 失败而远端表保持不变。证据：
`go test -tags=intest ./pkg/executor -run 'Test(CreateExternalCatalogDDLStoresSecretFreeDescriptor|ExternalCatalogDDLPrivilegesAreOwnerScoped)$' -count=1`。

### C3. Session Catalog and name resolution

**目标：** 增加 `SET CATALOG`，实现显式 `catalog.namespace.table` 优先级和
session default；没有 Catalog 时保留 native 两段名语义。

**当前进度：** `SET CATALOG = <name|DEFAULT>` 已接入 parser/plan/executor，状态
存放在 session context；设置未知 Catalog 会返回 `catalog-not-found`，`DEFAULT`
清空状态并恢复 native 模式。通用 `CatalogResolver` 已覆盖显式 Catalog 优先于
session default、无 default 时两段名保持 native 语义。SQL parser 现已保留
`catalog.namespace.table` 的三段身份；在动态 InfoSchema/resolver 尚未接入前，
planner 对该身份显式返回 `catalog resolver not configured`，不允许静默降级为本地
两段名。

**证据：** `pkg/parser/parser_test.go`、`pkg/external/catalog_resolver_test.go`、
`pkg/executor/catalog_ddl_test.go`、`pkg/planner/core/preprocess.go`。

Catalog reference resolver hook 已独立于旧 `TableInfo` hook，Iceberg adapter 可直接
接收解析后的 `CatalogTableReference` 并执行同一套 Usage/External Select 与 pinned
metadata 流程；动态 schema materialization/plan 注入仍是 C4 入口。

**验收：** 显式 Catalog 覆盖 session default；未知 Catalog/namespace/table、无
Catalog Usage、native 两段名均产生正确分类；同一 statement 只解析一次并固定
External Object Context。

### C4. Dynamic InfoSchema materializer

**目标：** 把远程 namespace/table/schema 映射成 TiDB logical database/table view，
使用稳定 Virtual Object ID，不复制成永久本地 DDL 对象。

**当前进度：** 已增加 `MaterializeExternalTable` seam：从已授权的
`ResolvedExternalTable`、statement-level pinned metadata 和 Iceberg field-ID
columns 构造只读 `TableInfo` view，保留 stable Virtual Object ID、Catalog
identity、reversible namespace key 和 immutable `ExternalObjectContext`；空 schema、
重复 field ID/name、非法列定义均 fail-closed。Iceberg adapter 已提供
`ResolveAndMaterializeCatalogTable`，schema 从同一 pinned metadata 记录生成，不再
二次远端加载。session-local materialized view store 已接入 preprocessor 与
logical DataSource：显式三段名在 resolver 成功后生成临时 TableInfo，并把
ExternalObjectContext 传到 logical plan；未配置 resolver 仍 fail-closed。生产
`TIDB_LAKE_CAPABILITY=true` 启动时现在会为每个新 SQL session 安装 Catalog
runtime hooks（持久 registry、动态 principal/SET CATALOG 状态、REST provider
factory），因此真实 server 不再停在 `catalog resolver is not configured`。真正的
集群级 InfoSchema materializer 和 distributed restore 仍待完成。

**验收：** namespace 多级路径无碰撞；schema 使用 Iceberg field ID；unsupported
type fail-closed；SHOW/DESCRIBE 与 resolver 使用同一 metadata/cache/权限结果。

### C5. Distributed restore and observability integration

**目标：** 将真实 session/worker 权限、schema fingerprint、snapshot、Catalog
identity 接入 plan serialization、EXPLAIN 和 runtime metrics。

**当前进度：** 新增 `RestoreExternalObjectContext`，worker 在反序列化后先执行
known-field/identity/snapshot/schema fingerprint 校验，再执行 Catalog Usage 与
External Select 二次授权；缺失授权或未知字段 fail-closed，且不会触发远端 refresh
或替换 snapshot。现有 pinned reader 已消费该 immutable context。EXPLAIN 现已输出
Catalog-native scan 的 snapshot、schema ID 和 schema fingerprint；credential profile
不参与输出，normalized EXPLAIN 保持稳定模板。runtime metrics 表新增 Catalog
name、schema ID/fingerprint 与 refresh status，其中 Catalog-native pinned scan
标记为 `pinned`。

**验收：** worker 拒绝身份/权限/schema/snapshot mismatch；EXPLAIN 不输出 secret；
metrics 报告 Catalog、snapshot、schema、文件/行/字节和 refresh 状态。

### C6. Legacy surface migration

**目标：** 在 Catalog-native SQL 完整可用后，移除 Iceberg 的 per-table
`CREATE EXTERNAL TABLE` 公共主路径；非 Iceberg raw-file 兼容若保留，必须单独定义。

**当前进度：** release-gate 已要求 `EXTERNAL_CATALOG_DDL`，per-table
`EXTERNAL_TABLE_DDL` 仅在显式 `ALLOW_LEGACY_EXTERNAL_TABLE_DDL=1` rollback run
中启用；文档和 acceptance 脚本不再把旧路径列为默认入口。parser/executor 仍保留
兼容语法；executor 现在对旧入口追加 transitional warning，提示使用
`CREATE EXTERNAL CATALOG` + Catalog-qualified names。upgrade/rollback 策略仍待后续
切片补齐。

行为测试 `TestMockExternalTableEndToEnd` 已验证旧 DDL 返回 transitional warning，
同时不改变兼容执行结果。

**验收：** 文档、parser、SHOW、release gate、错误提示和测试不再把旧路径当主路径；
明确 upgrade/rollback 策略，不破坏 Lake Capability disabled 的 native 行为。

### C7. Real-environment release gate

**目标：** 用真实 TiDB、Iceberg REST Catalog、S3-compatible storage、Parquet 和
Native Table 跑完整用户旅程。

**当前进度：** `run.sh e2e` 预检现要求 `EXTERNAL_CATALOG_DDL` 且必须包含
`CREATE EXTERNAL CATALOG`，并验证 REST `/v1/config` 返回 defaults/overrides 后才
进入 acceptance journey；这保证真实 gate 不会误跑 legacy per-table 入口或未配置的
Catalog。acceptance 同时强制 `CATALOG_DISCOVERY_SQL`（通常为
`SET CATALOG = lake; SELECT ...`），确保真实旅程覆盖 session Catalog 选择与远端发现。
已在本机启动 MinIO、Iceberg REST、Lake/Native TiDB 并用当前 checkout 构建
`tidb4ocean/tidb:local`；Catalog 注册、`SET CATALOG = lake`、真实 Parquet
projection/filter/LIMIT/COUNT、hybrid JOIN、EXPLAIN/metrics、snapshot stability、
failure classification 和 cancellation/no-partial-results 均已跑通，完整 8/8
acceptance journey 已通过。仓库刻意不携带真实 fixtures，本次验证使用本机临时
运营数据，未写入仓库；部署/CI 仍必须提供 `tests/release-gate/fixtures/` 后再运行
同一 gate，不得用 mock 或空目录替代。

**验收：** Catalog 注册/发现、projection/filter/LIMIT/COUNT、hybrid JOIN、EXPLAIN、
snapshot stability、权限/凭据/网络/schema/cancellation/no-partial-results、Lake/Native
实例隔离全部通过。Mock/fixture 不能替代该 gate。

## Issue/PR 追溯要求

每个 C 阶段必须作为一个独立 Issue 或有明确子 Issue 的任务，至少写入：

- `Parent: #1`（或更具体的上级 Issue）；
- 对应 C 阶段、ADR-0002 条款和 MVP 用户故事；
- in/out scope、acceptance、dependencies、risk、evidence；
- 兼容性和回滚策略；
- review context、commit 和 CI 结果。

当前代码提交解决的是基础 seam，不代表 C1–C7 已完成，也不代表 release-ready。

### Runtime ownership migration (2026-12-27)

The external runtime refactor introduces explicit server/session/statement scopes
for provider, Catalog, authorization, budget, and diagnostic ownership. Existing
`RegisterProvider`, `RegisterConnector`, and Lake capability helpers remain
compatibility adapters during migration; an explicit session scope always wins
over the default runtime. Closing a session closes its external scope, and later
worker restoration rejects a closed scope before remote I/O. Removal of these
adapters requires a separate upgrade/rollback decision and release evidence.
