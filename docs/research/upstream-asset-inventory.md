# tidb4ocean Fork 上游遗留资产盘点

**盘点日期：** 2027-01-01
**Fork 基线：** `6f40e5c`（`init: tidb4ocean from TiDB v8.5.8`）
**当前头：** `c0a5ff1`（`chore(repo): remove stale evidence and host paths`）

本报告是第一阶段的只读资产盘点，不改变查询行为，也不据此直接删除源码。目标是区分产品范围、Native 兼容边界、可疑上游遗留和本地生成物，为后续范围裁剪提供证据。

## 1. 总体数量

| 范围 | 当前文件数 | 相对 Fork 基线的变更路径 | 初步归类 |
| --- | ---: | ---: | --- |
| `pkg/` | 3,932 | 234 | TiDB 核心运行时；其中 `pkg/external/` 119 个文件全部属于 Lake 代码，其他目录大多是 Native/公共依赖 |
| `br/` | 624 | 12 | 上游 Backup & Restore；仍被 Native 服务依赖，不能按“非 Lake”直接删除 |
| `lightning/` | 862 | 5（均为删除路径） | 上游导入组件；代码本身未被 Lake 改动，但通过 `pkg/ddl`、`pkg/executor` 等参与构建 |
| `dumpling/` | 136 | 4（均为删除路径） | 上游导出组件；主要由 Makefile/Native 测试调用 |
| `tests/` | 678 | 21 | `tests/release-gate/` 21 个文件是 Lake 专用；其余主要是 Native 回归测试 |
| `specs/` | 165 | 165 | 产品 North Star 与 Feature Spec，属于项目核心资产 |
| `docs/` | 20 | 196（包含历史文档删除） | ADR、Lake 设计、研究和少量必要的 TiDB 实现参考 |
| `build/` | 86 | 8（删除路径为主） | Bazel/linter 构建基础设施，属于工程依赖 |
| `tools/` | 24 | 7（删除路径为主） | 代码生成、检查和测试工具，不能仅按未被 server 导入判定无用 |
| `cmd/` | 32 | 3 | `tidb-server` 是产品入口；bench/importer/ddltest/mirror/pluginpkg 是可单独评估的工具入口 |
| `.specify/`、`.agents/` | 21、9 | 21、9 | Spec Kit 流程和仓库 Agent 技能，属于项目治理资产 |

Fork 基线有 6,523 个文件，当前有 6,627 个文件；共有 720 条变更路径，6,176 个基线文件保持不变。此前的文档裁剪已经将 `docs/` 从 200 个基线文件收敛到 20 个，当前没有再发现明显的断链文档。

## 2. 产品核心资产（保留）

- `pkg/external/`：Catalog、Iceberg、Parquet、scan、capability、metrics 等 Connector 代码，119 个文件全部是 Fork 后新增或改动的核心路径。
- `pkg/executor/`、`pkg/planner/`、`pkg/parser/`、`pkg/ddl/`、`pkg/infoschema/`、`pkg/session/`：Lake 与 Hybrid Query 需要的 SQL/计划/执行接缝；虽然大部分文件沿袭上游，不能按“未改动”判断无用。
- `specs/`、`.specify/`、`.agents/`：产品范围、契约、证据和开发流程。
- `tests/release-gate/`：Catalog/S3/Parquet/Hybrid 的专用验收脚本和证据校验。
- `docs/adr/`、`docs/research/`、`docs/design/2026-*`：当前产品决策和研究依据。

## 3. Native 必需的上游兼容资产（暂不裁剪）

`go list -deps ./cmd/tidb-server` 显示 Native server 仍然传递依赖以下上游模块：

- `pkg/ddl -> br/pkg/storage`；
- `pkg/domain -> br/pkg/streamhelper`；
- `pkg/executor -> br/pkg/glue`、`br/pkg/storage`、`br/pkg/task`；
- `pkg/ddl -> pkg/lightning/backend*`；
- `pkg/executor`、`pkg/metrics` -> `pkg/lightning/*`。

因此 `br/`、`pkg/lightning/` 以及部分 `pkg/ddl`/`pkg/executor` 的上游实现属于 **Native 兼容依赖**，而不是死代码。删除它们需要先拆分导入/DDL/备份边界，并跑 Native isolation 与回归矩阵。

`pkg/` 当前有 3,932 个文件，其中 203 个当前文件发生过 Fork 变更；其余未改动文件仍可能是 SQL 引擎、存储、权限、统计、协议和启动链路的必要组成部分。文件是否改动不能作为删除依据。

## 4. 范围外但仍有构建/测试耦合的上游资产（候选）

以下目录没有 Lake 业务变更，且主要服务于上游功能或测试，但仍被 Makefile/Bazel/Native 回归引用：

- `lightning/tests/`（809 个文件）、`dumpling/tests/`（88 个文件）、`br/tests/`（167 个文件）；
- `tests/integrationtest/`、`tests/realtikvtest/` 等 Native 回归套件；
- `Makefile` 中的 `br_unit_test`、`br_integration_test`、`dumpling_unit_test`、`lightning_integration_test` 目标；
- `build/`、`tools/` 下的通用 Bazel、linter、代码生成和测试驱动。

这类资产应称为 **范围外上游遗留但仍有工程耦合**，不能作为“孤儿文件”直接删除。下一阶段需要先决定 Native 回归承诺和 CI 目标，再裁剪 Makefile/Bazel 入口。

## 5. 可单独评估的工具入口

以下命令不在 `cmd/tidb-server` 的运行时依赖图中，但存在 Makefile/Bazel 入口：

| 入口 | 现有调用 | 初步判断 |
| --- | --- | --- |
| `cmd/benchdb`、`cmd/benchkv`、`cmd/benchraw` | `make benchdb/benchkv/benchraw`，`make all` 直接构建 `benchkv` | 上游性能工具；若产品不承诺，可从默认构建剥离后再删 |
| `cmd/importer` | `make importer`、`make bazel_bin` | Native importer 工具；与 Bazel 产物和 `Makefile.common` 耦合 |
| `cmd/ddltest` | `make ddltest`、`make bazel_ddltest` | Native DDL 压测/回归工具；删除前需确认回归策略 |
| `cmd/mirror` | `make bazel_mirror`，Bazel 依赖生成 | 构建元工具，不能按 server 不导入直接删除 |
| `cmd/pluginpkg` | Bazel 目标，linter 配置显式忽略 | 上游插件打包工具；需先确认插件发布是否仍是仓库承诺 |

这些目录属于 **可疑范围外工具**，但当前不是“无引用”。

## 6. 静态可达性结果及其限制

从 `cmd/tidb-server` 的 Go 依赖图看，仓库共有约 716 个本地 Go package 目录，其中 444 个被 server 运行时直接或传递引用，272 个未进入 server 运行时依赖图。未可达部分主要是：

- 单元/集成测试目录；
- parser、planner、expression 等代码生成器；
- BR/Dumpling/Lightning 独立命令和测试；
- bench/importer/ddltest 等可选工具。

**未进入 server 依赖图不等于死代码**：测试、生成器、Bazel/linter 和独立 CLI 都可能由 CI 或 Makefile 调用。后续删除必须同时检查 Go import、Makefile、Bazel、GitHub Actions、Spec 证据和 Native 回归入口。

## 7. 下一阶段候选（本阶段不执行）

1. 建立 `br`/`lightning`/`dumpling` 的 Native 兼容边界，明确哪些是发布承诺，哪些可从默认 CI 中剥离。
2. 对 `cmd/bench*`、`cmd/importer`、`cmd/ddltest`、`cmd/pluginpkg` 做使用者和 CI 入口确认。
3. 如果确认不再支持对应上游功能，再同步删除 Makefile/Bazel/CI 入口与测试目录，避免留下半残构建目标。
4. 保留 `pkg/executor/test`、`tests/integrationtest` 等 Native 回归，直到 Native isolation 证据允许收缩测试矩阵。
5. 对任何候选删除运行依赖边界检查、`go list`、Bazel query、`p3-focused.sh` 和相应 Native 回归；通过后再进入范围裁剪阶段。

**结论：** 当前最明确的上游遗留候选是独立 bench/importer/ddltest 工具和 BR/Dumpling/Lightning 的专用测试/发布入口；核心 `pkg/`、Native 运行时依赖和回归测试不能仅凭“来自 TiDB”或“未被 Lake 修改”删除。

## 8. 盘点后的低风险收口

盘点完成后，已先收口一批不在 server 运行时依赖图、且没有产品发布入口的工具（另一个独立清理提交记录）：

- 删除 `cmd/benchdb`、`cmd/benchkv`、`cmd/benchraw` 及对应 Bazel 目标；
- 删除 Makefile 的 `benchdb`、`benchkv`、`benchraw` 目标，并从默认 `make all` 移除 `benchkv`；
- 删除 `cmd/pluginpkg` 及 Bazel 目标，同时移除唯一的 nogo 排除项。

`cmd/importer`、`cmd/ddltest`、`cmd/mirror` 仍保留，等待 Native 工具和 Bazel/Make 入口的范围决策。上面的数量表是盘点快照（`c0a5ff1`）；后续清理不回写历史快照数字。

## 9. 产品范围裁剪第二批

在低风险工具收口后，继续移除不在 `tidb-server` 运行时依赖图中的独立入口：

- 删除 `cmd/importer`、`cmd/ddltest`、`cmd/mirror` 及对应 Bazel targets；
- 从 Makefile 移除 importer/ddltest 构建目标、Bazel importer 产物复制和 mirror/DEPS 生成目标；
- 从 `Makefile.common` 移除 `IMPORTER_PATH`，从 nogo 配置移除 mirror 专用排除项。

`br/pkg`、`pkg/lightning`、BR/Lightning/Dumpling 的 Native 兼容代码和 `tests/realtikvtest` 未删除；这些仍属于运行时或回归边界，后续需要单独的 Native 支持决策。


## 10. standalone 组件外围清理

继续移除了不属于 tidb-server Lake/Native 核心运行时的 standalone 资产：

- 删除顶层 `lightning/` 与 `dumpling/`（保留 `pkg/lightning/`，它仍被 DDL/Executor/DistTask 使用）；
- 删除 `br/cmd`、`br/tests`、`br/compatibility`、`br/docker`、`br/docs`、`br/metrics` 及 BR 专用根配置（保留 `br/pkg`）；
- 删除只覆盖 BR/Dumpling/TiCDC 的 `tests/integrationtest2/`；
- 同步收口 Makefile、Makefile.common、license/nogo 配置，默认测试不再调用这些 standalone 入口。

这一步不触碰 `br/pkg`、`pkg/lightning`、`tests/integrationtest`、`tests/realtikvtest` 和 Lake release gate。

为保持 Lake Parquet 回归自包含，原先误放在 standalone Lightning importer 下的 `test.parquet` fixture 已迁移到 `pkg/external/parquet/testdata/`，相关 Iceberg/Parquet 测试路径已同步更新。
