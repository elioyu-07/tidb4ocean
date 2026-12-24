# TiDB for Lake 研发宪法

## 0. 宪法地位

本文件是 TiDB for Lake 的研发流程最高约束，优先于个人习惯、聊天上下文和
临时任务描述。它约束产品范围如何拆分、代码如何变更、证据如何验收，以及
Agent/开发者如何恢复工作。

任何违反本宪法的改动都不能被标记为“完成”；必须先补齐上下文、验收条件或
证据。修改本宪法需要维护者明确批准，并记录一条 ADR 或变更说明。

## 1. 研发对象的层级

项目必须保持以下单向追溯链：

```text
产品 Epic / MVP 规格
    -> 架构 ADR / 领域决策
        -> 实现 Issue / 子 Issue
            -> TDD 垂直切片
                -> PR / commit
                    -> CI / 集成证据
                        -> 产品验收 / release gate
```

### 1.1 产品 Epic 是唯一产品真相

产品 Epic（当前为 Issue #1）定义 Problem、用户故事、MVP 边界、实现决策、
测试策略、release gate 和 Out of Scope。实现 Issue 不得复制整份 Epic，也不得
悄悄缩小、扩大或改写产品目标。

每个实现 Issue 必须显式包含：

- `Parent / Part of`：所属 Epic 或上级 Issue；
- `Traceability`：对应的用户故事、ADR 决策或 release-gate 条目；
- `Goal`：本切片交付的一个可观察结果；
- `In scope / Out of scope`：本切片做什么、不做什么；
- `Acceptance`：可执行、可检查的通过条件；
- `Dependencies / Risks`：阻塞项、兼容性和安全风险；
- `Evidence`：测试命令、手工步骤、fixture 或运行结果。

没有父级追溯的 Issue 只能用于调查/原型，不能直接成为产品实现入口。

### 1.2 ADR 是不可隐式绕过的架构决策

跨模块边界、持久化格式、权限模型、快照一致性、稳定 ID、secret 处理和
兼容性策略必须记录 ADR。代码如果需要违背现有 ADR，先更新 ADR 并获得维护者
确认，再改代码。

### 1.3 垂直切片必须闭合一条行为链

垂直切片不是“添加几个文件”，而是从一个公共入口到一个可验证出口的最小
行为链。例如：

```text
Catalog identity -> resolver -> plan context -> executor -> pinned reader
```

切片可以使用 mock/fake 代替未完成的外部适配器，但必须明确替身边界，不能把
替身测试冒充真实环境验收。

## 2. 强制研发流程

### 阶段 A：立项

1. 先读取产品 Epic、相关 ADR、父 Issue 和现有 checkpoint。
2. 创建或认领 Issue；没有 Issue 不得修改 tracked code。
3. 在 Issue 中写完整的 traceability、范围和 acceptance。
4. 明确本切片不解决的事项，防止范围漂移。

### 阶段 B：设计

1. 对新 seam、接口或跨模块变更使用 `codebase-design` / `domain-modeling`。
2. 先定义不变量和错误分类，再定义接口和测试边界。
3. 对安全、权限、secret、快照和兼容性写出 fail-closed 行为。
4. 设计结果必须能由另一个 Agent 仅凭 Issue/ADR 复现，不依赖聊天记录。

### 阶段 C：实现（TDD）

1. 先写行为测试，确保新行为先红（red）。
2. 只实现使测试变绿（green）的最小代码。
3. 再做重构（refactor），保持公共 seam 小而稳定。
4. 每个 slice 应保持一个主题；不得把无关格式化、重命名或产品功能混入。

### 阶段 D：验收与 Review

至少执行：

- slice 相关的单元/包测试；
- 受影响模块的集成或回归测试；
- `git diff --check`；
- secret/凭据不序列化、不写日志的检查；
- 取消、权限拒绝、远端失败、快照漂移等负向路径。

Review 必须比较 base revision 和当前 revision，检查：

- API 是否越过模块边界；
- 旧路径/feature disabled 行为是否保持；
- 错误是否可分类且 fail-closed；
- 并发、取消、资源释放是否安全；
- Issue/ADR/代码/测试是否相互一致。

### 阶段 E：固化

1. 更新 ADR、架构文档、研究证据或 release gate（按需）。
2. 在 Issue 写 checkpoint：完成项、未完成项、测试和风险。
3. 形成一个语义清晰的 commit；commit 只包含一个逻辑主题。
4. 添加 PR review context；未通过 review 不得宣称产品完成。

### 阶段 F：集成与产品验收

1. 将 mock seam 接到真实 planner/executor/session 或 system-table adapter。
2. 运行跨包回归和兼容性测试。
3. 真实外部系统、凭据、网络、schema、取消和资源隔离属于 release gate，
   不能被单元测试替代。
4. 只有产品负责人确认 acceptance 后，Issue/PR 才能关闭。

## 3. 不可违反的不变量

### 3.1 产品和范围

- 实现 Issue 不得脱离父 Epic。
- 新需求进入新 Issue 或经维护者批准的范围变更，不通过聊天临时插入。
- Out of Scope 必须保留，直到新 Issue 明确接管。

### 3.2 数据与安全

- endpoint、warehouse、token、password、raw secret 不进入 SQL、TableInfo、
  plan、worker context、日志或普通诊断。
- Catalog identity、Virtual Object ID 和 External Object Context 必须稳定、
  可验证且拒绝漂移。
- 权限不足、身份不匹配、schema/snapshot 不一致、远端不可用必须失败，
  不得静默降级到错误对象或 stale 数据。

### 3.3 兼容性

- Lake Capability 未启用时，Native TiDB 行为不变。
- 旧的 External Table 路径在新路径替代前必须有明确兼容测试。
- 新 adapter 必须通过既有公共 seam，不在 TiDB Core 中散落 source-specific 分支。

### 3.4 证据

- “测试通过”必须附带命令和范围；不能用未执行的命令代替证据。
- mock/fixture 结果必须标明不是 real-environment release gate。
- 失败测试、网络超时、环境限制必须如实记录，不得包装成绿色。

## 4. 变更和例外

### 4.1 范围变更

若实现中发现产品目标、用户故事、ADR 或接口需要变化：

1. 停止扩大当前 slice；
2. 在 Issue 记录差异和影响；
3. 更新父 Epic/ADR 或创建新 Issue；
4. 获得维护者确认后再继续。

### 4.2 例外

临时跳过测试、绕过 Issue、直接改生成文件、把未验收代码合入主线，都必须
记录原因、风险、补偿措施和到期时间。没有记录的例外视为违规。

## 5. Agent 工作和恢复

- Agent 开始工作时先发送简短计划，结束 slice 时发送结果和证据。
- 长任务每 5–10 分钟或每个 material milestone 更新一次；状态消息不是完成。
- Agent 重启后只依赖 Issue、ADR、checkpoint、PR、review context 和 `git status`；
  不依赖聊天记忆。
- 工作树出现不属于当前 Issue 的改动时，先停下并确认归属，不得覆盖或清理。
- 多 Agent 不得同时执行同一 Task；任务 board 是唯一执行账本。

## 6. Definition of Done

一个垂直切片只有同时满足以下条件才算完成：

1. 父 Epic/ADR/Issue traceability 完整；
2. acceptance 测试和负向测试通过；
3. 旧路径兼容性已验证；
4. review context 已添加且 review 结论已处理；
5. 文档、checkpoint、commit 和证据齐全；
6. 未完成项已拆成明确的后续 Issue；
7. 若属于发布范围，已通过对应 real-environment release gate。

“代码写完”不等于“研发完成”。
