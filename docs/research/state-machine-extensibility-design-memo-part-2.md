# 状态机可扩展性与 Torcho/OpenSpec 统一工作流设计备忘录：第 2 卷（3. 双层语言与 4. OpenSpec 侧调整方案）

返回主索引：[state-machine-extensibility-design-memo.md](state-machine-extensibility-design-memo.md)。

## 3. 双层语言：Org 作者界面与类型化 IR

### 3.1 Org 作者语法原则

- 文档仍是 Org：标题、属性抽屉、列表、`~代码~`、`#+BEGIN_SRC` 块；不引入隐藏执行文本。
- 结构信息放属性抽屉与命名小节；自然语言正文用于意图、验收标准、判定 rubric 与说明，编译器不会把正文当控制流。
- 控制流字段必须可机器校验：事件名引用类型化事件源（如 `github.pull_request.opened`），守卫写受限表达式（`event.action == "opened" && ctx.repo == "org/repo"`），动作写注册引用（`action/git.apply_patch`），模型判断写 `judge` 小节并声明输出 schema，不写“如果合适就继续”这类模糊条件。
- 所有引用用稳定 ID 或名称；跨文档引用显式（`@role/Implementer@1`、`state/RunningAgent@1`），编译器解析并检测环与版本约束。

### 3.2 Org 作者示例

**类目录（项目级，`openspec/workflows/catalog.org` 或分文件）**：

```org
#+TITLE: Torcho workflow catalog
#+OPENSPEC_CATALOG_MODEL: catalog-v1

* RoleClass Architect
:PROPERTIES:
:ID: role/Architect
:VERSION: 2
:EXTENDS: role/ManagerBase@1
:LIFETIME: persistent
:PANEL_DEFAULT: lead
:PERMISSION_CEILING: planner
:REQUIRES: cap.repo.read, board.create, board.invite
:BINDS: machine/PersistentServiceSM@1
:END:
负责架构评审、任务拆分与看板组织。可创建 Swarm 看板并邀请成员。

** Properties
:PROPERTIES:
:SCHEMA:
:END:
- ~repo~：string，必填，匹配仓库名。
- ~maxMembers~：integer，1..16，默认 8。

* StateClass RunningAgent
:PROPERTIES:
:ID: state/RunningAgent
:VERSION: 1
:LABEL: active
:END:
执行代理主体工作，带超时与中断恢复。

** Contract
输入 ~task~ 与 ~binding~；输出 ~exitCode~ 与 ~summary~。

** Requires
动作 ~action/agent.run~，事件源 ~harness.status~。

* StateMachineClass EphemeralTaskSM
:PROPERTIES:
:ID: machine/EphemeralTaskSM
:VERSION: 1
:EXTENDS: machine/BaseAgentSM@1
:TRAITS: trait/Retryable, trait/LoopBounded
:END:
单个可交付任务的短命生命周期。

** States
- ~idle~ = ~state/Idle@1~
- ~executing~ = ~state/RunningAgent@1~ with ~timeoutMs = param.taskTimeoutMs~
- ~awaitingInput~ = ~state/AwaitingHuman@1~
- ~paused~ = ~state/Paused@1~
- ~completed~ = ~state/Completed@1~
- ~failed~ = ~state/Failed@1~
- ~cancelled~ = ~state/Cancelled@1~

** Transition t.start
:PROPERTIES:
:FROM: idle
:ON: event:task.admitted
:GUARD: event.taskId != null
:ACTION: action/workspace.acquire
:TO: executing
:PRIORITY: 10
:REQUIRES: workspace.write
:END:

** Transition t.retry
:PROPERTIES:
:FROM: verifying
:ON: event:acceptance.failed
:GUARD: ctx.attempts < param.maxAttempts
:ACTION: increment attempts; action/acceptance.run
:TO: executing
:PRIORITY: 40
:BUDGET: counter=attempts, max=param.maxAttempts
:END:
```

**GitHub PR 监视与处理链（change 的 `tasks.org`，workflow-v1 草案）**：

```org
#+TITLE: Tasks
#+STARTUP: num
#+OPENSPEC_TASK_MODEL: workflow-v1
#+TODO: TODO DOING WAITING | DONE CANCELLED ABORTED

* Watch new pull requests
:PROPERTIES:
:ID: 7b3f2f9c-31c4-4d6e-9a01-4b2a1f0e9c11
:KIND: watch
:MODE: continuous
:ROLE: role/PrWatcher@1
:SOURCE: github.repo:org/repo
:ON: event:github.pull_request
:FILTER: event.action == "opened" && event.pull_request.draft == false
:DEDUPE_KEY: event.deliveryId
:CURSOR: source_delivery_id
:CONCURRENCY: key=event.pull_request.number, policy=skip
:SPAWN: template:process-pr
:MAX_INSTANCES: 8
:RATE: 20/min
:END:
监听仓库新 PR；webhook 快速落盘确认，漏投递由每 10 分钟一次的对账轮询补齐。每次新 PR 以幂等键创建一条处理链。

* Process PR (template)
:PROPERTIES:
:ID: 3f9c2a1e-7c8d-4a2b-b1f0-2d5c6e7a8b90
:KIND: template
:END:
PR 处理链模板，参数 ~repo~、~number~、~headSha~。

** TODO Implement pull request
:PROPERTIES:
:ID: d1a2b3c4-5e6f-4a7b-8c90-123456789abc
:KIND: task
:ROLE: role/Implementer@1
:FILES: crates/**, tests/**
:RESOURCES: repo:org/repo
:ON: parent.spawned
:MACHINE: machine/EphemeralTaskSM@1
:PARAMS: maxAttempts=3, maxLoopIterations=3
:END:
按验收标准实现 PR 修改并保持改动在声明写域内。

*** Acceptance Criteria
相关测试通过，且改动路径都在声明的写域内。

** Loop review until approved
:PROPERTIES:
:ID: 8e7d6c5b-4a39-4f21-9b8a-7c6d5e4f3a21
:KIND: loop
:ROLE: role/Reviewer@1
:OVER: parent.task:implement
:UNTIL: event.reviewVerdict == "approve"
:BUDGET: maxIterations=3, maxWallClock=2h, maxConcurrent=1
:ON_EXHAUSTED: escalate:role/HumanReviewer
:END:
每轮实现后进行审查；超过三轮或超时升级人工，不进入无限循环。

** Watch condition: CI green
:PROPERTIES:
:ID: cc112233-4455-4667-8899-aabbccddeeff
:KIND: watch
:MODE: once
:ROLE: role/CiWatcher@1
:SOURCE: github.repo:org/repo
:ON: condition:ctx.prState == "open"
:FILTER: event.pull_request.number == parent.params.number && event.status == "success"
:BUDGET: maxWallClock=6h
:DEDUPE_KEY: event.deliveryId
:END:
等待同一 PR 的 CI 成功事件；超时则把等待实例置为失败并通知协调者。
```

### 3.3 IR 示例：实例、等待、判断与动作

编译后的实例记录与判定记录示例（运行时 schema 草案，非最终字段名）：

```json
{
  "kind": "instance",
  "instanceId": "inst_01JBK3...",
  "definitionRef": { "workflow": "workflow/pr-intake@3", "node": "task/implement", "bundleHash": "sha256:..." },
  "identity": {
    "roleRef": { "id": "role/Implementer", "version": 1, "hash": "sha256:..." },
    "smRef": { "id": "machine/EphemeralTaskSM", "version": 1, "hash": "sha256:..." },
    "groupContext": ["groupinst_01JB..."],
    "params": { "repo": "org/repo", "number": 1234, "maxAttempts": 3, "maxLoopIterations": 3 },
    "runtimeBinding": {
      "profile": { "id": "exec/claude-pi-default", "version": 4, "hash": "sha256:..." },
      "harness": "pi@0.61.0",
      "model": { "provider": "anthropic", "id": "claude-sonnet", "resolvedVersion": "..." },
      "effort": "medium",
      "toolMapHash": "sha256:...",
      "sandbox": "workspace-write",
      "credentialRefs": ["cred/github-app"],
      "budgets": { "maxTokens": 400000, "maxWallClockMs": 7200000 }
    }
  },
  "smInstance": {
    "generation": 1,
    "activeStates": [
      { "stateId": "executing", "stateInstanceId": "si_01JB...", "stateClassRef": "state/RunningAgent@1", "enteredAt": 1790000000000 }
    ],
    "context": { "attempts": 0, "loopIterations": 0, "leaseHeld": true },
    "pendingWait": { "kind": "event", "eventTypes": ["agent.finished"], "sinceSeq": 42, "timerId": null },
    "historySeq": 118
  }
}
```

判断节点记录：

```json
{
  "kind": "judgmentRecord",
  "instanceId": "inst_01JBK3...",
  "node": "judge/acceptance-summary",
  "bundleHash": "sha256:...",
  "model": { "provider": "anthropic", "id": "claude-sonnet" },
  "promptTemplateHash": "sha256:...",
  "inputHash": "sha256:...",
  "output": { "verdict": "approve", "confidence": 0.82, "reasons": ["tests green"] },
  "schema": "judgment/acceptance-summary@1",
  "spend": { "tokens": 4210 },
  "recordedAt": 1790000000500
}
```

### 3.4 编译器边界与流程

编译器（OpenSpec 包内，`torcho spec compile`）承担：

1. 解析 Org：任务/工作流节点、类目录、属性抽屉、命名小节；语法错误带文件与行号。
2. 名称解析与继承展开：RoleClass/StateClass/SMClass/GroupClass 引用、单继承与 traits 线性化、版本约束、参数默认与类型检查。
3. 能力与动作覆盖检查：SM 所需动作/能力/事件源是否被角色类与插件提供；有效权限是否满足；写域仅检查能力类型（不解析具体路径）。
4. 图校验：工作流依赖无未授权环；循环必须有预算/退出条件；触发器必须有 dedupe/cursor/overlap 策略；模板实例化参数匹配；监视必须有界或经批准的持续模式。
5. 状态机校验：继承环、状态/转移 ID 冲突、初始状态可达、终态可退/可收敛、转移确定性与优先级、封存不变量未被削弱、判断节点输出绑定与降级路径、预算上限不超操作者上限。
6. 产出内容寻址 bundle、诊断与可选的模拟结果；写 `ir/current.json` 指针仅在无错误时原子替换。

**运行时边界**：Torcho 只加载 bundle，按 IR 中的元素表与引擎内置核心机制执行；动作通过类型化 registry 调用；运行时不会执行任何 Org 文本或表达式字符串以外的代码。表达式被编译成受限 AST，运行时按节点类型求值。

### 3.5 静态校验、模拟与审批

- **静态校验**：上述第 3.4 节全部检查；`torcho spec validate --strict` 默认执行；错误码稳定，便于测试与技能引用。
- **模拟（simulate）**：给定初始事件与外部输入脚本，按 IR 求值状态转移、等待、模板实例化与预算消耗，不触碰真实终端、工作区与网络；动作以声明式效果桩代替（记录期望调用与输入）。用于作者检查循环是否终止、触发器是否重复实例化、权限是否不足。模拟结果不写运行存储。
- **审批**：定义安装与放宽预算、启用模型判断、安装插件、修改操作者上限都生成 diff 与审批记录；审批内容包含 bundleHash、变更摘要与风险项；未批准的新版本不得被新实例引用。持久角色重绑与实例迁移同样走显式命令与审计。

### 3.6 防歧义、防越权、防无限循环清单

| 风险 | 编译器检查 | 运行时保障 |
|---|---|---|
| 自由文本被当条件执行 | 只允许 `:FILTER:`/`:GUARD:`/`:UNTIL:` 的受限表达式 AST；正文与 `judge` 文本不进入求值 | 运行时只解释 IR AST，不 eval 字符串 |
| 守卫歧义 | 同 `(state,event)` 候选转移优先级全序；同优先级冲突拒绝 | 首个为真生效；无匹配保持并记录 |
| 越权 | SM 所需动作必须被角色与插件覆盖；权限上限交集检查；profile 只能降权；看板/写域操作不得由 profile 授予 | 动作前检查有效能力与授权票据；租约由资源引擎授予；强制终止与审计不可绕过 |
| 无限循环/重复实例 | 环必须带预算或退出条件；watch 必须 dedupe、并发与速率策略；预算参数不超过操作者上限 | 迭代/时间/并发/花费硬上限；超限进入显式失败/死信 |
| 版本错配 | 实例引用 bundle/类/绑定哈希；迁移计划校验 | 启动/恢复校验哈希；不匹配拒绝并要求显式迁移 |
| 状态猜测 | 状态由持久 state ID 与 activeStateSet 定义；报告与投影只引用 ID | 界面与投影不解析自然语言状态；不匹配即报错 |

## 4. OpenSpec 侧调整方案（item 137）

### 4.1 现有实现与限制

实际文件与约束见调研报告第 2.2 节：`src/core/parsers/org-tasks.ts`（模型 `leaf-v1`、六状态硬编码、每层必须为带 ID 任务、`:FILES:`/`:RESOURCES:`/`:DRIVER:`/`:ROLE:`/`:EFFORT:` 仅叶子）、`src/core/org-task-execution.ts`（入口门/交付门、证据校验、父状态派生、环与悬空依赖诊断）、`src/core/org-task-graph-store.ts`（`task-graph.json` formatVersion 1、sourceSha256 失效、锁文件）、`src/commands/task.ts`（next/start/runnable/waves/evidence/done/reopen 等）、`src/commands/validate.ts`、`schemas/spec-driven-org/schema.yaml`、`src/commands/workflow/role-contract.ts`（solo/planner/executor/verifier）。

主要限制：

- 状态集合、模型指令、节点种类写死在解析器；不能新增持久任务、服务、监视、循环、触发器等种类。
- 只有叶子执行并产生证据；父节点只聚合；没有服务/监视的完成、停止、休眠、重启语义。
- 没有运行时实例概念；`task-graph.json` 是静态图投影，不含实例、事件或游标。
- 图诊断只拒绝依赖环，没有受预算约束的循环构造，也没有“循环体内迭代实例”的表示。
- 没有守卫、事件负载 schema、触发器声明、幂等键、循环/并发/超时预算的 Org 语法。
- 角色词表与 Torcho 十词独立；类/继承/能力集合不在前端表达。

### 4.2 模型选项与推荐

| 选项 | 说明 | 利 | 弊 |
|---|---|---|---|
| 1. 保留 leaf-v1，另建 `services.org`/`watches.org`/`loops.org` | 任务文档只放任务，其他节点用新文档 | 对现有 tasks.org 改动小 | 多文档交叉引用、多套解析/校验/图渲染；用户要理解多个入口；难以表达“监视触发任务模板”的整体图 |
| 2. **升级为 `workflow-v1` 单一文档模型（推荐）** | 替换 `leaf-v1`：节点种类扩展为 task/service/watch/loop/template/gate，保留叶子任务的验收、证据、取消小节与 ID 语义；所有节点进同一依赖/实例化图并编译到统一 IR | 单一可读来源；统一图校验、CLI、渲染与 IR；未来扩展节点类型只需改编译器；可对旧模型显式拒绝 | 解析器、执行图、CLI、schema 与测试全面升级；需迁移脚本；旧工具链需同步 |
| 3. 工作流改用 YAML，Org 只写规格 | YAML 描述节点与触发器 | 结构解析简单 | 理由/验收/意图与结构分离，作者要维护两份；与现有 Org 作者习惯和技能冲突 | 

推荐选项 2，并遵循“无兼容清理”：新版本直接要求 `#+OPENSPEC_TASK_MODEL: workflow-v1`；`leaf-v1` 被拒绝并提示运行一次性迁移命令 `torcho spec migrate --to workflow-v1`（转换模型指令、保持 ID/依赖/证据、产出迁移报告，不保留旧读取路径）。旧 `task-graph.json`（formatVersion 1）由新编译器删除并重建为 v2；不提供旧版本读取回退。

节点种类与语义：

- `KIND: task`：可执行叶子（可被 template 引用）。有 `Acceptance Criteria`/`Evidence`/`Cancellation`；完成后进入 `DONE`，取消为 `CANCELLED`，失败放弃为 `ABORTED`；证据仍以 `CRITERIA_SHA256` 绑定；任务状态写回由运行投影协议完成。
- `KIND: service`：持久角色/服务的定义；声明 `ROLE`、`MACHINE`、`PARAMS`、触发器、初始参数、重启策略、交付节奏；不以 Acceptance Criteria 判定完成，完成语义为显式 `retire`/`stop`（定义层可标记 `RETIRE_ON:` 条件，如仓库归档）；默认 `never` 回收，休眠不占进程。
- `KIND: watch`：监视节点；`SOURCE`、`ON`、`FILTER`（确定性表达式）、`DEDUPE_KEY`、`CURSOR`、`RECONCILE`（对账周期）、`MODE: continuous|once`、`SPAWN`（模板/任务/循环）、`CONCURRENCY`、`RATE`、`MAX_INSTANCES`、`BUDGET`；连续监视不进入任务 `DONE`，仅 `retired`/`disabled` 终止；一次性监视触发完成或超时后终态。
- `KIND: loop`：迭代/重复构造；`OVER` 目标、`UNTIL` 确定性退出条件、`BUDGET`（`maxIterations`、`maxWallClock`、`maxConcurrent`、`maxSpend` 至少一项有限且受操作者上限约束）、`ON_EXHAUSTED`（失败/升级人工/死信）；循环每次迭代生成带自己实例 ID 的子实例并链接父实例；不允许隐式无限循环，`continuous` 只能用于 watch/service 并需显式持续授权。
- `KIND: template`：参数化模板，不直接执行，由 watch 的 `SPAWN`、循环或父节点实例化；参数 schema 在属性抽屉或 `** Parameters` 小节声明；实例化参数与版本固定。
- `KIND: gate` / 父节点：组织、入口门、交付聚合；保留 leaf-v1 的入口/交付派生逻辑并推广到混合子树。

`workflow-v1` 追加属性与小节：

- 通用：`:KIND:`（缺省 task）、`:ROLE:`（兼容角色提示语义保留，但不再只是弱提示：引用 `role/<Name>@version`；缺失时用默认执行角色）、`:MACHINE:` 与 `:PARAMS:`、`:ON:`/`:FILTER:`/`:GUARD:`/`:UNTIL:`、`:BUDGET:`、`:REQUIRES:`（声明所需能力/动作，编译器校验）、`:SOURCES:`。
- 触发器可在属性抽屉写单行简写，也可用 `** Triggers` 小节列多个类型化触发器块（Org 列表/子标题均可，推荐属性抽屉内简写 + 子块详细字段）。
- 机器判断写 `** Judge` 小节：声明 `id`、输入绑定、rubric 文本、输出 schema 引用、模型能力要求、预算与降级路径；文本是 rubric，不是可执行条件。
- 证据小节与取消小节对 task 保持现状；service/watch 可用 `** Runbook`、`** Delivery` 说明，不伪造 Acceptance Criteria。

### 4.3 实例化与完成/取消/重启语义

| 概念 | 定义层（OpenSpec） | 运行层（Torcho） |
|---|---|---|
| 任务实例 | task 定义 + 版本 | 每次派发创建 instanceId/runId，绑定 bundleHash 与 run attempt |
| 服务实例 | service 定义 + 角色/状态机绑定 | 持久 `serviceInstanceId`，心跳、休眠、游标、generation；不随任务收割 |
| 监视实例 | watch 定义 + 源/过滤/去重/游标 | 订阅与对账游标、去重窗口、触发计数、背压状态 |
| 循环实例 | loop 定义 + 预算/退出条件 | 迭代父实例 + 每次迭代子实例，计数、时间、花费硬上限 |
| 完成 | task 经证据与门校验后 DONE；watch 一次性触发后完成；loop 退出条件满足或预算耗尽按策略终止；service 显式 retire | 状态机到终态并写审计；投影器把终态事实写回 OpenSpec |
| 取消 | 写 `Cancellation` 理由或显式命令 | 取消事件传播到子实例；释放租约/终端；保留报告与历史；已取消任务不可被普通投影改回 DONE |
| 重启 | 定义声明重启策略（次数、退避、重启条件） | 进程/终端重启走 generation fence；策略耗尽进入失败/死信；显式 `reopen` 创建新 attempt 并链接旧证据 |
| 幂等实例化 | `SPAWN`/触发器声明幂等键字段（如 deliveryId、PR number、correlationKey） | 建实例前查幂等键；重复事件返回已有实例引用；并发触发按 `skip|queue|cancel` 策略处理 |

**防无限图校验（编译器）**：

- 依赖边（`DEPENDS_ON`/`parent`/实例化边）必须无环；任何 SCC 只允许出现在 `loop` 节点边界内部，且该 loop 必须声明至少一个有限预算或可判定的退出守卫；
- `loop` 的 `UNTIL` 表达式类型必须为布尔，只能引用事件/上下文声明字段；`ON_EXHAUSTED` 必须存在；
- watch 的 `MODE: continuous` 必须声明 `DEDUPE_KEY`、`CONCURRENCY`/`RATE`、`MAX_INSTANCES` 至少两项且不超过操作者上限；一次性 watch 必须有 `BUDGET.maxWallClock`；
- task 模板实例化必须有参数 schema 且所有必填参数可推导；
- 图节点数与边数上限、单次编译的实例化扇出上限由操作者配置提供，编译器拒绝超限图。

### 4.4 Org 语法与 CLI、validate、task next/graph/ready 的同步

- `validate --strict`：同时校验工作流文档与类目录；输出结构化诊断（`code`、`path`、`line`、`positions`），包含既有 `dependency_cycle`/`dangling_dependency` 与新增 `loop_unbounded`、`watch_unbounded`、`transition_ambiguous`、`capability_uncovered`、`inheritance_cycle`、`parameter_invalid`、`ir_version_unsupported`。
- `compile`：`torcho spec compile --change <name> [--out <dir>]` 产出 IR bundle 与清单；`--check` 只校验不写。
- `simulate`：`torcho spec simulate --change <name> --events <file>`，在无副作用模式下生成轨迹报告。
- `task list/current/show/next/start/done/evidence/cancel/reopen/ready`：只作用于 `KIND: task` 叶子；`task next` 继续返回单个下一个可执行任务及角色契约，`--runnable --waves` 继续以叶子任务为单位；遇到 service/watch/loop 节点时明确返回“非任务节点，改用 workflow status/service 命令”，不静默忽略。
- `workflow status`：只读显示定义节点种类、就绪性、运行投影摘要（不直接改状态）。
- `graph`：渲染混合图（节点按 KIND 区分形状/颜色，触发器与循环边有标记），`--json` 输出 v2 图文档，`--ir` 输出对应 bundle；`--serve` 复用现有可视化服务。
- `service` / `watch` / `loop` 定义查询：`torcho spec service list/show` 等只读命令帮助编辑；启动/停止/重试运行实例由 `torcho service`/`watch`/`loop`/`instance` 子命令负责（运行时唯一写者）。
- 运行投影入口：`torcho spec runtime project`（内部/高级命令，校验幂等键与 CAS，写入证据与状态）；普通用户不手工调用。
- 角色契约：保留 `solo/planner/executor/verifier` 作为任务执行角色合同；项目角色由类目录定义，`task next --start` 同时返回角色类引用解析出的要求与可用执行 profile 列表。
- 技能与文档：`schemas/spec-driven-org/schema.yaml` 更新模板与指令；OpenSpec 技能与 Torcho 手册同步更新；旧模型指令与示例删除。

### 4.5 版本迁移与无兼容清理

- 模型标识：`leaf-v1` → `workflow-v1`，旧值报错并给迁移命令；不提供双读。
- IR：`irVersion: torcho.ir/v1` 精确匹配；类定义 `version` 单调递增，实例固定哈希；不向后兼容旧格式。
- 图缓存：`task-graph.json` formatVersion 1 直接删除重建为 v2（含 bundleHash、节点 kind、实例引用占位）；旧缓存损坏不读取。
- 迁移命令：一次性读取旧 `tasks.org`、`task-graph.json` 与证据记录，保留 `:ID:`、依赖、验收/证据/取消、角色提示，补齐默认 `KIND: task` 与默认机器绑定，产出迁移报告与新文档；旧文件不保留兼容读取路径。主人确认后可在同一发布删除旧解析器与旧测试夹具。

