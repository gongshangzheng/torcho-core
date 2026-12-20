# 状态机可扩展性与 Torcho/OpenSpec 统一工作流设计备忘录（item 136）

日期：2026-12-17。配套调研事实与来源见 `state-machine-extensibility-research.md`。本备忘录给出推荐模型、Org/IR 字段示例、校验清单、职责分工、实现代价与待主人决策问题。范围不实现代码；OpenSpec 侧改动由 item 137 跟踪。

## 0. 结论摘要

1. **统一产品，但事实源分层。** 把 OpenSpec 当作 Torcho 的语言/规格/编译器前端，把 `torcho-core` 当作运行时与资源引擎；`torcho` 作为唯一用户入口。定义与变更由 OpenSpec 管理，运行实例、事件、等待、游标与审计由 Torcho 状态存储管理。两者通过版本化、内容寻址的类型化 IR 耦合，运行时不解析 Org、不执行自由文本。
2. **两层语言。** Org/自然语言是作者界面；编译产物是唯一运行时语义来源。自然语言只出现在说明、验收标准、提示模板和判定规则文本中；任何影响控制流的东西（事件、条件、守卫、动作、预算、权限引用）都必须编译成类型化字段，经静态校验后才能执行。
3. **一切可扩展对象都是类 + 实例。** `RoleClass`、`StateClass`、`StateMachineClass`、`GroupClass`、`SwarmTemplate` 都属于定义修订；`RoleInstance`、`SMInstance`、`GroupInstance`、`Run`/`TaskInstance` 属于固定版本的运行实例。类可单继承加 traits，可参数化；核心安全与生命周期不变量封存不可删改；实例在创建或入队时固定解析后的类版本、参数与运行时绑定，热更新不影响活跃实例，迁移必须显式。
4. **确定性与判断分离。** 守卫是受限、纯、线性时间的类型化表达式；LLM 判断是显式节点，输出结构化 decision 事件，再作为守卫输入。SM 只声明需要什么动作、能力与事件源，不授予权限；权限按核心不变量、插件批准、角色类上限、父级委托、实例配置取交集，实际写权限由资源引擎按租约与冲突检查授予。
5. **持久角色与短命角色由类和绑定声明。** 持久角色（服务、监视、管理器）无任务完成收割语义，有心跳、休眠、游标和重启恢复；短命角色绑定可完成的任务，任务验证完成或取消即收割运行记录。`Profile` 只是实例的 instruction/skills/降权叠加，不改变生命周期、面板默认或看板权限；Architect/Manager 的看板创建与邀请权限来自角色权限类/能力，不来自 profile。
6. **OpenSpec 增加持久节点、触发器、循环与条件监视，但保持单一可读任务文档。** 推荐把 `leaf-v1` 升级为无兼容负担的 `workflow-v1` 模型（item 137）：节点类型区分 task/service/watch/loop/gate，触发器、循环预算、机器绑定与条件写成 Org 属性与小节，编译到统一 IR；循环必须受预算约束，依赖与转移图必须无未授权环；运行实例由 Torcho 创建和持有，OpenSpec 只接收带幂等键与 CAS 校验的运行投影。
7. **最高权限由人默认持有，可显式授予代理。** 区分 `RoleClass`、`Principal`/`Holder` 与 `RuntimeBinding`：人由 UI/通知/签批适配器承载，代理由模型/harness 承载。`AuthorityRole`/`Sovereign`/`OwnerRole` 默认由 HumanPrincipal 持位，`Architect` 是受委托的协调角色（宰相），不能自批或自行取得最高权；审批是状态机中的 `AwaitingAuthority` 持久节点，绑定方案摘要与版本，变更即失效重批，禁止自批，不响应不自动通过；代理持位需显式授权与审计，且不能修改自身权限或核心状态机；Operator 安装根与业务权威分离。
8. **先统一 schema 与编译器，再替换运行时。** 分期交付：IR 与校验器 → 类注册与解析 → 持久实例与事件管线 → OpenSpec 投影与统一 CLI/安装。避免先做兼容层再返工。

## 1. 统一产品架构

### 1.1 两个仓库的当前边界

| 方面 | OpenSpec（`/Volumes/LEGION_PSSD/code/openspec`） | Torcho（当前工作树 `torcho-core`） |
|---|---|---|
| 语言与构建 | TypeScript ESM，Node ≥ 22.20.0，`tsc` 构建，Bun 编译独立二进制 | Rust 2024 workspace，`herdr-core` 与 `torcho` 两个二进制 |
| 核心职责 | 规格、变更文档、Org 任务模型、任务图与证据、校验、CLI 工作流角色契约 | 终端运行时、工作区/租约、运行记录与转移、Swarm 看板、报告与审计 |
| 集成方式 | 被 Torcho 以子进程调用 `openspec task graph` 与 `validate --strict`，输出 JSON | 解析 JSON，不读 Org、不写任务状态 |
| 安装 | `install.sh`/`install.ps1`、npm、Homebrew、Nix；独立二进制用 Bun 编译 | `scripts/install-local.sh`、`distribution/install.sh`、macOS/Windows 分发 |
| 技能与文档 | `schemas/spec-driven-org/templates/`、skills | `crates/herdr-core/src/skill/*.md`、`torcho --skill`、`skill install/check` |

当前集成是“运行时进程调用规划器 CLI”的弱契约：Torcho 需要知道 `task graph --json` 的字段与诊断结构，OpenSpec 不知道 Torcho 的运行状态、版本与权限模型。统一产品要把这条子进程契约替换为单一 IR 契约。

### 1.2 目标职责边界

- **OpenSpec（语言与定义层）**：Org 作者语法、规格与变更文档、类目录（角色/状态/状态机/群组/动作声明）、静态校验与编译、模拟与审批记录、定义版本与迁移计划、把运行投影幂等写回任务文档。不创建 worktree、不持有租约、不驱动运行状态。
- **torcho-core（运行时与资源层）**：加载已安装的编译 bundle、实例化角色与状态机、调度事件/定时器/等待、执行动作与沙箱、授予与回收写域租约、工作区生命周期、看板/面板、心跳/休眠/重启/收割、不可变审计与报告。不解析 Org、不编辑定义。
- **统一 CLI 与文档**：用户面对 `torcho`。规划子命令归 `torcho spec ...`，运行子命令保持现有 `delegate/graph/role/swarm/...` 并增加 `service/watch/workflow/event/instance`；技能与手册统一由 `torcho` 分发。

### 1.3 仓库、包与二进制结构选项

| 选项 | 形态 | 优点 | 代价 | 结论 |
|---|---|---|---|---|
| A. 合并 monorepo | 单仓：`crates/herdr-core`、`packages/openspec`、`schema/ir/`、`skills/`、`distribution/`；统一版本号与发布 | 单一 IR schema 可生成 Rust 与 TS 类型；一次发布同步版本；共享 CI、技能与安装器；跨层测试同一提交 | 迁移仓库历史与 CI；Rust/Node 两套工具链；仓库体积增大 | **推荐目标** |
| B. 双仓 + 版本化契约包 | 保留两仓，独立发布 `@torcho/ir` schema 包；OpenSpec 产出 IR，Torcho 按 `irVersion` 兼容窗口加载 | 迁移成本最低，各自节奏独立 | 版本错配风险；发布与安装仍要用户理解两个产品；共享类型靠发布同步 | 过渡方案 |
| C. 把编译器用 Rust 重写 | OpenSpec 的解析/校验/编译全部重写进 Rust | 单一二进制、无 Node 依赖 | 工作量最大；与现有 TypeScript CLI/测试/技能生态分叉；双实现期长 | 不推荐 |

**推荐实施路径**：先按 B 冻结 `schema/ir/v1` 与错误码，再在下一阶段把 OpenSpec 移入 Torcho monorepo（A）。编译器在可预见阶段保持 TypeScript，随发布以现有 Bun 独立二进制方式打包进 Torcho 发行包，由 `torcho spec` 子命令转发；运行时只读编译产物，绝不依赖编译器进程在线。这样既满足“统一入口与安装”，又不把 Rust 运行时绑死在 JS 引擎上。若主人要求最终单一可执行文件，可把 Bun 二进制作为发行包内部组件校验哈希后调用，成本远低于重写编译器。

### 1.4 单一语义模型与 IR

所有定义共享一套标识、版本、错误与数据模型，编译为内容寻址的 bundle：

- 标识：`DefId = "<kind>/<name>"`（kind 为 `role|state|machine|group|workflow|action|trigger` 等）；实例 ID 用时间有序 ULID，带 `instanceEpoch`/`generation` 防陈旧写入者。
- 版本：定义 `version` 为整数单调递增；bundle 有 `bundleVersion`（整数）与 `bundleHash`（规范化 JSON 的 SHA-256）。实例引用 `{id, version, hash}`，哈希不匹配即拒绝恢复。
- 错误：统一 `{code, message, path?, hint?, detail?}`；编译器、运行时、投影共用错误码命名空间（如 `ir.type_mismatch`、`sm.transition_ambiguous`、`cap.denied`、`event.duplicate`）。
- 时间：所有时间戳为 Unix 毫秒加单调序号；表达式不直接读取墙钟，由运行时注入 `now`。
- 数据：所有参数与事件 payload 用 JSON Schema 2020-12 描述；类型化 IR 校验通过后再生成运行时结构。

IR bundle 顶层示例：

```json
{
  "irVersion": "torcho.ir/v1",
  "bundle": {
    "id": "bundle_01JB...",
    "version": 17,
    "hash": "sha256:...",
    "compiledAt": "2026-12-17T08:00:00Z",
    "sources": [{ "path": "openspec/changes/pr-intake/tasks.org", "sha256": "..." }]
  },
  "catalog": {
    "actions": [{ "id": "action/git.apply_patch", "version": 2, "provider": "plugin/git-tools@1.4.0" }],
    "states": ["state/Idle@1", "state/RunningTask@1"],
    "machines": ["machine/PersistentWatchSM@1", "machine/EphemeralTaskSM@1"],
    "roles": ["role/PrWatcher@2", "role/Implementer@1"],
    "groups": ["group/PrIntakeBoard@1"]
  },
  "workflows": ["workflow/pr-intake@3"],
  "policies": {
    "operatorCeilings": { "maxConcurrentInstances": 32, "maxLoopIterations": 50 }
  }
}
```

运行时只接受 `irVersion` 精确匹配（不做旧版本兼容读取）；定义修订与运行实例的绑定不可变。

### 1.5 唯一事实来源与写入者

必须区分三类事实，避免双写：

1. **定义事实**：Org 文档、类目录、规格。唯一写入者是 OpenSpec（`torcho spec` 命令）。编译产物 `ir/bundle-<hash>.json` 与 `ir/current.json` 指针同样由 OpenSpec 原子写入。
2. **运行事实**：实例、状态机当前状态集合、等待、事件收件箱、去重表、游标、租约、工作区、动作效果、判定结果、审计。唯一写入者是 Torcho daemon 的有序单写者。
3. **任务文档投影**：`tasks.org` 中的状态、证据、完成时间。唯一写入者仍是 OpenSpec 命令，输入是 Torcho 产生的带幂等键的事实包。

推荐写入协议（outbox + 幂等投影 + CAS）：

- Torcho 在一次状态转移提交时，在同一原子批次写入运行记录、事件日志与 outbox 记录（`projectEventId` 唯一）。
- 后台投影器调用类型化入口 `torcho spec runtime project --input <packet> --json`（或对应 RPC）。packet 包含 `instanceId`、`transitionSeq`、`instanceEpoch`、`bundleHash`、`taskId`、`targetState`、`evidence?`、`runRef`、`reportedAt`。
- OpenSpec 校验 `bundleHash` 与 `sourceSha256` 的新鲜度（CAS）：若文档已被手工编辑则拒绝并返回当前 revision；若该 `projectEventId` 已应用则返回已应用（幂等）；否则原子写 `tasks.org` 并在证据记录中写入 `PROJECTED_EVENT_ID` 与 `RUNTIME_INSTANCE`。
- 投影成功后 Torcho 记录 `projectedSeq`；失败则按退避重试，超过阈值进入死信并提示人工处理。人工编辑与运行投影冲突不静默覆盖：以 OpenSpec 拒绝为信号，交协调者决定以哪边为准。
- 反向禁止：运行时不得直接写 `tasks.org`；OpenSpec 不得直接改写 Torcho 实例状态，只能调用 Torcho 类型化命令（如 `instance cancel`）。

**备选**：运行状态只存 Torcho，OpenSpec 不写回 `tasks.org`，`openspec task show` 通过可选的只读运行快照显示。代价是任务文档看不到当前进展，用户需要在两个视图间切换；收益是彻底消除投影冲突。推荐先做协议化投影，并把“只读快照模式”保留为 Operator 可选项。

## 2. 概念元模型

### 2.1 基类树与两条平行体系

两个独立但互相绑定的类体系：

- `RoleClass` 描述“谁来做”：身份、生命周期类别、能力与权限上限、属性、instruction/skills、绑定的状态机、面板默认、群组能力。
- `StateMachineClass` 描述“怎么运转”：状态集合、复合与并发结构、转移、事件与守卫、动作需求、预算与超时、报告模板。

`RoleClass` 通过 `binds: StateMachineClass@version` 绑定状态机，并声明状态机所需动作、能力、事件源由谁提供。状态机不授予权限；角色类不内嵌状态机实现细节。

内置抽象基类：

- `Agent`：抽象根，所有角色的公共属性（`title`、`description`、`instructions`、`skills`、`panelDefault`、`reportTemplate`）。
- `ManagerBase`：持久型管理角色，具备委派、看板创建/邀请、成员管理声明的扩展点。
- `EphemeralExecutionBase`：短命执行角色，绑定 `EphemeralTaskSM`，任务完成即收割。
- `ResearchBase`：短命研究工作角色，默认只读能力，可升级为持久监视角色时通过继承 `PersistentServiceBase` 或组合 trait。
- `PersistentServiceBase`：持久服务/监视角色，具备休眠、游标、心跳、重启恢复语义。

内置八个工作角色作为内置子类：`Architect`、`Planner`、`Executor`、`Reviewer`、`Explorer`、`Tester`、`Writer`、`Researcher`；`Coordinator` 归入 `ManagerBase` 分支；`Worker` 保留为权限词与通用基类。当前 `WorkRole` 十词与权限上限映射在此落地，但生命周期与面板默认从类属性读取，不再由角色名硬编码推断。

### 2.2 RoleClass 与 RoleInstance

`RoleClass` 关键字段（IR 示意）：

```json
{
  "kind": "roleClass",
  "id": "role/Implementer",
  "version": 1,
  "abstract": false,
  "extends": "role/EphemeralExecutionBase@1",
  "traits": ["trait/BoardMember"],
  "lifetime": "ephemeral",
  "panelDefault": "none",
  "reclaim": { "policy": "when_done", "harvest": "close_record" },
  "permissionCeiling": "worker",
  "capabilities": {
    "provides": ["workspace.write", "action/git.apply_patch", "event/pr.opened"],
    "requires": ["cap.repo.read", "cap.repo.write_scoped"]
  },
  "binds": {
    "machine": { "ref": "machine/EphemeralTaskSM", "version": 1, "params": { "maxAttempts": 3 } }
  },
  "properties": {
    "schema": {
      "type": "object",
      "properties": {
        "repo": { "type": "string", "pattern": "^[\\w.-]+/[\\w.-]+$" },
        "concurrency": { "type": "integer", "minimum": 1, "maximum": 4, "default": 1 }
      },
      "required": ["repo"],
      "additionalProperties": false
    },
    "mutability": { "repo": "immutable", "concurrency": "rebindable" }
  },
  "instructions": { "template": "role-default", "vars": ["repo", "concurrency"] },
  "skills": ["torcho", "openspec"],
  "runtimeRequirements": {
    "harnessFeatures": ["shell", "git", "wait", "session.resume"],
    "modelCapabilities": ["tool_use", "structured_output", "context>=64k"],
    "toolClasses": ["repo", "tests"],
    "context": { "workspace": "required", "transcript": "resumable" }
  }
}
```

`RoleInstance` 保存解析后的快照：

```json
{
  "instanceId": "roleinst_01JB...",
  "classRef": { "id": "role/Implementer", "version": 1, "hash": "sha256:..." },
  "generation": 2,
  "parentInstance": "roleinst_01JA...",
  "groupContexts": ["groupinst_01JC..."],
  "lifecycle": "ephemeral",
  "props": { "repo": "org/repo", "concurrency": 2 },
  "effectiveCapabilities": ["workspace.write", "action/git.apply_patch"],
  "permissionCeiling": "worker",
  "runtimeBindingRef": "binding_01JD...",
  "profileOverlay": { "instructions": "role override text", "skills": ["torcho"], "permission": "reviewer" },
  "smInstanceId": "sminst_01JE...",
  "boundTaskOrService": { "workflowNode": "task/pr-1234-review" },
  "createdAt": "2026-12-17T08:01:00Z"
}
```

规则：

- **手写 Profile 的边界**：`.torcho/roles/<role>.md` 与用户级 profile 只允许写 instruction 正文与 `skills`，以及把 `permission` 下调（不得超过类上限）。不允许设置 `lifetime`、`reclaim`、`panelDefault`、看板权限、状态机或能力集合。现有 profile 解析器已只认 `permission` 与 `skills`，未知键忽略；新设计应把未知键改为报错或至少不产生语义，并在文档中明确 profile 不参与生命周期与面板默认。生命周期、面板默认、看板权限全部来自 `RoleClass` 与操作授权。
- **持久与短命**：`lifetime: persistent` 的角色绑定 `PersistentWatchSM`/`PersistentServiceSM`，不随任务完成收割；必须声明心跳、休眠激活方式、游标与重启策略。`lifetime: ephemeral` 的角色随任务实例创建，在任务验证完成或取消后由 `when_done` 回收并关闭记录。回收只处理运行记录与角色挂载文件，不删除工作区；工作区仍由协调者按六项门禁预检后移除。
- **内置角色默认值**：`Architect`、`Planner`、`Coordinator` 映射为持久管理器类；其余八个映射为短命类，保持当前默认行为，但改由类属性表达。允许实例级 `--survival`/`--reclaim-policy` 覆盖时写入审计，不允许类外默认推断。

### 2.3 StateClass 与 StateMachineClass

**StateClass** 把状态行为做成可复用、可参数化、可继承的定义：

```json
{
  "kind": "stateClass",
  "id": "state/WaitingForReview",
  "version": 1,
  "abstract": false,
  "paramSchema": {
    "type": "object",
    "properties": {
      "timeoutMs": { "type": "integer", "minimum": 1000, "maximum": 86400000, "default": 3600000 },
      "maxReminders": { "type": "integer", "minimum": 0, "maximum": 5, "default": 2 }
    },
    "additionalProperties": false
  },
  "contract": {
    "input": { "type": "object", "properties": { "pr": { "type": "integer" } } },
    "output": { "type": "object", "properties": { "verdict": { "enum": ["approve", "changes", "abandon"] } } }
  },
  "hooks": {
    "onEnter": [{ "hook": "notify.reviewers", "kind": "action", "ref": "action/board.post" }],
    "onExit": [{ "hook": "emit.reviewed", "kind": "emit", "event": "pr.reviewed" }]
  },
  "localEvents": ["pr.review.submitted", "timer.expired"],
  "invariants": [
    { "id": "no_merge_without_lease", "expr": "ctx.leaseHeld == true", "severity": "error" }
  ],
  "defaults": {
    "timeoutMs": "param.timeoutMs",
    "retry": { "maxAttempts": 1, "backoff": "exponential" }
  },
  "requires": {
    "actions": ["action/board.post"],
    "capabilities": ["board.post"],
    "eventSources": ["github.pull_request_review"]
  },
  "contextProjection": ["pr", "reviewers"],
  "reportTemplate": "review-state-card"
}
```

**StateMachineClass** 组合同一状态机内的状态实例、初始状态、转移与预算参数：

```json
{
  "kind": "stateMachineClass",
  "id": "machine/EphemeralTaskSM",
  "version": 1,
  "abstract": false,
  "extends": "machine/BaseAgentSM@1",
  "traits": ["trait/Retryable", "trait/LoopBounded"],
  "paramSchema": {
    "type": "object",
    "properties": {
      "maxAttempts": { "type": "integer", "minimum": 1, "maximum": 10, "default": 3 },
      "maxLoopIterations": { "type": "integer", "minimum": 1, "maximum": 50, "default": 5 }
    },
    "additionalProperties": false
  },
  "states": {
    "idle": { "stateClass": "state/Idle", "version": 1, "params": {} },
    "executing": { "stateClass": "state/RunningAgent", "version": 1, "params": { "timeoutMs": "param.taskTimeoutMs" } },
    "awaitingInput": { "stateClass": "state/AwaitingHuman", "version": 1, "params": {} },
    "paused": { "stateClass": "state/Paused", "version": 1, "params": {} },
    "verifying": { "stateClass": "state/Verifying", "version": 1, "params": {} },
    "completed": { "stateClass": "state/Completed", "version": 1, "params": {} },
    "failed": { "stateClass": "state/Failed", "version": 1, "params": {} },
    "cancelled": { "stateClass": "state/Cancelled", "version": 1, "params": {} }
  },
  "initial": "idle",
  "transitions": [
    {
      "id": "t.start",
      "from": "idle",
      "on": { "event": "task.admitted" },
      "guard": "event.taskId != null",
      "action": [{ "kind": "call", "ref": "action/workspace.acquire" }],
      "to": "executing",
      "priority": 10,
      "requires": { "capabilities": ["workspace.write"] }
    },
    {
      "id": "t.ask",
      "from": "executing",
      "on": { "event": "agent.needs_input" },
      "guard": "event.reason == 'clarify'",
      "action": [{ "kind": "emit", "event": "human.question" }],
      "to": "awaitingInput",
      "priority": 20
    },
    {
      "id": "t.resume",
      "from": "awaitingInput",
      "on": { "event": "human.answer" },
      "guard": "true",
      "action": [{ "kind": "resume", "session": "agent" }],
      "to": "executing",
      "priority": 20
    },
    {
      "id": "t.settle",
      "from": "executing",
      "on": { "event": "agent.finished" },
      "guard": "event.exitCode == 0",
      "action": [{ "kind": "call", "ref": "action/acceptance.run" }],
      "to": "verifying",
      "priority": 30
    },
    {
      "id": "t.retry",
      "from": "verifying",
      "on": { "event": "acceptance.failed" },
      "guard": "ctx.attempts < param.maxAttempts",
      "action": [{ "kind": "increment", "field": "attempts" }],
      "to": "executing",
      "priority": 40,
      "budget": { "counter": "attempts", "max": "param.maxAttempts" }
    },
    {
      "id": "t.loop",
      "from": "executing",
      "on": { "event": "review.feedback" },
      "guard": "ctx.loopIterations < param.maxLoopIterations && event.mustFix == true",
      "action": [{ "kind": "increment", "field": "loopIterations" }],
      "to": "executing",
      "priority": 35,
      "budget": { "counter": "loopIterations", "max": "param.maxLoopIterations" }
    },
    {
      "id": "t.pass",
      "from": "verifying",
      "on": { "event": "acceptance.passed" },
      "guard": "event.evidenceValid == true && ctx.leaseHeld == true",
      "action": [{ "kind": "emit", "event": "task.delivered" }],
      "to": "completed",
      "priority": 50,
      "requires": { "capabilities": ["evidence.record"] }
    }
  ],
  "extensionPoints": {
    "overridableHooks": ["onEnter:awaitingInput"],
    "insertableStates": ["executing"],
    "sealedTransitions": ["sealed.terminate", "sealed.pause", "sealed.recover", "sealed.harvest"]
  },
  "reporting": { "card": "ephemeral-task-card", "metrics": ["attempts", "wallClockMs", "tokenSpend"] }
}
```

设计要点：

- **状态身份**：运行实例持久化 `activeStateSet`（支持并行/复合状态时为集合）与每个活跃状态的 `stateInstanceId`、`StateClass@version`、解析参数；恢复、审计与界面都读持久状态 ID，不靠自然语言推断。转移只依据 `(activeStateSet, eventType, event payload, context, now)` 计算。
- **状态分类**：内置基类提供 `active`（执行中）、`waiting`（等事件/定时器/条件）、`asking`（等人或授权，对应 A2A 的 `input-required`/`auth-required`）、`paused`（可恢复停放）、`terminal`（`completed`/`failed`/`cancelled`/`abandoned`）语义标签；用户可新增具体状态，但必须落在这些标签之一，终态集合与强制终止/暂停/收割守卫由核心封存。
- **状态身份与转移确定性**：事件到达后按当前状态收集候选转移，先按显式优先级排序；编译期要求同一 `(state, event)` 上的候选转移要么守卫互斥可判定（如不同事件类型/不同源状态），要么优先级严格全序且无相同优先级冲突；无法证明时编译拒绝。运行期按序求值确定性守卫，第一个为真者生效；无匹配则保持当前状态并记录 `no_match` 事件，不隐式丢弃或猜测。
- **模型判断**：判断节点声明为状态机中的 `judgment` 节点或状态内 `onEnter` 判断步骤，输出必须匹配声明 schema 的 `decision.*` 字段；随后由普通确定性转移/守卫消费。判断节点至少有一条默认/超时/拒绝路径；不得直接执行写动作。
- **循环与并发**：允许的环必须经过显式 `budget` 计数、`until` 退出守卫或定时窗口之一；`parallel`/`fork` 区域用状态集合表达，汇合需声明 join 条件与超时；循环预算上限由操作者上限与角色类参数取小。超出预算转入显式失败/死信路径，不允许静默继续。
- **继承规则**：单继承加 traits 线性化。重复状态名或转移 ID 冲突即报错；子类可增加状态、增加转移、在 `overridableHooks` 白名单内覆写 hook 绑定、给未绑定参数填值、在 `insertableStates` 位置插入子状态；不能删除或改向 `sealedTransitions`，不能降低父类不变量的强度，不能把状态标签从终态改成非终态。

### 2.4 可调整与不可调整边界：sealed / invariant / extension point

| 领域 | 状态 | 机制与理由 | 校验点 |
|---|---|---|---|
| 持久化与事务提交、幂等键、事件去重、恢复协议 | sealed（核心封存） | 任何类不得改写提交顺序、崩溃恢复、去重与补偿协议；否则无法保证至多一次效果与可恢复性 | IR 不得声明同名状态/动作；运行时在每次提交重新校验 |
| 身份认证、权限计算与封顶、凭据与秘密 | sealed | 权限由核心按能力交集计算；秘密只以引用出现；状态机与插件不可读原始密钥 | 编译拒绝类中 `secret` 字面量和权限自授权；运行时检查授权票据 |
| 事件投递、等待、游标、心跳与租约 | sealed | 等待与游标是持久运行时的唯一恢复依据；伪造会让实例失联或重复消费 | 只能通过受限动作 `acquire/release/emit/await` 使用 |
| 审计、报告真实性与证据 | sealed | 报告与证据不可由用户状态覆盖；审计记录只追加 | 类只能选择报告模板，不能关闭审计字段 |
| 写域/租约/合并/删除与强制终止、暂停、收割守卫 | sealed | 资源安全边界；SM 可通过动作申请但授予由资源引擎决定 | 动作只能引用已注册 `workspace.*`/`lease.*`；核心守卫优先于类规则 |
| 状态身份、终态判定、转移确定性与恢复入口 | invariant（不变量） | 用户可扩展状态与转移，但必须保留确定性、可达性、终态语义与恢复入口 | 编译器验证 + 运行时二次校验关键不变量 |
| 工作子状态、命名状态机、转移、确定性守卫、触发器、动作绑定、超时/重试/退避/预算、报告/状态卡模板、复合状态与 traits | extension point（可扩展） | 用户与插件的自由度集中在这里；编译期完整校验 | 下表校验清单 |
| 循环/并发/超时/资源预算 | 受限可配置 | 只能在操作者上限内收紧；放宽需操作者审批并记录新上限 | 参数 schema 含最大值且编译器对照操作者上限 |
| 动作注册与命令 | 受限可配置 | 需插件审批与能力声明；动作 ABI 类型化；不得注册任意脚本守卫 | manifest 审批、签名/哈希固定、沙箱能力检查 |
| 模型判断节点 | 显式且受限 | 只能以声明节点存在，有输出 schema、预算与降级路径 | 编译器要求 judgment 输出绑定到确定性守卫 |

**扩展点声明机制**：基类用 `sealed: true` 标记封存状态/转移/钩子名；用 `invariants` 声明必须保持的谓词；用 `extensionPoints` 列出可覆写 hook、可插入子状态位置与允许新增的转移模板；编译器按“子类效果 ⊆ 父类允许效果”检查。运行时另有硬编码核心守卫（例如强制终止边 `sealed.terminate` 任何时候可被协调者触发并写入审计；收割前检查租约与运行记录；证据只能由带令牌的受试者上报）。

### 2.5 权限、写域与 Groups/Swarms

**能力集合是交集，不是并集**：

```
EffectiveCaps(instance) =
  CoreInvariants
  ∩ PluginApprovedCaps(installed manifest hashes)
  ∩ RoleClass.capabilityCeiling
  ∩ ParentDelegationCaps(parent instance / task spec)
  ∩ InstanceConfigCaps(profile lowering + operator policy)
```

- `StateMachineClass` 与 `StateClass` 的 `requires.actions/capabilities/eventSources` 必须被 `RoleClass.provides`、已批准插件、群组上下文与事件源提供方覆盖，否则编译失败。SM 不授予任何权限。
- 动作执行前运行时再按当前 `EffectiveCaps` 与资源引擎授权票据检查，执行后记录效果与审计。
- 群组/看板共享权限不能扩权：群组只提供组织上下文与任务/看板协作能力，`GroupClass` 声明的能力也需要落在成员角色类上限与父级委托之内。

**写域拆两层**：

- 类声明的是“需要哪类写能力”：如 `workspace.write:source`、`tests.write`、`docs.write`、`board.post`，以及需要的资源类型（仓库、工作区、数据库测试实例）。类不声明具体路径范围。
- 任务/实例准入时由资源引擎把能力类型解析为具体授予：仓库工作区、路径 glob、分支、资源令牌（如现有 `:FILES:`/`:RESOURCES:` 语义）与写租约。实际授予受操作者策略、父级委托与冲突检查约束，写入租约令牌并记录审计。状态机通过受控动作申请/续期/释放，不能自行扩容或绕过冲突预检。

**GroupClass / SwarmTemplate 与实例**：

- `GroupClass`（组织层模板）字段：`id`、`version`、`abstract`、`extends`/`traits`、`boardTemplate`（看板名称模板、默认面板、消息保留）、`memberRoles`（可加入的角色类引用与数量上限）、`joinPolicy`（`invite-only|request|open`）、`aclTemplate`、`sharedWriteDomains`（冲突域/资源键模板，不是路径授权）、`lifecycle`（持久/随实例）、`capabilitiesOffered`（如 `board.create`、`board.invite`、`board.moderate`）。
- `SwarmTemplate` 是带默认成员配置与编排约定的 `GroupClass` 特化（可理解为内置群组类加运行模板），不另起一套语义。
- `GroupInstance` 字段：持久化的看板记录、成员映射（成员名 → `RoleInstance` 与状态）、ACL（谁能读/发/唤醒/邀请/管理）、父上下文、生命周期状态；成员 `killed` 终态不可复活。
- **看板权限**：新增操作 `swarm.board.create`、`swarm.member.invite` 归 `planner` 权限层或显式角色能力；`Architect` 与 `Manager`（`ManagerBase` 子类，含 `Coordinator` 分支）按角色权限可创建看板和邀请成员；`Worker` 可发帖/等待但不可建板/邀请。Profile 与 Group ACL 都不能授予这些操作；profile 下调权限时按交集自然失去相应操作。看板成员标签不授予文件写权限；群组共享写域仍走租约与冲突检查。

### 2.6 运行时绑定：RoleClass、RuntimeProfile 与 RuntimeBinding

分层如下：

1. **RoleClass / SMClass（定义层）**：只声明能力/动作需求与运行条件：`runtimeRequirements.harnessFeatures`（如 `shell`、`wait`、`monitor`、`session.resume`、`structured_output`）、`modelCapabilities`（如 `tool_use`、`reasoning>=medium`、`context>=64k`，用能力标签而不是厂商模型 ID）、`toolClasses`、上下文需求、是否需要长会话、沙箱类。不得出现具体 provider/model 标识或 harness 可执行路径。
2. **RuntimeProfile / ExecutionProfile（部署与环境层，版本化）**：由操作者或环境维护的配置模板，例如 `harness: pi|claude|codex|adapter@version`、`model: provider/model`、`effort`、`toolMap`（能力 → harness 工具/适配器映射）、`sandbox`、`budgets`（时间、token、并发）、`credentialRefs`（只存引用）、`sessionStore`、`adapterVersion`。Operator/环境策略决定允许的 profile、模型与权限范围；父级或任务可在策略允许集合内选择并覆写参数。
3. **RuntimeBinding（实例绑定快照）**：解析后的实际配置写入 `RoleInstance` 或分配记录并固定版本：`profileRef`（id@version + hash）、`harnessAdapter` 名称与版本、`model` 解析结果（provider/model/版本以适配器报告为准）、`effort`、`toolMapHash`、`sandboxPolicyHash`、`credentialRefs`、`budgets`、`resolvedAt`、`boundBy`。持久角色的绑定保持到显式重绑（产生新 generation 并审计）；短命角色随分配实例化。

规则：

- 工具实现与工具权限分离：核心能力授权决定“能做哪些动作”；harness 把抽象能力映射到具体工具/适配器；`HarnessProfile` 声明是否原生支持 `wait`/`monitor`/`advisor`/会话恢复，缺失时可由核心适配器提供，无法提供则拒绝实例化并给出缺失能力列表。
- 凭据永远不进类属性或 IR，只在秘密/环境配置中以引用出现；核心权限与沙箱边界不随模型或 harness 选择改变。
- 记录解析后的模型/版本/profile 哈希与成本归属，支撑复现与审计；绑定变更或迁移显式执行并记审计。
- 对比先例：OpenAI Agents SDK 的 Agent 与 RunConfig 分离、Claude Code/Agent SDK 的 harness/permissions/sessions/plugins 分离、Fowler 的依赖注入“配置与使用分离”都支持该分层；Agha 的 Actor 模型强调行为与通信地址解耦，可类比“角色身份固定、执行实现可替换”。差异在于我们要把解析后的绑定作为不可变快照写入实例记录，并对持久角色做显式重绑。

### 2.7 Principal/Holder、AuthorityRole 与人类在环

必须把“承担什么职责”“由谁持位”“由什么执行”三件事分开：

- `RoleClass`：职责类型与绑定的状态机（如 `Implementer`、`Architect`、抽象 `AuthorityRole`/`Sovereign`）。
- `Principal`：身份主体，分为 `HumanPrincipal`（人：账号/身份凭证/终端会话）与 `AgentPrincipal`（指向一个已持久化的 `AgentInstance`/`RoleInstance`）。身份不由模型或提示词声称，由运行时记录的凭证/会话/绑定确定。
- `RoleInstance`：职责实例，通过 **Holder 绑定** 持有：`{holderId, principalRef, roleInstanceId, appointedBy, scope, term, generation}`；持位关系可委托、撤销、过期，均记审计。
- `RuntimeBinding`：承载执行。人的承载是 UI/通知/签批适配器（`human-channel: ui | im | email | webhook`，带身份认证方式与时间戳）；代理的承载是模型/harness 绑定（见 2.6）。同一 `RoleClass` 可由人或代理持位，但其 `RuntimeBinding` 类型必须满足角色类的能力与运行条件。
- `Operator`（安装根）：宿主/安装者的最高运维权限，管理插件安装、秘密、操作者上限、恢复与二进制/配置；与业务权威 `AuthorityRole` 分离。代理不得自行获取 Operator 权限；安装根操作只能通过宿主控制通道由人执行。

**AuthorityRole / Sovereign / OwnerRole**：最高决策权的抽象角色，默认由 `HumanPrincipal` 持有；可显式授予 `AgentInstance` 持位（`AgentAuthorityGrant`）。持位者的职权包括：确定最终目标与优先级、批准预算与配额、批准权限/策略/状态机定义变更、批准超出委托范围的例外、任命与撤换 `Architect`、暂停/恢复/中止持久服务与实例、决定高风险动作放行。

**Architect 的定位**：`Architect` 默认是受委托人（宰相）的协调与架构执行角色，属 `ManagerBase`，只能提出方案、组织看板、在已批准范围内分派与调整日常计划；无权自行取得最高决策权、无权任免 Owner/Authority、无权批准超出委托的变更。Architect 由 Owner/Authority 任命与撤换。

**人类在环的决策模型**：

- 所有需要最终决定、超预算例外、策略/权限/状态机变更、合并删除、敏感动作放行或不可逆操作的转移，必须进入 `AwaitingAuthority` 状态（或其子类，标签 `asking`），生成持久 `ApprovalRequest`：`requestId`、`proposalHash`（方案/IR bundle/预算/权限变更摘要的内容哈希）、`scope`、`requestedBy`（Principal + Holder/Instance）、`requiredAuthority`（角色/主体约束）、`policy`（单签/多签、职责分离、过期、法定人数）、`evidenceRefs`、`options`、`callbacks`。
- 决策由 `human-channel` 或已授权的 `AgentPrincipal` 产生，写入不可变 `ApprovalDecision`：`requestId`、`proposalHash`、`decision`（`approve|reject|changes_requested|expired|revoked`）、`principalRef`、`authenticationMethod`、`signedAt`、`expiresAt`、`delegationRef?`、`comment`。
- 审批绑定版本与摘要：任何方案、预算、权限、策略、IR bundle 或待执行动作参数的变更都会改变 `proposalHash`，旧批准立即失效并需重批；过期、撤销或新版本出现时，等待中的请求进入 `expired`/`revoked`，不得沿用旧批准。
- **禁止自批**：请求者与批准者必须是不同 `Principal`，且持位/实例链不同；同一人的多个代理会话视为同一 Principal，不能互批；多签要求不同 Principal 且满足策略的职责分离（对应 RBAC 的静态/动态职责分离约束）。
- **不响应不自动通过**：超时默认停在待审或按策略升级/拒绝并记录；不得以“无异议”视为同意。
- **代理持有最高角色**：需显式 `AgentAuthorityGrant`：由 Human Principal（或 Operator 双重批准）授权，声明范围、模型/harness 最低能力与绑定要求、预算、有效期、审计与撤销条件；代理不得修改自身授权、自身角色类权限、核心封存状态机、插件安装或 Operator 上限；不得将自身职权转授超出范围。高风险变更可要求人类联签。
- **秘密与凭据**：审批记录只存引用，不存秘密；人工通知不得把待批内容与秘密混发。

Org/IR 字段示例：

```org
#+TITLE: Authority
#+OPENSPEC_CATALOG_MODEL: catalog-v1

* AuthorityRole Sovereign
:PROPERTIES:
:ID: authority/Sovereign
:VERSION: 1
:ABSTRACT: true
:DEFAULT_PRINCIPAL: human
:END:
最高决策权；默认由人持有，可由人显式授权给代理。

* RoleClass Architect
:PROPERTIES:
:ID: role/Architect
:VERSION: 2
:EXTENDS: role/ManagerBase@1
:AUTHORITY: delegated
:APPOINTED_BY: authority/Sovereign
:END:
受委托的架构与协调角色，不能自批或自行取得最高决策权。

* AuthorityGrant Owner to Human alice
:PROPERTIES:
:ID: grant/owner-alice
:AUTHORITY: authority/Sovereign
:PRINCIPAL: human:alice
:SCOPE: all
:TERM: permanent
:SIGNED_BY: operator
:END:

* StateClass AwaitingAuthority
:PROPERTIES:
:ID: state/AwaitingAuthority
:VERSION: 1
:LABEL: asking
:APPROVAL_POLICY: single-sign, no-self-approval, expires=24h, timeout=fail-closed
:END:
等待有权限的主体对绑定摘要的方案作出决策。

* Transition t.approve
:PROPERTIES:
:FROM: awaitingAuthority
:ON: event:authority.decision
:GUARD: event.decision == "approve" && event.proposalHash == ctx.proposalHash && event.principal != ctx.requestedBy && ctx.approvalPolicySatisfied == true
:REQUIRES: approval.Sovereign
:ACTION: recordApproval; resume
:TO: executing
:PRIORITY: 10
:END:
```

IR 的对象层：`roleClasses` 之外有 `authorityRoles`、`principals`（人身份由部署层注册；代理主体在运行时由实例产生）、`holders`、`authorityGrants`、`approvalPolicies`、`approvalRequests`（运行时实例数据）。`RoleClass.runtimeRequirements.allowedHolders` 声明允许的持位者类型（`human|agent|any`）；`AuthorityRole` 的 `defaultPrincipal` 与 `agentGrantPolicy` 决定代理持位的最低条件。

安全不变量（核心封存，优先级高于任何类与策略）：

1. 任一 `requires.approvals` 转移在存在合法 `ApprovalDecision` 前不得执行；授权检查以运行时的 Principal/Holder/Grant 记录为准，不信任 IR 或代理自述。
2. 请求者与批准者必须是不同 Principal；同一人工主体派生出的多个代理实例仍视为同一 Principal；多签要求不同 Principal 且满足策略与职责分离。
3. 批准只能匹配同一 `proposalHash`、`requestId`、范围与策略；版本/参数/预算/权限/策略任一变化即失效并要求重批。
4. 委托只能衰减：被委托人的范围、预算、有效期不得超过委托人；撤销或过期即时生效并连带使相关待批请求失效。
5. 超时或未响应不得产生批准；默认 `fail-closed`，可配置升级路径但升级本身也需授权。
6. `AgentPrincipal` 持位需显式 `AgentAuthorityGrant` 并经人类或 Operator 批准；代理不得修改自身授权、角色类权限、封存状态机、插件审批与 Operator 上限，不得自批或自我提权。
7. `Operator` 与 `Authority/Owner` 职责分离：Operator 管安装根、插件、秘密与操作者上限；Authority 管目标、预算、策略/角色/状态机变更与例外；高风险变更按策略需两者或人类联签。
8. 所有请求、批准、拒绝、过期、撤销、委托与重绑写入只追加审计；待批期间相关副作用不得提前执行。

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

## 5. Torcho 侧调整方案

### 5.1 插件 manifest 与 action 注册

插件 manifest（安装在受信目录，审批后启用）示例：

```json
{
  "manifestVersion": "torcho.plugin/v1",
  "id": "plugin/git-tools",
  "version": "1.4.0",
  "compatible": { "torcho": ">=0.20 <0.24", "ir": "torcho.ir/v1" },
  "capabilities": ["repo.write_scoped", "action/git.apply_patch"],
  "actions": [
    {
      "id": "action/git.apply_patch",
      "version": 2,
      "inputSchema": { "type": "object", "properties": { "patch": { "type": "string" } }, "required": ["patch"] },
      "outputSchema": { "type": "object", "properties": { "applied": { "type": "boolean" } } },
      "effect": "write",
      "idempotency": "required",
      "timeoutMs": 30000,
      "sandbox": {
        "isolation": "process",
        "fs": "workspace-write",
        "net": "deny",
        "env": ["GIT_AUTHOR_NAME"],
        "secrets": ["cred/github-app"]
      },
      "concurrencyKey": "workspace"
    }
  ],
  "eventSources": [],
  "harnesses": [],
  "definitions": []
}
```

要求：

- manifest 经操作者审批后记录 `pluginId@version` 与 manifest 哈希；未批准插件的动作不可绑定；动作 ID 与版本不可变，升级即新版本并重走审批。
- 动作 ABI 类型化：输入/输出 schema 编译期校验；声明 `effect: pure|read|write|network|process`、`idempotency`、超时、沙箱与并发键；运行时传入幂等键与授权票据；副作用动作执行后写效果记录，崩溃恢复可判定是否已执行。
- 动作不得直接读写 Torcho 状态存储或绕过运行时 API；需要写域/租约的动作经核心动作向资源引擎申请。
- **守卫不允许插件注册任意代码**；守卫是编译器产出的受限 AST，由运行时内建求值器执行。若未来需要插件提供纯函数，只允许经过审批、无 IO、有资源与时间上限、可复现的沙箱纯函数，并标记 `pure: true`，且不得取代内置核心不变量。
- 秘密只通过 `secrets` 引用注入沙箱，类与 IR 中没有秘密值。

### 5.2 角色与状态机定义的存储与版本

- 定义目录与变更文档经编译生成 bundle 安装到 Torcho（`installedBundles` 表：bundleId、hash、version、installedAt、approvedBy、sourceRefs）。
- `torcho role` 扩展：列出类目录解析后的角色类、实例类来源、绑定机器、生命周期、面板默认、权限上限、能力与可用 runtime profile；`--json` 输出与当前兼容字段并新增 `classRef`、`lifetime`、`runtimeRequirements`。
- 实例创建时解析继承、参数默认、绑定与 runtime binding，快照入库；类更新不改变已有实例。显式重绑/迁移命令生成新 generation，保留旧记录与迁移审计。
- 删除旧行为：生命周期与面板默认不再从角色名硬编码表推断，而从 `RoleClass` 读取（内置类提供等价默认值）；`WorkRole::parse` 的封闭十词改为类注册表查找内置类。

### 5.3 状态机 DSL 与受限原语

运行时核心提供的受限原语集合（编译器只能生成这些节点，插件不得新增语义）：

- 状态构造：具体状态（绑定 StateClass@version 与参数）、复合状态（子状态与 initial）、并行区域（activeStateSet 多元素）、历史状态（`history: shallow|deep`）、终态标签。
- 触发：事件（类型化 × 负载 schema）、定时器（duration/deadline/cycle）、条件（仅对已提交上下文或事件窗口求值的确定性表达式）、判断完成（显式 judgment 输出）。
- 转移：`from`/`to`、事件/定时/条件、守卫 AST、动作序列、优先级、预算、能力需求。
- 动作：`call`（注册 action）、`emit`（事件）、`await`（等待构造）、`spawn`（子实例/模板）、`acquire/release`（受控资源动作）、`increment/set`（上下文变量）、`judge`（显式判断节点）、`report`（模板投影）。动作是声明式的，不提供任意脚本内联；复杂逻辑放进已审批插件动作。
- 等待与恢复：每个 `await` 编译为持久等待记录（事件类型过滤、超时、恢复映射），进程可完全休眠。
- 预算与重试：计数预算按 `(instance, counter)` 持久化；超时、退避（固定/指数/抖动）、重试上限、并发键、花费上限；参数只能收紧到操作者上限内。
- 错误与补偿：错误分类（瞬时/永久/策略拒绝/超时/预算耗尽），`try`/`catch` 式转移或 `on_error` 声明，补偿动作引用；补偿本身记审计并可重试。

### 5.4 持久角色的运行时语义

实例记录增加持久字段：`lifetime`、`classRef`、`binding`、`generation`、`activeStates`、`pendingWait`、`cursors`、`dedupeWatermark`、`heartbeat`、`budgetUsage`、`restartPolicy`、`lastActivation`、`groupContexts`。

- **激活方式**：默认按需激活——事件/定时器/条件满足时由运行时拉起 worker 会话或终端执行一次激活，激活结束回到等待状态并释放进程；可选常驻模式保留长期终端（需显式配置并计入资源窗口）。两种模式都持久化同一实例状态与游标。
- **心跳与存活**：运行中的激活持有带 TTL 的租约与 fencing generation；心跳过期由恢复流程收集：能观察到终端/进程则收养，否则按 fail-closed 停放并提示人工；禁止旧 generation 写回。
- **休眠**：等待状态不占进程；重启 core 后从持久等待与游标恢复订阅/定时器；已过期的定时器按补触发策略（触发一次并记录，不重复补发多次）。
- **重启策略**：按类声明次数与退避；耗尽进入失败/死信；`reopen` 只创建新 attempt 并保留历史，不静默复用旧实例。
- **收割**：短命角色随任务完成/取消执行 `when_done` 回收与记录关闭；持久角色在显式 retire/stop 或操作者 kill 后关闭；任何策略都不删除工作区，仍需协调者预检六项门禁。

### 5.5 事件管线、幂等、游标、背压与死信

- **事件信封**：参照 CloudEvents 字段：`eventId`（源内唯一）、`source`、`type`、`subject`、`time`、`dedupeKey`、`cursor`（源游标，opaque string）、`payload`（按类型 schema 校验）、`receivedAt`。生命周期事件同样以此发布。
- **适配器**：webhook 接收器（验签、10 秒内完成落盘并 2XX，之后异步处理）、轮询器（ETag/游标/对账周期，覆盖漏投递）、定时器、文件/仓库事件、手工指令。GitHub 适配器以 `X-GitHub-Delivery` 为 `eventId`/幂等键（重投递保持同值），签名校验用 `X-Hub-Signature-256`，按 PR number 设并发键，配合定期对账。
- **幂等与效果**：事件先追加到收件箱（`inbox`），按 `(source,eventId)` 唯一约束去重；一次转移提交记录 `(instanceId, eventId, transitionId)` 唯一键，重复投递返回原结果；外部副作用用 outbox/效果记录 + 动作幂等键，保证至少一次投递下的至多一次效果。
- **游标**：源游标、实例消费游标、等待起点分别持久化；只有转移提交后才推进消费游标；重启按游标恢复；游标只前进不回退，重置需显式命令与审计。
- **背压**：每源与每实例有界队列与并发键；策略显式包括 `pause-source`（暂停拉取/拒收并返回可重试状态）、`drop-oldest`（仅对可丢事件类型）、`skip`/`queue`（实例重叠）；高水位写审计并通知看板；不能静默无界堆积。
- **死信**：事件超过最大尝试、动作超时/永久失败、循环/预算耗尽、投影 CAS 冲突重试耗尽的记录进入 DLQ；DLQ 记录原事件、失败原因、最后状态与重放命令；重放需操作者授权并保持原幂等键。
- **保留**：事件、去重表、审计与 DLQ 的保留期与压缩策略按操作者配置；去重表可按每个源的水位线裁剪而不丢失游标。

### 5.6 看板、面板与群组

- `GroupInstance` 承载看板持久化（沿用 `swarm.json` 的追加消息、序号、唤醒与等待提交游标机制），ACL 字段决定读/发/唤醒/邀请/管理权限；成员状态机 `working|waiting|stopped|killed` 保留，`killed` 终态。
- 新增操作 `swarm.board.create`、`swarm.member.invite` 按角色权限授予 `Architect`/`ManagerBase` 分支与 `Coordinator`；`swarm.join` 可由获授权的管理者邀请或按群组加入策略执行，不再只由 coordinator 硬编码。Worker 维持发帖/等待能力，不能建板/邀请。
- 面板默认来自 `RoleClass.panelDefault`（`none|observe|lead`）；profile 不能修改；实例可被操作者策略降级（不允许升级到超出操作者上限）。
- 群组共享写域只作为冲突域与资源键模板，实际路径/租约仍按实例由资源引擎授予；加入群组不增加写权限。

### 5.7 报告与审计

- 审计日志只追加，至少记录：定义安装/审批、实例创建/参数快照/绑定快照、每次转移（前态、事件 ID、守卫求值结果、动作效果）、判断记录（模型、模板哈希、输入输出哈希、花费）、权限拒绝、租约/工作区动作、预算耗尽、DLQ/重放、迁移/重绑、收割与报告处置。
- 报告保留现有三段式与处置（accepted/preserved）语义，但证据真实性仍由 OpenSpec 校验 `CRITERIA_SHA256` 与运行引用；Torcho 只提供事实包与审计，不能代替验收决定。
- 状态卡与报告模板由状态/角色类引用，模板只能选择展示字段与版式，不能隐藏审计必填字段或改写事实。

### 5.8 无兼容清理

- 运行时拒绝未知 `irVersion`、未知 manifest 版本、未知类版本引用、旧 `leaf-v1` 投影包；错误提示迁移命令。
- 删除硬编码的十角色解析与生命周期推断表，替换为内置类种子；删除 `task-graph.json` v1 读取路径；删除投影用的旧子进程 `task graph` 解析（由 IR 与投影协议替代，若过渡期保留也只读新格式）。
- 一次性迁移命令负责表结构升级、旧 profile 正文迁移到角色类实例 overlay、旧任务文档迁移；迁移后旧字段不再读取；迁移前备份并在报告中列明删除项。

## 6. 端到端场景：GitHub 新 PR 自动进入处理链

1. **作者阶段**：主人在 `openspec/workflows/catalog.org` 定义 `role/PrWatcher`（持久）、`role/Implementer`（短命）、`role/Reviewer`（短命）、`machine/PersistentWatchSM@1`、`machine/EphemeralTaskSM@1`、`group/PrIntakeBoard`；在 change 的 `tasks.org` 用 `workflow-v1` 写 watch 节点、PR 处理模板、实现 task、review loop。运行 `torcho spec validate --strict`、`simulate`、`compile`。
2. **审批安装**：bundle 哈希与操作者审批记录入库；运维安装根（Operator）批准插件与运行时上限，业务 Owner/Authority 批准涉及预算、策略或角色/状态机变更的部分（若由代理持位需显式授权与模型绑定审计），审批记录绑定 bundle/方案哈希；运行时只加载该 bundle。操作者提供 `exec/pr-worker` RuntimeProfile（harness、模型、沙箱、预算、凭据引用）。
3. **启动监视**：`torcho service start pr-watch`（或按定义自启）创建持久 watch 实例，固定类/机器/bundle 与绑定快照；webhook 适配器与对账轮询器启动，游标持久化。
4. **事件到达**：GitHub 投递 `pull_request.opened`；适配器验签、生成/采用 `X-GitHub-Delivery` 为幂等键，10 秒内落盘收件箱并 2XX。运行时去重后对 watch 实例求值 `FILTER`，匹配则按 `SPAWN: template:process-pr` 创建处理链实例，幂等键防重复 PR 重复建链，并发键按 PR number 应用 `skip` 策略。
5. **实例化与派发**：模板参数（repo/number/headSha）按 schema 校验；实施任务实例固定 `role/Implementer@1`、`EphemeralTaskSM@1`、bundle 哈希与解析后的 RuntimeBinding（harness pi、模型、沙箱、预算、凭据引用）；协调者运行 `torcho delegate` 创建 worktree、租约与终端；写域由资源引擎按声明 `:FILES:`/`:RESOURCES:` 授予。
6. **执行与等待**：代理执行中，需要澄清时进入 `awaitingInput` 并持久等待；CI 通过 webhook 到达触发 `once` watch 完成；review 不通过触发 loop 转移，受 `maxIterations=3` 与 2 小时预算约束；每次判断（如验收摘要）记录 judgment 事件并由确定性守卫消费。
7. **验证与投影**：验收命令运行，证据包由 OpenSpec 校验 `CRITERIA_SHA256`；Torcho 提交终态事实并写 outbox；投影器调用 `torcho spec runtime project`，OpenSpec 校验幂等键与 `sourceSha256` CAS 后把任务标为 `DONE` 并记录证据与运行引用；投影游标推进。
8. **收割与清理**：短命角色任务完成触发 `when_done`，终端关闭、角色挂载文件清理、运行记录可 `reap/close`；工作区由协调者执行 `torcho workspace preflight` 与 `remove`；持久 watch 角色继续休眠等待下一事件，重启后按游标恢复；全程审计与报告可追踪。

## 7. 实现代价与分期

| 阶段 | 交付物 | 主要工作与代价 | 依赖 |
|---|---|---|---|
| P0 契约（item 137 主导） | `schema/ir/v1` JSON Schema、错误码、`workflow-v1` Org 语法与解析器、编译器骨架、迁移命令设计 | 中高：TS 解析器/图/校验改造与测试；Org 语法与 CLI/schema 同步 | 主人确认本备忘录决策项 |
| P1 类与校验 | 类目录解析、RoleClass/StateClass/SMClass/GroupClass、继承与能力校验、状态机静态分析、simulate、IR 产出 | 高：继承线性化、确定性/可达性/预算分析、类型化表达式 AST、负例测试 | P0 |
| P2 运行时安装与实例 | bundle 安装审批、类注册表、实例/绑定快照、持久状态集合与转移引擎、基础等待/定时器、报告/审计追加 | 高：Rust 运行时新表与恢复逻辑；保持纯决策与 IO 分离；重启与崩溃测试 | P1 |
| P3 事件与持久角色 | 事件信封/适配器/收件箱/去重/游标/背压/DLQ、webhook/cron/轮询、持久服务与监视、循环/模板实例化、预算强制 | 高：并发提交、幂等、游标一致性、真实进程/终端测试 | P2 |
| P4 统一体验 | outbox 投影与 OpenSpec CAS 写回、Groups/Swarms ACL 与新权限操作、RuntimeProfile/RuntimeBinding、统一 CLI/技能/安装/迁移、无兼容清理 | 中高：跨仓库集成、安装打包（Rust + Bun 二进制）、文档与技能更新 | P3 |
| P5 可选增强 | 复杂并行/历史状态、插件沙箱容器/wasm、事件源生态、模拟器可视化 | 按需 | P4 |

粗略工程量级：P0–P1（OpenSpec 前端与编译器）约 4–6 人周；P2–P3（Torcho 运行内核与事件管线）约 8–12 人周；P4（集成、CLI、安装、迁移、测试）约 4–6 人周。总量约 16–24 人周，未含真实代理端到端测试的模型成本。此估算为规划量级，不是承诺。

## 8. 备选方案、风险与取舍

- **只用自然语言直接驱动代理，不建 IR**：实现快，但无法静态校验权限、终止性与版本，调研中的 AgentSpec/BPMN Assistant 与 durable workflow 实践均不支持；拒绝。
- **把 BPMN/DMN 全量引入作为内部 IR**：语义完备但规范巨大、图形化工具绑定重，Org 作者语法到 BPMN 映射失真；只借鉴事件/边界/子流程/条件事件概念。
- **继续用 Torcho 现有九状态枚举承载一切**：无法表达用户自定义状态与持久服务；推荐保留核心运行生命周期状态为 sealed 内层，状态机实例在其上表达工作状态，必要时把核心运行状态映射到用户可见状态标签。
- **继续双写 tasks.org 与运行表**：会产生不可恢复冲突；用 outbox + 幂等投影 + CAS 替代。
- **主要风险**：(1) 过度抽象导致作者语法难懂——用 Org 简写 + 子块降级、模板与示例控制；(2) 编译器与运行时类型漂移——从单一 schema 生成两端类型，CI 校验样例；(3) 持久事件增长与去重表膨胀——保留/压缩策略与水位线；(4) 继承与覆写导致语义冲突——单继承 + traits 线性化、封存不变量、严格校验；(5) 模型判断被滥用为隐蔽控制流——编译器强制输出 schema、预算与确定性守卫绑定；(6) 统一发布引入 Node/Bun 与 Rust 两套工具链——发行包内固定哈希并做安装验收测试；(7) 迁移破坏现有 change——一次性迁移命令加干跑与备份，明确无旧格式读取。

## 9. 待主人决策问题

1. **仓库形态与统一入口**：是否合并为 monorepo 并把用户入口统一为 `torcho spec ...`？是否保留独立 `openspec` 可执行作为产品外工具，还是完全停用？
2. **编译器交付形态**：接受“TypeScript 编译器打包为 Bun 独立二进制随 Torcho 发行、运行时只读 IR”的方案，还是要求最终单一 Rust 可执行文件（需评估重写或内嵌 JS 引擎成本）？
3. **OpenSpec 文档模型**：确认用 `workflow-v1` 升级替换 `leaf-v1`（单 tasks.org），还是保留任务文档并另建服务/监视文档？旧模型是否需要一次性迁移命令，还是接受手工重写？
4. **运行状态回写**：任务状态与证据采用“Torcho outbox → OpenSpec 幂等投影 + CAS 写回 tasks.org”，还是改为“tasks.org 不写运行事实、只提供独立只读视图”？自动把任务标为 DONE 需要人工确认还是可接受证据校验通过即自动完成？
5. **类继承与覆写**：是否接受单继承 + traits + 白名单 hook/插入点覆写？状态机是否允许用户新增终态之外的任意状态（受标签约束），还是只允许扩展受限基类的子状态？
6. **持久角色激活模式**：默认按需激活（事件来才起进程，休眠不占终端）还是保留常驻终端？心跳 TTL、重绑权限与最长存续时间如何定？
7. **事件源优先级**：首期是否只做 GitHub webhook + 对账轮询 + 定时器？还需哪些源（GitLab、文件系统、内部事件）？凭据由谁批准与轮换？
8. **LLM 判断的边界**：哪些角色/状态允许 judgment 节点？模型能力标签与最低能力如何定？预算上限、默认降级路径和人工升级阈值由谁配置？
9. **插件与动作沙箱**：首期动作执行采用进程级沙箱还是容器/wasm？第三方插件是否需要签名与集中注册表？动作审批由操作者逐版本批准还是允许白名单自动升级？
10. **看板与群组权限**：确认 `Architect`/`Manager` 可创建看板并邀请成员、profile 不参与该权限；共享写域是否只作为冲突域而不授予路径权限？群组成员上限、加入策略与 `killed` 语义是否沿用现状？
11. **运行时存储**：继续使用有序单写者 + JSON 快照/追加日志，还是引入 SQLite 等嵌入式数据库支撑事件查询、游标与投影重试？取舍在依赖与运维复杂度。
12. **清理范围**：确认删除旧 `leaf-v1` 解析、`task-graph.json` v1、硬编码十角色生命周期表与旧子进程图解析的时机；是否有任何外部用户依赖必须保留（若无，按本备忘录直接无兼容清理）？
13. **OpenSpec 角色契约**：现有 `solo/planner/executor/verifier` 是保留为任务执行合同，还是并入新的 RoleClass 目录？
14. **最高权限持位与审批策略**：`AuthorityRole/Sovereign` 默认仅 HumanPrincipal 持位是否合适？代理持位的最低授权人（Owner 单签、Human+Operator 双签还是多签）、有效期、预算与模型能力要求由谁定？哪些操作强制人类联签？
15. **人类审批通道与委托**：首期支持哪些 `human-channel`（桌面/Web/即时通信/邮件/webhook）以及如何认证 Principal（会话、第二因素、硬件密钥）？委托链是否允许转委托（建议只允许衰减且默认不可转委托）？审批过期与不响应的默认升级路径是什么？

## 10. 与调研来源的对应

本备忘录的设计判断直接对应调研报告中的事实：持久等待与事件历史参照 Temporal；声明式状态机与错误处理参照 ASL；消息关联、条件事件、定时器、incident 与迁移计划参照 Camunda；生命周期状态与调度区分参照 Open Workflow Specification；事件去重、10 秒确认与漏投递对账参照 GitHub Webhooks；`interrupt` 与检查点参照 LangGraph；step 结果与动态步骤参照 Inngest；会话、定时、goal、workflows 与 agents teams 的生命周期差异参照 Claude Code 文档；任务状态分类参照 A2A；受限纯表达式参照 CEL，授权与 schema 分离参照 Cedar；状态类化、层次状态与状态身份参照 State 模式、Harel Statecharts、SCXML 与 XState；人类审批与职责分离参照 Camunda 人工任务、OpenAI Agents SDK HITL、Claude Code 权限规则、GitHub 环境保护规则、LangGraph interrupts、A2A 中断态与 RBAC 职责分离约束；角色/组织分离参照 AOP、JaCaMo、SARL、AGR 与 MACODO；行为子类型与不变量约束参照 America 与并发 OOP；权限交集参照 RBAC 并补充运行时能力与租约；角色说明/阶段约定与可校验类模型的差异参照 MetaGPT/ChatDev/CAMEL；运行时绑定与配置分离参照 OpenAI Agents SDK、Claude Agent SDK 与依赖注入实践；自然语言到中间 IR 的编辑方式参照 BPMN Assistant、WorkflowLLM、AFlow 与 AgentSpec。完整 URL 与 DOI 见调研报告。
