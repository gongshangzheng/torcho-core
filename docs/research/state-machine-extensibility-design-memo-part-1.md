# 状态机可扩展性与 Torcho/OpenSpec 统一工作流设计备忘录：第 1 卷（2. 概念元模型）

返回主索引：[state-machine-extensibility-design-memo.md](state-machine-extensibility-design-memo.md)。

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

