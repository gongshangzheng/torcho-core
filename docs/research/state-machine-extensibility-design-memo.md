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

## 分卷索引

本文按二级标题拆分为主文件与三个分卷，使每个文件均小于 32 KB：

- 本文件：0. 结论摘要、1. 统一产品架构
- [第 1 卷：2. 概念元模型](state-machine-extensibility-design-memo-part-1.md)
- [第 2 卷：3. 双层语言、4. OpenSpec 侧调整方案](state-machine-extensibility-design-memo-part-2.md)
- [第 3 卷：5. Torcho 侧调整方案及 6–10 节](state-machine-extensibility-design-memo-part-3.md)
