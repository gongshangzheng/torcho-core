# 状态机与工作流可扩展性调研报告（item 136）

日期：2026-12-17。范围：Torcho（`torcho-core`）与 OpenSpec（`openspec` 2.4.0-fork.2）的当前实现，加上外部持久执行、工作流语言、代理编排、策略与声明式 DSL 的原始资料。本文只记录事实、来源与比较；设计建议见同目录 `state-machine-extensibility-design-memo.md`。

## 1. 方法

1. 只读核对当前工作树与 `/Volumes/LEGION_PSSD/code/openspec` 的源码、schema、CLI、构建脚本与技能文档；未运行 Cargo、未修改代码、未运行 OpenSpec 写入命令。
2. 外部资料优先取官方文档、规范仓库或论文原文，逐项读取页面正文；访问日期均为 2026-12-17。转述时区分“文档明确记载”和“本报告的综合判断”。
3. 不把自然语言需求直接当作可执行语义；所有语言设计都要求编译到类型化 IR 后再执行。

## 2. 当前系统事实

### 2.1 Torcho 运行时

Torcho 是 Rust workspace（`crates/herdr-core`，两个二进制 `herdr-core` 与 `torcho`）中的监督与资源层。当前运行记录状态机是一个封闭枚举：`Admitted`、`Provisioned`、`Executing`、`Settled`、`Verified`、`Reaped`、`Terminated`、`Blocked`、`NeedsHuman`；只有 `Terminated` 是终态，`Blocked` 与 `NeedsHuman` 是停放态（`crates/herdr-core/src/orchestration/run.rs`）。转移由一个纯函数 `transition::step(record, event, observed)` 决策，返回边或带类型拒绝，IO 由调用方执行（`crates/herdr-core/src/orchestration/run/transition.rs`）。这是现有代码里最接近“声明式状态机”的部分：决策与观察分离，事件显式，拒绝给出合法下一事件集合。

运行记录持久化在 core 状态目录的 `orchestration/` 下，`workspaces`、`leases`、`runs`、`swarm` 各一个 JSON 快照，由有序单写者原子替换；`swarm` 的等待依赖写入者提交版本与重启后的消息序号游标（`crates/herdr-core/src/orchestration/mod.rs`、`persistence.rs`、`skill/swarm.md`）。没有事件日志、实例账本、定时器表或外部事件游标表；运行历史以 `Run` 记录的字段与 `rounds[]` 形式保存在快照中。

角色与权限分三层：

- `WorkRole` 十个词：`architect`、`planner`、`executor`、`reviewer`、`explorer`、`tester`、`writer`、`researcher`、`coordinator`、`worker`。
- 权限 `Role` 四级：`coordinator(3)`、`planner(2)`、`reviewer(1)`、`worker(0)`。工作角色的权限上限由 `WorkRole::ceiling()` 固定，准入时写入 `Run.role` 且之后不可变。
- 操作权限表在 `roles.rs` 的 `Operation::holding_role()` 一处定义，共 22 项；`swarm.post`/`swarm.wait` 归 worker，`workspace.create` 归 planner，`workspace.preflight` 归 reviewer，其余归 coordinator。

Profile 是 Markdown + YAML 风格 frontmatter（`permission`、`skills`）加正文 instruction，两层文件 `.torcho/roles/<role>.md` 与 `$XDG_CONFIG_HOME/torcho/roles/<role>.md`，项目覆盖用户（`role_config.rs`、`skill/roles-and-profiles.md`）。`permission` 只能下调不能越过上限，未知键被忽略，技能路径校验与解析失败即闭合拒绝。生命周期默认值由准入时的 `WorkRole` 决定：`planner`/`architect`/`coordinator` 为 `never` + `independent`，其余为 `when_done` + `ephemeral_parent`（`skill/supervision.md`）。`Panel` 取值 `none`/`observe`/`lead`，默认 `none`；profile 不参与生命周期或面板选择。

Swarm 看板已是原生持久化对象，成员状态 `working`/`waiting`/`stopped`/`killed`，`killed` 终态不可复活，消息追加写、序号递增，`wait` 使用提交游标与 `since` 游标，`monitor` 是无状态只读检查加可选单目标唤醒（`skill/swarm.md`、`orchestration/swarm.rs`）。当前没有显式的“创建看板/邀请成员”操作，`swarm.join` 归 coordinator；这与主人提出的“Architect/Manager 按角色权限创建看板并邀请成员”存在设计差距，需在扩展权限表时补齐，且不能通过 profile 改动看板权限。

Torcho 与 OpenSpec 的当前契约是进程边界：`graph.list` RPC 与已退役的 `delegate` 调用 `openspec task graph --change <c> --json` 与 `openspec validate --strict --json`，解析其 JSON；Torcho 从不读取 Org 正文，也不写任务状态（`orchestration/graph.rs`、`skill/supervision.md`）。可启动叶子要求 `state == "TODO"`、`entry.ready == true`、`!delivery.closed`；写作用域与资源令牌来自 OpenSpec 节点。

### 2.2 OpenSpec 任务模型与 CLI 约束

OpenSpec 是 TypeScript/Node ESM 项目（要求 Node ≥ 22.20.0），构建为 `dist/` 后由 `bin/openspec.js` 运行；另可用 Bun 编译为独立二进制。Org 工作流 schema 在 `schemas/spec-driven-org/schema.yaml`，任务模板固定写出 `#+OPENSPEC_TASK_MODEL: leaf-v1`、`#+STARTUP: num` 与 `#+TODO: TODO DOING WAITING | DONE CANCELLED ABORTED`。

任务解析与执行的实际约束（`src/core/parsers/org-tasks.ts`、`org-task-execution.ts`、`org-task-graph-store.ts`）：

- 模型标识只有 `leaf-v1`，缺失或未知值直接报错。
- 状态集合是硬编码正则 `TODO|DOING|WAITING|DONE|CANCELLED|ABORTED`；`WAITING` 只允许父任务，`ABORTED` 只允许叶子。
- 任务树每一层都必须是带唯一 `:ID:` 的任务标题，禁止纯分组标题；禁止嵌套任务落在内容小节内（Evidence 历史区除外）。
- 属性抽屉可声明 `:DEPENDS_ON:`（按 `:ID:` 引用）以及仅叶子可用的 `:FILES:`、`:RESOURCES:`、`:DRIVER:`、`:ROLE:`、`:EFFORT:`；`:ROLE:`/`:EFFORT:` 是单行、不含逗号的弱提示，不参与状态或权限判定。旧 `:TASK_ID:` 与旧版小节名报错。
- 只有叶子执行并需要 `Acceptance Criteria` 与 `Evidence`；父任务派生交付，叶子的交付门与证据哈希（`CRITERIA_SHA256`）绑定；取消需要 `Cancellation` 小节理由。取消/重开保存历史。
- 图算法计算入口门与交付门、显式依赖和继承依赖、Tarjan 强连通分量诊断 `dependency_cycle`、悬空依赖 `dangling_dependency`。图结果持久化为 change 目录的 `task-graph.json`，`formatVersion: 1`，以 `sourceSha256` 判断失效并重建。
- CLI 动作面集中在 `src/commands/task.ts` 与 `graph.ts`：`task list/current/show/next/graph` 与 `start/ready/done/evidence/cancel/reopen/create/edit/remove/reorder/move/split/check-id`（结构性引用位置需要 `--preview` 与 `--preview-hash`）；`task next --start --role solo|planner|executor|verifier` 返回角色契约；`validate --strict` 校验变更；`graph` 输出文本、Mermaid、SVG、HTML 或启可视化服务。
- 角色契约 `src/commands/workflow/role-contract.ts` 只有 `solo`、`planner`、`executor`、`verifier` 四个开源工作流角色，写作权限由任务图写入角色约束描述，与 Torcho 的十工作角色是两套独立词表。

当前缺口是结构性的：没有持久任务、服务、监视任务、循环、条件守卫、定时或事件触发器、运行实例与版本绑定的概念；状态集合、节点种类和完成判据均写死在解析器与执行图中；`task next` 只做一次性就绪查询，本身不驻留、不监听、不实例化。

## 3. 外部工作与对比

### 3.1 持久执行与通用工作流引擎

**Temporal** 把工作流定义为代码，执行以事件历史为事实源：命令与事件记入 Event History，恢复时从头重放代码并用历史代替再次执行副作用，因此要求确定性；活动负责外部交互，结果写入历史后重放时复用（<https://docs.temporal.io/workflows>、<https://docs.temporal.io/workflow-definition.md>）。定时器由事件记录，重放不重新计时；信号、查询、更新是外部与工作流的交互通道（<https://docs.temporal.io/sending-messages.md>）。长时间运行通过 Continue-As-New 关闭当前执行并以同一 Workflow Id、新 Run Id、全新历史继续（<https://docs.temporal.io/develop/typescript/continue-as-new.md>）。代码版本变更靠在途补丁或 Worker Versioning，新旧执行可固定不同代码版本（<https://docs.temporal.io/develop/typescript/versioning.md>）。Schedule 是独立于执行的资源，触发时把时间戳追加到 Workflow Id 并写入搜索属性（<https://docs.temporal.io/schedule.md>）；活动有 Schedule-To-Start、Start-To-Close、Schedule-To-Close 超时与心跳（<https://docs.temporal.io/encyclopedia/detecting-activity-failures.md>）；子工作流有独立的父子生命周期与终止策略（<https://docs.temporal.io/child-workflows.md>）。

对 Torcho 的启示：事件历史加重放确定性是“重启后仍然知道停在哪”的根因；循环必须配历史压缩边界；版本固定不能依赖“改定义后旧实例跟着变”。代价是完整重放模型与代码式工作流对非开发者不友好，且需要独立持久执行集群。

**AWS Step Functions / Amazon States Language** 用 JSON 声明状态机，状态类型包括 Task、Choice、Wait、Succeed、Fail、Parallel、Map、Pass，由 `StartAt` 与 `Next`/`End` 连接，`Statelint` 做结构校验（<https://docs.aws.amazon.com/step-functions/latest/dg/concepts-amazon-states-language.html>）。服务集成有请求响应、`.sync` 等待作业完成、任务令牌回调三种模式（<https://docs.aws.amazon.com/step-functions/latest/dg/connect-to-resource.html>）。错误处理用 `Retry`/`Catch`，但对顶层执行失败不生效，可嵌套子工作流捕获（<https://docs.aws.amazon.com/step-functions/latest/dg/concepts-error-handling.html>）。ASL 允许状态间跳转形成循环，但没有内建迭代预算；回调令牌把长等待外包给外部系统。

启示：JSON 状态机加显式错误分类与回调是“可读 DSL 编译到 IR”的成熟形态；缺少内建循环预算、事件游标与实例版本管理，需要我们自己补。

**Camunda 8 / Zeebe 与 BPMN/DMN** 是规范驱动的流程引擎。BPMN 2.0 与 DMN 1.6 由 OMG 维护（<https://www.omg.org/spec/BPMN/2.0.2/About-BPMN>、<https://www.omg.org/spec/DMN/1.6/About-DMN>）。Camunda 8 的机制要点：

- 消息按名称加关联键匹配订阅，订阅在等待元素进入时创建、离开时关闭；消息可设 TTL 缓冲，无匹配订阅且 TTL 为 0 时丢弃（<https://docs.camunda.io/docs/components/concepts/messages/>）。
- 消息启动事件支持 `correlationKey`：同一键已有活跃实例时不创建新实例，避免重复实例化（<https://docs.camunda.io/docs/components/modeler/bpmn/message-events/>）。
- 信号是广播，触发所有匹配订阅（<https://docs.camunda.io/docs/components/concepts/signals/>）。
- 定时事件支持日期、时长、周期；中间定时捕获进入时排程，边界定时可中断；部署新流程版本时取消旧版本的定时启动器（<https://docs.camunda.io/docs/components/modeler/bpmn/timer-events/>）。
- 条件事件用 FEEL 表达式对流程状态求值，含启动、中间捕获、边界与事件子流程，可中断（<https://docs.camunda.io/docs/components/modeler/bpmn/conditional-events/>）。
- 事件故障落入 incident 并停在原处，人工解决后重试；作业重试耗尽也生成 incident（<https://docs.camunda.io/docs/components/concepts/incidents/>）。
- 运行实例迁移需要提供迁移计划，把旧定义中的活跃元素映射到新定义，主要调整非活动部分（<https://docs.camunda.io/docs/components/concepts/process-instance-migration/>）。

启示：消息关联键、信号广播、TTL 缓冲、条件事件、故障停靠与显式迁移计划都是持久监视与循环需要的原语；BPMN 全量语义过于庞大，不适合作为内部 IR 的唯一形态，适合借鉴事件/边界/子流程语法而非照搬 XML。

**Open Workflow Specification（原 CNCF Serverless Workflow）** 是一个相对精简的声明式规范。它定义工作流与任务阶段 `pending`/`running`/`waiting`/`suspended`/`cancelled`/`faulted`/`completed`，状态变化以 CloudEvents 生命周期事件发布；任务类型包含 Call、Do、Emit、For、Fork、Listen、Raise、Run、Set、Switch、Try、Wait；调度支持 `every`、`cron`、`after`、`on`，并明确区分 `schedule.on` 触发新实例与实例启动后的 `listen` 任务：前者故障不影响实例，后者故障会使实例失败；流控制指令只能指向同作用域内的任务；支持重试、超时、错误类型与密钥引用（<https://github.com/open-workflow-specification/specification/blob/main/dsl.md>）。

启示：这是最接近“可读工作流 DSL + 类型化定义 + 生命周期事件”的现成参照；其 `schedule.on` 与 `listen` 的区分正好对应“触发器负责实例化，watch 动作在实例内等待”的边界；它仍缺少跨实例游标、背压、死信与类/继承体系。

**Argo Workflows** 用 Kubernetes CRD 表达工作流，`Workflow` 同时承担“定义要执行什么”与“存储执行状态”两个职责，文档称其为 live object；模板是函数式单元，`entrypoint` 指定入口；`CronWorkflow` 包装工作流 spec 做定时（<https://argo-workflows.readthedocs.io/en/latest/workflow-concepts/>、<https://cron-workflows/>）。启示是定义与实例混在一个对象里读起来省事，但版本升级和定义编辑会直接碰到运行状态；统一设计应把定义修订与实例固定分开。

**Airflow 与 Dagster** 代表数据编排侧的“时间 + 数据条件”。Airflow 除时间表外支持按资产更新调度 DAG，多个资产须自上次运行后都更新过才调度，`AssetAndTimeSchedule` 在时间到达但资产未就绪时挂起待定槽位等待（<https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/datasets.html>）。Dagster 的 Declarative Automation 让资产声明 `AutomationCondition`，例如 `on_cron` 在上游更新后按刻度执行，由常驻的 automation condition sensor 求值并启动运行（<https://docs.dagster.io/guides/automate/declarative-automation>）。启示：条件监视应表达为可求值的声明式条件与常驻求值器，并显式处理“下游未就绪时是否保留待定槽”；数据新鲜度条件与事件触发共用监视框架。

**Inngest 与 Restate 等新一代持久执行** 把副作用切为命名 step 并记录结果：Inngest 要求 step ID 稳定，已完成步骤在重试与部署后复用结果，`sleep` 或事件等待不占用函数进程（<https://www.inngest.com/docs/features/inngest-functions/steps-workflows>）。其代理模式把每次模型调用与工具调用作为 step，支持运行动态产生的步骤并按已完成结果确定性重放（<https://www.inngest.com/docs/durable-execution/durable-agents>）。启示：对 LLM 代理的运行，“确定性重放 + 步骤结果缓存”比完整事件历史重放更轻，但同样需要稳定步骤 ID 与版本固定。

### 3.2 事件源、触发器与幂等

**GitHub Webhooks 与 Actions** 是“监视 GitHub 新 PR 自动进入处理链”的直接事件源。Webhook 请求带 `X-GitHub-Event`、全局唯一 `X-GitHub-Delivery`（重投递保持同一值）、以及配置密钥时的 `X-Hub-Signature` HMAC 摘要（<https://docs.github.com/en/webhooks/webhook-events-and-payloads>）。最佳实践要求 10 秒内返回 2XX，否则投递记为失败并终止连接；GitHub 不自动重投递，需要定时拉取失败投递后重投；`X-GitHub-Delivery` 还可用于唯一性与防重放（<https://docs.github.com/en/webhooks/using-webhooks/best-practices-for-using-webhooks>、<https://docs.github.com/en/webhooks/using-webhooks/handling-failed-webhook-deliveries>）。Actions 的 `schedule` 事件最小 5 分钟、仅在默认分支生效、高负载时延迟甚至丢队列、公共仓库 60 天无活动自动禁用；`concurrency` 组同一时间只跑一个，`queue: single|max` 控制排队，`cancel-in-progress` 可取消旧运行（<https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows>、<https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/control-workflow-concurrency>）。

启示：外部 webhook 只承诺“尽量送达”，处理链必须做到快速落盘确认、按投递 ID 去重、漏投时用轮询对账、且明确并发策略；定时器有抖动与丢刻度风险，不能用“必然准点”做正确性前提。

**事件信封与幂等模式**。CloudEvents 定义事件上下文属性（含 `id`、`source`、`type` 等）并允许绑定到不同传输（<https://github.com/cloudevents/spec>）；Open Workflow 规范已将生命周期事件按 CloudEvents 发布。事务性 outbox 解决“数据库写入与发消息无法原子提交”的双写问题（<https://microservices.io/patterns/data/transactional-outbox.html>）；幂等消费者模式要求消费者对同一条至少一次投递的消息保持结果一致（<https://microservices.io/patterns/communication-style/idempotent-consumer.html>）。这正对应 Torcho 需要的“运行状态与事件/回写不得双写冲突”。

### 3.3 代理编排、检查点与人机协同

**LangGraph** 用图节点/边组织代理，持久化分两层：checkpointer 保存线程内图状态（支持对话延续、人机协同、时间旅行、容错），store 保存跨线程长期记忆（<https://docs.langchain.com/oss/python/langgraph/persistence>）。`interrupt()` 在节点内暂停并把 JSON 可序列化负载交给调用方，图状态由 checkpointer 保存并无限期等待，恢复用 `Command(resume=...)`，`thread_id` 是恢复指针（<https://docs.langchain.com/oss/python/langgraph/interrupts>）。启示：等待不是轮询，而是持久化“等待状态 + 恢复输入形状”；线程/实例 ID 是显式游标。

**Claude Code 的代理编排与调度**给出了多种形态的边界：

- Agent teams 实验性且默认关闭，由一个 lead 与多个独立上下文队友组成，共享任务列表并可直接互发消息，需要交互式会话；非交互 `-p` 与 Agent SDK 会话不生成队友（<https://code.claude.com/docs/en/agent-teams.md>）。
- `/loop` 是会话内定时任务，使用 cron 工具，间隔最小约 1 分钟，会话恢复时尽量恢复未过期任务；云端 scheduled tasks（原 routines）独立于会话与机器，可组合 schedule、HTTP API、GitHub 仓库事件三类触发器（<https://code.claude.com/docs/en/scheduled-tasks.md>、<https://code.claude.com/docs/en/routines.md>）。
- `/goal` 设定完成条件，每轮结束后由模型判定是否达成，未达成继续下一轮，达成、判定不可能或阻塞错误时停止；判定器只读取代理展示过的内容，不独立执行命令或读文件（<https://code.claude.com/docs/en/goal.md>）。
- Dynamic workflows 由脚本编排大量子代理，运行在后台、可在同会话恢复，把编排本身落在脚本里而非轮次决策（<https://code.claude.com/docs/en/workflows.md>）。
- Channels 通过 MCP 服务器把外部 CI 结果、聊天与 webhook 事件推入运行中的会话（<https://code.claude.com/docs/en/channels.md>）。
- Agent SDK 的 session 持久化的是对话历史而非文件系统状态，文件回滚另有 file checkpointing；可 resume 与 fork（<https://code.claude.com/docs/en/agent-sdk/sessions.md>、<https://code.claude.com/docs/en/agent-sdk/overview.md>）。

启示：会话内定时、云端事件驱动、条件驱动（goal）与脚本编排是四种不同生命周期，不能混为一个“loop”；模型判定适合做显式、受限的完成条件评估，而不应与确定性守卫混写。另可核对 A2A 协议的任务状态：`SUBMITTED`、`WORKING`、`COMPLETED`、`FAILED`、`CANCELED`、`INPUT_REQUIRED`（中断态）、`REJECTED`（终态）、`AUTH_REQUIRED`（中断态），状态带消息与时间戳，只有非终态可订阅更新（<https://raw.githubusercontent.com/a2aproject/A2A/main/specification/a2a.proto>、<https://a2a-protocol.org/latest/specification/>）。这为“活跃/等待输入/需授权/终态”的分类提供协议层参照。

### 3.4 策略、守卫与类型化 IR

**BPMN/DMN 与 FEEL**：DMN 把决策逻辑独立为决策模型与 FEEL 表达式，Camunda 条件事件即用 FEEL 对状态求值（见上）。规范完整但语言重、工具链大。

**Cedar** 把授权策略、实体、实体层级、命名空间与 schema 分离，强调策略与类型化 schema 校验（<https://docs.cedarpolicy.com/overview/terminology.html>）。**CEL** 明确以线性时间、无变更、非图灵完备为设计约束，适合做嵌入式守卫表达式（<https://github.com/google/cel-spec>）。两者共同说明：守卫应是受限表达式而不是任意脚本；授权应由独立策略层计算而不是由工作流定义自行声明。

**学术侧**：

- `WorkflowLLM` 构建 106,763 条、覆盖 83 个应用 1,503 个 API 的工作流微调数据，说明 LLM 生成工作流需要结构化数据与受限表示，不能只靠自由文本（<https://arxiv.org/abs/2411.05451>）。
- `AFlow` 把代理工作流表示为代码图并用搜索优化，说明工作流可被当作可组合、可评估的图程序（<https://arxiv.org/abs/2410.10762>）。
- `AgentSpec` 提出轻量领域特定语言，用触发器、谓词与执行机制约束 LLM 代理运行时行为（<https://arxiv.org/abs/2503.18666>）。
- `BPMN Assistant` 用 JSON 中间表示加函数调用做自然语言编辑 BPMN，相比直接生成 XML 显著降低编辑错误，直接支持“人类可读界面编译到中间 IR，而非让 LLM 直接改底层 XML”（<https://arxiv.org/abs/2509.24592>）。
- 面向人代理协同的 BPMN 扩展工作指出这类工作流需要明确任务责任、代理策略与人工参与的交互点（<https://arxiv.org/abs/2412.05958>）。
- 长事务补偿的经典来源是 Sagas，把长事务拆为带补偿动作的步骤序列（Garcia-Molina & Salem, SIGMOD 1987, <https://doi.org/10.1145/38713.38742>）。

### 3.5 多代理组织、角色与状态机语言先例

**角色与组织的一阶语言**。Shoham 的 AOP 把代理程序写成包含信念、能力、义务与规则的语言，角色与义务是语言级对象而非外部提示（<https://doi.org/10.1016/0004-3702(93)90034-9>）。JaCaMo 将代理（Agent）、环境（Environment）、组织（Organisation，含 Moise 角色/群组/任务分解）与交互四层分开，组织规范独立于代理实现（Boissier 等，Science of Computer Programming 2013，DOI <https://doi.org/10.1016/j.scico.2011.10.004>）。SARL 是通用代理编程语言，把容量（capacity）、技能（skill）、空间与事件内建到语言中（Rodriguez、Gaud、Galland，2014 IEEE/WIC/ACM WI-IAT，DOI <https://doi.org/10.1109/wi-iat.2014.156>）。Ferber 与 Gutknecht 等的 AGR 组织模型区分代理、群组、角色三层，角色是代理在群组中承担的抽象行为与权限（2004，LNCS 2935，DOI <https://doi.org/10.1007/978-3-540-24620-6_15>）。MACODO 面向上下文驱动的动态组织，组织模型把结构、角色、规则与动态变更分开（Weyns 等，ACM TAAS 2010，DOI <https://doi.org/10.1145/1867713.1867717>）。这些工作的共同点是：组织层（群组、角色、共享规则）独立于个体代理实现，并且动态组织变更需要显式模型；它们没有现代代理需要的模型选择、工具适配、凭据隔离与 token 成本审计。

**状态机、继承与并发对象**。Harel 的 Statecharts 提出层次/复合状态、并发区域与历史状态，解决扁平状态机状态爆炸问题（Science of Computer Programming 1987，DOI <https://doi.org/10.1016/0167-6423(87)90035-9>）。Actor 模型把并发单元建模为带邮箱的状态化对象，通信异步、隔离本地状态（Agha，MIT Press 1986，DOI <https://doi.org/10.7551/mitpress/1086.001.0001>）。并发面向对象语言把继承、子类型与行为兼容性带到并发对象；需要核对的是 DOI 归属：<https://doi.org/10.1145/83880.84528> 实际是 Agha 的 "Concurrent object-oriented programming"（Communications of the ACM，1990）；America 的行为子类型工作为 "Designing an object-oriented programming language with behavioural subtyping"（LNCS，1991，DOI <https://doi.org/10.1007/BFb0019440>）以及 America 与 van der Linden 的并行面向对象语言继承与子类型论文（1990，DOI <https://doi.org/10.1145/97945.97966>）。核心教训是：行为子类型要求子类不能撤销父类已承诺的观察行为，这正对应我们要求“子类/状态机不得删除安全不变量与终态语义”。

**访问控制**。Sandhu 等的 RBAC 模型通过用户—角色—权限与会话、角色层级、约束定义访问控制（IEEE Computer，1996，DOI <https://doi.org/10.1109/2.485845>）。RBAC 给出的是授权模型，不处理代理实例的运行时能力交集、插件审批与瞬态写域租约；多代理访问控制文献进一步讨论组织角色与上下文，但缺少与状态机入口动作/委托链的联动，这需要本设计在运行时补齐。

**LLM 多代理角色框架**。MetaGPT 把人类 SOP 编码为角色分工与结构化产物以减少级联错误（<https://arxiv.org/abs/2308.00352>）；ChatDev 以角色分工驱动多阶段软件对话（<https://arxiv.org/abs/2307.07924>）；CAMEL 研究角色扮演式自主协作（<https://arxiv.org/abs/2303.17760>）。近期实证研究比较了平等与层级结构对 LLM 团队表现的影响，发现扁平团队在该研究中表现更好、层级未必提升结果（<https://arxiv.org/abs/2510.07488>）。这些框架的角色主要是提示词/阶段约定，不是可校验的类、版本化能力集合或状态机继承；因此“RoleClass/StateMachineClass + 编译期校验 + 运行时权限封顶”不是既有框架的复刻，而是把 AOP/组织模型、Statecharts 与 RBAC 的原则移植到 LLM 代理运行时，并补上版本固定、审计与成本归属。

**运行时绑定与依赖注入**。Fowler 把依赖注入描述为“把具体实现的选择从使用方移交给装配方”，用于分离配置与使用（<https://martinfowler.com/articles/injection.html>）。OpenAI Agents SDK 的 `Agent` 声明 instructions、model、tools、handoffs、guardrails，`RunConfig` 可在单次运行覆盖 model、provider、session 与工具行为，`Session` 负责持久化历史并支持恢复（<https://openai.github.io/openai-agents-python/models/>、<https://openai.github.io/openai-agents-python/running_agents/>、<https://openai.github.io/openai-agents-python/sessions/>）。Claude Code/Agent SDK 把 hooks、subagents、permissions、sessions、plugins 作为 harness 能力，模型与权限模式是会话/运行设置（<https://code.claude.com/docs/en/agent-sdk/overview.md>）。这些先例支持把角色身份与具体模型/harness 分离：角色类只声明能力与运行条件，部署层提供可替换实现与策略，实例固定解析后的绑定快照。

**状态类化的先例**。面向对象 State 模式把每个状态表示为一个对象、把状态相关行为分派给当前状态对象，上下文对象持有当前状态引用（Gamma 等，Design Patterns，Addison-Wesley 1994，ISBN 0-201-63361-2）。Harel 的 Statecharts 把状态组织为层次与并发区域，带入口/出口动作与历史状态（<https://doi.org/10.1016/0167-6423(87)90035-9>）。W3C SCXML 1.0（2015-09-01 推荐标准）把这一套落地为 XML 状态机表示：状态可复合、可并行，转移由事件触发并以守卫条件限定，可携带可执行内容，并有 `<initial>`、`<final>`、`<history>`、`<onentry>`、`<onexit>` 等构造（<https://www.w3.org/TR/scxml/>）。XState 把状态机/状态图作为可执行模型，支持嵌套、并行、历史、守卫、动作、延迟转移、持久化与 Actor 运行时；守卫是事件经过时检查的条件函数，假则继续评估后续条件（<https://stately.ai/docs/state-machines-and-statecharts>、<https://stately.ai/docs/guards>）。这些先例证明了“状态有独立行为与契约、父状态机组合状态实例”的可行性；风险是 SCXML/XState 的任意表达式与任意副作用函数把安全边界留给宿主语言，不能直接嵌入我们的运行时，需要把守卫与动作限制为类型化、无副作用的受限原语。

### 3.6 人类参与、审批与授权实践

**流程引擎的人工任务**。Camunda 8 的 user task 把需要人做的工作建模为任务实例：流程到达时停在该点并创建任务实例，等待人工完成；任务支持分派、调度、表单、变量映射，并可在 ad-hoc 子流程中作为 human-in-the-loop 节点（<https://docs.camunda.io/docs/components/modeler/bpmn/user-tasks/>）。AWS Step Functions 的等待回调任务令牌提供同类机制：任务把令牌交给外部系统，工作流暂停等待令牌回调后继续（<https://docs.aws.amazon.com/step-functions/latest/dg/connect-to-resource.html>）。LangGraph 用 `interrupt()` 保存状态并无限期等待外部输入（<https://docs.langchain.com/oss/python/langgraph/interrupts>）；A2A 用 `INPUT_REQUIRED` 与 `AUTH_REQUIRED` 两个中断态表达需要人或授权输入（<https://raw.githubusercontent.com/a2aproject/A2A/main/specification/a2a.proto>）。共同模式是：等待是持久状态，人工输入是一个类型化事件，完成后恢复。

**代理框架的工具级审批**。OpenAI Agents SDK 的 HITL 流程用工具声明的 `needs_approval`（布尔或按调用判定的函数）决定是否需要人批准敏感工具调用；待批准项作为运行中断暴露，运行状态由 `RunState` 保存并可恢复；审批范围覆盖整个运行，包括 handoff 与嵌套 `Agent.as_tool()` 内部的工具；当 SDK 无法安全解析参数（缺失、空、畸形 JSON、非对象、非标准数值常数）时审批回调不被调用而转人工批准（fail closed）（<https://openai.github.io/openai-agents-python/human_in_the_loop/>）。Claude Code 的权限系统用 allow/deny/ask 规则与权限模式管理工具操作，提示中展示即将执行的动作并由人工选择（<https://code.claude.com/docs/en/permissions.md>）。GitHub Actions 部署环境用保护规则要求指定审查人批准或等待计时后放行，待审部署可由有权限者批准或拒绝（<https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments>、<https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/review-deployments>）。

**授权与职责分离**。RBAC 模型包含角色层级与约束，静态/动态职责分离要求互斥角色不能同时由同一主体持有或在同一会话激活（Sandhu 等，DOI <https://doi.org/10.1109/2.485845>）。上述实践共同表明：审批必须是绑定到具体动作/版本的持久待决状态，判定结果要能恢复与审计；但这些框架大多把“谁有权批准”留给宿主应用配置，缺少把最高权限角色建模为可由人或代理持位、且受托执行角色不能自行取得或自我批准权威的显式模型，这需要在我们的设计中补充。

## 4. 横向比较结论

| 维度 | Temporal | Step Functions / ASL | Camunda 8 / BPMN | Open Workflow Spec | Airflow / Dagster | Inngest / LangGraph | Claude Code / A2A |
|---|---|---|---|---|---|---|---|
| 定义形态 | 代码 | JSON 状态机 | BPMN XML + DMN/FEEL | YAML/JSON DSL | Python DAG/资产 | 代码 + 持久 step / 图 | 会话、循环、goal、云端定时 |
| 持久化机制 | 事件历史重放 | 托管执行记录 | 引擎状态 + 事件订阅 | 规范定义，生命周期云事件 | 调度器 + 元数据库 | step 结果日志 / checkpointer | 会话记录 / 平台任务 |
| 等待与人工 | 信号/更新/定时器/活动心跳 | Wait、回调令牌 | 消息、信号、定时器、条件事件 | Wait、Listen、回调任务 | Sensor、资产条件 | 事件等待、interrupt | ask、input-required、goal |
| 循环与并发 | 代码循环 + Continue-As-New | Next 跳转、Map/Parallel | 网关、多实例、子流程 | For/Fork | DAG 任务/分区 | 动态 step、并行 | 多代理、后台脚本 |
| 版本与迁移 | 补丁/Worker 版本 | 定义版本随部署 | 部署新版本 + 显式迁移计划 | 规范版本字段 | 重跑/回填 | step ID 稳定 + 部署重放 | 会话恢复、配置快照有限 |
| 权限与守卫 | 代码内约束，外部鉴权 | IAM 资源 ARN | FEEL 表达式、引擎权限 | 表达式、密钥引用 | 连接与配置 | 应用内策略 | 工具权限、沙箱、模型判定 |
| 主要代价 | 重放确定性约束强 | 平台绑定、无内建预算 | 规范庞大、XML 重 | 生态与实现较少 | 数据场景特化 | 平台/框架绑定 | 产品内能力，不易本地统一 |

三条最关键的横向结论：

1. 所有可恢复系统都把“等待”存成数据而不是进程驻留：定时器、信号订阅、检查点、事件等待都由持久记录驱动；重启时按记录恢复或重新求值。
2. 版本固定是持久工作流的前提：定义更新不能改写活跃实例的已解析结构；要么像 Temporal 靠补丁与 Worker 版本，要么像 Camunda 用显式迁移计划，要么像 Inngest 固定 step ID 并对旧执行重放旧逻辑。
3. 自然语言只适合当作者界面：AgentSpec、BPMN Assistant、WorkflowLLM 与 AFlow 都表明，LLM 输出必须落到结构化中间表示，再经过类型、能力与图校验；直接执行自由文本无法保证确定性、权限与终止。

## 5. 对当前 Torcho/OpenSpec 的直接映射

| 需求 | 现有最近机制 | 缺口 |
|---|---|---|
| 持久角色与短命角色 | `Survival`/`ReclaimPolicy` 默认值与 `when_done` | 生命周期由角色名推断，不是类上可声明、可继承的属性；无服务心跳、游标与休眠 |
| 自定义角色 | WorkRole 十词 + profile 正文/技能/降权 | 词表封闭、权限表硬编码；不能新增角色类、属性 schema 或能力集合 |
| 状态机扩展 | `State` 枚举 + `transition::step` 纯函数 | 状态/转移写死在 Rust 枚举；无类、继承、复合状态、扩展点或 DSL |
| 事件触发与监视 | swarm wait 提交游标、`torcho send` | 无外部事件源、事件信封、去重、游标持久化、背压与死信 |
| 循环 | 无 | 无循环构造、预算、迭代实例或 Continue-As-New 等价物 |
| 持久任务/服务 | OpenSpec leaf-v1 叶子任务 + 证据 | 只有一次性叶子；无服务、监视、触发器、实例与版本固定 |
| 守卫与模型判断 | 派发角色契约、接受命令 | 无受限守卫表达式，无显式模型判定节点与预算 |
| 权限与沙箱 | 权限四级封顶、租约令牌、profile 降权 | 无能力集合交集、插件 manifest 审批、动作沙箱声明 |
| 单写者与幂等 | 有序单写者快照 + swarm 提交游标 | 无事件日志/outbox，运行事实与 tasks.org 回写会形成双写风险 |
| 看板与面板 | Swarm 看板、Panel 枚举 | 创建/邀请权限未按 Architect/Manager 角色开放；面板默认未与角色类绑定 |
| 笔记与报告 | 报告处置、证据哈希、审计文件 | 无跨定义/类的版本审计轨迹与迁移记录 |

## 6. 来源清单

访问日期均为 2026-12-17。

- Temporal：<https://docs.temporal.io/workflows>、<https://docs.temporal.io/workflow-definition.md>、<https://docs.temporal.io/workflow-execution.md>、<https://docs.temporal.io/schedule.md>、<https://docs.temporal.io/develop/typescript/versioning.md>、<https://docs.temporal.io/develop/typescript/continue-as-new.md>、<https://docs.temporal.io/sending-messages.md>、<https://docs.temporal.io/encyclopedia/detecting-activity-failures.md>、<https://docs.temporal.io/child-workflows.md>
- AWS Step Functions：<https://docs.aws.amazon.com/step-functions/latest/dg/concepts-amazon-states-language.html>、<https://docs.aws.amazon.com/step-functions/latest/dg/connect-to-resource.html>、<https://docs.aws.amazon.com/step-functions/latest/dg/concepts-error-handling.html>
- Camunda 8 / OMG：<https://docs.camunda.io/docs/components/concepts/messages/>、<https://docs.camunda.io/docs/components/concepts/signals/>、<https://docs.camunda.io/docs/components/modeler/bpmn/timer-events/>、<https://docs.camunda.io/docs/components/modeler/bpmn/conditional-events/>、<https://docs.camunda.io/docs/components/modeler/bpmn/message-events/>、<https://docs.camunda.io/docs/components/concepts/process-instance-migration/>、<https://docs.camunda.io/docs/components/concepts/incidents/>、<https://www.omg.org/spec/BPMN/2.0.2/About-BPMN>、<https://www.omg.org/spec/DMN/1.6/About-DMN>
- Open Workflow Specification：<https://github.com/open-workflow-specification/specification/blob/main/dsl.md>
- Argo Workflows：<https://argo-workflows.readthedocs.io/en/latest/workflow-concepts/>、<https://argo-workflows.readthedocs.io/en/latest/cron-workflows/>
- Airflow / Dagster：<https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/datasets.html>、<https://docs.dagster.io/guides/automate/declarative-automation>
- GitHub：<https://docs.github.com/en/webhooks/webhook-events-and-payloads>、<https://docs.github.com/en/webhooks/using-webhooks/best-practices-for-using-webhooks>、<https://docs.github.com/en/webhooks/using-webhooks/handling-failed-webhook-deliveries>、<https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows>、<https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/control-workflow-concurrency>
- LangGraph：<https://docs.langchain.com/oss/python/langgraph/persistence>、<https://docs.langchain.com/oss/python/langgraph/interrupts>
- Inngest：<https://www.inngest.com/docs/features/inngest-functions/steps-workflows>、<https://www.inngest.com/docs/durable-execution/durable-agents>
- Claude Code / Agent SDK：<https://code.claude.com/docs/en/agent-teams.md>、<https://code.claude.com/docs/en/scheduled-tasks.md>、<https://code.claude.com/docs/en/routines.md>、<https://code.claude.com/docs/en/goal.md>、<https://code.claude.com/docs/en/workflows.md>、<https://code.claude.com/docs/en/channels.md>、<https://code.claude.com/docs/en/agent-sdk/sessions.md>、<https://code.claude.com/docs/en/agent-sdk/overview.md>
- A2A：<https://a2a-protocol.org/latest/specification/>、<https://raw.githubusercontent.com/a2aproject/A2A/main/specification/a2a.proto>
- 策略与事件：<https://docs.cedarpolicy.com/overview/terminology.html>、<https://github.com/google/cel-spec>、<https://github.com/cloudevents/spec>、<https://microservices.io/patterns/data/transactional-outbox.html>、<https://microservices.io/patterns/communication-style/idempotent-consumer.html>
- 论文与多代理/语言先例：<https://arxiv.org/abs/2411.05451>、<https://arxiv.org/abs/2410.10762>、<https://arxiv.org/abs/2503.18666>、<https://arxiv.org/abs/2509.24592>、<https://arxiv.org/abs/2412.05958>、<https://doi.org/10.1145/38713.38742>、<https://doi.org/10.1016/0004-3702(93)90034-9>、<https://doi.org/10.1016/j.scico.2011.10.004>、<https://doi.org/10.1109/wi-iat.2014.156>、<https://doi.org/10.1007/978-3-540-24620-6_15>、<https://doi.org/10.1145/1867713.1867717>、<https://doi.org/10.1016/0167-6423(87)90035-9>、<https://doi.org/10.7551/mitpress/1086.001.0001>、<https://doi.org/10.1145/83880.84528>、<https://doi.org/10.1007/BFb0019440>、<https://doi.org/10.1145/97945.97966>、<https://doi.org/10.1109/2.485845>、<https://arxiv.org/abs/2308.00352>、<https://arxiv.org/abs/2307.07924>、<https://arxiv.org/abs/2303.17760>、<https://arxiv.org/abs/2510.07488>、<https://martinfowler.com/articles/injection.html>、<https://openai.github.io/openai-agents-python/models/>、<https://openai.github.io/openai-agents-python/running_agents/>、<https://openai.github.io/openai-agents-python/sessions/>、<https://www.w3.org/TR/scxml/>、<https://stately.ai/docs/state-machines-and-statecharts>、<https://stately.ai/docs/guards>、<https://docs.camunda.io/docs/components/modeler/bpmn/user-tasks/>、<https://openai.github.io/openai-agents-python/human_in_the_loop/>、<https://code.claude.com/docs/en/permissions.md>、<https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments>、<https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/review-deployments>
- 本地代码：`crates/herdr-core/src/orchestration/{roles.rs,role_config.rs,run.rs,run/transition.rs,graph.rs,swarm.rs,persistence.rs}`、`crates/herdr-core/src/skill/*.md`、`/Volumes/LEGION_PSSD/code/openspec/src/core/{parsers/org-tasks.ts,org-task-execution.ts,org-task-graph.ts,org-task-graph-store.ts}`、`src/commands/{task.ts,graph.ts,validate.ts}`、`schemas/spec-driven-org/schema.yaml`。
