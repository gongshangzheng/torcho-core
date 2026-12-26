# 状态机可扩展性与 Torcho/OpenSpec 统一工作流设计备忘录：第 3 卷（5. Torcho 侧调整方案及 6–10 节）

返回主索引：[state-machine-extensibility-design-memo.md](state-machine-extensibility-design-memo.md)。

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
