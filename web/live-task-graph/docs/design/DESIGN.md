# Torcho Graph 任务图设计与高保真原型

本文定义 Torcho 任务图（graph）的归属边界、数据契约、五个默认视图、交互与可访问性、实时更新、增量布局与历史回放、权限与分享、内置前端包边界和实现分期。配套交付物包括自包含高保真原型 `index.html`、截图 `screenshots/`、演示脚本 `DEMO.md`、接口与验收清单 `API-AND-ACCEPTANCE.md` 以及脱敏样例 `examples/`。

当前阶段只产出设计与原型。文中所有后端接口、SSE 事件、分享服务与权限边界均为设计目标；原型使用浏览器内样例夹具模拟读取模型与事件流，不连接 Torcho 后端，也不声称相关接口已经实现。

## 1. 依据与范围

只读检查确认了以下现状，设计以它们为输入：

- OpenSpec CLI 提供 `openspec task graph --change <change> --json`、`openspec task show` 与 `validate --strict --json`，输出节点树、位置、状态、`:ROLE:` 提示、`:DRIVER:`、`:FILES:`、`:RESOURCES:`、依赖、entry 阻塞与 delivery 信息。当前 graph 输出不包含目标/动作正文、验收条件正文、证据引用与产物引用，这些字段需要在新版任务文档契约中补齐。OpenSpec CLI 目前还提供依赖波次视图，目标边界把这些派生结果迁到 Torcho。
- Torcho 的 `crates/herdr-core/src/orchestration/graph.rs` 已经通过 CLI 读取 OpenSpec 图，并把叶子映射为 `Leaf`，计算准入可启动性、写域 glob 交集与资源冲突。`torcho graph <change> <checkout>` 只做读取与准入规划，不写任务状态。
- Torcho 的运行事实已经分别存放在独立记录表中：`runs.json`（Run 记录与状态机 `Admitted / Provisioned / Executing / Settled / Verified / Reaped / Terminated / Blocked / NeedsHuman`、`work_role` 与权限档、验收命令、终端、工作区与租约引用、停放原因、报告处置、handover、rounds 与事件历史）、`workspaces.json`（工作树与分支）、`leases.json`（读写租约、generation、校验状态与阻塞原因）、`swarm.json`（成员与消息板）。`torcho reap` 检查收割门禁，`torcho workspace preflight` 检查工作树清理六项门禁。
- OpenSpec 负责任务文档解析、任务状态、验收条件与证据引用的写入（`openspec task start|done|cancel|reopen|evidence` 等命令），Torcho 从不直接改写任务状态。

本设计的目标是把 graph 的派生与展示从 OpenSpec 移到 Torcho，并把图前端做成 Torcho 内置前端包；OpenSpec 保留校验后的任务文档职责，Torcho 保留运行事实与只读读取模型职责。设计不引入新的写入口，不在图中直接修改任务或运行状态。

## 2. 归属边界与数据契约

### 2.1 责任划分

| 能力 | 所有者 | 说明 |
| --- | --- | --- |
| `tasks.org` 解析、类型与引用校验、结构化任务文档 | OpenSpec | 输出带版本号的任务文档与结构化诊断；校验失败不输出部分文档 |
| 任务状态、验收条件、证据记录、位置与依赖编辑 | OpenSpec 命令 | Torcho 与图只读消费；修改通过 OpenSpec 命令完成 |
| 运行、分配、角色、租约、工作树、等待、审批、收割 | Torcho 事实表 | 独立记录文件与 core API 持有事实；图只读消费 |
| 任务树、依赖、波次、关键路径、就绪/准入阻塞、冲突叠加、Manager 范围、证据链 | Torcho 读取模型 | 由任务文档与运行事实派生，可随时重建；派生结果不作为事实源 |
| 通用图渲染、默认视图、拖动与坐标、增量生长、历史回放、a11y | 独立前端包（原型先以单文件实现） | 只依赖通用 JSON 图数据与事件协议，不依赖 Torcho 后端 |
| 实时读取模型 API、SSE 事件流、只读快照生成与签发 | Torcho core/本地服务 | 默认绑定本机回环地址；公开分享只提供静态快照 |

图的定位是派生视图。任务与运行事实的修改仍走各自命令、预览与 CAS；图不提供直接写入接口。原型中的“复制命令”只复制文本，不执行命令。

### 2.2 OpenSpec 任务文档契约 v1

建议把现有 `task graph` 输出扩展为版本化任务文档（命令名可保留 `openspec task graph --json`，也可新增 `openspec task export --json`；两者必须共用同一校验与序列化逻辑）：

```json
{
  "formatVersion": 1,
  "change": "torcho-graph-view",
  "source": {
    "path": "openspec/changes/torcho-graph-view/tasks.org",
    "sha256": "ce693b3686840931f0c8c05816eb0dc9ef59a6c5e8641b340fb8838d5a660e9d",
    "taskModel": "leaf-v1",
    "validator": "openspec strict"
  },
  "nodes": [
    {
      "id": "cfe18976-9375-4692-a4cb-e063386e6411",
      "position": "1.2",
      "parentId": "…",
      "childIds": [],
      "kind": "leaf",
      "title": "生成增量读取模型与派生事件",
      "goal": "把任务文档与运行事实合并为增量读取模型。",
      "action": "实现派生规则，输出 revision 与 delta。",
      "state": "TODO",
      "materializedState": "TODO",
      "taskRole": "executor",
      "driver": null,
      "files": ["crates/herdr-core/src/orchestration/graph/**"],
      "resources": ["shared-cargo"],
      "dependsOn": ["…"],
      "acceptance": [
        { "id": "ac-1", "text": "派生模型覆盖三类事实", "command": "cargo test -p herdr-core --test graph_read_model" }
      ],
      "evidenceRefs": ["…"],
      "artifactRefs": ["crates/herdr-core/src/orchestration/graph/derive.rs"]
    }
  ],
  "diagnostics": []
}
```

契约要求：

- 文档只描述任务与规格结构：父子关系、位置、依赖、字段、验收条件、证据引用与产物引用。波次、关键路径、就绪叠加、写域冲突、资源冲突、Manager 范围与视图布局全部由 Torcho 或前端派生，不进入 OpenSpec 输出。
- 每个节点必须有稳定 ID。树由 `parentId` 表达，`childIds` 仅作便利字段；Torcho 校验 `parentId` 引用与环，禁止同时信任两份父子关系。
- 状态词只允许 OpenSpec 已有集合（`TODO / DOING / WAITING / DONE / CANCELLED / ABORTED`），汇总规则由 OpenSpec 输出 `materializedState`，Torcho 不自行推断任务状态。
- `dependsOn` 只引用同一变更内的节点 ID；`files` 与 `resources` 是声明快照。校验诊断使用结构化 `{severity, code, message, positions}`；存在 error 时 Torcho 返回 `openspec_unreadable` 或 `task_document_invalid`，不生成读取模型。
- `evidenceRefs` 指向 OpenSpec 证据记录 ID，证据正文由 OpenSpec 或证据命令读取；Torcho 在证据链视图中按引用展开，不修改记录。
- 版本兼容：`formatVersion` 不在 Torcho 支持集合内时拒绝生成并从日志报告原因；旧任务模型（如 `leaf-v0`）只允许作为历史只读快照读取，不进入准入规划。

原型中的任务文档样例经过裁剪后放在 `examples/graph-snapshot.example.json` 的 `nodes` 字段中；生产契约应在 OpenSpec 仓或共享 schema 包中发布 JSON Schema，并由 Torcho 构建期生成类型。

### 2.3 Torcho 运行事实与关联

读取模型按任务键关联 OpenSpec 文档与 Torcho 事实：

- 图来源 Run 的 `change` 与 `leaf`（完整 ID 或位置解析后固化）关联 OpenSpec 节点 ID。直接任务（`--direct`）没有 OpenSpec 变更，读取模型将其归入虚拟的 `direct` 分组，并以 `task_id` 作为节点键。
- Run 记录提供运行状态、`work_role` 与权限档、Agent/模型、终端/会话、工作区与租约引用、验收命令快照、停放原因、报告处置、handover、rounds 与历史事件。终端实时状态由终端记录按引用读取，不复制进 Run 记录，也不复制进读取模型的事实层；读取模型仅投影展示所需快照。
- 工作树来自 Workspace 记录（名称、分支、路径、generation）；租约来自 Lease 记录（`lease_id`、generation、读写模式、校验状态 Active/Stale/Blocked、到期时间与阻塞原因）。租约能力令牌与摘要不进入读取模型或快照。
- 冲突由 Torcho 准入规则派生：写域使用 `:FILES:` glob 交集，声明无法证明位于仓库内时按整仓库处理；未声明写域的 OpenSpec 叶子与任何写域不冲突，`:RESOURCES:` 独占令牌始终参与冲突判断。读取模型输出冲突边时保留重叠模式与持有者节点，指向对应 Run 与租约。
- Manager 范围是展示层的角色归类。当前 Run 记录没有显式的 Manager 绑定字段；原型使用 `managerId` 表示这一关系。生产实现建议在准入时新增可选不可变字段 `manager_run_id`（可由长驻 planner/coordinator 的 direct Run 担任），由 Torcho API 校验目标范围并投影为 `managerScope`。另一个可选路径是从 swarm board 的 coordinator 成员与 terminal 归属推导，但该推导需要明确记录来源与优先级，避免与租约事实混淆。此字段不进入 OpenSpec 任务文档。
- 辅助展示字段：当前动作由 Run 的当前轮次/轮次结束摘要与停放原因派生；验收失败原因来自停放记录与证据记录；证据链按节点聚合验收、报告、收割与人工裁决事件，保持追加顺序。

### 2.4 读取模型：GraphSnapshot 与 GraphDelta

Torcho 生成只读读取模型，核心对象如下（完整字段与事件形状见 `API-AND-ACCEPTANCE.md`）：

- `GraphSnapshot`：`change` 元数据、`planVersion`、`planSha`、`stateRevision`、`nodes[]`、`edges[]`、`conflicts[]`、`managers[]`、`versions[]`、`timeline[]`、`layoutHints`（仅默认视图分组信息）与生成时间。
- 节点同时携带三个独立维度：`taskState`（OpenSpec 任务状态）、`runFact`（Torcho 运行/分配状态与停放）、`assignment`（角色、Agent、终端、工作区与租约）。这三个维度在数据上分开命名，在 UI 上分别编码，避免合并成单一颜色含义不清的状态。
- 派生规则：
  - 树边只来自 OpenSpec `parentId`，作为所有视图的共享节点集合与父子关系。
  - 依赖边来自 OpenSpec `dependsOn`；满足状态由被依赖节点任务状态是否为 `DONE/CANCELLED` 判定，未满足依赖只表达任务层的前置条件。
  - 执行波次按依赖深度计算：无依赖为第 1 波，其余为所有前置依赖最大波次加 1。关键路径从最大波次节点向前回溯波次最深的依赖链；关键路径只用于说明并行批次与最早完成时间，不改变树顺序。
  - 就绪分成两层：`entry.ready` 由 OpenSpec 给出；Torcho 准入再叠加资源与写域冲突。读取模型分别输出“OpenSpec 就绪”与“Torcho 准入阻塞（resource_conflict / write_domain_conflict / write_lease / resource_pressure / window_full）”，因此存在“OpenSpec 就绪但 Torcho 阻塞”的节点。
  - 运行状态来自 Run 状态机；`NeedsHuman` 且停放原因为验收失败时派生等待类型 `approval`；`Verified` 且报告与租约满足时派生等待类型 `reap`；依赖未满足派生 `dependency`；准入资源或写域冲突派生 `resource` / `write_conflict`。这些等待类型用于筛选与叠加，不覆盖原始事实。
- `stateRevision` 每次事实提交单调递增；`planVersion` 每写入一次 OpenSpec 计划递增并带 `planSha`。读取模型在内存中按变更缓存，事实表变化或 OpenSpec 文档哈希变化时增量重建。重建失败时保留上一份成功快照并带上 `stale: true` 与错误诊断，避免向界面提供半份图。

### 2.5 版本、CAS 与写入规则

- 计划变更：OpenSpec 命令写入 `tasks.org`，生成新的 `planVersion`、`planSha` 与变更 diff；Torcho 监听或按需读取后产出 `plan.diff` 与新的读取模型。
- 运行/任务状态变更：
  - 任务状态、验收与证据记录只由 OpenSpec 任务命令修改。图不提供修改入口。
  - 派发、裁决、租约、收割由 Torcho 命令或受权限约束的 API 修改。图界面只读展示等待原因、唤醒条件、下一步自动动作与可复制的 CLI 命令。后续若提供命令面板，也必须先展示预览（受影响节点、状态迁移、门禁与冲突），请求携带 `expectedPlanSha` 与 `expectedStateRevision`，版本不一致时服务端返回 `stale_view` 并拒绝执行，客户端随后触发全量 resync。
- 计划 Diff 以服务端或 CLI 生成的计划版本差异为准；前端不自行计算规范差异，只做高亮与筛选。
- 历史版本与迁移只读保留。任务模型迁移记录由 OpenSpec 发布，Torcho 以版本条目投影，不重写历史快照。

## 3. 默认视图与信息架构

### 3.1 界面结构

原型采用单页工作台布局，自包含 HTML、无外部请求：

- 顶栏：Torcho 标识、变更名称与计划版本、统一搜索、实时连接状态（SSE/断线/重连/只读快照）、筛选、深浅主题、分享导出、演示菜单、帮助。
- 第二栏：五个默认视图切换；当前视图的叠加层开关（依赖、冲突、关键路径、阻塞链、自动适应）、缩放、重置布局、折叠/展开、聚焦路径、实时跟随；演进视图显示回放与自动适应控制。
- 主区域：图舞台（节点与边、波次列、范围带、minimap、回放控制条、连接横幅）；演进视图底部展开变更面板（时间线、计划 Diff、版本与迁移、证据链）。
- 右侧检视栏：未选中节点时显示当前视图概览、指标、需要关注的问题、准入窗口与最近事件；选中节点时显示节点详情。窄屏下检视栏变为滑出抽屉。
- 状态栏：`stateRevision`、计划版本或回放帧、来源与校验器、图例快捷入口、脱敏与只读标记、固定坐标数量、快捷键入口。

所有视图共享同一组节点 ID、任务/运行/角色状态数据与选中节点。切换视图保留选中节点与搜索筛选状态；每个视图保存独立的自动布局、缩放与手动拖动坐标。

### 3.2 五个默认视图

| 视图 | 默认布局 | 主要信息 | 专属控件 |
| --- | --- | --- | --- |
| 任务树（默认） | 从左到右的父子层级树，叶子按树顺序纵向排列，父节点居中于子范围 | 父子范围为主结构；依赖边与冲突边叠加在右侧弧线区；波次 badge 与波次高亮 | 波次高亮、依赖/冲突叠加、聚焦路径、折叠/展开、重置布局 |
| 波次 | 左侧“范围与 Manager”竖列 + 右侧按依赖深度排列的波次列（W1/W2/W3…），父节点仍在范围列 | 每列统计就绪、等待依赖、等待人工、完成数量；关键路径节点带 CP 标记与强调边；可用于判断当前与后续批次 | 关键路径高亮、依赖/冲突叠加、重置布局 |
| 依赖阻塞 | 仅叶子任务的依赖 DAG，按波次分列；顶部显示根与范围 chips 可选中；不绘制父子边 | 上游/下游依赖、阻塞链、写域重叠、资源竞争、需人工处理节点；卡片直接列出“上游”与“冲突/写域” | 阻塞链淡化非相关节点、依赖/冲突开关、重置布局 |
| 执行态势 | 父子层级沿用任务树布局，叶子列叠加 Manager 范围带 | Manager 绑定范围与当前动作、运行中/空闲/等待的 Agent 与角色、终端、工作树/分支、租约状态、等待类型与原因、当前动作 | 依赖/冲突开关、折叠/展开、重置布局、跟随实时更新 |
| 演进时间线 | 图区回放历史快照的树与依赖图，底部为变更面板 | 帧进度与回放控制、当前帧增量变化（新增/变化/移除/边）、底部时间线、计划 Diff、版本与迁移、证据链 | 播放/暂停、上一帧/下一帧、帧跳转、速度、从头重播、自动适应、重置布局 |

任务树视图承担默认入口；波次视图用于排期与并行批次判断；依赖阻塞视图用于定位阻塞链与人工处理项；执行态势视图用于值班监看；演进时间线视图用于展示 Change 如何从少量任务草稿长成完整任务树与依赖图。

在依赖阻塞视图中，根与范围节点以顶部可点击 chips 保留，全部节点 ID 与查看状态仍来自同一模型；这样既突出依赖与阻塞，又不丢失范围的选中与跳转能力。

### 3.3 节点详情

节点详情按固定顺序展示，三类状态维度的来源与视觉编码保持分离：

1. 头部：节点位置、标题、父级跳转、关闭按钮。
2. 三个独立状态格：`任务状态 · OpenSpec`、`运行/分配 · Torcho`、`角色/权限档 · Torcho`；每格带来源说明与原始记录引用（任务文档、Run ID 与 attempt、`work_role` 与权限档）。
3. 目标与动作：节点目标正文与动作说明。
4. 阻塞、等待与下一步：等待类型、原因、唤醒条件、下一步自动动作；需要人工裁决时给出只读命令与复制按钮。
5. 子任务列表（范围节点）。
6. 依赖与被依赖：可点击跳转的前置依赖与下游节点。
7. 验收、证据与产物：验收条件、命令、通过/失败/待运行状态；只追加的证据记录；产物引用。
8. 当前分配、运行、会话：Manager 范围、Agent/模型、终端/会话（脱敏）、权限与生命周期策略（survival、reclaim、panel）、报告处置、停放原因。
9. 写域、工作树与租约：`:FILES:` 与 `:RESOURCES:` 声明、准入冲突详情与持有者、工作树名称与状态、分支、路径（可脱敏）、租约状态与到期信息。
10. 历史事件：Run 或 Manager 的状态机事件，当前状态置顶。
11. 操作与只读声明：聚焦路径、复制节点链接、折叠/展开子树；修改必须通过命令、预览与 CAS。

### 3.4 任务状态、运行状态、角色维度与图例

| 维度 | 来源 | 编码方式 | 示例 |
| --- | --- | --- | --- |
| 任务状态 | OpenSpec `state` / `materializedState` | 方角标签 + 字形（`✓ DONE`、`▸ DOING`、`○ TODO`、`◷ WAITING`）+ 颜色；节点左侧色条同色 | 3.2 为 `TODO`，即使 Torcho 准入阻塞也不改写任务状态 |
| 运行/分配状态 | Torcho Run | 描边芯片 + 字形（`◉ Executing`、`◆ NeedsHuman`、`⊘ Blocked`、`✓ Verified`、`▣ Reaped`、`— 未分配`） | 3.1 任务状态 `DOING`，运行状态 `NeedsHuman` |
| 角色/权限档 | 准入时 `work_role` 与权限档 | 几何形状 + 字母（六边形 M = Manager、圆形 E = Executor、菱形 V = Verifier）+ 文字标签 | M1/M2 为长驻 planner Manager；3.1 为 Verifier/reviewer；4.1 为 Executor/writer |
| 等待类型 | Torcho 派生 | 独立小标签与字形（`◈ 等待审批`、`◇ 资源冲突`、`◧ 写域冲突`、`↳ 等待依赖`、`▣ 待收割`） | 2.2 资源冲突；3.2 写域冲突；3.1 等待审批 |

颜色不单独承担语义：每个标签同时有字形、文字与边框/形状差异。深度主题与浅色主题均提供对比度足够的文字与标签；`prefers-reduced-motion` 生效时关闭过渡与脉冲动画。

边与叠加编码：

- 实线浅色：父子范围边。
- 虚线：依赖边。已满足为青色，未满足为琥珀色，选中节点时高亮相关边并显示标签。
- 点线玫红：写域/资源冲突边，带 `!` 标记；依赖阻塞视图中卡片同时列出冲突持有者与类型。
- 关键路径（波次视图）：`CP` 标记 + 强调色边；可在工具栏关闭。
- 演进/实时高亮：新增节点带青色描边与“新增”标记，变化节点带琥珀描边与“变化”标记，需人工节点带玫红标记；已移除节点以虚线幽灵淡出。

### 3.5 响应式布局

- 宽屏（≥ 1180px）：图舞台 + 右侧 372px 检视栏；全量工具栏与状态栏图例显示。
- 中等宽度（900–1180px）：检视栏缩窄到 340px；顶栏隐藏品牌副标题；状态栏图例收起。
- 窄屏（< 900px）：图舞台占满宽度，检视栏变为右侧滑出抽屉并带遮罩；节点按深度缩进为纵向列表，保留折叠、选择、搜索、筛选与详情抽屉；minimap 与边层隐藏，边信息转为卡片上的等待/依赖/冲突标签。
- 手机（≤ 600px）：顶栏压缩为标识、搜索、连接状态与图标按钮；视图切换栏横向滚动；详情三态格由三列改为单列条目。

## 4. 交互与可访问性

### 4.1 键盘与鼠标

| 操作 | 行为 |
| --- | --- |
| `1`–`5` | 切换任务树、波次、依赖阻塞、执行态势、演进时间线 |
| `/` | 聚焦搜索框；Enter 选中首个匹配节点并滚动可见 |
| 方向键 ↑/↓ | 在当前视图的节点 DOM 顺序间移动焦点 |
| 方向键 ←/→ | 折叠已展开子树；展开已折叠子树；移动到父节点或首个可见子节点 |
| Enter / Space | 打开节点详情 |
| 鼠标拖动节点 | 固定当前视图中该节点的坐标，实时更新相连边，不改变任务依赖、状态或事实数据 |
| `F` | 切换根到所选节点的路径聚焦，其他节点淡化 |
| `P` | 暂停或恢复实时跟随；暂停后新事件计数，可“回到当前” |
| `T` | 切换深色/浅色主题 |
| `Esc` | 关闭弹层或清除选择 |
| `?` | 打开说明与快捷键 |
| 演进视图 `Space` / `R` | 播放/暂停自动演进；从头重播并重置演进布局 |
| 搜索、筛选、波次高亮、折叠子树、minimap 点击/跳转 | 均可用鼠标操作；所有图标按钮带 `aria-label` 与可见焦点环 |

节点使用 `role="treeitem"`、`aria-selected`、`aria-expanded`、`aria-level`，图舞台使用 `role="tree"`。节点嵌套按钮仅折叠按钮，事件委托优先命中折叠按钮。弹层使用 `aria-modal` 或对话框角色，连接与 toast 使用 `role="status"` / `aria-live`。所有交互均提供等效鼠标路径。

### 4.2 搜索与筛选

- 搜索覆盖节点位置、ID、标题、目标/动作、任务状态、运行状态、等待原因与唤醒条件、Run ID、Agent、work_role、工作树名称/分支、终端/会话、写域、资源、依赖、验收条件、证据摘要与产物路径；匹配结果高亮节点，祖先节点作为上下文保留，非匹配节点淡化。无匹配时显示可清除条件的空状态面板。
- 筛选按多选条件组合：任务状态（OpenSpec）、运行状态（Torcho）、角色（Manager/Executor/Verifier）、Manager（M1/M2）、等待类型（审批/资源/写域/依赖/待收割/无）、Agent、写域（core/graph、api/graph、orchestration、tests、ui、docs）。不同组之间取交集，同组多选取并集；祖先节点保留为上下文。
- 波次高亮在任务树与波次视图共享；阻塞链开关在依赖阻塞视图淡化链外节点。

### 4.3 状态反馈与实时跟随

- 加载状态：读取模型骨架屏与进度文案；演示菜单可触发。
- 空状态：数据集为空时显示“此变更还没有任务”，说明 OpenSpec 文档无节点时不推断结构；筛选无匹配使用独立空状态，提供清除条件按钮。
- 错误状态：显示 `startup_reconcile_pending` 结构化错误与 `torcho doctor` 提示；重试按钮重新加载。
- 断线状态：顶栏连接状态改为断开/重连中，图上方显示缓存快照时间、重连倒计时与“立即重连”；重连成功后按游标恢复并提示补发事件数量。
- 跟随暂停：关闭跟随后，新事件只计数并在图上方显示“已暂停跟随 · N 条新事件”；“回到当前”恢复跟随、选中最后变化节点并滚动到可见区域。
- 演示控制：原型提供加载、空数据、服务错误、断线重连、实时推演开关、打开演进回放与重置数据；全部为浏览器内模拟。

## 5. 实时更新与增量协议

### 5.1 传输选择

建议以 SSE 作为默认单向事件流，使用 `Last-Event-ID` 与会话内游标恢复；WebSocket 仅在后续加入协作输入、评论或双向控制时引入。SSE 与只读读取模型匹配，部署简单，代理兼容性清晰。

- `GET /api/graph/v1/changes/{change}/snapshot`：返回当前 `GraphSnapshot` 与 `ETag: "planSha:stateRevision"`。若请求携带 `If-None-Match` 且匹配，返回 304。
- `GET /api/graph/v1/changes/{change}/events?since={stateRevision}`：SSE 流。首条事件为 `snapshot.required`（游标过旧或跨版本）或 `graph.revision` 握手；随后按 `seq` 递增发送 `GraphDelta`。心跳每 15 秒发送注释行，客户端超过 45 秒未收到任何字节则主动重连。
- 建议重连策略：指数退避（0.5s、1s、2s、4s、8s，最大 30s）加抖动；重连时发送最后应用的 `stateRevision`；服务端若无法从该游标继续则发送 `snapshot.required`，客户端重新拉取快照并原子替换本地模型。
- 服务端按变更维度维护单调序号，事件只在事实成功提交后发出；失败写入不发送事件（沿用 Torcho 既有有序写入与持久化原则）。

### 5.2 事件信封与增量类型

```json
{
  "seq": 129,
  "stateRevision": 129,
  "producedAt": "2026-12-17T16:43:18+08:00",
  "type": "run.state",
  "change": "torcho-graph-view",
  "nodeIds": ["1.2"],
  "planVersion": "v12",
  "payload": {
    "runId": "r-31ab",
    "attempt": 2,
    "from": "Executing",
    "to": "Verified",
    "evidence": { "id": "ev-31ab-1", "kind": "acceptance", "status": "pass" },
    "releasedLeaseIds": ["l-4a9c"],
    "resolvedConflictIds": ["conflict:3.2->1.2:write"]
  }
}
```

核心事件类型：

- `graph.revision`：仅推进 revision 或声明读取模型重建完成，带 `planSha` 与 `stateRevision`。
- `plan.updated` / `plan.diff`：OpenSpec 计划版本变化，携带旧新版本、变更节点与字段差异、任务模型迁移信息；客户端重建任务层并保留布局坐标。
- `task.state`：任务状态变化（来自 OpenSpec 任务命令）。
- `run.state`、`run.assigned`、`run.wait`、`run.parked`：运行状态、角色/Agent/工作树分配、等待类型、审批与停放信息变化。
- `lease.changed`、`workspace.changed`：租约获取/续期/释放/阻塞、工作树创建/合并/预检/移出。
- `conflict.updated`：写域或资源冲突出现、变化、解除。
- `evidence.recorded`：验收、报告、裁决、收割证据追加。
- `manager.scope`：Manager 范围绑定变化。
- `snapshot.required`：客户端游标过期或模型版本不兼容，需要全量快照。

### 5.3 客户端应用规则

- 所有事件先更新规范化 store，再重算受影响节点与边的派生显示字段；禁止把事件当作独立列表只渲染在角落。
- 序号连续性检查：收到 `seq <= stateRevision` 重复事件时忽略；出现空洞时保持当前模型、显示短暂“正在补齐事件”状态并请求 resync，不猜测缺失状态。
- 状态变化只影响对应节点与相邻边；计划更新可能导致节点新增、移除、移动与依赖变化，由增量布局算法处理（见第 6 节）。
- 实时演示中，暂停跟随只影响自动滚动与选中跟随，不影响 store 接收事件；回到当前后一次性应用视觉提示。
- 高密度事件合并：同一 `requestAnimationFrame` 内的多个 delta 合并为一次图渲染；节点超过 500 个时对不可见区域使用分层渲染或虚拟化，边按视口裁剪。

## 6. 增量布局、坐标持久化与历史回放

### 6.1 视图独立布局模型

每个视图维护独立布局状态：

```ts
type ViewLayoutState = {
  view: 'plan' | 'waves' | 'deps' | 'execution' | 'evolution';
  coords: Record<string, { x: number; y: number; depth?: number }>;
  pinned: Set<string>;
  zoom: number;
  initialized: boolean;
};
```

原型中五个视图各自保存 `coords / pinned / zoom`，拖动只写入当前视图的 `coords` 并把节点加入 `pinned`；切换视图不会共享坐标，但共享节点数据与选中项。自动布局按视图生成基础坐标：

- 任务树/执行态势/演进时间线：从左到右的 tidy tree。叶子按树顺序分配行，父节点纵向居中于子范围；执行态势使用更高的卡片与范围带。
- 波次：左侧范围列放置根与范围节点，右侧按依赖深度分列；列内按树顺序排列。依赖边在波次间水平连接，同列冲突/依赖使用右侧弧线。
- 依赖阻塞：只对叶子任务按波次分列，顶部范围 chips 不参与坐标；隐藏父子边以突出依赖与冲突。

### 6.2 新节点增量放置与固定坐标

当读取模型新增节点（实时事件、计划更新或回放帧前进）时：

1. 已有的 `coords` 一律保留，包括用户拖动过的 `pinned` 节点；折叠隐藏的节点也保留坐标，展开后回到原位置。
2. 对每个尚无坐标的新节点，先用当前视图的自动布局计算一个基础位置。
3. 若基础位置与已存在节点的卡片矩形重叠（按卡片尺寸加间距判定），沿纵向按行距交替向上/向下搜索空位；该列全部占满时向右增加列并继续搜索。新节点之间按数据顺序依次放置。
4. 删除或取消移除的节点从渲染集合移除，但其坐标可保留用于淡出幽灵或历史帧复现；不触发其他节点重排。
5. 画布边界按当前可见节点与固定坐标动态扩展，minimap 与适应画布基于扩展后边界计算。
6. `重置布局` 清除 `pinned` 并仅对当前视图重算所有节点坐标，触发位置过渡动画。自动布局不覆盖用户固定坐标，直到用户显式重置。

该规则满足：拖动只改变视图坐标；新节点出现不会推动已有节点；固定坐标跨事件与回放帧保持；重置布局可恢复整洁自动布局。框选与多节点对齐属于后续增强项，数据模型已预留 `pinned` 集合与多选扩展空间。

### 6.3 过渡动画与降级

- 已有节点位置变化（重置布局、布局切换、回放中重排）使用 FLIP：渲染前记录屏幕矩形，渲染后以 `translate` 从旧位置过渡到新位置。节点新增使用淡入与轻微缩放；节点移除使用虚线幽灵淡出；新增边使用描边与淡入强调。
- 实时状态变化不移动节点，只对变化节点显示描边标记与脉冲。
- 原型通过 `prefers-reduced-motion` 检测跳过 Web Animations，CSS 媒体查询关闭过渡与脉冲；演进回放在减少动态偏好下仍可播放，但以瞬时切帧显示。
- 录屏辅助：演进视图提供“自动适应”，每帧按当前画布自动缩放并回到左上；支持每帧 1.4s / 2.6s / 4.2s 三档速度与暂停、单步跳帧。

### 6.4 历史快照回放契约

演进时间线视图按帧回放不可变快照。帧数据结构建议：

```ts
type ReplayFrame = {
  id: string;
  label: string;          // 如「多 Agent 并发」
  version: string;        // 计划版本或草稿标签
  time: string;           // 快照时间
  planSha?: string;
  stateRevision: number;
  note: string;           // 本帧说明
  snapshot: GraphSnapshot; // 该时刻的只读读取模型
  ops?: ReplayOp[];       // 可选的服务端标注；缺失时客户端按相邻帧 diff 计算
};

type ReplayOp = {
  kind: 'add' | 'remove' | 'change' | 'move' | 'edge';
  nodeId?: string;
  message: string;
};
```

- 帧来源可以是计划版本与运行快照的组合，也可以是演示脚本提供的夹具帧；服务端只返回只读快照，回放状态完全在客户端。原型内置 6 帧演示：初始草图、初始拆分 v10、v11 计划、多 Agent 并发（插入草稿 2.4、1.1 交付、冲突出现）、验收与裁决（3.1 NeedsHuman、4.1 Verified、2.4 CANCELLED）、v12 当前计划（移除 2.4、新增 2.3、移动 4.2、更新 2.1 资源声明并产生新冲突边）。
- 每帧切换时对相邻帧计算节点/边差异，生成增量操作列表并驱动高亮：新增节点、移除节点、状态/字段变化、移动、新增/移除依赖与冲突边。若相邻帧跳过多个版本，仍以两帧实际差异为准，避免回放与真实计划脱节。
- 帧切换时保持已有节点坐标，新节点按第 6.2 节增量放置；因此回放过程能直观看到任务树与依赖图逐步生长，同时不出现整图重排跳动。点击“从头重播”会重置演进视图布局，从而获得稳定的生长动线。
- 原型底部面板同时保留全量时间线、计划 Diff、版本与迁移、证据链；点击时间线事件可跳转到包含该节点的回放帧并打开详情。

### 6.5 生产实现建议（React Flow / 布局库）

- `@xyflow/react` 负责节点/边渲染、自定义节点与边、拖动、缩放、选择、minimap、动态增删；`nodesDraggable` 启用单节点拖动，`onNodeDragStop` 将坐标写入按视图隔离的布局 store 并标记 `pinned`。
- 布局计算在 Web Worker 中执行：树视图使用轻量 tidy tree 或 ELK `mrtree`；依赖/波次视图使用 dagre（MIT）或 ELK `layered` 计算层级与边路由。增量更新时只计算新增节点与新增/变更边，已有坐标与固定坐标作为约束输入；布局结果合并而非整体替换。
- 删除节点时先以边动画与节点淡出完成移除，再提交新图；新增节点从父节点一侧淡入并通过布局约束获得空位。React Flow 内置的 `fitView` 用于演进回放自动适应；`onlyRenderVisibleElements` 可用于大图裁剪。
- 坐标持久化：本地私有视图可写入 `localStorage`（按 `change + view` 为键）以保留刷新后的手动坐标；只读分享快照可携带可选的 `layoutOverrides`，但公开分享默认只携带自动布局结果。坐标持久化不写入任务事实或计划版本。
- 历史回放：服务端可以按需生成相邻计划版本快照；超大变更可只保留关键帧，回放时由客户端在关键帧之间插值状态或按需加载；帧缓存以 `change + planSha + stateRevision` 为键。

## 7. 权限、分享与脱敏

### 7.1 权限边界

| 访问形态 | 默认监听/入口 | 可读内容 | 写入能力 | 适用场景 |
| --- | --- | --- | --- | --- |
| 私有实时视图 | 本机回环地址；私有会话凭据或本机用户权限 | 完整读取模型、实时 SSE、完整路径（可关闭脱敏） | 无直接写入；复制命令后由 CLI 在权限边界内执行 | 协调者本机值班与排障 |
| 私有只读视图 | 回环地址或受信隧道；只读 viewer 能力 | 读取模型与事件流；按配置脱敏 | 无 | 团队看板、投屏 |
| 公开/只读分享快照 | 静态托管或只读分享服务；不透明快照 ID | 冻结的任务树、依赖、状态、证据摘要与已脱敏元数据 | 无；不连接 SSE，不暴露命令执行入口 | 项目介绍、文档嵌入、外部演示 |
| iframe 嵌入页 | 静态快照 URL 加 `embed=1` | 与只读快照相同，隐藏主导航或压缩外壳 | 无 | 文档、博客、README 演示 |

写入权限沿用 Torcho 的角色模型：协调者凭据持有派发、裁决、租约清理与收割操作；运行凭据只能操作自身运行链与报告；审阅类角色只读。图前端在任何形态下都不持有写接口，后续命令面板也只调用带权限校验与 CAS 的控制 API。

### 7.2 脱敏规则

公开快照默认开启脱敏，并在快照 JSON 中写入 `redacted: true` 与 `redactionManifest`。以下字段在导出前处理：

| 字段类别 | 公开快照处理 | 说明 |
| --- | --- | --- |
| 本机绝对路径（工作树、仓库、报告位置） | 替换为 `~/…` 形式或省略 | 保留工作树名称、分支名与相对证据路径 |
| 终端编号、会话标识 | 掩码（如 `t••`、`sess-••••`） | 不提供可复用的终端锚点 |
| 租约能力令牌、能力摘要、协调者令牌 | 一律不进入读取模型与快照 | 快照生成路径显式排除；不依赖前端过滤 |
| 证据命令与输出摘要 | 默认保留（可配置裁剪日志片段） | 日志正文与敏感环境变量不进入快照；只保留退出码与摘要 |
| 提交人、Agent 名称、Manager 名称 | 默认保留；可按部署配置匿名化 | 面向公开演示时可替换为角色化名称 |
| 计划来源哈希、版本与状态 revision | 保留 | 用于校验快照与来源一致性 |
| 真实执行路径之外的内部主机名/远端地址 | 省略 | 机器线信息只在私有视图按需展示 |

### 7.3 分享、导出与撤销

- 只读链接：`https://<host>/s/{snapshotId}?view=plan&node=1.2&redact=1&embed=0`。URL 只携带不透明快照 ID 与视图参数，不携带令牌或原始路径。建议快照 ID 使用高熵随机值并可配置过期时间（如 7 天）与撤销接口。
- 静态导出：`torcho graph export --change <change> --format html|json --readonly [--redact]` 生成单文件 HTML 或带 `schemaVersion`、`checksum`、`redactionManifest` 的 JSON。离线 HTML 不发起任何网络请求，可直接放入文档或演示目录。
- 嵌入页：`?embed=1` 隐藏主导航，保留视图切换与节点详情；建议在响应头设置 CSP，仅允许自身脚本与样式，禁止内联外部请求。
- 快照完整性：快照 JSON 包含 `formatVersion`、`kind: "torcho.graph.snapshot"`、`snapshotId`、`generatedAt`、`planVersion`、`stateRevision`、`redacted`、`redactionManifest` 与校验和；服务端可对导出包签名，客户端只校验格式与显示只读标记。
- 公开内容边界：公开页面只显示只读数据与“只读快照”标识，不显示跳过脱敏的切换按钮，不渲染可执行命令；私有本地视图可显示脱敏开关并在非脱敏模式标注“仅私有环境”。

## 8. 内置前端包与前端技术选型

### 8.1 仓库与包边界

任务图前端核心与 Torcho 后端解耦，作为 Torcho 内置前端包模块放在 `web/live-task-graph` 中维护，并保留该子目录的 MIT `LICENSE` 与 `THIRD_PARTY_NOTICES.md`；Torcho 与 OpenSpec 只作为首个适配器。核心包只认识通用 JSON 图数据与事件协议，不认识 Torcho 的 RPC、租约文件或 OpenSpec 的命令行。

目标目录结构：

```text
web/live-task-graph/             # Torcho 内置前端包（子目录 MIT 许可）
├── packages/
│   ├── core/                    # 框架无关：GraphDocument / GraphEvent 类型、规范化 store、
│   │                            # 增量合并、diff、回放帧、坐标与布局接口
│   ├── layout/                  # 布局适配器：tidy tree、波次分层、dagre / ELK 适配
│   ├── react-flow/              # @xyflow/react 渲染绑定：自定义节点/边、minimap、
│   │                            # 拖动、选择、工具栏/抽屉插槽、主题 token
│   ├── adapter-openspec/        # OpenSpec 任务文档 → GraphDocument 适配器（可选包）
│   └── adapter-torcho/          # Torcho GraphSnapshot / SSE → GraphDocument 适配器（可选包）
├── examples/
│   ├── torcho-graph/            # 当前样例 change、截图与演示脚本
│   └── generic-dag/             # 与 Torcho 无关的最小示例，证明核心解耦
├── docs/
│   ├── protocol.md              # GraphDocument / GraphEvent 协议
│   ├── theming.md               # 主题 token 与可访问性
│   └── recording.md             # 宣传演示录制指南
├── tests/                       # 单元、交互、视觉回归与可访问性测试
├── package.json                 # pnpm workspace
├── LICENSE                      # MIT（仅覆盖该子目录）
├── THIRD_PARTY_NOTICES.md       # 直接依赖许可证清单
└── README.md
```

原型对应关系：`design/torcho-graph/index.html` 是单文件视觉与交互规范，采用原生 DOM/SVG 实现，直接演示 `core` 与 `react-flow` 的目标行为（五个视图、独立坐标、拖动、增量生长、回放与脱敏分享）。迁移到 `web/live-task-graph` 内置模块时，保留数据契约与交互语义，把渲染层替换为 React Flow 组件，把布局替换为 `layout` 包与 Web Worker 布局器。

### 8.2 依赖与许可证评估

| 方案 | 许可证 | 能力与优势 | 限制与采用建议 |
| --- | --- | --- | --- |
| `@xyflow/react`（React Flow） | MIT | 自定义 React 节点/边、拖动、缩放、选择、minimap、动态增删、插槽与主题能力强 | 需要 React；超大图需虚拟化/裁剪；作为首选渲染绑定 |
| `@dagrejs/dagre` | MIT | 轻量 DAG 分层布局，API 简单，MIT 友好 | 复杂约束与正交路由较弱；作为波次/依赖布局首选 |
| `elkjs`（ELK.js） | EPL-2.0 | 分层、树、正交路由与约束布局选项丰富，适合波次/树/增量约束 | EPL-2.0 属弱 copyleft，需在发行物中保留声明并做许可证合规评审；仅在有明确布局需求时引入 |
| `cytoscape.js` | MIT | 图模型、布局与画布渲染完整，适合中大型图 | 自定义高保真 React 组件与视觉自由度低于 React Flow；作为大数据量备选 |
| `@antv/g6` / `@antv/x6` | MIT | 图分析与图编辑能力强，中文生态完善 | 包体与概念较重；按需评估，不作为默认 |
| `sigma.js` | MIT | WebGL 渲染，适合超大图 | 交互式表单/卡片与自定义节点需要额外适配；仅超大图场景考虑 |
| React / TypeScript / Vite / Zustand | MIT / Apache-2.0 / MIT / MIT | 生态成熟、构建与状态管理轻量 | 选用 TypeScript + Vite；状态管理可用 Zustand 或轻量自建 store |
| Vitest / Playwright | MIT / Apache-2.0 | 单元与浏览器端交互/视觉/可访问性测试 | 验收测试覆盖五个视图、拖动、回放与脱敏 |

许可证合规要求：前端包子目录 `web/live-task-graph/LICENSE` 使用 MIT，根仓库许可证保持不变；子目录 `THIRD_PARTY_NOTICES.md` 列出直接依赖及许可证；依赖扫描阻止 GPL/AGPL/SSPL 等不合规依赖；若采用 `elkjs`，在发布前由维护者确认 EPL-2.0 的分发义务与声明文件。建议第一版使用 `@xyflow/react + @dagrejs/dagre`，把 ELK 作为可选布局包，由布局接口切换。

### 8.3 组件 API 概要

```tsx
<LiveTaskGraph
  graph={graphDocument}              // 通用 GraphDocument（含 nodes/edges/groups/version）
  view="plan"                        // plan | waves | deps | execution | evolution
  views={['plan', 'waves', 'deps', 'execution', 'evolution']}
  events={eventSource}               // SSE/WS 适配器或本地事件序列
  layouts={layoutStore}              // 每视图坐标、pinned、zoom；可接 localStorage
  selectedNodeId={selectedId}
  theme="dark"
  readonly
  slots={{
    node: CustomNode,                // 可自定义节点插槽
    edge: CustomEdge,
    toolbar: ToolbarSlot,
    inspector: InspectorSlot,
    minimap: MinimapSlot,
    replayDock: ReplayDockSlot
  }}
  onSelectNode={(id) => {}}
  onViewChange={(view) => {}}
  onLayoutChange={(view, coords, pinned) => {}}
  onCopyCommand={(command) => {}}
/>
```

- `GraphDocument` 是通用协议，字段包括 `id`、`version`、`revision`、`nodes`（含通用 `state`、`runtime`、`assignment`、`capabilities`、`metadata`）、`edges`（父子、依赖、冲突）、`timeline`、`diff`、`evidenceChains`、`redaction`。Torcho 适配器把 `GraphSnapshot` 映射到该结构；OpenSpec 适配器只做任务文档映射。
- 事件协议见 `API-AND-ACCEPTANCE.md`；核心 store 暴露 `applySnapshot`、`applyEvent`、`resync`、`getGraph`、`setLayout`、`setPinned`、`resetLayout`。渲染绑定只消费状态并回调选择/视图/布局事件，不直接访问 Torcho 后端。
- 主题 token 作为 CSS 变量注入，形状与字形语义不依赖颜色；自定义节点插槽仍需遵守 `role="treeitem"`、键盘与对比度要求。

### 8.4 演示数据与可搬运资产

原型样例 `torcho-graph-view` 包含 4 个范围、10 个叶子、2 个 Manager、3 个 Executor 运行、1 个 Verifier 运行、多个冲突与审批等待、6 帧演进快照。数据在 `index.html` 内联，导出样例在 `examples/`。迁移到内置前端包时，把 `DATA` 与回放帧抽到 `examples/torcho-graph/fixture.ts`，并把 `screenshots/` 与 `DEMO.md` 一并移动；`examples/generic-dag/` 应使用与 Torcho 无关的最小依赖图验证核心包独立性。

## 9. 实现分期

### 阶段 0：契约与夹具（OpenSpec + Torcho 只读）
- 在 OpenSpec 定义任务文档 v1 schema、诊断格式与导出命令，补齐验收条件、证据引用、目标/动作与产物字段。
- 把波次/关键路径派生从 OpenSpec 移出；OpenSpec 保留校验与任务状态写入。
- 在 Torcho 固化图夹具与差分测试，输出读取模型 JSON 快照。
- 退出标准：Golden 任务文档与读取模型样例通过 schema 校验；不存在 OpenSpec 波次输出依赖。

### 阶段 1：Torcho 读取模型、API 与 SSE
- 实现 `graph.snapshot`、`graph.list`、`graph.events` SSE 与 `stateRevision`/`planSha`；加入 `stale_view`、`snapshot.required`、心跳与重连。
- 投影 Run/Workspace/Lease/Swarm 事实，生成冲突、等待、Manager 范围与证据链；增加可选 `manager_run_id` 绑定的评审决定。
- 退出标准：并发事实更新下 revision 单调、事件可重放；断线恢复测试通过；图 API 无写方法。

### 阶段 2：内置前端核心包与 React Flow 视图
- 在 `web/live-task-graph` 内置模块中搭建 `core/layout/react-flow` 包；接入 Torcho 适配器，保留原型五个默认视图与交互。
- 实现每视图坐标、拖动固定、增量放置、重置布局、复制命令、抽屉与快捷键。
- 退出标准：原型对照验收清单通过；键盘与屏幕阅读器基本路径可用；浅色/深色主题与窄屏通过。

### 阶段 3：实时生长、历史回放与 Diff
- 接入 SSE 增量与 FLIP/边动画；实现回放帧、帧差异、时间线、计划 Diff、版本迁移与证据链。
- 增加录屏辅助（自动适应、速度、单步）与 `prefers-reduced-motion` 降级。
- 退出标准：实时事件演示与 6 帧演进回放一致；帧间坐标稳定；无控制台错误。

### 阶段 4：分享、权限、离线导出与演示
- 实现只读快照生成与脱敏管线、URL 分享、iframe 嵌入、过期/撤销、校验和、静态 HTML 导出。
- 内置示例与本地预览；补全第三方许可证声明与依赖扫描；编写项目介绍素材与演示视频。
- 退出标准：公开快照不含绝对路径、终端/会话标识与任何能力令牌；嵌入页与离线 HTML 无外部请求；验收清单全项通过。

## 10. 风险与开放问题

- Manager 绑定：当前 Run 记录没有 Manager 字段。新增 `manager_run_id` 需要 OpenSpec/Torcho 双方命名与准入校验约定；在此之前原型用夹具字段表示，生产界面应在缺少绑定时隐藏 Manager 范围带而不做推测。
- 任务文档字段：目标/动作、验收条件、证据引用与产物引用在现有 CLI JSON 中不完整，需在 OpenSpec 侧先冻结 schema；Torcho 对缺失字段降级显示，不拒绝整个文档。
- 大图性能：节点超过数百个时需要虚拟化、按视口裁剪边、Web Worker 布局与增量 diff；原型使用 15 节点夹具，不能代表大图性能。
- 实时事件顺序与跨机：远程机器线延迟会破坏本地事件时序，读取模型应以 daemon 提交顺序为准并携带 revision；客户端只做单调检查与 resync。
- 公开分享的撤销与缓存：快照静态托管后撤销依赖 CDN 缓存策略；建议短时有效签名 URL 或服务端可撤销快照 ID。
- 开源许可证：ELK.js 的 EPL-2.0 需要发行合规评审；第一版默认使用 MIT 的 dagre，布局接口保持可替换。
- 原型与生产实现的差异：原型以原生 DOM/SVG 演示状态与交互契约，生产实现使用 React Flow；视觉验收标准以原型截图为基线，但具体 DOM 结构与动画时长可按库能力调整。

## 11. 原型与验证记录

- 原型文件：`design/torcho-graph/index.html`，自包含 CSS/JS，无外部字体、CDN 或网络请求；桌面与窄屏均可直接以 `file://` 打开。
- 已实现：五个默认视图与选中状态共享；任务树/波次/依赖阻塞/执行态势/演进时间线切换；每个视图独立坐标与单节点拖动；重置布局；折叠子树；搜索与多条件筛选；节点详情抽屉；三个状态维度分离；minimap；深色与浅色主题；加载、空、错误、断线重连状态；实时推演与暂停跟随/回到当前；6 帧历史回放、播放/暂停/单步/速度/自动适应、增量高亮与移除幽灵；分享导出弹层与脱敏开关；iframe 嵌入参数；只读快照参数；帮助与图例；键盘操作与减少动态偏好。
- 浏览器内交互验证记录：用无头 Chromium 通过 CDP 检查了筛选、搜索、主题、分享脱敏、图例、断线重连、错误/空状态、波次与计划视图各自独立的拖动坐标、视图切换保留选中、折叠与展开；无控制台异常；交互验证结果与截图一致。未运行 Cargo、未连接真实 Torcho 服务、未修改生产代码或其他工作树。
