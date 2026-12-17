# 接口、数据契约与验收清单

本文补充 `DESIGN.md` 中的数据形状、HTTP/SSE 接口、适配器与组件 API、布局与回放契约以及验收标准。所有后端接口均为设计目标，原型只在浏览器内模拟。

## 1. 通用图协议（内置前端包使用）

内置前端核心包不依赖 Torcho 或 OpenSpec 的具体类型，消费通用 `GraphDocument`：

```ts
export type GraphDocument = {
  protocolVersion: 1;
  id: string;                       // change id 或 direct 分组 id
  title: string;
  revision: number;                 // 读取模型 revision
  planVersion: string;              // 例如 v12
  planSha: string;
  stateRevision: number;
  generatedAt: string;
  redaction: {
    enabled: boolean;
    manifest: string[];
  };
  source: {
    adapter: 'torcho' | 'openspec' | string;
    taskModel?: string;
    validator?: string;
    repo?: string;
    branch?: string;
  };
  nodes: GraphNode[];
  edges: GraphEdge[];
  conflicts: ConflictFact[];
  managers: ManagerScope[];
  timeline: TimelineEvent[];
  planDiff?: PlanDiff;
  versions: PlanVersion[];
  migration?: MigrationRecord;
  evidenceChains: EvidenceChain[];
  replayFrames?: ReplayFrame[];
  derived: {
    waves: Record<string, number>;       // nodeId -> wave（从 1 开始）
    criticalPath: { nodeIds: string[]; edgeIds: string[] };
    readiness: Record<string, 'ready' | 'blocked_dependency' | 'blocked_resource' | 'blocked_write' | 'blocked_lease' | 'none'>;
  };
};

export type GraphNode = {
  id: string;
  position: string;                 // 1.2 或 direct 标识
  parentId: string | null;
  kind: 'change' | 'scope' | 'leaf' | 'direct';
  title: string;
  goal?: string;
  action?: string;
  taskState: 'TODO' | 'DOING' | 'WAITING' | 'DONE' | 'CANCELLED' | 'ABORTED';
  taskStateSource: 'openspec' | 'derived';
  runtime?: {
    runId: string;
    attempt: number;
    state: 'Admitted' | 'Provisioned' | 'Executing' | 'Settled' | 'Verified' | 'Reaped' | 'Terminated' | 'Blocked' | 'NeedsHuman';
    roleKind?: 'Manager' | 'Executor' | 'Verifier' | string;
    workRole?: string;
    permission?: string;
    agent?: string;
    model?: string;
    terminal?: string;
    session?: string;
    currentAction?: string;
    survival?: string;
    reclaimPolicy?: string;
    panel?: string;
    reportStatus?: string;
    reportLocation?: string;
    park?: { kind: string; cause: string; since?: string; detail?: string };
    history: StateEvent[];
    round?: number;
  };
  admission?: {
    blocked: boolean;
    kind: 'resource_conflict' | 'write_domain_conflict' | 'resource_pressure' | 'window_full' | 'stale_view';
    short?: string;
    detail?: string;
    holders?: string[];
  };
  wait?: {
    type: 'approval' | 'resource' | 'write_conflict' | 'dependency' | 'reap' | 'none';
    reason?: string;
    wake?: string;
    nextAuto?: string;
    command?: string;
  };
  assignment?: {
    managerId?: string;
    managerRunId?: string;
    scopeIds?: string[];
    workspace?: { name: string; branch: string; pathPublic: string; pathPrivate?: string; status: string };
    lease?: { id: string; generation: number; mode: 'read' | 'write'; verification: 'active' | 'stale' | 'blocked' | 'released'; expiresAt?: string; expiresIn?: string };
  };
  files: string[];
  resources: string[];
  dependsOn: string[];
  acceptance: { id: string; text: string; command: string; status: 'pass' | 'fail' | 'pending'; detail?: string }[];
  evidence: EvidenceRecord[];
  artifacts: string[];
};

export type GraphEdge = {
  id: string;                       // tree:<parent>-><child> / dep:<from>-><to> / conflict:<from>-><to>:<kind>
  kind: 'tree' | 'dependency' | 'conflict';
  from: string;
  to: string;
  status?: 'satisfied' | 'pending' | 'active' | 'resolved';
  label?: string;
  conflictKind?: 'write' | 'resource';
};

export type ConflictFact = {
  id: string;
  from: string;
  to: string;
  kind: 'write' | 'resource';
  label: string;
  holders?: string[];
};
```

节点同时保存任务状态、运行事实与分配信息，三个维度在 JSON 中独立命名。`edges` 保存三类边；`conflicts` 保留详细冲突事实；`derived` 保存波次、关键路径与就绪叠加。`evidenceChains` 按节点聚合追加式证据；`planDiff`、`versions`、`migration` 来自计划版本账本。

## 2. Torcho 读取模型 API

所有响应使用统一错误信封：

```json
{
  "error": {
    "kind": "openspec_unreadable | task_document_invalid | startup_reconcile_pending | stale_view | unavailable | role_denied",
    "message": "startup audit has not been reconciled",
    "hint": "运行 torcho doctor，核对未读表、git lock 与恢复屏障"
  }
}
```

### 2.1 端点

| 方法与路径 | 作用 | 说明 |
| --- | --- | --- |
| `GET /api/graph/v1/changes` | 列出可观察的 change 与 direct 分组 | 含 planVersion、stateRevision、活跃运行数、待处理数 |
| `GET /api/graph/v1/changes/{change}/snapshot` | 获取只读 `GraphSnapshot` | 响应带 `ETag: "planSha:stateRevision"`；支持 `If-None-Match` 返回 304 |
| `GET /api/graph/v1/changes/{change}/events?since={rev}` | SSE 事件流 | 心跳注释行每 15s；游标失效先发 `snapshot.required` |
| `GET /api/graph/v1/runs/{runId}` | 读取单次运行投影 | 与节点详情同源，包含 attempts、history、报告、租约引用 |
| `GET /api/graph/v1/share/{snapshotId}` | 获取只读快照 | 不连接 SSE；不返回写命令或能力令牌 |
| `POST /api/graph/v1/shares` | 创建只读快照（仅协调者凭据或 CLI 本地调用） | 输入 change、revision/planSha、redact 选项、expiry；输出 snapshotId、URL、checksum |
| `DELETE /api/graph/v1/shares/{snapshotId}` | 撤销只读快照 | 需要协调者凭据；记录审计原因 |

图 API 不提供任务计划编辑或运行状态修改端点。任务与状态修改继续使用 OpenSpec 与 Torcho 命令/控制 API；后续命令面板调用控制 API 时必须携带 `expectedPlanSha` 与 `expectedStateRevision`，服务端在版本不一致时返回 `stale_view` 与当前版本信息。

### 2.2 快照响应元数据

```json
{
  "formatVersion": 1,
  "kind": "torcho.graph.snapshot",
  "snapshotId": "snap_7c1e9a",
  "generatedAt": "2026-12-17 16:42:08",
  "planVersion": "v12",
  "planSha": "a81c4e2b7d9c",
  "stateRevision": 128,
  "redacted": true,
  "redactionManifest": [
    "absolute local paths",
    "terminal identifiers",
    "session identifiers",
    "capability tokens (never included)"
  ],
  "change": { "...": "GraphDocument 的 id/title/source/derived 等字段" },
  "nodes": [],
  "edges": [],
  "conflicts": [],
  "managers": [],
  "timeline": [],
  "planDiff": {},
  "versions": [],
  "migration": {},
  "evidenceChains": []
}
```

原型导出样例见 `examples/graph-snapshot.example.json`。该文件由原型 `buildSnapshotPayload()` 生成，包含脱敏元数据与 `change/managers/nodes/conflicts/events/diff/versions/migration`；生产快照协议中的 `edges`、`derived`、`timeline` 与布局相关字段由 Torcho 适配器按本文第 1 节补齐。

### 2.3 SSE 事件

每条 SSE `data` 行为 `GraphDelta`：

```json
{
  "seq": 129,
  "stateRevision": 129,
  "planVersion": "v12",
  "producedAt": "2026-12-17T16:43:18+08:00",
  "type": "run.state",
  "nodeIds": ["1.2"],
  "payload": {}
}
```

| 事件类型 | 触发条件 | 必需 payload 字段 | 客户端动作 |
| --- | --- | --- | --- |
| `graph.revision` | 读取模型重建或心跳推进 | `stateRevision`、`planSha` | 更新 revision，无需重建 |
| `plan.updated` | OpenSpec 计划版本变化 | `planVersion`、`planSha`、`addedNodes`、`removedNodes`、`changedNodes`、`edgeDiffs`、`version`、`ops` | 重建任务层，保留坐标，增量放置新节点，生成 diff 与回放帧 |
| `task.state` | OpenSpec 任务状态变化 | `nodeId`、`from`、`to`、`evidenceRef?` | 更新任务状态与依赖满足度 |
| `run.state` | Run 状态机边发生 | `runId`、`attempt`、`from`、`to`、`nodeId` | 更新运行状态、等待、证据与冲突 |
| `run.assigned` | Agent/角色/工作区/Manager 变化 | `nodeId`、`runtime`、`assignment` | 更新分配与详情 |
| `run.wait` / `run.parked` | 等待类型或停放变化 | `nodeId`、`wait`、`park?` | 更新等待标签、审批提示与索引 |
| `lease.changed` | 租约获取/续期/释放/阻塞 | `leaseId`、`state`、`workspaceId`、`nodeId?` | 更新租约与相关冲突 |
| `workspace.changed` | 工作树创建/合并/预检/移出 | `workspaceId`、`status`、`path?`、`branch?` | 更新工作树信息与门禁展示 |
| `conflict.updated` | 写域/资源冲突出现或解除 | `conflictId`、`action`、`conflict?` | 更新冲突边与节点准入阻塞 |
| `evidence.recorded` | 验收/报告/裁决/收割证据追加 | `nodeId`、`evidence` | 追加证据链并更新节点状态摘要 |
| `manager.scope` | Manager 绑定变化 | `managerId`、`runId`、`scopeNodeIds` | 更新范围带与概览 |
| `snapshot.required` | 游标过期、版本不兼容或重建失败 | `reason`、`currentRevision` | 停止增量应用，重新拉取 snapshot 后原子替换 |

客户端应用规则：`seq <= localRevision` 时忽略；`seq !== localRevision + 1` 时进入补齐状态并请求 snapshot；应用 delta 后统一更新派生边与波次；多个 delta 在同一帧合并渲染；任何 `snapshot.required` 都不基于旧模型猜测结果。

### 2.4 重连与退避

- 客户端记录最后成功应用的 `stateRevision`；连接关闭后按 0.5s、1s、2s、4s、8s、最大 30s 退避并加 ±20% 抖动。
- 重连请求携带 `since`；服务端在保留窗口内补发差值事件，否则发送 `snapshot.required`。
- 断线期间界面保留上一份成功快照并明确显示“显示缓存快照 · 时间”；不将断线误报为数据为空。
- 跟随暂停与断线无关：暂停跟随时仍消费事件，累计“新事件”数量，用户点击“回到当前”后恢复自动滚动并清除计数。

### 2.5 只读快照导出命令

建议 CLI：

```sh
torcho graph <change> <checkout> --json
torcho graph export <change> <checkout> --format html --output graph.html --readonly --redact
torcho graph export <change> <checkout> --format json --output graph-snapshot.json --readonly --redact
torcho graph share <change> <checkout> --redact --expires 7d
```

`--redact` 默认开启；`--no-redact` 仅允许本机私有输出并强制打印警告。导出前校验快照，不包含租约令牌、协调者令牌、能力摘要或未脱敏的绝对路径。

## 3. 增量布局与坐标契约

```ts
export type LayoutCoordinates = Record<string, { x: number; y: number; depth?: number }>;

export type ViewLayoutState = {
  view: 'plan' | 'waves' | 'deps' | 'execution' | 'evolution';
  coords: LayoutCoordinates;
  pinned: Set<string> | string[];   // 序列化时使用数组
  zoom: number;
  autoFit?: boolean;                // 演进回放默认开启
};
```

### 3.1 坐标放置算法（伪代码）

```text
ensureCoords(view, graph):
  base = autoLayout(view, graph)        # tidy tree / wave columns / deps layers
  if no coords:
     return base
  obstacles = existing coords of nodes still in graph
  for node in graph.order:
     if node.id in coords: continue     # 保留已有节点与固定节点
     pos = base[node.id]
     if overlaps(pos, obstacles):
        for k = 1..N:
           for sign in [+1, -1]:
              candidate = { x: pos.x, y: pos.y + sign * k * rowStride }
              if y >= minY and not overlaps(candidate, obstacles):
                 pos = candidate; break
     if still overlapping:
        shift x right by column width until free
     coords[node.id] = pos
     obstacles.push(pos)
```

验收要求：

- 拖动只更新 `coords` 与 `pinned`，不修改 `GraphDocument.nodes`、依赖或状态。
- 视图独立：`viewLayouts['plan']` 与 `viewLayouts['waves']` 坐标互不影响；切换视图保留选中节点与筛选状态。
- 新增节点只获得新坐标；已有节点与固定节点坐标不因新增、移除、折叠或展开而变化。
- 重置布局清除当前视图的 `pinned`，重算当前视图全部坐标，可播放位置过渡动画。
- 自动布局失败或坐标越界时，节点必须仍然可达：视图自动扩展边界并允许滚动/minimap 定位。

### 3.2 回放帧

```ts
export type ReplayFrame = {
  id: string;
  label: string;
  version: string;
  time: string;
  planSha?: string;
  stateRevision: number;
  note: string;
  snapshot: GraphDocument;
  ops?: Array<{
    kind: 'add' | 'remove' | 'change' | 'move' | 'edge';
    nodeId?: string;
    message: string;
  }>;
};
```

- 若服务端未提供 `ops`，客户端按相邻帧的节点集合、字段、父子关系、依赖、资源/写域、验收、证据与运行状态差异计算操作列表，并标出新增/变化/移动/移除节点与新增/移除边。
- 回放切换帧时保留当前视图 `coords` 与 `pinned`；新节点使用增量放置；移除节点进入淡出幽灵。点击“从头重播”重置演进视图布局。
- 播放控制状态包含 `index`、`playing`、`speedMs`、`autoFit`；暂停时保留当前帧；到达最后一帧自动暂停并提示。
- 回放的公共实现放在独立包核心中，不依赖具体后端；`snapshot` 可由历史 API、计划版本导出或本地夹具提供。

## 4. 适配器与 React 组件 API

### 4.1 适配器接口

```ts
export interface GraphAdapter {
  id: string;
  fetchSnapshot(changeId: string): Promise<GraphDocument>;
  subscribeEvents(changeId: string, sinceRevision: number, handlers: {
    onDelta(delta: GraphDelta): void;
    onResyncRequired(reason: string): void;
    onConnection(state: 'live' | 'reconnecting' | 'offline'): void;
  }): () => void;
  mapNodeToView?(node: GraphNode): GraphNode;
}
```

- `adapter-torcho`：把 `GraphSnapshot` 与 SSE `GraphDelta` 映射为 `GraphDocument`；不引入 Torcho RPC 依赖到核心包。
- `adapter-openspec`：把校验后的 OpenSpec 任务文档映射为基础 `GraphNode/GraphEdge`；不包含运行事实与视图。
- 适配器可以获取命令文本用于复制，但不能执行命令；命令执行由宿主页面或 CLI 负责。

### 4.2 React Flow 组件接口

```tsx
export type ViewId = 'plan' | 'waves' | 'deps' | 'execution' | 'evolution';

export type LiveTaskGraphProps = {
  graph: GraphDocument;
  view: ViewId;
  views?: ViewId[];
  layouts?: Record<ViewId, ViewLayoutState>;
  selectedNodeId?: string | null;
  theme?: 'dark' | 'light' | 'auto';
  readonly?: boolean;
  events?: GraphAdapter | EventSourceLike;
  replayFrames?: ReplayFrame[];
  slots?: {
    node?: React.ComponentType<NodeSlotProps>;
    edge?: React.ComponentType<EdgeSlotProps>;
    toolbar?: React.ComponentType<ToolbarSlotProps>;
    inspector?: React.ComponentType<InspectorSlotProps>;
    minimap?: React.ComponentType<MinimapSlotProps>;
    replayDock?: React.ComponentType<ReplayDockSlotProps>;
  };
  callbacks?: {
    onSelectNode?(id: string | null): void;
    onViewChange?(view: ViewId): void;
    onLayoutChange?(view: ViewId, layout: ViewLayoutState): void;
    onCopyCommand?(command: string): void;
    onShare?(): void;
  };
};

export type LiveTaskGraphRef = {
  fitView(options?: { padding?: number; maxZoom?: number }): void;
  resetLayout(view?: ViewId): void;
  getLayout(view: ViewId): ViewLayoutState;
  setLayout(view: ViewId, layout: ViewLayoutState): void;
  pauseFollow(): void;
  resumeFollow(): void;
  jumpToFrame(index: number): void;
  play(): void;
  pause(): void;
};
```

插槽要求：自定义节点/边保持可访问语义与事件回调；主题 token 通过 CSS 变量注入；工具栏插槽可添加业务按钮但不得绕过 `readonly` 约束。

### 4.3 推荐依赖组合

| 包 | 版本策略 | 许可证 | 用途 |
| --- | --- | --- | --- |
| `react` / `react-dom` | 当前稳定主版本 | MIT | UI 运行时 |
| `@xyflow/react` | 当前稳定主版本 | MIT | 节点/边渲染、拖动、缩放、选择、minimap |
| `@dagrejs/dagre` | 当前稳定主版本 | MIT | 波次/依赖分层布局 |
| `elkjs`（可选布局包） | 仅在需要复杂约束时 | EPL-2.0 | 树/分层约束布局，发布前做许可证合规确认 |
| `vite` / `typescript` | 当前稳定主版本 | MIT / Apache-2.0 | 构建与类型 |
| `zustand` 或自建 store | 可选 | MIT | 状态管理；核心包保持框架无关 |
| `vitest` / `playwright` / `@axe-core/playwright` | 开发依赖 | MIT / Apache-2.0 | 单元、交互、可访问性测试 |

前端包位于 torcho-core 的 `web/live-task-graph` 子目录，保留自己的 MIT `LICENSE` 与 `THIRD_PARTY_NOTICES.md`；实际采用的依赖与许可证以该清单为准，`elkjs` 不在依赖内。

## 5. 验收标准

### A. 归属与数据契约

- **AC-OWN-1** 图前端与 Torcho 读取模型不含任何任务状态或计划写入方法；所有可复制命令仅显示命令文本。
- **AC-OWN-2** OpenSpec 任务文档只包含树、字段、依赖、验收与证据引用；波次、关键路径、就绪叠加入侵、冲突与 Manager 范围由 Torcho 或前端派生。
- **AC-OWN-3** 读取模型输出同时包含任务状态、运行状态与角色/分配三组独立字段；验收测试覆盖“任务 DOING / 运行 NeedsHuman”与“任务 DOING / 运行 Verified”两类组合。
- **AC-OWN-4** 修改计划或状态请求携带 `expectedPlanSha` 与 `expectedStateRevision`；版本过期返回 `stale_view` 且不产生事实写入。

### B. 五个默认视图与共享状态

- **AC-VIEW-1** 默认视图为任务树；波次、依赖阻塞、执行态势、演进时间线均可切换。
- **AC-VIEW-2** 五个视图使用同一节点 ID、任务/运行状态与选中节点；切换视图保留选中项、搜索与筛选状态。
- **AC-VIEW-3** 每个视图有独立自动布局与手动拖动坐标；在波次视图拖动节点后，任务树视图该节点坐标保持不变。
- **AC-VIEW-4** 任务树视图显示父子范围为主结构、依赖边叠加、折叠展开与聚焦路径。
- **AC-VIEW-5** 波次视图按依赖波次分列，显示就绪/等待/人工/完成统计与关键路径，支持关键路径开关。
- **AC-VIEW-6** 依赖阻塞视图显示上游/下游依赖、阻塞链、写域/资源冲突与需人工处理节点，顶部提供范围 chips 跳转。
- **AC-VIEW-7** 执行态势视图显示 Manager 绑定范围、Agent/角色、工作树/分支、当前动作、等待原因、写域与租约状态。

### C. 节点详情与可访问性

- **AC-NODE-1** 详情包含目标/动作、验收/证据/产物、依赖与被依赖、分配/运行/会话、写域/租约/工作树、阻塞原因/唤醒条件/下一步自动动作与历史事件。
- **AC-NODE-2** 三类状态维度在详情中分格显示并带来源说明；任一状态不只靠颜色表达，标签同时提供文字与形状/字形。
- **AC-A11Y-1** 支持键盘 1–5 切换视图、`/` 搜索、方向键导航、Enter/Space 打开详情、Esc 关闭弹层、F 聚焦路径、P 暂停跟随、T 切换主题；焦点可见。
- **AC-A11Y-2** 图节点、树关系、弹层、连接状态与 toast 具备可访问角色与标签；文本对比度满足 WCAG AA 目标。
- **AC-A11Y-3** 窄屏（≤ 900px）下检视栏变为滑出抽屉，节点以缩进列表可操作；≤ 600px 顶栏与卡片不出现横向溢出。
- **AC-A11Y-4** 在 `prefers-reduced-motion: reduce` 下关闭位移过渡、节点脉冲与幽灵动画，回放仍可手动与自动切帧。

### D. 拖动、坐标与布局

- **AC-DRAG-1** 单节点拖动流畅更新节点与相连边；拖动结束后坐标固定；不改变 `GraphDocument` 中任何任务字段或依赖。
- **AC-DRAG-2** 新节点加入时只计算新节点坐标，已有节点与固定节点坐标保持不变；无重叠。
- **AC-DRAG-3** “重置布局”清除当前视图全部固定坐标并恢复自动布局；其他视图坐标不受影响。
- **AC-DRAG-4** 折叠子树只隐藏后代节点与边，不移动可见节点；展开后恢复隐藏节点坐标。
- **AC-DRAG-5** 坐标可序列化到 `ViewLayoutState`，刷新或只读快照加载后可恢复；固定坐标不写入任务事实。

### E. 生长回放与历史记录

- **AC-REPLAY-1** 演进时间线视图可按 6 帧序列回放任务树与依赖图生长，包含新增、拆分、插入、移动、完成、取消、移除与边增删。
- **AC-REPLAY-2** 帧切换显示新增节点、变化节点、移除幽灵、新增边与操作列表；底部时间线、计划 Diff、版本与迁移、证据链可切换查看。
- **AC-REPLAY-3** 支持播放/暂停、上一帧、下一帧、帧跳转、速度切换、从头重播与自动适应；到末帧自动暂停。
- **AC-REPLAY-4** 回放切换帧时已有节点坐标稳定，新节点只寻找不存在重叠的位置；拖动固定坐标跨帧保留。
- **AC-REPLAY-5** 实时推演在任务树/波次/依赖阻塞/执行态势视图中高亮变化节点与新增/解除冲突；暂停跟随后显示新事件计数并可回到当前。

### F. 实时连接与状态

- **AC-RT-1** 连接状态区分实时、断线、重连中与只读快照；断线显示缓存快照时间与重连倒计时，可立即重连。
- **AC-RT-2** 重连成功后按最后 revision 恢复并提示补发事件数量；游标过期触发全量 resync。
- **AC-RT-3** 加载、空数据、服务错误、无筛选结果四类状态均有独立界面与恢复操作。
- **AC-RT-4** 事件序号重复被忽略；序号空洞触发补齐与 resync，不产生猜测状态。

### G. 分享、脱敏与权限

- **AC-SHARE-1** 只读快照默认脱敏：绝对路径替换或省略，终端与会话掩码，能力令牌/摘要/协调者令牌不出现。
- **AC-SHARE-2** 默认公开链接不包含令牌、绝对路径或可执行命令入口；脱敏开关在公开页面隐藏，仅在私有本地视图可用。
- **AC-SHARE-3** 提供只读链接复制、iframe 嵌入代码复制、只读 JSON 导出与只读预览模式；导出 JSON 带 `formatVersion`、`redactionManifest`、`planVersion`、`stateRevision`。
- **AC-SHARE-4** 快照具备过期与撤销设计；快照访问不代理任何协调者写操作；写操作只由 CLI 或受权限控制 API 执行。
- **AC-SHARE-5** 前端包可在不引入 Torcho 后端依赖的情况下编译、运行示例与测试。

### H. 性能与测试

- **AC-PERF-1** 15 节点样例下拖动、帧切换、筛选与视图切换无可感知卡顿；连续事件在同一渲染帧合并。
- **AC-PERF-2** 设计目标支持 500 节点常规交互与 2000 节点只读浏览；超过阈值启用视口裁剪/虚拟化，并在验收记录中给出基准数据。
- **AC-TEST-1** 单元测试覆盖增量合并、事件序号处理、布局新节点放置、回放差分与脱敏函数。
- **AC-TEST-2** 浏览器端交互测试覆盖五视图切换、选中保持、独立拖动坐标、重置布局、折叠、搜索筛选、详情、分享弹层、断线重连与回放播放/暂停。
- **AC-TEST-3** 视觉回归截图覆盖深色/浅色、桌面/窄屏、五个默认视图与回放关键帧。

### I. 原型演示验收（当前交付）

- 自包含 `index.html` 可在 `file://` 直接打开，无外部网络请求；控制台无异常。
- 五个默认视图、节点选中、独立拖动与重置布局、波次关键路径、依赖阻塞链、执行态势、演进回放、实时推演、断线重连、搜索筛选、分享脱敏弹层与深浅主题均可实际操作。
- `screenshots/` 中截图均由当前原型获取；`DEMO.md` 中的演示步骤与原型一致。
- 原型不声称后端已实现，所有数据来自样例夹具；未修改 active 规划文件或其他工作树，未运行 Cargo。
