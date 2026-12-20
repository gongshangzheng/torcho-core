# Torcho Graph 设计交付物

本目录包含 Torcho 任务图的设计文档、接口与验收清单、高保真交互原型、演示脚本、截图与脱敏样例。原型与文档均未修改生产代码，未连接 Torcho 服务；原型数据来自浏览器内夹具。

| 路径 | 内容 |
| --- | --- |
| [`DESIGN.md`](DESIGN.md) | 归属边界与数据契约、五个默认视图、交互与可访问性、实时协议、增量布局与历史回放、权限与分享、内置前端包边界、实现分期与风险 |
| [`API-AND-ACCEPTANCE.md`](API-AND-ACCEPTANCE.md) | 通用 `GraphDocument` 协议、Torcho 读取模型 API、SSE 事件、布局/回放契约、适配器与 React Flow 组件 API、依赖许可证与验收标准 |
| [`DEMO.md`](DEMO.md) | 五分钟演示流程、60–90 秒录屏脚本、11 张截图说明、宣传文案与原型限制 |
| [`index.html`](index.html) | 自包含高保真原型，可直接用浏览器打开，无外部请求 |
| [`screenshots/`](screenshots/) | 五个默认视图、演进回放、浅色节点详情、窄屏、断线重连与分享弹层截图 |
| [`examples/graph-snapshot.example.json`](examples/graph-snapshot.example.json) | 由原型分享导出生成的脱敏只读快照 JSON |
| [`examples/replay-frames.example.json`](examples/replay-frames.example.json) | 演进回放 6 帧摘要样例 |

## 快速打开原型

```sh
open design/torcho-graph/index.html
```

常用参数（详见 `DEMO.md`）：

```text
index.html?view=plan&live=0&loading=0
index.html?view=evolution&live=0&loading=0
index.html?view=plan&node=3.1&theme=light&live=0&loading=0
index.html?state=disconnected&live=0
```

原型实现五个默认视图（任务树、波次、依赖阻塞、执行态势、演进时间线），共享节点与选中状态，每个视图维护独立布局与拖动坐标；支持真实节点/边渲染、单节点拖动固定、重置布局、新节点增量放置、6 帧历史回放、时间线/计划 Diff/版本迁移/证据链、搜索筛选、节点详情、深浅主题、响应式窄屏、加载/空/错误/断线重连状态、实时推演与只读分享脱敏弹层。

## 关键设计结论

- OpenSpec 保留校验后的任务文档、任务状态与证据写入；Torcho 从任务文档与运行事实派生增量只读读取模型；图不直接写入任何数据，修改继续走命令、预览与 CAS。
- 任务树是主结构，依赖、波次、关键路径、就绪/准入阻塞、写域/资源冲突与 Manager 范围作为叠加层；任务状态、运行/分配状态与角色/权限档分开建模与编码。
- 每个视图独立保存坐标、固定集合与缩放；实时新增节点与回放帧切换只放置新节点，不重排已有或固定节点；“重置布局”只影响当前视图。
- 前端核心与 Torcho 后端解耦为 Torcho 内置前端包（`web/live-task-graph`，子目录 MIT 许可），采用 `@xyflow/react` 渲染与 dagre（MIT）布局，不引入 ELK.js，通过通用 `GraphDocument` 与事件协议接入 Torcho 和 OpenSpec 适配器。
- 公开分享只提供脱敏静态只读快照；本机绝对路径、终端/会话标识与能力令牌不进入公开内容。

## 原型限制

原型只演示设计与交互，实时推演、断线重连、历史回放与分享服务均未连接后端。截图由无头 Chromium 从当前原型获取；详细限制与演示步骤见 `DEMO.md`。
