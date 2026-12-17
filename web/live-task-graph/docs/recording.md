# Demo and recording guide

The example in `examples/torcho-graph` runs the production component against the design snapshot fixture and six replay frames. It uses only loopback resources: Vite serves the built bundle locally, and the live simulation uses `createMemoryTransport`, not a Torcho backend.

## Preparation

```sh
pnpm install
pnpm -r --filter './packages/**' build
pnpm --filter @live-task-graph/example-torcho-graph build
pnpm --filter @live-task-graph/example-torcho-graph preview   # http://localhost:4173
```

Or use `pnpm --filter @live-task-graph/example-torcho-graph dev` for hot reload on port 5173.

Open `http://localhost:4173/?view=plan` on a 1440×900 window for recording. Useful deep links:

- `/?view=plan&live=0`
- `/?view=waves&live=0`
- `/?view=deps&live=0`
- `/?view=execution&live=0`
- `/?view=evolution&live=0`
- `/?view=plan&node=3.1&live=0`

## Five-minute walkthrough

1. **Plan view (任务树)** — Show 15 nodes: change root, four scopes, ten leaves with task badges, run badges, role badges, wait badges and wave labels. Note `3.1` shows task `DOING` next to run `NeedsHuman` and wait `等待审批`; `4.1` shows `DOING` plus `Verified` and `待收割`. Click `3.1` to open the inspector: three separate state cells with sources, blocking/wait details with a copyable `torcho decide …` command, acceptance failure, evidence, workspace/lease, history. Press `F` to dim everything outside the root→3.1 path, then `F` again. Press `/`, type `NeedsHuman`, press Enter to jump to the first match; show the no-match state by typing a nonsense word and clicking `清除条件`.
2. **Drag and pin** — Drag `1.1` in the plan view. The edge follows, the status bar shows `固定坐标 1`, and node facts do not change. Switch to waves: the node has its own coordinates and `固定坐标 0`. Switch back to plan: the pinned position is restored. Press `重置布局` to snap back and clear pins.
3. **Waves (波次)** — Show the scope rail and dependency wave columns with `就绪 / 等待 / 人工 / 完成` header counts, `CP` badges and amber/teal dependency edges. Toggle `关键路径`.
4. **Dependency blocking (依赖阻塞)** — Show ten leaf cards in wave columns, top scope chips, no tree edges, and card lines listing upstream dependencies and conflict/admission details (`2.2` shared-cargo, `3.2` graph/**). Toggle `阻塞链` to dim unrelated nodes.
5. **Execution (执行态势)** — Show the taller cards with manager binding, agent/role, workspace/branch, lease and wait reasons. Toggle `折叠`/`展开` to verify hidden nodes do not move and return to their previous positions.
6. **Evolution (演进时间线)** — Press `5`. Show frame 1/6 (4 nodes, initial draft), step through with `下一帧` (or `▶` play), watch nodes appear without shifting existing ones, removed `2.4` fade as a dashed ghost, and added/changed badges update. Drag a node at frame 3, step forward: its pinned coordinate persists. Switch the panel tabs: 当前帧变更, 时间线 (click an event to select its node), 计划 Diff (v11 → v12 rows), 版本与迁移, 证据链. Press `R` to restart and reset the evolution layout; check `自动适应` fits each frame.
7. **Live SSE simulation** — Back to `plan`, click `开启实时推演（SSE 契约）`. The connection pill becomes `实时`. Click `触发下一条事件` repeatedly (or `自动推演`): 4.2 becomes `DOING` then `Executing` with a teal/amber highlight, `2.2` loses its resource conflict and admission block, `3.1` gains a decision evidence record, and the final `graph.revision` completes the batch. Press `P` (or the `跟随中` button) to pause follow, push an event and show `已暂停跟随 · N 条新事件` with `回到当前`; resume clears it.
8. **Disconnect and reconnect** — With live simulation on, click `模拟断线`. The banner shows `显示缓存快照 · 生成于 …` with `立即重连`, the pill switches to `重连中`, then returns to `实时` after the 500 ms backoff reconnect. Continue the script; the next delta applies from the last cursor.
9. **Themes and responsive** — Press `T` to toggle dark/light. Resize to ≤ 900 px: the inspector becomes a slide-out drawer opened by selecting a node, the minimap hides, and the layout remains usable. At ≤ 600 px the state grid stacks into one column and the view tabs scroll horizontally.
10. **Demo states and share** — Use the demo-bar select to show `加载中`, `空数据` (`此变更还没有任务`) and `服务错误` (`startup_reconcile_pending`, hint `运行 torcho doctor…`, `重试` restores). Click `只读分享预览` to render the redacted document in readonly mode (no share or copy controls). Exit it, click `分享导出`, show the redacted JSON preview, share URL (`https://graph.example.invalid/s/snap_…?view=plan&redact=1`), iframe embed snippet and `下载 JSON`; check the manifest lists absolute local paths, terminal identifiers, session identifiers and capability tokens.

## 60–90 second recording script

1. 0–8 s: Plan view dark. Pan across the tree, point out the task/run/role badge separation and W labels.
2. 8–18 s: Click `3.1`; show the three state cells, approval wait and copyable command; press `F` then `F` again.
3. 18–28 s: Drag `1.1`, switch to Waves (independent position, `固定坐标 0`), switch back, reset layout.
4. 28–40 s: Waves view with CP badges; Dependency view with scope chips and conflict lines; Execution view cards.
5. 40–62 s: Evolution view: play the six frames at 1.4 s speed, pause on the multi-agent frame, step forward showing ghost `2.4` and the added `2.3`; switch to 计划 Diff and 证据链 tabs; press `R`.
6. 62–76 s: Back to Plan, enable live simulation, trigger events; pause follow, show banner, resume; simulate disconnect and show reconnect banner; trigger another event.
7. 76–90 s: Toggle light theme, show narrow viewport drawer, open share modal and show redacted JSON/URL/embed.

Closing line: the graph is a read-only derived view; changes go through OpenSpec and Torcho commands, previews and CAS.

## Screenshots

The browser smoke test (`tests/browser/smoke.mjs`) captures real component screenshots into `docs/screenshots/` on a 1440×900 viewport unless overridden by `LTG_SCREENSHOT_DIR`:

| File | Content |
| --- | --- |
| `01-plan-dark.png` | Plan view, dark theme, 15 nodes |
| `02-waves-dark.png` | Waves view with columns and CP badges |
| `03-execution-dark.png` | Execution view |
| `04-plan-light.png` | Plan view, light theme |
| `05-evolution-frame3-dark.png` | Evolution replay frame 3 with dock and panel |
| `06-deps-dark.png` | Dependency blocking view with scope chips |
| `07-mobile-plan-drawer.png` | 390×844 narrow plan view with inspector drawer |

Design-time prototype screenshots remain in `docs/design/screenshots/`. `docs/design/index.html` is the original self-contained prototype and is not loaded by the implementation.

## Browser smoke test

```sh
pnpm --filter @live-task-graph/example-torcho-graph build
CHROME_PATH="/path/to/chrome-or-chromium" node tests/browser/smoke.mjs
```

The script finds a Playwright-cached `chrome-headless-shell` / Chromium automatically on macOS or accepts `CHROME_PATH`. It starts a loopback static server for `examples/torcho-graph/dist`, launches headless Chrome with a temporary profile, and drives it over the DevTools protocol with no external dependencies. The test asserts:

- 15 nodes render in plan, five view tabs exist, no console errors or exceptions
- waves view shows wave headers and CP badges; selecting `3.1` keeps selection across views
- dragging `1.1` moves and pins it in plan; waves keeps independent coordinates; reset clears pins while other views are untouched
- search dims non-matches, keeps ancestors, shows the no-match state and clears
- keyboard `4` switches to execution, `/` focuses search, `T` toggles theme
- evolution replays from 1/6 to 5/6, pinning survives frame steps, restart resets to 1/6, panel tabs render diff/versions/evidence
- dependency view hides scope nodes and shows 10 leaf cards
- live SSE events update nodes, disconnect enters reconnecting and returns to live, conflict resolution clears the wait
- readonly preview hides share/copy, share modal output is redacted and contains no absolute local path
- loading/empty/error demo states render; error retry clears
- narrow viewport (390 px) has no horizontal overflow and opens the detail drawer

If no Chromium binary is found the script prints `SKIP browser smoke` and exits 0.
