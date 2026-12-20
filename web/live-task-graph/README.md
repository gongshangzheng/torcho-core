# live-task-graph

Live task graph is a framework-agnostic task-graph core, a React Flow rendering package, and two read-only adapters (OpenSpec task documents and the Torcho graph read model). It lives in the torcho-core repository under `web/live-task-graph` as Torcho's built-in frontend workspace, distributed under the MIT license in [`LICENSE`](LICENSE); the Torcho backend is not required to build, test or run the example. The workspace was imported from the former standalone `live-task-graph` repository at commit `a4a1b87`.

The design baseline lives in [`docs/design/`](docs/design/README.md): the high-fidelity prototype `index.html`, screenshots, and the `DESIGN.md` / `API-AND-ACCEPTANCE.md` contracts. The implementation follows those contracts; deviations and gaps are listed under [Known gaps](#known-gaps).

## Data Source Architecture Boundary

`web/live-task-graph` is supplied by a **standalone lightweight local read-only bridge service** that reads headless OpenSpec JSON (OS cache graph data, `specs/<cap>/spec.org`, `model.mmd`, and raw `proposal.org` / `design.org` / `tasks.org`) and subscribes to the `torcho core_store` event stream. `herdr-core` itself does not embed HTTP or HTML endpoints.

- **Three top-level graphs**: `Spec 需求图`, `行为模型` (`model.mmd` `stateDiagram-v2`), and `Tasks 依赖图` (including the five task sub-views: `plan`, `waves`, `deps`, `execution`, `evolution`).
- **Right Inspector Org tabs**: `详情`, `Proposal`, `Design`, `Tasks`, rendered via `orga` AST (`@live-task-graph/react-flow` `OrgRenderer` with swappable `OrgParser`).
- **Aligned `core_sm` contract**: legacy `lease`, `NeedsHuman`, `position` selectors, and 9-state `Run::State` are removed; aligned with `Node` 8-state, `Agent` 8-state with immutable `parent_agent_uuid` tree, `Group` 3-mode (`hierarchical` / `claim_board` / `best_of_n`), `Decision` `dec-<N>` with two-stage `unknown` routing, `NeedsAuthority`, and OS sandbox enforcement state (`disabled` / `enforced` / `failed_closed`).

## Packages

| Package | Purpose |
| --- | --- |
| [`@live-task-graph/core`](packages/core) | Framework-free `GraphDocument`, `GraphSnapshot` / `GraphDelta` types, incremental store and reducer, derived facts (waves, critical path, readiness, waits), layout engine (five default views, per-view coordinates, pinning, incremental node placement), replay helpers, redaction and read-only share payloads |
| [`@live-task-graph/react-flow`](packages/react-flow) | `LiveTaskGraph` React component built on `@xyflow/react`: five views, custom nodes and edges, drag-to-pin, reset layout, shared selection, search and filters, minimap, zoom, inspector/drawer, replay dock and evolution panel, live status banner, dark/light themes, keyboard navigation, slots |
| [`@live-task-graph/adapter-openspec`](packages/adapter-openspec) | Validates an OpenSpec v1 task document (`validateTaskDocument`) and converts it to a `GraphDocument` (`toGraphDocument`) without runtime facts or view state |
| [`@live-task-graph/adapter-torcho`](packages/adapter-torcho) | Torcho graph read-model contract types, snapshot mapping (`mapTorchoSnapshot`), SSE parser and GraphDelta validation, HTTP and in-memory transports, reconnect/backoff adapter |
| [`examples/torcho-graph`](examples/torcho-graph) | Vite + React example running all five views, live-growth replay, SSE contract simulation, demo states and the redacted share modal on the real component |

## Requirements

- Node.js >= 22.20
- pnpm 11 (`packageManager` is pinned in `package.json`)

Run all commands from `web/live-task-graph`. The workspace builds with pnpm only and adds no Cargo build step to torcho-core. If `node -v` resolves to an older Node, put Homebrew ahead of it first: `export PATH=/opt/homebrew/bin:$PATH`.

## Install, build and test

```sh
pnpm install
pnpm -r --filter './packages/**' build
pnpm typecheck
pnpm lint
pnpm test
pnpm --filter @live-task-graph/example-torcho-graph build
```

`pnpm test` runs the package unit and contract suites (Vitest). `pnpm test:browser` runs the browser smoke test in `tests/browser`; it requires a built example, so run `pnpm build` first (the root `pnpm check` runs typecheck, lint, package tests, build and the browser smoke in order):

```sh
pnpm build
pnpm test:browser          # or: node tests/browser/smoke.mjs
```

The browser smoke test launches a locally installed Chromium/Chrome headless binary found in the Playwright cache or through `CHROME_PATH`, serves the built example from a loopback HTTP server, drives it through the Chrome DevTools Protocol and writes screenshots to `docs/screenshots/`. It makes no external network requests. When no Chromium binary is present, the script prints a skip line and exits 0.

### Package test commands

```sh
pnpm --filter @live-task-graph/core test
pnpm --filter @live-task-graph/adapter-openspec test
pnpm --filter @live-task-graph/adapter-torcho test
pnpm --filter @live-task-graph/react-flow test
```

## Run the example

```sh
pnpm --filter @live-task-graph/example-torcho-graph dev        # http://localhost:5173
pnpm --filter @live-task-graph/example-torcho-graph build
pnpm --filter @live-task-graph/example-torcho-graph preview    # http://localhost:4173
```

The example loads `fixtures/graph-snapshot.json` (the redacted design snapshot) through `mapTorchoSnapshot` and builds six replay frames from `fixtures/replay-frames.json`. The top demo bar switches between:

- 正常快照 / 加载中 / 空数据 / 服务错误 states
- 开启实时推演: subscribes with `createTorchoAdapter({ transport: createMemoryTransport(...) })`, pushes the scripted `GraphDelta` events 129–134, and lets you simulate disconnects for backoff reconnect
- 只读分享预览: renders the redacted document with `readonly`
- 只读分享 modal: `buildSharePayload`, `redactDocument`, URL and iframe embed snippets, JSON download
- 打开演进回放: switches to the `evolution` view

URL parameters `?view=plan|waves|deps|execution|evolution` and `?node=<id>` set the initial view and selection.

The example never connects to a production Torcho backend. The live simulation uses the in-memory transport that implements the designed SSE contract.

## Using the component

```tsx
import { LiveTaskGraph } from '@live-task-graph/react-flow';
import '@xyflow/react/dist/style.css';
import '@live-task-graph/react-flow/theme.css';

<LiveTaskGraph
  graph={graphDocument}
  view={view}
  events={torchoAdapter}
  selectedNodeId={selectedId}
  theme="dark"
  readonly={false}
  replayFrames={replayFrames}
  slots={{ inspector: MyInspector, toolbar: MyToolbar }}
  callbacks={{
    onSelectNode: setSelectedId,
    onViewChange: setView,
    onLayoutChange: (viewId, layout) => saveLayout(viewId, layout),
    onCopyCommand: (command) => navigator.clipboard?.writeText(command),
    onShare: openShareDialog,
  }}
/>;
```

`LiveTaskGraph` is wrapped in `ReactFlowProvider` internally and exposes a `ref` with `fitView`, `resetLayout`, `getLayout`, `setLayout`, `pauseFollow`, `resumeFollow`, `jumpToFrame`, `play` and `pause`. The full prop, slot, callback and ref types are exported from `@live-task-graph/react-flow`.

Custom node slots receive `NodeSlotProps` (`node`, `document`, `view`, `flags`, `onSelect`, `onToggleCollapse`, optional `onCopyCommand`). The component keeps `readonly` enforcement: in readonly mode node dragging is disabled, command copy buttons and the share entry point are not rendered, and the inspector omits copy actions.

## Five default views

| View | Id | Layout and content |
| --- | --- | --- |
| 任务树 | `plan` | Left-to-right tidy tree; tree edges, dependency and conflict overlays; collapse/expand, wave highlight, focus path |
| 波次 | `waves` | Scope rail on the left, dependency-wave columns W1..Wn on the right with ready/waiting/human/done counts and critical-path `CP` badges |
| 依赖阻塞 | `deps` | Leaf-only dependency DAG in wave columns, scope chips at the top, no tree edges, blocking-chain dimming, conflict and admission details on cards |
| 执行态势 | `execution` | Tree layout with taller cards showing manager, agent/role, workspace/branch, lease, current action and wait reason |
| 演进时间线 | `evolution` | Replays immutable frame snapshots with incremental placement, added/changed/removed highlights, ghost nodes for removed tasks, replay dock and evolution panel (current-frame ops, timeline, plan diff, versions/migration, evidence chains) |

Every view keeps its own `ViewLayoutState` (`coords`, `pinned`, `zoom`, `initialized`, `autoFit`). Dragging pins a node only in the current view. New nodes from events or replay frames are placed into free positions while existing and pinned coordinates are preserved. Reset layout clears pins and recomputes only the current view.

## Read-only boundary

The front end has no write API. `GraphDocument` is produced by adapters; task or run changes happen outside this library through OpenSpec commands and Torcho commands, previews and CAS. Copied commands are text only. Public share payloads are redacted by default (`redactDocument`, `buildSharePayload`): absolute local paths become `~/…/<basename>`, terminal and session identifiers are masked, token/digest keys are removed recursively, and wait commands are stripped unless `stripCommands: false` is passed for a private preview.

## Documentation

- [`docs/protocol.md`](docs/protocol.md): `GraphDocument`, `GraphDelta` envelope and payloads, reducer rules, layout, replay and adapter contracts
- [`docs/theming.md`](docs/theming.md): CSS variables, dark/light themes, responsive breakpoints and accessibility semantics
- [`docs/recording.md`](docs/recording.md): demo walkthrough, recording script and screenshot capture
- [`docs/design/`](docs/design/README.md): original design documents, prototype and design-time screenshots
- [`THIRD_PARTY_NOTICES.md`](THIRD_PARTY_NOTICES.md): direct dependency licenses

## Known gaps

- Torcho's production graph endpoint, SSE stream, share service and `manager_run_id` field are design targets, not implemented backend features. `adapter-torcho` implements the TypeScript contract and HTTP/SSE client against that design; it is verified with fixtures, a fake `fetch` and the in-memory transport.
- Torcho's `GraphSnapshot` contract omits `derived` details in some fixtures; `mapTorchoSnapshot` computes waves, critical path, readiness and waits locally from node facts. Real backend responses may carry additional fields.
- `examples/generic-dag` from the design repository sketch is not included; the example uses the Torcho fixture. The core package has no Torcho dependency and its tests exercise generic documents.
- ELK.js is intentionally not used; layout uses the tidy tree and `@dagrejs/dagre`. `elkjs` and its EPL-2.0 license are not part of this repository.
- Web Worker layout, viewport virtualization for 500–2000 nodes, and localStorage persistence helpers are not implemented; the exported `serializeLayout` / `deserializeLayout` support persistence if a host wires it up.
- The design prototype uses code-point-heavy decoration; this implementation keeps the same colors, labels and glyph semantics with simplified CSS.
