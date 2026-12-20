# Protocol and contracts

> **Architecture boundary**: `web/live-task-graph` is supplied by a standalone lightweight local read-only bridge service that reads headless OpenSpec JSON (OS cache graph, `specs/<cap>/spec.org`, `model.mmd`, and raw `proposal.org` / `design.org` / `tasks.org`) and subscribes to the `torcho core_store` event stream. `herdr-core` does not embed HTTP or HTML endpoints.

This document summarizes the implemented protocol aligned with OpenSpec `origin/main` (`e1f20a08`, single stable `id` without `position`, OS cache graph metadata, `newlyReady` / `blockedDownstream`) and `torcho core_sm` (`format_version = 1`: `Node` 8-state, `Agent` 8-state + `parent_agent_uuid`, `Group` 3-mode, `Decision` `dec-<N>` + two-stage `unknown`, `NeedsAuthority`, and `Sandbox` enforcement state). Legacy `lease`, `lease.changed`, `NeedsHuman`, and 9-state `Run::State` are removed.

The normative design documents are [`docs/design/DESIGN.md`](design/DESIGN.md) and [`docs/design/API-AND-ACCEPTANCE.md`](design/API-AND-ACCEPTANCE.md). Where the implementation adds helpers, they are named here.

## 1. GraphDocument

`GraphDocument` is the unit consumed by `core` and rendered by `react-flow`. It is exported from `@live-task-graph/core` (see `packages/core/src/types.ts`).

Top-level fields:

| Field | Meaning |
| --- | --- |
| `protocolVersion` | `1` |
| `id`, `title` | Change id or direct grouping id, display title |
| `revision`, `stateRevision` | Read-model revision and monotonic state revision |
| `planVersion`, `planSha` | OpenSpec plan version and hash |
| `generatedAt` | Snapshot generation time |
| `redaction` | `{ enabled, manifest[] }` for this document |
| `source` | `{ adapter, taskModel?, validator?, repo?, branch? }` |
| `nodes`, `edges`, `conflicts` | Graph facts (below) |
| `managers` | Manager scope projections |
| `timeline`, `planDiff`, `versions`, `migration`, `evidenceChains` | Read-only history and evidence |
| `replayFrames` | Optional immutable frame snapshots carried by a document |
| `derived` | `waves`, `criticalPath`, `readiness` computed by `computeDerived` |
| `redacted`, `redactionManifest`, `change` | Optional sharing and Torcho change metadata |

Each `GraphNode` separates independent dimensions with distinct field names: `taskState` / `taskStateSource` (OpenSpec task layer, keyed by single stable `id`), `runtime` (`core_sm` `Node` 8-state, `attempt`, `revision`, `Agent` state/`parent_agent_uuid`/OS sandbox state/`revocation_epoch`, `Group` mode, `Decision` `dec-<N>`/`NeedsAuthority`, and history), and `assignment` (manager scope ids, workspace, worktree, agent, and group references). `admission` and `wait` carry derived blocking overlays without overwriting the task state. `files`, `resources`, `dependsOn`, `acceptance`, `evidence` and `artifacts` hold the declared task facts.

`edges` are rebuilt from nodes and conflicts by `rebuildEdges(nodes, conflicts)`:

- `tree:<parent>-><child>` from `parentId`
- `dep:<dependent>-><dependency>` from `dependsOn`; `status` is `satisfied` when the dependency is `DONE` or `CANCELLED`, otherwise `pending`
- conflict edges from `conflicts[]`; ids default to `conflict:<from>-><to>:<kind>`

`computeWaves(nodes)` assigns leaf tasks a wave: tasks without dependencies are W1; otherwise `1 + max(dependency wave)`. `computeCriticalPath(nodes, waves)` walks one deepest dependency chain from the highest-wave terminal leaf and is cycle-safe. `computeReadiness(nodes)` emits:

- `none` for non-`TODO` tasks and non-leaf nodes
- `blocked_dependency` when a `TODO` leaf has an unsatisfied dependency
- `blocked_resource`, `blocked_write`, `blocked_lease` for admission blocks by kind
- `ready` for unblocked `TODO` leaves

`deriveWait(node, nodes)` fills an explicit `wait` when absent: `dependency` for unmet dependencies, `approval` for `NeedsHuman` with `acceptance_failed`, `reap` for `Verified`, and `resource` / `write_conflict` from admission.

## 2. Reducer and event envelopes

`GraphDelta` is the wire envelope for SSE and in-memory transports:

```ts
type GraphDelta = {
  seq: number;
  stateRevision: number;
  producedAt: string;
  type:
    | 'graph.revision' | 'plan.updated' | 'plan.diff' | 'task.state'
    | 'run.state' | 'run.assigned' | 'run.wait' | 'run.parked'
    | 'lease.changed' | 'workspace.changed' | 'conflict.updated'
    | 'evidence.recorded' | 'manager.scope' | 'snapshot.required';
  change?: string;
  nodeIds?: string[];
  planVersion?: string;
  planSha?: string;
  payload: Record<string, unknown>;
};
```

`applyDelta(graph, delta)` returns `{ graph, status }` where `status` is `applied`, `duplicate`, `ignored` or `resync_required`, with a `reason` for resync. Rules:

1. `snapshot.required` always returns `resync_required` and never changes the graph.
2. `seq <= graph.stateRevision` is `duplicate`; the event is ignored. This includes events for a stateRevision that did not advance by one sequence.
3. Any gap (`seq !== graph.stateRevision + 1`) is `resync_required` with `sequence_gap:<from>-><to>`; no speculative patching occurs.
4. A payload that names an unknown node id is `ignored`; unknown event types are `ignored`.
5. After an applied delta, `finalize` advances `revision` / `stateRevision`, updates `planVersion` / `planSha`, rebuilds `edges` with `rebuildEdges` and recomputes `derived`.

Event behaviour:

| Type | Payload | Effect |
| --- | --- | --- |
| `graph.revision` | optional `stateRevision`, `planSha`, `planVersion` | Advances revisions and plan metadata only |
| `plan.updated` | `addedNodes[]`, `changedNodes[]`, `removedNodes[]`, optional `conflicts`, `diff`, `versions`, `timeline`, `planSha`, `planVersion` | Rebuilds node set; changed node objects replace existing nodes; omitted fields preserve facts; layout is not touched by the reducer |
| `plan.diff` | `diff` | Replaces `planDiff` |
| `task.state` | `nodeId`, `from`, `to`, optional `evidenceRef` | Updates `taskState`; appends a `task` evidence record when `evidenceRef` is present. Dependency edge statuses are recomputed |
| `run.state` | `nodeId`, `runId`, `attempt`, `from`, `to`, optional `detail`, `evidence`, `wait`, `park`, `releasedLeaseIds[]`, `resolvedConflictIds[]` | Updates runtime state/history/attempt, marks released leases, removes resolved conflicts and clears admission when no remaining conflict references the node; appends acceptance evidence and updates pending acceptance items |
| `run.assigned` | `nodeId`, `runtime` fields, `assignment` fields | Merges runtime and assignment projections |
| `run.wait` / `run.parked` | `nodeId`, `wait`, `park` (or `null`), `admission` (or `null`) | Updates wait, park and admission overlays |
| `lease.changed` | `leaseId`, `state`, optional `nodeId` | Updates matching lease verification (`active` / `stale` / `blocked` / `released`) |
| `workspace.changed` | `workspaceId`, `status`, optional `path`, `branch`, `nodeId` | Updates the matching workspace by name or node id |
| `conflict.updated` | `conflictId`, `action` (`created`/`updated`/`resolved`/`removed`), `conflict` | Adds, replaces or removes a conflict fact |
| `evidence.recorded` | `nodeId`, `evidence` | Appends to the node evidence and to `evidenceChains` |
| `manager.scope` | `managerId`, `runId`, `scopeNodeIds[]` | Updates manager scope and matching nodes' `assignment.scopeIds` |

`GraphStore` wraps a document, notifies subscribers only for applied events, keeps the last resync reason from `snapshot.required` / gaps, and exposes `getGraph()`, `getResyncReason()`, `subscribe()`, `applyEvent()`, `applySnapshot()` and `resync()`.

`react-flow`'s `useLiveGraph(graph, adapter, follow)` wires the store to a `GraphAdapter`. On `resync_required` or `onResyncRequired` it fetches a fresh snapshot, replaces the store atomically and re-subscribes. While follow is paused, deltas still apply to the store and increment `newEvents`; resuming clears the count.

## 3. Layout contract

`autoLayout(view, graph)` returns `{ coords, meta, bounds }`. Card size is 264 px wide; `VIEW_CONFIG` holds per-view height/stride/header values exported for hosts.

- `plan`, `execution`, `evolution`: tidy left-to-right tree. Leaves take consecutive rows; a parent is vertically centred between its first and last child. Depth maps to `x = PAD_X + depth * COL_W`.
- `waves`: non-leaf nodes form the left rail; leaves are grouped into columns by `computeWaves` (`waves[leaf]`), ordered by dagre rank then document order. `meta.railNodeIds`, `meta.waves` and `meta.headerH` describe the overlays.
- `deps`: leaf tasks only in wave columns; non-leaf ids are reported in `meta.headerNodeIds` for scope chips and have no coordinates.

`ensureCoords(view, graph, layout)`:

- If a layout is uninitialized and empty, returns the current auto layout.
- Otherwise every node that already has a coordinate keeps it exactly, including pinned nodes and nodes no longer present in the current frame. Removed-node coordinates are retained for replay ghosts and returning frames; `resetLayout` removes them.
- Each new node starts at its auto-layout coordinate. If that overlaps an existing node (`overlaps` uses card width + 14 px and card height + 8 px), positions are searched vertically at `±k * stride` (clamped above `PAD_Y / 2`), alternating up/down up to 60 steps; if the column is full, x moves right by card width + 22 px until free.
- Nodes are placed in document order, and each placed node becomes an obstacle for subsequent new nodes.

`dragNode(layout, nodeId, position)` writes rounded `x`/`y` and adds the id to `pinned`. It never mutates the document. `resetLayout(view, graph, layout)` clears pins and recomputes auto layout, preserving `zoom`/`autoFit` where supplied. `serializeLayout` converts the pinned `Set` to an array; `deserializeLayout` restores a `Set`. `visibleBounds` extends the bounds for pinned/dragged nodes outside the auto layout.

## 4. Replay contract

`ReplayFrame` has `{ id, label, version, time, planSha?, stateRevision, note, snapshot, ops? }`. `computeFrameDiff(previous, current)` returns `{ added, changed, removed, addedEdges, removedEdges, moved, ops }` by comparing node ids, selected fields (task state, position/parent, title, dependency, resources, files, acceptance, evidence count, runtime state, wait type, admission) and edge ids. `frameOps(frame, previous)` uses server-provided `ops` when present and computed ops otherwise.

Playback state is the pure `ReplayState` `{ index, playing, speedMs, autoFit }`. `createReplayState(frames, autoFit = true)` starts paused at index 0 with 2.6 s speed; auto-fit is enabled only for multi-frame replays. `advanceReplay(state, frameCount)` returns `{ state, changed, atEnd }` and clears `playing` at the last frame. `setReplayIndex` clamps, and `cycleReplaySpeed` cycles 1400 → 4200 → 2600 ms.

The component applies frame changes to the same per-view layout state as live updates, so pinned coordinates survive frame steps and only newly appearing nodes are placed.

## 5. Adapters

### 5.1 Common interface

```ts
type GraphAdapter = {
  id: string;
  fetchSnapshot(changeId: string): Promise<GraphDocument>;
  subscribeEvents(
    changeId: string,
    sinceRevision: number,
    handlers: {
      onDelta(delta: GraphDelta): void;
      onResyncRequired(reason: string): void;
      onConnection(state: 'live' | 'reconnecting' | 'offline' | 'readonly'): void;
    },
  ): () => void;
};
```

### 5.2 OpenSpec adapter

`validateTaskDocument(input)` checks an OpenSpec task document (`formatVersion` 1, change id, nodes array, stable unique ids, unique positions, allowed states, `parentId` and `childIds` consistency, known dependencies, absence of parent and dependency cycles, acceptance shape, and any structured error diagnostics supplied by OpenSpec). It returns `{ ok, diagnostics }` with `{ severity, code, message, positions }` entries.

`toGraphDocument(input, options)` validates first and throws `TaskDocumentError` (`code: 'task_document_invalid'`, `diagnostics`) when validation fails. It maps each node to a `GraphNode` with `taskState = materializedState ?? state`, `taskStateSource: 'openspec'`, arrays defaulted to empty, acceptance items defaulted to `status: 'pending'`, `evidenceRefs` converted to reference evidence records and `taskRole` exposed as `roleHint`. It does not create runtime facts, waits, conflicts or managers. Derived facts (waves, critical path, readiness) are computed from the mapped nodes.

### 5.3 Torcho adapter

`adapter-torcho` exports the read-model contract types (`TorchoGraphSnapshot`, `TorchoGraphNode`, `TorchoRun`, `TorchoManager`, `TorchoConflict`, `TorchoGraphErrorEnvelope`), `mapTorchoSnapshot`, `parseGraphDelta`, `SseParser`, `parseSseMessage`, `createHttpTransport`, `createMemoryTransport`, `createTorchoAdapter`, `backoffDelay`, `TorchoContractError` and `TorchoRequestError`.

`mapTorchoSnapshot`:

- maps `change` metadata into `id`, `title`, `source`, `planVersion`, `planSha` and retains change extras under `document.change`
- maps runs into `node.runtime`, managers into `node.assignment.managerRunId` / `scopeIds`, workspace into `assignment.workspace`, typed leases into `assignment.lease`
- accepts acceptance items with either `command` or `cmd`
- fills missing waits with `deriveWait`
- maps conflicts (generating default ids), rebuilds edges and computes derived facts, timeline, evidence chains, plan diff, versions and migration

`createTorchoAdapter(options)` uses `options.transport ?? createHttpTransport({ baseUrl: options.baseUrl ?? 'http://127.0.0.1:7575', fetchImpl })`. `fetchSnapshot(changeId)` maps the transport snapshot; `fetchSnapshotWithMeta(changeId, ifNoneMatch)` exposes ETag/304, returning `{ changed: false, etag }` on 304. `subscribeEvents` opens the stream at the requested `sinceRevision`, forwards validated deltas, treats `snapshot.required` or invalid deltas as `onResyncRequired`, resets backoff after a successful open, and reconnects with exponential backoff (`backoffDelay(attempt, random)`: 500 ms × 2^attempt capped at 30 s, ±20 % jitter) through the injected `setTimer` / `clearTimer`. `onConnection` reports `live`, `reconnecting` and `offline`.

`createHttpTransport` performs:

- `GET <base>/api/graph/v1/changes/<encoded>/snapshot` with `If-None-Match` when given, returning 200/304 or throwing `TorchoRequestError` with the parsed `error` envelope
- `GET <base>/api/graph/v1/changes/<encoded>/events?since=<rev>` with `Accept: text/event-stream`, `Cache-Control: no-cache` and `Last-Event-ID` (when `since > 0`), parsing chunked SSE including comments/heartbeats, CRLF, multi-line `data` and `id` / `event` fields

`createMemoryTransport(snapshot)` implements the same `TorchoTransport` interface for tests and the example: `fetchSnapshot` supports `If-None-Match` against the current `planSha:stateRevision`, `subscribe` registers a subscriber, `pushDelta` fans a delta out to subscribers whose cursor is behind, `requireResync` calls `onResync`, and `closeAll` closes subscribers. It makes no network requests.

## 6. Redaction and share payloads

`redactDocument(document, options?)` deep-clones, then:

- replaces absolute POSIX/macOS/Windows paths with `~/…/<basename>` in all strings (relative paths such as `crates/...` and existing `~/...` values are unchanged)
- masks every `terminal` string to `t••` and every `session` string to `sess-••••`
- drops object keys matching token/digest/capability/credential/secret/auth/bearer patterns
- strips `wait.command` unless `{ stripCommands: false }`
- sets `redacted: true`, `redaction.enabled: true` and both manifest fields to `REDACTION_MANIFEST`

`buildSharePayload(document, { snapshotId?, generatedAt?, redact = true })` returns `{ formatVersion: 1, kind: 'torcho.graph.snapshot', snapshotId, generatedAt, planVersion, stateRevision, redacted, redactionManifest, checksum, change, document }`. `checksum` is an FNV-1a 64-bit hex hash over the payload with an empty checksum; `verifySharePayload` recomputes it. `buildShareUrl(base, payload, { view, node, embed })` builds `<base>/s/<snapshotId>?view=…&redact=…` without tokens or paths; `buildEmbedSnippet(url)` returns an iframe snippet.
