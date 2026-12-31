# torcho-viewer

Loopback host for the torcho viewer. It consumes five sources it does not own:

- the **snapshot**, produced only by `torcho-spec`'s `./org-task-graph` export (`loadProjectedOrgTaskGraph` in readonly mode, replacing the retired `tspec task graph --change <id> --json` CLI);
- the **spec and FSM views**, produced by `torcho-spec`'s Org spec parser and state-machine parser;
- the **viewer surfaces** shipped in `viewer/`, which render the snapshot, specs, FSMs, runtime overlay and role profiles without a build step;
- the **runtime overlay**, written by `torcho-core`; and
- the **user role profiles** under the fixed `torcho-core/roles/` config directory.

The host derives no graph model. The shipped viewer renders the host's documents as-is; graph, spec, FSM and runtime views are read-only, and the only write surface is an explicit role-profile save.

## Endpoints

All endpoints bind to `127.0.0.1`. Read endpoints accept GET/HEAD and OPTIONS; role save accepts PUT. CORS is granted to loopback origins only.

| Route | Returns |
|---|---|
| `GET /healthz` | `{ ok, changes, dist, overlay }` |
| `GET /api/viewer/v1/changes` | `{ changes: [id], entries: [{ id, title, revision }] }` |
| `GET /api/viewer/v1/global/specs` | baseline specs: `{ scope: "global", specs: [{ id, title, path, purpose, requirements }] }` |
| `GET /api/viewer/v1/global/fsms` | baseline FSMs: `{ scope: "global", fsms: [{ id, kind, title, lifecycle, mode, path, nodes, edges }] }` |
| `GET /api/viewer/v1/global/events` | SSE: one `specs` and one `fsms` event on connect, then a new pair after each planning-file refresh |
| `GET /api/viewer/v1/changes/<id>/snapshot` | the task-graph snapshot (ETag = revision) |
| `GET /api/viewer/v1/changes/<id>/specs` | delta specs: `{ scope: "change", change, specs: [{ capability, path, deltaOperations }] }` |
| `GET /api/viewer/v1/changes/<id>/fsms` | Change-local FSMs in the same graph shape as the global view |
| `GET /api/viewer/v1/changes/<id>/overlay` | the overlay (404 when none is configured, 409 when it does not match the snapshot) |
| `GET /api/viewer/v1/changes/<id>/events` | SSE: one `snapshot` event on connect, then `snapshot`, `overlay`, `specs` and `fsms` events after refreshes |
| `GET /api/viewer/v1/roles` | `{ legalRoles, roles: [{ role, exists, permission, skills, error? }] }` |
| `GET /api/viewer/v1/roles/<role>` | the parsed profile plus raw `content` and `path`; an absent file returns `exists: false` with empty fields |
| `PUT /api/viewer/v1/roles/<role>` | validates and atomically replaces the profile; body accepts `{ permission?, skills, body }` |
| `GET /<file>` | the prebuilt `dist/` (`index.html` at `/`); anything under `/api/` that is not a route above is 404 |

## Scope separation

Global routes read the planning root's `specs/` and `fsms/` directories. Change routes read `changes/<id>/specs/` and `changes/<id>/fsms/`. The host wraps the parsers' output without merging the two scopes. The task graph remains the only source for the Task view and is served unchanged through the snapshot envelope.

`/api/viewer/v1/changes` discovers every directory under `changes/` and also keeps the explicit `--change` ids. A discovered change that cannot load is omitted; an explicit `--change` that cannot load fails host startup.

`BatchRecord` and `PermissionGrant` graph endpoints, node types and edge types are absent.

## Snapshot

`src/snapshotSource.ts` loads `loadProjectedOrgTaskGraph` from `torcho-spec/org-task-graph` (or resolves `dist/core/org-task-graph.js` relative to `TSPEC_BIN` / `tspec` on `PATH` when `torcho-spec` is not installed in `node_modules`) and rewraps its graph in the envelope `spec-viz` validates: `schemaVersion: 1`, `change { id, title }`, `revision` (tspec's `sourceSha256`), `nodes` and `edges`. Each node keeps `id`, `parentId`, `kind` (tspec `role`), `title`, `status` (tspec `state`) and passes every other tspec field through in `data`. Each edge keeps `id`, `from`, `to`, `kind` and passes `resolved`, `declaration`, `fromRole`, `toRole` through in `data`. Nothing is recomputed. Layout and view state are never in the snapshot.

## Overlay

The overlay is a separate document written by the runtime side (torcho run state, admissions, evidence). It is never merged into or written over the snapshot. `src/overlay.ts` checks it before serving: an unknown `schemaVersion`, a missing header field, a different `change.id`, or a `baseRevision` other than the served snapshot's `revision` is an explicit error.

```json
{
  "schemaVersion": 1,
  "change": { "id": "demo", "title": "Wave 0: demo wave" },
  "baseRevision": "<snapshot revision>",
  "producedAt": "2026-01-01T00:00:00.000Z",
  "nodes": {
    "<task id>": {
      "state": "active",
      "attempt": 2,
      "waitReason": "queued behind another leaf",
      "acceptance_gate": "pnpm test",
      "deterministic_receipt": "tests passed",
      "command": {
        "outcome": "success",
        "exit_code": 0,
        "observed_at": "2026-01-01T00:00:05.000Z"
      },
      "decision_tree": {
        "tree_id": "tree-1",
        "current_question": "Ship it?",
        "chosen_path": ["approve"],
        "deadline": "2026-01-02T00:00:00.000Z",
        "leaf_action": "apply"
      }
    }
  },
  "agents": [{ "agent_uuid": "agent-1", "handle": "worker", "display_name": "Worker One", "state": "active", "parent_agent_uuid": "agent-parent", "worktree_uuid": "worktree-1" }],
  "worktrees": [{ "worktree_uuid": "worktree-1", "repo_id": "repo-1", "branch": "feature/viewer", "active_agents": ["agent-1"], "retention_intents": [], "preflight": { "gates": [] } }],
  "groups": [{ "group_uuid": "group-1", "mode": "best_of_n", "state": "active", "owner_agent_uuid": "agent-1", "member_agent_uuids": ["agent-1"], "acceptance_gate": "pnpm test" }],
  "decisionTrees": [{ "tree_id": "tree-1", "current_question": "Ship it?" }],
  "terminals": [{ "terminal_id": "terminal-1", "machine_name": "localhost", "alive": true, "pid": 4321, "exit_code": null, "signal": null, "reason": "running", "osc7501": "active" }],
  "machines": [{ "machine_name": "localhost", "summary": "local machine" }],
  "handoffs": [{ "handoff_id": "handoff-1", "from_agent_uuid": "agent-1", "to_agent_uuid": "agent-parent", "node_id": "<task id>", "phase": "completed" }]
}
```

Each Node key is the task id the snapshot uses. Runtime identity fields stay in the entity records (`node_uuid`, `agent_uuid`, `worktree_uuid`, `group_uuid`, `tree_id`, terminal id, machine name). Agent parent edges use `parent_agent_uuid`; Group member lists remain separate.

The deterministic command result may sit under `command` or use the same flat fields on the Node record. `outcome` accepts `success`, `failure`, `timeout` and `cancelled`. `exit_code` is an integer or null/absent. A timeout or cancellation carrying a numeric exit code is refused. `completed` is a Node lifecycle state and does not itself make a command successful or accepted.

Handoff entries are association metadata, not a graph. The viewer reads the flat fields above or the core transaction shape (`record.request.handoff_id`, `record.request.source_agent_uuid`, `record.request.target_agent_uuid`, `record.request.node_uuid`, `record.phase`) and lists them on the matching Agent and Node cards.

## Spec and FSM views

`src/views.ts` calls `torcho-spec`'s own `listSpecs`, `readOrgMainSpec`, `readOrgDelta` and state-machine parser, resolved from `TSPEC_BIN` or `tspec` on `PATH`. Global specs keep requirements and scenario text. Change specs keep `ADDED`, `MODIFIED`, `REMOVED` and `RENAMED` operations with their raw Org blocks. Global and Change FSMs keep tspec's states and transitions, lifecycle and mode. Invalid files return an explicit `502`; the host does not substitute defaults.

## Roles

The legal user roles are `architect`, `planner`, `executor`, `reviewer`, `explorer`, `verifier`, `writer` and `researcher`. The profile root is `$XDG_CONFIG_HOME/torcho-core/roles/`, falling back to `$HOME/.config/torcho-core/roles/`. Each profile is `<role>.md`.

`GET /roles/<role>` returns 422 for an unreadable or malformed existing profile. `PUT /roles/<role>` accepts `{ permission?, skills, body }`, where `skills` is an array or comma-separated string. Before writing, the host checks:

- the role name is one of the eight legal roles;
- `permission` is `planner`, `reviewer` or `worker` and does not exceed the role ceiling;
- every skill entry has a legal shape and contains no control character or `..` traversal segment;
- the resulting markdown reparses under the core frontmatter syntax.

The save writes a temporary file in the same role directory and renames it over the target. An invalid request or an unknown role leaves the original file unchanged. The host never writes project `.torcho/roles/`, core state, audit records or arbitrary paths.

## Viewer

`viewer/` holds the shipped multi-view WebView: no bundler, no runtime dependency, and the same ES modules the tests exercise. Point the host at that directory:

```sh
pnpm --dir web/torcho-viewer start -- --cwd <repo> --change <id> --dist web/torcho-viewer/viewer
```

The sidebar keeps a Global section (baseline Specs, baseline FSMs, Roles) separate from a Change section (current change picker, delta Specs, delta FSMs, Task graph, runtime Nodes, Agents, Worktrees, Groups, DecisionTree references, Terminal/Machine). Change selection and the global section never share delta facts. Every graph surface is read-only.

The runtime surfaces show Node lifecycle state separately from the deterministic command `outcome` and nullable `exit_code`; Agent cards use parent edges and show handoff records as metadata; Worktree cards show branch, agent binding, retention intents and preflight gates; Group cards show member edges independently; DecisionTree cards are references only; Terminal cards show identity, status, exit facts and machine ownership.

The Roles editor lists exactly the eight legal roles, edits the permission tier, skill entries and supplemental body, and saves only through `PUT /api/viewer/v1/roles/<role>`. A refused save remains visible as an error in the editor and leaves the original file unchanged.

A prebuilt `spec-viz` dist may still be served with `--dist`; the shipped viewer is the complete multi-view surface. Do not vendor `torcho-spec` source into this repository.

## Run

```sh
pnpm --dir web/torcho-viewer start -- --cwd <repo> --change <id> [--dist <dir>] [--overlay <file>] [--port <n>]
```

An installed package exposes the same entry as `torcho-viewer`. Without `--dist` only the API is served. Without `--overlay` the overlay endpoint returns 404 and runtime facts stay unobserved rather than being defaulted. Roles resolve from `XDG_CONFIG_HOME` or `HOME/.config`, and planning files resolve from `TSPEC_DIR` or `.torcho/tspec`.

## No compatibility

No former host name, route prefix or entry point is served. There is no subtree, re-export, alias or forwarding path. Consumers use the shipped `viewer/` modules or a prebuilt `dist/` and the snapshot JSON contract.

## Development

No runtime dependencies; Node.js >= 22.20 and devDependencies for Node types and jsdom. Tests run the real `tspec` binary against `test/fixture`, the real viewer modules against a started host, and the browser entry against a jsdom DOM with real click, change and submit events:

```sh
pnpm install
pnpm typecheck
pnpm test
```

`pnpm test` uses the installed devDependencies for jsdom; `typecheck` also needs `typescript` on the module path (for example from a sibling checkout).
