# torcho-viewer

Read-only host for the torcho viewer. It is a consumer of two things it does not own:

- the **snapshot**, produced only by `torcho-spec`'s `./org-task-graph` export (`loadProjectedOrgTaskGraph` in readonly mode, replacing the retired `tspec task graph --change <id> --json` CLI), and
- the **viewer**, the prebuilt `dist/` of the optional `spec-viz` subpackage in the `torcho-spec` repository.

The host adds one optional document of its own: a runtime **overlay**. It derives no graph model and renders nothing.

## Endpoints

All endpoints are GET/HEAD only and bind to `127.0.0.1`. CORS is granted to loopback origins only.

| Route | Returns |
|---|---|
| `GET /healthz` | `{ ok, changes, dist, overlay }` |
| `GET /api/viewer/v1/changes` | the served change ids |
| `GET /api/viewer/v1/changes/<id>/snapshot` | the snapshot (ETag = revision) |
| `GET /api/viewer/v1/changes/<id>/overlay` | the overlay (404 when none is configured, 409 when it does not match the snapshot) |
| `GET /api/viewer/v1/changes/<id>/events` | SSE: one `snapshot` event on connect, a new one after each refresh |
| `GET /<file>` | the prebuilt `dist/` (`index.html` at `/`); anything under `/api/` that is not a route above is 404 |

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
  "nodes": { "<node id>": { "state": "active", "assignment": "worker-1" } }
}
```

## Viewer

The host serves a directory with the compiled viewer. It does not build the viewer and holds no frontend source. Build the viewer once from a **pinned `torcho-spec` tag** and copy its `dist/` out:

```sh
git archive --format=tar --prefix=spec-viz/ <torcho-spec-tag> packages/spec-viz | tar -x
pnpm --dir spec-viz/packages/spec-viz install
pnpm --dir spec-viz/packages/spec-viz build
```

Then point the host at `spec-viz/packages/spec-viz/dist`. Do not track `torcho-spec` `main`, and do not vendor the source into this repository (no subtree, no second copy). The viewer loads its data from the endpoints above through `spec-viz`'s `createFetchDataSource({ snapshotUrl, overlayUrl })`.

## Run

```sh
pnpm --dir web/torcho-viewer start -- --cwd <repo> --change <id> [--dist <dir>] [--overlay <file>] [--port <n>]
```

An installed package exposes the same entry as `torcho-viewer`. Without `--dist` only the API is served; without `--overlay` the overlay endpoint returns 404 and the snapshot renders standalone.

## No compatibility

No former host name, route prefix or entry point is served. There is no subtree, re-export, alias or forwarding path. Consumers use the pinned tag or the prebuilt `dist/` and the snapshot JSON contract.

## Development

No runtime dependencies; Node.js >= 22.20 and one devDependency (`@types/node`). Tests run the real `tspec` binary against `test/fixture`:

```sh
pnpm install
pnpm typecheck
pnpm test
```

Offline, `pnpm test` works without installing; `typecheck` needs `typescript` and `@types/node` on the module path (for example from a sibling checkout).
