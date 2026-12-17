# Example: torcho-graph

Vite + React demonstration running `LiveTaskGraph` on the design snapshot fixture.

```sh
pnpm -r --filter './packages/**' build
pnpm --filter @live-task-graph/example-torcho-graph dev
```

- `fixtures/graph-snapshot.json`: redacted snapshot from `docs/design/examples/`
- `fixtures/replay-frames.json`: six-frame replay metadata
- `src/fixture.ts`: builds the base `GraphDocument` with `mapTorchoSnapshot` and derives the six replay frame snapshots
- `src/App.tsx`: demo bar with live SSE contract simulation (memory transport), disconnect/reconnect, loading/empty/error states, readonly preview, share modal and links to the five views

All network traffic is loopback (Vite dev/preview server). No Torcho backend is contacted. The recorded walkthrough and deep links are in [`../../docs/recording.md`](../../docs/recording.md).
