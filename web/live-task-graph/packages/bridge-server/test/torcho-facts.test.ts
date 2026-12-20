import { cp, mkdtemp, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { startBridgeServer } from '../src/index.js';
import { readBaseSnapshot } from '../src/store.js';
import { joinTorchoFacts, pollTorcho } from '../src/torcho.js';
import type { TorchoGraphReport, TorchoRunRecord } from '../src/torcho.js';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const FIXTURE_REPO = path.join(HERE, 'fixtures', 'repo');
const FAKE_TORCHO = path.join(HERE, 'fixtures', 'fake-torcho');
const CHANGE_ID = 'bridge-demo';
const LEAF_DONE = 'a0000000-0000-4000-8000-000000000010';
const LEAF_TODO = 'a0000000-0000-4000-8000-000000000011';
const LEAF_FREE = 'a0000000-0000-4000-8000-000000000020';

let scratch: string;
let repoRoot: string;
let stateFile: string;

const RUNS: TorchoRunRecord[] = [
  {
    run_id: '0123456789abcdef01234501',
    attempt: 1,
    state: 'active',
    role: 'worker',
    work_role: 'worker',
    task: { change: CHANGE_ID, leaf: LEAF_TODO, source: 'openspec' },
    terminal: 't7',
    workspace_id: '0123456789abcdef01234568',
    created_ms: 1_700_000_000_000,
    history: [
      { at_ms: 1_700_000_000_000, event: 'activate', from: 'ready', to: 'active' },
      { at_ms: 1_700_000_001_000, event: 'block', from: 'active', to: 'waiting' },
    ],
  },
  {
    run_id: '0123456789abcdef01234502',
    attempt: 2,
    state: 'waiting',
    wait: { wait_reason: 'needs_authority: review', wait_owner: 'coordinator', release_event: 'signal_ready', return_point: 'decide' },
    task: { change: 'another-change', leaf: 'irrelevant', source: 'openspec' },
    created_ms: 1_700_000_002_000,
  },
];

const REPORT: TorchoGraphReport = {
  change: CHANGE_ID,
  repo_id: 'repo-1',
  evaluated_ms: 12,
  leaves: [
    { id: LEAF_TODO, title: 'Serve the task graph', state: 'DOING', readiness: 'running', startable: false, run: RUNS[0]!.run_id, run_state: 'active', admission: 'admitted' },
    {
      id: LEAF_FREE,
      title: 'Independent leaf',
      state: 'TODO',
      readiness: 'blocked',
      startable: false,
      admission: 'resource_conflict',
      reason: 'shared-cargo held',
      conflicts: [{ candidate: LEAF_TODO, holder: RUNS[0]!.run_id, wait: 'torcho wait 0123456789abcdef01234501' }],
    },
  ],
  counts: { leaves: 2, startable: 0, ready: 0, admitted: 1, held: 1, blocked: 1, running: 1, parked: 0 },
};

beforeAll(async () => {
  scratch = await mkdtemp(path.join(os.tmpdir(), 'ltg-bridge-torcho-'));
  repoRoot = path.join(scratch, 'repo');
  await cp(FIXTURE_REPO, repoRoot, { recursive: true });
  stateFile = path.join(scratch, 'torcho-state.json');
  await writeFile(stateFile, JSON.stringify({ runs: RUNS, report: REPORT }));
}, 30_000);

afterAll(async () => {
  await rm(scratch, { recursive: true, force: true });
});

type Mode = 'ok' | 'fail' | 'garbage';

function envFor(mode: Mode) {
  return {
    FAKE_TORCHO_MODE: mode,
    FAKE_TORCHO_STATE: stateFile,
    FAKE_TORCHO_NODE: process.execPath,
    FAKE_TORCHO_SCRIPT: path.join(HERE, 'fixtures', 'fake-torcho.mjs'),
  };
}

function pollOptions(mode: Mode) {
  return { repoRoot, changeId: CHANGE_ID, env: { ...envFor(mode), TORCHO_BIN: FAKE_TORCHO } };
}

function serverOptions(mode: Mode) {
  return { repoRoot, changeIds: [CHANGE_ID], pollMs: 150, torchoBin: FAKE_TORCHO, env: envFor(mode) };
}

describe('pollTorcho', () => {
  it('runs torcho ls and torcho graph read-only and returns both answers', async () => {
    const poll = await pollTorcho(pollOptions('ok'));
    expect(poll.reportError).toBeNull();
    expect(poll.runs.map((run) => run.run_id)).toEqual([RUNS[0]!.run_id, RUNS[1]!.run_id]);
    expect(poll.report?.leaves?.map((leaf) => leaf.id)).toEqual([LEAF_TODO, LEAF_FREE]);
  });

  it('reports a failing torcho as reportError without throwing', async () => {
    const poll = await pollTorcho(pollOptions('fail'));
    expect(poll.report).toBeNull();
    expect(poll.reportError).toMatch(/failed/);
    expect(poll.runs).toEqual([]);
  });

  it('reports non-JSON output as reportError', async () => {
    const poll = await pollTorcho(pollOptions('garbage'));
    expect(poll.reportError).toMatch(/non-JSON/);
  });
});

describe('joinTorchoFacts', () => {
  it('joins the latest run of each leaf as coreNode, keeps other changes out, and derives admission and conflicts from the report', async () => {
    const poll = await pollTorcho(pollOptions('ok'));
    const snapshot = await readBaseSnapshot({ repoRoot, changeId: CHANGE_ID });
    const joined = joinTorchoFacts(snapshot, poll);
    const byId = new Map(joined.nodes.map((node) => [node.id, node]));
    expect(byId.get(LEAF_TODO)!.coreNode).toMatchObject({
      node_uuid: RUNS[0]!.run_id,
      state: 'active',
      attempt: 1,
      terminal: 't7',
      roleKind: 'worker',
      workRole: 'worker',
    });
    expect(byId.get(LEAF_TODO)!.coreNode!.history!.map((edge) => [edge.event, edge.from, edge.to])).toEqual([
      ['activate', 'ready', 'active'],
      ['block', 'active', 'waiting'],
    ]);
    expect(byId.get(LEAF_TODO)!.admission).toMatchObject({ blocked: false });
    expect(byId.get(LEAF_FREE)!.coreNode).toBeNull();
    expect(byId.get(LEAF_FREE)!.admission).toMatchObject({
      blocked: true,
      kind: 'resource_conflict',
      detail: 'shared-cargo held',
      holders: [RUNS[0]!.run_id],
    });
    expect(byId.get(LEAF_DONE)!.coreNode).toBeNull();
    expect(joined.nodes.some((node) => node.id === 'irrelevant')).toBe(false);
    expect(joined.conflicts).toEqual([
      expect.objectContaining({ from: LEAF_TODO, to: LEAF_FREE, kind: 'write', holders: [RUNS[0]!.run_id] }),
    ]);
    expect(joined.events.map((event) => [event.node, event.kind, event.actor])).toEqual([
      [LEAF_TODO, 'activate', RUNS[0]!.run_id],
      [LEAF_TODO, 'block', RUNS[0]!.run_id],
    ]);
  });
});

describe('bridge with torcho facts', () => {
  it('serves runtime facts on the snapshot and keeps health ok', async () => {
    const bridge = await startBridgeServer(serverOptions('ok'));
    try {
      await bridge.stores.get(CHANGE_ID)!.refresh();
      const revision = bridge.stores.get(CHANGE_ID)!.state.snapshot.stateRevision;
      expect(revision).toBeGreaterThan(0);
      const snapshot = (await (await fetch(`${bridge.url}/api/graph/v1/changes/${CHANGE_ID}/snapshot`)).json()) as {
        events: unknown[];
        conflicts: unknown[];
        nodes: Array<{ id: string; coreNode: { state: string } | null }>;
      };
      expect(snapshot.nodes.find((node) => node.id === LEAF_TODO)?.coreNode?.state).toBe('active');
      expect(snapshot.events).toHaveLength(2);
      expect(snapshot.conflicts).toHaveLength(1);
      const health = (await (await fetch(`${bridge.url}/healthz`)).json()) as { ok: boolean; torchoError: string | null };
      expect(health).toEqual({ ok: true, changes: [CHANGE_ID], torchoError: null });
    } finally {
      await bridge.close();
    }
  });

  it('surfaces a torcho failure as torchoError while still serving the task document', async () => {
    const bridge = await startBridgeServer(serverOptions('fail'));
    try {
      const state = await bridge.stores.get(CHANGE_ID)!.refresh();
      expect(state.torchoError).toMatch(/failed/);
      const snapshot = (await (await fetch(`${bridge.url}/api/graph/v1/changes/${CHANGE_ID}/snapshot`)).json()) as {
        nodes: Array<{ id: string; coreNode: unknown }>;
      };
      expect(snapshot.nodes.length).toBe(6);
      expect(snapshot.nodes.every((node) => node.coreNode === null)).toBe(true);
      const health = (await (await fetch(`${bridge.url}/healthz`)).json()) as { ok: boolean; torchoError: string | null };
      expect(health.ok).toBe(true);
      expect(health.torchoError).toMatch(/failed/);
    } finally {
      await bridge.close();
    }
  });
});
