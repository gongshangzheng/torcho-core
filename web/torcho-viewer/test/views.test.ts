import assert from 'node:assert/strict';
import { cp, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import type { Overlay } from '../src/overlay.ts';
import { API_PREFIX, matchRoute, startHost, type Host, type HostOptions } from '../src/server.ts';
import type { Snapshot } from '../src/snapshotSource.ts';
import type { ChangeFsms, ChangeSpecs, GlobalFsms, GlobalSpecs } from '../src/views.ts';

const FIXTURE = fileURLToPath(new URL('./fixture', import.meta.url));
const CHANGE = 'demo';
const LEAF_A = '22222222-2222-4222-8222-222222222222';

async function withHost(options: Partial<HostOptions>, run: (host: Host, root: string) => Promise<void>): Promise<void> {
  const scratch = await mkdtemp(path.join(os.tmpdir(), 'torcho-views-'));
  const dist = path.join(scratch, 'dist');
  const root = path.join(scratch, 'fixture');
  await cp(FIXTURE, root, { recursive: true });
  await mkdir(dist);
  await writeFile(path.join(dist, 'index.html'), '<!doctype html><title>viewer</title>');
  const host = await startHost({ cwd: root, changeIds: [CHANGE], distDir: dist, ...options });
  try {
    await run(host, root);
  } finally {
    await host.close();
    await rm(scratch, { recursive: true, force: true });
  }
}

type SseRecord = { id: number; event: string; data: unknown };

function parseSseBlock(block: string): SseRecord | undefined {
  let id = 0;
  let event = 'message';
  const data: string[] = [];
  for (const line of block.split('\n')) {
    if (line.startsWith(':')) continue;
    const colon = line.indexOf(':');
    const field = colon === -1 ? line : line.slice(0, colon);
    const value = colon === -1 ? '' : line.slice(colon + 1).replace(/^ /, '');
    if (field === 'id') id = Number(value);
    else if (field === 'event') event = value;
    else if (field === 'data') data.push(value);
  }
  if (data.length === 0) return undefined;
  return { id, event, data: JSON.parse(data.join('\n')) as unknown };
}

function openSse(response: Response) {
  const reader = response.body!.getReader();
  const decoder = new TextDecoder();
  let buffer = '';
  let cursor = 0;
  let closed = false;
  const events: SseRecord[] = [];
  const waiters = new Set<() => void>();
  const pump = (async () => {
    try {
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        buffer += decoder.decode(value, { stream: true });
        let boundary: number;
        while ((boundary = buffer.indexOf('\n\n')) !== -1) {
          const block = buffer.slice(0, boundary);
          buffer = buffer.slice(boundary + 2);
          const event = parseSseBlock(block);
          if (event) {
            events.push(event);
            for (const wake of [...waiters]) wake();
          }
        }
      }
    } finally {
      closed = true;
      for (const wake of [...waiters]) wake();
    }
  })();
  const next = async (name: string, predicate: (data: unknown) => boolean = () => true, timeoutMs = 15_000): Promise<SseRecord> => {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      while (cursor < events.length) {
        const event = events[cursor]!;
        cursor += 1;
        if (event.event === name && predicate(event.data)) return event;
      }
      if (closed) throw new Error(`SSE stream closed before ${name}`);
      const remaining = deadline - Date.now();
      if (remaining <= 0) throw new Error(`timed out waiting for SSE ${name}`);
      await new Promise<void>((resolve) => {
        let wake: () => void;
        const timer = setTimeout(() => {
          waiters.delete(wake);
          resolve();
        }, remaining);
        wake = () => {
          clearTimeout(timer);
          waiters.delete(wake);
          resolve();
        };
        waiters.add(wake);
      });
    }
  };
  return {
    next,
    async close(): Promise<void> {
      await reader.cancel();
      await pump.catch(() => {});
    },
  };
}

test('matchRoute exposes global and change views while excluded graph endpoints stay absent', () => {
  assert.deepEqual(matchRoute('GET', `${API_PREFIX}/global/specs`), { kind: 'global_specs' });
  assert.deepEqual(matchRoute('GET', `${API_PREFIX}/global/fsms`), { kind: 'global_fsms' });
  assert.deepEqual(matchRoute('GET', `${API_PREFIX}/global/events`), { kind: 'global_events' });
  assert.deepEqual(matchRoute('GET', `${API_PREFIX}/changes/${CHANGE}/specs`), { kind: 'specs', changeId: CHANGE });
  assert.deepEqual(matchRoute('GET', `${API_PREFIX}/changes/${CHANGE}/fsms`), { kind: 'fsms', changeId: CHANGE });
  assert.deepEqual(matchRoute('GET', `${API_PREFIX}/roles`), { kind: 'roles' });
  assert.deepEqual(matchRoute('GET', `${API_PREFIX}/roles/planner`), { kind: 'role', role: 'planner' });
  assert.deepEqual(matchRoute('PUT', `${API_PREFIX}/roles/planner`), { kind: 'role', role: 'planner' });
  assert.equal(matchRoute('PUT', `${API_PREFIX}/changes`).kind, 'method_not_allowed');
  for (const excluded of ['batches', 'batch-records', 'permission-grants', 'grants']) {
    assert.equal(matchRoute('GET', `${API_PREFIX}/${excluded}`).kind, 'not_found', excluded);
    assert.equal(matchRoute('GET', `${API_PREFIX}/changes/${CHANGE}/${excluded}`).kind, 'not_found', excluded);
  }
  assert.equal(matchRoute('GET', `${API_PREFIX}/roles/../escape`).kind, 'not_found');
});

test('global and change spec and FSM views keep baseline and delta facts separate', { timeout: 60_000 }, async () => {
  await withHost({}, async (host) => {
    const globalSpecs = (await (await fetch(`${host.url}${API_PREFIX}/global/specs`)).json()) as GlobalSpecs;
    assert.equal(globalSpecs.scope, 'global');
    assert.deepEqual(globalSpecs.specs.map((spec) => spec.id), ['demo/baseline']);
    assert.equal(globalSpecs.specs[0].requirements[0].name, 'baseline renders');
    assert.match(globalSpecs.specs[0].requirements[0].scenarios[0].raw, /global spec view loads/);

    const changeSpecs = (await (await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/specs`)).json()) as ChangeSpecs;
    assert.equal(changeSpecs.scope, 'change');
    assert.equal(changeSpecs.change, CHANGE);
    assert.deepEqual(changeSpecs.specs.map((spec) => spec.capability), ['demo']);
    assert.deepEqual(changeSpecs.specs[0].deltaOperations.map((operation) => [operation.operation, operation.name]), [['ADDED', 'demo renders']]);
    assert.equal(JSON.stringify(changeSpecs).includes('baseline renders'), false);

    const globalFsms = (await (await fetch(`${host.url}${API_PREFIX}/global/fsms`)).json()) as GlobalFsms;
    assert.deepEqual(globalFsms.fsms.map((fsm) => fsm.id), ['sample']);
    assert.deepEqual(globalFsms.fsms[0].nodes.map((node) => node.id), ['S_Idle', 'S_Running', 'S_Done']);
    assert.equal(globalFsms.fsms[0].edges.length, 4);

    const changeFsms = (await (await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/fsms`)).json()) as ChangeFsms;
    assert.equal(changeFsms.change, CHANGE);
    assert.deepEqual(changeFsms.fsms.map((fsm: { id: string }) => fsm.id), ['demo-flow']);
    assert.equal(JSON.stringify(changeFsms).includes('S_Idle'), false);
  });
});

test('the change list discovers every planning change and every discovered change serves its snapshot', { timeout: 60_000 }, async () => {
  const scratch = await mkdtemp(path.join(os.tmpdir(), 'torcho-changes-'));
  const root = path.join(scratch, 'fixture');
  await cp(FIXTURE, root, { recursive: true });
  await cp(path.join(root, '.torcho/tspec/changes/demo'), path.join(root, '.torcho/tspec/changes/second'), { recursive: true });
  await writeFile(path.join(root, '.torcho/tspec/changes/second/.tspec.yaml'), 'schema: spec-driven-org\nid: e2f8f0aa-3c9c-4e2a-9d0d-6a8f9b2c7e11\nslug: second\nstate: active\ncreated: 2026-01-01\n');
  const host = await startHost({ cwd: root, changeIds: [CHANGE] });
  try {
    const changes = (await (await fetch(`${host.url}${API_PREFIX}/changes`)).json()) as { changes: string[]; entries: Array<{ id: string; title: string }> };
    assert.deepEqual(changes.changes, ['demo', 'second']);
    assert.deepEqual(changes.entries.map((entry) => entry.id), ['demo', 'second']);
    const second = (await (await fetch(`${host.url}${API_PREFIX}/changes/second/snapshot`)).json()) as Snapshot;
    assert.equal(second.change.id, 'second');
    assert.equal(host.states.has('second'), true);
  } finally {
    await host.close();
    await rm(scratch, { recursive: true, force: true });
  }
});

test('runtime overlay carries typed entities and refuses invalid command outcomes', { timeout: 60_000 }, async () => {
  await withHost({ overlayFile: 'overlay.json' }, async (host, root) => {
    const snapshot = (await (await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/snapshot`)).json()) as Snapshot;
    const base: Overlay = {
      schemaVersion: 1,
      change: snapshot.change,
      baseRevision: snapshot.revision,
      producedAt: '2026-01-01T00:00:00.000Z',
      nodes: {
        [LEAF_A]: {
          state: 'active',
          attempt: 2,
          node_uuid: 'node-1',
          acceptance_gate: 'pnpm test',
          deterministic_receipt: 'tests passed',
          command: { outcome: 'success', exit_code: 0, observed_at: '2026-01-01T00:00:05.000Z', duration_ms: 1200 },
          decision_tree: { tree_id: 'tree-1', node_uuid: LEAF_A, current_question: 'Ship it?', chosen_path: ['approve'], deadline: '2026-01-02T00:00:00.000Z', leaf_action: 'apply' },
        },
      },
      agents: [{ agent_uuid: 'agent-1', handle: 'worker', display_name: 'Worker One', state: 'active', parent_agent_uuid: 'agent-parent', worktree_uuid: 'worktree-1' }],
      worktrees: [{ worktree_uuid: 'worktree-1', repo_id: 'repo-1', branch: 'feature/viewer', active_agents: ['agent-1'], retention_intents: [{ agent_uuid: 'agent-1', worktree_uuid: 'worktree-1' }], preflight: { gates: [] } }],
      groups: [{ group_uuid: 'group-1', mode: 'best_of_n', state: 'active', owner_agent_uuid: 'agent-1', member_agent_uuids: ['agent-1'], acceptance_gate: 'pnpm test' }],
      decisionTrees: [{ tree_id: 'tree-1', node_uuid: LEAF_A, current_question: 'Ship it?', chosen_path: ['approve'], deadline: '2026-01-02T00:00:00.000Z', leaf_action: 'apply' }],
      terminals: [{ terminal_id: 'terminal-1', machine_name: 'localhost', alive: true, pid: 4321, exit_code: null, signal: null, reason: 'running', osc7501: 'active' }],
      machines: [{ machine_name: 'localhost', summary: 'local machine' }],
    };
    const overlayFile = path.join(root, 'overlay.json');
    await writeFile(overlayFile, JSON.stringify(base));
    const served = await (await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/overlay`)).json();
    assert.deepEqual(served, base);

    await writeFile(overlayFile, JSON.stringify({ ...base, nodes: { [LEAF_A]: { ...base.nodes[LEAF_A], command: { outcome: 'winner', exit_code: 0, observed_at: 'now' } } } }));
    const badOutcome = await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/overlay`);
    assert.equal(badOutcome.status, 422);
    assert.match(((await badOutcome.json()) as { error: { message: string } }).error.message, /outcome winner/);

    await writeFile(overlayFile, JSON.stringify({ ...base, nodes: { [LEAF_A]: { ...base.nodes[LEAF_A], command: { outcome: 'timeout', exit_code: 0, observed_at: 'now' } } } }));
    const fakeExit = await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/overlay`);
    assert.equal(fakeExit.status, 422);
    assert.match(((await fakeExit.json()) as { error: { message: string } }).error.message, /timeout must not carry an exit_code/);

    await writeFile(overlayFile, JSON.stringify({ ...base, nodes: { [LEAF_A]: { state: 'active', outcome: 'cancelled', exit_code: 0, observed_at: 'now' } } }));
    const flatFakeExit = await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/overlay`);
    assert.equal(flatFakeExit.status, 422);
    assert.match(((await flatFakeExit.json()) as { error: { message: string } }).error.message, /cancelled must not carry an exit_code/);

    await writeFile(overlayFile, JSON.stringify({ ...base, agents: [{ handle: 'missing-id' }] }));
    assert.equal((await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/overlay`)).status, 422);
  });
});

test('global and change SSE streams refresh spec and FSM documents', { timeout: 60_000 }, async () => {
  await withHost({}, async (host, root) => {
    const global = openSse(await fetch(`${host.url}${API_PREFIX}/global/events`));
    const change = openSse(await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/events`));
    try {
      const initialSpecs = await global.next('specs');
      const initialFsms = await global.next('fsms');
      assert.equal(initialSpecs.id, 1);
      assert.equal(initialFsms.id, 2);
      await change.next('snapshot');

      const globalSpecFile = path.join(root, '.torcho/tspec/specs/demo/baseline/spec.org');
      const specText = await readFile(globalSpecFile, 'utf8');
      await writeFile(globalSpecFile, `${specText}\n** Requirement: baseline refreshes\nThe refreshed baseline SHALL appear.\n\n*** Scenario: refresh\n- *WHEN* the watcher fires\n- *THEN* a specs event arrives\n`);
      const refreshedSpecs = await global.next('specs', (data) => JSON.stringify(data).includes('baseline refreshes'));
      assert.equal(refreshedSpecs.id, 3);

      const globalFsmFile = path.join(root, '.torcho/tspec/fsms/sample.mmd');
      const fsmText = await readFile(globalFsmFile, 'utf8');
      await writeFile(globalFsmFile, `${fsmText}\n    S_Done --> S_Idle : restart\n`);
      const refreshedFsms = await global.next('fsms', (data) => (data as { fsms: Array<{ edges: unknown[] }> }).fsms[0]!.edges.length === 5);
      assert.ok(refreshedFsms.id > refreshedSpecs.id);

      const changeSpecFile = path.join(root, '.torcho/tspec/changes/demo/specs/demo/spec.org');
      const deltaText = await readFile(changeSpecFile, 'utf8');
      await writeFile(changeSpecFile, `${deltaText}\n** Requirement: demo reloads\nThe demo SHALL reload.\n\n*** Scenario: reload\n- *WHEN* the spec changes\n- *THEN* the delta view refreshes\n`);
      const changeSpecs = await change.next('specs', (data) => JSON.stringify(data).includes('demo reloads'));
      assert.equal((changeSpecs.data as { scope: string }).scope, 'change');
    } finally {
      await global.close();
      await change.close();
    }
  });
});
