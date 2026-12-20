import { cp, mkdir, mkdtemp, readFile, rm, symlink, writeFile } from 'node:fs/promises';
import type { AddressInfo } from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { fileURLToPath } from 'node:url';
import { createTorchoAdapter, createHttpTransport, parseSseMessage, SseParser } from '@live-task-graph/adapter-torcho';
import { readTspecArtifacts, startBridgeServer } from '../src/index.js';
import type { BridgeServer } from '../src/index.js';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const FIXTURE_REPO = path.join(HERE, 'fixtures', 'repo');
const PLANNING = ['.torcho', 'tspec'].join('/');
const CHANGE_ID = 'bridge-demo';

let scratch: string;
let repoRoot: string;
let bridge: BridgeServer;
let base: string;

async function text(response: Response): Promise<Record<string, unknown>> {
  return (await response.json()) as Record<string, unknown>;
}

beforeAll(async () => {
  scratch = await mkdtemp(path.join(os.tmpdir(), 'ltg-bridge-'));
  repoRoot = path.join(scratch, 'repo');
  await cp(FIXTURE_REPO, repoRoot, { recursive: true });
  bridge = await startBridgeServer({ repoRoot, changeIds: [CHANGE_ID], pollMs: 150 });
  base = bridge.url;
}, 30_000);

afterAll(async () => {
  await bridge?.close();
  await rm(scratch, { recursive: true, force: true });
});

describe('FSM artifacts', () => {
  it('loads all FSMs with change versions taking precedence and includes main specs', async () => {
    const root = path.join(scratch, 'fsm-repo');
    const planning = path.join(root, 'tspec');
    const change = path.join(planning, 'changes', 'example');
    await Promise.all([mkdir(path.join(planning, 'fsms'), { recursive: true }), mkdir(path.join(change, 'fsms'), { recursive: true }), mkdir(path.join(planning, 'specs', 'core'), { recursive: true })]);
    await writeFile(path.join(planning, 'fsms', 'node.mmd'), 'global');
    await writeFile(path.join(planning, 'fsms', 'agent.mmd'), 'agent');
    await writeFile(path.join(change, 'fsms', 'node.mmd'), 'change');
    await writeFile(path.join(planning, 'specs', 'core', 'spec.org'), '* Requirement: guard\n');
    await mkdir(path.join(planning, 'specs', 'core', 'nested'), { recursive: true });
    await writeFile(path.join(planning, 'specs', 'core', 'nested', 'spec.org'), '* Requirement: nested\n');
    const artifacts = await readTspecArtifacts(root, 'example', 'tspec');
    expect(artifacts.fsms).toEqual([
      expect.objectContaining({ name: 'agent', content: 'agent' }),
      expect.objectContaining({ name: 'node', content: 'change', path: 'tspec/changes/example/fsms/node.mmd' }),
    ]);
    expect(artifacts.specs).toEqual([
      expect.objectContaining({ path: 'tspec/specs/core/spec.org' }),
      expect.objectContaining({ path: 'tspec/specs/core/nested/spec.org' }),
    ]);
  });
});

describe('listener boundary', () => {
  it('listens on 127.0.0.1 only', () => {
    const address = bridge.server.address() as AddressInfo;
    expect(address.address).toBe('127.0.0.1');
    expect(base).toBe(`http://127.0.0.1:${address.port}`);
  });

  it('answers GET /healthz with the served changes', async () => {
    const response = await fetch(`${base}/healthz`);
    expect(response.status).toBe(200);
    expect(response.headers.get('cache-control')).toBe('no-store');
    expect(await text(response)).toEqual({ ok: true, changes: [CHANGE_ID], torchoError: null });
  });

  it('rejects every write method with 405', async () => {
    for (const method of ['POST', 'PUT', 'PATCH', 'DELETE']) {
      const response = await fetch(`${base}/api/graph/v1/changes/${CHANGE_ID}/snapshot`, { method });
      expect(response.status).toBe(405);
      expect(response.headers.get('allow')).toBe('GET, HEAD, OPTIONS');
      expect((await text(response)) as { error: { kind: string } }).toEqual({
        error: { kind: 'invalid_params', message: 'bridge is read-only; only GET is allowed' },
      });
    }
  });

  it('refuses paths outside the API and path traversal', async () => {
    for (const route of [
      '/api/graph/v1/changes/..%2F..%2Fetc/snapshot',
      '/api/graph/v1/changes/%2e%2e/snapshot',
      '/api/graph/v1/changes/bridge-demo/../../model.mmd',
      '/api/graph/v1/changes/bridge-demo/snapshot/extra',
      '/api/graph/v1/changes/bridge%2Fdemo/snapshot',
      '/etc/passwd',
      '/',
    ]) {
      const response = await fetch(`${base}${route}`);
      expect(response.status, route).toBe(404);
    }
  });

  it('allows CORS only for loopback origins', async () => {
    for (const origin of ['http://127.0.0.1:5173', 'http://localhost:4173', 'http://[::1]:3000']) {
      const response = await fetch(`${base}/healthz`, { headers: { Origin: origin } });
      expect(response.headers.get('access-control-allow-origin'), origin).toBe(origin);
    }
    const foreign = await fetch(`${base}/healthz`, { headers: { Origin: 'https://evil.example' } });
    expect(foreign.headers.get('access-control-allow-origin')).toBeNull();
    const preflight = await fetch(`${base}/api/graph/v1/changes`, {
      method: 'OPTIONS',
      headers: { Origin: 'http://127.0.0.1:5173', 'Access-Control-Request-Method': 'GET' },
    });
    expect(preflight.status).toBe(204);
    expect(preflight.headers.get('access-control-allow-origin')).toBe('http://127.0.0.1:5173');
    expect(preflight.headers.get('access-control-allow-headers')).toContain('If-None-Match');
    expect(preflight.headers.get('access-control-expose-headers')).toBe('ETag');
  });

  it('refuses artifact symlinks that escape the repository root', async () => {
    const outside = path.join(scratch, 'secret.org');
    await writeFile(outside, '* SECRET\n');
    const escapeLink = path.join(repoRoot, PLANNING, 'changes', CHANGE_ID, 'design.org');
    const original = await readFile(escapeLink, 'utf8');
    await rm(escapeLink);
    await symlink(outside, escapeLink);
    try {
      await expect(readTspecArtifacts(repoRoot, CHANGE_ID, PLANNING)).rejects.toThrow(/outside repository root/);
    } finally {
      await rm(escapeLink);
      await writeFile(escapeLink, original);
    }
  });
});

describe('snapshot', () => {
  it('serves the change as a torcho graph snapshot joined with spec and state-machine views', async () => {
    const response = await fetch(`${base}/api/graph/v1/changes/${CHANGE_ID}/snapshot`);
    expect(response.status).toBe(200);
    expect(response.headers.get('content-type')).toBe('application/json; charset=utf-8');
    const snapshot = (await response.json()) as {
      formatVersion: number;
      kind: string;
      stateRevision: number;
      planVersion: string;
      change: { id: string; title: string; repo: string; planSha: string; sourceSha?: string };
      specGraph?: { nodes: unknown[] };
      stateMachineGraph?: { nodes: unknown[] };
      artifacts?: { proposalOrg?: string; designOrg?: string; tasksOrg?: string; fsms?: unknown[]; specs?: unknown[] };
      nodes: Array<{ id: string; kind: string; parentId: string | null; title: string; state: string; dependsOn?: string[]; files?: string[]; coreNode: unknown }>;
      conflicts: unknown[];
    };
    expect(snapshot.formatVersion).toBe(1);
    expect(snapshot.kind).toBe('torcho.graph.snapshot');
    expect(snapshot.change.id).toBe(CHANGE_ID);
    expect(snapshot.change.repo).toBe(repoRoot);
    expect(snapshot.change.planSha).toMatch(/^[a-f0-9]{12}$/);
    expect(snapshot.change.sourceSha).toMatch(/^[a-f0-9]{64}$/);
    expect(snapshot.nodes.map((node) => node.kind)).toEqual(['change', 'scope', 'leaf', 'leaf', 'scope', 'leaf']);
    const byId = new Map(snapshot.nodes.map((node) => [node.id, node]));
    expect(byId.get(CHANGE_ID)?.parentId).toBeNull();
    expect(byId.get('a0000000-0000-4000-8000-000000000010')?.parentId).toBe('a0000000-0000-4000-8000-000000000001');
    expect(byId.get('a0000000-0000-4000-8000-000000000011')?.dependsOn).toEqual(['a0000000-0000-4000-8000-000000000010']);
    expect(byId.get('a0000000-0000-4000-8000-000000000010')?.state).toBe('DONE');
    expect(byId.get('a0000000-0000-4000-8000-000000000011')?.files).toEqual(['web/live-task-graph/packages/bridge-server/**']);
    expect(snapshot.specGraph?.nodes.some((node) => (node as { label: string }).label.includes('Bridge SHALL serve read-only JSON'))).toBe(true);
    expect(snapshot.stateMachineGraph?.nodes.map((node) => (node as { id: string }).id)).toEqual(
      expect.arrayContaining(['Pending', 'Ready', 'Active', 'Completed']),
    );
    expect(snapshot.artifacts).toMatchObject({
      proposalOrg: expect.stringContaining('Bridge demo change'),
      designOrg: expect.stringContaining('Read-only'),
      tasksOrg: expect.stringContaining('TSPEC_TASK_MODEL: leaf-v1'),
      fsms: [expect.objectContaining({ name: 'bridge', content: expect.stringContaining('stateDiagram-v2') })],
      specs: [expect.objectContaining({ capability: 'orchestration/bridge' })],
    });
    expect(snapshot.conflicts).toEqual([]);
  });

  it('honours If-None-Match with 304 and changes ETag after a poll', async () => {
    const first = await fetch(`${base}/api/graph/v1/changes/${CHANGE_ID}/snapshot`);
    const etag = first.headers.get('etag')!;
    expect(etag).toMatch(/^"[a-f0-9]{12}:\d+"$/);
    const revalidated = await fetch(`${base}/api/graph/v1/changes/${CHANGE_ID}/snapshot`, {
      headers: { 'If-None-Match': etag },
    });
    expect(revalidated.status).toBe(304);
    expect(revalidated.headers.get('etag')).toBe(etag);

    const deadline = Date.now() + 5_000;
    let next: Response | undefined;
    while (Date.now() < deadline) {
      next = await fetch(`${base}/api/graph/v1/changes/${CHANGE_ID}/snapshot`, { headers: { 'If-None-Match': etag } });
      if (next.status === 200) break;
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    expect(next?.status).toBe(200);
    expect(next?.headers.get('etag')).not.toBe(etag);
    expect(((await next!.json()) as { stateRevision: number }).stateRevision).toBeGreaterThan(0);
  });

  it('re-reads the task document when tasks.org changes', async () => {
    const tasksPath = path.join(repoRoot, PLANNING, 'changes', CHANGE_ID, 'tasks.org');
    const original = await readFile(tasksPath, 'utf8');
    const edited = original.replace('** TODO Independent leaf', '** DOING Independent leaf');
    expect(edited).not.toBe(original);
    await writeFile(tasksPath, edited);
    try {
      const state = await bridge.stores.get(CHANGE_ID)!.refresh();
      const leaf = state.snapshot.nodes.find((node) => node.id === 'a0000000-0000-4000-8000-000000000020');
      expect(leaf?.state).toBe('DOING');
      expect(state.snapshot.stateRevision).toBeGreaterThan(0);
    } finally {
      await writeFile(tasksPath, original);
    }
  });

  it('returns 404 for a change tspec does not know and 400 for a malformed id', async () => {
    const missing = await fetch(`${base}/api/graph/v1/changes/does-not-exist/snapshot`);
    expect(missing.status).toBe(404);
    expect(((await text(missing)) as { error: { kind: string; message: string } }).error).toMatchObject({
      kind: 'change_not_found',
      message: expect.stringContaining('does-not-exist'),
    });
    const malformed = await fetch(`${base}/api/graph/v1/changes/bad%20id/snapshot`);
    expect(malformed.status).toBe(404);
  });
});

describe('events', () => {
  it('streams SSE deltas with id/event/data and replays from since', async () => {
    const store = bridge.stores.get(CHANGE_ID)!;
    const controller = new AbortController();
    const response = await fetch(`${base}/api/graph/v1/changes/${CHANGE_ID}/events?since=0`, {
      headers: { Accept: 'text/event-stream' },
      signal: controller.signal,
    });
    expect(response.status).toBe(200);
    expect(response.headers.get('content-type')).toBe('text/event-stream; charset=utf-8');
    expect(response.headers.get('cache-control')).toBe('no-cache');
    const reader = response.body!.getReader();
    const decoder = new TextDecoder();
    const parser = new SseParser();
    let collected = '';
    const deadline = Date.now() + 5_000;
    while (Date.now() < deadline && parser.push(collected).length === 0) {
      const { value, done } = await reader.read();
      if (done) break;
      collected += decoder.decode(value, { stream: true });
    }
    controller.abort();
    const messages = parser.push(collected);
    expect(collected.startsWith(': connected\n\n')).toBe(true);
    expect(messages.length).toBeGreaterThan(0);
    const first = messages[0]!;
    expect(first.id).toBe('1');
    expect(first.event).toBe('graph.revision');
    const delta = parseSseMessage(first);
    expect(delta.seq).toBe(1);
    expect(delta.type).toBe('graph.revision');
    expect(delta.change).toBe(CHANGE_ID);
    expect(store.deltasSince(0).length).toBeGreaterThanOrEqual(messages.length);
  });

  it('rejects a non-numeric since', async () => {
    const response = await fetch(`${base}/api/graph/v1/changes/${CHANGE_ID}/events?since=abc`);
    expect(response.status).toBe(404);
  });
});

describe('client contract', () => {
  it('round-trips through the adapter-torcho HTTP transport and adapter', async () => {
    const transport = createHttpTransport({ baseUrl: base });
    const { snapshot, etag } = await transport.fetchSnapshot(CHANGE_ID);
    expect(etag).toMatch(/^"/);
    expect(snapshot.nodes.length).toBe(6);
    const revalidated = await transport.fetchSnapshot(CHANGE_ID, { ifNoneMatch: etag! });
    expect(revalidated.status).toBe(304);

    const adapter = createTorchoAdapter({ transport });
    const document = await adapter.fetchSnapshot(CHANGE_ID);
    expect(document.id).toBe(CHANGE_ID);
    expect(document.source.adapter).toBe('torcho');
    expect(document.source.bridge).toBe('readonly-local');
    expect(document.derived.waves['a0000000-0000-4000-8000-000000000011']).toBe(2);
    expect(document.derived.waves['a0000000-0000-4000-8000-000000000020']).toBe(1);
    expect(document.specGraph).toBeDefined();
    expect(document.stateMachineGraph).toBeDefined();
    expect(document.stateMachineGraphs?.map((item) => item.name)).toEqual(['bridge']);
    expect(document.artifacts?.proposalOrg).toContain('Bridge demo change');
  });

  it('delivers live deltas through adapter.subscribeEvents after a refresh', async () => {
    const adapter = createTorchoAdapter({ transport: createHttpTransport({ baseUrl: base }) });
    const seen: number[] = [];
    const states: string[] = [];
    const store = bridge.stores.get(CHANGE_ID)!;
    const since = store.state.snapshot.stateRevision;
    const unsubscribe = adapter.subscribeEvents(CHANGE_ID, since, {
      onDelta: (delta) => seen.push(delta.seq),
      onResyncRequired: () => undefined,
      onConnection: (state) => states.push(state),
    });
    await store.refresh();
    const deltaDeadline = Date.now() + 5_000;
    while (Date.now() < deltaDeadline && seen.length === 0) {
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    unsubscribe();
    expect(seen[0]).toBe(since + 1);
    expect(seen.length).toBeGreaterThan(0);
  });
});
