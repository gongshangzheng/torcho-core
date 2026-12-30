import assert from 'node:assert/strict';
import { cp, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import type { AddressInfo } from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { checkOverlay, type Overlay } from '../src/overlay.ts';
import { API_PREFIX, main, matchRoute, refreshSnapshot, startHost, type Host, type HostOptions } from '../src/server.ts';
import { wrapSnapshot, type Snapshot } from '../src/snapshotSource.ts';

const FIXTURE = fileURLToPath(new URL('./fixture', import.meta.url));
const CHANGE = 'demo';
const LEAF_A = '22222222-2222-4222-8222-222222222222';
const LEAF_B = '33333333-3333-4333-8333-333333333333';
const WAVE = '11111111-1111-4111-8111-111111111111';

async function withHost(options: Partial<HostOptions>, run: (host: Host) => Promise<void>): Promise<void> {
  const scratch = await mkdtemp(path.join(os.tmpdir(), 'torcho-viewer-'));
  const dist = path.join(scratch, 'dist');
  await mkdir(dist);
  await writeFile(path.join(dist, 'index.html'), '<!doctype html><title>viewer</title>');
  await writeFile(path.join(dist, 'app.js'), 'console.log("viewer")');
  const host = await startHost({ cwd: FIXTURE, changeIds: [CHANGE], distDir: dist, ...options });
  try {
    await run(host);
  } finally {
    await host.close();
    await rm(scratch, { recursive: true, force: true });
  }
}

async function withCopiedFixture(options: Partial<HostOptions>, run: (host: Host, fixture: string) => Promise<void>): Promise<void> {
  const scratch = await mkdtemp(path.join(os.tmpdir(), 'torcho-viewer-'));
  const fixture = path.join(scratch, 'fixture');
  const dist = path.join(scratch, 'dist');
  await cp(FIXTURE, fixture, { recursive: true });
  await mkdir(dist);
  await writeFile(path.join(dist, 'index.html'), '<!doctype html><title>viewer</title>');
  const host = await startHost({ cwd: fixture, changeIds: [CHANGE], distDir: dist, ...options });
  try {
    await run(host, fixture);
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
  const next = async (name: string, predicate: (data: unknown) => boolean = () => true, timeoutMs = 10_000): Promise<SseRecord> => {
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
    count(name: string): number {
      return events.filter((event) => event.event === name).length;
    },
    async close(): Promise<void> {
      await reader.cancel();
      await pump.catch(() => {});
    },
  };
}

test('wrapSnapshot passes tspec graph facts through without deriving any', () => {
  const snapshot = wrapSnapshot(
    {
      graph: {
        sourceSha256: 'abc',
        nodes: [
          { id: 'wave', title: 'Wave', role: 'parent', files: ['a'] },
          { id: 'leaf', title: 'Leaf', role: 'leaf', parentId: 'wave', state: 'TODO', dependencies: ['x'] },
        ],
        edges: [{ fromTaskId: 'x', toTaskId: 'leaf', kind: 'depends_on', resolved: false }],
      },
    },
    CHANGE,
  );
  assert.deepEqual(snapshot, {
    schemaVersion: 1,
    change: { id: CHANGE, title: 'Wave' },
    revision: 'abc',
    nodes: [
      { id: 'wave', title: 'Wave', kind: 'parent', data: { files: ['a'] } },
      { id: 'leaf', title: 'Leaf', kind: 'leaf', parentId: 'wave', status: 'TODO', data: { dependencies: ['x'] } },
    ],
    edges: [{ id: 'dep-0:x>leaf', from: 'x', to: 'leaf', kind: 'depends_on', data: { resolved: false } }],
  });
  assert.throws(() => wrapSnapshot({ graph: { nodes: 'nope' } }, CHANGE), /no nodes or edges/);
});

test('checkOverlay rejects a foreign change, a foreign revision, and an unknown version', () => {
  const snapshot: Snapshot = { schemaVersion: 1, change: { id: CHANGE, title: 'Demo' }, revision: 'r1', nodes: [], edges: [] };
  const overlay: Overlay = { schemaVersion: 1, change: snapshot.change, baseRevision: 'r1', producedAt: 'now', nodes: { [LEAF_A]: { state: 'active' } } };
  assert.equal(checkOverlay(overlay, snapshot), overlay);
  assert.throws(() => checkOverlay({ ...overlay, baseRevision: 'r0' }, snapshot), /r0 does not match snapshot demo@r1/);
  assert.throws(() => checkOverlay({ ...overlay, change: { id: 'other', title: '' } }, snapshot), /other@r1 does not match/);
  assert.throws(() => checkOverlay({ ...overlay, schemaVersion: 2 }, snapshot), /unsupported overlay schemaVersion: 2/);
});

test('matchRoute is read-only and only knows the documented endpoints', () => {
  assert.equal(API_PREFIX, '/api/viewer/v1');
  assert.equal(matchRoute('POST', '/healthz').kind, 'method_not_allowed');
  assert.equal(matchRoute('OPTIONS', '/healthz').kind, 'health');
  assert.deepEqual(matchRoute('GET', `${API_PREFIX}/changes/demo/events`), { kind: 'events', changeId: 'demo' });
  const removedApiPrefix = ['', 'api', 'graph', 'v1'].join('/');
  for (const route of [`${API_PREFIX}/changes`, `${API_PREFIX}/changes/../etc/snapshot`, `${API_PREFIX}/changes/a/b/snapshot`, `${removedApiPrefix}/changes/demo/snapshot`]) {
    assert.equal(matchRoute('GET', route).kind, route.endsWith('changes') ? 'changes' : 'not_found', route);
  }
  assert.equal(matchRoute('GET', '/').kind, 'static');
});

test('the host serves the tspec snapshot, SSE refreshes, static dist, and loopback-only CORS', { timeout: 60_000 }, async () => {
  await withHost({}, async (host) => {
    const health = await (await fetch(`${host.url}/healthz`, { headers: { Origin: 'http://127.0.0.1:5173' } })).json();
    assert.deepEqual(health, { ok: true, changes: [CHANGE], dist: true, overlay: false });
    const snapshotResponse = await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/snapshot`);
    const snapshot = (await snapshotResponse.json()) as Snapshot;
    assert.equal(snapshot.schemaVersion, 1);
    assert.equal(snapshot.change.id, CHANGE);
    assert.match(snapshot.revision, /^[0-9a-f]{64}$/);
    assert.deepEqual(snapshot.nodes.map((node) => node.kind), ['parent', 'leaf', 'leaf']);
    assert.deepEqual(snapshot.edges, [
      {
        id: `dep-0:${LEAF_B}>${LEAF_A}`,
        from: LEAF_B,
        to: LEAF_A,
        kind: 'depends_on',
        data: { resolved: true, declaration: LEAF_A, fromRole: 'leaf', toRole: 'leaf' },
      },
      {
        id: `dep-1:${LEAF_A}>${WAVE}`,
        from: LEAF_A,
        to: WAVE,
        kind: 'parent',
        data: { resolved: true, fromRole: 'leaf', toRole: 'parent' },
      },
      {
        id: `dep-2:${LEAF_B}>${WAVE}`,
        from: LEAF_B,
        to: WAVE,
        kind: 'parent',
        data: { resolved: true, fromRole: 'leaf', toRole: 'parent' },
      },
    ]);
    assert.equal(snapshotResponse.headers.get('etag'), `"${snapshot.revision}"`);

    const events = await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/events`);
    const reader = events.body!.getReader();
    const decoder = new TextDecoder();
    let stream = '';
    const read = async (): Promise<string> => decoder.decode((await reader.read()).value, { stream: true });
    while (!stream.includes('event: snapshot')) stream += await read();
    assert.match(stream, /^: connected\n\nid: 1\nevent: snapshot\ndata: \{"schemaVersion":1/);
    await refreshSnapshot(host.states, { cwd: FIXTURE, changeIds: [CHANGE] }, CHANGE);
    while ((stream.match(/event: snapshot/g) ?? []).length < 2) stream += await read();
    assert.match(stream, /id: 2\nevent: snapshot\n/);
    await reader.cancel();

    const page = await fetch(`${host.url}/`);
    assert.equal(page.headers.get('content-type'), 'text/html; charset=utf-8');
    assert.match(await page.text(), /<title>viewer<\/title>/);
    assert.equal((await fetch(`${host.url}/app.js`)).headers.get('content-type'), 'text/javascript; charset=utf-8');
    assert.equal((await fetch(`${host.url}/../package.json`)).status, 404);
    assert.equal((await fetch(`${host.url}/missing.js`)).status, 404);
    assert.equal((await fetch(`${host.url}${['', 'api', 'graph', 'v1'].join('/')}/changes/demo/snapshot`)).status, 404);
    assert.equal((await fetch(`${host.url}/healthz`, { headers: { Origin: 'https://evil.example' } })).headers.get('access-control-allow-origin'), null);
    const write = await fetch(`${host.url}/healthz`, { method: 'POST' });
    assert.equal(write.status, 405);
    assert.equal((await fetch(`${host.url}${API_PREFIX}/changes/unknown/snapshot`)).status, 404);
  });
});

test('the CLI refuses unknown flags and a non-integer port before binding', async () => {
  await assert.rejects(main(['--cwd', FIXTURE, '--change', CHANGE, '--bogus'], () => undefined), /Unknown option '--bogus'/);
  await assert.rejects(main(['--cwd', FIXTURE, '--change', CHANGE, '--port', 'abc'], () => undefined), /invalid --port/);
});

test('the package and CLI usage expose the torcho-viewer entry', async () => {
  const manifest = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8')) as { name: string; bin?: Record<string, string> };
  assert.equal(manifest.name, 'torcho-viewer');
  assert.deepEqual(manifest.bin, { 'torcho-viewer': './src/server.ts' });
  const usage: string[] = [];
  await assert.rejects(main(['--help'], (line) => usage.push(line)));
  assert.equal(usage[0], 'usage: torcho-viewer --cwd <repo> --change <id> [--change <id>...] [--dist <dir>] [--overlay <file>] [--port <n>]');
});

test('an overlay file is served as a separate document and a mismatched one is refused', { timeout: 60_000 }, async () => {
  await withHost({ overlayFile: 'overlay.json' }, async (host) => {
    assert.equal((await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/overlay`)).status, 500);
    const snapshot = (await (await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/snapshot`)).json()) as { revision: string };
    const overlayFile = path.join(FIXTURE, 'overlay.json');
    const overlay = { schemaVersion: 1, change: { id: CHANGE, title: 'Demo' }, baseRevision: snapshot.revision, producedAt: '2026-01-01T00:00:00.000Z', nodes: { [LEAF_A]: { state: 'active', assignment: 'worker-1' } } };
    await writeFile(overlayFile, JSON.stringify(overlay));
    try {
      const served = (await (await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/overlay`)).json()) as { nodes: Record<string, unknown> };
      assert.deepEqual(served, overlay);
      const base = (await (await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/snapshot`)).json()) as { nodes: unknown[] };
      assert.equal('runtime' in (base.nodes[1] as object), false);
      await writeFile(overlayFile, JSON.stringify({ ...overlay, baseRevision: 'stale' }));
      const stale = await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/overlay`);
      assert.equal(stale.status, 409);
      assert.match(((await stale.json()) as { error: { message: string } }).error.message, /does not match snapshot/);
    } finally {
      await rm(overlayFile, { force: true });
    }
  });
});

test('a real planning file change refreshes the snapshot and broadcasts a named snapshot event', { timeout: 60_000 }, async () => {
  await withCopiedFixture({}, async (host, fixture) => {
    const events = openSse(await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/events`));
    try {
      const initial = await events.next('snapshot');
      assert.equal(initial.id, 1);
      const initialSnapshot = initial.data as Snapshot;
      const tasksFile = path.join(fixture, '.torcho/tspec/changes/demo/tasks.org');
      const original = await readFile(tasksFile, 'utf8');
      await writeFile(tasksFile, original.replace('** TODO first leaf', '** DONE first leaf'));
      const updated = await events.next('snapshot', (data) => (data as Snapshot).revision !== initialSnapshot.revision);
      const updatedSnapshot = updated.data as Snapshot;
      assert.notEqual(updatedSnapshot.revision, initialSnapshot.revision);
      assert.equal(updatedSnapshot.nodes.find((node) => node.id === LEAF_A)?.status, 'DONE');
      const served = (await (await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/snapshot`)).json()) as Snapshot;
      assert.equal(served.revision, updatedSnapshot.revision);
    } finally {
      await events.close();
    }
  });
});

test('overlay file changes broadcast overlay events, while invalid and mismatched overlays are not broadcast', { timeout: 60_000 }, async () => {
  await withCopiedFixture({ overlayFile: 'overlay.json' }, async (host, fixture) => {
    const overlayFile = path.join(fixture, 'overlay.json');
    const events = openSse(await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/events`));
    try {
      const initial = await events.next('snapshot');
      const snapshot = initial.data as Snapshot;
      const first: Overlay = {
        schemaVersion: 1,
        change: snapshot.change,
        baseRevision: snapshot.revision,
        producedAt: '2026-01-01T00:00:00.000Z',
        nodes: { [LEAF_A]: { state: 'active', assignment: 'worker-1' } },
      };
      await writeFile(overlayFile, JSON.stringify(first));
      const firstEvent = await events.next('overlay');
      assert.equal(firstEvent.id, 2);
      assert.deepEqual(firstEvent.data, first);

      await writeFile(overlayFile, '{not json');
      await new Promise((resolve) => setTimeout(resolve, 300));
      assert.equal((await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/overlay`)).status, 500);
      assert.equal(events.count('overlay'), 1);

      await writeFile(overlayFile, JSON.stringify({ ...first, baseRevision: 'stale', producedAt: '2026-01-01T00:00:01.000Z' }));
      await new Promise((resolve) => setTimeout(resolve, 300));
      assert.equal((await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/overlay`)).status, 409);
      assert.equal(events.count('overlay'), 1);

      const second: Overlay = {
        ...first,
        producedAt: '2026-01-01T00:00:02.000Z',
        nodes: { [LEAF_A]: { state: 'done', assignment: 'worker-2' } },
      };
      await writeFile(overlayFile, JSON.stringify(second));
      const recovered = await events.next('overlay', (data) => (data as Overlay).producedAt === second.producedAt);
      assert.equal(recovered.id, 3);
      assert.deepEqual(recovered.data, second);
    } finally {
      await events.close();
    }
  });
});

test('a broken planning file keeps the last snapshot and the watcher recovers on the next valid change', { timeout: 60_000 }, async () => {
  await withCopiedFixture({}, async (host, fixture) => {
    const events = openSse(await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/events`));
    try {
      const initial = await events.next('snapshot');
      const initialSnapshot = initial.data as Snapshot;
      const tasksFile = path.join(fixture, '.torcho/tspec/changes/demo/tasks.org');
      const original = await readFile(tasksFile, 'utf8');
      await writeFile(tasksFile, 'not an org task file\n');
      await new Promise((resolve) => setTimeout(resolve, 500));
      assert.equal(events.count('snapshot'), 1);
      const served = (await (await fetch(`${host.url}${API_PREFIX}/changes/${CHANGE}/snapshot`)).json()) as Snapshot;
      assert.equal(served.revision, initialSnapshot.revision);

      await writeFile(tasksFile, original.replace('** TODO first leaf', '** DONE first leaf'));
      const updated = await events.next('snapshot', (data) => (data as Snapshot).revision !== initialSnapshot.revision);
      assert.equal((updated.data as Snapshot).nodes.find((node) => node.id === LEAF_A)?.status, 'DONE');
    } finally {
      await events.close();
    }
  });
});
