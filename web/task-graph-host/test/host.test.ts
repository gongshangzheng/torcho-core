import assert from 'node:assert/strict';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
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

async function withHost(options: Partial<HostOptions>, run: (host: Host) => Promise<void>): Promise<void> {
  const scratch = await mkdtemp(path.join(os.tmpdir(), 'task-graph-host-'));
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
  assert.equal(matchRoute('POST', '/healthz').kind, 'method_not_allowed');
  assert.equal(matchRoute('OPTIONS', '/healthz').kind, 'health');
  assert.deepEqual(matchRoute('GET', `${API_PREFIX}/changes/demo/events`), { kind: 'events', changeId: 'demo' });
  for (const route of [`${API_PREFIX}/changes`, `${API_PREFIX}/changes/../etc/snapshot`, `${API_PREFIX}/changes/a/b/snapshot`, `/api/graph/v2/changes/demo/snapshot`]) {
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
    assert.deepEqual(snapshot.edges, [{
      id: `dep-0:${LEAF_B}>${LEAF_A}`,
      from: LEAF_B,
      to: LEAF_A,
      kind: 'depends_on',
      data: { resolved: true, fromRole: 'leaf', toRole: 'leaf' },
    }]);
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
    assert.equal((await fetch(`${host.url}/api/graph/v2/changes/demo/snapshot`)).status, 404);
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
