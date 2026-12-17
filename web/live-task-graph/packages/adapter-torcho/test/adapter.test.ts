import { describe, expect, it } from 'vitest';
import {
  BACKOFF_BASE_MS,
  BACKOFF_MAX_MS,
  TorchoRequestError,
  backoffDelay,
  createHttpTransport,
  createMemoryTransport,
  createTorchoAdapter,
} from '../src/index.js';
import type { GraphDelta, GraphDocument } from '@live-task-graph/core';
import type { TorchoGraphSnapshot, TorchoTransport } from '../src/index.js';

function minimalSnapshot(overrides: Partial<TorchoGraphSnapshot> = {}): TorchoGraphSnapshot {
  return {
    formatVersion: 1,
    kind: 'torcho.graph.snapshot',
    generatedAt: '2026-12-17T00:00:00Z',
    planVersion: 'v1',
    stateRevision: 10,
    change: { id: 'change-x', title: 'Change X', planSha: 'sha-10' },
    nodes: [
      { id: 'change', position: 'CHG', kind: 'change', parentId: null, title: 'Change', state: 'DOING' },
      { id: '1', position: '1', kind: 'scope', parentId: 'change', title: 'Scope', state: 'DOING' },
      { id: '1.1', position: '1.1', kind: 'leaf', parentId: '1', title: 'A', state: 'TODO' },
    ],
    conflicts: [],
    ...overrides,
  };
}

function delta(seq: number, type: GraphDelta['type'], payload: Record<string, unknown> = {}): GraphDelta {
  return { seq, stateRevision: seq, producedAt: '2026-12-17T00:00:00Z', type, payload };
}

const flush = () => new Promise<void>((resolve) => setTimeout(resolve, 0));

describe('backoff', () => {
  it('grows exponentially from 500ms, caps at 30s and applies ±20% jitter', () => {
    expect(BACKOFF_BASE_MS).toBe(500);
    expect(BACKOFF_MAX_MS).toBe(30000);
    expect(backoffDelay(0, () => 0.5)).toBe(500);
    expect(backoffDelay(1, () => 0.5)).toBe(1000);
    expect(backoffDelay(2, () => 0.5)).toBe(2000);
    expect(backoffDelay(3, () => 0.5)).toBe(4000);
    expect(backoffDelay(4, () => 0.5)).toBe(8000);
    expect(backoffDelay(0, () => 0)).toBe(400);
    expect(backoffDelay(0, () => 1)).toBe(600);
    expect(backoffDelay(20, () => 1)).toBe(30000);
  });
});

describe('HTTP transport', () => {
  it('requests the snapshot with If-None-Match and handles 200, 304 and error envelopes', async () => {
    const calls: { url: string; headers: Record<string, string> }[] = [];
    const responses: Response[] = [
      new Response(JSON.stringify({ error: { kind: 'startup_reconcile_pending', message: 'startup audit has not been reconciled', hint: 'torcho doctor' } }), { status: 503, headers: { 'Content-Type': 'application/json' } }),
      new Response(JSON.stringify(minimalSnapshot()), { status: 200, headers: { ETag: '"sha-10:10"' } }),
      new Response(null, { status: 304, headers: { ETag: '"sha-10:10"' } }),
    ];
    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      calls.push({ url: String(input), headers: (init?.headers ?? {}) as Record<string, string> });
      return responses.shift() as Response;
    }) as typeof fetch;
    const transport = createHttpTransport({ baseUrl: 'http://127.0.0.1:7575/', fetchImpl });

    await expect(transport.fetchSnapshot('change x')).rejects.toMatchObject({
      name: 'TorchoRequestError',
      status: 503,
      envelope: { error: { kind: 'startup_reconcile_pending' } },
    });
    const second = await transport.fetchSnapshot('change x', { ifNoneMatch: '"sha-10:10"' });
    expect(second.status).toBe(200);
    expect(second.etag).toBe('"sha-10:10"');
    expect(second.snapshot?.nodes).toHaveLength(3);
    const third = await transport.fetchSnapshot('change x', { ifNoneMatch: '"sha-10:10"' });
    expect(third).toEqual({ status: 304, etag: '"sha-10:10"', snapshot: undefined });
    expect(calls[0]?.url).toBe('http://127.0.0.1:7575/api/graph/v1/changes/change%20x/snapshot');
    expect(calls[1]?.headers['If-None-Match']).toBe('"sha-10:10"');
  });

  it('streams SSE deltas, passes Last-Event-ID and turns snapshot.required into onResync', async () => {
    const encoder = new TextEncoder();
    const snapshotRequired = delta(11, 'snapshot.required', { reason: 'cursor_expired' });
    const valid = delta(12, 'graph.revision', { stateRevision: 12 });
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(encoder.encode(`: heartbeat\n\ndata: ${JSON.stringify(valid)}\n\n`));
        controller.enqueue(encoder.encode(`data: ${JSON.stringify(snapshotRequired)}\n\n`));
        controller.close();
      },
    });
    let capturedUrl = '';
    let capturedHeaders: Record<string, string> = {};
    const fetchImpl = (async (input: RequestInfo | URL, init?: RequestInit) => {
      capturedUrl = String(input);
      capturedHeaders = (init?.headers ?? {}) as Record<string, string>;
      return new Response(body, { status: 200, headers: { 'Content-Type': 'text/event-stream' } });
    }) as typeof fetch;
    const transport = createHttpTransport({ baseUrl: 'http://127.0.0.1:7575', fetchImpl });
    const deltas: GraphDelta[] = [];
    const resyncs: string[] = [];
    let opened = 0;
    transport.subscribe('change-x', 10, {
      onDelta: (item) => deltas.push(item),
      onResync: (reason) => resyncs.push(reason),
      onOpen: () => { opened += 1; },
    });
    await flush();
    await flush();
    expect(capturedUrl).toBe('http://127.0.0.1:7575/api/graph/v1/changes/change-x/events?since=10');
    expect(capturedHeaders['Last-Event-ID']).toBe('10');
    expect(capturedHeaders.Accept).toBe('text/event-stream');
    expect(opened).toBe(1);
    expect(deltas.map((item) => item.seq)).toEqual([12]);
    expect(resyncs).toEqual(['cursor_expired']);
  });

  it('reports stream errors as onClosed', async () => {
    const fetchImpl = (async () => new Response(JSON.stringify({ error: { kind: 'unavailable', message: 'down' } }), { status: 500 })) as typeof fetch;
    const transport = createHttpTransport({ baseUrl: 'http://127.0.0.1:7575', fetchImpl });
    const closed: (string | undefined)[] = [];
    transport.subscribe('c', 1, { onDelta: () => undefined, onResync: () => undefined, onClosed: (reason) => closed.push(reason) });
    await flush();
    await flush();
    expect(closed[0]).toBe('down');
  });
});

describe('Torcho graph adapter', () => {
  it('fetches and maps snapshots, including 304 metadata', async () => {
    const transport = createMemoryTransport(minimalSnapshot());
    const adapter = createTorchoAdapter({ transport });
    const doc = await adapter.fetchSnapshot('change-x');
    expect(doc.id).toBe('change-x');
    expect(doc.stateRevision).toBe(10);
    expect(doc.source.adapter).toBe('torcho');
    const first = await adapter.fetchSnapshotWithMeta('change-x');
    expect(first.changed).toBe(true);
    expect(first.etag).toBe('"sha-10:10"');
    const second = await adapter.fetchSnapshotWithMeta('change-x', '"sha-10:10"');
    expect(second).toEqual({ changed: false, etag: undefined });
    await expect(adapter.fetchSnapshot('missing')).resolves.toBeDefined();
    const broken = createTorchoAdapter({ transport: { ...transport, fetchSnapshot: async () => ({ status: 500 }) } });
    await expect(broken.fetchSnapshot('x')).rejects.toThrow('Torcho snapshot unavailable');
    expect(broken.transport).toBeDefined();
  });

  it('subscribes, forwards deltas and reconnects with backoff after close', async () => {
    const transport = createMemoryTransport(minimalSnapshot());
    const timers: { fn: () => void; ms: number }[] = [];
    const adapter = createTorchoAdapter({
      transport,
      random: () => 0.5,
      setTimer: (fn, ms) => { timers.push({ fn, ms }); return timers.length; },
      clearTimer: () => undefined,
    });
    const connections: string[] = [];
    const deltas: GraphDelta[] = [];
    const resyncs: string[] = [];
    const detach = adapter.subscribeEvents('change-x', 10, {
      onDelta: (item) => deltas.push(item),
      onResyncRequired: (reason) => resyncs.push(reason),
      onConnection: (state) => connections.push(state),
    });
    expect(adapter.id).toBe('torcho');
    expect(transport.subscriberCount()).toBe(1);
    await flush();
    expect(connections).toEqual(['live']);
    transport.pushDelta(delta(11, 'task.state', { nodeId: '1.1', from: 'TODO', to: 'DOING' }));
    expect(deltas.map((item) => item.seq)).toEqual([11]);

    transport.closeAll();
    expect(connections.at(-1)).toBe('reconnecting');
    expect(timers).toHaveLength(1);
    expect(timers[0]?.ms).toBe(500);
    timers.shift()?.fn();
    expect(transport.subscriberCount()).toBe(1);
    await flush();
    expect(connections.at(-1)).toBe('live');

    transport.pushDelta(delta(12, 'snapshot.required', { reason: 'cursor_expired' }));
    expect(resyncs).toEqual(['cursor_expired']);
    expect(timers).toHaveLength(1);
    expect(timers[0]?.ms).toBe(500);
    timers.shift()?.fn();
    await flush();
    expect(connections.at(-1)).toBe('live');

    detach();
    expect(transport.subscriberCount()).toBe(0);
    expect(connections.at(-1)).toBe('offline');
  });

  it('treats invalid deltas as resync required', async () => {
    const transport = createMemoryTransport(minimalSnapshot());
    const adapter = createTorchoAdapter({ transport, random: () => 0.5, setTimer: () => 1, clearTimer: () => undefined });
    const resyncs: string[] = [];
    adapter.subscribeEvents('change-x', 10, {
      onDelta: () => undefined,
      onResyncRequired: (reason) => resyncs.push(reason),
      onConnection: () => undefined,
    });
    await flush();
    transport.pushDelta({ seq: 11, stateRevision: 11, producedAt: 't', type: 'run.exploded', payload: {} } as unknown as GraphDelta);
    expect(resyncs[0]).toContain('unsupported delta type');
  });

  it('exposes TorchoRequestError details', () => {
    const envelope = { error: { kind: 'stale_view' as const, message: 'stale', hint: 'refetch' } };
    const error = new TorchoRequestError(409, 'stale', envelope);
    expect(error.status).toBe(409);
    expect(error.envelope).toEqual(envelope);
    expect(error).toBeInstanceOf(Error);
  });

  it('accepts a custom transport without network access', async () => {
    const snapshot: GraphDocument = {
      protocolVersion: 1,
      id: 'c',
      title: 'C',
      revision: 1,
      planVersion: 'v1',
      planSha: 's',
      stateRevision: 1,
      generatedAt: 't',
      redaction: { enabled: false, manifest: [] },
      source: { adapter: 'custom' },
      nodes: [],
      edges: [],
      conflicts: [],
      managers: [],
      timeline: [],
      versions: [],
      evidenceChains: [],
      derived: { waves: {}, criticalPath: { nodeIds: [], edgeIds: [] }, readiness: {} },
    };
    const custom: TorchoTransport = {
      fetchSnapshot: async () => ({ status: 200, snapshot: minimalSnapshot() }),
      subscribe: () => ({ close: () => undefined }),
    };
    const adapter = createTorchoAdapter({ transport: custom });
    expect((await adapter.fetchSnapshot('c')).nodes).toHaveLength(3);
    expect(snapshot.id).toBe('c');
  });
});
