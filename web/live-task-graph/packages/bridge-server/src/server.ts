import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import type { GraphDelta } from '@live-task-graph/core';
import { BridgeStore, etagOf } from './store.js';
import { BridgeReadError, isChangeId } from './tspec.js';

export const API_PREFIX = '/api/graph/v1/changes';
const LOOPBACK_HOST = '127.0.0.1';
const LOOPBACK_ORIGIN = /^https?:\/\/(127\.0\.0\.1|localhost|\[::1\])(:\d+)?$/i;
const MAX_URL_LENGTH = 2048;

export type BridgeServerOptions = {
  repoRoot: string;
  changeIds: string[];
  port?: number;
  pollMs?: number;
  planningDir?: string;
  tspecBin?: string;
  torchoBin?: string;
  env?: Record<string, string | undefined>;
};

type Route =
  | { kind: 'health' }
  | { kind: 'changes' }
  | { kind: 'snapshot'; changeId: string }
  | { kind: 'events'; changeId: string; since: number }
  | { kind: 'not_found' };

export function matchRoute(method: string, pathname: string, search: URLSearchParams): Route | { kind: 'method_not_allowed' } {
  if (method !== 'GET' && method !== 'HEAD' && method !== 'OPTIONS') return { kind: 'method_not_allowed' };
  if (pathname === '/healthz') return { kind: 'health' };
  if (pathname === API_PREFIX) return { kind: 'changes' };
  if (!pathname.startsWith(`${API_PREFIX}/`)) return { kind: 'not_found' };
  const rest = pathname.slice(API_PREFIX.length + 1);
  const segments = rest.split('/');
  const changeId = decodeSegment(segments[0] ?? '');
  const tail = segments.slice(1);
  if (!changeId || !isChangeId(changeId)) return { kind: 'not_found' };
  if (tail.length === 1 && tail[0] === 'snapshot') return { kind: 'snapshot', changeId };
  if (tail.length === 1 && tail[0] === 'events') {
    const since = Number(search.get('since') ?? '0');
    if (!Number.isInteger(since) || since < 0) return { kind: 'not_found' };
    return { kind: 'events', changeId, since };
  }
  return { kind: 'not_found' };
}

function decodeSegment(segment: string): string {
  try {
    return decodeURIComponent(segment);
  } catch {
    return '';
  }
}

export function isLoopbackOrigin(origin: string | undefined): boolean {
  return origin === undefined || LOOPBACK_ORIGIN.test(origin);
}

export function isLoopbackRemote(address: string | undefined): boolean {
  return address === '127.0.0.1' || address === '::1' || address === '::ffff:127.0.0.1';
}

function corsHeaders(origin: string | undefined): Record<string, string> {
  if (!origin || !isLoopbackOrigin(origin)) return {};
  return {
    'Access-Control-Allow-Origin': origin,
    Vary: 'Origin',
    'Access-Control-Allow-Methods': 'GET, HEAD, OPTIONS',
    'Access-Control-Allow-Headers': 'If-None-Match, Last-Event-ID, Cache-Control, Accept',
    'Access-Control-Expose-Headers': 'ETag',
  };
}

function sendJson(response: ServerResponse, status: number, body: unknown, headers: Record<string, string> = {}): void {
  const text = JSON.stringify(body);
  response.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(text),
    'Cache-Control': 'no-store',
    'X-Content-Type-Options': 'nosniff',
    ...headers,
  });
  response.end(text);
}

function sendError(response: ServerResponse, status: number, kind: string, message: string, hint?: string, headers: Record<string, string> = {}): void {
  sendJson(response, status, { error: { kind, message, ...(hint ? { hint } : {}) } }, headers);
}

function sseHeaders(extra: Record<string, string> = {}): Record<string, string> {
  return {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Cache-Control': 'no-cache',
    Connection: 'keep-alive',
    'X-Accel-Buffering': 'no',
    ...extra,
  };
}

function writeDelta(response: ServerResponse, delta: GraphDelta): void {
  if (response.writableEnded || response.destroyed) return;
  response.write(`id: ${delta.seq}\nevent: ${delta.type}\ndata: ${JSON.stringify(delta)}\n\n`);
}

export type BridgeServer = {
  server: Server;
  stores: Map<string, BridgeStore>;
  url: string;
  close(): Promise<void>;
};

export async function startBridgeServer(options: BridgeServerOptions): Promise<BridgeServer> {
  const stores = new Map<string, BridgeStore>();
  for (const changeId of options.changeIds) {
    if (!isChangeId(changeId)) throw new BridgeReadError('openspec_unreadable', `invalid change id: ${changeId}`);
  }
  const server = createServer((request, response) => {
    void handle(request, response, stores, options).catch((error: unknown) => {
      if (!response.headersSent) {
        sendError(response, 500, 'internal', error instanceof Error ? error.message : String(error));
      } else {
        response.end();
      }
    });
  });
  server.listen(options.port ?? 0, LOOPBACK_HOST);
  await new Promise<void>((resolve, reject) => {
    server.once('listening', () => resolve());
    server.once('error', reject);
  });
  const address = server.address() as AddressInfo;
  for (const changeId of options.changeIds) {
    stores.set(changeId, await ensureStore(stores, options, changeId));
  }
  return {
    server,
    stores,
    url: `http://${LOOPBACK_HOST}:${address.port}`,
    close: async () => {
      for (const store of stores.values()) store.stopPolling();
      stores.clear();
      server.closeAllConnections?.();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

async function ensureStore(stores: Map<string, BridgeStore>, options: BridgeServerOptions, changeId: string): Promise<BridgeStore> {
  const existing = stores.get(changeId);
  if (existing) return existing;
  const store = await BridgeStore.open({
    repoRoot: options.repoRoot,
    changeId,
    pollMs: options.pollMs,
    planningDir: options.planningDir,
    env: {
      ...options.env,
      ...(options.tspecBin ? { TSPEC_BIN: options.tspecBin } : {}),
      ...(options.torchoBin ? { TORCHO_BIN: options.torchoBin } : {}),
    },
  });
  stores.set(changeId, store);
  store.startPolling();
  return store;
}

async function handle(
  request: IncomingMessage,
  response: ServerResponse,
  stores: Map<string, BridgeStore>,
  options: BridgeServerOptions,
): Promise<void> {
  if (!isLoopbackRemote(request.socket.remoteAddress)) {
    sendError(response, 403, 'role_denied', 'bridge accepts loopback connections only');
    return;
  }
  const cors = corsHeaders(request.headers.origin);
  if (request.method === 'OPTIONS') {
    response.writeHead(204, cors);
    response.end();
    return;
  }
  if (!request.url || request.url.length > MAX_URL_LENGTH) {
    sendError(response, 414, 'invalid_params', 'request URL too long', undefined, cors);
    return;
  }
  const url = new URL(request.url, `http://${LOOPBACK_HOST}`);
  const route = matchRoute(request.method ?? 'GET', url.pathname, url.searchParams);
  switch (route.kind) {
    case 'method_not_allowed':
      response.setHeader('Allow', 'GET, HEAD, OPTIONS');
      sendError(response, 405, 'invalid_params', 'bridge is read-only; only GET is allowed', undefined, cors);
      return;
    case 'health':
      sendJson(response, 200, { ok: true, changes: [...stores.keys()], torchoError: firstError(stores) }, cors);
      return;
    case 'changes':
      sendJson(response, 200, { changes: [...stores.keys()] }, cors);
      return;
    case 'not_found':
      sendError(response, 404, 'invalid_params', 'unknown route', undefined, cors);
      return;
    case 'snapshot': {
      let store: BridgeStore;
      try {
        store = await ensureStore(stores, options, route.changeId);
      } catch (error) {
        sendReadError(response, error, cors);
        return;
      }
      const { snapshot } = store.state;
      const etag = etagOf(snapshot);
      if (request.headers['if-none-match'] === etag) {
        response.writeHead(304, { ...cors, ETag: etag });
        response.end();
        return;
      }
      sendJson(response, 200, snapshot, { ...cors, ETag: etag });
      return;
    }
    case 'events': {
      let store: BridgeStore;
      try {
        store = await ensureStore(stores, options, route.changeId);
      } catch (error) {
        sendReadError(response, error, cors);
        return;
      }
      if (request.method === 'HEAD') {
        response.writeHead(200, sseHeaders(cors));
        response.end();
        return;
      }
      response.writeHead(200, sseHeaders(cors));
      response.write(': connected\n\n');
      const lastEventId = Number(request.headers['last-event-id'] ?? route.since);
      for (const delta of store.deltasSince(Number.isInteger(lastEventId) ? lastEventId : route.since)) writeDelta(response, delta);
      const unsubscribe = store.subscribe((delta) => writeDelta(response, delta));
      const heartbeat = setInterval(() => {
        if (!response.writableEnded && !response.destroyed) response.write(': ping\n\n');
      }, 15_000);
      heartbeat.unref?.();
      request.on('close', () => {
        clearInterval(heartbeat);
        unsubscribe();
      });
      return;
    }
  }
}

function firstError(stores: Map<string, BridgeStore>): string | null {
  for (const store of stores.values()) if (store.state.torchoError) return store.state.torchoError;
  return null;
}

function sendReadError(response: ServerResponse, error: unknown, cors: Record<string, string>): void {
  if (error instanceof BridgeReadError) {
    const status =
      error.kind === 'unavailable'
        ? 503
        : error.kind === 'task_document_invalid'
          ? 422
          : error.kind === 'change_not_found' || error.kind === 'repository_not_registered'
            ? 404
            : 400;
    sendError(response, status, error.kind, error.message, error.detail || undefined, cors);
    return;
  }
  sendError(response, 500, 'internal', error instanceof Error ? error.message : String(error), undefined, cors);
}
