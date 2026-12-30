#!/usr/bin/env node
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { fileURLToPath } from 'node:url';
import { existsSync, watch, type FSWatcher } from 'node:fs';
import { readFile, readdir } from 'node:fs/promises';
import path from 'node:path';
import { parseArgs } from 'node:util';
import { DEFAULT_PLANNING_DIR, SnapshotReadError, isChangeId, loadSnapshot, type Snapshot } from './snapshotSource.ts';
import { checkOverlay, type Overlay } from './overlay.ts';
import { LEGAL_ROLES, assertLegalRole, listRoleProfiles, readRoleProfile, saveRoleProfile } from './roles.ts';
import { loadChangeFsms, loadChangeSpecs, loadGlobalFsms, loadGlobalSpecs, type ChangeFsms, type ChangeSpecs, type GlobalFsms, type GlobalSpecs } from './views.ts';

export const API_PREFIX = '/api/viewer/v1';
const LOOPBACK_HOST = '127.0.0.1';
const LOOPBACK_ORIGIN = /^https?:\/\/(127\.0\.0\.1|localhost|\[::1\])(:\d+)?$/i;
const WATCH_DEBOUNCE_MS = 75;
const MIME: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.map': 'application/json; charset=utf-8',
  '.woff2': 'font/woff2',
};

export type HostOptions = {
  cwd: string;
  changeIds: string[];
  /** Directory holding the prebuilt spec-viz dist. Absent means the API is served without a frontend. */
  distDir?: string;
  /** Overlay JSON file that the runtime side rewrites; re-read on every request. Absent means no overlay. */
  overlayFile?: string;
  /** Planning directory relative to cwd; defaults to TSPEC_DIR, then .torcho/tspec. */
  planningDir?: string;
  /** Environment used to resolve HOME/XDG_CONFIG_HOME, TSPEC_BIN and TSPEC_DIR. Defaults to process.env. */
  env?: NodeJS.ProcessEnv;
  port?: number;
};

type Route =
  | { kind: 'health' }
  | { kind: 'changes' }
  | { kind: 'static' }
  | { kind: 'global_specs' | 'global_fsms' | 'global_events' }
  | { kind: 'roles' }
  | { kind: 'role'; role: string }
  | { kind: 'snapshot' | 'overlay' | 'events'; changeId: string }
  | { kind: 'specs' | 'fsms'; changeId: string }
  | { kind: 'not_found' };

export function matchRoute(method: string, pathname: string): Route | { kind: 'method_not_allowed' } {
  const roleMatch = method === 'PUT' || method === 'OPTIONS' || method === 'GET' || method === 'HEAD'
    ? /^\/api\/viewer\/v1\/roles\/([A-Za-z0-9][A-Za-z0-9._-]*)$/.exec(pathname)
    : null;
  if (roleMatch) return { kind: 'role', role: roleMatch[1]! };
  if (method === 'PUT') return { kind: 'method_not_allowed' };
  if (method !== 'GET' && method !== 'HEAD' && method !== 'OPTIONS') return { kind: 'method_not_allowed' };
  if (pathname === '/healthz') return { kind: 'health' };
  if (pathname === `${API_PREFIX}/changes`) return { kind: 'changes' };
  if (pathname === `${API_PREFIX}/global/specs`) return { kind: 'global_specs' };
  if (pathname === `${API_PREFIX}/global/fsms`) return { kind: 'global_fsms' };
  if (pathname === `${API_PREFIX}/global/events`) return { kind: 'global_events' };
  if (pathname === `${API_PREFIX}/roles`) return { kind: 'roles' };
  // Anything under /api/ is either a known endpoint or a 404; it never falls through to the static dist.
  if (pathname.startsWith('/api/')) {
    const match = /^\/api\/viewer\/v1\/changes\/([A-Za-z0-9][A-Za-z0-9._-]*)\/(snapshot|overlay|events|specs|fsms)$/.exec(pathname);
    return match ? { kind: match[2] as 'snapshot' | 'overlay' | 'events' | 'specs' | 'fsms', changeId: match[1]! } : { kind: 'not_found' };
  }
  return { kind: 'static' };
}

export type SseEvent =
  | { event: 'snapshot'; data: Snapshot }
  | { event: 'overlay'; data: Overlay }
  | { event: 'specs'; data: GlobalSpecs | ChangeSpecs }
  | { event: 'fsms'; data: GlobalFsms | ChangeFsms };

export type ChangeState = { snapshot: Snapshot; listeners: Set<(update: SseEvent) => void> };

export type Host = { server: Server; url: string; states: Map<string, ChangeState>; close(): Promise<void> };

export async function startHost(options: HostOptions): Promise<Host> {
  const states = new Map<string, ChangeState>();
  const globalListeners = new Set<(update: SseEvent) => void>();
  const watchers: FSWatcher[] = [];
  const cancels: Array<() => void> = [];
  const planningRoot = resolvePlanningRoot(options);
  const explicitChanges = new Set(options.changeIds);
  for (const changeId of [...new Set([...options.changeIds, ...(await discoverChangeIds(planningRoot))])]) {
    try {
      states.set(changeId, { snapshot: await loadSnapshot({ cwd: options.cwd, changeId, env: options.env, planningDir: options.planningDir }), listeners: new Set() });
    } catch (error) {
      if (explicitChanges.has(changeId)) throw error;
    }
  }
  const server = createServer((request, response) => {
    void handle(request, response, options, states, globalListeners).catch((error: unknown) => {
      sendError(response, error instanceof SnapshotReadError ? error.status : 500, error instanceof Error ? error.message : String(error));
    });
  });
  server.listen(options.port ?? 0, LOOPBACK_HOST);
  await new Promise<void>((resolve, reject) => {
    server.once('listening', resolve);
    server.once('error', reject);
  });
  const snapshotRefresh = debounce(async () => {
    await Promise.allSettled([...states.keys()].map((changeId) => refreshSnapshot(states, options, changeId)));
    await Promise.allSettled([...states.keys()].map((changeId) => refreshChangeViews(states, options, changeId)));
  });
  cancels.push(snapshotRefresh.cancel);
  const changesDir = path.join(planningRoot, 'changes');
  const changesWatcher = watch(changesDir, { recursive: true }, () => snapshotRefresh.trigger());
  changesWatcher.on('error', () => {});
  watchers.push(changesWatcher);
  const globalRefresh = debounce(async () => {
    const [specs, fsms] = await Promise.allSettled([loadGlobalSpecs(viewOptions(options)), loadGlobalFsms(viewOptions(options))]);
    for (const listener of globalListeners) {
      if (specs.status === 'fulfilled') listener({ event: 'specs', data: specs.value });
      if (fsms.status === 'fulfilled') listener({ event: 'fsms', data: fsms.value });
    }
  });
  cancels.push(globalRefresh.cancel);
  for (const directory of ['specs', 'fsms']) {
    const target = path.join(planningRoot, directory);
    if (!existsSync(target)) continue;
    const watcher = watch(target, { recursive: true }, () => globalRefresh.trigger());
    watcher.on('error', () => {});
    watchers.push(watcher);
  }
  if (options.overlayFile) {
    const overlayPath = path.resolve(options.cwd, options.overlayFile);
    const overlayRefresh = debounce(() => refreshOverlay(states, overlayPath));
    cancels.push(overlayRefresh.cancel);
    const overlayWatcher = watch(path.dirname(overlayPath), (_event, filename) => {
      if (filename && filename.toString() !== path.basename(overlayPath)) return;
      overlayRefresh.trigger();
    });
    overlayWatcher.on('error', () => {});
    watchers.push(overlayWatcher);
  }
  return {
    server,
    url: `http://${LOOPBACK_HOST}:${(server.address() as AddressInfo).port}`,
    states,
    close: async () => {
      for (const watcher of watchers) watcher.close();
      for (const cancel of cancels) cancel();
      globalListeners.clear();
      server.closeAllConnections?.();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

function resolvePlanningRoot(options: HostOptions): string {
  return path.resolve(options.cwd, options.planningDir ?? (options.env ?? process.env).TSPEC_DIR ?? DEFAULT_PLANNING_DIR);
}

async function discoverChangeIds(planningRoot: string): Promise<string[]> {
  let entries;
  try {
    entries = await readdir(path.join(planningRoot, 'changes'), { withFileTypes: true });
  } catch (error) {
    if ((error as { code?: string }).code === 'ENOENT') return [];
    throw error;
  }
  return entries.filter((entry) => entry.isDirectory() && entry.name !== 'archive' && isChangeId(entry.name)).map((entry) => entry.name).sort();
}

function viewOptions(options: HostOptions): { cwd: string; env?: NodeJS.ProcessEnv; planningDir?: string } {
  return { cwd: options.cwd, env: options.env, planningDir: options.planningDir };
}

function debounce(run: () => Promise<void>): { trigger(): void; cancel(): void } {
  let timer: ReturnType<typeof setTimeout> | undefined;
  return {
    trigger() {
      if (timer) clearTimeout(timer);
      timer = setTimeout(() => {
        timer = undefined;
        void run().catch(() => {
          // Invalid watched files stay observable through the HTTP endpoints; the next write retries.
        });
      }, WATCH_DEBOUNCE_MS);
    },
    cancel() {
      if (timer) clearTimeout(timer);
      timer = undefined;
    },
  };
}

async function readOverlayFile(file: string): Promise<Overlay> {
  return JSON.parse(await readFile(file, 'utf8')) as Overlay;
}

async function refreshOverlay(states: Map<string, ChangeState>, overlayPath: string): Promise<void> {
  const overlay = await readOverlayFile(overlayPath);
  for (const state of states.values()) {
    let checked: Overlay;
    try {
      checked = checkOverlay(overlay, state.snapshot);
    } catch (error) {
      if (!(error instanceof SnapshotReadError)) throw error;
      continue;
    }
    for (const listener of state.listeners) listener({ event: 'overlay', data: checked });
  }
}

/** Re-reads the base snapshot for one change and wakes every SSE listener. */
export async function refreshSnapshot(states: Map<string, ChangeState>, options: HostOptions, changeId: string): Promise<Snapshot> {
  const state = states.get(changeId);
  if (!state) throw new SnapshotReadError(404, `unknown change: ${changeId}`);
  state.snapshot = await loadSnapshot({ cwd: options.cwd, changeId, env: options.env, planningDir: options.planningDir });
  for (const listener of state.listeners) listener({ event: 'snapshot', data: state.snapshot });
  return state.snapshot;
}

async function refreshChangeViews(states: Map<string, ChangeState>, options: HostOptions, changeId: string): Promise<void> {
  const state = states.get(changeId);
  if (!state) return;
  const [specs, fsms] = await Promise.allSettled([loadChangeSpecs(changeId, viewOptions(options)), loadChangeFsms(changeId, viewOptions(options))]);
  for (const listener of state.listeners) {
    if (specs.status === 'fulfilled') listener({ event: 'specs', data: specs.value });
    if (fsms.status === 'fulfilled') listener({ event: 'fsms', data: fsms.value });
  }
}

async function handle(request: IncomingMessage, response: ServerResponse, options: HostOptions, states: Map<string, ChangeState>, globalListeners: Set<(update: SseEvent) => void>): Promise<void> {
  const cors = corsHeaders(request.headers.origin);
  if (!request.url) return sendError(response, 400, 'missing URL', cors);
  const url = new URL(request.url, `http://${LOOPBACK_HOST}`);
  const route = matchRoute(request.method ?? 'GET', url.pathname);
  if (request.method === 'OPTIONS') {
    response.writeHead(204, { ...cors, Allow: 'GET, HEAD, OPTIONS, PUT' });
    response.end();
    return;
  }
  switch (route.kind) {
    case 'method_not_allowed':
      response.setHeader('Allow', 'GET, HEAD, OPTIONS, PUT');
      return sendError(response, 405, 'unsupported method for this route', cors);
    case 'health':
      return sendJson(response, 200, { ok: true, changes: [...states.keys()], dist: Boolean(options.distDir), overlay: Boolean(options.overlayFile) }, cors);
    case 'changes':
      return sendJson(response, 200, { changes: [...states.keys()], entries: [...states.values()].map((state) => ({ id: state.snapshot.change.id, title: state.snapshot.change.title, revision: state.snapshot.revision })) }, cors);
    case 'not_found':
      return sendError(response, 404, 'unknown route', cors);
    case 'static':
      return serveStatic(request, response, options.distDir, url.pathname, cors);
    case 'global_specs':
      return sendJson(response, 200, await loadGlobalSpecs(viewOptions(options)), cors);
    case 'global_fsms':
      return sendJson(response, 200, await loadGlobalFsms(viewOptions(options)), cors);
    case 'global_events':
      return serveGlobalEvents(request, response, options, globalListeners, cors);
    case 'roles':
      return sendJson(response, 200, { legalRoles: [...LEGAL_ROLES], roles: await listRoleProfiles(options) }, cors);
    case 'role':
      return serveRole(request, response, route.role, options, cors);
  }
  const state = states.get(route.changeId);
  if (!state) return sendError(response, 404, `unknown change: ${route.changeId}`, cors);
  switch (route.kind) {
    case 'snapshot':
      return sendJson(response, 200, state.snapshot, { ...cors, ETag: `"${state.snapshot.revision}"` });
    case 'overlay': {
      if (!options.overlayFile) return sendError(response, 404, 'no overlay configured', cors);
      const overlay = await readOverlayFile(path.resolve(options.cwd, options.overlayFile));
      return sendJson(response, 200, checkOverlay(overlay, state.snapshot), { ...cors, ETag: `"${overlay.baseRevision}:${overlay.producedAt}"` });
    }
    case 'events': {
      if (request.method === 'HEAD') {
        response.writeHead(200, sseHeaders(cors));
        response.end();
        return;
      }
      response.writeHead(200, sseHeaders(cors));
      response.write(`: connected\n\n`);
      let seq = 1;
      writeEvent(response, 'snapshot', state.snapshot, seq);
      const listener = (update: SseEvent) => writeEvent(response, update.event, update.data, ++seq);
      state.listeners.add(listener);
      const heartbeat = setInterval(() => response.write(': ping\n\n'), 15_000);
      heartbeat.unref?.();
      request.on('close', () => {
        clearInterval(heartbeat);
        state.listeners.delete(listener);
      });
      return;
    }
    case 'specs':
      return sendJson(response, 200, await loadChangeSpecs(route.changeId, viewOptions(options)), cors);
    case 'fsms':
      return sendJson(response, 200, await loadChangeFsms(route.changeId, viewOptions(options)), cors);
  }
}

async function serveGlobalEvents(request: IncomingMessage, response: ServerResponse, options: HostOptions, listeners: Set<(update: SseEvent) => void>, cors: Record<string, string>): Promise<void> {
  const specs = await loadGlobalSpecs(viewOptions(options));
  const fsms = await loadGlobalFsms(viewOptions(options));
  if (request.method === 'HEAD') {
    response.writeHead(200, sseHeaders(cors));
    response.end();
    return;
  }
  response.writeHead(200, sseHeaders(cors));
  response.write(': connected\n\n');
  writeEvent(response, 'specs', specs, 1);
  writeEvent(response, 'fsms', fsms, 2);
  let seq = 2;
  const listener = (update: SseEvent) => {
    if (update.event === 'specs' || update.event === 'fsms') writeEvent(response, update.event, update.data, ++seq);
  };
  listeners.add(listener);
  const heartbeat = setInterval(() => response.write(': ping\n\n'), 15_000);
  heartbeat.unref?.();
  request.on('close', () => {
    clearInterval(heartbeat);
    listeners.delete(listener);
  });
}

async function serveRole(request: IncomingMessage, response: ServerResponse, rawRole: string, options: HostOptions, cors: Record<string, string>): Promise<void> {
  const role = assertLegalRole(rawRole);
  if (request.method === 'PUT') {
    const input = await readJsonBody(request);
    const saved = await saveRoleProfile(role, input, options);
    return sendJson(response, 200, { ...saved, written: true }, cors);
  }
  return sendJson(response, 200, await readRoleProfile(role, options), cors);
}

async function readJsonBody(request: IncomingMessage): Promise<unknown> {
  let text = '';
  for await (const chunk of request) {
    text += chunk;
    if (text.length > 256 * 1024) throw new SnapshotReadError(413, 'role save body exceeds 256 KB');
  }
  if (!text.trim()) throw new SnapshotReadError(400, 'role save body is empty');
  try {
    return JSON.parse(text) as unknown;
  } catch {
    throw new SnapshotReadError(400, 'role save body is not valid JSON');
  }
}

async function serveStatic(request: IncomingMessage, response: ServerResponse, distDir: string | undefined, pathname: string, cors: Record<string, string>): Promise<void> {
  if (!distDir) return sendError(response, 404, 'no dist configured', cors);
  const root = path.resolve(distDir);
  const file = path.resolve(root, pathname === '/' ? 'index.html' : `.${pathname}`);
  if (!file.startsWith(root + path.sep)) return sendError(response, 404, 'not found', cors);
  let body: Buffer;
  try {
    body = await readFile(file);
  } catch {
    return sendError(response, 404, 'not found', cors);
  }
  const headers = { ...cors, 'Content-Type': MIME[path.extname(file)] ?? 'application/octet-stream', 'Content-Length': body.length, 'X-Content-Type-Options': 'nosniff' };
  response.writeHead(200, headers);
  if (request.method !== 'HEAD') response.end(body);
}

function corsHeaders(origin: string | undefined): Record<string, string> {
  if (!origin || !LOOPBACK_ORIGIN.test(origin)) return {};
  return {
    'Access-Control-Allow-Origin': origin,
    Vary: 'Origin',
    'Access-Control-Allow-Methods': 'GET, HEAD, OPTIONS, PUT',
    'Access-Control-Allow-Headers': 'If-None-Match, Last-Event-ID, Cache-Control, Accept, Content-Type',
    'Access-Control-Expose-Headers': 'ETag',
  };
}

function sseHeaders(cors: Record<string, string>): Record<string, string> {
  return { ...cors, 'Content-Type': 'text/event-stream; charset=utf-8', 'Cache-Control': 'no-cache', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' };
}

function writeEvent(response: ServerResponse, event: string, data: unknown, id: number): void {
  if (response.writableEnded || response.destroyed) return;
  response.write(`id: ${id}\nevent: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
}

function sendJson(response: ServerResponse, status: number, body: unknown, headers: Record<string, string> = {}): void {
  const text = JSON.stringify(body);
  response.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Content-Length': Buffer.byteLength(text), 'Cache-Control': 'no-store', 'X-Content-Type-Options': 'nosniff', ...headers });
  response.end(text);
}

function sendError(response: ServerResponse, status: number, message: string, headers: Record<string, string> = {}): void {
  if (response.headersSent) {
    response.end();
    return;
  }
  sendJson(response, status, { error: { message } }, headers);
}

/** CLI entry: `torcho-viewer --cwd <repo> --change <id> [--dist <dir>] [--overlay <file>] [--port <n>]`. */
export async function main(argv: string[], stdout: (line: string) => void = console.log): Promise<Host> {
  const { values } = parseArgs({
    args: argv,
    options: { cwd: { type: 'string' }, change: { type: 'string', multiple: true }, dist: { type: 'string' }, overlay: { type: 'string' }, port: { type: 'string' }, help: { type: 'boolean', short: 'h' } },
    strict: true,
  });
  const usage = 'usage: torcho-viewer --cwd <repo> --change <id> [--change <id>...] [--dist <dir>] [--overlay <file>] [--port <n>]';
  if (values.help || !values.cwd || !values.change?.length) {
    stdout(usage);
    throw new SnapshotReadError(2, values.help ? '' : '--cwd and --change are required');
  }
  const port = values.port === undefined ? undefined : Number(values.port);
  if (port !== undefined && !Number.isInteger(port)) throw new SnapshotReadError(400, `invalid --port: ${values.port}`);
  const host = await startHost({ cwd: values.cwd, changeIds: values.change, distDir: values.dist, overlayFile: values.overlay, port });
  stdout(`torcho-viewer listening on ${host.url}`);
  return host;
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const host = await main(process.argv.slice(2));
  for (const signal of ['SIGINT', 'SIGTERM'] as const) process.once(signal, () => void host.close());
}
