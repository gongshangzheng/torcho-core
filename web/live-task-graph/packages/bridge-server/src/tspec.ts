import { execFile } from 'node:child_process';
import { readFile, readdir, realpath } from 'node:fs/promises';
import path from 'node:path';
import { promisify } from 'node:util';
import {
  buildSpecGraph,
  parseSpecOrg,
  parseStateMachineMmd,
  resolveOrgTaskGraphCachePath,
  resolveOrgTaskGraphCacheRoot,
} from '@live-task-graph/adapter-tspec';
import type { TaskDocument, TaskDocumentNode, TspecChangeBundle } from '@live-task-graph/adapter-tspec';
import type { SpecGraph, StateMachineGraph } from '@live-task-graph/core';

const execFileAsync = promisify(execFile);

export const TSPEC_BIN = 'tspec';
export const DEFAULT_PLANNING_DIR = '.torcho/tspec';
export const FALLBACK_PLANNING_DIR = 'tspec';
export const ARTIFACT_NAMES = ['proposal.org', 'design.org', 'tasks.org'] as const;
export type ArtifactName = (typeof ARTIFACT_NAMES)[number];

export type TspecRunOptions = {
  repoRoot: string;
  changeId: string;
  /** Planning directory relative to repoRoot; defaults to TSPEC_DIR, then .torcho/tspec, then tspec. */
  planningDir?: string;
  timeoutMs?: number;
  env?: Record<string, string | undefined>;
};

export type ExecOptions = Omit<TspecRunOptions, 'changeId'>;

export function isPlanningDir(value: string): boolean {
  return /^(?:[A-Za-z0-9._-]+\/)*[A-Za-z0-9._-]+$/.test(value) && !value.split('/').includes('..');
}

export type TspecDiagnostic = { severity?: string; code?: string; message?: string };

export type TspecTaskGraphNode = {
  id: string;
  title: string;
  state: string;
  materializedState?: string;
  role?: string;
  parentId?: string;
  level?: number;
  childIds?: string[];
  dependencies?: string[];
  files?: string[];
  resources?: string[];
  taskRole?: string | null;
  driver?: string | null;
  properties?: Record<string, string>;
};

export type TspecTaskGraphDocument = {
  change: string;
  graph?: {
    taskModel?: string;
    sourcePath?: string;
    sourceSha256?: string;
    nodes?: TspecTaskGraphNode[];
    rootIds?: string[];
    leafIds?: string[];
    edges?: Array<{ fromTaskId: string; toTaskId: string; kind: string; resolved?: boolean }>;
    cycleEdges?: unknown[];
    diagnostics?: TspecDiagnostic[];
  };
  progress?: Record<string, number>;
  root?: { path?: string; source?: string };
  status?: Array<{ severity: string; code: string; message: string }>;
};

export type BridgeErrorKind =
  | 'openspec_unreadable'
  | 'task_document_invalid'
  | 'unavailable'
  | 'repository_not_registered'
  | 'change_not_found';

export class BridgeReadError extends Error {
  readonly kind: BridgeErrorKind;
  readonly detail: string;

  constructor(kind: BridgeErrorKind, message: string, detail = '') {
    super(message);
    this.name = 'BridgeReadError';
    this.kind = kind;
    this.detail = detail;
  }
}

export function isChangeId(value: string): boolean {
  return /^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(value);
}

export function resolvePlanningDir(options: ExecOptions): string {
  const candidate = options.planningDir ?? options.env?.TSPEC_DIR ?? process.env.TSPEC_DIR ?? DEFAULT_PLANNING_DIR;
  if (!isPlanningDir(candidate)) {
    throw new BridgeReadError('openspec_unreadable', `invalid planning directory: ${candidate}`, 'invalid_planning_dir');
  }
  return candidate;
}

export function changeDir(repoRoot: string, changeId: string, planningDir = DEFAULT_PLANNING_DIR): string {
  if (!isChangeId(changeId)) throw new BridgeReadError('openspec_unreadable', `invalid change id: ${changeId}`);
  return path.join(repoRoot, planningDir, 'changes', changeId);
}

async function runTspec(
  args: string[],
  options: ExecOptions,
): Promise<{ stdout: string; stderr: string; exitStatus: number | null }> {
  const planningDir = resolvePlanningDir(options);
  const bin = options.env?.TSPEC_BIN ?? process.env.TSPEC_BIN ?? TSPEC_BIN;
  try {
    const { stdout, stderr } = await execFileAsync(bin, [...args, '-C', options.repoRoot], {
      cwd: options.repoRoot,
      timeout: options.timeoutMs ?? 20_000,
      maxBuffer: 32 * 1024 * 1024,
      encoding: 'utf8',
      env: { ...process.env, ...options.env, TSPEC_DIR: planningDir },
    });
    return { stdout, stderr, exitStatus: 0 };
  } catch (error) {
    const failed = error as NodeJS.ErrnoException & { stdout?: string; stderr?: string; killed?: boolean };
    if (failed.killed || failed.code === 'ETIMEDOUT') {
      throw new BridgeReadError('unavailable', `${TSPEC_BIN} ${args.join(' ')} timed out`);
    }
    if (failed.code === 'ENOENT') {
      throw new BridgeReadError('unavailable', `${bin} is not installed`);
    }
    return {
      stdout: failed.stdout ?? '',
      stderr: failed.stderr ?? '',
      exitStatus: typeof failed.code === 'number' ? failed.code : null,
    };
  }
}

function firstStatus(stdout: string): { severity: string; code: string; message: string } | undefined {
  try {
    return (JSON.parse(stdout) as { status?: Array<{ severity: string; code: string; message: string }> }).status?.[0];
  } catch {
    return undefined;
  }
}

export async function readTspecTaskGraph(options: TspecRunOptions): Promise<TspecTaskGraphDocument> {
  if (!isChangeId(options.changeId)) {
    throw new BridgeReadError('openspec_unreadable', `invalid change id: ${options.changeId}`);
  }
  const args = ['task', 'graph', '--change', options.changeId, '--full', '--json'];
  const run = await runTspec(args, options);
  if (!run.stdout.trim()) {
    throw new BridgeReadError(
      'openspec_unreadable',
      `${TSPEC_BIN} ${args.join(' ')} printed nothing`,
      run.stderr.trim().slice(0, 2000),
    );
  }
  let parsed: TspecTaskGraphDocument;
  try {
    parsed = JSON.parse(run.stdout) as TspecTaskGraphDocument;
  } catch {
    throw new BridgeReadError(
      'openspec_unreadable',
      `${TSPEC_BIN} ${args.join(' ')} did not print JSON`,
      run.stdout.trim().slice(0, 2000),
    );
  }
  const status = parsed.status?.[0] ?? firstStatus(run.stdout);
  if (status) {
    const kind: BridgeErrorKind = /not found/i.test(status.message)
      ? 'change_not_found'
      : status.code === 'task_error' || status.code === 'task_document_invalid'
        ? 'task_document_invalid'
        : 'openspec_unreadable';
    throw new BridgeReadError(kind, status.message, status.code);
  }
  if (!parsed.graph?.nodes) {
    throw new BridgeReadError(
      'openspec_unreadable',
      `${TSPEC_BIN} ${args.join(' ')} answered no graph.nodes`,
      run.stdout.trim().slice(0, 2000),
    );
  }
  return parsed;
}

export async function listTspecChanges(options: ExecOptions): Promise<string[]> {
  const run = await runTspec(['list', '--json'], options);
  try {
    const parsed = JSON.parse(run.stdout) as { changes?: Array<string | { id?: string; name?: string }> };
    return (parsed.changes ?? [])
      .map((change) => (typeof change === 'string' ? change : (change.id ?? change.name ?? '')))
      .filter(Boolean);
  } catch {
    return [];
  }
}

const TASK_STATES = new Set(['TODO', 'DOING', 'WAITING', 'DONE', 'CANCELLED', 'ABORTED']);
const STATE_BY_ID = { PENDING: 'TODO', DONE: 'DONE' } as const;

function taskState(value: string | undefined, fallback: 'TODO' | 'DOING' = 'TODO'): TaskDocumentNode['state'] {
  if (value && TASK_STATES.has(value)) return value as TaskDocumentNode['state'];
  if (value && value in STATE_BY_ID) return STATE_BY_ID[value as keyof typeof STATE_BY_ID];
  return fallback;
}

export function toTaskDocument(doc: TspecTaskGraphDocument, planningDir = DEFAULT_PLANNING_DIR): TaskDocument {
  const graph = doc.graph!;
  const nodeById = new Map(graph.nodes!.map((node) => [node.id, node]));
  const rootIds = (graph.rootIds ?? []).filter((id) => nodeById.has(id));
  const nodes: TaskDocumentNode[] = graph.nodes!.map((node) => ({
    id: node.id,
    parentId: node.parentId ?? null,
    childIds: node.childIds ?? [],
    kind: node.role === 'leaf' ? 'leaf' : 'scope',
    title: node.title,
    state: taskState(node.state),
    materializedState: node.materializedState ? taskState(node.materializedState) : undefined,
    taskRole: node.taskRole ?? null,
    driver: node.driver ?? null,
    files: node.files ?? [],
    resources: node.resources ?? [],
    dependsOn: node.dependencies ?? [],
  }));
  for (const rootId of rootIds) {
    const root = nodes.find((node) => node.id === rootId);
    if (root) root.parentId = doc.change;
  }
  const changeNode: TaskDocumentNode = {
    id: doc.change,
    parentId: null,
    childIds: rootIds,
    kind: 'change',
    title: doc.change,
    state: 'DOING',
  };
  const sha = graph.sourceSha256 ?? '';
  const taskDocument: TaskDocument = {
    formatVersion: 1,
    change: doc.change,
    source: {
      path: graph.sourcePath ? `${planningDir}/changes/${doc.change}/${graph.sourcePath}` : undefined,
      sha256: /^[a-f0-9]{64}$/.test(sha) ? sha : undefined,
      taskModel: graph.taskModel,
      validator: 'tspec strict',
    },
    nodes: [changeNode, ...nodes],
    diagnostics: (graph.diagnostics ?? []).map((diagnostic) => ({
      severity: diagnostic.severity === 'error' ? ('error' as const) : ('warning' as const),
      code: diagnostic.code ?? 'tspec_diagnostic',
      message: diagnostic.message ?? '',
      taskIds: [],
    })),
  };
  if (/^[a-f0-9]{64}$/.test(sha)) {
    const cacheRoot = resolveOrgTaskGraphCacheRoot({
      env: process.env,
      platform: process.platform,
      tmpdir: process.env.TMPDIR ?? '/tmp',
    });
    taskDocument.cache = {
      graphPath: resolveOrgTaskGraphCachePath(cacheRoot, sha, process.platform),
      sourceRelativePath: graph.sourcePath ?? 'tasks.org',
      sourceSha256: sha,
      source: 'rebuilt',
      persisted: false,
    };
  }
  return taskDocument;
}

export type TspecArtifacts = {
  proposalOrg?: string;
  designOrg?: string;
  tasksOrg?: string;
  fsms?: { name: string; path: string; content: string }[];
  specs?: Array<{ capability: string; path: string; content: string }>;
};

function isWithinRoot(rootReal: string, candidateReal: string): boolean {
  const rel = path.relative(rootReal, candidateReal);
  return rel === '' || (!rel.startsWith('..') && !path.isAbsolute(rel));
}

async function assertWithinRepo(rootReal: string, file: string): Promise<string> {
  const resolved = await realpath(file);
  if (!isWithinRoot(rootReal, resolved)) {
    throw new BridgeReadError('openspec_unreadable', `refusing path outside repository root: ${path.basename(file)}`);
  }
  return resolved;
}

async function readTextIfPresent(file: string, rootReal: string): Promise<string | undefined> {
  try {
    const resolved = await assertWithinRepo(rootReal, file);
    return await readFile(resolved, 'utf8');
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined;
    throw error;
  }
}

/** tspec nests delta specs as specs/<capability-path>/spec.org; capability paths may contain slashes. */
async function listSpecFiles(
  dir: string,
  relative: string,
  capabilityPrefix: string,
  rootReal: string,
): Promise<Array<{ capability: string; path: string }>> {
  let resolvedDir: string;
  try {
    resolvedDir = await assertWithinRepo(rootReal, dir);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') return [];
    throw error;
  }
  let entries;
  try {
    entries = (await readdir(resolvedDir, { withFileTypes: true })).sort((a, b) => a.name.localeCompare(b.name));
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT' || (error as NodeJS.ErrnoException).code === 'ENOTDIR') {
      return [];
    }
    throw error;
  }
  const out: Array<{ capability: string; path: string }> = [];
  for (const entry of entries) {
    if (entry.name === 'spec.org' || !entry.isDirectory()) continue;
    const childDir = path.join(resolvedDir, entry.name);
    const capability = capabilityPrefix ? `${capabilityPrefix}/${entry.name}` : entry.name;
    const specPath = path.join(childDir, 'spec.org');
    if ((await readTextIfPresent(specPath, rootReal)) !== undefined) {
      out.push({ capability, path: `${relative}/${entry.name}/spec.org` });
    }
    out.push(...(await listSpecFiles(childDir, `${relative}/${entry.name}`, capability, rootReal)));
  }
  return out;
}

export async function readTspecArtifacts(repoRoot: string, changeId: string, planningDir: string): Promise<TspecArtifacts> {
  const rootReal = await realpath(repoRoot);
  const dir = changeDir(repoRoot, changeId, planningDir);
  const relative = `${planningDir}/changes/${changeId}`;
  const artifacts: TspecArtifacts = {};
  for (const name of ARTIFACT_NAMES) {
    const text = await readTextIfPresent(path.join(dir, name), rootReal);
    if (text === undefined) continue;
    if (name === 'proposal.org') artifacts.proposalOrg = text;
    else if (name === 'design.org') artifacts.designOrg = text;
    else if (name === 'tasks.org') artifacts.tasksOrg = text;
  }
  const fsms = new Map<string, { name: string; path: string; content: string }>();
  for (const base of [planningDir, relative]) {
    const fsmDir = path.join(repoRoot, base, 'fsms');
    let entries;
    try {
      entries = await readdir(await assertWithinRepo(rootReal, fsmDir), { withFileTypes: true });
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') continue;
      throw error;
    }
    for (const entry of entries) {
      if (!entry.name.endsWith('.mmd') || (!entry.isFile() && !entry.isSymbolicLink())) continue;
      const content = await readTextIfPresent(path.join(fsmDir, entry.name), rootReal);
      if (content !== undefined) {
        const name = entry.name.slice(0, -4);
        fsms.set(name, { name, path: `${base}/fsms/${entry.name}`, content });
      }
    }
  }
  if (fsms.size) artifacts.fsms = [...fsms.values()].sort((a, b) => a.name.localeCompare(b.name));
  const specs = [];
  for (const base of [planningDir, relative]) {
    const specFiles = await listSpecFiles(path.join(repoRoot, base, 'specs'), `${base}/specs`, '', rootReal);
    for (const spec of specFiles) {
      const content = await readTextIfPresent(path.join(repoRoot, base, 'specs', ...spec.capability.split('/'), 'spec.org'), rootReal);
      if (content !== undefined) specs.push({ capability: spec.capability, path: spec.path, content });
    }
  }
  if (specs.length) artifacts.specs = specs;
  return artifacts;
}

export function toChangeBundle(taskDocument: TaskDocument, artifacts: TspecArtifacts): TspecChangeBundle {
  return {
    taskDocument,
    ...(artifacts.proposalOrg !== undefined ? { proposalOrg: artifacts.proposalOrg } : {}),
    ...(artifacts.designOrg !== undefined ? { designOrg: artifacts.designOrg } : {}),
    ...(artifacts.tasksOrg !== undefined ? { tasksOrg: artifacts.tasksOrg } : {}),
    ...(artifacts.fsms !== undefined ? { fsms: artifacts.fsms } : {}),
    ...(artifacts.specs !== undefined ? { specs: artifacts.specs } : {}),
  };
}

export function buildSpecViews(bundle: TspecChangeBundle): {
  specGraph?: SpecGraph;
  stateMachineGraph?: StateMachineGraph;
} {
  const specs = bundle.specs ?? [];
  return {
    ...(specs.length
      ? { specGraph: specs.length === 1 ? parseSpecOrg(specs[0]!) : buildSpecGraph(specs) }
      : {}),
    ...(bundle.fsms?.[0] ? { stateMachineGraph: parseStateMachineMmd(bundle.fsms[0].content, bundle.fsms[0].path) } : {}),
  };
}
