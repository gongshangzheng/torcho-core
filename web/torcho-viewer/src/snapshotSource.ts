import { accessSync, constants, realpathSync } from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

export const SNAPSHOT_SCHEMA_VERSION = 1 as const;
export const TSPEC_BIN = 'tspec';
export const ORG_TASK_GRAPH_SPECIFIER = 'torcho-spec/org-task-graph';
export const DEFAULT_PLANNING_DIR = '.torcho/tspec';

export type SnapshotSourceOptions = {
  cwd: string;
  changeId: string;
  /** Planning directory relative to cwd; defaults to TSPEC_DIR, then .torcho/tspec. */
  planningDir?: string;
  env?: NodeJS.ProcessEnv;
  tspecBin?: string;
};

export class SnapshotReadError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = 'SnapshotReadError';
    this.status = status;
  }
}

export function isChangeId(value: string): boolean {
  return /^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(value);
}

export type SnapshotNode = {
  id: string;
  parentId?: string;
  kind: string;
  title: string;
  status?: string;
  data?: Record<string, unknown>;
};

export type SnapshotEdge = { id: string; from: string; to: string; kind: string; data?: Record<string, unknown> };

export type Snapshot = {
  schemaVersion: typeof SNAPSHOT_SCHEMA_VERSION;
  change: { id: string; title: string };
  revision: string;
  nodes: SnapshotNode[];
  edges: SnapshotEdge[];
};

type TspecTaskGraph = {
  sourceSha256?: string;
  nodes: Array<{
    id: string;
    title: string;
    state?: string;
    role?: string;
    parentId?: string;
    dependencies?: string[];
    files?: string[];
    [key: string]: unknown;
  }>;
  edges: Array<{ fromTaskId: string; toTaskId: string; kind: string; resolved?: boolean }>;
};

/**
 * Rewraps `loadProjectedOrgTaskGraph` output into the spec-viz snapshot envelope. Every node and edge
 * field tspec produced is passed through unchanged inside `data`; the host derives no graph facts.
 */
export function wrapSnapshot(taskGraphJson: unknown, changeId: string): Snapshot {
  const graph = (taskGraphJson as { graph?: TspecTaskGraph } | null)?.graph;
  if (!graph || !Array.isArray(graph.nodes) || !Array.isArray(graph.edges)) {
    throw new SnapshotReadError(502, 'tspec org-task-graph output has no nodes or edges');
  }
  const root = graph.nodes.find((node) => node.parentId === undefined);
  return {
    schemaVersion: SNAPSHOT_SCHEMA_VERSION,
    change: { id: changeId, title: root?.title ?? changeId },
    revision: graph.sourceSha256 ?? '',
    nodes: graph.nodes.map(({ id, title, state, role, parentId, ...data }) => ({
      id,
      title,
      kind: role ?? 'task',
      ...(parentId !== undefined ? { parentId } : {}),
      ...(state !== undefined ? { status: state } : {}),
      data,
    })),
    edges: graph.edges.map(({ fromTaskId, toTaskId, kind, ...data }, index) => ({
      id: `dep-${index}:${fromTaskId}>${toTaskId}`,
      from: fromTaskId,
      to: toTaskId,
      kind,
      data,
    })),
  };
}

type OrgTaskGraphModule = {
  loadProjectedOrgTaskGraph(options: {
    changeDir: string;
    sourcePath: string;
    mode?: 'readonly' | 'refresh';
  }): Promise<{ missing: true } | { missing: false; graph: TspecTaskGraph }>;
};

type ModuleOptions = { env?: NodeJS.ProcessEnv; tspecBin?: string };

function findExecutable(command: string, env: NodeJS.ProcessEnv): string | undefined {
  if (command.includes(path.sep) || path.isAbsolute(command)) {
    const resolved = path.resolve(command);
    try {
      accessSync(resolved, constants.X_OK);
      return resolved;
    } catch {
      return undefined;
    }
  }
  const pathValue = env.PATH ?? '';
  const suffixes = process.platform === 'win32' ? ['', '.cmd', '.exe', '.bat'] : [''];
  for (const dir of pathValue.split(path.delimiter)) {
    if (!dir) continue;
    for (const suffix of suffixes) {
      const candidate = path.join(dir, `${command}${suffix}`);
      try {
        accessSync(candidate, constants.X_OK);
        return candidate;
      } catch {
        continue;
      }
    }
  }
  return undefined;
}

function resolveModuleFromBin(relativePath: string, bin: string, env: NodeJS.ProcessEnv): string {
  const executable = findExecutable(bin, env);
  if (!executable) {
    throw new SnapshotReadError(502, `cannot locate tspec executable '${bin}' to load ${relativePath}`);
  }
  const packageRoot = path.resolve(path.dirname(realpathSync(executable)), '..');
  return pathToFileURL(path.join(packageRoot, 'dist', relativePath)).href;
}

/**
 * Loads one module from the installed torcho-spec package, resolved from TSPEC_BIN or `tspec` on PATH.
 * The host uses this to run tspec's own parsers and pass their output through unchanged.
 */
export async function loadTspecCoreModule<T>(relativePath: string, options: ModuleOptions): Promise<T> {
  const env = options.env ?? process.env;
  const explicitBin = options.tspecBin ?? env.TSPEC_BIN;
  return (await import(resolveModuleFromBin(relativePath, explicitBin ?? TSPEC_BIN, env))) as T;
}

async function loadOrgTaskGraphModule(options: SnapshotSourceOptions): Promise<OrgTaskGraphModule> {
  const env = options.env ?? process.env;
  const explicitBin = options.tspecBin ?? env.TSPEC_BIN;
  let loaded: unknown;
  if (explicitBin) {
    loaded = await loadTspecCoreModule<OrgTaskGraphModule>('core/org-task-graph.js', options);
  } else {
    try {
      const specifier = ORG_TASK_GRAPH_SPECIFIER;
      loaded = await import(specifier);
    } catch (error) {
      if ((error as { code?: string }).code !== 'ERR_MODULE_NOT_FOUND') throw error;
      loaded = await loadTspecCoreModule<OrgTaskGraphModule>('core/org-task-graph.js', options);
    }
  }
  if (typeof (loaded as Partial<OrgTaskGraphModule> | null)?.loadProjectedOrgTaskGraph !== 'function') {
    throw new SnapshotReadError(502, `${ORG_TASK_GRAPH_SPECIFIER} does not export loadProjectedOrgTaskGraph`);
  }
  return loaded as OrgTaskGraphModule;
}

/** Loads one change graph via torcho-spec's org-task-graph module in readonly mode and wraps it. */
export async function loadSnapshot(options: SnapshotSourceOptions): Promise<Snapshot> {
  if (!isChangeId(options.changeId)) throw new SnapshotReadError(400, `invalid change id: ${options.changeId}`);
  const env = options.env ?? process.env;
  const planningRoot = path.resolve(options.cwd, options.planningDir ?? env.TSPEC_DIR ?? DEFAULT_PLANNING_DIR);
  const changeDir = path.join(planningRoot, 'changes', options.changeId);
  try {
    const mod = await loadOrgTaskGraphModule(options);
    const result = await mod.loadProjectedOrgTaskGraph({
      changeDir,
      sourcePath: 'tasks.org',
      mode: 'readonly',
    });
    if (result.missing) {
      throw new SnapshotReadError(404, `change not found: ${options.changeId}`);
    }
    return wrapSnapshot({ graph: result.graph }, options.changeId);
  } catch (error) {
    if (error instanceof SnapshotReadError) throw error;
    const message = error instanceof Error ? error.message : String(error);
    throw new SnapshotReadError(/not found/i.test(message) ? 404 : 502, message);
  }
}
