import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

const execFileAsync = promisify(execFile);

export const SNAPSHOT_SCHEMA_VERSION = 1 as const;
export const TSPEC_BIN = 'tspec';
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
 * Rewraps `tspec task graph --json` into the spec-viz snapshot envelope. Every node and edge
 * field tspec produced is passed through unchanged inside `data`; the host derives no graph facts.
 */
export function wrapSnapshot(taskGraphJson: unknown, changeId: string): Snapshot {
  const graph = (taskGraphJson as { graph?: TspecTaskGraph } | null)?.graph;
  if (!graph || !Array.isArray(graph.nodes) || !Array.isArray(graph.edges)) {
    throw new SnapshotReadError(502, 'tspec task graph output has no nodes or edges');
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

/** Runs tspec once and returns the wrapped snapshot. Stdout is parsed; stderr is surfaced on failure. */
export async function loadSnapshot(options: SnapshotSourceOptions): Promise<Snapshot> {
  if (!isChangeId(options.changeId)) throw new SnapshotReadError(400, `invalid change id: ${options.changeId}`);
  const env = options.env ?? process.env;
  const bin = options.tspecBin ?? env.TSPEC_BIN ?? TSPEC_BIN;
  try {
    const { stdout } = await execFileAsync(
      bin,
      ['task', 'graph', '--change', options.changeId, '--json'],
      { cwd: options.cwd, env: { ...env, TSPEC_DIR: options.planningDir ?? env.TSPEC_DIR ?? DEFAULT_PLANNING_DIR }, maxBuffer: 32 * 1024 * 1024 },
    );
    return wrapSnapshot(JSON.parse(stdout), options.changeId);
  } catch (error) {
    const failure = error as { stderr?: string; stdout?: string; code?: string | number };
    const message = (failure.stderr || failure.stdout || '').trim() || failure.code?.toString() || 'tspec task graph failed';
    throw new SnapshotReadError(/not found/i.test(message) ? 404 : 502, message);
  }
}
