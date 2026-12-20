import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import type { AdmissionFact, CoreNodeState, StateEvent } from '@live-task-graph/core';
import type { TorchoCoreNodeRuntime, TorchoGraphSnapshot, TorchoGraphNode, TorchoTimelineEvent } from '@live-task-graph/adapter-torcho';

const execFileAsync = promisify(execFile);

export const TORCHO_BIN = 'torcho';
export const DEFAULT_POLL_MS = 2_000;

export type TorchoPollOptions = {
  repoRoot: string;
  changeId: string;
  pollMs?: number;
  timeoutMs?: number;
  env?: Record<string, string | undefined>;
};

export type TorchoRunRecord = {
  run_id: string;
  attempt: number;
  state: CoreNodeState;
  wait?: { wait_reason: string; wait_owner: string; release_event: string; return_point: string } | null;
  park_cause?: string | null;
  role?: string;
  work_role?: string | null;
  task?: { change: string; leaf: string; source?: string; title?: string | null };
  machine?: string | null;
  terminal?: string | null;
  workspace_id?: string | null;
  repo_id?: string | null;
  rounds?: Array<{ round: number; state: string; ended_ms?: number }>;
  history?: Array<{ at_ms?: number; event?: string; from?: string; to?: string }>;
  created_ms?: number;
  updated_ms?: number;
};

export type TorchoGraphLeaf = {
  id: string;
  title: string;
  state: string;
  readiness: string;
  startable: boolean;
  blocked_by?: Array<{ dependencyId: string; reason: string }>;
  conflicts?: Array<{ candidate: string; holder: string | { run_id?: string }; wait?: string | null }>;
  run?: string;
  run_state?: string;
  admission: string;
  reason?: string;
  detail?: string;
};

export type TorchoGraphReport = {
  change: string;
  repo_id: string;
  evaluated_ms: number;
  leaves?: TorchoGraphLeaf[];
  counts?: Record<string, number>;
  refusal?: { kind: string; message: string; hint: string } | null;
  status?: Array<{ severity: string; code: string; message: string }>;
};

export type TorchoReadResult<T> = { ok: true; value: T } | { ok: false; message: string };

type ExecOptions = Omit<TorchoPollOptions, 'changeId'>;

async function runTorcho(args: string[], options: ExecOptions): Promise<TorchoReadResult<string>> {
  const bin = options.env?.TORCHO_BIN ?? process.env.TORCHO_BIN ?? TORCHO_BIN;
  try {
    const { stdout } = await execFileAsync(bin, [...args, '--json'], {
      cwd: options.repoRoot,
      timeout: options.timeoutMs ?? 20_000,
      maxBuffer: 32 * 1024 * 1024,
      encoding: 'utf8',
      env: { ...process.env, ...options.env },
    });
    return { ok: true, value: stdout };
  } catch (error) {
    const failed = error as NodeJS.ErrnoException & { stdout?: string; killed?: boolean };
    if (failed.code === 'ENOENT') return { ok: true, value: '' };
    if (failed.killed) return { ok: false, message: `${bin} ${args.join(' ')} timed out` };
    if (failed.stdout?.trim()) return { ok: true, value: failed.stdout };
    return { ok: false, message: `${bin} ${args.join(' ')} failed: ${failed.message}` };
  }
}

function parseJson(stdout: string): unknown {
  return stdout.trim() ? JSON.parse(stdout) : {};
}

export async function readTorchoRuns(options: ExecOptions): Promise<TorchoReadResult<TorchoRunRecord[]>> {
  const run = await runTorcho(['ls'], options);
  if (!run.ok) return run;
  try {
    const parsed = parseJson(run.value) as { runs?: TorchoRunRecord[] };
    return { ok: true, value: Array.isArray(parsed.runs) ? parsed.runs : [] };
  } catch {
    return { ok: false, message: 'torcho ls printed non-JSON output' };
  }
}

export async function readTorchoGraph(options: TorchoPollOptions): Promise<TorchoReadResult<TorchoGraphReport>> {
  const run = await runTorcho(['graph', options.changeId, options.repoRoot], options);
  if (!run.ok) return run;
  if (!run.value.trim()) return { ok: true, value: { change: options.changeId, repo_id: '', evaluated_ms: 0, leaves: [] } };
  let parsed: TorchoGraphReport;
  try {
    parsed = parseJson(run.value) as TorchoGraphReport;
  } catch {
    return { ok: false, message: 'torcho graph printed non-JSON output' };
  }
  const status = parsed.status?.[0];
  if (status) return { ok: false, message: status.message };
  if (!parsed.leaves) return { ok: false, message: 'torcho graph answered no leaves' };
  return { ok: true, value: parsed };
}

export type TorchoPollResult = {
  runs: TorchoRunRecord[];
  report: TorchoGraphReport | null;
  reportError: string | null;
};

export async function pollTorcho(options: TorchoPollOptions): Promise<TorchoPollResult> {
  const [runs, graph] = await Promise.all([readTorchoRuns(options), readTorchoGraph(options)]);
  if (!runs.ok) return { runs: [], report: null, reportError: runs.message };
  if (!graph.ok) return { runs: runs.value, report: null, reportError: graph.message };
  return { runs: runs.value, report: graph.value, reportError: null };
}

function runtimeOf(run: TorchoRunRecord): TorchoCoreNodeRuntime {
  const history: StateEvent[] = (run.history ?? []).map((edge, index) => ({
    seq: index + 1,
    at: typeof edge.at_ms === 'number' ? new Date(edge.at_ms).toISOString() : '',
    event: (edge.event ?? 'unknown') as StateEvent['event'],
    from: edge.from ?? 'pending',
    to: edge.to ?? run.state,
  }));
  return {
    node_uuid: run.run_id,
    revision: run.attempt,
    state: run.state,
    attempt: run.attempt,
    wait: run.wait ?? null,
    terminal: run.terminal ?? undefined,
    roleKind: run.role,
    workRole: run.work_role ?? undefined,
    startedAt: run.created_ms ? new Date(run.created_ms).toISOString() : undefined,
    history,
  };
}

function holderRunId(holder: string | { run_id?: string }): string {
  return typeof holder === 'string' ? holder : (holder.run_id ?? '');
}

function admissionKindOf(value: string): AdmissionFact['kind'] {
  if (
    value === 'resource_conflict' ||
    value === 'write_domain_conflict' ||
    value === 'resource_pressure' ||
    value === 'window_full' ||
    value === 'stale_view'
  ) {
    return value;
  }
  return 'write_domain_conflict';
}

export function joinTorchoFacts(
  snapshot: TorchoGraphSnapshot,
  poll: TorchoPollResult,
): { nodes: TorchoGraphNode[]; events: TorchoTimelineEvent[]; conflicts: NonNullable<TorchoGraphSnapshot['conflicts']> } {
  const runsByLeaf = new Map<string, TorchoRunRecord[]>();
  for (const run of poll.runs) {
    if (run.task?.change !== snapshot.change.id) continue;
    const list = runsByLeaf.get(run.task.leaf) ?? [];
    list.push(run);
    runsByLeaf.set(run.task.leaf, list);
  }
  const leafById = new Map((poll.report?.leaves ?? []).map((leaf) => [leaf.id, leaf]));

  const nodes = snapshot.nodes.map((node): TorchoGraphNode => {
    if (node.kind !== 'leaf') return { ...node, coreNode: node.coreNode ?? null };
    const leaf = leafById.get(node.id);
    const latestRun = runsByLeaf.get(node.id)?.at(-1);
    const blocked = leaf?.readiness === 'blocked';
    const admission: AdmissionFact | null = leaf
      ? {
          blocked,
          kind: admissionKindOf(leaf.admission),
          detail: leaf.reason ?? leaf.detail,
          holders: (leaf.conflicts ?? []).map((conflict) => holderRunId(conflict.holder)),
        }
      : null;
    return { ...node, coreNode: latestRun ? runtimeOf(latestRun) : null, admission };
  });

  const conflicts: NonNullable<TorchoGraphSnapshot['conflicts']> = [];
  for (const leaf of poll.report?.leaves ?? []) {
    for (const conflict of leaf.conflicts ?? []) {
      conflicts.push({
        id: `conflict:${conflict.candidate}->${leaf.id}:write`,
        from: conflict.candidate,
        to: leaf.id,
        kind: 'write',
        label: leaf.reason ?? 'write conflict',
        holders: [holderRunId(conflict.holder)].filter(Boolean),
        ...(conflict.wait ? { waitCommand: conflict.wait } : {}),
      });
    }
  }

  const events: TorchoTimelineEvent[] = poll.runs
    .filter((run) => run.task?.change === snapshot.change.id && run.task)
    .flatMap((run) =>
      (run.history ?? []).map((edge) => ({
        at: typeof edge.at_ms === 'number' ? new Date(edge.at_ms).toISOString() : snapshot.generatedAt,
        kind: edge.event ?? 'transition',
        title: `${run.task!.leaf}: ${edge.from ?? '?'} -> ${edge.to ?? '?'}`,
        node: run.task!.leaf,
        actor: run.run_id,
      })),
    )
    .sort((a, b) => a.at.localeCompare(b.at));

  return { nodes, events, conflicts };
}
