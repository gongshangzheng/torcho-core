import type {
  ConflictFact,
  EvidenceChain,
  GraphDocument,
  GraphNode,
  ManagerScope,
  RunState,
  MigrationRecord,
  PlanDiff,
  PlanVersion,
  TimelineEvent,
  WaitFact,
} from '@live-task-graph/core';
import { computeDerived, deriveWait, rebuildEdges } from '@live-task-graph/core';
import type {
  TorchoConflict,
  TorchoGraphNode,
  TorchoGraphSnapshot,
  TorchoManager,
} from './types.js';

function managerList(managers: TorchoGraphSnapshot['managers']): TorchoManager[] {
  if (!managers) return [];
  return Array.isArray(managers) ? managers : Object.values(managers);
}

export function mapManagers(managers: TorchoGraphSnapshot['managers']): ManagerScope[] {
  return managerList(managers).map((manager) => ({ ...manager }));
}

export function mapConflicts(conflicts: TorchoConflict[] = []): ConflictFact[] {
  return conflicts.map((conflict) => ({
    ...conflict,
    id: conflict.id ?? `conflict:${conflict.from}->${conflict.to}:${conflict.kind}`,
  }));
}

export function mapNode(node: TorchoGraphNode, managers: TorchoManager[]): GraphNode {
  const run = node.run ?? undefined;
  const manager = managers.find((item) => item.id === (node.managerId ?? run?.managerId));
  const mapped: GraphNode = {
    id: node.id,
    position: node.position,
    parentId: node.parentId,
    kind: node.kind,
    title: node.title,
    goal: node.goal,
    action: node.action,
    taskState: node.state,
    taskStateSource: 'openspec',
    runtime: run
      ? {
          runId: run.id,
          attempt: run.attempt,
          state: run.state as RunState,
          roleKind: run.roleKind,
          workRole: run.workRole,
          permission: run.permission,
          agent: run.agent,
          model: run.model,
          terminal: run.terminal,
          session: run.session,
          currentAction: run.currentAction,
          survival: run.survival,
          reclaimPolicy: run.reclaimPolicy,
          panel: run.panel,
          reportStatus: run.reportStatus,
          reportLocation: run.reportLocation ?? undefined,
          park: run.park,
          history: run.history ?? [],
          round: run.round,
          rounds: run.rounds,
          startedAt: run.startedAt,
        }
      : undefined,
    admission: node.admission ?? undefined,
    wait: node.wait,
    assignment: {
      managerId: node.managerId ?? run?.managerId ?? undefined,
      managerRunId: manager?.runId,
      scopeIds: manager?.scope,
      workspace: run?.workspace,
      lease:
        run?.lease && 'generation' in run.lease && typeof run.lease.generation === 'number'
          ? {
              id: String(run.lease.id ?? ''),
              generation: run.lease.generation,
              mode: run.lease.mode ?? 'read',
              verification: run.lease.verification ?? 'released',
              expiresAt: run.lease.expiresAt,
              expiresIn: run.lease.expiresIn,
            }
          : undefined,
    },
    files: node.files ?? [],
    resources: node.resources ?? [],
    dependsOn: node.dependsOn ?? [],
    acceptance: (node.acceptance ?? []).map((item, index) => ({
      id: item.id ?? `ac-${node.position}-${index + 1}`,
      text: item.text,
      command: item.command ?? item.cmd ?? '',
      status: item.status ?? 'pending',
      detail: item.detail,
    })),
    evidence: node.evidence ?? [],
    artifacts: node.artifacts ?? [],
    managerId: node.managerId ?? run?.managerId ?? null,
    domain: node.domain ?? null,
    roleHint: node.roleHint ?? null,
  };
  return mapped;
}

export function mapTorchoSnapshot(snapshot: TorchoGraphSnapshot): GraphDocument {
  const managers = managerList(snapshot.managers);
  const nodes = snapshot.nodes.map((node) => mapNode(node, managers));
  const withWaits: GraphNode[] = nodes.map((node) => {
    const wait: WaitFact = node.wait ?? deriveWait(node, nodes);
    return { ...node, wait };
  });
  const conflicts = mapConflicts(snapshot.conflicts);
  const edges = rebuildEdges(withWaits, conflicts);
  const derived = computeDerived(withWaits);
  const timeline: TimelineEvent[] = (snapshot.events ?? []).map((event) => ({
    at: event.at,
    kind: event.kind,
    title: event.title,
    detail: event.detail,
    node: event.node,
    actor: event.actor,
  }));
  const evidenceChains: EvidenceChain[] = withWaits
    .filter((node) => node.evidence.length > 0)
    .map((node) => ({ nodeId: node.id, records: node.evidence }));
  const change = snapshot.change;
  return {
    protocolVersion: 1,
    id: change.id,
    title: change.title,
    revision: snapshot.stateRevision,
    planVersion: snapshot.planVersion ?? change.planVersion ?? 'v1',
    planSha: change.planSha ?? '',
    stateRevision: snapshot.stateRevision,
    generatedAt: snapshot.generatedAt,
    redaction: {
      enabled: snapshot.redacted ?? false,
      manifest: snapshot.redactionManifest ?? [],
    },
    source: {
      adapter: 'torcho',
      taskModel: change.taskModel,
      validator: change.validator,
      repo: change.repo,
      branch: change.branch,
    },
    nodes: withWaits,
    edges,
    conflicts,
    managers: mapManagers(snapshot.managers),
    timeline,
    planDiff: snapshot.diff as PlanDiff | undefined,
    versions: (snapshot.versions ?? []) as PlanVersion[],
    migration: snapshot.migration as MigrationRecord | undefined,
    evidenceChains,
    derived,
    redacted: snapshot.redacted,
    redactionManifest: snapshot.redactionManifest,
    change: { ...change, snapshotId: snapshot.snapshotId, resourceWindow: change.resourceWindow },
  };
}
