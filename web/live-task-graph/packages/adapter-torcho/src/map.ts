import type {
  AgentRow,
  ConflictFact,
  DecisionKey,
  DecisionRecord,
  EvidenceChain,
  GraphDocument,
  GraphNode,
  GroupRow,
  ManagerScope,
  MigrationRecord,
  PlanDiff,
  PlanVersion,
  TimelineEvent,
  WaitFact,
} from '@live-task-graph/core';
import { computeDerived, deriveWait, rebuildEdges } from '@live-task-graph/core';
import type {
  AgentTreeNode,
  AgentTreeValidationResult,
  TorchoConflict,
  TorchoGraphNode,
  TorchoGraphSnapshot,
  TorchoManager,
} from './types.js';

export function formatDecisionShortId(key: DecisionKey): string {
  return `dec-${key.seq}`;
}

export function formatDecisionQualifiedId(agentShort: string, key: DecisionKey): string {
  return `${agentShort}/dec-${key.seq}`;
}

/**
 * Mirrors `core_sm::validate_parent_tree`: validates every non-null
 * `parent_agent_uuid` resolves without dangling pointers or cycles.
 */
export function buildAgentTree(agents: AgentRow[]): AgentTreeValidationResult {
  const byId = new Map<string, AgentRow>();
  for (const agent of agents) byId.set(agent.agent_uuid, agent);

  for (const agent of agents) {
    const visited = new Set<string>([agent.agent_uuid]);
    let cursor = agent.parent_agent_uuid ?? null;
    while (cursor) {
      if (visited.has(cursor)) {
        return {
          ok: false,
          code: 'parent_integrity_error',
          message: `parent_agent_uuid cycle detected involving agent ${agent.agent_uuid}`,
        };
      }
      if (!byId.has(cursor)) {
        return {
          ok: false,
          code: 'parent_integrity_error',
          message: `agent ${agent.agent_uuid} references missing parent_agent_uuid ${cursor}`,
        };
      }
      visited.add(cursor);
      cursor = byId.get(cursor)?.parent_agent_uuid ?? null;
    }
  }

  const childrenMap = new Map<string, AgentRow[]>();
  const roots: AgentRow[] = [];
  for (const agent of agents) {
    const parentId = agent.parent_agent_uuid ?? null;
    if (!parentId) {
      roots.push(agent);
      continue;
    }
    const list = childrenMap.get(parentId) ?? [];
    list.push(agent);
    childrenMap.set(parentId, list);
  }

  const toTreeNode = (agent: AgentRow): AgentTreeNode => ({
    agent,
    children: (childrenMap.get(agent.agent_uuid) ?? []).map(toTreeNode),
  });

  return { ok: true, roots: roots.map(toTreeNode) };
}

export function isNeedsAuthorityWait(
  coreWaitReason?: string | null,
  decision?: DecisionRecord | null,
): boolean {
  return (
    coreWaitReason === 'needs_authority' ||
    decision?.state.state === 'suspended_needs_authority'
  );
}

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

export function mapNode(
  node: TorchoGraphNode,
  managers: TorchoManager[],
  agentsById: Map<string, AgentRow> = new Map(),
  groupsById: Map<string, GroupRow> = new Map(),
  decisionsByNode: Map<string, DecisionRecord[]> = new Map(),
): GraphNode {
  const coreNode = node.coreNode ?? undefined;
  const agent = coreNode?.agent_uuid ? agentsById.get(coreNode.agent_uuid) : undefined;
  const group = coreNode?.group_uuid ? groupsById.get(coreNode.group_uuid) : undefined;
  const nodeDecisions = decisionsByNode.get(node.id) ?? (coreNode ? decisionsByNode.get(coreNode.node_uuid) ?? [] : []);
  const latestDecision = nodeDecisions.at(-1);
  const manager = managers.find((item) => item.id === node.managerId);
  const needsAuthority = isNeedsAuthorityWait(coreNode?.wait?.wait_reason, latestDecision);

  const mapped: GraphNode = {
    id: node.id,
    parentId: node.parentId,
    kind: node.kind,
    title: node.title,
    goal: node.goal,
    action: node.action,
    taskState: node.state,
    taskStateSource: 'openspec',
    runtime: coreNode
      ? {
          nodeUuid: coreNode.node_uuid,
          runId: coreNode.node_uuid,
          attempt: coreNode.attempt,
          revision: coreNode.revision,
          state: coreNode.state,
          queueReservation: coreNode.queue_reservation ?? undefined,
          acceptanceGate: coreNode.acceptance_gate ?? undefined,
          codeWriters: coreNode.code_writers ?? [],
          deterministicReceipt: coreNode.deterministic_receipt ?? undefined,
          waitInfo: coreNode.wait ?? undefined,
          agentUuid: coreNode.agent_uuid ?? undefined,
          agentState: agent?.state,
          parentAgentUuid: agent?.parent_agent_uuid ?? null,
          sandboxState: agent?.sandbox_state,
          windowMode: agent?.window_mode,
          revocationEpoch: agent?.revocation_epoch,
          groupUuid: coreNode.group_uuid ?? undefined,
          groupMode: group?.mode,
          decisionId:
            coreNode.decision_id ??
            (latestDecision ? latestDecision.short_id ?? formatDecisionShortId(latestDecision.key) : undefined),
          decisionState: latestDecision?.state.state,
          needsAuthority,
          roleKind: coreNode.roleKind,
          workRole: coreNode.workRole,
          permission: coreNode.permission,
          agent: agent?.display_name ?? coreNode.agent_uuid ?? undefined,
          model: coreNode.model,
          terminal: coreNode.terminal ?? agent?.terminal_address ?? undefined,
          session: coreNode.session,
          currentAction: coreNode.currentAction,
          panel: agent?.window_mode ?? coreNode.panel,
          reportStatus: coreNode.reportStatus,
          reportLocation: coreNode.reportLocation ?? undefined,
          history: coreNode.history ?? [],
          startedAt: coreNode.startedAt,
        }
      : undefined,
    admission: node.admission ?? undefined,
    wait:
      node.wait ??
      (needsAuthority
        ? {
            type: 'needs_authority',
            reason:
              latestDecision?.state.state === 'suspended_needs_authority'
                ? latestDecision.state.reason
                : coreNode?.wait?.wait_reason ?? '需要授权裁决',
            wake: coreNode?.wait?.release_event ?? 'SignalReady',
          }
        : undefined),
    assignment: {
      managerId: node.managerId ?? undefined,
      managerRunId: manager?.runId,
      scopeIds: manager?.scope,
      workspace: coreNode?.workspace,
      worktreeUuid: agent?.worktree_uuid ?? undefined,
      agentUuid: coreNode?.agent_uuid ?? undefined,
      parentAgentUuid: agent?.parent_agent_uuid ?? null,
      groupUuid: coreNode?.group_uuid ?? undefined,
      groupMode: group?.mode,
    },
    files: node.files ?? [],
    resources: node.resources ?? [],
    dependsOn: node.dependsOn ?? [],
    acceptance: (node.acceptance ?? []).map((item, index) => ({
      id: item.id ?? `ac-${node.id}-${index + 1}`,
      text: item.text,
      command: item.command ?? item.cmd ?? '',
      status: item.status ?? 'pending',
      detail: item.detail,
    })),
    evidence: node.evidence ?? [],
    artifacts: node.artifacts ?? [],
    managerId: node.managerId ?? null,
    domain: node.domain ?? null,
    roleHint: node.roleHint ?? null,
  };
  return mapped;
}

export function mapTorchoSnapshot(snapshot: TorchoGraphSnapshot): GraphDocument {
  const managers = managerList(snapshot.managers);
  const agents = snapshot.agents ?? [];
  const groups = snapshot.groups ?? [];
  const decisions = (snapshot.decisions ?? []).map((decision) => ({
    ...decision,
    short_id: decision.short_id ?? formatDecisionShortId(decision.key),
  }));
  const agentsById = new Map(agents.map((agent) => [agent.agent_uuid, agent]));
  const groupsById = new Map(groups.map((group) => [group.group_uuid, group]));
  const decisionsByNode = new Map<string, DecisionRecord[]>();
  for (const decision of decisions) {
    const list = decisionsByNode.get(decision.node_uuid) ?? [];
    list.push(decision);
    decisionsByNode.set(decision.node_uuid, list);
  }

  const nodes = snapshot.nodes.map((node) =>
    mapNode(node, managers, agentsById, groupsById, decisionsByNode),
  );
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
      bridge: 'readonly-local',
      taskModel: change.taskModel,
      validator: change.validator,
      repo: change.repo,
      branch: change.branch,
    },
    ...(snapshot.cache ? { cache: snapshot.cache } : {}),
    ...(snapshot.newlyReady ? { newlyReady: snapshot.newlyReady } : {}),
    ...(snapshot.blockedDownstream ? { blockedDownstream: snapshot.blockedDownstream } : {}),
    ...(snapshot.specGraph ? { specGraph: snapshot.specGraph } : {}),
    ...(snapshot.stateMachineGraph ? { stateMachineGraph: snapshot.stateMachineGraph } : {}),
    ...(snapshot.stateMachineGraphs ? { stateMachineGraphs: snapshot.stateMachineGraphs } : {}),
    ...(snapshot.artifacts ? { artifacts: snapshot.artifacts } : {}),
    agents,
    groups,
    decisions,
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
