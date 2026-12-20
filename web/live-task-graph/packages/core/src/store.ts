import { computeDerived, rebuildEdges } from './derive.js';
import type {
  AdmissionFact,
  AgentState,
  ApplyResult,
  AssignmentFact,
  ConflictFact,
  CoreNodeState,
  DecisionRecord,
  EvidenceRecord,
  GraphDelta,
  GraphDocument,
  GraphNode,
  GroupRow,
  NodeWaitInfo,
  RuntimeFact,
  SandboxEnforcementState,
  TaskState,
  WaitFact,
} from './types.js';

const clone = <T>(value: T): T => JSON.parse(JSON.stringify(value)) as T;

function updateNode(
  graph: GraphDocument,
  nodeId: string,
  mutate: (node: GraphNode) => void,
): GraphNode[] {
  return graph.nodes.map((node) => {
    if (node.id !== nodeId) return node;
    const next = clone(node);
    mutate(next);
    return next;
  });
}

function hasNode(graph: GraphDocument, nodeId: string): boolean {
  return graph.nodes.some((node) => node.id === nodeId);
}

function finalize(graph: GraphDocument, delta: GraphDelta, patch: Partial<GraphDocument>): GraphDocument {
  const merged: GraphDocument = {
    ...graph,
    ...patch,
    revision: Math.max(graph.revision, delta.seq),
    stateRevision: Math.max(graph.stateRevision, delta.stateRevision, delta.seq),
    generatedAt: delta.producedAt,
    planVersion: (patch.planVersion ?? delta.planVersion ?? graph.planVersion) as string,
    planSha: (patch.planSha ?? delta.planSha ?? graph.planSha) as string,
  };
  merged.edges = rebuildEdges(merged.nodes, merged.conflicts);
  merged.derived = computeDerived(merged.nodes);
  return merged;
}

export function applyDelta(graph: GraphDocument, delta: GraphDelta): ApplyResult {
  if (delta.type === 'snapshot.required') {
    const reason = typeof delta.payload.reason === 'string' ? delta.payload.reason : 'snapshot_required';
    return { graph, status: 'resync_required', reason };
  }
  if (delta.seq <= graph.stateRevision) {
    return { graph, status: 'duplicate' };
  }
  if (delta.seq !== graph.stateRevision + 1) {
    return { graph, status: 'resync_required', reason: `sequence_gap:${graph.stateRevision}->${delta.seq}` };
  }
  const payload = delta.payload;
  const nodeId = typeof payload.nodeId === 'string' ? payload.nodeId : delta.nodeIds?.[0];

  switch (delta.type) {
    case 'graph.revision': {
      const patch: Partial<GraphDocument> = {};
      if (typeof payload.planSha === 'string') patch.planSha = payload.planSha;
      if (typeof payload.planVersion === 'string') patch.planVersion = payload.planVersion;
      return { graph: finalize(graph, delta, patch), status: 'applied' };
    }
    case 'plan.updated': {
      const removed = new Set(
        (Array.isArray(payload.removedNodes) ? payload.removedNodes : []).map((item) =>
          typeof item === 'string' ? item : (item as GraphNode).id,
        ),
      );
      const changed = new Map(
        (Array.isArray(payload.changedNodes) ? payload.changedNodes : []).map((item) => {
          if (typeof item === 'string') return [item, null] as const;
          const node = item as GraphNode;
          return [node.id, node] as const;
        }),
      );
      const added = (Array.isArray(payload.addedNodes) ? payload.addedNodes : []) as GraphNode[];
      const nodes = graph.nodes
        .filter((node) => !removed.has(node.id))
        .map((node) => {
          if (!changed.has(node.id)) return node;
          const replacement = changed.get(node.id);
          return replacement ? clone(replacement) : clone(node);
        })
        .concat(added.map((node) => clone(node)));
      const conflicts = Array.isArray(payload.conflicts) ? (payload.conflicts as ConflictFact[]) : graph.conflicts;
      const patch: Partial<GraphDocument> = {
        nodes,
        conflicts,
        planVersion: (payload.planVersion as string | undefined) ?? delta.planVersion ?? graph.planVersion,
        planSha: (payload.planSha as string | undefined) ?? delta.planSha ?? graph.planSha,
      };
      if (payload.diff) patch.planDiff = payload.diff as GraphDocument['planDiff'];
      if (Array.isArray(payload.versions)) patch.versions = payload.versions as GraphDocument['versions'];
      if (Array.isArray(payload.timeline)) patch.timeline = payload.timeline as GraphDocument['timeline'];
      return { graph: finalize(graph, delta, patch), status: 'applied' };
    }
    case 'plan.diff': {
      return {
        graph: finalize(graph, delta, {
          ...(payload.diff ? { planDiff: payload.diff as GraphDocument['planDiff'] } : {}),
        }),
        status: 'applied',
      };
    }
    case 'task.state': {
      if (!nodeId || typeof payload.to !== 'string' || !hasNode(graph, nodeId)) return { graph, status: 'ignored' };
      const from = typeof payload.from === 'string' ? payload.from : 'TODO';
      const nodes = updateNode(graph, nodeId, (node) => {
        node.taskState = payload.to as TaskState;
        if (typeof payload.evidenceRef === 'string') {
          const evidence: EvidenceRecord = {
            id: payload.evidenceRef,
            kind: 'task',
            status: payload.to as string,
            at: delta.producedAt,
            detail: `${from} → ${payload.to as string}`,
            label: '任务状态变更',
          };
          node.evidence = [...node.evidence, evidence];
        }
      });
      return { graph: finalize(graph, delta, { nodes }), status: 'applied' };
    }
    case 'node.transitioned': {
      if (!nodeId || typeof payload.to !== 'string' || !hasNode(graph, nodeId)) return { graph, status: 'ignored' };
      const nextState = payload.to as CoreNodeState;
      const resolvedConflictIds = new Set(
        Array.isArray(payload.resolvedConflictIds) ? (payload.resolvedConflictIds as string[]) : [],
      );
      const nodes = updateNode(graph, nodeId, (node) => {
        const runtime: RuntimeFact = node.runtime
          ? clone(node.runtime)
          : {
              runId: String(payload.nodeUuid ?? node.id),
              nodeUuid: typeof payload.nodeUuid === 'string' ? payload.nodeUuid : node.id,
              attempt: Number(payload.attempt ?? 1),
              state: nextState,
              history: [],
            };
        runtime.state = nextState;
        if (typeof payload.revision === 'number') runtime.revision = payload.revision;
        if (typeof payload.attempt === 'number') runtime.attempt = payload.attempt;
        if (typeof payload.deterministicReceipt === 'string') {
          runtime.deterministicReceipt = payload.deterministicReceipt;
        }
        if (payload.waitInfo === null) {
          delete runtime.waitInfo;
          delete runtime.needsAuthority;
        } else if (payload.waitInfo && typeof payload.waitInfo === 'object') {
          const info = payload.waitInfo as NodeWaitInfo;
          runtime.waitInfo = info;
          runtime.needsAuthority = info.wait_reason === 'needs_authority';
        }
        runtime.history = [
          ...(runtime.history ?? []),
          {
            at: delta.producedAt,
            event: typeof payload.event === 'string' ? payload.event : 'node.transitioned',
            state: nextState,
            detail:
              typeof payload.detail === 'string'
                ? payload.detail
                : `${String(payload.from ?? '')} → ${nextState}`,
          },
        ];
        if (payload.wait && typeof payload.wait === 'object') {
          node.wait = payload.wait as WaitFact;
        } else if (nextState === 'active' || nextState === 'completed' || nextState === 'cancelled') {
          delete runtime.park;
          delete runtime.needsAuthority;
          if (node.wait?.type === 'needs_authority' || node.wait?.type === 'approval') {
            node.wait = { type: 'none' };
          }
        }
        node.runtime = runtime;
      });
      const resolvedFacts = graph.conflicts.filter((conflict) => resolvedConflictIds.has(conflict.id));
      const conflicts = graph.conflicts.filter((conflict) => !resolvedConflictIds.has(conflict.id));
      const adjusted = nodes.map((node) => {
        if (!node.admission || !resolvedFacts.length) return node;
        const resolved = resolvedFacts.some((fact) => fact.from === node.id || fact.to === node.id);
        if (!resolved) return node;
        const stillBlocked = conflicts.some(
          (fact) => fact.from === node.id || fact.to === node.id || (node.admission?.holders ?? []).includes(fact.to),
        );
        if (stillBlocked) return node;
        const next = { ...node };
        delete next.admission;
        if (next.wait?.type === 'resource' || next.wait?.type === 'write_conflict') next.wait = { type: 'none' };
        return next;
      });
      return { graph: finalize(graph, delta, { nodes: adjusted, conflicts }), status: 'applied' };
    }
    case 'agent.transitioned': {
      const agentUuid = typeof payload.agentUuid === 'string' ? payload.agentUuid : '';
      const to = typeof payload.to === 'string' ? (payload.to as AgentState) : undefined;
      if (!agentUuid || !to) return { graph, status: 'ignored' };
      const agents = (graph.agents ?? []).map((agent) =>
        agent.agent_uuid === agentUuid
          ? {
              ...agent,
              state: to,
              revision: typeof payload.revision === 'number' ? payload.revision : agent.revision + 1,
            }
          : agent,
      );
      const nodes = graph.nodes.map((node) =>
        node.runtime?.agentUuid === agentUuid
          ? { ...node, runtime: { ...node.runtime, agentState: to } }
          : node,
      );
      return { graph: finalize(graph, delta, { agents, nodes }), status: 'applied' };
    }
    case 'agent.sandbox': {
      const agentUuid = typeof payload.agentUuid === 'string' ? payload.agentUuid : '';
      const sandboxState = payload.sandboxState as SandboxEnforcementState | undefined;
      if (!agentUuid || !sandboxState || typeof sandboxState !== 'object') return { graph, status: 'ignored' };
      const agents = (graph.agents ?? []).map((agent) =>
        agent.agent_uuid === agentUuid
          ? {
              ...agent,
              sandbox_state: sandboxState,
              revision: typeof payload.revision === 'number' ? payload.revision : agent.revision + 1,
            }
          : agent,
      );
      const nodes = graph.nodes.map((node) =>
        node.runtime?.agentUuid === agentUuid
          ? { ...node, runtime: { ...node.runtime, sandboxState } }
          : node,
      );
      return { graph: finalize(graph, delta, { agents, nodes }), status: 'applied' };
    }
    case 'agent.revocation': {
      const agentUuid = typeof payload.agentUuid === 'string' ? payload.agentUuid : '';
      const revocationEpoch = typeof payload.revocationEpoch === 'number' ? payload.revocationEpoch : undefined;
      if (!agentUuid || revocationEpoch === undefined) return { graph, status: 'ignored' };
      const agents = (graph.agents ?? []).map((agent) =>
        agent.agent_uuid === agentUuid
          ? {
              ...agent,
              revocation_epoch: revocationEpoch,
              revision: typeof payload.revision === 'number' ? payload.revision : agent.revision + 1,
            }
          : agent,
      );
      const nodes = graph.nodes.map((node) =>
        node.runtime?.agentUuid === agentUuid
          ? { ...node, runtime: { ...node.runtime, revocationEpoch } }
          : node,
      );
      return { graph: finalize(graph, delta, { agents, nodes }), status: 'applied' };
    }
    case 'group.updated': {
      const group = payload.group as GroupRow | undefined;
      if (!group || typeof group.group_uuid !== 'string') return { graph, status: 'ignored' };
      const existing = graph.groups ?? [];
      const groups = existing.some((item) => item.group_uuid === group.group_uuid)
        ? existing.map((item) => (item.group_uuid === group.group_uuid ? group : item))
        : [...existing, group];
      return { graph: finalize(graph, delta, { groups }), status: 'applied' };
    }
    case 'decision.updated': {
      const decision = payload.decision as DecisionRecord | undefined;
      if (!decision || !decision.key) return { graph, status: 'ignored' };
      const keyOf = (item: DecisionRecord) => `${item.key.owner_agent_uuid}:${item.key.seq}`;
      const targetKey = keyOf(decision);
      const existing = graph.decisions ?? [];
      const decisions = existing.some((item) => keyOf(item) === targetKey)
        ? existing.map((item) => (keyOf(item) === targetKey ? decision : item))
        : [...existing, decision];
      const nodes = graph.nodes.map((node) => {
        if (node.id !== decision.node_uuid && node.runtime?.nodeUuid !== decision.node_uuid) return node;
        if (!node.runtime) return node;
        const needsAuthority = decision.state.state === 'suspended_needs_authority';
        return {
          ...node,
          runtime: {
            ...node.runtime,
            decisionId: decision.short_id ?? `dec-${decision.key.seq}`,
            decisionState: decision.state.state,
            needsAuthority: needsAuthority || node.runtime.needsAuthority,
          },
          ...(needsAuthority
            ? {
                wait: {
                  type: 'needs_authority' as const,
                  reason: decision.state.state === 'suspended_needs_authority' ? decision.state.reason : '需要授权',
                },
              }
            : {}),
        };
      });
      return { graph: finalize(graph, delta, { decisions, nodes }), status: 'applied' };
    }
    case 'run.state': {
      if (!nodeId || typeof payload.to !== 'string' || !hasNode(graph, nodeId)) return { graph, status: 'ignored' };
      const resolvedConflictIds = new Set(
        Array.isArray(payload.resolvedConflictIds) ? (payload.resolvedConflictIds as string[]) : [],
      );
      const nodes = updateNode(graph, nodeId, (node) => {
        const runtime: RuntimeFact = node.runtime
          ? clone(node.runtime)
          : { runId: String(payload.runId ?? ''), attempt: Number(payload.attempt ?? 1), state: payload.to as CoreNodeState, history: [] };
        runtime.state = payload.to as CoreNodeState;
        if (typeof payload.runId === 'string') runtime.runId = payload.runId;
        if (typeof payload.attempt === 'number') runtime.attempt = payload.attempt;
        runtime.history = [
          ...(runtime.history ?? []),
          {
            at: delta.producedAt,
            event: typeof payload.event === 'string' ? payload.event : 'state',
            state: payload.to as string,
            detail: typeof payload.detail === 'string' ? payload.detail : `${String(payload.from ?? '')} → ${String(payload.to)}`,
          },
        ];
        if (payload.evidence && typeof payload.evidence === 'object') {
          const raw = payload.evidence as Record<string, unknown>;
          const evidence: EvidenceRecord = {
            id: String(raw.id ?? `ev-${delta.seq}`),
            kind: String(raw.kind ?? 'acceptance'),
            status: String(raw.status ?? 'pending'),
            label: typeof raw.label === 'string' ? raw.label : undefined,
            detail: typeof raw.detail === 'string' ? raw.detail : undefined,
            at: delta.producedAt,
          };
          node.evidence = [...node.evidence, evidence];
          node.acceptance = node.acceptance.map((item) =>
            evidence.kind === 'acceptance' && evidence.status === 'pass' && item.status === 'pending'
              ? { ...item, status: 'pass' }
              : evidence.kind === 'acceptance' && evidence.status === 'fail' && item.status !== 'pass'
                ? { ...item, status: 'fail' }
                : item,
          );
        }
        if (payload.wait && typeof payload.wait === 'object') {
          node.wait = payload.wait as WaitFact;
        } else if (payload.to === 'active' || payload.to === 'completed' || payload.to === 'cancelled') {
          delete runtime.park;
        }
        if (payload.park && typeof payload.park === 'object') runtime.park = payload.park as RuntimeFact['park'];
        node.runtime = runtime;
      });
      const resolvedFacts = graph.conflicts.filter((conflict) => resolvedConflictIds.has(conflict.id));
      const conflicts = graph.conflicts.filter((conflict) => !resolvedConflictIds.has(conflict.id));
      const adjusted = nodes.map((node) => {
        if (!node.admission || !resolvedFacts.length) return node;
        const resolved = resolvedFacts.some((fact) => fact.from === node.id || fact.to === node.id);
        if (!resolved) return node;
        const stillBlocked = conflicts.some(
          (fact) => fact.from === node.id || fact.to === node.id || (node.admission?.holders ?? []).includes(fact.to),
        );
        if (stillBlocked) return node;
        const next = { ...node };
        delete next.admission;
        if (next.wait?.type === 'resource' || next.wait?.type === 'write_conflict') next.wait = { type: 'none' };
        return next;
      });
      return { graph: finalize(graph, delta, { nodes: adjusted, conflicts }), status: 'applied' };
    }
    case 'run.assigned': {
      if (!nodeId || !hasNode(graph, nodeId)) return { graph, status: 'ignored' };
      const nodes = updateNode(graph, nodeId, (node) => {
        if (payload.runtime && typeof payload.runtime === 'object') {
          node.runtime = { ...(node.runtime ?? { runId: '', attempt: 1, state: 'pending', history: [] }), ...(payload.runtime as RuntimeFact) };
        }
        if (payload.assignment && typeof payload.assignment === 'object') {
          node.assignment = { ...(node.assignment ?? {}), ...(payload.assignment as AssignmentFact) };
        }
      });
      return { graph: finalize(graph, delta, { nodes }), status: 'applied' };
    }
    case 'run.wait':
    case 'run.parked': {
      if (!nodeId || !hasNode(graph, nodeId)) return { graph, status: 'ignored' };
      const nodes = updateNode(graph, nodeId, (node) => {
        if (payload.wait && typeof payload.wait === 'object') node.wait = payload.wait as WaitFact;
        if (payload.park && typeof payload.park === 'object' && node.runtime) {
          node.runtime.park = payload.park as RuntimeFact['park'];
        }
        if (payload.park === null && node.runtime) delete node.runtime.park;
        if (payload.admission === null) delete node.admission;
        else if (payload.admission && typeof payload.admission === 'object') {
          node.admission = payload.admission as AdmissionFact;
        }
      });
      return { graph: finalize(graph, delta, { nodes }), status: 'applied' };
    }
    case 'workspace.changed': {
      const workspaceId = String(payload.workspaceId ?? '');
      const nodes = graph.nodes.map((node) => {
        const workspace = node.assignment?.workspace;
        const matches =
          workspace && (workspace.name === workspaceId || (nodeId !== undefined && node.id === nodeId));
        if (!matches || !workspace || !node.assignment) return node;
        const next = clone(node);
        next.assignment = {
          ...next.assignment,
          workspace: {
            ...workspace,
            ...(typeof payload.status === 'string' ? { status: payload.status } : {}),
            ...(typeof payload.path === 'string' ? { pathPublic: payload.path } : {}),
            ...(typeof payload.branch === 'string' ? { branch: payload.branch } : {}),
          },
        };
        return next;
      });
      return { graph: finalize(graph, delta, { nodes }), status: 'applied' };
    }
    case 'conflict.updated': {
      const conflictId = String(payload.conflictId ?? (payload.conflict as ConflictFact | undefined)?.id ?? '');
      const action = String(payload.action ?? 'updated');
      let conflicts = graph.conflicts;
      if (action === 'resolved' || action === 'removed') {
        conflicts = conflicts.filter((conflict) => conflict.id !== conflictId);
      } else if (payload.conflict && typeof payload.conflict === 'object') {
        const fact = payload.conflict as ConflictFact;
        const id = fact.id || conflictId;
        const exists = conflicts.some((conflict) => conflict.id === id);
        conflicts = exists
          ? conflicts.map((conflict) => (conflict.id === id ? { ...fact, id } : conflict))
          : [...conflicts, { ...fact, id }];
      }
      return { graph: finalize(graph, delta, { conflicts }), status: 'applied' };
    }
    case 'evidence.recorded': {
      if (!nodeId || !payload.evidence || typeof payload.evidence !== 'object' || !hasNode(graph, nodeId)) {
        return { graph, status: 'ignored' };
      }
      const raw = payload.evidence as Record<string, unknown>;
      const record: EvidenceRecord = {
        id: String(raw.id ?? `ev-${delta.seq}`),
        kind: String(raw.kind ?? 'report'),
        status: String(raw.status ?? 'recorded'),
        label: typeof raw.label === 'string' ? raw.label : undefined,
        detail: typeof raw.detail === 'string' ? raw.detail : undefined,
        at: delta.producedAt,
        by: typeof raw.by === 'string' ? raw.by : undefined,
      };
      const nodes = updateNode(graph, nodeId, (node) => {
        node.evidence = [...node.evidence, record];
      });
      const chains = graph.evidenceChains.some((chain) => chain.nodeId === nodeId)
        ? graph.evidenceChains.map((chain) =>
            chain.nodeId === nodeId ? { ...chain, records: [...chain.records, record] } : chain,
          )
        : [...graph.evidenceChains, { nodeId, records: [record] }];
      return { graph: finalize(graph, delta, { nodes, evidenceChains: chains }), status: 'applied' };
    }
    case 'manager.scope': {
      const managerId = String(payload.managerId ?? '');
      const scopeNodeIds = Array.isArray(payload.scopeNodeIds) ? (payload.scopeNodeIds as string[]) : [];
      const managers = graph.managers.some((manager) => manager.id === managerId)
        ? graph.managers.map((manager) => (manager.id === managerId ? { ...manager, scope: scopeNodeIds } : manager))
        : graph.managers;
      const nodes = graph.nodes.map((node) =>
        node.managerId === managerId ? { ...node, assignment: { ...node.assignment, scopeIds: scopeNodeIds } } : node,
      );
      return { graph: finalize(graph, delta, { managers, nodes }), status: 'applied' };
    }
    default:
      return { graph, status: 'ignored' };
  }
}

export type StoreListener = (graph: GraphDocument) => void;

export class GraphStore {
  private graph: GraphDocument;
  private listeners = new Set<StoreListener>();
  private pendingResync: string | null = null;

  constructor(snapshot: GraphDocument) {
    this.graph = snapshot;
  }

  getGraph(): GraphDocument {
    return this.graph;
  }

  getResyncReason(): string | null {
    return this.pendingResync;
  }

  subscribe(listener: StoreListener): () => void {
    this.listeners.add(listener);
    return () => this.listeners.delete(listener);
  }

  applySnapshot(snapshot: GraphDocument): void {
    this.graph = snapshot;
    this.pendingResync = null;
    this.emit();
  }

  resync(snapshot: GraphDocument): void {
    this.applySnapshot(snapshot);
  }

  applyEvent(delta: GraphDelta): ApplyResult {
    const result = applyDelta(this.graph, delta);
    if (result.status === 'applied') {
      this.graph = result.graph;
      this.emit();
    } else if (result.status === 'resync_required') {
      this.pendingResync = result.reason ?? 'resync_required';
    }
    return result;
  }

  private emit(): void {
    for (const listener of this.listeners) listener(this.graph);
  }
}
