import { describe, expect, it } from 'vitest';
import { GraphStore, applyDelta } from '../src/index.js';
import type { AgentRow, DecisionRecord, GraphDelta, GroupRow } from '../src/index.js';
import { leaf, makeDoc, scope } from './helpers.js';

const delta = (seq: number, type: GraphDelta['type'], payload: Record<string, unknown> = {}, extra: Partial<GraphDelta> = {}): GraphDelta => ({
  seq,
  stateRevision: seq,
  producedAt: `2026-12-17T10:00:${String(seq).padStart(2, '0')}Z`,
  type,
  payload,
  ...extra,
});

function sampleAgent(): AgentRow {
  return {
    agent_uuid: 'agent-1',
    display_name: 'executor-1',
    revision: 1,
    state: 'active',
    parent_agent_uuid: 'agent-root',
    node_queue: [],
    inbox: [],
    revocation_epoch: 1,
    sandbox_state: { state: 'enforced', backend: 'seatbelt', max_revocation_epoch: 1, active_grant_ids: ['g1'] },
    window_mode: 'visible',
  };
}

function docWithCoreNode() {
  return makeDoc([
    scope('change'),
    scope('1'),
    leaf('1.1', { taskState: 'DONE' }),
    leaf('1.2', {
      taskState: 'DOING',
      dependsOn: ['1.1'],
      runtime: {
        runId: 'node-12',
        nodeUuid: 'node-12',
        attempt: 1,
        revision: 1,
        state: 'active',
        agentUuid: 'agent-1',
        history: [{ at: '10:00:00', event: 'activate', state: 'active' }],
      },
      assignment: { managerId: 'M1', agentUuid: 'agent-1' },
    }),
    leaf('1.3', { taskState: 'TODO', dependsOn: ['1.2'] }),
  ], {
    agents: [sampleAgent()],
    groups: [],
    decisions: [],
  });
}

describe('applyDelta sequence rules', () => {
  it('ignores duplicate sequence numbers', () => {
    const doc = docWithCoreNode();
    const result = applyDelta(doc, delta(10, 'task.state', { nodeId: '1.3', to: 'DOING' }));
    expect(result.status).toBe('duplicate');
    expect(result.graph).toBe(doc);
  });

  it('requires resync on a sequence gap and never guesses state', () => {
    const doc = docWithCoreNode();
    const result = applyDelta(doc, delta(12, 'task.state', { nodeId: '1.3', to: 'DOING' }));
    expect(result.status).toBe('resync_required');
    expect(result.reason).toBe('sequence_gap:10->12');
    expect(result.graph).toBe(doc);
  });

  it('requires resync on snapshot.required regardless of seq', () => {
    const doc = docWithCoreNode();
    const result = applyDelta(doc, delta(11, 'snapshot.required', { reason: 'cursor_expired' }));
    expect(result.status).toBe('resync_required');
    expect(result.reason).toBe('cursor_expired');
  });

  it('applies graph.revision by advancing revisions only', () => {
    const doc = docWithCoreNode();
    const result = applyDelta(doc, delta(11, 'graph.revision', { stateRevision: 11, planSha: 'sha-11' }));
    expect(result.status).toBe('applied');
    expect(result.graph.stateRevision).toBe(11);
    expect(result.graph.planSha).toBe('sha-11');
    expect(result.graph.nodes).toHaveLength(doc.nodes.length);
  });
});

describe('applyDelta core_sm events', () => {
  it('applies task.state, appends evidence and updates dependency edge status', () => {
    const doc = docWithCoreNode();
    const result = applyDelta(
      doc,
      delta(11, 'task.state', { nodeId: '1.2', from: 'DOING', to: 'DONE', evidenceRef: 'ev-11' }),
    );
    expect(result.status).toBe('applied');
    const node = result.graph.nodes.find((n) => n.id === '1.2');
    expect(node?.taskState).toBe('DONE');
    expect(node?.evidence.at(-1)).toMatchObject({ id: 'ev-11', kind: 'task', detail: 'DOING → DONE' });
    const edge = result.graph.edges.find((e) => e.id === 'dep:1.3->1.2');
    expect(edge?.status).toBe('satisfied');
    expect(result.graph.derived.waves['1.3']).toBe(3);
  });

  it('applies node.transitioned, agent.transitioned, agent.sandbox, agent.revocation, group.updated, and decision.updated', () => {
    const doc = docWithCoreNode();
    const nodeMoved = applyDelta(
      doc,
      delta(11, 'node.transitioned', {
        nodeId: '1.2',
        nodeUuid: 'node-12',
        from: 'active',
        to: 'verifying',
        attempt: 2,
        revision: 2,
        deterministicReceipt: 'sha256:abc',
      }),
    );
    expect(nodeMoved.graph.nodes.find((n) => n.id === '1.2')?.runtime).toMatchObject({
      state: 'verifying',
      attempt: 2,
      revision: 2,
      deterministicReceipt: 'sha256:abc',
    });

    const agentMoved = applyDelta(
      nodeMoved.graph,
      delta(12, 'agent.transitioned', { agentUuid: 'agent-1', to: 'idle', revision: 2 }),
    );
    expect(agentMoved.graph.agents?.[0]?.state).toBe('idle');
    expect(agentMoved.graph.nodes.find((n) => n.id === '1.2')?.runtime?.agentState).toBe('idle');

    const sandboxed = applyDelta(
      agentMoved.graph,
      delta(13, 'agent.sandbox', {
        agentUuid: 'agent-1',
        sandboxState: { state: 'failed_closed', reason: 'profile_error' },
      }),
    );
    expect(sandboxed.graph.agents?.[0]?.sandbox_state).toEqual({ state: 'failed_closed', reason: 'profile_error' });

    const revoked = applyDelta(
      sandboxed.graph,
      delta(14, 'agent.revocation', { agentUuid: 'agent-1', revocationEpoch: 3 }),
    );
    expect(revoked.graph.agents?.[0]?.revocation_epoch).toBe(3);

    const group: GroupRow = {
      group_uuid: 'grp-1',
      revision: 0,
      state: 'active',
      mode: 'claim_board',
      owner_agent_uuid: 'agent-root',
      member_agent_uuids: ['agent-root', 'agent-1'],
      joined_seq: { 'agent-root': 0, 'agent-1': 0 },
      acceptance_gate: 'vitest run',
    };
    const grouped = applyDelta(revoked.graph, delta(15, 'group.updated', { group }));
    expect(grouped.graph.groups?.[0]?.mode).toBe('claim_board');

    const decision: DecisionRecord = {
      key: { owner_agent_uuid: 'agent-1', seq: 1 },
      short_id: 'dec-1',
      node_uuid: '1.2',
      stage: 'routing',
      decision_owner: 'agent-1',
      claim_state: { state: 'owned' },
      options: [{ option_id: 'needs_authority', meaning: 'escalate' }],
      state: { state: 'suspended_needs_authority', reason: 'invalid option' },
      revision: 1,
    };
    const decided = applyDelta(grouped.graph, delta(16, 'decision.updated', { decision }));
    expect(decided.graph.decisions?.[0]?.short_id).toBe('dec-1');
    expect(decided.graph.nodes.find((n) => n.id === '1.2')?.wait?.type).toBe('needs_authority');
    expect(decided.graph.nodes.find((n) => n.id === '1.2')?.runtime?.needsAuthority).toBe(true);
  });

  it('applies run.state with conflict resolution and evidence', () => {
    const doc = makeDoc([
      scope('change'),
      scope('1'),
      leaf('1.1', {
        taskState: 'DOING',
        admission: { blocked: true, kind: 'write_domain_conflict', holders: ['1.2'] },
        runtime: { runId: 'n-1', nodeUuid: 'n-1', attempt: 1, state: 'active', history: [] },
      }),
      leaf('1.2', { taskState: 'DOING' }),
    ], {
      conflicts: [{ id: 'conflict:1.1->1.2:write', from: '1.1', to: '1.2', kind: 'write', label: '写域重叠' }],
    });
    const result = applyDelta(
      doc,
      delta(11, 'run.state', {
        nodeId: '1.1',
        runId: 'n-1',
        attempt: 2,
        from: 'active',
        to: 'verifying',
        evidence: { id: 'ev-1', kind: 'acceptance', status: 'pass' },
        resolvedConflictIds: ['conflict:1.1->1.2:write'],
      }),
    );
    expect(result.status).toBe('applied');
    const node = result.graph.nodes.find((n) => n.id === '1.1');
    expect(node?.runtime?.state).toBe('verifying');
    expect(node?.runtime?.attempt).toBe(2);
    expect(node?.admission).toBeUndefined();
    expect(result.graph.conflicts).toHaveLength(0);
  });

  it('applies plan.updated: adds, changes, removes nodes and rebuilds derived facts', () => {
    const doc = docWithCoreNode();
    const added = leaf('1.4', { dependsOn: ['1.3'] });
    const changed = { ...leaf('1.3', { taskState: 'DOING', dependsOn: ['1.2'] }) };
    const result = applyDelta(
      doc,
      delta(11, 'plan.updated', {
        addedNodes: [added],
        changedNodes: [changed],
        removedNodes: ['1.1'],
        versions: [{ version: 'v11', time: '10:00:11', current: true, sha: 's', taskModel: 'leaf-v1', summary: 'plan', nodes: 5 }],
        timeline: [{ at: '10:00:11', kind: 'plan', title: 'plan updated' }],
      }, { planVersion: 'v11', planSha: 'sha-11' }),
    );
    expect(result.status).toBe('applied');
    expect(result.graph.planVersion).toBe('v11');
    expect(result.graph.nodes.map((n) => n.id)).toEqual(['change', '1', '1.2', '1.3', '1.4']);
    expect(result.graph.derived.waves['1.4']).toBe(3);
  });

  it('applies workspace.changed, conflict.updated, evidence.recorded, manager.scope and ignores unknown deltas', () => {
    const doc = makeDoc([
      scope('change'),
      scope('1'),
      leaf('1.1', {
        managerId: 'M1',
        assignment: { managerId: 'M1', workspace: { name: 'wt-a', branch: 'b/a', pathPublic: '~/wt-a', status: 'active' } },
      }),
    ], {
      managers: [{ id: 'M1', name: 'planner', runId: 'r-m1', roleKind: 'Manager', state: 'active', scope: ['1'] }],
    });
    const ws = applyDelta(doc, delta(11, 'workspace.changed', { workspaceId: 'wt-a', status: 'retained', branch: 'b/a2' }));
    expect(ws.graph.nodes.find((n) => n.id === '1.1')?.assignment?.workspace).toMatchObject({ status: 'retained', branch: 'b/a2' });

    const added = applyDelta(ws.graph, delta(12, 'conflict.updated', {
      conflictId: 'conflict:1.1->1.2:write',
      action: 'created',
      conflict: { id: 'conflict:1.1->1.2:write', from: '1.1', to: '1.2', kind: 'write', label: '写域重叠' },
    }));
    expect(added.graph.conflicts).toHaveLength(1);
    const resolved = applyDelta(added.graph, delta(13, 'conflict.updated', { conflictId: 'conflict:1.1->1.2:write', action: 'resolved' }));
    expect(resolved.graph.conflicts).toHaveLength(0);

    const evidence = applyDelta(resolved.graph, delta(14, 'evidence.recorded', { nodeId: '1.1', evidence: { id: 'ev-2', kind: 'report', status: 'ready', label: '报告' } }));
    expect(evidence.graph.nodes.find((n) => n.id === '1.1')?.evidence).toHaveLength(1);

    const scoped = applyDelta(evidence.graph, delta(15, 'manager.scope', { managerId: 'M1', scopeNodeIds: ['1', '1.1'] }));
    expect(scoped.graph.managers[0]?.scope).toEqual(['1', '1.1']);

    expect(applyDelta(doc, delta(11, 'task.state', { nodeId: 'missing', to: 'DONE' })).status).toBe('ignored');
    expect(applyDelta(doc, delta(11, 'lease.changed' as GraphDelta['type'], {})).status).toBe('ignored');
  });
});

describe('GraphStore', () => {
  it('notifies subscribers only on applied events and surfaces resync reasons', () => {
    const store = new GraphStore(docWithCoreNode());
    const seen: number[] = [];
    const unsubscribe = store.subscribe((graph) => seen.push(graph.stateRevision));
    expect(store.applyEvent(delta(10, 'task.state', { nodeId: '1.3', to: 'DOING' })).status).toBe('duplicate');
    expect(store.applyEvent(delta(11, 'task.state', { nodeId: '1.3', to: 'DOING' })).status).toBe('applied');
    expect(seen).toEqual([11]);
    expect(store.applyEvent(delta(13, 'graph.revision', {})).status).toBe('resync_required');
    expect(store.getResyncReason()).toBe('sequence_gap:11->13');
    store.resync(docWithCoreNode());
    expect(store.getResyncReason()).toBeNull();
    unsubscribe();
    store.applyEvent(delta(11, 'graph.revision', {}));
    expect(seen).toEqual([11, 10]);
  });
});
