import { describe, expect, it } from 'vitest';
import { GraphStore, applyDelta } from '../src/index.js';
import type { GraphDelta } from '../src/index.js';
import { leaf, makeDoc, scope } from './helpers.js';

const delta = (seq: number, type: GraphDelta['type'], payload: Record<string, unknown> = {}, extra: Partial<GraphDelta> = {}): GraphDelta => ({
  seq,
  stateRevision: seq,
  producedAt: `2026-12-17T10:00:${String(seq).padStart(2, '0')}Z`,
  type,
  payload,
  ...extra,
});

function docWithRun() {
  return makeDoc([
    scope('change'),
    scope('1'),
    leaf('1.1', { taskState: 'DONE' }),
    leaf('1.2', {
      taskState: 'DOING',
      dependsOn: ['1.1'],
      runtime: {
        runId: 'r-12',
        attempt: 1,
        state: 'Executing',
        history: [{ at: '10:00:00', event: 'execute', state: 'Executing' }],
      },
      assignment: { managerId: 'M1', lease: { id: 'l-12', generation: 1, mode: 'write', verification: 'active' } },
    }),
    leaf('1.3', { taskState: 'TODO', dependsOn: ['1.2'] }),
  ]);
}

describe('applyDelta sequence rules', () => {
  it('ignores duplicate sequence numbers', () => {
    const doc = docWithRun();
    const result = applyDelta(doc, delta(10, 'task.state', { nodeId: '1.3', to: 'DOING' }));
    expect(result.status).toBe('duplicate');
    expect(result.graph).toBe(doc);
  });

  it('requires resync on a sequence gap and never guesses state', () => {
    const doc = docWithRun();
    const result = applyDelta(doc, delta(12, 'task.state', { nodeId: '1.3', to: 'DOING' }));
    expect(result.status).toBe('resync_required');
    expect(result.reason).toBe('sequence_gap:10->12');
    expect(result.graph).toBe(doc);
  });

  it('requires resync on snapshot.required regardless of seq', () => {
    const doc = docWithRun();
    const result = applyDelta(doc, delta(11, 'snapshot.required', { reason: 'cursor_expired' }));
    expect(result.status).toBe('resync_required');
    expect(result.reason).toBe('cursor_expired');
  });

  it('applies graph.revision by advancing revisions only', () => {
    const doc = docWithRun();
    const result = applyDelta(doc, delta(11, 'graph.revision', { stateRevision: 11, planSha: 'sha-11' }));
    expect(result.status).toBe('applied');
    expect(result.graph.stateRevision).toBe(11);
    expect(result.graph.planSha).toBe('sha-11');
    expect(result.graph.nodes).toHaveLength(doc.nodes.length);
  });
});

describe('applyDelta event types', () => {
  it('applies task.state, appends evidence and updates dependency edge status', () => {
    const doc = docWithRun();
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

  it('applies run.state with lease release, conflict resolution and evidence', () => {
    const doc = makeDoc([
      scope('change'),
      scope('1'),
      leaf('1.1', {
        taskState: 'DOING',
        admission: { blocked: true, kind: 'write_domain_conflict', holders: ['1.2'] },
        runtime: { runId: 'r-1', attempt: 1, state: 'Executing', history: [] },
        assignment: { lease: { id: 'l-1', generation: 1, mode: 'write', verification: 'active' } },
      }),
      leaf('1.2', { taskState: 'DOING' }),
    ], {
      conflicts: [{ id: 'conflict:1.1->1.2:write', from: '1.1', to: '1.2', kind: 'write', label: '写域重叠' }],
    });
    const result = applyDelta(
      doc,
      delta(11, 'run.state', {
        nodeId: '1.1',
        runId: 'r-1',
        attempt: 2,
        from: 'Executing',
        to: 'Verified',
        evidence: { id: 'ev-1', kind: 'acceptance', status: 'pass' },
        releasedLeaseIds: ['l-1'],
        resolvedConflictIds: ['conflict:1.1->1.2:write'],
      }),
    );
    expect(result.status).toBe('applied');
    const node = result.graph.nodes.find((n) => n.id === '1.1');
    expect(node?.runtime?.state).toBe('Verified');
    expect(node?.runtime?.attempt).toBe(2);
    expect(node?.runtime?.history).toHaveLength(1);
    expect(node?.assignment?.lease?.verification).toBe('released');
    expect(node?.admission).toBeUndefined();
    expect(node?.evidence.map((e) => e.id)).toContain('ev-1');
    expect(result.graph.conflicts).toHaveLength(0);
    expect(result.graph.edges.some((e) => e.kind === 'conflict')).toBe(false);
  });

  it('keeps blocking admission when another unresolved conflict still references the node', () => {
    const doc = makeDoc([
      scope('change'),
      scope('1'),
      leaf('2.2', {
        taskState: 'TODO',
        admission: { blocked: true, kind: 'resource_conflict', holders: ['1.2', '2.1'] },
        wait: { type: 'resource', reason: 'shared-cargo' },
      }),
    ], {
      conflicts: [
        { id: 'c1', from: '2.2', to: '1.2', kind: 'resource', label: 'shared-cargo' },
        { id: 'c2', from: '2.2', to: '2.1', kind: 'resource', label: 'shared-cargo' },
      ],
    });
    const result = applyDelta(doc, delta(11, 'run.state', { nodeId: '2.2', to: 'Blocked', resolvedConflictIds: ['c1', 'c2'] }));
    expect(result.status).toBe('applied');
    expect(result.graph.conflicts).toHaveLength(0);
    expect(result.graph.nodes.find((n) => n.id === '2.2')?.admission).toBeUndefined();
  });

  it('applies plan.updated: adds, changes, removes nodes and rebuilds derived facts', () => {
    const doc = docWithRun();
    const added = leaf('1.4', { position: '1.4', dependsOn: ['1.3'] });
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
    expect(result.graph.planSha).toBe('sha-11');
    expect(result.graph.nodes.map((n) => n.id)).toEqual(['change', '1', '1.2', '1.3', '1.4']);
    expect(result.graph.nodes.find((n) => n.id === '1.3')?.taskState).toBe('DOING');
    expect(result.graph.derived.waves['1.4']).toBe(3);
    expect(result.graph.versions).toHaveLength(1);
    expect(result.graph.timeline).toHaveLength(1);
  });

  it('applies run.assigned, run.wait, run.parked and lease.changed', () => {
    const doc = docWithRun();
    const assigned = applyDelta(
      doc,
      delta(11, 'run.assigned', {
        nodeId: '1.2',
        runtime: { agent: 'executor-2', roleKind: 'Executor', currentAction: '实现增量布局' },
        assignment: {
          managerId: 'M1',
          workspace: { name: 'wt-12', branch: 'torcho/1.2', pathPublic: '~/wt-12', status: 'active' },
        },
      }),
    );
    const node = assigned.graph.nodes.find((n) => n.id === '1.2');
    expect(node?.runtime?.agent).toBe('executor-2');
    expect(node?.assignment?.workspace?.branch).toBe('torcho/1.2');

    const waited = applyDelta(
      assigned.graph,
      delta(12, 'run.wait', { nodeId: '1.2', wait: { type: 'approval', reason: '验收失败' }, admission: { blocked: true, kind: 'window_full' } }),
    );
    expect(waited.graph.nodes.find((n) => n.id === '1.2')?.wait?.type).toBe('approval');
    expect(waited.graph.nodes.find((n) => n.id === '1.2')?.admission?.kind).toBe('window_full');

    const parked = applyDelta(waited.graph, delta(13, 'run.parked', { nodeId: '1.2', park: { kind: 'NeedsHuman', cause: 'acceptance_failed' } }));
    expect(parked.graph.nodes.find((n) => n.id === '1.2')?.runtime?.park?.cause).toBe('acceptance_failed');

    const leased = applyDelta(parked.graph, delta(14, 'lease.changed', { leaseId: 'l-12', state: 'stale' }));
    expect(leased.graph.nodes.find((n) => n.id === '1.2')?.assignment?.lease?.verification).toBe('stale');
  });

  it('applies workspace.changed by workspace name or nodeId', () => {
    const doc = makeDoc([
      scope('change'),
      scope('1'),
      leaf('1.1', {
        assignment: { workspace: { name: 'wt-a', branch: 'b/a', pathPublic: '~/wt-a', status: 'active' } },
      }),
    ]);
    const result = applyDelta(doc, delta(11, 'workspace.changed', { workspaceId: 'wt-a', status: 'retained', branch: 'b/a2' }));
    expect(result.graph.nodes.find((n) => n.id === '1.1')?.assignment?.workspace).toMatchObject({ status: 'retained', branch: 'b/a2' });
  });

  it('applies conflict.updated add, update and resolve', () => {
    const doc = docWithRun();
    const added = applyDelta(doc, delta(11, 'conflict.updated', {
      conflictId: 'conflict:1.2->1.3:write',
      action: 'created',
      conflict: { id: 'conflict:1.2->1.3:write', from: '1.2', to: '1.3', kind: 'write', label: '写域重叠' },
    }));
    expect(added.graph.conflicts).toHaveLength(1);
    expect(added.graph.edges.some((e) => e.id === 'conflict:1.2->1.3:write')).toBe(true);
    const resolved = applyDelta(added.graph, delta(12, 'conflict.updated', { conflictId: 'conflict:1.2->1.3:write', action: 'resolved' }));
    expect(resolved.graph.conflicts).toHaveLength(0);
  });

  it('applies evidence.recorded, manager.scope and ignores unknown or malformed deltas', () => {
    const doc = makeDoc([
      scope('change'),
      scope('1'),
      leaf('1.1', { managerId: 'M1', assignment: { managerId: 'M1' } }),
    ], {
      managers: [{ id: 'M1', name: 'planner', runId: 'r-m1', roleKind: 'Manager', state: 'Executing', scope: ['1'] }],
    });
    const evidence = applyDelta(doc, delta(11, 'evidence.recorded', { nodeId: '1.1', evidence: { id: 'ev-2', kind: 'report', status: 'ready', label: '报告' } }));
    expect(evidence.graph.nodes.find((n) => n.id === '1.1')?.evidence).toHaveLength(1);
    expect(evidence.graph.evidenceChains[0]?.records[0]).toMatchObject({ id: 'ev-2', kind: 'report' });

    const scoped = applyDelta(evidence.graph, delta(12, 'manager.scope', { managerId: 'M1', runId: 'r-m1', scopeNodeIds: ['1', '1.1'] }));
    expect(scoped.graph.managers[0]?.scope).toEqual(['1', '1.1']);
    expect(scoped.graph.nodes.find((n) => n.id === '1.1')?.assignment?.scopeIds).toEqual(['1', '1.1']);

    const ignored = applyDelta(doc, delta(11, 'task.state', { nodeId: 'missing', to: 'DONE' }));
    expect(ignored.status).toBe('ignored');
    const unknown = applyDelta(doc, delta(11, 'budget.exploded', {}));
    expect(unknown.status).toBe('ignored');
  });
});

describe('GraphStore', () => {
  it('notifies subscribers only on applied events and surfaces resync reasons', () => {
    const store = new GraphStore(docWithRun());
    const seen: number[] = [];
    const unsubscribe = store.subscribe((graph) => seen.push(graph.stateRevision));
    expect(store.applyEvent(delta(10, 'task.state', { nodeId: '1.3', to: 'DOING' })).status).toBe('duplicate');
    expect(store.getResyncReason()).toBeNull();
    expect(store.applyEvent(delta(11, 'task.state', { nodeId: '1.3', to: 'DOING' })).status).toBe('applied');
    expect(seen).toEqual([11]);
    expect(store.applyEvent(delta(13, 'graph.revision', {})).status).toBe('resync_required');
    expect(store.getResyncReason()).toBe('sequence_gap:11->13');
    expect(seen).toEqual([11]);
    store.resync(docWithRun());
    expect(store.getResyncReason()).toBeNull();
    unsubscribe();
    store.applyEvent(delta(11, 'graph.revision', {}));
    expect(seen).toEqual([11, 10]);
  });

  it('ignores snapshot.required without mutating current graph', () => {
    const store = new GraphStore(docWithRun());
    const before = store.getGraph();
    const result = store.applyEvent(delta(11, 'snapshot.required', { reason: 'incompatible_model' }));
    expect(result.status).toBe('resync_required');
    expect(store.getGraph()).toBe(before);
    expect(store.getResyncReason()).toBe('incompatible_model');
  });
});
