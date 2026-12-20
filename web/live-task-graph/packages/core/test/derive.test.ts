import { describe, expect, it } from 'vitest';
import {
  computeBlockingChain,
  computeCriticalPath,
  computeDerived,
  computeReadiness,
  computeWaves,
  deriveWait,
  effectiveWait,
  rebuildEdges,
} from '../src/index.js';
import type { GraphNode } from '../src/index.js';
import { leaf, makeDoc, scope } from './helpers.js';

describe('waves, critical path and edges', () => {
  it('computes dependency waves from leaves', () => {
    const doc = makeDoc();
    expect(doc.derived.waves).toEqual({ '1.1': 1, '1.2': 2, '1.3': 3 });
  });

  it('computes the critical path along the deepest dependency chain', () => {
    const doc = makeDoc();
    expect(doc.derived.criticalPath).toEqual({
      nodeIds: ['1.1', '1.2', '1.3'],
      edgeIds: ['dep:1.2->1.1', 'dep:1.3->1.2'],
    });
  });

  it('handles dependency cycles without infinite recursion', () => {
    const nodes = [scope('change'), scope('1'), leaf('a', { dependsOn: ['b'] }), leaf('b', { dependsOn: ['a'] })];
    const waves = computeWaves(nodes);
    expect(Object.keys(waves)).toHaveLength(2);
    expect(() => computeCriticalPath(nodes, waves)).not.toThrow();
  });

  it('marks dependency edges satisfied only when the target is DONE or CANCELLED', () => {
    const nodes = [
      scope('change'),
      scope('1'),
      leaf('1.1', { taskState: 'DONE' }),
      leaf('1.2', { taskState: 'CANCELLED' }),
      leaf('1.3', { taskState: 'DOING' }),
      leaf('1.4', { dependsOn: ['1.1', '1.2', '1.3'] }),
    ];
    const edges = rebuildEdges(nodes, []);
    const status = Object.fromEntries(edges.filter((e) => e.kind === 'dependency').map((e) => [e.to, e.status]));
    expect(status).toEqual({ '1.1': 'satisfied', '1.2': 'satisfied', '1.3': 'pending' });
  });
});

describe('readiness and wait derivation', () => {
  const nodes: GraphNode[] = [
    scope('change'),
    scope('1'),
    leaf('ready', { taskState: 'TODO' }),
    leaf('dep', { taskState: 'TODO', dependsOn: ['blocked'] }),
    leaf('blocked', {
      taskState: 'WAITING',
      admission: { blocked: true, kind: 'write_domain_conflict', short: 'graph/**', holders: ['1.2'] },
    }),
    leaf('doing-human', {
      taskState: 'DOING',
      runtime: { runId: 'r1', attempt: 1, state: 'NeedsHuman', history: [], park: { kind: 'NeedsHuman', cause: 'acceptance_failed' } },
    }),
    leaf('doing-verified', {
      taskState: 'DOING',
      runtime: { runId: 'r2', attempt: 1, state: 'Verified', history: [] },
    }),
  ];

  it('keeps task state and runtime state as independent dimensions', () => {
    const human = nodes.find((n) => n.id === 'doing-human');
    const verified = nodes.find((n) => n.id === 'doing-verified');
    expect(human?.taskState).toBe('DOING');
    expect(human?.runtime?.state).toBe('NeedsHuman');
    expect(verified?.taskState).toBe('DOING');
    expect(verified?.runtime?.state).toBe('Verified');
    expect(human?.taskStateSource).toBe('openspec');
  });

  it('separates dependency readiness from Torcho admission blocking', () => {
    const readiness = computeReadiness(nodes);
    expect(readiness.ready).toBe('ready');
    expect(readiness.dep).toBe('blocked_dependency');
    expect(readiness.blocked).toBe('none');
    expect(readiness['doing-human']).toBe('none');
  });

  it('maps admission kinds to blocked resource/write/lease readiness for TODO leaves', () => {
    const base = [scope('change'), scope('1')];
    const cases: [GraphNode['admission'], string][] = [
      [{ blocked: true, kind: 'resource_conflict' }, 'blocked_resource'],
      [{ blocked: true, kind: 'resource_pressure' }, 'blocked_resource'],
      [{ blocked: true, kind: 'window_full' }, 'blocked_resource'],
      [{ blocked: true, kind: 'write_domain_conflict' }, 'blocked_write'],
      [{ blocked: true, kind: 'stale_view' }, 'blocked_lease'],
      [{ blocked: false, kind: 'resource_conflict' }, 'ready'],
    ];
    for (const [admission, expected] of cases) {
      const nodesWithAdmission = [...base, leaf('x', { admission: admission as GraphNode['admission'] })];
      expect(computeReadiness(nodesWithAdmission).x).toBe(expected);
    }
  });

  it('derives wait types without overwriting explicit wait facts', () => {
    const dependency = nodes.find((n) => n.id === 'dep');
    expect(deriveWait(dependency as GraphNode, nodes).type).toBe('dependency');
    const explicit = leaf('e', { wait: { type: 'approval', reason: 'manual' }, dependsOn: ['blocked'] });
    expect(effectiveWait(explicit, nodes)).toEqual({ type: 'approval', reason: 'manual' });
    expect(deriveWait(nodes.find((n) => n.id === 'doing-verified') as GraphNode, nodes).type).toBe('reap');
    expect(deriveWait(nodes.find((n) => n.id === 'doing-human') as GraphNode, nodes).type).toBe('approval');
  });

  it('builds a blocking chain over upstream and downstream leaf tasks', () => {
    const chain = computeBlockingChain(nodes);
    expect(chain.has('blocked')).toBe(true);
    expect(chain.has('dep')).toBe(true);
    expect(chain.has('doing-human')).toBe(true);
    expect(chain.has('doing-verified')).toBe(false);
    expect(chain.has('ready')).toBe(false);
  });

  it('computes derived facts together', () => {
    const derived = computeDerived(nodes);
    expect(derived.criticalPath.nodeIds.length).toBeGreaterThan(0);
    expect(derived.readiness.ready).toBe('ready');
  });
});
