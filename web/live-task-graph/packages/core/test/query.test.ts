import { describe, expect, it } from 'vitest';
import {
  computeVisibility,
  hasActiveFilter,
  nodeMatchesFilters,
  nodeMatchesSearch,
  nodeSearchText,
} from '../src/index.js';
import { leaf, makeDoc, scope } from './helpers.js';

const doc = makeDoc([
  scope('change'),
  scope('1', { managerId: 'M1', domain: 'core' }),
  leaf('1.1', {
    taskState: 'DONE',
    domain: 'core',
    managerId: 'M1',
    files: ['crates/herdr-core/src/orchestration/graph/derive.rs'],
    resources: ['shared-cargo'],
    runtime: { runId: 'r-11aa', attempt: 1, state: 'Reaped', agent: 'executor-1', workRole: 'writer', history: [] },
    assignment: { managerId: 'M1', workspace: { name: 'wave-11', branch: 'torcho/1.1-read-model', pathPublic: '~/w', status: 'active' } },
    acceptance: [{ id: 'ac-1', text: '派生模型覆盖三类事实', command: 'cargo test graph_read_model', status: 'pass' }],
    evidence: [{ id: 'ev-1', kind: 'acceptance', status: 'pass', label: '验收通过', at: '10:00' }],
    artifacts: ['crates/herdr-core/src/orchestration/graph/derive.rs'],
  }),
  leaf('1.2', {
    taskState: 'TODO',
    domain: 'ui',
    managerId: 'M2',
    dependsOn: ['1.1'],
    wait: { type: 'dependency', reason: '等待依赖 1.1 完成', wake: '1.1 变为 DONE' },
  }),
  leaf('1.3', {
    taskState: 'TODO',
    domain: 'tests',
    managerId: 'M1',
    wait: { type: 'approval', reason: '验收失败', wake: '协调者裁决' },
    runtime: { runId: 'r-13', attempt: 1, state: 'NeedsHuman', terminal: 't31', session: 'sess-13', history: [] },
  }),
]);

describe('search', () => {
  it('searches across identifiers, goal/action, states, runtime, workspace, acceptance and artifacts', () => {
    const target = doc.nodes.find((n) => n.id === '1.1') as (typeof doc.nodes)[number];
    const text = nodeSearchText(target, doc);
    for (const fragment of ['1.1', 'r-11aa', 'executor-1', 'writer', 'wave-11', 'torcho/1.1-read-model', 'shared-cargo', 'graph_read_model', '验收通过', 'derive.rs']) {
      expect(text).toContain(fragment.toLowerCase());
    }
    expect(nodeMatchesSearch(target, 'EXECUTOR-1', doc)).toBe(true);
    expect(nodeMatchesSearch(target, '不存在的词', doc)).toBe(false);
    expect(nodeMatchesSearch(target, '   ', doc)).toBe(true);
  });
});

describe('filters', () => {
  it('applies OR within a group and AND across groups', () => {
    const node = doc.nodes.find((n) => n.id === '1.1') as (typeof doc.nodes)[number];
    expect(nodeMatchesFilters(node, { taskStates: ['DONE', 'CANCELLED'] })).toBe(true);
    expect(nodeMatchesFilters(node, { taskStates: ['TODO'] })).toBe(false);
    expect(nodeMatchesFilters(node, { taskStates: ['DONE'], domains: ['core'] })).toBe(true);
    expect(nodeMatchesFilters(node, { taskStates: ['DONE'], domains: ['ui'] })).toBe(false);
    expect(nodeMatchesFilters(node, { runStates: ['Reaped'] })).toBe(true);
    expect(nodeMatchesFilters(node, { roleKinds: ['Executor'] })).toBe(false);
    expect(nodeMatchesFilters(node, { managerIds: ['M1'] })).toBe(true);
    expect(nodeMatchesFilters(node, { waitTypes: ['none'] })).toBe(true);
    expect(nodeMatchesFilters(doc.nodes.find((n) => n.id === '1.2') as (typeof doc.nodes)[number], { waitTypes: ['dependency'] })).toBe(true);
    expect(hasActiveFilter({ domains: ['ui'] })).toBe(true);
    expect(hasActiveFilter({ domains: [] })).toBe(false);
  });

  it('keeps ancestors as context for search matches', () => {
    const result = computeVisibility(doc, '协调者裁决');
    expect([...result.matched]).toEqual(['1.3']);
    expect(result.visible.has('1')).toBe(true);
    expect(result.visible.has('change')).toBe(true);
    expect(result.visible.has('1.1')).toBe(false);
  });

  it('combines search and filters and returns empty when nothing matches', () => {
    const filtered = computeVisibility(doc, '1.', { domains: ['ui'] });
    expect([...filtered.matched]).toEqual(['1.2']);
    const none = computeVisibility(doc, 'coordinator-missing');
    expect(none.matched.size).toBe(0);
    expect(none.visible.size).toBe(0);
    const inactive = computeVisibility(doc, '', {});
    expect(inactive.matched.size).toBe(0);
  });
});
