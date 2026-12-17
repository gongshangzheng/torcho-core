import { normalizeDocument } from '../src/index.js';
import type { GraphDocument, GraphNode } from '../src/index.js';

export function leaf(id: string, overrides: Partial<GraphNode> = {}): GraphNode {
  return {
    id,
    position: id,
    parentId: '1',
    kind: 'leaf',
    title: `Task ${id}`,
    goal: `Goal ${id}`,
    action: `Action ${id}`,
    taskState: 'TODO',
    taskStateSource: 'openspec',
    files: [],
    resources: [],
    dependsOn: [],
    acceptance: [],
    evidence: [],
    artifacts: [],
    ...overrides,
  };
}

export function scope(id = 'scope', overrides: Partial<GraphNode> = {}): GraphNode {
  return {
    id,
    position: id === 'change' ? 'CHG' : id,
    parentId: id === 'change' ? null : 'change',
    kind: id === 'change' ? 'change' : 'scope',
    title: `Scope ${id}`,
    taskState: 'DOING',
    taskStateSource: 'openspec',
    files: [],
    resources: [],
    dependsOn: [],
    acceptance: [],
    evidence: [],
    artifacts: [],
    ...overrides,
  };
}

export function makeDoc(
  nodes: GraphNode[] = [
    scope('change'),
    scope('1'),
    leaf('1.1'),
    leaf('1.2', { dependsOn: ['1.1'] }),
    leaf('1.3', { dependsOn: ['1.2'] }),
  ],
  overrides: Partial<GraphDocument> = {},
): GraphDocument {
  const base = normalizeDocument({
    protocolVersion: 1,
    id: 'change-x',
    title: 'Change X',
    revision: 10,
    planVersion: 'v10',
    planSha: 'sha-10',
    stateRevision: 10,
    generatedAt: '2026-12-17T10:00:00Z',
    redaction: { enabled: false, manifest: [] },
    source: { adapter: 'test', taskModel: 'leaf-v1', validator: 'openspec strict' },
    nodes,
    conflicts: [],
    managers: [],
    timeline: [],
    versions: [],
    evidenceChains: [],
  });
  return { ...base, ...overrides };
}
