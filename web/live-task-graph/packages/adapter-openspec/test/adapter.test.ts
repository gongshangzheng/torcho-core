import { describe, expect, it } from 'vitest';
import {
  SUPPORTED_TASK_DOCUMENT_VERSIONS,
  TASK_STATES,
  TaskDocumentError,
  toGraphDocument,
  validateTaskDocument,
} from '../src/index.js';
import type { TaskDocument } from '../src/index.js';

function validDocument(): TaskDocument {
  return {
    formatVersion: 1,
    change: 'torcho-graph-view',
    source: {
      path: 'openspec/changes/torcho-graph-view/tasks.org',
      sha256: 'ce693b3686840931f0c8c05816eb0dc9ef59a6c5e8641b340fb8838d5a660e9d',
      taskModel: 'leaf-v1',
      validator: 'openspec strict',
    },
    nodes: [
      { id: 'chg', position: 'CHG', parentId: null, kind: 'change', title: 'Change', state: 'DOING', childIds: ['1'] },
      { id: '1', position: '1', parentId: 'chg', kind: 'scope', title: 'Scope 1', state: 'DOING', childIds: ['1.1', '1.2'] },
      {
        id: '1.1',
        position: '1.1',
        parentId: '1',
        kind: 'leaf',
        title: '派生读取模型',
        goal: '合并任务文档与运行事实',
        action: '实现派生规则',
        state: 'DONE',
        materializedState: 'DONE',
        taskRole: 'executor',
        files: ['crates/herdr-core/src/orchestration/graph/**'],
        resources: ['shared-cargo'],
        acceptance: [{ id: 'ac-1', text: '覆盖三类事实', command: 'cargo test graph' }],
        evidenceRefs: ['ev-1'],
        artifactRefs: ['crates/herdr-core/src/orchestration/graph/derive.rs'],
      },
      {
        id: '1.2',
        position: '1.2',
        parentId: '1',
        kind: 'leaf',
        title: '生成增量事件',
        state: 'TODO',
        materializedState: 'WAITING',
        dependsOn: ['1.1'],
      },
    ],
    diagnostics: [],
  };
}

describe('validateTaskDocument', () => {
  it('accepts a valid leaf-v1 task document', () => {
    const result = validateTaskDocument(validDocument());
    expect(result.ok).toBe(true);
    expect(result.diagnostics).toEqual([]);
    expect(SUPPORTED_TASK_DOCUMENT_VERSIONS).toEqual([1]);
    expect(TASK_STATES).toContain('WAITING');
  });

  it('rejects non-objects, version mismatch and missing nodes', () => {
    expect(validateTaskDocument(null).diagnostics[0]?.code).toBe('task_document_invalid');
    expect(validateTaskDocument({ formatVersion: 2, change: 'x', nodes: [] }).diagnostics.map((d) => d.code)).toContain('unsupported_format_version');
    expect(validateTaskDocument({ formatVersion: 1, change: 'x', nodes: 'no' }).ok).toBe(false);
  });

  it('reports duplicate ids, illegal states, unknown parents and childIds conflicts', () => {
    const doc = validDocument();
    doc.nodes.push({ id: '1.1', position: '9.9', parentId: 'missing', kind: 'leaf', title: 'dup', state: 'BROKEN' as never });
    doc.nodes[2]!.childIds = ['1.2', 'nope'];
    const result = validateTaskDocument(doc);
    const codes = result.diagnostics.map((d) => d.code);
    expect(result.ok).toBe(false);
    expect(codes).toContain('duplicate_node_id');
    expect(codes).toContain('task_document_invalid');
    expect(codes).toContain('unknown_parent');
    expect(codes).toContain('unknown_child');
    expect(codes).toContain('parent_child_conflict');
  });

  it('detects parent cycles and dependency cycles', () => {
    const parentDoc = validDocument();
    parentDoc.nodes[0]!.parentId = '1';
    expect(validateTaskDocument(parentDoc).diagnostics.map((d) => d.code)).toContain('parent_cycle');

    const depDoc = validDocument();
    depDoc.nodes[2]!.dependsOn = ['1.2'];
    expect(validateTaskDocument(depDoc).diagnostics.map((d) => d.code)).toContain('dependency_cycle');

    const unknownDep = validDocument();
    unknownDep.nodes[2]!.dependsOn = ['ghost'];
    expect(validateTaskDocument(unknownDep).diagnostics.map((d) => d.code)).toContain('unknown_dependency');
  });

  it('passes through structured error diagnostics from OpenSpec', () => {
    const doc = validDocument();
    doc.diagnostics = [{ severity: 'error', code: 'validator_failed', message: 'bad tasks.org', positions: ['1'] }];
    expect(validateTaskDocument(doc).ok).toBe(false);
  });
});

describe('toGraphDocument', () => {
  it('maps the validated task document to GraphDocument without inventing runtime facts', () => {
    const input = validDocument();
    const before = JSON.stringify(input);
    const graph = toGraphDocument(input, { stateRevision: 7, planVersion: 'v3', generatedAt: '2026-12-17T00:00:00Z' });
    expect(JSON.stringify(input)).toBe(before);
    expect(graph.protocolVersion).toBe(1);
    expect(graph.id).toBe('torcho-graph-view');
    expect(graph.source).toMatchObject({ adapter: 'openspec', taskModel: 'leaf-v1', validator: 'openspec strict' });
    expect(graph.stateRevision).toBe(7);
    expect(graph.planVersion).toBe('v3');
    expect(graph.planSha).toBe('ce693b368684');
    expect(graph.nodes).toHaveLength(4);
    expect(graph.nodes.every((node) => node.runtime === undefined && node.assignment === undefined && node.wait === undefined)).toBe(true);
    expect(graph.conflicts).toEqual([]);
    expect(graph.managers).toEqual([]);
    const leaf = graph.nodes.find((node) => node.id === '1.1');
    expect(leaf).toMatchObject({
      position: '1.1',
      parentId: '1',
      kind: 'leaf',
      taskState: 'DONE',
      taskStateSource: 'openspec',
      files: ['crates/herdr-core/src/orchestration/graph/**'],
      resources: ['shared-cargo'],
      dependsOn: [],
      artifacts: ['crates/herdr-core/src/orchestration/graph/derive.rs'],
    });
    expect(leaf?.acceptance).toEqual([{ id: 'ac-1', text: '覆盖三类事实', command: 'cargo test graph', status: 'pending' }]);
    expect(leaf?.evidence).toEqual([{ id: 'ev-1', kind: 'reference', status: 'referenced', label: 'OpenSpec 证据引用', at: '' }]);
    const waiting = graph.nodes.find((node) => node.id === '1.2');
    expect(waiting?.taskState).toBe('WAITING');
    expect(waiting?.dependsOn).toEqual(['1.1']);
    expect(waiting?.roleHint).toBeNull();
    const edge = graph.edges.find((item) => item.id === 'dep:1.2->1.1');
    expect(edge).toMatchObject({ kind: 'dependency', from: '1.2', to: '1.1', status: 'satisfied' });
    expect(graph.edges.filter((item) => item.kind === 'tree')).toHaveLength(3);
  });

  it('derives waves and readiness from the task layer while keeping task states untouched', () => {
    const graph = toGraphDocument(validDocument());
    expect(graph.derived.waves).toEqual({ '1.1': 1, '1.2': 2 });
    expect(graph.derived.criticalPath.nodeIds).toEqual(['1.1', '1.2']);
    expect(graph.derived.readiness['1.2']).toBe('none');
    expect(graph.nodes.find((node) => node.id === '1.2')?.taskState).toBe('WAITING');
  });

  it('throws TaskDocumentError with code and diagnostics when validation fails', () => {
    const invalid = validDocument();
    invalid.formatVersion = 99;
    try {
      toGraphDocument(invalid);
      throw new Error('expected to throw');
    } catch (error) {
      expect(error).toBeInstanceOf(TaskDocumentError);
      const typed = error as TaskDocumentError;
      expect(typed.code).toBe('task_document_invalid');
      expect(typed.diagnostics.map((d) => d.code)).toContain('unsupported_format_version');
    }
  });
});
