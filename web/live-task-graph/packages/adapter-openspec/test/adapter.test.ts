import { describe, expect, it } from 'vitest';
import {
  SUPPORTED_TASK_DOCUMENT_VERSIONS,
  TASK_STATES,
  TaskDocumentError,
  buildSpecGraph,
  parseOpenSpecBundle,
  parseSpecOrg,
  parseStateMachineMmd,
  resolveOpenSpecCacheRoot,
  resolveOrgTaskGraphCachePath,
  resolveOrgTaskGraphCacheRoot,
  toGraphDocument,
  validateTaskDocument,
} from '../src/index.js';
import type { TaskDocument } from '../src/index.js';

const SAMPLE_SHA = 'ce693b3686840931f0c8c05816eb0dc9ef59a6c5e8641b340fb8838d5a660e9d';

function validDocument(): TaskDocument {
  return {
    formatVersion: 1,
    change: 'torcho-graph-view',
    source: {
      path: 'openspec/changes/torcho-graph-view/tasks.org',
      sha256: SAMPLE_SHA,
      taskModel: 'leaf-v1',
      validator: 'openspec strict',
    },
    cache: {
      graphPath: `/tmp/openspec-cache/task-graph/abcd1234/${SAMPLE_SHA}.json`,
      sourceRelativePath: 'tasks.org',
      sourceSha256: SAMPLE_SHA,
      scopeHash: 'abcd1234',
      source: 'cache',
      persisted: true,
    },
    newlyReady: [{ id: 'task-1-2', title: '生成增量事件', wave: 2 }],
    blockedDownstream: [{ id: 'task-2-1', title: '收割检查', reason: 'dependency_aborted' }],
    nodes: [
      { id: 'chg', parentId: null, kind: 'change', title: 'Change', state: 'DOING', childIds: ['scope-1'] },
      { id: 'scope-1', parentId: 'chg', kind: 'scope', title: 'Scope 1', state: 'DOING', childIds: ['task-1-1', 'task-1-2'] },
      {
        id: 'task-1-1',
        parentId: 'scope-1',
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
        id: 'task-1-2',
        parentId: 'scope-1',
        kind: 'leaf',
        title: '生成增量事件',
        state: 'TODO',
        materializedState: 'WAITING',
        dependsOn: ['task-1-1'],
      },
    ],
    diagnostics: [],
  };
}

describe('validateTaskDocument (single stable id, no position)', () => {
  it('accepts a valid leaf-v1 task document without position fields', () => {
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
    doc.nodes.push({ id: 'task-1-1', parentId: 'missing', kind: 'leaf', title: 'dup', state: 'BROKEN' as never });
    doc.nodes[2]!.childIds = ['task-1-2', 'nope'];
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
    parentDoc.nodes[0]!.parentId = 'scope-1';
    expect(validateTaskDocument(parentDoc).diagnostics.map((d) => d.code)).toContain('parent_cycle');

    const depDoc = validDocument();
    depDoc.nodes[2]!.dependsOn = ['task-1-2'];
    expect(validateTaskDocument(depDoc).diagnostics.map((d) => d.code)).toContain('dependency_cycle');

    const unknownDep = validDocument();
    unknownDep.nodes[2]!.dependsOn = ['ghost'];
    expect(validateTaskDocument(unknownDep).diagnostics.map((d) => d.code)).toContain('unknown_dependency');
  });

  it('passes through structured error diagnostics keyed by taskIds', () => {
    const doc = validDocument();
    doc.diagnostics = [{ severity: 'error', code: 'validator_failed', message: 'bad tasks.org', taskIds: ['scope-1'] }];
    expect(validateTaskDocument(doc).ok).toBe(false);
  });
});

describe('OS cache path helpers', () => {
  it('mirrors OpenSpec cache root resolution on unix and win32', () => {
    expect(resolveOpenSpecCacheRoot({ env: { OPENSPEC_CACHE_DIR: '/custom/cache' } })).toBe('/custom/cache');
    expect(resolveOpenSpecCacheRoot({ env: { XDG_CACHE_HOME: '/xdg' }, platform: 'linux' })).toBe('/xdg/openspec');
    expect(resolveOpenSpecCacheRoot({ env: {}, platform: 'darwin', tmpdir: '/var/tmp' })).toBe('/var/tmp/openspec-cache');
    expect(resolveOpenSpecCacheRoot({ env: { LOCALAPPDATA: 'C:\\Users\\a\\AppData\\Local' }, platform: 'win32' })).toBe('C:\\Users\\a\\AppData\\Local\\openspec\\cache');
    expect(resolveOrgTaskGraphCacheRoot({ env: { XDG_CACHE_HOME: '/xdg' }, platform: 'linux' })).toBe('/xdg/openspec/task-graph');
    expect(resolveOrgTaskGraphCachePath('/xdg/openspec/task-graph/s1', SAMPLE_SHA, 'linux')).toBe(`/xdg/openspec/task-graph/s1/${SAMPLE_SHA}.json`);
    expect(() => resolveOrgTaskGraphCachePath('/cache', 'bad-sha')).toThrow('Invalid Org task source SHA-256');
  });
});

describe('spec.org and model.mmd parsers', () => {
  it('parses specs/<cap>/spec.org via orga AST into capability, requirement and scenario nodes', () => {
    const specGraph = parseSpecOrg({
      capability: 'orchestration/core-state-machine',
      path: 'specs/orchestration/core-state-machine/spec.org',
      content: `* ADDED Requirements

** Requirement: Three fixed core entities
系统 SHALL 仅持久化 Node、Agent 与 Group，所有非法转移 MUST 返回 invalid_transition。

*** Scenario: Node completes through Verifying
- *WHEN* Active 状态的 Node 收到 DeterministicCompleted
- *THEN* Node 转入 Verifying
`,
    });
    expect(specGraph.capabilities).toEqual(['orchestration/core-state-machine']);
    expect(specGraph.nodes.map((n) => n.kind)).toEqual(['capability', 'requirement', 'scenario']);
    const req = specGraph.nodes.find((n) => n.kind === 'requirement');
    expect(req?.delta).toBe('ADDED');
    expect(req?.normativeKeywords).toEqual(['SHALL', 'MUST']);
    expect(specGraph.edges).toHaveLength(2);
    expect(specGraph.edges.every((e) => e.kind === 'contains')).toBe(true);
  });

  it('links cross-capability references in buildSpecGraph', () => {
    const graph = buildSpecGraph([
      {
        capability: 'core-sm',
        content: '* ADDED Requirements\n** Requirement: Core transitions\nSHALL enforce core transitions.\n',
      },
      {
        capability: 'bridge',
        content: '* ADDED Requirements\n** Requirement: Read core-sm stream\nSHALL subscribe to core-sm events.\n',
      },
    ]);
    expect(graph.capabilities).toEqual(['core-sm', 'bridge']);
    expect(graph.edges.some((e) => e.kind === 'references' && e.to === 'cap:core-sm')).toBe(true);
  });

  it('parses model.mmd stateDiagram-v2 with direction, guards, effects and notes', () => {
    const sm = parseStateMachineMmd(
      `stateDiagram-v2
    direction LR
    [*] --> Pending
    Pending --> Ready: DependenciesSatisfied
    Active --> Waiting: Block [has_wait_info] / record_wait # pause
    state Waiting {
      WaitAuth --> Active: SignalReady
    }
    note right of Waiting: owner wake only
    Completed --> [*]
`,
      'model.mmd',
    );
    expect(sm.direction).toBe('LR');
    expect(sm.filePath).toBe('model.mmd');
    expect(sm.nodes.some((n) => n.id === '__start__' && n.isPseudo)).toBe(true);
    expect(sm.nodes.some((n) => n.id === '__end__' && n.isPseudo)).toBe(true);
    expect(sm.nodes.some((n) => n.id === 'Waiting' && n.isComposite)).toBe(true);
    const blockEdge = sm.edges.find((e) => e.from === 'Active' && e.to === 'Waiting');
    expect(blockEdge).toMatchObject({
      event: 'Block',
      guard: 'has_wait_info',
      effect: 'record_wait',
      note: 'pause',
    });
    expect(sm.notes[0]).toMatchObject({ targetId: 'Waiting', position: 'right', text: 'owner wake only' });
  });
});

describe('toGraphDocument and parseOpenSpecBundle', () => {
  it('maps stable ids, cache metadata, newlyReady, blockedDownstream and readonly bridge source', () => {
    const graph = toGraphDocument(validDocument(), { stateRevision: 7, planVersion: 'v3' });
    expect(graph.source).toMatchObject({
      adapter: 'openspec',
      bridge: 'readonly-local',
      taskModel: 'leaf-v1',
      validator: 'openspec strict',
    });
    expect(graph.cache?.source).toBe('cache');
    expect(graph.newlyReady).toEqual([{ id: 'task-1-2', title: '生成增量事件', wave: 2 }]);
    expect(graph.blockedDownstream).toEqual([{ id: 'task-2-1', title: '收割检查', reason: 'dependency_aborted' }]);
    const leaf = graph.nodes.find((node) => node.id === 'task-1-1');
    expect(leaf?.position).toBeUndefined();
    expect(leaf?.dependsOn).toEqual([]);
    expect(graph.derived.waves).toEqual({ 'task-1-1': 1, 'task-1-2': 2 });
  });

  it('bundles proposal.org, design.org, tasks.org, model.mmd and specs', () => {
    const graph = parseOpenSpecBundle({
      taskDocument: validDocument(),
      proposalOrg: '#+TITLE: Proposal\n* Why\nAlign frontend.\n',
      designOrg: '#+TITLE: Design\n* Architecture\nStandalone readonly bridge.\n',
      tasksOrg: '* TODO Task 1\n',
      modelMmd: 'stateDiagram-v2\n  [*] --> Pending\n  Pending --> Active: Activate\n',
      specs: [{ capability: 'ui', content: '* ADDED Requirements\n** Requirement: Three views\nSHALL render three views.\n' }],
    });
    expect(graph.artifacts?.proposalOrg).toContain('#+TITLE: Proposal');
    expect(graph.artifacts?.designOrg).toContain('#+TITLE: Design');
    expect(graph.artifacts?.tasksOrg).toContain('* TODO Task 1');
    expect(graph.specGraph?.capabilities).toEqual(['ui']);
    expect(graph.stateMachineGraph?.edges).toHaveLength(2);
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
