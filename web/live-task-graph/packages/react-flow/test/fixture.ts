import { normalizeDocument } from '@live-task-graph/core';
import type { GraphDocument, GraphNode, ReplayFrame } from '@live-task-graph/core';

function node(partial: Partial<GraphNode> & Pick<GraphNode, 'id' | 'position' | 'kind' | 'title' | 'taskState'>): GraphNode {
  return {
    parentId: null,
    taskStateSource: 'openspec',
    files: [],
    resources: [],
    dependsOn: [],
    acceptance: [],
    evidence: [],
    artifacts: [],
    ...partial,
  };
}

export function makeDocument(): GraphDocument {
  const nodes: GraphNode[] = [
    node({ id: 'change', position: 'CHG', kind: 'change', title: 'Graph View', taskState: 'DOING' }),
    node({ id: '1', position: '1', kind: 'scope', parentId: 'change', title: '读取模型与派生', taskState: 'DOING', managerId: 'M1' }),
    node({
      id: '1.1',
      position: '1.1',
      kind: 'leaf',
      parentId: '1',
      title: '派生读取模型',
      goal: '合并任务文档与运行事实',
      action: '实现派生规则',
      taskState: 'DONE',
      domain: 'core',
      managerId: 'M1',
      files: ['crates/herdr-core/src/orchestration/graph/**'],
      resources: ['shared-cargo'],
      acceptance: [{ id: 'ac-1', text: '覆盖三类事实', command: 'cargo test graph', status: 'pass' }],
      evidence: [{ id: 'ev-1', kind: 'acceptance', status: 'pass', label: '验收通过', at: '10:00' }],
      runtime: {
        runId: 'r-1',
        attempt: 1,
        state: 'Reaped',
        roleKind: 'Executor',
        workRole: 'writer',
        agent: 'executor-1',
        terminal: 't••',
        session: 'sess-••••',
        history: [{ at: '10:00', event: 'delegate', state: 'Admitted' }],
      },
      assignment: {
        managerId: 'M1',
        workspace: { name: 'wt-11', branch: 'torcho/1.1', pathPublic: '~/wt-11', status: 'retained' },
      },
    }),
    node({
      id: '1.2',
      position: '1.2',
      kind: 'leaf',
      parentId: '1',
      title: '验收与裁决',
      taskState: 'DOING',
      domain: 'tests',
      managerId: 'M1',
      dependsOn: ['1.1'],
      wait: { type: 'approval', reason: '验收失败', wake: '协调者裁决', command: 'torcho decide r-2 retry' },
      runtime: {
        runId: 'r-2',
        attempt: 1,
        state: 'NeedsHuman',
        roleKind: 'Verifier',
        workRole: 'reviewer',
        agent: 'verifier-1',
        park: { kind: 'NeedsHuman', cause: 'acceptance_failed' },
        history: [{ at: '10:05', event: 'park', state: 'NeedsHuman' }],
      },
    }),
    node({
      id: '2',
      position: '2',
      kind: 'scope',
      parentId: 'change',
      title: '视图与演示',
      taskState: 'DOING',
      managerId: 'M2',
    }),
    node({
      id: '2.1',
      position: '2.1',
      kind: 'leaf',
      parentId: '2',
      title: '增量布局与固定坐标',
      taskState: 'TODO',
      domain: 'ui',
      managerId: 'M2',
      admission: { blocked: true, kind: 'write_domain_conflict', short: 'graph/**', holders: ['1.1'] },
      wait: { type: 'write_conflict', reason: '写域冲突：与 1.1 重叠' },
      dependsOn: ['1.1'],
    }),
  ];
  return normalizeDocument({
    protocolVersion: 1,
    id: 'change-x',
    title: 'Graph View',
    revision: 10,
    planVersion: 'v10',
    planSha: 'sha-10',
    stateRevision: 10,
    generatedAt: '2026-12-17T10:00:00Z',
    redaction: { enabled: false, manifest: [] },
    source: { adapter: 'test', validator: 'openspec strict' },
    nodes,
    conflicts: [{ id: 'conflict:2.1->1.1:write', from: '2.1', to: '1.1', kind: 'write', label: '写域重叠 graph/**' }],
    managers: [
      { id: 'M1', name: 'manager-a', runId: 'r-m1', roleKind: 'Manager', state: 'Executing', scope: ['1'], currentAction: '等待验收' },
      { id: 'M2', name: 'manager-b', runId: 'r-m2', roleKind: 'Manager', state: 'Executing', scope: ['2'], currentAction: '规划视图' },
    ],
    timeline: [{ at: '10:05', kind: 'run', title: '1.2 停放 NeedsHuman', node: '1.2' }],
    versions: [{ version: 'v10', time: '10:00', current: true, sha: 'sha-10', taskModel: 'leaf-v1', summary: '初始拆分', nodes: 6 }],
    evidenceChains: [{ nodeId: '1.1', records: [{ id: 'ev-1', kind: 'acceptance', status: 'pass', label: '验收通过', at: '10:00' }] }],
  });
}

export function makeReplayFrames(): ReplayFrame[] {
  const base = makeDocument();
  const first = {
    ...base,
    nodes: base.nodes.filter((item) => ['change', '1', '2', '1.1'].includes(item.id)),
    conflicts: [],
    stateRevision: 8,
    planVersion: 'draft-0',
  };
  return [
    { id: 'f0', label: '初始草图', version: 'draft-0', time: '09:00', stateRevision: 8, note: '初始节点', snapshot: normalizeDocument(first) },
    { id: 'f1', label: '初始拆分', version: 'v10', time: '10:00', stateRevision: 10, note: '加入验收与视图任务', snapshot: base },
  ];
}
