import { computeDerived, rebuildEdges } from '@live-task-graph/core';
import type { GraphDocument, GraphNode, ReplayFrame } from '@live-task-graph/core';
import { mapTorchoSnapshot } from '@live-task-graph/adapter-torcho';
import type { TorchoGraphNode, TorchoGraphSnapshot } from '@live-task-graph/adapter-torcho';
import rawSnapshot from '../fixtures/graph-snapshot.json';
import replayMeta from '../fixtures/replay-frames.json';

type ReplayMeta = {
  label: string;
  version: string;
  time: string;
  note: string;
  nodeIds: string[];
  conflictCount: number;
};

const baseRaw = rawSnapshot as unknown as TorchoGraphSnapshot;
const metas = replayMeta as ReplayMeta[];

const clone = <T,>(value: T): T => JSON.parse(JSON.stringify(value)) as T;

export const baseDocument: GraphDocument = mapTorchoSnapshot(clone(baseRaw));

function findRaw(raw: TorchoGraphSnapshot, id: string): TorchoGraphNode | undefined {
  return raw.nodes.find((node) => node.id === id);
}

function normalize(raw: TorchoGraphSnapshot): GraphDocument {
  const doc = mapTorchoSnapshot(raw);
  const nodes: GraphNode[] = doc.nodes.map((node) => ({ ...node, wait: node.wait ?? { type: 'none' } }));
  return {
    ...doc,
    nodes,
    edges: rebuildEdges(nodes, doc.conflicts),
    derived: computeDerived(nodes),
  };
}

function draftNode(): TorchoGraphNode {
  return {
    id: '2.4',
    position: '2.4',
    kind: 'leaf',
    parentId: '2',
    managerId: 'M1',
    domain: 'ui',
    title: '草稿：任务板视图（未拆分）',
    state: 'TODO',
    roleHint: 'executor',
    goal: '探索任务板视图的列与卡片密度。',
    action: '仅作为并发阶段的草稿插入，尚未拆分验收条件。',
    files: [],
    resources: [],
    dependsOn: [],
    acceptance: [],
    artifacts: [],
    evidence: [],
  };
}

function tweakFrame(raw: TorchoGraphSnapshot, index: number): TorchoGraphSnapshot {
  const next = clone(raw);
  const replay = index;
  if (replay === 0) {
    next.managers = {};
    next.conflicts = [];
    for (const node of next.nodes) {
      if (node.id !== 'change') node.state = 'TODO';
      delete node.run;
      delete node.wait;
      delete node.admission;
    }
  }
  if (replay === 1) {
    next.managers = {};
    next.conflicts = [];
    for (const node of next.nodes) {
      delete node.run;
      delete node.wait;
      delete node.admission;
      if (node.id === '1.1') node.state = 'DOING';
      else if (node.id !== 'change') node.state = 'TODO';
    }
  }
  if (replay === 2) {
    next.conflicts = [];
    const run = findRaw(next, '1.1');
    if (run) {
      run.state = 'DOING';
      run.run = {
        id: 'r-11aa',
        attempt: 1,
        state: 'Executing',
        roleKind: 'Executor',
        workRole: 'writer',
        permission: 'writer',
        agent: 'executor-1',
        model: 'codex-cli',
        terminal: 't12',
        session: 'sess-11aa',
        managerId: 'M1',
        currentAction: '实现读取模型骨架',
        survival: 'ephemeral_parent',
        reclaimPolicy: 'when_done',
        panel: 'none',
        workspace: {
          name: 'wave-11',
          branch: 'torcho/1.1-read-model',
          pathPublic: '~/worktrees/torcho-core/wave-11',
          status: 'active · 写租约',
        },
        lease: {
          id: 'l-11aa',
          generation: 1,
          mode: 'write',
          verification: 'active',
          expiresAt: '17:30',
          expiresIn: '45m',
        },
        history: [
          { at: '15:13:04', event: 'delegate', state: 'Admitted', detail: '1.1 · writer · 1 条验收命令' },
          { at: '15:13:11', event: 'provision', state: 'Provisioned', detail: 'workspace wave-11 · lease l-11aa gen 1' },
          { at: '15:13:19', event: 'execute', state: 'Executing', detail: '终端 t12 启动 codex-cli' },
        ],
      };
      run.wait = { type: 'none', reason: '无阻塞，运行中' };
    }
    const pending = findRaw(next, '4.2');
    if (pending) pending.parentId = '3';
  }
  if (replay === 3) {
    next.conflicts = (next.conflicts ?? []).slice(0, 2);
    if (!next.nodes.some((node) => node.id === '2.4')) next.nodes.push(draftNode());
    const first = findRaw(next, '1.1');
    if (first && first.run) {
      first.state = 'DONE';
      first.run.state = 'Reaped';
      first.wait = { type: 'none', reason: '已收割，工作树保留' };
    }
    for (const node of next.nodes) {
      if (node.id === '3.2' || node.id === '2.2') {
        const conflict = next.conflicts.find((item) => item.from === node.id);
        if (conflict) {
          node.admission = {
            blocked: true,
            kind: conflict.kind === 'write' ? 'write_domain_conflict' : 'resource_conflict',
            short: conflict.kind === 'write' ? 'graph/**' : 'shared-cargo',
            detail: conflict.label,
            holders: conflict.to ? [conflict.to] : [],
          };
        }
      }
    }
  }
  if (replay === 4) {
    next.conflicts = (next.conflicts ?? []).slice(0, 2);
    if (!next.nodes.some((node) => node.id === '2.4')) next.nodes.push(draftNode());
    const held = findRaw(next, '4.2');
    if (held) held.parentId = '3';
    for (const node of next.nodes) {
      if (node.id === '2.4') node.state = 'CANCELLED';
      if (node.id === '3.1') {
        node.state = 'DOING';
        if (node.run) node.run.state = 'NeedsHuman';
        node.wait = {
          type: 'approval',
          reason: '验收失败：graph_evidence 测试 2 项失败（exit 101）',
          wake: '协调者裁决：torcho decide r-a551 retry 重新验证，或 abort 终止',
          nextAuto: '等待人工裁决，不自动重跑验收命令',
          command: "torcho decide r-a551 retry --reason '修复 evidence 比较逻辑后重新验证'",
        };
      }
      if (node.id === '4.1') {
        node.state = 'DOING';
        if (node.run) node.run.state = 'Verified';
        node.wait = { type: 'reap', reason: '已验证，等待收割门禁检查', wake: '协调者执行 torcho reap r-c0de' };
      }
      if (node.id === '2.1' && node.run) node.run.state = 'Executing';
    }
  }
  return next;
}

function buildFrame(index: number): ReplayFrame {
  const meta = metas[index];
  if (!meta) throw new Error(`missing replay frame ${index}`);
  const raw = tweakFrame(
    {
      ...clone(baseRaw),
      planVersion: meta.version,
      stateRevision: baseRaw.stateRevision - (metas.length - 1 - index),
      generatedAt: `2026-12-17 ${meta.time}`,
      managers: clone(baseRaw.managers),
      conflicts: clone(baseRaw.conflicts ?? []),
      nodes: clone(baseRaw.nodes),
    },
    index,
  );
  const ids = new Set(meta.nodeIds);
  raw.nodes = raw.nodes.filter((node) => ids.has(node.id));
  if (index < 5) {
    raw.events = (raw.events ?? []).map((event) => ({ ...event, at: meta.time }));
  }
  const snapshot = normalize(raw);
  snapshot.planVersion = meta.version;
  snapshot.replayFrames = undefined;
  return {
    id: `frame-${index}`,
    label: meta.label,
    version: meta.version,
    time: meta.time,
    planSha: `frame-${index}`,
    stateRevision: snapshot.stateRevision,
    note: meta.note,
    snapshot,
  };
}

export const replayFrames: ReplayFrame[] = metas.map((_, index) => buildFrame(index));

export function createEmptyDocument(): GraphDocument {
  return {
    ...baseDocument,
    id: 'empty-change',
    title: '空变更（演示）',
    revision: 0,
    stateRevision: 0,
    planVersion: 'v0',
    nodes: [],
    edges: [],
    conflicts: [],
    managers: [],
    timeline: [],
    versions: [],
    evidenceChains: [],
    planDiff: undefined,
    migration: undefined,
    derived: { waves: {}, criticalPath: { nodeIds: [], edgeIds: [] }, readiness: {} },
  };
}

export const replayMetaSummary = metas;
