import type { GraphDocument, GraphNode, ReplayFrame, ReplayOp } from './types.js';

export type FrameDiff = {
  added: Set<string>;
  changed: Set<string>;
  removed: Set<string>;
  addedEdges: Set<string>;
  removedEdges: Set<string>;
  moved: Set<string>;
  ops: ReplayOp[];
};

const edgeKeys = (doc: GraphDocument): Set<string> =>
  new Set(doc.edges.map((edge) => edge.id));

function changedFields(prev: GraphNode, next: GraphNode): string[] {
  const changes: string[] = [];
  if (prev.taskState !== next.taskState) changes.push(`任务状态 ${prev.taskState} → ${next.taskState}`);
  if (prev.parentId !== next.parentId || prev.position !== next.position) changes.push(`移动 ${prev.position} → ${next.position}`);
  if (prev.title !== next.title) changes.push('标题更新');
  if (JSON.stringify(prev.dependsOn) !== JSON.stringify(next.dependsOn)) changes.push('依赖调整');
  if (JSON.stringify(prev.resources) !== JSON.stringify(next.resources)) changes.push('资源声明变更');
  if (JSON.stringify(prev.files) !== JSON.stringify(next.files)) changes.push('写域声明变更');
  if (JSON.stringify(prev.acceptance) !== JSON.stringify(next.acceptance)) changes.push('验收条件更新');
  if (prev.evidence.length !== next.evidence.length) changes.push(`证据 +${next.evidence.length - prev.evidence.length}`);
  const prevRun = prev.runtime?.state ?? '无';
  const nextRun = next.runtime?.state ?? '无';
  if (prevRun !== nextRun) changes.push(`运行 ${prevRun} → ${nextRun}`);
  const prevWait = prev.wait?.type ?? 'none';
  const nextWait = next.wait?.type ?? 'none';
  if (prevWait !== nextWait) changes.push(`等待 ${prevWait} → ${nextWait}`);
  if (JSON.stringify(prev.admission ?? null) !== JSON.stringify(next.admission ?? null)) changes.push('准入状态变化');
  return changes;
}

export function computeFrameDiff(prev: GraphDocument | null, curr: GraphDocument): FrameDiff {
  const diff: FrameDiff = {
    added: new Set(),
    changed: new Set(),
    removed: new Set(),
    addedEdges: new Set(),
    removedEdges: new Set(),
    moved: new Set(),
    ops: [],
  };
  if (!prev) {
    for (const node of curr.nodes) diff.added.add(node.id);
    diff.ops.push({ kind: 'add', message: `初始帧：${curr.nodes.length} 个节点` });
    return diff;
  }
  const prevMap = new Map(prev.nodes.map((node) => [node.id, node]));
  const currMap = new Map(curr.nodes.map((node) => [node.id, node]));
  const positionOf = (doc: GraphDocument, id: string) => doc.nodes.find((node) => node.id === id)?.position ?? id;

  for (const node of curr.nodes) {
    const before = prevMap.get(node.id);
    if (!before) {
      diff.added.add(node.id);
      diff.ops.push({ kind: 'add', nodeId: node.id, message: `新增 ${node.position ?? node.id} ${node.title}` });
      continue;
    }
    const changes = changedFields(before, node);
    if (!changes.length) continue;
    diff.changed.add(node.id);
    if (changes.some((text) => text.startsWith('移动'))) diff.moved.add(node.id);
    for (const text of changes) {
      diff.ops.push({ kind: text.startsWith('移动') ? 'move' : 'change', nodeId: node.id, message: `${node.position ?? node.id} ${text}` });
    }
  }
  for (const node of prev.nodes) {
    if (!currMap.has(node.id)) {
      diff.removed.add(node.id);
      diff.ops.push({ kind: 'remove', nodeId: node.id, message: `移除 ${node.position ?? node.id} ${node.title}` });
    }
  }
  const prevEdges = edgeKeys(prev);
  const currEdges = edgeKeys(curr);
  for (const edge of curr.edges) {
    if (prevEdges.has(edge.id)) continue;
    diff.addedEdges.add(edge.id);
    if (edge.kind === 'dependency') {
      diff.ops.push({ kind: 'edge', message: `新增依赖 ${positionOf(curr, edge.from)} → ${positionOf(curr, edge.to)}` });
    } else if (edge.kind === 'conflict') {
      diff.ops.push({ kind: 'edge', message: `新增冲突 ${positionOf(curr, edge.from)} ↔ ${positionOf(curr, edge.to)}` });
    }
  }
  for (const edge of prev.edges) {
    if (currEdges.has(edge.id)) continue;
    diff.removedEdges.add(edge.id);
    if (edge.kind === 'dependency') {
      diff.ops.push({ kind: 'remove', message: `移除依赖 ${positionOf(prev, edge.from)} → ${positionOf(prev, edge.to)}` });
    } else if (edge.kind === 'conflict') {
      diff.ops.push({ kind: 'remove', message: `移除冲突 ${positionOf(prev, edge.from)} ↔ ${positionOf(prev, edge.to)}` });
    }
  }
  if (!diff.ops.length) diff.ops.push({ kind: 'change', message: '本帧无任务字段变化（仅状态快照）' });
  return diff;
}

export function frameOps(frame: ReplayFrame, previous: GraphDocument | null): ReplayOp[] {
  return frame.ops ?? computeFrameDiff(previous, frame.snapshot).ops;
}

export const REPLAY_SPEEDS = [1400, 2600, 4200] as const;

export type ReplayState = {
  index: number;
  playing: boolean;
  speedMs: number;
  autoFit: boolean;
};

export type ReplayAdvance = {
  state: ReplayState;
  changed: boolean;
  atEnd: boolean;
};

export function createReplayState(frames: ReplayFrame[], autoFit = true): ReplayState {
  return { index: 0, playing: false, speedMs: REPLAY_SPEEDS[1], autoFit: autoFit && frames.length > 1 };
}

export function advanceReplay(state: ReplayState, frameCount: number): ReplayAdvance {
  const next = Math.min(state.index + 1, Math.max(0, frameCount - 1));
  if (next === state.index) {
    return { state: { ...state, playing: false }, changed: false, atEnd: true };
  }
  return { state: { ...state, index: next }, changed: true, atEnd: next === Math.max(0, frameCount - 1) };
}

export function setReplayIndex(state: ReplayState, index: number, frameCount: number): ReplayState {
  return { ...state, index: Math.max(0, Math.min(index, Math.max(0, frameCount - 1))) };
}

export function cycleReplaySpeed(state: ReplayState): ReplayState {
  const current = REPLAY_SPEEDS.indexOf(state.speedMs as (typeof REPLAY_SPEEDS)[number]);
  const next = REPLAY_SPEEDS[(current + 1) % REPLAY_SPEEDS.length] ?? REPLAY_SPEEDS[1];
  return { ...state, speedMs: next };
}
