import type {
  ConflictFact,
  DerivedFacts,
  GraphDocument,
  GraphEdge,
  GraphNode,
  Readiness,
  WaitFact,
} from './types.js';

export function rebuildEdges(nodes: GraphNode[], conflicts: ConflictFact[]): GraphEdge[] {
  const tree: GraphEdge[] = [];
  const deps: GraphEdge[] = [];
  const byId = new Map(nodes.map((node) => [node.id, node]));
  for (const node of nodes) {
    if (node.parentId) tree.push({ id: `tree:${node.parentId}->${node.id}`, kind: 'tree', from: node.parentId, to: node.id });
    for (const dep of node.dependsOn) {
      const target = byId.get(dep);
      const satisfied = target ? target.taskState === 'DONE' || target.taskState === 'CANCELLED' : false;
      deps.push({
        id: `dep:${node.id}->${dep}`,
        kind: 'dependency',
        from: node.id,
        to: dep,
        status: satisfied ? 'satisfied' : 'pending',
      });
    }
  }
  const conflictEdges: GraphEdge[] = conflicts.map((conflict) => ({
    id: conflict.id || `conflict:${conflict.from}->${conflict.to}:${conflict.kind}`,
    kind: 'conflict',
    from: conflict.from,
    to: conflict.to,
    conflictKind: conflict.kind,
    label: conflict.label,
    status: 'active',
  }));
  return [...tree, ...deps, ...conflictEdges];
}

export function computeWaves(nodes: GraphNode[]): Record<string, number> {
  const byId = new Map(nodes.map((node) => [node.id, node]));
  const memo = new Map<string, number>();
  const waveOf = (id: string, seen: Set<string>): number => {
    const cached = memo.get(id);
    if (cached !== undefined) return cached;
    const node = byId.get(id);
    if (!node || node.kind !== 'leaf') return 1;
    if (seen.has(id)) return 1;
    seen.add(id);
    const deps = node.dependsOn.filter((dep) => byId.has(dep));
    const wave = deps.length ? Math.max(...deps.map((dep) => waveOf(dep, seen))) + 1 : 1;
    memo.set(id, wave);
    return wave;
  };
  const waves: Record<string, number> = {};
  for (const node of nodes) {
    if (node.kind === 'leaf') waves[node.id] = waveOf(node.id, new Set());
  }
  return waves;
}

export function computeCriticalPath(
  nodes: GraphNode[],
  waves: Record<string, number>,
): DerivedFacts['criticalPath'] {
  const byId = new Map(nodes.map((node) => [node.id, node]));
  const leaves = nodes.filter((node) => node.kind === 'leaf');
  if (!leaves.length) return { nodeIds: [], edgeIds: [] };
  const order = new Map(nodes.map((node, index) => [node.id, index]));
  const maxWave = Math.max(...leaves.map((node) => waves[node.id] ?? 1));
  const terminal = leaves
    .filter((node) => (waves[node.id] ?? 1) === maxWave)
    .sort((a, b) => (order.get(a.id) ?? 0) - (order.get(b.id) ?? 0))[0];
  if (!terminal) return { nodeIds: [], edgeIds: [] };
  const nodeIds: string[] = [];
  const edgeIds: string[] = [];
  const visited = new Set<string>();
  let current: GraphNode | undefined = terminal;
  while (current && !visited.has(current.id)) {
    visited.add(current.id);
    nodeIds.unshift(current.id);
    const deps = current.dependsOn
      .filter((dep) => byId.get(dep)?.kind === 'leaf' && !visited.has(dep))
      .sort(
        (a, b) =>
          (waves[b] ?? 1) - (waves[a] ?? 1) ||
          (order.get(a) ?? 0) - (order.get(b) ?? 0),
      );
    const next = deps[0];
    if (!next) break;
    edgeIds.unshift(`dep:${current.id}->${next}`);
    current = byId.get(next);
  }
  return { nodeIds, edgeIds };
}

export function dependencySatisfied(node: GraphNode, byId: Map<string, GraphNode>): boolean {
  return node.dependsOn.every((dep) => {
    const target = byId.get(dep);
    return !target || target.taskState === 'DONE' || target.taskState === 'CANCELLED';
  });
}

export function computeReadiness(nodes: GraphNode[]): Record<string, Readiness> {
  const byId = new Map(nodes.map((node) => [node.id, node]));
  const readiness: Record<string, Readiness> = {};
  for (const node of nodes) {
    if (node.kind !== 'leaf') continue;
    if (node.taskState !== 'TODO') {
      readiness[node.id] = 'none';
      continue;
    }
    if (!dependencySatisfied(node, byId)) {
      readiness[node.id] = 'blocked_dependency';
      continue;
    }
    if (node.admission?.blocked) {
      const kind = node.admission.kind;
      readiness[node.id] =
        kind === 'resource_conflict' || kind === 'resource_pressure' || kind === 'window_full'
          ? 'blocked_resource'
          : kind === 'write_domain_conflict'
            ? 'blocked_write'
            : 'none';
      continue;
    }
    readiness[node.id] = 'ready';
  }
  return readiness;
}

export function computeDerived(nodes: GraphNode[]): DerivedFacts {
  const waves = computeWaves(nodes);
  return {
    waves,
    criticalPath: computeCriticalPath(nodes, waves),
    readiness: computeReadiness(nodes),
  };
}

export function deriveWait(node: GraphNode, nodes: GraphNode[]): WaitFact {
  if (node.wait && node.wait.type !== 'none') return node.wait;
  const byId = new Map(nodes.map((item) => [item.id, item]));
  if (node.kind === 'leaf' && node.taskState === 'TODO' && !dependencySatisfied(node, byId)) {
    const missing = node.dependsOn
      .map((dep) => byId.get(dep))
      .filter((dep): dep is GraphNode => !!dep && dep.taskState !== 'DONE' && dep.taskState !== 'CANCELLED');
    const label = (dep: GraphNode) => dep.position ?? dep.id;
    return {
      type: 'dependency',
      reason: `等待依赖 ${missing.map(label).join('、')} 完成`,
      wake: `${missing.map(label).join('、')} 任务状态变为 DONE`,
      nextAuto: '依赖满足后进入准入规划',
    };
  }
  const runtime = node.runtime;
  if (runtime?.needsAuthority || runtime?.waitInfo?.wait_reason === 'needs_authority') {
    return {
      type: 'needs_authority',
      reason: runtime.waitInfo?.wait_reason ?? '需要授权裁决',
      wake: runtime.waitInfo?.release_event ?? 'SignalReady',
    };
  }
  if (runtime?.state === 'waiting') {
    return {
      type: 'approval',
      reason: runtime.waitInfo?.wait_reason ?? runtime.park?.detail ?? '节点处于 Waiting 状态',
      wake: runtime.waitInfo?.release_event,
    };
  }
  if (runtime?.state === 'verifying') {
    return { type: 'approval', reason: '等待非写入者签署 VerificationPassed' };
  }
  if (node.admission?.blocked) {
    return {
      type: node.admission.kind === 'resource_conflict' ? 'resource' : 'write_conflict',
      reason: node.admission.detail ?? node.admission.short,
    };
  }
  return { type: 'none' };
}

export function effectiveWait(node: GraphNode, nodes: GraphNode[]): WaitFact {
  if (node.kind !== 'leaf') return { type: 'none' };
  return deriveWait(node, nodes);
}

export function normalizeDocument(
  doc: Omit<GraphDocument, 'edges' | 'derived'> & Partial<Pick<GraphDocument, 'edges' | 'derived'>>,
): GraphDocument {
  const edges = doc.edges?.length ? doc.edges : rebuildEdges(doc.nodes, doc.conflicts ?? []);
  return {
    ...doc,
    conflicts: doc.conflicts ?? [],
    edges: doc.edges ?? edges,
    derived: doc.derived ?? computeDerived(doc.nodes),
  };
}

export function computeBlockingChain(nodes: GraphNode[]): Set<string> {
  const byId = new Map(nodes.map((node) => [node.id, node]));
  const chain = new Set<string>();
  const queue: string[] = [];
  for (const node of nodes) {
    const wait = node.wait?.type ?? 'none';
    const blocking =
      node.kind === 'leaf' &&
      (node.admission?.blocked === true ||
        node.runtime?.needsAuthority === true ||
        node.runtime?.state === 'waiting' ||
        wait === 'needs_authority' ||
        wait === 'approval' ||
        wait === 'resource' ||
        wait === 'write_conflict');
    if (blocking) {
      chain.add(node.id);
      queue.push(node.id);
    }
  }
  while (queue.length) {
    const id = queue.pop() as string;
    const node = byId.get(id);
    if (!node) continue;
    const upstream = node.dependsOn;
    const downstream = nodes
      .filter((item) => item.dependsOn.includes(id))
      .map((item) => item.id);
    for (const nextId of [...upstream, ...downstream]) {
      if (chain.has(nextId)) continue;
      chain.add(nextId);
      queue.push(nextId);
    }
  }
  return chain;
}
