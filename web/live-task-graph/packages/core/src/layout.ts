import dagre from '@dagrejs/dagre';
import { computeWaves } from './derive.js';
import type {
  GraphDocument,
  GraphNode,
  LayoutCoordinates,
  NodePosition,
  SerializedViewLayout,
  ViewId,
  ViewLayoutState,
} from './types.js';

export const PAD_X = 26;
export const PAD_Y = 26;
export const CARD_W = 264;
export const COL_W = 306;

export type ViewConfig = {
  cardW: number;
  cardH: number;
  stride: number;
  minW: number;
  headerH: number;
};

export const VIEW_CONFIG: Record<ViewId, ViewConfig> = {
  plan: { cardW: CARD_W, cardH: 112, stride: 124, minW: 1094, headerH: 0 },
  waves: { cardW: CARD_W, cardH: 112, stride: 124, minW: 1120, headerH: 62 },
  deps: { cardW: CARD_W, cardH: 144, stride: 156, minW: 980, headerH: 92 },
  execution: { cardW: CARD_W, cardH: 148, stride: 160, minW: 1094, headerH: 0 },
  evolution: { cardW: CARD_W, cardH: 112, stride: 124, minW: 1094, headerH: 0 },
};

export type WaveColumn = { wave: number; x: number; nodeIds: string[] };

export type LayoutMeta = {
  waves?: WaveColumn[];
  railNodeIds?: string[];
  headerNodeIds?: string[];
  headerH?: number;
} | null;

export type AutoLayoutResult = {
  coords: LayoutCoordinates;
  meta: LayoutMeta;
  bounds: { width: number; height: number };
};

const childrenIn = (nodes: GraphNode[], id: string) => nodes.filter((node) => node.parentId === id);

function tidyCoords(nodes: GraphNode[], cfg: ViewConfig): LayoutCoordinates {
  const root = nodes.find((node) => !node.parentId) ?? nodes[0];
  const coords: LayoutCoordinates = {};
  let row = 0;
  const walk = (id: string, depth: number): number => {
    const kids = childrenIn(nodes, id);
    let y: number;
    if (!kids.length) {
      y = PAD_Y + row * cfg.stride;
      row += 1;
    } else {
      const ys = kids.map((kid) => walk(kid.id, depth + 1));
      y = ((ys[0] ?? 0) + (ys[ys.length - 1] ?? 0)) / 2;
    }
    coords[id] = { x: PAD_X + depth * COL_W, y, depth };
    return y;
  };
  if (root) walk(root.id, 0);
  for (const node of nodes) {
    if (!coords[node.id]) {
      coords[node.id] = { x: PAD_X, y: PAD_Y + row * cfg.stride, depth: 0 };
      row += 1;
    }
  }
  return coords;
}

function dagreRanks(leaves: GraphNode[]): Record<string, number> {
  const graph = new dagre.graphlib.Graph();
  graph.setGraph({ rankdir: 'LR', nodesep: 24, ranksep: 42 });
  graph.setDefaultEdgeLabel(() => ({}));
  const ids = new Set(leaves.map((leaf) => leaf.id));
  for (const leaf of leaves) graph.setNode(leaf.id, { width: CARD_W, height: VIEW_CONFIG.deps.cardH });
  for (const leaf of leaves) {
    for (const dep of leaf.dependsOn) {
      if (ids.has(dep)) graph.setEdge(dep, leaf.id);
    }
  }
  dagre.layout(graph);
  const ranks: Record<string, number> = {};
  for (const leaf of leaves) {
    const node = graph.node(leaf.id) as { rank?: number } | undefined;
    ranks[leaf.id] = node?.rank ?? 0;
  }
  return ranks;
}

export function autoLayout(view: ViewId, graph: Pick<GraphDocument, 'nodes'>): AutoLayoutResult {
  const cfg = VIEW_CONFIG[view];
  const nodes = graph.nodes;
  if (!nodes.length) return { coords: {}, meta: null, bounds: { width: cfg.minW, height: 560 } };

  if (view === 'waves' || view === 'deps') {
    const leaves = nodes.filter((node) => node.kind === 'leaf');
    const waves = computeWaves(nodes);
    const orderOf = new Map(nodes.map((node, index) => [node.id, index]));
    const ranks = dagreRanks(leaves);
    const sorted = leaves
      .map((leaf) => ({
        id: leaf.id,
        wave: waves[leaf.id] ?? 1,
        rank: ranks[leaf.id] ?? 0,
        order: orderOf.get(leaf.id) ?? 0,
      }))
      .sort((a, b) => a.wave - b.wave || a.rank - b.rank || a.order - b.order);
    const coords: LayoutCoordinates = {};
    const columns: WaveColumn[] = [];
    const offsetX = view === 'waves' ? PAD_X + CARD_W + 46 : PAD_X;
    const firstWave = sorted[0]?.wave ?? 1;
    const groups = new Map<number, string[]>();
    for (const item of sorted) {
      const list = groups.get(item.wave) ?? [];
      list.push(item.id);
      groups.set(item.wave, list);
    }
    for (const wave of [...groups.keys()].sort((a, b) => a - b)) {
      const ids = groups.get(wave) ?? [];
      const x = offsetX + (wave - firstWave) * COL_W;
      ids.forEach((id, index) => {
        coords[id] = { x, y: PAD_Y + cfg.headerH + index * cfg.stride, depth: 2 };
      });
      columns.push({ wave, x, nodeIds: ids });
    }
    const meta: LayoutMeta = { waves: columns, headerH: cfg.headerH };
    if (view === 'waves') {
      const root = nodes.find((node) => !node.parentId);
      const rail = [root, ...nodes.filter((node) => node.kind !== 'leaf' && node.id !== root?.id)].filter(
        (node): node is GraphNode => !!node,
      );
      rail.forEach((node, index) => {
        coords[node.id] = { x: PAD_X, y: PAD_Y + cfg.headerH + index * cfg.stride, depth: index === 0 ? 0 : 1 };
      });
      meta.railNodeIds = rail.map((node) => node.id);
    } else {
      meta.headerNodeIds = nodes.filter((node) => node.kind !== 'leaf').map((node) => node.id);
    }
    const maxRows = Math.max(1, ...[...groups.values()].map((ids) => ids.length), view === 'waves' ? (meta.railNodeIds?.length ?? 0) : 0);
    const lastColumn = columns[columns.length - 1];
    const right = (lastColumn?.x ?? offsetX) + CARD_W + (view === 'deps' ? 190 : 60);
    return {
      coords,
      meta,
      bounds: {
        width: Math.max(cfg.minW, right),
        height: PAD_Y + cfg.headerH + maxRows * cfg.stride + 26,
      },
    };
  }

  const coords = tidyCoords(nodes, cfg);
  const values = Object.values(coords);
  const maxDepth = Math.max(0, ...values.map((item) => item.depth ?? 0));
  const maxY = Math.max(0, ...values.map((item) => item.y));
  return {
    coords,
    meta: null,
    bounds: {
      width: Math.max(cfg.minW, PAD_X + (maxDepth + 1) * COL_W + 140),
      height: Math.max(560, maxY + cfg.cardH + 64),
    },
  };
}

export function overlaps(
  candidate: NodePosition,
  obstacle: NodePosition,
  cardW: number,
  cardH: number,
): boolean {
  return (
    Math.abs(candidate.x - obstacle.x) < cardW + 14 &&
    Math.abs(candidate.y - obstacle.y) < cardH + 8
  );
}

export function ensureCoords(
  view: ViewId,
  graph: Pick<GraphDocument, 'nodes'>,
  layout: ViewLayoutState,
): ViewLayoutState {
  const cfg = VIEW_CONFIG[view];
  const base = autoLayout(view, graph);
  if (!layout.initialized && Object.keys(layout.coords).length === 0) {
    return {
      ...layout,
      view,
      coords: { ...base.coords },
      pinned: layout.pinned instanceof Set ? new Set(layout.pinned) : new Set(layout.pinned),
      initialized: true,
    };
  }
  const coords: LayoutCoordinates = { ...layout.coords };
  const obstacles: NodePosition[] = graph.nodes
    .filter((node) => coords[node.id])
    .map((node) => coords[node.id] as NodePosition);

  for (const node of graph.nodes) {
    if (coords[node.id]) continue;
    const basePos = base.coords[node.id];
    if (!basePos) continue;
    let candidate: NodePosition = { x: basePos.x, y: basePos.y };
    if (obstacles.some((obstacle) => overlaps(candidate, obstacle, cfg.cardW, cfg.cardH))) {
      let placed = false;
      for (let step = 1; step <= 60 && !placed; step += 1) {
        for (const sign of [1, -1]) {
          const test = { x: basePos.x, y: Math.max(PAD_Y * 0.5, basePos.y + sign * step * cfg.stride) };
          if (!obstacles.some((obstacle) => overlaps(test, obstacle, cfg.cardW, cfg.cardH))) {
            candidate = test;
            placed = true;
            break;
          }
        }
      }
      if (!placed) {
        let x = basePos.x + cfg.cardW + 22;
        while (obstacles.some((obstacle) => overlaps({ x, y: basePos.y }, obstacle, cfg.cardW, cfg.cardH))) {
          x += cfg.cardW + 22;
        }
        candidate = { x, y: basePos.y };
      }
    }
    coords[node.id] = { x: Math.round(candidate.x), y: Math.round(candidate.y), depth: basePos.depth };
    obstacles.push(coords[node.id] as NodePosition);
  }

  const pinned = layout.pinned instanceof Set ? layout.pinned : new Set(layout.pinned);
  return { ...layout, view, coords, pinned: new Set(pinned), initialized: true };
}

export function dragNode(
  layout: ViewLayoutState,
  nodeId: string,
  position: Pick<NodePosition, 'x' | 'y'>,
): ViewLayoutState {
  const pinned = layout.pinned instanceof Set ? new Set(layout.pinned) : new Set(layout.pinned);
  pinned.add(nodeId);
  const existing = layout.coords[nodeId];
  return {
    ...layout,
    coords: {
      ...layout.coords,
      [nodeId]: { x: Math.round(position.x), y: Math.round(position.y), ...(existing?.depth !== undefined ? { depth: existing.depth } : {}) },
    },
    pinned,
  };
}

export function resetLayout(
  view: ViewId,
  graph: Pick<GraphDocument, 'nodes'>,
  layout?: Partial<ViewLayoutState>,
): ViewLayoutState {
  const base = autoLayout(view, graph);
  return {
    view,
    coords: { ...base.coords },
    pinned: new Set<string>(),
    zoom: layout?.zoom ?? 1,
    initialized: true,
    autoFit: layout?.autoFit ?? (view === 'evolution'),
  };
}

export function createLayout(view: ViewId, graph: Pick<GraphDocument, 'nodes'>): ViewLayoutState {
  return resetLayout(view, graph);
}

export function serializeLayout(layout: ViewLayoutState): SerializedViewLayout {
  return {
    ...layout,
    pinned: layout.pinned instanceof Set ? [...layout.pinned] : [...layout.pinned],
  };
}

export function deserializeLayout(layout: SerializedViewLayout): ViewLayoutState {
  return { ...layout, pinned: new Set(layout.pinned) };
}

export function visibleBounds(
  view: ViewId,
  graph: Pick<GraphDocument, 'nodes'>,
  coords: LayoutCoordinates,
): { width: number; height: number } {
  const cfg = VIEW_CONFIG[view];
  const positions = graph.nodes.map((node) => coords[node.id]).filter((pos): pos is NodePosition => !!pos);
  if (!positions.length) return autoLayout(view, graph).bounds;
  const maxX = Math.max(...positions.map((pos) => pos.x));
  const maxY = Math.max(...positions.map((pos) => pos.y));
  return {
    width: Math.max(cfg.minW, maxX + cfg.cardW + 60),
    height: Math.max(560, maxY + cfg.cardH + 60),
  };
}

export const ALL_VIEWS: ViewId[] = ['plan', 'waves', 'deps', 'execution', 'evolution'];

export type GenericGraphNodeSize = {
  id: string;
  width: number;
  height: number;
};

export type GenericGraphEdge = {
  from: string;
  to: string;
};

export function layoutDirectedGraph(
  nodes: GenericGraphNodeSize[],
  edges: GenericGraphEdge[],
  options: { rankdir?: 'LR' | 'RL' | 'TB' | 'BT'; nodesep?: number; ranksep?: number } = {},
): Record<string, { x: number; y: number }> {
  if (!nodes.length) return {};
  const graph = new dagre.graphlib.Graph();
  graph.setGraph({
    rankdir: options.rankdir ?? 'LR',
    nodesep: options.nodesep ?? 36,
    ranksep: options.ranksep ?? 80,
  });
  graph.setDefaultEdgeLabel(() => ({}));
  const ids = new Set<string>();
  for (const node of nodes) {
    ids.add(node.id);
    graph.setNode(node.id, { width: node.width, height: node.height });
  }
  for (const edge of edges) {
    if (ids.has(edge.from) && ids.has(edge.to) && edge.from !== edge.to) {
      graph.setEdge(edge.from, edge.to);
    }
  }
  dagre.layout(graph);
  const positions: Record<string, { x: number; y: number }> = {};
  for (const node of nodes) {
    const pos = graph.node(node.id) as { x?: number; y?: number } | undefined;
    positions[node.id] = {
      x: Math.round((pos?.x ?? 0) - node.width / 2),
      y: Math.round((pos?.y ?? 0) - node.height / 2),
    };
  }
  return positions;
}
