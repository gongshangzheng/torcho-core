import {
  forwardRef,
  useCallback,
  useEffect,
  useImperativeHandle,
  useMemo,
  useRef,
  useState,
} from 'react';
import type { ForwardedRef, KeyboardEvent as ReactKeyboardEvent } from 'react';
import {
  BaseEdge,
  EdgeLabelRenderer,
  MiniMap,
  ReactFlow,
  ReactFlowProvider,
  getBezierPath,
  useReactFlow,
  useViewport,
} from '@xyflow/react';
import type { Edge, EdgeProps, Node, NodeProps, OnNodeDrag, OnNodesChange, Viewport } from '@xyflow/react';
import {
  ALL_VIEWS,
  VIEW_CONFIG,
  advanceReplay,
  computeFrameDiff,
  computeBlockingChain,
  computeVisibility,
  createLayout,
  createReplayState,
  cycleReplaySpeed,
  dragNode,
  ensureCoords,
  hasActiveFilter,
  resetLayout as resetViewLayout,
  setReplayIndex,
  autoLayout,
} from '@live-task-graph/core';
import type {
  ConnectionState,
  GraphAdapter,
  GraphDocument,
  GraphMode,
  GraphNode,
  NodeFilterState,
  ReplayFrame,
  ReplayState,
  ViewId,
  ViewLayoutState,
} from '@live-task-graph/core';
import { DefaultInspector } from './Inspector.js';
import { TaskNodeView } from './nodes.js';
import { TaskEdgeView } from './edges.js';
import { EvolutionPanel, FilterPopover, HelpDialog, ReplayDock, StatusBar } from './parts.js';
import { SpecGraphView, StateMachineGraphView } from './SpecModelViews.js';
import type {
  EdgeSlotProps,
  GraphErrorInfo,
  GraphSlots,
  LiveTaskGraphCallbacks,
  LiveTaskGraphRef,
  NodeSlotProps,
  NodeViewFlags,
  TaskEdgeData,
} from './types.js';
import { useLiveGraph } from './useLiveGraph.js';

export type LiveTaskGraphProps = {
  graph: GraphDocument;
  graphMode?: GraphMode;
  onGraphModeChange?: (mode: GraphMode) => void;
  view?: ViewId;
  views?: ViewId[];
  layouts?: Partial<Record<ViewId, ViewLayoutState>>;
  selectedNodeId?: string | null;
  theme?: 'dark' | 'light' | 'auto';
  readonly?: boolean;
  events?: GraphAdapter;
  replayFrames?: ReplayFrame[];
  slots?: GraphSlots;
  callbacks?: LiveTaskGraphCallbacks;
  loading?: boolean;
  error?: GraphErrorInfo | null;
  onRetry?: () => void;
  initialQuery?: string;
  initialFilters?: NodeFilterState;
  className?: string;
};

export const GRAPH_MODE_LABELS: Record<GraphMode, string> = {
  spec: 'Spec 需求图',
  model: '行为模型',
  tasks: 'Tasks 依赖图',
};

export const VIEW_LABELS: Record<ViewId, string> = {
  plan: '任务树',
  waves: '波次',
  deps: '依赖阻塞',
  execution: '执行态势',
  evolution: '演进时间线',
};

const CONNECTION_LABEL: Record<ConnectionState, string> = {
  live: '实时',
  reconnecting: '重连中',
  offline: '已断开',
  readonly: '只读快照',
};

const EMPTY_FRAMES: ReplayFrame[] = [];

function normalizeLayout(layout: ViewLayoutState): ViewLayoutState {
  return {
    ...layout,
    pinned: layout.pinned instanceof Set ? new Set(layout.pinned) : new Set(layout.pinned),
  };
}

function initialLayouts(
  graph: GraphDocument,
  provided?: Partial<Record<ViewId, ViewLayoutState>>,
): Record<ViewId, ViewLayoutState> {
  const out = {} as Record<ViewId, ViewLayoutState>;
  for (const view of ALL_VIEWS) {
    const preset = provided?.[view];
    out[view] = preset ? ensureCoords(view, graph, normalizeLayout(preset)) : createLayout(view, graph);
  }
  return out;
}

function descendantsOf(document: GraphDocument, collapsed: Set<string>): Set<string> {
  const hidden = new Set<string>();
  if (!collapsed.size) return hidden;
  const childrenOf = new Map<string, string[]>();
  for (const node of document.nodes) {
    if (!node.parentId) continue;
    const list = childrenOf.get(node.parentId) ?? [];
    list.push(node.id);
    childrenOf.set(node.parentId, list);
  }
  const walk = (id: string) => {
    for (const child of childrenOf.get(id) ?? []) {
      if (hidden.has(child)) continue;
      hidden.add(child);
      walk(child);
    }
  };
  for (const id of collapsed) walk(id);
  return hidden;
}

function ancestorPath(document: GraphDocument, id: string): Set<string> {
  const path = new Set<string>();
  const byId = new Map(document.nodes.map((node) => [node.id, node]));
  let current: GraphNode | undefined = byId.get(id);
  while (current) {
    path.add(current.id);
    current = current.parentId ? byId.get(current.parentId) : undefined;
  }
  return path;
}

function NodeTypeDefault(props: NodeProps) {
  return <TaskNodeView {...(props.data as unknown as NodeSlotProps)} />;
}

function makeEdgeTypes(slotEdge?: GraphSlots['edge']) {
  if (!slotEdge) return { task: TaskEdgeView };
  const CustomEdgeSlot = slotEdge;
  function SlotEdgeType(props: EdgeProps) {
    const data = props.data as unknown as TaskEdgeData;
    const [path, labelX, labelY] = getBezierPath({
      sourceX: props.sourceX,
      sourceY: props.sourceY,
      sourcePosition: props.sourcePosition,
      targetX: props.targetX,
      targetY: props.targetY,
      targetPosition: props.targetPosition,
    });
    const info: EdgeSlotProps = {
      edge: data.edge,
      view: data.view,
      highlighted: data.highlighted,
      label: data.label,
    };
    return (
      <>
        <BaseEdge id={props.id} path={path} className="ltg-edge ltg-edge--tree" markerEnd={props.markerEnd} />
        <EdgeLabelRenderer>
          <div
            className="ltg-edge-label"
            style={{ transform: `translate(-50%, -50%) translate(${labelX}px, ${labelY}px)` }}
          >
            <CustomEdgeSlot {...info} />
          </div>
        </EdgeLabelRenderer>
      </>
    );
  }
  return { task: SlotEdgeType as unknown as typeof TaskEdgeView };
}

type FlowNode = Node<Record<string, unknown>>;
type FlowEdge = Edge;

function resolveTheme(theme: 'dark' | 'light' | 'auto'): 'dark' | 'light' {
  if (theme !== 'auto') return theme;
  if (typeof window === 'undefined' || !window.matchMedia) return 'dark';
  return window.matchMedia('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
}

function LiveTaskGraphInner({ innerRef, ...props }: LiveTaskGraphProps & { innerRef: ForwardedRef<LiveTaskGraphRef> }) {
  const {
    graph,
    views = ALL_VIEWS,
    events,
    slots,
    callbacks,
    readonly = false,
    loading = false,
    error = null,
    replayFrames,
    className,
  } = props;
  const rootRef = useRef<HTMLDivElement | null>(null);
  const searchRef = useRef<HTMLInputElement | null>(null);
  const reactFlow = useReactFlow();
  const viewport = useViewport();

  const [internalGraphMode, setInternalGraphMode] = useState<GraphMode>('tasks');
  const graphMode = props.graphMode ?? internalGraphMode;
  const setGraphMode = useCallback(
    (next: GraphMode) => {
      if (props.graphMode === undefined) setInternalGraphMode(next);
      props.onGraphModeChange?.(next);
    },
    [props.graphMode, props.onGraphModeChange],
  );
  const [internalView, setInternalView] = useState<ViewId>('plan');
  const view = props.view ?? internalView;
  const [internalSelected, setInternalSelected] = useState<string | null>(null);
  const selectedId = props.selectedNodeId !== undefined ? props.selectedNodeId : internalSelected;
  const [follow, setFollow] = useState(true);
  const live = useLiveGraph(graph, events, follow);
  const document = live.document;

  const [layouts, setLayouts] = useState<Record<ViewId, ViewLayoutState>>(() => initialLayouts(graph, props.layouts));
  const layoutsRef = useRef(layouts);
  layoutsRef.current = layouts;
  const [query, setQuery] = useState(props.initialQuery ?? '');
  const [filters, setFilters] = useState<NodeFilterState>(props.initialFilters ?? {});
  const [collapsed, setCollapsed] = useState<Set<string>>(new Set());
  const [focusPath, setFocusPath] = useState(false);
  const [toggles, setToggles] = useState({ deps: true, conflicts: true, critical: true, blocking: true });
  const [themeProp, setThemeProp] = useState(props.theme ?? 'dark');
  const [themeMode, setThemeMode] = useState<'dark' | 'light'>(() => resolveTheme(props.theme ?? 'dark'));
  const [filterOpen, setFilterOpen] = useState(false);
  const [helpOpen, setHelpOpen] = useState(false);
  const [waveHighlight, setWaveHighlight] = useState<number | null>(null);
  const [toast, setToast] = useState<string | null>(null);
  const [liveChanged, setLiveChanged] = useState<Set<string>>(new Set());
  const toastTimer = useRef<ReturnType<typeof setTimeout> | null>(null);

  useEffect(() => setThemeProp(props.theme ?? 'dark'), [props.theme]);
  useEffect(() => {
    setThemeMode(resolveTheme(themeProp));
    if (themeProp !== 'auto' || typeof window === 'undefined' || !window.matchMedia) return;
    const media = window.matchMedia('(prefers-color-scheme: dark)');
    const listener = () => setThemeMode(media.matches ? 'dark' : 'light');
    media.addEventListener?.('change', listener);
    return () => media.removeEventListener?.('change', listener);
  }, [themeProp]);

  useEffect(() => {
    setLayouts(initialLayouts(graph, props.layouts));
    setCollapsed(new Set());
    setWaveHighlight(null);
  }, [graph.id]);

  const frames = replayFrames ?? document.replayFrames ?? EMPTY_FRAMES;
  const [replay, setReplay] = useState<ReplayState>(() => createReplayState(frames));
  useEffect(() => {
    setReplay((prev) => {
      const index = Math.min(prev.index, Math.max(0, frames.length - 1));
      return index === prev.index ? prev : { ...prev, index };
    });
  }, [frames.length]);

  const isReplay = view === 'evolution' && frames.length > 0;
  const frameIndex = Math.max(0, Math.min(replay.index, Math.max(0, frames.length - 1)));
  const activeFrame = isReplay ? frames[frameIndex] : undefined;
  const displayDocument = activeFrame ? activeFrame.snapshot : document;
  const previousFrame = isReplay && frameIndex > 0 ? frames[frameIndex - 1]?.snapshot ?? null : null;
  const frameDiff = useMemo(
    () => (isReplay ? computeFrameDiff(previousFrame, displayDocument) : null),
    [isReplay, previousFrame, displayDocument],
  );
  const replayOps = activeFrame?.ops ?? frameDiff?.ops ?? [];

  const activeLayout = useMemo(
    () => ensureCoords(view, displayDocument, layouts[view] ?? createLayout(view, displayDocument)),
    [view, displayDocument, layouts],
  );
  const auto = useMemo(() => autoLayout(view, displayDocument), [view, displayDocument]);

  useEffect(() => {
    setLayouts((prev) => {
      const current = prev[view];
      if (!current) return prev;
      const ensured = ensureCoords(view, displayDocument, current);
      const same =
        Object.keys(ensured.coords).length === Object.keys(current.coords).length &&
        Object.entries(ensured.coords).every(([id, pos]) => {
          const other = current.coords[id];
          return other && other.x === pos.x && other.y === pos.y;
        });
      if (same) return prev;
      return { ...prev, [view]: ensured };
    });
  }, [view, displayDocument]);

  useEffect(() => {
    if (!live.lastChangedNodeId) return;
    setLiveChanged(new Set([live.lastChangedNodeId]));
    const timer = setTimeout(() => setLiveChanged(new Set()), 3200);
    return () => clearTimeout(timer);
  }, [live.lastChangedNodeId]);

  const showToast = useCallback((message: string) => {
    setToast(message);
    if (toastTimer.current) clearTimeout(toastTimer.current);
    toastTimer.current = setTimeout(() => setToast(null), 2200);
  }, []);

  const selectNode = useCallback(
    (id: string | null) => {
      if (id !== null && !displayDocument.nodes.some((node) => node.id === id)) return;
      if (props.selectedNodeId === undefined) setInternalSelected(id);
      callbacks?.onSelectNode?.(id);
    },
    [displayDocument, props.selectedNodeId, callbacks],
  );

  const toggleCollapse = useCallback((id: string) => {
    setCollapsed((prev) => {
      const next = new Set(prev);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });
  }, []);

  const copyCommand = useCallback(
    (command: string) => {
      void navigator.clipboard?.writeText(command).catch(() => undefined);
      callbacks?.onCopyCommand?.(command);
      showToast('已复制命令到剪贴板');
    },
    [callbacks, showToast],
  );

  const applyView = useCallback(
    (next: ViewId) => {
      if (props.view === undefined) setInternalView(next);
      callbacks?.onViewChange?.(next);
    },
    [props.view, callbacks],
  );

  const toggleTheme = useCallback(() => {
    const next = themeMode === 'dark' ? 'light' : 'dark';
    setThemeMode(next);
    callbacks?.onThemeChange?.(next);
  }, [themeMode, callbacks]);

  const clearFilters = useCallback(() => {
    setQuery('');
    setFilters({});
  }, []);

  const filterActive = query.trim().length > 0 || hasActiveFilter(filters);
  const visibility = useMemo(
    () => computeVisibility(displayDocument, query, filters),
    [displayDocument, query, filters],
  );

  const hiddenIds = useMemo(
    () => (view === 'deps' ? new Set<string>() : descendantsOf(displayDocument, collapsed)),
    [displayDocument, collapsed, view],
  );
  const focusIds = useMemo(
    () => (focusPath && selectedId ? ancestorPath(displayDocument, selectedId) : null),
    [focusPath, selectedId, displayDocument],
  );
  const blockingChain = useMemo(
    () => (view === 'deps' && toggles.blocking ? computeBlockingChain(displayDocument.nodes) : null),
    [view, toggles.blocking, displayDocument],
  );

  const criticalSet = useMemo(
    () => new Set(toggles.critical ? displayDocument.derived.criticalPath.nodeIds : []),
    [toggles.critical, displayDocument],
  );

  const { rfNodes } = useMemo(() => {
    const nodes: FlowNode[] = [];
    const waves = displayDocument.derived.waves;
    const added = frameDiff?.added ?? new Set<string>();
    const changed = frameDiff?.changed ?? new Set<string>();
    const selectedNodeInView = (id: string) => id === selectedId;

    for (const node of displayDocument.nodes) {
      if (view === 'deps' && node.kind !== 'leaf') continue;
      if (hiddenIds.has(node.id)) continue;
      const position = activeLayout.coords[node.id] ?? { x: 0, y: 0 };
      const collapsedHere = collapsed.has(node.id);
      const hasChildren = displayDocument.nodes.some((child) => child.parentId === node.id);
      const blockedByFilter = filterActive && !visibility.visible.has(node.id);
      const blockedByFocus = focusIds !== null && !focusIds.has(node.id);
      const blockedByChain = blockingChain !== null && !blockingChain.has(node.id);
      const wave = waves[node.id];
      const blockedByWave =
        waveHighlight !== null && view !== 'deps' && node.kind === 'leaf' && wave !== undefined && wave !== waveHighlight;
      const flags: NodeViewFlags = {
        selected: selectedNodeInView(node.id),
        matched: filterActive ? visibility.matched.has(node.id) : true,
        dimmed: blockedByFilter || blockedByFocus || blockedByChain || blockedByWave,
        collapsed: collapsedHere,
        hasChildren,
        added: isReplay ? added.has(node.id) : false,
        changed: isReplay ? changed.has(node.id) && !added.has(node.id) : liveChanged.has(node.id),
        removed: false,
        critical: criticalSet.has(node.id) && (view === 'waves' || view === 'deps' || view === 'plan'),
        focused: selectedNodeInView(node.id),
        ...(wave !== undefined ? { wave } : {}),
      };
      const data: NodeSlotProps & Record<string, unknown> = {
        node,
        document: displayDocument,
        view,
        flags,
        onSelect: selectNode,
        onToggleCollapse: toggleCollapse,
        ...(!readonly ? { onCopyCommand: copyCommand } : {}),
      };
      nodes.push({
        id: node.id,
        type: 'task',
        position,
        data,
        draggable: !readonly,
        selectable: false,
        className: readonly ? 'ltg-readonly' : undefined,
      });
    }

    if (isReplay && previousFrame && frameDiff?.removed.size) {
      for (const node of previousFrame.nodes) {
        if (!frameDiff.removed.has(node.id)) continue;
        const position = activeLayout.coords[node.id] ?? auto.coords[node.id] ?? { x: 0, y: 0 };
        const flags: NodeViewFlags = {
          selected: false,
          matched: false,
          dimmed: false,
          collapsed: false,
          hasChildren: false,
          added: false,
          changed: false,
          removed: true,
          critical: false,
          focused: false,
        };
        const data: NodeSlotProps & Record<string, unknown> = {
          node,
          document: previousFrame,
          view,
          flags,
          onSelect: () => undefined,
          onToggleCollapse: () => undefined,
        };
        nodes.push({
          id: `ghost:${node.id}`,
          type: 'task',
          position,
          data,
          draggable: false,
          selectable: false,
          focusable: false,
        });
      }
    }
    return { rfNodes: nodes };
  }, [
    displayDocument,
    view,
    hiddenIds,
    activeLayout,
    collapsed,
    filterActive,
    visibility,
    focusIds,
    blockingChain,
    waveHighlight,
    criticalSet,
    selectedId,
    isReplay,
    frameDiff,
    previousFrame,
    liveChanged,
    readonly,
    selectNode,
    toggleCollapse,
    copyCommand,
    auto,
  ]);

  const renderedIds = useMemo(
    () => new Set(rfNodes.filter((node) => !node.id.startsWith('ghost:')).map((node) => node.id)),
    [rfNodes],
  );

  const rfEdges = useMemo(() => {
    const edges: FlowEdge[] = [];
    for (const edge of displayDocument.edges) {
      if (edge.kind === 'tree' && (view === 'waves' || view === 'deps')) continue;
      if (edge.kind === 'dependency' && !toggles.deps) continue;
      if (edge.kind === 'conflict' && !toggles.conflicts) continue;
      if (!renderedIds.has(edge.from) || !renderedIds.has(edge.to)) continue;
      const connected = selectedId !== null && (edge.from === selectedId || edge.to === selectedId);
      const label =
        edge.kind === 'conflict'
          ? edge.label ?? (edge.conflictKind === 'write' ? '写域重叠' : '资源冲突')
          : edge.kind === 'dependency' && connected
            ? edge.status === 'satisfied'
              ? '已满足'
              : '未满足'
            : undefined;
      const data: TaskEdgeData & Record<string, unknown> = {
        edge,
        view,
        highlighted: connected,
        ...(label !== undefined ? { label } : {}),
        selected: connected && edge.kind !== 'tree',
      };
      edges.push({
        id: edge.id,
        source: edge.from,
        target: edge.to,
        type: 'task',
        data,
        selectable: false,
      });
    }
    return edges;
  }, [displayDocument, view, toggles.deps, toggles.conflicts, renderedIds, selectedId]);

  const nodeTypes = useMemo(() => {
    const CustomNode = slots?.node;
    if (!CustomNode) return { task: NodeTypeDefault };
    const SlotNodeType = (nodeProps: NodeProps) => (
      <CustomNode {...(nodeProps.data as unknown as NodeSlotProps)} />
    );
    return { task: SlotNodeType };
  }, [slots?.node]);
  const edgeTypes = useMemo(() => makeEdgeTypes(slots?.edge), [slots?.edge]);

  const selectedNode = useMemo(
    () => (selectedId ? displayDocument.nodes.find((node) => node.id === selectedId) ?? null : null),
    [selectedId, displayDocument],
  );

  const onNodesChange: OnNodesChange = useCallback(
    (changes) => {
      const moved: [string, { x: number; y: number }][] = [];
      for (const change of changes) {
        if (change.type === 'position' && change.position && !change.id.startsWith('ghost:')) {
          moved.push([change.id, change.position]);
        }
      }
      if (!moved.length) return;
      setLayouts((prev) => {
        const current = ensureCoords(view, displayDocument, prev[view] ?? createLayout(view, displayDocument));
        const coords = { ...current.coords };
        for (const [id, position] of moved) {
          const existing = coords[id];
          if (!existing) continue;
          coords[id] = { ...existing, x: Math.round(position.x), y: Math.round(position.y) };
        }
        return { ...prev, [view]: { ...current, coords } };
      });
    },
    [view, displayDocument],
  );

  const onNodeDragStop: OnNodeDrag = useCallback(
    (_event, node) => {
      const next = dragNode(activeLayout, node.id, node.position);
      setLayouts((prev) => ({ ...prev, [view]: next }));
      callbacks?.onLayoutChange?.(view, next);
    },
    [activeLayout, view, callbacks],
  );

  const viewports = useRef<Partial<Record<ViewId, Viewport>>>({});
  const previousView = useRef<ViewId>(view);
  useEffect(() => {
    if (previousView.current === view) return;
    previousView.current = view;
    const saved = viewports.current[view];
    const id = window.setTimeout(() => {
      if (saved) reactFlow.setViewport(saved);
      else void reactFlow.fitView({ padding: 0.14, maxZoom: 1 });
    }, 0);
    return () => window.clearTimeout(id);
  }, [view, reactFlow]);

  useEffect(() => {
    const id = window.setTimeout(() => {
      if (view === 'evolution' && frames.length && replay.autoFit) {
        void reactFlow.fitView({ padding: 0.16, maxZoom: 1.1 });
      } else if (!viewports.current[view]) {
        void reactFlow.fitView({ padding: 0.14, maxZoom: 1 });
      }
    }, 0);
    return () => window.clearTimeout(id);
  }, [replay.index, replay.autoFit, frames.length]);

  useEffect(() => {
    if (!replay.playing || frames.length < 2) return;
    const timer = setTimeout(() => {
      setReplay((prev) => advanceReplay(prev, frames.length).state);
    }, replay.speedMs);
    return () => clearTimeout(timer);
  }, [replay.playing, replay.index, replay.speedMs, frames.length]);

  const fitView = useCallback(
    (options?: { padding?: number; maxZoom?: number }) => {
      void reactFlow.fitView({ padding: options?.padding ?? 0.14, maxZoom: options?.maxZoom ?? 1 });
    },
    [reactFlow],
  );

  const docForView = useCallback(
    (target: ViewId) => (target === 'evolution' && frames.length ? frames[frameIndex]?.snapshot ?? displayDocument : displayDocument),
    [frames, frameIndex, displayDocument],
  );

  const resetLayoutFn = useCallback(
    (target: ViewId = view) => {
      const targetDoc = docForView(target);
      const next = resetViewLayout(target, targetDoc, layoutsRef.current[target]);
      setLayouts((prev) => ({ ...prev, [target]: next }));
      callbacks?.onLayoutChange?.(target, next);
      if (target === view) window.setTimeout(() => void reactFlow.fitView({ padding: 0.14, maxZoom: 1 }), 0);
    },
    [view, docForView, callbacks, reactFlow],
  );

  const getLayout = useCallback(
    (target: ViewId = view): ViewLayoutState => {
      const current = layoutsRef.current[target] ?? createLayout(target, docForView(target));
      return ensureCoords(target, docForView(target), current);
    },
    [view, docForView],
  );

  const setLayoutFn = useCallback((target: ViewId, layout: ViewLayoutState) => {
    const next = normalizeLayout(layout);
    setLayouts((prev) => ({ ...prev, [target]: next }));
  }, []);

  const play = useCallback(() => {
    if (frames.length < 2) return;
    setReplay((prev) =>
      prev.index >= frames.length - 1
        ? { ...createReplayState(frames, prev.autoFit), speedMs: prev.speedMs, playing: true, index: 0 }
        : { ...prev, playing: true },
    );
  }, [frames]);
  const pause = useCallback(() => setReplay((prev) => ({ ...prev, playing: false })), []);
  const jumpToFrame = useCallback(
    (index: number) => {
      setReplay((prev) => setReplayIndex(prev, index, frames.length));
    },
    [frames.length],
  );
  const toggleFollow = useCallback(() => {
    setFollow((prev) => {
      if (prev) return false;
      live.clearNewEvents();
      return true;
    });
  }, [live]);
  const resumeFollow = useCallback(() => {
    setFollow(true);
    live.clearNewEvents();
  }, [live]);

  const restartReplay = useCallback(() => {
    const firstDoc = frames[0]?.snapshot ?? document;
    const next = resetViewLayout('evolution', firstDoc, layoutsRef.current.evolution);
    setLayouts((prev) => ({ ...prev, evolution: next }));
    callbacks?.onLayoutChange?.('evolution', next);
    setReplay((prev) => ({ ...createReplayState(frames, prev.autoFit), speedMs: prev.speedMs, playing: frames.length > 1 }));
    window.setTimeout(() => void reactFlow.fitView({ padding: 0.16, maxZoom: 1.1 }), 0);
    showToast('已从头重播并重置演进布局');
  }, [frames, document, callbacks, reactFlow, showToast]);

  const stepFrame = useCallback(
    (delta: number) => {
      setReplay((prev) => ({ ...setReplayIndex(prev, prev.index + delta, frames.length), playing: false }));
    },
    [frames.length],
  );

  const cycleSpeed = useCallback(() => setReplay((prev) => cycleReplaySpeed(prev)), []);
  const toggleAutoFit = useCallback(() => {
    setReplay((prev) => {
      const next = { ...prev, autoFit: !prev.autoFit };
      if (next.autoFit) {
        window.setTimeout(() => void reactFlow.fitView({ padding: 0.16, maxZoom: 1.1 }), 0);
      }
      return next;
    });
  }, [reactFlow]);

  useImperativeHandle(
    innerRef,
    () => ({
      fitView,
      resetLayout: (target?: ViewId) => resetLayoutFn(target),
      getLayout: (target: ViewId) => getLayout(target),
      setLayout: (target: ViewId, layout: ViewLayoutState) => setLayoutFn(target, layout),
      pauseFollow: () => setFollow(false),
      resumeFollow,
      jumpToFrame,
      play,
      pause,
    }),
    [innerRef, fitView, resetLayoutFn, getLayout, setLayoutFn, resumeFollow, jumpToFrame, play, pause],
  );

  useEffect(() => {
    const onKeyDown = (event: KeyboardEvent) => {
      const target = event.target as HTMLElement | null;
      const typing =
        !!target &&
        (target.tagName === 'INPUT' ||
          target.tagName === 'TEXTAREA' ||
          target.tagName === 'SELECT' ||
          target.isContentEditable);
      if (event.key === 'Escape') {
        if (helpOpen) setHelpOpen(false);
        else if (filterOpen) setFilterOpen(false);
        else if (selectedId !== null) selectNode(null);
        return;
      }
      if (typing) return;
      if (event.key === '?' || (event.shiftKey && event.key === '/')) {
        event.preventDefault();
        setHelpOpen((prev) => !prev);
        return;
      }
      if (event.key === '/') {
        event.preventDefault();
        searchRef.current?.focus();
        return;
      }
      if (/^[1-5]$/.test(event.key)) {
        const next = views[Number(event.key) - 1];
        if (next) {
          event.preventDefault();
          applyView(next);
        }
        return;
      }
      if (event.key === 't' || event.key === 'T') {
        toggleTheme();
        return;
      }
      if (event.key === 'P' || event.key === 'p') {
        event.preventDefault();
        toggleFollow();
        return;
      }
      if (event.key === 'F' || event.key === 'f') {
        if (selectedId) {
          event.preventDefault();
          setFocusPath((prev) => !prev);
        }
        return;
      }
      if (view === 'evolution' && frames.length > 0) {
        if (event.key === ' ') {
          event.preventDefault();
          if (replay.playing) pause();
          else play();
          return;
        }
        if (event.key === 'r' || event.key === 'R') {
          event.preventDefault();
          restartReplay();
          return;
        }
      }
      const closestNode = target?.closest<HTMLElement>('[data-node-id]') ?? null;
      if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
        const nodes = [...(rootRef.current?.querySelectorAll<HTMLElement>('[data-node-id]') ?? [])].filter(
          (el) => !el.classList.contains('is-removed'),
        );
        if (!nodes.length) return;
        const index = closestNode ? nodes.indexOf(closestNode) : -1;
        const nextIndex =
          event.key === 'ArrowDown'
            ? Math.min(nodes.length - 1, index + 1)
            : Math.max(0, index === -1 ? 0 : index - 1);
        nodes[nextIndex]?.focus();
        event.preventDefault();
        return;
      }
      if (closestNode && (event.key === 'ArrowLeft' || event.key === 'ArrowRight')) {
        const nodeId = closestNode.dataset.nodeId;
        if (!nodeId) return;
        const children = displayDocument.nodes.filter((node) => node.parentId === nodeId);
        event.preventDefault();
        if (event.key === 'ArrowLeft') {
          if (collapsed.has(nodeId)) return;
          if (children.length) {
            toggleCollapse(nodeId);
          } else {
            const parent = displayDocument.nodes.find((node) => node.id === nodeId)?.parentId;
            if (parent) rootRef.current?.querySelector<HTMLElement>(`[data-node-id="${CSS.escape(parent)}"]`)?.focus();
          }
        } else if (collapsed.has(nodeId)) {
          toggleCollapse(nodeId);
        } else if (children[0]) {
          rootRef.current?.querySelector<HTMLElement>(`[data-node-id="${CSS.escape(children[0].id)}"]`)?.focus();
        }
        return;
      }
      if ((event.key === 'Enter' || event.key === ' ') && closestNode && !target?.closest('button')) {
        const nodeId = closestNode.dataset.nodeId;
        if (nodeId) {
          event.preventDefault();
          selectNode(nodeId);
        }
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [
    helpOpen,
    filterOpen,
    selectedId,
    selectNode,
    views,
    applyView,
    toggleTheme,
    toggleFollow,
    view,
    frames.length,
    replay.playing,
    pause,
    play,
    restartReplay,
    collapsed,
    displayDocument,
    toggleCollapse,
  ]);

  const onSearchKeyDown = (event: ReactKeyboardEvent<HTMLInputElement>) => {
    if (event.key !== 'Enter') return;
    const first = displayDocument.nodes.find(
      (node) =>
        (!filterActive || visibility.matched.has(node.id)) &&
        (view !== 'deps' || node.kind === 'leaf'),
    );
    if (!first) return;
    selectNode(first.id);
    const pos = activeLayout.coords[first.id];
    if (pos) {
      const cfg = VIEW_CONFIG[view];
      void reactFlow.setCenter(pos.x + cfg.cardW / 2, pos.y + cfg.cardH / 2, { zoom: 1, duration: 220 });
    }
    window.setTimeout(() => {
      rootRef.current?.querySelector<HTMLElement>(`[data-node-id="${CSS.escape(first.id)}"]`)?.focus();
    }, 0);
  };

  const waveNumbers = useMemo(() => {
    const set = new Set<number>();
    for (const node of displayDocument.nodes) {
      const wave = displayDocument.derived.waves[node.id];
      if (wave !== undefined) set.add(wave);
    }
    return [...set].sort((a, b) => a - b);
  }, [displayDocument]);

  const Inspector = slots?.inspector ?? DefaultInspector;
  const inspectorOpen = selectedId !== null;
  const toolbarBase = {
    view,
    views,
    document: displayDocument,
    readonly,
    onViewChange: applyView,
    onResetLayout: () => resetLayoutFn(view),
    onFitView: () => fitView(),
    onZoom: (delta: number) => {
      if (delta > 0) void reactFlow.zoomIn({ duration: 100 });
      else void reactFlow.zoomOut({ duration: 100 });
    },
    onToggleFollow: toggleFollow,
    follow,
    toggles,
    onToggle: (key: 'deps' | 'conflicts' | 'critical' | 'blocking') =>
      setToggles((prev) => ({ ...prev, [key]: !prev[key] })),
  };
  const ToolbarSlot = slots?.toolbar;
  const MinimapSlot = slots?.minimap;
  const ReplayDockSlot = slots?.replayDock;

  const connection: ConnectionState = readonly ? 'readonly' : live.connection;
  const fatalError = error ?? (live.resyncError && document.nodes.length === 0 ? { kind: 'unavailable', message: live.resyncError } : null);
  const connectionBanner =
    live.resyncNotice && connection === 'live'
      ? { tone: 'warn', text: `正在补齐事件（${live.resyncNotice}）…` }
      : connection === 'reconnecting' || connection === 'offline'
        ? {
            tone: 'warn',
            text: `显示缓存快照 · 生成于 ${document.generatedAt}`,
            action: true,
          }
        : live.resyncError
          ? { tone: 'error', text: `重连失败：${live.resyncError}`, action: true }
          : null;

  const showEmpty = !loading && !fatalError && displayDocument.nodes.length === 0;
  const showNoMatch = !loading && !fatalError && !showEmpty && filterActive && visibility.matched.size === 0;

  return (
    <div
      ref={rootRef}
      className={`ltg-root ${className ?? ''}`}
      data-ltg-theme={themeMode}
      data-testid="live-task-graph"
      data-graph-mode={graphMode}
      data-view={view}
    >
      <header className="ltg-topbar">
        <div className="ltg-brand">
          <span className="ltg-brand-mark" aria-hidden="true">TG</span>
          <span className="ltg-brand-name">Live Task Graph</span>
          <span className="ltg-brand-sub">Torcho · 只读派生视图</span>
        </div>
        <div className="ltg-topbar-meta">
          <b data-testid="graph-title">{displayDocument.title}</b>
          <span>· {displayDocument.planVersion}</span>
          <span>· rev {displayDocument.stateRevision}</span>
        </div>
        <label className="ltg-search">
          <span className="ltg-search-icon" aria-hidden="true">⌕</span>
          <input
            ref={searchRef}
            type="search"
            value={query}
            onChange={(event) => setQuery(event.target.value)}
            onKeyDown={onSearchKeyDown}
            placeholder="搜索节点、状态、Agent、写域…  (/ 聚焦)"
            aria-label="搜索节点"
            data-testid="search-input"
          />
          {query && (
            <button type="button" className="ltg-search-clear" aria-label="清除搜索" onClick={() => setQuery('')}>✕</button>
          )}
        </label>
        <span className="ltg-conn" data-state={connection} role="status" aria-live="polite">
          <span className="ltg-conn-dot" aria-hidden="true" />
          {CONNECTION_LABEL[connection]}
        </span>
        <button
          type="button"
          className="ltg-icon-btn"
          aria-label="筛选"
          aria-pressed={filterOpen}
          onClick={() => setFilterOpen((prev) => !prev)}
        >
          筛选{hasActiveFilter(filters) ? ' ●' : ''}
        </button>
        <button
          type="button"
          className="ltg-icon-btn"
          aria-label="切换深浅主题"
          title="切换主题 (T)"
          onClick={toggleTheme}
        >
          {themeMode === 'dark' ? '☾' : '☀'}
        </button>
        {!readonly && callbacks?.onShare && (
          <button type="button" className="ltg-icon-btn ltg-btn--hide-sm" aria-label="分享导出" onClick={() => callbacks.onShare?.()}>
            分享
          </button>
        )}
        <button type="button" className="ltg-icon-btn" aria-label="说明与快捷键" onClick={() => setHelpOpen(true)}>?</button>
      </header>

      <div className="ltg-viewbar">
        <div className="ltg-tabs ltg-mode-tabs" role="tablist" aria-label="主图切换">
          {(['spec', 'model', 'tasks'] as GraphMode[]).map((mode) => (
            <button
              key={mode}
              type="button"
              role="tab"
              className="ltg-tab ltg-tab--mode"
              aria-selected={graphMode === mode}
              data-testid={`graph-mode-${mode}`}
              onClick={() => setGraphMode(mode)}
            >
              {GRAPH_MODE_LABELS[mode]}
            </button>
          ))}
        </div>
        {graphMode === 'tasks' && (
          <div className="ltg-tabs" role="tablist" aria-label="默认视图">
            {views.map((item, index) => (
              <button
                key={item}
                type="button"
                role="tab"
                className="ltg-tab"
                aria-selected={view === item}
                data-testid={`view-tab-${item}`}
                onClick={() => applyView(item)}
              >
                <span className="ltg-tab-key" aria-hidden="true">{index + 1}</span>
                {VIEW_LABELS[item]}
              </button>
            ))}
          </div>
        )}
        {graphMode === 'tasks' && (ToolbarSlot ? <ToolbarSlot {...toolbarBase} /> : (
          <div className="ltg-toolbar" role="toolbar" aria-label="视图工具">
            <button
              type="button"
              className="ltg-icon-btn"
              aria-label="依赖"
              aria-pressed={toggles.deps}
              onClick={() => setToggles((prev) => ({ ...prev, deps: !prev.deps }))}
            >
              依赖
            </button>
            <button
              type="button"
              className="ltg-icon-btn"
              aria-label="冲突"
              aria-pressed={toggles.conflicts}
              onClick={() => setToggles((prev) => ({ ...prev, conflicts: !prev.conflicts }))}
            >
              冲突
            </button>
            {(view === 'waves' || view === 'deps') && (
              <button
                type="button"
                className="ltg-icon-btn"
                aria-label="关键路径"
                aria-pressed={toggles.critical}
                onClick={() => setToggles((prev) => ({ ...prev, critical: !prev.critical }))}
              >
                关键路径
              </button>
            )}
            {view === 'deps' && (
              <button
                type="button"
                className="ltg-icon-btn"
                aria-label="阻塞链"
                aria-pressed={toggles.blocking}
                onClick={() => setToggles((prev) => ({ ...prev, blocking: !prev.blocking }))}
              >
                阻塞链
              </button>
            )}
            {(view === 'plan' || view === 'waves') &&
              waveNumbers.map((wave) => (
                <button
                  key={wave}
                  type="button"
                  className="ltg-icon-btn"
                  aria-pressed={waveHighlight === wave}
                  aria-label={`高亮波次 W${wave}`}
                  onClick={() => setWaveHighlight((prev) => (prev === wave ? null : wave))}
                >
                  W{wave}
                </button>
              ))}
            <span className="ltg-toolbar-sep" />
            {(view === 'plan' || view === 'execution' || view === 'waves') && (
              <>
                <button
                  type="button"
                  className="ltg-icon-btn"
                  aria-label="折叠全部子树"
                  onClick={() =>
                    setCollapsed(
                      new Set(displayDocument.nodes.filter((node) => node.kind !== 'leaf').map((node) => node.id)),
                    )
                  }
                >
                  折叠
                </button>
                <button type="button" className="ltg-icon-btn" aria-label="展开全部子树" onClick={() => setCollapsed(new Set())}>
                  展开
                </button>
              </>
            )}
            <button type="button" className="ltg-icon-btn" aria-label="缩小" onClick={() => void reactFlow.zoomOut({ duration: 100 })}>−</button>
            <button type="button" className="ltg-icon-btn" aria-label="放大" onClick={() => void reactFlow.zoomIn({ duration: 100 })}>+</button>
            <button type="button" className="ltg-icon-btn" aria-label="适应画布" onClick={() => fitView()}>适应</button>
            <button type="button" className="ltg-icon-btn" aria-label="重置当前视图布局" onClick={() => resetLayoutFn(view)}>
              重置布局
            </button>
            <span className="ltg-toolbar-sep" />
            <button
              type="button"
              className="ltg-icon-btn"
              aria-pressed={!follow}
              aria-label={follow ? '暂停跟随实时更新' : '恢复跟随实时更新'}
              title="暂停/恢复跟随 (P)"
              onClick={toggleFollow}
            >
              {follow ? '跟随中' : '已暂停'}
            </button>
          </div>
        ))}
      </div>

      <div className="ltg-workspace">
        <div className="ltg-stage">
          {graphMode === 'spec' ? (
            <SpecGraphView graph={displayDocument.specGraph} />
          ) : graphMode === 'model' ? (
            <StateMachineGraphView graph={displayDocument.stateMachineGraph} graphs={displayDocument.stateMachineGraphs} specs={displayDocument.artifacts?.specs} />
          ) : (
            <>
          {view === 'deps' && (
            <div className="ltg-stage-layer ltg-scope-chips" aria-label="范围节点">
              <span className="ltg-chip ltg-chip--static">范围</span>
              {displayDocument.nodes
                .filter((node) => node.kind !== 'leaf')
                .map((node) => (
                  <button
                    key={node.id}
                    type="button"
                    className="ltg-chip"
                    aria-pressed={selectedId === node.id}
                    onClick={() => selectNode(node.id)}
                  >
                    <span className="ltg-mono">{node.position ?? node.id}</span> {node.title}
                  </button>
                ))}
            </div>
          )}

          {(view === 'waves' || view === 'deps') && auto.meta?.waves && (
            <div className="ltg-wave-headers" aria-hidden="true" data-testid="wave-headers">
              {auto.meta.waves.map((column) => {
                const nodesInColumn = column.nodeIds
                  .map((id) => displayDocument.nodes.find((node) => node.id === id))
                  .filter((node): node is GraphNode => !!node);
                const ready = nodesInColumn.filter((node) => displayDocument.derived.readiness[node.id] === 'ready').length;
                const waiting = nodesInColumn.filter((node) => node.wait?.type === 'dependency').length;
                const human = nodesInColumn.filter((node) => node.wait?.type === 'approval').length;
                const done = nodesInColumn.filter((node) => node.taskState === 'DONE').length;
                return (
                  <div
                    key={column.wave}
                    className="ltg-wave-header"
                    style={{
                      left: viewport.x + column.x * viewport.zoom,
                      top: view === 'deps' ? 46 : 6,
                      width: VIEW_CONFIG[view].cardW,
                    }}
                  >
                    <b>W{column.wave}</b>
                    <span>就绪 {ready} · 等待 {waiting} · 人工 {human} · 完成 {done}</span>
                  </div>
                );
              })}
            </div>
          )}

          {connectionBanner && (
            <div
              className={`ltg-stage-layer ltg-conn-banner ltg-conn-banner--${connectionBanner.tone}`}
              role="status"
              aria-live="polite"
              data-testid="connection-banner"
            >
              <span>{connectionBanner.text}</span>
              {connectionBanner.action && !readonly && (
                <button type="button" className="ltg-btn" onClick={live.reconnectNow}>立即重连</button>
              )}
            </div>
          )}
          {!follow && live.newEvents > 0 && (
            <div
              className="ltg-stage-layer ltg-conn-banner ltg-conn-banner--warn"
              style={{ top: 54 }}
              role="status"
              aria-live="polite"
              data-testid="follow-banner"
            >
              <span>已暂停跟随 · {live.newEvents} 条新事件</span>
              <button type="button" className="ltg-btn ltg-btn--primary" onClick={resumeFollow}>回到当前</button>
            </div>
          )}

          <ReactFlow
            nodes={rfNodes}
            edges={rfEdges}
            nodeTypes={nodeTypes}
            edgeTypes={edgeTypes}
            onNodesChange={onNodesChange}
            onNodeDragStop={onNodeDragStop}
            onNodeClick={(_event, node) => {
              if (!node.id.startsWith('ghost:')) selectNode(node.id);
            }}
            onPaneClick={() => selectNode(null)}
            onMoveEnd={(_event, nextViewport) => {
              viewports.current[view] = nextViewport;
              setLayouts((prev) => {
                const current = prev[view];
                if (!current || Math.abs(current.zoom - nextViewport.zoom) < 0.001) return prev;
                return { ...prev, [view]: { ...current, zoom: nextViewport.zoom } };
              });
            }}
            nodesDraggable={!readonly}
            nodesConnectable={false}
            elementsSelectable={false}
            zoomOnDoubleClick={false}
            minZoom={0.2}
            maxZoom={2}
            proOptions={{ hideAttribution: true }}
            onlyRenderVisibleElements={false}
          >
            {MinimapSlot ? (
              <div className="ltg-minimap-slot">
                <MinimapSlot document={displayDocument} view={view} />
              </div>
            ) : (
              <MiniMap pannable zoomable nodeColor={() => 'var(--ltg-panel-3)'} maskColor="transparent" />
            )}
          </ReactFlow>

          {isReplay && (
            <>
              {ReplayDockSlot ? (
                <ReplayDockSlot
                  frames={frames}
                  state={{ ...replay, index: frameIndex }}
                  ops={replayOps}
                  onPlayPause={() => (replay.playing ? pause() : play())}
                  onStep={stepFrame}
                  onJump={jumpToFrame}
                  onSpeed={cycleSpeed}
                  onRestart={restartReplay}
                  onAutoFit={toggleAutoFit}
                />
              ) : (
                <ReplayDock
                  frames={frames}
                  state={{ ...replay, index: frameIndex }}
                  ops={replayOps}
                  onPlayPause={() => (replay.playing ? pause() : play())}
                  onStep={stepFrame}
                  onJump={jumpToFrame}
                  onSpeed={cycleSpeed}
                  onRestart={restartReplay}
                  onAutoFit={toggleAutoFit}
                />
              )}
              <EvolutionPanel
                document={displayDocument}
                frames={frames}
                frameIndex={frameIndex}
                ops={replayOps}
                onSelectNode={(id) => selectNode(id)}
              />
            </>
          )}

          {loading && (
            <div className="ltg-skeleton" role="status" aria-live="polite" data-testid="loading-state">
              <div className="ltg-skeleton-card">
                <b>正在读取图快照与派生布局…</b>
                <div className="ltg-skeleton-row" />
                <div className="ltg-skeleton-row" />
                <div className="ltg-skeleton-row" />
              </div>
            </div>
          )}

          {fatalError && (
            <div className="ltg-empty-panel" role="alert" data-testid="error-state">
              <h3>无法读取图快照</h3>
              <p>
                {fatalError.kind ? <code>{fatalError.kind}</code> : null} {fatalError.message}
              </p>
              {fatalError.hint && <p>{fatalError.hint}</p>}
              <button
                type="button"
                className="ltg-btn ltg-btn--primary"
                onClick={() => (props.onRetry ? props.onRetry() : live.reconnectNow())}
              >
                重试
              </button>
            </div>
          )}

          {showEmpty && (
            <div className="ltg-empty-panel" data-testid="empty-state">
              <h3>此变更还没有任务</h3>
              <p>OpenSpec 任务文档里没有节点；读取模型不会推断结构。</p>
            </div>
          )}

          {showNoMatch && (
            <div className="ltg-empty-panel" data-testid="no-match-state">
              <h3>没有匹配的节点</h3>
              <p>当前搜索与筛选条件下没有匹配节点。祖先节点会作为上下文保留。</p>
              <button type="button" className="ltg-btn ltg-btn--primary" onClick={clearFilters}>清除条件</button>
            </div>
          )}

          {toast && <div className="ltg-toast" role="status" aria-live="polite">{toast}</div>}
            </>
          )}
        </div>

        {inspectorOpen && (
          <button
            type="button"
            className="ltg-drawer-scrim"
            aria-label="关闭详情抽屉"
            onClick={() => selectNode(null)}
          />
        )}
        <aside
          className={`ltg-inspector ${inspectorOpen ? 'is-open' : ''}`}
          aria-label="节点详情与概览"
          data-testid="inspector"
        >
          <Inspector
            document={displayDocument}
            node={selectedNode}
            view={view}
            readonly={readonly}
            onClose={() => selectNode(null)}
            onSelect={(id) => selectNode(id)}
            onCopyCommand={copyCommand}
            onFocusPath={(id) => {
              setFocusPath((prev) => (selectedId === id ? !prev : true));
              selectNode(id);
            }}
          />
        </aside>
      </div>

      <StatusBar
        document={displayDocument}
        view={view}
        pinnedCount={activeLayout.pinned instanceof Set ? activeLayout.pinned.size : activeLayout.pinned.length}
        readonly={readonly || displayDocument.redacted === true}
        frameLabel={activeFrame ? `${frameIndex + 1}/${frames.length} ${activeFrame.version}` : undefined}
        onShowHelp={() => setHelpOpen(true)}
      />

      {filterOpen && (
        <FilterPopover
          document={displayDocument}
          filters={filters}
          onChange={setFilters}
          onClear={() => setFilters({})}
          onClose={() => setFilterOpen(false)}
        />
      )}
      {helpOpen && <HelpDialog onClose={() => setHelpOpen(false)} />}
    </div>
  );
}

export const LiveTaskGraph = forwardRef<LiveTaskGraphRef, LiveTaskGraphProps>(function LiveTaskGraph(props, ref) {
  return (
    <ReactFlowProvider>
      <LiveTaskGraphInner {...props} innerRef={ref} />
    </ReactFlowProvider>
  );
});
