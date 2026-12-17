import type { GraphDocument, GraphNode, GraphEdge, ViewId, ReplayState } from '@live-task-graph/core';
import type { ConnectionState, GraphAdapter } from '@live-task-graph/core';

export type NodeViewFlags = {
  selected: boolean;
  matched: boolean;
  dimmed: boolean;
  collapsed: boolean;
  hasChildren: boolean;
  added: boolean;
  changed: boolean;
  removed: boolean;
  critical: boolean;
  focused: boolean;
  wave?: number;
};

export type NodeSlotProps = {
  node: GraphNode;
  document: GraphDocument;
  view: ViewId;
  flags: NodeViewFlags;
  onSelect: (id: string) => void;
  onToggleCollapse: (id: string) => void;
  onCopyCommand?: (command: string) => void;
};

export type EdgeSlotProps = {
  edge: GraphEdge;
  view: ViewId;
  highlighted: boolean;
  label?: string;
};

export type ToolbarSlotProps = {
  view: ViewId;
  views: ViewId[];
  document: GraphDocument;
  readonly: boolean;
  onViewChange: (view: ViewId) => void;
  onResetLayout: () => void;
  onFitView: () => void;
  onZoom: (delta: number) => void;
  onToggleFollow: () => void;
  follow: boolean;
  toggles: { deps: boolean; conflicts: boolean; critical: boolean; blocking: boolean };
  onToggle: (key: 'deps' | 'conflicts' | 'critical' | 'blocking') => void;
};

export type InspectorSlotProps = {
  document: GraphDocument;
  node: GraphNode | null;
  view: ViewId;
  readonly: boolean;
  onClose: () => void;
  onSelect: (id: string, options?: { jumpToFrame?: boolean }) => void;
  onCopyCommand: (command: string) => void;
  onFocusPath: (id: string) => void;
};

export type MinimapSlotProps = {
  document: GraphDocument;
  view: ViewId;
};

export type ReplayDockSlotProps = {
  frames: import('@live-task-graph/core').ReplayFrame[];
  state: ReplayState;
  ops: import('@live-task-graph/core').ReplayOp[];
  onPlayPause: () => void;
  onStep: (delta: number) => void;
  onJump: (index: number) => void;
  onSpeed: () => void;
  onRestart: () => void;
  onAutoFit: () => void;
};

export type GraphSlots = {
  node?: React.ComponentType<NodeSlotProps>;
  edge?: React.ComponentType<EdgeSlotProps>;
  toolbar?: React.ComponentType<ToolbarSlotProps>;
  inspector?: React.ComponentType<InspectorSlotProps>;
  minimap?: React.ComponentType<MinimapSlotProps>;
  replayDock?: React.ComponentType<ReplayDockSlotProps>;
};

export type GraphErrorInfo = {
  kind?: string;
  message: string;
  hint?: string;
};

export type LiveTaskGraphCallbacks = {
  onSelectNode?: (id: string | null) => void;
  onViewChange?: (view: ViewId) => void;
  onLayoutChange?: (view: ViewId, layout: import('@live-task-graph/core').ViewLayoutState) => void;
  onCopyCommand?: (command: string) => void;
  onShare?: () => void;
  onThemeChange?: (theme: 'dark' | 'light') => void;
  onConnectionChange?: (state: ConnectionState) => void;
};

export type LiveTaskGraphRef = {
  fitView(options?: { padding?: number; maxZoom?: number }): void;
  resetLayout(view?: ViewId): void;
  getLayout(view: ViewId): import('@live-task-graph/core').ViewLayoutState;
  setLayout(view: ViewId, layout: import('@live-task-graph/core').ViewLayoutState): void;
  pauseFollow(): void;
  resumeFollow(): void;
  jumpToFrame(index: number): void;
  play(): void;
  pause(): void;
};

export type TaskNodeData = {
  node: GraphNode;
  document: GraphDocument;
  view: ViewId;
  flags: NodeViewFlags;
  onSelect: (id: string) => void;
  onToggleCollapse: (id: string) => void;
  onCopyCommand?: (command: string) => void;
};

export type TaskEdgeData = {
  edge: GraphEdge;
  view: ViewId;
  highlighted: boolean;
  label?: string;
  selected: boolean;
};

export type { GraphAdapter };
