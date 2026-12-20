import type {
  AdmissionFact,
  AgentRow,
  AgentState,
  AgentWindowMode,
  BlockedDownstreamEntry,
  ChangeArtifacts,
  CoreNodeEvent,
  CoreNodeState,
  DecisionKey,
  DecisionRecord,
  EvidenceRecord,
  GroupMode,
  GroupRow,
  GroupState,
  NewlyReadyEntry,
  NodeWaitInfo,
  QueueReservation,
  SandboxEnforcementState,
  SpecGraph,
  StateEvent,
  StateMachineGraph,
  TaskGraphCacheInfo,
  TaskState,
  WaitFact,
  WorkspaceFact,
} from '@live-task-graph/core';

export const CORE_STATE_FORMAT_VERSION = 1 as const;

export const CORE_NODE_STATES: readonly CoreNodeState[] = [
  'pending',
  'ready',
  'active',
  'waiting',
  'verifying',
  'completed',
  'failed',
  'cancelled',
];

export const CORE_NODE_EVENTS: readonly CoreNodeEvent[] = [
  'dependencies_satisfied',
  'activate',
  'block',
  'signal_ready',
  'normal_turn_end',
  'deterministic_completed',
  'verification_passed',
  'verification_failed',
  'fail',
  'cancel',
  'executor_lost',
];

export const AGENT_STATES: readonly AgentState[] = [
  'created',
  'ready',
  'idle',
  'active',
  'retiring',
  'retired',
  'failed',
  'quarantined',
];

export const GROUP_STATES: readonly GroupState[] = ['active', 'waiting', 'archived'];

export const GROUP_MODES: readonly GroupMode[] = ['hierarchical', 'claim_board', 'best_of_n'];

export type {
  AgentRow,
  AgentState,
  AgentWindowMode,
  CoreNodeEvent,
  CoreNodeState,
  DecisionKey,
  DecisionRecord,
  GroupMode,
  GroupRow,
  GroupState,
  NodeWaitInfo,
  QueueReservation,
  SandboxEnforcementState,
};

export type TorchoGraphErrorEnvelope = {
  error: {
    kind:
      | 'openspec_unreadable'
      | 'task_document_invalid'
      | 'startup_reconcile_pending'
      | 'stale_view'
      | 'unavailable'
      | 'role_denied'
      | 'legacy_format_refused'
      | 'format_version_mismatch'
      | 'invalid_transition'
      | 'revision_conflict'
      | 'reservation_conflict'
      | 'stale_intent'
      | 'parent_integrity_error'
      | 'self_verification_denied'
      | 'needs_authority'
      | 'reason_required'
      | 'decision_claim_conflict'
      | 'acceptance_required'
      | 'owner_required'
      | string;
    message: string;
    hint?: string;
  };
};

export type TorchoAcceptance = {
  id?: string;
  text: string;
  cmd?: string;
  command?: string;
  status?: 'pass' | 'fail' | 'pending';
  detail?: string;
};

/**
 * Core `Node` runtime projection joined from `core-state.json` via the
 * standalone local read-only bridge service. Intentionally omits legacy
 * `generation`, `lease`, and 9-state `Run::State`.
 */
export type TorchoCoreNodeRuntime = {
  node_uuid: string;
  revision: number;
  state: CoreNodeState;
  attempt: number;
  queue_reservation?: QueueReservation | null;
  wait?: NodeWaitInfo | null;
  acceptance_gate?: string | null;
  code_writers?: string[];
  deterministic_receipt?: string | null;
  agent_uuid?: string | null;
  group_uuid?: string | null;
  decision_id?: string | null;
  roleKind?: string;
  workRole?: string;
  permission?: string;
  model?: string;
  terminal?: string;
  session?: string;
  currentAction?: string;
  panel?: string;
  reportStatus?: string;
  reportLocation?: string | null;
  workspace?: WorkspaceFact;
  history?: StateEvent[];
  startedAt?: string;
};

export type TorchoGraphNode = {
  /** Single stable OpenSpec task ID (`position` removed). */
  id: string;
  kind: 'change' | 'scope' | 'leaf' | 'direct';
  parentId: string | null;
  managerId?: string | null;
  domain?: string | null;
  title: string;
  state: TaskState;
  roleHint?: string | null;
  goal?: string;
  action?: string;
  files?: string[];
  resources?: string[];
  dependsOn?: string[];
  acceptance?: TorchoAcceptance[];
  artifacts?: string[];
  evidence?: EvidenceRecord[];
  wait?: WaitFact;
  admission?: AdmissionFact | null;
  coreNode?: TorchoCoreNodeRuntime | null;
};

export type TorchoConflict = {
  id?: string;
  from: string;
  to: string;
  kind: 'write' | 'resource';
  label: string;
  holders?: string[];
};

export type TorchoManager = {
  id: string;
  name: string;
  runId: string;
  attempt?: number;
  roleKind: string;
  workRole?: string;
  permission?: string;
  agent?: string;
  model?: string;
  terminal?: string;
  session?: string;
  state: CoreNodeState | AgentState | string;
  round?: number;
  rounds?: number;
  survival?: string;
  reclaimPolicy?: string;
  panel?: string;
  startedAt?: string;
  scope: string[];
  currentAction?: string;
  workspace?: WorkspaceFact;
  parentAgentUuid?: string | null;
  sandboxState?: SandboxEnforcementState;
  history?: StateEvent[];
};

export type TorchoTimelineEvent = {
  at: string;
  kind: string;
  title: string;
  detail?: string;
  node?: string;
  actor?: string;
};

/**
 * Snapshot served by the standalone local read-only bridge service that joins
 * headless OpenSpec JSON with the `torcho core_store` event stream. `herdr-core`
 * itself does not serve HTTP or HTML.
 */
export type TorchoGraphSnapshot = {
  formatVersion: number;
  kind: 'torcho.core_graph.snapshot' | 'torcho.graph.snapshot' | string;
  snapshotId?: string;
  generatedAt: string;
  planVersion: string;
  stateRevision: number;
  redacted?: boolean;
  redactionManifest?: string[];
  change: {
    id: string;
    title: string;
    repo?: string;
    branch?: string;
    repoPathPublic?: string;
    repoPathPrivate?: string;
    openSpecPath?: string;
    taskModel?: string;
    planVersion?: string;
    planSha?: string;
    sourceSha?: string;
    stateRevision?: number;
    snapshotAt?: string;
    validator?: string;
    status?: string;
    resourceWindow?: Record<string, number>;
    [key: string]: unknown;
  };
  cache?: TaskGraphCacheInfo;
  newlyReady?: NewlyReadyEntry[];
  blockedDownstream?: BlockedDownstreamEntry[];
  specGraph?: SpecGraph;
  stateMachineGraph?: StateMachineGraph;
  stateMachineGraphs?: { name: string; graph: StateMachineGraph; mode?: string }[];
  artifacts?: ChangeArtifacts;
  agents?: AgentRow[];
  groups?: GroupRow[];
  decisions?: DecisionRecord[];
  managers?: Record<string, TorchoManager> | TorchoManager[];
  nodes: TorchoGraphNode[];
  edges?: unknown[];
  conflicts?: TorchoConflict[];
  events?: TorchoTimelineEvent[];
  diff?: unknown;
  versions?: unknown[];
  migration?: unknown;
};

export type TorchoSseMessage = {
  id?: string;
  event?: string;
  data: string;
};

export type AgentTreeNode = {
  agent: AgentRow;
  children: AgentTreeNode[];
};

export type AgentTreeValidationResult =
  | { ok: true; roots: AgentTreeNode[] }
  | { ok: false; code: 'parent_integrity_error'; message: string };
