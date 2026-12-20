export type TaskState = 'TODO' | 'DOING' | 'WAITING' | 'DONE' | 'CANCELLED' | 'ABORTED';

export type RunState =
  | 'Admitted'
  | 'Provisioned'
  | 'Executing'
  | 'Settled'
  | 'Verified'
  | 'Reaped'
  | 'Terminated'
  | 'Blocked'
  | 'NeedsHuman';

export type WaitType = 'approval' | 'resource' | 'write_conflict' | 'dependency' | 'reap' | 'none';

export type AdmissionKind =
  | 'resource_conflict'
  | 'write_domain_conflict'
  | 'resource_pressure'
  | 'window_full'
  | 'stale_view';

export type Readiness =
  | 'ready'
  | 'blocked_dependency'
  | 'blocked_resource'
  | 'blocked_write'
  | 'blocked_lease'
  | 'none';

export type ViewId = 'plan' | 'waves' | 'deps' | 'execution' | 'evolution';

export type StateEvent = {
  at: string;
  event: string;
  state?: string;
  detail?: string;
};

export type WorkspaceFact = {
  name: string;
  branch: string;
  pathPublic: string;
  pathPrivate?: string;
  status: string;
};

export type LeaseFact = {
  id: string;
  generation: number;
  mode: 'read' | 'write';
  verification: 'active' | 'stale' | 'blocked' | 'released';
  expiresAt?: string;
  expiresIn?: string;
};

export type ParkFact = {
  kind: string;
  cause: string;
  since?: string;
  detail?: string;
};

export type RuntimeFact = {
  runId: string;
  attempt: number;
  state: RunState;
  roleKind?: 'Manager' | 'Executor' | 'Verifier' | string;
  workRole?: string;
  permission?: string;
  agent?: string;
  model?: string;
  terminal?: string;
  session?: string;
  currentAction?: string;
  survival?: string;
  reclaimPolicy?: string;
  panel?: string;
  reportStatus?: string;
  reportLocation?: string;
  park?: ParkFact;
  history: StateEvent[];
  round?: number;
  rounds?: number;
  startedAt?: string;
};

export type AdmissionFact = {
  blocked: boolean;
  kind: AdmissionKind;
  short?: string;
  detail?: string;
  holders?: string[];
};

export type WaitFact = {
  type: WaitType;
  reason?: string;
  wake?: string;
  nextAuto?: string;
  command?: string;
};

export type AssignmentFact = {
  managerId?: string;
  managerRunId?: string;
  scopeIds?: string[];
  workspace?: WorkspaceFact;
  lease?: LeaseFact;
};

export type AcceptanceItem = {
  id: string;
  text: string;
  command: string;
  status: 'pass' | 'fail' | 'pending';
  detail?: string;
};

export type EvidenceRecord = {
  id: string;
  kind: string;
  status: string;
  label?: string;
  detail?: string;
  at: string;
  by?: string;
};

export type GraphNode = {
  id: string;
  position: string;
  parentId: string | null;
  kind: 'change' | 'scope' | 'leaf' | 'direct';
  title: string;
  goal?: string;
  action?: string;
  taskState: TaskState;
  taskStateSource: 'openspec' | 'derived';
  runtime?: RuntimeFact;
  admission?: AdmissionFact;
  wait?: WaitFact;
  assignment?: AssignmentFact;
  files: string[];
  resources: string[];
  dependsOn: string[];
  acceptance: AcceptanceItem[];
  evidence: EvidenceRecord[];
  artifacts: string[];
  managerId?: string | null;
  domain?: string | null;
  roleHint?: string | null;
};

export type GraphEdge = {
  id: string;
  kind: 'tree' | 'dependency' | 'conflict';
  from: string;
  to: string;
  status?: 'satisfied' | 'pending' | 'active' | 'resolved';
  label?: string;
  conflictKind?: 'write' | 'resource';
};

export type ConflictFact = {
  id: string;
  from: string;
  to: string;
  kind: 'write' | 'resource';
  label: string;
  holders?: string[];
};

export type ManagerScope = {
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
  state: RunState | string;
  round?: number;
  rounds?: number;
  survival?: string;
  reclaimPolicy?: string;
  panel?: string;
  startedAt?: string;
  scope: string[];
  currentAction?: string;
  workspace?: WorkspaceFact;
  lease?: { state: string; label: string };
  history?: StateEvent[];
};

export type TimelineEvent = {
  at: string;
  kind: string;
  title: string;
  detail?: string;
  node?: string;
  actor?: string;
};

export type DiffLine = {
  type: 'ctx' | 'add' | 'del';
  n: string;
  sign?: string;
  text?: string;
  field?: string;
  val?: string;
};

export type DiffRow = {
  position: string;
  title: string;
  kind: 'added' | 'changed' | 'removed';
  lines: DiffLine[];
};

export type PlanDiff = {
  from: string;
  to: string;
  source: string;
  sourceSha?: string;
  at: string;
  validator?: string;
  stats: { added: number; changed: number; deps: number };
  rows: DiffRow[];
};

export type PlanVersion = {
  version: string;
  time: string;
  current: boolean;
  sha: string;
  taskModel: string;
  author?: string;
  summary: string;
  nodes: number;
};

export type MigrationRecord = {
  from: string;
  to: string;
  at: string;
  mapping: string;
  checks: string[];
};

export type EvidenceChain = {
  nodeId: string;
  records: EvidenceRecord[];
};

export type ReplayOp = {
  kind: 'add' | 'remove' | 'change' | 'move' | 'edge';
  nodeId?: string;
  message: string;
};

export type DerivedFacts = {
  waves: Record<string, number>;
  criticalPath: { nodeIds: string[]; edgeIds: string[] };
  readiness: Record<string, Readiness>;
};

export type RedactionConfig = {
  enabled: boolean;
  manifest: string[];
};

export type GraphDocument = {
  protocolVersion: 1;
  id: string;
  title: string;
  revision: number;
  planVersion: string;
  planSha: string;
  stateRevision: number;
  generatedAt: string;
  redaction: RedactionConfig;
  source: {
    adapter: string;
    taskModel?: string;
    validator?: string;
    repo?: string;
    branch?: string;
  };
  nodes: GraphNode[];
  edges: GraphEdge[];
  conflicts: ConflictFact[];
  managers: ManagerScope[];
  timeline: TimelineEvent[];
  planDiff?: PlanDiff;
  versions: PlanVersion[];
  migration?: MigrationRecord;
  evidenceChains: EvidenceChain[];
  replayFrames?: ReplayFrame[];
  derived: DerivedFacts;
  redacted?: boolean;
  redactionManifest?: string[];
  change?: Record<string, unknown>;
};

export type ReplayFrame = {
  id: string;
  label: string;
  version: string;
  time: string;
  planSha?: string;
  stateRevision: number;
  note: string;
  snapshot: GraphDocument;
  ops?: ReplayOp[];
};

export type GraphDeltaType =
  | 'graph.revision'
  | 'plan.updated'
  | 'plan.diff'
  | 'task.state'
  | 'run.state'
  | 'run.assigned'
  | 'run.wait'
  | 'run.parked'
  | 'lease.changed'
  | 'workspace.changed'
  | 'conflict.updated'
  | 'evidence.recorded'
  | 'manager.scope'
  | 'snapshot.required';

export type GraphDelta = {
  seq: number;
  stateRevision: number;
  producedAt: string;
  type: GraphDeltaType;
  change?: string;
  nodeIds?: string[];
  planVersion?: string;
  planSha?: string;
  payload: Record<string, unknown>;
};

export type ApplyStatus = 'applied' | 'duplicate' | 'resync_required' | 'ignored';

export type ApplyResult = {
  graph: GraphDocument;
  status: ApplyStatus;
  reason?: string;
};

export type NodePosition = { x: number; y: number; depth?: number };
export type LayoutCoordinates = Record<string, NodePosition>;

export type ViewLayoutState = {
  view: ViewId;
  coords: LayoutCoordinates;
  pinned: Set<string> | string[];
  zoom: number;
  initialized?: boolean;
  autoFit?: boolean;
};

export type SerializedViewLayout = Omit<ViewLayoutState, 'pinned'> & { pinned: string[] };

export type ConnectionState = 'live' | 'reconnecting' | 'offline' | 'readonly';

export type GraphAdapter = {
  id: string;
  fetchSnapshot(changeId: string): Promise<GraphDocument>;
  subscribeEvents(
    changeId: string,
    sinceRevision: number,
    handlers: {
      onDelta(delta: GraphDelta): void;
      onResyncRequired(reason: string): void;
      onConnection(state: ConnectionState): void;
    },
  ): () => void;
  mapNodeToView?(node: GraphNode): GraphNode;
};

export type NodeFilterState = {
  taskStates?: TaskState[];
  runStates?: RunState[];
  roleKinds?: string[];
  managerIds?: string[];
  waitTypes?: (WaitType | 'none')[];
  agents?: string[];
  domains?: string[];
};
