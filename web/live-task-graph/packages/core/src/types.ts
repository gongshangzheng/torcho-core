export type TaskState = 'TODO' | 'DOING' | 'WAITING' | 'DONE' | 'CANCELLED' | 'ABORTED';

export type CoreNodeState =
  | 'pending'
  | 'ready'
  | 'active'
  | 'waiting'
  | 'verifying'
  | 'completed'
  | 'failed'
  | 'cancelled';

export type CoreNodeEvent =
  | 'dependencies_satisfied'
  | 'activate'
  | 'block'
  | 'signal_ready'
  | 'normal_turn_end'
  | 'deterministic_completed'
  | 'verification_passed'
  | 'verification_failed'
  | 'fail'
  | 'cancel'
  | 'executor_lost';

export type AgentState =
  | 'created'
  | 'ready'
  | 'idle'
  | 'active'
  | 'retiring'
  | 'retired'
  | 'failed'
  | 'quarantined';

export type AgentWindowMode = 'visible' | 'headless';

export type SandboxEnforcementState =
  | { state: 'disabled' }
  | { state: 'enforced'; backend: string; max_revocation_epoch: number; active_grant_ids: string[] }
  | { state: 'failed_closed'; reason: string };

export type QueueEntry = {
  node_uuid: string;
  admission_id: string;
  expected_attempt: number;
};

export type QueueReservation = {
  agent_uuid: string;
  admission_id: string;
};

export type NodeWaitInfo = {
  wait_reason: string;
  wait_owner: string;
  release_event: string;
  return_point: string;
};

export type AgentRow = {
  agent_uuid: string;
  display_name: string;
  revision: number;
  state: AgentState;
  parent_agent_uuid?: string | null;
  worktree_uuid?: string | null;
  node_queue: QueueEntry[];
  inbox: string[];
  worktree_retention_intent_key?: [string, string] | null;
  revocation_epoch: number;
  sandbox_state: SandboxEnforcementState;
  window_mode: AgentWindowMode;
  terminal_address?: string | null;
};

export type GroupState = 'active' | 'waiting' | 'archived';

export type GroupMode = 'hierarchical' | 'claim_board' | 'best_of_n';

export type GroupRow = {
  group_uuid: string;
  revision: number;
  state: GroupState;
  mode: GroupMode;
  owner_agent_uuid: string;
  member_agent_uuids: string[];
  joined_seq: Record<string, number>;
  acceptance_gate?: string | null;
  history_ref?: string | null;
};

export type DecisionKey = {
  owner_agent_uuid: string;
  seq: number;
};

export type DecisionOption = {
  option_id: string;
  meaning: string;
};

export type DecisionStage = 'initial' | 'routing';

export type DecisionClaimState =
  | { state: 'owned' }
  | { state: 'unclaimed' }
  | { state: 'claimed'; winner_agent_uuid: string };

export type DecisionState =
  | { state: 'open' }
  | { state: 'decided'; choice: string; reason: string; decided_by: string }
  | { state: 'suspended_needs_authority'; reason: string; invalid_choice?: string | null }
  | { state: 'forwarded'; to_agent_uuid: string; new_key: string; reason: string }
  | { state: 'routed_to_group'; group_uuid: string; reason: string };

export type DecisionRecord = {
  key: DecisionKey;
  short_id?: string;
  node_uuid: string;
  stage: DecisionStage;
  decision_owner: string;
  group_uuid?: string | null;
  claim_state: DecisionClaimState;
  options: DecisionOption[];
  state: DecisionState;
  revision: number;
  parent_decision_key?: string | null;
};

export type WaitType =
  | 'needs_authority'
  | 'approval'
  | 'resource'
  | 'write_conflict'
  | 'dependency'
  | 'none';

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
  | 'none';

export type GraphMode = 'spec' | 'model' | 'tasks';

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

export type ParkFact = {
  kind: string;
  cause: string;
  since?: string;
  detail?: string;
};

export type RuntimeFact = {
  nodeUuid?: string;
  runId: string;
  attempt: number;
  revision?: number;
  state: CoreNodeState;
  queueReservation?: QueueReservation;
  acceptanceGate?: string;
  codeWriters?: string[];
  deterministicReceipt?: string;
  waitInfo?: NodeWaitInfo;
  agentUuid?: string;
  agentState?: AgentState;
  parentAgentUuid?: string | null;
  sandboxState?: SandboxEnforcementState;
  windowMode?: AgentWindowMode;
  revocationEpoch?: number;
  groupUuid?: string;
  groupMode?: GroupMode;
  decisionId?: string;
  decisionState?: DecisionState['state'];
  needsAuthority?: boolean;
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
  worktreeUuid?: string;
  agentUuid?: string;
  parentAgentUuid?: string | null;
  groupUuid?: string;
  groupMode?: GroupMode;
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

export type NewlyReadyEntry = {
  id: string;
  title: string;
  wave?: number;
};

export type BlockedDownstreamEntry = {
  id: string;
  title: string;
  wave?: number;
  reason?: string;
};

export type TaskGraphCacheInfo = {
  graphPath: string;
  sourcePath?: string;
  sourceRelativePath?: string;
  sourceSha256: string;
  scopeHash?: string;
  cacheDir?: string;
  source: 'cache' | 'rebuilt' | 'missing';
  invalidationReason?: string;
  persisted?: boolean;
};

export type SpecOrgDocument = {
  capability: string;
  path?: string;
  content: string;
};

export type SpecGraphNodeKind = 'capability' | 'requirement' | 'scenario';

export type SpecDeltaKind = 'ADDED' | 'MODIFIED' | 'REMOVED' | 'RENAMED' | 'MAIN';

export type SpecGraphNode = {
  id: string;
  kind: SpecGraphNodeKind;
  capability: string;
  label: string;
  delta?: SpecDeltaKind;
  summary?: string;
  parentId?: string;
  normativeKeywords?: string[];
  line?: number;
};

export type SpecGraphEdge = {
  id: string;
  kind: 'contains' | 'references';
  from: string;
  to: string;
  label?: string;
};

export type SpecGraph = {
  nodes: SpecGraphNode[];
  edges: SpecGraphEdge[];
  capabilities: string[];
};

export type StateMachineGraphNode = {
  id: string;
  label: string;
  description?: string;
  parentId?: string;
  isComposite?: boolean;
  isPseudo?: boolean;
  pseudoKind?: 'start' | 'end' | 'choice' | 'fork' | 'join';
  line: number;
};

export type StateMachineGraphEdge = {
  id: string;
  from: string;
  to: string;
  event?: string;
  guard?: string;
  effect?: string;
  note?: string;
  rawLabel?: string;
  line: number;
};

export type StateMachineGraph = {
  filePath?: string;
  direction?: 'LR' | 'RL' | 'TB' | 'TD' | 'BT';
  nodes: StateMachineGraphNode[];
  edges: StateMachineGraphEdge[];
  notes: { targetId: string; position: 'left' | 'right'; text: string; line: number }[];
};

export type ChangeArtifacts = {
  proposalOrg?: string;
  designOrg?: string;
  tasksOrg?: string;
  modelMmd?: string;
  fsms?: { name: string; path: string; content: string }[];
  specs?: SpecOrgDocument[];
};

export type GraphNode = {
  id: string;
  /** Optional display alias; OpenSpec origin/main identifies nodes strictly by stable `id`. */
  position?: string;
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
    bridge?: 'readonly-local' | string;
    taskModel?: string;
    validator?: string;
    repo?: string;
    branch?: string;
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
  | 'node.transitioned'
  | 'agent.transitioned'
  | 'agent.sandbox'
  | 'agent.revocation'
  | 'group.updated'
  | 'decision.updated'
  | 'run.state'
  | 'run.assigned'
  | 'run.wait'
  | 'run.parked'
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
  nodeStates?: CoreNodeState[];
  roleKinds?: string[];
  managerIds?: string[];
  waitTypes?: (WaitType | 'none')[];
  agents?: string[];
  domains?: string[];
  groupModes?: GroupMode[];
};
