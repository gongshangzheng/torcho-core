import type {
  AdmissionFact,
  EvidenceRecord,
  StateEvent,
  TaskState,
  WaitFact,
  WorkspaceFact,
  LeaseFact,
} from '@live-task-graph/core';

export type TorchoRunState = string;

export type TorchoGraphErrorEnvelope = {
  error: {
    kind:
      | 'openspec_unreadable'
      | 'task_document_invalid'
      | 'startup_reconcile_pending'
      | 'stale_view'
      | 'unavailable'
      | 'role_denied'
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

export type TorchoRun = {
  id: string;
  attempt: number;
  state: TorchoRunState;
  currentAction?: string;
  roleKind?: string;
  workRole?: string;
  permission?: string;
  agent?: string;
  model?: string;
  terminal?: string;
  session?: string;
  managerId?: string | null;
  survival?: string;
  reclaimPolicy?: string;
  panel?: string;
  startedAt?: string;
  round?: number;
  rounds?: number;
  workspace?: WorkspaceFact;
  lease?: Partial<LeaseFact> & { id?: string; state?: string; label?: string };
  park?: { kind: string; cause: string; since?: string; detail?: string };
  reportStatus?: string;
  reportLocation?: string | null;
  history?: StateEvent[];
};

export type TorchoGraphNode = {
  id: string;
  position: string;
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
  run?: TorchoRun | null;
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
  state: string;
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

export type TorchoTimelineEvent = {
  at: string;
  kind: string;
  title: string;
  detail?: string;
  node?: string;
  actor?: string;
};

export type TorchoGraphSnapshot = {
  formatVersion: number;
  kind: 'torcho.graph.snapshot' | string;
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
