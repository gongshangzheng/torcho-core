import { SnapshotReadError, type Snapshot } from './snapshotSource.ts';

export const OVERLAY_SCHEMA_VERSION = 1 as const;
export const COMMAND_OUTCOMES = ['success', 'failure', 'timeout', 'cancelled'] as const;

export type CommandOutcome = (typeof COMMAND_OUTCOMES)[number];

/** The observed result of a deterministic `--cmd` run, separate from the Node lifecycle state. */
export type NodeCommandResult = {
  outcome: CommandOutcome;
  exit_code: number | null;
  observed_at: string;
  duration_ms?: number;
  output_summary?: string;
  failure_reason?: string;
  stdout_summary?: string;
  stderr_summary?: string;
  stdout_truncated?: boolean;
  stderr_truncated?: boolean;
  env_keys?: string[];
};

export type DecisionTreeReference = {
  tree_id: string;
  node_uuid?: string;
  current_question?: string;
  chosen_path?: string[];
  deadline?: string;
  leaf_action?: string;
};

export type NodeRuntimeFacts = {
  state?: string;
  attempt?: number;
  waitReason?: string;
  wait_reason?: string;
  admissionBlock?: string;
  assignment?: string;
  evidence?: string[];
  timeline?: Array<{ at: string; kind: string; message?: string }>;
  conflicts?: string[];
  node_uuid?: string;
  acceptance_gate?: string;
  deterministic_receipt?: string;
  command?: NodeCommandResult;
  outcome?: CommandOutcome;
  exit_code?: number | null;
  observed_at?: string;
  duration_ms?: number;
  output_summary?: string;
  failure_reason?: string;
  stdout_summary?: string;
  stderr_summary?: string;
  env_keys?: string[];
  decision_tree?: DecisionTreeReference;
};

type RuntimeEntity = Record<string, unknown>;

export type AgentRuntime = RuntimeEntity & { agent_uuid: string };
export type WorktreeRuntime = RuntimeEntity & { worktree_uuid: string };
export type GroupRuntime = RuntimeEntity & { group_uuid: string };
export type TerminalRuntime = RuntimeEntity & { terminal_id: string };
export type MachineRuntime = RuntimeEntity & { machine_name: string };
export type HandoffRuntime = RuntimeEntity;

/** A separate document keyed by node id. It never rewrites the base snapshot. */
export type Overlay = {
  schemaVersion: typeof OVERLAY_SCHEMA_VERSION;
  change: Snapshot['change'];
  baseRevision: string;
  producedAt: string;
  nodes: Record<string, NodeRuntimeFacts>;
  agents?: AgentRuntime[];
  worktrees?: WorktreeRuntime[];
  groups?: GroupRuntime[];
  decisionTrees?: DecisionTreeReference[];
  terminals?: TerminalRuntime[];
  machines?: MachineRuntime[];
  handoffs?: HandoffRuntime[];
};

function invalid(message: string): never {
  throw new SnapshotReadError(422, message);
}

function checkEntityList(value: unknown, name: string, key: string): void {
  if (value === undefined) return;
  if (!Array.isArray(value)) invalid(`overlay ${name} must be an array`);
  for (const [index, entity] of value.entries()) {
    if (typeof entity !== 'object' || entity === null || Array.isArray(entity)) invalid(`overlay ${name}[${index}] must be an object`);
    if (typeof (entity as Record<string, unknown>)[key] !== 'string' || !((entity as Record<string, unknown>)[key] as string).trim()) {
      invalid(`overlay ${name}[${index}].${key} must be a non-empty string`);
    }
  }
}

function checkHandoffList(value: unknown): void {
  if (value === undefined) return;
  if (!Array.isArray(value)) invalid('overlay handoffs must be an array');
  for (const [index, entity] of value.entries()) {
    if (typeof entity !== 'object' || entity === null || Array.isArray(entity)) invalid(`overlay handoffs[${index}] must be an object`);
    const entry = entity as Record<string, unknown>;
    const record = typeof entry.record === 'object' && entry.record !== null && !Array.isArray(entry.record) ? entry.record as Record<string, unknown> : {};
    const request = typeof record.request === 'object' && record.request !== null && !Array.isArray(record.request) ? record.request as Record<string, unknown> : {};
    const handoffId = request.handoff_id ?? record.handoff_id ?? entry.handoff_id ?? entry.id;
    if (typeof handoffId !== 'string' || !handoffId.trim()) invalid(`overlay handoffs[${index}] must carry a handoff_id`);
  }
}

function checkNodeCommand(changeId: string, nodeId: string, input: unknown): void {
  if (input === undefined) return;
  if (typeof input !== 'object' || input === null || Array.isArray(input)) invalid(`overlay node ${nodeId} command must be an object`);
  const command = input as Record<string, unknown>;
  if (!COMMAND_OUTCOMES.includes(command.outcome as CommandOutcome)) {
    invalid(`overlay ${changeId} node ${nodeId} command outcome ${String(command.outcome)} is not one of ${COMMAND_OUTCOMES.join(', ')}`);
  }
  if (command.exit_code !== null && command.exit_code !== undefined && !Number.isInteger(command.exit_code)) {
    invalid(`overlay ${changeId} node ${nodeId} command exit_code must be an integer or null`);
  }
  if (typeof command.observed_at !== 'string' || !command.observed_at.trim()) {
    invalid(`overlay ${changeId} node ${nodeId} command observed_at must be a non-empty timestamp`);
  }
  if ((command.outcome === 'timeout' || command.outcome === 'cancelled') && typeof command.exit_code === 'number') {
    invalid(`overlay ${changeId} node ${nodeId} command outcome ${command.outcome} must not carry an exit_code`);
  }
}

function checkFlatCommand(changeId: string, nodeId: string, facts: NodeRuntimeFacts): void {
  if (facts.outcome === undefined && facts.exit_code === undefined && facts.observed_at === undefined) return;
  checkNodeCommand(changeId, nodeId, { outcome: facts.outcome, exit_code: facts.exit_code, observed_at: facts.observed_at });
}

function checkNodeFacts(changeId: string, nodeId: string, input: unknown): void {
  if (typeof input !== 'object' || input === null || Array.isArray(input)) invalid(`overlay node ${nodeId} facts must be an object`);
  const facts = input as NodeRuntimeFacts;
  if (facts.state !== undefined && (typeof facts.state !== 'string' || !facts.state.trim())) invalid(`overlay ${changeId} node ${nodeId} state must be a non-empty string`);
  if (facts.attempt !== undefined && (!Number.isInteger(facts.attempt) || facts.attempt < 0)) {
    invalid(`overlay ${changeId} node ${nodeId} attempt must be a non-negative integer`);
  }
  for (const key of ['acceptance_gate', 'deterministic_receipt', 'node_uuid'] as const) {
    if (facts[key] !== undefined && (typeof facts[key] !== 'string' || !facts[key].trim())) invalid(`overlay ${changeId} node ${nodeId} ${key} must be a non-empty string`);
  }
  checkNodeCommand(changeId, nodeId, facts.command);
  checkFlatCommand(changeId, nodeId, facts);
  if (facts.decision_tree !== undefined) {
    if (
      typeof facts.decision_tree !== 'object'
      || facts.decision_tree === null
      || typeof facts.decision_tree.tree_id !== 'string'
      || !facts.decision_tree.tree_id.trim()
    ) {
      invalid(`overlay ${changeId} node ${nodeId} decision_tree must carry a tree_id`);
    }
  }
}

/**
 * Validates an overlay against the base snapshot and returns it unchanged. A foreign change or a
 * base revision other than the snapshot's revision is an explicit error; nothing is merged or defaulted.
 * Runtime entities are validated but never merged into the snapshot.
 */
export function checkOverlay(input: unknown, snapshot: Snapshot): Overlay {
  const overlay = input as Partial<Overlay> | null;
  if (typeof overlay?.schemaVersion !== 'number' || overlay.schemaVersion !== OVERLAY_SCHEMA_VERSION) {
    throw new SnapshotReadError(422, `unsupported overlay schemaVersion: ${String(overlay?.schemaVersion)}`);
  }
  if (typeof overlay.change?.id !== 'string' || typeof overlay.baseRevision !== 'string' || typeof overlay.producedAt !== 'string' || typeof overlay.nodes !== 'object' || overlay.nodes === null) {
    throw new SnapshotReadError(422, 'overlay is missing change, baseRevision, producedAt, or nodes');
  }
  if (overlay.change.id !== snapshot.change.id || overlay.baseRevision !== snapshot.revision) {
    throw new SnapshotReadError(409, `overlay ${overlay.change.id}@${overlay.baseRevision} does not match snapshot ${snapshot.change.id}@${snapshot.revision}`);
  }
  for (const [nodeId, facts] of Object.entries(overlay.nodes)) checkNodeFacts(overlay.change.id, nodeId, facts);
  checkEntityList(overlay.agents, 'agents', 'agent_uuid');
  checkEntityList(overlay.worktrees, 'worktrees', 'worktree_uuid');
  checkEntityList(overlay.groups, 'groups', 'group_uuid');
  checkEntityList(overlay.decisionTrees, 'decisionTrees', 'tree_id');
  checkEntityList(overlay.terminals, 'terminals', 'terminal_id');
  checkEntityList(overlay.machines, 'machines', 'machine_name');
  checkHandoffList(overlay.handoffs);
  return overlay as Overlay;
}
