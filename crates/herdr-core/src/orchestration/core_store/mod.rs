//! Single-writer CAS store (`core-state.json`, `format_version = 6`), the four
//! named backend transactions, idempotent outbox replay, legacy format refusal,
//! and startup reconciliation for `Node`, `Agent`, `Group`, `Session`,
//! `WriteScopeRequest`, and `Worktree`.

use crate::orchestration::batch::{BatchItemState, BatchRecord, BatchScopeKey, BatchStatus, BatchTaskIdentity};
use crate::orchestration::core_sm::{
    AgentEvent, AgentRow, AgentState, AgentTransitionContext, GroupRow, KIND_INVALID_TRANSITION,
    KIND_RESERVATION_CONFLICT, KIND_STALE_INTENT, NodeEvent, NodeRow, NodeState, NodeTransitionContext, QueueEntry,
    QueueReservation, ResumeState, RuntimeEdge, reject_unresolved_decision_cursor, transition_agent, transition_node,
    validate_group_creation, validate_node_summary, validate_node_title, validate_parent_tree,
};
use crate::orchestration::sandbox::EnforcementState;
pub use crate::orchestration::types::{
    ConfirmationStatus, PauseKind, PauseRecord, ReleaseKind, ReleaseRecord, ScopeConfirmation, WakeDraft,
    WakeEventKind, WakeOption, WakePayload,
};
use crate::orchestration::types::{WaitOwner, WaitReason};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;

pub mod decision_tree;
pub mod handoff;
pub mod handoff_portable;
pub mod role_switch;
pub mod session_scope;
pub mod shared_scope;
pub mod worktree;
pub mod worktree_file;

pub use role_switch::{RoleSwitchIntent, RoleSwitchIntentStatus};
pub use session_scope::{SessionRecord, WriteScopeRequestRecord};
pub use shared_scope::{
    ApproveWriteScopeRequestReceipt, ApproveWriteScopeRequestTx, ApprovedOverlapRecord, QueueWriteScopeRequestReceipt,
    QueueWriteScopeRequestTx, SharedAdmissionItem, SharedAdmissionReceipt, SharedAdmissionTx, TaskWriteClaim,
};
pub use worktree::{WorkspaceCutoverReport, WorktreeRecord};
pub use worktree_file::{FileAccessOp, GrantWorktreeFileTx, WorktreeFileAuthResult, WorktreeFileGrant};

pub use handoff::{
    HandoffLaunchObservation, HandoffLaunchRecovery, HandoffLaunchState, HandoffTargetInit, HandoffTargetSpec,
    HandoffTransaction,
};

pub const CORE_STATE_FILE: &str = "core-state.json";
pub const FORMAT_VERSION: u32 = 6;
pub const NODE_RECORD_LIMIT: usize = 32;
pub const KIND_CONFIRMATION_EXPIRED: &str = "confirmation_expired";
pub const KIND_CONFIRMATION_NOT_FOUND: &str = "confirmation_not_found";
pub const LEGACY_FILES: [&str; 3] = ["runs.json", "leases.json", "workspaces.json"];

pub const KIND_LEGACY_FORMAT_REFUSED: &str = "legacy_format_refused";
pub const KIND_FORMAT_VERSION_MISMATCH: &str = "format_version_mismatch";
pub const KIND_RECOVERY_REQUIRED: &str = "recovery_required";
pub const KIND_NOT_FOUND: &str = "not_found";
pub const KIND_REVISION_CONFLICT: &str = crate::orchestration::core_sm::KIND_REVISION_CONFLICT;

fn revision_conflict(entity: &str, id: &str, expected: u64, actual: u64) -> RpcError {
    RpcError::new(
        KIND_REVISION_CONFLICT,
        format!("{entity} {id} revision mismatch: expected {expected}, found {actual}"),
        "reload the row and retry against the latest revision",
    )
}

fn not_found(entity: &str, id: &str) -> RpcError {
    RpcError::new(KIND_NOT_FOUND, format!("{entity} {id} not found"), "check the UUID and reload core state")
}

fn recovery_required(detail: impl Into<String>) -> RpcError {
    RpcError::new(KIND_RECOVERY_REQUIRED, detail, "stop startup in recovery barrier and inspect core-state.json")
}

fn is_handle_slug(slug: &str) -> bool {
    slug.len() >= 2
        && !slug.contains('-')
        && !slug.starts_with('_')
        && !slug.ends_with('_')
        && slug.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

pub(super) fn validate_role_token(role_token: &str) -> Result<(), RpcError> {
    if role_token.trim() != role_token
        || !is_handle_slug(role_token)
        || (role_token.len() == 32 && role_token.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(RpcError::invalid_params(format!("role_token {role_token:?} cannot form an agent handle")));
    }
    Ok(())
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OutboxIntentKind {
    HeadEnded { agent_uuid: String, node_uuid: String, admission_id: String, expected_attempt: u32 },
    ExecutorLost { node_uuid: String, expected_attempt: u32 },
    RemoveQueuedNode { agent_uuid: String, node_uuid: String, admission_id: String, expected_attempt: u32 },
    DeliverMessage { group_uuid: String, message_id: String, recipient_agent_uuid: String, history_ref: String },
    WorktreeRetain { agent_uuid: String, worktree_uuid: String },
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OutboxStatus {
    Pending,
    Applied,
    Stale,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct OutboxIntent {
    pub idempotency_key: String,
    pub kind: OutboxIntentKind,
    pub status: OutboxStatus,
    pub attempts: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// On-disk schema for `core-state.json`. `authority` stays in its own append-only file.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CoreStateFile {
    pub format_version: u32,
    #[serde(default)]
    pub nodes: BTreeMap<String, NodeRow>,
    #[serde(default)]
    pub edges: Vec<RuntimeEdge>,
    #[serde(default)]
    pub agents: BTreeMap<String, AgentRow>,
    #[serde(default)]
    pub groups: BTreeMap<String, GroupRow>,
    #[serde(default)]
    pub outbox: BTreeMap<String, OutboxIntent>,
    #[serde(default)]
    pub worktree_bindings: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub handoffs: BTreeMap<String, handoff::HandoffTransaction>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub handoff_audit: Vec<crate::orchestration::handoff::HandoffAuditIntent>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub decision_trees: BTreeMap<String, crate::orchestration::decision_tree::DecisionTree>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub role_switch_intents: BTreeMap<String, role_switch::RoleSwitchIntent>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub queued_notifications: BTreeMap<String, Vec<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub sessions: BTreeMap<String, session_scope::SessionRecord>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub write_scope_requests: BTreeMap<String, session_scope::WriteScopeRequestRecord>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub task_write_claims: BTreeMap<String, shared_scope::TaskWriteClaim>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub approved_overlaps: Vec<shared_scope::ApprovedOverlapRecord>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub overlap_notifications_sent: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub worktree_file_grants: Vec<worktree_file::WorktreeFileGrant>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub worktrees: BTreeMap<String, worktree::WorktreeRecord>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(skip)]
    pub repos: BTreeMap<String, crate::orchestration::types::RepoRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wake_payloads: Vec<WakePayload>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub release_records: BTreeMap<String, Vec<ReleaseRecord>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pause_records: Vec<PauseRecord>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub scope_confirmations: BTreeMap<String, ScopeConfirmation>,

    #[serde(default)]
    pub handle_seq: BTreeMap<String, u64>,
    #[serde(default)]
    pub batches: crate::orchestration::batch::BatchTable,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub deterministic_results: BTreeMap<String, crate::orchestration::run::DeterministicResult>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(skip)]
    pub runs: BTreeMap<String, crate::orchestration::run::Run>,
    #[serde(default, rename = "executions", skip_serializing)]
    #[schemars(skip)]
    pub legacy_executions: Option<serde_json::Value>,
}

impl Default for CoreStateFile {
    fn default() -> Self {
        Self {
            format_version: FORMAT_VERSION,
            nodes: BTreeMap::new(),
            edges: Vec::new(),
            agents: BTreeMap::new(),
            groups: BTreeMap::new(),
            outbox: BTreeMap::new(),
            worktree_bindings: BTreeMap::new(),
            handoffs: BTreeMap::new(),
            handoff_audit: Vec::new(),
            decision_trees: BTreeMap::new(),
            role_switch_intents: BTreeMap::new(),
            queued_notifications: BTreeMap::new(),
            sessions: BTreeMap::new(),
            write_scope_requests: BTreeMap::new(),
            task_write_claims: BTreeMap::new(),
            approved_overlaps: Vec::new(),
            overlap_notifications_sent: BTreeSet::new(),
            worktree_file_grants: Vec::new(),
            worktrees: BTreeMap::new(),
            repos: BTreeMap::new(),
            wake_payloads: Vec::new(),
            release_records: BTreeMap::new(),
            pause_records: Vec::new(),
            scope_confirmations: BTreeMap::new(),
            handle_seq: BTreeMap::new(),
            batches: crate::orchestration::batch::BatchTable::default(),
            deterministic_results: BTreeMap::new(),
            runs: BTreeMap::new(),
            legacy_executions: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmissionTx {
    pub node_uuid: String,
    pub expected_node_revision: u64,
    pub agent_uuid: String,
    pub expected_agent_revision: u64,
    pub admission_id: String,
    pub worktree_uuid: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmissionReceipt {
    pub node_revision: u64,
    pub agent_revision: u64,
    pub expected_attempt: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DispatchStartTx {
    pub node_uuid: String,
    pub expected_node_revision: u64,
    pub agent_uuid: String,
    pub expected_agent_revision: u64,
    pub admission_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DispatchStartReceipt {
    pub node_revision: u64,
    pub agent_revision: u64,
    pub attempt: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueRemovalTx {
    pub node_uuid: String,
    pub expected_node_revision: u64,
    pub agent_uuid: String,
    pub expected_agent_revision: u64,
    pub admission_id: String,
    pub expected_attempt: u32,
    pub head_ended: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueRemovalReceipt {
    pub node_revision: u64,
    pub agent_revision: u64,
    pub agent_state: AgentState,
    pub removed_head: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentExitTx {
    pub agent_uuid: String,
    pub expected_agent_revision: u64,
    pub event: AgentEvent,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentExitReceipt {
    pub agent_revision: u64,
    pub agent_state: AgentState,
    pub released_nodes: Vec<String>,
    pub executor_lost_key: Option<String>,
    pub retention_intent_key: Option<(String, String)>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OutboxReplayReport {
    pub applied: usize,
    pub stale: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReconciliationReport {
    pub failed_dead_holders: Vec<String>,
    pub outbox: OutboxReplayReport,
}

#[derive(Clone, Debug, Default)]
pub struct CoreStore {
    state: CoreStateFile,
}

impl CoreStore {
    pub fn empty() -> Self {
        Self { state: CoreStateFile::default() }
    }

    pub fn state(&self) -> &CoreStateFile {
        &self.state
    }

    pub(crate) fn state_mut(&mut self) -> &mut CoreStateFile {
        &mut self.state
    }

    pub fn runs(&self) -> &BTreeMap<String, crate::orchestration::run::Run> {
        &self.state.runs
    }

    pub fn run_by_uuid(&self, run_uuid: &str) -> Option<&crate::orchestration::run::Run> {
        self.state.runs.get(run_uuid)
    }

    pub fn run_record(&self, run_id: &str, attempt: u32) -> Option<&crate::orchestration::run::Run> {
        self.state.runs.get(run_id).filter(|run| run.attempt == attempt)
    }

    pub fn get(&self, run_id: &str, attempt: u32) -> Option<&crate::orchestration::run::Run> {
        self.run_record(run_id, attempt)
    }

    pub fn put(&mut self, run: crate::orchestration::run::Run) -> Result<crate::orchestration::run::Run, RpcError> {
        self.put_run(run)
    }

    pub fn has_records(&self) -> bool {
        !self.state.runs.is_empty()
    }

    pub fn run_node(&self, run: &crate::orchestration::run::Run) -> Option<&NodeRow> {
        self.state.nodes.get(&run.node_uuid)
    }

    pub fn is_current_attempt(&self, run: &crate::orchestration::run::Run) -> bool {
        self.run_node(run).is_some_and(|node| node.attempt == run.attempt)
    }

    pub fn run_state(&self, run: &crate::orchestration::run::Run) -> NodeState {
        self.run_node(run).map(|node| node.state).unwrap_or(NodeState::Pending)
    }

    pub fn run_wait(
        &self,
        run: &crate::orchestration::run::Run,
    ) -> Option<crate::orchestration::core_sm::NodeWaitInfo> {
        self.run_node(run).and_then(|node| node.wait.clone())
    }

    pub fn run_park_cause(&self, run: &crate::orchestration::run::Run) -> Option<crate::orchestration::run::ParkCause> {
        self.run_node(run).and_then(|node| node.park_cause)
    }

    pub fn put_run(
        &mut self,
        mut run: crate::orchestration::run::Run,
    ) -> Result<crate::orchestration::run::Run, RpcError> {
        if let Some(existing) = self.state.runs.get(&run.run_id)
            && existing.acceptance != run.acceptance
        {
            return Err(RpcError::new(
                crate::orchestration::core_sm::KIND_INVALID_TRANSITION,
                format!("run {} acceptance is immutable", run.run_id),
                "record attempt evidence without rewriting the admitted acceptance command",
            ));
        }
        let terminal = run.terminal.clone();
        let machine = run.machine.clone();
        if let Some(terminal) = terminal.as_deref() {
            if let Some(other) = self.state.runs.values().find(|other| {
                other.run_id != run.run_id
                    && self.is_current_attempt(other)
                    && self.run_state(other) != NodeState::Completed
                    && self.run_state(other) != NodeState::Failed
                    && self.run_state(other) != NodeState::Cancelled
                    && other.terminal.as_deref() == Some(terminal)
                    && other.machine == machine
            }) {
                return Err(RpcError::new(
                    crate::orchestration::run::KIND_TERMINAL_BOUND,
                    format!(
                        "terminal {terminal} is already bound to live execution {} attempt {}",
                        other.run_id, other.attempt
                    ),
                    "a live terminal is bound to at most one non-terminal execution",
                ));
            }
        }
        crate::orchestration::run::file::normalize_record(&mut run);
        self.state.runs.insert(run.run_id.clone(), run.clone());
        Ok(run)
    }

    fn advance_run_attempt(&mut self, node: &NodeRow, old_attempt: u32) {
        let Some(mut run) = self
            .state
            .runs
            .values()
            .filter(|run| run.node_uuid == node.node_uuid && run.attempt == old_attempt)
            .max_by_key(|run| run.attempt)
            .cloned()
        else {
            return;
        };
        let now = crate::runtime::now_ms();
        let old_run_id = run.run_id.clone();
        if old_attempt == 0 {
            self.state.runs.remove(&old_run_id);
        }
        run.run_id = crate::platform::random_hex();
        run.attempt = node.attempt;
        run.machine = None;
        run.terminal = None;
        run.bound_pid = None;
        run.bound_started_ms = None;
        run.capability_digest = None;
        run.capability_generation = None;
        run.parent_exited_ms = None;
        run.handover = None;
        run.handover_claim_change = None;
        run.evidence = Default::default();
        run.verify = None;
        run.report = Default::default();
        run.last_exit = Default::default();
        run.outcome = None;
        run.history = Vec::new();
        run.rounds = Vec::new();
        run.created_ms = now;
        run.updated_ms = now;
        self.state.runs.insert(run.run_id.clone(), run);
    }

    pub fn validate_runs(&self) -> Result<(), RpcError> {
        let mut live_terminals = BTreeSet::new();
        for (key, run) in &self.state.runs {
            let at = format!("run {key}");
            if key != &run.run_id || run.run_id.trim().is_empty() {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("{at} key does not match run_uuid"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            let Some(node) = self.state.nodes.get(&run.node_uuid) else {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("{at} references missing node {}", run.node_uuid),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            };
            if !self.state.agents.contains_key(&run.agent_uuid) {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("{at} references missing agent {}", run.agent_uuid),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if run.node_uuid == run.run_id || run.agent_uuid == run.run_id || run.node_uuid == run.agent_uuid {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("{at} aliases node or agent identity"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if run.attempt > node.attempt {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("{at} attempt {} exceeds node {} attempt {}", run.attempt, node.node_uuid, node.attempt),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if run.work_role.is_none() {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("{at} missing required work_role"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            let Some(claim) = &run.claim else {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("{at} missing required claim"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            };
            if let Err(why) = claim.validate() {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("{at} invalid claim: {why}"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if let Some(why) = crate::orchestration::run::chain::record_chain_inconsistency(run) {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("{at} {why}"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if !node.state.is_terminal()
                && run.attempt == node.attempt
                && let Some(terminal) = run.terminal.as_deref()
                && !live_terminals.insert((run.machine.as_deref(), terminal))
            {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("{at} terminal {terminal} is already bound to another live execution"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
        }

        for node in self.state.nodes.values() {
            let mut bound = Vec::new();
            let mut any = false;
            for run in self.state.runs.values().filter(|run| run.node_uuid == node.node_uuid) {
                any = true;
                if run.attempt == node.attempt {
                    bound.push(&run.run_id);
                }
            }
            if any && bound.is_empty() {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("node {} attempt {} has no bound run", node.node_uuid, node.attempt),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if bound.len() > 1 {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("node {} attempt {} has multiple bound runs", node.node_uuid, node.attempt),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
        }
        Ok(())
    }

    pub fn deterministic_result(&self, node_uuid: &str) -> Option<&crate::orchestration::run::DeterministicResult> {
        self.state.deterministic_results.get(node_uuid)
    }

    pub fn set_deterministic_result(
        &mut self,
        node_uuid: &str,
        result: crate::orchestration::run::DeterministicResult,
    ) {
        self.state.deterministic_results.insert(node_uuid.to_string(), result);
    }

    pub fn tx_node_event(
        &mut self,
        node_uuid: &str,
        event: NodeEvent,
        ctx: &NodeTransitionContext,
    ) -> Result<NodeRow, RpcError> {
        self.tx_node_event_at(node_uuid, event, ctx, crate::runtime::now_ms())
    }

    fn tx_node_event_at(
        &mut self,
        node_uuid: &str,
        event: NodeEvent,
        ctx: &NodeTransitionContext,
        now_ms: u64,
    ) -> Result<NodeRow, RpcError> {
        let mut node = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?.clone();
        reject_unresolved_decision_cursor(&node, event)?;
        let old_state = node.state;
        let old_attempt = node.attempt;
        let old_wait = node.wait.clone();
        if matches!(event, NodeEvent::HumanPause | NodeEvent::RequirementsChanged) && old_state == NodeState::Waiting {
            if event == NodeEvent::RequirementsChanged {
                let current_wait = old_wait
                    .as_ref()
                    .ok_or_else(|| recovery_required(format!("node {node_uuid} is Waiting without a wait record")))?;
                let change = ctx.wait_info.as_ref().unwrap_or(current_wait);
                self.record_pause_change(
                    &node,
                    PauseKind::RequirementsChanged,
                    current_wait,
                    &change.wait_owner,
                    &change.wait_detail,
                    now_ms,
                )?;
            }
            return Ok(node);
        }
        let mut effective = ctx.clone();
        if event == NodeEvent::SignalReady {
            let Some(wait) = old_wait.clone() else {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    format!("node {node_uuid} SignalReady requires a waiting node"),
                    "resume only a node that is currently Waiting",
                ));
            };
            effective.wait_info = Some(wait.clone());
            effective.release_record_matches = self.release_record_matches(node_uuid, &wait, &effective);
        }
        if event == NodeEvent::Block
            && let Some(wait) = effective.wait_info.as_mut()
            && wait.needs_you_id.is_none()
            && WakeEventKind::for_wait(wait.wait_cause).is_some()
        {
            wait.needs_you_id = Some(self.allocate_needs_you_id());
        }
        let transition = transition_node(old_state, event, &effective)?;
        node.state = transition.next_state;
        if transition.increment_attempt {
            node.attempt = node.attempt.saturating_add(1);
            self.advance_run_attempt(&node, old_attempt);
        }
        if transition.record_receipt {
            node.deterministic_receipt = effective.deterministic_receipt.clone();
        }
        apply_wait_bookkeeping(&mut node, event, effective.wait_info.as_ref(), transition.clear_wait);
        node.revision = node.revision.saturating_add(1);
        self.record_node_event(&node, old_state, event, &effective, old_wait.as_ref(), now_ms)?;
        self.state.nodes.insert(node.node_uuid.clone(), node.clone());
        Ok(node)
    }

    pub(crate) fn wait_owner_for_parent(&self, record: &crate::orchestration::run::Run) -> WaitOwner {
        record
            .parent_terminal
            .as_deref()
            .and_then(|parent| {
                self.state
                    .agents
                    .values()
                    .find(|agent| agent.terminal_address.as_deref() == Some(parent))
                    .map(|agent| WaitOwner::Agent(agent.agent_uuid.clone()))
            })
            .unwrap_or_else(|| WaitOwner::Human("owner".into()))
    }

    pub(crate) fn release_record_matches(
        &self,
        node_uuid: &str,
        wait: &crate::orchestration::core_sm::NodeWaitInfo,
        ctx: &NodeTransitionContext,
    ) -> bool {
        let records = self.state.release_records.get(node_uuid).map(Vec::as_slice).unwrap_or_default();
        let matched = match wait.wait_cause {
            WaitReason::NeedsInfo => records.iter().any(|record| {
                record.wait_id == wait.wait_id(node_uuid)
                    && record.event == ReleaseKind::InfoSupplied
                    && record.principal == wait.wait_owner
            }),
            WaitReason::NeedsSignoff => records.iter().any(|record| {
                record.wait_id == wait.wait_id(node_uuid)
                    && matches!(record.event, ReleaseKind::SignoffGranted | ReleaseKind::SignoffRejected)
                    && record.principal == wait.wait_owner
            }),
            WaitReason::NeedsAuthority => records.iter().any(|record| {
                record.wait_id == wait.wait_id(node_uuid)
                    && record.event == ReleaseKind::AuthorityConsumed
                    && record.principal == wait.wait_owner
            }),
            WaitReason::PausedByHuman => records
                .iter()
                .any(|record| record.wait_id == wait.wait_id(node_uuid) && record.event == ReleaseKind::ScopeConfirmed),
            WaitReason::DecisionPending => {
                self.state.nodes.get(node_uuid).is_none_or(|node| node.decision_cursor.is_none())
            }
            WaitReason::OrphanedObserved => false,
        };
        matched && ctx.release_condition_revalidated && !ctx.cancel_outranks_resume
    }

    fn record_node_event(
        &mut self,
        node: &NodeRow,
        old_state: NodeState,
        event: NodeEvent,
        ctx: &NodeTransitionContext,
        old_wait: Option<&crate::orchestration::core_sm::NodeWaitInfo>,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        match event {
            NodeEvent::Block => {
                let wait = ctx.wait_info.clone().ok_or_else(|| {
                    RpcError::new(
                        KIND_INVALID_TRANSITION,
                        format!("node {} Block requires a wait record", node.node_uuid),
                        "pass a typed wait_info for Block",
                    )
                })?;
                self.record_wake(node, &wait, ctx.wake.as_ref(), now_ms)?;
            }
            NodeEvent::HumanPause | NodeEvent::RequirementsChanged => {
                let wait = ctx.wait_info.clone().ok_or_else(|| {
                    RpcError::new(
                        KIND_INVALID_TRANSITION,
                        format!("node {} pause requires a wait record", node.node_uuid),
                        "pass a typed wait_info for pause events",
                    )
                })?;
                if old_state != NodeState::Waiting {
                    self.record_pause(node, event, &wait, now_ms)?;
                }
            }
            NodeEvent::SignalReady => {
                let wait = old_wait.cloned().or(ctx.wait_info.clone()).ok_or_else(|| {
                    RpcError::new(
                        KIND_INVALID_TRANSITION,
                        format!("node {} SignalReady requires the wait record it releases", node.node_uuid),
                        "read the wait before releasing it",
                    )
                })?;
                self.record_release(node, &wait, now_ms)?;
            }
            _ => {}
        }
        Ok(())
    }

    pub fn apply_requirements_change(
        &mut self,
        node_uuid: &str,
        wait_owner: &WaitOwner,
        detail: &str,
        now_ms: u64,
    ) -> Result<NodeRow, RpcError> {
        if !matches!(wait_owner, WaitOwner::Human(_)) {
            return Err(RpcError::invalid_params("requirements_changed requires a human wait_owner"));
        }
        let current = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?.clone();
        reject_unresolved_decision_cursor(&current, NodeEvent::RequirementsChanged)?;
        if current.state == NodeState::Waiting {
            let wait = current
                .wait
                .as_ref()
                .ok_or_else(|| recovery_required(format!("node {node_uuid} is Waiting without a wait record")))?;
            self.record_pause_change(&current, PauseKind::RequirementsChanged, wait, wait_owner, detail, now_ms)?;
            return Ok(current);
        }
        let resume_state = ResumeState::from_node_state(current.state)?;
        let wait = crate::orchestration::core_sm::NodeWaitInfo {
            wait_cause: WaitReason::PausedByHuman,
            wait_detail: detail.to_string(),
            wait_owner: wait_owner.clone(),
            release_event: "signal_ready".into(),
            return_point: "requirements_change".into(),
            resume_state,
            needs_you_id: None,
        };
        let ctx = NodeTransitionContext { wait_info: Some(wait), ..Default::default() };
        self.tx_node_event_at(node_uuid, NodeEvent::RequirementsChanged, &ctx, now_ms)
    }

    pub fn apply_human_pause(
        &mut self,
        node_uuid: &str,
        wait_owner: &WaitOwner,
        detail: &str,
        now_ms: u64,
    ) -> Result<NodeRow, RpcError> {
        if !matches!(wait_owner, WaitOwner::Human(_)) {
            return Err(RpcError::invalid_params("human_pause requires a human wait_owner"));
        }
        let current = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?.clone();
        reject_unresolved_decision_cursor(&current, NodeEvent::HumanPause)?;
        if current.state == NodeState::Waiting {
            current
                .wait
                .as_ref()
                .ok_or_else(|| recovery_required(format!("node {node_uuid} is Waiting without a wait record")))?;
            return Ok(current);
        }
        let resume_state = ResumeState::from_node_state(current.state)?;
        let wait = crate::orchestration::core_sm::NodeWaitInfo {
            wait_cause: WaitReason::PausedByHuman,
            wait_detail: detail.to_string(),
            wait_owner: wait_owner.clone(),
            release_event: "signal_ready".into(),
            return_point: "human_pause".into(),
            resume_state,
            needs_you_id: None,
        };
        let ctx = NodeTransitionContext { wait_info: Some(wait), ..Default::default() };
        self.tx_node_event_at(node_uuid, NodeEvent::HumanPause, &ctx, now_ms)
    }

    pub fn apply_block(
        &mut self,
        node_uuid: &str,
        wait_cause: WaitReason,
        wait_owner: &WaitOwner,
        wait_detail: &str,
        return_point: &str,
        wake: Option<WakeDraft>,
        now_ms: u64,
    ) -> Result<NodeRow, RpcError> {
        let current = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?.clone();
        reject_unresolved_decision_cursor(&current, NodeEvent::Block)?;
        if wait_cause == WaitReason::NeedsSignoff
            && let WaitOwner::Agent(agent_uuid) = wait_owner
            && current.code_writers.contains(agent_uuid)
        {
            return Err(RpcError::new(
                crate::orchestration::authority::KIND_SELF_VERIFICATION_DENIED,
                format!("agent {agent_uuid} wrote code for node {node_uuid} and cannot sign off"),
                "route sign-off to an independent principal",
            ));
        }
        let wait = crate::orchestration::core_sm::NodeWaitInfo {
            wait_cause,
            wait_detail: wait_detail.to_string(),
            wait_owner: wait_owner.clone(),
            release_event: if wait_cause == WaitReason::OrphanedObserved {
                "cancel".into()
            } else {
                "signal_ready".into()
            },
            return_point: return_point.to_string(),
            resume_state: ResumeState::from_node_state(current.state)?,
            needs_you_id: None,
        };
        wait.validate()?;
        let ctx = NodeTransitionContext { wait_info: Some(wait), wake, ..Default::default() };
        self.tx_node_event_at(node_uuid, NodeEvent::Block, &ctx, now_ms)
    }

    pub fn record_release_event(
        &mut self,
        node_uuid: &str,
        event: ReleaseKind,
        principal: &WaitOwner,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        principal.validate()?;
        let node = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?.clone();
        let wait = node.wait.as_ref().ok_or_else(|| {
            RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("node {node_uuid} has no wait record"),
                "record a release only for a Waiting node",
            )
        })?;
        let compatible = match event {
            ReleaseKind::InfoSupplied => wait.wait_cause == WaitReason::NeedsInfo,
            ReleaseKind::SignoffGranted | ReleaseKind::SignoffRejected => wait.wait_cause == WaitReason::NeedsSignoff,
            ReleaseKind::AuthorityConsumed => wait.wait_cause == WaitReason::NeedsAuthority,
            ReleaseKind::ScopeConfirmed => wait.wait_cause == WaitReason::PausedByHuman,
            ReleaseKind::Resumed => {
                return Err(RpcError::invalid_params(
                    "resumed release records are written only when the node actually resumes",
                ));
            }
        };
        if !compatible {
            return Err(RpcError::invalid_params(format!(
                "release event {event:?} does not match wait cause {}",
                wait.wait_cause.as_str()
            )));
        }
        if matches!(
            event,
            ReleaseKind::InfoSupplied
                | ReleaseKind::SignoffGranted
                | ReleaseKind::SignoffRejected
                | ReleaseKind::AuthorityConsumed
        ) && principal != &wait.wait_owner
        {
            return Err(RpcError::invalid_params("release record principal must match the named wait owner"));
        }
        if matches!(event, ReleaseKind::SignoffGranted | ReleaseKind::SignoffRejected)
            && let WaitOwner::Agent(agent_uuid) = principal
            && node.code_writers.contains(agent_uuid)
        {
            return Err(RpcError::new(
                crate::orchestration::authority::KIND_SELF_VERIFICATION_DENIED,
                format!("agent {agent_uuid} wrote code for node {node_uuid} and cannot sign off"),
                "route sign-off to an independent principal",
            ));
        }
        let wait_id = wait.wait_id(node_uuid);
        if self
            .state
            .release_records
            .get(node_uuid)
            .is_some_and(|records| records.iter().any(|record| record.wait_id == wait_id && record.event == event))
        {
            return Ok(());
        }
        self.push_release_record(
            node_uuid,
            ReleaseRecord { event, principal: principal.clone(), wait_id, recorded_ms: now_ms },
        );
        Ok(())
    }

    pub fn record_scope_confirmation(&mut self, confirmation: ScopeConfirmation) -> Result<(), RpcError> {
        if confirmation.token.trim().is_empty() || confirmation.scope_version.trim().is_empty() {
            return Err(RpcError::invalid_params("confirmation token and scope_version must not be blank"));
        }
        if confirmation.expires_at_ms <= confirmation.confirmed_ms {
            return Err(RpcError::invalid_params("confirmation expires_at_ms must be later than confirmed_ms"));
        }
        confirmation.confirmer.validate()?;
        if !matches!(&confirmation.confirmer, WaitOwner::Human(_)) {
            return Err(RpcError::invalid_params("scope confirmation requires a human confirmer"));
        }
        if !self.state.nodes.contains_key(&confirmation.node_uuid) {
            return Err(not_found("node", &confirmation.node_uuid));
        }
        if self.state.scope_confirmations.contains_key(&confirmation.token) {
            return Err(RpcError::invalid_params(format!(
                "scope confirmation token {:?} already exists",
                confirmation.token
            )));
        }
        for existing in self.state.scope_confirmations.values_mut() {
            if existing.node_uuid == confirmation.node_uuid
                && existing.status == ConfirmationStatus::Active
                && (existing.scope_version != confirmation.scope_version
                    || existing.expires_at_ms <= confirmation.confirmed_ms)
            {
                existing.status = ConfirmationStatus::Expired;
                existing.expired_ms.get_or_insert(confirmation.confirmed_ms);
            }
        }
        self.state.scope_confirmations.insert(confirmation.token.clone(), confirmation);
        Ok(())
    }

    pub fn expire_confirmations(&mut self, now_ms: u64) -> Vec<String> {
        let mut expired = Vec::new();
        for confirmation in self.state.scope_confirmations.values_mut() {
            if confirmation.status == ConfirmationStatus::Active && confirmation.expires_at_ms <= now_ms {
                confirmation.status = ConfirmationStatus::Expired;
                confirmation.expired_ms = Some(now_ms);
                expired.push(confirmation.token.clone());
            }
        }
        expired
    }

    pub fn resume_paused_node(
        &mut self,
        node_uuid: &str,
        confirmation_token: Option<&str>,
        now_ms: u64,
    ) -> Result<NodeRow, RpcError> {
        self.expire_confirmations(now_ms);
        let node = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?.clone();
        if node.state != NodeState::Waiting {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("node {node_uuid} is {}, not Waiting", node.state.name()),
                "resume only a Waiting node",
            ));
        }
        let wait = node.wait.as_ref().ok_or_else(|| {
            RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("node {node_uuid} is not waiting"),
                "resume only a Waiting node",
            )
        })?;
        wait.validate()
            .map_err(|err| recovery_required(format!("node {node_uuid} has invalid wait record: {}", err.message)))?;
        let mut consumed_token = None;
        if wait.wait_cause == WaitReason::PausedByHuman {
            let token = confirmation_token.ok_or_else(|| {
                RpcError::new(
                    KIND_CONFIRMATION_NOT_FOUND,
                    "resuming a paused node requires a scope confirmation token",
                    "confirm the current scope version first",
                )
            })?;
            let Some(confirmation) = self.state.scope_confirmations.get(token).cloned() else {
                return Err(RpcError::new(
                    KIND_CONFIRMATION_NOT_FOUND,
                    format!("scope confirmation {token:?} not found"),
                    "confirm the current scope version first",
                ));
            };
            if confirmation.node_uuid != node_uuid {
                return Err(RpcError::new(
                    KIND_CONFIRMATION_NOT_FOUND,
                    format!("scope confirmation {token:?} belongs to a different node"),
                    "use the confirmation issued for this node",
                ));
            }
            if confirmation.status == ConfirmationStatus::Expired || confirmation.expires_at_ms <= now_ms {
                if let Some(entry) = self.state.scope_confirmations.get_mut(token) {
                    entry.status = ConfirmationStatus::Expired;
                    entry.expired_ms.get_or_insert(now_ms);
                }
                return Err(RpcError::new(
                    KIND_CONFIRMATION_EXPIRED,
                    format!("scope confirmation {token:?} expired"),
                    "keep the node paused and request a fresh human confirmation from a named adjudicator",
                ));
            }
            if confirmation.status == ConfirmationStatus::Consumed {
                return Err(RpcError::new(
                    KIND_CONFIRMATION_EXPIRED,
                    format!("scope confirmation {token:?} was already consumed"),
                    "keep the node paused and request a fresh human confirmation",
                ));
            }
            self.record_release_event(node_uuid, ReleaseKind::ScopeConfirmed, &confirmation.confirmer, now_ms)?;
            consumed_token = Some(token.to_string());
        }
        let ctx = NodeTransitionContext { release_condition_revalidated: true, ..Default::default() };
        let resumed = self.tx_node_event_at(node_uuid, NodeEvent::SignalReady, &ctx, now_ms)?;
        if let Some(token) = consumed_token
            && let Some(entry) = self.state.scope_confirmations.get_mut(&token)
        {
            entry.status = ConfirmationStatus::Consumed;
            entry.consumed_ms = Some(now_ms);
        }
        Ok(resumed)
    }

    pub fn wake_payloads_for(&self, node_uuid: &str) -> Vec<WakePayload> {
        self.state.wake_payloads.iter().filter(|payload| payload.node_uuid == node_uuid).cloned().collect()
    }

    pub fn release_records_for(&self, node_uuid: &str) -> Vec<ReleaseRecord> {
        self.state.release_records.get(node_uuid).cloned().unwrap_or_default()
    }

    pub fn pause_records_for(&self, node_uuid: &str) -> Vec<PauseRecord> {
        self.state.pause_records.iter().filter(|record| record.node_uuid == node_uuid).cloned().collect()
    }

    pub fn scope_confirmation(&self, token: &str) -> Option<&ScopeConfirmation> {
        self.state.scope_confirmations.get(token)
    }

    pub(crate) fn push_release_record(&mut self, node_uuid: &str, record: ReleaseRecord) {
        let records = self.state.release_records.entry(node_uuid.to_string()).or_default();
        records.push(record);
        if records.len() > NODE_RECORD_LIMIT {
            let excess = records.len() - NODE_RECORD_LIMIT;
            records.drain(..excess);
        }
    }

    pub(crate) fn validate_wake(
        &self,
        node_uuid: &str,
        wait: &crate::orchestration::core_sm::NodeWaitInfo,
        draft: Option<&WakeDraft>,
    ) -> Result<(), RpcError> {
        let Some(kind) = WakeEventKind::for_wait(wait.wait_cause) else {
            return Ok(());
        };
        let wake_id = wake_id_for(node_uuid, wait, kind);
        if self.state.wake_payloads.iter().any(|payload| payload.wake_id == wake_id) {
            return Ok(());
        }
        if let Some(draft) = draft {
            draft.validate()?;
            return Ok(());
        }
        if wait.wait_detail.trim().is_empty() {
            return Err(RpcError::new(
                "wake_payload_incomplete",
                format!("node {node_uuid} wait {} has an empty question", wait.wait_cause.as_str()),
                "record a non-empty wait detail or a full wake payload before waking",
            ));
        }
        Ok(())
    }

    pub(crate) fn record_wake(
        &mut self,
        node: &NodeRow,
        wait: &crate::orchestration::core_sm::NodeWaitInfo,
        draft: Option<&WakeDraft>,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        wait.validate()?;
        self.validate_wake(&node.node_uuid, wait, draft)?;
        let Some(kind) = WakeEventKind::for_wait(wait.wait_cause) else {
            return Ok(());
        };
        let wake_id = wake_id_for(&node.node_uuid, wait, kind);
        if self.state.wake_payloads.iter().any(|payload| payload.wake_id == wake_id) {
            return Ok(());
        }
        if let Some(draft) = draft {
            self.state.wake_payloads.push(WakePayload {
                wake_id,
                node_uuid: node.node_uuid.clone(),
                kind,
                question: draft.question.clone(),
                basis: draft.basis.clone(),
                options: draft.options.clone(),
                recommendation: draft.recommendation.clone(),
                impact: draft.impact.clone(),
                recorded_ms: now_ms,
            });
            return Ok(());
        }
        let (options, recommendation, impact) = match kind {
            WakeEventKind::Authority => (
                vec![
                    WakeOption {
                        id: "approve".into(),
                        label: "Approve the requested authority".into(),
                        impact: format!("records an append-only authority release for node {}", node.node_uuid),
                    },
                    WakeOption {
                        id: "deny".into(),
                        label: "Deny the requested authority".into(),
                        impact: format!(
                            "keeps node {} waiting until it is cancelled or a new request is approved",
                            node.node_uuid
                        ),
                    },
                ],
                "Review the request and record an authority decision before resuming the node".to_string(),
                format!(
                    "node {} remains Waiting until a matching authority release record is appended",
                    node.node_uuid
                ),
            ),
            WakeEventKind::Decision => (
                vec![WakeOption {
                    id: "answer".into(),
                    label: "Answer the pending decision question".into(),
                    impact: format!(
                        "advances the decision cursor for node {} through a declared option",
                        node.node_uuid
                    ),
                }],
                "Answer the pending decision question with one of its declared options".to_string(),
                format!("node {} remains Waiting until the decision cursor is resolved", node.node_uuid),
            ),
            WakeEventKind::Info => (
                vec![
                    WakeOption {
                        id: "supply_info".into(),
                        label: "Supply the missing information".into(),
                        impact: format!("appends an InfoSupplied release record for node {}", node.node_uuid),
                    },
                    WakeOption {
                        id: "decline".into(),
                        label: "Decline to supply the information".into(),
                        impact: format!("keeps node {} waiting until it is cancelled", node.node_uuid),
                    },
                ],
                "Supply the missing information or cancel the node".to_string(),
                format!("node {} remains Waiting until an InfoSupplied release record is appended", node.node_uuid),
            ),
            WakeEventKind::Signoff => (
                vec![
                    WakeOption {
                        id: "grant_signoff".into(),
                        label: "Grant sign-off".into(),
                        impact: format!("appends a SignoffGranted release record for node {}", node.node_uuid),
                    },
                    WakeOption {
                        id: "reject_signoff".into(),
                        label: "Reject sign-off".into(),
                        impact: format!("appends a SignoffRejected release record for node {}", node.node_uuid),
                    },
                ],
                "Grant or reject sign-off before the node returns to verification".to_string(),
                format!(
                    "node {} remains Waiting until a SignoffGranted or SignoffRejected record is appended",
                    node.node_uuid
                ),
            ),
        };
        self.state.wake_payloads.push(WakePayload {
            wake_id,
            node_uuid: node.node_uuid.clone(),
            kind,
            question: wait.wait_detail.clone(),
            basis: format!(
                "node {} recorded {} for wait_owner {}",
                node.node_uuid,
                wait.wait_cause.as_str(),
                wait.wait_owner.as_wire()
            ),
            options,
            recommendation,
            impact,
            recorded_ms: now_ms,
        });
        Ok(())
    }

    pub(crate) fn record_pause(
        &mut self,
        node: &NodeRow,
        event: NodeEvent,
        wait: &crate::orchestration::core_sm::NodeWaitInfo,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        let kind = match event {
            NodeEvent::HumanPause => PauseKind::HumanPause,
            NodeEvent::RequirementsChanged => PauseKind::RequirementsChanged,
            _ => return Ok(()),
        };
        self.record_pause_change(node, kind, wait, &wait.wait_owner, &wait.wait_detail, now_ms)
    }

    fn record_pause_change(
        &mut self,
        node: &NodeRow,
        kind: PauseKind,
        current_wait: &crate::orchestration::core_sm::NodeWaitInfo,
        principal: &WaitOwner,
        detail: &str,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        principal.validate()?;
        let wait_id = current_wait.wait_id(&node.node_uuid);
        if self.state.pause_records.iter().any(|record| {
            record.node_uuid == node.node_uuid
                && record.event == kind
                && record.wait_id == wait_id
                && record.wait_detail == detail
                && record.principal == *principal
        }) {
            return Ok(());
        }
        self.state.pause_records.push(PauseRecord {
            event: kind,
            node_uuid: node.node_uuid.clone(),
            wait_id,
            principal: principal.clone(),
            wait_detail: detail.to_string(),
            resume_state: current_wait.resume_state,
            recorded_ms: now_ms,
        });
        Ok(())
    }

    pub(crate) fn record_release(
        &mut self,
        node: &NodeRow,
        wait: &crate::orchestration::core_sm::NodeWaitInfo,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        self.push_release_record(
            &node.node_uuid,
            ReleaseRecord {
                event: ReleaseKind::Resumed,
                principal: wait.wait_owner.clone(),
                wait_id: wait.wait_id(&node.node_uuid),
                recorded_ms: now_ms,
            },
        );
        Ok(())
    }

    fn validate_human_attention(&self) -> Result<(), RpcError> {
        for node in self.state.nodes.values() {
            match (&node.state, &node.wait) {
                (NodeState::Waiting, Some(wait)) => wait.validate().map_err(|err| {
                    recovery_required(format!("node {} has invalid wait record: {}", node.node_uuid, err.message))
                })?,
                (NodeState::Waiting, None) => {
                    return Err(recovery_required(format!("node {} is Waiting without a wait record", node.node_uuid)));
                }
                (_, Some(_)) => {
                    return Err(recovery_required(format!(
                        "node {} is {} but carries a wait record",
                        node.node_uuid,
                        node.state.name()
                    )));
                }
                (_, None) => {}
            }
        }
        for (node_uuid, records) in &self.state.release_records {
            if !self.state.nodes.contains_key(node_uuid) {
                return Err(recovery_required(format!("release records reference missing node {node_uuid}")));
            }
            if records.len() > NODE_RECORD_LIMIT {
                return Err(recovery_required(format!(
                    "node {node_uuid} carries {} release records above the {NODE_RECORD_LIMIT} record limit",
                    records.len()
                )));
            }
            let mut previous_ms = 0;
            for record in records {
                record.principal.validate().map_err(|err| {
                    recovery_required(format!("node {node_uuid} release record has invalid principal: {}", err.message))
                })?;
                if record.wait_id.trim().is_empty() {
                    return Err(recovery_required(format!("node {node_uuid} release record has a blank wait_id")));
                }
                if record.recorded_ms < previous_ms {
                    return Err(recovery_required(format!("node {node_uuid} release records are not in append order")));
                }
                previous_ms = record.recorded_ms;
            }
        }
        let mut wake_ids = BTreeSet::new();
        for payload in &self.state.wake_payloads {
            if !self.state.nodes.contains_key(&payload.node_uuid) {
                return Err(recovery_required(format!(
                    "wake payload {} references missing node {}",
                    payload.wake_id, payload.node_uuid
                )));
            }
            if payload.wake_id.trim().is_empty() || !wake_ids.insert(payload.wake_id.as_str()) {
                return Err(recovery_required(format!(
                    "wake payload {} has a blank or duplicate wake_id",
                    payload.wake_id
                )));
            }
            let draft = WakeDraft {
                question: payload.question.clone(),
                basis: payload.basis.clone(),
                options: payload.options.clone(),
                recommendation: payload.recommendation.clone(),
                impact: payload.impact.clone(),
            };
            draft.validate().map_err(|err| {
                recovery_required(format!("wake payload {} is incomplete: {}", payload.wake_id, err.message))
            })?;
        }
        for record in &self.state.pause_records {
            if !self.state.nodes.contains_key(&record.node_uuid) {
                return Err(recovery_required(format!("pause record references missing node {}", record.node_uuid)));
            }
            record.principal.validate().map_err(|err| {
                recovery_required(format!(
                    "node {} pause record has invalid principal: {}",
                    record.node_uuid, err.message
                ))
            })?;
            if record.wait_id.trim().is_empty() {
                return Err(recovery_required(format!("node {} pause record has a blank wait_id", record.node_uuid)));
            }
        }
        for (token, confirmation) in &self.state.scope_confirmations {
            if token != &confirmation.token || token.trim().is_empty() {
                return Err(recovery_required("scope confirmation key does not match its token"));
            }
            if !self.state.nodes.contains_key(&confirmation.node_uuid) {
                return Err(recovery_required(format!(
                    "scope confirmation {token} references missing node {}",
                    confirmation.node_uuid
                )));
            }
            if confirmation.scope_version.trim().is_empty() {
                return Err(recovery_required(format!("scope confirmation {token} has a blank scope_version")));
            }
            confirmation.confirmer.validate().map_err(|err| {
                recovery_required(format!("scope confirmation {token} has invalid confirmer: {}", err.message))
            })?;
            if !matches!(&confirmation.confirmer, WaitOwner::Human(_)) {
                return Err(recovery_required(format!("scope confirmation {token} must be confirmed by a human")));
            }
            if confirmation.expires_at_ms <= confirmation.confirmed_ms {
                return Err(recovery_required(format!(
                    "scope confirmation {token} expires at or before its confirmation time"
                )));
            }
            if confirmation.status == ConfirmationStatus::Expired && confirmation.expired_ms.is_none() {
                return Err(recovery_required(format!("expired scope confirmation {token} has no expired_ms")));
            }
            if confirmation.status == ConfirmationStatus::Consumed && confirmation.consumed_ms.is_none() {
                return Err(recovery_required(format!("consumed scope confirmation {token} has no consumed_ms")));
            }
        }
        Ok(())
    }

    pub fn load(dir: &Path) -> Result<Self, RpcError> {
        for legacy in LEGACY_FILES {
            let path = dir.join(legacy);
            if path.exists() {
                return Err(RpcError::new(
                    KIND_LEGACY_FORMAT_REFUSED,
                    format!("refusing legacy orchestration state file {}", path.display()),
                    "back up legacy files and cut over explicitly to core-state.json format_version=6",
                ));
            }
        }
        let path = dir.join(CORE_STATE_FILE);
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Self::empty()),
            Err(e) => return Err(RpcError::internal(format!("cannot read {}: {e}", path.display()))),
        };
        let raw: serde_json::Value = serde_json::from_slice(&bytes).map_err(|e| {
            RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!("{} is corrupt JSON: {e}", path.display()),
                "stop startup in recovery barrier and inspect core-state.json",
            )
        })?;
        let state: CoreStateFile = serde_json::from_value(raw.clone()).map_err(|e| {
            RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!("{} is corrupt or has unsupported fields: {e}", path.display()),
                "stop startup in recovery barrier and inspect core-state.json",
            )
        })?;
        if state.legacy_executions.is_some() {
            return Err(RpcError::new(
                KIND_FORMAT_VERSION_MISMATCH,
                format!("{} carries the removed executions mirror; format_version=6 stores runs", path.display()),
                "do not auto-migrate; back up and provide format_version=6 state",
            ));
        }
        if state.format_version != FORMAT_VERSION {
            return Err(RpcError::new(
                KIND_FORMAT_VERSION_MISMATCH,
                format!(
                    "{} format_version {} does not match expected {FORMAT_VERSION}",
                    path.display(),
                    state.format_version
                ),
                "do not auto-migrate; back up and provide format_version=6 state",
            ));
        }
        if raw.get("edges").is_none() {
            return Err(RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!("{} is missing required runtime graph field edges", path.display()),
                "stop startup in recovery barrier and inspect core-state.json",
            ));
        }
        state.batches.check_integrity()?;
        for tree in state.decision_trees.values() {
            tree.validate()?;
        }
        let store = Self { state };
        store.validate_node_graph()?;
        store.validate_decision_cursors()?;
        store.validate_needs_you_links()?;
        store.validate_human_attention()?;
        store.validate_runs()?;
        store.validate_sessions()?;
        store.validate_write_scope_requests()?;
        store.validate_shared_scope()?;
        store.validate_repos()?;
        store.validate_worktrees()?;
        store.validate_worktree_file_grants()?;
        Ok(store)
    }

    pub fn save(&self, dir: &Path) -> Result<(), RpcError> {
        self.state.batches.check_integrity()?;
        self.validate_node_graph()?;
        self.validate_human_attention()?;
        self.validate_sessions()?;
        self.validate_write_scope_requests()?;
        self.validate_shared_scope()?;
        self.validate_repos()?;
        self.validate_worktrees()?;
        self.validate_worktree_file_grants()?;
        std::fs::create_dir_all(dir)
            .map_err(|e| RpcError::internal(format!("cannot create {}: {e}", dir.display())))?;
        let path = dir.join(CORE_STATE_FILE);
        let bytes = serde_json::to_vec_pretty(&self.state)
            .map_err(|e| RpcError::internal(format!("cannot serialize core state: {e}")))?;
        crate::paths::write_atomic(&path, &bytes)
            .map_err(|e| RpcError::internal(format!("cannot write {}: {e}", path.display())))?;
        crate::paths::sync_dir(Some(dir))
            .map_err(|e| RpcError::internal(format!("cannot sync {}: {e}", dir.display())))?;
        Ok(())
    }

    fn next_handle_seq(&mut self, category: &str) -> u64 {
        let entry = self.state.handle_seq.entry(category.to_string()).or_insert(0);
        *entry = entry.saturating_add(1);
        *entry
    }

    pub fn allocate_agent_handle(&mut self, role_token: &str) -> Result<String, RpcError> {
        validate_role_token(role_token)?;
        let seq = self.next_handle_seq(&format!("agent:{role_token}"));
        Ok(format!("{role_token}-{seq}"))
    }

    pub fn allocate_node_handle(&mut self) -> String {
        let seq = self.next_handle_seq("node");
        format!("node-{seq}")
    }

    pub fn allocate_needs_you_id(&mut self) -> String {
        let seq = self.next_handle_seq(crate::orchestration::handles::NEEDS_YOU_CATEGORY);
        crate::orchestration::handles::needs_you_id(seq)
    }

    pub fn node_uuid_by_needs_you_id(&self, raw: &str) -> Result<Option<String>, RpcError> {
        crate::orchestration::handles::parse_needs_you_id(raw)?;
        // shortcut: linear scan is fine at current scale; add a secondary index if entity counts reach 10k+.
        Ok(self
            .state
            .nodes
            .values()
            .find(|n| n.wait.as_ref().and_then(|w| w.needs_you_id.as_deref()) == Some(raw))
            .map(|n| n.node_uuid.clone()))
    }

    pub(crate) fn validate_needs_you_links(&self) -> Result<(), RpcError> {
        let current_seq =
            self.state.handle_seq.get(crate::orchestration::handles::NEEDS_YOU_CATEGORY).copied().unwrap_or(0);
        let mut seen: BTreeMap<&str, &str> = BTreeMap::new();
        for node in self.state.nodes.values() {
            let Some(id) = node.wait.as_ref().and_then(|w| w.needs_you_id.as_deref()) else { continue };
            let seq = crate::orchestration::handles::parse_needs_you_id(id).map_err(|err| {
                RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("node {} has invalid needs_you_id: {}", node.node_uuid, err.message),
                    "stop and inspect core-state.json; every wait.needs_you_id must match needs-you-<seq>",
                )
            })?;
            if seq > current_seq {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!(
                        "node {} links needs_you_id {id} above handle_seq[{}] = {current_seq}",
                        node.node_uuid,
                        crate::orchestration::handles::NEEDS_YOU_CATEGORY
                    ),
                    "stop and inspect core-state.json; handle_seq[\"needs_you\"] must be at least every live wait.needs_you_id sequence",
                ));
            }
            if let Some(other) = seen.insert(id, node.node_uuid.as_str()) {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("duplicate needs_you_id {id} linked by nodes {other} and {}", node.node_uuid),
                    "stop and inspect core-state.json; each needs_you_id must link to at most one node wait item",
                ));
            }
        }
        Ok(())
    }

    pub fn agent_uuid_by_handle(&self, handle: &str) -> Vec<String> {
        // shortcut: linear scan is fine at current scale; add a secondary index if entity counts reach 10k+.
        self.state.agents.values().filter(|a| a.handle == handle).map(|a| a.agent_uuid.clone()).collect()
    }

    pub fn node_uuid_by_handle(&self, handle: &str) -> Vec<String> {
        // shortcut: linear scan is fine at current scale; add a secondary index if entity counts reach 10k+.
        self.state.nodes.values().filter(|n| n.handle == handle).map(|n| n.node_uuid.clone()).collect()
    }

    pub fn insert_node(&mut self, row: NodeRow) -> Result<(), RpcError> {
        if self.state.nodes.contains_key(&row.node_uuid) {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("node {} already exists", row.node_uuid),
                "use a fresh UUID or update the existing row",
            ));
        }
        if row.handle.trim().is_empty() {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("node {} handle must not be empty", row.node_uuid),
                "allocate a node handle before inserting the row",
            ));
        }
        if !self.node_uuid_by_handle(&row.handle).is_empty() {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("node handle {} is already in use", row.handle),
                "allocate a fresh handle instead of reusing an existing one",
            ));
        }
        validate_node_title(&row.title)?;
        validate_node_summary(&row.summary)?;
        self.state.nodes.insert(row.node_uuid.clone(), row);
        Ok(())
    }

    pub fn insert_agent(&mut self, row: AgentRow) -> Result<(), RpcError> {
        if self.state.agents.contains_key(&row.agent_uuid) {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("agent {} already exists", row.agent_uuid),
                "use a fresh UUID or update the existing row",
            ));
        }
        if row.handle.trim().is_empty() {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("agent {} handle must not be empty", row.agent_uuid),
                "allocate an agent handle before inserting the row",
            ));
        }
        if !self.agent_uuid_by_handle(&row.handle).is_empty() {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("agent handle {} is already in use", row.handle),
                "allocate a fresh handle instead of reusing an existing one",
            ));
        }
        let mut candidate: Vec<AgentRow> = self.state.agents.values().cloned().collect();
        candidate.push(row.clone());
        validate_parent_tree(&candidate)?;
        self.state.agents.insert(row.agent_uuid.clone(), row);
        Ok(())
    }

    pub fn insert_group(&mut self, row: GroupRow) -> Result<(), RpcError> {
        validate_group_creation(row.mode, &row.owner_agent_uuid, row.acceptance_gate.as_deref())?;
        if self.state.groups.contains_key(&row.group_uuid) {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("group {} already exists", row.group_uuid),
                "use a fresh UUID or update the existing row",
            ));
        }
        self.state.groups.insert(row.group_uuid.clone(), row);
        Ok(())
    }

    pub fn update_group(&mut self, row: GroupRow) -> Result<(), RpcError> {
        if !self.state.groups.contains_key(&row.group_uuid) {
            return Err(not_found("group", &row.group_uuid));
        }
        self.state.groups.insert(row.group_uuid.clone(), row);
        Ok(())
    }

    pub fn update_agent_revocation_epoch(
        &mut self,
        agent_uuid: &str,
        expected_revision: u64,
        next_epoch: u64,
    ) -> Result<u64, RpcError> {
        let agent = self.state.agents.get_mut(agent_uuid).ok_or_else(|| not_found("agent", agent_uuid))?;
        if agent.revision != expected_revision {
            return Err(revision_conflict("agent", agent_uuid, expected_revision, agent.revision));
        }
        if next_epoch < agent.revocation_epoch {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("revocation_epoch cannot move backward from {} to {next_epoch}", agent.revocation_epoch),
                "pass a monotonic revocation_epoch",
            ));
        }
        agent.revocation_epoch = next_epoch;
        agent.revision = agent.revision.saturating_add(1);
        Ok(agent.revision)
    }

    pub fn update_agent_sandbox_state(
        &mut self,
        agent_uuid: &str,
        expected_revision: u64,
        next_state: EnforcementState,
    ) -> Result<u64, RpcError> {
        let agent = self.state.agents.get_mut(agent_uuid).ok_or_else(|| not_found("agent", agent_uuid))?;
        if agent.revision != expected_revision {
            return Err(revision_conflict("agent", agent_uuid, expected_revision, agent.revision));
        }
        agent.sandbox_state = next_state;
        agent.revision = agent.revision.saturating_add(1);
        Ok(agent.revision)
    }
}

fn apply_wait_bookkeeping(
    node: &mut NodeRow,
    event: NodeEvent,
    wait: Option<&crate::orchestration::core_sm::NodeWaitInfo>,
    clear_wait: bool,
) {
    if event == NodeEvent::Cancel || clear_wait {
        node.wait = None;
        node.park_cause = None;
        return;
    }
    if matches!(event, NodeEvent::Block | NodeEvent::HumanPause | NodeEvent::RequirementsChanged)
        && let Some(wait) = wait
    {
        node.wait = Some(wait.clone());
    }
}

fn wake_id_for(node_uuid: &str, wait: &crate::orchestration::core_sm::NodeWaitInfo, kind: WakeEventKind) -> String {
    let base = format!("{}:{}", wait.wait_id(node_uuid), kind.as_str());
    if kind == WakeEventKind::Decision && !wait.wait_detail.trim().is_empty() {
        format!("{base}:{}", wait.wait_detail.trim())
    } else {
        base
    }
}

mod node_graph;
mod outbox;
mod transactions;

pub use node_graph::{NodeGraphSlice, build_node_graph_slice};

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_decision_tree;
#[cfg(test)]
mod tests_human_attention;
#[cfg(test)]
mod tests_shared_scope;
