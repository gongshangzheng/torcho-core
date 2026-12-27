//! Single-writer CAS store (`core-state.json`, `format_version = 6`), the four
//! named backend transactions, idempotent outbox replay, legacy format refusal,
//! and startup reconciliation for `Node`, `Agent`, `Group`, `Session`,
//! `WriteScopeRequest`, and `Worktree`.

use crate::orchestration::batch::{BatchItemState, BatchRecord, BatchScopeKey, BatchStatus, BatchTaskIdentity};
use crate::orchestration::core_sm::{
    AgentEvent, AgentRow, AgentState, AgentTransitionContext, GroupRow, KIND_INVALID_TRANSITION,
    KIND_RESERVATION_CONFLICT, KIND_STALE_INTENT, NodeEvent, NodeRow, NodeState, NodeTransitionContext, QueueEntry,
    QueueReservation, RuntimeEdge, transition_agent, transition_node, validate_group_creation,
    validate_node_summary, validate_node_title, validate_parent_tree,
};
use crate::orchestration::sandbox::EnforcementState;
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
        let mut node = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?.clone();
        let old_attempt = node.attempt;
        let transition = transition_node(node.state, event, ctx)?;
        node.state = transition.next_state;
        if transition.increment_attempt {
            node.attempt = node.attempt.saturating_add(1);
            self.advance_run_attempt(&node, old_attempt);
        }
        if transition.record_receipt {
            node.deterministic_receipt = ctx.deterministic_receipt.clone();
        }
        if transition.clear_wait {
            node.wait = None;
            node.park_cause = None;
        } else if event == NodeEvent::Block {
            node.wait = ctx.wait_info.clone();
        }
        node.revision = node.revision.saturating_add(1);
        self.state.nodes.insert(node.node_uuid.clone(), node.clone());
        Ok(node)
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
        let board_id = row.board_id.as_ref().ok_or_else(|| {
            RpcError::new(
                crate::orchestration::swarm::KIND_INVALID_BINDING,
                format!("group {} has no persisted board_id", row.group_uuid),
                "create groups through group.create so core assigns their board_id",
            )
        })?;
        if self.state.groups.contains_key(&row.group_uuid) {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("group {} already exists", row.group_uuid),
                "use a fresh UUID or update the existing row",
            ));
        }
        if self.state.groups.values().any(|existing| existing.board_id.as_ref() == Some(board_id)) {
            return Err(RpcError::new(
                crate::orchestration::swarm::KIND_INVALID_BINDING,
                format!("board_id {board_id} is already bound to another group"),
                "each board belongs to exactly one Group",
            ));
        }
        self.state.groups.insert(row.group_uuid.clone(), row);
        Ok(())
    }

    pub fn update_group(&mut self, row: GroupRow) -> Result<(), RpcError> {
        let Some(existing) = self.state.groups.get(&row.group_uuid) else {
            return Err(not_found("group", &row.group_uuid));
        };
        if existing.group_uuid != row.group_uuid || existing.board_id != row.board_id {
            return Err(RpcError::new(
                crate::orchestration::swarm::KIND_INVALID_BINDING,
                format!(
                    "group {} cannot change group_uuid or board_id after creation",
                    row.group_uuid
                ),
                "correspondence between a Group and its Board is immutable",
            ));
        }
        self.state.groups.insert(row.group_uuid.clone(), row);
        Ok(())
    }

    /// Resolve the unique Board id persisted on a Group. Missing values stay
    /// unresolved; the store never guesses a correspondence.
    pub fn group_board_id(&self, group_uuid: &str) -> Result<&str, RpcError> {
        let group = self.state.groups.get(group_uuid).ok_or_else(|| not_found("group", group_uuid))?;
        group
            .board_id
            .as_ref()
            .map(crate::orchestration::swarm::BoardId::as_str)
            .ok_or_else(|| {
                RpcError::new(
                    crate::orchestration::swarm::KIND_UNRESOLVED,
                    format!("group {group_uuid} has no persisted board_id"),
                    "legacy groups without a board link are not guessed; rebind through group.create",
                )
            })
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

mod node_graph;
mod outbox;
mod transactions;

pub use node_graph::{NodeGraphSlice, build_node_graph_slice};

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_decision_tree;
#[cfg(test)]
mod tests_shared_scope;
