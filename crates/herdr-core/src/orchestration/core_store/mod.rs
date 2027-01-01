//! Single-writer CAS store (`core-state.json`, `format_version = 6`), the four
//! named backend transactions, idempotent outbox replay, legacy format refusal,
//! and startup reconciliation for `Node`, `Agent`, `Group`, `Session`,
//! `WriteScopeRequest`, and `Worktree`.

use crate::orchestration::authority::{AuthorityStore, Principal};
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
pub use worktree::WorktreeRecord;
pub use worktree_file::{FileAccessOp, GrantWorktreeFileTx, WorktreeFileAuthResult, WorktreeFileGrant};

pub use handoff::{
    HandoffLaunchObservation, HandoffLaunchRecovery, HandoffLaunchState, HandoffTargetInit, HandoffTargetSpec,
    HandoffTransaction,
};
pub use settle::{SettleLiveReceipt, SettleLiveTx};

pub const CORE_STATE_FILE: &str = "core-state.json";
pub const FORMAT_VERSION: u32 = 6;
pub const NODE_RECORD_LIMIT: usize = 32;
pub const KIND_CONFIRMATION_EXPIRED: &str = "confirmation_expired";
pub const KIND_CONFIRMATION_NOT_FOUND: &str = "confirmation_not_found";
pub const KIND_ACCEPTANCE_DEPENDENCY_MISSING: &str = "acceptance_dependency_missing";
pub const KIND_SCOPE_VERSION_MISMATCH: &str = "scope_version_mismatch";
pub const LEGACY_FILES: [&str; 3] = ["runs.json", "leases.json", "workspaces.json"];

pub const KIND_LEGACY_FORMAT_REFUSED: &str = "legacy_format_refused";
pub const KIND_FORMAT_VERSION_MISMATCH: &str = "format_version_mismatch";
pub const KIND_RECOVERY_REQUIRED: &str = "recovery_required";
pub const KIND_NOT_FOUND: &str = "not_found";
pub const KIND_REVISION_CONFLICT: &str = crate::orchestration::core_sm::KIND_REVISION_CONFLICT;
pub const KIND_AMBIGUOUS_HANDLE: &str = "ambiguous_handle";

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

fn bind_semantic_handle(
    bindings: &mut BTreeMap<String, String>,
    retired: &BTreeSet<String>,
    entity: &str,
    uuid: &str,
) -> Result<String, RpcError> {
    if let Some(handle) = bindings.get(uuid) {
        return Ok(handle.clone());
    }
    let used = bindings.values().map(String::as_str).chain(retired.iter().map(String::as_str)).collect::<BTreeSet<_>>();
    let handle = (0..4096u64)
        .map(|offset| crate::orchestration::handles::semantic_word_pair(uuid, offset))
        .find(|candidate| !used.contains(candidate.as_str()))
        .ok_or_else(|| {
            RpcError::new(
                "unavailable",
                format!("no unused semantic {entity} handle remains"),
                "retire unused entities before creating more",
            )
        })?;
    bindings.insert(uuid.to_string(), handle.clone());
    Ok(handle)
}

fn resolve_semantic_handle(
    raw: &str,
    entity: &str,
    bindings: &BTreeMap<String, String>,
    visible: impl Fn(&str) -> bool,
) -> Result<String, RpcError> {
    if !crate::orchestration::handles::is_canonical_id(raw) {
        let mut candidates = bindings
            .iter()
            .filter(|(uuid, handle)| handle.as_str() == raw && visible(uuid.as_str()))
            .map(|(uuid, _)| uuid.as_str());
        let Some(first) = candidates.next() else {
            return Err(not_found(entity, raw));
        };
        if candidates.next().is_some() {
            return Err(RpcError::new(
                KIND_AMBIGUOUS_HANDLE,
                format!("ambiguous {entity} handle {raw:?} in the caller scope"),
                "narrow the caller scope and retry",
            ));
        }
        return Ok(first.to_string());
    }
    if bindings.contains_key(raw) && visible(raw) {
        return Ok(raw.to_string());
    }
    Err(not_found(entity, raw))
}

fn validate_semantic_bindings(
    entity: &str,
    bindings: &BTreeMap<String, String>,
    retired: &BTreeSet<String>,
) -> Result<(), RpcError> {
    let mut seen = BTreeSet::new();
    for (uuid, handle) in bindings {
        if !crate::orchestration::handles::is_semantic_word_pair(handle)
            || retired.contains(handle)
            || !seen.insert(handle.as_str())
        {
            return Err(recovery_required(format!(
                "{entity} {uuid} has invalid or reused semantic handle {handle:?}"
            )));
        }
    }
    if retired.iter().any(|handle| !crate::orchestration::handles::is_semantic_word_pair(handle)) {
        return Err(recovery_required(format!("{entity} retired semantic handles are invalid")));
    }
    Ok(())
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
    #[schemars(skip)]
    pub decision_routing: BTreeMap<String, decision_tree::DecisionRoutingRecord>,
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
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub scope_invalidations: BTreeMap<String, Vec<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub pending_selective_redos: BTreeMap<String, Vec<String>>,

    #[serde(default)]
    pub handle_seq: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(skip)]
    pub run_handles: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    #[schemars(skip)]
    pub retired_run_handles: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(skip)]
    pub group_handles: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    #[schemars(skip)]
    pub retired_group_handles: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(skip)]
    pub worktree_handles: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    #[schemars(skip)]
    pub retired_worktree_handles: BTreeSet<String>,
    #[serde(default)]
    pub batches: crate::orchestration::batch::BatchTable,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub deterministic_results: BTreeMap<String, crate::orchestration::run::DeterministicResult>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(skip)]
    pub runs: BTreeMap<String, crate::orchestration::run::Run>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub verifier_assignments: crate::orchestration::verifier_assignment::VerifierAssignments,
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
            decision_routing: BTreeMap::new(),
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
            scope_invalidations: BTreeMap::new(),
            pending_selective_redos: BTreeMap::new(),
            handle_seq: BTreeMap::new(),
            run_handles: BTreeMap::new(),
            retired_run_handles: BTreeSet::new(),
            group_handles: BTreeMap::new(),
            retired_group_handles: BTreeSet::new(),
            worktree_handles: BTreeMap::new(),
            retired_worktree_handles: BTreeSet::new(),
            batches: crate::orchestration::batch::BatchTable::default(),
            deterministic_results: BTreeMap::new(),
            runs: BTreeMap::new(),
            verifier_assignments: BTreeMap::new(),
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
        crate::orchestration::run::file::normalize_record(&mut run);
        run.validate_settlement_state().map_err(|why| {
            RpcError::new(
                crate::orchestration::core_sm::KIND_INVALID_TRANSITION,
                format!("run {} has invalid settlement state: {why}", run.run_id),
                "record only validated acceptance and settlement facts",
            )
        })?;
        if let Some(existing) = self.state.runs.get(&run.run_id).cloned() {
            if existing.acceptance != run.acceptance {
                return Err(RpcError::new(
                    crate::orchestration::core_sm::KIND_INVALID_TRANSITION,
                    format!("run {} acceptance is immutable", run.run_id),
                    "record attempt evidence without rewriting the admitted acceptance command",
                ));
            }
            match (&existing.acceptance_record, &run.acceptance_record) {
                (None, _) => {}
                (Some(left), Some(right)) if left == right => {}
                (Some(left), Some(right))
                    if left.phase == crate::orchestration::run::AcceptancePhase::Accepting
                        && right.phase.is_terminal()
                        && left.same_identity(right) => {}
                (Some(left), Some(_)) if left.phase.is_terminal() => {
                    return Err(RpcError::new(
                        crate::orchestration::core_sm::KIND_INVALID_TRANSITION,
                        format!("run {} terminal acceptance record is immutable", run.run_id),
                        "keep a terminal acceptance phase unchanged",
                    ));
                }
                (Some(_), None) => {
                    return Err(RpcError::new(
                        crate::orchestration::core_sm::KIND_INVALID_TRANSITION,
                        format!("run {} acceptance record cannot be removed", run.run_id),
                        "keep the attempt acceptance record intact",
                    ));
                }
                _ => {
                    return Err(RpcError::new(
                        crate::orchestration::core_sm::KIND_INVALID_TRANSITION,
                        format!("run {} acceptance record is immutable", run.run_id),
                        "keep the attempt acceptance identity and terminal phase unchanged",
                    ));
                }
            }
            if run.retained_attempts.len() < existing.retained_attempts.len()
                || !run.retained_attempts.starts_with(&existing.retained_attempts)
            {
                return Err(RpcError::new(
                    crate::orchestration::core_sm::KIND_INVALID_TRANSITION,
                    format!("run {} retained attempt history is append-only", run.run_id),
                    "keep prior attempt acceptance records intact",
                ));
            }
            if existing.settlement.is_some() {
                let mut comparable = run.clone();
                comparable.revision = existing.revision;
                if comparable != existing {
                    return Err(RpcError::new(
                        crate::orchestration::core_sm::KIND_INVALID_TRANSITION,
                        format!("run {} is already settled", run.run_id),
                        "settled Runs are immutable",
                    ));
                }
                return Ok(existing);
            }
            if run.settlement.is_some() {
                return Err(RpcError::new(
                    crate::orchestration::core_sm::KIND_INVALID_TRANSITION,
                    format!("run {} settlement must be committed through tx_settle_live", run.run_id),
                    "use the live settlement transaction",
                ));
            }
        } else if run.settlement.is_some() {
            return Err(RpcError::new(
                crate::orchestration::core_sm::KIND_INVALID_TRANSITION,
                format!("run {} settlement must be committed through tx_settle_live", run.run_id),
                "use the live settlement transaction",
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
        if let Some(existing) = self.state.runs.get(&run.run_id) {
            let mut comparable = run.clone();
            comparable.revision = existing.revision;
            if comparable == *existing {
                run.revision = existing.revision;
            } else {
                run.revision = existing.revision.checked_add(1).ok_or_else(|| {
                    RpcError::new(
                        crate::orchestration::core_sm::KIND_INVALID_TRANSITION,
                        format!("run {} revision overflow", run.run_id),
                        "inspect the run record before retrying",
                    )
                })?;
            }
        } else {
            run.revision = 0;
        }
        if !self.state.runs.contains_key(&run.run_id) {
            bind_semantic_handle(
                &mut self.state.run_handles,
                &self.state.retired_run_handles,
                "run",
                &run.run_id,
            )?;
        }
        self.state.runs.insert(run.run_id.clone(), run.clone());
        Ok(run)
    }

    fn advance_run_attempt(&mut self, node: &NodeRow, old_attempt: u32) -> Result<(), RpcError> {
        let Some(mut run) = self
            .state
            .runs
            .values()
            .filter(|run| run.node_uuid == node.node_uuid && run.attempt == old_attempt)
            .max_by_key(|run| run.attempt)
            .cloned()
        else {
            return Ok(());
        };
        let now = crate::runtime::now_ms();
        let old_run_id = run.run_id.clone();
        run.run_id = crate::platform::random_hex();
        run.attempt = node.attempt;
        run.revision = 0;
        if let Some(acceptance) = run.acceptance_record.take() {
            run.retained_attempts.push(acceptance);
        }
        run.acceptance_record = None;
        run.settlement = None;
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
        let mut run_handles = self.state.run_handles.clone();
        let mut retired_run_handles = self.state.retired_run_handles.clone();
        bind_semantic_handle(&mut run_handles, &retired_run_handles, "run", &run.run_id)?;
        if old_attempt == 0 {
            self.state.runs.remove(&old_run_id);
            if let Some(old_handle) = run_handles.remove(&old_run_id) {
                retired_run_handles.insert(old_handle);
            }
        }
        self.state.runs.insert(run.run_id.clone(), run);
        self.state.run_handles = run_handles;
        self.state.retired_run_handles = retired_run_handles;
        Ok(())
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
            if let Err(why) = run.validate_settlement_state() {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("{at} invalid settlement state: {why}"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if run.settlement.is_some() && node.state != NodeState::Completed {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!(
                        "{at} has a settlement record but node {} is {}",
                        node.node_uuid,
                        node.state.name()
                    ),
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

    fn validate_run_settlements(&self) -> Result<(), RpcError> {
        for (key, run) in &self.state.runs {
            let at = format!("run {key}");
            if let Err(why) = run.validate_settlement_state() {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("{at} invalid settlement state: {why}"),
                    "inspect core-state.json before saving",
                ));
            }
            if run.settlement.is_some() {
                let Some(node) = self.state.nodes.get(&run.node_uuid) else {
                    return Err(RpcError::new(
                        KIND_RECOVERY_REQUIRED,
                        format!("{at} references missing node {}", run.node_uuid),
                        "inspect core-state.json before saving",
                    ));
                };
                if node.state != NodeState::Completed {
                    return Err(RpcError::new(
                        KIND_RECOVERY_REQUIRED,
                        format!(
                            "{at} has a settlement record but node {} is {}",
                            node.node_uuid,
                            node.state.name()
                        ),
                        "inspect core-state.json before saving",
                    ));
                }
                if !self.state.agents.contains_key(&run.agent_uuid) {
                    return Err(RpcError::new(
                        KIND_RECOVERY_REQUIRED,
                        format!("{at} references missing agent {}", run.agent_uuid),
                        "inspect core-state.json before saving",
                    ));
                }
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

    pub fn verifier_assignment(&self, assignment_key: &str) -> Option<&crate::orchestration::verifier_assignment::VerifierAssignment> {
        self.state.verifier_assignments.get(assignment_key)
    }

    pub fn verifier_assignments(&self) -> &crate::orchestration::verifier_assignment::VerifierAssignments {
        &self.state.verifier_assignments
    }

    pub fn verifier_assignment_for_verify_run(
        &self,
        verify_run_id: &str,
    ) -> Option<&crate::orchestration::verifier_assignment::VerifierAssignment> {
        self.state
            .verifier_assignments
            .values()
            .find(|assignment| assignment.verify_run_id == verify_run_id)
    }

    pub fn active_verifier_assignment_for_task(
        &self,
        task_key: &str,
    ) -> Option<&crate::orchestration::verifier_assignment::VerifierAssignment> {
        self.state
            .verifier_assignments
            .values()
            .filter(|assignment| assignment.is_active() && assignment.task_key == task_key)
            .max_by_key(|assignment| assignment.created_ms)
    }

    pub fn active_verifier_assignment_for_agent(
        &self,
        agent_uuid: &str,
    ) -> Option<&crate::orchestration::verifier_assignment::VerifierAssignment> {
        self.state
            .verifier_assignments
            .values()
            .filter(|assignment| assignment.is_active() && assignment.verifier_agent_uuid == agent_uuid)
            .max_by_key(|assignment| assignment.created_ms)
    }

    /// Builds the signoff binding for a verify Node bound to a verifier
    /// assignment. Accept and reject share it; closed or replaced assignments
    /// fail with `stale_run` instead of falling back to the legacy guard.
    pub fn verifier_signoff_binding(
        &self,
        node_uuid: &str,
    ) -> Result<Option<crate::orchestration::verify_state::VerifierSignoffBinding>, RpcError> {
        let Some(assignment) = self
            .state
            .verifier_assignments
            .values()
            .filter(|assignment| assignment.verifier_node_uuid == node_uuid)
            .max_by_key(|assignment| (assignment.is_active(), assignment.created_ms))
        else {
            return Ok(None);
        };
        assignment.require_current_run(&assignment.verify_run_id)?;
        let verify = self.state.runs.get(&assignment.verify_run_id).ok_or_else(|| {
            RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!(
                    "verifier assignment {} references missing verify Run {}",
                    assignment.assignment_key, assignment.verify_run_id
                ),
                "stop startup in recovery barrier and inspect core-state.json",
            )
        })?;
        let verify_node = self.state.nodes.get(&assignment.verifier_node_uuid).ok_or_else(|| {
            RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!(
                    "verifier assignment {} references missing verify Node {}",
                    assignment.assignment_key, assignment.verifier_node_uuid
                ),
                "stop startup in recovery barrier and inspect core-state.json",
            )
        })?;
        if verify.agent_uuid != assignment.verifier_agent_uuid
            || verify.node_uuid != assignment.verifier_node_uuid
            || verify_node.node_kind != crate::orchestration::core_sm::NodeKind::Verify
            || verify_node.attempt != verify.attempt
        {
            return Err(RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!(
                    "verifier assignment {} does not match the current verify Run and Node",
                    assignment.assignment_key
                ),
                "stop startup in recovery barrier and inspect core-state.json",
            ));
        }
        let execution = self.state.runs.get(&assignment.execution_run_id).ok_or_else(|| {
            RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!(
                    "verifier assignment {} references missing execution Run {}",
                    assignment.assignment_key, assignment.execution_run_id
                ),
                "stop startup in recovery barrier and inspect core-state.json",
            )
        })?;
        let mut writers =
            self.state.nodes.get(node_uuid).map(|node| node.code_writers.clone()).unwrap_or_default();
        if let Some(execution_node) = self.state.nodes.get(&execution.node_uuid) {
            writers.extend(execution_node.code_writers.iter().cloned());
        }
        Ok(Some(crate::orchestration::verify_state::VerifierSignoffBinding {
            verify_run_id: assignment.verify_run_id.clone(),
            verify_agent_uuid: assignment.verifier_agent_uuid.clone(),
            execution_run_id: assignment.execution_run_id.clone(),
            driver_agent_uuid: execution.agent_uuid.clone(),
            writer_agent_uuids: writers,
            snapshot_sha256: assignment.snapshot_sha256.clone(),
        }))
    }

    pub fn is_verifier_assignment_run(&self, run_id: &str, node_uuid: &str) -> bool {
        self.state
            .verifier_assignments
            .values()
            .any(|assignment| {
                assignment.execution_run_id == run_id
                    || assignment.verify_run_id == run_id
                    || assignment.verifier_node_uuid == node_uuid
            })
    }

    pub fn is_verifier_verify_run(&self, run_id: &str) -> bool {
        self.state.verifier_assignments.values().any(|assignment| assignment.verify_run_id == run_id)
    }

    pub fn verifier_assignment_for_execution_run(
        &self,
        execution_run_id: &str,
    ) -> Option<&crate::orchestration::verifier_assignment::VerifierAssignment> {
        self.state
            .verifier_assignments
            .values()
            .filter(|assignment| assignment.execution_run_id == execution_run_id)
            .max_by_key(|assignment| assignment.created_ms)
    }

    pub fn is_verifier_agent(&self, agent_uuid: &str) -> bool {
        self.state
            .verifier_assignments
            .values()
            .any(|assignment| assignment.verifier_agent_uuid == agent_uuid)
            || self.state.runs.values().any(|run| {
                run.agent_uuid == agent_uuid
                    && crate::orchestration::roles::WorkRole::parse(run.work_role.as_deref().unwrap_or_default())
                        .ok()
                        == Some(crate::orchestration::roles::WorkRole::Verifier)
            })
    }

    pub fn bind_verifier_assignment(
        &mut self,
        assignment: crate::orchestration::verifier_assignment::VerifierAssignment,
    ) -> Result<crate::orchestration::verifier_assignment::VerifierAssignment, RpcError> {
        assignment.validate()?;
        if let Some(existing) = self.state.verifier_assignments.get(&assignment.assignment_key) {
            if existing.task_key == assignment.task_key
                && existing.execution_run_id == assignment.execution_run_id
                && existing.verify_run_id == assignment.verify_run_id
                && existing.verifier_agent_uuid == assignment.verifier_agent_uuid
                && existing.verifier_node_uuid == assignment.verifier_node_uuid
                && existing.snapshot_sha256 == assignment.snapshot_sha256
                && existing.criterion_ids == assignment.criterion_ids
            {
                return Ok(existing.clone());
            }
            return Err(RpcError::new(
                crate::orchestration::core_sm::KIND_RESERVATION_CONFLICT,
                format!(
                    "verifier assignment {} already binds execution Run {} to verify Run {}",
                    assignment.assignment_key, existing.execution_run_id, existing.verify_run_id
                ),
                "reload the current assignment; reassignment requires a distinct snapshot identity and verify Run",
            ));
        }
        if let Some(active) = self.state.verifier_assignments.values().find(|existing| {
            existing.is_active()
                && (existing.execution_run_id == assignment.execution_run_id
                    || existing.verify_run_id == assignment.verify_run_id
                    || existing.verifier_node_uuid == assignment.verifier_node_uuid)
        }) {
            return Err(RpcError::new(
                crate::orchestration::core_sm::KIND_RESERVATION_CONFLICT,
                format!(
                    "verifier assignment {} conflicts with active assignment {}",
                    assignment.assignment_key, active.assignment_key
                ),
                "use the active binding or close it before creating a replacement verify Run",
            ));
        }
        self.state.verifier_assignments.insert(assignment.assignment_key.clone(), assignment.clone());
        Ok(assignment)
    }

    pub fn replace_verifier_assignment(
        &mut self,
        assignment: crate::orchestration::verifier_assignment::VerifierAssignment,
        replaced_verify_run_id: &str,
        now_ms: u64,
    ) -> Result<crate::orchestration::verifier_assignment::VerifierAssignment, RpcError> {
        assignment.validate()?;
        let Some(previous) = self
            .state
            .verifier_assignments
            .values()
            .find(|existing| existing.is_active() && existing.verify_run_id == replaced_verify_run_id)
            .cloned()
        else {
            return Err(RpcError::new(
                crate::orchestration::core_sm::KIND_RESERVATION_CONFLICT,
                format!("no active verify Run {replaced_verify_run_id} to replace"),
                "reassignment requires the current active verify Run as its condition",
            ));
        };
        if assignment.verify_run_id == replaced_verify_run_id {
            return Err(RpcError::new(
                crate::orchestration::core_sm::KIND_RESERVATION_CONFLICT,
                "replacement must create a distinct verify Run",
                "create a new Run UUID for the new verifier assignment",
            ));
        }
        if previous.task_key != assignment.task_key {
            return Err(RpcError::new(
                crate::orchestration::core_sm::KIND_RESERVATION_CONFLICT,
                format!(
                    "replacement assignment {} does not bind the replaced task {}",
                    assignment.assignment_key, previous.task_key
                ),
                "replace only the verifier Run for the same task",
            ));
        }
        let before = self.clone();
        let replacement = assignment.clone();
        if let Some(existing) = self
            .state
            .verifier_assignments
            .values_mut()
            .find(|existing| existing.assignment_key == previous.assignment_key)
        {
            existing.replaced_by_verify_run_id = Some(assignment.verify_run_id.clone());
            existing.closed_ms = Some(now_ms);
            existing.close_reason = Some("reassigned".into());
        }
        if let Err(error) = self.invalidate_verifier_run(replaced_verify_run_id, now_ms) {
            *self = before;
            return Err(error);
        }
        if let Err(error) = self.bind_verifier_assignment(replacement) {
            *self = before;
            return Err(error);
        }
        Ok(assignment)
    }

    pub fn close_verifier_assignment_for_run(
        &mut self,
        verify_run_id: &str,
        now_ms: u64,
        reason: &str,
    ) -> Result<Option<crate::orchestration::verifier_assignment::VerifierAssignment>, RpcError> {
        let Some(existing) = self
            .state
            .verifier_assignments
            .values_mut()
            .find(|existing| existing.is_active() && existing.verify_run_id == verify_run_id)
        else {
            return Ok(None);
        };
        existing.closed_ms = Some(now_ms);
        existing.close_reason = Some(if reason.trim().is_empty() { "assignment_closed" } else { reason }.into());
        Ok(Some(existing.clone()))
    }

    /// Replacement invalidates the superseded verify Run's signoff and queue
    /// eligibility while retaining the Run and its evidence for attribution.
    pub fn invalidate_verifier_run(&mut self, verify_run_id: &str, now_ms: u64) -> Result<(), RpcError> {
        let Some(run) = self.state.runs.get(verify_run_id).cloned() else { return Ok(()) };
        if !self.run_state(&run).is_terminal() {
            let cancelled = crate::orchestration::run::transition::Observed::cancel(
                now_ms,
                crate::orchestration::run::Outcome::Aborted,
                "verifier assignment replaced",
            );
            let _ = crate::orchestration::run::transition::apply(
                self,
                verify_run_id,
                run.attempt,
                NodeEvent::Cancel,
                &cancelled,
            )?;
        }
        let queued = self.state.nodes.get(&run.node_uuid).and_then(|node| {
            let reservation = node.queue_reservation.as_ref()?;
            let agent = self.state.agents.get(&reservation.agent_uuid)?;
            agent
                .node_queue
                .iter()
                .any(|entry| {
                    entry.node_uuid == node.node_uuid
                        && entry.admission_id == reservation.admission_id
                        && entry.expected_attempt == node.attempt
                })
                .then(|| QueueRemovalTx {
                    node_uuid: node.node_uuid.clone(),
                    expected_node_revision: node.revision,
                    agent_uuid: reservation.agent_uuid.clone(),
                    expected_agent_revision: agent.revision,
                    admission_id: reservation.admission_id.clone(),
                    expected_attempt: node.attempt,
                    head_ended: false,
                })
        });
        if let Some(req) = queued {
            self.tx_queue_removal_or_head_ended(req)?;
        }
        Ok(())
    }

    pub(crate) fn validate_verifier_assignments(&self) -> Result<(), RpcError> {
        crate::orchestration::verifier_assignment::validate_assignments(&self.state.verifier_assignments)?;
        for assignment in self.state.verifier_assignments.values() {
            let execution = self.state.runs.get(&assignment.execution_run_id).ok_or_else(|| {
                RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!(
                        "verifier assignment {} references missing execution Run {}",
                        assignment.assignment_key, assignment.execution_run_id
                    ),
                    "stop startup in recovery barrier and inspect core-state.json",
                )
            })?;
            let verify = self.state.runs.get(&assignment.verify_run_id).ok_or_else(|| {
                RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!(
                        "verifier assignment {} references missing verify Run {}",
                        assignment.assignment_key, assignment.verify_run_id
                    ),
                    "stop startup in recovery barrier and inspect core-state.json",
                )
            })?;
            let task_key = |run: &crate::orchestration::run::Run| match run.task.key() {
                crate::orchestration::run::TaskKey::OpenSpec(change, org_id) => {
                    format!("openspec:{change}:id:{org_id}")
                }
                crate::orchestration::run::TaskKey::Direct(task_key) => format!("direct:{task_key}"),
            };
            if task_key(execution) != assignment.task_key || task_key(verify) != assignment.task_key {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("verifier assignment {} does not match its bound run task keys", assignment.assignment_key),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if verify.agent_uuid != assignment.verifier_agent_uuid
                || verify.node_uuid != assignment.verifier_node_uuid
            {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("verifier assignment {} does not match its verify Run identity", assignment.assignment_key),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            let verify_role = crate::orchestration::roles::WorkRole::parse(
                verify.work_role.as_deref().unwrap_or_default(),
            );
            if verify_role.ok() != Some(crate::orchestration::roles::WorkRole::Verifier) {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!(
                        "verifier assignment {} binds verify Run {} whose work role is not verifier",
                        assignment.assignment_key, assignment.verify_run_id
                    ),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            let verify_node = self.state.nodes.get(&assignment.verifier_node_uuid).ok_or_else(|| {
                RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!(
                        "verifier assignment {} references missing verify Node {}",
                        assignment.assignment_key, assignment.verifier_node_uuid
                    ),
                    "stop startup in recovery barrier and inspect core-state.json",
                )
            })?;
            let execution_node = self.state.nodes.get(&execution.node_uuid).ok_or_else(|| {
                RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!(
                        "verifier assignment {} references missing execution Node {}",
                        assignment.assignment_key, execution.node_uuid
                    ),
                    "stop startup in recovery barrier and inspect core-state.json",
                )
            })?;
            if verify_node.node_kind != crate::orchestration::core_sm::NodeKind::Verify
                || verify_node.attempt != verify.attempt
                || execution_node.node_kind == crate::orchestration::core_sm::NodeKind::Verify
                || execution_node.attempt != execution.attempt
            {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!(
                        "verifier assignment {} does not bind current execution and verify Nodes",
                        assignment.assignment_key
                    ),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if execution.work_role.as_deref().is_some_and(|role| {
                crate::orchestration::roles::WorkRole::parse(role).ok()
                    == Some(crate::orchestration::roles::WorkRole::Verifier)
            }) {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!(
                        "verifier assignment {} binds execution Run {} whose work role is verifier",
                        assignment.assignment_key, assignment.execution_run_id
                    ),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
        }
        Ok(())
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
        if matches!(event, NodeEvent::VerificationPassed | NodeEvent::Fail)
            && node.state == NodeState::Verifying
            && self.state.verifier_assignments.values().any(|assignment| {
                assignment.verifier_node_uuid == node.node_uuid
            })
        {
            return Err(RpcError::new(
                crate::orchestration::authority::KIND_SELF_VERIFICATION_DENIED,
                format!(
                    "verify node {} signoff requires the assignment-bound transition",
                    node.node_uuid
                ),
                "record accept or reject through the trusted verifier signoff path",
            ));
        }
        reject_unresolved_decision_cursor(&node, event)?;
        let old_state = node.state;
        let old_attempt = node.attempt;
        let old_wait = node.wait.clone();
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
        effective.node_kind = Some(node.node_kind);
        let transition = transition_node(old_state, event, &effective)?;
        node.state = transition.next_state;
        if transition.increment_attempt {
            node.attempt = node.attempt.saturating_add(1);
            self.advance_run_attempt(&node, old_attempt)?;
        }
        if transition.record_receipt {
            node.deterministic_receipt = effective.deterministic_receipt.clone();
        }
        apply_wait_bookkeeping(&mut node, event, effective.wait_info.as_ref(), transition.clear_wait);
        node.revision = node.revision.saturating_add(1);
        self.record_node_event(&node, event, &effective, old_wait.as_ref(), now_ms)?;
        if node.state.is_terminal() {
            self.state.pending_selective_redos.remove(node_uuid);
        }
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
                self.record_pause(node, event, &wait, now_ms)?;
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

    fn pause_wait(
        node: &NodeRow,
        wait_owner: &WaitOwner,
        detail: &str,
        return_point: &str,
    ) -> Result<crate::orchestration::core_sm::NodeWaitInfo, RpcError> {
        let resume_state = if node.state == NodeState::Waiting {
            node.wait
                .as_ref()
                .ok_or_else(|| recovery_required(format!("node {} is Waiting without a wait record", node.node_uuid)))?
                .resume_state
        } else {
            ResumeState::from_node_state(node.state)?
        };
        Ok(crate::orchestration::core_sm::NodeWaitInfo {
            wait_cause: WaitReason::PausedByHuman,
            wait_detail: detail.to_string(),
            wait_owner: wait_owner.clone(),
            release_event: "signal_ready".into(),
            return_point: return_point.into(),
            resume_state,
            needs_you_id: None,
        })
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
        let ctx = NodeTransitionContext {
            wait_info: Some(Self::pause_wait(&current, wait_owner, detail, "requirements_change")?),
            ..Default::default()
        };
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
        let ctx = NodeTransitionContext {
            wait_info: Some(Self::pause_wait(&current, wait_owner, detail, "human_pause")?),
            ..Default::default()
        };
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
        self.record_scope_confirmation_with_invalidations(confirmation, Vec::new())
    }

    pub fn record_scope_confirmation_with_invalidations(
        &mut self,
        confirmation: ScopeConfirmation,
        invalidated_items: Vec<String>,
    ) -> Result<(), RpcError> {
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
        let invalidated_items = self.normalized_invalidated_items(&confirmation.node_uuid, invalidated_items)?;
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
        if !invalidated_items.is_empty() {
            self.state.scope_invalidations.insert(confirmation.token.clone(), invalidated_items);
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
        authority: &AuthorityStore,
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
        let mut full_invalidation = false;
        let mut partial_invalidations = Vec::new();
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
            self.validate_scope_version_matches(node_uuid, &confirmation.scope_version)?;
            self.validate_acceptance_dependencies(node_uuid)?;
            self.validate_node_authority(node_uuid, authority, now_ms)?;
            let invalidated_items = self.state.scope_invalidations.get(token).cloned().unwrap_or_default();
            let acceptance = self.current_acceptance_items(node_uuid);
            if invalidated_items.iter().any(|item| !acceptance.contains(item)) {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    format!(
                        "scope confirmation {token:?} invalidates items outside node {node_uuid}'s current acceptance set"
                    ),
                    "keep the node paused and request a fresh confirmation matching the current task scope",
                ));
            }
            let invalidated: BTreeSet<&str> = invalidated_items.iter().map(String::as_str).collect();
            full_invalidation =
                !acceptance.is_empty() && acceptance.iter().all(|item| invalidated.contains(item.as_str()));
            if !full_invalidation {
                partial_invalidations = invalidated_items;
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
        } else {
            self.validate_node_authority(node_uuid, authority, now_ms)?;
        }
        if full_invalidation {
            let cancelled =
                self.tx_node_event_at(node_uuid, NodeEvent::Cancel, &NodeTransitionContext::default(), now_ms)?;
            self.state.pending_selective_redos.remove(node_uuid);
            if let Some(token) = consumed_token.as_deref()
                && let Some(entry) = self.state.scope_confirmations.get_mut(token)
            {
                entry.status = ConfirmationStatus::Consumed;
                entry.consumed_ms = Some(now_ms);
            }
            return Ok(cancelled);
        }
        let ctx = NodeTransitionContext { release_condition_revalidated: true, ..Default::default() };
        let resumed = self.tx_node_event_at(node_uuid, NodeEvent::SignalReady, &ctx, now_ms)?;
        let final_node = self.consume_deferred_deterministic_exit(node_uuid, now_ms)?.unwrap_or(resumed);
        if let Some(token) = consumed_token {
            if let Some(entry) = self.state.scope_confirmations.get_mut(&token) {
                entry.status = ConfirmationStatus::Consumed;
                entry.consumed_ms = Some(now_ms);
            }
            if partial_invalidations.is_empty() || final_node.state.is_terminal() {
                self.state.pending_selective_redos.remove(node_uuid);
            } else {
                self.state.pending_selective_redos.insert(node_uuid.to_string(), partial_invalidations);
            }
        }
        Ok(final_node)
    }

    pub fn consume_deferred_deterministic_exit(
        &mut self,
        node_uuid: &str,
        now_ms: u64,
    ) -> Result<Option<NodeRow>, RpcError> {
        let Some(node) = self.state.nodes.get(node_uuid).cloned() else {
            return Ok(None);
        };
        if node.node_kind != crate::orchestration::core_sm::NodeKind::Command
            || !matches!(node.state, NodeState::Ready | NodeState::Active)
            || node.deterministic_receipt.is_some()
        {
            return Ok(None);
        }
        let Some(result) = self.state.deterministic_results.get(node_uuid).cloned() else {
            return Ok(None);
        };
        if !result.ended {
            return Ok(None);
        }
        if node.state == NodeState::Ready && result.outcome != "cancelled" {
            self.tx_node_event_at(
                node_uuid,
                NodeEvent::Activate,
                &NodeTransitionContext {
                    queue_head_matches: true,
                    queue_entry_token_matches: true,
                    agent_ready_or_idle: true,
                    queue_membership_count: 1,
                    ..Default::default()
                },
                now_ms,
            )?;
        }
        let next = match result.outcome.as_str() {
            "succeeded" => {
                if result.exit_code != Some(0) || result.failure_reason.is_some() {
                    return Ok(None);
                }
                let receipt = format!("exit_code=0 duration_ms={}", result.duration_ms.unwrap_or(0));
                self.tx_node_event_at(
                    node_uuid,
                    NodeEvent::DeterministicCompleted,
                    &NodeTransitionContext { deterministic_receipt: Some(receipt), ..Default::default() },
                    now_ms,
                )?
            }
            "cancelled" => {
                self.tx_node_event_at(node_uuid, NodeEvent::Cancel, &NodeTransitionContext::default(), now_ms)?
            }
            _ => self.tx_node_event_at(node_uuid, NodeEvent::Fail, &NodeTransitionContext::default(), now_ms)?,
        };
        Ok(Some(next))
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

    pub fn scope_invalidations_for(&self, token: &str) -> Vec<String> {
        self.state.scope_invalidations.get(token).cloned().unwrap_or_default()
    }

    pub fn invalidated_items_for_node(&self, node_uuid: &str) -> Vec<String> {
        let latest = self
            .state
            .scope_confirmations
            .values()
            .filter(|confirmation| {
                confirmation.node_uuid == node_uuid && confirmation.status == ConfirmationStatus::Consumed
            })
            .max_by_key(|confirmation| confirmation.consumed_ms.unwrap_or(0));
        latest
            .and_then(|confirmation| self.state.scope_invalidations.get(&confirmation.token))
            .cloned()
            .unwrap_or_default()
    }

    fn current_acceptance_items(&self, node_uuid: &str) -> BTreeSet<String> {
        let attempt = self.state.nodes.get(node_uuid).map(|node| node.attempt);
        self.state
            .runs
            .values()
            .filter(|run| run.node_uuid == node_uuid && Some(run.attempt) == attempt)
            .flat_map(|run| run.acceptance.iter().cloned())
            .collect()
    }

    fn all_acceptance_items(&self, node_uuid: &str) -> BTreeSet<String> {
        self.state
            .runs
            .values()
            .filter(|run| run.node_uuid == node_uuid)
            .flat_map(|run| run.acceptance.iter().cloned())
            .collect()
    }

    fn validate_acceptance_dependencies(&self, node_uuid: &str) -> Result<(), RpcError> {
        for edge in self
            .state
            .edges
            .iter()
            .filter(|edge| {
                edge.from_node_uuid == node_uuid
                    && edge.kind == crate::orchestration::core_sm::RuntimeEdgeKind::DependsOn
            })
        {
            let Some(dependency) = self.state.nodes.get(&edge.to_node_uuid) else {
                return Err(RpcError::new(
                    KIND_ACCEPTANCE_DEPENDENCY_MISSING,
                    format!(
                        "node {node_uuid} acceptance dependency {} is missing",
                        edge.to_node_uuid
                    ),
                    "keep the node paused and restore the missing acceptance dependency before resuming",
                ));
            };
            if matches!(dependency.state, NodeState::Failed | NodeState::Cancelled) {
                return Err(RpcError::new(
                    KIND_ACCEPTANCE_DEPENDENCY_MISSING,
                    format!(
                        "node {node_uuid} acceptance dependency {} is {}, so it is no longer satisfiable",
                        dependency.node_uuid,
                        dependency.state.name()
                    ),
                    "keep the node paused and restore a satisfiable acceptance dependency before resuming",
                ));
            }
        }
        Ok(())
    }

    fn validate_scope_version_matches(&self, node_uuid: &str, scope_version: &str) -> Result<(), RpcError> {
        let Some(claim) = self.state.task_write_claims.get(node_uuid) else {
            return Ok(());
        };
        if claim.scope_version.to_string() != scope_version {
            return Err(RpcError::new(
                KIND_SCOPE_VERSION_MISMATCH,
                format!(
                    "scope confirmation version {scope_version:?} does not match node {node_uuid}'s current scope version {}",
                    claim.scope_version
                ),
                "keep the node paused and request a fresh confirmation for the current scope version",
            ));
        }
        Ok(())
    }

    fn validate_node_authority(
        &self,
        node_uuid: &str,
        authority: &AuthorityStore,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        let Some(agent_uuid) = self.node_agent_uuid(node_uuid) else {
            return Ok(());
        };
        let principal = Principal::Agent(agent_uuid.to_string());
        if authority.snapshot_for(&principal, now_ms).active_grant_ids.is_empty() {
            return Err(RpcError::new(
                crate::orchestration::authority::KIND_NEEDS_AUTHORITY,
                format!("node {node_uuid} agent {agent_uuid} has no active authority grant"),
                "keep the node paused and renew the agent's authority grant before resuming",
            ));
        }
        Ok(())
    }

    fn node_agent_uuid(&self, node_uuid: &str) -> Option<&str> {
        let node = self.state.nodes.get(node_uuid)?;
        if let Some(reservation) = &node.queue_reservation {
            return Some(reservation.agent_uuid.as_str());
        }
        if let Some(run) =
            self.state.runs.values().find(|run| run.node_uuid == node_uuid && run.attempt == node.attempt)
        {
            return Some(run.agent_uuid.as_str());
        }
        if let Some(claim) = self.state.task_write_claims.get(node_uuid) {
            return Some(claim.agent_uuid.as_str());
        }
        self.state
            .agents
            .values()
            .find(|agent| agent.node_queue.iter().any(|entry| entry.node_uuid == node_uuid))
            .map(|agent| agent.agent_uuid.as_str())
    }

    fn normalized_invalidated_items(
        &self,
        node_uuid: &str,
        invalidated_items: Vec<String>,
    ) -> Result<Vec<String>, RpcError> {
        let acceptance = self.current_acceptance_items(node_uuid);
        let mut seen = BTreeSet::new();
        for item in invalidated_items {
            if item.trim().is_empty() {
                return Err(RpcError::invalid_params("invalidated acceptance item must not be blank"));
            }
            if !acceptance.contains(&item) {
                return Err(RpcError::invalid_params(format!(
                    "invalidated item {item:?} is not part of node {node_uuid}'s current acceptance set"
                )));
            }
            if !seen.insert(item.clone()) {
                return Err(RpcError::invalid_params(format!(
                    "invalidated acceptance item {item:?} is listed more than once"
                )));
            }
        }
        Ok(seen.into_iter().collect())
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
        for (token, items) in &self.state.scope_invalidations {
            let Some(confirmation) = self.state.scope_confirmations.get(token) else {
                return Err(recovery_required(format!(
                    "scope invalidation set {token} has no matching scope confirmation"
                )));
            };
            let acceptance = self.all_acceptance_items(&confirmation.node_uuid);
            let mut previous: Option<&str> = None;
            for item in items {
                if item.trim().is_empty() {
                    return Err(recovery_required(format!(
                        "scope invalidation set {token} contains a blank acceptance item"
                    )));
                }
                if previous.is_some_and(|prior| prior >= item.as_str()) {
                    return Err(recovery_required(format!("scope invalidation set {token} is not sorted and unique")));
                }
                if !acceptance.contains(item) {
                    return Err(recovery_required(format!(
                        "scope invalidation set {token} references item {item:?} outside node {}'s acceptance set",
                        confirmation.node_uuid
                    )));
                }
                previous = Some(item.as_str());
            }
        }
        self.validate_pending_selective_redos()?;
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
        let mut store = Self { state };
        store.ensure_semantic_handles()?;
        store.validate_node_graph()?;
        store.validate_decision_cursors()?;
        store.validate_needs_you_links()?;
        store.validate_human_attention()?;
        store.validate_runs()?;
        store.validate_verifier_assignments()?;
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
        self.validate_semantic_handles()?;
        self.validate_node_graph()?;
        self.validate_run_settlements()?;
        self.validate_verifier_assignments()?;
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

    pub fn ensure_semantic_handles(&mut self) -> Result<(), RpcError> {
        let stale_runs =
            self.state.run_handles.keys().filter(|id| !self.state.runs.contains_key(*id)).cloned().collect::<Vec<_>>();
        for run_id in stale_runs {
            self.retire_run_handle(&run_id);
        }
        let stale_groups =
            self.state.group_handles.keys().filter(|id| !self.state.groups.contains_key(*id)).cloned().collect::<Vec<_>>();
        for group_uuid in stale_groups {
            self.retire_group_handle(&group_uuid);
        }
        let stale_worktrees = self
            .state
            .worktree_handles
            .keys()
            .filter(|id| !self.state.worktrees.contains_key(*id))
            .cloned()
            .collect::<Vec<_>>();
        for worktree_uuid in stale_worktrees {
            self.retire_worktree_handle(&worktree_uuid);
        }
        for run_id in self.state.runs.keys().cloned().collect::<Vec<_>>() {
            bind_semantic_handle(
                &mut self.state.run_handles,
                &self.state.retired_run_handles,
                "run",
                &run_id,
            )?;
        }
        for group_uuid in self.state.groups.keys().cloned().collect::<Vec<_>>() {
            bind_semantic_handle(
                &mut self.state.group_handles,
                &self.state.retired_group_handles,
                "group",
                &group_uuid,
            )?;
        }
        for worktree_uuid in self.state.worktrees.keys().cloned().collect::<Vec<_>>() {
            bind_semantic_handle(
                &mut self.state.worktree_handles,
                &self.state.retired_worktree_handles,
                "worktree",
                &worktree_uuid,
            )?;
        }
        self.validate_semantic_handles()
    }

    fn validate_semantic_handles(&self) -> Result<(), RpcError> {
        validate_semantic_bindings("run", &self.state.run_handles, &self.state.retired_run_handles)?;
        validate_semantic_bindings("group", &self.state.group_handles, &self.state.retired_group_handles)?;
        validate_semantic_bindings("worktree", &self.state.worktree_handles, &self.state.retired_worktree_handles)?;
        Ok(())
    }

    pub fn run_handle(&self, run_id: &str) -> Option<&str> {
        self.state.run_handles.get(run_id).map(String::as_str)
    }

    pub fn group_handle(&self, group_uuid: &str) -> Option<&str> {
        self.state.group_handles.get(group_uuid).map(String::as_str)
    }

    pub fn worktree_handle(&self, worktree_uuid: &str) -> Option<&str> {
        self.state.worktree_handles.get(worktree_uuid).map(String::as_str)
    }

    pub fn resolve_run_handle(&self, raw: &str, visible: impl Fn(&str) -> bool) -> Result<String, RpcError> {
        resolve_semantic_handle(raw, "run", &self.state.run_handles, visible)
    }

    pub fn resolve_group_handle(&self, raw: &str, visible: impl Fn(&str) -> bool) -> Result<String, RpcError> {
        resolve_semantic_handle(raw, "group", &self.state.group_handles, visible)
    }

    pub fn resolve_worktree_handle(&self, raw: &str, visible: impl Fn(&str) -> bool) -> Result<String, RpcError> {
        resolve_semantic_handle(raw, "worktree", &self.state.worktree_handles, visible)
    }

    pub fn retire_worktree_handle(&mut self, worktree_uuid: &str) {
        if let Some(handle) = self.state.worktree_handles.remove(worktree_uuid) {
            self.state.retired_worktree_handles.insert(handle);
        }
    }

    pub fn retire_run_handle(&mut self, run_id: &str) {
        if let Some(handle) = self.state.run_handles.remove(run_id) {
            self.state.retired_run_handles.insert(handle);
        }
    }

    pub fn retire_group_handle(&mut self, group_uuid: &str) {
        if let Some(handle) = self.state.group_handles.remove(group_uuid) {
            self.state.retired_group_handles.insert(handle);
        }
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
        if !row.handle.is_empty() {
            if row.handle.trim().is_empty() {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    format!("agent {} handle must not be blank", row.agent_uuid),
                    "leave terminal-backed agent handles empty or provide a valid handle",
                ));
            }
            if !self.agent_uuid_by_handle(&row.handle).is_empty() {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    format!("agent handle {} is already in use", row.handle),
                    "allocate a fresh handle instead of reusing an existing one",
                ));
            }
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
        let mut group_handles = self.state.group_handles.clone();
        bind_semantic_handle(
            &mut group_handles,
            &self.state.retired_group_handles,
            "group",
            &row.group_uuid,
        )?;
        self.state.groups.insert(row.group_uuid.clone(), row);
        self.state.group_handles = group_handles;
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

mod human_attention;
mod node_graph;
mod outbox;
pub mod settle;
mod transactions;

pub use human_attention::{ReplacementNodeSpec, SelectiveRedoPlan};
pub use node_graph::{NodeGraphSlice, build_node_graph_slice};

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_decision_tree;
#[cfg(test)]
mod tests_human_attention;
#[cfg(test)]
mod tests_shared_scope;
