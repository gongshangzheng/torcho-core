//! Single-writer CAS store (`core-state.json`, `format_version = 4`), the four
//! named backend transactions, idempotent outbox replay, legacy format refusal,
//! and startup reconciliation for `Node`, `Agent`, and `Group`.

use crate::orchestration::batch::{BatchItemState, BatchRecord, BatchScopeKey, BatchStatus, BatchTaskIdentity};
use crate::orchestration::core_sm::{
    AgentEvent, AgentRow, AgentState, AgentTransitionContext, GroupRow, KIND_INVALID_TRANSITION,
    KIND_RESERVATION_CONFLICT, KIND_STALE_INTENT, NodeEvent, NodeRow, NodeState, NodeTransitionContext, QueueEntry,
    QueueReservation, transition_agent, transition_node, validate_group_creation, validate_parent_tree,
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

pub use handoff::{
    HandoffLaunchObservation, HandoffLaunchRecovery, HandoffLaunchState, HandoffTargetInit, HandoffTargetSpec,
    HandoffTransaction,
};

pub const CORE_STATE_FILE: &str = "core-state.json";
pub const FORMAT_VERSION: u32 = 4;
pub const LEGACY_FILES: [&str; 2] = ["runs.json", "leases.json"];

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
            agents: BTreeMap::new(),
            groups: BTreeMap::new(),
            outbox: BTreeMap::new(),
            worktree_bindings: BTreeMap::new(),
            handoffs: BTreeMap::new(),
            handoff_audit: Vec::new(),
            decision_trees: BTreeMap::new(),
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
                    "back up legacy files and cut over explicitly to core-state.json format_version=4",
                ));
            }
        }
        let path = dir.join(CORE_STATE_FILE);
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Self::empty()),
            Err(e) => return Err(RpcError::internal(format!("cannot read {}: {e}", path.display()))),
        };
        let state: CoreStateFile = serde_json::from_slice(&bytes).map_err(|e| {
            RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!("{} is corrupt or has unsupported fields: {e}", path.display()),
                "stop startup in recovery barrier and inspect core-state.json",
            )
        })?;
        if state.legacy_executions.is_some() {
            return Err(RpcError::new(
                KIND_FORMAT_VERSION_MISMATCH,
                format!("{} carries the removed executions mirror; format_version=4 stores runs", path.display()),
                "do not auto-migrate; back up and provide format_version=4 state",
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
                "do not auto-migrate; back up and provide format_version=4 state",
            ));
        }
        state.batches.check_integrity()?;
        for tree in state.decision_trees.values() {
            tree.validate()?;
        }
        let store = Self { state };
        store.validate_decision_cursors()?;
        store.validate_needs_you_links()?;
        store.validate_runs()?;
        Ok(store)
    }

    pub fn save(&self, dir: &Path) -> Result<(), RpcError> {
        self.state.batches.check_integrity()?;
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
        let current_seq = self
            .state
            .handle_seq
            .get(crate::orchestration::handles::NEEDS_YOU_CATEGORY)
            .copied()
            .unwrap_or(0);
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

    pub fn tx_admission(&mut self, req: AdmissionTx) -> Result<AdmissionReceipt, RpcError> {
        self.validate_decision_cursors()?;
        let worktree = req
            .worktree_uuid
            .as_deref()
            .or_else(|| self.state.agents.get(&req.agent_uuid).and_then(|a| a.worktree_uuid.as_deref()));
        self.check_handoff_barrier(&req.node_uuid, worktree)?;
        let mut node = self.state.nodes.get(&req.node_uuid).ok_or_else(|| not_found("node", &req.node_uuid))?.clone();
        let mut agent =
            self.state.agents.get(&req.agent_uuid).ok_or_else(|| not_found("agent", &req.agent_uuid))?.clone();
        if node.revision != req.expected_node_revision {
            return Err(revision_conflict("node", &node.node_uuid, req.expected_node_revision, node.revision));
        }
        if agent.revision != req.expected_agent_revision {
            return Err(revision_conflict("agent", &agent.agent_uuid, req.expected_agent_revision, agent.revision));
        }
        if node.queue_reservation.is_some() {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                format!("node {} already holds a queue_reservation", node.node_uuid),
                "release the existing reservation before admitting again",
            ));
        }
        let target_wt = req.worktree_uuid.clone().or_else(|| agent.worktree_uuid.clone());
        let holder_ok = match (agent.worktree_uuid.as_deref(), target_wt.as_deref()) {
            (Some(bound), Some(req_wt)) if bound != req_wt => false,
            (_, Some(req_wt)) => match self.state.worktree_bindings.get(req_wt) {
                Some(holder) => holder == &agent.agent_uuid,
                None => true,
            },
            _ => true,
        };
        transition_agent(
            agent.state,
            AgentEvent::EnqueueNode,
            &AgentTransitionContext { worktree_exclusive_holder_matches: holder_ok, ..Default::default() },
        )?;
        let expected_attempt = node.attempt;
        node.queue_reservation =
            Some(QueueReservation { agent_uuid: agent.agent_uuid.clone(), admission_id: req.admission_id.clone() });
        node.revision = node.revision.saturating_add(1);
        agent.node_queue.push(QueueEntry {
            node_uuid: node.node_uuid.clone(),
            admission_id: req.admission_id,
            expected_attempt,
        });
        if let Some(wt) = target_wt {
            agent.worktree_uuid = Some(wt.clone());
            self.state.worktree_bindings.insert(wt, agent.agent_uuid.clone());
        }
        agent.revision = agent.revision.saturating_add(1);
        let receipt =
            AdmissionReceipt { node_revision: node.revision, agent_revision: agent.revision, expected_attempt };
        self.state.nodes.insert(node.node_uuid.clone(), node);
        self.state.agents.insert(agent.agent_uuid.clone(), agent);
        Ok(receipt)
    }

    pub fn tx_dispatch_start(&mut self, req: DispatchStartTx) -> Result<DispatchStartReceipt, RpcError> {
        self.validate_decision_cursors()?;
        self.check_handoff_barrier(&req.node_uuid, None)?;
        let mut node = self.state.nodes.get(&req.node_uuid).ok_or_else(|| not_found("node", &req.node_uuid))?.clone();
        let mut agent =
            self.state.agents.get(&req.agent_uuid).ok_or_else(|| not_found("agent", &req.agent_uuid))?.clone();
        if node.revision != req.expected_node_revision {
            return Err(revision_conflict("node", &node.node_uuid, req.expected_node_revision, node.revision));
        }
        if agent.revision != req.expected_agent_revision {
            return Err(revision_conflict("agent", &agent.agent_uuid, req.expected_agent_revision, agent.revision));
        }
        let membership = agent.node_queue.iter().filter(|e| e.node_uuid == node.node_uuid).count();
        let head_ok = agent.node_queue.first().is_some_and(|e| {
            e.node_uuid == node.node_uuid && e.admission_id == req.admission_id && e.expected_attempt == node.attempt
        });
        let reservation_ok = node
            .queue_reservation
            .as_ref()
            .is_some_and(|r| r.agent_uuid == agent.agent_uuid && r.admission_id == req.admission_id);
        let node_tr = transition_node(
            node.state,
            NodeEvent::Activate,
            &NodeTransitionContext {
                queue_head_matches: head_ok,
                queue_entry_token_matches: head_ok && reservation_ok,
                agent_ready_or_idle: matches!(agent.state, AgentState::Ready | AgentState::Idle),
                queue_membership_count: membership,
                ..Default::default()
            },
        )?;
        let agent_tr = transition_agent(
            agent.state,
            AgentEvent::DispatchStart,
            &AgentTransitionContext { queue_entry_token_matches: head_ok && reservation_ok, ..Default::default() },
        )?;
        let old_attempt = node.attempt;
        node.state = node_tr.next_state;
        if node_tr.increment_attempt {
            node.attempt = node.attempt.saturating_add(1);
            self.advance_run_attempt(&node, old_attempt);
        }
        node.revision = node.revision.saturating_add(1);
        agent.state = agent_tr.next_state;
        if let Some(head) = agent.node_queue.first_mut() {
            head.expected_attempt = node.attempt;
        }
        agent.revision = agent.revision.saturating_add(1);
        let receipt = DispatchStartReceipt {
            node_revision: node.revision,
            agent_revision: agent.revision,
            attempt: node.attempt,
        };
        self.state.nodes.insert(node.node_uuid.clone(), node.clone());
        self.state.agents.insert(agent.agent_uuid.clone(), agent);
        Ok(receipt)
    }

    pub fn tx_batch_launch_intent(
        &mut self,
        scope: &BatchScopeKey,
        node_uuid: &str,
        agent_uuid: Option<&str>,
        attempt: u32,
        reserved_terminal_id: &str,
        now_ms: u64,
    ) -> Result<BatchRecord, RpcError> {
        if reserved_terminal_id.trim().is_empty() {
            return Err(RpcError::invalid_params("reserved_terminal_id must not be blank"));
        }
        let current = self.state.batches.get(scope)?.clone();
        let item = current
            .items
            .iter()
            .find(|item| item.node_uuid.as_deref() == Some(node_uuid))
            .ok_or_else(|| not_found("batch item", node_uuid))?;
        let label = item.task.as_ref().map(BatchTaskIdentity::display_key).unwrap_or_else(|| node_uuid.to_string());
        if item.state != BatchItemState::Pending {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                format!("batch item {label} is not pending"),
                "inspect the batch record before launching",
            ));
        }
        if item.agent_uuid.as_deref() != agent_uuid {
            return Err(RpcError::invalid_params("batch launch agent does not match committed binding"));
        }
        if !self.state.nodes.contains_key(node_uuid) {
            return Err(not_found("node", node_uuid));
        }
        if let Some(agent_uuid) = agent_uuid
            && !matches!(item.target, crate::orchestration::batch::BatchExecutionTarget::Cmd { .. })
        {
            let agent = self.state.agents.get(agent_uuid).ok_or_else(|| not_found("agent", agent_uuid))?;
            if agent.worktree_uuid.as_deref() != item.worktree_uuid.as_deref() {
                return Err(RpcError::new(
                    KIND_RESERVATION_CONFLICT,
                    format!("agent {agent_uuid} worktree binding does not match batch item {label}"),
                    "inspect worktree bindings before launching",
                ));
            }
        }
        let duplicate_address = self
            .state
            .batches
            .records
            .values()
            .flat_map(|record| record.items.iter())
            .any(|other| other.reserved_terminal_id.as_deref() == Some(reserved_terminal_id));
        if duplicate_address {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                format!("reserved terminal {reserved_terminal_id} is already attached to a batch item"),
                "reserve a fresh terminal id",
            ));
        }
        let record = self.state.batches.get_mut(scope)?;
        let target = record
            .items
            .iter_mut()
            .find(|item| item.node_uuid.as_deref() == Some(node_uuid))
            .expect("batch item resolved from immutable record");
        target.reserved_terminal_id = Some(reserved_terminal_id.to_string());
        target.state = BatchItemState::Unknown;
        target.attempt = Some(attempt);
        target.stage = Some("external_start".into());
        target.reason = Some("external start outcome pending reconciliation".into());
        record.recompute_status(now_ms);
        record.status = BatchStatus::InProgress;
        Ok(record.clone())
    }

    pub fn tx_batch_launch_started(
        &mut self,
        scope: &BatchScopeKey,
        node_uuid: &str,
        attempt: u32,
        terminal: &str,
        parent_terminal: Option<&str>,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        let current = self.state.batches.get(scope)?;
        let item = current
            .items
            .iter()
            .find(|item| item.node_uuid.as_deref() == Some(node_uuid))
            .ok_or_else(|| not_found("batch item", node_uuid))?;
        if item.state != BatchItemState::Unknown || item.attempt != Some(attempt) {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("batch item {node_uuid} does not have an outstanding launch for attempt {attempt}"),
                "persist the launch intent before binding its terminal",
            ));
        }
        let Some(run) = self.state.runs.values_mut().find(|run| run.node_uuid == node_uuid && run.attempt == attempt)
        else {
            return Err(not_found("run", &format!("{node_uuid}:{attempt}")));
        };
        if let Some(existing) = run.terminal.as_deref()
            && existing != terminal
        {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                format!(
                    "run for node {node_uuid} attempt {attempt} is already bound to terminal {existing}, not {terminal}"
                ),
                "inspect the launch record before retrying",
            ));
        }
        run.terminal = Some(terminal.to_string());
        if parent_terminal.is_some() {
            run.parent_terminal = parent_terminal.map(str::to_string);
        }
        run.updated_ms = now_ms;
        Ok(())
    }

    pub fn tx_batch_launch_finish(
        &mut self,
        scope: &BatchScopeKey,
        node_uuid: &str,
        outcome: BatchItemState,
        attempt: Option<u32>,
        reason: Option<String>,
        now_ms: u64,
    ) -> Result<BatchRecord, RpcError> {
        if outcome == BatchItemState::Pending {
            return Err(RpcError::invalid_params("batch launch outcome cannot be pending"));
        }
        let current = self.state.batches.get(scope)?.clone();
        let item = current
            .items
            .iter()
            .find(|item| item.node_uuid.as_deref() == Some(node_uuid))
            .cloned()
            .ok_or_else(|| not_found("batch item", node_uuid))?;
        let label = item.task.as_ref().map(BatchTaskIdentity::display_key).unwrap_or_else(|| node_uuid.to_string());
        if outcome != BatchItemState::Unknown && item.state == outcome {
            return Ok(current);
        }
        match outcome {
            BatchItemState::Started | BatchItemState::Unknown if item.state != BatchItemState::Unknown => {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    format!("batch item {label} has no persisted launch intent"),
                    "persist the launch intent before finishing it",
                ));
            }
            BatchItemState::Failed if !matches!(item.state, BatchItemState::Pending | BatchItemState::Unknown) => {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    format!("batch item {label} cannot fail from state {:?}", item.state),
                    "inspect the batch record",
                ));
            }
            _ => {}
        }
        if outcome == BatchItemState::Unknown
            && item.reason.as_deref() == reason.as_deref()
            && current.status != BatchStatus::InProgress
        {
            return Ok(current);
        }
        let reserved = item.reserved_terminal_id.clone();
        if matches!(outcome, BatchItemState::Started | BatchItemState::Unknown)
            && reserved.as_deref().is_none_or(|address| address.trim().is_empty())
        {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("batch item {label} has no reserved terminal address"),
                "persist the launch intent before finishing it",
            ));
        }
        let node_uuid = item.node_uuid.clone().ok_or_else(|| {
            RpcError::new(
                KIND_STALE_INTENT,
                format!("batch item {label} has no node binding"),
                "inspect the batch record",
            )
        })?;
        let agent_uuid = item.agent_uuid.clone();
        if !self.state.nodes.contains_key(&node_uuid) {
            return Err(not_found("node", &node_uuid));
        }
        if let Some(agent_uuid) = agent_uuid.as_deref()
            && !self.state.agents.contains_key(agent_uuid)
        {
            return Err(not_found("agent", agent_uuid));
        }
        let is_command = matches!(item.target, crate::orchestration::batch::BatchExecutionTarget::Cmd { .. });
        match outcome {
            BatchItemState::Started if is_command => {
                let mut node = self.state.nodes.get(&node_uuid).expect("node checked above").clone();
                // A fast command can finish before the launch intent finishes; its
                // observed exit already moved the Node, so activation is skipped.
                if node.state == NodeState::Ready {
                    let transition = transition_node(
                        node.state,
                        crate::orchestration::core_sm::NodeEvent::Activate,
                        &crate::orchestration::core_sm::NodeTransitionContext {
                            queue_head_matches: true,
                            queue_entry_token_matches: true,
                            agent_ready_or_idle: true,
                            queue_membership_count: 1,
                            ..Default::default()
                        },
                    )?;
                    let old_attempt = node.attempt;
                    node.state = transition.next_state;
                    if transition.increment_attempt {
                        node.attempt = node.attempt.saturating_add(1);
                        self.advance_run_attempt(&node, old_attempt);
                    }
                    node.revision = node.revision.saturating_add(1);
                    self.state.nodes.insert(node_uuid.clone(), node.clone());
                    self.state.deterministic_results.insert(
                        node_uuid.to_string(),
                        crate::orchestration::run::DeterministicResult {
                            ended: false,
                            outcome: "running".into(),
                            exit_code: None,
                            duration_ms: None,
                            output_summary: None,
                            failure_reason: None,
                        },
                    );
                }
            }
            BatchItemState::Started => {
                let (Some(agent_uuid), Some(reserved)) = (agent_uuid.as_deref(), reserved) else {
                    return Err(RpcError::new(
                        KIND_STALE_INTENT,
                        format!("batch item {label} has no agent binding"),
                        "inspect the batch record",
                    ));
                };
                let existing = self.state.agents.get(agent_uuid).and_then(|agent| agent.terminal_address.clone());
                if let Some(existing) = existing.as_deref()
                    && existing != reserved.as_str()
                {
                    return Err(RpcError::new(
                        KIND_RESERVATION_CONFLICT,
                        format!("agent {agent_uuid} already references terminal {existing}, not {reserved}"),
                        "inspect agent and terminal bindings",
                    ));
                }
                if existing.is_none() {
                    let agent = self.state.agents.get_mut(agent_uuid).expect("agent checked above");
                    agent.terminal_address = Some(reserved);
                    agent.revision = agent.revision.saturating_add(1);
                }
            }
            BatchItemState::Failed => {
                let worktree_uuid = item.worktree_uuid.clone().or_else(|| item.effective.worktree_uuid.clone());
                if let Some(agent_uuid) = agent_uuid.as_deref()
                    && let Some(worktree) = worktree_uuid.as_deref()
                    && let Some(holder) = self.state.worktree_bindings.get(worktree)
                    && holder != agent_uuid
                {
                    return Err(RpcError::new(
                        KIND_RESERVATION_CONFLICT,
                        format!("worktree {worktree} is held by {holder}, not {agent_uuid}"),
                        "inspect worktree bindings",
                    ));
                }
                match self.state.nodes.get(&node_uuid).expect("node checked above").state {
                    NodeState::Active | NodeState::Ready => {
                        let node = self.state.nodes.get_mut(&node_uuid).expect("node checked above");
                        let mut changed = false;
                        if node.state == NodeState::Active {
                            node.state = NodeState::Ready;
                            changed = true;
                        }
                        if node.queue_reservation.is_some() {
                            node.queue_reservation = None;
                            changed = true;
                        }
                        if changed {
                            node.revision = node.revision.saturating_add(1);
                        }
                        if is_command {
                            let node = self.state.nodes.get_mut(&node_uuid).expect("node checked above");
                            node.state = NodeState::Failed;
                            node.revision = node.revision.saturating_add(1);
                            self.state.deterministic_results.insert(
                                node_uuid.clone(),
                                crate::orchestration::run::DeterministicResult {
                                    ended: true,
                                    outcome: "failed".into(),
                                    exit_code: None,
                                    duration_ms: None,
                                    output_summary: None,
                                    failure_reason: Some(reason.clone().unwrap_or_else(|| "start_failed".into())),
                                },
                            );
                        }
                    }
                    state => {
                        return Err(RpcError::new(
                            KIND_INVALID_TRANSITION,
                            format!("node {node_uuid} is {} and cannot release a failed launch", state.name()),
                            "inspect node state",
                        ));
                    }
                }
                if let Some(agent_uuid) = agent_uuid.as_deref() {
                    let agent = self.state.agents.get_mut(agent_uuid).expect("agent checked above");
                    let mut changed = false;
                    let before = agent.node_queue.len();
                    agent.node_queue.retain(|entry| entry.node_uuid != node_uuid);
                    if agent.node_queue.len() != before {
                        changed = true;
                    }
                    if agent.worktree_uuid.take().is_some() {
                        changed = true;
                    }
                    if agent.state == AgentState::Active {
                        agent.state = AgentState::Idle;
                        changed = true;
                    }
                    if let Some(reserved) = reserved.as_deref()
                        && agent.terminal_address.as_deref() == Some(reserved)
                    {
                        agent.terminal_address = None;
                        changed = true;
                    }
                    if changed {
                        agent.revision = agent.revision.saturating_add(1);
                    }
                    if let Some(worktree) = worktree_uuid.as_deref()
                        && self.state.worktree_bindings.get(worktree).is_some_and(|holder| holder == agent_uuid)
                    {
                        self.state.worktree_bindings.remove(worktree);
                    }
                }
            }
            BatchItemState::Unknown => {}
            BatchItemState::Pending => unreachable!("pending outcome rejected above"),
        }
        let record = self.state.batches.get_mut(scope)?;
        let target = record
            .items
            .iter_mut()
            .find(|item| item.node_uuid.as_deref() == Some(node_uuid.as_str()))
            .expect("batch item resolved from immutable record");
        target.state = outcome;
        if let Some(attempt) = attempt {
            target.attempt = Some(attempt);
        }
        target.stage = Some("external_start".into());
        target.reason = reason;
        record.recompute_status(now_ms);
        Ok(record.clone())
    }

    pub fn tx_queue_removal_or_head_ended(&mut self, req: QueueRemovalTx) -> Result<QueueRemovalReceipt, RpcError> {
        self.validate_decision_cursors()?;
        self.check_handoff_barrier(&req.node_uuid, None)?;
        let mut node = self.state.nodes.get(&req.node_uuid).ok_or_else(|| not_found("node", &req.node_uuid))?.clone();
        let mut agent =
            self.state.agents.get(&req.agent_uuid).ok_or_else(|| not_found("agent", &req.agent_uuid))?.clone();
        if node.revision != req.expected_node_revision {
            return Err(revision_conflict("node", &node.node_uuid, req.expected_node_revision, node.revision));
        }
        if agent.revision != req.expected_agent_revision {
            return Err(revision_conflict("agent", &agent.agent_uuid, req.expected_agent_revision, agent.revision));
        }
        let pos = agent.node_queue.iter().position(|e| {
            e.node_uuid == req.node_uuid
                && e.admission_id == req.admission_id
                && e.expected_attempt == req.expected_attempt
        });
        let Some(index) = pos else {
            return Err(RpcError::new(
                KIND_STALE_INTENT,
                "queue removal token does not match any entry on Agent queue",
                "ignore stale intent without mutating Node or Agent",
            ));
        };
        let reservation_ok = node
            .queue_reservation
            .as_ref()
            .is_some_and(|r| r.agent_uuid == agent.agent_uuid && r.admission_id == req.admission_id);
        if !reservation_ok {
            return Err(RpcError::new(
                KIND_STALE_INTENT,
                "Node queue_reservation does not match queue entry token",
                "ignore stale intent without mutating Node or Agent",
            ));
        }
        let removing_head = index == 0;
        let event = if req.head_ended && removing_head { AgentEvent::HeadEnded } else { AgentEvent::RemoveQueuedNode };
        let agent_tr = transition_agent(
            agent.state,
            event,
            &AgentTransitionContext { queue_entry_token_matches: true, removing_head, ..Default::default() },
        )?;
        agent.node_queue.remove(index);
        agent.state = agent_tr.next_state;
        agent.revision = agent.revision.saturating_add(1);
        node.queue_reservation = None;
        node.revision = node.revision.saturating_add(1);
        let receipt = QueueRemovalReceipt {
            node_revision: node.revision,
            agent_revision: agent.revision,
            agent_state: agent.state,
            removed_head: removing_head,
        };
        self.state.nodes.insert(node.node_uuid.clone(), node);
        self.state.agents.insert(agent.agent_uuid.clone(), agent);
        Ok(receipt)
    }

    pub fn tx_agent_exit(&mut self, req: AgentExitTx) -> Result<AgentExitReceipt, RpcError> {
        self.validate_decision_cursors()?;
        if self.state.handoffs.values().any(|h| h.blocks_reconciliation(&req.agent_uuid)) {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                "handoff holds an agent barrier",
                "finish or recover the handoff",
            ));
        }
        if !matches!(req.event, AgentEvent::Retire | AgentEvent::RuntimeFailed) {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("tx_agent_exit does not accept event {}", req.event.name()),
                "use Retire or RuntimeFailed",
            ));
        }
        let mut agent =
            self.state.agents.get(&req.agent_uuid).ok_or_else(|| not_found("agent", &req.agent_uuid))?.clone();
        if agent.revision != req.expected_agent_revision {
            return Err(revision_conflict("agent", &agent.agent_uuid, req.expected_agent_revision, agent.revision));
        }
        let agent_tr = transition_agent(agent.state, req.event, &AgentTransitionContext::default())?;
        let head = agent.node_queue.first().cloned();
        let mut updated_nodes = Vec::new();
        let mut released_nodes = Vec::new();
        for entry in &agent.node_queue {
            let Some(existing) = self.state.nodes.get(&entry.node_uuid) else { continue };
            if existing
                .queue_reservation
                .as_ref()
                .is_some_and(|r| r.agent_uuid == agent.agent_uuid && r.admission_id == entry.admission_id)
            {
                let mut node = existing.clone();
                node.queue_reservation = None;
                node.revision = node.revision.saturating_add(1);
                released_nodes.push(node.node_uuid.clone());
                updated_nodes.push(node);
            }
        }
        let executor_lost_key = if agent_tr.emit_executor_lost_for_head
            && let Some(h) = head
        {
            let key = format!("executor_lost:{}:{}:{}", h.node_uuid, h.expected_attempt, agent.agent_uuid);
            self.enqueue_intent(
                key.clone(),
                OutboxIntentKind::ExecutorLost { node_uuid: h.node_uuid, expected_attempt: h.expected_attempt },
            );
            Some(key)
        } else {
            None
        };
        let retention_intent_key = if agent_tr.ensure_retention_intent
            && let Some(wt) = agent.worktree_uuid.clone()
        {
            let pair = (agent.agent_uuid.clone(), wt.clone());
            agent.worktree_retention_intent_key = Some(pair.clone());
            let key = format!("worktree_retain:{}:{wt}", agent.agent_uuid);
            self.enqueue_intent(
                key,
                OutboxIntentKind::WorktreeRetain { agent_uuid: agent.agent_uuid.clone(), worktree_uuid: wt },
            );
            Some(pair)
        } else {
            None
        };
        if let Some(wt) = agent.worktree_uuid.as_deref()
            && self.state.worktree_bindings.get(wt).is_some_and(|h| h == &agent.agent_uuid)
        {
            self.state.worktree_bindings.remove(wt);
        }
        agent.node_queue.clear();
        agent.state = agent_tr.next_state;
        agent.revision = agent.revision.saturating_add(1);
        for node in updated_nodes {
            self.state.nodes.insert(node.node_uuid.clone(), node);
        }
        let receipt = AgentExitReceipt {
            agent_revision: agent.revision,
            agent_state: agent.state,
            released_nodes,
            executor_lost_key,
            retention_intent_key,
        };
        self.state.agents.insert(agent.agent_uuid.clone(), agent);
        Ok(receipt)
    }

    pub fn enqueue_intent(&mut self, idempotency_key: String, kind: OutboxIntentKind) -> bool {
        if self.state.outbox.contains_key(&idempotency_key) {
            return false;
        }
        self.state.outbox.insert(
            idempotency_key.clone(),
            OutboxIntent { idempotency_key, kind, status: OutboxStatus::Pending, attempts: 0, last_error: None },
        );
        true
    }

    pub fn apply_pending_outbox(&mut self) -> OutboxReplayReport {
        let keys: Vec<String> = self
            .state
            .outbox
            .iter()
            .filter(|(_, i)| i.status == OutboxStatus::Pending)
            .map(|(k, _)| k.clone())
            .collect();
        let mut report = OutboxReplayReport::default();
        for key in keys {
            let kind = self.state.outbox[&key].kind.clone();
            let outcome = match kind {
                OutboxIntentKind::ExecutorLost { node_uuid, expected_attempt } => {
                    if self.state.handoffs.values().any(|h| {
                        h.record.phase != crate::orchestration::handoff::HandoffPhase::Failed
                            && h.record.request.node_uuid.as_deref() == Some(node_uuid.as_str())
                            && (expected_attempt == h.attempt || expected_attempt.checked_add(1) == Some(h.attempt))
                            && key
                                == format!(
                                    "executor_lost:{node_uuid}:{expected_attempt}:{}",
                                    h.record.request.source_agent_uuid.as_deref().unwrap_or("")
                                )
                    }) {
                        self.mark_intent(&key, OutboxStatus::Stale, Some(KIND_STALE_INTENT.to_string()));
                        report.stale += 1;
                        continue;
                    }
                    let updated = match self.state.nodes.get(&node_uuid).cloned() {
                        Some(mut node) if node.state == NodeState::Active && node.attempt == expected_attempt => {
                            let old_attempt = node.attempt;
                            let tr = transition_node(
                                node.state,
                                NodeEvent::ExecutorLost,
                                &NodeTransitionContext { queue_entry_token_matches: true, ..Default::default() },
                            )
                            .expect("Active + matching token permits ExecutorLost");
                            node.state = tr.next_state;
                            if tr.increment_attempt {
                                node.attempt = node.attempt.saturating_add(1);
                            }
                            node.queue_reservation = None;
                            node.revision = node.revision.saturating_add(1);
                            Some((node, old_attempt))
                        }
                        _ => None,
                    };
                    match updated {
                        Some((node, old_attempt)) => {
                            self.state.nodes.insert(node.node_uuid.clone(), node.clone());
                            self.advance_run_attempt(&node, old_attempt);
                            Ok(OutboxStatus::Applied)
                        }
                        None => Err(KIND_STALE_INTENT.to_string()),
                    }
                }
                OutboxIntentKind::RemoveQueuedNode { agent_uuid, node_uuid, admission_id, expected_attempt } => {
                    let (Some(node_rev), Some(agent_rev)) = (
                        self.state.nodes.get(&node_uuid).map(|n| n.revision),
                        self.state.agents.get(&agent_uuid).map(|a| a.revision),
                    ) else {
                        self.mark_intent(&key, OutboxStatus::Stale, Some(KIND_STALE_INTENT.to_string()));
                        report.stale += 1;
                        continue;
                    };
                    match self.tx_queue_removal_or_head_ended(QueueRemovalTx {
                        node_uuid,
                        expected_node_revision: node_rev,
                        agent_uuid,
                        expected_agent_revision: agent_rev,
                        admission_id,
                        expected_attempt,
                        head_ended: false,
                    }) {
                        Ok(_) => Ok(OutboxStatus::Applied),
                        Err(e) => Err(e.kind),
                    }
                }
                OutboxIntentKind::HeadEnded { agent_uuid, node_uuid, admission_id, expected_attempt } => {
                    let (Some(node_rev), Some(agent_rev)) = (
                        self.state.nodes.get(&node_uuid).map(|n| n.revision),
                        self.state.agents.get(&agent_uuid).map(|a| a.revision),
                    ) else {
                        self.mark_intent(&key, OutboxStatus::Stale, Some(KIND_STALE_INTENT.to_string()));
                        report.stale += 1;
                        continue;
                    };
                    match self.tx_queue_removal_or_head_ended(QueueRemovalTx {
                        node_uuid,
                        expected_node_revision: node_rev,
                        agent_uuid,
                        expected_agent_revision: agent_rev,
                        admission_id,
                        expected_attempt,
                        head_ended: true,
                    }) {
                        Ok(_) => Ok(OutboxStatus::Applied),
                        Err(e) => Err(e.kind),
                    }
                }
                OutboxIntentKind::DeliverMessage { group_uuid, message_id, recipient_agent_uuid, history_ref: _ } => {
                    match self.state.agents.get_mut(&recipient_agent_uuid) {
                        Some(agent) => {
                            let entry = format!("{group_uuid}:{message_id}");
                            if !agent.inbox.contains(&entry) {
                                agent.inbox.push(entry);
                                agent.revision = agent.revision.saturating_add(1);
                            }
                            Ok(OutboxStatus::Applied)
                        }
                        None => Err(KIND_STALE_INTENT.to_string()),
                    }
                }
                OutboxIntentKind::WorktreeRetain { .. } => Ok(OutboxStatus::Applied),
            };
            match outcome {
                Ok(status) => {
                    self.mark_intent(&key, status, None);
                    report.applied += 1;
                }
                Err(reason) => {
                    self.mark_intent(&key, OutboxStatus::Stale, Some(reason));
                    report.stale += 1;
                }
            }
        }
        report
    }

    fn mark_intent(&mut self, key: &str, status: OutboxStatus, last_error: Option<String>) {
        if let Some(intent) = self.state.outbox.get_mut(key) {
            intent.attempts = intent.attempts.saturating_add(1);
            intent.status = status;
            intent.last_error = last_error;
        }
    }

    pub fn reconcile_startup(&mut self, live_agent_uuids: &BTreeSet<String>) -> Result<ReconciliationReport, RpcError> {
        let agents: Vec<AgentRow> = self.state.agents.values().cloned().collect();
        validate_parent_tree(&agents)?;
        for (wt, holder) in &self.state.worktree_bindings {
            if !self.state.agents.contains_key(holder) {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("worktree {wt} references missing holder agent {holder}"),
                    "stop startup reconciliation in recovery barrier and inspect core-state.json",
                ));
            }
        }
        let dead_holders: Vec<(String, u64)> = self
            .state
            .agents
            .values()
            .filter(|a| {
                matches!(a.state, AgentState::Ready | AgentState::Idle | AgentState::Active)
                    && !self.state.handoffs.values().any(|h| h.blocks_reconciliation(&a.agent_uuid))
                    && a.terminal_address.is_some()
                    && !live_agent_uuids.contains(&a.agent_uuid)
            })
            .map(|a| (a.agent_uuid.clone(), a.revision))
            .collect();
        let mut failed_dead_holders = Vec::new();
        for (agent_uuid, revision) in dead_holders {
            self.tx_agent_exit(AgentExitTx {
                agent_uuid: agent_uuid.clone(),
                expected_agent_revision: revision,
                event: AgentEvent::RuntimeFailed,
            })?;
            failed_dead_holders.push(agent_uuid);
        }
        let outbox = self.apply_pending_outbox();
        Ok(ReconciliationReport { failed_dead_holders, outbox })
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_decision_tree;
