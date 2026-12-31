//! Persisted execution metadata attached to `core_sm::NodeState` (8 states),
//! stored inside `core-state.json`'s `runs` table keyed by an independent
//! `run_uuid` with explicit `node_uuid` and `agent_uuid` references.

pub mod authority;
pub mod authority_gate;
pub(crate) mod chain;
pub(crate) mod file;
pub mod gate;
pub mod hooks;
pub mod orphan;
pub mod parking;
pub mod policy;
pub mod provision;
pub mod recover;
#[cfg(test)]
mod table_invariants;
pub mod transition;
pub mod verdict;

pub use crate::orchestration::core_sm::ParkCause;
use crate::orchestration::authority::Principal;
use crate::orchestration::core_sm::{AgentState, NodeEvent, NodeState};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Bounded history kept on each execution record.
pub const HISTORY_LIMIT: usize = 32;

/// Bounded round records kept on a long-lived execution.
pub const ROUNDS_LIMIT: usize = 32;

pub use chain::CHAIN_ACCEPTANCE_MAX;
pub use chain::CHAIN_PROMPT_MAX_BYTES;
pub use chain::CHAIN_STEPS_MAX;
pub use chain::{ChainStep, StepState, TaskChain};

pub fn trim_history(history: &mut Vec<Edge>) {
    if history.len() > HISTORY_LIMIT {
        let excess = history.len() - HISTORY_LIMIT;
        history.drain(..excess);
    }
}

pub fn trim_rounds(rounds: &mut Vec<Round>) {
    if rounds.len() > ROUNDS_LIMIT {
        let excess = rounds.len() - ROUNDS_LIMIT;
        rounds.drain(..excess);
    }
}

pub const KIND_UNREADABLE: &str = "unavailable";
pub const KIND_TERMINAL_BOUND: &str = "terminal_bound";
pub const KIND_ACCEPTANCE_NOT_RECORDED: &str = "acceptance_not_recorded";
pub const KIND_ACCEPTANCE_NOT_PASSED: &str = "acceptance_not_passed";
pub const KIND_ACCEPTANCE_REJECTED: &str = "acceptance_rejected";
pub const KIND_ACCEPTANCE_INTERRUPTED: &str = "acceptance_interrupted";
pub const KIND_ACCEPTANCE_STALE: &str = "acceptance_stale";
pub const KIND_ACCEPTANCE_IN_PROGRESS: &str = "acceptance_in_progress";
pub const KIND_ACCEPTANCE_ALREADY_RECORDED: &str = "acceptance_already_recorded";
pub const KIND_QUEUE_CONFLICT: &str = "queue_conflict";
pub const KIND_RUN_NOT_ACTIVE: &str = "run_not_active";
pub const KIND_NODE_NOT_ACTIVE: &str = "node_not_active";
pub const KIND_AGENT_NOT_ACTIVE: &str = "agent_not_active";
pub const KIND_ALREADY_SETTLED: &str = "already_settled";
pub const KIND_TERMINAL_NOT_LIVE: &str = "terminal_not_live";
pub const KIND_BINDING_MISMATCH: &str = "binding_mismatch";
pub const KIND_WORKSPACE_DIRTY: &str = "workspace_dirty";
pub const KIND_HEAD_CHANGED: &str = "head_changed";
pub const KIND_COMMIT_UNKNOWN: &str = "commit_unknown";
pub const KIND_AUDIT_UNAVAILABLE: &str = "audit_unavailable";

/// Whether an execution in `state` still claims its task key and write domain.
pub fn holds_claim(state: NodeState) -> bool {
    matches!(
        state,
        NodeState::Pending | NodeState::Ready | NodeState::Active | NodeState::Waiting | NodeState::Verifying
    )
}

pub fn is_waiting(state: NodeState) -> bool {
    state == NodeState::Waiting
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReclaimPolicy {
    #[default]
    WhenDone,
    Never,
}

impl ReclaimPolicy {
    pub fn name(&self) -> &'static str {
        match self {
            ReclaimPolicy::WhenDone => "when_done",
            ReclaimPolicy::Never => "never",
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Survival {
    #[default]
    EphemeralParent,
    Independent,
}

impl Survival {
    pub fn name(&self) -> &'static str {
        match self {
            Survival::EphemeralParent => "ephemeral_parent",
            Survival::Independent => "independent",
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Completed,
    Aborted,
    Orphaned,
    Missing,
}

/// Durable result of a deterministic command runtime Node: observed exit
/// fact, duration and bounded redacted output tail; never guessed.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct DeterministicResult {
    pub ended: bool,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub termination_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stdout_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stderr_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stdout_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stderr_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stdout_truncated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stderr_truncated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env_keys: Vec<String>,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskSource {
    #[default]
    #[serde(rename = "openspec")]
    OpenSpec,
    Direct,
}

impl TaskSource {
    pub fn is_openspec(&self) -> bool {
        matches!(self, TaskSource::OpenSpec)
    }

    pub fn name(&self) -> &'static str {
        match self {
            TaskSource::OpenSpec => "openspec",
            TaskSource::Direct => "direct",
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TaskKey {
    OpenSpec(String, String),
    Direct(String),
}

impl TaskKey {
    pub fn source(&self) -> TaskSource {
        match self {
            TaskKey::OpenSpec(..) => TaskSource::OpenSpec,
            TaskKey::Direct(_) => TaskSource::Direct,
        }
    }
}

/// A direct task id: 1 to 128 ASCII bytes, starting alphanumeric, then
/// alphanumerics, dots, underscores, or hyphens.
pub fn valid_direct_task_id(task_id: &str) -> bool {
    let bytes = task_id.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && bytes[0].is_ascii_alphanumeric()
        && bytes.iter().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct TaskRef {
    pub change: String,
    pub leaf: String,
    pub source: TaskSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
}

impl TaskRef {
    pub fn openspec(change: &str, leaf: &str) -> TaskRef {
        TaskRef { change: change.into(), leaf: leaf.into(), source: TaskSource::OpenSpec, title: None }
    }

    pub fn direct(task_id: &str, title: Option<String>) -> TaskRef {
        TaskRef { change: String::new(), leaf: task_id.into(), source: TaskSource::Direct, title }
    }

    pub fn key(&self) -> TaskKey {
        match self.source {
            TaskSource::OpenSpec => TaskKey::OpenSpec(self.change.clone(), self.leaf.clone()),
            TaskSource::Direct => TaskKey::Direct(self.leaf.clone()),
        }
    }

    pub fn is_direct(&self) -> bool {
        matches!(self.source, TaskSource::Direct)
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ClaimScope {
    Proven,
    Unscoped,
    WholeRepository,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ClaimSnapshot {
    pub scope: ClaimScope,
    pub files: Vec<String>,
    pub resources: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub position: Option<String>,
}

impl ClaimSnapshot {
    pub fn whole_repository(files: Vec<String>, resources: Vec<String>) -> ClaimSnapshot {
        ClaimSnapshot { scope: ClaimScope::WholeRepository, files, resources, position: None }
    }

    pub fn validate(&self) -> Result<(), String> {
        match self.scope {
            ClaimScope::Proven => {
                if self.files.is_empty() {
                    return Err("a proven claim needs at least one file pattern".into());
                }
                for file in &self.files {
                    if crate::orchestration::graph::Pattern::parse(file).is_none() {
                        return Err(format!("file pattern {file:?} cannot be proven inside the repository"));
                    }
                }
            }
            ClaimScope::Unscoped => {
                if !self.files.is_empty() {
                    return Err("an unscoped claim carries no file patterns".into());
                }
            }
            ClaimScope::WholeRepository => {
                if !self.files.is_empty() {
                    return Err("a whole_repository claim carries no file patterns".into());
                }
            }
        }
        for token in &self.resources {
            if token.trim().is_empty() || token.contains('\0') {
                return Err(format!("resource token {token:?} is blank or contains NUL"));
            }
        }
        Ok(())
    }

    pub fn from_graph(claim: &crate::orchestration::graph::Claim) -> ClaimSnapshot {
        ClaimSnapshot {
            scope: match claim.scope {
                crate::orchestration::graph::Scope::Proven => ClaimScope::Proven,
                crate::orchestration::graph::Scope::Unscoped => ClaimScope::Unscoped,
                crate::orchestration::graph::Scope::WholeRepository => ClaimScope::WholeRepository,
            },
            files: claim.patterns.clone(),
            resources: claim.resources.clone(),
            position: Some(claim.position.clone()),
        }
    }

    pub fn to_graph_claim(&self, leaf: &str) -> crate::orchestration::graph::Claim {
        crate::orchestration::graph::Claim {
            leaf: leaf.to_string(),
            position: self.position.clone().unwrap_or_else(|| leaf.to_string()),
            scope: match self.scope {
                ClaimScope::Proven => crate::orchestration::graph::Scope::Proven,
                ClaimScope::Unscoped => crate::orchestration::graph::Scope::Unscoped,
                ClaimScope::WholeRepository => crate::orchestration::graph::Scope::WholeRepository,
            },
            patterns: self.files.clone(),
            resources: self.resources.clone(),
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct HandoverClaimChange {
    pub workspace_id: String,
    pub predecessor_run_id: String,
    pub predecessor_attempt: u32,
    pub recorded_ms: u64,
    pub claim: ClaimSnapshot,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct Evidence {
    pub recorded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recorded_ms: Option<u64>,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReportStatus {
    #[default]
    Unknown,
    Preserved,
    AbsentConfirmed,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct VerifyRecord {
    pub commit: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entered_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notified_ms: Option<u64>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct Report {
    pub status: ReportStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation_basis: Option<String>,
    pub attempt: u32,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct LastExit {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_ms: Option<u64>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Edge {
    pub event: NodeEvent,
    pub from: Option<NodeState>,
    pub to: NodeState,
    #[serde(default, skip_serializing_if = "is_false")]
    pub skip: bool,
    pub ms: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub note: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub basis: String,
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq)]
pub struct Handover {
    /// "orphaned" or "parent_exited_unreaped".
    pub reason: String,
    pub recorded_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_by_run_id: Option<String>,
}

fn require_non_blank(field: &str, value: &str) -> Result<(), String> {
    if value.trim().is_empty() {
        return Err(format!("{field} must not be blank"));
    }
    Ok(())
}

pub fn acceptance_command_digest(command: &str) -> String {
    crate::orchestration::identity::hex_digest(command.as_bytes())
}

pub fn acceptance_commands_digest(commands: &[String]) -> String {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&(commands.len() as u64).to_le_bytes());
    for command in commands {
        bytes.extend_from_slice(&(command.len() as u64).to_le_bytes());
        bytes.extend_from_slice(command.as_bytes());
    }
    crate::orchestration::identity::hex_digest(&bytes)
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AcceptancePhase {
    Accepting,
    Passed,
    Rejected,
    Interrupted,
}

impl AcceptancePhase {
    pub fn is_terminal(self) -> bool {
        self != AcceptancePhase::Accepting
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CredentialKind {
    CoordinatorToken,
    RunCapability,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct VerifierIdentity {
    pub principal: Principal,
    pub credential_kind: CredentialKind,
    pub grant_id: String,
    pub identity_digest: String,
}

pub fn verifier_identity_digest(principal: &Principal, credential_kind: CredentialKind, grant_id: &str) -> String {
    let input = (principal, credential_kind, grant_id);
    let bytes = serde_json::to_vec(&input).expect("verifier identity serializes");
    crate::orchestration::identity::hex_digest(&bytes)
}

pub fn session_digest(session: Option<&crate::orchestration::role_adapters::SessionRef>) -> String {
    match session {
        Some(session) => {
            crate::orchestration::identity::hex_digest(&serde_json::to_vec(session).expect("session serializes"))
        }
        None => crate::orchestration::identity::hex_digest(b"session:none"),
    }
}

pub struct BindingSnapshot<'a> {
    pub terminal_address: &'a str,
    pub pid: u32,
    pub program_started_ms: u64,
    pub created_ms: u64,
    pub workspace_id: &'a str,
    pub workspace_generation: u64,
    pub lease_holder: &'a str,
    pub session_digest: &'a str,
}

pub fn binding_snapshot_digest(snapshot: &BindingSnapshot<'_>) -> String {
    let input = (
        snapshot.terminal_address,
        snapshot.pid,
        snapshot.program_started_ms,
        snapshot.created_ms,
        snapshot.workspace_id,
        snapshot.workspace_generation,
        snapshot.lease_holder,
        snapshot.session_digest,
    );
    let bytes = serde_json::to_vec(&input).expect("binding snapshot serializes");
    crate::orchestration::identity::hex_digest(&bytes)
}

pub fn acceptance_id_for(
    run_uuid: &str,
    attempt: u32,
    commands_digest: &str,
    binding_snapshot_digest: &str,
    verifier_identity_digest: &str,
) -> String {
    let input = (run_uuid, attempt, commands_digest, binding_snapshot_digest, verifier_identity_digest);
    let bytes = serde_json::to_vec(&input).expect("acceptance identity serializes");
    crate::orchestration::identity::hex_digest(&bytes)
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct AcceptanceOutcomeRecord {
    pub command_index: u32,
    pub command_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub timed_out: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<i32>,
    #[serde(default)]
    pub could_not_run: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct AttemptAcceptance {
    pub acceptance_id: String,
    pub run_uuid: String,
    pub attempt: u32,
    pub node_uuid: String,
    pub verifier: VerifierIdentity,
    pub phase: AcceptancePhase,
    pub commands_digest: String,
    pub command_count: u32,
    #[serde(default)]
    pub outcomes: Vec<AcceptanceOutcomeRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_before: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head_after: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clean_before: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clean_after: Option<bool>,
    pub binding_snapshot_digest: String,
    pub started_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_ms: Option<u64>,
}

impl AttemptAcceptance {
    pub fn same_identity(&self, other: &Self) -> bool {
        self.acceptance_id == other.acceptance_id
            && self.run_uuid == other.run_uuid
            && self.attempt == other.attempt
            && self.node_uuid == other.node_uuid
            && self.verifier == other.verifier
            && self.commands_digest == other.commands_digest
            && self.command_count == other.command_count
            && self.binding_snapshot_digest == other.binding_snapshot_digest
            && self.started_ms == other.started_ms
    }

    pub fn digest(&self) -> String {
        let bytes = serde_json::to_vec(self).expect("attempt acceptance serializes");
        crate::orchestration::identity::hex_digest(&bytes)
    }

    pub fn validate(&self) -> Result<(), String> {
        for (field, value) in [
            ("acceptance_id", self.acceptance_id.as_str()),
            ("run_uuid", self.run_uuid.as_str()),
            ("node_uuid", self.node_uuid.as_str()),
            ("commands_digest", self.commands_digest.as_str()),
            ("binding_snapshot_digest", self.binding_snapshot_digest.as_str()),
            ("verifier.grant_id", self.verifier.grant_id.as_str()),
            ("verifier.identity_digest", self.verifier.identity_digest.as_str()),
        ] {
            require_non_blank(field, value)?;
        }
        self.verifier.principal.validate().map_err(|error| error.message)?;
        match (self.verifier.credential_kind, &self.verifier.principal) {
            (CredentialKind::CoordinatorToken, Principal::Human(id)) if id == "coordinator" => {}
            (CredentialKind::RunCapability, Principal::Agent(id)) if !id.trim().is_empty() => {}
            _ => return Err("verifier identity does not match credential_kind".into()),
        }
        if let Some(head) = self.head_before.as_deref() {
            require_non_blank("head_before", head)?;
        }
        if let Some(head) = self.head_after.as_deref() {
            require_non_blank("head_after", head)?;
        }
        if let Some(finished) = self.finished_ms
            && finished < self.started_ms
        {
            return Err("finished_ms precedes started_ms".into());
        }
        let mut seen = BTreeSet::new();
        for outcome in &self.outcomes {
            if outcome.command_index >= self.command_count {
                return Err("outcome command_index exceeds command_count".into());
            }
            if !seen.insert(outcome.command_index) {
                return Err("outcomes contain duplicate command_index".into());
            }
            require_non_blank("outcome.command_digest", &outcome.command_digest)?;
            if outcome.could_not_run && (outcome.exit_code.is_some() || outcome.signal.is_some() || outcome.timed_out)
            {
                return Err("a command that could not run cannot carry exit, signal, or timeout facts".into());
            }
            if outcome.timed_out && outcome.exit_code.is_some() {
                return Err("a timed-out command cannot carry an exit code".into());
            }
        }
        match self.phase {
            AcceptancePhase::Accepting => {
                if self.command_count == 0 {
                    return Err("accepting requires at least one command".into());
                }
                if !self.outcomes.is_empty()
                    || self.failure_code.is_some()
                    || self.finished_ms.is_some()
                    || self.head_before.is_some()
                    || self.head_after.is_some()
                    || self.clean_before.is_some()
                    || self.clean_after.is_some()
                {
                    return Err("accepting cannot carry terminal acceptance facts".into());
                }
            }
            AcceptancePhase::Passed => {
                if self.command_count == 0 {
                    return Err("passed requires at least one command".into());
                }
                if self.outcomes.len() != self.command_count as usize {
                    return Err("passed requires one outcome per command".into());
                }
                if self.failure_code.is_some() || self.finished_ms.is_none() {
                    return Err("passed requires finished_ms and no failure_code".into());
                }
                let Some(head_before) = self.head_before.as_deref() else {
                    return Err("passed requires head_before and head_after".into());
                };
                let Some(head_after) = self.head_after.as_deref() else {
                    return Err("passed requires head_before and head_after".into());
                };
                if head_before != head_after {
                    return Err("passed requires unchanged HEAD".into());
                }
                if self.clean_before != Some(true) || self.clean_after != Some(true) {
                    return Err("passed requires a clean worktree before and after".into());
                }
                if self.outcomes.iter().any(|outcome| {
                    outcome.exit_code != Some(0)
                        || outcome.timed_out
                        || outcome.signal.is_some()
                        || outcome.could_not_run
                }) {
                    return Err("passed requires every command outcome to exit zero".into());
                }
            }
            AcceptancePhase::Rejected => {
                if self.failure_code.as_deref().is_none_or(|code| code.trim().is_empty()) {
                    return Err("rejected requires failure_code".into());
                }
                if self.finished_ms.is_none() {
                    return Err("rejected requires finished_ms".into());
                }
            }
            AcceptancePhase::Interrupted => {
                if self.failure_code.as_deref() != Some("interrupted") {
                    return Err("interrupted requires failure_code interrupted".into());
                }
                if self.finished_ms.is_none() {
                    return Err("interrupted requires finished_ms".into());
                }
            }
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntityRevisions {
    pub run: u64,
    pub node: u64,
    pub agent: u64,
}

pub fn settlement_id_for(
    run_uuid: &str,
    attempt: u32,
    acceptance_id: &str,
    before: &EntityRevisions,
    terminal_address: &str,
    workspace_generation: u64,
) -> String {
    let input = (run_uuid, attempt, acceptance_id, before, terminal_address, workspace_generation);
    let bytes = serde_json::to_vec(&input).expect("settlement identity serializes");
    crate::orchestration::identity::hex_digest(&bytes)
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct SettlementRecord {
    pub settlement_id: String,
    pub run_uuid: String,
    pub attempt: u32,
    pub node_uuid: String,
    pub agent_uuid: String,
    pub acceptance_id: String,
    pub acceptance_record_digest: String,
    pub before: EntityRevisions,
    pub after: EntityRevisions,
    pub node_before: NodeState,
    pub node_after: NodeState,
    pub agent_before: AgentState,
    pub agent_after: AgentState,
    pub terminal_address: String,
    pub workspace_id: String,
    pub workspace_generation: u64,
    pub session_digest: String,
    pub binding_snapshot_digest: String,
    pub settled_ms: u64,
}

impl SettlementRecord {
    pub fn compute_id(&self) -> String {
        settlement_id_for(
            &self.run_uuid,
            self.attempt,
            &self.acceptance_id,
            &self.before,
            &self.terminal_address,
            self.workspace_generation,
        )
    }

    pub fn validate(&self) -> Result<(), String> {
        for (field, value) in [
            ("settlement_id", self.settlement_id.as_str()),
            ("run_uuid", self.run_uuid.as_str()),
            ("node_uuid", self.node_uuid.as_str()),
            ("agent_uuid", self.agent_uuid.as_str()),
            ("acceptance_id", self.acceptance_id.as_str()),
            ("acceptance_record_digest", self.acceptance_record_digest.as_str()),
            ("terminal_address", self.terminal_address.as_str()),
            ("workspace_id", self.workspace_id.as_str()),
            ("session_digest", self.session_digest.as_str()),
            ("binding_snapshot_digest", self.binding_snapshot_digest.as_str()),
        ] {
            require_non_blank(field, value)?;
        }
        if self.node_before != NodeState::Active || self.node_after != NodeState::Completed {
            return Err("settlement node transition must be active -> completed".into());
        }
        if self.agent_before != AgentState::Active || self.agent_after != AgentState::Idle {
            return Err("settlement agent transition must be active -> idle".into());
        }
        let run_after = self.before.run.checked_add(1).ok_or_else(|| "settlement run revision overflow".to_string())?;
        let node_after =
            self.before.node.checked_add(1).ok_or_else(|| "settlement node revision overflow".to_string())?;
        let agent_after =
            self.before.agent.checked_add(1).ok_or_else(|| "settlement agent revision overflow".to_string())?;
        if self.after.run != run_after || self.after.node != node_after || self.after.agent != agent_after {
            return Err("settlement revisions must each advance by exactly one".into());
        }
        if self.settlement_id != self.compute_id() {
            return Err("settlement_id does not match the deterministic settlement identity".into());
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Run {
    #[serde(rename = "run_uuid", alias = "run_id")]
    pub run_id: String,
    pub node_uuid: String,
    pub agent_uuid: String,
    pub attempt: u32,
    #[serde(default)]
    pub revision: u64,
    pub reclaim_policy: ReclaimPolicy,
    pub survival: Survival,
    pub role: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_role: Option<String>,
    pub task: TaskRef,
    pub acceptance: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acceptance_record: Option<AttemptAcceptance>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub retained_attempts: Vec<AttemptAcceptance>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settlement: Option<SettlementRecord>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<ClaimSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handover_claim_change: Option<HandoverClaimChange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_pid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_started_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_terminal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_exited_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handover: Option<Handover>,
    pub evidence: Evidence,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify: Option<VerifyRecord>,
    pub report: Report,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rounds: Vec<Round>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain: Option<TaskChain>,
    pub last_exit: LastExit,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_evidence: Option<crate::orchestration::core_sm::StopEvidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<Outcome>,
    pub created_ms: u64,
    pub updated_ms: u64,
    pub history: Vec<Edge>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Round {
    pub round: u64,
    pub state: String,
    pub ended_ms: u64,
    pub final_text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_ms: Option<u64>,
}

pub fn make_handover(
    record: &Run,
    workspaces: &crate::orchestration::workspace::Table,
    reason: &str,
    now_ms: u64,
) -> Handover {
    let ws = record.workspace_id.as_deref().and_then(|id| workspaces.workspaces.get(id));
    Handover {
        reason: reason.to_string(),
        recorded_ms: now_ms,
        workspace_path: ws.map(|w| w.path.clone()),
        branch: ws.map(|w| w.branch.clone()),
        superseded_by_run_id: None,
    }
}

pub fn is_pending_handover(
    record: &Run,
    state: NodeState,
    workspaces: &crate::orchestration::workspace::Table,
) -> bool {
    if record.handover.as_ref().is_some_and(|h| h.superseded_by_run_id.is_some()) {
        return false;
    }
    if !record.workspace_id.as_deref().is_some_and(|id| workspaces.workspaces.contains_key(id)) {
        return false;
    }
    (state == NodeState::Cancelled && record.outcome == Some(Outcome::Orphaned))
        || (state == NodeState::Verifying && record.parent_exited_ms.is_some())
}

impl Run {
    pub fn is_long_lived(&self) -> bool {
        self.reclaim_policy == ReclaimPolicy::Never
    }

    pub fn record_round(&mut self, round: Round) -> bool {
        if self.rounds.iter().any(|r| r.round == round.round) {
            return false;
        }
        self.rounds.push(round);
        trim_rounds(&mut self.rounds);
        true
    }

    pub fn last_edge_was_a_skip(&self) -> bool {
        self.history.last().is_some_and(|edge| edge.skip)
    }

    pub fn validate_settlement_state(&self) -> Result<(), String> {
        if self.settlement.is_some() && self.acceptance_record.is_none() {
            return Err("settlement requires a passed acceptance record".into());
        }
        for old in &self.retained_attempts {
            old.validate()?;
            if old.attempt >= self.attempt || old.run_uuid != self.run_id || old.node_uuid != self.node_uuid {
                return Err("retained acceptance does not precede the current Run attempt".into());
            }
            if self.retained_attempts.iter().filter(|other| other.attempt == old.attempt).count() > 1 {
                return Err("retained acceptance contains duplicate attempts".into());
            }
        }
        if let Some(acceptance) = &self.acceptance_record {
            if acceptance.run_uuid != self.run_id
                || acceptance.attempt != self.attempt
                || acceptance.node_uuid != self.node_uuid
            {
                return Err("acceptance record identity does not match the Run".into());
            }
            if acceptance.command_count as usize != self.acceptance.len() {
                return Err("acceptance record command_count does not match the Run acceptance set".into());
            }
            if acceptance.commands_digest != acceptance_commands_digest(&self.acceptance) {
                return Err("acceptance record commands_digest does not match the Run acceptance set".into());
            }
            acceptance.validate()?;
            for outcome in &acceptance.outcomes {
                let Some(command) = self.acceptance.get(outcome.command_index as usize) else {
                    return Err("acceptance outcome command_index is outside the Run acceptance set".into());
                };
                if outcome.command_digest != acceptance_command_digest(command) {
                    return Err("acceptance outcome command_digest does not match the Run command".into());
                }
            }
            if let Some(retained) = self.retained_attempts.last()
                && retained.attempt >= acceptance.attempt
            {
                return Err("retained acceptance must precede the current acceptance attempt".into());
            }
        }
        if let Some(settlement) = &self.settlement {
            settlement.validate()?;
            let Some(acceptance) = &self.acceptance_record else {
                return Err("settlement requires a passed acceptance record".into());
            };
            if acceptance.phase != AcceptancePhase::Passed {
                return Err("settlement requires a passed acceptance record".into());
            }
            if settlement.run_uuid != self.run_id
                || settlement.attempt != self.attempt
                || settlement.node_uuid != self.node_uuid
                || settlement.agent_uuid != self.agent_uuid
            {
                return Err("settlement record identity does not match the Run".into());
            }
            if settlement.acceptance_id != acceptance.acceptance_id {
                return Err("settlement acceptance_id does not match the acceptance record".into());
            }
            if settlement.acceptance_record_digest != acceptance.digest() {
                return Err("settlement acceptance_record_digest does not match the acceptance record".into());
            }
            if settlement.binding_snapshot_digest != acceptance.binding_snapshot_digest {
                return Err("settlement binding digest does not match the acceptance record".into());
            }
            if settlement.after.run != self.revision {
                return Err("settled Run revision does not match settlement after.run".into());
            }
            if self.terminal.as_deref() != Some(settlement.terminal_address.as_str()) {
                return Err("settlement terminal_address does not match the Run terminal".into());
            }
            if self.workspace_id.as_deref() != Some(settlement.workspace_id.as_str()) {
                return Err("settlement workspace_id does not match the Run workspace".into());
            }
            if self.outcome != Some(Outcome::Completed) {
                return Err("settled Run must record the completed outcome".into());
            }
        }
        Ok(())
    }
}

/// In-memory execution table synchronized directly into `core-state.json` via `CoreStore`.
#[cfg(test)]
pub(crate) fn with_lock<T>(f: impl FnOnce() -> T) -> T {
    crate::runtime::take_state_lock_depth_for_tests();
    let out = f();
    crate::runtime::release_state_lock_depth_for_tests();
    out
}

#[cfg(test)]
pub(crate) fn sample_record(_state: NodeState) -> Run {
    Run {
        run_id: "0123456789abcdef01234567".into(),
        node_uuid: "node-0123456789abcdef01234567".into(),
        agent_uuid: "agent-0123456789abcdef01234567".into(),
        attempt: 1,
        revision: 0,
        reclaim_policy: ReclaimPolicy::WhenDone,
        survival: Survival::EphemeralParent,
        role: "worker".into(),
        work_role: Some("executor".into()),
        task: TaskRef::openspec("torcho-core-state-machine-impl", "82d75a14"),
        acceptance: Vec::new(),
        acceptance_record: None,
        retained_attempts: Vec::new(),
        settlement: None,
        machine: None,
        terminal: Some("t7".into()),
        workspace_id: Some("0123456789abcdef01234568".into()),
        repo_id: None,
        claim: Some(ClaimSnapshot::whole_repository(Vec::new(), Vec::new())),
        handover_claim_change: None,
        capability_digest: None,
        capability_generation: None,
        bound_pid: None,
        bound_started_ms: None,
        parent_terminal: None,
        parent_exited_ms: None,
        handover: None,
        evidence: Evidence::default(),
        verify: None,
        report: Report::default(),
        last_exit: LastExit::default(),
        stop_evidence: None,
        outcome: None,
        rounds: Vec::new(),
        chain: None,
        created_ms: 1000,
        updated_ms: 1000,
        history: Vec::new(),
    }
}

#[cfg(test)]
pub(crate) fn test_add_run(store: &mut crate::orchestration::core_store::CoreStore, run: Run, state: NodeState) {
    test_install_run(store, run, state, true);
}

#[cfg(test)]
pub(crate) fn test_seed_run_unchecked(
    store: &mut crate::orchestration::core_store::CoreStore,
    run: Run,
    state: NodeState,
) {
    test_install_run(store, run, state, false);
}

#[cfg(test)]
fn test_install_run(
    store: &mut crate::orchestration::core_store::CoreStore,
    run: Run,
    state: NodeState,
    checked: bool,
) {
    let wait = (state == NodeState::Waiting).then(|| crate::orchestration::core_sm::NodeWaitInfo {
        wait_cause: crate::orchestration::types::WaitReason::NeedsAuthority,
        wait_detail: "test".into(),
        wait_owner: crate::orchestration::types::WaitOwner::Human("owner".into()),
        release_event: "signal_ready".into(),
        return_point: "test".into(),
        resume_state: crate::orchestration::core_sm::ResumeState::Active,
        needs_you_id: None,
    });
    let park = (state == NodeState::Waiting).then_some(ParkCause::Other);
    if store.state().nodes.contains_key(&run.node_uuid) {
        if let Some(node) = store.state_mut().nodes.get_mut(&run.node_uuid) {
            node.state = state;
            node.wait = wait;
            node.park_cause = park;
        }
    } else {
        store
            .insert_node(crate::orchestration::core_sm::NodeRow {
                node_uuid: run.node_uuid.clone(),
                handle: run.node_uuid.clone(),
                node_kind: crate::orchestration::core_sm::NodeKind::Task,
                title: "test node".into(),
                summary: "test node summary".into(),
                revision: 0,
                state,
                attempt: run.attempt,
                queue_reservation: None,
                wait,
                park_cause: park,
                code_writers: Default::default(),
                deterministic_receipt: None,
                decision_cursor: None,
            })
            .unwrap();
    }
    if !store.state().agents.contains_key(&run.agent_uuid) {
        store
            .insert_agent(crate::orchestration::core_sm::AgentRow {
                agent_uuid: run.agent_uuid.clone(),
                handle: run.agent_uuid.clone(),
                display_name: "agent".into(),
                revision: 0,
                state: crate::orchestration::core_sm::AgentState::Ready,
                parent_agent_uuid: None,
                worktree_uuid: None,
                node_queue: Vec::new(),
                inbox: Vec::new(),
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: crate::orchestration::sandbox::EnforcementState::Disabled,
                window_mode: crate::orchestration::core_sm::AgentWindowMode::Visible,
                terminal_address: None,
                session: None,
            })
            .unwrap();
    }
    if checked {
        store.put_run(run).unwrap();
    } else {
        store.state_mut().runs.insert(run.run_id.clone(), run);
        store.ensure_semantic_handles().unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::core_store::CoreStore;
    use serde_json::Value;

    fn core_with(record: Run, state: NodeState) -> CoreStore {
        let mut store = CoreStore::empty();
        add_node_agent(&mut store, &record, state);
        store.put_run(record).unwrap();
        store
    }

    fn add_node_agent(store: &mut CoreStore, record: &Run, state: NodeState) {
        store
            .insert_node(crate::orchestration::core_sm::NodeRow {
                node_uuid: record.node_uuid.clone(),
                handle: record.node_uuid.clone(),
                node_kind: crate::orchestration::core_sm::NodeKind::Task,
                title: "test node".into(),
                summary: "test node summary".into(),
                revision: 0,
                state,
                attempt: record.attempt,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: Default::default(),
                deterministic_receipt: None,
                decision_cursor: None,
            })
            .unwrap();
        store
            .insert_agent(crate::orchestration::core_sm::AgentRow {
                agent_uuid: record.agent_uuid.clone(),
                handle: record.agent_uuid.clone(),
                display_name: "agent".into(),
                revision: 0,
                state: crate::orchestration::core_sm::AgentState::Ready,
                parent_agent_uuid: None,
                worktree_uuid: None,
                node_queue: Vec::new(),
                inbox: Vec::new(),
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: crate::orchestration::sandbox::EnforcementState::Disabled,
                window_mode: crate::orchestration::core_sm::AgentWindowMode::Visible,
                terminal_address: None,
                session: None,
            })
            .unwrap();
    }

    fn scratch_dir() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("hc-core-exec-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch");
        dir
    }

    #[test]
    fn restart_reloads_execution_from_core_state_json() {
        let dir = scratch_dir();
        let mut record = sample_record(NodeState::Verifying);
        record.history.push(Edge {
            event: NodeEvent::NormalTurnEnd,
            from: Some(NodeState::Active),
            to: NodeState::Verifying,
            skip: false,
            ms: 2000,
            note: String::new(),
            basis: String::new(),
        });
        record.updated_ms = 2000;
        let mut store = core_with(record.clone(), NodeState::Verifying);
        let stored = store.put_run(record).expect("stored");
        store.save(&dir).expect("save core-state.json");

        let reloaded = CoreStore::load(&dir).expect("reload");
        let again = reloaded.get("0123456789abcdef01234567", 1).expect("execution reloads");
        assert_eq!(again, &stored);
        assert_eq!(reloaded.run_state(again), NodeState::Verifying);
        assert_eq!(again.history.last().expect("edge").event, NodeEvent::NormalTurnEnd);
        assert!(!dir.join("runs.json").exists());
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn corrupt_core_state_is_refused() {
        let dir = scratch_dir();
        std::fs::write(dir.join("core-state.json"), b"{not json").unwrap();
        let err = CoreStore::load(&dir).expect_err("corrupt state refused");
        assert_eq!(err.kind, crate::orchestration::core_store::KIND_RECOVERY_REQUIRED);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn terminal_record_gains_no_field() {
        use crate::terminals::{NewTerminal, Public, Registry};
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("terminal creates");
        let wire = serde_json::to_value(Public(reg.terminals[&id].clone())).expect("serializes");
        let now = serde_json::to_value(&reg.terminals[&id]).expect("serializes");
        let forbidden = ["run_id", "run", "role", "reclaim_policy", "survival", "window", "attempt", "parked_from"];
        for (what, value) in [("wire", &wire), ("stored", &now)] {
            let Value::Object(fields) = value else { panic!("{what} record is an object") };
            for key in fields.keys() {
                assert!(!forbidden.contains(&key.as_str()), "{what} terminal record carries {key:?}");
                assert!(!key.to_ascii_lowercase().contains("run"), "{what} terminal record carries run-shaped {key:?}");
            }
        }
    }

    #[test]
    fn history_is_bounded_to_32_edges() {
        let mut record = sample_record(NodeState::Active);
        for i in 0..40u64 {
            record.history.push(Edge {
                event: NodeEvent::NormalTurnEnd,
                from: Some(NodeState::Active),
                to: NodeState::Verifying,
                skip: false,
                ms: 1000 + i,
                note: String::new(),
                basis: String::new(),
            });
        }
        let mut store = CoreStore::empty();
        let stored = store.put_run(record).expect("insert");
        assert_eq!(stored.history.len(), HISTORY_LIMIT);
        assert_eq!(stored.history.first().expect("first").ms, 1008);
        assert_eq!(stored.history.last().expect("last").ms, 1039);
    }

    #[test]
    fn one_terminal_one_live_execution() {
        let mut table = core_with(sample_record(NodeState::Active), NodeState::Active);
        let mut rival = sample_record(NodeState::Pending);
        rival.run_id = "0123456789abcdef01234568".into();
        rival.node_uuid = "node-rival".into();
        rival.agent_uuid = "agent-rival".into();
        add_node_agent(&mut table, &rival, NodeState::Pending);
        let err = table.put(rival.clone()).expect_err("second live execution refused");
        assert_eq!(err.kind, KIND_TERMINAL_BOUND);

        rival.machine = Some("laptop".into());
        table.put(rival.clone()).expect("different machine allowed");
        rival.machine = None;
        let holder = table.state().runs["0123456789abcdef01234567"].node_uuid.clone();
        table.state_mut().nodes.get_mut(&holder).unwrap().state = NodeState::Completed;
        table.put(rival).expect("completed execution binds nothing");
    }

    #[test]
    fn task_keys_separate_sources_and_direct_ids_are_bounded() {
        let graph = TaskRef::openspec("demo", "check-readme");
        let direct = TaskRef::direct("check-readme", None);
        assert_ne!(graph.key(), direct.key());
        assert!(graph.key() < direct.key());
        assert_eq!(direct.key().source(), TaskSource::Direct);
        for valid in ["a", "A1", "check-readme", "a.b_c-d", &"x".repeat(128)] {
            assert!(valid_direct_task_id(valid), "{valid:?}");
        }
        for invalid in ["", "-lead", ".lead", "_lead", "has space", "a/b", "a:b", &"x".repeat(129)] {
            assert!(!valid_direct_task_id(invalid), "{invalid:?}");
        }
    }

    #[test]
    fn settlement_digests_are_deterministic_and_bind_each_input() {
        let session = crate::orchestration::role_adapters::SessionRef {
            agent: "codex".into(),
            native_session_id: "0199b3c0-0000-7000-8000-000000000001".into(),
            provider: "openai".into(),
            model: "gpt-5".into(),
            account_home: "/home/pi".into(),
        };
        let no_session = session_digest(None);
        let with_session = session_digest(Some(&session));
        assert_eq!(no_session, session_digest(None));
        assert_ne!(no_session, with_session);

        let snapshot = BindingSnapshot {
            terminal_address: "t1",
            pid: 42,
            program_started_ms: 1000,
            created_ms: 900,
            workspace_id: "wt-1",
            workspace_generation: 7,
            lease_holder: "agent-1",
            session_digest: &with_session,
        };
        let binding = binding_snapshot_digest(&snapshot);
        assert_eq!(binding, binding_snapshot_digest(&snapshot));
        let changed = BindingSnapshot { workspace_generation: 8, ..snapshot };
        assert_ne!(binding, binding_snapshot_digest(&changed));

        let coordinator =
            verifier_identity_digest(&Principal::Human("coordinator".into()), CredentialKind::CoordinatorToken, "g-1");
        assert_eq!(
            coordinator,
            verifier_identity_digest(&Principal::Human("coordinator".into()), CredentialKind::CoordinatorToken, "g-1")
        );
        assert_ne!(
            coordinator,
            verifier_identity_digest(&Principal::Agent("a-1".into()), CredentialKind::RunCapability, "g-1")
        );

        let acceptance = acceptance_id_for("run-1", 1, "commands", &binding, &coordinator);
        assert_eq!(acceptance, acceptance_id_for("run-1", 1, "commands", &binding, &coordinator));
        assert_ne!(acceptance, acceptance_id_for("run-1", 2, "commands", &binding, &coordinator));
        assert_ne!(acceptance, acceptance_id_for("run-1", 1, "other", &binding, &coordinator));
    }

    #[test]
    fn verifying_holds_its_claim_until_terminal() {
        for state in [
            NodeState::Pending,
            NodeState::Ready,
            NodeState::Active,
            NodeState::Waiting,
            NodeState::Verifying,
        ] {
            assert!(holds_claim(state), "{state:?} still owns its task and write domain");
        }
        for state in [NodeState::Completed, NodeState::Failed, NodeState::Cancelled] {
            assert!(!holds_claim(state), "{state:?} released its claim at terminal");
        }
    }
}
