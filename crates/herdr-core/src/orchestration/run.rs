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
use crate::orchestration::core_sm::{NodeEvent, NodeState};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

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

/// Whether an execution in `state` still claims its task key and write domain.
pub fn holds_claim(state: NodeState) -> bool {
    matches!(state, NodeState::Pending | NodeState::Ready | NodeState::Active | NodeState::Waiting)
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

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Run {
    #[serde(rename = "run_uuid", alias = "run_id")]
    pub run_id: String,
    pub node_uuid: String,
    pub agent_uuid: String,
    pub attempt: u32,
    pub reclaim_policy: ReclaimPolicy,
    pub survival: Survival,
    pub role: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_role: Option<String>,
    pub task: TaskRef,
    pub acceptance: Vec<String>,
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
        reclaim_policy: ReclaimPolicy::WhenDone,
        survival: Survival::EphemeralParent,
        role: "worker".into(),
        work_role: Some("executor".into()),
        task: TaskRef::openspec("torcho-core-state-machine-impl", "82d75a14"),
        acceptance: Vec::new(),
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
}
