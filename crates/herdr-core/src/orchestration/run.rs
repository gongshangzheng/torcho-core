//! The persisted ~Run~ record: one record per dispatch attempt, its table, and
//! its file. The run side holds the reference to a workspace, a lease, and a
//! terminal; none of those records holds a run side reference.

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

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;
use std::sync::atomic::AtomicBool;

/// The file every run record lives in, under the orchestration directory.
pub const FILE: &str = "runs.json";

/// The history kept on a record: how a run arrived where it is, bounded so the
/// file stays small as runs live long.
pub const HISTORY_LIMIT: usize = 32;

/// The round records kept on a long-lived run, bounded like its history so a
/// planner that never stops cannot grow the state file without limit.
pub const ROUNDS_LIMIT: usize = 32;

/// Bounds for one ordered task chain: steps, per-step acceptance commands,
/// and each stored task prompt. They keep the run record bounded beside the
/// history and round limits.
pub const CHAIN_STEPS_MAX: usize = 16;
pub const CHAIN_ACCEPTANCE_MAX: usize = 16;
pub const CHAIN_PROMPT_MAX_BYTES: usize = 8_192;

/// Trim a history to its newest edges: appending is the only growth, and the
/// oldest edge is the first to go.
pub fn trim_history(history: &mut Vec<Edge>) {
    if history.len() > HISTORY_LIMIT {
        let excess = history.len() - HISTORY_LIMIT;
        history.drain(..excess);
    }
}

/// Keep the newest rounds: a run that lives long loses its oldest turn tails
/// rather than its whole file growing without bound.
pub fn trim_rounds(rounds: &mut Vec<Round>) {
    if rounds.len() > ROUNDS_LIMIT {
        let excess = rounds.len() - ROUNDS_LIMIT;
        rounds.drain(..excess);
    }
}

pub const KIND_UNREADABLE: &str = "unavailable";
pub const KIND_TERMINAL_BOUND: &str = "terminal_bound";

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Event {
    Delegate,
    Provision,
    Execute,
    Settle,
    Verify,
    Reap,
    Terminate,
    Park,
    Resume,
    DecideAccept,
    DecideRetry,
    DecideAbort,
    Abandon,
}

impl Event {
    pub fn name(&self) -> &'static str {
        match self {
            Event::Delegate => "delegate",
            Event::Provision => "provision",
            Event::Execute => "execute",
            Event::Settle => "settle",
            Event::Verify => "verify",
            Event::Reap => "reap",
            Event::Terminate => "terminate",
            Event::Park => "park",
            Event::Resume => "resume",
            Event::DecideAccept => "decide accept",
            Event::DecideRetry => "decide retry",
            Event::DecideAbort => "decide abort",
            Event::Abandon => "abandon",
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum State {
    #[default]
    Admitted,
    Provisioned,
    Executing,
    Settled,
    Verified,
    Reaped,
    Terminated,
    Blocked,
    NeedsHuman,
}

impl State {
    pub fn is_terminal(&self) -> bool {
        matches!(self, State::Terminated)
    }

    pub fn is_parked(&self) -> bool {
        matches!(self, State::Blocked | State::NeedsHuman)
    }

    /// Whether a record in this state still claims its task key and write
    /// domain. Settled, verified, and reaped workers have exited, so only a
    /// live or parked record holds a claim.
    pub fn holds_claim(&self) -> bool {
        matches!(self, State::Admitted | State::Provisioned | State::Executing | State::Blocked | State::NeedsHuman)
    }

    pub fn name(&self) -> &'static str {
        match self {
            State::Admitted => "Admitted",
            State::Provisioned => "Provisioned",
            State::Executing => "Executing",
            State::Settled => "Settled",
            State::Verified => "Verified",
            State::Reaped => "Reaped",
            State::Terminated => "Terminated",
            State::Blocked => "Blocked",
            State::NeedsHuman => "NeedsHuman",
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ParkKind {
    Blocked,
    NeedsHuman,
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

/// Why a run is parked, stated as a value rather than recovered from prose.
/// The four unknown-exit causes are the fail-closed set; ~Other~ is a
/// ~NeedsHuman~ park for a reason outside that set (a failed gate, a barrier);
/// ~Unspecified~ is only the serde default for a record written before the
/// field existed, and reading a cause from it is refused.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ParkCause {
    HolderLost,
    StoppedByRestart,
    NoTerminalToAdopt,
    LineDisconnected,
    /// The parent finished and the child's exit was observed. A Blocked-class
    /// park nobody may resume; the only way out is the abandon edge.
    OrphanedObserved,
    Other,
    #[default]
    Unspecified,
}

impl ParkCause {
    pub fn name(&self) -> &'static str {
        match self {
            ParkCause::HolderLost => "holder_lost",
            ParkCause::StoppedByRestart => "stopped_by_restart",
            ParkCause::NoTerminalToAdopt => "no_terminal_to_adopt",
            ParkCause::LineDisconnected => "line_disconnected",
            ParkCause::OrphanedObserved => "orphaned_observed",
            ParkCause::Other => "other",
            ParkCause::Unspecified => "unspecified",
        }
    }

    pub fn is_unknown_exit(&self) -> bool {
        matches!(
            self,
            ParkCause::HolderLost
                | ParkCause::StoppedByRestart
                | ParkCause::NoTerminalToAdopt
                | ParkCause::LineDisconnected
        )
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ParkReason {
    pub kind: ParkKind,
    pub cause: ParkCause,
    pub detail: String,
    pub release_condition: String,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskSource {
    #[default]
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

/// One admitted task's identity. The source is part of the key, so a direct
/// task id never collides with a graph leaf of the same text.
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

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct TaskRef {
    pub change: String,
    pub leaf: String,
    #[serde(default, skip_serializing_if = "TaskSource::is_openspec")]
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

/// The write scope and resources frozen at admission. `files` and
/// `resources` always serialize inside the object, empty included.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq)]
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

/// The audit a successor run carries when a handover admitted it under a
/// different claim than its predecessor held.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq)]
pub struct HandoverClaimChange {
    pub workspace_id: String,
    pub predecessor_run_id: String,
    pub predecessor_attempt: u32,
    pub recorded_ms: u64,
    pub claim: ClaimSnapshot,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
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

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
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

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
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

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Edge {
    pub event: Event,
    pub from: Option<State>,
    pub to: State,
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

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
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

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Run {
    pub run_id: String,
    pub attempt: u32,
    pub state: State,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parked_from: Option<State>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub park_reason: Option<ParkReason>,
    pub reclaim_policy: ReclaimPolicy,
    pub survival: Survival,
    pub role: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_role: Option<String>,
    pub task: TaskRef,
    #[serde(default)]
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
    pub lease_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_terminal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_exited_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handover: Option<Handover>,
    pub evidence: Evidence,
    pub report: Report,
    /// Ordered round-end records for a long-lived (`never`) run: one per
    /// turn the program ended while its terminal stayed live.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rounds: Vec<Round>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain: Option<TaskChain>,
    pub last_exit: LastExit,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<Outcome>,
    pub created_ms: u64,
    pub updated_ms: u64,
    #[serde(default)]
    pub history: Vec<Edge>,
}

/// One ended turn of a long-lived run, observed from OSC 7501 while the
/// terminal stayed live. `final_text` is the captured terminal tail for the
/// turn (last non-empty lines, see `notes::last_lines`); `delivered_ms` is
/// set once the round note was typed into the parent terminal.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Round {
    pub round: u64,
    pub state: String,
    pub ended_ms: u64,
    pub final_text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_ms: Option<u64>,
}

/// One step's progress in an ordered task chain. Each step owns its task
/// identity, frozen claim snapshot, acceptance commands, prompt, and evidence
/// while the run keeps one terminal, workspace, lease, and immutable role.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StepState {
    #[default]
    Pending,
    Active,
    Verifying,
    Verified,
    Failed,
}

impl StepState {
    pub fn name(&self) -> &'static str {
        match self {
            StepState::Pending => "pending",
            StepState::Active => "active",
            StepState::Verifying => "verifying",
            StepState::Verified => "verified",
            StepState::Failed => "failed",
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct ChainStep {
    pub task: TaskRef,
    pub claim: ClaimSnapshot,
    pub acceptance: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub prompt: String,
    pub state: StepState,
    #[serde(default)]
    pub evidence: Evidence,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outcomes: Vec<crate::orchestration::run::verdict::AcceptanceOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_sent_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub final_text: String,
}

/// One run's ordered chain. `current` is the active step index while
/// incomplete and equals `steps.len()` once every step is verified.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct TaskChain {
    pub steps: Vec<ChainStep>,
    pub current: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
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

pub fn is_pending_handover(record: &Run, workspaces: &crate::orchestration::workspace::Table) -> bool {
    if record.handover.as_ref().is_some_and(|h| h.superseded_by_run_id.is_some()) {
        return false;
    }
    if !record.workspace_id.as_deref().is_some_and(|id| workspaces.workspaces.contains_key(id)) {
        return false;
    }
    (record.state == State::Terminated && record.outcome == Some(Outcome::Orphaned))
        || (matches!(record.state, State::Settled | State::Verified) && record.parent_exited_ms.is_some())
}

impl Run {
    /// A long-lived run: `never` reclaim keeps its terminal and workspace
    /// after a turn ends instead of reaping the run at settle.
    pub fn is_long_lived(&self) -> bool {
        self.reclaim_policy == ReclaimPolicy::Never
    }

    pub fn is_chain(&self) -> bool {
        self.chain.is_some()
    }

    pub fn chain_complete(&self) -> bool {
        self.chain.as_ref().is_some_and(|chain| {
            chain.completed_ms.is_some()
                && chain.current == chain.steps.len()
                && chain.steps.iter().all(|step| step.state == StepState::Verified)
        })
    }

    pub fn chain_verified_count(&self) -> usize {
        self.chain.as_ref().map_or(0, |chain| {
            chain.steps.iter().filter(|step| step.state == StepState::Verified).count()
        })
    }

    pub fn chain_current_step(&self) -> Option<&ChainStep> {
        let chain = self.chain.as_ref()?;
        chain.steps.get(chain.current)
    }

    pub fn holds_task(&self, key: &TaskKey) -> bool {
        match &self.chain {
            Some(chain) => chain.steps.iter().any(|step| step.task.key() == *key),
            None => self.task.key() == *key,
        }
    }

    /// Record one ended turn. Returns false when this turn number is already
    /// recorded, so a repeated status report changes nothing.
    pub fn record_round(&mut self, round: Round) -> bool {
        if self.rounds.iter().any(|r| r.round == round.round) {
            return false;
        }
        self.rounds.push(round);
        trim_rounds(&mut self.rounds);
        true
    }

    /// The claim admission arbitrates with: the frozen snapshot when the
    /// record carries one, otherwise the conservative whole-repository
    /// reading of a legacy record with no declaration.
    pub fn graph_claim(&self) -> crate::orchestration::graph::Claim {
        match &self.claim {
            Some(claim) => claim.to_graph_claim(&self.task.leaf),
            None => crate::orchestration::graph::Claim {
                leaf: self.task.leaf.clone(),
                position: self.task.leaf.clone(),
                scope: crate::orchestration::graph::Scope::WholeRepository,
                patterns: Vec::new(),
                resources: Vec::new(),
            },
        }
    }

    /// The edge the master table calls a skip, recorded as one: an abort decision
    /// leaving ~NeedsHuman~ for ~Terminated~ without settling, verifying, or reaping.
    pub fn last_edge_was_a_skip(&self) -> bool {
        self.history.last().is_some_and(|edge| edge.skip)
    }
}

#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
pub struct RunFile {
    #[serde(default)]
    pub runs: Vec<Run>,
}

/// The run table: loaded from its file, remembered as unreadable when the file
/// cannot be trusted, and marked dirty for the snapshot writer.
#[derive(Default)]
pub struct Table {
    pub runs: BTreeMap<(String, u32), Run>,
    /// Set when the file could not be read: a record that cannot be read must
    /// not be read as absent, so no write replaces the file while this stands.
    pub unreadable: Option<String>,
    dirty: AtomicBool,
}

impl Table {
    /// Never fails: an unreadable file is remembered, never silently cleared.
    pub fn load(path: &Path) -> Table {
        let parse = |bytes: &[u8]| {
            let file = serde_json::from_slice::<RunFile>(bytes).map_err(|e| format!("{}: {e}", path.display()))?;
            let mut keys = BTreeSet::new();
            let mut bindings: BTreeMap<(Option<String>, String), (String, u32)> = BTreeMap::new();
            for record in &file.runs {
                let at = format!("{}: run {} attempt {}", path.display(), record.run_id, record.attempt);
                let invalid = record
                    .claim
                    .as_ref()
                    .and_then(|claim| claim.validate().err())
                    .map(|why| format!("{at} carries an invalid claim: {why}"))
                    .or_else(|| {
                        record.handover_claim_change.as_ref().and_then(|change| {
                            change
                                .claim
                                .validate()
                                .err()
                                .map(|why| format!("{at} carries an invalid handover claim: {why}"))
                        })
                    })
                    .or_else(|| record_park_inconsistency(record).map(|why| format!("{at} {why}")))
                    .or_else(|| record_chain_inconsistency(record).map(|why| format!("{at} {why}")));
                if let Some(invalid) = invalid {
                    return Err(invalid);
                }
                if !keys.insert((record.run_id.clone(), record.attempt)) {
                    return Err(format!("{at} is duplicated in the file"));
                }
                if !record.state.is_terminal()
                    && let Some(terminal) = record.terminal.as_deref()
                {
                    let binding = (record.machine.clone(), terminal.to_string());
                    if let Some((other_id, other_attempt)) = bindings.get(&binding) {
                        return Err(format!(
                            "{at} binds terminal {terminal} already bound to live run {other_id} attempt {other_attempt}"
                        ));
                    }
                    bindings.insert(binding, (record.run_id.clone(), record.attempt));
                }
            }
            Ok(file.runs)
        };
        let (records, unreadable) = match std::fs::read(path) {
            Ok(bytes) => match parse(&bytes) {
                Ok(records) => (records, None),
                Err(e) => (Vec::new(), Some(e)),
            },
            Err(e) if e.kind() == io::ErrorKind::NotFound => (Vec::new(), None),
            Err(e) => (Vec::new(), Some(format!("{}: {e}", path.display()))),
        };
        let mut runs = BTreeMap::new();
        for mut record in records {
            trim_history(&mut record.history);
            trim_rounds(&mut record.rounds);
            runs.insert((record.run_id.clone(), record.attempt), record);
        }
        Table { runs, unreadable, dirty: AtomicBool::new(false) }
    }

    pub fn snapshot(&self) -> RunFile {
        let mut runs: Vec<Run> = self.runs.values().cloned().collect();
        runs.sort_by(|a, b| (a.run_id.as_str(), a.attempt).cmp(&(b.run_id.as_str(), b.attempt)));
        for record in &mut runs {
            trim_history(&mut record.history);
            trim_rounds(&mut record.rounds);
        }
        RunFile { runs }
    }

    pub fn take_dirty(&self) -> bool {
        self.dirty.swap(false, std::sync::atomic::Ordering::SeqCst)
    }

    pub fn mark_dirty(&self) {
        self.dirty.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub fn get(&self, run_id: &str, attempt: u32) -> Option<&Run> {
        self.runs.get(&(run_id.to_string(), attempt))
    }

    /// The other live record bound to the same terminal, if one stands. A binding
    /// is (machine, terminal); a terminated run binds nothing.
    fn live_binding(
        &self,
        terminal: Option<&str>,
        machine: Option<&str>,
        except: Option<&(String, u32)>,
    ) -> Option<Run> {
        let terminal = terminal?;
        self.runs
            .values()
            .find(|r| {
                except.is_none_or(|key| (r.run_id.as_str(), r.attempt) != (key.0.as_str(), key.1))
                    && !r.state.is_terminal()
                    && r.terminal.as_deref() == Some(terminal)
                    && r.machine.as_deref() == machine
            })
            .cloned()
    }

    /// Insert or replace one record, trimming its history and marking the table
    /// dirty. Refused while the file was unreadable, and when the record would
    /// bind a terminal a live run already binds.
    pub fn put(&mut self, mut record: Run) -> Result<Run, crate::rpc::RpcError> {
        if let Some(why) = &self.unreadable {
            return Err(crate::rpc::RpcError::new(
                KIND_UNREADABLE,
                format!("run records cannot be read: {why}"),
                "the records are uncertain, so no run can be written until a person inspects the file",
            ));
        }
        let key = (record.run_id.clone(), record.attempt);
        if let Some(other) = self.live_binding(record.terminal.as_deref(), record.machine.as_deref(), Some(&key)) {
            return Err(crate::rpc::RpcError::new(
                KIND_TERMINAL_BOUND,
                format!(
                    "terminal {} is already bound to live run {} attempt {}",
                    record.terminal.as_deref().unwrap_or_default(),
                    other.run_id,
                    other.attempt
                ),
                "a live terminal is bound to at most one non-terminal run; terminate or park that run first",
            ));
        }
        trim_history(&mut record.history);
        trim_rounds(&mut record.rounds);
        self.runs.insert(key, record.clone());
        self.mark_dirty();
        Ok(record)
    }
}

fn record_chain_inconsistency(record: &Run) -> Option<String> {
    let Some(chain) = &record.chain else { return None };
    if chain.steps.len() < 2 || chain.steps.len() > CHAIN_STEPS_MAX {
        return Some(format!("chain carries {} steps; a chain has 2 to {CHAIN_STEPS_MAX}", chain.steps.len()));
    }
    let mut keys = BTreeSet::new();
    for (index, step) in chain.steps.iter().enumerate() {
        if let Some(why) = step.claim.validate().err() {
            return Some(format!("chain step {index} carries an invalid claim: {why}"));
        }
        if step.acceptance.is_empty()
            || step.acceptance.len() > CHAIN_ACCEPTANCE_MAX
            || step.acceptance.iter().any(|command| command.trim().is_empty() || command.contains('\0'))
        {
            return Some(format!("chain step {index} carries an invalid acceptance command"));
        }
        if step.prompt.trim().is_empty() || step.prompt.len() > CHAIN_PROMPT_MAX_BYTES {
            return Some(format!("chain step {index} carries an invalid prompt"));
        }
        if !keys.insert(step.task.key()) {
            return Some(format!("chain step {index} duplicates a task identity"));
        }
    }
    if chain.current > chain.steps.len() {
        return Some(format!("chain current {} exceeds {} steps", chain.current, chain.steps.len()));
    }
    if chain.completed_ms.is_some() {
        if chain.current != chain.steps.len() || chain.steps.iter().any(|s| s.state != StepState::Verified) {
            return Some("completed chain is not at the end with every step verified".into());
        }
    } else {
        if chain.current >= chain.steps.len() {
            return Some("incomplete chain has no current step".into());
        }
        if chain.steps[..chain.current].iter().any(|s| s.state != StepState::Verified) {
            return Some("chain steps before the current step are not all verified".into());
        }
        if chain.steps[chain.current + 1..].iter().any(|s| s.state != StepState::Pending) {
            return Some("chain steps after the current step are not all pending".into());
        }
        if matches!(chain.steps[chain.current].state, StepState::Pending | StepState::Verified) {
            return Some("incomplete chain current step is not active, verifying, or failed".into());
        }
    }
    None
}

/// Whether a record's park fields disagree with its state. A parked record
/// names where it was parked from, why, and a reason whose kind matches the
/// park state; every other record carries neither field.
fn record_park_inconsistency(record: &Run) -> Option<String> {
    let parked = record.state.is_parked();
    let has_from = record.parked_from.is_some();
    let has_reason = record.park_reason.is_some();
    if !parked {
        if has_from || has_reason {
            return Some(format!(
                "has state {} but still carries park fields (parked_from={}, park_reason={})",
                record.state.name(),
                has_from,
                has_reason
            ));
        }
        return None;
    }
    if !has_from || !has_reason {
        return Some(format!("has parked state {} without both park fields", record.state.name()));
    }
    let from = record.parked_from.expect("checked");
    if from.is_terminal() || from.is_parked() {
        return Some(format!("has parked state {} with invalid parked_from {}", record.state.name(), from.name()));
    }
    let reason = record.park_reason.as_ref().expect("checked");
    let expected = if record.state == State::Blocked { ParkKind::Blocked } else { ParkKind::NeedsHuman };
    if reason.kind != expected {
        return Some(format!("has parked state {} with park_reason kind {:?}", record.state.name(), reason.kind));
    }
    if reason.kind == ParkKind::NeedsHuman && reason.cause == ParkCause::Unspecified {
        return Some("is parked in NeedsHuman without a typed park cause".into());
    }
    None
}

#[cfg(test)]
pub(crate) fn with_lock<T>(f: impl FnOnce() -> T) -> T {
    crate::orchestration::leases::under_state_lock_for_tests(f)
}

#[cfg(test)]
pub(crate) fn sample_record(state: State) -> Run {
    Run {
        run_id: "0123456789abcdef01234567".into(),
        attempt: 1,
        state,
        parked_from: None,
        park_reason: None,
        reclaim_policy: ReclaimPolicy::WhenDone,
        survival: Survival::EphemeralParent,
        role: "worker".into(),
        work_role: Some("worker".into()),
        task: TaskRef::openspec("torcho-run-lifecycle-state-machine", "82d75a14"),
        acceptance: Vec::new(),
        machine: None,
        terminal: Some("t7".into()),
        workspace_id: Some("0123456789abcdef01234568".into()),
        repo_id: None,
        claim: None,
        handover_claim_change: None,
        lease_id: Some("0123456789abcdef01234569".into()),
        parent_terminal: None,
        parent_exited_ms: None,
        handover: None,
        evidence: Evidence::default(),
        report: Report::default(),
        last_exit: LastExit::default(),
        outcome: None,
        rounds: Vec::new(),
        chain: None,
        created_ms: 1000,
        updated_ms: 1000,
        history: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn table_with(record: Run) -> Table {
        let mut table = Table::default();
        table.runs.insert((record.run_id.clone(), record.attempt), record);
        table
    }

    fn scratch_dir() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("hc-run-table-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch");
        dir
    }

    #[test]
    fn restart_reloads_state() {
        let dir = scratch_dir();
        let path = dir.join(FILE);
        let mut record = sample_record(State::Settled);
        record.history.push(Edge {
            event: Event::Settle,
            from: Some(State::Executing),
            to: State::Settled,
            skip: false,
            ms: 2000,
            note: String::new(),
            basis: String::new(),
        });
        record.updated_ms = 2000;
        let mut table = Table::default();
        let stored = table.put(record).expect("the record is stored");
        std::fs::write(&path, serde_json::to_vec(&table.snapshot()).expect("snapshot")).expect("write runs file");

        let reloaded = Table::load(&path);
        assert!(reloaded.unreadable.is_none(), "the file reads clean: {:?}", reloaded.unreadable);
        let again = reloaded.get("0123456789abcdef01234567", 1).expect("the run reloads");
        assert_eq!(again, &stored, "the record reloads exactly as it was written");
        assert_eq!(again.state, State::Settled);
        assert_eq!(again.updated_ms, 2000);
        assert_eq!(again.history.last().expect("edge").event, Event::Settle);
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn an_unreadable_file_is_remembered_and_blocks_writes() {
        let dir = scratch_dir();
        let path = dir.join(FILE);
        std::fs::write(&path, b"not json\n").expect("write garbage");
        let mut table = Table::load(&path);
        let why = table.unreadable.clone().expect("the failure is remembered");
        assert!(why.contains("runs.json"), "names the file: {why}");
        assert!(table.runs.is_empty(), "nothing is read as absent");
        let err = table.put(sample_record(State::Admitted)).expect_err("no write over an unreadable file");
        assert_eq!(err.kind, KIND_UNREADABLE);
        std::fs::remove_dir_all(dir).expect("clean up");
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
        let record = serde_json::to_value(sample_record(State::Executing)).expect("run serializes");
        let Value::Object(fields) = &record else { panic!("run record is an object") };
        for key in ["token", "capability_digest", "pid", "exit_code", "signal", "screen", "status"] {
            assert!(!fields.contains_key(key), "run record duplicates {key:?}; the lease and terminal records hold it");
        }
        assert!(fields.contains_key("lease_id"), "the run names the lease it holds");
    }

    #[test]
    fn history_is_bounded_to_32_edges() {
        let mut record = sample_record(State::Executing);
        for i in 0..40u64 {
            record.history.push(Edge {
                event: Event::Settle,
                from: Some(State::Executing),
                to: State::Settled,
                skip: false,
                ms: 1000 + i,
                note: String::new(),
                basis: String::new(),
            });
        }
        let mut table = Table::default();
        let stored = table.put(record).expect("insert");
        assert_eq!(stored.history.len(), HISTORY_LIMIT, "the oldest edges are dropped");
        assert_eq!(stored.history.first().expect("first").ms, 1008, "the newest 32 survive");
        assert_eq!(stored.history.last().expect("last").ms, 1039);
    }

    #[test]
    fn one_terminal_one_run() {
        let mut table = table_with(sample_record(State::Executing));
        let mut rival = sample_record(State::Admitted);
        rival.run_id = "0123456789abcdef01234568".into();
        let err = table.put(rival.clone()).expect_err("a second live run on one terminal is refused");
        assert_eq!(err.kind, KIND_TERMINAL_BOUND);
        assert!(err.message.contains("0123456789abcdef01234567"), "names the holder: {}", err.message);

        rival.machine = Some("laptop".into());
        table.put(rival.clone()).expect("a different machine is a different terminal");
        rival.machine = None;
        table.runs.get_mut(&("0123456789abcdef01234567".into(), 1)).expect("holder").state = State::Terminated;
        table.put(rival).expect("a terminated run binds nothing");
    }

    #[test]
    fn legacy_runs_json_deserializes_with_optional_handover_fields_defaulted() {
        let dir = scratch_dir();
        let path = dir.join(FILE);
        let mut record = sample_record(State::Executing);
        let mut obj = serde_json::to_value(&record).expect("serialize");
        let map = obj.as_object_mut().expect("object");
        map.remove("parent_terminal");
        map.remove("parent_exited_ms");
        map.remove("handover");
        let legacy_file = serde_json::json!({ "runs": [obj] });
        std::fs::write(&path, serde_json::to_vec(&legacy_file).expect("bytes")).expect("write");

        let loaded = Table::load(&path);
        assert!(loaded.unreadable.is_none());
        let got = loaded.get(&record.run_id, 1).expect("legacy run");
        assert!(got.parent_terminal.is_none());
        assert!(got.parent_exited_ms.is_none());
        assert!(got.handover.is_none());

        record.parent_terminal = Some("t1".into());
        record.parent_exited_ms = Some(2500);
        record.handover = Some(Handover {
            reason: "orphaned".into(),
            recorded_ms: 2600,
            workspace_path: Some("/var/tmp/ws".into()),
            branch: Some("torcho/abc".into()),
            superseded_by_run_id: None,
        });
        let mut table = Table::default();
        table.put(record.clone()).expect("put");
        std::fs::write(&path, serde_json::to_vec(&table.snapshot()).expect("snapshot")).expect("write");
        let reloaded = Table::load(&path);
        let roundtrip = reloaded.get(&record.run_id, 1).expect("roundtrip");
        assert_eq!(roundtrip.parent_terminal.as_deref(), Some("t1"));
        assert_eq!(roundtrip.parent_exited_ms, Some(2500));
        assert_eq!(roundtrip.handover, record.handover);
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    fn record_json(record: &Run) -> Value {
        serde_json::to_value(record).expect("serialize")
    }

    #[test]
    fn legacy_panel_field_is_ignored_and_not_written_back() {
        let dir = scratch_dir();
        let path = dir.join(FILE);
        let record = sample_record(State::Executing);
        let mut row = record_json(&record);
        for value in ["none", "observe", "lead"] {
            row["panel"] = json!(value);
            std::fs::write(&path, serde_json::to_vec(&json!({ "runs": [row] })).expect("bytes")).expect("write");
            let loaded = Table::load(&path);
            assert!(loaded.unreadable.is_none(), "legacy panel {value} loads");
            let got = loaded.get(&record.run_id, 1).expect("legacy run");
            assert_eq!(got, &record, "panel {value} changes nothing in the record");
            std::fs::write(&path, serde_json::to_vec(&loaded.snapshot()).expect("snapshot")).expect("write");
            let saved: Value = serde_json::from_slice(&std::fs::read(&path).expect("bytes")).expect("json");
            row = saved["runs"][0].clone();
            assert!(row.get("panel").is_none(), "panel {value} is not written back");
        }
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn mixed_legacy_graph_and_direct_records_load_and_reserialize_legacy_shape() {
        let dir = scratch_dir();
        let path = dir.join(FILE);
        let mut legacy = sample_record(State::Executing);
        legacy.run_id = "0123456789abcdef01234573".into();
        let mut legacy_json = record_json(&legacy);
        legacy_json
            .as_object_mut()
            .expect("object")
            .retain(|key, _| !matches!(key.as_str(), "repo_id" | "claim" | "handover_claim_change"));
        legacy_json["task"].as_object_mut().expect("task").retain(|key, _| !matches!(key.as_str(), "source" | "title"));

        let mut graph = sample_record(State::Executing);
        graph.run_id = "0123456789abcdef01234571".into();
        graph.terminal = Some("t8".into());
        graph.workspace_id = None;
        graph.repo_id = Some("repo1".into());
        graph.claim = Some(ClaimSnapshot {
            scope: ClaimScope::Proven,
            files: vec!["crates/a/**".into()],
            resources: vec!["worktree/docs".into()],
            position: Some("1.1".into()),
        });
        graph.handover_claim_change = Some(HandoverClaimChange {
            workspace_id: "ws1".into(),
            predecessor_run_id: "0123456789abcdef01234570".into(),
            predecessor_attempt: 1,
            recorded_ms: 3000,
            claim: ClaimSnapshot::whole_repository(Vec::new(), Vec::new()),
        });

        let mut direct = sample_record(State::Admitted);
        direct.run_id = "0123456789abcdef01234572".into();
        direct.terminal = None;
        direct.workspace_id = None;
        direct.task = TaskRef::direct("check-readme", Some("Check README".into()));
        direct.repo_id = Some("repo1".into());
        direct.claim = Some(ClaimSnapshot {
            scope: ClaimScope::Proven,
            files: vec!["README.md".into()],
            resources: Vec::new(),
            position: None,
        });
        let mixed = serde_json::json!({"runs": [legacy_json, record_json(&graph), record_json(&direct)]});
        std::fs::write(&path, serde_json::to_vec(&mixed).expect("bytes")).expect("write");
        let loaded = Table::load(&path);
        assert!(loaded.unreadable.is_none(), "mixed file reads clean: {:?}", loaded.unreadable);
        let old = loaded.get(&legacy.run_id, 1).expect("legacy record");
        assert_eq!(old.task, TaskRef::openspec("torcho-run-lifecycle-state-machine", "82d75a14"));
        assert!(old.repo_id.is_none() && old.claim.is_none() && old.handover_claim_change.is_none());
        let graph = loaded.get(&graph.run_id, 1).expect("graph record");
        assert_eq!(graph.repo_id.as_deref(), Some("repo1"));
        assert_eq!(graph.claim.as_ref().expect("claim").files, vec!["crates/a/**".to_string()]);
        assert_eq!(graph.claim.as_ref().expect("claim").position.as_deref(), Some("1.1"));
        assert_eq!(graph.handover_claim_change.as_ref().expect("audit").predecessor_run_id, "0123456789abcdef01234570");
        assert_eq!(graph.handover_claim_change.as_ref().expect("audit").claim.scope, ClaimScope::WholeRepository);
        let direct = loaded.get(&direct.run_id, 1).expect("direct record");
        assert_eq!(direct.task.key(), TaskKey::Direct("check-readme".into()));
        assert_eq!(direct.task.title.as_deref(), Some("Check README"));
        assert_eq!(direct.claim.as_ref().expect("claim").position, None);

        let reserialized = serde_json::to_value(loaded.snapshot()).expect("snapshot");
        let rows: Vec<&Value> = reserialized["runs"].as_array().expect("runs").iter().collect();
        let old_row = rows.iter().find(|row| row["run_id"] == legacy.run_id).expect("legacy row");
        for key in ["repo_id", "claim", "handover_claim_change"] {
            assert!(old_row.get(key).is_none(), "legacy row regains {key}");
        }
        for key in ["source", "title"] {
            assert!(old_row["task"].get(key).is_none(), "legacy task regains {key}");
        }
        let graph_row = rows.iter().find(|row| row["run_id"] == graph.run_id).expect("graph row");
        assert_eq!(graph_row["claim"]["scope"], "proven");
        assert_eq!(graph_row["claim"]["resources"], serde_json::json!(["worktree/docs"]));
        let direct_row = rows.iter().find(|row| row["run_id"] == direct.run_id).expect("direct row");
        assert_eq!(direct_row["task"]["source"], "direct");
        assert_eq!(direct_row["task"]["change"], "");
        assert_eq!(direct_row["task"]["leaf"], "check-readme");
        assert_eq!(direct_row["claim"]["files"], serde_json::json!(["README.md"]));
        assert_eq!(direct_row["claim"]["resources"], serde_json::json!([]), "empty resources serialize explicitly");
        assert!(direct_row["claim"].get("position").is_none(), "absent position is omitted");
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn missing_task_fields_unknown_source_and_invalid_claims_are_unreadable() {
        let base = || record_json(&sample_record(State::Executing));
        let mut missing_change = base();
        missing_change["task"].as_object_mut().expect("task").remove("change");
        let mut missing_leaf = base();
        missing_leaf["task"].as_object_mut().expect("task").remove("leaf");
        let mut bad_source = base();
        bad_source["task"]["source"] = json!("bogus");
        let bad_claim = |claim: Value| {
            let mut row = base();
            row["claim"] = claim;
            row
        };
        let cases: Vec<Value> = vec![
            missing_change,
            missing_leaf,
            bad_source,
            bad_claim(json!({"scope":"proven","files":[],"resources":[]})),
            bad_claim(json!({"scope":"whole_repository","files":["a.rs"],"resources":[]})),
            bad_claim(json!({"scope":"proven","files":["/abs.rs"],"resources":[]})),
            bad_claim(json!({"scope":"proven","files":["a.rs"],"resources":["  "]})),
        ];
        for (index, row) in cases.into_iter().enumerate() {
            let dir = scratch_dir();
            let path = dir.join(FILE);
            std::fs::write(&path, serde_json::to_vec(&json!({"runs":[row]})).expect("bytes")).expect("write");
            let loaded = Table::load(&path);
            assert!(loaded.unreadable.is_some(), "case {index} must be remembered unreadable");
            assert!(loaded.runs.is_empty(), "case {index} reads nothing as absent");
            std::fs::remove_dir_all(dir).expect("clean up");
        }
    }

    #[test]
    fn task_keys_separate_sources_and_direct_ids_are_bounded() {
        let graph = TaskRef::openspec("demo", "check-readme");
        let direct = TaskRef::direct("check-readme", None);
        assert_ne!(graph.key(), direct.key(), "equal leaf text in different sources is a different task");
        assert!(graph.key() < direct.key(), "openspec sorts before direct at the same instant");
        assert_eq!(direct.key().source(), TaskSource::Direct);
        for valid in ["a", "A1", "check-readme", "a.b_c-d", &"x".repeat(128)] {
            assert!(valid_direct_task_id(valid), "{valid:?} is a valid direct id");
        }
        for invalid in ["", "-lead", ".lead", "_lead", "has space", "a/b", "a:b", &"x".repeat(129)] {
            assert!(!valid_direct_task_id(invalid), "{invalid:?} is not a valid direct id");
        }
        assert!(!valid_direct_task_id("é"), "non-ASCII is not a valid direct id");
    }

    fn chained_record() -> Run {
        use crate::orchestration::run::verdict::AcceptanceOutcome;
        let mut record = sample_record(State::Executing);
        record.acceptance.clear();
        record.claim = Some(ClaimSnapshot {
            scope: ClaimScope::Proven,
            files: vec!["a.txt".into()],
            resources: Vec::new(),
            position: None,
        });
        record.chain = Some(TaskChain {
            current: 1,
            completed_ms: None,
            workspace_path: Some("/tmp/ws".into()),
            branch: Some("torcho/chain".into()),
            steps: vec![
                ChainStep {
                    task: TaskRef::direct("one", Some("One".into())),
                    claim: ClaimSnapshot {
                        scope: ClaimScope::Proven,
                        files: vec!["a.txt".into()],
                        resources: Vec::new(),
                        position: None,
                    },
                    acceptance: vec!["test -f a.txt".into()],
                    prompt: "Do one".into(),
                    state: StepState::Verified,
                    evidence: Evidence {
                        recorded: true,
                        commit: Some("1111111111111111111111111111111111111111".into()),
                        recorded_ms: Some(1100),
                    },
                    outcomes: vec![AcceptanceOutcome { command: "test -f a.txt".into(), exit_code: 0 }],
                    prompt_sent_ms: Some(1050),
                    final_text: "done one".into(),
                },
                ChainStep {
                    task: TaskRef::direct("two", None),
                    claim: ClaimSnapshot {
                        scope: ClaimScope::Proven,
                        files: vec!["b.txt".into()],
                        resources: vec!["res-one".into()],
                        position: None,
                    },
                    acceptance: vec!["test -f b.txt".into()],
                    prompt: "Do two".into(),
                    state: StepState::Active,
                    evidence: Evidence::default(),
                    outcomes: Vec::new(),
                    prompt_sent_ms: None,
                    final_text: String::new(),
                },
            ],
        });
        record
    }

    #[test]
    fn chain_records_round_trip_and_keep_per_step_evidence() {
        let dir = scratch_dir();
        let path = dir.join(FILE);
        let record = chained_record();
        let table = table_with(record.clone());
        std::fs::write(&path, serde_json::to_vec(&table.snapshot()).expect("bytes")).expect("write");
        let loaded = Table::load(&path);
        assert!(loaded.unreadable.is_none(), "{:?}", loaded.unreadable);
        let again = loaded.get(&record.run_id, 1).expect("record");
        assert_eq!(again, &record);
        assert!(!again.chain_complete());
        assert_eq!(again.chain_verified_count(), 1);
        assert_eq!(again.chain.as_ref().expect("chain").steps[0].outcomes[0].exit_code, 0);
        let view = serde_json::to_value(&table.snapshot()).expect("snapshot");
        assert_eq!(view["runs"][0]["chain"]["steps"].as_array().map(Vec::len), Some(2));
        assert_eq!(view["runs"][0]["chain"]["steps"][0]["evidence"]["recorded"], true);
        assert_eq!(view["runs"][0]["chain"]["steps"][1]["claim"]["resources"], json!(["res-one"]));
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn malformed_chain_records_are_unreadable() {
        let base = || serde_json::to_value(chained_record()).expect("serializes");
        let mut duplicate = base();
        duplicate["chain"]["steps"][1]["task"] = duplicate["chain"]["steps"][0]["task"].clone();
        let mut empty_acceptance = base();
        empty_acceptance["chain"]["steps"][0]["acceptance"] = json!([]);
        let mut bad_claim = base();
        bad_claim["chain"]["steps"][0]["claim"]["files"] = json!([]);
        let mut false_complete = base();
        false_complete["chain"]["completed_ms"] = json!(1200);
        let mut false_current = base();
        false_current["chain"]["completed_ms"] = Value::Null;
        false_current["chain"]["current"] = json!(2);
        let mut backwards = base();
        backwards["chain"]["steps"][1]["state"] = json!("verified");
        backwards["chain"]["steps"][1]["evidence"]["recorded"] = json!(true);
        let cases = [duplicate, empty_acceptance, bad_claim, false_complete, false_current, backwards];
        for (index, row) in cases.into_iter().enumerate() {
            let dir = scratch_dir();
            let path = dir.join(FILE);
            std::fs::write(&path, serde_json::to_vec(&json!({"runs": [row]})).expect("bytes")).expect("write");
            let loaded = Table::load(&path);
            assert!(loaded.unreadable.is_some(), "case {index} must be unreadable");
            assert!(loaded.runs.is_empty(), "case {index} reads no record");
            std::fs::remove_dir_all(dir).expect("clean up");
        }
    }
}
