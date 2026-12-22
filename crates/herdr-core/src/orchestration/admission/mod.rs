//! Admission's decision layer: the window and its slots, the plan a pass
//! produces, the pass itself, and the wake state machine. It reads records and
//! writes none; the sampling it depends on lives in `sample` and is re-exported
//! here so callers see one module.

use crate::orchestration::authority::{
    AuthorityStore, GateDecision, PermissionGrant, Principal, WriteScope, permission_denied_error,
    validate_attenuation, write_scope,
};
use crate::orchestration::core_sm::{AgentState, NodeState};
use crate::orchestration::dispatch_scope::{DispatchScope, ResolvedMember, WriteScopeViolation, write_scope_covers};
use crate::orchestration::graph::{self, Claim, Conflict, HeldBy, Refusal};
use crate::orchestration::role_adapters::render_permission_prompt;
use crate::orchestration::role_config::templates::{ResolvedRoleTemplate, expand_against_parent};
use crate::orchestration::run::authority::{AuthorityDomain, AuthorityHold};
use crate::orchestration::run::provision::{IdleReuseCandidate, IdleReuseDecision, decide_idle_agent_reuse};
use crate::orchestration::run::{ClaimScope, ClaimSnapshot, ParkCause, TaskKey, holds_claim};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

pub const KIND_HOLDER_CONFLICT: &str = "invalid_transition";

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorktreeBindingState {
    Ready,
    Retained,
    Leased,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorktreeExclusivityInput<'a> {
    pub worktree_uuid: &'a str,
    pub generation: u64,
    pub state: WorktreeBindingState,
    pub current_holder_agent_uuid: Option<&'a str>,
    pub candidate_agent_uuid: &'a str,
    pub shared_write_domain: bool,
    pub read_only: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExclusivityDecision {
    ReadOnlyNoBinding,
    BindAgentRequired,
    SoleHolderMatched,
}

pub fn check_worktree_exclusivity(input: &WorktreeExclusivityInput<'_>) -> Result<ExclusivityDecision, RpcError> {
    if input.worktree_uuid.trim().is_empty() || input.candidate_agent_uuid.trim().is_empty() {
        return Err(RpcError::invalid_params("worktree_uuid and candidate_agent_uuid must be non-blank"));
    }
    if input.read_only {
        return Ok(ExclusivityDecision::ReadOnlyNoBinding);
    }
    match input.state {
        WorktreeBindingState::Ready | WorktreeBindingState::Retained => {
            if let Some(holder) = input.current_holder_agent_uuid {
                return Err(RpcError::new(
                    KIND_HOLDER_CONFLICT,
                    format!(
                        "worktree {} generation {} still records active holder {holder}; release binding before re-binding",
                        input.worktree_uuid, input.generation
                    ),
                    "complete Agent exit and ReleaseBinding to Retained before binding a new Agent",
                ));
            }
            Ok(ExclusivityDecision::BindAgentRequired)
        }
        WorktreeBindingState::Leased => {
            if input.current_holder_agent_uuid == Some(input.candidate_agent_uuid) {
                return Ok(ExclusivityDecision::SoleHolderMatched);
            }
            let holder = input.current_holder_agent_uuid.unwrap_or("unknown");
            let shared_note = if input.shared_write_domain {
                " (shared write domains never permit a second Agent on a Leased Worktree)"
            } else {
                ""
            };
            Err(RpcError::new(
                KIND_HOLDER_CONFLICT,
                format!(
                    "worktree {} generation {} is Leased to sole holder {holder}; agent {} cannot bind or write{shared_note}",
                    input.worktree_uuid, input.generation, input.candidate_agent_uuid
                ),
                "use an independent Worktree for parallel writers, or wait for exit and ReleaseBinding to Retained",
            ))
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScopeMemberPlanInput {
    pub member: ResolvedMember,
    pub agent_uuid: String,
    pub worktree_uuid: String,
    pub worktree_generation: u64,
    pub worktree_state: WorktreeBindingState,
    pub current_holder_agent_uuid: Option<String>,
    pub shared_write_domain: bool,
    pub read_only: bool,
    pub requires_authority_domain: Option<String>,
    pub explicitly_approved: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScopeAdmissionItem {
    pub key: TaskKey,
    pub agent_uuid: String,
    pub worktree_uuid: String,
    pub claim: Option<ClaimSnapshot>,
    pub exclusivity: ExclusivityDecision,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ScopeAuthorityEscalation {
    pub key: TaskKey,
    pub hold: AuthorityHold,
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct ScopeAdmissionPlan {
    pub admitted: Vec<ScopeAdmissionItem>,
    pub escalations: Vec<ScopeAuthorityEscalation>,
}

pub fn plan_scope_members(
    scope: &DispatchScope,
    inputs: &[ScopeMemberPlanInput],
) -> Result<ScopeAdmissionPlan, RpcError> {
    let mut plan = ScopeAdmissionPlan::default();
    let mut parallel_worktrees = BTreeSet::new();

    for input in inputs {
        if !input.explicitly_approved {
            if let Some(raw_domain) = input.requires_authority_domain.as_deref() {
                let domain = AuthorityDomain::resolve(Some(raw_domain))?;
                plan.escalations.push(ScopeAuthorityEscalation {
                    key: input.member.key.clone(),
                    hold: AuthorityHold::new(domain, format!("explicit {} approval required", domain.name())),
                });
                continue;
            }
            if input.member.claim.as_ref().is_some_and(|claim| claim.scope == ClaimScope::WholeRepository) {
                plan.escalations.push(ScopeAuthorityEscalation {
                    key: input.member.key.clone(),
                    hold: AuthorityHold::new(
                        AuthorityDomain::ProjectAuthority,
                        "whole_repository write scope requires explicit approval",
                    ),
                });
                continue;
            }
        }

        if scope.requires_distinct_worktrees()
            && !input.read_only
            && !parallel_worktrees.insert(input.worktree_uuid.as_str())
        {
            return Err(RpcError::new(
                KIND_HOLDER_CONFLICT,
                format!(
                    "parallel dispatch scope assigns multiple unexited writers to worktree {}",
                    input.worktree_uuid
                ),
                "assign each parallel writing Agent an independent worktreeUUID",
            ));
        }

        let exclusivity = check_worktree_exclusivity(&WorktreeExclusivityInput {
            worktree_uuid: &input.worktree_uuid,
            generation: input.worktree_generation,
            state: input.worktree_state,
            current_holder_agent_uuid: input.current_holder_agent_uuid.as_deref(),
            candidate_agent_uuid: &input.agent_uuid,
            shared_write_domain: input.shared_write_domain,
            read_only: input.read_only,
        })?;

        plan.admitted.push(ScopeAdmissionItem {
            key: input.member.key.clone(),
            agent_uuid: input.agent_uuid.clone(),
            worktree_uuid: input.worktree_uuid.clone(),
            claim: input.member.claim.clone(),
            exclusivity,
        });
    }

    Ok(plan)
}

pub mod sample;
pub use sample::{
    CPU_SAFETY_FLOOR_PERCENT, Exec, KIND_SAMPLE, PROBE, SAFETY_FLOOR_BYTES, SAMPLE_MAX_AGE_MS, SAMPLE_TIMEOUT_MS,
    Sample, WORKER_CPU_MILLICORES, WORKER_RESERVE_BYTES, fresh, local, parse, remote,
};

pub const KIND_STARTUP: &str = "startup_reconcile_pending";

/// One change in one repository, as a pass is asked to consider it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    pub repo_id: String,
    pub checkout: PathBuf,
    pub change: String,
}

/// One claim a live or parked run holds. A single-task run contributes one;
/// an ordered chain contributes one per step so the chain's claim union is
/// arbitrated before admission.
#[derive(Clone, Debug, PartialEq)]
pub struct RunClaimFact {
    pub key: TaskKey,
    pub leaf: String,
    pub position: String,
    pub claim: ClaimSnapshot,
}

/// One non-terminal run, copied under the state lock. Everything the pass
/// needs from a run record, and nothing that a second read would sharpen.
#[derive(Clone, Debug, PartialEq)]
pub struct RunFact {
    pub run_id: String,
    pub agent_uuid: String,
    pub attempt: u32,
    pub state: NodeState,
    pub change: String,
    pub leaf: String,
    pub key: TaskKey,
    pub repo_id: Option<String>,
    pub claim: ClaimSnapshot,
    pub claims: Vec<RunClaimFact>,
    pub terminal: Option<String>,
    pub machine: Option<String>,
    pub workspace: Option<String>,
    pub cause: Option<ParkCause>,
}

/// One Idle agent holding a Leased worktree and its effective write scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IdleAgentFact {
    pub agent_uuid: String,
    pub worktree_uuid: String,
    pub holder_agent_uuid: Option<String>,
    pub write_scope: WriteScope,
}

/// A direct task ready for admission on arrival: its frozen claim and the
/// repository it was admitted against. No dependency or validation gate
/// applies; the shared capacity and conflict rules do.
#[derive(Clone, Debug, PartialEq)]
pub struct DirectCandidate {
    pub repo_id: String,
    pub task_id: String,
    pub claim: ClaimSnapshot,
    pub ready_since: u64,
    pub workspace_name: String,
}

/// What a pass reads from the daemon, gathered under the state lock with no IO.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Facts {
    pub now_ms: u64,
    /// Whether the startup reconcile has run. Admission refuses every leaf
    /// until it has.
    pub startup_reconciled: bool,
    /// Retained startup error when `startup_reconciled` is false.
    pub startup_error: Option<String>,
    pub runs: Vec<RunFact>,
    /// Workspace id to the repository it belongs to.
    pub repos: BTreeMap<String, String>,
    /// Terminal address to whether its program is running.
    pub live: BTreeMap<String, bool>,
    /// When each task key was first seen startable, for the order.
    pub ready_since: BTreeMap<TaskKey, u64>,
    /// Effective write scope of each non-terminal run's agent, by agent uuid.
    /// Read-only agents (`Empty`) stay out, so they never hold a candidate.
    pub agent_scopes: BTreeMap<String, WriteScope>,
    /// `[experimental].reuse_idle_agent_by_write_scope`; off keeps today's path.
    pub reuse_idle_agent_by_write_scope: bool,
    /// Idle agents holding a Leased worktree, with their effective write scope.
    pub idle_agents: Vec<IdleAgentFact>,
}

impl Facts {
    pub fn gather(
        st: &crate::runtime::State,
        startup_reconciled: bool,
        now_ms: u64,
        ready_since: BTreeMap<TaskKey, u64>,
        authority: &AuthorityStore,
    ) -> Facts {
        let repos = st
            .orchestration
            .workspaces
            .workspaces
            .values()
            .map(|workspace| (workspace.workspace_id.clone(), workspace.repo_id.clone()))
            .collect();
        let live = st
            .reg
            .terminals
            .values()
            .map(|terminal| (terminal.address.clone(), terminal.is_live() && !terminal.program_lost()))
            .collect();
        let runs: Vec<RunFact> = st
            .orchestration
            .core
            .runs()
            .values()
            .filter(|run| !st.orchestration.core.run_state(run).is_terminal())
            .map(|run| {
                let (change, leaf, key, claim, claims) = if let Some(chain) = &run.chain {
                    let first = &chain.steps[0];
                    let claims = chain
                        .steps
                        .iter()
                        .map(|step| RunClaimFact {
                            key: step.task.key(),
                            leaf: step.task.leaf.clone(),
                            position: step.claim.position.clone().unwrap_or_else(|| step.task.leaf.clone()),
                            claim: step.claim.clone(),
                        })
                        .collect();
                    (first.task.change.clone(), first.task.leaf.clone(), first.task.key(), first.claim.clone(), claims)
                } else {
                    (
                        run.task.change.clone(),
                        run.task.leaf.clone(),
                        run.task.key(),
                        run.claim.clone().expect("loaded runs carry a claim snapshot"),
                        Vec::new(),
                    )
                };
                RunFact {
                    run_id: run.run_id.clone(),
                    agent_uuid: run.agent_uuid.clone(),
                    attempt: run.attempt,
                    state: st.orchestration.core.run_state(run),
                    change,
                    leaf,
                    key,
                    repo_id: run.repo_id.clone(),
                    claim,
                    claims,
                    terminal: run.terminal.clone(),
                    machine: run.machine.clone(),
                    workspace: run.workspace_id.clone(),
                    cause: st.orchestration.core.run_park_cause(run),
                }
            })
            .collect();
        let agent_scopes = gather_agent_scopes(authority, &runs, now_ms);
        let idle_agents = gather_idle_agents(st, authority, now_ms);
        Facts {
            now_ms,
            startup_reconciled,
            startup_error: st.orchestration.startup_error().map(str::to_string),
            runs,
            repos,
            live,
            ready_since,
            agent_scopes,
            reuse_idle_agent_by_write_scope: false,
            idle_agents,
        }
    }

    fn terminal_live(&self, address: Option<&str>) -> bool {
        address.and_then(|address| self.live.get(address)).copied().unwrap_or(false)
    }

    /// Slots the records say are taken. A run whose program is running or about
    /// to run holds one; a settled, verified or reaped run holds none, which is
    /// what makes a finished worker's slot refillable at once.
    pub fn recorded_slots(&self) -> u32 {
        self.runs.iter().filter(|run| slot_occupied(run, &self.live)).count() as u32
    }

    /// Live terminals bound to non-terminal runs, the count the sample carries.
    pub fn live_run_terminals(&self) -> u32 {
        self.runs.iter().filter(|run| self.terminal_live(run.terminal.as_deref())).count() as u32
    }

    fn repo_of<'a>(&'a self, run: &'a RunFact) -> Option<&'a String> {
        match &run.repo_id {
            Some(repo_id) => Some(repo_id),
            None => run.workspace.as_ref().and_then(|workspace| self.repos.get(workspace)),
        }
    }
}

/// Effective write scope of every non-terminal run's agent, by agent uuid.
/// Read-only agents (`Empty`) are left out so they take no part in checks.
pub fn gather_agent_scopes(authority: &AuthorityStore, runs: &[RunFact], now_ms: u64) -> BTreeMap<String, WriteScope> {
    runs.iter()
        .filter(|run| !run.state.is_terminal())
        .filter_map(|run| {
            let scope = write_scope(&authority.snapshot_for(&Principal::Agent(run.agent_uuid.clone()), now_ms));
            (scope != WriteScope::Empty).then_some((run.agent_uuid.clone(), scope))
        })
        .collect()
}

fn gather_idle_agents(st: &crate::runtime::State, authority: &AuthorityStore, now_ms: u64) -> Vec<IdleAgentFact> {
    let core = st.orchestration.core.state();
    core.agents
        .values()
        .filter(|agent| agent.state == AgentState::Idle)
        .filter_map(|agent| {
            let worktree_uuid = agent.worktree_uuid.clone()?;
            let holder_agent_uuid =
                core.worktree_bindings.get(&worktree_uuid).filter(|holder| !holder.is_empty()).cloned().or_else(|| {
                    st.orchestration
                        .workspaces
                        .receipts
                        .get(&worktree_uuid)
                        .and_then(|receipt| receipt.exclusive_holder.as_ref())
                        .filter(|holder| {
                            holder.worktree_uuid == worktree_uuid
                                && st
                                    .orchestration
                                    .workspaces
                                    .workspaces
                                    .get(&worktree_uuid)
                                    .is_some_and(|workspace| workspace.generation == holder.generation)
                        })
                        .map(|holder| holder.agent_uuid.clone())
                });
            Some(IdleAgentFact {
                agent_uuid: agent.agent_uuid.clone(),
                worktree_uuid,
                holder_agent_uuid,
                write_scope: write_scope(&authority.snapshot_for(&Principal::Agent(agent.agent_uuid.clone()), now_ms)),
            })
        })
        .collect()
}

fn write_scope_conflict_claim(scope: &WriteScope) -> Option<Claim> {
    match scope {
        WriteScope::Empty => None,
        WriteScope::WholeRepository => Some(Claim {
            leaf: String::new(),
            position: String::new(),
            scope: graph::Scope::WholeRepository,
            patterns: Vec::new(),
            resources: Vec::new(),
        }),
        WriteScope::Patterns(patterns) => Some(Claim {
            leaf: String::new(),
            position: String::new(),
            scope: graph::Scope::Proven,
            patterns: patterns.clone(),
            resources: Vec::new(),
        }),
    }
}

fn conflicting_idle_agents(facts: &Facts, repo_id: &str) -> Vec<String> {
    let mut conflicting = BTreeSet::new();
    for agent in &facts.idle_agents {
        let Some(claim) = write_scope_conflict_claim(&agent.write_scope) else {
            continue;
        };
        let intersects = facts
            .runs
            .iter()
            .filter(|run| holds_claim(run.state))
            .filter(|run| facts.repo_of(run).is_none_or(|run_repo| run_repo == repo_id))
            .any(|run| {
                run_claims(run).iter().any(|claimed| {
                    let holder = claimed.claim.to_graph_claim(&claimed.leaf);
                    let held = HeldBy::Run {
                        run_id: run.run_id.clone(),
                        attempt: run.attempt,
                        state: run.state.name().to_string(),
                        leaf: claimed.leaf.clone(),
                        position: holder.position.clone(),
                    };
                    graph::conflict(&claim, &holder, held).is_some()
                })
            });
        if intersects {
            conflicting.insert(agent.agent_uuid.clone());
        }
    }
    conflicting.into_iter().collect()
}

fn idle_reuse_fields(facts: &Facts, repo_id: &str, task: &ClaimSnapshot) -> (Option<String>, Option<String>) {
    if !facts.reuse_idle_agent_by_write_scope {
        return (None, None);
    }
    let candidates: Vec<IdleReuseCandidate<'_>> = facts
        .idle_agents
        .iter()
        .map(|agent| IdleReuseCandidate {
            agent_uuid: &agent.agent_uuid,
            worktree_uuid: &agent.worktree_uuid,
            holder_agent_uuid: agent.holder_agent_uuid.as_deref(),
            idle: true,
            write_scope: &agent.write_scope,
        })
        .collect();
    let conflicts = conflicting_idle_agents(facts, repo_id);
    match decide_idle_agent_reuse(true, &candidates, task, &conflicts) {
        IdleReuseDecision::Reuse { agent_uuid, .. } => (Some(agent_uuid), None),
        IdleReuseDecision::ReuseRefused { reason } => (None, Some(reason)),
    }
}

pub fn slot_occupied(run: &RunFact, live: &BTreeMap<String, bool>) -> bool {
    let running =
        |address: &Option<String>| address.as_ref().and_then(|address| live.get(address)).copied().unwrap_or(false);
    match run.state {
        NodeState::Pending | NodeState::Ready | NodeState::Active => true,
        NodeState::Waiting => running(&run.terminal),
        _ => false,
    }
}

/// The additional worker slots this sample allows, and the occupancy observed
/// beside them. `slots_in_use` is reported for inspection and is not deducted
/// from `window`, because the sampled remaining resources already reflect it.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq)]
pub struct Capacity {
    pub host: Option<String>,
    pub window: u32,
    pub slots_in_use: u32,
    pub load1: f64,
    pub cpus: u32,
    pub cpu_free_percent: u8,
    pub available_bytes: u64,
}

/// `capacity` estimates how many more workers fit in the sampled remaining
/// resources: the smaller of the memory window (past the 2 GiB floor, 1 GiB per
/// worker) and the CPU window (past the CPU floor percentage, 1000 millicores
/// per worker). `slots_in_use` reports the larger of the recorded slots and the
/// sampled live terminal count without subtracting it from the window.
pub fn capacity(sample: &Sample, recorded_slots: u32) -> Capacity {
    let cpus = sample.cpus.max(1);
    let memory_window = u32::try_from(sample.available_bytes.saturating_sub(SAFETY_FLOOR_BYTES) / WORKER_RESERVE_BYTES)
        .unwrap_or(u32::MAX);
    let total_millicores = u64::from(cpus) * 1_000;
    let floor_millicores = total_millicores * u64::from(CPU_SAFETY_FLOOR_PERCENT) / 100;
    let free_millicores = total_millicores * u64::from(sample.cpu_free_percent) / 100;
    let cpu_window =
        u32::try_from(free_millicores.saturating_sub(floor_millicores) / WORKER_CPU_MILLICORES).unwrap_or(u32::MAX);
    Capacity {
        host: sample.host.clone(),
        window: memory_window.min(cpu_window),
        slots_in_use: recorded_slots.max(sample.live_run_terminals.unwrap_or(0)),
        load1: sample.load1,
        cpus,
        cpu_free_percent: sample.cpu_free_percent,
        available_bytes: sample.available_bytes,
    }
}

/// Why a ready leaf was not admitted. One reason per leaf, the one that
/// stopped it first.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HeldReason {
    StartupReconcilePending,
    ArtifactsNotAccepted,
    SampleUnavailable,
    ResourcePressure,
    WindowFull,
    WriteDomainConflict,
    ResourceConflict,
    /// A batch-selected leaf the graph does not list as startable: not ready,
    /// blocked by an undelivered dependency, or closed.
    DependencyNotReady,
    /// A batch item whose task key lies outside the caller's frozen dispatch scope.
    ScopeViolation,
    /// A batch item whose Agent cannot take its Worktree under the one-to-one
    /// binding rule; the holder is a batch sibling or an active Agent.
    WorktreeExclusivity,
    /// A batch item whose task key an active run already holds.
    TaskKeyHeld,
    /// A candidate whose declared write scope no known agent can claim.
    WriteScopeOutOfScope,
}

impl HeldReason {
    pub fn name(&self) -> &'static str {
        match self {
            HeldReason::StartupReconcilePending => "startup_reconcile_pending",
            HeldReason::ArtifactsNotAccepted => "artifacts_not_accepted",
            HeldReason::SampleUnavailable => "sample_unavailable",
            HeldReason::ResourcePressure => "resource_pressure",
            HeldReason::WindowFull => "window_full",
            HeldReason::WriteDomainConflict => "write_domain_conflict",
            HeldReason::ResourceConflict => "resource_conflict",
            HeldReason::DependencyNotReady => "dependency_not_ready",
            HeldReason::ScopeViolation => "scope_violation",
            HeldReason::WorktreeExclusivity => "worktree_exclusivity",
            HeldReason::TaskKeyHeld => "task_key_held",
            HeldReason::WriteScopeOutOfScope => "write_scope_out_of_scope",
        }
    }
}

/// A leaf that is ready and was not admitted, with the one reason and the
/// conflict that produced it when there is one.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Held {
    pub key: TaskKey,
    pub leaf: String,
    pub position: String,
    pub reason: HeldReason,
    pub detail: String,
    pub conflict: Option<Conflict>,
}

/// A leaf a pass would admit: everything the delegate call needs, and the slot
/// it would take. Read-only output; the pass creates no record.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Admission {
    pub key: TaskKey,
    pub repo_id: String,
    pub change: String,
    pub leaf: String,
    pub position: String,
    pub workspace_name: String,
    pub role: String,
    pub driver: Option<String>,
    pub patterns: Vec<String>,
    pub resources: Vec<String>,
    pub claim: ClaimSnapshot,
    pub slot: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reused_agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reuse_refused: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct LiveRun {
    pub run_id: String,
    pub attempt: u32,
    pub state: NodeState,
    pub change: String,
    pub leaf: String,
    pub key: TaskKey,
    pub repo_id: Option<String>,
    pub terminal: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Reclaim {
    pub run_id: String,
    pub attempt: u32,
    pub state: NodeState,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Person {
    pub run_id: String,
    pub attempt: u32,
    pub cause: String,
}

/// One change's verdict in a pass.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct TargetResult {
    pub repo_id: String,
    pub change: String,
    pub capacity: Option<Capacity>,
    pub ready: Vec<Admission>,
    pub not_admitted: Vec<Held>,
    /// The refusal that kept this change from admitting at all: an unreadable
    /// graph, unaccepted artifacts, the sample, or the startup reconcile.
    pub refusal: Option<Refusal>,
    /// Effective write scope per agent, so `graph::report` can name the agents
    /// that can claim each leaf and the leaves no agent can claim.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub agent_scopes: BTreeMap<String, WriteScope>,
}

/// What a pass decided. Read-only: nothing here is a record.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Plan {
    pub evaluated_ms: u64,
    pub targets: Vec<TargetResult>,
    pub direct_ready: Vec<Admission>,
    pub direct_not_admitted: Vec<Held>,
    pub runs: Vec<LiveRun>,
    pub reclaim: Vec<Reclaim>,
    pub awaiting_a_person: Vec<Person>,
}

impl Plan {
    pub fn admitted(&self) -> usize {
        self.targets.iter().map(|target| target.ready.len()).sum::<usize>() + self.direct_ready.len()
    }

    pub fn held(&self) -> usize {
        self.targets.iter().map(|target| target.not_admitted.len()).sum::<usize>() + self.direct_not_admitted.len()
    }

    pub fn admission_for(&self, key: &TaskKey) -> Option<&Admission> {
        self.targets
            .iter()
            .flat_map(|target| target.ready.iter())
            .chain(self.direct_ready.iter())
            .find(|admission| admission.key == *key)
    }
}

/// The change graph documents of one pass, by change name.
pub type Graphs = BTreeMap<String, Result<graph::GraphFacts, RpcError>>;

#[derive(Clone)]
struct Candidate {
    key: TaskKey,
    repo_id: String,
    change: String,
    leaf: String,
    claim: Claim,
    snapshot: ClaimSnapshot,
    since: u64,
    target: Option<usize>,
    position: String,
    workspace_name: String,
    role: String,
    driver: Option<String>,
}

impl Candidate {
    fn sort_key(&self) -> (u64, u8, String, String) {
        match &self.key {
            TaskKey::OpenSpec(change, leaf) => (self.since, 0, change.clone(), leaf.clone()),
            TaskKey::Direct(task_id) => (self.since, 1, String::new(), task_id.clone()),
        }
    }
}

/// The write-scope hold detail for one candidate, or `None` when it may pass:
/// the named agent's scope must cover the task, or when no agent is named any
/// known agent's scope may. Read-only agents (`Empty`) take no part, and an
/// empty scope map means no agent constraint applies.
fn write_scope_hold(facts: &Facts, agent_uuid: Option<&str>, task: &ClaimSnapshot) -> Option<String> {
    let scopes: Vec<&WriteScope> = match agent_uuid {
        Some(agent) => facts.agent_scopes.get(agent).into_iter().collect(),
        None => facts.agent_scopes.values().collect(),
    };
    let mut checked = 0usize;
    let mut violation: Option<WriteScopeViolation> = None;
    for scope in scopes {
        if matches!(scope, WriteScope::Empty) {
            continue;
        }
        checked += 1;
        match write_scope_covers(scope, task) {
            Ok(()) => return None,
            Err(found) => {
                let names_path = matches!(found, WriteScopeViolation::OutOfScope { .. });
                let already_named = matches!(violation, Some(WriteScopeViolation::OutOfScope { .. }));
                if violation.is_none() || (names_path && !already_named) {
                    violation = Some(found);
                }
            }
        }
    }
    (checked > 0).then(|| violation.map(|found| found.to_string())).flatten()
}

/// The pass's decision. Runs under the core state lock, performs no IO, and
/// writes nothing; the plan is its whole output.
pub fn plan(
    targets: &[Target],
    facts: &Facts,
    graphs: &Graphs,
    direct: &[DirectCandidate],
    sample: &Result<Sample, RpcError>,
) -> Plan {
    debug_assert!(crate::runtime::holding_state_lock(), "the admission plan runs under the core state lock");
    let mut plan = Plan {
        evaluated_ms: facts.now_ms,
        targets: targets
            .iter()
            .map(|target| TargetResult {
                repo_id: target.repo_id.clone(),
                change: target.change.clone(),
                capacity: None,
                ready: Vec::new(),
                not_admitted: Vec::new(),
                refusal: None,
                agent_scopes: facts.agent_scopes.clone(),
            })
            .collect(),
        direct_ready: Vec::new(),
        direct_not_admitted: Vec::new(),
        runs: facts
            .runs
            .iter()
            .map(|run| LiveRun {
                run_id: run.run_id.clone(),
                attempt: run.attempt,
                state: run.state,
                change: run.change.clone(),
                leaf: run.leaf.clone(),
                key: run.key.clone(),
                repo_id: facts.repo_of(run).cloned(),
                terminal: run.terminal.clone(),
            })
            .collect(),
        reclaim: facts
            .runs
            .iter()
            .filter(|run| run.state == NodeState::Verifying)
            .map(|run| Reclaim { run_id: run.run_id.clone(), attempt: run.attempt, state: run.state })
            .collect(),
        awaiting_a_person: facts
            .runs
            .iter()
            .filter(|run| run.state == NodeState::Waiting)
            .map(|run| Person {
                run_id: run.run_id.clone(),
                attempt: run.attempt,
                cause: run.cause.unwrap_or(ParkCause::Unspecified).name().to_string(),
            })
            .collect(),
    };

    if !facts.startup_reconciled {
        let detail = facts.startup_error.as_deref().map(|e| format!(": {e}")).unwrap_or_default();
        for (index, target) in targets.iter().enumerate() {
            plan.targets[index].refusal = Some(Refusal::of(&RpcError::new(
                KIND_STARTUP,
                format!(
                    "the startup reconcile of run records has not run, so no leaf of {} is admitted{detail}",
                    target.change
                ),
                "run `torcho doctor` to inspect startup errors or clear the recovery barrier",
            )));
        }
    }
    let capacity = match sample {
        Ok(sample) => Some(capacity(sample, facts.recorded_slots())),
        Err(_) => None,
    };
    for (index, target) in targets.iter().enumerate() {
        plan.targets[index].capacity = capacity.clone();
        if !facts.startup_reconciled {
            continue;
        }
        match graphs.get(&target.change) {
            Some(Ok(source)) => {
                if let Err(error) = &source.accepted {
                    plan.targets[index].refusal = Some(Refusal::of(error));
                }
            }
            Some(Err(error)) => plan.targets[index].refusal = Some(Refusal::of(error)),
            None => {
                plan.targets[index].refusal = Some(Refusal::of(&RpcError::new(
                    graph::KIND_UNREADABLE,
                    format!("no graph was read for change {}", target.change),
                    "read the change's task graph before deciding about its leaves",
                )));
            }
        }
    }

    let active = |key: &TaskKey| {
        facts.runs.iter().any(|run| {
            holds_claim(run.state)
                && if run.claims.is_empty() {
                    run.key == *key
                } else {
                    run.claims.iter().any(|claimed| claimed.key == *key)
                }
        })
    };
    let mut candidates: Vec<Candidate> = Vec::new();
    for (index, target) in targets.iter().enumerate() {
        let Some(Ok(source)) = graphs.get(&target.change) else { continue };
        for leaf in source.leaves.iter().filter(|leaf| graph::startable(leaf)) {
            let key = TaskKey::OpenSpec(target.change.clone(), leaf.id.clone());
            if active(&key) {
                continue;
            }
            let since = facts.ready_since.get(&key).copied().unwrap_or(facts.now_ms);
            let claim = Claim::of(leaf);
            candidates.push(Candidate {
                snapshot: ClaimSnapshot::from_graph(&claim),
                workspace_name: graph::checkout(leaf).ok().flatten().unwrap_or_else(|| leaf.position.clone()),
                role: leaf.task_role.clone().unwrap_or_else(|| "executor".to_string()),
                driver: leaf.driver.clone(),
                key,
                repo_id: target.repo_id.clone(),
                change: target.change.clone(),
                leaf: leaf.id.clone(),
                position: leaf.position.clone(),
                claim,
                since,
                target: Some(index),
            });
        }
    }
    for candidate in direct {
        let key = TaskKey::Direct(candidate.task_id.clone());
        if active(&key) {
            continue;
        }
        candidates.push(Candidate {
            position: candidate.claim.position.clone().unwrap_or_else(|| candidate.task_id.clone()),
            claim: candidate.claim.to_graph_claim(&candidate.task_id),
            snapshot: candidate.claim.clone(),
            key,
            repo_id: candidate.repo_id.clone(),
            change: String::new(),
            leaf: candidate.task_id.clone(),
            since: candidate.ready_since,
            target: None,
            workspace_name: candidate.workspace_name.clone(),
            role: "executor".to_string(),
            driver: None,
        });
    }
    candidates.sort_by_key(Candidate::sort_key);

    let mut admitted: Vec<Candidate> = Vec::new();
    for candidate in candidates {
        let refusal = candidate.target.and_then(|index| plan.targets[index].refusal.clone());
        let hold = |plan: &mut Plan, reason: HeldReason, detail: String, conflict: Option<Conflict>| {
            let held = Held {
                key: candidate.key.clone(),
                leaf: candidate.leaf.clone(),
                position: candidate.position.clone(),
                reason,
                detail,
                conflict,
            };
            match candidate.target {
                Some(index) => plan.targets[index].not_admitted.push(held),
                None => plan.direct_not_admitted.push(held),
            }
        };
        if !facts.startup_reconciled {
            hold(&mut plan, HeldReason::StartupReconcilePending, "the startup reconcile has not run".into(), None);
            continue;
        }
        if let Some(refusal) = &refusal {
            let reason = if refusal.kind == graph::KIND_UNACCEPTED {
                HeldReason::ArtifactsNotAccepted
            } else if refusal.kind == KIND_SAMPLE {
                HeldReason::SampleUnavailable
            } else {
                HeldReason::StartupReconcilePending
            };
            hold(&mut plan, reason, refusal.message.clone(), None);
            continue;
        }
        if let Some(detail) = write_scope_hold(facts, None, &candidate.snapshot) {
            hold(&mut plan, HeldReason::WriteScopeOutOfScope, detail, None);
            continue;
        }
        let Some(capacity) = capacity.clone() else {
            let detail = sample
                .as_ref()
                .err()
                .map(|error| error.message.clone())
                .unwrap_or_else(|| "the sample could not be taken".into());
            hold(&mut plan, HeldReason::SampleUnavailable, detail, None);
            continue;
        };
        if let Some(conflict) = first_conflict(&candidate, facts, &admitted) {
            let reason = match conflict.crash {
                graph::Crash::Resource { .. } => HeldReason::ResourceConflict,
                _ => HeldReason::WriteDomainConflict,
            };
            let detail = conflict.detail();
            hold(&mut plan, reason, detail, Some(conflict));
            continue;
        }
        if capacity.window == 0 {
            let memory_room = capacity.available_bytes.saturating_sub(SAFETY_FLOOR_BYTES) / WORKER_RESERVE_BYTES;
            let detail = if memory_room == 0 {
                format!(
                    "less than the {} MiB floor plus one {} MiB worker reserve is available",
                    SAFETY_FLOOR_BYTES >> 20,
                    WORKER_RESERVE_BYTES >> 20
                )
            } else {
                format!(
                    "less than the {CPU_SAFETY_FLOOR_PERCENT} percent CPU floor plus one {WORKER_CPU_MILLICORES} \
                     millicore worker budget is free on {} CPUs",
                    capacity.cpus
                )
            };
            hold(&mut plan, HeldReason::ResourcePressure, detail, None);
            continue;
        }
        let slot = admitted.len() as u32;
        if slot >= capacity.window {
            hold(&mut plan, HeldReason::WindowFull, format!("the window of {} is full", capacity.window), None);
            continue;
        }
        let (reused_agent_uuid, reuse_refused) = idle_reuse_fields(facts, &candidate.repo_id, &candidate.snapshot);
        let admission = Admission {
            key: candidate.key.clone(),
            repo_id: candidate.repo_id.clone(),
            change: candidate.change.clone(),
            leaf: candidate.leaf.clone(),
            position: candidate.position.clone(),
            workspace_name: candidate.workspace_name.clone(),
            role: candidate.role.clone(),
            driver: candidate.driver.clone(),
            patterns: candidate.snapshot.files.clone(),
            resources: candidate.snapshot.resources.clone(),
            claim: candidate.snapshot.clone(),
            slot,
            reused_agent_uuid,
            reuse_refused,
        };
        match candidate.target {
            Some(index) => plan.targets[index].ready.push(admission),
            None => plan.direct_ready.push(admission),
        }
        admitted.push(candidate);
    }
    plan
}

/// One step of a chain being admitted: its task key, graph leaf, and frozen claim.
#[derive(Clone, Debug, PartialEq)]
pub struct ChainClaim {
    pub key: TaskKey,
    pub leaf: String,
    pub position: String,
    pub claim: ClaimSnapshot,
}

fn run_claims(run: &RunFact) -> Vec<RunClaimFact> {
    if !run.claims.is_empty() {
        return run.claims.clone();
    }
    vec![RunClaimFact {
        key: run.key.clone(),
        leaf: run.leaf.clone(),
        position: run.claim.position.clone().unwrap_or_else(|| run.leaf.clone()),
        claim: run.claim.clone(),
    }]
}

/// Check one chain's claim union against every active run claim in the same
/// repository. The returned index is the chain step that intersects first.
pub fn chain_conflict(repo_id: &str, steps: &[ChainClaim], facts: &Facts) -> Option<(usize, Conflict)> {
    for run in &facts.runs {
        if !holds_claim(run.state) {
            continue;
        }
        let same_repo = facts.repo_of(run).is_none_or(|run_repo| run_repo == repo_id);
        if !same_repo {
            continue;
        }
        for claimed in run_claims(run) {
            let holder = claimed.claim.to_graph_claim(&claimed.leaf);
            let held = HeldBy::Run {
                run_id: run.run_id.clone(),
                attempt: run.attempt,
                state: run.state.name().to_string(),
                leaf: claimed.leaf.clone(),
                position: holder.position.clone(),
            };
            for (index, step) in steps.iter().enumerate() {
                let candidate = step.claim.to_graph_claim(&step.leaf);
                if let Some(conflict) = graph::conflict(&candidate, &holder, held.clone()) {
                    return Some((index, conflict));
                }
            }
        }
    }
    None
}

/// Check whether any chain step task key is already claimed by an active run.
pub fn chain_active_key(steps: &[ChainClaim], facts: &Facts) -> Option<(usize, String, u32)> {
    for run in &facts.runs {
        if !holds_claim(run.state) {
            continue;
        }
        for claimed in run_claims(run) {
            if let Some((index, _)) = steps.iter().enumerate().find(|(_, step)| step.key == claimed.key) {
                return Some((index, run.run_id.clone(), run.attempt));
            }
        }
    }
    None
}

fn first_conflict(candidate: &Candidate, facts: &Facts, admitted: &[Candidate]) -> Option<Conflict> {
    for run in &facts.runs {
        if !holds_claim(run.state) {
            continue;
        }
        let same_repo = facts.repo_of(run).is_none_or(|run_repo| run_repo == &candidate.repo_id);
        if !same_repo {
            continue;
        }
        for claimed in run_claims(run) {
            let holder = claimed.claim.to_graph_claim(&claimed.leaf);
            let held = HeldBy::Run {
                run_id: run.run_id.clone(),
                attempt: run.attempt,
                state: run.state.name().to_string(),
                leaf: claimed.leaf.clone(),
                position: holder.position.clone(),
            };
            if let Some(conflict) = graph::conflict(&candidate.claim, &holder, held) {
                return Some(conflict);
            }
        }
    }
    for holder in admitted {
        if holder.repo_id != candidate.repo_id {
            continue;
        }
        let held = match &holder.key {
            TaskKey::OpenSpec(_, leaf) => HeldBy::Leaf { leaf: leaf.clone(), position: holder.position.clone() },
            TaskKey::Direct(task_id) => HeldBy::Direct { task_id: task_id.clone(), position: holder.position.clone() },
        };
        if let Some(conflict) = graph::conflict(&candidate.claim, &holder.claim, held) {
            return Some(conflict);
        }
    }
    None
}

/// One explicitly selected member of a batch. The key addresses a graph
/// leaf (OpenSpec) or a direct task; the Agent and Worktree are the execution
/// identity the item wants to bind. Direct items carry their frozen claim.
#[derive(Clone, Debug, PartialEq)]
pub struct BatchItem {
    pub key: TaskKey,
    pub agent_uuid: String,
    pub worktree_uuid: String,
    pub read_only: bool,
    /// A Planner's coordination identity: it takes no execution slot and no
    /// task-key arbitration, but its planning output's write domain still
    /// arbitrates against every sibling and active run.
    pub planner: bool,
    pub claim: Option<ClaimSnapshot>,
}

/// An active Agent's recorded hold on a Worktree, copied under the state lock
/// for the one-to-one check. The batch never reads the store itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorktreeHolding {
    pub worktree_uuid: String,
    pub generation: u64,
    pub state: WorktreeBindingState,
    pub holder_agent_uuid: String,
}

/// One selected item the batch would reserve. Read-only output; the batch
/// creates no record until every item passes.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct BatchAdmission {
    pub admission: Admission,
    pub agent_uuid: String,
    pub worktree_uuid: String,
    pub exclusivity: ExclusivityDecision,
}

/// What a batch pass decided. All-or-nothing: `held` is empty exactly when
/// every item is in `admitted`; any hold leaves `admitted` empty so nothing
/// is reserved and the same request can retry once conditions change.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct BatchPlan {
    pub evaluated_ms: u64,
    pub capacity: Option<Capacity>,
    pub admitted: Vec<BatchAdmission>,
    pub held: Vec<Held>,
}

impl BatchPlan {
    pub fn admitted(&self) -> bool {
        self.held.is_empty()
    }
}

/// A frozen `item 128` scope a batch is checked against, and the change
/// names it admits for a `Change` scope.
#[derive(Clone, Debug, PartialEq)]
pub struct BatchScope<'a> {
    pub scope: &'a DispatchScope,
    pub change_members: BTreeSet<TaskKey>,
}

fn batch_held(
    key: &TaskKey,
    leaf: &str,
    position: &str,
    reason: HeldReason,
    detail: String,
    conflict: Option<Conflict>,
) -> Held {
    Held { key: key.clone(), leaf: leaf.to_string(), position: position.to_string(), reason, detail, conflict }
}

fn batch_scope_violation(item: &BatchItem, scope: Option<&BatchScope<'_>>) -> Option<String> {
    let scope = scope?;
    let inside = match scope.scope {
        DispatchScope::Task(member) => member.key == item.key,
        DispatchScope::TaskSet { members, .. } => members.iter().any(|member| member.key == item.key),
        DispatchScope::Change { change, .. } => {
            matches!(&item.key, TaskKey::OpenSpec(item_change, _) if item_change == change)
                && scope.change_members.contains(&item.key)
        }
    };
    (!inside).then(|| format!("task {:?} is outside the frozen dispatch scope", item.key))
}

/// Decide one batch of explicitly selected items. Runs under the core state
/// lock, performs no IO, and writes nothing. Unselected startable leaves of
/// the graph never become candidates and so take no slot. Every item is
/// evaluated and every failure is reported with its own reason, so a caller
/// sees each item's cause; a single failure empties `admitted`.
pub fn plan_batch(
    items: &[BatchItem],
    targets: &[Target],
    facts: &Facts,
    graphs: &Graphs,
    holdings: &[WorktreeHolding],
    scope: Option<&BatchScope<'_>>,
    sample: &Result<Sample, RpcError>,
) -> BatchPlan {
    debug_assert!(crate::runtime::holding_state_lock(), "the batch admission plan runs under the core state lock");
    let mut plan = BatchPlan {
        evaluated_ms: facts.now_ms,
        capacity: sample.as_ref().ok().map(|sample| capacity(sample, facts.recorded_slots())),
        admitted: Vec::new(),
        held: Vec::new(),
    };

    // Resolve every selected item to a candidate against the full graph, so
    // dependency context is preserved and a missing leaf is a named refusal.
    let mut candidates: Vec<Candidate> = Vec::with_capacity(items.len());
    let mut candidate_positions: Vec<String> = Vec::with_capacity(items.len());
    for item in items {
        let (leaf, position, repo_id, change) = match &item.key {
            TaskKey::OpenSpec(change, leaf_id) => {
                let Some(target) = targets.iter().find(|target| target.change == *change) else {
                    plan.held.push(batch_held(
                        &item.key,
                        leaf_id,
                        leaf_id,
                        HeldReason::DependencyNotReady,
                        format!("change {change} has no graph target in this batch"),
                        None,
                    ));
                    continue;
                };
                let graph = match graphs.get(change) {
                    Some(Ok(graph)) => graph,
                    Some(Err(error)) => {
                        plan.held.push(batch_held(
                            &item.key,
                            leaf_id,
                            leaf_id,
                            HeldReason::DependencyNotReady,
                            error.message.clone(),
                            None,
                        ));
                        continue;
                    }
                    None => {
                        plan.held.push(batch_held(
                            &item.key,
                            leaf_id,
                            leaf_id,
                            HeldReason::DependencyNotReady,
                            format!("no graph was read for change {change}"),
                            None,
                        ));
                        continue;
                    }
                };
                if let Err(error) = &graph.accepted {
                    plan.held.push(batch_held(
                        &item.key,
                        leaf_id,
                        leaf_id,
                        HeldReason::ArtifactsNotAccepted,
                        error.message.clone(),
                        None,
                    ));
                    continue;
                }
                let Some(leaf) = graph.leaves.iter().find(|leaf| leaf.id == *leaf_id) else {
                    plan.held.push(batch_held(
                        &item.key,
                        leaf_id,
                        leaf_id,
                        HeldReason::DependencyNotReady,
                        format!("leaf {leaf_id} is not in the graph of change {change}"),
                        None,
                    ));
                    continue;
                };
                if !graph::startable(leaf) {
                    let blockers = leaf
                        .entry
                        .blocked_by
                        .iter()
                        .map(|blocker| blocker.dependency.as_str())
                        .collect::<Vec<_>>()
                        .join(", ");
                    let detail = if leaf.delivery.closed {
                        format!("leaf {leaf_id} is closed")
                    } else if blockers.is_empty() {
                        format!("leaf {leaf_id} is not ready")
                    } else {
                        format!("leaf {leaf_id} is blocked by {blockers}")
                    };
                    plan.held.push(batch_held(
                        &item.key,
                        leaf_id,
                        &leaf.position,
                        HeldReason::DependencyNotReady,
                        detail,
                        None,
                    ));
                    continue;
                }
                (Some(leaf.clone()), leaf.position.clone(), target.repo_id.clone(), change.clone())
            }
            TaskKey::Direct(task_id) => {
                let repo_id = targets.first().map(|target| target.repo_id.clone()).unwrap_or_default();
                (None, task_id.clone(), repo_id, String::new())
            }
        };
        let leaf_id = leaf.as_ref().map(|leaf| leaf.id.clone()).unwrap_or_else(|| position.clone());
        if let Some(detail) = batch_scope_violation(item, scope) {
            plan.held.push(batch_held(&item.key, &leaf_id, &position, HeldReason::ScopeViolation, detail, None));
            continue;
        }
        // A task selected twice would hand one leaf to two Agents; the second
        // selection is reported against the sibling that holds the key.
        if candidates.iter().any(|seen| seen.key == item.key) {
            plan.held.push(batch_held(
                &item.key,
                &leaf_id,
                &position,
                HeldReason::TaskKeyHeld,
                format!("task {:?} is selected twice in this batch", item.key),
                None,
            ));
            continue;
        }
        if !item.planner {
            let held_by = facts.runs.iter().find(|run| {
                holds_claim(run.state)
                    && if run.claims.is_empty() {
                        run.key == item.key
                    } else {
                        run.claims.iter().any(|claimed| claimed.key == item.key)
                    }
            });
            if let Some(run) = held_by {
                let detail = format!(
                    "task {:?} is held by run {} attempt {} ({})",
                    item.key,
                    run.run_id,
                    run.attempt,
                    run.state.name()
                );
                plan.held.push(batch_held(&item.key, &leaf_id, &position, HeldReason::TaskKeyHeld, detail, None));
                continue;
            }
        }
        let (claim, snapshot) = match &leaf {
            Some(leaf) => {
                let claim = Claim::of(leaf);
                let snapshot = ClaimSnapshot::from_graph(&claim);
                (claim, snapshot)
            }
            None => {
                let Some(snapshot) = &item.claim else {
                    plan.held.push(batch_held(
                        &item.key,
                        &leaf_id,
                        &position,
                        HeldReason::DependencyNotReady,
                        "direct task carries no frozen claim".into(),
                        None,
                    ));
                    continue;
                };
                (snapshot.to_graph_claim(&position), snapshot.clone())
            }
        };
        let since = facts.ready_since.get(&item.key).copied().unwrap_or(facts.now_ms);
        candidates.push(Candidate {
            key: item.key.clone(),
            repo_id,
            change,
            leaf: leaf.as_ref().map(|leaf| leaf.id.clone()).unwrap_or_else(|| position.clone()),
            claim,
            snapshot,
            since,
            target: None,
            position: position.clone(),
            workspace_name: leaf
                .as_ref()
                .and_then(|leaf| graph::checkout(leaf).ok().flatten())
                .unwrap_or_else(|| position.clone()),
            role: leaf.as_ref().and_then(|leaf| leaf.task_role.clone()).unwrap_or_else(|| "executor".to_string()),
            driver: leaf.as_ref().and_then(|leaf| leaf.driver.clone()),
        });
        candidate_positions.push(position);
    }
    if !plan.held.is_empty() {
        return plan;
    }

    if !facts.startup_reconciled {
        let detail = facts.startup_error.as_deref().map(|error| format!(": {error}")).unwrap_or_default();
        for (index, candidate) in candidates.iter().enumerate() {
            plan.held.push(batch_held(
                &candidate.key,
                &candidate.leaf,
                &candidate_positions[index],
                HeldReason::StartupReconcilePending,
                format!("the startup reconcile of run records has not run{detail}"),
                None,
            ));
        }
        return plan;
    }
    let Some(capacity) = plan.capacity.clone() else {
        let detail = sample
            .as_ref()
            .err()
            .map(|error| error.message.clone())
            .unwrap_or_else(|| "the sample could not be taken".to_string());
        for (index, candidate) in candidates.iter().enumerate() {
            plan.held.push(batch_held(
                &candidate.key,
                &candidate.leaf,
                &candidate_positions[index],
                HeldReason::SampleUnavailable,
                detail.clone(),
                None,
            ));
        }
        return plan;
    };

    // Phase one: per-item arbitration against active runs, batch siblings, and
    // the Worktree one-to-one rule. Every item is checked so each gets a cause.
    // `candidates` is index-aligned with `items`: the early return above
    // guarantees every item resolved to exactly one candidate.
    let executing: Vec<usize> =
        items.iter().enumerate().filter(|(_, item)| !item.planner).map(|(index, _)| index).collect();
    let mut sibling_claims: Vec<Candidate> = Vec::new();
    let mut sibling_worktrees: BTreeMap<&str, &str> = BTreeMap::new();
    let mut agents_worktrees: BTreeMap<&str, &str> = BTreeMap::new();
    for (index, candidate) in candidates.iter().enumerate() {
        let item = &items[index];
        let position = &candidate_positions[index];
        if let Some(detail) = write_scope_hold(facts, Some(item.agent_uuid.as_str()), &candidate.snapshot) {
            plan.held.push(batch_held(
                &candidate.key,
                &candidate.leaf,
                position,
                HeldReason::WriteScopeOutOfScope,
                detail,
                None,
            ));
            continue;
        }
        if let Some(conflict) = first_conflict(candidate, facts, &sibling_claims) {
            let reason = match conflict.crash {
                graph::Crash::Resource { .. } => HeldReason::ResourceConflict,
                _ => HeldReason::WriteDomainConflict,
            };
            plan.held.push(batch_held(
                &candidate.key,
                &candidate.leaf,
                position,
                reason,
                conflict.detail(),
                Some(conflict),
            ));
        }
        if !item.read_only {
            match sibling_worktrees.get(item.worktree_uuid.as_str()) {
                Some(holder_agent) => {
                    let detail = if *holder_agent == item.agent_uuid {
                        format!(
                            "two batch items bind worktree {} to the same agent {}; parallel batch items require distinct worktrees",
                            item.worktree_uuid, item.agent_uuid
                        )
                    } else {
                        format!(
                            "two batch items bind worktree {} to agents {holder_agent} and {}",
                            item.worktree_uuid, item.agent_uuid
                        )
                    };
                    plan.held.push(batch_held(
                        &candidate.key,
                        &candidate.leaf,
                        position,
                        HeldReason::WorktreeExclusivity,
                        detail,
                        None,
                    ));
                }
                None => {
                    sibling_worktrees.insert(item.worktree_uuid.as_str(), item.agent_uuid.as_str());
                }
            }
            if let Some(previous) = agents_worktrees.insert(item.agent_uuid.as_str(), item.worktree_uuid.as_str()) {
                if previous != item.worktree_uuid {
                    plan.held.push(batch_held(
                        &candidate.key,
                        &candidate.leaf,
                        position,
                        HeldReason::WorktreeExclusivity,
                        format!(
                            "agent {} is bound to two worktrees in this batch: {previous} and {}",
                            item.agent_uuid, item.worktree_uuid
                        ),
                        None,
                    ));
                }
            }
            if let Some(other) = holdings.iter().find(|holding| {
                !holding.holder_agent_uuid.is_empty()
                    && holding.holder_agent_uuid == item.agent_uuid
                    && holding.worktree_uuid != item.worktree_uuid
            }) {
                plan.held.push(batch_held(
                    &candidate.key,
                    &candidate.leaf,
                    position,
                    HeldReason::WorktreeExclusivity,
                    format!(
                        "agent {} already holds worktree {} ({:?}); cannot bind {}",
                        item.agent_uuid, other.worktree_uuid, other.state, item.worktree_uuid
                    ),
                    None,
                ));
            }
        }
        // A holding names a released Worktree when its holder is blank; that
        // is the retained-after-exit shape BindAgent binds.
        let holding = holdings.iter().find(|holding| holding.worktree_uuid == item.worktree_uuid);
        let exclusivity = check_worktree_exclusivity(&WorktreeExclusivityInput {
            worktree_uuid: &item.worktree_uuid,
            generation: holding.map(|holding| holding.generation).unwrap_or(0),
            state: holding.map(|holding| holding.state).unwrap_or(WorktreeBindingState::Ready),
            current_holder_agent_uuid: holding.and_then(|holding| {
                (!holding.holder_agent_uuid.is_empty()).then_some(holding.holder_agent_uuid.as_str())
            }),
            candidate_agent_uuid: &item.agent_uuid,
            shared_write_domain: candidate.snapshot.scope == ClaimScope::WholeRepository,
            read_only: item.read_only,
        });
        match exclusivity {
            Ok(exclusivity) if plan.held.iter().all(|held| held.key != candidate.key) => {
                let (reused_agent_uuid, reuse_refused) =
                    idle_reuse_fields(facts, &candidate.repo_id, &candidate.snapshot);
                plan.admitted.push(BatchAdmission {
                    admission: Admission {
                        key: candidate.key.clone(),
                        repo_id: candidate.repo_id.clone(),
                        change: candidate.change.clone(),
                        leaf: candidate.leaf.clone(),
                        position: candidate.position.clone(),
                        workspace_name: candidate.workspace_name.clone(),
                        role: candidate.role.clone(),
                        driver: candidate.driver.clone(),
                        patterns: candidate.snapshot.files.clone(),
                        resources: candidate.snapshot.resources.clone(),
                        claim: candidate.snapshot.clone(),
                        slot: 0,
                        reused_agent_uuid,
                        reuse_refused,
                    },
                    agent_uuid: item.agent_uuid.clone(),
                    worktree_uuid: item.worktree_uuid.clone(),
                    exclusivity,
                });
            }
            Ok(_) => {}
            Err(error) => {
                plan.held.push(batch_held(
                    &candidate.key,
                    &candidate.leaf,
                    position,
                    HeldReason::WorktreeExclusivity,
                    error.message,
                    None,
                ));
            }
        }
        sibling_claims.push(candidate.clone());
    }
    if !plan.held.is_empty() {
        plan.admitted.clear();
        return plan;
    }

    // Phase two: the whole batch must fit at once. No subset starts and no
    // item queues; the window is the shared one with no bypass.
    let executing_count = executing.len() as u32;
    if capacity.window == 0 {
        let memory_room = capacity.available_bytes.saturating_sub(SAFETY_FLOOR_BYTES) / WORKER_RESERVE_BYTES;
        let detail = if memory_room == 0 {
            format!(
                "less than the {} MiB floor plus one {} MiB worker reserve is available",
                SAFETY_FLOOR_BYTES >> 20,
                WORKER_RESERVE_BYTES >> 20
            )
        } else {
            format!(
                "less than the {CPU_SAFETY_FLOOR_PERCENT} percent CPU floor plus one {WORKER_CPU_MILLICORES} millicore worker budget is free on {} CPUs",
                capacity.cpus
            )
        };
        for (index, candidate) in candidates.iter().enumerate() {
            plan.held.push(batch_held(
                &candidate.key,
                &candidate.leaf,
                &candidate_positions[index],
                HeldReason::ResourcePressure,
                detail.clone(),
                None,
            ));
        }
        plan.admitted.clear();
        return plan;
    }
    if executing_count > capacity.window {
        let detail =
            format!("the batch needs {executing_count} slots but the window holds {} for this host", capacity.window);
        for (index, candidate) in candidates.iter().enumerate() {
            plan.held.push(batch_held(
                &candidate.key,
                &candidate.leaf,
                &candidate_positions[index],
                HeldReason::WindowFull,
                detail.clone(),
                None,
            ));
        }
        plan.admitted.clear();
        return plan;
    }
    let mut slot = 0u32;
    for (index, admission) in plan.admitted.iter_mut().enumerate() {
        if executing.contains(&index) {
            admission.admission.slot = slot;
            slot += 1;
        }
    }
    plan
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartialScopeMember<'a> {
    pub member_id: &'a str,
    pub grantee: &'a Principal,
    pub action: &'a str,
    pub scope: &'a str,
    pub domain: crate::orchestration::authority::AuthorityDomain,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum MemberAuthorityOutcome {
    Admitted {
        member_id: String,
        grant_id: String,
    },
    AskHold {
        member_id: String,
        wait_reason: String,
        wait_owner: Option<Principal>,
        domain: crate::orchestration::authority::AuthorityDomain,
        action: String,
        scope: String,
    },
    Denied {
        member_id: String,
        error_kind: String,
        reason: String,
    },
}

/// Read-only authority evaluation for `torcho-dispatch-scope` partial-scope holds.
/// Only blocked `Ask` members park with `needs_authority`; `Deny` members fail
/// with `permission_denied`; neither widens any other member's scope.
pub fn evaluate_partial_scope_authority(
    store: &AuthorityStore,
    members: &[PartialScopeMember<'_>],
    now_ms: u64,
) -> Vec<MemberAuthorityOutcome> {
    members
        .iter()
        .map(|member| match store.evaluate(member.grantee, member.action, member.scope, member.domain, None, now_ms) {
            GateDecision::Allow { grant_id, .. } => {
                MemberAuthorityOutcome::Admitted { member_id: member.member_id.into(), grant_id }
            }
            GateDecision::Ask { wait_reason, wait_owner, domain, action, scope } => MemberAuthorityOutcome::AskHold {
                member_id: member.member_id.into(),
                wait_reason,
                wait_owner,
                domain,
                action,
                scope,
            },
            GateDecision::Deny { error_kind, reason, .. } => {
                MemberAuthorityOutcome::Denied { member_id: member.member_id.into(), error_kind, reason }
            }
        })
        .collect()
}

/// Validates strict-proper-subset (`child ⊂ parent`) attenuation at admission.
pub fn validate_admission_attenuation(
    store: &AuthorityStore,
    parent_grant_id: &str,
    child_grant: &PermissionGrant,
    now_ms: u64,
) -> Result<(), RpcError> {
    let Some(parent) = store.grant(parent_grant_id) else {
        return Err(RpcError::new(
            crate::orchestration::authority::KIND_ATTENUATION_VIOLATION,
            format!("parent grant {parent_grant_id:?} not found"),
            "admit child grants only from an active parent grant",
        ));
    };
    validate_attenuation(parent, child_grant, now_ms)
}

#[derive(Clone, Debug)]
pub struct RoleSwitchRequest<'a> {
    pub actor: &'a Principal,
    pub target_agent: &'a Principal,
    pub parent_grant_id: &'a str,
    pub new_grant_id: &'a str,
    pub template: &'a ResolvedRoleTemplate,
    pub scope: &'a str,
    pub expires_at_ms: Option<u64>,
    pub budget_limit: Option<u64>,
    pub identity_prompt_override: Option<&'a str>,
    pub worktree_uuid: Option<&'a str>,
    pub node_attempt: Option<u32>,
    pub now_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoleSwitchReceipt {
    pub revoked_grants: Vec<String>,
    pub new_grant_id: String,
    pub derived_prompt: String,
    pub worktree_uuid_preserved: Option<String>,
    pub node_attempt_preserved: Option<u32>,
}

/// Atomically switches a running agent's role: validates actor authority and
/// strict-proper-subset expansion (`child ⊂ parent`) before mutating state,
/// cascade-revokes previous grants and their derived children, inserts the new
/// grant, refreshes the one-way derived prompt, and preserves `worktreeUUID`
/// and `Node` `attempt`.
pub fn switch_agent_role_atomic(
    store: &mut AuthorityStore,
    req: &RoleSwitchRequest<'_>,
) -> Result<RoleSwitchReceipt, RpcError> {
    let Some(parent) = store.grant(req.parent_grant_id).cloned() else {
        return Err(permission_denied_error(format!("parent grant {:?} not found", req.parent_grant_id)));
    };
    match store.evaluate(req.actor, "role:switch_child", req.scope, parent.domain, None, req.now_ms) {
        GateDecision::Allow { .. } => {}
        GateDecision::Ask { wait_owner, .. } => {
            return Err(RpcError::new(
                crate::orchestration::authority::KIND_NEEDS_AUTHORITY,
                format!("role:switch_child requires approval (wait_owner={wait_owner:?})"),
                "obtain approval from a principal holding role:switch_child=allow",
            ));
        }
        GateDecision::Deny { reason, .. } => return Err(permission_denied_error(reason)),
    }

    let new_grant = expand_against_parent(
        req.template,
        &parent,
        req.new_grant_id,
        req.target_agent.clone(),
        req.scope,
        req.expires_at_ms,
        req.budget_limit,
        req.now_ms,
    )?;

    let old_grant_ids: Vec<String> = store.snapshot_for(req.target_agent, req.now_ms).active_grant_ids;
    let mut revoked_grants = Vec::new();
    for old_id in old_grant_ids {
        if let Ok(outcome) = store.revoke_grant(&old_id) {
            for id in outcome.revoked_grants {
                if !revoked_grants.contains(&id) {
                    revoked_grants.push(id);
                }
            }
        }
    }

    store.issue_derived_grant(new_grant, req.now_ms)?;
    let snapshot = store.snapshot_for(req.target_agent, req.now_ms);
    let prompt_framing = req.identity_prompt_override.or(req.template.identity_prompt.as_deref());
    let derived_prompt = render_permission_prompt(&snapshot, prompt_framing);

    Ok(RoleSwitchReceipt {
        revoked_grants,
        new_grant_id: req.new_grant_id.into(),
        derived_prompt,
        worktree_uuid_preserved: req.worktree_uuid.map(str::to_string),
        node_attempt_preserved: req.node_attempt,
    })
}

pub fn role_switch_notification(
    role_name: &str,
    new_grant_id: &str,
    revoked_count: usize,
    derived_prompt: &str,
) -> String {
    format!(
        "[torcho] role switched to {role_name} (new grant {new_grant_id}, revoked {revoked_count} old grant(s)). Keep your existing context and follow the updated role prompt and permissions:\n{derived_prompt}"
    )
}

pub fn role_switch_confirmation(target: &str, role_name: &str, delivered: bool, error: Option<&str>) -> String {
    if delivered {
        format!("Role switched to {role_name}; new role prompt and role-switch notification sent to {target}.")
    } else {
        let reason = error.unwrap_or("unknown delivery error");
        format!(
            "Role switched to {role_name}, permissions are active, but role-switch notification was not delivered to {target}: {reason}."
        )
    }
}

#[cfg(test)]
mod tests;
