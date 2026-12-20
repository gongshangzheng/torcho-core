//! Orchestration method handlers: the wire boundary for the workspace,
//! lease, run, and graph methods. Each handler resolves the caller's role
//! (child 4), checks it, and calls the shipped function named in the child
//! design's method table. Decisions stay in the orchestration modules;
//! this file only gathers facts, calls, and persists.

use super::*;
use crate::orchestration::graph;
use crate::orchestration::leases::{ApplyOutcome, Facts as LeaseFacts, Request, Store, TerminalFacts, TerminalState};
use crate::orchestration::roles::{Operation, Role, WorkRole};
use crate::orchestration::run::transition::Observed;
use crate::orchestration::run::{Event, Run, State as RunState};
use crate::orchestration::types::{LeaseMode, Verification};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

fn orch_dir(core: &Core) -> PathBuf {
    core.paths.state.join(crate::orchestration::DIR)
}

fn store(core: &Core) -> Store {
    Store::new(&orch_dir(core))
}

fn hydrate_runs(core: &Core) -> Result<(), RpcError> {
    core.lock().orchestration.hydrate_runs()
}

fn hydrate_run(core: &Core, run_id: &str, attempt: u32) -> Result<(), RpcError> {
    core.lock().orchestration.hydrate_run(run_id, attempt)
}

fn wire<T: serde::Serialize>(value: &T) -> String {
    serde_json::to_value(value).ok().and_then(|v| v.as_str().map(str::to_string)).unwrap_or_default()
}

fn lease_view(record: &crate::orchestration::types::LeaseRecord) -> LeaseView {
    LeaseView {
        lease_id: record.lease_id.clone(),
        generation: record.generation,
        capability_digest: record.capability_digest.clone(),
        workspace_id: record.workspace_id.clone(),
        path: record.path.clone(),
        terminal: record.terminal.clone(),
        pid: record.pid,
        started_ms: record.started_ms,
        mode: wire(&record.mode),
        created_ms: record.created_ms,
        expires_ms: record.expires_ms,
        verification: wire(&record.verification),
        blocked: record.blocked.clone(),
    }
}

fn workspace_view(record: &crate::orchestration::types::WorkspaceRecord) -> WorkspaceView {
    WorkspaceView {
        workspace_id: record.workspace_id.clone(),
        generation: record.generation,
        repo_id: record.repo_id.clone(),
        path: record.path.clone(),
        branch: record.branch.clone(),
        created_ms: record.created_ms,
        common_dir: record.common_dir.clone(),
        name: record.name.clone(),
    }
}

fn handover_view(st: Option<&crate::runtime::State>, record: &Run) -> Option<HandoverView> {
    let ws =
        st.and_then(|s| record.workspace_id.as_deref().and_then(|id| s.orchestration.workspaces.workspaces.get(id)));
    let lease_status = st.and_then(|s| {
        record.lease_id.as_deref().and_then(|id| s.orchestration.leases.leases.get(id)).map(|l| wire(&l.verification))
    });
    let pending =
        st.is_some_and(|s| crate::orchestration::run::is_pending_handover(record, &s.orchestration.workspaces));
    let h = match &record.handover {
        Some(h) => h.clone(),
        None if pending => crate::orchestration::run::Handover {
            reason: if matches!(record.state, RunState::Settled | RunState::Verified) {
                "parent_exited_unreaped".into()
            } else {
                "orphaned".into()
            },
            recorded_ms: record.updated_ms,
            workspace_path: ws.map(|w| w.path.clone()),
            branch: ws.map(|w| w.branch.clone()),
            superseded_by_run_id: None,
        },
        None => return None,
    };
    let last_exit = if record.last_exit.observed_ms.is_some()
        || record.last_exit.code.is_some()
        || record.last_exit.signal.is_some()
        || record.last_exit.reason.is_some()
    {
        serde_json::to_value(&record.last_exit).ok()
    } else {
        None
    };
    Some(HandoverView {
        reason: h.reason,
        recorded_ms: h.recorded_ms,
        workspace_id: record.workspace_id.clone(),
        workspace_path: h.workspace_path.or_else(|| ws.map(|w| w.path.clone())),
        branch: h.branch.or_else(|| ws.map(|w| w.branch.clone())),
        last_exit,
        report_status: wire(&record.report.status),
        report_location: record.report.location.clone(),
        lease_status,
        superseded_by_run_id: h.superseded_by_run_id,
    })
}

fn evidence_view(evidence: &crate::orchestration::run::Evidence) -> EvidenceView {
    EvidenceView { recorded: evidence.recorded, commit: evidence.commit.clone(), recorded_ms: evidence.recorded_ms }
}

fn chain_view(record: &Run) -> Option<ChainView> {
    let chain = record.chain.as_ref()?;
    let complete = record.chain_complete();
    let current = (!complete).then_some(chain.current.min(chain.steps.len()));
    let steps = chain
        .steps
        .iter()
        .enumerate()
        .map(|(index, step)| {
            let direct = step.task.is_direct();
            ChainStepView {
                index,
                source: step.task.source.name().to_string(),
                change: (!direct).then(|| step.task.change.clone()),
                leaf: (!direct).then(|| step.task.leaf.clone()),
                task_id: direct.then(|| step.task.leaf.clone()),
                title: step.task.title.clone(),
                state: step.state.name().to_string(),
                claim: step.claim.clone(),
                acceptance: step.acceptance.clone(),
                evidence: evidence_view(&step.evidence),
                outcomes: step
                    .outcomes
                    .iter()
                    .map(|outcome| AcceptanceOutcomeView {
                        command: outcome.command.clone(),
                        exit_code: outcome.exit_code,
                    })
                    .collect(),
                final_text: step.final_text.clone(),
                prompt_sent_ms: step.prompt_sent_ms,
            }
        })
        .collect();
    Some(ChainView {
        step_count: chain.steps.len(),
        verified_count: record.chain_verified_count(),
        current,
        complete,
        completed_ms: chain.completed_ms,
        steps,
    })
}

fn chain_progress_view(record: &Run) -> Option<ChainProgressView> {
    let chain = record.chain.as_ref()?;
    let complete = record.chain_complete();
    let current = (!complete).then_some(chain.current.min(chain.steps.len()));
    let step = current.and_then(|index| chain.steps.get(index));
    Some(ChainProgressView {
        completed: record.chain_verified_count(),
        total: chain.steps.len(),
        current,
        current_state: step.map(|step| step.state.name().to_string()),
        current_task: step.map(|step| step.task.leaf.clone()),
        complete,
    })
}

fn run_view_in_state(st: Option<&crate::runtime::State>, record: &Run) -> RunView {
    RunView {
        run_id: record.run_id.clone(),
        attempt: record.attempt,
        state: wire(&record.state),
        role: record.role.clone(),
        work_role: record.work_role.clone().expect("loaded runs carry a work_role"),
        acceptance: record.acceptance.clone(),
        survival: wire(&record.survival),
        reclaim_policy: wire(&record.reclaim_policy),
        terminal: record.terminal.clone(),
        workspace_id: record.workspace_id.clone(),
        lease_id: record.lease_id.clone(),
        machine: record.machine.clone(),
        change: record.task.change.clone(),
        leaf: record.task.leaf.clone(),
        source: record.task.is_direct().then(|| record.task.source.name().to_string()),
        task_id: record.task.is_direct().then(|| record.task.leaf.clone()),
        title: record.task.title.clone(),
        claim: record.claim.clone(),
        park_reason: record.park_reason.as_ref().and_then(|p| serde_json::to_value(p).ok()),
        report_status: wire(&record.report.status),
        report_location: record.report.location.clone(),
        outcome: record.outcome.as_ref().map(wire),
        parent_terminal: record.parent_terminal.clone(),
        parent_exited_ms: record.parent_exited_ms,
        handover: handover_view(st, record),
        rounds: record
            .rounds
            .iter()
            .map(|r| RoundView {
                round: r.round,
                state: r.state.clone(),
                ended_ms: r.ended_ms,
                final_text: r.final_text.clone(),
                delivered_ms: r.delivered_ms,
            })
            .collect(),
        chain: chain_view(record),
    }
}

fn run_view(record: &Run) -> RunView {
    run_view_in_state(None, record)
}

fn invoking_run<'a>(st: &'a crate::runtime::State, token: Option<&str>, generation: Option<u64>) -> Option<&'a Run> {
    let token = token?;
    st.orchestration.runs.runs.values().find(|record| {
        !record.state.is_terminal()
            && crate::orchestration::identity::owns(&st.orchestration.leases, record, Some(token), generation)
    })
}

fn run_role_from_capability(
    st: &crate::runtime::State,
    token: Option<&str>,
    generation: Option<u64>,
) -> Result<Option<Role>, RpcError> {
    invoking_run(st, token, generation).map(crate::orchestration::roles::recorded_role).transpose()
}

fn run_work_role_from_capability(
    st: &crate::runtime::State,
    token: Option<&str>,
    generation: Option<u64>,
) -> Result<Option<WorkRole>, RpcError> {
    invoking_run(st, token, generation).map(crate::orchestration::roles::recorded_work_role).transpose()
}

fn caller_suppresses_coordinator(st: &crate::runtime::State, caller: Option<&str>) -> Result<bool, RpcError> {
    let Some(caller) = caller else { return Ok(false) };
    let Some((run_id, attempt)) = crate::orchestration::roles::active_run_for_terminal(&st.orchestration.runs, caller)
    else {
        return Ok(false);
    };
    let Some(record) = st.orchestration.runs.get(&run_id, attempt) else { return Ok(false) };
    Ok(crate::orchestration::roles::recorded_role(record)? != Role::Coordinator)
}

fn gate(
    core: &Core,
    coordinator_token: Option<&str>,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
    caller: Option<&str>,
    operation: Operation,
) -> Result<Role, RpcError> {
    let bound_role = {
        let st = core.lock();
        match run_role_from_capability(&st, run_capability, run_generation)? {
            Some(role) => Some(role),
            None if caller_suppresses_coordinator(&st, caller)? => Some(Role::Worker),
            None => None,
        }
    };
    let role = match bound_role {
        Some(role) => role,
        None if crate::orchestration::identity::coordinator(core, coordinator_token) => Role::Coordinator,
        None => Role::Worker,
    };
    crate::orchestration::roles::decide(role, operation)?;
    Ok(role)
}

/// Persist what the handler changed and publish the documents for it: the
/// one place a mutating handler ends, so publication happens on phase and
/// classification changes only.
async fn save(core: &Core) -> Result<(), RpcError> {
    {
        let mut st = core.lock();
        st.orchestration.save_dirty();
        crate::orchestration::docs::publish(core, &mut st);
    }
    core.flush_saved().await
}

fn terminal_facts(st: &crate::runtime::State, address: &str) -> Option<TerminalFacts> {
    let terminal = st.reg.terminals.values().find(|t| t.address == address)?;
    Some(TerminalFacts {
        address: terminal.address.clone(),
        state: if terminal.is_live() { TerminalState::Live } else { TerminalState::Finished },
        pid: terminal.pid.unwrap_or(0),
        started_ms: terminal.created_ms,
        exit_code: terminal.exit_code,
        signal: terminal.signal,
    })
}

fn not_found(what: &str, id: &str) -> RpcError {
    RpcError::new(
        "not_found",
        format!("no {what} {id}"),
        "run `torcho ls` and `torcho workspace ls` to see what exists".to_string(),
    )
}

mod delegate;
mod lease;
mod role_mount;
mod run;
mod swarm;
mod terminal_io;
mod window;
mod workspace;

pub(in crate::api) use delegate::*;
pub(in crate::api) use lease::*;
pub(in crate::api) use run::*;
pub(in crate::api) use swarm::*;
pub(in crate::api) use terminal_io::*;
pub(in crate::api) use workspace::*;

pub(super) enum ReservationKind {
    Creating,
    Removing,
    Reserving,
}

pub(super) struct WorkspaceReservation {
    core: Arc<Core>,
    kind: ReservationKind,
    key: String,
    armed: bool,
}

impl WorkspaceReservation {
    pub(super) fn new(core: Arc<Core>, kind: ReservationKind, key: String) -> Self {
        Self { core, kind, key, armed: true }
    }

    pub(super) fn release(mut self, st: &mut crate::runtime::State) {
        self.remove_from(st);
        self.armed = false;
    }

    fn remove_from(&self, st: &mut crate::runtime::State) {
        match self.kind {
            ReservationKind::Creating => {
                st.orchestration.workspaces.creating_workspaces.remove(&self.key);
            }
            ReservationKind::Removing => {
                st.orchestration.workspaces.removing_workspaces.remove(&self.key);
            }
            ReservationKind::Reserving => {
                st.orchestration.workspaces.reserving_workspaces.remove(&self.key);
            }
        }
    }
}

impl Drop for WorkspaceReservation {
    fn drop(&mut self) {
        if self.armed {
            let mut st = self.core.lock();
            self.remove_from(&mut st);
        }
    }
}

pub(super) async fn graph_list(core: Ctx<'_>, p: GraphListParams) -> Result<graph::Report, RpcError> {
    if !core.startup_reconciled() {
        let detail = core.lock().orchestration.startup_error().map(|e| format!(": {e}")).unwrap_or_default();
        return Err(RpcError::new(
            crate::orchestration::admission::KIND_STARTUP,
            format!(
                "the startup reconcile of run records has not completed, so graph admission is unavailable{detail}"
            ),
            "run `torcho doctor` to inspect startup errors or clear the recovery barrier",
        ));
    }
    let checkout = PathBuf::from(&p.checkout);
    let target = graph::Target { checkout: &checkout, change: &p.change };
    let (read, accepted) = tokio::join!(graph::read_async_cached(&target), graph::accepted_async_cached(&target));
    let source = match read {
        Ok(leaves) => Ok(graph::GraphFacts { leaves, accepted }),
        Err(e) => Err(e),
    };
    let common = crate::orchestration::git::common_dir(&checkout).await.ok();
    let repo_id = {
        let st = core.lock();
        common
            .as_deref()
            .and_then(|c| st.orchestration.workspaces.repo_by_common_dir(c))
            .map(|r| r.repo_id)
            .unwrap_or_default()
    };
    let (target_result, live_runs) = plan_target(core, &checkout, &p.change, &source).await?;
    Ok(graph::report(&p.change, &repo_id, &source, &target_result, &live_runs, now_ms()))
}
