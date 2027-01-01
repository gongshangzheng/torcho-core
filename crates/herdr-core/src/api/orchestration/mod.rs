//! Orchestration method handlers: the wire boundary for the workspace,
//! run, graph, swarm, and core_sm methods. Each handler resolves the caller's
//! role, checks it, and calls the shipped function. Decisions stay in the
//! orchestration modules; this file only gathers facts, calls, and persists.

use super::*;
use crate::orchestration::barrier::Barrier;
use crate::orchestration::core_sm::NodeState;
use crate::orchestration::graph;
use crate::orchestration::roles::{Operation, Role, WorkRole};
use crate::orchestration::run::Run;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub(in crate::api) async fn barrier_clear(
    core: Ctx<'_>,
    p: BarrierClearParams,
) -> Result<BarrierClearResult, RpcError> {
    if core.peer.is_some() || from_afar(core) {
        return Err(RpcError::new(
            "role_denied",
            "clearing the recovery barrier requires a local coordinator control connection",
            "run `torcho recover barrier clear --reason <reason>` on the target machine",
        ));
    }
    if let Some(machine) = p.machine.as_deref()
        && machine != core.core.info.id
        && machine != core.core.info.name
    {
        return Err(RpcError::new(
            "machine_unknown",
            format!("barrier target machine {machine:?} does not match this core ({})", core.core.info.name),
            "target the machine that owns the recovery barrier",
        ));
    }
    if p.caller.is_some() || p.run_capability.is_some() || p.run_generation.is_some() {
        return Err(RpcError::new(
            "role_denied",
            "clearing the recovery barrier requires coordinator credentials outside a run terminal",
            "run `torcho recover barrier clear --reason <reason>` from the operator shell",
        ));
    }
    require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:barrier_clear")?;
    let dir = orch_dir(core.core);
    let b = crate::orchestration::barrier::Barrier::new(&dir);
    let audit = crate::orchestration::audit::Audit::new(&dir);
    let receipt = b.clear(&audit, &p.reason)?;
    Ok(BarrierClearResult {
        cleared: true,
        barrier_path: b.path().display().to_string(),
        reason: p.reason,
        operation_id: receipt.operation_id,
        cleared_ms: receipt.ms,
    })
}

fn orch_dir(core: &Core) -> PathBuf {
    core.paths.state.join(crate::orchestration::DIR)
}

fn barrier(core: &Core) -> Barrier {
    Barrier::new(&orch_dir(core))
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

fn workspace_view(record: &crate::orchestration::types::WorkspaceRecord, handle: &str) -> WorkspaceView {
    WorkspaceView {
        workspace_id: record.workspace_id.clone(),
        handle: handle.to_string(),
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
    let state = st.map(|s| s.orchestration.core.run_state(record)).unwrap_or(NodeState::Pending);
    let pending =
        st.is_some_and(|s| crate::orchestration::run::is_pending_handover(record, state, &s.orchestration.workspaces));
    let h = match &record.handover {
        Some(h) => h.clone(),
        None if pending => crate::orchestration::run::Handover {
            reason: if state == NodeState::Verifying { "parent_exited_unreaped".into() } else { "orphaned".into() },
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

fn deterministic_result_for_run(
    st: Option<&crate::runtime::State>,
    record: &Run,
) -> Option<crate::orchestration::run::DeterministicResult> {
    let st = st?;
    let core = st.orchestration.core.state();
    core.deterministic_results.get(&record.node_uuid).cloned().or_else(|| {
        let item = core.batches.records.values().flat_map(|batch| batch.items.iter()).find(|item| {
            item.agent_uuid.as_deref() == Some(record.agent_uuid.as_str())
                || item.node_uuid.as_deref() == Some(record.node_uuid.as_str())
        })?;
        item.node_uuid.as_deref().and_then(|node| core.deterministic_results.get(node).cloned())
    })
}

pub(super) fn pending_decision(
    state: &crate::orchestration::core_store::CoreStateFile,
    node: &crate::orchestration::core_sm::NodeRow,
) -> Option<crate::api::types::DecisionPendingView> {
    let cursor = node.decision_cursor.as_ref()?;
    let hint = state
        .decision_trees
        .get(&cursor.tree_id)
        .map(|tree| crate::orchestration::core_store::decision_tree::pending_hint_for_state(state, node, tree, cursor))
        .unwrap_or_default();
    Some(crate::api::types::DecisionPendingView {
        node_uuid: node.node_uuid.clone(),
        tree_id: cursor.tree_id.clone(),
        question_id: cursor.current_question_id.clone(),
        pending_hint: hint,
        needs_you_id: node.wait.as_ref().and_then(|w| w.needs_you_id.clone()),
    })
}

pub(super) fn park_reason_view(
    wait: &crate::orchestration::core_sm::NodeWaitInfo,
    park_cause: Option<crate::orchestration::run::ParkCause>,
) -> serde_json::Value {
    let mut value = serde_json::json!({
        "wait_reason": wait.reason_label(),
        "wait_cause": wait.wait_cause,
        "wait_detail": wait.wait_detail,
        "wait_owner": wait.wait_owner,
        "release_event": wait.release_event,
        "return_point": wait.return_point,
        "resume_state": wait.resume_state,
        "cause": park_cause.map(|c| c.name()),
    });
    if let Some(id) = wait.needs_you_id.as_deref() {
        value["needs_you_id"] = serde_json::json!(id);
    }
    value
}

pub(super) fn run_view_in_state(st: Option<&crate::runtime::State>, record: &Run) -> RunView {
    let deterministic = deterministic_result_for_run(st, record);
    let node = st.and_then(|s| s.orchestration.core.state().nodes.get(&record.node_uuid));
    let decision_pending = st.and_then(|s| node.and_then(|node| pending_decision(s.orchestration.core.state(), node)));
    let wait = node.and_then(|node| node.wait.as_ref());
    let park_cause = node.and_then(|node| node.park_cause);
    let wake_payloads = st.map(|s| s.orchestration.core.wake_payloads_for(&record.node_uuid)).unwrap_or_default();
    let release_records = st.map(|s| s.orchestration.core.release_records_for(&record.node_uuid)).unwrap_or_default();
    let pause_records = st.map(|s| s.orchestration.core.pause_records_for(&record.node_uuid)).unwrap_or_default();
    RunView {
        run_id: record.run_id.clone(),
        handle: st.and_then(|s| s.orchestration.core.run_handle(&record.run_id)).map(str::to_string),
        run_uuid: Some(record.run_id.clone()),
        node_uuid: Some(record.node_uuid.clone()),
        node_kind: node.map(|n| n.node_kind),
        agent_uuid: Some(record.agent_uuid.clone()),
        decision_pending,
        attempt: record.attempt,
        state: node
            .map(|node| wire(&node.state))
            .unwrap_or_else(|| wire(&crate::orchestration::core_sm::NodeState::Pending)),
        role: record.role.clone(),
        work_role: record.work_role.clone().expect("loaded runs carry a work_role"),
        acceptance: record.acceptance.clone(),
        survival: wire(&record.survival),
        reclaim_policy: wire(&record.reclaim_policy),
        terminal: record.terminal.clone(),
        terminal_label: st
            .and_then(|s| record.terminal.as_deref().and_then(|addr| s.reg.resolve_terminal_label_by_address(addr))),
        workspace_id: record.workspace_id.clone(),
        machine: record.machine.clone(),
        change: record.task.change.clone(),
        leaf: record.task.leaf.clone(),
        source: record.task.is_direct().then(|| record.task.source.name().to_string()),
        task_id: record.task.is_direct().then(|| record.task.leaf.clone()),
        title: node.map(|n| n.title.clone()).or_else(|| record.task.title.clone()),
        summary: node.map(|n| n.summary.clone()),
        claim: record.claim.clone(),
        park_reason: wait.map(|w| park_reason_view(w, park_cause)),
        wake_payloads,
        release_records,
        pause_records,
        report_status: wire(&record.report.status),
        report_location: record.report.location.clone(),
        outcome: deterministic
            .as_ref()
            .map(|result| result.outcome.clone())
            .or_else(|| record.outcome.as_ref().map(|outcome| wire(outcome).to_string())),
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
        latest_commit: None,
        hot_dirs: Vec::new(),
        hot_info_error: None,
        ended: deterministic.as_ref().map(|result| result.ended),
        exit_code: deterministic.as_ref().and_then(|result| result.exit_code),
        exit_signal: record.last_exit.signal,
        verification_commit: record.evidence.commit.clone().or_else(|| {
            record.verify.as_ref().map(|verify| verify.commit.clone()).filter(|commit| !commit.trim().is_empty())
        }),
        acceptance_recorded: if record.evidence.recorded {
            Some(true)
        } else if record.evidence.recorded_ms.is_some() {
            Some(false)
        } else {
            None
        },
        duration_ms: deterministic.as_ref().and_then(|result| result.duration_ms),
        output_summary: deterministic.as_ref().and_then(|result| result.output_summary.clone()),
        failure_reason: deterministic.as_ref().and_then(|result| result.failure_reason.clone()),
        termination_reason: deterministic.as_ref().and_then(|result| result.termination_reason.clone()),
        stdout_path: deterministic.as_ref().and_then(|result| result.stdout_path.clone()),
        stderr_path: deterministic.as_ref().and_then(|result| result.stderr_path.clone()),
        stdout_summary: deterministic.as_ref().and_then(|result| result.stdout_summary.clone()),
        stderr_summary: deterministic.as_ref().and_then(|result| result.stderr_summary.clone()),
        stdout_truncated: deterministic.as_ref().and_then(|result| result.stdout_truncated),
        stderr_truncated: deterministic.as_ref().and_then(|result| result.stderr_truncated),
        cwd: deterministic.as_ref().and_then(|result| result.cwd.clone()).or_else(|| {
            let s = st?;
            let ws_id = record.workspace_id.as_deref()?;
            s.orchestration.workspaces.workspaces.get(ws_id).map(|ws| ws.path.clone())
        }),
        env_keys: deterministic.as_ref().map(|result| result.env_keys.clone()).unwrap_or_default(),
    }
}

pub(in crate::api) fn invoking_run<'a>(
    st: &'a crate::runtime::State,
    token: Option<&str>,
    generation: Option<u64>,
) -> Option<&'a Run> {
    let token = token?;
    st.orchestration.core.runs().values().find(|record| {
        !st.orchestration.core.run_state(record).is_terminal()
            && crate::orchestration::identity::owns(record, Some(token), generation)
    })
}

pub(in crate::api) fn read_caller_auth(
    core: &Core,
    caller: Option<&str>,
    coordinator_token: Option<&str>,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
) -> Result<batch_read::ReadCallerAuth, RpcError> {
    let (bound_run, suppressed) = {
        let st = core.lock();
        let bound_run = bound_run_identity(&st, run_capability, run_generation)?;
        let suppressed = bound_run.is_none() && caller_suppresses_coordinator(&st, caller)?;
        (bound_run, suppressed)
    };
    let coordinator_authorized =
        bound_run.is_none() && !suppressed && crate::orchestration::identity::coordinator(core, coordinator_token);
    Ok(batch_read::ReadCallerAuth { bound_run, coordinator_authorized })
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
    Ok(crate::orchestration::roles::active_run_for_terminal(&st.orchestration.core, caller).is_some())
}

/// Returns `Ok(None)` when authorized via verified `coordinator.token`, or
/// `Ok(Some(role))` when authorized via a work-role run capability.
fn gate(
    core: &Core,
    coordinator_token: Option<&str>,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
    caller: Option<&str>,
    operation: Operation,
) -> Result<Option<Role>, RpcError> {
    let (bound_run, suppressed) = {
        let st = core.lock();
        let bound = bound_run_identity(&st, run_capability, run_generation)?;
        let suppressed = bound.is_none() && caller_suppresses_coordinator(&st, caller)?;
        (bound, suppressed)
    };
    let coordinator_authorized =
        bound_run.is_none() && !suppressed && crate::orchestration::identity::coordinator(core, coordinator_token);
    check_effective_authority(core, bound_run, coordinator_authorized, operation)
}

pub(super) fn check_coordinator_file_active(
    file: &crate::orchestration::types::AuthorityFile,
    now_ms: u64,
) -> Result<Option<crate::orchestration::authority::AuthorityStore>, RpcError> {
    let principal = crate::orchestration::authority::Principal::Human("coordinator".into());
    if !file.grants.values().any(|grant| grant.grantee == principal) {
        return Ok(None);
    }
    let store = authority_store_from_file(file)?;
    if store.snapshot_for(&principal, now_ms).active_grant_ids.is_empty() {
        return Err(crate::orchestration::authority::permission_denied_error(
            "the coordinator's authority grant is revoked, expired, or inactive",
        ));
    }
    Ok(Some(store))
}

pub(super) fn require_coordinator_active(core: &Core, token: Option<&str>) -> Result<(), RpcError> {
    if !crate::orchestration::identity::coordinator(core, token) {
        return Err(RpcError::new(
            "role_denied",
            "this orchestration method requires valid coordinator.token credentials",
            "pass --coordinator-token or run with TORCHO_COORDINATOR_TOKEN matching coordinator.token",
        ));
    }
    let file = crate::orchestration::persistence::load_authority(&orch_dir(core))?;
    check_coordinator_file_active(&file, crate::runtime::now_ms())?;
    Ok(())
}

fn require_coordinator_at(dir: &Path, authenticated: bool, action: &str, now_ms: u64) -> Result<(), RpcError> {
    if !authenticated {
        return Err(RpcError::new(
            "role_denied",
            "this mutating orchestration method requires valid coordinator.token credentials",
            "pass --coordinator-token or run with TORCHO_COORDINATOR_TOKEN matching coordinator.token",
        ));
    }
    let file = crate::orchestration::persistence::load_authority(dir)?;
    let Some(store) = check_coordinator_file_active(&file, now_ms)? else {
        return Ok(());
    };
    let principal = crate::orchestration::authority::Principal::Human("coordinator".into());
    match store.evaluate(
        &principal,
        action,
        "*",
        crate::orchestration::authority::AuthorityDomain::ProjectAuthority,
        None,
        now_ms,
    ) {
        crate::orchestration::authority::GateDecision::Allow { .. } => Ok(()),
        crate::orchestration::authority::GateDecision::Ask { wait_owner, .. } => Err(RpcError::new(
            crate::orchestration::authority::KIND_NEEDS_AUTHORITY,
            format!("{action} requires approval (wait_owner={wait_owner:?})"),
            "obtain approval from a principal whose grant allows this action",
        )),
        crate::orchestration::authority::GateDecision::Deny { reason, .. } => {
            Err(crate::orchestration::authority::permission_denied_error(reason))
        }
    }
}

pub(super) fn require_coordinator(core: &Core, token: Option<&str>, action: &str) -> Result<(), RpcError> {
    require_coordinator_at(
        &orch_dir(core),
        crate::orchestration::identity::coordinator(core, token),
        action,
        crate::runtime::now_ms(),
    )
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

fn not_found(what: &str, id: &str) -> RpcError {
    RpcError::new(
        "not_found",
        format!("no {what} {id}"),
        "run `torcho run list` and `torcho worktree list` to see what exists".to_string(),
    )
}

mod admission_grant;
pub(in crate::api) mod child;
pub mod agent_list;
mod authority_role;
mod conversation;
pub(in crate::api) mod batch_dispatch;
pub(in crate::api) mod batch_read;
mod core_sm_api;
mod delegate;
pub(in crate::api) mod handles;
pub(in crate::api) mod handoff;
pub(in crate::api) mod launch;
pub(in crate::api) mod node_graph;
pub(in crate::api) mod role_mount;
mod run;
mod run_log;
mod sandbox_transition;
mod settle;
mod shared_scope;
mod swarm;
pub(in crate::api) mod terminal_io;
mod window;
pub(in crate::api) mod workspace;
mod worktree_file;

pub(in crate::api) use admission_grant::*;
pub(in crate::api) use agent_list::agent_list;
pub(in crate::api) use authority_role::*;
pub(in crate::api) use conversation::{conversation_search, conversation_show, group_get, group_list};
pub(in crate::api) use core_sm_api::{
    decision_answer, decision_claim_group, decision_escalate, decision_start, decision_status, decision_tick,
    decision_tree_put, group_claim, group_create, node_block, node_confirm_scope, node_pause, node_record_release,
    node_requirements_changed, node_resume,
};
pub(in crate::api) use delegate::*;
pub(in crate::api) use handoff::*;
pub(in crate::api) use run::*;
pub(in crate::api) use run_log::run_log;
pub(in crate::api) use settle::{run_accept, run_settle};
pub(in crate::api) use shared_scope::*;
pub(in crate::api) use swarm::*;
pub(in crate::api) use terminal_io::*;
pub(in crate::api) use workspace::*;
pub(in crate::api) use worktree_file::*;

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
            "run `torcho doctor` to inspect startup errors, then `torcho recover barrier clear --reason <reason>`",
        ));
    }
    let checkout = PathBuf::from(&p.checkout);
    let target = graph::Target { checkout: &checkout, change: &p.change };
    let (read, accepted) =
        tokio::join!(graph::read_snapshot_async_cached(&target), graph::accepted_async_cached(&target));
    let source_sha256 = read.as_ref().ok().map(|snapshot| snapshot.source_sha256.clone());
    let source = read.map(|snapshot| graph::GraphFacts { leaves: snapshot.leaves, accepted });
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
    let mut report = graph::report(&p.change, &repo_id, &source, &target_result, &live_runs, now_ms());
    report.source_sha256 = source_sha256;
    Ok(report)
}

fn load_authority_store(dir: &Path) -> Result<crate::orchestration::authority::AuthorityStore, RpcError> {
    let file = crate::orchestration::persistence::load_authority(dir)?;
    authority_store_from_file(&file)
}

fn save_authority_file(dir: &Path, file: crate::orchestration::types::AuthorityFile) -> Result<(), RpcError> {
    let persistence = crate::orchestration::persistence::AuthorityPersistence::new(dir)
        .map_err(|e| RpcError::internal(format!("cannot open authority writer: {e}")))?;
    persistence.save_deferred(file);
    persistence.flush_blocking().map_err(|e| RpcError::internal(format!("cannot flush authority table: {e}")))
}

fn authority_audit(dir: &Path) -> crate::orchestration::audit::AuthorityAudit {
    crate::orchestration::audit::AuthorityAudit::new(dir)
}

fn append_authority_audit(
    dir: &Path,
    event: &crate::orchestration::audit::AuthorityAuditEvent,
) -> Result<(), RpcError> {
    authority_audit(dir).append(event).map_err(|e| RpcError::internal(format!("cannot write authority audit: {e}")))
}

fn resolve_wait_owner_terminal(
    st: &crate::runtime::State,
    wait_owner: Option<&crate::orchestration::authority::Principal>,
) -> Option<String> {
    let crate::orchestration::authority::Principal::Agent(owner_uuid) = wait_owner? else {
        return None;
    };
    st.orchestration
        .core
        .state()
        .agents
        .get(owner_uuid)
        .and_then(|agent| agent.terminal_address.as_deref())
        .filter(|addr| !addr.trim().is_empty())
        .map(str::to_string)
        .or_else(|| {
            st.orchestration
                .core
                .runs()
                .values()
                .find(|run| {
                    run.agent_uuid == *owner_uuid
                        && !st.orchestration.core.run_state(run).is_terminal()
                        && run.terminal.as_deref().is_some_and(|addr| !addr.trim().is_empty())
                })
                .and_then(|run| run.terminal.clone())
        })
}

/// Bridges a policy `WaitingAuthority` outcome into `Node::Block`
/// (`Waiting` / `needs_you`), persists the pending authority request and audit
/// event, and delivers `escalate_parent` notices over the verified direct
/// parent terminal without granting authority.
pub(super) async fn bridge_authority_wait(
    core: Ctx<'_>,
    orch_dir: &Path,
    file: crate::orchestration::types::AuthorityFile,
    wait: &crate::orchestration::run::authority_gate::AuthorityWaitState,
    requester: &crate::orchestration::authority::Principal,
    matched_rule: Option<&crate::orchestration::authority::PolicyRuleMatch>,
    now_ms: u64,
) -> Result<RpcError, RpcError> {
    use crate::orchestration::authority::{KIND_NEEDS_AUTHORITY, KIND_PERMISSION_DENIED, PolicyEffect, Principal};
    use crate::orchestration::types::{WaitOwner, WaitReason, WakeDraft, WakeOption};

    let rule_detail = matched_rule
        .map(|rule| format!("policy rule {:?} ({}): {}", rule.name, rule.layer.name(), rule.reason))
        .unwrap_or_else(|| "policy approval required".into());
    let wait_owner = match wait.wait_owner.as_ref() {
        Some(Principal::Human(id)) => WaitOwner::Human(id.clone()),
        Some(Principal::Agent(id)) => WaitOwner::Agent(id.clone()),
        None => {
            return Err(RpcError::new(
                KIND_PERMISSION_DENIED,
                format!("{rule_detail}: missing wait owner"),
                "assign an eligible approver before retrying",
            ));
        }
    };
    let wait_detail = format!("{rule_detail} (request_id={})", wait.request_id);
    let wake = WakeDraft {
        question: matched_rule
            .map(|rule| format!("{}: {}", rule.name, rule.reason))
            .unwrap_or_else(|| format!("Approve {} on {}", wait.action, wait.scope)),
        basis: format!("{rule_detail}; request_id={}; scope={}", wait.request_id, wait.scope),
        options: vec![
            WakeOption {
                id: "approve".into(),
                label: "Approve once".into(),
                impact: format!("allows {} on {} for request {}", wait.action, wait.scope, wait.request_id),
            },
            WakeOption {
                id: "deny".into(),
                label: "Deny".into(),
                impact: format!("keeps node {} waiting and unexecuted", wait.node_id),
            },
        ],
        recommendation: "Approve only after verifying the requested action, scope, and rule reason".into(),
        impact: format!("node {} remains Waiting until approved or cancelled", wait.node_id),
    };
    let (needs_you_id, parent_addr) = {
        let mut st = core.lock();
        let node_state = st.orchestration.core.state().nodes.get(&wait.node_id).map(|node| node.state);
        let needs_you_id = match node_state {
            Some(NodeState::Ready | NodeState::Active | NodeState::Verifying) => {
                let blocked = st.orchestration.core.apply_block(
                    &wait.node_id,
                    WaitReason::NeedsAuthority,
                    &wait_owner,
                    &wait_detail,
                    &wait.return_point,
                    Some(wake),
                    now_ms,
                )?;
                st.orchestration.save_core_state()?;
                blocked.wait.and_then(|info| info.needs_you_id)
            }
            Some(NodeState::Waiting)
                if st
                    .orchestration
                    .core
                    .state()
                    .nodes
                    .get(&wait.node_id)
                    .and_then(|node| node.wait.as_ref())
                    .is_some_and(|info| info.wait_cause == WaitReason::NeedsAuthority) =>
            {
                st.orchestration
                    .core
                    .state()
                    .nodes
                    .get(&wait.node_id)
                    .and_then(|node| node.wait.as_ref())
                    .and_then(|info| info.needs_you_id.clone())
            }
            Some(state) => {
                return Err(RpcError::new(
                    crate::orchestration::core_sm::KIND_INVALID_TRANSITION,
                    format!("node {} in state {} cannot enter Waiting(needs_authority)", wait.node_id, state.name()),
                    "block only a Ready, Active, or Verifying node",
                ));
            }
            None => {
                return Err(RpcError::new(
                    "not_found",
                    format!("node {} not found for authority wait", wait.node_id),
                    "provide an existing bound node_uuid",
                ));
            }
        };
        let parent_addr = matched_rule
            .filter(|rule| rule.effect == PolicyEffect::EscalateParent)
            .and_then(|_| resolve_wait_owner_terminal(&st, wait.wait_owner.as_ref()));
        (needs_you_id, parent_addr)
    };
    save_authority_file(orch_dir, file)?;
    append_authority_audit(
        orch_dir,
        &crate::orchestration::audit::AuthorityAuditEvent::NeedsAuthoritySuspended {
            node_id: wait.node_id.clone(),
            requester: requester.clone(),
            action: wait.action.clone(),
            scope: wait.scope.clone(),
            domain: wait.domain,
            wait_owner: wait.wait_owner.clone(),
            request_id: wait.request_id.clone(),
            request_digest: wait.request_digest.clone(),
            ms: now_ms,
        },
    )?;
    let needs_you_detail = needs_you_id.as_deref().unwrap_or("none");
    let escalation_status = if let Some(rule) = matched_rule.filter(|rule| rule.effect == PolicyEffect::EscalateParent)
    {
        if let Some(addr) = parent_addr {
            let text = format!(
                "authority escalation: node={} needs_you={needs_you_detail} request_id={} action={} scope={} \
                 rule={} ({}) reason={}",
                wait.node_id,
                wait.request_id,
                wait.action,
                wait.scope,
                rule.name,
                rule.layer.name(),
                rule.reason,
            );
            let status = match terminal_io::notify_verified_parent(core.core, &wait.node_id, &addr, text).await {
                terminal_io::NoticeDelivery::Delivered => format!("parent_notified={addr}"),
                terminal_io::NoticeDelivery::Unacknowledged => format!("parent_notified={addr} (unacknowledged)"),
                terminal_io::NoticeDelivery::TerminalFinished(err) | terminal_io::NoticeDelivery::Failed(err) => {
                    format!("parent_notified=failed ({addr}: {})", err.message)
                }
            };
            format!(", {status}")
        } else {
            ", parent_notified=none (no live parent terminal bound)".into()
        }
    } else {
        String::new()
    };
    Ok(RpcError::new(
        KIND_NEEDS_AUTHORITY,
        format!(
            "{rule_detail} (request_id={}, needs_you_id={needs_you_detail}, wait_owner={:?}{escalation_status})",
            wait.request_id, wait.wait_owner
        ),
        "approve with `torcho authority approve` before retrying",
    ))
}

pub(super) fn authority_list_at(dir: &Path, p: AuthorityListParams) -> Result<AuthorityListResult, RpcError> {
    let file = crate::orchestration::persistence::load_authority(dir)?;
    let store = load_authority_store(dir)?;
    let now = p.now_ms.unwrap_or_else(now_ms);
    let grants =
        file.grants.into_values().filter(|g| p.principal.as_ref().is_none_or(|who| &g.grantee == who)).collect();
    let snapshot = p.principal.as_ref().map(|who| store.snapshot_for(who, now));
    Ok(AuthorityListResult { grants, snapshot })
}

pub(super) fn authority_issue_at(dir: &Path, p: AuthorityIssueParams) -> Result<AuthorityIssueResult, RpcError> {
    let mut file = crate::orchestration::persistence::load_authority(dir)?;
    let mut store = load_authority_store(dir)?;
    let now = p.now_ms.unwrap_or_else(now_ms);
    let child = p.child;
    let res = if child.parent_grant_id.is_none() {
        store.insert_root_grant(child.clone())
    } else {
        store.issue_derived_grant(child.clone(), now)
    };
    if let Err(err) = res {
        let _ = append_authority_audit(
            dir,
            &crate::orchestration::audit::AuthorityAuditEvent::AttenuationRefused {
                parent_grant_id: child.parent_grant_id,
                issuer: child.issuer,
                grantee: child.grantee,
                reason: err.message.clone(),
                ms: now,
            },
        );
        return Err(err);
    }
    file.grants.insert(child.grant_id.clone(), child.clone());
    save_authority_file(dir, file)?;
    append_authority_audit(
        dir,
        &crate::orchestration::audit::AuthorityAuditEvent::GrantIssued {
            grant_id: child.grant_id.clone(),
            parent_grant_id: child.parent_grant_id.clone(),
            issuer: child.issuer.clone(),
            grantee: child.grantee.clone(),
            domain: child.domain,
            preset: child.preset.clone(),
            source: child.source.clone(),
            content_digest: child.content_digest.clone(),
            one_time: child.one_time,
            ms: now,
        },
    )?;
    Ok(AuthorityIssueResult { grant: child })
}

pub(super) fn authority_revoke_at(dir: &Path, p: AuthorityRevokeParams) -> Result<AuthorityRevokeResult, RpcError> {
    let mut file = crate::orchestration::persistence::load_authority(dir)?;
    let mut store = load_authority_store(dir)?;
    let effect_refs: Vec<&str> = p.active_effect_ids.iter().map(String::as_str).collect();
    let report = crate::orchestration::run::authority_gate::revoke_and_record_uncertain_effects(
        &mut store,
        &p.grant_id,
        &effect_refs,
    )?;
    for id in &report.revocation.revoked_grants {
        if let Some(updated) = store.grant(id).cloned() {
            file.grants.insert(id.clone(), updated);
        }
    }
    for req_id in &report.revocation.revoked_requests {
        if let Some(updated) = store.request(req_id).cloned() {
            file.pending_requests.insert(req_id.clone(), updated);
        }
    }
    save_authority_file(dir, file)?;
    append_authority_audit(
        dir,
        &crate::orchestration::audit::AuthorityAuditEvent::CascadeRevoked {
            root_grant_id: p.grant_id,
            revoked_grants: report.revocation.revoked_grants.clone(),
            revoked_one_time_grants: report.revocation.revoked_one_time_grants.clone(),
            revoked_requests: report.revocation.revoked_requests.clone(),
            ms: now_ms(),
        },
    )?;
    Ok(AuthorityRevokeResult { report })
}

pub(super) fn authority_evaluate_at(
    dir: &Path,
    p: AuthorityEvaluateParams,
) -> Result<AuthorityEvaluateResult, RpcError> {
    use crate::orchestration::run::authority_gate::{GateActionOutcome, GateCheckInput, evaluate_and_park};
    let mut file = crate::orchestration::persistence::load_authority(dir)?;
    let mut store = load_authority_store(dir)?;
    let now = p.now_ms.unwrap_or_else(now_ms);
    let outcome = evaluate_and_park(
        &mut store,
        &GateCheckInput {
            node_id: &p.node_id,
            return_point: &p.return_point,
            requester: &p.requester,
            action: &p.action,
            scope: &p.scope,
            domain: p.domain,
            params_digest: &p.params_digest,
            policy_revision: p.policy_revision,
            request_id: &p.request_id,
            request_expires_at_ms: p.request_expires_at_ms,
            parent_grant_id: p.parent_grant_id.as_deref(),
            now_ms: now,
        },
    )?;
    match outcome {
        GateActionOutcome::Allowed { grant_id, one_time_consumed } => {
            if one_time_consumed {
                if let Some(updated) = store.grant(&grant_id).cloned() {
                    file.grants.insert(grant_id.clone(), updated);
                }
                save_authority_file(dir, file)?;
                append_authority_audit(
                    dir,
                    &crate::orchestration::audit::AuthorityAuditEvent::OneTimeGrantConsumed {
                        grant_id: grant_id.clone(),
                        grantee: p.requester,
                        action: p.action,
                        scope: p.scope,
                        params_digest: p.params_digest,
                        ms: now,
                    },
                )?;
            }
            Ok(AuthorityEvaluateResult {
                outcome: "allow".into(),
                grant_id: Some(grant_id),
                one_time_consumed,
                wait: None,
                error_kind: None,
                reason: None,
            })
        }
        GateActionOutcome::WaitingAuthority(wait) => {
            if let Some(req) = store.request(&wait.request_id).cloned() {
                file.pending_requests.insert(wait.request_id.clone(), req);
            }
            save_authority_file(dir, file)?;
            append_authority_audit(
                dir,
                &crate::orchestration::audit::AuthorityAuditEvent::NeedsAuthoritySuspended {
                    node_id: wait.node_id.clone(),
                    requester: p.requester,
                    action: wait.action.clone(),
                    scope: wait.scope.clone(),
                    domain: wait.domain,
                    wait_owner: wait.wait_owner.clone(),
                    request_id: wait.request_id.clone(),
                    request_digest: wait.request_digest.clone(),
                    ms: now,
                },
            )?;
            Ok(AuthorityEvaluateResult {
                outcome: "ask".into(),
                grant_id: None,
                one_time_consumed: false,
                wait: Some(wait),
                error_kind: Some(crate::orchestration::authority::KIND_NEEDS_AUTHORITY.into()),
                reason: None,
            })
        }
        GateActionOutcome::Denied { error } => {
            append_authority_audit(
                dir,
                &crate::orchestration::audit::AuthorityAuditEvent::PermissionDenied {
                    principal: p.requester,
                    action: p.action,
                    scope: p.scope,
                    domain: p.domain,
                    reason: error.message.clone(),
                    requestable: false,
                    ms: now,
                },
            )?;
            Ok(AuthorityEvaluateResult {
                outcome: "deny".into(),
                grant_id: None,
                one_time_consumed: false,
                wait: None,
                error_kind: Some(error.kind),
                reason: Some(error.message),
            })
        }
    }
}

pub(super) fn authority_approve_at(dir: &Path, p: AuthorityApproveParams) -> Result<AuthorityApproveResult, RpcError> {
    let mut file = crate::orchestration::persistence::load_authority(dir)?;
    let mut store = load_authority_store(dir)?;
    let now = p.now_ms.unwrap_or_else(now_ms);
    let grant = store.approve_request(
        &p.request_id,
        &p.approver,
        &p.approver_grant_id,
        &p.expected_digest,
        p.new_grant_id,
        now,
    )?;
    if let Some(req) = store.request(&p.request_id).cloned() {
        file.pending_requests.insert(p.request_id.clone(), req);
    }
    file.grants.insert(grant.grant_id.clone(), grant.clone());
    save_authority_file(dir, file)?;
    append_authority_audit(
        dir,
        &crate::orchestration::audit::AuthorityAuditEvent::OneTimeGrantIssued {
            request_id: p.request_id,
            grant_id: grant.grant_id.clone(),
            approver: p.approver,
            requester: grant.grantee.clone(),
            action: grant.rules.first().map(|r| r.action.clone()).unwrap_or_default(),
            scope: grant.rules.first().map(|r| r.scope.clone()).unwrap_or_default(),
            params_digest: grant.bound_params_digest.clone().unwrap_or_default(),
            ms: now,
        },
    )?;
    Ok(AuthorityApproveResult { grant })
}

pub(super) fn authority_snapshot_at(
    dir: &Path,
    p: AuthoritySnapshotParams,
) -> Result<AuthoritySnapshotResult, RpcError> {
    let store = load_authority_store(dir)?;
    let now = p.now_ms.unwrap_or_else(now_ms);
    Ok(AuthoritySnapshotResult { snapshot: store.snapshot_for(&p.principal, now) })
}

pub(in crate::api) async fn authority_list(
    core: Ctx<'_>,
    p: AuthorityListParams,
) -> Result<AuthorityListResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::RunRead,
    )?;
    authority_list_at(&orch_dir(core), p)
}

pub(in crate::api) async fn authority_issue(
    core: Ctx<'_>,
    p: AuthorityIssueParams,
) -> Result<AuthorityIssueResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::AuthorityIssue,
    )?;
    authority_issue_at(&orch_dir(core), p)
}

pub(in crate::api) async fn authority_revoke(
    core: Ctx<'_>,
    p: AuthorityRevokeParams,
) -> Result<AuthorityRevokeResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::AuthorityRevoke,
    )?;
    let result = authority_revoke_at(&orch_dir(core), p)?;
    let file = crate::orchestration::persistence::load_authority(&orch_dir(core.core))?;
    let scopes: Vec<String> = result
        .report
        .revocation
        .revoked_grants
        .iter()
        .filter_map(|id| file.grants.get(id))
        .flat_map(|grant| grant.rules.iter())
        .filter(|rule| rule.action == Operation::RunRead.grant_action())
        .map(|rule| rule.scope.clone())
        .collect();
    if !scopes.is_empty() {
        crate::orchestration::report::revoke_result_files_for_scopes(
            &core.core.paths.state,
            &scopes,
            crate::runtime::now_ms(),
        )?;
    }
    Ok(result)
}

pub(in crate::api) async fn authority_evaluate(
    core: Ctx<'_>,
    p: AuthorityEvaluateParams,
) -> Result<AuthorityEvaluateResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::AuthorityEvaluate,
    )?;
    authority_evaluate_at(&orch_dir(core), p)
}

pub(in crate::api) async fn authority_approve(
    core: Ctx<'_>,
    p: AuthorityApproveParams,
) -> Result<AuthorityApproveResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::AuthorityApprove,
    )?;
    authority_approve_at(&orch_dir(core), p)
}

pub(in crate::api) async fn authority_snapshot(
    core: Ctx<'_>,
    p: AuthoritySnapshotParams,
) -> Result<AuthoritySnapshotResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::RunRead,
    )?;
    authority_snapshot_at(&orch_dir(core), p)
}

#[cfg(test)]
mod authority_api_tests {
    use super::*;
    use crate::orchestration::authority::{
        AuthorityDomain, GrantStatus, KIND_ATTENUATION_VIOLATION, KIND_NEEDS_AUTHORITY, KIND_PERMISSION_DENIED,
        PermissionGrant, PermissionRule, Principal,
    };

    fn scratch(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("hc-auth-api-{tag}-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch");
        dir
    }

    fn arch_grant() -> PermissionGrant {
        let builtins = crate::orchestration::role_config::templates::builtin_templates();
        PermissionGrant {
            grant_id: "g-arch".into(),
            parent_grant_id: None,
            issuer: Principal::Human("owner".into()),
            grantee: Principal::Agent("arch-1".into()),
            domain: AuthorityDomain::ProjectAuthority,
            rules: builtins["Architect"].rules.iter().map(|(a, t)| PermissionRule::new(a.clone(), "*", *t)).collect(),
            expires_at_ms: Some(10_000),
            budget_limit: Some(100),
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: None,
            preset: Some("Architect".into()),
            source: Some("builtin".into()),
            content_digest: None,
        }
    }

    #[test]
    fn authority_rpc_round_trips_attenuation_ask_deny_approval_switch_and_snapshot() {
        let dir = scratch("e2e");
        let arch = arch_grant();
        authority_issue_at(
            &dir,
            AuthorityIssueParams {
                child: arch.clone(),
                now_ms: Some(1_000),
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
        )
        .unwrap();

        let mut equal = arch.clone();
        equal.grant_id = "g-equal".into();
        equal.parent_grant_id = Some("g-arch".into());
        equal.issuer = Principal::Agent("arch-1".into());
        equal.grantee = Principal::Agent("clone-1".into());
        assert_eq!(
            authority_issue_at(
                &dir,
                AuthorityIssueParams {
                    child: equal,
                    now_ms: Some(1_000),
                    caller: None,
                    coordinator_token: None,
                    run_capability: None,
                    run_generation: None,
                },
            )
            .unwrap_err()
            .kind,
            KIND_ATTENUATION_VIOLATION
        );

        let builtins = crate::orchestration::role_config::templates::builtin_templates();
        let planner = crate::orchestration::role_config::templates::expand_against_parent(
            &builtins["Planner"],
            &arch,
            "g-plan",
            Principal::Agent("plan-1".into()),
            "crates/herdr-core",
            Some(8_000),
            Some(50),
            1_000,
        )
        .unwrap();
        authority_issue_at(
            &dir,
            AuthorityIssueParams {
                child: planner,
                now_ms: Some(1_000),
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
        )
        .unwrap();

        let deny = authority_evaluate_at(
            &dir,
            AuthorityEvaluateParams {
                node_id: "n-1".into(),
                return_point: "push".into(),
                requester: Principal::Agent("plan-1".into()),
                action: "git:push".into(),
                scope: "crates/herdr-core".into(),
                domain: AuthorityDomain::ProjectAuthority,
                params_digest: "p-deny".into(),
                policy_revision: 1,
                request_id: "req-deny".into(),
                request_expires_at_ms: 5_000,
                parent_grant_id: Some("g-plan".into()),
                now_ms: Some(1_000),
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
        )
        .unwrap();
        assert_eq!(deny.outcome, "deny");
        assert_eq!(deny.error_kind.as_deref(), Some(KIND_PERMISSION_DENIED));
        assert!(deny.wait.is_none());

        let ask = authority_evaluate_at(
            &dir,
            AuthorityEvaluateParams {
                node_id: "n-2".into(),
                return_point: "merge".into(),
                requester: Principal::Agent("plan-1".into()),
                action: "worktree:merge_remove".into(),
                scope: "crates/herdr-core".into(),
                domain: AuthorityDomain::ProjectAuthority,
                params_digest: "p-merge".into(),
                policy_revision: 1,
                request_id: "req-merge".into(),
                request_expires_at_ms: 5_000,
                parent_grant_id: Some("g-plan".into()),
                now_ms: Some(1_000),
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
        )
        .unwrap();
        assert_eq!(ask.outcome, "ask");
        assert_eq!(ask.error_kind.as_deref(), Some(KIND_NEEDS_AUTHORITY));
        let wait = ask.wait.unwrap();
        assert_eq!(wait.wait_owner, Some(Principal::Agent("arch-1".into())));

        assert_eq!(
            authority_approve_at(
                &dir,
                AuthorityApproveParams {
                    request_id: "req-merge".into(),
                    approver: Principal::Agent("plan-1".into()),
                    approver_grant_id: "g-plan".into(),
                    expected_digest: wait.request_digest.clone(),
                    new_grant_id: "g-tmp-bad".into(),
                    now_ms: Some(1_100),
                    caller: None,
                    coordinator_token: None,
                    run_capability: None,
                    run_generation: None,
                },
            )
            .unwrap_err()
            .kind,
            KIND_PERMISSION_DENIED
        );

        let approved = authority_approve_at(
            &dir,
            AuthorityApproveParams {
                request_id: "req-merge".into(),
                approver: Principal::Agent("arch-1".into()),
                approver_grant_id: "g-arch".into(),
                expected_digest: wait.request_digest,
                new_grant_id: "g-tmp-1".into(),
                now_ms: Some(1_100),
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
        )
        .unwrap();
        assert!(approved.grant.one_time);

        let consumed = authority_evaluate_at(
            &dir,
            AuthorityEvaluateParams {
                node_id: "n-2".into(),
                return_point: "merge".into(),
                requester: Principal::Agent("plan-1".into()),
                action: "worktree:merge_remove".into(),
                scope: "crates/herdr-core".into(),
                domain: AuthorityDomain::ProjectAuthority,
                params_digest: "p-merge".into(),
                policy_revision: 1,
                request_id: "req-merge-2".into(),
                request_expires_at_ms: 5_000,
                parent_grant_id: Some("g-plan".into()),
                now_ms: Some(1_200),
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
        )
        .unwrap();
        assert_eq!(consumed.outcome, "allow");
        assert!(consumed.one_time_consumed);

        let pending_before_switch = authority_evaluate_at(
            &dir,
            AuthorityEvaluateParams {
                node_id: "n-3".into(),
                return_point: "merge".into(),
                requester: Principal::Agent("plan-1".into()),
                action: "worktree:merge_remove".into(),
                scope: "crates/herdr-core".into(),
                domain: AuthorityDomain::ProjectAuthority,
                params_digest: "p-merge-pending".into(),
                policy_revision: 1,
                request_id: "req-pending-before-switch".into(),
                request_expires_at_ms: 5_000,
                parent_grant_id: Some("g-plan".into()),
                now_ms: Some(1_250),
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
        )
        .unwrap();
        assert_eq!(pending_before_switch.outcome, "ask");

        let switched = authority_role_switch_at(
            &dir,
            AuthorityRoleSwitchParams {
                actor: Principal::Agent("arch-1".into()),
                target_agent: Principal::Agent("plan-1".into()),
                parent_grant_id: "g-arch".into(),
                new_grant_id: "g-plan-inline".into(),
                role_name: "InlineVerifier".into(),
                role_file: None,
                role_json: Some(
                    r#"{"name":"InlineVerifier","permissions":{"base":"Verifier"},"identity_prompt":"inline"}"#.into(),
                ),
                scope: "crates/herdr-core".into(),
                expires_at_ms: Some(7_000),
                budget_limit: Some(25),
                identity_prompt: None,
                worktree_uuid: Some("wt-42".into()),
                node_attempt: Some(3),
                checkout: None,
                now_ms: Some(1_300),
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
        )
        .unwrap();
        assert!(switched.revoked_grants.contains(&"g-plan".into()));
        assert_eq!(switched.worktree_uuid_preserved.as_deref(), Some("wt-42"));
        assert_eq!(switched.node_attempt_preserved, Some(3));
        assert!(switched.derived_prompt.contains("inline"));
        let persisted_after_switch = crate::orchestration::persistence::load_authority(&dir).unwrap();
        assert_eq!(
            persisted_after_switch.pending_requests["req-pending-before-switch"].status,
            crate::orchestration::authority::RequestStatus::Revoked
        );

        let snap = authority_snapshot_at(
            &dir,
            AuthoritySnapshotParams {
                principal: Principal::Agent("plan-1".into()),
                now_ms: Some(1_400),
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
        )
        .unwrap();
        assert_eq!(snap.snapshot.active_grant_ids, vec!["g-plan-inline"]);

        let revoked = authority_revoke_at(
            &dir,
            AuthorityRevokeParams {
                grant_id: "g-arch".into(),
                active_effect_ids: vec!["fx-1".into()],
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
        )
        .unwrap();
        assert_eq!(revoked.report.uncertain_in_flight.len(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod coordinator_authority_tests {
    use super::*;
    use crate::orchestration::authority::{
        AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::types::{AUTHORITY_FILE, AuthorityFile};
    use std::collections::BTreeMap;

    fn scratch(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("hc-coordinator-auth-{tag}-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn grant(grant_id: &str, grantee: Principal, status: GrantStatus, rules: Vec<PermissionRule>) -> PermissionGrant {
        PermissionGrant {
            grant_id: grant_id.into(),
            parent_grant_id: None,
            issuer: Principal::Human("owner".into()),
            grantee,
            domain: AuthorityDomain::ProjectAuthority,
            rules,
            expires_at_ms: Some(10_000),
            budget_limit: Some(10),
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status,
            bound_params_digest: None,
            preset: None,
            source: None,
            content_digest: None,
        }
    }

    fn save(dir: &Path, file: AuthorityFile) {
        let persistence = crate::orchestration::persistence::AuthorityPersistence::new(dir).unwrap();
        persistence.save_deferred(file);
        persistence.flush_blocking().unwrap();
    }

    #[test]
    fn coordinator_token_needs_no_bootstrap_grant_when_no_coordinator_entry_exists() {
        let dir = scratch("missing");
        let agent_grant = grant(
            "g-agent",
            Principal::Agent("worker".into()),
            GrantStatus::Active,
            vec![PermissionRule::new("operation:node_pause", "*", PermissionTier::Deny)],
        );
        save(
            &dir,
            AuthorityFile {
                grants: BTreeMap::from([(agent_grant.grant_id.clone(), agent_grant)]),
                ..AuthorityFile::default()
            },
        );

        assert!(require_coordinator_at(&dir, true, "operation:node_pause", 1_000).is_ok());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn coordinator_grant_allows_and_denies_named_operations() {
        let dir = scratch("rules");
        let coordinator = Principal::Human("coordinator".into());
        let allowed = grant(
            "g-coordinator",
            coordinator.clone(),
            GrantStatus::Active,
            vec![PermissionRule::new("operation:node_pause", "*", PermissionTier::Allow)],
        );
        save(
            &dir,
            AuthorityFile { grants: BTreeMap::from([(allowed.grant_id.clone(), allowed)]), ..AuthorityFile::default() },
        );
        assert!(require_coordinator_at(&dir, true, "operation:node_pause", 1_000).is_ok());
        assert_eq!(
            require_coordinator_at(&dir, true, "operation:group_create", 1_000).unwrap_err().kind,
            "permission_denied"
        );

        let denied = grant(
            "g-coordinator",
            coordinator,
            GrantStatus::Active,
            vec![PermissionRule::new("operation:node_pause", "*", PermissionTier::Deny)],
        );
        save(
            &dir,
            AuthorityFile { grants: BTreeMap::from([(denied.grant_id.clone(), denied)]), ..AuthorityFile::default() },
        );
        assert_eq!(
            require_coordinator_at(&dir, true, "operation:node_pause", 1_000).unwrap_err().kind,
            "permission_denied"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn revoked_coordinator_grant_fails_closed() {
        let dir = scratch("revoked");
        let revoked = grant(
            "g-coordinator",
            Principal::Human("coordinator".into()),
            GrantStatus::Revoked,
            vec![PermissionRule::new("operation:node_pause", "*", PermissionTier::Allow)],
        );
        save(
            &dir,
            AuthorityFile { grants: BTreeMap::from([(revoked.grant_id.clone(), revoked)]), ..AuthorityFile::default() },
        );

        assert_eq!(
            require_coordinator_at(&dir, true, "operation:node_pause", 1_000).unwrap_err().kind,
            "permission_denied"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn corrupt_authority_file_fails_closed_for_coordinator_token() {
        let dir = scratch("corrupt");
        std::fs::write(dir.join(AUTHORITY_FILE), b"{broken").unwrap();
        assert_eq!(
            require_coordinator_at(&dir, true, "operation:node_pause", 1_000).unwrap_err().kind,
            "recovery_required"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn cascade_revoked_coordinator_grant_fails_closed() {
        let dir = scratch("cascade");
        let root = grant(
            "g-root",
            Principal::Human("owner".into()),
            GrantStatus::Revoked,
            vec![PermissionRule::new("operation:node_pause", "*", PermissionTier::Allow)],
        );
        let mut child = grant(
            "g-child",
            Principal::Human("coordinator".into()),
            GrantStatus::Active,
            vec![PermissionRule::new("operation:node_pause", "*", PermissionTier::Allow)],
        );
        child.parent_grant_id = Some("g-root".into());
        save(
            &dir,
            AuthorityFile {
                grants: BTreeMap::from([(root.grant_id.clone(), root), (child.grant_id.clone(), child)]),
                ..AuthorityFile::default()
            },
        );

        assert_eq!(
            require_coordinator_at(&dir, true, "operation:node_pause", 1_000).unwrap_err().kind,
            "permission_denied"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn expired_coordinator_grant_fails_closed() {
        let dir = scratch("expired");
        let mut expired = grant(
            "g-coordinator",
            Principal::Human("coordinator".into()),
            GrantStatus::Active,
            vec![PermissionRule::new("operation:node_pause", "*", PermissionTier::Allow)],
        );
        expired.expires_at_ms = Some(500);
        save(
            &dir,
            AuthorityFile { grants: BTreeMap::from([(expired.grant_id.clone(), expired)]), ..AuthorityFile::default() },
        );

        assert_eq!(
            require_coordinator_at(&dir, true, "operation:node_pause", 1_000).unwrap_err().kind,
            "permission_denied"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn one_time_only_coordinator_grant_fails_closed() {
        let dir = scratch("one-time");
        let mut one_time = grant(
            "g-coordinator",
            Principal::Human("coordinator".into()),
            GrantStatus::Active,
            vec![PermissionRule::new("operation:node_pause", "*", PermissionTier::Allow)],
        );
        one_time.one_time = true;
        one_time.bound_params_digest = Some("digest".into());
        save(
            &dir,
            AuthorityFile {
                grants: BTreeMap::from([(one_time.grant_id.clone(), one_time)]),
                ..AuthorityFile::default()
            },
        );

        assert_eq!(
            require_coordinator_at(&dir, true, "operation:node_pause", 1_000).unwrap_err().kind,
            "permission_denied"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn coordinator_active_check_preserves_bootstrap_and_fails_closed_on_revocation() {
        let empty = AuthorityFile::default();
        assert!(check_coordinator_file_active(&empty, 1_000).unwrap().is_none());

        let active = AuthorityFile {
            grants: BTreeMap::from([(
                "g-verify".into(),
                grant(
                    "g-verify",
                    Principal::Human("coordinator".into()),
                    GrantStatus::Active,
                    vec![PermissionRule::new(
                        crate::orchestration::authority::ACTION_VERIFICATION_PASSED,
                        "*",
                        PermissionTier::Allow,
                    )],
                ),
            )]),
            ..AuthorityFile::default()
        };
        assert!(check_coordinator_file_active(&active, 1_000).unwrap().is_some());

        let revoked = AuthorityFile {
            grants: BTreeMap::from([(
                "g-verify".into(),
                grant(
                    "g-verify",
                    Principal::Human("coordinator".into()),
                    GrantStatus::Revoked,
                    vec![PermissionRule::new(
                        crate::orchestration::authority::ACTION_VERIFICATION_PASSED,
                        "*",
                        PermissionTier::Allow,
                    )],
                ),
            )]),
            ..AuthorityFile::default()
        };
        assert_eq!(check_coordinator_file_active(&revoked, 1_000).unwrap_err().kind, "permission_denied");
    }
}
