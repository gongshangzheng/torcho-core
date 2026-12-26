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
    let hint = state.decision_trees.get(&cursor.tree_id).map(|tree| tree.pending_hint(cursor)).unwrap_or_default();
    Some(crate::api::types::DecisionPendingView {
        node_uuid: node.node_uuid.clone(),
        tree_id: cursor.tree_id.clone(),
        question_id: cursor.current_question_id.clone(),
        pending_hint: hint,
        needs_you_id: node.wait.as_ref().and_then(|w| w.needs_you_id.clone()),
    })
}

fn run_view_in_state(st: Option<&crate::runtime::State>, record: &Run) -> RunView {
    let deterministic = deterministic_result_for_run(st, record);
    let node = st.and_then(|s| s.orchestration.core.state().nodes.get(&record.node_uuid));
    let decision_pending = st.and_then(|s| node.and_then(|node| pending_decision(s.orchestration.core.state(), node)));
    let wait = node.and_then(|node| node.wait.as_ref());
    let park_cause = node.and_then(|node| node.park_cause);
    RunView {
        run_id: record.run_id.clone(),
        run_uuid: Some(record.run_id.clone()),
        node_uuid: Some(record.node_uuid.clone()),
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
        workspace_id: record.workspace_id.clone(),
        machine: record.machine.clone(),
        change: record.task.change.clone(),
        leaf: record.task.leaf.clone(),
        source: record.task.is_direct().then(|| record.task.source.name().to_string()),
        task_id: record.task.is_direct().then(|| record.task.leaf.clone()),
        title: record.task.title.clone(),
        claim: record.claim.clone(),
        park_reason: wait.map(|w| {
            let mut value = serde_json::json!({
                "wait_reason": w.wait_reason,
                "wait_owner": w.wait_owner,
                "release_event": w.release_event,
                "return_point": w.return_point,
                "cause": park_cause.map(|c| c.name()),
            });
            if let Some(id) = w.needs_you_id.as_deref() {
                value["needs_you_id"] = serde_json::json!(id);
            }
            value
        }),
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
        duration_ms: deterministic.as_ref().and_then(|result| result.duration_ms),
        output_summary: deterministic.as_ref().and_then(|result| result.output_summary.clone()),
        failure_reason: deterministic.and_then(|result| result.failure_reason),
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
    let (bound_role, suppressed) = {
        let st = core.lock();
        let bound = run_role_from_capability(&st, run_capability, run_generation)?;
        let suppressed = bound.is_none() && caller_suppresses_coordinator(&st, caller)?;
        (bound, suppressed)
    };
    let (coordinator_authorized, effective_role) = if let Some(role) = bound_role {
        (false, Some(role))
    } else if suppressed {
        (false, Some(Role::Worker))
    } else if crate::orchestration::identity::coordinator(core, coordinator_token) {
        (true, None)
    } else {
        (false, Some(Role::Worker))
    };
    crate::orchestration::roles::decide_with_credential(coordinator_authorized, effective_role, operation)?;
    Ok(effective_role)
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
        "run `torcho ls` and `torcho workspace ls` to see what exists".to_string(),
    )
}

pub mod agent_list;
pub(in crate::api) mod batch_dispatch;
pub(in crate::api) mod batch_read;
mod core_sm_api;
mod delegate;
pub(in crate::api) mod handles;
mod handoff;
pub(in crate::api) mod launch;
mod role_mount;
mod run;
mod swarm;
mod terminal_io;
mod window;
mod workspace;

pub(in crate::api) use agent_list::agent_list;
pub(in crate::api) use core_sm_api::{
    decision_answer, decision_escalate, decision_start, decision_status, decision_tick, decision_tree_put, group_claim,
    group_create,
};
pub(in crate::api) use delegate::*;
pub(in crate::api) use handoff::*;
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
    let mut store = crate::orchestration::authority::AuthorityStore::new();
    for grant in file.grants.into_values() {
        store.restore_grant(grant)?;
    }
    for req in file.pending_requests.into_values() {
        let _ = store.submit_request(req);
    }
    for (node_id, writers) in file.node_writers {
        for writer in writers {
            store.record_code_write(&node_id, &crate::orchestration::authority::Principal::Agent(writer));
        }
    }
    Ok(store)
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

pub(super) fn authority_role_switch_at(
    dir: &Path,
    p: AuthorityRoleSwitchParams,
) -> Result<AuthorityRoleSwitchResult, RpcError> {
    use crate::orchestration::role_config::templates::{DispatchRoleInput, resolve_role_template};
    if p.role_file.is_some() && p.role_json.is_some() {
        return Err(RpcError::invalid_params("pass either role_file or role_json, not both"));
    }
    let checkout = p.checkout.as_deref().map(PathBuf::from).unwrap_or_else(|| PathBuf::from("."));
    let roots = crate::orchestration::role_config::Roots::from_env(&checkout);
    let dispatch = match (p.role_file.as_deref(), p.role_json.as_deref()) {
        (Some(path), None) => Some(DispatchRoleInput::RoleFile(Path::new(path))),
        (None, Some(json)) => Some(DispatchRoleInput::InlineJson(json)),
        _ => None,
    };
    let template = resolve_role_template(&p.role_name, &roots, dispatch)?;
    let mut file = crate::orchestration::persistence::load_authority(dir)?;
    let mut store = load_authority_store(dir)?;
    let now = p.now_ms.unwrap_or_else(now_ms);
    let receipt = crate::orchestration::admission::switch_agent_role_atomic(
        &mut store,
        &crate::orchestration::admission::RoleSwitchRequest {
            actor: &p.actor,
            target_agent: &p.target_agent,
            parent_grant_id: &p.parent_grant_id,
            new_grant_id: &p.new_grant_id,
            template: &template,
            scope: &p.scope,
            expires_at_ms: p.expires_at_ms,
            budget_limit: p.budget_limit,
            identity_prompt_override: p.identity_prompt.as_deref(),
            worktree_uuid: p.worktree_uuid.as_deref(),
            node_attempt: p.node_attempt,
            now_ms: now,
        },
    )?;
    for id in &receipt.revoked_grants {
        if let Some(updated) = store.grant(id).cloned() {
            file.grants.insert(id.clone(), updated);
        }
    }
    if let Some(new_grant) = store.grant(&receipt.new_grant_id).cloned() {
        file.grants.insert(receipt.new_grant_id.clone(), new_grant);
    }
    save_authority_file(dir, file)?;
    append_authority_audit(
        dir,
        &crate::orchestration::audit::AuthorityAuditEvent::RoleSwitched {
            agent_uuid: p.target_agent.agent_uuid().unwrap_or_default().into(),
            actor: p.actor,
            from_preset: None,
            to_preset: template.preset.clone(),
            source: template.source.into(),
            content_digest: Some(template.content_digest),
            revoked_grants: receipt.revoked_grants.clone(),
            new_grant_ids: vec![receipt.new_grant_id.clone()],
            ms: now,
        },
    )?;
    let target_label = match &p.target_agent {
        crate::orchestration::authority::Principal::Agent(id) => format!("agent:{id}"),
        crate::orchestration::authority::Principal::Human(id) => format!("human:{id}"),
    };
    let message = crate::orchestration::admission::role_switch_confirmation(
        &target_label,
        &p.role_name,
        false,
        Some("notification pending runtime delivery"),
    );
    Ok(AuthorityRoleSwitchResult {
        revoked_grants: receipt.revoked_grants,
        new_grant_id: receipt.new_grant_id,
        derived_prompt: receipt.derived_prompt,
        worktree_uuid_preserved: receipt.worktree_uuid_preserved,
        node_attempt_preserved: receipt.node_attempt_preserved,
        notification_delivered: false,
        notification_error: None,
        message,
    })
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
    authority_revoke_at(&orch_dir(core), p)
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

async fn deliver_role_switch_notification(
    core: &Core,
    target_agent: &crate::orchestration::authority::Principal,
    role_name: &str,
    new_grant_id: &str,
    revoked_count: usize,
    derived_prompt: &str,
) -> (bool, Option<String>) {
    let crate::orchestration::authority::Principal::Agent(target_id) = target_agent else {
        return (false, Some("target principal is human, not a running subagent".into()));
    };
    let resolved = {
        let st = core.lock();
        let run_terminal = st
            .orchestration
            .core
            .runs()
            .values()
            .filter(|r| r.run_id == *target_id && !st.orchestration.core.run_state(r).is_terminal())
            .max_by_key(|r| r.attempt)
            .and_then(|r| r.terminal.as_deref());
        let addr_candidate = run_terminal.unwrap_or(target_id.as_str());
        let id =
            crate::addr::local(addr_candidate, &core.info.id, &core.info.name).and_then(|local| st.reg.resolve(local));
        match id {
            Ok(id) => {
                if st.reg.terminals.get(&id).is_some_and(|t| t.is_live()) {
                    Ok(id)
                } else {
                    Err(format!("target subagent {target_id} terminal is not live"))
                }
            }
            Err(_) => Err(format!("target subagent {target_id} has no live terminal")),
        }
    };
    let id = match resolved {
        Ok(id) => id,
        Err(reason) => return (false, Some(reason)),
    };
    let notice = crate::orchestration::admission::role_switch_notification(
        role_name,
        new_grant_id,
        revoked_count,
        derived_prompt,
    );
    match core.send(id, &notice, false, None).await {
        Ok(sent) if sent.started == Some(false) => {
            (false, Some("the send landed but the terminal did not report a new turn or working status".into()))
        }
        Ok(_) => (true, None),
        Err(err) => (false, Some(err.message)),
    }
}

pub(in crate::api) async fn authority_role_switch(
    core: Ctx<'_>,
    p: AuthorityRoleSwitchParams,
) -> Result<AuthorityRoleSwitchResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::AuthorityRoleSwitch,
    )?;
    let target_agent = p.target_agent.clone();
    let role_name = p.role_name.clone();
    let mut res = authority_role_switch_at(&orch_dir(core), p)?;
    let (delivered, error) = deliver_role_switch_notification(
        core,
        &target_agent,
        &role_name,
        &res.new_grant_id,
        res.revoked_grants.len(),
        &res.derived_prompt,
    )
    .await;
    let target_label = match &target_agent {
        crate::orchestration::authority::Principal::Agent(id) => format!("agent:{id}"),
        crate::orchestration::authority::Principal::Human(id) => format!("human:{id}"),
    };
    res.notification_delivered = delivered;
    res.notification_error = error.clone();
    res.message = crate::orchestration::admission::role_switch_confirmation(
        &target_label,
        &role_name,
        delivered,
        error.as_deref(),
    );
    Ok(res)
}

pub(in crate::api) async fn authority_snapshot(
    core: Ctx<'_>,
    p: AuthoritySnapshotParams,
) -> Result<AuthoritySnapshotResult, RpcError> {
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

        let snap = authority_snapshot_at(
            &dir,
            AuthoritySnapshotParams { principal: Principal::Agent("plan-1".into()), now_ms: Some(1_400) },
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
