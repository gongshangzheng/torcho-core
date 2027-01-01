use super::delegate::retarget as reuse;
use super::*;
use crate::orchestration::retarget::{observe_branch_difference, observe_pi_session, observe_worktree};

pub(in crate::api) async fn run_list(core: Ctx<'_>, p: RunListParams) -> Result<RunListResult, RpcError> {
    hydrate_runs(core)?;
    let state = p.state.as_deref();
    let run_id = p.run_id.as_deref();
    let target = match (p.change.as_deref(), p.leaf_id.as_deref(), p.checkout.as_deref()) {
        (None, None, _) => None,
        (Some(change), Some(selector), Some(checkout)) => {
            let caller_role = gate(
                core,
                p.coordinator_token.as_deref(),
                p.run_capability.as_deref(),
                p.run_generation,
                p.caller.as_deref(),
                Operation::Delegate,
            )?;
            let (caller_agent, caller_workspace) = {
                let st = core.lock();
                let caller_run = invoking_run(&st, p.run_capability.as_deref(), p.run_generation);
                if let Some(permission) = caller_role {
                    let work_role = caller_run.map(crate::orchestration::roles::recorded_work_role).transpose()?;
                    if !work_role.is_some_and(|work_role| {
                        crate::orchestration::roles::caller_delegation_keys(work_role, permission).0
                    }) {
                        return Err(RpcError::new(
                            "permission_denied",
                            "reuse recommendations require can_delegate",
                            "ask a caller with delegation permission to inspect candidates",
                        ));
                    }
                }
                (
                    caller_run.map(|run| run.agent_uuid.clone()),
                    caller_run.and_then(|run| {
                        st.orchestration
                            .core
                            .state()
                            .agents
                            .get(&run.agent_uuid)?
                            .worktree_uuid
                            .as_ref()
                            .filter(|workspace_id| run.workspace_id.as_ref() == Some(*workspace_id))
                            .and_then(|workspace_id| st.orchestration.workspaces.workspaces.get(workspace_id))
                            .cloned()
                    }),
                )
            };
            let checkout = Path::new(checkout);
            let leaf = reuse::task_leaf(checkout, change, selector).await?;
            let claim = crate::orchestration::run::ClaimSnapshot::from_graph(&graph::Claim::of(&leaf));
            let authority = load_authority_store(&orch_dir(core))?;
            let caller_write_ok = caller_agent
                .as_deref()
                .is_none_or(|caller_agent| reuse::check_write_scope(&authority, caller_agent, &claim).is_ok());
            let common = crate::orchestration::git::common_dir(checkout).await?;
            let allowed = core.startup_reconciled() && caller_write_ok && !p.independent_acceptance;
            let dispatcher = if !allowed || claim.files.is_empty() {
                None
            } else if let Some(workspace) = caller_workspace {
                let path = PathBuf::from(workspace.path);
                dispatcher_branch(&path, &common, Some(&workspace.branch)).await
            } else if caller_agent.is_none() {
                dispatcher_branch(checkout, &common, None).await
            } else {
                None
            };
            let view = ReuseTargetView {
                change: change.to_string(),
                leaf_id: leaf.id.clone(),
                files_declared: !leaf.files.is_empty(),
                independent_acceptance: p.independent_acceptance,
            };
            Some((view, claim, authority, common, allowed, dispatcher))
        }
        _ => return Err(RpcError::invalid_params("reuse recommendations require --checkout, --change and --leaf-id")),
    };
    let (pending_handover, mut runs, idle_runs) = {
        let st = core.lock();
        let mut pending_runs: Vec<&Run> = st
            .orchestration
            .core
            .runs()
            .values()
            .filter(|r| {
                st.orchestration.core.is_current_attempt(r)
                    && crate::orchestration::run::is_pending_handover(
                        r,
                        st.orchestration.core.run_state(r),
                        &st.orchestration.workspaces,
                    )
            })
            .collect();
        pending_runs.sort_by(|a, b| (a.run_id.as_str(), b.attempt).cmp(&(b.run_id.as_str(), b.attempt)));
        let pending_handover: Vec<RunView> = pending_runs.iter().map(|r| run_view_in_state(Some(&st), r)).collect();

        let mut selected: Vec<&Run> = st
            .orchestration
            .core
            .runs()
            .values()
            .filter(|r| st.orchestration.core.is_current_attempt(r))
            .filter(|r| state.is_none_or(|wanted| st.orchestration.core.run_state(r).name() == wanted))
            .filter(|r| run_id.is_none_or(|id| r.run_id == id))
            .filter(|r| {
                !p.handover
                    || crate::orchestration::run::is_pending_handover(
                        r,
                        st.orchestration.core.run_state(r),
                        &st.orchestration.workspaces,
                    )
            })
            .collect();
        selected.sort_by(|a, b| (a.run_id.as_str(), a.attempt).cmp(&(b.run_id.as_str(), b.attempt)));
        let mut views: Vec<RunView> = selected.iter().map(|r| run_view_in_state(Some(&st), r)).collect();
        for node in st.orchestration.core.state().nodes.values() {
            if !st.orchestration.core.state().deterministic_results.contains_key(&node.node_uuid) {
                continue;
            }
            if state.is_some_and(|wanted| wanted != node.state.name())
                || run_id.is_some_and(|wanted| wanted != node.node_uuid)
                || views.iter().any(|view| view.run_id == node.node_uuid)
                || st.orchestration.core.state().runs.values().any(|run| run.node_uuid == node.node_uuid)
            {
                continue;
            }
            views.push(super::batch_read::node_run_snapshot(&st, node).full);
        }

        let mut latest: BTreeMap<&str, &Run> = BTreeMap::new();
        for record in st.orchestration.core.runs().values() {
            let previous = latest.entry(record.agent_uuid.as_str()).or_insert(record);
            if previous.attempt < record.attempt {
                *previous = record;
            }
        }
        let mut idle_runs = Vec::new();
        for record in latest.into_values() {
            let Some(agent) = st.orchestration.core.state().agents.get(&record.agent_uuid) else {
                continue;
            };
            if agent.state != crate::orchestration::core_sm::AgentState::Idle
                || !st.orchestration.core.run_state(record).is_terminal()
            {
                continue;
            }
            let Some(workspace) = agent
                .worktree_uuid
                .as_deref()
                .filter(|id| record.workspace_id.as_deref() == Some(*id))
                .and_then(|id| st.orchestration.workspaces.workspaces.get(id))
            else {
                continue;
            };
            let agent_handle = super::handles::bound_agent_label(&st.reg.terminals, agent).unwrap_or_default();
            idle_runs.push((agent.clone(), agent_handle, workspace.clone(), record.run_id.clone(), record.attempt));
        }
        (pending_handover, views, idle_runs)
    };

    let mut reuse_candidates: Vec<ReuseCandidateView> = Vec::new();
    for (agent, agent_handle, workspace, run_id, attempt) in idle_runs {
        if (target.is_none() || p.full)
            && let Some(view) = runs.iter_mut().find(|view| view.run_id == run_id && view.attempt == attempt)
        {
            let observation = observe_worktree(&workspace.path).await;
            view.latest_commit = observation
                .latest_commit
                .map(|commit| crate::api::types::LatestCommitView { short: commit.short, subject: commit.subject });
            view.hot_dirs = observation.hot_dirs;
            view.hot_info_error = observation.error;
        }
        let Some((_, claim, authority, common, true, dispatcher)) = target.as_ref() else {
            continue;
        };
        if reuse::check_write_scope(authority, &agent.agent_uuid, claim).is_err() {
            continue;
        }
        let Ok(dirty) = reuse::worktree_dirty(&workspace).await else { continue };
        let admitted = {
            let st = core.lock();
            st.orchestration.core.state().agents.get(&agent.agent_uuid).is_some_and(|current| {
                current.revision == agent.revision
                    && st
                        .orchestration
                        .workspaces
                        .workspaces
                        .get(&workspace.workspace_id)
                        .is_some_and(|current| current.generation == workspace.generation)
                    && reuse::admit(&st, current, &workspace, common, claim, &dirty, false).is_ok()
            })
        };
        if !admitted {
            continue;
        }
        let paths = &claim.files;
        let session = agent.session.clone();
        let read = if paths.is_empty() {
            crate::orchestration::retarget::ReadEvidence { status: "not_requested".into(), ..Default::default() }
        } else {
            let path = PathBuf::from(&workspace.path);
            let targets = paths.to_vec();
            let directory = core.paths.state.clone();
            let agent_uuid = agent.agent_uuid.clone();
            tokio::task::spawn_blocking(move || {
                observe_pi_session(session.as_ref(), &directory, &agent_uuid, &path, &targets)
            })
            .await
            .map_err(|_| RpcError::internal("read evidence observer failed"))?
        };
        let mut git = GitEvidenceView { status: "not_requested".into(), ..Default::default() };
        let (source, score, mut representative_paths) = if read.status == "observed" {
            git.status = "read_available".into();
            ("read", read.matched_targets.len(), read.matched_paths)
        } else if paths.is_empty() {
            ("none", 0, Vec::new())
        } else if let Some((branch, commit)) = dispatcher {
            git.dispatcher_branch = Some(branch.clone());
            git.candidate_branch = Some(workspace.branch.clone());
            match observe_branch_difference(Path::new(&workspace.path), &workspace.branch, commit).await {
                Ok(changed) => {
                    git.status = "observed".into();
                    git.changed_files = Some(changed.len());
                    let (score, _, matched) = crate::orchestration::retarget::match_patterns(paths, &changed);
                    ("git", score, matched)
                }
                Err(_) => {
                    git.status = "error".into();
                    ("none", 0, Vec::new())
                }
            }
        } else {
            git.status = "missing_base".into();
            ("none", 0, Vec::new())
        };
        let matched_paths = p.full.then(|| representative_paths.clone());
        representative_paths.truncate(3);
        reuse_candidates.push(ReuseCandidateView {
            run_id,
            attempt,
            agent_uuid: agent.agent_uuid,
            agent_handle,
            source: source.into(),
            score,
            representative_paths,
            matched_paths,
            git,
            read_status: read.status,
        });
    }
    reuse_candidates.sort_by(|left, right| {
        (right.score > 0 && right.source == "read")
            .cmp(&(left.score > 0 && left.source == "read"))
            .then_with(|| right.score.cmp(&left.score))
            .then_with(|| left.run_id.cmp(&right.run_id))
    });
    Ok(RunListResult { runs, pending_handover, reuse_candidates, reuse_target: target.map(|(view, ..)| view) })
}

async fn dispatcher_branch(path: &Path, common: &Path, expected: Option<&str>) -> Option<(String, String)> {
    use crate::orchestration::git;
    if git::common_dir(path).await.ok()?.canonicalize().ok()? != common.canonicalize().ok()? {
        return None;
    }
    let branch = git::current_branch(path).await.ok()?;
    if branch.is_empty() || expected.is_some_and(|expected| expected != branch) {
        return None;
    }
    let commit = git::verify_commit(path, &format!("refs/heads/{branch}")).await.ok()?;
    Some((branch, commit))
}

pub(super) fn get_run(st: &crate::runtime::State, run_id: &str, attempt: u32) -> Result<Run, RpcError> {
    st.orchestration
        .core
        .get(run_id, attempt)
        .cloned()
        .ok_or_else(|| crate::orchestration::run::transition::not_found(run_id, attempt))
}

pub(in crate::api) async fn run_get(core: Ctx<'_>, p: RunGetParams) -> Result<RunView, RpcError> {
    hydrate_run(core, &p.run_id, p.attempt)?;
    let st = core.lock();
    Ok(run_view_in_state(Some(&st), &get_run(&st, &p.run_id, p.attempt)?))
}

pub(in crate::api) async fn run_wait(core: Ctx<'_>, p: RunWaitParams) -> Result<RunWaitResult, RpcError> {
    hydrate_run(core, &p.run_id, p.attempt)?;
    let timeout = super::waiting::wait_timeout(core, p.timeout).unwrap_or(Duration::from_secs(180));
    let deadline = std::time::Instant::now() + timeout;
    let start_round =
        { core.lock().orchestration.core.get(&p.run_id, p.attempt).and_then(|r| r.rounds.last().map(|r| r.round)) };
    loop {
        let notified = core.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        {
            let st = core.lock();
            let record = get_run(&st, &p.run_id, p.attempt)?;
            let node_state = st.orchestration.core.run_state(&record);
            let chain_complete = record.chain.as_ref().is_some_and(|chain| chain.completed_ms.is_some());
            let ended = matches!(
                node_state,
                NodeState::Completed | NodeState::Failed | NodeState::Cancelled | NodeState::Waiting
            ) || chain_complete
                || (record.chain.is_none()
                    && record.is_long_lived()
                    && record.rounds.last().is_some_and(|r| Some(r.round) != start_round));
            if ended || std::time::Instant::now() >= deadline {
                let view = run_view_in_state(Some(&st), &record);
                let decision_pending = view.decision_pending.clone();
                let wait = st.orchestration.core.run_wait(&record);
                let wait_reason = match &decision_pending {
                    Some(pending) => Some(format!("decision_pending: {}/{}", pending.tree_id, pending.question_id)),
                    None => wait.map(|wait| wait.reason_label()),
                };
                return Ok(RunWaitResult {
                    chain_progress: super::chain_progress_view(&record),
                    run: view,
                    ended,
                    wait_reason: wait_reason.clone(),
                    reason: wait_reason,
                    decision_pending,
                });
            }
        }
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let _ = tokio::time::timeout(remaining, notified).await;
    }
}

/// Resolves a terminal address against this core's registry while the state
/// lock is already held: the read half of `api::resolve`, which re-locks.
fn resolve_local_id(
    core: &Core,
    st: &crate::runtime::State,
    machine: Option<&str>,
    address: &str,
) -> Result<u32, RpcError> {
    if let Some(owner) = machine
        && owner != core.info.id
        && owner != core.info.name
    {
        return Err(RpcError::new(
            "machine_unknown",
            format!("unknown machine {owner:?}"),
            "this core only runs local terminals; stop the run on its owning machine",
        ));
    }
    let local = crate::addr::local(address, &core.info.id, &core.info.name)?;
    st.reg.resolve(local)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[allow(dead_code)]
pub(in crate::api) enum InterruptAction {
    SoftInterrupt,
    CancelRun,
    RetireIdleChild,
}

/// Keeps soft interrupt, run cancellation, and idle child retirement distinct:
/// none implicitly triggers another, and retiring requires an idle empty queue.
#[allow(dead_code)]
pub(in crate::api) fn interrupt_action_guard(
    action: InterruptAction,
    agent_state: Option<crate::orchestration::core_sm::AgentState>,
    queue_len: usize,
) -> Result<InterruptAction, RpcError> {
    if action == InterruptAction::RetireIdleChild
        && (agent_state != Some(crate::orchestration::core_sm::AgentState::Idle) || queue_len > 0)
    {
        return Err(RpcError::new(
            "invalid_transition",
            "only an idle child with an empty queue can be retired",
            "use soft interrupt or run cancellation before retiring",
        ));
    }
    Ok(action)
}

pub(in crate::api) async fn run_kill(core: Ctx<'_>, p: RunIdParams) -> Result<RunView, RpcError> {
    hydrate_run(core, &p.run_id, p.attempt)?;
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::RunKill,
    )?;
    let target = crate::orchestration::core_sm::ResolvedKillTarget::Run {
        run_id: p.run_id.clone(),
        attempt: p.attempt,
    };
    // A terminal run answers with its current view: the cancel is idempotent
    // and repeats no signal and no state write.
    let (id, address) = {
        let st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        if st.orchestration.core.run_state(&record).is_terminal()
            || st
                .orchestration
                .core
                .deterministic_result(&record.node_uuid)
                .is_some_and(|result| result.ended)
        {
            return Ok(run_view_in_state(Some(&st), &record));
        }
        let Some(address) = record.terminal.clone() else {
            return Err(RpcError::invalid_params(format!("run {} has no terminal bound", p.run_id)));
        };
        let id = resolve_local_id(core, &st, record.machine.as_deref(), &address).map_err(|error| {
            let machine = record.machine.as_deref().unwrap_or_else(|| address.split('/').next().unwrap_or("unknown"));
            RpcError::new(
                &error.kind,
                format!("cannot stop remote run {} on machine {machine} at {address}: {}", p.run_id, error.message),
                error.hint,
            )
        })?;
        (id, address)
    };
    // The terminal effect runs first; the finish observation it triggers parks
    // the attempt with the observed exit, and only then does the state machine
    // commit the cancel. Chain runs keep the chain machinery as their owner and
    // stay parked for it. A remote address fails closed before any intent: this
    // core cannot observe that stop, so nothing is signalled or written and the
    // machine and address come back in the error.
    {
        let mut st = core.lock();
        if st.reg.terminals.get(&id).is_some_and(|t| t.is_live()) {
            st.killing.insert(id);
        }
    }
    core.kill(&[id]).await;
    let stop_unobserved = {
        let mut st = core.lock();
        let still_live = st.reg.terminals.get(&id).is_some_and(|t| t.is_live());
        if still_live {
            if let Ok(mut record) = get_run(&st, &p.run_id, p.attempt) {
                record.stop_evidence = Some(crate::orchestration::core_sm::StopEvidence {
                    effect: target.effect(),
                    stopped: None,
                    observed_ms: None,
                    machine: None,
                    address: Some(address.clone()),
                    error: Some("terminal remained live after stop signal".into()),
                });
                let _ = st.orchestration.core.put(record);
            }
            true
        } else {
            if let Ok(mut record) = get_run(&st, &p.run_id, p.attempt) {
                let is_terminal = st.orchestration.core.run_state(&record).is_terminal();
                let is_chain = record.is_chain();
                let already_ended = st
                    .orchestration
                    .core
                    .deterministic_result(&record.node_uuid)
                    .is_some_and(|result| result.ended);
                record.stop_evidence = Some(crate::orchestration::core_sm::StopEvidence {
                    effect: target.effect(),
                    stopped: Some(true),
                    observed_ms: Some(now_ms()),
                    machine: None,
                    address: Some(address.clone()),
                    error: None,
                });
                let _ = st.orchestration.core.put(record);
                if !is_terminal && !is_chain && !already_ended {
                    let observed = crate::orchestration::run::transition::Observed::cancel(
                        now_ms(),
                        crate::orchestration::run::Outcome::Aborted,
                        "cancelled by run.kill",
                    );
                    let _ = crate::orchestration::run::transition::apply(
                        &mut st.orchestration.core,
                        &p.run_id,
                        p.attempt,
                        crate::orchestration::core_sm::NodeEvent::Cancel,
                        &observed,
                    );
                }
            }
            false
        }
    };
    save(core).await?;
    core.changed.notify_waiters();
    if stop_unobserved {
        return Err(RpcError::new(
            "stop_unobserved",
            format!("run {} terminal {address} remained live after stop signal", p.run_id),
            "inspect the terminal state before retrying cancellation",
        ));
    }
    let st = core.lock();
    Ok(run_view_in_state(Some(&st), &get_run(&st, &p.run_id, p.attempt)?))
}

pub(in crate::api) async fn run_report(core: Ctx<'_>, p: RunReportParams) -> Result<RunView, RpcError> {
    hydrate_run(core, &p.run_id, p.attempt)?;
    let status = match p.status.as_str() {
        "preserved" => crate::orchestration::run::ReportStatus::Preserved,
        "absent-confirmed" => crate::orchestration::run::ReportStatus::AbsentConfirmed,
        other => {
            return Err(RpcError::invalid_params(format!("status {other:?} is not preserved or absent-confirmed")));
        }
    };
    let (is_terminal, owns_attempt) = {
        let st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        (
            st.orchestration.core.run_state(&record).is_terminal(),
            crate::orchestration::identity::owns(&record, p.capability_token.as_deref(), p.generation),
        )
    };
    if is_terminal {
        return Err(RpcError::new(
            "report_not_disposed",
            "this execution has finished its report window",
            "read the recorded disposition with torcho get",
        ));
    }
    if !owns_attempt {
        if !crate::orchestration::identity::coordinator(core.core, p.coordinator_token.as_deref()) {
            return Err(crate::orchestration::roles::RoleRefusal {
                caller_role: Role::Worker,
                operation: Operation::ReportOwnAttempt.name(),
                holding_role: None,
            }
            .error());
        }
        super::require_coordinator_active(core.core, p.coordinator_token.as_deref())?;
    }
    let view = {
        let mut st = core.lock();
        let mut record = get_run(&st, &p.run_id, p.attempt)?;
        if st.orchestration.core.run_state(&record).is_terminal() {
            return Err(RpcError::new(
                "report_not_disposed",
                "this execution has finished its report window",
                "read the recorded disposition with torcho get",
            ));
        }
        crate::orchestration::run::verdict::record_report(
            &mut record,
            p.attempt,
            status,
            p.location.clone(),
            p.reason.clone(),
            p.basis.clone(),
        )?;
        let saved = st.orchestration.core.put(record)?;
        run_view_in_state(Some(&st), &saved)
    };
    save(core).await?;
    Ok(view)
}

pub(in crate::api) async fn run_recover(core: Ctx<'_>, p: RunRecoverParams) -> Result<RecoverResult, RpcError> {
    hydrate_runs(core)?;
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::RunRecover,
    )?;
    let barrier = barrier(core);
    let result = if p.apply {
        let now = now_ms();
        let (mut report, pending) = {
            let mut st = core.lock();
            let state = &mut *st;
            let lines = crate::runtime::line_states(state);
            let facts = crate::orchestration::run::recover::Facts {
                terminals: &state.reg.terminals,
                workspaces: &state.orchestration.workspaces,
                lines: &lines,
                now_ms: now,
            };
            crate::orchestration::run::recover::plan_reconcile(
                &mut state.orchestration.core,
                &facts,
                &barrier,
                p.machine.as_deref(),
            )?
        };
        for item in pending {
            let mut st = core.lock();
            let state = &mut *st;
            crate::orchestration::run::recover::finish_orphaned(
                &mut state.orchestration.core,
                &state.orchestration.workspaces,
                &mut report,
                item,
                now,
            )?;
        }
        report
    } else {
        let st = core.lock();
        let lines = crate::runtime::line_states(&st);
        let facts = crate::orchestration::run::recover::Facts {
            terminals: &st.reg.terminals,
            workspaces: &st.orchestration.workspaces,
            lines: &lines,
            now_ms: now_ms(),
        };
        let mut report = crate::orchestration::run::recover::Report::default();
        for record in st.orchestration.core.runs().values() {
            if p.machine.as_deref().is_some_and(|m| record.machine.as_deref() != Some(m)) {
                continue;
            }
            let (class, detail) = crate::orchestration::run::recover::classify(&st.orchestration.core, record, &facts);
            report.verdicts.push(crate::orchestration::run::recover::Verdict {
                run_id: record.run_id.clone(),
                attempt: record.attempt,
                class,
                detail,
                action: "plan only; run recover --apply to act".to_string(),
                changed: false,
            });
        }
        report
    };
    if p.apply {
        save(core).await?;
        core.changed.notify_waiters();
    }
    Ok(RecoverResult {
        changed: result.changed,
        verdicts: result
            .verdicts
            .iter()
            .map(|v| RecoverVerdictView {
                run_id: v.run_id.clone(),
                attempt: v.attempt,
                class: v.class.name().to_string(),
                detail: v.detail.clone(),
                action: v.action.clone(),
                changed: v.changed,
            })
            .collect(),
    })
}

#[cfg(test)]
mod kill_tests {
    use super::*;
    use crate::api::{Call, CoreInfo};
    use crate::orchestration::core_sm::{AgentRow, AgentState, NodeRow, NodeState};
    use crate::orchestration::run::sample_record;
    use crate::paths::Paths;
    use crate::runtime::Core;
    use serde_json::json;
    use std::path::PathBuf;
    use std::sync::Arc;

    fn test_core() -> (Arc<Core>, PathBuf) {
        let root = crate::test_tmp().join(format!("hc-run-kill-{}", crate::platform::random_hex()));
        let paths = Paths {
            coordinator_token_path: root.join("torcho/coordinator.token"),
            state: root.join("state"),
            config: root.join("config.toml"),
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
        };
        paths.create_dirs().unwrap();
        let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).unwrap();
        (core, root)
    }

    /// Holder threads can keep the core, and so its registry writer, alive a
    /// moment after the test drops it: a last snapshot may still land.
    fn remove_root(root: impl AsRef<std::path::Path>) {
        loop {
            match std::fs::remove_dir_all(root.as_ref()) {
                Ok(()) => return,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(20)),
            }
        }
    }

    fn seed_active_run_on_dead_terminal(
        core: &Arc<Core>,
        run_id: &str,
        agent_state: AgentState,
        queue_len: usize,
    ) -> (String, String) {
        let mut st = core.lock();
        let id = st
            .reg
            .create(crate::terminals::NewTerminal { argv: vec!["true".into()], ..Default::default() }, now_ms())
            .expect("terminal");
        st.reg.finish(id, Some(0), None, "exited", now_ms());
        let address = st.reg.terminals[&id].address.clone();
        let mut run = sample_record(NodeState::Active);
        run.run_id = run_id.into();
        run.node_uuid = format!("node-{run_id}");
        run.agent_uuid = format!("agent-{run_id}");
        run.terminal = Some(address.clone());
        run.workspace_id = None;
        crate::orchestration::run::test_add_run(&mut st.orchestration.core, run, NodeState::Active);
        let agent_uuid = format!("agent-{run_id}");
        let node_uuid = format!("node-{run_id}");
        st.orchestration.core.state_mut().agents.insert(
            agent_uuid.clone(),
            AgentRow {
                agent_uuid: agent_uuid.clone(),
                handle: "worker".into(),
                display_name: "worker".into(),
                revision: 0,
                state: agent_state,
                parent_agent_uuid: None,
                worktree_uuid: None,
                node_queue: (0..queue_len)
                    .map(|i| crate::orchestration::core_sm::QueueEntry {
                        node_uuid: format!("queued-{i}"),
                        admission_id: format!("adm-{i}"),
                        expected_attempt: 1,
                    })
                    .collect(),
                inbox: Vec::new(),
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: crate::orchestration::sandbox::EnforcementState::Disabled,
                window_mode: crate::orchestration::core_sm::AgentWindowMode::Visible,
                terminal_address: None,
                session: None,
            },
        );
        st.orchestration.core.state_mut().nodes.insert(
            node_uuid.clone(),
            NodeRow {
                node_uuid: node_uuid.clone(),
                handle: "worker".into(),
                node_kind: crate::orchestration::core_sm::NodeKind::Task,
                title: "test node".into(),
                summary: "test node summary".into(),
                revision: 0,
                state: NodeState::Active,
                attempt: 1,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: Default::default(),
                deterministic_receipt: None,
                decision_cursor: None,
            },
        );
        (agent_uuid, node_uuid)
    }

    async fn call(
        core: &Arc<Core>,
        method: &str,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, crate::rpc::RpcError> {
        let call = Call { core, conn: None, peer: None, plain: None, can_wait: true };
        crate::api::dispatch(&call, method, params).await
    }

    fn coordinator(mut core: Arc<Core>, token: &str) -> Arc<Core> {
        let digest = crate::orchestration::identity::digest(token).expect("digest");
        Arc::get_mut(&mut core).expect("sole holder").coordinator_digest = Some(digest);
        core
    }

    #[tokio::test]
    async fn run_kill_cancels_without_retiring_and_refuses_a_busy_agent() {
        let (core, root) = test_core();
        let token = "11".repeat(32);
        let core = coordinator(core, &token);
        let (agent, _node) = seed_active_run_on_dead_terminal(&core, "0123456789abcdef01234501", AgentState::Active, 2);
        let params = json!({"run_id": "0123456789abcdef01234501", "attempt": 1, "coordinator_token": token});
        let view = call(&core, "run.kill", params.clone()).await.expect("kill");
        assert_eq!(view["state"], "cancelled", "{view}");
        let st = core.lock();
        let row = &st.orchestration.core.state().agents[&agent];
        assert_eq!(row.state, AgentState::Active, "the executor keeps its state");
        assert_eq!(row.node_queue.len(), 2, "the queue keeps every entry");
        assert_eq!(row.revision, 0, "no write touched the agent row");
        assert_eq!(view["outcome"], "aborted", "{view}");
        drop(st);

        // The cancel is terminal: a repeat answers the same view with no
        // signal and no new history edge.
        let again = call(&core, "run.kill", params).await.expect("second kill");
        assert_eq!(again["state"], "cancelled", "{again}");
        let st = core.lock();
        let record = st.orchestration.core.get("0123456789abcdef01234501", 1).unwrap();
        assert_eq!(
            record.history.iter().filter(|e| e.event == crate::orchestration::core_sm::NodeEvent::Cancel).count(),
            1,
            "one cancel edge, no repeated side effect",
        );
        drop(st);
        drop(core);
        remove_root(&root);
    }

    #[tokio::test]
    async fn run_kill_leaves_an_idle_child_reusable() {
        let (core, root) = test_core();
        let token = "22".repeat(32);
        let core = coordinator(core, &token);
        let (agent, _node) = seed_active_run_on_dead_terminal(&core, "0123456789abcdef01234502", AgentState::Idle, 0);
        let view = call(
            &core,
            "run.kill",
            json!({"run_id": "0123456789abcdef01234502", "attempt": 1, "coordinator_token": token}),
        )
        .await
        .expect("kill");
        assert_eq!(view["state"], "cancelled", "{view}");
        let st = core.lock();
        let row = &st.orchestration.core.state().agents[&agent];
        assert_eq!(row.state, AgentState::Idle, "an idle child stays reusable");
        assert_eq!(row.revision, 0, "no write touched the agent row");
        drop(st);
        drop(core);
        remove_root(&root);
    }

    #[tokio::test]
    async fn run_kill_fails_closed_on_a_remote_terminal_without_signal_or_write() {
        let (core, root) = test_core();
        let token = "33".repeat(32);
        let core = coordinator(core, &token);
        {
            let mut st = core.lock();
            let mut run = sample_record(NodeState::Active);
            run.run_id = "0123456789abcdef01234503".into();
            run.node_uuid = "node-remote".into();
            run.agent_uuid = "agent-remote".into();
            run.terminal = Some("box/t7".into());
            run.machine = Some("box".into());
            run.workspace_id = None;
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, run, NodeState::Active);
        }
        let error = call(
            &core,
            "run.kill",
            json!({"run_id": "0123456789abcdef01234503", "attempt": 1, "coordinator_token": token}),
        )
        .await
        .expect_err("remote bound terminal fails closed");
        assert_eq!(error.kind, "machine_unknown", "{error:?}");
        assert!(error.message.contains("box") && error.message.contains("box/t7"), "{error:?}");
        let st = core.lock();
        let record = st.orchestration.core.get("0123456789abcdef01234503", 1).unwrap();
        assert_eq!(st.orchestration.core.run_state(record), NodeState::Active, "no state write");
        assert!(record.last_exit.observed_ms.is_none(), "no exit fact was fabricated for the unobservable stop",);
        drop(st);
        drop(core);
        remove_root(&root);
    }

    #[tokio::test]
    async fn run_kill_on_a_live_terminal_signals_once_and_lands_cancelled() {
        let (mut core, root) = test_core();
        let token = "44".repeat(32);
        Arc::get_mut(&mut core).unwrap().coordinator_digest =
            Some(crate::orchestration::identity::digest(&token).expect("digest"));
        let run_id = "0123456789abcdef01234504";
        let (agent, node) = seed_active_run_on_dead_terminal(&core, run_id, AgentState::Idle, 0);
        // Swap in a live terminal so the effect really signals a program.
        let live = {
            let mut st = core.lock();
            let id = st
                .reg
                .create(
                    crate::terminals::NewTerminal { argv: vec!["sleep".into(), "30".into()], ..Default::default() },
                    now_ms(),
                )
                .expect("live terminal");
            let address = st.reg.terminals[&id].address.clone();
            let record = st.orchestration.core.get(run_id, 1).unwrap().clone();
            let mut bound = record;
            bound.terminal = Some(address.clone());
            st.orchestration.core.put(bound).expect("rebind");
            address
        };
        let view = call(&core, "run.kill", json!({"run_id": run_id, "attempt": 1, "coordinator_token": token}))
            .await
            .expect("kill");
        assert_eq!(view["state"], "cancelled", "{view}");
        let st = core.lock();
        let id = st.reg.resolve(&live).expect("terminal kept");
        assert!(!st.reg.terminals[&id].is_live(), "the program was signalled once");
        let row = &st.orchestration.core.state().agents[&agent];
        assert_eq!(row.state, AgentState::Idle, "the child was not retired");
        let node = &st.orchestration.core.state().nodes[&node];
        assert_eq!(node.state, NodeState::Cancelled);
        let record = st.orchestration.core.get(run_id, 1).unwrap();
        let evidence = record.stop_evidence.as_ref().expect("stop evidence recorded");
        assert_eq!(evidence.effect, crate::orchestration::core_sm::StopEffect::CancelRun);
        assert_eq!(evidence.stopped, Some(true));
        assert!(evidence.observed_ms.is_some());
        assert_eq!(evidence.address.as_deref(), Some(live.as_str()));
        drop(st);
        drop(core);
        remove_root(&root);
    }

    #[tokio::test]
    async fn run_kill_refuses_unauthorized_caller_without_signal_or_write() {
        let (mut core, root) = test_core();
        let token = "55".repeat(32);
        Arc::get_mut(&mut core).unwrap().coordinator_digest =
            Some(crate::orchestration::identity::digest(&token).expect("digest"));
        let run_id = "0123456789abcdef01234505";
        let (agent, node) = seed_active_run_on_dead_terminal(&core, run_id, AgentState::Active, 1);
        let live = {
            let mut st = core.lock();
            let id = st
                .reg
                .create(
                    crate::terminals::NewTerminal { argv: vec!["sleep".into(), "30".into()], ..Default::default() },
                    now_ms(),
                )
                .expect("live terminal");
            let address = st.reg.terminals[&id].address.clone();
            let mut bound = st.orchestration.core.get(run_id, 1).unwrap().clone();
            bound.terminal = Some(address.clone());
            st.orchestration.core.put(bound).expect("rebind");
            address
        };
        let error = call(&core, "run.kill", json!({"run_id": run_id, "attempt": 1}))
            .await
            .expect_err("unauthorized caller must be refused");
        assert_eq!(error.kind, "role_denied", "{error:?}");
        let st = core.lock();
        let id = st.reg.resolve(&live).expect("terminal present");
        assert!(st.reg.terminals[&id].is_live(), "unauthorized kill must not signal the terminal");
        assert_eq!(st.orchestration.core.state().nodes[&node].state, NodeState::Active);
        assert_eq!(st.orchestration.core.state().agents[&agent].state, AgentState::Active);
        assert_eq!(st.orchestration.core.state().agents[&agent].node_queue.len(), 1);
        assert!(st.orchestration.core.get(run_id, 1).unwrap().stop_evidence.is_none());
        drop(st);
        drop(core);
        remove_root(&root);
    }

    #[tokio::test]
    async fn run_kill_fails_closed_on_unprefixed_remote_terminal_without_touching_local() {
        let (core, root) = test_core();
        let token = "66".repeat(32);
        let core = coordinator(core, &token);
        let local_address = {
            let mut st = core.lock();
            let id = st
                .reg
                .create(
                    crate::terminals::NewTerminal { argv: vec!["sleep".into(), "30".into()], ..Default::default() },
                    now_ms(),
                )
                .expect("local terminal");
            let address = st.reg.terminals[&id].address.clone();
            let mut run = sample_record(NodeState::Active);
            run.run_id = "0123456789abcdef01234506".into();
            run.node_uuid = "node-unprefixed-remote".into();
            run.agent_uuid = "agent-unprefixed-remote".into();
            run.terminal = Some(address.clone());
            run.machine = Some("box".into());
            run.workspace_id = None;
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, run, NodeState::Active);
            address
        };
        let error = call(
            &core,
            "run.kill",
            json!({"run_id": "0123456789abcdef01234506", "attempt": 1, "coordinator_token": token}),
        )
        .await
        .expect_err("unprefixed remote terminal must fail closed");
        assert_eq!(error.kind, "machine_unknown", "{error:?}");
        assert!(error.message.contains("box") && error.message.contains(&local_address), "{error:?}");
        let st = core.lock();
        let id = st.reg.resolve(&local_address).expect("local terminal kept");
        assert!(st.reg.terminals[&id].is_live(), "local terminal sharing the address must not be signalled");
        let record = st.orchestration.core.get("0123456789abcdef01234506", 1).unwrap();
        assert_eq!(st.orchestration.core.run_state(record), NodeState::Active);
        assert!(record.stop_evidence.is_none());
        drop(st);
        drop(core);
        remove_root(&root);
    }

    #[tokio::test]
    async fn run_kill_returns_stop_unobserved_when_terminal_remains_live() {
        let (core, root) = test_core();
        let token = "77".repeat(32);
        let core = coordinator(core, &token);
        let run_id = "0123456789abcdef01234507";
        let (_agent, node) = seed_active_run_on_dead_terminal(&core, run_id, AgentState::Idle, 0);
        let address = {
            let mut st = core.lock();
            let id = st
                .reg
                .create(
                    crate::terminals::NewTerminal { argv: vec!["sleep".into(), "30".into()], ..Default::default() },
                    now_ms(),
                )
                .expect("live terminal");
            let terminal = st.reg.terminals.get_mut(&id).unwrap();
            terminal.holder = Some("unresponsive-holder".into());
            terminal.pid = Some(999_999);
            terminal.reason = None;
            let address = terminal.address.clone();
            let mut bound = st.orchestration.core.get(run_id, 1).unwrap().clone();
            bound.terminal = Some(address.clone());
            st.orchestration.core.put(bound).expect("rebind");
            address
        };
        let error = call(&core, "run.kill", json!({"run_id": run_id, "attempt": 1, "coordinator_token": token}))
            .await
            .expect_err("live post-kill terminal must return stop_unobserved");
        assert_eq!(error.kind, "stop_unobserved", "{error:?}");
        assert!(error.message.contains(&address), "{error:?}");
        let st = core.lock();
        assert_eq!(st.orchestration.core.state().nodes[&node].state, NodeState::Active);
        let record = st.orchestration.core.get(run_id, 1).unwrap();
        let evidence = record.stop_evidence.as_ref().expect("unknown stop evidence persisted");
        assert_eq!(evidence.effect, crate::orchestration::core_sm::StopEffect::CancelRun);
        assert_eq!(evidence.stopped, None);
        assert_eq!(evidence.observed_ms, None);
        assert_eq!(evidence.address.as_deref(), Some(address.as_str()));
        assert!(evidence.error.is_some());
        drop(st);
        drop(core);
        remove_root(&root);
    }

    #[test]
    fn interrupt_actions_remain_distinct_and_retire_requires_idle_empty_queue() {
        assert_eq!(
            interrupt_action_guard(InterruptAction::SoftInterrupt, Some(AgentState::Active), 2).unwrap(),
            InterruptAction::SoftInterrupt
        );
        assert_eq!(
            interrupt_action_guard(InterruptAction::CancelRun, Some(AgentState::Active), 1).unwrap(),
            InterruptAction::CancelRun
        );
        assert_eq!(
            interrupt_action_guard(InterruptAction::RetireIdleChild, Some(AgentState::Active), 0).unwrap_err().kind,
            "invalid_transition"
        );
        assert_eq!(
            interrupt_action_guard(InterruptAction::RetireIdleChild, Some(AgentState::Idle), 1).unwrap_err().kind,
            "invalid_transition"
        );
        assert_eq!(
            interrupt_action_guard(InterruptAction::RetireIdleChild, Some(AgentState::Idle), 0).unwrap(),
            InterruptAction::RetireIdleChild
        );
    }
}
