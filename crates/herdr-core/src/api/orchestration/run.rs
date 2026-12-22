use super::*;

struct IdleRun {
    run_id: String,
    agent_uuid: String,
    attempt: u32,
    workspace_path: String,
    common_dir: String,
    rounds: usize,
    lease_unique: bool,
    write_domain_clear: bool,
}

pub(in crate::api) async fn run_list(core: Ctx<'_>, p: RunListParams) -> Result<RunListResult, RpcError> {
    hydrate_runs(core)?;
    let state = p.state.as_deref();
    let run_id = p.run_id.as_deref();
    let mut requested = p.paths.clone();
    if let Some(prompt) = p.prompt.as_deref() {
        requested.extend(crate::orchestration::retarget::extract_prompt_paths(prompt));
    }
    let target_paths: Vec<String> =
        requested.into_iter().collect::<std::collections::BTreeSet<_>>().into_iter().collect();
    let (pending_handover, mut runs, idle_runs) = {
        let st = core.lock();
        let mut pending_runs: Vec<&Run> = st
            .orchestration
            .runs
            .runs
            .values()
            .filter(|r| crate::orchestration::run::is_pending_handover(r, &st.orchestration.workspaces))
            .collect();
        pending_runs.sort_by(|a, b| (a.run_id.as_str(), b.attempt).cmp(&(b.run_id.as_str(), b.attempt)));
        let pending_handover: Vec<RunView> = pending_runs.iter().map(|r| run_view_in_state(Some(&st), r)).collect();

        let mut selected: Vec<&Run> = st
            .orchestration
            .runs
            .runs
            .values()
            .filter(|r| {
                state.is_none_or(|wanted| {
                    st.orchestration
                        .core
                        .state()
                        .nodes
                        .get(&r.node_uuid)
                        .map(|node| node.state)
                        .unwrap_or(r.state)
                        .name()
                        == wanted
                })
            })
            .filter(|r| run_id.is_none_or(|id| r.run_id == id))
            .filter(|r| !p.handover || crate::orchestration::run::is_pending_handover(r, &st.orchestration.workspaces))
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

        let mut idle_runs = Vec::new();
        for record in st.orchestration.runs.runs.values() {
            let idle = st
                .orchestration
                .core
                .state()
                .agents
                .get(&record.agent_uuid)
                .is_some_and(|agent| agent.state == crate::orchestration::core_sm::AgentState::Idle);
            if !idle || !record.state.is_terminal() {
                continue;
            }
            let Some(workspace) =
                record.workspace_id.as_deref().and_then(|id| st.orchestration.workspaces.workspaces.get(id))
            else {
                continue;
            };
            let lease_holder = record
                .workspace_id
                .as_deref()
                .and_then(|id| st.orchestration.core.state().worktree_bindings.get(id));
            let other_holder = st.orchestration.core.state().agents.values().any(|other| {
                other.agent_uuid != record.agent_uuid
                    && record.workspace_id.is_some()
                    && other.worktree_uuid == record.workspace_id
            });
            let lease_unique = lease_holder.is_some_and(|holder| holder == &record.agent_uuid) && !other_holder;
            let write_domain_clear = !st.orchestration.runs.runs.values().any(|active| {
                if active.state.is_terminal() || active.run_id == record.run_id {
                    return false;
                }
                let candidate_claim_conflict = match (&active.claim, &record.claim) {
                    (Some(left), Some(right)) => {
                        crate::orchestration::retarget::claims_overlap(&left.files, &right.files)
                            || left.resources.iter().any(|resource| right.resources.contains(resource))
                    }
                    _ => false,
                };
                let requested_claim_conflict = !target_paths.is_empty()
                    && active.claim.as_ref().is_some_and(|claim| {
                        crate::orchestration::retarget::claims_overlap(&claim.files, &target_paths)
                    });
                active.workspace_id == record.workspace_id || candidate_claim_conflict || requested_claim_conflict
            });
            idle_runs.push(IdleRun {
                run_id: record.run_id.clone(),
                agent_uuid: record.agent_uuid.clone(),
                attempt: record.attempt,
                workspace_path: workspace.path.clone(),
                common_dir: workspace.common_dir.clone(),
                rounds: record.rounds.len(),
                lease_unique,
                write_domain_clear,
            });
        }
        (pending_handover, views, idle_runs)
    };

    let mut observed = Vec::with_capacity(idle_runs.len());
    for candidate in idle_runs {
        let observation = crate::orchestration::retarget::observe_worktree(&candidate.workspace_path).await;
        observed.push((candidate, observation));
    }
    for view in &mut runs {
        if let Some((_, observation)) =
            observed.iter().find(|(candidate, _)| candidate.run_id == view.run_id && candidate.attempt == view.attempt)
        {
            view.latest_commit = observation.latest_commit.as_ref().map(|commit| {
                crate::api::types::LatestCommitView { short: commit.short.clone(), subject: commit.subject.clone() }
            });
            view.hot_dirs = observation.hot_dirs.clone();
            view.hot_info_error = observation.error.clone();
        }
    }

    let mut reuse_candidates = Vec::new();
    if !target_paths.is_empty() || p.independent_acceptance || p.checkout.is_some() {
        let checkout_common = match p.checkout.as_deref() {
            Some(path) => crate::orchestration::git::common_dir(Path::new(path)).await.ok(),
            None => None,
        };
        let facts: Vec<crate::orchestration::retarget::CandidateFacts> = observed
            .iter()
            .filter(|(candidate, _)| candidate.lease_unique && candidate.write_domain_clear)
            .filter(|(_, observation)| observation.error.is_none())
            .filter(|(candidate, _)| {
                checkout_common.as_ref().is_none_or(|common| {
                    crate::orchestration::workspace::canonical_or_self(Path::new(&candidate.common_dir))
                        == crate::orchestration::workspace::canonical_or_self(common)
                })
            })
            .map(|(candidate, observation)| crate::orchestration::retarget::CandidateFacts {
                run_id: candidate.run_id.clone(),
                agent_uuid: candidate.agent_uuid.clone(),
                attempt: candidate.attempt,
                changed_paths: observation.changed_paths.clone(),
                hot_dirs: observation.hot_dirs.clone(),
                rounds: candidate.rounds,
            })
            .collect();
        let task_must_new = p.independent_acceptance.then_some("independent_acceptance");
        reuse_candidates = crate::orchestration::retarget::rank_reuse_candidates(&target_paths, &facts, task_must_new)
            .into_iter()
            .map(|candidate| crate::api::types::ReuseCandidateView {
                run_id: candidate.run_id,
                agent_uuid: candidate.agent_uuid,
                attempt: candidate.attempt,
                score: candidate.score,
                matched_paths: candidate.matched_paths,
                hot_dirs: candidate.hot_dirs,
                must_new: candidate.must_new.map(str::to_string),
            })
            .collect();
    }
    Ok(RunListResult { runs, pending_handover, reuse_candidates })
}

pub(super) fn get_run(st: &crate::runtime::State, run_id: &str, attempt: u32) -> Result<Run, RpcError> {
    st.orchestration
        .runs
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
        { core.lock().orchestration.runs.get(&p.run_id, p.attempt).and_then(|r| r.rounds.last().map(|r| r.round)) };
    loop {
        let notified = core.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        {
            let st = core.lock();
            let record = get_run(&st, &p.run_id, p.attempt)?;
            let node_state = st
                .orchestration
                .core
                .state()
                .nodes
                .get(&record.node_uuid)
                .map(|node| node.state)
                .unwrap_or(record.state);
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
                let wait = st
                    .orchestration
                    .core
                    .state()
                    .nodes
                    .get(&record.node_uuid)
                    .and_then(|node| node.wait.as_ref())
                    .or(record.wait.as_ref());
                let wait_reason = match &decision_pending {
                    Some(pending) => Some(format!("decision_pending: {}/{}", pending.tree_id, pending.question_id)),
                    None => wait.map(|wait| wait.wait_reason.clone()),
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
    let address = {
        let st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        record.terminal.ok_or_else(|| RpcError::invalid_params(format!("run {} has no terminal bound", p.run_id)))?
    };
    let id = resolve(core, &address)?;
    {
        let mut st = core.lock();
        if st.reg.terminals.get(&id).is_some_and(|t| t.is_live()) {
            st.killing.insert(id);
        }
    }
    core.kill(&[id]).await;
    {
        let mut st = core.lock();
        if let Ok(record) = get_run(&st, &p.run_id, p.attempt)
            && !record.state.is_terminal()
            && !record.is_chain()
        {
            let observed = crate::orchestration::run::transition::Observed::cancel(
                now_ms(),
                crate::orchestration::run::Outcome::Aborted,
                "cancelled by coordinator run.kill",
            );
            let _ = crate::orchestration::run::transition::apply(
                &mut st.orchestration.runs,
                &p.run_id,
                p.attempt,
                crate::orchestration::core_sm::NodeEvent::Cancel,
                &observed,
            );
            if let Some(node) = st.orchestration.core.state_mut().nodes.get_mut(&record.node_uuid) {
                let _ = crate::orchestration::core_sm::apply_node_event(
                    node,
                    crate::orchestration::core_sm::NodeEvent::Cancel,
                    &crate::orchestration::core_sm::NodeTransitionContext::default(),
                );
            }
            if let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(&record.agent_uuid)
                && let Ok(transition) = crate::orchestration::core_sm::transition_agent(
                    agent.state,
                    crate::orchestration::core_sm::AgentEvent::Retire,
                    &crate::orchestration::core_sm::AgentTransitionContext::default(),
                )
            {
                if transition.clear_queue {
                    agent.node_queue.clear();
                }
                agent.state = transition.next_state;
                agent.revision = agent.revision.saturating_add(1);
            }
            st.orchestration.runs.mark_dirty();
        }
    }
    save(core).await?;
    core.changed.notify_waiters();
    let st = core.lock();
    Ok(run_view(&get_run(&st, &p.run_id, p.attempt)?))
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
    let view = {
        let mut st = core.lock();
        let mut record = get_run(&st, &p.run_id, p.attempt)?;
        if record.state.is_terminal() {
            return Err(RpcError::new(
                "report_not_disposed",
                "this execution has finished its report window",
                "read the recorded disposition with torcho get",
            ));
        }
        if !crate::orchestration::identity::coordinator(core, p.coordinator_token.as_deref())
            && !crate::orchestration::identity::owns(&record, p.capability_token.as_deref(), p.generation)
        {
            return Err(crate::orchestration::roles::RoleRefusal {
                caller_role: Role::Worker,
                operation: Operation::ReportOwnAttempt.name(),
                holding_role: None,
            }
            .error());
        }
        crate::orchestration::run::verdict::record_report(
            &mut record,
            p.attempt,
            status,
            p.location.clone(),
            p.reason.clone(),
            p.basis.clone(),
        )?;
        let saved = st.orchestration.runs.put(record)?;
        run_view(&saved)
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
                &mut state.orchestration.runs,
                &facts,
                &barrier,
                p.machine.as_deref(),
            )?
        };
        for item in pending {
            let mut st = core.lock();
            let state = &mut *st;
            crate::orchestration::run::recover::finish_orphaned(
                &mut state.orchestration.runs,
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
        for record in st.orchestration.runs.runs.values() {
            if p.machine.as_deref().is_some_and(|m| record.machine.as_deref() != Some(m)) {
                continue;
            }
            let (class, detail) = crate::orchestration::run::recover::classify(record, &facts);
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
