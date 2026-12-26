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

        let mut idle_runs = Vec::new();
        for record in st.orchestration.core.runs().values() {
            let idle = st
                .orchestration
                .core
                .state()
                .agents
                .get(&record.agent_uuid)
                .is_some_and(|agent| agent.state == crate::orchestration::core_sm::AgentState::Idle);
            if !idle
                || !st.orchestration.core.is_current_attempt(record)
                || !st.orchestration.core.run_state(record).is_terminal()
            {
                continue;
            }
            let Some(workspace) =
                record.workspace_id.as_deref().and_then(|id| st.orchestration.workspaces.workspaces.get(id))
            else {
                continue;
            };
            let lease_holder =
                record.workspace_id.as_deref().and_then(|id| st.orchestration.core.state().worktree_bindings.get(id));
            let other_holder = st.orchestration.core.state().agents.values().any(|other| {
                other.agent_uuid != record.agent_uuid
                    && record.workspace_id.is_some()
                    && other.worktree_uuid == record.workspace_id
            });
            let lease_unique = lease_holder.is_some_and(|holder| holder == &record.agent_uuid) && !other_holder;
            let write_domain_clear = !st.orchestration.core.runs().values().any(|active| {
                if !st.orchestration.core.is_current_attempt(active)
                    || st.orchestration.core.run_state(active).is_terminal()
                    || active.run_id == record.run_id
                {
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
            view.latest_commit = observation.latest_commit.as_ref().map(|commit| crate::api::types::LatestCommitView {
                short: commit.short.clone(),
                subject: commit.subject.clone(),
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

/// Resolves a terminal address against this core's registry while the state
/// lock is already held: the read half of `api::resolve`, which re-locks.
fn resolve_local_id(core: &Core, st: &crate::runtime::State, address: &str) -> Result<u32, RpcError> {
    let local = crate::addr::local(address, &core.info.id, &core.info.name)?;
    st.reg.resolve(local)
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
    // A terminal run answers with its current view: the cancel is idempotent
    // and repeats no signal and no state write.
    {
        let st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        if st.orchestration.core.run_state(&record).is_terminal() {
            return Ok(run_view_in_state(Some(&st), &record));
        }
        if record.terminal.is_none() {
            return Err(RpcError::invalid_params(format!("run {} has no terminal bound", p.run_id)));
        }
    }
    let id = {
        let st = core.lock();
        let address = get_run(&st, &p.run_id, p.attempt)?.terminal.expect("checked above");
        resolve_local_id(core, &st, &address)?
    };
    // The terminal effect runs first; the finish observation it triggers parks
    // the attempt with the observed exit, and only then does the state machine
    // commit the cancel. Chain runs keep the chain machinery as their owner and
    // stay parked for it. A remote address fails closed in `resolve` before any
    // intent: this core cannot observe that stop, so nothing is signalled or
    // written and the machine and address come back in the error.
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
            && !st.orchestration.core.run_state(&record).is_terminal()
            && !record.is_chain()
        {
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
    save(core).await?;
    core.changed.notify_waiters();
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
        assert!(error.message.contains("box"), "{error:?}");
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
        drop(st);
        drop(core);
        remove_root(&root);
    }
}
