use super::*;

struct VerifierBindingGuard<'a> {
    core: &'a Core,
    run_id: String,
    attempt: u32,
    armed: bool,
}

impl Drop for VerifierBindingGuard<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut st = self.core.lock();
        let now = now_ms();
        let observed = crate::orchestration::run::transition::Observed::cancel(
            now,
            crate::orchestration::run::Outcome::Aborted,
            "dispatch failed after verifier assignment binding",
        );
        let _ = crate::orchestration::run::transition::apply(
            &mut st.orchestration.core,
            &self.run_id,
            self.attempt,
            crate::orchestration::core_sm::NodeEvent::Cancel,
            &observed,
        );
        let _ = st.orchestration.core.close_verifier_assignment_for_run(&self.run_id, now, "dispatch_failed");
        let _ = st.orchestration.save_core_state();
    }
}

fn require_resolved_caller(core: &Core, caller_role: Option<Role>, caller: Option<&str>) -> Result<(), RpcError> {
    if caller_role.is_none() {
        return Ok(());
    }
    let resolved = match caller {
        Some(caller) => {
            let st = core.lock();
            st.orchestration.core.resolve_caller_node(Some(caller))?
        }
        None => None,
    };
    if resolved.is_some() {
        return Ok(());
    }
    let detail = match caller {
        Some(caller) => format!("run-bound caller terminal {caller} does not resolve to an active node"),
        None => "run-bound delegate requires the calling run's terminal as caller".to_string(),
    };
    Err(RpcError::new(
        "missing_upstream",
        detail,
        "pass the active run terminal as caller, or omit the run capability for a top-level delegate",
    ))
}

pub(in crate::api) async fn run_delegate(core: Ctx<'_>, p: DelegateParams) -> Result<DelegateResult, RpcError> {
    use crate::orchestration::run::{ReclaimPolicy, Survival, TaskRef};
    let caller_role = gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::Delegate,
    )?;
    let caller_work_role = {
        let st = core.lock();
        run_work_role_from_capability(&st, p.run_capability.as_deref(), p.run_generation)?
    };
    let validated = validate_delegate_request(&p, caller_role.clone())?;
    let ValidatedDelegateRequest { window, survival, reclaim_policy, requested_role, explicit_role, parsed } =
        validated;

    if p.to.is_some() {
        require_resolved_caller(core, caller_role, p.caller.as_deref())?;
        return retarget::run_retarget(core, p, parsed, requested_role, caller_role, caller_work_role).await;
    }
    let request_ms = now_ms();
    let mode_label = parsed.label();

    if !core.startup_reconciled() {
        let detail = core.lock().orchestration.startup_error().map(|e| format!(": {e}")).unwrap_or_default();
        return Err(RpcError::new(
            crate::orchestration::admission::KIND_STARTUP,
            format!("the startup reconcile of run records has not run, so {mode_label}{detail}"),
            "run `torcho doctor` to inspect startup errors, then `torcho recover barrier clear --reason <reason>`",
        ));
    }

    let configured_root = crate::config::resolve_worktree_root(&core.paths.config)?;
    let root = crate::orchestration::workspace::canonicalize_with_ancestor(&configured_root)?;

    let checkout = PathBuf::from(&p.checkout);
    if crate::orchestration::git::is_bare(&checkout).await? {
        return Err(RpcError::new(
            crate::orchestration::workspace::KIND_BARE,
            format!("{} is a bare repository; torcho workspaces need a working tree", checkout.display()),
            "register a working checkout of the repository instead: merging and editing both need files on disk"
                .to_string(),
        ));
    }
    let common = crate::orchestration::git::common_dir(&checkout).await?;

    let (mode, graphs, suggestion, role_title, role_id) =
        resolve_delegate_mode(core, &common, &checkout, parsed, explicit_role).await?;

    let work_role = crate::orchestration::roles::resolve_work_role(requested_role, suggestion);
    if p.verifier_binding.is_some() && work_role != crate::orchestration::roles::WorkRole::Verifier {
        return Err(RpcError::invalid_params("verifier_binding requires the verifier work role"));
    }
    if p.verifier_binding.is_some() && (p.fork.is_some() || p.fork_through.is_some()) {
        return Err(RpcError::invalid_params("verifier_binding must not fork an existing session")
            .with_hint("dispatch a fresh verifier or reuse an eligible verifier with --to"));
    }
    if p.verifier_binding.is_some() && !crate::platform::sandbox::is_supported() {
        return Err(crate::orchestration::sandbox::sandbox_unsupported_platform(format!(
            "{} does not support an enforced verifier sandbox",
            crate::platform::sandbox::backend_name()
        )));
    }
    let roots = crate::orchestration::role_config::Roots::from_env(&checkout);
    if p.role_file.is_some() && p.role_json.is_some() {
        return Err(RpcError::invalid_params("pass either --role-file or --role-json, not both"));
    }
    if p.role_file.is_some() || p.role_json.is_some() {
        let dispatch_input = match (p.role_file.as_deref(), p.role_json.as_deref()) {
            (Some(path), None) => {
                crate::orchestration::role_config::templates::DispatchRoleInput::RoleFile(Path::new(path))
            }
            (None, Some(json)) => crate::orchestration::role_config::templates::DispatchRoleInput::InlineJson(json),
            _ => unreachable!("checked mutual exclusion above"),
        };
        crate::orchestration::role_config::templates::resolve_role_template(
            work_role.name(),
            &roots,
            Some(dispatch_input),
        )?;
    }
    let profile = crate::orchestration::role_config::resolve(work_role, &roots)?;
    let role_source = if requested_role.is_some() {
        "explicit --role"
    } else if suggestion == Some(work_role) {
        "leaf :ROLE: hint"
    } else {
        "the default role"
    };
    if let Some(role) = caller_role {
        if let DelegationVerdict::Denied { key } = delegation_verdict(role, caller_work_role, work_role) {
            return Err(delegation_denied_refusal(key, work_role, role_source));
        }
        if profile.permission.rank() > role.rank() {
            return Err(delegation_permission_refusal(
                role,
                caller_work_role,
                work_role,
                profile.permission,
                role_source,
            ));
        }
    }
    require_resolved_caller(core, caller_role, p.caller.as_deref())?;
    let fork = resolve_fork(core, p.fork.as_deref(), p.fork_through.as_deref(), &checkout).await?;
    let caller_space = window::caller_space(core, p.caller.as_deref());
    let desktop_space = window::desktop_space(window, work_role, p.caller.as_deref(), caller_space.as_deref())?;
    let task_key = mode.task_key();

    let sample_now = now_ms();
    let authority = load_authority_store(&orch_dir(core))?;
    let reuse_switch = load_reuse_idle_switch(core)?;
    let live_terminals = {
        let st = core.lock();
        let mut facts = crate::orchestration::admission::Facts::gather(
            &st,
            core.startup_reconciled(),
            sample_now,
            BTreeMap::new(),
            &authority,
        );
        apply_reuse_idle_switch(&mut facts, reuse_switch);
        facts.live_run_terminals()
    };
    let sample = crate::orchestration::admission::sample::local_async(live_terminals, sample_now).await;

    let run_id = crate::platform::random_hex();
    let node_uuid = crate::platform::random_hex();
    let agent_uuid = crate::platform::random_hex();
    let attempt = 1;

    let authority = load_authority_store(&orch_dir(core))?;
    let fork_grant = match &fork {
        Some(fork) => {
            let short = &run_id[..run_id.len().min(12)];
            let ws_name = format!("run-{short}");
            let target_path = {
                let st = core.lock();
                let repo = st.orchestration.workspaces.repo_by_common_dir(&common).ok_or_else(|| {
                    RpcError::new(
                        crate::orchestration::workspace::KIND_NOT_REGISTERED,
                        format!("repository for {} is not registered", checkout.display()),
                        "register the worktree through `torcho dispatch` or the `workspace.create` RPC first",
                    )
                })?;
                crate::orchestration::workspace::workspace_path(&root, &repo.name, &ws_name)?
            };
            derive_fork_grant(&authority, &fork.source_agent_uuid, &agent_uuid, &target_path, now_ms())?
        }
        None => None,
    };
    let (reused_workspace, mut reserve_guard) = {
        let mut st = core.lock();
        if !core.startup_reconciled() {
            let detail = st.orchestration.startup_error().map(|e| format!(": {e}")).unwrap_or_default();
            return Err(RpcError::new(
                crate::orchestration::admission::KIND_STARTUP,
                format!("the startup reconcile of run records has not run, so {mode_label}{detail}"),
                "run `torcho doctor` to inspect startup errors, then `torcho recover barrier clear --reason <reason>`",
            ));
        }
        let unreadable = st.orchestration.unreadable_tables();
        if !unreadable.is_empty() {
            return Err(RpcError::new(
                "unavailable",
                format!("orchestration records cannot be read: {}", unreadable.join("; ")),
                "inspect `torcho doctor` before delegating",
            ));
        }
        let (admitted_repo_id, admitted_claim, _) = match &mode {
            DelegateMode::OpenSpec { change, leaf_id } => {
                let repo = st.orchestration.register_repository_with_common_dir(&common, now_ms())?;
                let now = now_ms();
                let mut facts =
                    crate::orchestration::admission::Facts::gather(&st, true, now, BTreeMap::new(), &authority);
                apply_reuse_idle_switch(&mut facts, reuse_switch);
                let plan = crate::orchestration::admission::plan(
                    &[crate::orchestration::admission::Target {
                        repo_id: repo.repo_id,
                        checkout: checkout.clone(),
                        change: change.clone(),
                    }],
                    &facts,
                    &graphs,
                    &[],
                    &sample,
                );
                let target_result = plan.targets.into_iter().next().expect("single target");
                if let Some(refusal) = &target_result.refusal {
                    return Err(RpcError {
                        code: -32000,
                        kind: refusal.kind.clone(),
                        message: refusal.message.clone(),
                        hint: refusal.hint.clone(),
                    });
                }
                let key = crate::orchestration::run::TaskKey::OpenSpec(change.clone(), leaf_id.clone());
                let admitted = target_result.ready.iter().find(|a| a.key == key).cloned();
                let Some(admitted) = admitted else {
                    let detail = target_result
                        .not_admitted
                        .iter()
                        .find(|h| h.key == key)
                        .map(|h| h.detail.clone())
                        .unwrap_or_else(|| "the admission plan did not admit this leaf".to_string());
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("leaf {leaf_id} is held by admission: {detail}"),
                        format!("blocked by: {detail}; retry when the blocker is released"),
                    ));
                };
                if st.orchestration.core.runs().values().any(|r| {
                    crate::orchestration::run::holds_claim(st.orchestration.core.run_state(r)) && r.holds_task(&key)
                }) {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("leaf {leaf_id} already has an active run"),
                        format!("run `torcho run list` to inspect active runs for {change}"),
                    ));
                }
                (admitted.repo_id, admitted.claim, suggestion)
            }
            DelegateMode::Direct { task_id, claim, .. } => {
                let Some(repo_id) = st.orchestration.workspaces.repo_by_common_dir(&common).map(|repo| repo.repo_id)
                else {
                    return Err(RpcError::new(
                        crate::orchestration::workspace::KIND_NOT_REGISTERED,
                        format!("repository for {} is not registered", checkout.display()),
                        "register the worktree through `torcho dispatch` or the `workspace.create` RPC first",
                    ));
                };
                if st.orchestration.core.runs().values().any(|r| {
                    crate::orchestration::run::holds_claim(st.orchestration.core.run_state(r))
                        && r.holds_task(&task_key)
                }) {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("direct task {task_id} already has an active run"),
                        "run `torcho run list` and `torcho get` to inspect active runs",
                    ));
                }
                let now = now_ms();
                let mut facts =
                    crate::orchestration::admission::Facts::gather(&st, true, now, BTreeMap::new(), &authority);
                apply_reuse_idle_switch(&mut facts, reuse_switch);
                let candidate = crate::orchestration::admission::DirectCandidate {
                    repo_id,
                    task_id: task_id.clone(),
                    claim: claim.clone(),
                    ready_since: request_ms,
                    workspace_name: format!("run-{}", &run_id[..run_id.len().min(12)]),
                };
                let empty_graphs = BTreeMap::new();
                let plan = crate::orchestration::admission::plan(&[], &facts, &empty_graphs, &[candidate], &sample);
                if let Some(held) = plan.direct_not_admitted.iter().find(|h| h.key == task_key) {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("direct task {task_id} is held by admission ({}): {}", held.reason.name(), held.detail),
                        "run `torcho run list` and `torcho get` to see the holding run, and retry when it is released",
                    ));
                }
                let Some(admitted) = plan.direct_ready.iter().find(|a| a.key == task_key) else {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("direct task {task_id} was not admitted by the plan"),
                        "run `torcho run list` and `torcho get` to inspect runs",
                    ));
                };
                (admitted.repo_id.clone(), admitted.claim.clone(), suggestion)
            }
            DelegateMode::Chain { direct, steps, .. } => {
                let repo_id = if *direct {
                    st.orchestration.workspaces.repo_by_common_dir(&common).map(|repo| repo.repo_id).ok_or_else(
                        || {
                            RpcError::new(
                                crate::orchestration::workspace::KIND_NOT_REGISTERED,
                                format!("repository for {} is not registered", checkout.display()),
                                "register the worktree through `torcho dispatch` or the `workspace.create` RPC first",
                            )
                        },
                    )?
                } else {
                    st.orchestration.register_repository_with_common_dir(&common, now_ms())?.repo_id
                };
                let now = now_ms();
                let mut facts =
                    crate::orchestration::admission::Facts::gather(&st, true, now, BTreeMap::new(), &authority);
                apply_reuse_idle_switch(&mut facts, reuse_switch);
                let claims: Vec<crate::orchestration::admission::ChainClaim> = steps
                    .iter()
                    .map(|step| crate::orchestration::admission::ChainClaim {
                        key: step.task.key(),
                        leaf: step.task.leaf.clone(),
                        position: step.claim.position.clone().unwrap_or_else(|| step.task.leaf.clone()),
                        claim: step.claim.clone(),
                    })
                    .collect();
                if let Some((index, run_id, attempt)) =
                    crate::orchestration::admission::chain_active_key(&claims, &facts)
                {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!(
                            "chain step {}/{} {} already has an active run {run_id} attempt {attempt}",
                            index + 1,
                            steps.len(),
                            steps[index].task.leaf
                        ),
                        "run `torcho run list` and `torcho get` to inspect active runs",
                    ));
                }
                if let Some((index, conflict)) =
                    crate::orchestration::admission::chain_conflict(&repo_id, &claims, &facts)
                {
                    let kind = match conflict.crash {
                        graph::Crash::Resource { .. } => graph::KIND_RESOURCE,
                        _ => graph::KIND_WRITE_DOMAIN,
                    };
                    let hint = match (&conflict.wait, &conflict.cancel) {
                        (Some(wait), Some(cancel)) => format!(
                            "wait for the holding run with `{wait}`, or end it with `{cancel}`; do not retry until the chain claim union is free"
                        ),
                        _ => "wait for the holding run to release its claim, then retry the chain".to_string(),
                    };
                    return Err(RpcError::new(
                        kind,
                        format!("chain step {}/{} conflict: {}", index + 1, steps.len(), conflict.detail()),
                        hint,
                    ));
                }
                let probe = crate::orchestration::admission::DirectCandidate {
                    repo_id: repo_id.clone(),
                    task_id: steps[0].task.leaf.clone(),
                    claim: steps[0].claim.clone(),
                    ready_since: request_ms,
                    workspace_name: format!("run-{}", &run_id[..run_id.len().min(12)]),
                };
                let empty_graphs = BTreeMap::new();
                let plan = crate::orchestration::admission::plan(&[], &facts, &empty_graphs, &[probe], &sample);
                if let Some(held) = plan.direct_not_admitted.first() {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("chain is held by admission ({}): {}", held.reason.name(), held.detail),
                        "wait for resources to free, then retry the chain delegation",
                    ));
                }
                (repo_id, steps[0].claim.clone(), suggestion)
            }
        };
        let now = now_ms();
        let mut handover_claim_change = None;
        let (reused_ws, guard) = if let Some(ws_id) = p.workspace_id.as_deref() {
            let ws = st
                .orchestration
                .workspaces
                .workspaces
                .get(ws_id)
                .cloned()
                .ok_or_else(|| not_found("workspace", ws_id))?;
            if !Path::new(&ws.path).is_dir() {
                return Err(RpcError::new(
                    crate::orchestration::workspace::KIND_NOT_FOUND,
                    format!("workspace {ws_id} path {} does not exist on disk", ws.path),
                    "inspect `torcho worktree list`",
                ));
            }
            let common_ws = crate::orchestration::workspace::canonical_or_self(Path::new(&ws.common_dir));
            if common_ws != crate::orchestration::workspace::canonical_or_self(&common) {
                return Err(RpcError::new(
                    crate::orchestration::workspace::KIND_MISMATCH,
                    format!("workspace {ws_id} belongs to repository {}, not {}", ws.common_dir, common.display()),
                    "pass a workspace belonging to the target repository checkout",
                ));
            }
            let caller_agent_id = p.caller.as_deref().and_then(|caller| {
                st.orchestration
                    .core
                    .state()
                    .agents
                    .values()
                    .find(|agent| agent.terminal_address.as_deref() == Some(caller) || agent.agent_uuid == caller)
                    .map(|agent| agent.agent_uuid.as_str())
            });
            let placement = super::placement::decide_delegate_placement(
                &st.orchestration.core,
                caller_agent_id,
                Some(ws_id),
                None,
                fork.is_some(),
                true,
                &admitted_claim,
            )?;
            let declared_scopes = super::placement::scopes_from_claim(&admitted_claim)?;
            if matches!(placement, crate::orchestration::write_scope::PlacementDecision::ShareParentCheckout { .. })
                && !declared_scopes.is_empty()
            {
                let caller_handle = caller_agent_id
                    .and_then(|id| st.orchestration.core.state().agents.get(id))
                    .and_then(|agent| super::handles::bound_agent_label(&st.reg.terminals, agent))
                    .or_else(|| p.caller.clone())
                    .unwrap_or_else(|| "delegate".to_string());
                super::placement::check_shared_claim_conflicts(
                    &st.orchestration.core,
                    ws_id,
                    ws.generation,
                    &node_uuid,
                    &caller_handle,
                    &declared_scopes,
                    false,
                    true,
                )?;
            }
            if st.orchestration.workspaces.reserving_workspaces.contains(ws_id)
                || st.orchestration.workspaces.removing_workspaces.contains(ws_id)
            {
                return Err(RpcError::new(
                    "workspace_busy",
                    format!("workspace {ws_id} is currently reserved by another operation"),
                    "retry after the concurrent workspace operation completes",
                ));
            }
            if let Some(holder) = st.orchestration.core.runs().values().find(|run| {
                !st.orchestration.core.run_state(run).is_terminal() && run.workspace_id.as_deref() == Some(ws_id)
            }) {
                return Err(RpcError::new(
                    "workspace_busy",
                    format!("workspace {ws_id} is bound to active run {}", holder.run_id),
                    "wait for the active run to finish or inspect `torcho doctor`",
                ));
            }
            if let Some(pred) = st
                .orchestration
                .core
                .runs()
                .values()
                .find(|run| {
                    run.workspace_id.as_deref() == Some(ws_id)
                        && run.chain.as_ref().is_some_and(|chain| chain.completed_ms.is_none())
                })
                .cloned()
            {
                let total = pred.chain.as_ref().map_or(0, |chain| chain.steps.len());
                return Err(RpcError::new(
                    "workspace_busy",
                    format!(
                        "workspace {ws_id} is bound to incomplete chain run {} attempt {} ({} of {total} steps verified); an incomplete chain is not taken over",
                        pred.run_id,
                        pred.attempt,
                        pred.chain_verified_count()
                    ),
                    "finish or abort the predecessor chain and use a new workspace; the incomplete chain cannot be adopted",
                ));
            }
            if let DelegateMode::Direct { task_id, .. } = &mode {
                let pending: Vec<Run> = st
                    .orchestration
                    .core
                    .runs()
                    .values()
                    .filter(|r| {
                        r.workspace_id.as_deref() == Some(ws_id)
                            && crate::orchestration::run::is_pending_handover(
                                r,
                                st.orchestration.core.run_state(r),
                                &st.orchestration.workspaces,
                            )
                    })
                    .cloned()
                    .collect();
                if !pending.is_empty() {
                    let Some(pred) = pending.into_iter().find(|r| r.task.key() == task_key) else {
                        return Err(RpcError::new(
                            crate::orchestration::workspace::KIND_MISMATCH,
                            format!("workspace {ws_id} has no pending handover for direct task {task_id}"),
                            "pass the workspace retained by the terminated run for this task id, or omit --workspace",
                        ));
                    };
                    let old_claim = pred.claim.clone().expect("loaded runs carry a claim snapshot");
                    if old_claim != admitted_claim {
                        handover_claim_change = Some(crate::orchestration::run::HandoverClaimChange {
                            workspace_id: ws_id.to_string(),
                            predecessor_run_id: pred.run_id,
                            predecessor_attempt: pred.attempt,
                            recorded_ms: now,
                            claim: old_claim,
                        });
                    }
                }
            }
            st.orchestration.workspaces.reserving_workspaces.insert(ws_id.to_string());
            let guard = WorkspaceReservation::new(core.core.clone(), ReservationKind::Reserving, ws_id.to_string());
            (Some(ws), Some(guard))
        } else {
            (None, None)
        };

        let (record_task, record_acceptance, record_claim, record_chain) = match &mode {
            DelegateMode::OpenSpec { change, leaf_id } => {
                (TaskRef::openspec(change, leaf_id), p.accept.clone(), Some(admitted_claim.clone()), None)
            }
            DelegateMode::Direct { task_id, title, .. } => {
                (TaskRef::direct(task_id, title.clone()), p.accept.clone(), Some(admitted_claim.clone()), None)
            }
            DelegateMode::Chain { steps, .. } => {
                use crate::orchestration::run::{ChainStep, StepState, TaskChain};
                let first = &steps[0];
                let chain_steps = steps
                    .iter()
                    .enumerate()
                    .map(|(index, step)| ChainStep {
                        task: step.task.clone(),
                        claim: step.claim.clone(),
                        acceptance: step.acceptance.clone(),
                        prompt: step.prompt.clone(),
                        state: if index == 0 { StepState::Active } else { StepState::Pending },
                        evidence: Default::default(),
                        outcomes: Vec::new(),
                        prompt_sent_ms: None,
                        final_text: String::new(),
                    })
                    .collect();
                (
                    first.task.clone(),
                    Vec::new(),
                    Some(first.claim.clone()),
                    Some(TaskChain {
                        steps: chain_steps,
                        current: 0,
                        completed_ms: None,
                        workspace_path: None,
                        branch: None,
                    }),
                )
            }
        };
        let mut record = Run {
            run_id: run_id.clone(),
            node_uuid: node_uuid.clone(),
            agent_uuid: agent_uuid.clone(),
            attempt,
            revision: 0,
            reclaim_policy: ReclaimPolicy::WhenDone,
            survival: Survival::EphemeralParent,
            role: "worker".into(),
            work_role: None,
            task: record_task,
            acceptance: record_acceptance,
            acceptance_record: None,
            retained_attempts: Vec::new(),
            settlement: None,
            machine: None,
            terminal: None,
            workspace_id: None,
            repo_id: Some(admitted_repo_id),
            claim: record_claim,
            handover_claim_change,
            capability_digest: None,
            capability_generation: None,
            bound_pid: None,
            bound_started_ms: None,
            parent_terminal: p.caller.clone(),
            parent_exited_ms: None,
            handover: None,
            evidence: Default::default(),
            verify: None,
            report: Default::default(),
            last_exit: Default::default(),
            stop_evidence: None,
            outcome: None,
            rounds: Vec::new(),
            chain: record_chain,
            created_ms: now,
            updated_ms: now,
            history: Vec::new(),
        };
        crate::orchestration::roles::apply_admission_role(
            &mut record,
            NodeState::Pending,
            work_role,
            profile.permission,
        )?;
        crate::orchestration::run::policy::apply_admission_policy(
            &mut record,
            NodeState::Pending,
            reclaim_policy,
            survival,
        )?;
        let window_mode = if p.window.as_deref() == Some("none") {
            crate::orchestration::core_sm::AgentWindowMode::Headless
        } else {
            crate::orchestration::core_sm::AgentWindowMode::Visible
        };
        let parent_agent_uuid = match &fork {
            Some(fork) => Some(fork.source_agent_uuid.clone()),
            None => p.caller.as_deref().and_then(|caller| {
                st.orchestration
                    .core
                    .state()
                    .agents
                    .values()
                    .find(|a| a.terminal_address.as_deref() == Some(caller))
                    .map(|a| a.agent_uuid.clone())
            }),
        };
        let caller_agent_uuid = p
            .caller
            .as_deref()
            .and_then(|caller| {
                st.orchestration
                    .core
                    .state()
                    .agents
                    .values()
                    .find(|agent| agent.terminal_address.as_deref() == Some(caller))
                    .map(|agent| agent.agent_uuid.clone())
            })
            .unwrap_or_else(|| agent_uuid.clone());
        let caller_scope = crate::orchestration::authority::write_scope(
            &authority.snapshot_for(&crate::orchestration::authority::Principal::Agent(caller_agent_uuid), now_ms()),
        );
        if !matches!(caller_scope, crate::orchestration::authority::WriteScope::Empty)
            && let Err(violation) =
                crate::orchestration::dispatch_scope::write_scope_covers(&caller_scope, &admitted_claim)
        {
            return Err(RpcError::new(
                violation.kind(),
                violation.to_string(),
                "widen the agent write scope or pick a task inside it",
            ));
        }
        if let (Some(fork), Some(grant)) = (&fork, &fork_grant) {
            persist_fork_grant(&orch_dir(core), &fork.source_agent_uuid, grant, now)?;
        }
        let verifier_core_before = (work_role == crate::orchestration::roles::WorkRole::Verifier
            && p.verifier_binding.is_some())
        .then(|| st.orchestration.core.clone());
        if !st.orchestration.core.state().agents.contains_key(&agent_uuid) {
            st.orchestration.core.insert_agent(crate::orchestration::core_sm::AgentRow {
                agent_uuid: agent_uuid.clone(),
                handle: String::new(),
                display_name: format!("{} ({})", work_role.name(), &agent_uuid[..agent_uuid.len().min(8)]),
                revision: 0,
                state: crate::orchestration::core_sm::AgentState::Ready,
                parent_agent_uuid,
                worktree_uuid: None,
                node_queue: Vec::new(),
                inbox: Vec::new(),
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: crate::orchestration::sandbox::EnforcementState::Disabled,
                window_mode,
                terminal_address: None,
                session: fork.as_ref().map(|fork| fork.session.clone()),
            })?;
        }
        if !st.orchestration.core.state().nodes.contains_key(&node_uuid) {
            let handle = st.orchestration.core.allocate_node_handle();
            let node_kind = if work_role == crate::orchestration::roles::WorkRole::Verifier {
                crate::orchestration::core_sm::NodeKind::Verify
            } else {
                crate::orchestration::core_sm::NodeKind::Task
            };
            let fallback = if !record.task.change.is_empty() && !record.task.leaf.is_empty() {
                format!("{}:{}", record.task.change, record.task.leaf)
            } else if !record.task.leaf.is_empty() {
                record.task.leaf.clone()
            } else {
                work_role.name().to_string()
            };
            let (title, summary) = crate::orchestration::core_sm::normalize_node_metadata(
                node_kind,
                record.task.title.as_deref(),
                None,
                &fallback,
                record.task.title.as_deref().unwrap_or(&fallback),
            )?;
            st.orchestration.core.insert_node(crate::orchestration::core_sm::NodeRow {
                node_uuid: node_uuid.clone(),
                handle,
                node_kind,
                title,
                summary,
                revision: 0,
                state: NodeState::Pending,
                attempt,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: if work_role.writes_code() {
                    std::collections::BTreeSet::from([agent_uuid.clone()])
                } else {
                    std::collections::BTreeSet::new()
                },
                deterministic_receipt: None,
                decision_cursor: None,
            })?;
        }
        let verify_target = (work_role == crate::orchestration::roles::WorkRole::Verifier).then(|| {
            let target_key = record.task.key();
            st.orchestration
                .core
                .runs()
                .values()
                .filter(|run| {
                    run.node_uuid != node_uuid
                        && run.task.key() == target_key
                        && st
                            .orchestration
                            .core
                            .state()
                            .nodes
                            .get(&run.node_uuid)
                            .is_some_and(|n| n.node_kind != crate::orchestration::core_sm::NodeKind::Verify)
                })
                .max_by_key(|run| (run.updated_ms, run.attempt))
                .map(|run| run.node_uuid.clone())
        });
        st.orchestration.core.put_run(record)?;
        st.orchestration.core.append_spawned_for_caller(
            p.caller.as_deref(),
            &node_uuid,
            &format!("delegate:{node_uuid}"),
        )?;
        if let Some(Some(target_node_uuid)) = &verify_target {
            st.orchestration.core.append_typed_edge(
                crate::orchestration::core_sm::RuntimeEdgeKind::Verifies,
                &node_uuid,
                target_node_uuid,
                &format!("delegate:{node_uuid}:verifies"),
            )?;
        }
        if let Some(binding) = p.verifier_binding.as_ref() {
            let bound = (|| -> Result<(), RpcError> {
                let verifier_handle = {
                    let agent = st
                        .orchestration
                        .core
                        .state()
                        .agents
                        .get(&agent_uuid)
                        .ok_or_else(|| RpcError::internal("verifier agent vanished before assignment binding"))?;
                    match super::handles::bound_agent_label(&st.reg.terminals, agent) {
                        Some(label) => label,
                        None => st
                            .reg
                            .next_semantic_terminal_label(crate::terminals::CHILD_LABEL_SPACE, &agent_uuid)?,
                    }
                };
                let staged = crate::orchestration::verifier_assignment::stage_for_runs(
                    &st.orchestration.core,
                    binding,
                    &run_id,
                    &node_uuid,
                    &agent_uuid,
                    &verifier_handle,
                )?;
                let assignment = staged.into_assignment(now)?;
                if let Some(prior) = binding.replace_verify_run_id.as_deref() {
                    st.orchestration.core.replace_verifier_assignment(assignment, prior, now)?;
                } else {
                    st.orchestration.core.bind_verifier_assignment(assignment)?;
                }
                Ok(())
            })();
            if let Err(error) = bound {
                if let Some(before) = verifier_core_before {
                    st.orchestration.core = before;
                }
                return Err(error);
            }
        }
        st.orchestration.save_dirty();
        crate::orchestration::docs::publish(core, &mut st);
        (reused_ws, guard)
    };
    let mut verifier_binding_guard = p.verifier_binding.as_ref().map(|_| VerifierBindingGuard {
        core: core.core.as_ref(),
        run_id: run_id.clone(),
        attempt,
        armed: true,
    });

    // Durable barrier: Pending must be flushed to core-state.json before any worktree or terminal is created.
    core.flush_saved().await?;

    let short = &run_id[..12];
    let workspace = if let Some(existing) = reused_workspace {
        existing
    } else {
        let ws_name = format!("run-{short}");
        let ws_branch = format!("torcho/{short}");
        let workspace_result: Result<crate::orchestration::types::WorkspaceRecord, RpcError> = async {
            use crate::orchestration::workspace::{
                CreatePlan, create_worktree_git, prepare_create, rollback_worktree_git,
            };
            let (base, worktree_checkout) = match &fork {
                Some(fork) => (fork.head.as_str(), fork.checkout.as_path()),
                None => ("HEAD", checkout.as_path()),
            };
            let (repo, target_path, target_text, guard) = {
                let mut st = core.lock();
                let repo = st.orchestration.register_repository_with_common_dir(&common, now_ms())?;
                match prepare_create(&st.orchestration.workspaces, &root, &repo, &ws_name, &ws_branch, base)? {
                    CreatePlan::Reused(record) => return Ok(record),
                    CreatePlan::Create { target, target_text } => {
                        st.orchestration.workspaces.creating_workspaces.insert(target_text.clone());
                        let guard = WorkspaceReservation::new(
                            core.core.clone(),
                            ReservationKind::Creating,
                            target_text.clone(),
                        );
                        (repo, target, target_text, guard)
                    }
                }
            };
            let created_common = create_worktree_git(worktree_checkout, &target_path, &ws_branch, base).await?;
            let committed = {
                let mut st = core.lock();
                let res = st.orchestration.commit_workspace_create(
                    &repo,
                    target_text,
                    &ws_name,
                    &ws_branch,
                    &created_common,
                    now_ms(),
                );
                guard.release(&mut st);
                res
            };
            match committed {
                Ok(outcome) => Ok(outcome.record),
                Err(e) => {
                    rollback_worktree_git(&checkout, &target_path).await;
                    Err(e)
                }
            }
        }
        .await;
        match workspace_result {
            Ok(record) => record,
            Err(err) => {
                park_step(core, &run_id, attempt, "workspace creation", &err).await;
                return Err(err);
            }
        }
    };
    {
        let mut st = core.lock();
        let mut current = get_run(&st, &run_id, attempt)?;
        current.workspace_id = Some(workspace.workspace_id.clone());
        if let Some(chain) = current.chain.as_mut() {
            chain.workspace_path = Some(workspace.path.clone());
            chain.branch = Some(workspace.branch.clone());
        }
        st.orchestration.core.put(current)?;
    }
    let role_mount =
        match super::role_mount::RoleMount::prepare(&core.paths.state, &run_id, &profile, &role_title, &role_id) {
            Ok(mount) => mount,
            Err(err) => {
                park_step(core, &run_id, attempt, "role mount", &err).await;
                return Err(err);
            }
        };
    let mut role_file_guard = super::role_mount::RoleFileGuard::new(role_mount.role_file.as_deref());
    // Step: capability mint, before the terminal starts (token-order seam).
    let (token, digest) = crate::orchestration::identity::mint_capability();
    let token_hex: String = token.iter().map(|b| format!("{b:02x}")).collect();
    let (flags, next_generation) = {
        let st = core.lock();
        let flags = crate::orchestration::run::hooks::spawn_flags(&get_run(&st, &run_id, attempt)?);
        let generation = st
            .orchestration
            .core
            .runs()
            .values()
            .filter(|r| r.workspace_id.as_deref() == Some(workspace.workspace_id.as_str()))
            .filter_map(|r| r.capability_generation)
            .max()
            .unwrap_or(0)
            + 1;
        (flags, generation)
    };
    // Step: terminal start, token and monotonic generation in the spawn environment.
    let mut env: BTreeMap<String, String> = BTreeMap::new();
    env.insert("TORCHO_LEASE_TOKEN".into(), token_hex);
    env.insert("TORCHO_LEASE_GENERATION".into(), next_generation.to_string());
    role_mount.insert_env(&mut env, work_role, profile.permission, &run_id, &agent_uuid, &profile);
    let is_assigned_verifier =
        work_role == crate::orchestration::roles::WorkRole::Verifier && p.verifier_binding.is_some();
    let verifier_handle = if is_assigned_verifier {
        let label_res = {
            let st = core.lock();
            match st
                .orchestration
                .core
                .state()
                .agents
                .get(&agent_uuid)
                .and_then(|agent| super::handles::bound_agent_label(&st.reg.terminals, agent))
            {
                Some(label) => Ok(label),
                None => st
                    .reg
                    .next_semantic_terminal_label(crate::terminals::CHILD_LABEL_SPACE, &agent_uuid),
            }
        };
        match label_res {
            Ok(label) => Some(label),
            Err(err) => {
                park_step(core, &run_id, attempt, "verifier terminal label", &err).await;
                return Err(err);
            }
        }
    } else {
        None
    };
    let sandbox_options = if is_assigned_verifier {
        crate::orchestration::sandbox::SandboxOptions {
            mode: crate::orchestration::sandbox::SandboxMode::ReadOnly,
            git_commit: false,
            allow_cargo_window_lock_proxy: false,
            allow_outbound_network: false,
        }
    } else {
        crate::orchestration::sandbox::SandboxOptions {
            mode: match parse_sandbox_mode(p.sandbox.as_deref()) {
                Ok(mode) => mode,
                Err(err) => {
                    record_sandbox_state(
                        core,
                        &agent_uuid,
                        attempt,
                        crate::orchestration::sandbox::EnforcementState::FailedClosed { reason: err.message.clone() },
                    );
                    park_step(core, &run_id, attempt, "sandbox options", &err).await;
                    return Err(err);
                }
            },
            git_commit: p.sandbox_git_commit,
            allow_cargo_window_lock_proxy: p.sandbox_proxy_lock,
            allow_outbound_network: p.sandbox_network,
        }
    };
    let verifier_personal_dir = if is_assigned_verifier {
        let change = match &mode {
            DelegateMode::OpenSpec { change, .. } => Some(change.as_str()),
            DelegateMode::Direct { .. } => None,
            DelegateMode::Chain { steps, .. } => (!steps.is_empty()).then(|| steps[0].task.change.as_str()),
        };
        match change {
            Some(change) => {
                let handle = verifier_handle.as_deref().ok_or_else(|| {
                    RpcError::internal("verifier agent vanished before personal directory preparation")
                })?;
                match crate::orchestration::session_root::personal_work_dir(Some(change), handle) {
                    Ok(relative) => Some(PathBuf::from(&workspace.path).join(relative)),
                    Err(error) => {
                        park_step(core, &run_id, attempt, "verifier personal directory", &error).await;
                        return Err(error);
                    }
                }
            }
            None => None,
        }
    } else {
        None
    };
    let (sandbox_plan, sandbox_tmpdir) = if is_assigned_verifier {
        let verifier_agent_uuid = agent_uuid.clone();
        match prepare_verifier_sandbox_plan(
            core,
            &run_id,
            &verifier_agent_uuid,
            verifier_personal_dir.as_deref(),
            &workspace.path,
            &workspace.common_dir,
            role_mount.role_file.as_deref(),
        )
        .await
        {
            Ok((plan, tmpdir)) => (Some(plan), Some(tmpdir)),
            Err(err) => {
                record_sandbox_state(
                    core,
                    &agent_uuid,
                    attempt,
                    crate::orchestration::sandbox::EnforcementState::FailedClosed { reason: err.message.clone() },
                );
                park_step(core, &run_id, attempt, "sandbox prepare", &err).await;
                return Err(err);
            }
        }
    } else if sandbox_options.mode == crate::orchestration::sandbox::SandboxMode::Disabled {
        (None, None)
    } else {
        match prepare_sandbox_plan(
            core,
            &run_id,
            p.caller.as_deref(),
            &workspace.path,
            &workspace.common_dir,
            role_mount.role_file.as_deref(),
            &sandbox_options,
        )
        .await
        {
            Ok((plan, tmpdir)) => (Some(plan), Some(tmpdir)),
            Err(err) => {
                record_sandbox_state(
                    core,
                    &agent_uuid,
                    attempt,
                    crate::orchestration::sandbox::EnforcementState::FailedClosed { reason: err.message.clone() },
                );
                park_step(core, &run_id, attempt, "sandbox prepare", &err).await;
                return Err(err);
            }
        }
    };
    let mut sandbox_tmpdir_guard = SandboxTmpdirGuard::new(sandbox_tmpdir.clone());
    if let Some(tmpdir) = &sandbox_tmpdir {
        env.insert("TMPDIR".into(), tmpdir.display().to_string());
    }
    let delegator_agent_uuid = {
        let st = core.lock();
        invoking_run(&st, p.run_capability.as_deref(), p.run_generation).map(|run| run.agent_uuid.clone())
    };
    if let Err(err) = seed_admission_grant(
        &orch_dir(core),
        &agent_uuid,
        work_role,
        profile.permission,
        &profile.body,
        delegator_agent_uuid.as_deref(),
        now_ms(),
    ) {
        park_step(core, &run_id, attempt, "admission grant", &err).await;
        return Err(err);
    }
    let mut labels = role_mount.labels(work_role, profile.permission, permission_role_name(work_role), &run_id);
    if let Some(space) = desktop_space {
        labels.push(crate::api::types::Label(window::SPACE_LABEL.into(), space));
    }
    let mut argv = p.program.clone();
    let pi_session = if fork.is_none() && sandbox_plan.is_none() {
        match crate::orchestration::retarget::prepare_pi_session(
            &core.paths.state,
            &agent_uuid,
            Path::new(&workspace.path),
            &mut argv,
        ) {
            Ok(session) => session,
            Err(err) => {
                park_step(core, &run_id, attempt, "Pi session preparation", &err).await;
                return Err(err);
            }
        }
    } else {
        None
    };
    let codex_session = if fork.is_none() && sandbox_plan.is_none() {
        let runtime_dir = core
            .paths
            .socket
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| core.paths.state.clone());
        match crate::orchestration::conversation::codex::bind_dispatch_argv(
            &argv,
            Path::new(&workspace.path),
            &runtime_dir,
        ) {
            Ok(Some((wrapped, session))) => {
                argv = wrapped;
                Some(session)
            }
            Ok(None) => None,
            Err(err) => {
                park_step(core, &run_id, attempt, "Codex session binding", &err).await;
                return Err(err);
            }
        }
    } else {
        None
    };
    let run_params = RunParams {
        argv,
        line: None,
        prompt: if matches!(mode, DelegateMode::Chain { .. }) { None } else { p.prompt.clone() },
        size: None,
        display: None,
        name: Some(super::role_mount::terminal_name(work_role, &run_id)),
        cwd: Some(workspace.path.clone()),
        on: None,
        env,
        labels,
        parent: p.caller.clone(),
        no_parent: p.caller.is_none(),
        no_notify: false,
        outlive_parent: !flags.die_with_parent,
        rm: false,
        keep: true,
        wait: false,
        bg: true,
        timeout: None,
        caller: p.caller.clone(),
    };
    let role = crate::api::run::RoleCarrier {
        body: profile.body.clone(),
        skills: profile.skills.clone(),
        role_file: role_mount.role_file.clone(),
        sandbox_plan: sandbox_plan.clone(),
        fork: fork.as_ref().map(|fork| fork.launch.clone()),
    };
    let run_result = match crate::api::run::terminal_run_with_role(core, run_params, role).await {
        Ok(result) => result,
        Err(err) => {
            if sandbox_plan.is_some() {
                record_sandbox_state(
                    core,
                    &agent_uuid,
                    attempt,
                    crate::orchestration::sandbox::EnforcementState::FailedClosed { reason: err.message.clone() },
                );
            }
            park_step(core, &run_id, attempt, "terminal start", &err).await;
            return Err(err);
        }
    };
    if let Some(failed) = run_result.first_message.as_ref().filter(|message| !message.sent) {
        let reason = failed.reason.clone().unwrap_or_else(|| "first message was not sent".to_string());
        let err = RpcError::new(
            "precondition_unmet",
            format!("terminal {} did not receive the first message: {reason}", run_result.terminal.0.address),
            "check the terminal with `torcho get` or `torcho read`, then retry once the program is ready",
        );
        park_step(core, &run_id, attempt, "first message", &err).await;
        return Err(err);
    }
    let started = run_result.terminal.0;
    sandbox_tmpdir_guard.disarm();
    if let Some(plan) = &sandbox_plan {
        record_sandbox_state(
            core,
            &agent_uuid,
            attempt,
            crate::orchestration::sandbox::EnforcementState::Enforced {
                backend: crate::platform::sandbox::backend_name().into(),
                max_revocation_epoch: plan.max_revocation_epoch,
                active_grant_ids: plan.active_grant_ids.clone(),
                plan: Some(plan.clone()),
            },
        );
    }
    let address = started.address.clone();
    {
        let mut st = core.lock();
        if let Some(terminal) = st.reg.terminals.values_mut().find(|t| t.address == address) {
            terminal.die_with_parent = flags.die_with_parent;
        }
        let mut current = get_run(&st, &run_id, attempt)?;
        current.terminal = Some(address.clone());
        st.orchestration.core.put(current)?;
    }
    // Step: bind capability digest, generation, and terminal identity on the run.
    let bind_result = {
        let mut st = core.lock();
        let terminal = st
            .reg
            .terminals
            .values()
            .find(|t| t.address == address)
            .cloned()
            .ok_or_else(|| RpcError::internal(format!("terminal {address} vanished after start")))?;
        if let Some(holder) = st.orchestration.core.runs().values().find(|r| {
            r.run_id != run_id
                && !st.orchestration.core.run_state(r).is_terminal()
                && r.workspace_id.as_deref() == Some(workspace.workspace_id.as_str())
        }) {
            Err(RpcError::new(
                "workspace_busy",
                format!("workspace {} is already bound to active run {}", workspace.workspace_id, holder.run_id),
                "wait for the active run on this workspace to finish before delegating another",
            ))
        } else {
            let mut current = get_run(&st, &run_id, attempt)?;
            current.capability_digest = Some(digest);
            current.capability_generation = Some(next_generation);
            current.bound_pid = terminal.pid;
            current.bound_started_ms = Some(terminal.created_ms);
            st.orchestration.core.put(current)?;
            Ok(())
        }
    };
    if let Err(err) = bind_result {
        park_step(core, &run_id, attempt, "capability binding", &err).await;
        return Err(err);
    }
    let label_result = {
        let mut st = core.lock();
        if let Some(terminal_id) = crate::terminals::parse_id(&address)
            && st.reg.terminals.get(&terminal_id).is_some_and(|terminal| terminal.is_live())
        {
            let assigned = if is_assigned_verifier
                && let Some(expected_label) = verifier_handle.as_deref()
            {
                st.reg.assign_terminal_label(
                    terminal_id,
                    crate::terminals::CHILD_LABEL_SPACE,
                    Some(expected_label),
                    crate::terminals::LabelSource::Dispatch,
                    Some(&agent_uuid),
                )
            } else {
                st.reg.assign_semantic_terminal_label(
                    terminal_id,
                    crate::terminals::CHILD_LABEL_SPACE,
                    &agent_uuid,
                    crate::terminals::LabelSource::Dispatch,
                    Some(&agent_uuid),
                )
            };
            if assigned.is_ok() {
                core.save(&st);
            }
            assigned.map(|_| ())
        } else {
            Ok(())
        }
    };
    if let Err(err) = label_result {
        park_step(core, &run_id, attempt, "terminal label assignment", &err).await;
        return Err(err);
    }
    // Step: Provisioned.
    {
        let mut st = core.lock();
        let now = now_ms();
        if p.workspace_id.is_some() {
            let state = &mut *st;
            if matches!(mode, DelegateMode::Direct { .. }) {
                crate::orchestration::run::orphan::supersede_handover_for_key(
                    &mut state.orchestration.core,
                    &state.orchestration.workspaces,
                    &workspace.workspace_id,
                    &run_id,
                    &task_key,
                    now,
                );
            } else {
                crate::orchestration::run::orphan::supersede_pending_handovers(
                    &mut state.orchestration.core,
                    &state.orchestration.workspaces,
                    &workspace.workspace_id,
                    &run_id,
                    now,
                );
            }
        }
        if let Some(guard) = reserve_guard.take() {
            guard.release(&mut st);
        }
        let observed = crate::orchestration::run::transition::Observed { now_ms: now, ..Default::default() };
        crate::orchestration::run::transition::apply(
            &mut st.orchestration.core,
            &run_id,
            attempt,
            crate::orchestration::core_sm::NodeEvent::DependenciesSatisfied,
            &observed,
        )?;
        if let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(&agent_uuid) {
            agent.terminal_address = Some(address.clone());
            agent.worktree_uuid = Some(workspace.workspace_id.clone());
            if let Some(session) = pi_session {
                agent.session = Some(session);
            }
            if let Some(session) = codex_session {
                agent.session = Some(session);
            }
            agent.state = crate::orchestration::core_sm::AgentState::Ready;
            agent.revision = agent.revision.saturating_add(1);
        }
        st.orchestration.core.state_mut().worktree_bindings.insert(workspace.workspace_id.clone(), agent_uuid.clone());
    }
    // Step: Executing, on the observed program start (the only timer is
    // the start timeout, event-driven on Core.changed).
    let spawn_ms = std::env::var("HC_SPAWN_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(10_000);
    let deadline = std::time::Instant::now() + Duration::from_millis(spawn_ms);
    let terminal_now = loop {
        let found = {
            let st = core.lock();
            st.reg.terminals.values().find(|t| t.address == address).cloned()
        };
        match &found {
            Some(terminal) if crate::orchestration::run::provision::program_start_observed(terminal) => break found,
            _ if std::time::Instant::now() >= deadline => break found,
            _ => {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                let _ = tokio::time::timeout(remaining, core.changed.notified()).await;
            }
        }
    };
    let executed = {
        let mut st = core.lock();
        match &terminal_now {
            Some(terminal) => {
                let active = crate::orchestration::run::provision::mark_executing(
                    &mut st.orchestration.core,
                    &run_id,
                    attempt,
                    terminal,
                    now_ms(),
                )?;
                if let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(&agent_uuid) {
                    agent.state = crate::orchestration::core_sm::AgentState::Active;
                    agent.revision = agent.revision.saturating_add(1);
                }
                active
            }
            None => {
                let err = RpcError::new(
                    "precondition_unmet",
                    format!("terminal {address} vanished before its program start was observed"),
                    "run `torcho get` to see the execution, and `torcho recover` to classify it",
                );
                drop(st);
                park_step(core, &run_id, attempt, "program start", &err).await;
                return Err(err);
            }
        }
    };
    if let Some(guard) = verifier_binding_guard.as_mut() {
        guard.armed = false;
    }
    save(core).await?;
    if executed.chain.is_some() {
        core.changed.notify_waiters();
    }
    role_file_guard.disarm();
    let (view, agent_handle, node_handle) = {
        let st = core.lock();
        let state = st.orchestration.core.state();
        (
            run_view_in_state(Some(&st), &executed),
            state
                .agents
                .get(&agent_uuid)
                .and_then(|agent| super::handles::bound_agent_label(&st.reg.terminals, agent))
                .unwrap_or_default(),
            state.nodes.get(&node_uuid).map(|node| node.handle.clone()).unwrap_or_default(),
        )
    };
    Ok(DelegateResult {
        run: view,
        terminal: address,
        workspace_id: workspace.workspace_id.clone(),
        agent_handle,
        node_handle,
    })
}
