use super::*;
use crate::orchestration::roles::WorkRole;

pub(super) async fn plan_target(
    core: &Core,
    checkout: &Path,
    change: &str,
    source: &Result<graph::GraphFacts, RpcError>,
) -> Result<(crate::orchestration::admission::TargetResult, Vec<crate::orchestration::admission::LiveRun>), RpcError> {
    let common = crate::orchestration::git::common_dir(checkout).await.ok();
    let repo_id = {
        let st = core.lock();
        common
            .as_deref()
            .and_then(|c| st.orchestration.workspaces.repo_by_common_dir(c))
            .map(|r| r.repo_id)
            .unwrap_or_default()
    };
    let now = now_ms();
    let (facts, live_terminals) = {
        let st = core.lock();
        let facts =
            crate::orchestration::admission::Facts::gather(&st, core.startup_reconciled(), now, BTreeMap::new());
        let live = facts.live_run_terminals();
        (facts, live)
    };
    let sample = crate::orchestration::admission::sample::local_async(live_terminals, now).await;
    let mut graphs: crate::orchestration::admission::Graphs = BTreeMap::new();
    graphs.insert(change.to_string(), source.clone());
    let plan = {
        let _held = core.lock();
        crate::orchestration::admission::plan(
            &[crate::orchestration::admission::Target {
                repo_id: repo_id.clone(),
                checkout: checkout.to_path_buf(),
                change: change.to_string(),
            }],
            &facts,
            &graphs,
            &sample,
        )
    };
    let target = plan.targets.into_iter().find(|t| t.change == change).unwrap_or_else(|| {
        crate::orchestration::admission::TargetResult {
            repo_id,
            change: change.to_string(),
            capacity: None,
            ready: Vec::new(),
            not_admitted: Vec::new(),
            refusal: None,
        }
    });
    Ok((target, plan.runs))
}

async fn park_step(core: &Core, run_id: &str, attempt: u32, step: &str, err: &RpcError) {
    {
        let mut st = core.lock();
        let observed = Observed {
            park_kind: Some(crate::orchestration::run::ParkKind::Blocked),
            park_detail: format!("{step}: {}", err.message),
            park_release: format!("{step} succeeds"),
            now_ms: now_ms(),
            ..Observed::default()
        };
        let _ = crate::orchestration::run::transition::apply(
            &mut st.orchestration.runs,
            run_id,
            attempt,
            Event::Park,
            &observed,
        );
    }
    let _ = save(core).await;
}

pub(in crate::api) async fn run_delegate(core: Ctx<'_>, p: DelegateParams) -> Result<DelegateResult, RpcError> {
    use crate::orchestration::run::{Panel, ReclaimPolicy, Survival, TaskRef};
    gate(core, p.coordinator_token.as_deref(), Operation::Delegate)?;
    if p.program.is_empty() {
        return Err(RpcError::invalid_params(
            "delegate needs a program to run in the run terminal: torcho delegate <spec> -- <program...>",
        ));
    }
    let panel = match p.panel.as_deref() {
        None | Some("none") => Panel::NoPanel,
        Some("observe") => Panel::Observe,
        Some("lead") => Panel::Lead,
        Some(other) => return Err(RpcError::invalid_params(format!("panel {other:?} is not none, observe, or lead"))),
    };
    let survival = match p.survival.as_deref() {
        None => None,
        Some("ephemeral_parent") => Some(Survival::EphemeralParent),
        Some("independent") => Some(Survival::Independent),
        Some(other) => {
            return Err(RpcError::invalid_params(format!("survival {other:?} is not ephemeral_parent or independent")));
        }
    };
    let reclaim_policy = match p.reclaim_policy.as_deref() {
        None => None,
        Some("when_done") => Some(ReclaimPolicy::WhenDone),
        Some("never") => Some(ReclaimPolicy::Never),
        Some(other) => {
            return Err(RpcError::invalid_params(format!("reclaim_policy {other:?} is not when_done or never")));
        }
    };
    let requested_role = p.role.as_deref().map(WorkRole::parse).transpose()?;

    if !core.startup_reconciled() {
        let detail = core.lock().orchestration.startup_error().map(|e| format!(": {e}")).unwrap_or_default();
        return Err(RpcError::new(
            crate::orchestration::admission::KIND_STARTUP,
            format!("the startup reconcile of run records has not run, so no leaf of {} is admitted{detail}", p.change),
            "run `torcho doctor` to inspect startup errors or clear the recovery barrier",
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

    let target = graph::Target { checkout: &checkout, change: &p.change };
    let leaves = graph::read_async(&target).await?;
    let leaf = leaves
        .iter()
        .find(|l| l.id == p.leaf_id)
        .ok_or_else(|| {
            RpcError::new(
                "not_found",
                format!("no leaf {} in change {}", p.leaf_id, p.change),
                format!("run `torcho graph {}` to list the change's leaves", p.change),
            )
        })?
        .clone();
    if !graph::startable(&leaf) {
        return Err(RpcError::new(
            "leaf_not_startable",
            format!(
                "leaf {} is {} and is not startable (dependencies: {})",
                leaf.id,
                leaf.state,
                if leaf.dependencies.is_empty() { "none".to_string() } else { leaf.dependencies.join(", ") }
            ),
            format!("finish its dependencies first; `torcho graph {}` names what blocks it", p.change),
        ));
    }
    let source = Ok(graph::GraphFacts { leaves, accepted: graph::accepted_async(&target).await });
    let suggestion = leaf.task_role.as_deref().and_then(|value| WorkRole::parse(value).ok());
    let work_role = crate::orchestration::roles::resolve_work_role(requested_role, suggestion);
    let roots = crate::orchestration::role_config::Roots::from_env(&checkout);
    let profile = crate::orchestration::role_config::resolve(work_role, &roots)?;

    let sample_now = now_ms();
    let live_terminals = {
        let st = core.lock();
        crate::orchestration::admission::Facts::gather(&st, core.startup_reconciled(), sample_now, BTreeMap::new())
            .live_run_terminals()
    };
    let sample = crate::orchestration::admission::sample::local_async(live_terminals, sample_now).await;
    let mut graphs: crate::orchestration::admission::Graphs = BTreeMap::new();
    graphs.insert(p.change.clone(), source);

    let run_id = crate::platform::random_hex();
    let attempt = 1;

    let (reused_workspace, stale_leases, mut reserve_guard) = {
        let mut st = core.lock();
        if !core.startup_reconciled() {
            let detail = st.orchestration.startup_error().map(|e| format!(": {e}")).unwrap_or_default();
            return Err(RpcError::new(
                crate::orchestration::admission::KIND_STARTUP,
                format!(
                    "the startup reconcile of run records has not run, so no leaf of {} is admitted{detail}",
                    p.change
                ),
                "run `torcho doctor` to inspect startup errors or clear the recovery barrier",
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
        let repo = st.orchestration.workspaces.register_repository_with_common_dir(&common, now_ms())?;
        let now = now_ms();
        let facts = crate::orchestration::admission::Facts::gather(&st, true, now, BTreeMap::new());
        let plan = crate::orchestration::admission::plan(
            &[crate::orchestration::admission::Target {
                repo_id: repo.repo_id,
                checkout: checkout.clone(),
                change: p.change.clone(),
            }],
            &facts,
            &graphs,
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
        if !target_result.ready.iter().any(|a| a.leaf == p.leaf_id) {
            let detail = target_result
                .not_admitted
                .iter()
                .find(|h| h.leaf == p.leaf_id)
                .map(|h| h.detail.clone())
                .unwrap_or_else(|| "the admission plan did not admit this leaf".to_string());
            return Err(RpcError::new(
                "leaf_held",
                format!("leaf {} is held by admission: {detail}", p.leaf_id),
                format!("run `torcho graph {}` to see why, and retry when it admits", p.change),
            ));
        }
        if st
            .orchestration
            .runs
            .runs
            .values()
            .any(|r| !r.state.is_terminal() && r.task.change == p.change && r.task.leaf == p.leaf_id)
        {
            return Err(RpcError::new(
                "leaf_held",
                format!("leaf {} already has an active run", p.leaf_id),
                format!("run `torcho ls` to inspect active runs for {}", p.change),
            ));
        }

        let (reused_ws, stale_leases, guard) = if let Some(ws_id) = p.workspace_id.as_deref() {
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
                    "inspect `torcho workspace ls`",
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
            if st.orchestration.workspaces.reserving_workspaces.contains(ws_id)
                || st.orchestration.workspaces.removing_workspaces.contains(ws_id)
            {
                return Err(RpcError::new(
                    "workspace_busy",
                    format!("workspace {ws_id} is currently reserved by another operation"),
                    "retry after the concurrent workspace operation completes",
                ));
            }
            if let Some(held) = st.orchestration.leases.leases.values().find(|l| {
                l.workspace_id == ws_id
                    && l.mode == LeaseMode::Write
                    && matches!(l.verification, Verification::Active | Verification::Blocked)
            }) {
                return Err(RpcError::new(
                    "workspace_busy",
                    format!("workspace {ws_id} holds a {} write lease {}", wire(&held.verification), held.lease_id),
                    "wait for the active lease to end or inspect blocked leases with `torcho doctor`",
                ));
            }
            let stale: Vec<(String, Option<TerminalFacts>)> = st
                .orchestration
                .leases
                .leases
                .values()
                .filter(|l| {
                    l.workspace_id == ws_id && l.mode == LeaseMode::Write && l.verification == Verification::Stale
                })
                .map(|l| (l.lease_id.clone(), terminal_facts(&st, &l.terminal)))
                .collect();
            st.orchestration.workspaces.reserving_workspaces.insert(ws_id.to_string());
            let guard = WorkspaceReservation::new(core.core.clone(), ReservationKind::Reserving, ws_id.to_string());
            (Some(ws), stale, Some(guard))
        } else {
            (None, Vec::new(), None)
        };

        let mut record = Run {
            run_id: run_id.clone(),
            attempt,
            state: RunState::Admitted,
            parked_from: None,
            park_reason: None,
            reclaim_policy: ReclaimPolicy::WhenDone,
            survival: Survival::EphemeralParent,
            panel,
            role: "worker".into(),
            work_role: None,
            task: TaskRef { change: p.change.clone(), leaf: p.leaf_id.clone() },
            acceptance: p.accept.clone(),
            machine: None,
            terminal: None,
            workspace_id: None,
            lease_id: None,
            parent_terminal: p.caller.clone(),
            parent_exited_ms: None,
            handover: None,
            evidence: Default::default(),
            report: Default::default(),
            last_exit: Default::default(),
            outcome: None,
            created_ms: now,
            updated_ms: now,
            history: Vec::new(),
        };
        crate::orchestration::roles::apply_admission_role(&mut record, work_role, profile.permission)?;
        crate::orchestration::run::policy::apply_admission_policy(&mut record, reclaim_policy, survival)?;
        st.orchestration.runs.put(record)?;
        st.orchestration.save_dirty();
        crate::orchestration::docs::publish(core, &mut st);
        (reused_ws, stale_leases, guard)
    };

    // Durable barrier: Admitted must be flushed to runs.json before any worktree or terminal is created.
    core.flush_saved().await?;

    let short = &run_id[..12];
    let workspace = if let Some(existing) = reused_workspace {
        for (stale_id, tf) in stale_leases {
            let req = crate::orchestration::leases::AuditedReleaseParams {
                lease_id: stale_id.clone(),
                action: "release",
                discretionary: false,
                reason: None,
                now_ms: now_ms(),
                owner_auth: None,
                run_decide: true,
            };
            let released =
                crate::orchestration::leases::release_audited_async(core, req, tf).await.and_then(|outcome| {
                    match outcome {
                        crate::orchestration::leases::ReleaseOutcome::Released => Ok(()),
                        crate::orchestration::leases::ReleaseOutcome::Kept(reason) => Err(RpcError::new(
                            "write_lease_not_verified_released",
                            format!("stale lease {stale_id} was not released: {reason}"),
                            "inspect `torcho lease list`",
                        )),
                    }
                });
            if let Err(err) = released {
                park_step(core, &run_id, attempt, "stale lease release", &err).await;
                return Err(err);
            }
        }
        existing
    } else {
        let ws_name = format!("run-{short}");
        let ws_branch = format!("torcho/{short}");
        let workspace_result: Result<crate::orchestration::types::WorkspaceRecord, RpcError> = async {
            use crate::orchestration::workspace::{
                CreatePlan, commit_create, create_worktree_git, prepare_create, rollback_worktree_git,
            };
            let (repo, target_path, target_text, guard) = {
                let mut st = core.lock();
                let repo = st.orchestration.workspaces.register_repository_with_common_dir(&common, now_ms())?;
                match prepare_create(&st.orchestration.workspaces, &root, &repo, &ws_name, &ws_branch, "HEAD")? {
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
            let created_common = create_worktree_git(&checkout, &target_path, &ws_branch, "HEAD").await?;
            let committed = {
                let mut st = core.lock();
                let res = commit_create(
                    &mut st.orchestration.workspaces,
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
        st.orchestration.runs.put(current)?;
    }
    let role_mount =
        match super::role_mount::RoleMount::prepare(&core.paths.state, &run_id, &profile, &leaf.title, &leaf.id) {
            Ok(mount) => mount,
            Err(err) => {
                park_step(core, &run_id, attempt, "role mount", &err).await;
                return Err(err);
            }
        };
    let mut role_file_guard = super::role_mount::RoleFileGuard::new(role_mount.role_file.as_deref());
    // Step: capability mint, before the terminal starts (token-order seam).
    let (token, digest) = crate::orchestration::leases::mint_capability();
    let token_hex: String = token.iter().map(|b| format!("{b:02x}")).collect();
    let (flags, next_generation) = {
        let st = core.lock();
        let flags = crate::orchestration::run::hooks::spawn_flags(&get_run(&st, &run_id, attempt)?);
        let generation = st.orchestration.leases.peek_next_generation(&workspace.workspace_id);
        (flags, generation)
    };
    // Step: terminal start, token and monotonic generation in the spawn environment.
    let mut env: BTreeMap<String, String> = BTreeMap::new();
    env.insert("HC_ORCH_LEASE_TOKEN".into(), token_hex);
    env.insert("HC_ORCH_LEASE_GENERATION".into(), next_generation.to_string());
    role_mount.insert_env(&mut env, work_role, profile.permission, &run_id, &profile);
    let run_params = RunParams {
        argv: p.program.clone(),
        line: None,
        size: None,
        display: None,
        name: Some(super::role_mount::terminal_name(work_role, &run_id)),
        cwd: Some(workspace.path.clone()),
        on: None,
        env,
        labels: role_mount.labels(work_role, profile.permission, &run_id),
        parent: p.caller.clone(),
        no_parent: p.caller.is_none(),
        no_notify: false,
        outlive_parent: !flags.die_with_parent,
        die_with_parent: flags.die_with_parent,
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
    };
    let started = match crate::api::run::terminal_run_with_role(core, run_params, role).await {
        Ok(result) => result.terminal.0,
        Err(err) => {
            park_step(core, &run_id, attempt, "terminal start", &err).await;
            return Err(err);
        }
    };
    let address = started.address.clone();
    {
        let mut st = core.lock();
        if let Some(terminal) = st.reg.terminals.values_mut().find(|t| t.address == address) {
            terminal.die_with_parent = flags.die_with_parent;
        }
        let mut current = get_run(&st, &run_id, attempt)?;
        current.terminal = Some(address.clone());
        st.orchestration.runs.put(current)?;
    }
    // Step: lease acquisition through Store::apply, supplied digest.
    let store = store(core);
    let lease_result = {
        let mut st = core.lock();
        let terminal = st
            .reg
            .terminals
            .values()
            .find(|t| t.address == address)
            .cloned()
            .ok_or_else(|| RpcError::internal(format!("terminal {address} vanished after start")))?;
        crate::orchestration::run::provision::acquire_for_run(
            &mut st.orchestration.leases,
            &store,
            &workspace,
            &terminal,
            now_ms(),
            Some(digest),
        )
        .map(|(lease, _token)| lease)
    };
    let lease = match lease_result {
        Ok(lease) => lease,
        Err(err) => {
            park_step(core, &run_id, attempt, "lease acquisition", &err).await;
            return Err(err);
        }
    };
    // Step: Provisioned.
    {
        let mut st = core.lock();
        let mut current = get_run(&st, &run_id, attempt)?;
        current.lease_id = Some(lease.lease_id.clone());
        st.orchestration.runs.put(current)?;
        let now = now_ms();
        if p.workspace_id.is_some() {
            let state = &mut *st;
            crate::orchestration::run::orphan::supersede_pending_handovers(
                &mut state.orchestration.runs,
                &state.orchestration.workspaces,
                &workspace.workspace_id,
                &run_id,
                now,
            );
        }
        if let Some(guard) = reserve_guard.take() {
            guard.release(&mut st);
        }
        let observed = Observed {
            workspace_created: true,
            terminal_live_with_pid: true,
            lease_held_for_run: true,
            now_ms: now,
            ..Observed::default()
        };
        crate::orchestration::run::transition::apply(
            &mut st.orchestration.runs,
            &run_id,
            attempt,
            Event::Provision,
            &observed,
        )?;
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
            Some(terminal) => crate::orchestration::run::provision::mark_executing(
                &mut st.orchestration.runs,
                &run_id,
                attempt,
                terminal,
                now_ms(),
            )?,
            None => {
                let err = RpcError::new(
                    "precondition_unmet",
                    format!("terminal {address} vanished before its program start was observed"),
                    "run `torcho get` to see the run, and `torcho recover` to classify it",
                );
                drop(st);
                park_step(core, &run_id, attempt, "program start", &err).await;
                return Err(err);
            }
        }
    };
    save(core).await?;
    role_file_guard.disarm();
    let view = run_view_in_state(Some(&core.lock()), &executed);
    Ok(DelegateResult {
        run: view,
        terminal: address,
        workspace_id: workspace.workspace_id.clone(),
        lease_id: lease.lease_id.clone(),
    })
}
