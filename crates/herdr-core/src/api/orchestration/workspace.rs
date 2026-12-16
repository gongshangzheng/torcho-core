use super::*;

pub(in crate::api) async fn workspace_create(
    core: Ctx<'_>,
    p: WorkspaceCreateParams,
) -> Result<WorkspaceCreateResult, RpcError> {
    use crate::orchestration::git;
    use crate::orchestration::workspace::{
        CreateOutcome, CreatePlan, commit_create, create_worktree_git, prepare_create, rollback_worktree_git,
    };

    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::WorkspaceCreate,
    )?;
    let configured_root = crate::config::resolve_worktree_root(&core.paths.config)?;
    let root = match &p.root {
        Some(root) => crate::orchestration::workspace::validate_root_containment(&configured_root, Path::new(root))?,
        None => crate::orchestration::workspace::canonicalize_with_ancestor(&configured_root)?,
    };
    let checkout = PathBuf::from(&p.checkout);
    if git::is_bare(&checkout).await? {
        return Err(RpcError::new(
            crate::orchestration::workspace::KIND_BARE,
            format!("{} is a bare repository; torcho workspaces need a working tree", checkout.display()),
            "register a working checkout of the repository instead: merging and editing both need files on disk"
                .to_string(),
        ));
    }
    let common = git::common_dir(&checkout).await?;
    let _remote = git::remote_identity(&checkout).await;

    enum PreparedCreate {
        Reused(crate::orchestration::types::WorkspaceRecord),
        Create {
            repo: crate::orchestration::types::RepoRecord,
            target: PathBuf,
            target_text: String,
            guard: WorkspaceReservation,
        },
    }

    let prepared = {
        let mut st = core.lock();
        let repo = st.orchestration.workspaces.register_repository_with_common_dir(&common, now_ms())?;
        match prepare_create(&st.orchestration.workspaces, &root, &repo, &p.name, &p.branch, &p.base)? {
            CreatePlan::Reused(record) => PreparedCreate::Reused(record),
            CreatePlan::Create { target, target_text } => {
                st.orchestration.workspaces.creating_workspaces.insert(target_text.clone());
                let guard =
                    WorkspaceReservation::new(core.core.clone(), ReservationKind::Creating, target_text.clone());
                PreparedCreate::Create { repo, target, target_text, guard }
            }
        }
    };
    let (repo, target, target_text, guard) = match prepared {
        PreparedCreate::Reused(record) => {
            save(core).await?;
            return Ok(WorkspaceCreateResult { record: workspace_view(&record), reused: true });
        }
        PreparedCreate::Create { repo, target, target_text, guard } => (repo, target, target_text, guard),
    };

    let created_common = create_worktree_git(&checkout, &target, &p.branch, &p.base).await?;
    let committed: Result<CreateOutcome, RpcError> = {
        let mut st = core.lock();
        let res = commit_create(
            &mut st.orchestration.workspaces,
            &repo,
            target_text,
            &p.name,
            &p.branch,
            &created_common,
            now_ms(),
        );
        guard.release(&mut st);
        res
    };
    let outcome = match committed {
        Ok(outcome) => outcome,
        Err(e) => {
            rollback_worktree_git(&checkout, &target).await;
            return Err(e);
        }
    };
    save(core).await?;
    Ok(WorkspaceCreateResult { record: workspace_view(&outcome.record), reused: outcome.reused })
}

pub(in crate::api) async fn workspace_list(core: Ctx<'_>, _: Empty) -> Result<WorkspaceListResult, RpcError> {
    let st = core.lock();
    let snapshot = st.orchestration.workspaces.snapshot();
    Ok(WorkspaceListResult {
        workspaces: snapshot.workspaces.values().map(workspace_view).collect(),
        repos: snapshot
            .repos
            .values()
            .map(|r| RepoView {
                repo_id: r.repo_id.clone(),
                name: r.name.clone(),
                common_dir: r.common_dir.clone(),
                registered_ms: r.registered_ms,
            })
            .collect(),
    })
}

pub(in crate::api) async fn workspace_preflight(
    core: Ctx<'_>,
    p: WorkspacePreflightParams,
) -> Result<PreflightResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::WorkspacePreflight,
    )?;
    let barrier_path = store(core).barrier.path().to_path_buf();
    let (record, leases, exclude_pids) = {
        let st = core.lock();
        let record = st
            .orchestration
            .workspaces
            .workspaces
            .get(&p.workspace_id)
            .cloned()
            .ok_or_else(|| not_found("workspace", &p.workspace_id))?;
        let leases = st.orchestration.leases.clone_for_read();
        let exclude: Vec<u32> = std::iter::once(std::process::id()).chain(st.holders.iter().map(|h| h.pid)).collect();
        (record, leases, exclude)
    };
    let report =
        crate::orchestration::workspace::preflight_facts(&record, &leases, &barrier_path, &p.target, &exclude_pids)
            .await?;
    Ok(PreflightResult {
        workspace_id: report.workspace_id,
        items: report
            .items
            .iter()
            .map(|i| PreflightItemView {
                name: i.name.to_string(),
                kind: i.kind.to_string(),
                hint: i.hint.clone(),
                blocked: i.blocked,
                fact: i.fact.clone(),
            })
            .collect(),
    })
}

pub(in crate::api) async fn workspace_merge(core: Ctx<'_>, p: WorkspaceMergeParams) -> Result<MergeResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::WorkspaceMerge,
    )?;
    let (record, locks) = {
        let st = core.lock();
        let record = st
            .orchestration
            .workspaces
            .workspaces
            .get(&p.workspace_id)
            .cloned()
            .ok_or_else(|| not_found("workspace", &p.workspace_id))?;
        (record, st.orchestration.merge_locks.clone())
    };
    let core_arc = core.core.clone();
    let outcome = crate::orchestration::workspace::merge_workspace(
        &locks,
        &record,
        Path::new(&p.main_checkout),
        p.target_branch.as_deref(),
        &|_, _| {},
        move |workspace_id: &str| {
            let mut st = core_arc.lock();
            st.orchestration.workspaces.bump_generation(workspace_id)
        },
    )
    .await?;
    save(core).await?;
    Ok(MergeResult {
        workspace_id: outcome.workspace_id,
        head_before: outcome.head_before,
        head_after: outcome.head_after,
        fast_forward: outcome.fast_forward,
        generation: outcome.generation,
    })
}

pub(in crate::api) async fn workspace_remove(
    core: Ctx<'_>,
    p: WorkspaceRemoveParams,
) -> Result<WorkspaceView, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::WorkspaceRemove,
    )?;
    let barrier_path = store(core).barrier.path().to_path_buf();
    let (record, leases, exclude_pids, guard) = {
        let mut st = core.lock();
        if st.orchestration.workspaces.removing_workspaces.contains(&p.workspace_id) {
            return Err(RpcError::new(
                crate::orchestration::workspace::KIND_EXISTS,
                format!("workspace {} removal is already in progress", p.workspace_id),
                "wait for the in-flight removal to finish",
            ));
        }
        let record = st
            .orchestration
            .workspaces
            .workspaces
            .get(&p.workspace_id)
            .cloned()
            .ok_or_else(|| not_found("workspace", &p.workspace_id))?;
        let leases = st.orchestration.leases.clone_for_read();
        let exclude: Vec<u32> = std::iter::once(std::process::id()).chain(st.holders.iter().map(|h| h.pid)).collect();
        st.orchestration.workspaces.removing_workspaces.insert(p.workspace_id.clone());
        let guard = WorkspaceReservation::new(core.core.clone(), ReservationKind::Removing, p.workspace_id.clone());
        (record, leases, exclude, guard)
    };
    let report =
        crate::orchestration::workspace::preflight_facts(&record, &leases, &barrier_path, &p.target, &exclude_pids)
            .await?;
    if let Some(refusal) = report.refusal() {
        return Err(refusal);
    }
    crate::orchestration::workspace::remove_worktree_git(&record).await?;
    let removed = {
        let mut st = core.lock();
        let removed = st
            .orchestration
            .workspaces
            .workspaces
            .remove(&p.workspace_id)
            .ok_or_else(|| not_found("workspace", &p.workspace_id))?;
        st.orchestration.workspaces.mark_dirty();
        guard.release(&mut st);
        removed
    };
    save(core).await?;
    Ok(workspace_view(&removed))
}
