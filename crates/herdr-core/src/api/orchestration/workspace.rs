use super::*;

pub(in crate::api) async fn workspace_create(
    core: Ctx<'_>,
    p: WorkspaceCreateParams,
) -> Result<WorkspaceCreateResult, RpcError> {
    gate(core, p.coordinator_token.as_deref(), Operation::WorkspaceCreate)?;
    let checkout = PathBuf::from(&p.checkout);
    let root = match &p.root {
        Some(root) => PathBuf::from(root),
        None => checkout.parent().map(Path::to_path_buf).unwrap_or_else(|| PathBuf::from(".")),
    };
    let outcome = {
        let mut st = core.lock();
        // Registration is part of creation's promise: the record keys the
        // repository by its common directory, so it must exist first.
        st.orchestration.workspaces.register_repository(&checkout, now_ms())?;
        crate::orchestration::workspace::create_workspace(
            &mut st.orchestration.workspaces,
            &root,
            &checkout,
            &p.name,
            &p.branch,
            &p.base,
            now_ms(),
        )?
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
    gate(core, p.coordinator_token.as_deref(), Operation::WorkspacePreflight)?;
    let barrier_path = store(core).barrier.path().to_path_buf();
    let st = core.lock();
    let report = crate::orchestration::workspace::preflight(
        &st.orchestration.workspaces,
        &st.orchestration.leases,
        &barrier_path,
        &p.workspace_id,
        &p.target,
        &[std::process::id()],
    )?;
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
    gate(core, p.coordinator_token.as_deref(), Operation::WorkspaceMerge)?;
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
    gate(core, p.coordinator_token.as_deref(), Operation::WorkspaceRemove)?;
    let barrier_path = store(core).barrier.path().to_path_buf();
    let removed = {
        let mut st = core.lock();
        let orch = &mut st.orchestration;
        crate::orchestration::workspace::remove_workspace(
            &mut orch.workspaces,
            &orch.leases,
            &barrier_path,
            &p.workspace_id,
            &p.target,
            &[std::process::id()],
        )?
    };
    save(core).await?;
    Ok(workspace_view(&removed))
}
