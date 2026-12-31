use super::*;

pub(super) struct ForkCreated {
    worktree_uuid: String,
    checkout: PathBuf,
    target: PathBuf,
}

pub(in crate::api) struct ForkPrepared {
    pub source_agent_uuid: String,
    pub session: crate::orchestration::role_adapters::SessionRef,
    pub agent_uuid: String,
    pub worktree_uuid: String,
    pub grant: Option<crate::orchestration::authority::PermissionGrant>,
}

#[allow(dead_code)]
pub(in crate::api) struct BatchDispatchRequest {
    pub input: BatchCommitInput,
    pub checkout: PathBuf,
    pub auto_register: bool,
    pub caller: Role,
    pub caller_work_role: Option<WorkRole>,
    pub caller_terminal: Option<String>,
    pub claims: BTreeMap<TaskKey, ClaimSnapshot>,
    pub forks: BTreeMap<usize, ForkPrepared>,
    pub verifier_bindings: BTreeMap<String, crate::orchestration::verifier_assignment::VerifierDispatchBinding>,
    pub window: Option<String>,
}

pub(super) async fn cleanup_fork_worktrees(core: Ctx<'_>, created: Vec<ForkCreated>) {
    for fork in created.into_iter().rev() {
        crate::orchestration::workspace::rollback_worktree_git(&fork.checkout, &fork.target).await;
        let mut st = core.lock();
        if st.orchestration.workspaces.workspaces.remove(&fork.worktree_uuid).is_some() {
            st.orchestration.workspaces.mark_dirty();
        }
    }
    {
        let mut st = core.lock();
        st.orchestration.sync_workspaces_to_core();
        st.orchestration.save_dirty();
    }
    let _ = core.flush_saved().await;
}

pub(super) async fn prepare_fork_targets(
    core: Ctx<'_>,
    request: &mut BatchDispatchRequest,
) -> Result<Vec<ForkCreated>, RpcError> {
    let normalized = batch::compute_content_fingerprint(&request.input.fingerprint_input())?;
    {
        let st = core.lock();
        if !matches!(
            st.orchestration.core.state().batches.lookup(&normalized.scope, normalized.content_fingerprint()),
            Ok(IdempotencyLookup::Miss)
        ) {
            return Ok(Vec::new());
        }
    }
    let fork_items: Vec<(usize, String)> = request
        .input
        .items
        .iter()
        .enumerate()
        .filter_map(|(index, item)| match &item.target {
            batch::BatchExecutionTarget::Fork { handle } => Some((index, handle.clone())),
            _ => None,
        })
        .collect();
    let new_items: Vec<usize> = request
        .input
        .items
        .iter()
        .enumerate()
        .filter_map(|(index, item)| {
            (matches!(item.target, batch::BatchExecutionTarget::New)
                && normalized.items.get(index).is_some_and(|norm| norm.effective.worktree_uuid.is_none()))
            .then_some(index)
        })
        .collect();
    if fork_items.is_empty() && new_items.is_empty() {
        return Ok(Vec::new());
    }
    let configured_root = crate::config::resolve_worktree_root(&core.paths.config)?;
    let root = crate::orchestration::workspace::canonicalize_with_ancestor(&configured_root)?;
    let common = crate::orchestration::git::common_dir(&request.checkout).await?;
    if !new_items.is_empty() && !request.input.repo_id.trim().is_empty() {
        let repo = {
            let st = core.lock();
            st.orchestration.workspaces.repo_by_common_dir(&common)
        };
        let same_repo = repo.as_ref().is_some_and(|repo| request.input.repo_id == repo.repo_id);
        if !same_repo {
            return Err(RpcError::invalid_params("batch items reference worktrees in different repositories"));
        }
    }
    let authority = if fork_items.is_empty() {
        None
    } else {
        Some(super::super::load_authority_store(&super::super::orch_dir(core))?)
    };
    let mut created: Vec<(PathBuf, PathBuf, String, String)> = Vec::new();
    let result: Result<(), RpcError> = async {
        for (index, handle) in fork_items {
            let fork = super::super::delegate::resolve_fork(core, Some(&handle), None, &request.checkout)
                .await?
                .ok_or_else(|| RpcError::invalid_params(format!("fork handle {handle} did not resolve")))?;
            let agent_uuid = crate::platform::random_hex();
            let now = crate::runtime::now_ms();
            let short = &agent_uuid[..12];
            let ws_name = format!("fork-{short}");
            let ws_branch = format!("torcho/fork-{short}");
            let (repo, target, target_text) = {
                let mut st = core.lock();
                let repo = st.orchestration.workspaces.register_repository_with_common_dir(&common, now)?;
                match crate::orchestration::workspace::prepare_create(
                    &st.orchestration.workspaces,
                    &root,
                    &repo,
                    &ws_name,
                    &ws_branch,
                    &fork.head,
                )? {
                    crate::orchestration::workspace::CreatePlan::Reused(_record) => {
                        return Err(RpcError::invalid_params(format!(
                            "fork workspace {ws_name} already exists; retry with a fresh request"
                        )));
                    }
                    crate::orchestration::workspace::CreatePlan::Create { target, target_text } => {
                        (repo, target, target_text)
                    }
                }
            };
            let created_common =
                crate::orchestration::workspace::create_worktree_git(&fork.checkout, &target, &ws_branch, &fork.head)
                    .await?;
            created.push((fork.checkout.clone(), target.clone(), ws_name.clone(), String::new()));
            let workspace = {
                let mut st = core.lock();
                let res = crate::orchestration::workspace::commit_create(
                    &mut st.orchestration.workspaces,
                    &repo,
                    target_text,
                    &ws_name,
                    &ws_branch,
                    &created_common,
                    now,
                );
                let outcome = res?;
                st.orchestration.workspaces.mark_dirty();
                outcome.record
            };
            let grant = super::super::delegate::derive_fork_grant(
                authority.as_ref().expect("fork authority loaded"),
                &fork.source_agent_uuid,
                &agent_uuid,
                Path::new(&workspace.path),
                now,
            )?;
            if let Some(last) = created.last_mut() {
                last.3 = workspace.workspace_id.clone();
            }
            request.input.items[index].worktree_uuid = Some(workspace.workspace_id.clone());
            request.forks.insert(
                index,
                ForkPrepared {
                    source_agent_uuid: fork.source_agent_uuid,
                    session: fork.session,
                    agent_uuid,
                    worktree_uuid: workspace.workspace_id,
                    grant,
                },
            );
        }
        for index in new_items {
            let now = crate::runtime::now_ms();
            let head = crate::orchestration::git::verify_commit(&request.checkout, "HEAD").await?;
            let seed = crate::platform::random_hex();
            let short = &seed[..12];
            let ws_name = format!("new-{short}");
            let ws_branch = format!("torcho/new-{short}");
            let (repo, target, target_text) = {
                let mut st = core.lock();
                let repo = st.orchestration.workspaces.register_repository_with_common_dir(&common, now)?;
                match crate::orchestration::workspace::prepare_create(
                    &st.orchestration.workspaces,
                    &root,
                    &repo,
                    &ws_name,
                    &ws_branch,
                    &head,
                )? {
                    crate::orchestration::workspace::CreatePlan::Reused(_record) => {
                        return Err(RpcError::invalid_params(format!(
                            "new workspace {ws_name} already exists; retry with a fresh request"
                        )));
                    }
                    crate::orchestration::workspace::CreatePlan::Create { target, target_text } => {
                        (repo, target, target_text)
                    }
                }
            };
            let created_common =
                crate::orchestration::workspace::create_worktree_git(&request.checkout, &target, &ws_branch, &head)
                    .await?;
            created.push((request.checkout.clone(), target.clone(), ws_name.clone(), String::new()));
            let workspace = {
                let mut st = core.lock();
                let res = crate::orchestration::workspace::commit_create(
                    &mut st.orchestration.workspaces,
                    &repo,
                    target_text,
                    &ws_name,
                    &ws_branch,
                    &created_common,
                    now,
                );
                let outcome = res?;
                st.orchestration.workspaces.mark_dirty();
                outcome.record
            };
            if let Some(last) = created.last_mut() {
                last.3 = workspace.workspace_id.clone();
            }
            request.input.items[index].worktree_uuid = Some(workspace.workspace_id);
        }
        Ok(())
    }
    .await;
    if let Err(error) = result {
        for (checkout, target, name, worktree_uuid) in created.into_iter().rev() {
            crate::orchestration::workspace::rollback_worktree_git(&checkout, &target).await;
            let mut st = core.lock();
            let id = if worktree_uuid.is_empty() {
                st.orchestration.workspaces.workspaces.iter().find(|(_, ws)| ws.name == name).map(|(id, _)| id.clone())
            } else {
                Some(worktree_uuid)
            };
            if let Some(id) = id
                && st.orchestration.workspaces.workspaces.remove(&id).is_some()
            {
                st.orchestration.workspaces.mark_dirty();
            }
        }
        {
            let mut st = core.lock();
            st.orchestration.sync_workspaces_to_core();
            st.orchestration.save_dirty();
        }
        let _ = core.flush_saved().await;
        return Err(error);
    }
    Ok(created
        .into_iter()
        .map(|(checkout, target, _name, worktree_uuid)| ForkCreated { worktree_uuid, checkout, target })
        .collect())
}
