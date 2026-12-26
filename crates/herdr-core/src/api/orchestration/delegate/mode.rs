use super::*;

pub(super) async fn resolve_delegate_mode(
    core: super::Ctx<'_>,
    common: &Path,
    checkout: &Path,
    parsed: ParsedMode,
    explicit_role: bool,
) -> Result<(DelegateMode, crate::orchestration::admission::Graphs, Option<WorkRole>, String, String), RpcError> {
    let (mode, graphs, suggestion, role_title, role_id) = match parsed {
        ParsedMode::OpenSpec { change, leaf_id } => {
            let target = graph::Target { checkout, change: &change };
            let leaves = graph::read_async_cached(&target).await?;
            let leaf = resolve_leaf(&leaves, &leaf_id, &change)?;
            if !graph::startable(&leaf) {
                return Err(RpcError::new(
                    "leaf_not_startable",
                    format!(
                        "leaf {} is {} and is not startable (dependencies: {})",
                        leaf.id,
                        leaf.state,
                        if leaf.dependencies.is_empty() { "none".to_string() } else { leaf.dependencies.join(", ") }
                    ),
                    format!(
                        "finish its dependencies first: {}",
                        if leaf.dependencies.is_empty() { "none".to_string() } else { leaf.dependencies.join(", ") }
                    ),
                ));
            }
            let suggestion =
                leaf.task_role.as_deref().and_then(|r| crate::orchestration::roles::WorkRole::parse(r).ok());
            let source = Ok(graph::GraphFacts { leaves, accepted: graph::accepted_async_cached(&target).await });
            let mut graphs: crate::orchestration::admission::Graphs = BTreeMap::new();
            graphs.insert(change.clone(), source);
            (
                DelegateMode::OpenSpec { change, leaf_id: leaf.id.clone() },
                graphs,
                suggestion,
                leaf.title.clone(),
                leaf.id.clone(),
            )
        }
        ParsedMode::Direct { task_id, title, claim } => {
            let registered = {
                let st = core.lock();
                st.orchestration.workspaces.repo_by_common_dir(common).map(|repo| repo.repo_id)
            };
            if registered.is_none() {
                return Err(RpcError::new(
                    crate::orchestration::workspace::KIND_NOT_REGISTERED,
                    format!("repository for {} is not registered", checkout.display()),
                    "run `torcho workspace create <checkout> <name> <branch> <base>` to register it first",
                ));
            }
            let role_title = title.clone().unwrap_or_else(|| task_id.clone());
            (
                DelegateMode::Direct { task_id: task_id.clone(), title, claim },
                BTreeMap::new(),
                None,
                role_title,
                task_id,
            )
        }
        ParsedMode::Chain { direct: true, raw, .. } => {
            let registered = {
                let st = core.lock();
                st.orchestration.workspaces.repo_by_common_dir(common).map(|repo| repo.repo_id)
            };
            if registered.is_none() {
                return Err(RpcError::new(
                    crate::orchestration::workspace::KIND_NOT_REGISTERED,
                    format!("repository for {} is not registered", checkout.display()),
                    "run `torcho workspace create <checkout> <name> <branch> <base>` to register it first",
                ));
            }
            let steps = resolve_direct_chain(raw)?;
            let first = &steps[0];
            let role_title = first.task.title.clone().unwrap_or_else(|| first.task.leaf.clone());
            let role_id = first.task.leaf.clone();
            (DelegateMode::Chain { direct: true, steps }, BTreeMap::new(), None, role_title, role_id)
        }
        ParsedMode::Chain { direct: false, change: Some(change), raw } => {
            let target = graph::Target { checkout, change: &change };
            let leaves = graph::read_async_cached(&target).await?;
            graph::accepted_async_cached(&target).await?;
            let (steps, suggestion) = resolve_openspec_chain(&leaves, &change, raw, explicit_role)?;
            let role_title = steps[0].task.title.clone().unwrap_or_else(|| steps[0].task.leaf.clone());
            let role_id = steps[0].task.leaf.clone();
            (DelegateMode::Chain { direct: false, steps }, BTreeMap::new(), suggestion, role_title, role_id)
        }
        ParsedMode::Chain { direct: false, change: None, .. } => {
            return Err(RpcError::invalid_params("OpenSpec chain requires change"));
        }
    };
    Ok((mode, graphs, suggestion, role_title, role_id))
}
