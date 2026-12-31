use super::*;

pub(super) fn batch_run_work_role_from_capability(
    st: &crate::runtime::State,
    token: Option<&str>,
    generation: Option<u64>,
) -> Result<Option<crate::orchestration::roles::WorkRole>, RpcError> {
    let Some(token) = token else { return Ok(None) };
    st.orchestration
        .core
        .runs()
        .values()
        .find(|record| {
            !st.orchestration.core.run_state(record).is_terminal()
                && crate::orchestration::identity::owns(record, Some(token), generation)
        })
        .map(crate::orchestration::roles::recorded_work_role)
        .transpose()
}

pub(super) fn batch_gate(
    core: &Core,
    coordinator_token: Option<&str>,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
    caller: Option<&str>,
    operation: crate::orchestration::roles::Operation,
) -> Result<Option<crate::orchestration::roles::Role>, RpcError> {
    let (bound_run, suppressed) = {
        let st = core.lock();
        let bound = orchestration::bound_run_identity(&st, run_capability, run_generation)?;
        let suppressed = bound.is_none()
            && caller.is_some_and(|caller| {
                crate::orchestration::roles::active_run_for_terminal(&st.orchestration.core, caller).is_some()
            });
        (bound, suppressed)
    };
    let coordinator_authorized =
        bound_run.is_none() && !suppressed && crate::orchestration::identity::coordinator(core, coordinator_token);
    orchestration::check_effective_authority(core, bound_run, coordinator_authorized, operation)
}

fn verify_session_caller(
    core: &Core,
    auth: &orchestration::batch_read::ReadCallerAuth,
    claimed_caller: Option<&str>,
) -> Result<(), RpcError> {
    let Some(raw_caller) = claimed_caller.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(());
    };
    let Some((agent_uuid, _)) = auth.bound_run.as_ref() else {
        return Ok(());
    };
    let st = core.lock();
    let agent = st.orchestration.core.state().agents.get(agent_uuid);
    let matches_agent = agent_uuid == raw_caller
        || agent.is_some_and(|a| {
            orchestration::handles::bound_agent_label(&st.reg.terminals, a).as_deref() == Some(raw_caller)
                || a.terminal_address.as_deref() == Some(raw_caller)
        });
    let matches_run_terminal = st.orchestration.core.runs().values().any(|run| {
        run.agent_uuid == *agent_uuid
            && !st.orchestration.core.run_state(run).is_terminal()
            && run.terminal.as_deref() == Some(raw_caller)
    });
    if !matches_agent && !matches_run_terminal {
        return Err(crate::orchestration::authority::permission_denied_error(format!(
            "caller {raw_caller:?} does not match the authenticated session"
        )));
    }
    Ok(())
}

fn require_local_control(is_remote: bool, method: &str) -> Result<(), RpcError> {
    if is_remote {
        return Err(RpcError::new("denied", format!("{method} requires a local control connection"), ""));
    }
    Ok(())
}

fn verify_batch_read_auth(
    core: Ctx<'_>,
    method: &str,
    caller: Option<&str>,
    coordinator_token: Option<&str>,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
) -> Result<orchestration::batch_read::ReadCallerAuth, RpcError> {
    require_local_control(core.peer.is_some() || from_afar(core), method)?;
    let auth = orchestration::read_caller_auth(core.core, caller, coordinator_token, run_capability, run_generation)?;
    if auth.bound_run.is_none() && !auth.coordinator_authorized {
        return Err(crate::orchestration::authority::permission_denied_error(format!(
            "{method} requires coordinator_token or an authorized run capability"
        )));
    }
    verify_session_caller(core.core, &auth, caller)?;
    Ok(auth)
}

pub(super) async fn run_get_batch(core: Ctx<'_>, p: RunGetBatchParams) -> Result<RunGetBatchResult, RpcError> {
    let auth = verify_batch_read_auth(
        core,
        "run.get_batch",
        p.caller.as_deref(),
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
    )?;
    orchestration::check_effective_authority(
        core.core,
        auth.bound_run,
        auth.coordinator_authorized,
        crate::orchestration::roles::Operation::RunRead,
    )?;
    let result = orchestration::batch_read::run_get_batch_from_core(core, &p.ids, p.full)?;
    Ok(RunGetBatchResult { items: result.items })
}

pub(super) async fn run_read_batch(core: Ctx<'_>, p: RunReadBatchParams) -> Result<RunReadBatchResult, RpcError> {
    let auth = verify_batch_read_auth(
        core,
        "run.read_batch",
        p.caller.as_deref(),
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
    )?;
    let requests: Vec<orchestration::batch_read::ReadRequest> = p
        .requests
        .into_iter()
        .map(|request| orchestration::batch_read::ReadRequest { id: request.id, max_bytes: request.max_bytes })
        .collect();
    let result = orchestration::batch_read::run_read_batch_from_core(core, &requests, auth).await?;
    Ok(RunReadBatchResult { items: result.items })
}

pub(super) async fn batch_get(core: Ctx<'_>, p: BatchGetParams) -> Result<BatchGetResult, RpcError> {
    let auth = verify_batch_read_auth(
        core,
        "batch.get",
        p.caller.as_deref(),
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
    )?;
    let coordinator_authorized = auth.coordinator_authorized;
    orchestration::check_effective_authority(
        core.core,
        auth.bound_run,
        coordinator_authorized,
        crate::orchestration::roles::Operation::RunRead,
    )?;
    let store_id = p.store_id.as_deref().unwrap_or("default");
    if store_id != "default" && !coordinator_authorized {
        return Err(crate::orchestration::authority::permission_denied_error(
            "non-coordinator callers cannot override batch.get store_id",
        ));
    }
    let result = orchestration::batch_read::batch_get_from_core(core, store_id, &p.ids)?;
    Ok(BatchGetResult { items: result.items })
}

pub(super) async fn graph_list_batch(core: Ctx<'_>, p: GraphListBatchParams) -> Result<GraphListResult, RpcError> {
    let mut changes = Vec::new();
    if let Some(change) = p.change {
        changes.push(change);
    }
    changes.extend(p.changes);
    if changes.is_empty() {
        return Err(RpcError::invalid_params("graph.list requires at least one change"));
    }
    let single = changes.len() == 1;
    let mut items = orchestration::batch_read::graph_list_from_core(core, &p.checkout, &changes, p.full).await?.items;
    if single { Ok(GraphListResult::One(items.remove(0))) } else { Ok(GraphListResult::Many(items)) }
}

pub(super) async fn workspace_preflight_batch(
    core: Ctx<'_>,
    p: WorkspacePreflightBatchParams,
) -> Result<WorkspacePreflightBatchResult, RpcError> {
    batch_gate(
        core.core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        crate::orchestration::roles::Operation::WorkspacePreflight,
    )?;
    orchestration::space_guard(core, p.run_capability.as_deref(), p.run_generation)?;
    let worktree_uuids = orchestration::resolve_worktree_ids(
        core.core,
        &p.worktree_uuids,
        p.caller.as_deref(),
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
    )?;
    let result = orchestration::batch_read::workspace_preflight_batch_from_core(core, &worktree_uuids).await?;
    Ok(WorkspacePreflightBatchResult { items: result.items })
}

pub(crate) fn batch_dispatch_scope(
    scope: BatchDispatchScopeParams,
) -> Result<crate::orchestration::dispatch_scope::DispatchScope, RpcError> {
    use crate::orchestration::dispatch_scope::{DispatchScopeRequest, ScopeEdge};
    let edges = scope
        .edges
        .into_iter()
        .map(|edge| {
            let from = serde_json::from_value(edge.from)
                .map_err(|error| RpcError::invalid_params(format!("invalid scope edge from: {error}")))?;
            let to = serde_json::from_value(edge.to)
                .map_err(|error| RpcError::invalid_params(format!("invalid scope edge to: {error}")))?;
            Ok(ScopeEdge { from, to })
        })
        .collect::<Result<Vec<_>, RpcError>>()?;
    crate::orchestration::dispatch_scope::parse(DispatchScopeRequest {
        change: scope.change,
        leaf_id: scope.leaf_id,
        direct: scope.direct,
        task_id: scope.task_id,
        title: scope.title,
        claim: scope.claim,
        dependencies: scope.dependencies,
        task_set: scope.task_set,
        edges,
        topology: scope.topology,
    })
}

fn resolve_cmd_cwd(worktree_path: Option<&str>, requested: Option<&str>) -> Result<String, RpcError> {
    let invalid = |message: String| RpcError::invalid_params(message);
    match (worktree_path, requested) {
        (Some(root), requested) => {
            let root_canon = std::fs::canonicalize(root)
                .map_err(|error| invalid(format!("cannot resolve worktree path {root}: {error}")))?;
            if !root_canon.is_dir() {
                return Err(invalid(format!("worktree path {} is not a directory", root_canon.display())));
            }
            let requested = requested.unwrap_or_default();
            let candidate = if requested.is_empty() {
                root_canon.clone()
            } else if std::path::Path::new(requested).is_absolute() {
                std::path::PathBuf::from(requested)
            } else {
                root_canon.join(requested)
            };
            let resolved = std::fs::canonicalize(&candidate).map_err(|_| {
                invalid(format!("cwd {requested:?} must be an existing directory inside the bound worktree"))
            })?;
            if !resolved.is_dir() || !resolved.starts_with(&root_canon) {
                return Err(invalid(format!(
                    "cwd {requested:?} must resolve inside the bound worktree {}",
                    root_canon.display()
                )));
            }
            Ok(resolved.display().to_string())
        }
        (None, Some(cwd)) => {
            if !std::path::Path::new(cwd).is_absolute() {
                return Err(invalid(format!("cwd {cwd:?} must be an absolute path when no worktree is bound")));
            }
            let resolved =
                std::fs::canonicalize(cwd).map_err(|_| invalid(format!("cwd {cwd:?} must be an existing directory")))?;
            if !resolved.is_dir() {
                return Err(invalid(format!("cwd {cwd:?} must be a directory")));
            }
            Ok(resolved.display().to_string())
        }
        (None, None) => Err(invalid(
            "cmd item requires an existing worktree_uuid or an explicit absolute cwd".to_string(),
        )),
    }
}

pub(super) fn batch_view(st: &crate::runtime::State, record: &crate::orchestration::batch::BatchRecord) -> BatchView {
    let state = st.orchestration.core.state();
    BatchView {
        request_id: record.request_id().to_string(),
        batch_id: record.batch_id.clone(),
        status: record.status,
        fingerprint: record.content_fingerprint().to_string(),
        source_sha256: record.source_sha256.clone(),
        items: record
            .items
            .iter()
            .map(|item| BatchItemView {
                run_uuid: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| {
                        state.runs.values().filter(|run| run.node_uuid == node).max_by_key(|run| run.attempt)
                    })
                    .map(|run| run.run_id.clone()),
                task: item.task.clone(),
                target: item.target.clone(),
                node_uuid: item.node_uuid.clone(),
                node_kind: item
                    .node_uuid
                    .as_deref()
                    .and_then(|id| state.nodes.get(id))
                    .map(|node| node.node_kind),
                title: item
                    .node_uuid
                    .as_deref()
                    .and_then(|id| state.nodes.get(id))
                    .map(|node| node.title.clone()),
                summary: item
                    .node_uuid
                    .as_deref()
                    .and_then(|id| state.nodes.get(id))
                    .map(|node| node.summary.clone()),
                agent_uuid: item.agent_uuid.clone(),
                node_handle: item
                    .node_uuid
                    .as_deref()
                    .and_then(|id| state.nodes.get(id))
                    .map(|node| node.handle.clone()),
                agent_handle: item
                    .agent_uuid
                    .as_deref()
                    .and_then(|id| state.agents.get(id))
                    .and_then(|agent| orchestration::handles::bound_agent_label(&st.reg.terminals, agent)),
                worktree_uuid: item.worktree_uuid.clone(),
                terminal: item.reserved_terminal_id.clone(),
                terminal_label: item
                    .reserved_terminal_id
                    .as_deref()
                    .and_then(|addr| st.reg.resolve_terminal_label_by_address(addr)),
                attempt: item.attempt,
                state: item.state,
                stage: item.stage.clone(),
                reason: item.reason.clone(),
                ended: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .map(|result| result.ended),
                outcome: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .map(|result| result.outcome.clone()),
                exit_code: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.exit_code),
                duration_ms: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.duration_ms),
                output_summary: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.output_summary.clone()),
                failure_reason: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.failure_reason.clone()),
                termination_reason: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.termination_reason.clone()),
                stdout_path: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.stdout_path.clone()),
                stderr_path: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.stderr_path.clone()),
                stdout_summary: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.stdout_summary.clone()),
                stderr_summary: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.stderr_summary.clone()),
                stdout_truncated: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.stdout_truncated),
                stderr_truncated: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.stderr_truncated),
                cwd: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .and_then(|result| result.cwd.clone()),
                env_keys: item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| state.deterministic_results.get(node))
                    .map(|result| result.env_keys.clone())
                    .unwrap_or_default(),
            })
            .collect(),
    }
}

pub(super) async fn batch_dispatch(core: Ctx<'_>, p: BatchDispatchParams) -> Result<BatchDispatchResult, RpcError> {
    use crate::orchestration::admission::BatchScope;
    use crate::orchestration::batch::{
        BatchCommitInput, BatchCommitItem, BatchExecutionTarget, BatchScopeKey, BatchTaskIdentity, CommitOutcome,
    };
    use crate::orchestration::dispatch_scope::DispatchScope;
    use crate::orchestration::roles::{Operation, Role, WorkRole};
    use crate::orchestration::run::TaskKey;

    let caller_role = batch_gate(
        core.core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::Delegate,
    )?;
    let caller_work_role = {
        let st = core.lock();
        batch_run_work_role_from_capability(&st, p.run_capability.as_deref(), p.run_generation)?
    };
    let run_bound = caller_role.is_some();
    let (caller, caller_work_role) = match caller_role {
        Some(role) => (role, caller_work_role),
        None => (Role::Planner, Some(WorkRole::Architect)),
    };
    if p.request_id.trim().is_empty() {
        return Err(RpcError::invalid_params("batch.dispatch requires a non-empty request_id"));
    }
    if p.items.is_empty() {
        return Err(RpcError::invalid_params("batch.dispatch requires at least one item"));
    }
    let defaults = p.defaults.normalize()?;
    for item in &p.items {
        if item.independent_acceptance && item.to.is_some() {
            return Err(RpcError::new(
                "precondition_unmet",
                "independent acceptance requires fresh context",
                "dispatch without --to to use a new Agent",
            ));
        }
        if let Some(role) = item.overrides.role.as_deref().or(defaults.role.as_deref()) {
            WorkRole::parse(role)?;
        }
    }
    let needs_auto_new = p.items.iter().any(|item| {
        let explicit = item.overrides.worktree_uuid.as_deref().or(defaults.worktree_uuid.as_deref());
        item.to.is_none() && item.fork.is_none() && item.cmd.is_none() && explicit.is_none()
    });
    let needs_cmd_repo = p.items.iter().any(|item| {
        let explicit = item.overrides.worktree_uuid.as_deref().or(defaults.worktree_uuid.as_deref());
        item.cmd.is_some() && explicit.is_none()
    });
    if needs_auto_new {
        let _root = crate::config::resolve_worktree_root(&core.paths.config)?;
    }
    let (repo_id, claims, items) = {
        let st = core.lock();
        let mut repo = None;
        let mut claims = BTreeMap::new();
        let mut items = Vec::with_capacity(p.items.len());
        for (index, mut item) in p.items.into_iter().enumerate() {
            if let Some(prompt) = item.prompt.take() {
                item.overrides.prompt = Some(prompt);
            }
            if let Some(cwd) = item.cwd.take() {
                item.overrides.cwd = Some(cwd);
            }
            for (key, value) in item.env {
                item.overrides.env.insert(key, value);
            }
            let target_count =
                [item.to.as_deref(), item.fork.as_deref(), item.cmd.as_deref()].into_iter().flatten().count();
            if target_count > 1 {
                return Err(RpcError::invalid_params(
                    "dispatch item selects mutually exclusive execution targets: use at most one of to, fork or cmd",
                ));
            }
            let target = match (item.to.take(), item.fork.take(), item.cmd.take()) {
                (Some(handle), None, None) => BatchExecutionTarget::To { handle: handle.trim().to_string() },
                (None, Some(handle), None) => BatchExecutionTarget::Fork { handle: handle.trim().to_string() },
                (None, None, Some(shell)) => BatchExecutionTarget::Cmd { shell },
                _ => BatchExecutionTarget::New,
            };
            let label = item
                .task
                .as_ref()
                .map(crate::orchestration::batch::BatchTaskIdentity::display_key)
                .unwrap_or_else(|| format!("item:{index}"));
            item.overrides = item.overrides.normalize(&label)?;
            let explicit_worktree = item.overrides.worktree_uuid.as_deref().or(defaults.worktree_uuid.as_deref());
            let worktree_uuid: Option<String> = match (&target, explicit_worktree) {
                (_, Some(worktree)) => Some(worktree.to_string()),
                (BatchExecutionTarget::To { handle }, None) => {
                    let agent_uuid = orchestration::handles::resolve_agent(&st.reg, &st.orchestration.core, handle)?;
                    st.orchestration.core.state().agents.get(&agent_uuid).and_then(|agent| agent.worktree_uuid.clone())
                }
                (BatchExecutionTarget::Fork { handle }, None) => {
                    let agent_uuid = orchestration::handles::resolve_agent(&st.reg, &st.orchestration.core, handle)?;
                    st.orchestration.core.state().agents.get(&agent_uuid).and_then(|agent| agent.worktree_uuid.clone())
                }
                (BatchExecutionTarget::Cmd { .. }, None) | (BatchExecutionTarget::New, None) => None,
            };
            let mut worktree_path = None;
            if let Some(worktree_uuid) = worktree_uuid.as_deref() {
                let record = st.orchestration.workspaces.workspaces.get(worktree_uuid).ok_or_else(|| {
                    RpcError::invalid_params(format!(
                        "unknown worktree {worktree_uuid}; create the worktree before dispatch"
                    ))
                })?;
                worktree_path = Some(record.path.clone());
                if let Some(existing) = &repo {
                    if existing != &record.repo_id {
                        return Err(RpcError::invalid_params(format!(
                            "batch items reference worktrees in different repositories: {existing} and {}",
                            record.repo_id
                        )));
                    }
                } else {
                    repo = Some(record.repo_id.clone());
                }
                if explicit_worktree.is_none() && !matches!(target, BatchExecutionTarget::Fork { .. }) {
                    item.overrides.worktree_uuid = Some(worktree_uuid.to_string());
                }
            }
            let has_cwd_env = item.overrides.cwd.is_some()
                || !item.overrides.env.is_empty()
                || defaults.cwd.is_some()
                || !defaults.env.is_empty();
            if matches!(target, BatchExecutionTarget::Cmd { .. }) {
                let requested = item.overrides.cwd.as_deref().or(defaults.cwd.as_deref());
                item.overrides.cwd = Some(resolve_cmd_cwd(worktree_path.as_deref(), requested)?);
            } else if has_cwd_env {
                return Err(RpcError::invalid_params(format!(
                    "batch item {label}: cwd and env are only valid for cmd items"
                )));
            }
            if let Some(claim) = &item.claim {
                claim.validate().map_err(|why| RpcError::invalid_params(format!("item claim: {why}")))?;
            }
            match (&item.task, &item.claim) {
                (Some(BatchTaskIdentity::Direct { task_key }), Some(claim)) => {
                    claims.insert(TaskKey::Direct(task_key.clone()), claim.clone());
                }
                (Some(BatchTaskIdentity::OpenSpec { .. }), Some(_)) => {
                    return Err(RpcError::invalid_params("claim is only valid on direct batch items"));
                }
                _ => {}
            }
            items.push(BatchCommitItem {
                task: item.task,
                overrides: item.overrides,
                claim: item.claim,
                target,
                node_uuid: None,
                agent_uuid: None,
                worktree_uuid: None,
                attempt: None,
            });
        }
        (repo, claims, items)
    };
    let parsed_scope = p.scope.map(batch_dispatch_scope).transpose()?;
    let checkout = std::path::PathBuf::from(&p.checkout);
    let auto_register = (needs_auto_new || needs_cmd_repo) && repo_id.is_none();
    let repo_id = match repo_id {
        Some(repo_id) => repo_id,
        None if auto_register => String::new(),
        None => {
            return Err(RpcError::invalid_params(
                "batch items require existing worktree_uuid values, a to/fork target, or an explicit cmd cwd",
            ));
        }
    };
    let store_id = p.store_id.unwrap_or_else(|| "default".to_string());
    let input = BatchCommitInput {
        batch_id: p.batch_id.unwrap_or_else(|| format!("batch-{}", crate::platform::random_hex())),
        scope: BatchScopeKey::new(core.info.id.clone(), store_id, p.request_id),
        repo_id,
        changes: p.changes,
        defaults,
        items,
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: now_ms(),
    };
    let change_members = match parsed_scope.as_ref() {
        Some(DispatchScope::Change { change, .. }) => input
            .items
            .iter()
            .filter_map(|item| match &item.task {
                Some(BatchTaskIdentity::OpenSpec { change: item_change, org_id }) if item_change == change => {
                    Some(TaskKey::OpenSpec(item_change.clone(), org_id.clone()))
                }
                _ => None,
            })
            .collect(),
        _ => Default::default(),
    };
    let batch_scope = parsed_scope.as_ref().map(|scope| BatchScope { scope, change_members });
    if run_bound {
        let resolved = match p.caller.as_deref() {
            Some(caller) => {
                let st = core.lock();
                st.orchestration.core.resolve_caller_node(Some(caller))?
            }
            None => None,
        };
        if resolved.is_none() {
            let detail = match p.caller.as_deref() {
                Some(caller) => format!("run-bound caller terminal {caller} does not resolve to an active node"),
                None => "run-bound batch dispatch requires the calling run's terminal as caller".to_string(),
            };
            return Err(RpcError::new(
                "missing_upstream",
                detail,
                "pass the active run terminal as caller, or omit the run capability for a top-level dispatch",
            ));
        }
    }
    let request = orchestration::batch_dispatch::BatchDispatchRequest {
        input,
        checkout,
        auto_register,
        caller,
        caller_work_role,
        caller_terminal: p.caller,
        claims,
        forks: Default::default(),
        verifier_bindings: p.verifier_bindings,
        window: p.window,
    };
    let outcome = orchestration::batch_dispatch::dispatch_batch(core, request, batch_scope.as_ref()).await?;
    let (outcome, record) = match outcome {
        CommitOutcome::Committed(record) => (BatchDispatchOutcome::Committed, record),
        CommitOutcome::Replayed(record) => (BatchDispatchOutcome::Replayed, record),
        CommitOutcome::InProgress(record) => (BatchDispatchOutcome::InProgress, record),
    };
    let batch = {
        let st = core.lock();
        batch_view(&st, &record)
    };
    Ok(BatchDispatchResult { outcome, batch })
}

#[cfg(test)]
mod auth_tests {
    use super::*;
    use crate::orchestration::authority::{
        AuthorityDomain, GrantStatus, KIND_PERMISSION_DENIED, PermissionGrant, PermissionRule, PermissionTier,
        Principal,
    };
    use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeState};
    use crate::orchestration::sandbox::EnforcementState;
    use crate::paths::Paths;

    fn test_core(tag: &str, token: &str) -> (std::sync::Arc<Core>, std::path::PathBuf) {
        let root = std::env::temp_dir().join(format!("hc-batch-auth-{tag}-{}", crate::platform::random_hex()));
        let token_path = root.join("torcho/coordinator.token");
        std::fs::create_dir_all(token_path.parent().unwrap()).unwrap();
        std::fs::write(&token_path, token).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&token_path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let paths = Paths {
            coordinator_token_path: token_path,
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
            state: root.join("state"),
            config: root.join("config.toml"),
        };
        paths.create_dirs().unwrap();
        let core = Core::start(paths, CoreInfo { id: "m1".into(), name: "m1".into() }).unwrap();
        (core, root)
    }

    #[tokio::test]
    async fn batch_get_and_run_get_batch_fail_closed_and_reject_overrides() {
        let coord = "aa".repeat(32);
        let run_tok = "bb".repeat(32);
        let (core, root) = test_core("fail-closed", &coord);
        let orch_dir = root.join("state/orchestration");
        {
            let mut st = core.lock();
            st.orchestration
                .core
                .insert_agent(AgentRow {
                    agent_uuid: "a1".into(),
                    handle: "agent-a1".into(),
                    display_name: "agent-a1".into(),
                    revision: 0,
                    state: AgentState::Active,
                    parent_agent_uuid: None,
                    worktree_uuid: Some("w1".into()),
                    node_queue: Vec::new(),
                    inbox: Vec::new(),
                    worktree_retention_intent_key: None,
                    revocation_epoch: 0,
                    sandbox_state: EnforcementState::Disabled,
                    window_mode: AgentWindowMode::Visible,
                    terminal_address: Some("t1".into()),
                    session: None,
                })
                .unwrap();
            let mut run = crate::orchestration::run::sample_record(NodeState::Active);
            run.run_id = "r1".into();
            run.node_uuid = "n1".into();
            run.agent_uuid = "a1".into();
            run.attempt = 1;
            run.terminal = Some("t1".into());
            run.workspace_id = Some("w1".into());
            run.role = "reviewer".into();
            run.work_role = Some("reviewer".into());
            run.capability_digest = Some(crate::orchestration::identity::digest(&run_tok).unwrap());
            run.capability_generation = Some(1);
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, run, NodeState::Active);
            st.orchestration.save_core_state().unwrap();
        }
        let mut auth_file = crate::orchestration::persistence::load_authority(&orch_dir).unwrap();
        auth_file.grants.insert(
            "g-a1".into(),
            PermissionGrant {
                grant_id: "g-a1".into(),
                parent_grant_id: None,
                issuer: Principal::Human("owner".into()),
                grantee: Principal::Agent("a1".into()),
                domain: AuthorityDomain::ScopedGrant,
                rules: vec![PermissionRule::new("operation:run_read", "*", PermissionTier::Allow)],
                expires_at_ms: None,
                budget_limit: None,
                revocation_epoch: 0,
                one_time: false,
                consumed: false,
                status: GrantStatus::Active,
                bound_params_digest: None,
                preset: None,
                source: None,
                content_digest: None,
            },
        );
        let writer = crate::orchestration::persistence::AuthorityPersistence::new(&orch_dir).unwrap();
        writer.save_deferred(auth_file);
        writer.flush_blocking().unwrap();

        let call = Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
        let ctx = &call;

        let unauth_run_get = run_get_batch(
            ctx,
            RunGetBatchParams {
                ids: vec!["r1".into()],
                full: false,
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
        )
        .await
        .err()
        .expect("unauth run.get_batch must fail closed");
        assert_eq!(unauth_run_get.kind, KIND_PERMISSION_DENIED);

        let unauth_batch_get = batch_get(
            ctx,
            BatchGetParams {
                ids: vec!["req-1".into()],
                store_id: None,
                caller: None,
                coordinator_token: None,
                run_capability: None,
                run_generation: None,
            },
        )
        .await
        .err()
        .expect("unauth batch.get must fail closed");
        assert_eq!(unauth_batch_get.kind, KIND_PERMISSION_DENIED);

        let spoofed_caller = run_get_batch(
            ctx,
            RunGetBatchParams {
                ids: vec!["r1".into()],
                full: false,
                caller: Some("t-other".into()),
                coordinator_token: None,
                run_capability: Some(run_tok.clone()),
                run_generation: Some(1),
            },
        )
        .await
        .err()
        .expect("caller mismatch must fail closed");
        assert_eq!(spoofed_caller.kind, KIND_PERMISSION_DENIED);

        let store_override = batch_get(
            ctx,
            BatchGetParams {
                ids: vec!["req-1".into()],
                store_id: Some("other-store".into()),
                caller: None,
                coordinator_token: None,
                run_capability: Some(run_tok.clone()),
                run_generation: Some(1),
            },
        )
        .await
        .err()
        .expect("non-coordinator store_id override must fail closed");
        assert_eq!(store_override.kind, KIND_PERMISSION_DENIED);

        let remote_err = require_local_control(true, "run.get_batch")
            .err()
            .expect("remote run.get_batch must fail closed");
        assert_eq!(remote_err.kind, "denied");
        let remote_batch_err = require_local_control(true, "batch.get")
            .err()
            .expect("remote batch.get must fail closed");
        assert_eq!(remote_batch_err.kind, "denied");

        let ok = run_get_batch(
            ctx,
            RunGetBatchParams {
                ids: vec!["r1".into()],
                full: false,
                caller: Some("t1".into()),
                coordinator_token: None,
                run_capability: Some(run_tok),
                run_generation: Some(1),
            },
        )
        .await
        .unwrap();
        assert_eq!(ok.items.len(), 1);
        assert_eq!(ok.items[0].minimal.run_uuid, "r1");

        drop(core);
        let _ = std::fs::remove_dir_all(&root);
    }
}
