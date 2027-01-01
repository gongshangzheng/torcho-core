use super::*;

pub(super) fn claim_for_item(
    claim: Option<&ClaimSnapshot>,
    task_key: Option<&TaskKey>,
    graphs: &Graphs,
) -> Option<ClaimSnapshot> {
    if let Some(claim) = claim {
        return Some(claim.clone());
    }
    let TaskKey::OpenSpec(change, leaf_id) = task_key? else { return None };
    let leaf = graphs.get(change)?.as_ref().ok()?.leaves.iter().find(|leaf| leaf.id == *leaf_id)?;
    Some(ClaimSnapshot::from_graph(&graph::Claim::of(leaf)))
}

pub(super) fn validate_batch_configs(st: &crate::runtime::State, prepared: &PreparedBatch) -> Result<(), RpcError> {
    let normalized = batch::compute_content_fingerprint(&prepared.input.fingerprint_input())?;
    let mut used_worktrees: BTreeMap<String, (String, bool)> = BTreeMap::new();
    for (index, item) in normalized.items.iter().enumerate() {
        let label = item.display_key(index);
        let (worktree, is_cmd, has_live_terminal) = match &item.target {
            batch::BatchExecutionTarget::Cmd { .. } => (
                item.effective
                    .worktree_uuid
                    .as_deref()
                    .or_else(|| prepared.input.items.get(index).and_then(|binding| binding.worktree_uuid.as_deref()))
                    .unwrap_or(""),
                true,
                false,
            ),
            batch::BatchExecutionTarget::To { handle } => {
                let agent_uuid = super::super::handles::resolve_agent(&st.reg, &st.orchestration.core, handle)?;
                let agent = st.orchestration.core.state().agents.get(&agent_uuid).ok_or_else(|| {
                    RpcError::new("not_found", format!("agent {handle} not found"), "check the agent handle")
                })?;
                let has_live_terminal = live_bound_terminal(st, &agent_uuid).is_some();
                (
                    item.effective.worktree_uuid.as_deref().or(agent.worktree_uuid.as_deref()).ok_or_else(|| {
                        RpcError::new(
                            "precondition_unmet",
                            format!("agent {handle} has no bound worktree to reuse"),
                            "bind a worktree before targeting this agent",
                        )
                    })?,
                    false,
                    has_live_terminal,
                )
            }
            batch::BatchExecutionTarget::Fork { .. } => {
                (item.effective.worktree_uuid.as_deref().unwrap_or_default(), false, false)
            }
            batch::BatchExecutionTarget::New => (
                item.effective
                    .worktree_uuid
                    .as_deref()
                    .or_else(|| prepared.input.items.get(index).and_then(|binding| binding.worktree_uuid.as_deref()))
                    .ok_or_else(|| {
                        RpcError::invalid_params(format!("batch item {label} requires an existing worktree_uuid"))
                    })?,
                false,
                false,
            ),
        };
        if !worktree.is_empty() {
            let record = st.orchestration.workspaces.workspaces.get(worktree).ok_or_else(|| {
                RpcError::invalid_params(format!(
                    "batch item {label} references unknown worktree {worktree}; create the worktree before dispatch"
                ))
            })?;
            if record.repo_id != prepared.input.repo_id {
                return Err(RpcError::invalid_params(format!(
                    "batch item {label} worktree {worktree} belongs to repository {}, not {}",
                    record.repo_id, prepared.input.repo_id
                )));
            }
            if let Some((other, other_cmd)) = used_worktrees.get(worktree)
                && (is_cmd || *other_cmd)
            {
                return Err(RpcError::new(
                    "precondition_unmet",
                    format!(
                        "batch items {other} and {label} target the same worktree {worktree} and one is a cmd item; \
                         one worktree admits one writer at a time"
                    ),
                    "serialize the commands in separate requests or choose another worktree",
                ));
            }
            used_worktrees.insert(worktree.to_string(), (label.clone(), is_cmd));
            if matches!(item.target, batch::BatchExecutionTarget::New) && item.task.is_none() {
                let state = st.orchestration.core.state();
                if let Some(holder) = state.worktree_bindings.get(worktree).filter(|holder| !holder.is_empty())
                    && !state.agents.get(holder).is_some_and(|agent| agent.state.is_terminal())
                {
                    return Err(RpcError::new(
                        "precondition_unmet",
                        format!("runtime node {label} worktree {worktree} is held by agent {holder}"),
                        "wait until the worktree lease is free or use a to target",
                    ));
                }
                if state.batches.records.values().flat_map(|record| record.items.iter()).any(|row| {
                    row.node_uuid.as_deref().is_some_and(|node| {
                        state.nodes.get(node).is_some_and(|node| !node.state.is_terminal())
                            && row.worktree_uuid.as_deref() == Some(worktree)
                    })
                }) {
                    return Err(RpcError::new(
                        "precondition_unmet",
                        format!("runtime node {label} worktree {worktree} has an active batch item"),
                        "wait until the worktree is free",
                    ));
                }
            }
        }
        if !is_cmd
            && !has_live_terminal
            && item.effective.program.as_deref().is_none_or(|program| program.trim().is_empty())
        {
            return Err(missing_program_error(&label));
        }
    }
    Ok(())
}

pub(super) fn claims_conflict(left: &ClaimSnapshot, right: &ClaimSnapshot) -> Option<String> {
    if let Some(resource) = left.resources.iter().find(|token| right.resources.contains(token)) {
        return Some(format!("resource {resource}"));
    }
    match (&left.scope, &right.scope) {
        (crate::orchestration::run::ClaimScope::Unscoped, _) | (_, crate::orchestration::run::ClaimScope::Unscoped) => {
            None
        }
        (
            crate::orchestration::run::ClaimScope::WholeRepository,
            crate::orchestration::run::ClaimScope::WholeRepository,
        ) => Some("whole repository".into()),
        (crate::orchestration::run::ClaimScope::WholeRepository, _)
        | (_, crate::orchestration::run::ClaimScope::WholeRepository) => Some("whole repository".into()),
        _ if crate::orchestration::retarget::claims_conflict(left, right) => Some("files".into()),
        _ => None,
    }
}

pub(super) fn validate_target_write_domains(
    st: &crate::runtime::State,
    normalized: &batch::NormalizedBatch,
    input: &batch::BatchCommitInput,
) -> Result<(), RpcError> {
    let mut seen_claims: Vec<(String, ClaimSnapshot, Option<String>)> = Vec::new();
    for (index, item) in normalized.items.iter().enumerate() {
        let label = item.display_key(index);
        let (to_agent_uuid, serial) = match &item.target {
            batch::BatchExecutionTarget::To { handle } => {
                let agent_uuid = super::super::handles::resolve_agent(&st.reg, &st.orchestration.core, handle)?;
                (Some(agent_uuid.clone()), Some(format!("to:{agent_uuid}")))
            }
            _ => (None, None),
        };
        let worktree = match &item.target {
            batch::BatchExecutionTarget::To { .. } => {
                let agent_uuid = to_agent_uuid.as_deref().expect("to target resolved agent");
                st.orchestration
                    .core
                    .state()
                    .agents
                    .get(agent_uuid)
                    .and_then(|agent| agent.worktree_uuid.clone())
                    .or_else(|| item.effective.worktree_uuid.clone())
            }
            batch::BatchExecutionTarget::Cmd { .. } => item
                .effective
                .worktree_uuid
                .clone()
                .or_else(|| input.items.get(index).and_then(|binding| binding.worktree_uuid.clone())),
            batch::BatchExecutionTarget::New if item.task.is_none() => {
                if item.claim.as_ref().is_some_and(|claim| claim.files.is_empty() && claim.resources.is_empty()) {
                    return Err(RpcError::invalid_params(format!(
                        "runtime node {label} claim must declare files or resources"
                    )));
                }
                item.effective
                    .worktree_uuid
                    .clone()
                    .or_else(|| input.items.get(index).and_then(|binding| binding.worktree_uuid.clone()))
            }
            _ => item
                .effective
                .worktree_uuid
                .clone()
                .or_else(|| input.items.get(index).and_then(|binding| binding.worktree_uuid.clone())),
        };
        if let Some(claim) = &item.claim {
            if let Some((other_label, other_claim, _)) = seen_claims.iter().find(|(_, other, other_serial)| {
                !(serial.is_some() && serial == *other_serial) && claims_conflict(claim, other).is_some()
            }) {
                let reason = claims_conflict(claim, other_claim).unwrap_or_default();
                return Err(RpcError::new(
                    "precondition_unmet",
                    format!("batch items {other_label} and {label} conflict within the batch: {reason}"),
                    "narrow the write scope or choose disjoint resources",
                ));
            }
            seen_claims.push((label.clone(), claim.clone(), serial));
        }
        for run in
            st.orchestration.core.runs().values().filter(|run| !st.orchestration.core.run_state(run).is_terminal())
        {
            if to_agent_uuid.as_deref() == Some(run.agent_uuid.as_str()) {
                continue;
            }
            if worktree.is_some() && worktree.as_deref() == run.workspace_id.as_deref() {
                return Err(RpcError::new(
                    "precondition_unmet",
                    format!("{label} target worktree is held by active run {}", run.run_id),
                    "wait until the active run settles or choose another target",
                ));
            }
            if let (Some(claim), Some(active)) = (&item.claim, &run.claim)
                && let Some(reason) = claims_conflict(claim, active)
            {
                return Err(RpcError::new(
                    "precondition_unmet",
                    format!("{label} write domain conflicts with active run {} ({reason})", run.run_id),
                    "narrow the write scope or wait until the conflicting run settles",
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn worktree_holdings(st: &crate::runtime::State) -> Vec<WorktreeHolding> {
    let bindings = &st.orchestration.core.state().worktree_bindings;
    st.orchestration
        .workspaces
        .workspaces
        .values()
        .map(|workspace| {
            let holder_agent_uuid = bindings.get(&workspace.workspace_id).cloned().unwrap_or_default();
            WorktreeHolding {
                worktree_uuid: workspace.workspace_id.clone(),
                generation: workspace.generation,
                state: if holder_agent_uuid.is_empty() {
                    WorktreeBindingState::Retained
                } else {
                    WorktreeBindingState::Leased
                },
                holder_agent_uuid,
            }
        })
        .collect()
}

pub(super) fn stage_dispatch_run(
    snapshot: &mut DispatchSnapshot,
    graphs: &Graphs,
    repo_id: &str,
    claims: &BTreeMap<TaskKey, ClaimSnapshot>,
    normalized_item: &batch::NormalizedBatchItem,
    task: &Option<BatchTaskIdentity>,
    node_uuid: &str,
    agent_uuid: &str,
    worktree_uuid: Option<&str>,
    work_role: WorkRole,
    attempt: u32,
    caller_terminal: Option<&str>,
) -> Result<String, RpcError> {
    let run_uuid = crate::platform::random_hex();
    let (task_ref, claim) = match task {
        Some(BatchTaskIdentity::OpenSpec { change, org_id }) => {
            let claim = graphs
                .get(change)
                .and_then(|graph| graph.as_ref().ok())
                .and_then(|facts| facts.leaves.iter().find(|leaf| leaf.id == *org_id))
                .map(|leaf| ClaimSnapshot::from_graph(&graph::Claim::of(leaf)))
                .unwrap_or_else(|| ClaimSnapshot::whole_repository(Vec::new(), Vec::new()));
            (crate::orchestration::run::TaskRef::openspec(change, org_id), claim)
        }
        Some(BatchTaskIdentity::Direct { task_key }) => {
            let key = TaskKey::Direct(task_key.clone());
            let claim = normalized_item
                .claim
                .clone()
                .or_else(|| claims.get(&key).cloned())
                .unwrap_or_else(|| ClaimSnapshot::whole_repository(Vec::new(), Vec::new()));
            (crate::orchestration::run::TaskRef::direct(task_key, normalized_item.effective.title.clone()), claim)
        }
        None => {
            let label = if matches!(normalized_item.target, batch::BatchExecutionTarget::Cmd { .. }) {
                "cmd"
            } else {
                "runtime"
            };
            (
                crate::orchestration::run::TaskRef::direct(label, normalized_item.effective.title.clone()),
                normalized_item
                    .claim
                    .clone()
                    .unwrap_or_else(|| ClaimSnapshot::whole_repository(Vec::new(), Vec::new())),
            )
        }
    };
    let now = crate::runtime::now_ms();
    let record = crate::orchestration::run::Run {
        run_id: run_uuid.clone(),
        node_uuid: node_uuid.to_string(),
        agent_uuid: agent_uuid.to_string(),
        attempt,
        revision: 0,
        reclaim_policy: crate::orchestration::run::ReclaimPolicy::WhenDone,
        survival: crate::orchestration::run::Survival::EphemeralParent,
        role: if matches!(normalized_item.target, batch::BatchExecutionTarget::Cmd { .. }) {
            "cmd".into()
        } else {
            "worker".into()
        },
        work_role: Some(work_role.name().into()),
        task: task_ref,
        acceptance: normalized_item.effective.accept.clone().map(|command| vec![command]).unwrap_or_default(),
        acceptance_record: None,
        retained_attempts: Vec::new(),
        settlement: None,
        machine: None,
        terminal: None,
        workspace_id: worktree_uuid.map(str::to_string),
        repo_id: Some(repo_id.to_string()),
        claim: Some(claim),
        handover_claim_change: None,
        capability_digest: None,
        capability_generation: None,
        bound_pid: None,
        bound_started_ms: None,
        parent_terminal: caller_terminal.map(str::to_string),
        parent_exited_ms: None,
        handover: None,
        evidence: Default::default(),
        verify: None,
        report: Default::default(),
        rounds: Vec::new(),
        chain: None,
        last_exit: Default::default(),
        stop_evidence: None,
        outcome: None,
        created_ms: now,
        updated_ms: now,
        history: Vec::new(),
    };
    snapshot.core.put_run(record)?;
    Ok(run_uuid)
}

pub(super) fn reject_forked_verifier_bindings(
    input: &BatchCommitInput,
    verifier_bindings: &BTreeMap<String, crate::orchestration::verifier_assignment::VerifierDispatchBinding>,
) -> Result<(), RpcError> {
    if verifier_bindings.is_empty() {
        return Ok(());
    }
    for item in &input.items {
        if !matches!(item.target, batch::BatchExecutionTarget::Fork { .. }) {
            continue;
        }
        if let Some(task_key) = item.task.as_ref().map(BatchTaskIdentity::display_key)
            && verifier_bindings.contains_key(&task_key)
        {
            return Err(RpcError::invalid_params(format!(
                "verifier binding {task_key:?} must not fork an existing session"
            ))
            .with_hint("dispatch a fresh verifier or reuse an eligible verifier with a to target"));
        }
    }
    Ok(())
}

pub(super) fn stage_entities(
    snapshot: &mut DispatchSnapshot,
    reg: &crate::terminals::Registry,
    prepared: &mut PreparedBatch,
    claims: &BTreeMap<TaskKey, ClaimSnapshot>,
    forks: &BTreeMap<usize, ForkPrepared>,
    caller_terminal: Option<&str>,
    verifier_bindings: &BTreeMap<String, crate::orchestration::verifier_assignment::VerifierDispatchBinding>,
) -> Result<(Vec<admission::BatchItem>, Vec<AdmissionTx>), RpcError> {
    reject_forked_verifier_bindings(&prepared.input, verifier_bindings)?;
    if !verifier_bindings.is_empty() && !crate::platform::sandbox::is_supported() {
        return Err(crate::orchestration::sandbox::sandbox_unsupported_platform(format!(
            "{} does not support an enforced verifier sandbox",
            crate::platform::sandbox::backend_name()
        )));
    }
    let normalized = batch::compute_content_fingerprint(&prepared.input.fingerprint_input())?;
    let graphs = &prepared.graphs;
    let repo_id = prepared.input.repo_id.clone();
    let mut items = Vec::with_capacity(prepared.input.items.len());
    let mut transactions = Vec::with_capacity(prepared.input.items.len());
    let mut bound_verifier_tasks = BTreeSet::new();
    for (index, binding) in prepared.input.items.iter_mut().enumerate() {
        let normalized_item = normalized
            .items
            .get(index)
            .ok_or_else(|| RpcError::invalid_params("batch item has no effective configuration"))?;
        let config = &normalized_item.effective;
        let task = normalized_item.task.clone();
        let admission_id = format!("batch:{}:{index}", prepared.input.batch_id);
        match &normalized_item.target {
            batch::BatchExecutionTarget::Cmd { shell } => {
                let worktree_uuid = config.worktree_uuid.clone().or_else(|| binding.worktree_uuid.clone());
                validate_cmd_target(
                    &snapshot.core,
                    worktree_uuid.as_deref(),
                    normalized_item.claim.as_ref(),
                    &admission_id,
                )?;
                let (title, summary) = crate::orchestration::core_sm::normalize_node_metadata(
                    crate::orchestration::core_sm::NodeKind::Command,
                    config.title.as_deref(),
                    None,
                    shell,
                    shell,
                )?;
                let node_uuid = crate::platform::random_hex();
                let node_handle = snapshot.core.allocate_node_handle();
                snapshot.core.insert_node(NodeRow {
                    node_uuid: node_uuid.clone(),
                    handle: node_handle,
                    node_kind: crate::orchestration::core_sm::NodeKind::Command,
                    title,
                    summary,
                    revision: 0,
                    state: NodeState::Ready,
                    attempt: 0,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: BTreeSet::new(),
                    deterministic_receipt: None,
                    decision_cursor: None,
                })?;
                snapshot.core.append_spawned_for_caller(
                    caller_terminal,
                    &node_uuid,
                    &format!("batch_dispatch:{admission_id}"),
                )?;
                binding.node_uuid = Some(node_uuid);
                binding.agent_uuid = None;
                binding.attempt = Some(0);
            }
            batch::BatchExecutionTarget::To { handle } => {
                let agent_uuid = super::super::handles::resolve_agent(reg, &snapshot.core, handle)?;
                let agent = snapshot.core.state().agents.get(&agent_uuid).cloned().ok_or_else(|| {
                    RpcError::new("not_found", format!("agent {handle} not found"), "check the agent handle")
                })?;
                if agent.state.is_terminal() {
                    return Err(RpcError::new(
                        "precondition_unmet",
                        format!("agent {handle} is retried and cannot accept a new node"),
                        "choose an idle or active agent",
                    ));
                }
                let worktree_uuid = config.worktree_uuid.clone().or(agent.worktree_uuid.clone()).ok_or_else(|| {
                    RpcError::new(
                        "precondition_unmet",
                        format!("agent {handle} has no bound worktree to reuse"),
                        "bind a worktree before targeting this agent",
                    )
                })?;
                let work_role = WorkRole::parse(&config.role)?;
                validate_reused_worktree(&snapshot.core, &agent_uuid, &worktree_uuid, &admission_id)?;
                let node_kind = if work_role == WorkRole::Verifier {
                    crate::orchestration::core_sm::NodeKind::Verify
                } else if task.is_some() {
                    crate::orchestration::core_sm::NodeKind::Task
                } else {
                    crate::orchestration::core_sm::NodeKind::Prompt
                };
                let task_label = match &task {
                    Some(BatchTaskIdentity::OpenSpec { change, org_id }) => format!("{change}:{org_id}"),
                    Some(BatchTaskIdentity::Direct { task_key }) => task_key.clone(),
                    None => work_role.name().to_string(),
                };
                let (title, summary) = crate::orchestration::core_sm::normalize_node_metadata(
                    node_kind,
                    config.title.as_deref(),
                    None,
                    &task_label,
                    config.title.as_deref().unwrap_or(&task_label),
                )?;
                let node_uuid = crate::platform::random_hex();
                let node_handle = snapshot.core.allocate_node_handle();
                snapshot.core.insert_node(NodeRow {
                    node_uuid: node_uuid.clone(),
                    handle: node_handle,
                    node_kind,
                    title,
                    summary,
                    revision: 0,
                    state: NodeState::Ready,
                    attempt: 0,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: if work_role.writes_code() {
                        BTreeSet::from([agent_uuid.clone()])
                    } else {
                        BTreeSet::new()
                    },
                    deterministic_receipt: None,
                    decision_cursor: None,
                })?;
                snapshot.core.append_spawned_for_caller(
                    caller_terminal,
                    &node_uuid,
                    &format!("batch_dispatch:{admission_id}"),
                )?;
                stage_dispatch_run(
                    snapshot,
                    graphs,
                    &repo_id,
                    claims,
                    normalized_item,
                    &task,
                    &node_uuid,
                    &agent_uuid,
                    Some(&worktree_uuid),
                    work_role,
                    0,
                    caller_terminal,
                )?;
                binding.node_uuid = Some(node_uuid.clone());
                binding.agent_uuid = Some(agent_uuid.clone());
                binding.worktree_uuid = Some(worktree_uuid.clone());
                binding.attempt = Some(0);
                transactions.push(AdmissionTx {
                    node_uuid,
                    expected_node_revision: 0,
                    agent_uuid,
                    expected_agent_revision: agent.revision,
                    admission_id,
                    worktree_uuid: Some(worktree_uuid),
                });
            }
            batch::BatchExecutionTarget::Fork { .. } => {
                let fork = forks.get(&index);
                let worktree_uuid =
                    fork.map(|fork| Some(fork.worktree_uuid.clone())).unwrap_or_else(|| config.worktree_uuid.clone());
                let work_role = WorkRole::parse(&config.role)?;
                let agent_uuid = fork.map(|fork| fork.agent_uuid.clone()).unwrap_or_else(crate::platform::random_hex);
                let node_kind = if work_role == WorkRole::Verifier {
                    crate::orchestration::core_sm::NodeKind::Verify
                } else if task.is_some() {
                    crate::orchestration::core_sm::NodeKind::Task
                } else {
                    crate::orchestration::core_sm::NodeKind::Prompt
                };
                let task_label = match &task {
                    Some(BatchTaskIdentity::OpenSpec { change, org_id }) => format!("{change}:{org_id}"),
                    Some(BatchTaskIdentity::Direct { task_key }) => task_key.clone(),
                    None => work_role.name().to_string(),
                };
                let (title, summary) = crate::orchestration::core_sm::normalize_node_metadata(
                    node_kind,
                    config.title.as_deref(),
                    None,
                    &task_label,
                    config.title.as_deref().unwrap_or(&task_label),
                )?;
                let node_uuid = crate::platform::random_hex();
                let node_handle = snapshot.core.allocate_node_handle();
                snapshot.core.insert_node(NodeRow {
                    node_uuid: node_uuid.clone(),
                    handle: node_handle,
                    node_kind,
                    title,
                    summary,
                    revision: 0,
                    state: NodeState::Ready,
                    attempt: 0,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: if work_role.writes_code() {
                        BTreeSet::from([agent_uuid.clone()])
                    } else {
                        BTreeSet::new()
                    },
                    deterministic_receipt: None,
                    decision_cursor: None,
                })?;
                snapshot.core.append_spawned_for_caller(
                    caller_terminal,
                    &node_uuid,
                    &format!("batch_dispatch:{admission_id}"),
                )?;
                snapshot.core.insert_agent(AgentRow {
                    agent_uuid: agent_uuid.clone(),
                    handle: String::new(),
                    display_name: format!("{} ({})", work_role.name(), &agent_uuid[..agent_uuid.len().min(8)]),
                    revision: 0,
                    state: AgentState::Ready,
                    parent_agent_uuid: fork.map(|fork| fork.source_agent_uuid.clone()),
                    worktree_uuid: None,
                    node_queue: Vec::new(),
                    inbox: Vec::new(),
                    worktree_retention_intent_key: None,
                    revocation_epoch: 0,
                    sandbox_state: EnforcementState::Disabled,
                    window_mode: AgentWindowMode::Visible,
                    terminal_address: None,
                    session: fork.map(|fork| fork.session.clone()),
                })?;
                stage_dispatch_run(
                    snapshot,
                    graphs,
                    &repo_id,
                    claims,
                    normalized_item,
                    &task,
                    &node_uuid,
                    &agent_uuid,
                    worktree_uuid.as_deref(),
                    work_role,
                    0,
                    caller_terminal,
                )?;
                binding.node_uuid = Some(node_uuid.clone());
                binding.agent_uuid = Some(agent_uuid.clone());
                binding.attempt = Some(0);
                transactions.push(AdmissionTx {
                    node_uuid,
                    expected_node_revision: 0,
                    agent_uuid,
                    expected_agent_revision: 0,
                    admission_id,
                    worktree_uuid,
                });
            }
            batch::BatchExecutionTarget::New => {
                let worktree_uuid = config
                    .worktree_uuid
                    .clone()
                    .or_else(|| binding.worktree_uuid.clone())
                    .ok_or_else(|| RpcError::invalid_params("batch item requires an existing worktree_uuid"))?;
                let work_role = WorkRole::parse(&config.role)?;
                let agent_uuid = crate::platform::random_hex();
                let node_kind = if work_role == WorkRole::Verifier {
                    crate::orchestration::core_sm::NodeKind::Verify
                } else if task.is_some() {
                    crate::orchestration::core_sm::NodeKind::Task
                } else {
                    crate::orchestration::core_sm::NodeKind::Prompt
                };
                let task_label = match &task {
                    Some(BatchTaskIdentity::OpenSpec { change, org_id }) => format!("{change}:{org_id}"),
                    Some(BatchTaskIdentity::Direct { task_key }) => task_key.clone(),
                    None => work_role.name().to_string(),
                };
                let (title, summary) = crate::orchestration::core_sm::normalize_node_metadata(
                    node_kind,
                    config.title.as_deref(),
                    None,
                    &task_label,
                    config.title.as_deref().unwrap_or(&task_label),
                )?;
                let node_uuid = crate::platform::random_hex();
                let node_handle = snapshot.core.allocate_node_handle();
                snapshot.core.insert_node(NodeRow {
                    node_uuid: node_uuid.clone(),
                    handle: node_handle,
                    node_kind,
                    title,
                    summary,
                    revision: 0,
                    state: NodeState::Ready,
                    attempt: 0,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: if work_role.writes_code() {
                        BTreeSet::from([agent_uuid.clone()])
                    } else {
                        BTreeSet::new()
                    },
                    deterministic_receipt: None,
                    decision_cursor: None,
                })?;
                snapshot.core.append_spawned_for_caller(
                    caller_terminal,
                    &node_uuid,
                    &format!("batch_dispatch:{admission_id}"),
                )?;
                snapshot.core.insert_agent(AgentRow {
                    agent_uuid: agent_uuid.clone(),
                    handle: String::new(),
                    display_name: format!("{} ({})", work_role.name(), &agent_uuid[..agent_uuid.len().min(8)]),
                    revision: 0,
                    state: AgentState::Ready,
                    parent_agent_uuid: None,
                    worktree_uuid: None,
                    node_queue: Vec::new(),
                    inbox: Vec::new(),
                    worktree_retention_intent_key: None,
                    revocation_epoch: 0,
                    sandbox_state: EnforcementState::Disabled,
                    window_mode: AgentWindowMode::Visible,
                    terminal_address: None,
                    session: None,
                })?;
                stage_dispatch_run(
                    snapshot,
                    graphs,
                    &repo_id,
                    claims,
                    normalized_item,
                    &task,
                    &node_uuid,
                    &agent_uuid,
                    Some(&worktree_uuid),
                    work_role,
                    0,
                    caller_terminal,
                )?;
                binding.node_uuid = Some(node_uuid.clone());
                binding.agent_uuid = Some(agent_uuid.clone());
                binding.worktree_uuid = Some(worktree_uuid.clone());
                binding.attempt = Some(0);
                if let Some(task) = &task {
                    let task_key = match task {
                        BatchTaskIdentity::OpenSpec { change, org_id } => {
                            TaskKey::OpenSpec(change.clone(), org_id.clone())
                        }
                        BatchTaskIdentity::Direct { task_key } => TaskKey::Direct(task_key.clone()),
                    };
                    let claim = match task {
                        BatchTaskIdentity::Direct { .. } => {
                            normalized_item.claim.clone().or_else(|| claims.get(&task_key).cloned())
                        }
                        BatchTaskIdentity::OpenSpec { .. } => None,
                    };
                    items.push(admission::BatchItem {
                        key: task_key,
                        agent_uuid: agent_uuid.clone(),
                        worktree_uuid: worktree_uuid.clone(),
                        read_only: false,
                        planner: work_role == WorkRole::Planner,
                        claim,
                    });
                }
                transactions.push(AdmissionTx {
                    node_uuid,
                    expected_node_revision: 0,
                    agent_uuid,
                    expected_agent_revision: 0,
                    admission_id,
                    worktree_uuid: Some(worktree_uuid),
                });
            }
        }
    }
    for (index, binding) in prepared.input.items.iter().enumerate() {
        let Some(node_uuid) = binding.node_uuid.as_deref() else { continue };
        let Some(normalized_item) = normalized.items.get(index) else { continue };
        let admission_id = format!("batch:{}:{index}", prepared.input.batch_id);
        if let Some(BatchTaskIdentity::OpenSpec { change, org_id }) = &normalized_item.task
            && let Some(Ok(facts)) = graphs.get(change)
            && let Some(leaf) = facts.leaves.iter().find(|leaf| leaf.id == *org_id)
        {
            for dep in &leaf.dependencies {
                let dep_org_id = facts
                    .leaves
                    .iter()
                    .find(|candidate| candidate.id == *dep || candidate.position == *dep)
                    .map(|candidate| candidate.id.as_str())
                    .unwrap_or(dep.as_str());
                let dep_key = TaskKey::OpenSpec(change.clone(), dep_org_id.to_string());
                if let Some(dep_node_uuid) = snapshot
                    .core
                    .runs()
                    .values()
                    .filter(|run| run.node_uuid != node_uuid && run.task.key() == dep_key)
                    .max_by_key(|run| (run.updated_ms, run.attempt))
                    .map(|run| run.node_uuid.clone())
                {
                    snapshot.core.append_typed_edge(
                        crate::orchestration::core_sm::RuntimeEdgeKind::DependsOn,
                        node_uuid,
                        &dep_node_uuid,
                        &format!("batch_dispatch:{admission_id}:dep:{dep_org_id}"),
                    )?;
                }
            }
        }
        let is_verify = snapshot
            .core
            .state()
            .nodes
            .get(node_uuid)
            .is_some_and(|n| n.node_kind == crate::orchestration::core_sm::NodeKind::Verify);
        let item_task_key = normalized_item.task.as_ref().map(BatchTaskIdentity::display_key);
        if is_verify
            && let Some(task_key) = item_task_key.as_deref()
            && let Some(binding) = verifier_bindings.get(task_key)
        {
            bound_verifier_tasks.insert(task_key.to_string());
            let verify_run = snapshot
                .core
                .runs()
                .values()
                .filter(|run| run.node_uuid == node_uuid && run.attempt == 0)
                .max_by_key(|run| run.attempt)
                .cloned()
                .ok_or_else(|| RpcError::internal("staged verify Node has no Run to bind"))?;
            let verifier_handle = {
                let agent = snapshot
                    .core
                    .state()
                    .agents
                    .get(&verify_run.agent_uuid)
                    .ok_or_else(|| RpcError::internal("staged verify Run has no agent row"))?;
                match super::super::handles::bound_agent_label(&reg.terminals, agent) {
                    Some(label) => label,
                    None => reg.next_semantic_terminal_label(
                        crate::terminals::CHILD_LABEL_SPACE,
                        &verify_run.agent_uuid,
                    )?,
                }
            };
            let staged = crate::orchestration::verifier_assignment::stage_for_runs(
                &snapshot.core,
                binding,
                &verify_run.run_id,
                node_uuid,
                &verify_run.agent_uuid,
                &verifier_handle,
            )?;
            let assignment = staged.into_assignment(crate::runtime::now_ms())?;
            if let Some(prior) = binding.replace_verify_run_id.as_deref() {
                snapshot.core.replace_verifier_assignment(assignment, prior, crate::runtime::now_ms())?;
            } else {
                snapshot.core.bind_verifier_assignment(assignment)?;
            }
        }
        if is_verify && let Some(task) = &normalized_item.task {
            let target_key = match task {
                BatchTaskIdentity::OpenSpec { change, org_id } => TaskKey::OpenSpec(change.clone(), org_id.clone()),
                BatchTaskIdentity::Direct { task_key } => TaskKey::Direct(task_key.clone()),
            };
            if let Some(target_node_uuid) = snapshot
                .core
                .runs()
                .values()
                .filter(|run| {
                    run.node_uuid != node_uuid
                        && run.task.key() == target_key
                        && snapshot
                            .core
                            .state()
                            .nodes
                            .get(&run.node_uuid)
                            .is_some_and(|n| n.node_kind != crate::orchestration::core_sm::NodeKind::Verify)
                })
                .max_by_key(|run| (run.updated_ms, run.attempt))
                .map(|run| run.node_uuid.clone())
            {
                snapshot.core.append_typed_edge(
                    crate::orchestration::core_sm::RuntimeEdgeKind::Verifies,
                    node_uuid,
                    &target_node_uuid,
                    &format!("batch_dispatch:{admission_id}:verifies"),
                )?;
            }
        }
    }
    if let Some(unbound) = verifier_bindings.keys().find(|key| !bound_verifier_tasks.contains(key.as_str())) {
        return Err(RpcError::invalid_params(format!(
            "verifier binding {unbound:?} does not match a staged verifier item"
        )));
    }
    Ok((items, transactions))
}

pub(super) fn validate_cmd_target(
    core: &CoreStore,
    worktree_uuid: Option<&str>,
    claim: Option<&ClaimSnapshot>,
    admission_id: &str,
) -> Result<(), RpcError> {
    let Some(worktree_uuid) = worktree_uuid else { return Ok(()) };
    let state = core.state();
    if let Some(claim) = claim
        && let Some(wt) = core.worktree(worktree_uuid)
    {
        let scopes = crate::api::orchestration::delegate::placement::scopes_from_claim(claim)?;
        if !scopes.is_empty() {
            crate::api::orchestration::delegate::placement::check_shared_claim_conflicts(
                core,
                worktree_uuid,
                wt.generation,
                admission_id,
                admission_id,
                &scopes,
                false,
                false,
            )?;
        }
    }
    if !state.nodes.is_empty() || !state.agents.is_empty() {
        let held = state.worktree_bindings.get(worktree_uuid).filter(|holder| !holder.is_empty());
        if let Some(holder) = held {
            return Err(RpcError::new(
                "precondition_unmet",
                format!("cmd target worktree {worktree_uuid} is held by agent {holder}"),
                "wait until the worktree lease is free",
            ));
        }
    }
    let conflict = state.batches.records.values().flat_map(|record| record.items.iter()).any(|item| {
        item.node_uuid.as_deref().is_some_and(|node| {
            state.nodes.get(node).is_some_and(|node| !node.state.is_terminal())
                && item.worktree_uuid.as_deref() == Some(worktree_uuid)
        })
    });
    if conflict {
        return Err(RpcError::new(
            "precondition_unmet",
            format!(
                "cmd item {admission_id} conflicts with an active batch item in worktree {worktree_uuid}{}",
                claim.map(|claim| format!(" (claim {claim:?})")).unwrap_or_default()
            ),
            "wait until active items in this worktree settle",
        ));
    }
    Ok(())
}

pub(super) fn validate_reused_worktree(
    core: &CoreStore,
    agent_uuid: &str,
    worktree_uuid: &str,
    admission_id: &str,
) -> Result<(), RpcError> {
    let state = core.state();
    let Some(bound) = state.agents.get(agent_uuid).and_then(|agent| agent.worktree_uuid.as_deref()) else {
        return Err(RpcError::new(
            "precondition_unmet",
            format!("to target agent {agent_uuid} has no bound worktree to reuse for {admission_id}"),
            "bind a worktree before targeting this agent",
        ));
    };
    if bound != worktree_uuid {
        return Err(RpcError::new(
            "precondition_unmet",
            format!("to target agent {agent_uuid} is bound to worktree {bound}, not {worktree_uuid}"),
            "omit worktree_uuid to reuse the agent's bound worktree",
        ));
    }
    if let Some(holder) = state.worktree_bindings.get(worktree_uuid)
        && !holder.is_empty()
        && holder != agent_uuid
    {
        return Err(RpcError::new(
            "precondition_unmet",
            format!("to target worktree {worktree_uuid} is held by {holder}, not {agent_uuid}"),
            "wait until the worktree is free",
        ));
    }
    if let Some(agent) = state.agents.values().find(|agent| {
        agent.worktree_uuid.as_deref() == Some(worktree_uuid)
            && agent.agent_uuid != agent_uuid
            && !agent.state.is_terminal()
    }) {
        return Err(RpcError::new(
            "precondition_unmet",
            format!("to target worktree {worktree_uuid} is bound to another active agent {}", agent.agent_uuid),
            "choose an idle target or wait for it to settle",
        ));
    }
    Ok(())
}

pub(super) async fn launch_for_item(
    core: Ctx<'_>,
    prepared: &PreparedBatch,
    item: &BatchItem,
    request: &BatchDispatchRequest,
) -> Result<
    (
        RunParams,
        RoleCarrier,
        Option<crate::orchestration::role_adapters::SessionRef>,
        super::super::role_mount::RoleFileGuard,
    ),
    RpcError,
> {
    let effective = &item.effective;
    let work_role = WorkRole::parse(&effective.role)?;
    let agent_uuid = item.agent_uuid.clone().ok_or_else(|| RpcError::internal("batch item has no agent binding"))?;
    let (workspace_path, worktree_uuid, common_dir, staged_run_id, reuses_live_terminal) = {
        let st = core.lock();
        let worktree_uuid = effective
            .worktree_uuid
            .clone()
            .or_else(|| {
                st.orchestration.core.state().agents.get(&agent_uuid).and_then(|agent| agent.worktree_uuid.clone())
            })
            .ok_or_else(|| RpcError::invalid_params("batch item requires an existing worktree_uuid"))?;
        let workspace_path = st
            .orchestration
            .workspaces
            .workspaces
            .get(&worktree_uuid)
            .map(|workspace| workspace.path.clone())
            .ok_or_else(|| RpcError::invalid_params(format!("unknown worktree {worktree_uuid}")))?;
        let common_dir = st
            .orchestration
            .workspaces
            .workspaces
            .get(&worktree_uuid)
            .map(|workspace| workspace.common_dir.clone())
            .unwrap_or_default();
        let staged_run_id = item
            .node_uuid
            .as_deref()
            .and_then(|node_uuid| {
                st.orchestration
                    .core
                    .runs()
                    .values()
                    .filter(|run| run.node_uuid == node_uuid && run.agent_uuid == agent_uuid)
                    .max_by_key(|run| run.attempt)
                    .map(|run| run.run_id.clone())
            })
            .unwrap_or_else(|| agent_uuid.clone());
        let reuses_live_terminal = matches!(item.target, batch::BatchExecutionTarget::To { .. })
            && live_bound_terminal(&st, &agent_uuid).is_some();
        (workspace_path, worktree_uuid, common_dir, staged_run_id, reuses_live_terminal)
    };
    let _ = &worktree_uuid;
    let roots = Roots::from_env(&request.checkout);
    let profile = role_config::resolve(work_role, &roots)?;
    let (title, leaf_id) = match &item.task {
        Some(BatchTaskIdentity::OpenSpec { change, org_id }) => {
            let title = prepared
                .graphs
                .get(change)
                .and_then(|result| result.as_ref().ok())
                .and_then(|facts| facts.leaves.iter().find(|leaf| leaf.id == *org_id))
                .map(|leaf| leaf.title.clone())
                .filter(|title| !title.trim().is_empty())
                .unwrap_or_else(|| org_id.clone());
            (title, org_id.clone())
        }
        Some(BatchTaskIdentity::Direct { task_key }) => (task_key.clone(), task_key.clone()),
        None => (effective.title.clone().unwrap_or_else(|| "runtime node".into()), String::new()),
    };
    let mount =
        super::super::role_mount::RoleMount::prepare(&core.paths.state, &agent_uuid, &profile, &title, &leaf_id)?;
    let guard = super::super::role_mount::RoleFileGuard::new(mount.role_file.as_deref());
    let mut env = BTreeMap::new();
    mount.insert_env(&mut env, work_role, profile.permission, &staged_run_id, &agent_uuid, &profile);
    let mut labels =
        mount.labels(work_role, profile.permission, super::super::permission_role_name(work_role), &agent_uuid);
    let window = super::super::window::Window::parse(request.window.as_deref())?;
    let caller_space = super::super::window::caller_space(core.core, request.caller_terminal.as_deref());
    if let Some(space) = super::super::window::desktop_space(
        window,
        work_role,
        request.caller_terminal.as_deref(),
        caller_space.as_deref(),
    )? {
        labels.push(crate::api::types::Label(super::super::window::SPACE_LABEL.into(), space));
    }
    super::super::seed_admission_grant(
        &core.paths.state.join(crate::orchestration::DIR),
        &agent_uuid,
        work_role,
        profile.permission,
        &profile.body,
        None,
        crate::runtime::now_ms(),
    )?;
    let parent = request.caller_terminal.clone();
    let fork =
        request.forks.values().find(|fork| fork.agent_uuid == agent_uuid).map(|fork| {
            crate::orchestration::role_adapters::ForkLaunch { source: fork.session.clone(), through: None }
        });
    let fork_agent_program = fork.is_some()
        && effective
            .program
            .as_deref()
            .and_then(|program| program.split_whitespace().next())
            .is_some_and(|first| matches!(first, "claude" | "pi" | "codex" | "opencode" | "acp"));
    let is_verifier = work_role == WorkRole::Verifier
        && item
            .task
            .as_ref()
            .map(BatchTaskIdentity::display_key)
            .is_some_and(|key| request.verifier_bindings.contains_key(&key));
    let (mut argv, mut line, prompt) =
        result_launch(effective.program.as_deref(), effective.prompt.as_deref(), fork_agent_program);
    let codex_session = if fork.is_none() && !is_verifier && !reuses_live_terminal {
        let program_argv: Vec<String> = effective
            .program
            .as_deref()
            .map(|program| program.split_whitespace().map(str::to_string).collect())
            .unwrap_or_default();
        let runtime_dir = core
            .paths
            .socket
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .map(std::path::Path::to_path_buf)
            .unwrap_or_else(|| core.paths.state.clone());
        match crate::orchestration::conversation::codex::bind_dispatch_argv(
            &program_argv,
            std::path::Path::new(&workspace_path),
            &runtime_dir,
        )? {
            Some((wrapped, session)) => {
                argv = wrapped;
                line = None;
                Some(session)
            }
            None => None,
        }
    } else {
        None
    };
    let mut run_params = RunParams {
        argv,
        line,
        prompt,
        size: None,
        display: None,
        name: Some(super::super::role_mount::terminal_name(work_role, &agent_uuid)),
        cwd: Some(workspace_path.clone()),
        on: None,
        env,
        labels,
        parent: parent.clone(),
        no_parent: parent.is_none(),
        no_notify: false,
        outlive_parent: true,
        rm: false,
        keep: true,
        wait: false,
        bg: true,
        timeout: None,
        caller: parent,
    };
    if is_verifier && !reuses_live_terminal {
        let binding = item
            .task
            .as_ref()
            .map(BatchTaskIdentity::display_key)
            .and_then(|key| request.verifier_bindings.get(&key))
            .ok_or_else(|| RpcError::internal("verifier binding lookup vanished after presence check"))?;
        let change = crate::orchestration::verifier_assignment::bound_change(&binding.task_key);
        let handle = {
            let st = core.lock();
            match st
                .orchestration
                .core
                .state()
                .agents
                .get(&agent_uuid)
                .and_then(|agent| super::super::handles::bound_agent_label(&st.reg.terminals, agent))
            {
                Some(label) => Some(label),
                None => Some(st.reg.next_semantic_terminal_label(crate::terminals::CHILD_LABEL_SPACE, &agent_uuid)?),
            }
        };
        let personal = match change.zip(handle.as_deref()) {
            Some((change, handle)) => Some(
                PathBuf::from(&workspace_path)
                    .join(crate::orchestration::session_root::personal_work_dir(Some(change), handle)?),
            ),
            None => None,
        };
        let (plan, tmpdir) = super::super::delegate::prepare_verifier_sandbox_plan(
            core.core,
            &agent_uuid,
            &agent_uuid,
            personal.as_deref(),
            &workspace_path,
            &common_dir,
            mount.role_file.as_deref(),
        )
        .await?;
        run_params.env.insert("TMPDIR".into(), tmpdir.display().to_string());
        let role = RoleCarrier {
            body: profile.body.clone(),
            skills: profile.skills.clone(),
            role_file: mount.role_file.clone(),
            sandbox_plan: Some(plan),
            fork,
        };
        return Ok((run_params, role, None, guard));
    }
    let role = RoleCarrier {
        body: profile.body.clone(),
        skills: profile.skills.clone(),
        role_file: mount.role_file.clone(),
        sandbox_plan: None,
        fork,
    };
    Ok((run_params, role, codex_session, guard))
}

pub(super) fn result_launch(
    program: Option<&str>,
    prompt: Option<&str>,
    fork_agent_program: bool,
) -> (Vec<String>, Option<String>, Option<String>) {
    let argv = if fork_agent_program {
        program.map(|program| program.split_whitespace().map(str::to_string).collect()).unwrap_or_default()
    } else {
        Vec::new()
    };
    let line = if fork_agent_program { None } else { program.map(str::to_string) };
    (argv, line, prompt.map(str::to_string))
}

pub(super) async fn start_item(
    core: Ctx<'_>,
    scope: &BatchScopeKey,
    node_uuid: &str,
    tx: DispatchStartTx,
    mut run_params: RunParams,
    role: RoleCarrier,
    codex_session: Option<crate::orchestration::role_adapters::SessionRef>,
    now_ms: u64,
) -> Result<BatchRecord, RpcError> {
    let (attempt, active_run_id, reuse_terminal) = {
        let mut st = core.lock();
        let record = st.orchestration.core.state().batches.get(scope)?.clone();
        let item = record
            .items
            .iter()
            .find(|item| item.node_uuid.as_deref() == Some(node_uuid))
            .ok_or_else(|| RpcError::invalid_params("unknown batch item"))?;
        if item.state != BatchItemState::Pending {
            return Ok(record);
        }
        if item.agent_uuid.as_deref() != Some(tx.agent_uuid.as_str()) {
            return Err(RpcError::invalid_params("dispatch transaction does not match batch binding"));
        }
        let head = st
            .orchestration
            .core
            .state()
            .agents
            .get(&tx.agent_uuid)
            .is_some_and(|agent| agent.node_queue.first().is_some_and(|entry| entry.node_uuid == tx.node_uuid));
        if !head {
            return Ok(record);
        }
        let reuse_terminal = matches!(item.target, batch::BatchExecutionTarget::To { .. })
            .then(|| live_bound_terminal(&st, &tx.agent_uuid))
            .flatten();
        if reuse_terminal.is_none()
            && matches!(item.target, batch::BatchExecutionTarget::To { .. })
            && item.effective.program.as_deref().is_none_or(|program| program.trim().is_empty())
        {
            let record = st.orchestration.core.tx_batch_launch_finish(
                scope,
                node_uuid,
                BatchItemState::Failed,
                None,
                Some(format!("to target agent {} has no live bound terminal session and no program", tx.agent_uuid)),
                now_ms,
            )?;
            st.orchestration.save_core_state()?;
            return Ok(record);
        }
        match st.orchestration.core.tx_dispatch_start(tx.clone()) {
            Ok(receipt) => {
                let run_id = st
                    .orchestration
                    .core
                    .runs()
                    .values()
                    .find(|run| run.node_uuid == node_uuid && run.attempt == receipt.attempt)
                    .map(|run| run.run_id.clone());
                (receipt.attempt, run_id, reuse_terminal)
            }
            Err(error) => {
                let record = st.orchestration.core.tx_batch_launch_finish(
                    scope,
                    node_uuid,
                    BatchItemState::Failed,
                    None,
                    Some(error.message),
                    now_ms,
                )?;
                st.orchestration.save_core_state()?;
                return Ok(record);
            }
        }
    };
    if let Some(run_id) = active_run_id {
        run_params.env.insert("TORCHO_RUN_ID".into(), run_id);
    }
    run_params.env.insert(crate::orchestration::retarget::ENV_LEASE_AGENT_ID.into(), tx.agent_uuid.clone());
    match launch_batch_item(
        core,
        BatchLaunchItem {
            scope: scope.clone(),
            node_uuid: node_uuid.to_string(),
            agent_uuid: Some(tx.agent_uuid.clone()),
            attempt,
            run_params,
            role,
            now_ms,
            ephemeral_env: BTreeMap::new(),
            codex_session,
            reuse_terminal,
        },
    )
    .await
    {
        Ok(record) => Ok(record),
        Err(error) => {
            let mut st = core.lock();
            let current = st.orchestration.core.state().batches.get(scope)?.clone();
            let state =
                current.items.iter().find(|item| item.node_uuid.as_deref() == Some(node_uuid)).map(|item| item.state);
            if matches!(state, Some(BatchItemState::Pending | BatchItemState::Unknown)) {
                let record = st.orchestration.core.tx_batch_launch_finish(
                    scope,
                    node_uuid,
                    BatchItemState::Failed,
                    Some(attempt),
                    Some(error.message),
                    now_ms,
                )?;
                st.orchestration.save_core_state()?;
                Ok(record)
            } else {
                Err(error)
            }
        }
    }
}

#[allow(dead_code)]
pub(in crate::api) async fn dispatch_batch(
    core: Ctx<'_>,
    mut request: BatchDispatchRequest,
    scope: Option<&BatchScope<'_>>,
) -> Result<CommitOutcome, RpcError> {
    if !core.startup_reconciled() {
        let detail = core.lock().orchestration.startup_error().map(|error| format!(": {error}")).unwrap_or_default();
        return Err(RpcError::new(
            admission::KIND_STARTUP,
            format!("the startup reconcile has not completed, so batch dispatch is unavailable{detail}"),
            "run `torcho doctor` to inspect startup errors, then `torcho recover barrier clear --reason <reason>`",
        ));
    }
    let mut created_forks = Vec::new();
    let result = async {
        check_static_for_gate(&request.input, &request.checkout, request.caller, request.caller_work_role)?;
        let window = super::super::window::Window::parse(request.window.as_deref())?;
        let caller_space = super::super::window::caller_space(core.core, request.caller_terminal.as_deref());
        for item in &request.input.items {
            if !matches!(item.target, batch::BatchExecutionTarget::Cmd { .. }) {
                let role_name = item
                    .overrides
                    .role
                    .as_deref()
                    .or(request.input.defaults.role.as_deref())
                    .unwrap_or(WorkRole::Executor.name());
                let work_role = WorkRole::parse(role_name)?;
                super::super::window::desktop_space(
                    window,
                    work_role,
                    request.caller_terminal.as_deref(),
                    caller_space.as_deref(),
                )?;
            }
        }
        reject_forked_verifier_bindings(&request.input, &request.verifier_bindings)?;
        if crate::orchestration::git::is_bare(&request.checkout).await? {
            return Err(RpcError::new(
                crate::orchestration::workspace::KIND_BARE,
                format!("{} is a bare repository; torcho workspaces need a working tree", request.checkout.display()),
                "register a working checkout of the repository instead: merging and editing both need files on disk"
                    .to_string(),
            ));
        }
        if request.auto_register {
            let common = crate::orchestration::git::common_dir(&request.checkout).await?;
            let repo = {
                let mut st = core.lock();
                st.orchestration.workspaces.ensure_readable()?;
                st.orchestration.register_repository_with_common_dir(&common, crate::runtime::now_ms())?
            };
            request.input.repo_id = repo.repo_id.clone();
            {
                let st = core.lock();
                st.orchestration.save_dirty();
            }
            core.flush_saved().await?;
        }
        created_forks = prepare_fork_targets(core, &mut request).await?;
        let mut prepared = prepare_from_checkout(
            request.input.clone(),
            &request.checkout,
            scope,
            request.caller,
            request.caller_work_role,
        )
        .await?;
        dispatch_prepared(core, &mut prepared, &request, scope).await
    }
    .await;
    match result {
        Ok(outcome) => Ok(outcome),
        Err(error) => {
            let committed = {
                let st = core.lock();
                st.orchestration
                    .core
                    .state()
                    .batches
                    .records
                    .values()
                    .any(|record| record.scope == request.input.scope && record.batch_id == request.input.batch_id)
            };
            if !committed {
                cleanup_fork_worktrees(core, created_forks).await;
            }
            Err(error)
        }
    }
}
