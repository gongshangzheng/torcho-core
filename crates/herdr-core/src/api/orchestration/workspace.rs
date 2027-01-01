use super::*;
use crate::orchestration::occupancy::{AuthoritativeFacts, RetentionIntent};
use crate::orchestration::provisioning::{self, ProvisionPlanRequest};
use crate::orchestration::types::{PerTaskOutputRecord, ProvisioningReceipt, WorkspaceRecord, WorktreeHolderKey};
use crate::orchestration::workspace::{
    CreateOutcome, CreatePlan, KIND_EXISTS, PreflightReport, ProvisioningFailureEvidence,
    create_worktree_git_with_checkout, prepare_create, rollback_worktree_git,
};

/// The machine this request arrived from, when the call is not this core's own.
fn foreign_machine(core: Ctx<'_>) -> Option<String> {
    if core.peer.is_none() && !from_afar(core) {
        return None;
    }
    Some(core.peer.map_or_else(
        || "an unidentified peer line on another machine".to_string(),
        |peer| format!("machine {}", peer.remote_id()),
    ))
}

/// Refuses before any probe or side effect when the authenticated machine
/// cannot be matched to this core's workspace space.
pub(in crate::api) fn space_guard(
    core: Ctx<'_>,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
) -> Result<(), RpcError> {
    let credential_machine = {
        let st = core.lock();
        invoking_run(&st, run_capability, run_generation).and_then(|run| run.machine.clone())
    };
    crate::orchestration::workspace::check_space(foreign_machine(core).as_deref(), credential_machine.as_deref())
}

fn canonical_or_self(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

pub(super) fn authoritative_facts(
    st: &crate::runtime::State,
    workspace_id: &str,
    generation: u64,
) -> AuthoritativeFacts {
    let core = st.orchestration.core.state();
    let mut agent_bindings = Vec::new();
    let mut seen_bindings = std::collections::BTreeSet::new();
    let mut push_binding = |agent_uuid: &str| {
        let holder = WorktreeHolderKey {
            agent_uuid: agent_uuid.to_string(),
            worktree_uuid: workspace_id.to_string(),
            generation,
        };
        if seen_bindings.insert(holder.clone()) {
            agent_bindings.push(holder);
        }
    };
    for agent in core.agents.values() {
        let bound = agent.worktree_uuid.as_deref() == Some(workspace_id) && !agent.state.is_terminal();
        let leased = core.worktree_bindings.get(workspace_id).is_some_and(|holder| holder == &agent.agent_uuid);
        if bound || leased {
            push_binding(&agent.agent_uuid);
        }
    }
    if let Some(holder) = core.worktree_bindings.get(workspace_id) {
        push_binding(holder);
    }
    let mut retention_intents = Vec::new();
    let mut seen_intents = std::collections::BTreeSet::new();
    for agent in core.agents.values() {
        if agent.worktree_retention_intent_key.as_ref().is_some_and(|(_, worktree)| worktree == workspace_id) {
            let intent =
                RetentionIntent { agent_uuid: agent.agent_uuid.clone(), worktree_uuid: workspace_id.to_string() };
            if seen_intents.insert(intent.clone()) {
                retention_intents.push(intent);
            }
        }
    }
    for intent in core.outbox.values() {
        if let crate::orchestration::core_store::OutboxIntentKind::WorktreeRetain { agent_uuid, worktree_uuid } =
            &intent.kind
            && worktree_uuid == workspace_id
        {
            let retention = RetentionIntent { agent_uuid: agent_uuid.clone(), worktree_uuid: worktree_uuid.clone() };
            if seen_intents.insert(retention.clone()) {
                retention_intents.push(retention);
            }
        }
    }
    AuthoritativeFacts {
        agent_bindings,
        git_lock_holders: Vec::new(),
        retention_intents,
        unreadable: st.orchestration.core_error().map(|error| error.message.clone()),
    }
}

pub(in crate::api) async fn workspace_create(
    core: Ctx<'_>,
    p: WorkspaceCreateParams,
) -> Result<WorkspaceCreateResult, RpcError> {
    use crate::orchestration::git;

    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::WorkspaceCreate,
    )?;
    space_guard(core, p.run_capability.as_deref(), p.run_generation)?;
    let configured_root = crate::config::resolve_worktree_root(&core.paths.config)?;
    let root = match &p.root {
        Some(root) => crate::orchestration::workspace::validate_root_containment(&configured_root, Path::new(root))?,
        None => crate::orchestration::workspace::canonicalize_with_ancestor(&configured_root)?,
    };
    let host_roots = crate::config::resolve_host_provisioning_roots(&core.paths.config)?;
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
    let repo_config = provisioning::load_repo_config(&checkout)?.unwrap_or_default();
    let checkout_plan = provisioning::plan_checkout(&repo_config.checkout, p.checkout_mode, &p.write_domains)?;

    enum PreparedCreate {
        Reused(WorkspaceRecord, Option<ProvisioningReceipt>),
        Create {
            repo: crate::orchestration::types::RepoRecord,
            target: PathBuf,
            target_text: String,
            sibling_worktrees: Vec<PathBuf>,
            existing_per_task_claims: Vec<PerTaskOutputRecord>,
            guard: WorkspaceReservation,
        },
    }

    let prepared = {
        let mut st = core.lock();
        st.orchestration.workspaces.ensure_receipts_readable()?;
        let repo = st.orchestration.register_repository_with_common_dir(&common, now_ms())?;
        match prepare_create(&st.orchestration.workspaces, &root, &repo, &p.name, &p.branch, &p.base)? {
            CreatePlan::Reused(record) => {
                let receipt = st.orchestration.workspaces.receipt_for(&record.workspace_id).cloned();
                PreparedCreate::Reused(record, receipt)
            }
            CreatePlan::Create { target, target_text } => {
                let sibling_worktrees: Vec<PathBuf> = st
                    .orchestration
                    .workspaces
                    .workspaces
                    .values()
                    .filter(|w| w.repo_id == repo.repo_id)
                    .map(|w| PathBuf::from(&w.path))
                    .collect();
                let existing_per_task_claims = st.orchestration.workspaces.existing_per_task_claims();
                st.orchestration.workspaces.creating_workspaces.insert(target_text.clone());
                let guard =
                    WorkspaceReservation::new(core.core.clone(), ReservationKind::Creating, target_text.clone());
                PreparedCreate::Create { repo, target, target_text, sibling_worktrees, existing_per_task_claims, guard }
            }
        }
    };
    let (repo, target, target_text, sibling_worktrees, existing_per_task_claims, guard) = match prepared {
        PreparedCreate::Reused(record, provisioning) => {
            save(core).await?;
            let st = core.lock();
            if let Some(err) = st.orchestration.core_error() {
                return Err(err.clone());
            }
            let handle = st
                .orchestration
                .core
                .worktree_handle(&record.workspace_id)
                .ok_or_else(|| not_found("worktree handle", &record.workspace_id))?;
            return Ok(WorkspaceCreateResult {
                record: workspace_view(&record, handle),
                reused: true,
                provisioning,
            });
        }
        PreparedCreate::Create { repo, target, target_text, sibling_worktrees, existing_per_task_claims, guard } => {
            (repo, target, target_text, sibling_worktrees, existing_per_task_claims, guard)
        }
    };

    let (created_common, created_branch) =
        create_worktree_git_with_checkout(&checkout, &target, &p.branch, &p.base, &checkout_plan).await?;

    let workspace_id = {
        let mut bytes = [0u8; 12];
        crate::platform::random_bytes(&mut bytes);
        bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
    };
    let generation = 1u64;
    let plan_req = ProvisionPlanRequest {
        main_checkout: checkout.clone(),
        worktree_path: target.clone(),
        worktree_uuid: workspace_id.clone(),
        generation,
        partition_key: p.run_id.clone(),
        host_roots,
        config: repo_config,
        checkout_mode_override: p.checkout_mode,
        write_domains: p.write_domains.clone(),
        sibling_worktrees,
        existing_per_task_claims,
        exclusive_holder: None,
    };

    let created_ms = now_ms();
    let provision_result = match provisioning::plan_provision(&plan_req).await {
        Ok(plan) => provisioning::apply_provision(&plan, created_ms),
        Err(e) => Err(e),
    };
    let receipt = match provision_result {
        Ok(receipt) => receipt,
        Err(err) => {
            let removed_ok = git::worktree_remove(&checkout, &target).await.is_ok();
            if removed_ok && created_branch && git::branch_exists(&checkout, &p.branch).await {
                let _ = git::branch_delete(&checkout, &p.branch).await;
            }
            {
                let mut st = core.lock();
                st.orchestration.workspaces.failure_evidence.insert(
                    workspace_id.clone(),
                    ProvisioningFailureEvidence {
                        worktree_uuid: workspace_id,
                        generation,
                        workspace_path: target_text,
                        branch: p.branch,
                        error_kind: err.kind.clone(),
                        error_message: err.message.clone(),
                        rolled_back: removed_ok,
                        failed_ms: created_ms,
                    },
                );
                let _ = st.orchestration.workspaces.persist_receipts_if_configured();
                guard.release(&mut st);
            }
            return Err(err);
        }
    };

    let committed: Result<CreateOutcome, RpcError> = {
        let mut st = core.lock();
        let res = (|| {
            st.orchestration.workspaces.ensure_readable()?;
            st.orchestration.workspaces.ensure_receipts_readable()?;
            if let Some(existing) = st.orchestration.workspaces.workspaces.values().find(|w| w.path == target_text) {
                return Err(RpcError::new(
                    KIND_EXISTS,
                    format!(
                        "path {target_text} is already workspace {} on branch {}",
                        existing.workspace_id, existing.branch
                    ),
                    "run `torcho worktree list` to see it, or choose another name",
                ));
            }
            if let Some(held) = st
                .orchestration
                .workspaces
                .workspaces
                .values()
                .find(|w| w.repo_id == repo.repo_id && w.branch == p.branch)
            {
                return Err(RpcError::new(
                    crate::orchestration::workspace::KIND_BRANCH_HELD,
                    format!("branch {} is already held by workspace {} at {}", p.branch, held.workspace_id, held.path),
                    format!("run `torcho worktree list` and work in {}, or choose another branch", held.path),
                ));
            }
            let record = WorkspaceRecord {
                workspace_id: workspace_id.clone(),
                generation,
                repo_id: repo.repo_id.clone(),
                path: target_text.clone(),
                branch: p.branch.clone(),
                created_ms,
                common_dir: canonical_or_self(&created_common).to_string_lossy().into_owned(),
                name: p.name.clone(),
            };
            st.orchestration.insert_workspace(record.clone())?;
            st.orchestration.workspaces.receipts.insert(workspace_id.clone(), receipt.clone());
            if let Err(e) = st.orchestration.workspaces.persist_receipts_if_configured() {
                let _ = st.orchestration.remove_workspace(&workspace_id);
                st.orchestration.workspaces.receipts.remove(&workspace_id);
                return Err(e);
            }
            Ok(CreateOutcome { record, reused: false })
        })();
        guard.release(&mut st);
        res
    };
    let outcome = match committed {
        Ok(outcome) => outcome,
        Err(e) => {
            rollback_worktree_git(&checkout, &target).await;
            if created_branch && git::branch_exists(&checkout, &p.branch).await {
                let _ = git::branch_delete(&checkout, &p.branch).await;
            }
            return Err(e);
        }
    };
    save(core).await?;
    let record = {
        let st = core.lock();
        if let Some(err) = st.orchestration.core_error() {
            return Err(err.clone());
        }
        let handle = st
            .orchestration
            .core
            .worktree_handle(&outcome.record.workspace_id)
            .ok_or_else(|| not_found("worktree handle", &outcome.record.workspace_id))?;
        workspace_view(&outcome.record, handle)
    };
    Ok(WorkspaceCreateResult {
        record,
        reused: outcome.reused,
        provisioning: Some(receipt),
    })
}

pub(in crate::api) async fn workspace_list(
    core: Ctx<'_>,
    p: WorkspaceListParams,
) -> Result<WorkspaceListResult, RpcError> {
    let caller_agent = workspace_caller_agent(
        core.core,
        p.caller.as_deref(),
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
    )?;
    let st = core.lock();
    if let Some(err) = st.orchestration.core_error() {
        return Err(err.clone());
    }
    let core_store = &st.orchestration.core;
    let selected = p
        .worktree
        .as_deref()
        .map(|raw| core_store.resolve_worktree_handle(raw, |id| worktree_visible(&st, id, caller_agent.as_deref())))
        .transpose()?;
    let path_prefix = p.path.as_deref().map(|path| canonical_or_self(Path::new(path)));
    Ok(WorkspaceListResult {
        workspaces: core_store
            .worktrees()
            .values()
            .filter(|worktree| selected.as_deref().is_none_or(|id| id == worktree.worktree_uuid))
            .filter(|worktree| worktree_visible(&st, &worktree.worktree_uuid, caller_agent.as_deref()))
            .filter(|worktree| {
                path_prefix
                    .as_deref()
                    .is_none_or(|prefix| canonical_or_self(Path::new(&worktree.path)).starts_with(prefix))
            })
            .map(|worktree| worktree_view(&st, worktree))
            .collect::<Result<_, _>>()?,
        repos: core_store
            .repos()
            .values()
            .filter(|repo| {
                caller_agent.is_none()
                    || core_store.worktrees().values().any(|worktree| {
                        worktree.repo_id == repo.repo_id
                            && worktree_visible(&st, &worktree.worktree_uuid, caller_agent.as_deref())
                    })
            })
            .map(|r| RepoView {
                repo_id: r.repo_id.clone(),
                name: r.name.clone(),
                common_dir: r.common_dir.clone(),
                registered_ms: r.registered_ms,
            })
            .collect(),
    })
}

fn worktree_visible(st: &crate::runtime::State, worktree_uuid: &str, caller_agent: Option<&str>) -> bool {
    let Some(caller_agent) = caller_agent else { return true };
    let state = st.orchestration.core.state();
    state.runs.values().any(|run| {
        run.workspace_id.as_deref() == Some(worktree_uuid)
            && (run.agent_uuid == caller_agent
                || state
                    .agents
                    .get(&run.agent_uuid)
                    .is_some_and(|agent| agent.parent_agent_uuid.as_deref() == Some(caller_agent)))
    }) || state.agents.values().any(|agent| {
        agent.worktree_uuid.as_deref() == Some(worktree_uuid)
            && (agent.agent_uuid == caller_agent || agent.parent_agent_uuid.as_deref() == Some(caller_agent))
    }) || state.worktree_bindings.get(worktree_uuid).is_some_and(|holder| holder == caller_agent)
}

fn workspace_caller_agent(
    core: &Core,
    caller: Option<&str>,
    coordinator_token: Option<&str>,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
) -> Result<Option<String>, RpcError> {
    if caller.is_none() && coordinator_token.is_none() && run_capability.is_none() && run_generation.is_none() {
        return Ok(None);
    }
    let auth = super::read_caller_auth(core, caller, coordinator_token, run_capability, run_generation)?;
    if auth.coordinator_authorized {
        super::require_coordinator_active(core, coordinator_token)?;
        return Ok(None);
    }
    auth.bound_run
        .map(|(agent_uuid, _)| agent_uuid)
        .map(Some)
        .ok_or_else(|| {
            RpcError::new(
                "role_denied",
                "workspace.list requires coordinator credentials or a bound run capability",
                "run from an agent session with its lease token or pass coordinator credentials",
            )
        })
}

fn worktree_view(
    st: &crate::runtime::State,
    worktree: &crate::orchestration::core_store::WorktreeRecord,
) -> Result<WorkspaceView, RpcError> {
    Ok(WorkspaceView {
        workspace_id: worktree.worktree_uuid.clone(),
        handle: st
            .orchestration
            .core
            .worktree_handle(&worktree.worktree_uuid)
            .ok_or_else(|| not_found("worktree handle", &worktree.worktree_uuid))?
            .to_string(),
        generation: worktree.generation,
        repo_id: worktree.repo_id.clone(),
        path: worktree.path.clone(),
        branch: worktree.branch.clone(),
        created_ms: worktree.created_ms,
        common_dir: worktree.common_dir.clone(),
        name: worktree.name.clone(),
    })
}

pub(in crate::api) fn resolve_worktree_ids(
    core: &Core,
    raw: &[String],
    caller: Option<&str>,
    coordinator_token: Option<&str>,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
) -> Result<Vec<String>, RpcError> {
    let caller_agent =
        workspace_caller_agent(core, caller, coordinator_token, run_capability, run_generation)?;
    let st = core.lock();
    let mut resolved = Vec::with_capacity(raw.len());
    let mut missing = Vec::new();
    for item in raw {
        match st
            .orchestration
            .core
            .resolve_worktree_handle(item, |id| worktree_visible(&st, id, caller_agent.as_deref()))
        {
            Ok(id) => resolved.push(id),
            Err(error) if error.kind == "not_found" => missing.push(item.as_str()),
            Err(error) => return Err(error),
        }
    }
    if missing.len() == 1 {
        return Err(not_found("worktree", missing[0]));
    }
    if !missing.is_empty() {
        return Err(RpcError::new("not_found", format!("unknown IDs: {missing:?}"), "check all requested IDs"));
    }
    Ok(resolved)
}

fn resolve_workspace_record(
    core: &Core,
    raw: &str,
    caller: Option<&str>,
    coordinator_token: Option<&str>,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
) -> Result<(WorkspaceRecord, String), RpcError> {
    let raw_string = raw.to_string();
    let raw = [raw_string];
    let id = resolve_worktree_ids(core, &raw, caller, coordinator_token, run_capability, run_generation)?
        .into_iter()
        .next()
        .ok_or_else(|| not_found("worktree", &raw[0]))?;
    let st = core.lock();
    let record = st
        .orchestration
        .workspaces
        .workspaces
        .get(&id)
        .cloned()
        .ok_or_else(|| not_found("workspace", &id))?;
    let handle = st
        .orchestration
        .core
        .worktree_handle(&id)
        .ok_or_else(|| not_found("worktree handle", &id))?
        .to_string();
    Ok((record, handle))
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
    space_guard(core, p.run_capability.as_deref(), p.run_generation)?;
    let (record, handle) = resolve_workspace_record(
        core.core,
        &p.workspace_id,
        p.caller.as_deref(),
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
    )?;
    let workspace_id = record.workspace_id;
    let barrier_path = barrier(core).path().to_path_buf();
    let (record, receipt, exclude_pids, authoritative) = {
        let st = core.lock();
        st.orchestration.workspaces.ensure_readable()?;
        st.orchestration.workspaces.ensure_receipts_readable()?;
        let record = st
            .orchestration
            .workspaces
            .workspaces
            .get(&workspace_id)
            .cloned()
            .ok_or_else(|| not_found("workspace", &workspace_id))?;
        let receipt = st.orchestration.workspaces.receipt_for(&workspace_id).cloned();
        let exclude: Vec<u32> = std::iter::once(std::process::id()).chain(st.holders.iter().map(|h| h.pid)).collect();
        let authoritative = authoritative_facts(&st, &record.workspace_id, record.generation);
        (record, receipt, exclude, authoritative)
    };
    let report =
        PreflightReport::evaluate(&record, receipt.as_ref(), &authoritative, &barrier_path, &p.target, &exclude_pids)
            .await?;
    Ok(PreflightResult {
        workspace_id: report.workspace_id,
        handle,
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
        preserved: report.preserved,
        advisory_diagnostics: report.advisory_diagnostics,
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
    let (record, locks, handle) = {
        let (record, handle) = resolve_workspace_record(
            core.core,
            &p.workspace_id,
            p.caller.as_deref(),
            p.coordinator_token.as_deref(),
            p.run_capability.as_deref(),
            p.run_generation,
        )?;
        let st = core.lock();
        (record, st.orchestration.merge_locks.clone(), handle)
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
            st.orchestration.bump_workspace_generation(workspace_id)
        },
    )
    .await?;
    save(core).await?;
    Ok(MergeResult {
        workspace_id: outcome.workspace_id,
        handle,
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
    space_guard(core, p.run_capability.as_deref(), p.run_generation)?;
    let (record, handle) = resolve_workspace_record(
        core.core,
        &p.workspace_id,
        p.caller.as_deref(),
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
    )?;
    let workspace_id = record.workspace_id;
    let barrier_path = barrier(core).path().to_path_buf();
    let (record, receipt, exclude_pids, authoritative, guard) = {
        let mut st = core.lock();
        st.orchestration.workspaces.ensure_readable()?;
        st.orchestration.workspaces.ensure_receipts_readable()?;
        if st.orchestration.workspaces.removing_workspaces.contains(&workspace_id) {
            return Err(RpcError::new(
                KIND_EXISTS,
                format!("workspace {workspace_id} removal is already in progress"),
                "wait for the in-flight removal to finish",
            ));
        }
        let record = st
            .orchestration
            .workspaces
            .workspaces
            .get(&workspace_id)
            .cloned()
            .ok_or_else(|| not_found("workspace", &workspace_id))?;
        let receipt = st.orchestration.workspaces.receipt_for(&workspace_id).cloned();
        let exclude: Vec<u32> = std::iter::once(std::process::id()).chain(st.holders.iter().map(|h| h.pid)).collect();
        let authoritative = authoritative_facts(&st, &record.workspace_id, record.generation);
        st.orchestration.workspaces.removing_workspaces.insert(workspace_id.clone());
        let guard = WorkspaceReservation::new(core.core.clone(), ReservationKind::Removing, workspace_id.clone());
        (record, receipt, exclude, authoritative, guard)
    };
    let report =
        PreflightReport::evaluate(&record, receipt.as_ref(), &authoritative, &barrier_path, &p.target, &exclude_pids)
            .await?;
    if let Some(refusal) = report.refusal() {
        return Err(refusal);
    }
    crate::orchestration::workspace::remove_worktree_git(&record).await?;
    let removed = {
        let mut st = core.lock();
        let removed =
            st.orchestration.remove_workspace(&workspace_id).ok_or_else(|| not_found("workspace", &workspace_id))?;
        if let Some(removed_receipt) = st.orchestration.workspaces.receipts.remove(&workspace_id) {
            for output in removed_receipt.per_task_outputs {
                let key = canonical_or_self(Path::new(&output.output_path)).to_string_lossy().into_owned();
                st.orchestration.workspaces.retained_outputs.insert(key, output);
            }
        }
        let _ = st.orchestration.workspaces.persist_receipts_if_configured();
        guard.release(&mut st);
        removed
    };
    save(core).await?;
    Ok(workspace_view(&removed, &handle))
}
