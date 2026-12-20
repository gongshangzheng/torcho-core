use super::*;
use crate::orchestration::occupancy::AuthoritativeFacts;
use crate::orchestration::provisioning::{self, ProvisionPlan, ProvisionPlanRequest};
use crate::orchestration::types::{PerTaskOutputRecord, ProvisioningReceipt, WorkspaceRecord};
use crate::orchestration::workspace::{
    CleanupOutputReceipt, CleanupOutputRequest, CreateOutcome, CreatePlan, KIND_EXISTS, KIND_OUTPUT_NOT_FOUND,
    PreflightReport, ProvisioningFailureEvidence, cleanup_per_task_output_in_table, create_worktree_git_with_checkout,
    prepare_create, rollback_worktree_git,
};

const ENV_DISCARD_SIGNING_KEY: &str = "TORCHO_DISCARD_SIGNING_KEY";

fn canonical_or_self(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

fn preview_repo_name(common: &Path, checkout: &Path) -> String {
    let from_common = if common.file_name().is_some_and(|n| n == ".git") {
        common.parent().and_then(|p| p.file_name())
    } else {
        common.file_name()
    };
    from_common
        .or_else(|| checkout.file_name())
        .map(|s| s.to_string_lossy().into_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "repo".into())
}

fn resolve_discard_signing_key(core: &Core) -> Vec<u8> {
    // Dedicated signing key overrides when deployed separately; otherwise use
    // the daemon's coordinator authority digest so single-authority sessions
    // work without exposing raw tokens, and empty fails closed in verifier.
    if let Some(raw) = std::env::var_os(ENV_DISCARD_SIGNING_KEY) {
        let text = raw.to_string_lossy();
        let trimmed = text.trim();
        if !trimmed.is_empty() {
            return trimmed.as_bytes().to_vec();
        }
    }
    core.coordinator_digest.as_deref().map(|d| d.as_bytes().to_vec()).unwrap_or_default()
}

pub(in crate::api) async fn workspace_provision_plan(
    core: Ctx<'_>,
    p: WorkspaceProvisionPlanParams,
) -> Result<ProvisionPlan, RpcError> {
    use crate::orchestration::git;

    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::WorkspacePreflight,
    )?;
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
    let common = canonical_or_self(&git::common_dir(&checkout).await?);
    let config = provisioning::load_repo_config(&checkout)?.unwrap_or_default();

    let (repo_name, sibling_worktrees, existing_per_task_claims) = {
        let st = core.lock();
        st.orchestration.workspaces.ensure_readable()?;
        st.orchestration.workspaces.ensure_receipts_readable()?;
        let existing_repo = st.orchestration.workspaces.repo_by_common_dir(&common);
        let repo_name = existing_repo
            .as_ref()
            .map(|r| r.name.clone())
            .unwrap_or_else(|| preview_repo_name(&common, &checkout));
        let siblings: Vec<PathBuf> = match &existing_repo {
            Some(repo) => st
                .orchestration
                .workspaces
                .workspaces
                .values()
                .filter(|w| w.repo_id == repo.repo_id)
                .map(|w| PathBuf::from(&w.path))
                .collect(),
            None => Vec::new(),
        };
        let claims = st.orchestration.workspaces.existing_per_task_claims();
        (repo_name, siblings, claims)
    };

    let target = crate::orchestration::workspace::workspace_path(&root, &repo_name, &p.name)?;
    let req = ProvisionPlanRequest {
        main_checkout: checkout,
        worktree_path: target,
        worktree_uuid: "preview".into(),
        generation: 1,
        partition_key: p.run_id,
        host_roots,
        config,
        checkout_mode_override: p.checkout_mode,
        write_domains: p.write_domains,
        sibling_worktrees,
        existing_per_task_claims,
        exclusive_holder: None,
    };
    provisioning::plan_provision(&req).await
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
        let repo = st.orchestration.workspaces.register_repository_with_common_dir(&common, now_ms())?;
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
                PreparedCreate::Create {
                    repo,
                    target,
                    target_text,
                    sibling_worktrees,
                    existing_per_task_claims,
                    guard,
                }
            }
        }
    };
    let (repo, target, target_text, sibling_worktrees, existing_per_task_claims, guard) = match prepared {
        PreparedCreate::Reused(record, provisioning) => {
            save(core).await?;
            return Ok(WorkspaceCreateResult { record: workspace_view(&record), reused: true, provisioning });
        }
        PreparedCreate::Create {
            repo,
            target,
            target_text,
            sibling_worktrees,
            existing_per_task_claims,
            guard,
        } => (repo, target, target_text, sibling_worktrees, existing_per_task_claims, guard),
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
                    "run `torcho workspace ls` to see it, or choose another name",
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
                    format!("run `torcho workspace ls` and work in {}, or choose another branch", held.path),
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
            st.orchestration.workspaces.workspaces.insert(workspace_id.clone(), record.clone());
            st.orchestration.workspaces.receipts.insert(workspace_id.clone(), receipt.clone());
            if let Err(e) = st.orchestration.workspaces.persist_receipts_if_configured() {
                st.orchestration.workspaces.workspaces.remove(&workspace_id);
                st.orchestration.workspaces.receipts.remove(&workspace_id);
                return Err(e);
            }
            st.orchestration.workspaces.mark_dirty();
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
    Ok(WorkspaceCreateResult {
        record: workspace_view(&outcome.record),
        reused: outcome.reused,
        provisioning: Some(receipt),
    })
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
    let (record, receipt, leases, exclude_pids) = {
        let st = core.lock();
        st.orchestration.workspaces.ensure_receipts_readable()?;
        let record = st
            .orchestration
            .workspaces
            .workspaces
            .get(&p.workspace_id)
            .cloned()
            .ok_or_else(|| not_found("workspace", &p.workspace_id))?;
        let receipt = st.orchestration.workspaces.receipt_for(&p.workspace_id).cloned();
        let leases = st.orchestration.leases.clone_for_read();
        let exclude: Vec<u32> = std::iter::once(std::process::id()).chain(st.holders.iter().map(|h| h.pid)).collect();
        (record, receipt, leases, exclude)
    };
    let authoritative = AuthoritativeFacts::default();
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        receipt.as_ref(),
        &authoritative,
        &barrier_path,
        &p.target,
        &exclude_pids,
    )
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
    let (record, receipt, leases, exclude_pids, guard) = {
        let mut st = core.lock();
        st.orchestration.workspaces.ensure_receipts_readable()?;
        if st.orchestration.workspaces.removing_workspaces.contains(&p.workspace_id) {
            return Err(RpcError::new(
                KIND_EXISTS,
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
        let receipt = st.orchestration.workspaces.receipt_for(&p.workspace_id).cloned();
        let leases = st.orchestration.leases.clone_for_read();
        let exclude: Vec<u32> = std::iter::once(std::process::id()).chain(st.holders.iter().map(|h| h.pid)).collect();
        st.orchestration.workspaces.removing_workspaces.insert(p.workspace_id.clone());
        let guard = WorkspaceReservation::new(core.core.clone(), ReservationKind::Removing, p.workspace_id.clone());
        (record, receipt, leases, exclude, guard)
    };
    let authoritative = AuthoritativeFacts::default();
    let report = PreflightReport::evaluate(
        &record,
        &leases,
        receipt.as_ref(),
        &authoritative,
        &barrier_path,
        &p.target,
        &exclude_pids,
    )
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
        if let Some(removed_receipt) = st.orchestration.workspaces.receipts.remove(&p.workspace_id) {
            for output in removed_receipt.per_task_outputs {
                let key = canonical_or_self(Path::new(&output.output_path)).to_string_lossy().into_owned();
                st.orchestration.workspaces.retained_outputs.insert(key, output);
            }
        }
        st.orchestration.workspaces.mark_dirty();
        let _ = st.orchestration.workspaces.persist_receipts_if_configured();
        guard.release(&mut st);
        removed
    };
    save(core).await?;
    Ok(workspace_view(&removed))
}

pub(in crate::api) async fn workspace_cleanup_output(
    core: Ctx<'_>,
    p: WorkspaceCleanupOutputParams,
) -> Result<CleanupOutputReceipt, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::WorkspaceRemove,
    )?;
    let host_roots = crate::config::resolve_host_provisioning_roots(&core.paths.config)?;
    let signing_key = resolve_discard_signing_key(core);
    let requested_canonical = canonical_or_self(Path::new(&p.output_path));
    let audit_dir = Some(orch_dir(core));
    let timestamp = now_ms();

    let receipt = {
        let mut st = core.lock();
        st.orchestration.workspaces.ensure_readable()?;
        st.orchestration.workspaces.ensure_receipts_readable()?;
        let target = st
            .orchestration
            .workspaces
            .retained_outputs
            .values()
            .chain(st.orchestration.workspaces.receipts.values().flat_map(|r| r.per_task_outputs.iter()))
            .find(|entry| canonical_or_self(Path::new(&entry.output_path)) == requested_canonical)
            .cloned()
            .ok_or_else(|| {
                RpcError::new(
                    KIND_OUTPUT_NOT_FOUND,
                    format!("no managed per-task output recorded at {}", p.output_path),
                    "only backend-recorded per-task outputs may be cleaned via `torcho workspace cleanup-output`",
                )
            })?;
        // Protect every read-only shared target and every unrelated logical root
        // override (never the target's own ancestor logical root, since
        // `validate_target_directory` already confines removal strictly to the
        // exact `<base>/<partition_key>` child).
        let mut shared_roots_to_protect: Vec<PathBuf> = st
            .orchestration
            .workspaces
            .receipts
            .values()
            .flat_map(|r| r.managed_links.iter())
            .filter(|link| link.mode == crate::orchestration::types::ManagedLinkMode::Shared)
            .map(|link| PathBuf::from(&link.target_path))
            .collect();
        if target.logical_root != "shared"
            && let Some(shared) = &host_roots.shared_root
        {
            shared_roots_to_protect.push(shared.clone());
        }
        for (key, path) in &host_roots.overrides {
            if key != &target.logical_root {
                shared_roots_to_protect.push(path.clone());
            }
        }
        let req = CleanupOutputRequest {
            target,
            expected_cas_version: p.expected_cas_version,
            reference_state: p.reference_state.unwrap_or_default(),
            retention_policy: p.retention_policy,
            authorization: p.authorization,
            signing_key,
            now_ms: timestamp,
            audit_dir,
            shared_roots_to_protect,
        };
        cleanup_per_task_output_in_table(&mut st.orchestration.workspaces, &req).map_err(|e| e.into_rpc_error())?
    };
    save(core).await?;
    Ok(receipt)
}
