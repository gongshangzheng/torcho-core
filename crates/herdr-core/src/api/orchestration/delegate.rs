use super::window;
use super::*;
use crate::orchestration::roles::{
    DelegationVerdict, KIND_ROLE_DENIED, WorkRole, delegation_denied_refusal, delegation_permission_refusal,
    delegation_verdict,
};
mod modes;
mod retarget;

use modes::{DelegateMode, ParsedMode, parse_mode, resolve_direct_chain, resolve_leaf, resolve_openspec_chain};

/// Loads the `[experimental].reuse_idle_agent_by_write_scope` switch from the
/// torcho config beside the coordinator token; a missing file keeps it off.
pub(super) fn reuse_idle_switch_from_config(config_path: Option<&Path>) -> Result<bool, RpcError> {
    let Some(path) = config_path else { return Ok(false) };
    Ok(crate::orchestration::config::load_torcho_config(path)?.experimental.reuse_idle_agent_by_write_scope)
}

pub(super) fn load_reuse_idle_switch(core: &Core) -> Result<bool, RpcError> {
    let path = core
        .paths
        .coordinator_token_path
        .parent()
        .map(|dir| dir.join(crate::orchestration::config::CONFIG_FILE_NAME));
    reuse_idle_switch_from_config(path.as_deref())
}

pub(super) fn apply_reuse_idle_switch(facts: &mut crate::orchestration::admission::Facts, enabled: bool) {
    facts.reuse_idle_agent_by_write_scope = enabled;
}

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
    let authority = load_authority_store(&orch_dir(core))?;
    let reuse_switch = load_reuse_idle_switch(core)?;
    let (facts, live_terminals) = {
        let st = core.lock();
        let mut facts = crate::orchestration::admission::Facts::gather(
            &st,
            core.startup_reconciled(),
            now,
            BTreeMap::new(),
            &authority,
        );
        apply_reuse_idle_switch(&mut facts, reuse_switch);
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
            &[],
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
            agent_scopes: BTreeMap::new(),
        }
    });
    Ok((target, plan.runs))
}

async fn park_step(core: &Core, run_id: &str, attempt: u32, step: &str, err: &RpcError) {
    {
        let mut st = core.lock();
        let observed = crate::orchestration::run::transition::Observed::cancel(
            now_ms(),
            crate::orchestration::run::Outcome::Aborted,
            format!("{step}: {}", err.message),
        );
        let _ = crate::orchestration::run::transition::apply(
            &mut st.orchestration.runs,
            run_id,
            attempt,
            crate::orchestration::core_sm::NodeEvent::Cancel,
            &observed,
        );
        if let Some(node_uuid) = st.orchestration.runs.get(run_id, attempt).map(|record| record.node_uuid.clone())
            && let Some(node) = st.orchestration.core.state_mut().nodes.get_mut(&node_uuid)
        {
            let _ = crate::orchestration::core_sm::apply_node_event(
                node,
                crate::orchestration::core_sm::NodeEvent::Cancel,
                &crate::orchestration::core_sm::NodeTransitionContext::default(),
            );
        }
        st.orchestration.runs.mark_dirty();
    }
    let _ = save(core).await;
}

fn parse_sandbox_mode(raw: Option<&str>) -> Result<crate::orchestration::sandbox::SandboxMode, RpcError> {
    use crate::orchestration::sandbox::{SandboxMode, sandbox_policy_invalid};
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        None | Some("disabled") => Ok(SandboxMode::Disabled),
        Some("readonly") | Some("read-only") | Some("read_only") => Ok(SandboxMode::ReadOnly),
        Some("workspace-write-offline") | Some("workspace_write_offline") => Ok(SandboxMode::WorkspaceWriteOffline),
        Some(other) => Err(sandbox_policy_invalid(format!(
            "unknown sandbox mode {other:?}; expected disabled, readonly, or workspace-write-offline"
        ))),
    }
}

struct SandboxTmpdirGuard {
    path: Option<PathBuf>,
}

impl SandboxTmpdirGuard {
    fn new(path: Option<PathBuf>) -> Self {
        SandboxTmpdirGuard { path }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for SandboxTmpdirGuard {
    fn drop(&mut self) {
        if let Some(path) = &self.path {
            let _ = std::fs::remove_dir_all(path);
        }
    }
}

fn record_sandbox_state(
    core: &Core,
    run_id: &str,
    _attempt: u32,
    state: crate::orchestration::sandbox::EnforcementState,
) {
    let mut st = core.lock();
    if let Some(rev) = st.orchestration.core.state().agents.get(run_id).map(|a| a.revision) {
        let _ = st.orchestration.core.update_agent_sandbox_state(run_id, rev, state);
        st.orchestration.runs.mark_dirty();
        let _ = st.orchestration.save_core_state();
    }
}

pub(in crate::api) struct ForkContext {
    pub source_agent_uuid: String,
    pub session: crate::orchestration::role_adapters::SessionRef,
    pub launch: crate::orchestration::role_adapters::ForkLaunch,
    pub checkout: PathBuf,
    pub head: String,
}

fn fork_unsupported(raw: &str, why: &str) -> RpcError {
    RpcError::new(
        "fork_unsupported",
        format!("cannot fork from {raw}: {why}"),
        "fork from an Active or Idle agent whose kind supports fork and that carries a recorded session",
    )
}

pub(in crate::api) async fn resolve_fork(
    core: &Core,
    raw: Option<&str>,
    through: Option<&str>,
    checkout: &Path,
) -> Result<Option<ForkContext>, RpcError> {
    let Some(raw) = raw else { return Ok(None) };
    let (source_agent_uuid, session, worktree_uuid) = {
        let st = core.lock();
        let source_agent_uuid = super::handles::resolve_agent(&st.orchestration.core, raw)?;
        let source = st
            .orchestration
            .core
            .state()
            .agents
            .get(&source_agent_uuid)
            .cloned()
            .ok_or_else(|| RpcError::new("not_found", format!("agent {raw} not found"), "check the agent handle or UUID"))?;
        if !matches!(
            source.state,
            crate::orchestration::core_sm::AgentState::Active | crate::orchestration::core_sm::AgentState::Idle
        ) {
            return Err(fork_unsupported(raw, "the source agent is not Active or Idle"));
        }
        let Some(session) = source.session.clone() else {
            return Err(fork_unsupported(raw, "the source agent has no recorded session"));
        };
        (source_agent_uuid, session, source.worktree_uuid.clone())
    };
    let launch = crate::orchestration::role_adapters::ForkLaunch {
        source: session.clone(),
        through: through.map(str::to_string),
    };
    crate::orchestration::role_adapters::fork_args(&session.agent, &launch)?;
    let source_checkout = worktree_uuid
        .as_deref()
        .and_then(|worktree| {
            let st = core.lock();
            st.orchestration.workspaces.workspaces.get(worktree).map(|workspace| PathBuf::from(&workspace.path))
        })
        .unwrap_or_else(|| checkout.to_path_buf());
    let head = tokio::process::Command::new("git")
        .args(["-C", &source_checkout.display().to_string(), "rev-parse", "HEAD"])
        .output()
        .await
        .ok()
        .filter(|out| out.status.success())
        .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_string())
        .filter(|head| !head.is_empty())
        .ok_or_else(|| fork_unsupported(raw, "the source worktree has no readable HEAD"))?;
    Ok(Some(ForkContext { source_agent_uuid, session, launch, checkout: source_checkout, head }))
}

fn fork_worktree_prefix(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/").trim_end_matches('/').to_string()
}

/// Expands a forked child grant from the source agent's active grants: the
/// only `code:write` allow is narrowed to the new worktree path prefix, and
/// delegation keys can only tighten (never inherit recursive grant authority).
/// Returns `Ok(None)` when the source holds no active grants.
pub(super) fn derive_fork_grant(
    authority: &crate::orchestration::authority::AuthorityStore,
    source_agent_uuid: &str,
    child_agent_uuid: &str,
    worktree_path: &Path,
    now_ms: u64,
) -> Result<Option<crate::orchestration::authority::PermissionGrant>, RpcError> {
    use crate::orchestration::authority::{
        Principal, scope_covers,
    };
    let principal = Principal::Agent(source_agent_uuid.to_string());
    let snapshot = authority.snapshot_for(&principal, now_ms);
    let grants: Vec<&crate::orchestration::authority::PermissionGrant> = snapshot
        .active_grant_ids
        .iter()
        .filter_map(|id| authority.grant(id))
        .collect();
    if grants.is_empty() {
        return Ok(None);
    }
    let prefix = fork_worktree_prefix(worktree_path);
    let parent = grants
        .iter()
        .copied()
        .find(|grant| {
            grant.rules.iter().any(|rule| {
                rule.action == crate::orchestration::authority::ACTION_CODE_WRITE
                    && rule.tier == crate::orchestration::authority::PermissionTier::Allow
                    && scope_covers(&rule.scope, &prefix)
            })
        })
        .unwrap_or(grants[0]);
    let child = crate::orchestration::authority::PermissionGrant {
        grant_id: format!("fork:{}:{}", child_agent_uuid, parent.grant_id),
        parent_grant_id: Some(parent.grant_id.clone()),
        issuer: parent.grantee.clone(),
        grantee: Principal::Agent(child_agent_uuid.to_string()),
        domain: parent.domain,
        rules: fork_child_rules(parent, &prefix),
        expires_at_ms: parent.expires_at_ms,
        budget_limit: parent.budget_limit,
        revocation_epoch: parent.revocation_epoch,
        one_time: false,
        consumed: false,
        status: crate::orchestration::authority::GrantStatus::Active,
        bound_params_digest: None,
        preset: None,
        source: Some(format!("fork:{}", parent.grant_id)),
        content_digest: None,
    };
    crate::orchestration::authority::validate_attenuation(parent, &child, now_ms)?;
    Ok(Some(child))
}

fn fork_child_rules(
    parent: &crate::orchestration::authority::PermissionGrant,
    prefix: &str,
) -> Vec<crate::orchestration::authority::PermissionRule> {
    use crate::orchestration::authority::{ACTION_CODE_WRITE, PermissionRule, PermissionTier};
    use crate::orchestration::role_config::templates::{ACTION_CAN_DELEGATE, ACTION_CAN_GRANT_DELEGATION};
    let parent_can_grant = parent.rules.iter().any(|rule| {
        rule.action == ACTION_CAN_GRANT_DELEGATION && rule.tier == PermissionTier::Allow
    });
    let mut narrowed_write = false;
    let mut rules = Vec::new();
    for rule in &parent.rules {
        if rule.action == ACTION_CODE_WRITE {
            if rule.tier == PermissionTier::Allow {
                if !narrowed_write {
                    rules.push(PermissionRule::new(ACTION_CODE_WRITE, prefix, PermissionTier::Allow));
                    narrowed_write = true;
                }
            } else {
                rules.push(rule.clone());
            }
        } else if rule.action == ACTION_CAN_GRANT_DELEGATION {
            rules.push(PermissionRule::new(rule.action.clone(), rule.scope.clone(), PermissionTier::Deny));
        } else if rule.action == ACTION_CAN_DELEGATE {
            let tier = if parent_can_grant { rule.tier } else { PermissionTier::Deny };
            rules.push(PermissionRule::new(rule.action.clone(), rule.scope.clone(), tier));
        } else {
            rules.push(rule.clone());
        }
    }
    rules
}

pub(in crate::api) fn persist_fork_grant(
    dir: &Path,
    source_agent_uuid: &str,
    grant: &crate::orchestration::authority::PermissionGrant,
    now_ms: u64,
) -> Result<(), RpcError> {
    let mut file = crate::orchestration::persistence::load_authority(dir)?;
    if file.grants.contains_key(&grant.grant_id) {
        return Ok(());
    }
    let mut store = load_authority_store(dir)?;
    store.issue_derived_grant(grant.clone(), now_ms)?;
    file.grants.insert(grant.grant_id.clone(), grant.clone());
    save_authority_file(dir, file)?;
    append_authority_audit(
        dir,
        &crate::orchestration::audit::AuthorityAuditEvent::GrantIssued {
            grant_id: grant.grant_id.clone(),
            parent_grant_id: grant.parent_grant_id.clone(),
            issuer: grant.issuer.clone(),
            grantee: grant.grantee.clone(),
            domain: grant.domain,
            preset: grant.preset.clone(),
            source: Some(format!("fork:{source_agent_uuid}")),
            content_digest: grant.content_digest.clone(),
            one_time: false,
            ms: now_ms,
        },
    )
}

async fn resolve_git_dir(workspace_path: &Path) -> Result<PathBuf, RpcError> {
    let output = tokio::process::Command::new("git")
        .args(["-C", &workspace_path.display().to_string(), "rev-parse", "--git-dir"])
        .output()
        .await
        .map_err(|e| crate::orchestration::sandbox::sandbox_policy_invalid(format!("cannot run git rev-parse: {e}")))?;
    if !output.status.success() {
        return Err(crate::orchestration::sandbox::sandbox_policy_invalid(format!(
            "git rev-parse --git-dir failed in {}",
            workspace_path.display()
        )));
    }
    let raw = String::from_utf8_lossy(&output.stdout).trim().to_string();
    let path = PathBuf::from(raw);
    Ok(if path.is_absolute() { path } else { workspace_path.join(path) })
}

async fn prepare_sandbox_plan(
    core: &Core,
    run_id: &str,
    caller: Option<&str>,
    workspace_path: &str,
    common_dir: &str,
    role_file: Option<&Path>,
    options: &crate::orchestration::sandbox::SandboxOptions,
) -> Result<(crate::orchestration::sandbox::SandboxPlan, PathBuf), RpcError> {
    use crate::orchestration::authority::{AuthorityStore, Principal};
    use crate::orchestration::sandbox::{SandboxPlan, SandboxRuntimePaths, sandbox_policy_invalid};
    use crate::orchestration::types::ReadOnlyPermissionSnapshot;

    let tmpdir = orch_dir(core).join("sandbox-tmp").join(run_id);
    crate::platform::private_dir(&tmpdir)
        .map_err(|e| sandbox_policy_invalid(format!("cannot create private SANDBOX_TMPDIR: {e}")))?;

    let ws = PathBuf::from(workspace_path);
    let git_dir = resolve_git_dir(&ws).await?;
    let git_common_dir = PathBuf::from(common_dir);
    let cargo_home = std::env::var_os("CARGO_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".cargo")))
        .ok_or_else(|| sandbox_policy_invalid("cannot resolve CARGO_HOME for sandbox"))?;
    let rustup_home = std::env::var_os("RUSTUP_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".rustup")))
        .ok_or_else(|| sandbox_policy_invalid("cannot resolve RUSTUP_HOME for sandbox"))?;
    let target_dir = std::env::var_os("CARGO_TARGET_DIR")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/Volumes/LEGION_PSSD/toolchain/target/shared"));
    let registry_link = cargo_home.join("registry");
    let cargo_registry_dir = registry_link.exists().then_some(registry_link);
    let cargo_window_lock =
        options.allow_cargo_window_lock_proxy.then(|| cargo_home.join("window").join("cargo-window.lock"));
    let user_secret_dirs = std::env::var_os("HOME")
        .map(PathBuf::from)
        .map(|home| vec![home.join(".ssh"), home.join(".aws"), home.join(".gnupg"), home.join(".config").join("gh")])
        .unwrap_or_default();
    let effective_role_file = role_file.map(Path::to_path_buf).unwrap_or_else(|| tmpdir.join("role.md"));

    let raw_paths = SandboxRuntimePaths {
        workspace_dir: ws,
        git_dir,
        git_common_dir,
        target_dir,
        rustup_home,
        cargo_home,
        cargo_registry_dir,
        cargo_window_lock,
        sandbox_tmpdir: tmpdir.clone(),
        state_root: core.paths.state.clone(),
        coordinator_token: core.paths.coordinator_token_path.clone(),
        role_file: effective_role_file,
        user_secret_dirs,
    };
    let canonical = raw_paths.canonicalize()?;

    let auth_file = crate::orchestration::persistence::load_authority(&orch_dir(core))?;
    let mut store = AuthorityStore::new();
    for grant in auth_file.grants.into_values() {
        store.restore_grant(grant)?;
    }
    let principal = Principal::Agent(caller.unwrap_or(run_id).to_string());
    let ro_snapshot = ReadOnlyPermissionSnapshot::new(store.snapshot_for(&principal, now_ms()));
    let plan = SandboxPlan::project(&ro_snapshot, options, &canonical)?;
    Ok((plan, tmpdir))
}

pub(in crate::api) async fn run_delegate(core: Ctx<'_>, p: DelegateParams) -> Result<DelegateResult, RpcError> {
    use crate::orchestration::dispatch_scope::{DispatchScope, DispatchScopeRequest};
    use crate::orchestration::roles::reject_legacy_fields;
    use crate::orchestration::run::authority::{AuthorityDomain, AuthorityHold};
    use crate::orchestration::run::{ClaimScope, ClaimSnapshot, ReclaimPolicy, Survival, TaskRef};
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
    if let (Some(_), Some(role)) = (p.workspace_id.as_ref(), caller_role) {
        return Err(RpcError::new(
            KIND_ROLE_DENIED,
            format!(
                "{} may not delegate with --workspace; reusing an existing workspace requires coordinator.token",
                role.name()
            ),
            "omit --workspace so delegate creates a fresh isolated workspace, or present coordinator.token",
        ));
    }

    let mut legacy_fields = Vec::new();
    if p.panel.is_some() {
        legacy_fields.push("panel");
    }
    if p.survival.is_some() {
        legacy_fields.push("survival");
    }
    if p.reclaim_policy.is_some() {
        legacy_fields.push("reclaim_policy");
    }
    reject_legacy_fields(&legacy_fields)?;

    let authority_domain = p.authority_domain.as_deref().map(|raw| AuthorityDomain::resolve(Some(raw))).transpose()?;
    if p.whole_repo && !p.explicitly_approved {
        return Err(AuthorityHold::new(
            authority_domain.unwrap_or(AuthorityDomain::ProjectAuthority),
            "whole_repository write scope requires explicit approval",
        )
        .to_error());
    }

    if p.task_set.is_some()
        || !p.dependencies.is_empty()
        || (p.change.is_some() && p.leaf_id.is_none() && !p.direct && p.steps.is_empty())
    {
        let claim = if p.whole_repo {
            Some(ClaimSnapshot::whole_repository(Vec::new(), p.resources.clone()))
        } else {
            p.files.as_ref().map(|files| ClaimSnapshot {
                scope: ClaimScope::Proven,
                files: files.clone(),
                resources: p.resources.clone(),
                position: None,
            })
        };
        let scope = crate::orchestration::dispatch_scope::parse(DispatchScopeRequest {
            change: p.change.clone(),
            leaf_id: p.leaf_id.clone(),
            direct: p.direct,
            task_id: p.task_id.clone(),
            title: p.title.clone(),
            claim,
            dependencies: p.dependencies.clone(),
            task_set: p.task_set.clone(),
            edges: Vec::new(),
            topology: p.topology,
        })?;
        match scope {
            DispatchScope::TaskSet { .. } => {
                return Err(RpcError::new(
                    "invalid_params",
                    "task_set scope validated; multi-member runtime provisioning awaits core-wiring",
                    "dispatch individual validated members or wait for core-wiring multi-member execution",
                ));
            }
            DispatchScope::Change { .. } => {
                return Err(RpcError::new(
                    "invalid_params",
                    "change scope validated; whole-change runtime provisioning awaits core-wiring",
                    "pass a concrete leaf_id for single-leaf execution or wait for core-wiring change expansion",
                ));
            }
            DispatchScope::Task(_) => {}
        }
    }
    if p.to.is_some() && p.fork.is_some() {
        return Err(RpcError::invalid_params(
            "--to cannot be combined with --fork: retarget reuses the same agent and worktree, while --fork creates a new one",
        ));
    }
    if p.to.is_some() && p.prompt.as_deref().is_none_or(|prompt| prompt.trim().is_empty()) {
        return Err(RpcError::invalid_params("--to requires --prompt with the new task text"));
    }
    if p.to.is_none() && p.program.is_empty() {
        return Err(RpcError::invalid_params(
            "delegate needs a program to run in the run terminal: run.delegate <spec> -- <program...>",
        ));
    }
    let window = window::Window::parse(p.window.as_deref())?;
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
    let explicit_role = requested_role.is_some();
    if p.prompt.as_deref().is_some_and(|prompt| prompt.trim().is_empty()) {
        return Err(RpcError::invalid_params("delegate prompt must not be blank"));
    }
    let parsed = parse_mode(&p)?;
    if p.to.is_some() {
        return retarget::run_retarget(core, p, parsed, requested_role, caller_role, caller_work_role).await;
    }
    let request_ms = now_ms();
    let mode_label = parsed.label();

    if !core.startup_reconciled() {
        let detail = core.lock().orchestration.startup_error().map(|e| format!(": {e}")).unwrap_or_default();
        return Err(RpcError::new(
            crate::orchestration::admission::KIND_STARTUP,
            format!("the startup reconcile of run records has not run, so {mode_label}{detail}"),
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
    let fork = resolve_fork(core, p.fork.as_deref(), p.fork_through.as_deref(), &checkout).await?;

    let (mode, graphs, suggestion, role_title, role_id) = match parsed {
        ParsedMode::OpenSpec { change, leaf_id } => {
            let target = graph::Target { checkout: &checkout, change: &change };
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
                        if leaf.dependencies.is_empty() {
                            "none".to_string()
                        } else {
                            leaf.dependencies.join(", ")
                        }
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
                st.orchestration.workspaces.repo_by_common_dir(&common).map(|repo| repo.repo_id)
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
                st.orchestration.workspaces.repo_by_common_dir(&common).map(|repo| repo.repo_id)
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
            let target = graph::Target { checkout: &checkout, change: &change };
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
    let work_role = crate::orchestration::roles::resolve_work_role(requested_role, suggestion);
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
                        "run `torcho workspace create <checkout> <name> <branch> <base>` to register it first",
                    )
                })?;
                crate::orchestration::workspace::workspace_path(&root, &repo.name, &ws_name)?
            };
            derive_fork_grant(
                &authority,
                &fork.source_agent_uuid,
                &agent_uuid,
                &target_path,
                now_ms(),
            )?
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
        let (admitted_repo_id, admitted_claim, _) = match &mode {
            DelegateMode::OpenSpec { change, leaf_id } => {
                let repo = st.orchestration.workspaces.register_repository_with_common_dir(&common, now_ms())?;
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
                if st.orchestration.runs.runs.values().any(|r| crate::orchestration::run::holds_claim(r.state) && r.holds_task(&key)) {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("leaf {leaf_id} already has an active run"),
                        format!("run `torcho ls` to inspect active runs for {change}"),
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
                        "run `torcho workspace create <checkout> <name> <branch> <base>` to register it first",
                    ));
                };
                if st.orchestration.runs.runs.values().any(|r| crate::orchestration::run::holds_claim(r.state) && r.holds_task(&task_key)) {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("direct task {task_id} already has an active run"),
                        "run `torcho ls` and `torcho get` to inspect active runs",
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
                        "run `torcho ls` and `torcho get` to see the holding run, and retry when it is released",
                    ));
                }
                let Some(admitted) = plan.direct_ready.iter().find(|a| a.key == task_key) else {
                    return Err(RpcError::new(
                        "leaf_held",
                        format!("direct task {task_id} was not admitted by the plan"),
                        "run `torcho ls` and `torcho get` to inspect runs",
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
                                "run `torcho workspace create <checkout> <name> <branch> <base>` to register it first",
                            )
                        },
                    )?
                } else {
                    st.orchestration.workspaces.register_repository_with_common_dir(&common, now_ms())?.repo_id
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
                        "run `torcho ls` and `torcho get` to inspect active runs",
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
            if let Some(holder) = st
                .orchestration
                .runs
                .runs
                .values()
                .find(|run| !run.state.is_terminal() && run.workspace_id.as_deref() == Some(ws_id))
            {
                return Err(RpcError::new(
                    "workspace_busy",
                    format!("workspace {ws_id} is bound to active run {}", holder.run_id),
                    "wait for the active run to finish or inspect `torcho doctor`",
                ));
            }
            if let Some(pred) = st
                .orchestration
                .runs
                .runs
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
                    .runs
                    .runs
                    .values()
                    .filter(|r| {
                        r.workspace_id.as_deref() == Some(ws_id)
                            && crate::orchestration::run::is_pending_handover(r, &st.orchestration.workspaces)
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
            state: NodeState::Pending,
            wait: None,
            park_cause: None,
            reclaim_policy: ReclaimPolicy::WhenDone,
            survival: Survival::EphemeralParent,
            role: "worker".into(),
            work_role: None,
            task: record_task,
            acceptance: record_acceptance,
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
            outcome: None,
            rounds: Vec::new(),
            chain: record_chain,
            created_ms: now,
            updated_ms: now,
            history: Vec::new(),
        };
        crate::orchestration::roles::apply_admission_role(&mut record, work_role, profile.permission)?;
        crate::orchestration::run::policy::apply_admission_policy(&mut record, reclaim_policy, survival)?;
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
        let caller_scope = crate::orchestration::authority::write_scope(&authority.snapshot_for(
            &crate::orchestration::authority::Principal::Agent(caller_agent_uuid),
            now_ms(),
        ));
        if !matches!(caller_scope, crate::orchestration::authority::WriteScope::Empty)
            && let Err(violation) = crate::orchestration::dispatch_scope::write_scope_covers(&caller_scope, &admitted_claim)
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
        if !st.orchestration.core.state().agents.contains_key(&agent_uuid) {
            let role = crate::orchestration::handles::role_token(work_role.name())?;
            let handle = st.orchestration.core.allocate_agent_handle(&role)?;
            st.orchestration.core.insert_agent(crate::orchestration::core_sm::AgentRow {
                agent_uuid: agent_uuid.clone(),
                handle,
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
            st.orchestration.core.insert_node(crate::orchestration::core_sm::NodeRow {
                node_uuid: node_uuid.clone(),
                handle,
                revision: 0,
                state: NodeState::Pending,
                attempt,
                queue_reservation: None,
                wait: None,
                code_writers: if work_role.writes_code() {
                    std::collections::BTreeSet::from([agent_uuid.clone()])
                } else {
                    std::collections::BTreeSet::new()
                },
                deterministic_receipt: None,
                decision_cursor: None,
            })?;
        }
        st.orchestration.core.put_run(record.clone())?;
        st.orchestration.runs.put(record)?;
        st.orchestration.save_dirty();
        crate::orchestration::docs::publish(core, &mut st);
        (reused_ws, guard)
    };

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
                CreatePlan, commit_create, create_worktree_git, prepare_create, rollback_worktree_git,
            };
            let (base, worktree_checkout) = match &fork {
                Some(fork) => (fork.head.as_str(), fork.checkout.as_path()),
                None => ("HEAD", checkout.as_path()),
            };
            let (repo, target_path, target_text, guard) = {
                let mut st = core.lock();
                let repo = st.orchestration.workspaces.register_repository_with_common_dir(&common, now_ms())?;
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
        if let Some(chain) = current.chain.as_mut() {
            chain.workspace_path = Some(workspace.path.clone());
            chain.branch = Some(workspace.branch.clone());
        }
        st.orchestration.runs.put(current)?;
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
            .runs
            .runs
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
    role_mount.insert_env(&mut env, work_role, profile.permission, &run_id, &profile);
    let sandbox_options = crate::orchestration::sandbox::SandboxOptions {
        mode: match parse_sandbox_mode(p.sandbox.as_deref()) {
            Ok(mode) => mode,
            Err(err) => {
                record_sandbox_state(
                    core,
                    &run_id,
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
    };
    let (sandbox_plan, sandbox_tmpdir) = if sandbox_options.mode == crate::orchestration::sandbox::SandboxMode::Disabled
    {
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
                    &run_id,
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
    let mut labels = role_mount.labels(work_role, profile.permission, &run_id);
    if let Some(space) = desktop_space {
        labels.push(crate::api::types::Label(window::SPACE_LABEL.into(), space));
    }
    let run_params = RunParams {
        argv: p.program.clone(),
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
                    &run_id,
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
            &run_id,
            attempt,
            crate::orchestration::sandbox::EnforcementState::Enforced {
                backend: crate::platform::sandbox::backend_name().into(),
                max_revocation_epoch: plan.max_revocation_epoch,
                active_grant_ids: plan.active_grant_ids.clone(),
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
        st.orchestration.runs.put(current)?;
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
        if let Some(holder) = st.orchestration.runs.runs.values().find(|r| {
            r.run_id != run_id
                && !r.state.is_terminal()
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
            st.orchestration.runs.put(current)?;
            Ok(())
        }
    };
    if let Err(err) = bind_result {
        park_step(core, &run_id, attempt, "capability binding", &err).await;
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
                    &mut state.orchestration.runs,
                    &state.orchestration.workspaces,
                    &workspace.workspace_id,
                    &run_id,
                    &task_key,
                    now,
                );
            } else {
                crate::orchestration::run::orphan::supersede_pending_handovers(
                    &mut state.orchestration.runs,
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
            &mut st.orchestration.runs,
            &run_id,
            attempt,
            crate::orchestration::core_sm::NodeEvent::DependenciesSatisfied,
            &observed,
        )?;
        if let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(&agent_uuid) {
            agent.terminal_address = Some(address.clone());
            agent.worktree_uuid = Some(workspace.workspace_id.clone());
            agent.state = crate::orchestration::core_sm::AgentState::Ready;
            agent.revision = agent.revision.saturating_add(1);
        }
        if let Some(node) = st.orchestration.core.state_mut().nodes.get_mut(&node_uuid) {
            node.state = NodeState::Ready;
            node.revision = node.revision.saturating_add(1);
        }
        st.orchestration
            .core
            .state_mut()
            .worktree_bindings
            .insert(workspace.workspace_id.clone(), agent_uuid.clone());
        st.orchestration.runs.mark_dirty();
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
                    &mut st.orchestration.runs,
                    &run_id,
                    attempt,
                    terminal,
                    now_ms(),
                )?;
                if let Some(node) = st.orchestration.core.state_mut().nodes.get_mut(&node_uuid) {
                    node.state = NodeState::Active;
                    node.revision = node.revision.saturating_add(1);
                }
                if let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(&agent_uuid) {
                    agent.state = crate::orchestration::core_sm::AgentState::Active;
                    agent.revision = agent.revision.saturating_add(1);
                }
                st.orchestration.runs.mark_dirty();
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
            state.agents.get(&agent_uuid).map(|agent| agent.handle.clone()).unwrap_or_default(),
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

#[cfg(test)]
mod tests;

#[cfg(test)]
mod sandbox_tests {
    use super::*;
    use crate::orchestration::sandbox::{KIND_SANDBOX_POLICY_INVALID, SandboxMode};

    #[test]
    fn parse_sandbox_mode_accepts_known_modes_and_rejects_unknown() {
        assert_eq!(parse_sandbox_mode(None).unwrap(), SandboxMode::Disabled);
        assert_eq!(parse_sandbox_mode(Some("disabled")).unwrap(), SandboxMode::Disabled);
        assert_eq!(parse_sandbox_mode(Some("readonly")).unwrap(), SandboxMode::ReadOnly);
        assert_eq!(parse_sandbox_mode(Some("read-only")).unwrap(), SandboxMode::ReadOnly);
        assert_eq!(parse_sandbox_mode(Some("workspace-write-offline")).unwrap(), SandboxMode::WorkspaceWriteOffline);
        let err = parse_sandbox_mode(Some("unrestricted")).unwrap_err();
        assert_eq!(err.kind, KIND_SANDBOX_POLICY_INVALID);
    }

    #[test]
    fn sandbox_tmpdir_guard_removes_on_drop_unless_disarmed() {
        let base = crate::test_tmp().join(format!("hc-sbx-guard-{}", crate::platform::random_hex()));
        let keep = base.join("keep");
        let drop_me = base.join("drop");
        std::fs::create_dir_all(&keep).unwrap();
        std::fs::create_dir_all(&drop_me).unwrap();
        {
            let mut g_keep = SandboxTmpdirGuard::new(Some(keep.clone()));
            let _g_drop = SandboxTmpdirGuard::new(Some(drop_me.clone()));
            g_keep.disarm();
        }
        assert!(keep.exists());
        assert!(!drop_me.exists());
        std::fs::remove_dir_all(base).unwrap();
    }
}
