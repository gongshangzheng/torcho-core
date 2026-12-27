use super::*;

pub(super) fn parse_sandbox_mode(raw: Option<&str>) -> Result<crate::orchestration::sandbox::SandboxMode, RpcError> {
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

pub(super) struct SandboxTmpdirGuard {
    path: Option<PathBuf>,
}

impl SandboxTmpdirGuard {
    pub(super) fn new(path: Option<PathBuf>) -> Self {
        SandboxTmpdirGuard { path }
    }

    pub(super) fn disarm(&mut self) {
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

pub(super) fn record_sandbox_state(
    core: &Core,
    agent_uuid: &str,
    _attempt: u32,
    state: crate::orchestration::sandbox::EnforcementState,
) {
    let mut st = core.lock();
    if let Some(rev) = st.orchestration.core.state().agents.get(agent_uuid).map(|a| a.revision) {
        let _ = st.orchestration.core.update_agent_sandbox_state(agent_uuid, rev, state);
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

pub(super) async fn resolve_git_dir(workspace_path: &Path) -> Result<PathBuf, RpcError> {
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

pub(super) async fn prepare_sandbox_plan(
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

    prepare_sandbox_plan_inner(core, run_id, caller, workspace_path, common_dir, role_file, options, None).await
}

pub(in crate::api) async fn prepare_verifier_sandbox_plan(
    core: &Core,
    run_id: &str,
    verifier_agent_uuid: &str,
    personal_work_dir: Option<&Path>,
    workspace_path: &str,
    common_dir: &str,
    role_file: Option<&Path>,
) -> Result<(crate::orchestration::sandbox::SandboxPlan, PathBuf), RpcError> {
    let options = crate::orchestration::sandbox::SandboxOptions {
        mode: crate::orchestration::sandbox::SandboxMode::ReadOnly,
        git_commit: false,
        allow_cargo_window_lock_proxy: false,
        allow_outbound_network: false,
    };
    prepare_sandbox_plan_inner(
        core,
        run_id,
        Some(verifier_agent_uuid),
        workspace_path,
        common_dir,
        role_file,
        &options,
        personal_work_dir,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn prepare_sandbox_plan_inner(
    core: &Core,
    run_id: &str,
    caller: Option<&str>,
    workspace_path: &str,
    common_dir: &str,
    role_file: Option<&Path>,
    options: &crate::orchestration::sandbox::SandboxOptions,
    verifier_personal_dir: Option<&Path>,
) -> Result<(crate::orchestration::sandbox::SandboxPlan, PathBuf), RpcError> {
    use crate::orchestration::authority::{AuthorityStore, Principal};
    use crate::orchestration::sandbox::{
        SandboxMode, SandboxPlan, SandboxRuntimePaths, sandbox_policy_invalid, sandbox_unsupported_platform,
    };
    use crate::orchestration::types::ReadOnlyPermissionSnapshot;

    if options.mode != SandboxMode::Disabled && !crate::platform::sandbox::is_supported() {
        return Err(sandbox_unsupported_platform(format!(
            "{} does not support an enforced sandbox",
            crate::platform::sandbox::backend_name()
        )));
    }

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
    let plan = if verifier_personal_dir.is_some() {
        SandboxPlan::verifier_readonly(&ro_snapshot, &canonical, verifier_personal_dir)?
    } else {
        SandboxPlan::project(&ro_snapshot, options, &canonical)?
    };
    Ok((plan, tmpdir))
}
