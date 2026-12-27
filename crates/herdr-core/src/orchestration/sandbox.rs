//! Pure OS sandbox policy model and one-way projector from
//! `ReadOnlyPermissionSnapshot` to `SandboxPlan`. Contains no process spawning
//! or platform renderer logic; path canonicalization is isolated in one explicit
//! helper boundary.

use crate::orchestration::authority::{
    ACTION_CODE_WRITE, GLOBAL_DENY_ACTIONS, PermissionTier, normalize_scope, scope_covers,
};
use crate::orchestration::types::ReadOnlyPermissionSnapshot;
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path, PathBuf};

pub const KIND_SANDBOX_UNSUPPORTED_PLATFORM: &str = "sandbox_unsupported_platform";
pub const KIND_SANDBOX_UNAVAILABLE: &str = "sandbox_unavailable";
pub const KIND_SANDBOX_POLICY_INVALID: &str = "sandbox_policy_invalid";

pub const ACTION_GIT_COMMIT: &str = "git:commit";
pub const ACTION_NET_OUTBOUND: &str = "net:outbound";

pub const DENY_GIT_INTERNALS_REGEX: &str = r"/\.git/(hooks(/|$)|config$|config\.worktree$)";
pub const DENY_WORKTREE_INTERNALS_REGEX: &str = r"/\.git/worktrees/[^/]+/(hooks(/|$)|config\.worktree$)";

pub fn sandbox_unsupported_platform(detail: impl Into<String>) -> RpcError {
    RpcError::new(
        KIND_SANDBOX_UNSUPPORTED_PLATFORM,
        detail,
        "run without explicit sandbox flags or use a supported platform (macOS phase 1, Linux phase 2)",
    )
}

pub fn sandbox_unavailable(detail: impl Into<String>) -> RpcError {
    RpcError::new(
        KIND_SANDBOX_UNAVAILABLE,
        detail,
        "ensure the platform sandbox binary is installed and executable before retrying",
    )
}

pub fn sandbox_policy_invalid(detail: impl Into<String>) -> RpcError {
    RpcError::new(KIND_SANDBOX_POLICY_INVALID, detail, "fix the sandbox paths or permission options and retry")
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum SandboxMode {
    #[default]
    Disabled,
    ReadOnly,
    WorkspaceWriteOffline,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq, Eq)]
pub struct SandboxOptions {
    #[serde(default)]
    pub mode: SandboxMode,
    /// D2: `.git` writes stay denied unless explicitly requested and granted.
    #[serde(default)]
    pub git_commit: bool,
    /// D4: single-file proxy lock write grant when using `/usr/bin/python3`.
    #[serde(default)]
    pub allow_cargo_window_lock_proxy: bool,
    #[serde(default)]
    pub allow_outbound_network: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct SandboxRuntimePaths {
    pub workspace_dir: PathBuf,
    pub git_dir: PathBuf,
    pub git_common_dir: PathBuf,
    pub target_dir: PathBuf,
    pub rustup_home: PathBuf,
    pub cargo_home: PathBuf,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cargo_registry_dir: Option<PathBuf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cargo_window_lock: Option<PathBuf>,
    pub sandbox_tmpdir: PathBuf,
    pub state_root: PathBuf,
    pub coordinator_token: PathBuf,
    pub role_file: PathBuf,
    #[serde(default)]
    pub user_secret_dirs: Vec<PathBuf>,
}

fn validate_path(label: &str, path: &Path) -> Result<(), RpcError> {
    let text = path.to_str().ok_or_else(|| sandbox_policy_invalid(format!("{label} path is not valid UTF-8")))?;
    if text.is_empty() {
        return Err(sandbox_policy_invalid(format!("{label} path must be non-empty")));
    }
    if text.chars().any(|c| c == '\0' || c == '\n' || c == '\r' || c.is_control()) {
        return Err(sandbox_policy_invalid(format!("{label} path {text:?} contains control characters")));
    }
    Ok(())
}

fn canonicalize_one(label: &str, path: &Path) -> Result<PathBuf, RpcError> {
    validate_path(label, path)?;
    std::fs::canonicalize(path)
        .map_err(|err| sandbox_policy_invalid(format!("cannot canonicalize {label} {}: {err}", path.display())))
}

impl SandboxRuntimePaths {
    pub fn validate(&self) -> Result<(), RpcError> {
        validate_path("workspace_dir", &self.workspace_dir)?;
        validate_path("git_dir", &self.git_dir)?;
        validate_path("git_common_dir", &self.git_common_dir)?;
        validate_path("target_dir", &self.target_dir)?;
        validate_path("rustup_home", &self.rustup_home)?;
        validate_path("cargo_home", &self.cargo_home)?;
        if let Some(p) = &self.cargo_registry_dir {
            validate_path("cargo_registry_dir", p)?;
        }
        if let Some(p) = &self.cargo_window_lock {
            validate_path("cargo_window_lock", p)?;
        }
        validate_path("sandbox_tmpdir", &self.sandbox_tmpdir)?;
        validate_path("state_root", &self.state_root)?;
        validate_path("coordinator_token", &self.coordinator_token)?;
        validate_path("role_file", &self.role_file)?;
        for (i, p) in self.user_secret_dirs.iter().enumerate() {
            validate_path(&format!("user_secret_dirs[{i}]"), p)?;
        }
        Ok(())
    }

    /// Explicit IO boundary resolving symlinks (e.g. `/tmp -> /private/tmp` and symlinked cargo registries).
    pub fn canonicalize(&self) -> Result<SandboxRuntimePaths, RpcError> {
        self.validate()?;
        let cargo_registry_dir =
            self.cargo_registry_dir.as_deref().map(|p| canonicalize_one("cargo_registry_dir", p)).transpose()?;
        let cargo_window_lock =
            self.cargo_window_lock.as_deref().map(|p| canonicalize_one("cargo_window_lock", p)).transpose()?;
        let mut user_secret_dirs = Vec::with_capacity(self.user_secret_dirs.len());
        for (i, dir) in self.user_secret_dirs.iter().enumerate() {
            validate_path(&format!("user_secret_dirs[{i}]"), dir)?;
            user_secret_dirs.push(std::fs::canonicalize(dir).unwrap_or_else(|_| dir.clone()));
        }
        Ok(SandboxRuntimePaths {
            workspace_dir: canonicalize_one("workspace_dir", &self.workspace_dir)?,
            git_dir: canonicalize_one("git_dir", &self.git_dir)?,
            git_common_dir: canonicalize_one("git_common_dir", &self.git_common_dir)?,
            target_dir: canonicalize_one("target_dir", &self.target_dir)?,
            rustup_home: canonicalize_one("rustup_home", &self.rustup_home)?,
            cargo_home: canonicalize_one("cargo_home", &self.cargo_home)?,
            cargo_registry_dir,
            cargo_window_lock,
            sandbox_tmpdir: canonicalize_one("sandbox_tmpdir", &self.sandbox_tmpdir)?,
            state_root: canonicalize_one("state_root", &self.state_root)?,
            coordinator_token: std::fs::canonicalize(&self.coordinator_token)
                .unwrap_or_else(|_| self.coordinator_token.clone()),
            role_file: std::fs::canonicalize(&self.role_file).unwrap_or_else(|_| self.role_file.clone()),
            user_secret_dirs,
        })
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum EnforcementState {
    Disabled,
    Enforced {
        backend: String,
        max_revocation_epoch: u64,
        active_grant_ids: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        plan: Option<SandboxPlan>,
    },
    FailedClosed {
        reason: String,
    },
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct SandboxPlan {
    pub effective_mode: SandboxMode,
    pub allow_read: Vec<PathBuf>,
    pub deny_read: Vec<PathBuf>,
    pub reallow_read_files: Vec<PathBuf>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reallow_read_dirs: Vec<PathBuf>,
    pub allow_write: Vec<PathBuf>,
    pub deny_write: Vec<PathBuf>,
    pub deny_write_regexes: Vec<String>,
    pub allow_outbound_network: bool,
    pub global_deny_enforced: Vec<String>,
    pub max_revocation_epoch: u64,
    pub active_grant_ids: Vec<String>,
    pub git_commit_enabled: bool,
    /// D3: `packed-refs` and `packed-refs.lock` stay denied even with `git_commit`.
    pub packed_refs_denied: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub options: Option<SandboxOptions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paths: Option<SandboxRuntimePaths>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RoleSandboxTransition {
    InPlace,
    WidenOnRestart,
    RestartRequired,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SandboxTransitionAction {
    KeepRunning,
    DeferWidening { next_plan: SandboxPlan },
    StopAndRestart { next_plan: SandboxPlan },
}

pub fn role_sandbox_transition(
    current: &EnforcementState,
    next: &SandboxPlan,
    disabled_explicitly_allowed: bool,
) -> RoleSandboxTransition {
    let disabled = |plan: &SandboxPlan| plan.effective_mode == SandboxMode::Disabled;
    if disabled(next) {
        return if disabled_explicitly_allowed {
            if matches!(current, EnforcementState::Disabled) {
                RoleSandboxTransition::InPlace
            } else {
                RoleSandboxTransition::WidenOnRestart
            }
        } else {
            RoleSandboxTransition::RestartRequired
        };
    }
    let EnforcementState::Enforced { plan: Some(current), .. } = current else {
        return RoleSandboxTransition::RestartRequired;
    };
    if disabled(current) {
        return RoleSandboxTransition::RestartRequired;
    }
    let mut current = current.clone();
    let mut next = next.clone();
    current.max_revocation_epoch = 0;
    current.active_grant_ids.clear();
    next.max_revocation_epoch = 0;
    next.active_grant_ids.clear();
    if current == next {
        return RoleSandboxTransition::InPlace;
    }
    let mut next_with_current_write = next.clone();
    next_with_current_write.allow_write.clone_from(&current.allow_write);
    next_with_current_write.effective_mode = current.effective_mode;
    next_with_current_write.git_commit_enabled = current.git_commit_enabled;
    next_with_current_write.allow_outbound_network = current.allow_outbound_network;
    if current == next_with_current_write
        && current.allow_write.iter().all(|path| next.allow_write.contains(path))
        && (!current.git_commit_enabled || next.git_commit_enabled)
        && (!current.allow_outbound_network || next.allow_outbound_network)
    {
        RoleSandboxTransition::WidenOnRestart
    } else {
        RoleSandboxTransition::RestartRequired
    }
}

pub fn decide_sandbox_transition(
    current: &EnforcementState,
    next: &SandboxPlan,
    disabled_explicitly_allowed: bool,
) -> SandboxTransitionAction {
    match role_sandbox_transition(current, next, disabled_explicitly_allowed) {
        RoleSandboxTransition::InPlace => SandboxTransitionAction::KeepRunning,
        RoleSandboxTransition::WidenOnRestart => SandboxTransitionAction::DeferWidening { next_plan: next.clone() },
        RoleSandboxTransition::RestartRequired => SandboxTransitionAction::StopAndRestart { next_plan: next.clone() },
    }
}

fn push_unique(target: &mut Vec<PathBuf>, path: PathBuf) {
    if !target.contains(&path) {
        target.push(path);
    }
}

fn fold_snapshot_rules(snapshot: &ReadOnlyPermissionSnapshot) -> BTreeMap<(String, String), PermissionTier> {
    let mut folded: BTreeMap<(String, String), PermissionTier> = BTreeMap::new();
    for rule in &snapshot.get().effective_rules {
        let norm_scope = normalize_scope(&rule.scope).unwrap_or_else(|_| rule.scope.clone());
        folded
            .entry((rule.action.clone(), norm_scope))
            .and_modify(|tier| *tier = tier.fold_strictest(rule.tier))
            .or_insert(rule.tier);
    }
    for action in GLOBAL_DENY_ACTIONS {
        folded.insert((action.into(), "*".into()), PermissionTier::Deny);
    }
    folded
}

fn action_has_global_allow(folded: &BTreeMap<(String, String), PermissionTier>, action: &str) -> bool {
    let mut saw_allow = false;
    for ((rule_action, _scope), tier) in folded {
        if rule_action != action {
            continue;
        }
        match tier {
            PermissionTier::Deny | PermissionTier::Ask => return false,
            PermissionTier::Allow => saw_allow = true,
        }
    }
    saw_allow
}

fn resolve_bounded_workspace_scope(workspace_dir: &Path, raw_scope: &str) -> Result<PathBuf, RpcError> {
    let norm = normalize_scope(raw_scope)?;
    if norm == "*" {
        return Ok(workspace_dir.to_path_buf());
    }
    let scope_path = Path::new(&norm);
    if scope_path.is_absolute() {
        if scope_path.starts_with(workspace_dir) {
            return Ok(scope_path.to_path_buf());
        }
        return Err(sandbox_policy_invalid(format!(
            "code:write scope {raw_scope:?} escapes bound workspace {}",
            workspace_dir.display()
        )));
    }
    if scope_path.components().any(|c| matches!(c, Component::ParentDir)) {
        return Err(sandbox_policy_invalid(format!(
            "code:write scope {raw_scope:?} must not traverse above workspace"
        )));
    }
    Ok(workspace_dir.join(scope_path))
}

fn bounded_code_write_paths(
    folded: &BTreeMap<(String, String), PermissionTier>,
    workspace_dir: &Path,
) -> Result<Vec<PathBuf>, RpcError> {
    let mut denies = Vec::new();
    let mut allows = Vec::new();
    for ((action, scope), tier) in folded {
        if action != ACTION_CODE_WRITE {
            continue;
        }
        match tier {
            PermissionTier::Allow => allows.push(scope.as_str()),
            PermissionTier::Ask | PermissionTier::Deny => denies.push(scope.as_str()),
        }
    }
    if allows.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for scope in allows {
        if denies.iter().any(|deny_scope| scope_covers(deny_scope, scope)) {
            continue;
        }
        if let Ok(path) = resolve_bounded_workspace_scope(workspace_dir, scope) {
            push_unique(&mut out, path);
        } else {
            // An out-of-workspace absolute scope never widens beyond the bound workspace.
            return Err(sandbox_policy_invalid(format!(
                "code:write scope {scope:?} escapes bound workspace {}",
                workspace_dir.display()
            )));
        }
    }
    Ok(out)
}

impl SandboxPlan {
    /// Verifier plans force read-only material with no Git or network widening,
    /// then add exactly the bound personal work directory as writable. Any
    /// workspace-wide write path from the permission snapshot stays denied.
    pub fn verifier_readonly(
        snapshot: &ReadOnlyPermissionSnapshot,
        paths: &SandboxRuntimePaths,
        personal_work_dir: Option<&Path>,
    ) -> Result<SandboxPlan, RpcError> {
        let options = SandboxOptions {
            mode: SandboxMode::ReadOnly,
            git_commit: false,
            allow_cargo_window_lock_proxy: false,
            allow_outbound_network: false,
        };
        let mut plan = Self::project(snapshot, &options, paths)?;
        if plan.effective_mode != SandboxMode::ReadOnly {
            return Err(sandbox_policy_invalid("verifier sandbox must project as read-only"));
        }
        if let Some(personal) = personal_work_dir {
            let canonical = crate::orchestration::workspace::canonicalize_with_ancestor(personal).map_err(|error| {
                sandbox_policy_invalid(format!(
                    "cannot resolve verifier personal work dir {}: {}",
                    personal.display(),
                    error.message
                ))
            })?;
            if canonical == paths.workspace_dir || !canonical.starts_with(&paths.workspace_dir) {
                return Err(sandbox_policy_invalid(format!(
                    "verifier personal work dir {} escapes bound workspace {}",
                    canonical.display(),
                    paths.workspace_dir.display()
                )));
            }
            push_unique(&mut plan.allow_write, canonical);
        }
        Ok(plan)
    }

    /// Projects a read-only permission snapshot into an immutable OS sandbox plan.
    /// Never mutates the authority table and never reads role names or prompts.
    pub fn project(
        snapshot: &ReadOnlyPermissionSnapshot,
        options: &SandboxOptions,
        paths: &SandboxRuntimePaths,
    ) -> Result<SandboxPlan, RpcError> {
        paths.validate()?;
        let snap = snapshot.get();
        let global_deny_enforced: Vec<String> = GLOBAL_DENY_ACTIONS.iter().map(|s| (*s).to_string()).collect();
        let mut deny_read = vec![paths.coordinator_token.clone(), paths.state_root.clone()];
        for dir in &paths.user_secret_dirs {
            push_unique(&mut deny_read, dir.clone());
        }
        let deny_write = vec![
            paths.workspace_dir.join(".git"),
            paths.git_common_dir.join("packed-refs"),
            paths.git_common_dir.join("packed-refs.lock"),
        ];
        let deny_write_regexes = vec![DENY_GIT_INTERNALS_REGEX.to_string(), DENY_WORKTREE_INTERNALS_REGEX.to_string()];

        if options.mode == SandboxMode::Disabled {
            return Ok(SandboxPlan {
                effective_mode: SandboxMode::Disabled,
                allow_read: Vec::new(),
                deny_read,
                reallow_read_files: Vec::new(),
                reallow_read_dirs: Vec::new(),
                allow_write: Vec::new(),
                deny_write,
                deny_write_regexes,
                allow_outbound_network: false,
                global_deny_enforced,
                max_revocation_epoch: snap.max_revocation_epoch,
                active_grant_ids: snap.active_grant_ids.clone(),
                git_commit_enabled: false,
                packed_refs_denied: true,
                options: Some(options.clone()),
                paths: Some(paths.clone()),
            });
        }

        let mut allow_read = vec![
            paths.workspace_dir.clone(),
            paths.git_common_dir.clone(),
            paths.rustup_home.clone(),
            paths.cargo_home.clone(),
            paths.target_dir.clone(),
            paths.sandbox_tmpdir.clone(),
        ];
        if let Some(reg) = &paths.cargo_registry_dir {
            push_unique(&mut allow_read, reg.clone());
        }

        let mut allow_write = vec![PathBuf::from("/dev/null"), paths.sandbox_tmpdir.clone()];
        let folded = fold_snapshot_rules(snapshot);

        let write_paths = if options.mode == SandboxMode::WorkspaceWriteOffline && !snap.active_grant_ids.is_empty() {
            bounded_code_write_paths(&folded, &paths.workspace_dir)?
        } else {
            Vec::new()
        };

        let effective_mode = if options.mode == SandboxMode::WorkspaceWriteOffline && !write_paths.is_empty() {
            for p in write_paths {
                push_unique(&mut allow_write, p);
            }
            push_unique(&mut allow_write, paths.target_dir.clone());
            if options.allow_cargo_window_lock_proxy {
                let lock = paths.cargo_window_lock.clone().ok_or_else(|| {
                    sandbox_policy_invalid("allow_cargo_window_lock_proxy requires cargo_window_lock path")
                })?;
                push_unique(&mut allow_write, lock);
            }
            SandboxMode::WorkspaceWriteOffline
        } else {
            SandboxMode::ReadOnly
        };

        let git_commit_enabled = effective_mode == SandboxMode::WorkspaceWriteOffline
            && options.git_commit
            && action_has_global_allow(&folded, ACTION_GIT_COMMIT);
        if git_commit_enabled {
            push_unique(&mut allow_write, paths.git_dir.clone());
            for sub in ["objects", "refs", "logs"] {
                push_unique(&mut allow_write, paths.git_common_dir.join(sub));
            }
        }

        let allow_outbound_network =
            options.allow_outbound_network && action_has_global_allow(&folded, ACTION_NET_OUTBOUND);

        // Deduplicate while keeping explicit ordering stable.
        let mut seen = BTreeSet::new();
        allow_write.retain(|p| seen.insert(p.clone()));

        let mut reallow_read_dirs = Vec::new();
        if deny_read.iter().any(|d| d != &paths.coordinator_token && paths.sandbox_tmpdir.starts_with(d)) {
            if paths.coordinator_token.starts_with(&paths.sandbox_tmpdir) {
                return Err(sandbox_policy_invalid("sandbox_tmpdir must not contain coordinator_token"));
            }
            if paths.user_secret_dirs.iter().any(|d| d.starts_with(&paths.sandbox_tmpdir)) {
                return Err(sandbox_policy_invalid("sandbox_tmpdir must not contain user_secret_dirs"));
            }
            reallow_read_dirs.push(paths.sandbox_tmpdir.clone());
        }

        Ok(SandboxPlan {
            effective_mode,
            allow_read,
            deny_read,
            reallow_read_files: vec![paths.role_file.clone()],
            reallow_read_dirs,
            allow_write,
            deny_write,
            deny_write_regexes,
            allow_outbound_network,
            global_deny_enforced,
            max_revocation_epoch: snap.max_revocation_epoch,
            active_grant_ids: snap.active_grant_ids.clone(),
            git_commit_enabled,
            packed_refs_denied: true,
            options: Some(options.clone()),
            paths: Some(paths.clone()),
        })
    }

    pub fn reproject(&self, snapshot: &ReadOnlyPermissionSnapshot) -> Result<SandboxPlan, RpcError> {
        let (Some(options), Some(paths)) = (&self.options, &self.paths) else {
            return Err(sandbox_policy_invalid("active sandbox plan lacks launch options or paths for re-projection"));
        };
        Self::project(snapshot, options, paths)
    }
}

#[cfg(test)]
mod tests;
