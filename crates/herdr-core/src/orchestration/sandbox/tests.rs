use super::*;
use crate::orchestration::authority::{EffectivePermissionSnapshot, PermissionRule, Principal};

fn runtime_paths() -> SandboxRuntimePaths {
    SandboxRuntimePaths {
        workspace_dir: PathBuf::from("/private/tmp/wt-1"),
        git_dir: PathBuf::from("/private/tmp/repo/.git/worktrees/wt-1"),
        git_common_dir: PathBuf::from("/private/tmp/repo/.git"),
        target_dir: PathBuf::from("/Volumes/LEGION_PSSD/toolchain/target/shared"),
        rustup_home: PathBuf::from("/Volumes/LEGION_PSSD/toolchain/rustup"),
        cargo_home: PathBuf::from("/Volumes/LEGION_PSSD/toolchain/cargo"),
        cargo_registry_dir: Some(PathBuf::from("/Volumes/LEGION_PSSD/toolchain/registry")),
        cargo_window_lock: Some(PathBuf::from("/Volumes/LEGION_PSSD/toolchain/cargo/window/cargo-window.lock")),
        sandbox_tmpdir: PathBuf::from("/private/tmp/run-tmp-1"),
        state_root: PathBuf::from("/Users/u/.local/state/herdr-core"),
        coordinator_token: PathBuf::from("/Users/u/.config/torcho/coordinator.token"),
        role_file: PathBuf::from("/Users/u/.local/state/herdr-core/default/orchestration/roles/r1.md"),
        user_secret_dirs: vec![PathBuf::from("/Users/u/.ssh"), PathBuf::from("/Users/u/.aws")],
    }
}

fn snapshot(grant_ids: Vec<&str>, epoch: u64, rules: Vec<PermissionRule>) -> ReadOnlyPermissionSnapshot {
    ReadOnlyPermissionSnapshot::new(EffectivePermissionSnapshot {
        principal: Principal::Agent("exec-1".into()),
        active_grant_ids: grant_ids.into_iter().map(String::from).collect(),
        max_revocation_epoch: epoch,
        effective_rules: rules,
    })
}

#[test]
fn role_transition_requires_restart_for_unknown_or_stricter_os_plan() {
    let paths = runtime_paths();
    let options = SandboxOptions { mode: SandboxMode::WorkspaceWriteOffline, ..Default::default() };
    let write = SandboxPlan::project(
        &snapshot(vec!["write"], 1, vec![PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Allow)]),
        &options,
        &paths,
    )
    .unwrap();
    let readonly = SandboxPlan::project(&snapshot(vec!["read"], 2, vec![]), &options, &paths).unwrap();
    let enforced = |plan: Option<SandboxPlan>| EnforcementState::Enforced {
        backend: "seatbelt".into(),
        max_revocation_epoch: 1,
        active_grant_ids: vec!["write".into()],
        plan,
    };
    assert_eq!(
        role_sandbox_transition(&enforced(Some(write.clone())), &readonly, false),
        RoleSandboxTransition::RestartRequired
    );
    assert_eq!(
        decide_sandbox_transition(&enforced(Some(write.clone())), &readonly, false),
        SandboxTransitionAction::StopAndRestart { next_plan: readonly.clone() }
    );
    assert_eq!(
        role_sandbox_transition(&enforced(Some(readonly.clone())), &write, false),
        RoleSandboxTransition::WidenOnRestart
    );
    assert_eq!(
        decide_sandbox_transition(&enforced(Some(readonly.clone())), &write, false),
        SandboxTransitionAction::DeferWidening { next_plan: write.clone() }
    );
    assert_eq!(role_sandbox_transition(&enforced(Some(write.clone())), &write, false), RoleSandboxTransition::InPlace);
    assert_eq!(
        decide_sandbox_transition(&enforced(Some(write.clone())), &write, false),
        SandboxTransitionAction::KeepRunning
    );
    let mut write_newer_epoch = write.clone();
    write_newer_epoch.max_revocation_epoch = 99;
    write_newer_epoch.active_grant_ids = vec!["other".into()];
    assert_eq!(
        role_sandbox_transition(&enforced(Some(write.clone())), &write_newer_epoch, false),
        RoleSandboxTransition::InPlace
    );
    assert_eq!(role_sandbox_transition(&enforced(None), &readonly, false), RoleSandboxTransition::RestartRequired);
    assert_eq!(
        role_sandbox_transition(&EnforcementState::FailedClosed { reason: "boom".into() }, &readonly, false),
        RoleSandboxTransition::RestartRequired
    );
    assert_eq!(
        role_sandbox_transition(&EnforcementState::Disabled, &readonly, false),
        RoleSandboxTransition::RestartRequired
    );
    let disabled = SandboxPlan::project(&snapshot(vec![], 0, vec![]), &SandboxOptions::default(), &paths).unwrap();
    assert_eq!(
        role_sandbox_transition(&EnforcementState::Disabled, &disabled, false),
        RoleSandboxTransition::RestartRequired
    );
    assert_eq!(role_sandbox_transition(&EnforcementState::Disabled, &disabled, true), RoleSandboxTransition::InPlace);
    assert_eq!(
        role_sandbox_transition(&enforced(Some(readonly)), &disabled, true),
        RoleSandboxTransition::WidenOnRestart
    );
    let mut with_git = write.clone();
    with_git.git_commit_enabled = true;
    assert_eq!(
        role_sandbox_transition(&enforced(Some(with_git.clone())), &write, false),
        RoleSandboxTransition::RestartRequired
    );
    assert_eq!(
        role_sandbox_transition(&enforced(Some(write)), &with_git, false),
        RoleSandboxTransition::WidenOnRestart
    );
}

#[test]
fn workspace_write_projects_bounded_scope_denies_git_and_packed_refs_and_enforces_global_redlines() {
    let paths = runtime_paths();
    let snap = snapshot(
        vec!["g-exec"],
        7,
        vec![
            PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Allow),
            PermissionRule::new("secrets:read coordinator.token", "*", PermissionTier::Allow),
        ],
    );
    let plan = SandboxPlan::project(
        &snap,
        &SandboxOptions {
            mode: SandboxMode::WorkspaceWriteOffline,
            git_commit: false,
            allow_cargo_window_lock_proxy: false,
            allow_outbound_network: false,
        },
        &paths,
    )
    .unwrap();

    assert_eq!(plan.effective_mode, SandboxMode::WorkspaceWriteOffline);
    assert_eq!(plan.max_revocation_epoch, 7);
    assert_eq!(plan.active_grant_ids, vec!["g-exec"]);
    assert!(plan.allow_write.contains(&paths.workspace_dir));
    assert!(plan.allow_write.contains(&paths.target_dir));
    assert!(!plan.allow_write.contains(&paths.git_dir));
    assert!(!plan.allow_write.contains(&paths.git_common_dir.join("objects")));
    assert!(!plan.allow_write.contains(paths.cargo_window_lock.as_ref().unwrap()));
    assert!(!plan.git_commit_enabled);
    assert!(plan.packed_refs_denied);
    assert!(!plan.allow_outbound_network);
    assert!(plan.deny_read.contains(&paths.coordinator_token));
    assert!(plan.deny_read.contains(&paths.state_root));
    assert_eq!(plan.reallow_read_files, vec![paths.role_file]);
    assert!(plan.deny_write.contains(&paths.workspace_dir.join(".git")));
    assert!(plan.deny_write.contains(&paths.git_common_dir.join("packed-refs")));
    assert!(plan.deny_write.contains(&paths.git_common_dir.join("packed-refs.lock")));
    assert!(plan.global_deny_enforced.contains(&"secrets:read coordinator.token".to_string()));
}

#[test]
fn ask_deny_or_empty_grants_project_strictly_to_readonly() {
    let paths = runtime_paths();
    let opts = SandboxOptions { mode: SandboxMode::WorkspaceWriteOffline, git_commit: true, ..Default::default() };

    for snap in [
        snapshot(vec!["g-1"], 1, vec![PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Ask)]),
        snapshot(vec!["g-1"], 1, vec![PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Deny)]),
        snapshot(
            vec!["g-1"],
            1,
            vec![
                PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Allow),
                PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Deny),
            ],
        ),
        snapshot(vec![], 1, vec![PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Allow)]),
    ] {
        let plan = SandboxPlan::project(&snap, &opts, &paths).unwrap();
        assert_eq!(plan.effective_mode, SandboxMode::ReadOnly);
        assert!(!plan.allow_write.contains(&paths.workspace_dir));
        assert!(!plan.allow_write.contains(&paths.target_dir));
        assert!(!plan.git_commit_enabled);
        assert!(plan.allow_write.contains(&PathBuf::from("/dev/null")));
        assert!(plan.allow_write.contains(&paths.sandbox_tmpdir));
    }
}

#[test]
fn git_commit_and_proxy_lock_and_outbound_require_explicit_opt_in_and_grant() {
    let paths = runtime_paths();
    let snap = snapshot(
        vec!["g-exec"],
        3,
        vec![
            PermissionRule::new(ACTION_CODE_WRITE, "crates/herdr-core", PermissionTier::Allow),
            PermissionRule::new(ACTION_GIT_COMMIT, "*", PermissionTier::Allow),
            PermissionRule::new(ACTION_NET_OUTBOUND, "*", PermissionTier::Allow),
        ],
    );
    let plan = SandboxPlan::project(
        &snap,
        &SandboxOptions {
            mode: SandboxMode::WorkspaceWriteOffline,
            git_commit: true,
            allow_cargo_window_lock_proxy: true,
            allow_outbound_network: true,
        },
        &paths,
    )
    .unwrap();

    assert!(plan.allow_write.contains(&paths.workspace_dir.join("crates/herdr-core")));
    assert!(!plan.allow_write.contains(&paths.workspace_dir));
    assert!(plan.git_commit_enabled);
    assert!(plan.packed_refs_denied);
    assert!(plan.allow_write.contains(&paths.git_dir));
    assert!(plan.allow_write.contains(&paths.git_common_dir.join("objects")));
    assert!(plan.allow_write.contains(&paths.git_common_dir.join("refs")));
    assert!(plan.allow_write.contains(&paths.git_common_dir.join("logs")));
    assert!(plan.allow_write.contains(paths.cargo_window_lock.as_ref().unwrap()));
    assert!(plan.allow_outbound_network);
}

#[test]
fn disabled_mode_adds_no_write_grants_and_invalid_paths_fail_closed() {
    let mut paths = runtime_paths();
    let snap = snapshot(vec!["g-1"], 0, vec![PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Allow)]);

    let disabled = SandboxPlan::project(&snap, &SandboxOptions::default(), &paths).unwrap();
    assert_eq!(disabled.effective_mode, SandboxMode::Disabled);
    assert!(disabled.allow_write.is_empty());

    paths.workspace_dir = PathBuf::from("/private/tmp/wt-1\nbad");
    let err =
        SandboxPlan::project(&snap, &SandboxOptions { mode: SandboxMode::ReadOnly, ..Default::default() }, &paths)
            .unwrap_err();
    assert_eq!(err.kind, KIND_SANDBOX_POLICY_INVALID);

    let mut escaped = runtime_paths();
    escaped.cargo_window_lock = None;
    let err = SandboxPlan::project(
        &snap,
        &SandboxOptions {
            mode: SandboxMode::WorkspaceWriteOffline,
            allow_cargo_window_lock_proxy: true,
            ..Default::default()
        },
        &escaped,
    )
    .unwrap_err();
    assert_eq!(err.kind, KIND_SANDBOX_POLICY_INVALID);

    let outside_snap =
        snapshot(vec!["g-1"], 0, vec![PermissionRule::new(ACTION_CODE_WRITE, "/etc", PermissionTier::Allow)]);
    let err = SandboxPlan::project(
        &outside_snap,
        &SandboxOptions { mode: SandboxMode::WorkspaceWriteOffline, ..Default::default() },
        &runtime_paths(),
    )
    .unwrap_err();
    assert_eq!(err.kind, KIND_SANDBOX_POLICY_INVALID);
}

#[test]
fn typed_error_kinds_match_contract() {
    assert_eq!(sandbox_unsupported_platform("windows").kind, KIND_SANDBOX_UNSUPPORTED_PLATFORM);
    assert_eq!(sandbox_unavailable("missing sandbox-exec").kind, KIND_SANDBOX_UNAVAILABLE);
    assert_eq!(sandbox_policy_invalid("bad").kind, KIND_SANDBOX_POLICY_INVALID);
}

#[test]
fn reproject_computes_plan_from_baseless_snapshot_rules_and_fails_without_inputs() {
    let paths = runtime_paths();
    let options = SandboxOptions {
        mode: SandboxMode::WorkspaceWriteOffline,
        git_commit: true,
        allow_outbound_network: true,
        ..Default::default()
    };
    let initial = SandboxPlan::project(
        &snapshot(
            vec!["g-exec"],
            1,
            vec![
                PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Allow),
                PermissionRule::new(ACTION_GIT_COMMIT, "*", PermissionTier::Allow),
                PermissionRule::new(ACTION_NET_OUTBOUND, "*", PermissionTier::Allow),
            ],
        ),
        &options,
        &paths,
    )
    .unwrap();
    assert_eq!(initial.effective_mode, SandboxMode::WorkspaceWriteOffline);
    assert!(initial.git_commit_enabled);
    assert!(initial.allow_outbound_network);

    let enforced = EnforcementState::Enforced {
        backend: "seatbelt".into(),
        max_revocation_epoch: 1,
        active_grant_ids: vec!["g-exec".into()],
        plan: Some(initial.clone()),
    };

    let readonly = initial
        .reproject(&snapshot(vec!["g-bare"], 2, vec![PermissionRule::new("repo:read", "*", PermissionTier::Allow)]))
        .unwrap();
    assert_eq!(readonly.effective_mode, SandboxMode::ReadOnly);
    assert_eq!(readonly.allow_write, vec![PathBuf::from("/dev/null"), paths.sandbox_tmpdir.clone()]);
    assert!(!readonly.git_commit_enabled);
    assert!(!readonly.allow_outbound_network);
    assert_eq!(readonly.active_grant_ids, vec!["g-bare"]);
    assert_eq!(readonly.max_revocation_epoch, 2);
    assert_eq!(role_sandbox_transition(&enforced, &readonly, false), RoleSandboxTransition::RestartRequired);

    let scoped = initial
        .reproject(&snapshot(
            vec!["g-scoped"],
            3,
            vec![
                PermissionRule::new("repo:read", "crates/sub", PermissionTier::Allow),
                PermissionRule::new(ACTION_CODE_WRITE, "crates/sub", PermissionTier::Allow),
            ],
        ))
        .unwrap();
    assert_eq!(scoped.effective_mode, SandboxMode::WorkspaceWriteOffline);
    assert!(scoped.allow_write.contains(&paths.workspace_dir.join("crates/sub")));
    assert!(!scoped.allow_write.contains(&paths.workspace_dir));
    assert!(!scoped.git_commit_enabled);
    assert!(!scoped.allow_outbound_network);
    assert_eq!(role_sandbox_transition(&enforced, &scoped, false), RoleSandboxTransition::RestartRequired);

    let with_commit = initial
        .reproject(&snapshot(
            vec!["g-commit"],
            4,
            vec![
                PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Allow),
                PermissionRule::new(ACTION_GIT_COMMIT, "*", PermissionTier::Allow),
            ],
        ))
        .unwrap();
    assert!(with_commit.git_commit_enabled);
    assert!(!with_commit.allow_outbound_network);

    let mut legacy = initial;
    legacy.options = None;
    legacy.paths = None;
    assert_eq!(legacy.reproject(&snapshot(vec!["g-bare"], 5, vec![])).unwrap_err().kind, KIND_SANDBOX_POLICY_INVALID);
}

#[test]
fn verifier_readonly_forces_readonly_with_only_its_personal_work_dir_writable() {
    let paths = runtime_paths();
    let allow_all = snapshot(
        vec!["write"],
        1,
        vec![
            PermissionRule::new(ACTION_CODE_WRITE, "*", PermissionTier::Allow),
            PermissionRule::new(ACTION_GIT_COMMIT, "*", PermissionTier::Allow),
            PermissionRule::new("net:outbound", "*", PermissionTier::Allow),
        ],
    );
    let personal = paths.workspace_dir.join("change-a/workspace/verifier-1");
    let plan = SandboxPlan::verifier_readonly(&allow_all, &paths, Some(&personal)).unwrap();
    assert_eq!(plan.effective_mode, SandboxMode::ReadOnly);
    assert!(!plan.git_commit_enabled);
    assert!(!plan.allow_outbound_network);
    assert!(!plan.options.as_ref().unwrap().allow_cargo_window_lock_proxy);
    assert!(plan.allow_write.contains(&personal));
    assert!(!plan.allow_write.contains(&paths.workspace_dir));

    let escape = paths.workspace_dir.parent().unwrap().join("outside");
    let error = SandboxPlan::verifier_readonly(&allow_all, &paths, Some(&escape)).unwrap_err();
    assert_eq!(error.kind, KIND_SANDBOX_POLICY_INVALID);

    let bare = SandboxPlan::verifier_readonly(&allow_all, &paths, None).unwrap();
    assert_eq!(bare.effective_mode, SandboxMode::ReadOnly);
    assert!(!bare.allow_write.contains(&paths.workspace_dir));
}
