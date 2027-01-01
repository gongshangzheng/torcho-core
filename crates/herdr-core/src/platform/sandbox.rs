//! Cross-platform OS process sandbox backend boundary. Platform-specific `#[cfg]`
//! selection stays inside `platform/sandbox*.rs`.

#[cfg(target_os = "linux")]
#[path = "sandbox_linux.rs"]
pub mod linux;
#[cfg(not(target_os = "linux"))]
#[path = "sandbox_linux.rs"]
#[allow(dead_code)]
pub mod linux;

#[path = "sandbox_macos.rs"]
pub mod macos;

#[cfg(target_os = "windows")]
#[path = "sandbox_windows.rs"]
pub mod windows;
#[cfg(not(target_os = "windows"))]
#[path = "sandbox_windows.rs"]
#[allow(dead_code)]
pub mod windows;

use crate::orchestration::sandbox::{SandboxMode, SandboxPlan};
use crate::rpc::RpcError;
use std::path::Path;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WrappedCommand {
    pub argv: Vec<String>,
    pub env_overrides: Vec<(String, String)>,
    pub backend: &'static str,
}

pub fn backend_name() -> &'static str {
    if cfg!(target_os = "macos") {
        "macos-seatbelt"
    } else if cfg!(target_os = "linux") {
        "linux-unsupported-phase1"
    } else if cfg!(target_os = "windows") {
        "windows-unsupported-phase1"
    } else {
        "unsupported"
    }
}

pub fn is_supported() -> bool {
    cfg!(target_os = "macos")
}

/// Wraps a PTY child command under the active platform sandbox backend.
/// Never wraps `herdr-core` or `holder`. Fails closed when requested on an
/// unsupported platform or when the platform sandbox binary is unavailable.
pub fn wrap_command(
    plan: &SandboxPlan,
    argv: &[String],
    sandbox_bin: Option<&Path>,
) -> Result<WrappedCommand, RpcError> {
    if plan.effective_mode == SandboxMode::Disabled {
        return Ok(WrappedCommand { argv: argv.to_vec(), env_overrides: Vec::new(), backend: "disabled" });
    }
    #[cfg(target_os = "macos")]
    {
        return macos::wrap(plan, argv, sandbox_bin);
    }
    #[cfg(target_os = "linux")]
    {
        return linux::wrap(plan, argv, sandbox_bin);
    }
    #[cfg(target_os = "windows")]
    {
        return windows::wrap(plan, argv, sandbox_bin);
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", target_os = "windows")))]
    {
        let _ = (argv, sandbox_bin);
        Err(crate::orchestration::sandbox::sandbox_unsupported_platform(
            "OS process sandbox is not supported on this platform",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::authority::{EffectivePermissionSnapshot, PermissionRule, PermissionTier, Principal};
    use crate::orchestration::sandbox::{
        KIND_SANDBOX_POLICY_INVALID, KIND_SANDBOX_UNAVAILABLE, KIND_SANDBOX_UNSUPPORTED_PLATFORM, SandboxMode,
        SandboxOptions, SandboxPlan, SandboxRuntimePaths,
    };
    use crate::orchestration::types::ReadOnlyPermissionSnapshot;
    use std::path::PathBuf;

    fn sample_plan(mode: SandboxMode, git_commit: bool, proxy: bool, outbound: bool) -> SandboxPlan {
        let paths = SandboxRuntimePaths {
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
            user_secret_dirs: vec![PathBuf::from("/Users/u/.ssh")],
        };
        let snap = ReadOnlyPermissionSnapshot::new(EffectivePermissionSnapshot {
            principal: Principal::Agent("exec-1".into()),
            active_grant_ids: vec!["g-1".into()],
            max_revocation_epoch: 2,
            effective_rules: vec![
                PermissionRule::new("code:write", "*", PermissionTier::Allow),
                PermissionRule::new("git:commit", "*", PermissionTier::Allow),
                PermissionRule::new("net:outbound", "*", PermissionTier::Allow),
            ],
        });
        SandboxPlan::project(
            &snap,
            &SandboxOptions {
                mode,
                git_commit,
                allow_cargo_window_lock_proxy: proxy,
                allow_outbound_network: outbound,
            },
            &paths,
        )
        .unwrap()
    }

    #[test]
    fn macos_sbpl_enforces_minimal_rules_order_pty_and_zero_mach_lookup() {
        let plan = sample_plan(SandboxMode::WorkspaceWriteOffline, false, true, false);
        let sbpl = macos::render_sbpl(&plan).unwrap();

        assert!(sbpl.contains("(version 1)"));
        assert!(sbpl.contains("(deny default)"));
        assert!(sbpl.contains("(literal \"/\")"));
        assert!(sbpl.contains("(subpath \"/private/etc/ssl\")"));
        assert!(sbpl.contains("(subpath \"/Library/Developer/CommandLineTools\")"));
        assert!(sbpl.contains("(allow file-write* (regex #\"^/dev/(tty|ttys[0-9]+|ptmx)$\"))"));
        assert!(sbpl.contains("(allow file-ioctl  (regex #\"^/dev/(tty|ttys[0-9]+|ptmx)$\"))"));
        assert!(sbpl.contains("(deny mach-lookup (with no-report))"));
        assert!(!sbpl.contains("(allow mach-lookup"));
        assert!(!sbpl.contains("network-outbound"));
        assert!(sbpl.contains("(subpath \"/Volumes/LEGION_PSSD/toolchain/registry\")"));
        assert!(sbpl.contains("(literal \"/Volumes/LEGION_PSSD/toolchain/cargo/window/cargo-window.lock\")"));

        let deny_read_pos = sbpl.find("(deny file-read*").unwrap();
        let role_reallow_pos = sbpl.find("orchestration/roles/r1.md").unwrap();
        assert!(role_reallow_pos > deny_read_pos, "ROLE_FILE re-allow must follow STATE_ROOT deny");

        let allow_write_pos = sbpl.find("(allow file-write*\n  (literal \"/dev/null\")").unwrap();
        let deny_write_pos = sbpl.rfind("(deny file-write*").unwrap();
        assert!(deny_write_pos > allow_write_pos, "worktree .git denies must follow allow file-write*");
        assert!(sbpl[deny_write_pos..].contains("packed-refs.lock"));
        assert!(sbpl[deny_write_pos..].contains("config\\.worktree"));
        assert!(sbpl[deny_write_pos..].contains("hooks"));
    }

    #[test]
    fn macos_sbpl_escaping_and_size_limit_and_missing_binary_fail_closed() {
        assert_eq!(macos::escape_sbpl_literal(Path::new("/tmp/a\"b\\c")).unwrap(), r#"/tmp/a\"b\\c"#);
        assert_eq!(
            macos::escape_sbpl_literal(Path::new("/tmp/bad\nline")).unwrap_err().kind,
            KIND_SANDBOX_POLICY_INVALID
        );

        let mut huge = sample_plan(SandboxMode::ReadOnly, false, false, false);
        huge.allow_read.push(PathBuf::from(format!("/{}", "a".repeat(macos::MAX_SBPL_BYTES))));
        assert_eq!(macos::render_sbpl(&huge).unwrap_err().kind, KIND_SANDBOX_POLICY_INVALID);

        let plan = sample_plan(SandboxMode::WorkspaceWriteOffline, false, true, false);
        let err = macos::wrap(&plan, &["sh".into()], Some(Path::new("/nonexistent/sandbox-exec"))).unwrap_err();
        assert_eq!(err.kind, KIND_SANDBOX_UNAVAILABLE);
        assert_eq!(
            macos::system_python_path_prefix(Some("/conda/bin:/usr/bin:/bin")),
            "/usr/bin:/conda/bin:/usr/bin:/bin"
        );
    }

    #[test]
    fn linux_and_windows_phase1_backends_fail_closed_with_unsupported_platform() {
        let plan = sample_plan(SandboxMode::ReadOnly, false, false, false);
        let argv = vec!["true".into()];
        assert_eq!(linux::wrap(&plan, &argv, None).unwrap_err().kind, KIND_SANDBOX_UNSUPPORTED_PLATFORM);
        assert_eq!(windows::wrap(&plan, &argv, None).unwrap_err().kind, KIND_SANDBOX_UNSUPPORTED_PLATFORM);
    }

    #[test]
    fn disabled_plan_passes_command_through_unwrapped() {
        let plan = sample_plan(SandboxMode::Disabled, false, false, false);
        let argv = vec!["echo".into(), "ok".into()];
        let wrapped = wrap_command(&plan, &argv, None).unwrap();
        assert_eq!(wrapped.backend, "disabled");
        assert_eq!(wrapped.argv, argv);
        assert!(wrapped.env_overrides.is_empty());
    }
}
