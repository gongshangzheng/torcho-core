//! macOS Seatbelt (`/usr/bin/sandbox-exec`) SBPL generator and command wrapper.
//! Encodes the M1-M6 converged minimal profile: zero default `mach-lookup`,
//! PTY `file-write*`/`file-ioctl`, single-file `ROLE_FILE` re-allow after
//! `STATE_ROOT` deny, unconditional linked-worktree `.git` protection, and D4
//! system-python `PATH` prefix when proxying `cargo-window.lock`.

use super::WrappedCommand;
use crate::orchestration::sandbox::{SandboxMode, SandboxPlan, sandbox_policy_invalid, sandbox_unavailable};
use crate::rpc::RpcError;
use std::fmt::Write as _;
use std::path::Path;

pub const SANDBOX_EXEC_PATH: &str = "/usr/bin/sandbox-exec";
pub const MAX_SBPL_BYTES: usize = 65_535;
pub const PTY_REGEX: &str = r#"^/dev/(tty|ttys[0-9]+|ptmx)$"#;

pub fn escape_sbpl_literal(path: &Path) -> Result<String, RpcError> {
    let raw = path.to_str().ok_or_else(|| sandbox_policy_invalid("SBPL path is not valid UTF-8"))?;
    if raw.is_empty() {
        return Err(sandbox_policy_invalid("SBPL path must be non-empty"));
    }
    if raw.chars().any(|c| c == '\0' || c == '\n' || c == '\r' || c.is_control()) {
        return Err(sandbox_policy_invalid(format!("SBPL path {raw:?} contains control characters")));
    }
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            other => out.push(other),
        }
    }
    Ok(out)
}

/// D4 helper: puts `/usr/bin` ahead of conda Python so `cargo-window-lock`
/// proxy scripts execute under Apple system `/usr/bin/python3` without exposing conda.
pub fn system_python_path_prefix(current_path: Option<&str>) -> String {
    match current_path.filter(|s| !s.is_empty()) {
        Some(existing) => format!("/usr/bin:{existing}"),
        None => "/usr/bin:/bin:/usr/sbin:/sbin".into(),
    }
}

fn is_single_file_rule(path: &Path) -> bool {
    path == Path::new("/dev/null")
        || path.file_name().is_some_and(|name| {
            name == "cargo-window.lock"
                || name == "coordinator.token"
                || name == ".git"
                || name == "packed-refs"
                || name == "packed-refs.lock"
        })
}

pub fn render_sbpl(plan: &SandboxPlan) -> Result<String, RpcError> {
    if plan.effective_mode == SandboxMode::Disabled {
        return Err(sandbox_policy_invalid("cannot render SBPL for disabled sandbox mode"));
    }

    let mut out = String::with_capacity(2048);
    let _ = writeln!(out, "(version 1)");
    let _ = writeln!(out, "(deny default)");
    // Explicit no-report deny prevents macOS logd/bootstrap IPC stalls during libcurl/CFPrefs init.
    let _ = writeln!(out, "(deny mach-lookup (with no-report))");
    let _ = writeln!(out);
    let _ = writeln!(out, "(allow process-exec process-fork)");
    let _ = writeln!(out, "(allow signal (target self))");
    let _ = writeln!(out, "(allow sysctl-read)");
    let _ = writeln!(out, "(allow file-read-metadata)");
    let _ = writeln!(out);
    let _ = writeln!(out, "(allow file-write* (regex #\"{PTY_REGEX}\"))");
    let _ = writeln!(out, "(allow file-ioctl  (regex #\"{PTY_REGEX}\"))");
    let _ = writeln!(out);

    let _ = writeln!(out, "(allow file-map-executable");
    for base in ["/System", "/usr", "/bin", "/sbin", "/Library/Developer/CommandLineTools", "/opt/homebrew"] {
        let _ = writeln!(out, "  (subpath \"{base}\")");
    }
    for path in &plan.allow_read {
        let escaped = escape_sbpl_literal(path)?;
        let _ = writeln!(out, "  (subpath \"{escaped}\")");
    }
    let _ = writeln!(out, ")");
    let _ = writeln!(out);

    let _ = writeln!(out, "(allow file-read*");
    let _ = writeln!(out, "  (literal \"/\")");
    for base in [
        "/System",
        "/usr",
        "/bin",
        "/sbin",
        "/Library/Developer/CommandLineTools",
        "/opt/homebrew",
        "/dev",
        "/private/etc/ssl",
    ] {
        let _ = writeln!(out, "  (subpath \"{base}\")");
    }
    for path in &plan.allow_read {
        let escaped = escape_sbpl_literal(path)?;
        let _ = writeln!(out, "  (subpath \"{escaped}\")");
    }
    let _ = writeln!(out, ")");
    let _ = writeln!(out);

    if !plan.deny_read.is_empty() {
        let _ = writeln!(out, "(deny file-read*");
        for path in &plan.deny_read {
            let escaped = escape_sbpl_literal(path)?;
            let kind = if is_single_file_rule(path) { "literal" } else { "subpath" };
            let _ = writeln!(out, "  ({kind} \"{escaped}\")");
        }
        let _ = writeln!(out, ")");
    }
    if !plan.reallow_read_files.is_empty() || !plan.reallow_read_dirs.is_empty() {
        let _ = writeln!(out, "(allow file-read*");
        for path in &plan.reallow_read_files {
            let escaped = escape_sbpl_literal(path)?;
            let _ = writeln!(out, "  (literal \"{escaped}\")");
        }
        for path in &plan.reallow_read_dirs {
            let escaped = escape_sbpl_literal(path)?;
            let _ = writeln!(out, "  (subpath \"{escaped}\")");
        }
        let _ = writeln!(out, ")");
    }
    let _ = writeln!(out);

    if plan.allow_outbound_network {
        let _ = writeln!(out, "(allow network-outbound)");
        let _ = writeln!(out);
    }

    let _ = writeln!(out, "(allow file-write*");
    for path in &plan.allow_write {
        let escaped = escape_sbpl_literal(path)?;
        let kind = if is_single_file_rule(path) { "literal" } else { "subpath" };
        let _ = writeln!(out, "  ({kind} \"{escaped}\")");
    }
    let _ = writeln!(out, ")");
    let _ = writeln!(out);

    // Unconditional post-allow write protection (linked worktree .git, hooks, config, packed-refs).
    let _ = writeln!(out, "(deny file-write*");
    for path in &plan.deny_write {
        let escaped = escape_sbpl_literal(path)?;
        let kind = if is_single_file_rule(path) { "literal" } else { "subpath" };
        let _ = writeln!(out, "  ({kind} \"{escaped}\")");
    }
    for regex in &plan.deny_write_regexes {
        let _ = writeln!(out, "  (regex #\"{regex}\")");
    }
    let _ = writeln!(out, ")");

    if out.len() >= MAX_SBPL_BYTES {
        return Err(sandbox_policy_invalid(format!(
            "rendered SBPL profile length {} reaches limit {MAX_SBPL_BYTES}",
            out.len()
        )));
    }
    Ok(out)
}

pub fn wrap(plan: &SandboxPlan, argv: &[String], sandbox_bin: Option<&Path>) -> Result<WrappedCommand, RpcError> {
    if argv.is_empty() {
        return Err(sandbox_policy_invalid("sandboxed command argv must be non-empty"));
    }
    let bin = sandbox_bin.unwrap_or_else(|| Path::new(SANDBOX_EXEC_PATH));
    if !bin.is_file() {
        return Err(sandbox_unavailable(format!("sandbox executable {} is missing", bin.display())));
    }
    let profile = render_sbpl(plan)?;
    let mut wrapped = Vec::with_capacity(argv.len() + 4);
    wrapped.push(bin.display().to_string());
    wrapped.push("-p".into());
    wrapped.push(profile);
    wrapped.push("--".into());
    wrapped.extend(argv.iter().cloned());

    let uses_proxy_lock =
        plan.allow_write.iter().any(|p| p.file_name().is_some_and(|name| name == "cargo-window.lock"));
    let env_overrides = if uses_proxy_lock {
        vec![("PATH".into(), system_python_path_prefix(std::env::var("PATH").ok().as_deref()))]
    } else {
        Vec::new()
    };

    Ok(WrappedCommand { argv: wrapped, env_overrides, backend: "macos-seatbelt" })
}
