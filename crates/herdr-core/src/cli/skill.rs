//! Offline `torcho config skill` commands: materialize the built-in skill or
//! verify an installed tree read-only. Neither path resolves core paths or connects.

use super::Out;
use crate::rpc::RpcError;
use clap::{Args, Subcommand};
use serde_json::json;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

#[derive(Subcommand)]
pub enum SkillAction {
    /// Materialize the built-in torcho skill into the project or global skill directory.
    Install(SkillTargetArgs),
    /// Verify an installed torcho skill against the built-in sources without writing.
    Check(SkillTargetArgs),
}

#[derive(Args)]
pub struct SkillTargetArgs {
    /// Use the global skill directory ($HOME/.agents/skills/torcho; USERPROFILE on Windows when HOME is unset) instead of the current project's .pi/skills/torcho.
    #[arg(long)]
    pub global: bool,
}

pub fn run(action: SkillAction, _json: bool, full: bool) -> Result<(Option<Out>, i32), RpcError> {
    match action {
        SkillAction::Install(args) => install(args),
        SkillAction::Check(args) => check(args, full),
    }
}

fn resolve(global: bool) -> Result<(PathBuf, &'static str), RpcError> {
    if global {
        let home = std::env::var_os("HOME").filter(|value| !value.is_empty()).or_else(|| {
            cfg!(windows).then(|| std::env::var_os("USERPROFILE").filter(|value| !value.is_empty())).flatten()
        });
        let Some(home) = home else {
            return Err(if cfg!(windows) {
                RpcError::new(
                    "usage",
                    "HOME and USERPROFILE are unset or empty; cannot resolve the global skill directory",
                    "set HOME or USERPROFILE, or run torcho config skill install without --global for the project target",
                )
            } else {
                RpcError::new(
                    "usage",
                    "HOME is unset or empty; cannot resolve $HOME/.agents/skills/torcho",
                    "set HOME or run torcho config skill install without --global for the project target",
                )
            });
        };
        return Ok((PathBuf::from(home).join(".agents/skills/torcho"), "global"));
    }
    let cwd = std::env::current_dir().map_err(|e| {
        RpcError::new(
            "unavailable",
            format!("cannot resolve the current directory: {e}"),
            "run from a project directory",
        )
    })?;
    Ok((cwd.join(".pi/skills/torcho"), "project"))
}

fn write_error(path: &Path, error: &std::io::Error) -> RpcError {
    RpcError::new(
        "unavailable",
        format!("cannot write {}: {error}", path.display()),
        "check the path permissions and parent directories, then retry",
    )
}

fn install(args: SkillTargetArgs) -> Result<(Option<Out>, i32), RpcError> {
    let (target, scope) = resolve(args.global)?;
    let files = crate::skill::managed_files();
    for file in &files {
        let path = target.join(file.path);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| write_error(parent, &e))?;
        }
        std::fs::write(&path, &file.bytes).map_err(|e| write_error(&path, &e))?;
    }
    let paths: Vec<&str> = files.iter().map(|file| file.path).collect();
    let value = json!({
        "command": crate::skill::COMMAND,
        "scope": scope,
        "target": target.display().to_string(),
        "files": paths,
    });
    let human = format!("installed torcho skill ({scope}) at {}\nfiles: {}", target.display(), paths.join(", "));
    Ok((Some(Out { human, json: value }), 0))
}

fn unexpected_files(target: &Path, managed: &BTreeSet<&str>) -> Vec<String> {
    fn walk(root: &Path, dir: &Path, managed: &BTreeSet<&str>, extra: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else { return };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(kind) = entry.file_type() else { continue };
            if kind.is_dir() {
                walk(root, &path, managed, extra);
                continue;
            }
            let Ok(relative) = path.strip_prefix(root) else { continue };
            let relative = relative.to_string_lossy().replace('\\', "/");
            if !managed.contains(relative.as_str()) {
                extra.push(relative);
            }
        }
    }
    let mut extra = Vec::new();
    walk(target, target, managed, &mut extra);
    extra.sort();
    extra
}

fn check(args: SkillTargetArgs, full: bool) -> Result<(Option<Out>, i32), RpcError> {
    let (target, scope) = resolve(args.global)?;
    let managed_files = crate::skill::managed_files();
    let managed: BTreeSet<&str> = managed_files.iter().map(|file| file.path).collect();
    let mut entries = Vec::new();
    let mut differences = Vec::new();
    for file in &managed_files {
        let path = target.join(file.path);
        let (state, detail) = match std::fs::read(&path) {
            Ok(bytes) if bytes == file.bytes => ("matching", None),
            Ok(_) => ("differing", None),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => ("missing", None),
            Err(error) => ("unreadable", Some(error.to_string())),
        };
        entries.push(json!({"path": file.path, "state": state, "detail": detail}));
        if state != "matching" {
            differences.push(json!({"path": file.path, "state": state, "detail": detail}));
        }
    }
    for path in unexpected_files(&target, &managed) {
        let entry = json!({"path": path, "state": "unexpected", "detail": null});
        entries.push(entry.clone());
        differences.push(entry);
    }
    let ok = differences.is_empty();
    let summary = format!("{} torcho skill ({scope}) at {}", if ok { "ok" } else { "drift" }, target.display());
    if full {
        let value = json!({
            "target": target.display().to_string(),
            "scope": scope,
            "ok": ok,
            "files": entries,
            "differences": differences,
        });
        let mut human = format!("{summary}\n");
        for entry in value["files"].as_array().into_iter().flatten() {
            let path = entry["path"].as_str().unwrap_or_default();
            let state = entry["state"].as_str().unwrap_or_default();
            match entry["detail"].as_str() {
                Some(detail) => human.push_str(&format!("{path}: {state} ({detail})\n")),
                None => human.push_str(&format!("{path}: {state}\n")),
            }
        }
        return Ok((Some(Out { human, json: value }), if ok { 0 } else { 1 }));
    }
    let mut human = summary.clone();
    for entry in &differences {
        let path = entry["path"].as_str().unwrap_or_default();
        let state = entry["state"].as_str().unwrap_or_default();
        match entry["detail"].as_str() {
            Some(detail) => human.push_str(&format!("\n{path}: {state} ({detail})")),
            None => human.push_str(&format!("\n{path}: {state}")),
        }
    }
    let value = json!({
        "target": target.display().to_string(),
        "scope": scope,
        "ok": ok,
        "summary": summary,
        "differences": differences,
    });
    Ok((Some(Out { human, json: value }), if ok { 0 } else { 1 }))
}
