//! Offline `torcho config`: inspect optional components without writing unless
//! the user explicitly selects and confirms an enable or disable, and compare
//! or sync logical policy digests (`roles.json`, `.torcho/provisioning.toml`)
//! across peers declared in `~/.config/torcho/config.toml`.
//!
//! Host-local absolute paths and `coordinator.token` are excluded from digests
//! and peer sync payloads.

use super::Out;
use crate::machines::Machine;
use crate::orchestration::config::{
    PolicyBundle, PolicyDigestSummary, SLOT_REPO_PROVISIONING_TOML, SLOT_REPO_ROLES_JSON, SLOT_USER_ROLES_JSON,
    SYNC_HINT, check_peer_digest_match, collect_policy_bundle, diff_digests, load_torcho_config,
    repo_provisioning_path, repo_roles_path, torcho_config_dir, torcho_config_path, user_roles_path,
    validate_peer_name,
};
use crate::rpc::RpcError;
use clap::{Args, Subcommand};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, BufRead, IsTerminal, Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Args)]
pub struct ConfigArgs {
    #[command(subcommand)]
    pub action: Option<ConfigAction>,
}

#[derive(Subcommand)]
pub enum ConfigAction {
    /// List components, declared peers, and local policy digest without writing anything.
    List,
    /// Enable components after backing up any existing state.
    Enable(ComponentArgs),
    /// Disable components by removing managed files or restoring their backup.
    Disable(ComponentArgs),
    /// Print this machine's logical policy digest (roles.json, provisioning.toml).
    Digest(PolicyScopeArgs),
    /// Check or sync logical policy configs across peers in ~/.config/torcho/config.toml.
    Sync(SyncArgs),
    /// Receive and atomically apply a validated logical policy bundle from stdin.
    #[command(hide = true)]
    ApplyBundle(PolicyScopeArgs),
}

#[derive(Args)]
pub struct ComponentArgs {
    /// Component ids to change.
    #[arg(required = true, value_name = "COMPONENT")]
    pub components: Vec<String>,
}

#[derive(Args)]
pub struct PolicyScopeArgs {
    /// Checkout whose .torcho/config/roles.json and .torcho/provisioning.toml are included.
    #[arg(long)]
    pub checkout: Option<PathBuf>,
}

#[derive(Args)]
pub struct SyncArgs {
    /// Peer names to check or sync (defaults to peers in ~/.config/torcho/config.toml).
    pub peers: Vec<String>,
    /// Verify remote digests only and fail closed on drift without writing.
    #[arg(long)]
    pub check: bool,
    /// Preview slots that would change on each peer without writing.
    #[arg(long)]
    pub dry_run: bool,
    /// Local checkout whose .torcho/config/roles.json and .torcho/provisioning.toml are included.
    #[arg(long)]
    pub checkout: Option<PathBuf>,
    /// Remote checkout path for repo-level policy files (required with --checkout).
    #[arg(long)]
    pub remote_checkout: Option<PathBuf>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Skill,
    Sidebar,
    OpenSpec,
    Hooks,
}

#[derive(Clone, Copy)]
struct Spec {
    id: &'static str,
    title: &'static str,
    summary: &'static str,
    recommended: bool,
    kind: Kind,
}

const SPECS: &[Spec] = &[
    Spec {
        id: "torcho-skill",
        title: "torcho skill",
        summary: "Install the built-in torcho supervision skill under $HOME/.agents/skills/torcho.",
        recommended: false,
        kind: Kind::Skill,
    },
    Spec {
        id: "herdr-sidebar",
        title: "Herdr Desktop sidebar",
        summary: "Deploy the bundled sheet-side-roles mod and main-roles layout to the Herdr app config.",
        recommended: false,
        kind: Kind::Sidebar,
    },
    Spec {
        id: "openspec",
        title: "OpenSpec CLI",
        summary: "Recommended spec and task-graph CLI; detected on PATH and installed only when selected.",
        recommended: true,
        kind: Kind::OpenSpec,
    },
    Spec {
        id: "agent-hooks",
        title: "Agent hooks",
        summary: "Read-only observation of existing Pi, Codex, Antigravity CLI, and Claude Code hook configuration.",
        recommended: false,
        kind: Kind::Hooks,
    },
];

const BACKUP_DIR: &str = "backups/config";

struct SidebarAssets {
    script: PathBuf,
    bundle: PathBuf,
}

struct Row {
    spec: &'static Spec,
    state: &'static str,
    target: Option<String>,
    detail: String,
}

impl Row {
    fn installed(&self) -> bool {
        self.state == "installed"
    }

    fn selectable(&self) -> bool {
        !matches!(self.spec.kind, Kind::Hooks)
    }

    fn to_json(&self) -> Value {
        json!({
            "id": self.spec.id,
            "title": self.spec.title,
            "summary": self.spec.summary,
            "recommended": self.spec.recommended,
            "state": self.state,
            "installed": self.installed(),
            "selectable": self.selectable(),
            "target": self.target,
            "detail": self.detail,
        })
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Journal {
    #[serde(default)]
    components: BTreeMap<String, Record>,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct Record {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    backup: Option<String>,
    #[serde(default)]
    restored: bool,
}

struct Outcome {
    component: &'static str,
    action: &'static str,
    ok: bool,
    state: String,
    target: Option<String>,
    detail: String,
    backup: Option<String>,
}

impl Outcome {
    fn to_json(&self) -> Value {
        json!({
            "component": self.component,
            "action": self.action,
            "ok": self.ok,
            "state": self.state,
            "target": self.target,
            "detail": self.detail,
            "backup": self.backup,
        })
    }

    fn line(&self) -> String {
        if self.ok {
            let verb = if self.action == "enable" { "enabled" } else { "disabled" };
            format!("{verb} {}: {}", self.component, self.detail)
        } else {
            format!("error: {}: {}", self.component, self.detail)
        }
    }
}

struct SkillFileState {
    state: &'static str,
}

pub fn run(args: ConfigArgs, json: bool) -> Result<(Option<Out>, i32), RpcError> {
    match args.action {
        Some(ConfigAction::List) => Ok((Some(list()), 0)),
        Some(ConfigAction::Enable(args)) => apply(&args.components, true),
        Some(ConfigAction::Disable(args)) => apply(&args.components, false),
        Some(ConfigAction::Digest(args)) => run_digest(args),
        Some(ConfigAction::Sync(args)) => run_sync(args),
        Some(ConfigAction::ApplyBundle(args)) => run_apply_bundle(args),
        None if json || !io::stdin().is_terminal() || !io::stdout().is_terminal() => Ok((Some(list()), 0)),
        None => interactive(),
    }
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .or_else(|| cfg!(windows).then(|| std::env::var_os("USERPROFILE").filter(|value| !value.is_empty())).flatten())
        .map(PathBuf::from)
}

fn xdg_config_home() -> Option<PathBuf> {
    std::env::var_os("XDG_CONFIG_HOME").filter(|value| !value.is_empty()).map(PathBuf::from)
}

fn resolved_config_dir() -> Option<PathBuf> {
    let xdg = xdg_config_home();
    let home = home_dir();
    torcho_config_dir(xdg.as_deref(), home.as_deref())
}

fn resolved_config_path() -> Option<PathBuf> {
    let xdg = xdg_config_home();
    let home = home_dir();
    torcho_config_path(xdg.as_deref(), home.as_deref())
}

fn skill_global_target() -> Result<PathBuf, RpcError> {
    let Some(home) = home_dir() else {
        return Err(RpcError::new(
            "usage",
            "HOME is unset or empty; cannot resolve $HOME/.agents/skills/torcho",
            "set HOME or run torcho skill install without --global for the project target",
        ));
    };
    Ok(home.join(".agents/skills/torcho"))
}

fn skill_file_states(target: &Path) -> Vec<SkillFileState> {
    crate::skill::managed_files()
        .into_iter()
        .map(|file| {
            let path = target.join(file.path);
            let state = match fs::read(&path) {
                Ok(bytes) if bytes == file.bytes => "matching",
                Ok(_) => "differing",
                Err(error) if error.kind() == io::ErrorKind::NotFound => "missing",
                Err(_) => "unreadable",
            };
            SkillFileState { state }
        })
        .collect()
}

fn install_skill_files(target: &Path) -> Result<(), RpcError> {
    for file in crate::skill::managed_files() {
        let path = target.join(file.path);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|error| {
                RpcError::new("unavailable", format!("cannot create {}: {error}", parent.display()), "check permissions")
            })?;
        }
        fs::write(&path, &file.bytes).map_err(|error| {
            RpcError::new("unavailable", format!("cannot write {}: {error}", path.display()), "check permissions")
        })?;
    }
    Ok(())
}

fn spec(id: &str) -> Option<&'static Spec> {
    SPECS.iter().find(|spec| spec.id == id)
}

fn list() -> Out {
    let rows: Vec<Row> = SPECS.iter().map(status).collect();
    let config_path = resolved_config_path();
    let config_dir = resolved_config_dir();
    let (peers, peers_error) = match config_path.as_deref() {
        Some(path) => match load_torcho_config(path) {
            Ok(cfg) => (cfg.peers, None),
            Err(err) => (Vec::new(), Some(err.message)),
        },
        None => (Vec::new(), None),
    };
    let (policy_digest, policy_error) = match config_dir.as_deref() {
        Some(dir) => match collect_policy_bundle(Some(dir), None) {
            Ok(bundle) => (Some(bundle.digest), None),
            Err(err) => (None, Some(err.message)),
        },
        None => (None, None),
    };
    let value = json!({
        "command": "torcho config",
        "writes": false,
        "components": rows.iter().map(Row::to_json).collect::<Vec<_>>(),
        "peers": peers,
        "policy_digest": policy_digest,
        "peers_error": peers_error,
        "policy_error": policy_error,
    });
    let mut human = String::from(
        "optional components (read-only; enable or disable explicitly, or run in a terminal to select interactively):\n",
    );
    for row in &rows {
        let recommended = if row.spec.recommended { " (recommended)" } else { "" };
        let target = row.target.as_deref().map(|target| format!(" target={target}")).unwrap_or_default();
        human.push_str(&format!("{:<14} {:<11}{recommended}{target}\n  {}\n", row.spec.id, row.state, row.detail));
    }
    if let Some(error) = &peers_error {
        human.push_str(&format!("peers: invalid ({error})\n"));
    } else if !peers.is_empty() {
        human.push_str(&format!("peers: {}\n", peers.join(", ")));
    } else {
        human.push_str("peers: none (declare `peers = [...]` in ~/.config/torcho/config.toml)\n");
    }
    if let Some(digest) = &policy_digest {
        human.push_str(&format!("policy_digest: {digest}\n"));
    } else if let Some(error) = &policy_error {
        human.push_str(&format!("policy_digest: invalid ({error})\n"));
    }
    Out { human, json: value }
}

fn status(spec: &'static Spec) -> Row {
    match spec.kind {
        Kind::Skill => skill_row(spec),
        Kind::Sidebar => sidebar_row(spec),
        Kind::OpenSpec => openspec_row(spec),
        Kind::Hooks => hooks_row(spec),
    }
}

struct Probe {
    source: &'static str,
    path: PathBuf,
    status: &'static str,
    summary: String,
}

fn missing_probe(source: &'static str, path: PathBuf) -> Probe {
    Probe { source, path, status: "missing", summary: String::new() }
}

fn torcho_related(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("torcho") || lower.contains("herdr")
}

fn json_probe(source: &'static str, path: PathBuf, describe: fn(&Value) -> Result<String, String>) -> Probe {
    match fs::read_to_string(&path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => missing_probe(source, path),
        Err(error) => Probe { source, path, status: "unreadable", summary: error.to_string() },
        Ok(text) => match serde_json::from_str::<Value>(&text) {
            Ok(value) => match describe(&value) {
                Ok(summary) => Probe { source, path, status: "ok", summary },
                Err(summary) => Probe { source, path, status: "invalid", summary },
            },
            Err(error) => Probe { source, path, status: "invalid", summary: format!("invalid JSON: {error}") },
        },
    }
}

fn pi_hooks_probe(home: &Path) -> Probe {
    let settings = home.join(".pi/agent/settings.json");
    let extensions = home.join(".pi/agent/extensions");
    if !settings.exists() && !extensions.exists() {
        return missing_probe("Pi", settings);
    }
    let mut parts = Vec::new();
    if settings.exists() {
        match fs::read_to_string(&settings)
            .map_err(|error| error.to_string())
            .and_then(|text| serde_json::from_str::<Value>(&text).map_err(|error| format!("invalid JSON: {error}")))
        {
            Ok(value) => {
                let entries: Vec<&str> = ["packages", "extensions"]
                    .iter()
                    .filter_map(|key| value.get(*key).and_then(Value::as_array))
                    .flatten()
                    .filter_map(Value::as_str)
                    .collect();
                let matches = entries.iter().filter(|entry| torcho_related(*entry)).count();
                parts.push(format!("settings: {} entries, {matches} torcho/herdr matches", entries.len()));
            }
            Err(error) => return Probe { source: "Pi", path: settings, status: "invalid", summary: error },
        }
    }
    if extensions.exists() {
        match fs::read_dir(&extensions) {
            Ok(entries) => {
                let names: Vec<String> = entries
                    .flatten()
                    .filter_map(|entry| entry.file_name().into_string().ok())
                    .filter(|name| !name.starts_with('.'))
                    .collect();
                let matches = names.iter().filter(|name| torcho_related(name.as_str())).count();
                parts.push(format!("extensions: {} entries, {matches} torcho/herdr matches", names.len()));
            }
            Err(error) => {
                return Probe { source: "Pi", path: extensions, status: "unreadable", summary: error.to_string() };
            }
        }
    }
    let path = if settings.exists() { settings } else { extensions };
    Probe { source: "Pi", path, status: "ok", summary: parts.join("; ") }
}

fn collect_hook_commands(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::Object(map) => {
            for (key, item) in map {
                if key.as_str() == "command" {
                    if let Some(command) = item.as_str() {
                        out.push(command.to_string());
                    }
                } else {
                    collect_hook_commands(item, out);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_hook_commands(item, out);
            }
        }
        _ => {}
    }
}

fn describe_hooks(value: &Value) -> Result<String, String> {
    if !value.is_object() {
        return Err("expected a JSON object".to_string());
    }
    let Some(hooks) = value.get("hooks") else {
        return Ok("0 hook entries, 0 commands, 0 torcho/herdr matches".to_string());
    };
    let Some(hooks) = hooks.as_object() else {
        return Err("`hooks` is not a JSON object".to_string());
    };
    let mut commands = Vec::new();
    for group in hooks.values() {
        collect_hook_commands(group, &mut commands);
    }
    let matches = commands.iter().filter(|command| torcho_related(command.as_str())).count();
    Ok(format!("{} hook entries, {} commands, {matches} torcho/herdr matches", hooks.len(), commands.len()))
}

fn agent_row(spec: &'static Spec, probes: Vec<Probe>, noun: &str) -> Row {
    let observed: Vec<&Probe> = probes.iter().filter(|probe| probe.status != "missing").collect();
    if observed.is_empty() {
        return Row {
            spec,
            state: "absent",
            target: None,
            detail: format!("no agent {noun} configuration found under Pi, Codex, Antigravity CLI, or Claude Code"),
        };
    }
    let invalid = probes.iter().any(|probe| matches!(probe.status, "invalid" | "unreadable"));
    let detail = observed
        .iter()
        .map(|probe| format!("{} {}: {}", probe.source, probe.path.display(), probe.summary))
        .collect::<Vec<_>>()
        .join("; ");
    Row {
        spec,
        state: if invalid { "partial" } else { "present" },
        target: observed.first().map(|probe| probe.path.display().to_string()),
        detail: format!("read-only agent {noun} configuration: {detail}"),
    }
}

fn hooks_row(spec: &'static Spec) -> Row {
    let Some(home) = home_dir() else {
        return Row {
            spec,
            state: "unavailable",
            target: None,
            detail: "HOME is unset; cannot resolve agent configuration".into(),
        };
    };
    let probes = vec![
        pi_hooks_probe(&home),
        json_probe("Codex", home.join(".codex/hooks.json"), describe_hooks),
        json_probe("Antigravity CLI", home.join(".gemini/config/hooks.json"), describe_hooks),
        json_probe("Claude Code", home.join(".claude/settings.json"), describe_hooks),
    ];
    agent_row(spec, probes, "hook")
}

fn skill_row(spec: &'static Spec) -> Row {
    let target = match skill_global_target() {
        Ok(target) => target,
        Err(error) => {
            return Row { spec, state: "unavailable", target: None, detail: error.message };
        }
    };
    let files = skill_file_states(&target);
    let matching = files.iter().filter(|file| file.state == "matching").count();
    let missing = files.iter().filter(|file| file.state == "missing").count();
    let bad = files.len() - matching - missing;
    let (state, detail) = if matching == files.len() {
        ("installed", format!("{matching} managed files match the built-in skill"))
    } else if missing == files.len() {
        ("absent", "no managed skill files are installed".into())
    } else {
        ("drift", format!("{matching} matching, {missing} missing, {bad} differing or unreadable"))
    };
    Row { spec, state, target: Some(target.display().to_string()), detail }
}

fn sidebar_row(spec: &'static Spec) -> Row {
    let Some(root) = sidebar_root() else {
        return Row {
            spec,
            state: "unavailable",
            target: None,
            detail: "HOME and HERDR_APP_CONFIG_DIR are unset; cannot resolve the Herdr app config".into(),
        };
    };
    let any = sidebar_present(&root);
    let assets = sidebar_assets();
    let matches = assets.as_ref().is_some_and(|assets| sidebar_matches(&assets.bundle, &root));
    let (state, detail) = if !any {
        ("absent", "no sidebar mod, layout, or main-roles settings found".to_string())
    } else if matches {
        ("installed", "deployed files and settings match the bundled sidebar".to_string())
    } else {
        ("partial", "sidebar files are incomplete or differ from the bundled snapshot".to_string())
    };
    let detail = match &assets {
        Some(_) => detail,
        None if cfg!(windows) => {
            format!("{detail}; the Herdr Desktop sidebar mirror is not implemented on Windows")
        }
        None => {
            format!("{detail}; installer script not found in a repository checkout or herdr-core components directory")
        }
    };
    Row { spec, state, target: Some(root.display().to_string()), detail }
}

fn sidebar_present(root: &Path) -> bool {
    root.join("mods/sheet-side-roles/main.js").is_file()
        || root.join("layouts/main-roles.json").is_file()
        || fs::read(root.join("settings.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .is_some_and(|value| value.get("layouts").and_then(|layouts| layouts.get("main-roles")).is_some())
}

fn openspec_row(spec: &'static Spec) -> Row {
    match find_on_path("openspec") {
        Some(path) => Row {
            spec,
            state: "installed",
            target: Some(path.display().to_string()),
            detail: "OpenSpec CLI found on PATH; torcho uses it for graph and task commands".into(),
        },
        None => Row {
            spec,
            state: "absent",
            target: None,
            detail: "recommended; not found on PATH; select it to run the official OpenSpec installer".into(),
        },
    }
}

fn sidebar_root() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os("HERDR_APP_CONFIG_DIR").filter(|value| !value.is_empty()) {
        return Some(PathBuf::from(dir));
    }
    home_dir().map(|home| home.join(".config/herdr-app"))
}

fn share_base() -> Option<PathBuf> {
    home_dir().map(|home| home.join(".local/share/herdr-core"))
}

fn sidebar_assets() -> Option<SidebarAssets> {
    if let Ok(cwd) = std::env::current_dir()
        && let Some(assets) = search_up(&cwd, repo_assets)
    {
        return Some(assets);
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
        && let Some(assets) = flat_assets(dir).or_else(|| search_up(dir, repo_assets))
    {
        return Some(assets);
    }
    let dir = share_base()?.join("components");
    flat_assets(&dir)
}

fn repo_assets(root: &Path) -> Option<SidebarAssets> {
    let script = root.join("scripts/install-sidebar.sh");
    let bundle = root.join("packaging/herdr-sidebar");
    (script.is_file() && bundle.is_dir()).then_some(SidebarAssets { script, bundle })
}

fn flat_assets(dir: &Path) -> Option<SidebarAssets> {
    let script = dir.join("install-sidebar.sh");
    let bundle = dir.join("herdr-sidebar");
    (script.is_file() && bundle.is_dir()).then_some(SidebarAssets { script, bundle })
}

fn search_up(start: &Path, find: fn(&Path) -> Option<SidebarAssets>) -> Option<SidebarAssets> {
    let mut current = Some(start);
    while let Some(dir) = current {
        if let Some(found) = find(dir) {
            return Some(found);
        }
        current = dir.parent();
    }
    None
}

fn sidebar_matches(bundle: &Path, root: &Path) -> bool {
    let Ok(layout_source) = fs::read(bundle.join("layouts/main-roles.json")) else { return false };
    let Ok(layout_target) = fs::read(root.join("layouts/main-roles.json")) else { return false };
    if layout_source != layout_target {
        return false;
    }
    let fragment = fs::read(bundle.join("settings-fragment.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .and_then(|value| value.get("layouts").and_then(|layouts| layouts.get("main-roles")).cloned());
    let Some(fragment) = fragment else { return false };
    let settings_ok = fs::read(root.join("settings.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
        .and_then(|value| value.get("layouts").and_then(|layouts| layouts.get("main-roles")).cloned())
        .is_some_and(|value| value == fragment);
    settings_ok && tree_matches(&bundle.join("mods/sheet-side-roles"), &root.join("mods/sheet-side-roles"))
}

fn tree_matches(source: &Path, target: &Path) -> bool {
    let mut pending = vec![(source.to_path_buf(), target.to_path_buf())];
    while let Some((source, target)) = pending.pop() {
        let Ok(source_entries) = fs::read_dir(&source) else { return false };
        let Ok(target_entries) = fs::read_dir(&target) else { return false };
        let target_names: BTreeSet<_> = target_entries.flatten().map(|entry| entry.file_name()).collect();
        let mut source_names = BTreeSet::new();
        for entry in source_entries.flatten() {
            let name = entry.file_name();
            source_names.insert(name.clone());
            let source_path = entry.path();
            let target_path = target.join(&name);
            let Ok(meta) = fs::symlink_metadata(&source_path) else { return false };
            if meta.is_dir() {
                if !target_path.is_dir() {
                    return false;
                }
                pending.push((source_path, target_path));
            } else if meta.is_file()
                && !matches!((fs::read(&source_path), fs::read(&target_path)), (Ok(a), Ok(b)) if a == b)
            {
                return false;
            }
        }
        if source_names != target_names {
            return false;
        }
    }
    true
}

fn find_on_path(name: &str) -> Option<PathBuf> {
    let path = std::env::var_os("PATH")?;
    let extensions: &[&str] = if cfg!(windows) { &["exe", "cmd", "bat", "com", ""] } else { &[""] };
    for dir in std::env::split_paths(&path) {
        for extension in extensions {
            let candidate = if extension.is_empty() { dir.join(name) } else { dir.join(format!("{name}.{extension}")) };
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

fn journal_path() -> Option<PathBuf> {
    share_base().map(|base| base.join(BACKUP_DIR).join("state.json"))
}

fn read_journal() -> Journal {
    journal_path()
        .and_then(|path| fs::read(path).ok())
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default()
}

fn write_journal(journal: &Journal) -> Result<(), String> {
    let path = journal_path().ok_or_else(|| "HOME is unset; cannot write the configuration state".to_string())?;
    let parent = path.parent().ok_or_else(|| format!("invalid state path: {}", path.display()))?;
    fs::create_dir_all(parent).map_err(|error| format!("cannot create {}: {error}", parent.display()))?;
    let mut bytes = serde_json::to_vec_pretty(journal).map_err(|error| error.to_string())?;
    bytes.push(b'\n');
    let staging = parent.join(format!(".state.json.tmp.{}", std::process::id()));
    fs::write(&staging, bytes).map_err(|error| format!("cannot write {}: {error}", staging.display()))?;
    fs::rename(&staging, &path).map_err(|error| format!("cannot replace {}: {error}", path.display()))
}

fn stamp() -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    format!("{}-{}-{}", now.as_secs(), now.subsec_millis(), std::process::id())
}

fn fresh_backup_dir() -> Result<PathBuf, String> {
    let base = share_base().ok_or_else(|| "HOME is unset; cannot create a backup directory".to_string())?;
    let dir = base.join(BACKUP_DIR).join(stamp());
    fs::create_dir_all(&dir).map_err(|error| format!("cannot create {}: {error}", dir.display()))?;
    Ok(dir)
}

fn copy_tree(source: &Path, target: &Path) -> io::Result<()> {
    let meta = fs::symlink_metadata(source)?;
    if meta.file_type().is_symlink() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, format!("refusing symlink {}", source.display())));
    }
    if meta.is_dir() {
        fs::create_dir_all(target)?;
        for entry in fs::read_dir(source)? {
            let entry = entry?;
            copy_tree(&entry.path(), &target.join(entry.file_name()))?;
        }
    } else if meta.is_file() {
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(source, target)?;
    }
    Ok(())
}

fn apply(ids: &[String], enable: bool) -> Result<(Option<Out>, i32), RpcError> {
    let mut specs: Vec<&'static Spec> = Vec::new();
    for id in ids {
        let Some(found) = spec(id) else {
            let known: Vec<&str> = SPECS.iter().map(|spec| spec.id).collect();
            return Err(RpcError::new(
                "usage",
                format!("unknown component {id:?}"),
                format!("choose from: {}", known.join(", ")),
            ));
        };
        if !specs.iter().any(|existing| existing.id == found.id) {
            specs.push(found);
        }
    }
    let outcomes: Vec<Outcome> = specs.into_iter().map(|spec| apply_one(spec, enable)).collect();
    let ok = outcomes.iter().all(|outcome| outcome.ok);
    let human = outcomes.iter().map(Outcome::line).collect::<Vec<_>>().join("\n");
    let value = json!({
        "command": "torcho config",
        "action": if enable { "enable" } else { "disable" },
        "ok": ok,
        "results": outcomes.iter().map(Outcome::to_json).collect::<Vec<_>>(),
    });
    Ok((Some(Out { human, json: value }), if ok { 0 } else { 1 }))
}

fn apply_one(spec: &'static Spec, enable: bool) -> Outcome {
    let result = match (spec.kind, enable) {
        (Kind::Skill, true) => enable_skill(),
        (Kind::Skill, false) => disable_skill(),
        (Kind::Sidebar, true) => enable_sidebar(),
        (Kind::Sidebar, false) => disable_sidebar(),
        (Kind::OpenSpec, true) => enable_openspec(),
        (Kind::OpenSpec, false) => disable_openspec(),
        (Kind::Hooks, _) => {
            Err("not managed by torcho-core; observed agent configuration is read-only".to_string())
        }
    };
    let row = status(spec);
    let action = if enable { "enable" } else { "disable" };
    match result {
        Ok((detail, backup)) => Outcome {
            component: spec.id,
            action,
            ok: true,
            state: row.state.to_string(),
            target: row.target,
            detail,
            backup,
        },
        Err(detail) => Outcome {
            component: spec.id,
            action,
            ok: false,
            state: row.state.to_string(),
            target: row.target,
            detail,
            backup: None,
        },
    }
}

fn enable_skill() -> Result<(String, Option<String>), String> {
    let target = skill_global_target().map_err(|error| error.message)?;
    if let Ok(meta) = fs::symlink_metadata(&target) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(format!("{} is not a plain directory; refusing to overwrite it", target.display()));
        }
        let nonempty = fs::read_dir(&target)
            .map_err(|error| format!("cannot read {}: {error}", target.display()))?
            .next()
            .is_some();
        if nonempty {
            let manifest = fs::read(target.join(".verbatim-manifest.json"))
                .ok()
                .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok());
            if manifest.as_ref().and_then(|value| value["command"].as_str()) != Some(crate::skill::COMMAND) {
                return Err(format!(
                    "{} already contains a non-torcho skill; refusing to overwrite existing user files",
                    target.display()
                ));
            }
        }
    }
    for file in crate::skill::managed_files() {
        let path = target.join(file.path);
        if let Ok(meta) = fs::symlink_metadata(&path) {
            if meta.file_type().is_symlink() {
                return Err(format!("{} is a symlink; refusing to write through it", path.display()));
            }
            if !meta.is_file() {
                return Err(format!("{} is not a regular file; refusing to overwrite it", path.display()));
            }
        }
    }
    let files = skill_file_states(&target);
    if !files.is_empty() && files.iter().all(|file| file.state == "matching") {
        return Ok((format!("already installed at {}", target.display()), None));
    }
    let mut backup = None;
    if fs::symlink_metadata(&target).is_ok() {
        let dir = fresh_backup_dir()?.join("torcho-skill");
        copy_tree(&target, &dir).map_err(|error| format!("cannot back up {}: {error}", target.display()))?;
        backup = Some(dir.display().to_string());
    }
    install_skill_files(&target).map_err(|error| error.message)?;
    let detail = match &backup {
        Some(path) => format!("installed global skill at {} (backup: {path})", target.display()),
        None => format!("installed global skill at {}", target.display()),
    };
    Ok((detail, backup))
}

fn disable_skill() -> Result<(String, Option<String>), String> {
    let target = skill_global_target().map_err(|error| error.message)?;
    if fs::symlink_metadata(&target).is_err() {
        return Ok(("already absent".into(), None));
    }
    let mut removable = Vec::new();
    let mut skipped = Vec::new();
    for file in crate::skill::managed_files() {
        let path = target.join(file.path);
        match fs::symlink_metadata(&path) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => skipped.push(format!("{}: {error}", file.path)),
            Ok(meta) if meta.file_type().is_file() => match fs::read(&path) {
                Ok(bytes) if bytes == file.bytes => removable.push(path),
                Ok(_) => skipped.push(format!("{}: modified, left in place", file.path)),
                Err(error) => skipped.push(format!("{}: {error}", file.path)),
            },
            Ok(meta) if meta.file_type().is_symlink() => skipped.push(format!("{}: symlink, left in place", file.path)),
            Ok(_) => skipped.push(format!("{}: not a regular file, left in place", file.path)),
        }
    }
    if removable.is_empty() {
        let detail = if skipped.is_empty() {
            "already absent".to_string()
        } else {
            format!("no matching managed files to remove; left {} paths ({})", skipped.len(), skipped.join(", "))
        };
        return Ok((detail, None));
    }
    let backup = fresh_backup_dir()?.join("torcho-skill");
    copy_tree(&target, &backup).map_err(|error| format!("cannot back up {}: {error}", target.display()))?;
    let mut removed = 0;
    for path in removable {
        match fs::remove_file(&path) {
            Ok(()) => removed += 1,
            Err(error) => skipped.push(format!("{}: {error}", path.display())),
        }
    }
    let _ = fs::remove_dir(target.join("references"));
    let _ = fs::remove_dir(&target);
    let backup_text = backup.display().to_string();
    let detail = if skipped.is_empty() {
        format!("removed {removed} managed files (backup: {backup_text})")
    } else {
        format!(
            "removed {removed} managed files; left {} unmanaged or modified paths ({}) (backup: {backup_text})",
            skipped.len(),
            skipped.join(", ")
        )
    };
    Ok((detail, Some(backup_text)))
}

fn enable_sidebar() -> Result<(String, Option<String>), String> {
    let assets = sidebar_assets().ok_or_else(|| {
        if cfg!(windows) {
            "the Herdr Desktop sidebar mirror is not implemented on Windows".to_string()
        } else {
            "install-sidebar.sh and its herdr-sidebar bundle were not found; install torcho or run from a checkout"
                .to_string()
        }
    })?;
    let Some(root) = sidebar_root() else {
        return Err("HOME and HERDR_APP_CONFIG_DIR are unset; cannot resolve the Herdr app config".to_string());
    };
    if sidebar_matches(&assets.bundle, &root) {
        return Ok((format!("already deployed at {}", root.display()), None));
    }
    let backup_arg = fresh_backup_dir()?.join("herdr-sidebar");
    let output = Command::new("sh")
        .arg(&assets.script)
        .arg(&backup_arg)
        .env("HERDR_SIDEBAR_BUNDLE", &assets.bundle)
        .env_remove("HC_INSTALL_NO_SIDEBAR")
        .output()
        .map_err(|error| format!("cannot run {}: {error}", assets.script.display()))?;
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    if !output.status.success() {
        return Err(format!(
            "install-sidebar.sh failed: {}",
            [stderr.trim(), stdout.trim()].into_iter().filter(|text| !text.is_empty()).collect::<Vec<_>>().join(" | ")
        ));
    }
    if !sidebar_matches(&assets.bundle, &root) {
        return Err(format!("install-sidebar.sh finished but {} does not match the bundled sidebar", root.display()));
    }
    let backup = backup_arg.join("sidebar");
    let backup_text = backup.display().to_string();
    let mut journal = read_journal();
    let existing = journal
        .components
        .get("herdr-sidebar")
        .and_then(|record| record.backup.clone())
        .filter(|path| Path::new(path).join("meta.txt").is_file());
    let recorded = existing.unwrap_or(backup_text);
    journal.components.insert("herdr-sidebar".into(), Record { backup: Some(recorded.clone()), restored: false });
    write_journal(&journal)?;
    let summary = stdout.lines().rev().find(|line| !line.trim().is_empty()).unwrap_or("sidebar deployed");
    Ok((format!("{summary} (backup: {recorded})"), Some(recorded)))
}

fn disable_sidebar() -> Result<(String, Option<String>), String> {
    let root = sidebar_root()
        .ok_or_else(|| "HOME and HERDR_APP_CONFIG_DIR are unset; cannot resolve the Herdr app config".to_string())?;
    let assets = sidebar_assets();
    let mut journal = read_journal();
    let record = journal.components.get("herdr-sidebar").cloned();
    let recorded = record
        .as_ref()
        .and_then(|record| record.backup.clone())
        .filter(|path| Path::new(path).join("meta.txt").is_file());
    let deployed = assets.as_ref().is_some_and(|assets| sidebar_matches(&assets.bundle, &root));
    if record.as_ref().is_some_and(|record| record.restored) && !deployed {
        return Ok(("already restored; nothing written".into(), recorded));
    }
    if recorded.is_none() && !sidebar_present(&root) {
        return Ok(("already absent".into(), None));
    }
    let Some(assets) = assets else {
        return Err(if cfg!(windows) {
            "the Herdr Desktop sidebar mirror is not implemented on Windows".to_string()
        } else {
            "install-sidebar.sh and its herdr-sidebar bundle were not found; cannot restore the sidebar".to_string()
        });
    };
    let backup = recorded
        .or_else(latest_sidebar_backup)
        .ok_or_else(|| "no recorded sidebar backup; refusing to delete user configuration".to_string())?;
    let output = Command::new("sh")
        .arg(&assets.script)
        .arg("--restore")
        .arg(&backup)
        .output()
        .map_err(|error| format!("cannot run {}: {error}", assets.script.display()))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("install-sidebar.sh --restore failed: {}", stderr.trim()));
    }
    journal.components.insert("herdr-sidebar".into(), Record { backup: Some(backup.clone()), restored: true });
    write_journal(&journal)?;
    Ok((format!("restored sidebar state from backup {backup}"), Some(backup)))
}

fn latest_sidebar_backup() -> Option<String> {
    let base = share_base()?.join("backups");
    let mut found: Vec<(SystemTime, String)> = Vec::new();
    let mut push = |path: PathBuf| {
        if path.join("meta.txt").is_file() {
            let time = fs::metadata(&path).and_then(|meta| meta.modified()).unwrap_or(UNIX_EPOCH);
            found.push((time, path.display().to_string()));
        }
    };
    push(base.join("latest-sidebar"));
    for entry in fs::read_dir(&base).ok().into_iter().flatten().flatten() {
        let path = entry.path();
        push(path.join("herdr-sidebar/sidebar"));
        if path.file_name().is_some_and(|name| name == "config") {
            for inner in fs::read_dir(&path).ok().into_iter().flatten().flatten() {
                push(inner.path().join("herdr-sidebar/sidebar"));
            }
        } else {
            push(path);
        }
    }
    found.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
    found.pop().map(|(_, path)| path)
}

fn enable_openspec() -> Result<(String, Option<String>), String> {
    if let Some(path) = find_on_path("openspec") {
        return Ok((format!("already installed at {}", path.display()), None));
    }
    let output = if cfg!(windows) {
        Command::new("powershell")
            .args([
                "-NoProfile",
                "-ExecutionPolicy",
                "Bypass",
                "-Command",
                "irm https://openspec.dev/cli/install.ps1 | iex",
            ])
            .output()
    } else {
        Command::new("sh").args(["-c", "curl -fsSL https://openspec.dev/cli/install.sh | sh"]).output()
    }
    .map_err(|error| format!("cannot run the official OpenSpec installer: {error}"))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(format!("OpenSpec installer failed ({}): {}", output.status, stderr.trim()));
    }
    Ok(("ran the official OpenSpec installer; rerun `torcho config list` to verify the CLI on PATH".into(), None))
}

fn disable_openspec() -> Result<(String, Option<String>), String> {
    if find_on_path("openspec").is_some() {
        return Err(
            "OpenSpec is managed by its own installer; uninstall it with the tool or package manager that installed it"
                .to_string(),
        );
    }
    Ok(("already absent".into(), None))
}

fn run_digest(args: PolicyScopeArgs) -> Result<(Option<Out>, i32), RpcError> {
    let config_dir = resolved_config_dir();
    let bundle = collect_policy_bundle(config_dir.as_deref(), args.checkout.as_deref())?;
    let summary = bundle.summary();
    let mut human = format!("policy_digest: {}\n", summary.digest);
    if summary.slot_digests.is_empty() {
        human.push_str("slots: none\n");
    } else {
        for (slot, digest) in &summary.slot_digests {
            human.push_str(&format!("  {slot}: {digest}\n"));
        }
    }
    let value = json!({
        "command": "torcho config digest",
        "digest": summary.digest,
        "slot_digests": summary.slot_digests,
        "excludes": ["absolute_paths", "coordinator.token"],
    });
    Ok((Some(Out { human, json: value }), 0))
}

fn sh_quote(arg: &str) -> String {
    format!("'{}'", arg.replace('\'', "'\\''"))
}

fn load_machine_entry(peer: &str) -> Option<Machine> {
    let (state_home, _) = crate::platform::data_dirs();
    let session = std::env::var("HC_SESSION").ok().filter(|v| !v.is_empty()).unwrap_or_else(|| "default".into());
    let state_root =
        std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()).map_or(state_home, PathBuf::from);
    let path = state_root.join("herdr-core").join(session).join("machines.json");
    let bytes = fs::read(path).ok()?;
    let machines: Vec<Machine> = serde_json::from_slice(&bytes).ok()?;
    machines.into_iter().find(|machine| machine.name == peer)
}

fn peer_command(peer: &str, remote_cmd: &str) -> Result<Command, RpcError> {
    validate_peer_name(peer)?;
    let (target, via) = match load_machine_entry(peer) {
        Some(machine) => (machine.target, machine.via),
        None => (peer.to_string(), false),
    };
    if let Some(hc_ssh) = std::env::var_os("HC_SSH").filter(|value| !value.is_empty()) {
        let mut cmd = Command::new(hc_ssh);
        cmd.arg(&target).arg(remote_cmd);
        return Ok(cmd);
    }
    if via {
        return crate::platform::via_command(&target, remote_cmd)
            .map_err(|error| RpcError::new("unavailable", format!("peer {peer:?}: {error}"), SYNC_HINT));
    }
    let mut cmd = Command::new("ssh");
    cmd.arg("-T").arg(&target).arg(remote_cmd);
    Ok(cmd)
}

fn remote_policy_cmd(sub: &str, remote_checkout: Option<&Path>) -> String {
    let mut cmd = format!("torcho config {sub} --json");
    if let Some(path) = remote_checkout {
        cmd.push_str(" --checkout ");
        cmd.push_str(&sh_quote(&path.to_string_lossy()));
    }
    cmd
}

fn fetch_remote_digest(peer: &str, remote_checkout: Option<&Path>) -> Result<PolicyDigestSummary, RpcError> {
    let remote_cmd = remote_policy_cmd("digest", remote_checkout);
    let output = peer_command(peer, &remote_cmd)?
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .map_err(|error| RpcError::new("unavailable", format!("peer {peer:?} unreachable: {error}"), SYNC_HINT))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = stderr.trim();
        return Err(RpcError::new(
            "unavailable",
            format!(
                "peer {peer:?} digest failed ({}){}",
                output.status,
                if detail.is_empty() { String::new() } else { format!(": {detail}") }
            ),
            SYNC_HINT,
        ));
    }
    let parsed: Value = serde_json::from_slice(&output.stdout).map_err(|error| {
        RpcError::new("invalid_config", format!("peer {peer:?} returned invalid digest JSON: {error}"), SYNC_HINT)
    })?;
    let digest = parsed
        .get("digest")
        .and_then(Value::as_str)
        .ok_or_else(|| RpcError::new("invalid_config", format!("peer {peer:?} digest JSON missing `digest`"), SYNC_HINT))?
        .to_string();
    let slot_digests: BTreeMap<String, String> = serde_json::from_value(
        parsed.get("slot_digests").cloned().unwrap_or_else(|| json!({})),
    )
    .map_err(|error| {
        RpcError::new(
            "invalid_config",
            format!("peer {peer:?} returned invalid `slot_digests`: {error}"),
            SYNC_HINT,
        )
    })?;
    Ok(PolicyDigestSummary { digest, slot_digests })
}

fn push_bundle_to_peer(peer: &str, bundle: &PolicyBundle, remote_checkout: Option<&Path>) -> Result<Value, RpcError> {
    let remote_cmd = remote_policy_cmd("apply-bundle", remote_checkout);
    let payload = serde_json::to_vec(bundle)
        .map_err(|error| RpcError::internal(format!("cannot serialize policy bundle: {error}")))?;
    let mut child = peer_command(peer, &remote_cmd)?
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| RpcError::new("unavailable", format!("peer {peer:?} unreachable: {error}"), SYNC_HINT))?;
    if let Some(mut stdin) = child.stdin.take() {
        stdin.write_all(&payload).map_err(|error| {
            RpcError::new("unavailable", format!("cannot send policy bundle to peer {peer:?}: {error}"), SYNC_HINT)
        })?;
    }
    let output = child.wait_with_output().map_err(|error| {
        RpcError::new("unavailable", format!("peer {peer:?} sync failed: {error}"), SYNC_HINT)
    })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = stderr.trim();
        return Err(RpcError::new(
            "unavailable",
            format!(
                "peer {peer:?} apply-bundle failed ({}){}",
                output.status,
                if detail.is_empty() { String::new() } else { format!(": {detail}") }
            ),
            SYNC_HINT,
        ));
    }
    let parsed: Value = serde_json::from_slice(&output.stdout).map_err(|error| {
        RpcError::new(
            "invalid_config",
            format!("peer {peer:?} returned invalid apply-bundle JSON: {error}"),
            SYNC_HINT,
        )
    })?;
    let remote_digest = parsed.get("digest").and_then(Value::as_str).unwrap_or_default();
    if parsed.get("ok").and_then(Value::as_bool) != Some(true) || remote_digest != bundle.digest {
        return Err(RpcError::new(
            "config_drift",
            format!(
                "peer {peer:?} post-sync digest mismatch (expected {}, observed {remote_digest})",
                bundle.digest
            ),
            SYNC_HINT,
        ));
    }
    Ok(parsed)
}

fn run_sync(args: SyncArgs) -> Result<(Option<Out>, i32), RpcError> {
    let config_path = resolved_config_path().ok_or_else(|| {
        RpcError::new(
            "usage",
            "HOME and XDG_CONFIG_HOME are unset; cannot resolve ~/.config/torcho/config.toml",
            "set HOME or XDG_CONFIG_HOME",
        )
    })?;
    let config = load_torcho_config(&config_path)?;
    let peers: Vec<String> = if args.peers.is_empty() {
        config.peers
    } else {
        for peer in &args.peers {
            validate_peer_name(peer)?;
        }
        args.peers
    };
    if args.checkout.is_some() && args.remote_checkout.is_none() && !peers.is_empty() {
        return Err(RpcError::new(
            "usage",
            "--checkout requires --remote-checkout so host-local paths are never assumed on a peer",
            "pass --remote-checkout <peer-repo-path>, or omit --checkout to sync user-level roles.json only",
        ));
    }
    if peers.is_empty() {
        let value = json!({
            "command": "torcho config sync",
            "ok": true,
            "status": "no_peers",
            "peers": [],
        });
        let human = format!("no peers declared in {} (nothing to sync)", config_path.display());
        return Ok((Some(Out { human, json: value }), 0));
    }

    let config_dir = resolved_config_dir();
    let local_bundle = collect_policy_bundle(config_dir.as_deref(), args.checkout.as_deref())?;
    let local_summary = local_bundle.summary();

    let mut results = Vec::new();
    let mut lines = Vec::new();
    let mut all_ok = true;
    let mut first_drift: Option<RpcError> = None;

    for peer in &peers {
        let remote = match fetch_remote_digest(peer, args.remote_checkout.as_deref()) {
            Ok(summary) => summary,
            Err(error) => {
                all_ok = false;
                lines.push(format!("{peer}: error ({})", error.message));
                results.push(json!({
                    "peer": peer,
                    "ok": false,
                    "state": "error",
                    "error": error.message,
                }));
                continue;
            }
        };
        let Some(drift) = diff_digests(&local_summary, &remote, peer) else {
            lines.push(format!("{peer}: in_sync ({})", &local_summary.digest[..local_summary.digest.len().min(12)]));
            results.push(json!({
                "peer": peer,
                "ok": true,
                "state": "in_sync",
                "local_digest": local_summary.digest,
                "remote_digest": remote.digest,
                "differing_slots": [],
            }));
            continue;
        };
        if args.check {
            all_ok = false;
            let err = check_peer_digest_match(&local_summary, &remote, peer).expect_err("diff_digests was Some");
            lines.push(format!("{peer}: drift [{}] (hint: {SYNC_HINT})", drift.differing_slots.join(", ")));
            results.push(json!({
                "peer": peer,
                "ok": false,
                "state": "drift",
                "local_digest": drift.local_digest,
                "remote_digest": drift.remote_digest,
                "differing_slots": drift.differing_slots,
                "hint": SYNC_HINT,
            }));
            if first_drift.is_none() {
                first_drift = Some(err);
            }
            continue;
        }
        if args.dry_run {
            lines.push(format!("{peer}: would_sync [{}]", drift.differing_slots.join(", ")));
            results.push(json!({
                "peer": peer,
                "ok": true,
                "state": "dry_run",
                "local_digest": drift.local_digest,
                "remote_digest": drift.remote_digest,
                "would_sync": drift.differing_slots,
            }));
            continue;
        }
        match push_bundle_to_peer(peer, &local_bundle, args.remote_checkout.as_deref()) {
            Ok(applied) => {
                lines.push(format!("{peer}: synced [{}]", drift.differing_slots.join(", ")));
                results.push(json!({
                    "peer": peer,
                    "ok": true,
                    "state": "synced",
                    "local_digest": local_bundle.digest,
                    "remote_digest": applied["digest"],
                    "synced_slots": drift.differing_slots,
                }));
            }
            Err(error) => {
                all_ok = false;
                lines.push(format!("{peer}: error ({})", error.message));
                results.push(json!({
                    "peer": peer,
                    "ok": false,
                    "state": "error",
                    "error": error.message,
                }));
            }
        }
    }

    if args.check
        && let Some(err) = first_drift
    {
        return Err(err);
    }

    let value = json!({
        "command": "torcho config sync",
        "ok": all_ok,
        "check": args.check,
        "dry_run": args.dry_run,
        "local_digest": local_bundle.digest,
        "excludes": ["absolute_paths", "coordinator.token"],
        "results": results,
    });
    Ok((Some(Out { human: lines.join("\n"), json: value }), if all_ok { 0 } else { 1 }))
}

fn slot_target_path(slot: &str, config_dir: &Path, checkout: Option<&Path>) -> Option<PathBuf> {
    match slot {
        SLOT_USER_ROLES_JSON => Some(user_roles_path(config_dir)),
        SLOT_REPO_ROLES_JSON => checkout.map(repo_roles_path),
        SLOT_REPO_PROVISIONING_TOML => checkout.map(repo_provisioning_path),
        _ => None,
    }
}

fn backup_file_if_present(path: &Path, backup_root: &mut Option<PathBuf>, slot: &str) -> Result<(), RpcError> {
    match fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => {
            return Err(RpcError::new(
                "unavailable",
                format!("cannot inspect {}: {error}", path.display()),
                "check path permissions and retry",
            ));
        }
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(RpcError::new(
                "invalid_config",
                format!("{} is a symlink; refusing to overwrite through a symlink", path.display()),
                "replace it with a regular file before syncing",
            ));
        }
        Ok(_) => {}
    }
    let dir = match backup_root {
        Some(existing) => existing.clone(),
        None => {
            let created = fresh_backup_dir().map_err(|msg| RpcError::new("unavailable", msg, "check permissions"))?;
            let policy = created.join("policy");
            fs::create_dir_all(&policy).map_err(|error| {
                RpcError::new("unavailable", format!("cannot create {}: {error}", policy.display()), "check permissions")
            })?;
            *backup_root = Some(policy.clone());
            policy
        }
    };
    fs::copy(path, dir.join(slot)).map_err(|error| {
        RpcError::new("unavailable", format!("cannot back up {}: {error}", path.display()), "check permissions")
    })?;
    Ok(())
}

fn write_atomic_text(path: &Path, text: &str) -> Result<(), RpcError> {
    let parent = path.parent().ok_or_else(|| RpcError::internal(format!("invalid path: {}", path.display())))?;
    fs::create_dir_all(parent).map_err(|error| {
        RpcError::new("unavailable", format!("cannot create {}: {error}", parent.display()), "check permissions")
    })?;
    let staging = parent.join(format!(
        ".{}.tmp.{}",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("policy"),
        std::process::id()
    ));
    fs::write(&staging, text.as_bytes()).map_err(|error| {
        RpcError::new("unavailable", format!("cannot write {}: {error}", staging.display()), "check permissions")
    })?;
    fs::rename(&staging, path).map_err(|error| {
        let _ = fs::remove_file(&staging);
        RpcError::new("unavailable", format!("cannot replace {}: {error}", path.display()), "check permissions")
    })
}

fn run_apply_bundle(args: PolicyScopeArgs) -> Result<(Option<Out>, i32), RpcError> {
    let mut input = String::new();
    io::stdin().read_to_string(&mut input).map_err(|error| {
        RpcError::new("usage", format!("cannot read policy bundle from stdin: {error}"), SYNC_HINT)
    })?;
    let raw: PolicyBundle = serde_json::from_str(&input).map_err(|error| {
        RpcError::new("invalid_config", format!("invalid policy bundle JSON: {error}"), SYNC_HINT)
    })?;
    let bundle = raw.validate(args.checkout.is_some())?;
    let config_dir = resolved_config_dir().ok_or_else(|| {
        RpcError::new(
            "usage",
            "HOME and XDG_CONFIG_HOME are unset; cannot resolve target policy directory",
            "set HOME or XDG_CONFIG_HOME",
        )
    })?;

    let scope_slots: &[&str] = if args.checkout.is_some() {
        &[SLOT_USER_ROLES_JSON, SLOT_REPO_ROLES_JSON, SLOT_REPO_PROVISIONING_TOML]
    } else {
        &[SLOT_USER_ROLES_JSON]
    };

    let mut backup_root: Option<PathBuf> = None;
    let mut changed = Vec::new();

    for slot in scope_slots {
        let Some(target) = slot_target_path(slot, &config_dir, args.checkout.as_deref()) else { continue };
        match bundle.slots.get(*slot) {
            Some(content) => {
                let existing = match fs::symlink_metadata(&target) {
                    Ok(meta) if meta.file_type().is_symlink() => {
                        return Err(RpcError::new(
                            "invalid_config",
                            format!("{} is a symlink; refusing to overwrite through a symlink", target.display()),
                            "replace it with a regular file before syncing",
                        ));
                    }
                    Ok(_) => fs::read_to_string(&target).ok(),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                    Err(error) => {
                        return Err(RpcError::new(
                            "unavailable",
                            format!("cannot inspect {}: {error}", target.display()),
                            "check path permissions",
                        ));
                    }
                };
                if existing.as_deref() == Some(content.as_str()) {
                    continue;
                }
                backup_file_if_present(&target, &mut backup_root, slot)?;
                write_atomic_text(&target, content)?;
                changed.push((*slot).to_string());
            }
            None => {
                if fs::symlink_metadata(&target).is_ok() {
                    backup_file_if_present(&target, &mut backup_root, slot)?;
                    fs::remove_file(&target).map_err(|error| {
                        RpcError::new(
                            "unavailable",
                            format!("cannot remove {}: {error}", target.display()),
                            "check path permissions",
                        )
                    })?;
                    changed.push((*slot).to_string());
                }
            }
        }
    }

    let after = collect_policy_bundle(Some(&config_dir), args.checkout.as_deref())?;
    check_peer_digest_match(&bundle.summary(), &after.summary(), "local")?;
    let backup = backup_root.map(|path| path.display().to_string());
    let value = json!({
        "command": "torcho config apply-bundle",
        "ok": true,
        "digest": after.digest,
        "slot_digests": after.slot_digests,
        "changed": changed,
        "backup": backup,
    });
    let human = format!("applied policy bundle (digest={})", after.digest);
    Ok((Some(Out { human, json: value }), 0))
}

fn interactive() -> Result<(Option<Out>, i32), RpcError> {
    let rows: Vec<Row> = SPECS.iter().map(status).collect();
    let mut selected: Vec<bool> = rows.iter().map(Row::installed).collect();
    let stdin = io::stdin();
    let mut input = stdin.lock();
    loop {
        println!("Optional torcho components (nothing is written until you confirm):");
        for (index, (row, on)) in rows.iter().zip(&selected).enumerate() {
            let mark = if row.selectable() { if *on { "x" } else { " " } } else { "-" };
            let recommended = if row.spec.recommended { " (recommended)" } else { "" };
            let target = row.target.as_deref().map(|target| format!(" target={target}")).unwrap_or_default();
            println!(
                "  [{mark}] {} {:<14} {:<11}{recommended}{target}\n       {}",
                index + 1,
                row.spec.id,
                row.state,
                row.detail
            );
        }
        print!("Toggle numbers (space separated), Enter to review changes, q to quit: ");
        io::stdout().flush().map_err(io_error)?;
        let mut line = String::new();
        if input.read_line(&mut line).map_err(io_error)? == 0 {
            println!();
            return Ok((None, 0));
        }
        let choice = line.trim();
        if matches!(choice, "q" | "quit") {
            println!("cancelled; nothing written");
            return Ok((None, 0));
        }
        if choice.is_empty() {
            break;
        }
        for token in choice.split_whitespace() {
            match token.parse::<usize>() {
                Ok(number) if (1..=rows.len()).contains(&number) => {
                    let index = number - 1;
                    if rows[index].selectable() {
                        selected[index] = !selected[index];
                    } else {
                        println!("{} is reported only and cannot be toggled", rows[index].spec.id);
                    }
                }
                _ => println!("unknown selection {token}"),
            }
        }
    }
    let mut changes: Vec<(&'static Spec, bool)> = Vec::new();
    for (index, row) in rows.iter().enumerate() {
        if selected[index] && !row.installed() {
            changes.push((row.spec, true));
        } else if !selected[index] && row.installed() {
            changes.push((row.spec, false));
        }
    }
    if changes.is_empty() {
        println!("no changes.");
        return Ok((None, 0));
    }
    println!("Changes:");
    for (spec, enable) in &changes {
        println!("  {} {}", if *enable { "enable" } else { "disable" }, spec.id);
    }
    print!("Apply these changes? [y/N] ");
    io::stdout().flush().map_err(io_error)?;
    let mut answer = String::new();
    if input.read_line(&mut answer).map_err(io_error)? == 0 {
        println!();
        println!("cancelled; nothing written");
        return Ok((None, 0));
    }
    if !matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
        println!("cancelled; nothing written");
        return Ok((None, 0));
    }
    let outcomes: Vec<Outcome> = changes.into_iter().map(|(spec, enable)| apply_one(spec, enable)).collect();
    let ok = outcomes.iter().all(|outcome| outcome.ok);
    for outcome in &outcomes {
        println!("{}", outcome.line());
    }
    Ok((None, if ok { 0 } else { 1 }))
}

fn io_error(error: io::Error) -> RpcError {
    RpcError::new(
        "unavailable",
        format!("cannot read the terminal: {error}"),
        "run non-interactively with `torcho config list`",
    )
}
