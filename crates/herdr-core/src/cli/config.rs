//! Offline `torcho config`: inspect optional components without writing unless
//! the user explicitly selects and confirms an enable or disable, and compare
//! or sync logical policy digests (`roles.json`, `.torcho/provisioning.toml`)
//! across peers declared in `~/.config/torcho/config.toml`.
//!
//! Host-local absolute paths and `coordinator.token` are excluded from digests
//! and peer sync payloads.

mod sync;

use super::Out;
use crate::orchestration::config::{
    collect_policy_bundle, load_torcho_config, torcho_config_dir, torcho_config_path,
};
use crate::rpc::RpcError;
use crate::skill::ManagedFile;
use clap::{Args, Subcommand};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Args)]
pub struct ConfigArgs {
    /// Print complete components, peers, and digests instead of anomalies and a summary.
    #[arg(long, global = true)]
    pub full: bool,
    #[command(subcommand)]
    pub action: Option<ConfigAction>,
}

#[derive(Subcommand)]
pub enum ConfigAction {
    /// List components, declared peers, and local policy digest without writing anything.
    List,
    /// Print, install, or verify the built-in torcho skill.
    Skill {
        #[command(subcommand)]
        action: super::skill::SkillAction,
    },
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
    Tspec,
    Hooks,
    PiResult,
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
        id: "tspec",
        title: "tspec CLI",
        summary: "Recommended spec and task-graph CLI; detected on PATH.",
        recommended: true,
        kind: Kind::Tspec,
    },
    Spec {
        id: "agent-hooks",
        title: "Agent hooks",
        summary: "Read-only observation of existing Pi, Codex, Antigravity CLI, and Claude Code hook configuration.",
        recommended: false,
        kind: Kind::Hooks,
    },
    Spec {
        id: "pi-result",
        title: "Pi result extension",
        summary: "Install the opt-in Pi result extension under $HOME/.local/share/torcho-core/components/pi-result.",
        recommended: false,
        kind: Kind::PiResult,
    },
];

const BACKUP_DIR: &str = "backups/config";
const PI_RESULT_EXTENSION: &str = include_str!("components/pi-result-extension.mjs");
const PI_RESULT_COMMAND: &str = "torcho config enable pi-result";
const PI_RESULT_INDEX: &str = "index.mjs";
const PI_RESULT_MANIFEST: &str = ".verbatim-manifest.json";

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
    let full = args.full;
    match args.action {
        Some(ConfigAction::List) => Ok((Some(list(full)), 0)),
        Some(ConfigAction::Skill { action }) => super::skill::run(action, json, full),
        Some(ConfigAction::Enable(args)) => apply(&args.components, true, full),
        Some(ConfigAction::Disable(args)) => apply(&args.components, false, full),
        Some(ConfigAction::Digest(args)) => sync::run_digest(args, full),
        Some(ConfigAction::Sync(args)) => sync::run_sync(args, full),
        Some(ConfigAction::ApplyBundle(args)) => sync::run_apply_bundle(args),
        None if json || !io::stdin().is_terminal() || !io::stdout().is_terminal() => Ok((Some(list(full)), 0)),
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
            "set HOME or run torcho config skill install without --global for the project target",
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
                RpcError::new(
                    "unavailable",
                    format!("cannot create {}: {error}", parent.display()),
                    "check permissions",
                )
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

fn list(full: bool) -> Out {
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
    if full {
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
        return Out { human, json: value };
    }
    let anomalous: Vec<&Row> = rows
        .iter()
        .filter(|row| {
            (row.spec.recommended && !row.installed()) || matches!(row.state, "partial" | "drift" | "unavailable")
        })
        .collect();
    let mut anomaly_lines = Vec::new();
    for row in &anomalous {
        let label = if row.spec.recommended && !row.installed() {
            "missing recommended"
        } else {
            "component anomaly"
        };
        anomaly_lines.push(format!("{label}: {} {} - {}", row.spec.id, row.state, row.detail));
    }
    if let Some(error) = &peers_error {
        anomaly_lines.push(format!("peers: invalid ({error})"));
    }
    if let Some(error) = &policy_error {
        anomaly_lines.push(format!("policy_digest: invalid ({error})"));
    }
    let ok = anomaly_lines.is_empty();
    let peers_label = if peers_error.is_some() {
        "invalid".to_string()
    } else if peers.is_empty() {
        "none".to_string()
    } else {
        format!("{} declared", peers.len())
    };
    let digest_label = if policy_digest.is_some() {
        "ok"
    } else if policy_error.is_some() {
        "invalid"
    } else {
        "none"
    };
    let summary = format!(
        "config: {} component(s), {} anomaly(ies); peers: {}; policy_digest: {}",
        rows.len(),
        anomaly_lines.len(),
        peers_label,
        digest_label
    );
    let human = if anomaly_lines.is_empty() {
        summary.clone()
    } else {
        format!("{summary}\n{}", anomaly_lines.join("\n"))
    };
    let value = json!({
        "command": "torcho config",
        "writes": false,
        "ok": ok,
        "summary": summary,
        "components": anomalous.iter().map(|row| row.to_json()).collect::<Vec<_>>(),
        "peers_error": peers_error,
        "policy_error": policy_error,
    });
    Out { human, json: value }
}

fn status(spec: &'static Spec) -> Row {
    match spec.kind {
        Kind::Skill => skill_row(spec),
        Kind::Tspec => tspec_row(spec),
        Kind::Hooks => hooks_row(spec),
        Kind::PiResult => pi_result_row(spec),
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

fn tspec_row(spec: &'static Spec) -> Row {
    match find_on_path("tspec") {
        Some(path) => Row {
            spec,
            state: "installed",
            target: Some(path.display().to_string()),
            detail: "tspec CLI found on PATH; torcho uses it for graph and task commands".into(),
        },
        None => Row {
            spec,
            state: "absent",
            target: None,
            detail: "recommended; not found on PATH; install torcho-spec (tspec) and rerun `torcho config list`".into(),
        },
    }
}

fn pi_result_target() -> Result<PathBuf, RpcError> {
    let base = share_base().ok_or_else(|| {
        RpcError::new("usage", "HOME is unset or empty; cannot resolve the Torcho component directory", "set HOME")
    })?;
    Ok(base.join("components/pi-result"))
}

fn pi_result_manifest_bytes(index_hash: String) -> Vec<u8> {
    let mut files = BTreeMap::new();
    files.insert(PI_RESULT_INDEX, index_hash);
    let mut bytes = serde_json::to_vec_pretty(&json!({
        "command": PI_RESULT_COMMAND,
        "version": env!("CARGO_PKG_VERSION"),
        "files": files,
    }))
    .expect("pi-result manifest serializes");
    bytes.push(b'\n');
    bytes
}

fn managed_pi_result_files() -> Vec<ManagedFile> {
    let index = PI_RESULT_EXTENSION.as_bytes().to_vec();
    let index_hash = Sha256::digest(&index).iter().map(|byte| format!("{byte:02x}")).collect();
    vec![
        ManagedFile { path: PI_RESULT_INDEX, bytes: index },
        ManagedFile { path: PI_RESULT_MANIFEST, bytes: pi_result_manifest_bytes(index_hash) },
    ]
}

fn managed_file_state(target: &Path, path: &str) -> &'static str {
    match fs::symlink_metadata(target.join(path)) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => "missing",
        Err(_) => "unreadable",
        Ok(meta) if meta.file_type().is_symlink() => "symlink",
        Ok(meta) if !meta.is_file() => "differing",
        Ok(_) => match fs::read(target.join(path)) {
            Ok(bytes) => {
                let expected = managed_pi_result_files().into_iter().find(|file| file.path == path);
                match expected {
                    Some(file) if bytes == file.bytes => "matching",
                    Some(_) => "differing",
                    None => "unreadable",
                }
            }
            Err(_) => "unreadable",
        },
    }
}

fn pi_result_installed_at(target: &Path) -> bool {
    managed_pi_result_files().iter().all(|file| managed_file_state(target, file.path) == "matching")
}

pub(crate) fn pi_result_extension_path() -> Option<PathBuf> {
    let target = pi_result_target().ok()?;
    pi_result_installed_at(&target).then(|| target.join(PI_RESULT_INDEX))
}

fn pi_result_row(spec: &'static Spec) -> Row {
    let target = match pi_result_target() {
        Ok(target) => target,
        Err(error) => return Row { spec, state: "unavailable", target: None, detail: error.message },
    };
    if fs::symlink_metadata(&target).map(|meta| meta.file_type().is_symlink() || !meta.is_dir()).unwrap_or(false) {
        return Row {
            spec,
            state: "drift",
            target: Some(target.display().to_string()),
            detail: "component path is not a plain directory".into(),
        };
    }
    let states: Vec<&'static str> =
        managed_pi_result_files().iter().map(|file| managed_file_state(&target, file.path)).collect();
    let matching = states.iter().filter(|state| **state == "matching").count();
    let missing = states.iter().filter(|state| **state == "missing").count();
    let bad = states.len() - matching - missing;
    let unmanaged = if target.is_dir() {
        fs::read_dir(&target).map_or(0, |entries| {
            entries
                .flatten()
                .filter(|entry| {
                    let name = entry.file_name().to_string_lossy().into_owned();
                    name != PI_RESULT_INDEX && name != PI_RESULT_MANIFEST
                })
                .count()
        })
    } else {
        0
    };
    let (state, detail) = if !target.is_dir() && matching == 0 {
        ("absent", "no managed Pi extension files are installed".into())
    } else if matching == states.len() && unmanaged == 0 {
        ("installed", format!("{matching} managed files match Torcho {}", env!("CARGO_PKG_VERSION")))
    } else if bad == 0 {
        ("drift", format!("{matching} managed files match, {unmanaged} unmanaged file(s) present"))
    } else {
        ("drift", format!("{matching} matching, {missing} missing, {bad} differing, symlinked, or unreadable"))
    };
    Row { spec, state, target: Some(target.display().to_string()), detail }
}

fn share_base() -> Option<PathBuf> {
    home_dir().map(|home| home.join(".local/share/torcho-core"))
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

fn apply(ids: &[String], enable: bool, full: bool) -> Result<(Option<Out>, i32), RpcError> {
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
    let summary = outcomes.iter().map(Outcome::line).collect::<Vec<_>>().join("; ");
    let results: Vec<Value> = outcomes.iter().map(Outcome::to_json).collect();
    let out = apply_output(enable, ok, summary, results, full);
    Ok((Some(out), if ok { 0 } else { 1 }))
}

fn apply_output(enable: bool, ok: bool, summary: String, results: Vec<Value>, full: bool) -> Out {
    let action = if enable { "enable" } else { "disable" };
    if full {
        let json = json!({
            "command": "torcho config",
            "action": action,
            "ok": ok,
            "results": results,
        });
        let human = serde_json::to_string_pretty(&json).unwrap_or_default();
        return Out { human, json };
    }
    let json = json!({
        "command": "torcho config",
        "action": action,
        "ok": ok,
        "summary": summary.clone(),
    });
    Out { human: summary, json }
}

fn apply_one(spec: &'static Spec, enable: bool) -> Outcome {
    let result = match (spec.kind, enable) {
        (Kind::Skill, true) => enable_skill(),
        (Kind::Skill, false) => disable_skill(),
        (Kind::Tspec, true) => enable_tspec(),
        (Kind::Tspec, false) => disable_tspec(),
        (Kind::Hooks, _) => Err("not managed by torcho-core; observed agent configuration is read-only".to_string()),
        (Kind::PiResult, true) => enable_pi_result(),
        (Kind::PiResult, false) => disable_pi_result(),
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

fn enable_tspec() -> Result<(String, Option<String>), String> {
    if let Some(path) = find_on_path("tspec") {
        return Ok((format!("already installed at {}", path.display()), None));
    }
    Err(
        "tspec (torcho-spec) is not on PATH and has no bundled remote installer URL in torcho-core yet; install it from torcho-spec and rerun `torcho config list`"
            .to_string(),
    )
}

fn disable_tspec() -> Result<(String, Option<String>), String> {
    if find_on_path("tspec").is_some() {
        return Err(
            "tspec is managed by its own installer; uninstall it with the tool or package manager that installed it"
                .to_string(),
        );
    }
    Ok(("already absent".into(), None))
}

fn enable_pi_result() -> Result<(String, Option<String>), String> {
    let target = pi_result_target().map_err(|error| error.message)?;
    if let Ok(meta) = fs::symlink_metadata(&target)
        && (meta.file_type().is_symlink() || !meta.is_dir())
    {
        return Err(format!("{} is not a plain directory; refusing to overwrite it", target.display()));
    }
    for file in managed_pi_result_files() {
        let path = target.join(file.path);
        if let Ok(meta) = fs::symlink_metadata(&path)
            && (meta.file_type().is_symlink() || !meta.is_file())
        {
            return Err(format!("{} is not a regular managed file; refusing to overwrite it", path.display()));
        }
    }
    if pi_result_installed_at(&target)
        && managed_pi_result_files().iter().all(|file| managed_file_state(&target, file.path) == "matching")
    {
        return Ok((format!("already installed at {}", target.display()), None));
    }
    let mut backup = None;
    if fs::symlink_metadata(&target).is_ok() {
        let dir = fresh_backup_dir()?.join("pi-result");
        copy_tree(&target, &dir).map_err(|error| format!("cannot back up {}: {error}", target.display()))?;
        backup = Some(dir.display().to_string());
    }
    for file in managed_pi_result_files() {
        let path = target.join(file.path);
        fs::create_dir_all(&target).map_err(|error| format!("cannot create {}: {error}", target.display()))?;
        fs::write(&path, &file.bytes).map_err(|error| format!("cannot write {}: {error}", path.display()))?;
    }
    let detail = match &backup {
        Some(path) => format!("installed Pi result extension at {} (backup: {path})", target.display()),
        None => format!("installed Pi result extension at {}", target.display()),
    };
    Ok((detail, backup))
}

fn disable_pi_result() -> Result<(String, Option<String>), String> {
    let target = pi_result_target().map_err(|error| error.message)?;
    if fs::symlink_metadata(&target).is_err() {
        return Ok(("already absent".into(), None));
    }
    if let Ok(meta) = fs::symlink_metadata(&target)
        && (meta.file_type().is_symlink() || !meta.is_dir())
    {
        return Err(format!("{} is not a plain directory; refusing to modify it", target.display()));
    }
    let mut removable = Vec::new();
    let mut skipped = Vec::new();
    for file in managed_pi_result_files() {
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
    let backup = fresh_backup_dir()?.join("pi-result");
    copy_tree(&target, &backup).map_err(|error| format!("cannot back up {}: {error}", target.display()))?;
    let mut removed = 0;
    for path in removable {
        match fs::remove_file(&path) {
            Ok(()) => removed += 1,
            Err(error) => skipped.push(format!("{}: {error}", path.display())),
        }
    }
    if fs::read_dir(&target).map(|entries| entries.count()).unwrap_or(0) == 0 {
        fs::remove_dir(&target).map_err(|error| format!("cannot remove {}: {error}", target.display()))?;
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_apply_default_json_is_one_summary_line_and_full_keeps_results() {
        let results = vec![json!({
            "component": "torcho-skill",
            "action": "enable",
            "ok": true,
            "state": "installed",
            "target": "/home/u/.agents/skills/torcho",
            "detail": "10 managed files match the built-in skill",
            "backup": null,
        })];
        let summary = "enabled torcho-skill: 10 managed files match the built-in skill".to_string();
        let compact = apply_output(true, true, summary.clone(), results.clone(), false);
        assert_eq!(compact.human, summary, "default human is one summary line");
        assert_eq!(compact.json["summary"], summary, "{}", compact.json);
        assert_eq!(compact.json["ok"], true);
        assert!(compact.json.get("results").is_none(), "compact JSON hides results: {}", compact.json);
        assert!(!compact.json.to_string().contains('\n'), "compact JSON is one line: {}", compact.json);

        let full = apply_output(true, true, summary, results, true);
        assert_eq!(full.json["results"][0]["component"], "torcho-skill", "{}", full.json);
        assert!(full.json.get("summary").is_none(), "full JSON carries results instead of summary: {}", full.json);
        assert!(full.human.contains("\"results\""), "full human prints full JSON: {}", full.human);
    }
}

fn io_error(error: io::Error) -> RpcError {
    RpcError::new(
        "unavailable",
        format!("cannot read the terminal: {error}"),
        "run non-interactively with `torcho config list`",
    )
}
