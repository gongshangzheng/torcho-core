//! Automation-v1: read-only tspec definitions, an explicit automation table,
//! cron/event triggering, and command or dispatched-agent node execution.

mod bridge;
mod confinement;
#[cfg(test)]
mod tests;

use bridge::{bridge, join_output, read_limited};
use confinement::validate_automation_dir;
pub use confinement::{validate_command_paths, validate_command_paths_in};

use crate::client;
use crate::orchestration::authority::KIND_PERMISSION_DENIED;
use crate::orchestration::identity;
use crate::paths::Paths;
use crate::rpc::RpcError;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub const FILE: &str = "automation.json";
const STATE_LOCK_FILE: &str = "automation.lock";
const AUTO_LOCKS_DIR: &str = "automation-locks";
const STATE_LOCK_TIMEOUT: Duration = Duration::from_secs(5);
const STATE_LOCK_POLL: Duration = Duration::from_millis(10);
pub const KIND_UNAVAILABLE: &str = "automation_unavailable";
pub const KIND_UNREADABLE: &str = "automation_unreadable";
pub const KIND_INVALID: &str = "automation_invalid";
pub const KIND_SCRIPT_PATH: &str = "automation_script_path";
pub const KIND_AGENT: &str = "automation_agent";
pub const NODE_BIN: &str = "node";
pub const AUTOMATION_BRIDGE: &str = include_str!("automation/tspec_automation_bridge.mjs");
pub const COMMAND_TIMEOUT_SECS: u64 = 300;
pub const OUTPUT_LIMIT_BYTES: usize = 64 * 1024;
pub const BRIDGE_TIMEOUT_SECS: u64 = 30;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, Default)]
#[serde(deny_unknown_fields)]
pub struct AutomationFile {
    #[serde(default = "default_format")]
    pub format_version: u32,
    #[serde(default)]
    pub checkouts: BTreeSet<String>,
    #[serde(default)]
    pub last_cron: BTreeMap<String, String>,
    #[serde(default)]
    pub events: BTreeMap<String, u64>,
    #[serde(default)]
    pub runs: BTreeMap<String, AutomationRun>,
}

fn default_format() -> u32 {
    1
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct AutomationRun {
    pub automation_id: String,
    pub node_id: String,
    pub checkout: String,
    pub trigger: String,
    pub status: String,
    pub started_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default)]
    pub timed_out: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stderr_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skip_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
}

#[derive(Deserialize, Clone, Debug)]
struct LoadedAutomation {
    id: String,
    #[serde(default)]
    dir: String,
    #[serde(default, rename = "filePath")]
    file_path: String,
    #[serde(default, rename = "relativePath")]
    relative_path: String,
    definition: AutomationDefinition,
}

#[derive(Deserialize, Clone, Debug)]
struct AutomationDefinition {
    #[serde(default, rename = "definitionId")]
    definition_id: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    trigger: Option<AutomationTrigger>,
    #[serde(default)]
    enabled: bool,
    #[serde(default)]
    properties: BTreeMap<String, String>,
    #[serde(default)]
    nodes: Vec<AutomationNode>,
}

#[derive(Deserialize, Clone, Debug)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum AutomationTrigger {
    Cron { expression: String },
    Event { event: String },
}

#[derive(Deserialize, Clone, Debug)]
struct AutomationNode {
    #[serde(default)]
    id: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    properties: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct AutomationList {
    #[serde(default)]
    automations: Vec<LoadedAutomation>,
    #[serde(default)]
    issues: Vec<serde_json::Value>,
}

#[derive(Clone, Debug)]
enum ObservedRunStatus {
    Running,
    Terminal { status: &'static str, detail: Option<String> },
    Unreachable,
}

fn err(kind: &'static str, message: String, hint: impl Into<String>) -> RpcError {
    RpcError::new(kind, message, hint)
}

fn now() -> u64 {
    crate::runtime::now_ms()
}

fn orch_dir(paths: &Paths) -> PathBuf {
    paths.state.join(crate::orchestration::DIR)
}

fn automation_path(paths: &Paths) -> PathBuf {
    orch_dir(paths).join(FILE)
}

fn state_lock_path(paths: &Paths) -> PathBuf {
    orch_dir(paths).join(STATE_LOCK_FILE)
}

fn automation_lock_path(paths: &Paths, checkout: &str, auto_id: &str) -> PathBuf {
    let digest = Sha256::digest(auto_key(checkout, auto_id).as_bytes());
    let name = digest.iter().map(|b| format!("{b:02x}")).collect::<String>();
    orch_dir(paths).join(AUTO_LOCKS_DIR).join(format!("{name}.lock"))
}

fn with_state_lock<T>(paths: &Paths, f: impl FnOnce() -> Result<T, RpcError>) -> Result<T, RpcError> {
    let dir = orch_dir(paths);
    std::fs::create_dir_all(&dir).map_err(|e| {
        err(KIND_UNREADABLE, format!("cannot create {}: {e}", dir.display()), "inspect the state directory")
    })?;
    let lock_path = state_lock_path(paths);
    let file = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(&lock_path).map_err(|e| {
        err(KIND_UNREADABLE, format!("cannot open {}: {e}", lock_path.display()), "inspect the state directory")
    })?;
    let started = Instant::now();
    loop {
        if crate::platform::try_lock(&file) {
            return f();
        }
        if started.elapsed() >= STATE_LOCK_TIMEOUT {
            return Err(err(
                KIND_UNAVAILABLE,
                format!("timed out waiting for automation state lock {}", lock_path.display()),
                "retry after the concurrent automation operation completes",
            ));
        }
        std::thread::sleep(STATE_LOCK_POLL);
    }
}

fn try_lock_automation(paths: &Paths, checkout: &str, auto_id: &str) -> Result<Option<std::fs::File>, RpcError> {
    let dir = orch_dir(paths).join(AUTO_LOCKS_DIR);
    std::fs::create_dir_all(&dir).map_err(|e| {
        err(KIND_UNREADABLE, format!("cannot create {}: {e}", dir.display()), "inspect the state directory")
    })?;
    let lock_path = automation_lock_path(paths, checkout, auto_id);
    let file = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(&lock_path).map_err(|e| {
        err(KIND_UNREADABLE, format!("cannot open {}: {e}", lock_path.display()), "inspect the state directory")
    })?;
    Ok(crate::platform::try_lock(&file).then_some(file))
}

fn automation_lock_held(paths: &Paths, checkout: &str, auto_id: &str) -> Result<bool, RpcError> {
    let lock_path = automation_lock_path(paths, checkout, auto_id);
    if !lock_path.exists() {
        return Ok(false);
    }
    let file = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(&lock_path).map_err(|e| {
        err(KIND_UNREADABLE, format!("cannot open {}: {e}", lock_path.display()), "inspect the state directory")
    })?;
    Ok(!crate::platform::try_lock(&file))
}

fn canonical_checkout(checkout: &str) -> Result<PathBuf, RpcError> {
    std::fs::canonicalize(checkout).map_err(|error| {
        RpcError::invalid_params(format!("cannot canonicalize checkout {checkout:?}: {error}"))
            .with_hint("pass an existing checkout path")
    })
}

fn checkout_text(checkout: &Path) -> String {
    checkout.to_string_lossy().into_owned()
}

pub fn load(paths: &Paths) -> Result<AutomationFile, RpcError> {
    let path = automation_path(paths);
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(AutomationFile { format_version: 1, ..Default::default() });
        }
        Err(error) => {
            return Err(err(
                KIND_UNREADABLE,
                format!("cannot read {}: {error}", path.display()),
                "inspect the automation state file",
            ));
        }
    };
    let file: AutomationFile = serde_json::from_slice(&bytes).map_err(|error| {
        err(
            KIND_UNREADABLE,
            format!("{} is corrupt: {error}", path.display()),
            "repair or remove the automation state file",
        )
    })?;
    if file.format_version != 1 {
        return Err(err(
            KIND_UNREADABLE,
            format!("{} has unsupported format_version {}", path.display(), file.format_version),
            "use the automation state format written by this core",
        ));
    }
    Ok(file)
}

fn save(paths: &Paths, file: &AutomationFile) -> Result<(), RpcError> {
    let path = automation_path(paths);
    let parent =
        path.parent().ok_or_else(|| err(KIND_UNREADABLE, "automation state has no parent".into(), "inspect paths"))?;
    std::fs::create_dir_all(parent).map_err(|e| {
        err(KIND_UNREADABLE, format!("cannot create {}: {e}", parent.display()), "inspect the state directory")
    })?;
    let bytes = serde_json::to_vec_pretty(file).map_err(|e| {
        err(KIND_UNREADABLE, format!("cannot encode automation state: {e}"), "inspect the state directory")
    })?;
    crate::paths::write_atomic(&path, &bytes).map_err(|e| {
        err(KIND_UNREADABLE, format!("cannot write {}: {e}", path.display()), "inspect the state directory")
    })?;
    crate::paths::sync_dir(Some(parent)).map_err(|e| {
        err(KIND_UNREADABLE, format!("cannot sync {}: {e}", parent.display()), "inspect the state directory")
    })?;
    Ok(())
}

fn list_automations(checkout: &Path) -> Result<AutomationList, RpcError> {
    let value = bridge(checkout, "list", None)?;
    serde_json::from_value(value).map_err(|e| {
        err(
            KIND_INVALID,
            format!("automation list has an unexpected shape: {e}"),
            "inspect the tspec automation module",
        )
    })
}

fn show_automation(checkout: &Path, auto_id: &str) -> Result<LoadedAutomation, RpcError> {
    let value = bridge(checkout, "show", Some(auto_id))?;
    serde_json::from_value(value).map_err(|e| {
        err(
            KIND_INVALID,
            format!("automation {auto_id} has an unexpected shape: {e}"),
            "inspect auto.org and the tspec automation module",
        )
    })
}

fn property<'a>(node: &'a AutomationNode, key: &str) -> Option<&'a str> {
    node.properties.iter().find(|(candidate, _)| candidate.eq_ignore_ascii_case(key)).map(|(_, value)| value.as_str())
}

fn trigger_text(trigger: &Option<AutomationTrigger>) -> String {
    match trigger {
        Some(AutomationTrigger::Cron { expression }) => format!("cron {expression}"),
        Some(AutomationTrigger::Event { event }) => format!("event {event}"),
        None => "unknown".into(),
    }
}

fn auto_key(checkout: &str, auto_id: &str) -> String {
    format!("{checkout}|{auto_id}")
}

fn run_key(checkout: &str, auto_id: &str, node_id: &str) -> String {
    format!("{checkout}|{auto_id}|{node_id}")
}

fn is_running(file: &AutomationFile, checkout: &str, auto_id: &str) -> bool {
    file.runs.values().any(|run| run.checkout == checkout && run.automation_id == auto_id && run.status == "running")
}

fn record_run(file: &mut AutomationFile, run: AutomationRun) {
    file.runs.insert(run_key(&run.checkout, &run.automation_id, &run.node_id), run);
}

fn skipped(file: &mut AutomationFile, checkout: &str, auto: &LoadedAutomation, trigger: &str, reason: &str) {
    let now = now();
    record_run(
        file,
        AutomationRun {
            automation_id: auto.id.clone(),
            node_id: "*".into(),
            checkout: checkout.into(),
            trigger: trigger.into(),
            status: "skipped".into(),
            started_ms: now,
            ended_ms: Some(now),
            exit_code: None,
            timed_out: false,
            output_summary: None,
            stderr_summary: None,
            skip_reason: Some(reason.into()),
            run_uuid: None,
            attempt: None,
        },
    );
}

fn truncate(bytes: &[u8]) -> String {
    let body: Vec<u8> = bytes.iter().take(OUTPUT_LIMIT_BYTES).copied().collect();
    let mut text = String::from_utf8_lossy(&body).into_owned();
    if bytes.len() > OUTPUT_LIMIT_BYTES {
        text.push_str("\n[truncated]");
    }
    text
}

fn command_timeout(node: &AutomationNode) -> Result<Duration, RpcError> {
    let Some(raw) = property(node, "TIMEOUT") else {
        return Ok(Duration::from_secs(COMMAND_TIMEOUT_SECS));
    };
    let trimmed = raw.trim();
    let seconds = trimmed.parse::<u64>().map_err(|_| {
        err(
            KIND_INVALID,
            format!("command node {} has invalid :TIMEOUT: {raw:?}", node.id),
            format!("set :TIMEOUT: to an integer between 1 and {COMMAND_TIMEOUT_SECS}"),
        )
    })?;
    if seconds == 0 || seconds > COMMAND_TIMEOUT_SECS {
        return Err(err(
            KIND_INVALID,
            format!("command node {} has out-of-range :TIMEOUT: {seconds}", node.id),
            format!("set :TIMEOUT: to an integer between 1 and {COMMAND_TIMEOUT_SECS}"),
        ));
    }
    Ok(Duration::from_secs(seconds))
}

fn resolve_coordinator_token(paths: &Paths, action: &str) -> Result<String, RpcError> {
    let file_token = identity::coordinator_token_from_file(&paths.coordinator_token_path);
    match std::env::var(identity::COORDINATOR_TOKEN) {
        Ok(raw) => {
            let trimmed = raw.trim();
            let env_digest = identity::digest(trimmed).map_err(|error| {
                err(
                    KIND_PERMISSION_DENIED,
                    format!("invalid coordinator token for {action}: {}", error.message),
                    "set TORCHO_COORDINATOR_TOKEN to a valid 64-character hex coordinator token",
                )
            })?;
            if let Some(ref expected_token) = file_token {
                let file_digest = identity::digest(expected_token).map_err(|error| {
                    err(
                        KIND_PERMISSION_DENIED,
                        format!("invalid coordinator.token file for {action}: {}", error.message),
                        "repair or rewrite coordinator.token",
                    )
                })?;
                if !identity::digest_eq(&env_digest, &file_digest) {
                    return Err(err(
                        KIND_PERMISSION_DENIED,
                        format!("coordinator token does not match coordinator.token for {action}"),
                        "pass TORCHO_COORDINATOR_TOKEN matching coordinator.token",
                    ));
                }
            }
            Ok(trimmed.to_string())
        }
        Err(std::env::VarError::NotPresent) => file_token.ok_or_else(|| {
            err(
                KIND_PERMISSION_DENIED,
                format!("coordinator token is required for {action}"),
                "run as the coordinator with TORCHO_COORDINATOR_TOKEN or a private coordinator.token file",
            )
        }),
        Err(std::env::VarError::NotUnicode(_)) => Err(err(
            KIND_PERMISSION_DENIED,
            format!("coordinator token environment variable is not valid UTF-8 for {action}"),
            "set TORCHO_COORDINATOR_TOKEN to a valid 64-character hex coordinator token",
        )),
    }
}

fn is_auth_error(error: &RpcError) -> bool {
    error.kind == KIND_PERMISSION_DENIED || error.kind == crate::orchestration::roles::KIND_ROLE_DENIED
}

fn record_placeholder(file: &mut AutomationFile, checkout: &str, auto: &LoadedAutomation, trigger: &str) {
    record_run(
        file,
        AutomationRun {
            automation_id: auto.id.clone(),
            node_id: "*".into(),
            checkout: checkout.into(),
            trigger: trigger.into(),
            status: "running".into(),
            started_ms: now(),
            ended_ms: None,
            exit_code: None,
            timed_out: false,
            output_summary: None,
            stderr_summary: None,
            skip_reason: None,
            run_uuid: None,
            attempt: None,
        },
    );
}

fn record_failed(file: &mut AutomationFile, checkout: &str, auto: &LoadedAutomation, trigger: &str, error: &RpcError) {
    let finished = now();
    let skip_reason = is_auth_error(error).then(|| "unauthorized".to_string());
    record_run(
        file,
        AutomationRun {
            automation_id: auto.id.clone(),
            node_id: "*".into(),
            checkout: checkout.into(),
            trigger: trigger.into(),
            status: "failed".into(),
            started_ms: finished,
            ended_ms: Some(finished),
            exit_code: None,
            timed_out: false,
            output_summary: None,
            stderr_summary: Some(error.message.clone()),
            skip_reason,
            run_uuid: None,
            attempt: None,
        },
    );
}

fn execute_command(
    dir: &Path,
    node: &AutomationNode,
    checkout: &str,
    auto: &LoadedAutomation,
    trigger: &str,
    coordinator_token: &str,
) -> Result<AutomationRun, RpcError> {
    identity::digest(coordinator_token).map_err(|error| {
        err(
            KIND_PERMISSION_DENIED,
            format!("command node {} requires a valid coordinator token: {}", node.id, error.message),
            "run as the coordinator with TORCHO_COORDINATOR_TOKEN or a private coordinator.token file",
        )
    })?;
    let command = property(node, "CMD")
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| err(KIND_INVALID, format!("command node {} has no :CMD:", node.id), "add a :CMD: property"))?;
    validate_command_paths_in(dir, command)?;
    let started = now();
    let timeout = command_timeout(node)?;
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(command)
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| {
            err(KIND_INVALID, format!("cannot start command node {}: {e}", node.id), "check the script and interpreter")
        })?;
    let stdout = child.stdout.take().map(read_limited);
    let stderr = child.stderr.take().map(read_limited);
    let mut timed_out = false;
    let started_instant = Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) if started_instant.elapsed() > timeout => {
                timed_out = true;
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
            Ok(None) => std::thread::sleep(Duration::from_millis(25)),
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(err(
                    KIND_INVALID,
                    format!("cannot wait for command node {}: {e}", node.id),
                    "inspect the command",
                ));
            }
        }
    };
    let stdout = join_output(stdout, "command stdout")?;
    let stderr = join_output(stderr, "command stderr")?;
    let ended = now();
    let succeeded = status.as_ref().is_some_and(|status| status.success());
    let exit_code = status.and_then(|status| status.code());
    Ok(AutomationRun {
        automation_id: auto.id.clone(),
        node_id: node.id.clone(),
        checkout: checkout.into(),
        trigger: trigger.into(),
        status: if succeeded { "succeeded".into() } else { "failed".into() },
        started_ms: started,
        ended_ms: Some(ended),
        exit_code,
        timed_out,
        output_summary: Some(truncate(&stdout)),
        stderr_summary: Some(truncate(&stderr)),
        skip_reason: None,
        run_uuid: None,
        attempt: None,
    })
}

fn direct_task_key(auto_id: &str, node_id: &str) -> String {
    let raw = format!("automation-{auto_id}-{node_id}");
    let key: String =
        raw.chars().map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') { c } else { '-' }).collect();
    let key = key.trim_matches('-').to_string();
    if key.is_empty() { "automation-node".into() } else { key.chars().take(128).collect() }
}

fn build_batch_dispatch_params(
    checkout: &Path,
    auto: &LoadedAutomation,
    node: &AutomationNode,
    role: crate::orchestration::roles::WorkRole,
    program: &str,
    request_id: &str,
    token: &str,
) -> serde_json::Value {
    serde_json::json!({
        "checkout": checkout_text(checkout),
        "request_id": request_id,
        "items": [{
            "task": {
                "source": "direct",
                "task_key": direct_task_key(&auto.id, &node.id),
            },
            "claim": {
                "scope": "whole_repository",
                "files": [],
                "resources": [],
            },
            "prompt": node.title,
            "overrides": {
                "title": node.title,
                "role": role.name(),
                "program": program,
            },
        }],
        "coordinator_token": token,
        "caller": serde_json::Value::Null,
        "run_capability": serde_json::Value::Null,
        "run_generation": serde_json::Value::Null,
    })
}

fn parse_batch_dispatch_run(node_id: &str, result: &serde_json::Value) -> Result<(String, u32), RpcError> {
    let item = result["items"].as_array().and_then(|items| items.first()).ok_or_else(|| {
        err(
            KIND_AGENT,
            format!("agent node {node_id} dispatch response omitted items[0]"),
            "inspect batch.dispatch output",
        )
    })?;
    if item["state"].as_str() == Some("failed") {
        let reason = item["reason"].as_str().unwrap_or("launch failed");
        return Err(err(
            KIND_AGENT,
            format!("agent node {node_id} dispatch failed: {reason}"),
            "inspect batch.dispatch output",
        ));
    }
    let run_uuid = item["run_uuid"]
        .as_str()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| {
            err(
                KIND_AGENT,
                format!("agent node {node_id} dispatch response omitted run_uuid"),
                "inspect batch.dispatch output",
            )
        })?;
    let attempt = item["attempt"].as_u64().ok_or_else(|| {
        err(
            KIND_AGENT,
            format!("agent node {node_id} dispatch response omitted attempt"),
            "inspect batch.dispatch output",
        )
    })?;
    let attempt = u32::try_from(attempt).map_err(|_| {
        err(
            KIND_AGENT,
            format!("agent node {node_id} dispatch returned invalid attempt {attempt}"),
            "inspect batch.dispatch output",
        )
    })?;
    Ok((run_uuid, attempt))
}

fn dispatch_agent(
    paths: &Paths,
    checkout: &Path,
    auto: &LoadedAutomation,
    node: &AutomationNode,
    trigger: &str,
    token: &str,
) -> Result<AutomationRun, RpcError> {
    let program = property(node, "PROGRAM").filter(|value| !value.trim().is_empty()).ok_or_else(|| {
        err(KIND_AGENT, format!("agent node {} has no :PROGRAM:", node.id), "add a :PROGRAM: property")
    })?;
    let raw_role = property(node, "ROLE")
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| err(KIND_AGENT, format!("agent node {} has no :ROLE:", node.id), "add a :ROLE: property"))?;
    let role = crate::orchestration::roles::WorkRole::parse(raw_role.trim())
        .map_err(|e| err(KIND_AGENT, format!("agent node {} has invalid :ROLE:: {}", node.id, e.message), e.hint))?;
    let request_id = format!("automation-{}-{}", direct_task_key(&auto.id, &node.id), crate::platform::random_hex());
    let params = build_batch_dispatch_params(checkout, auto, node, role, program.trim(), &request_id, token);
    let stream = client::connect_or_start(paths).map_err(|e| {
        err(KIND_AGENT, format!("cannot connect to core for agent node {}: {}", node.id, e.message), "start the core")
    })?;
    let result = client::call(&stream, "batch.dispatch", params).map_err(|e| {
        if is_auth_error(&e) {
            err(
                KIND_PERMISSION_DENIED,
                format!("agent node {} authorization failed ({}): {}", node.id, e.kind, e.message),
                e.hint,
            )
        } else {
            err(KIND_AGENT, format!("agent node {} dispatch failed: {}", node.id, e.message), "inspect the run")
        }
    })?;
    let (run_uuid, attempt) = parse_batch_dispatch_run(&node.id, &result)?;
    Ok(AutomationRun {
        automation_id: auto.id.clone(),
        node_id: node.id.clone(),
        checkout: checkout_text(checkout),
        trigger: trigger.into(),
        status: "running".into(),
        started_ms: now(),
        ended_ms: None,
        exit_code: None,
        timed_out: false,
        output_summary: Some(result.to_string()),
        stderr_summary: None,
        skip_reason: None,
        run_uuid: Some(run_uuid),
        attempt: Some(attempt),
    })
}

fn execute_nodes(
    paths: &Paths,
    checkout: &Path,
    auto: &LoadedAutomation,
    trigger: &str,
) -> Result<Vec<AutomationRun>, RpcError> {
    let canonical_dir = validate_automation_dir(checkout, auto)?;
    let mut prepared = Vec::with_capacity(auto.definition.nodes.len());
    for node in &auto.definition.nodes {
        let kind = property(node, "KIND").unwrap_or("command").to_ascii_lowercase();
        let token = resolve_coordinator_token(paths, &format!("{kind} node {}", node.id))?;
        match kind.as_str() {
            "command" => {
                let command = property(node, "CMD").filter(|value| !value.trim().is_empty()).ok_or_else(|| {
                    err(KIND_INVALID, format!("command node {} has no :CMD:", node.id), "add a :CMD: property")
                })?;
                validate_command_paths_in(&canonical_dir, command)?;
                command_timeout(node)?;
            }
            "agent" => {
                let _ = property(node, "PROGRAM").filter(|value| !value.trim().is_empty()).ok_or_else(|| {
                    err(KIND_AGENT, format!("agent node {} has no :PROGRAM:", node.id), "add a :PROGRAM: property")
                })?;
                let raw_role = property(node, "ROLE").filter(|value| !value.trim().is_empty()).ok_or_else(|| {
                    err(KIND_AGENT, format!("agent node {} has no :ROLE:", node.id), "add a :ROLE: property")
                })?;
                crate::orchestration::roles::WorkRole::parse(raw_role.trim()).map_err(|e| {
                    err(KIND_AGENT, format!("agent node {} has invalid :ROLE:: {}", node.id, e.message), e.hint)
                })?;
            }
            other => {
                return Err(err(
                    KIND_INVALID,
                    format!("node {} has unsupported :KIND: {other}", node.id),
                    "use command or agent",
                ));
            }
        }
        prepared.push((kind, node, token));
    }
    let checkout_text = checkout_text(checkout);
    let mut runs = Vec::with_capacity(prepared.len());
    for (kind, node, token) in prepared {
        let run = match kind.as_str() {
            "command" => execute_command(&canonical_dir, node, &checkout_text, auto, trigger, &token)?,
            "agent" => dispatch_agent(paths, checkout, auto, node, trigger, &token)?,
            _ => unreachable!("validated above"),
        };
        runs.push(run);
    }
    Ok(runs)
}

fn observe_run(paths: &Paths, run: &AutomationRun) -> ObservedRunStatus {
    let Some(run_uuid) = run.run_uuid.as_deref().filter(|value| !value.is_empty()) else {
        return match automation_lock_held(paths, &run.checkout, &run.automation_id) {
            Ok(true) => ObservedRunStatus::Running,
            Ok(false) => ObservedRunStatus::Terminal {
                status: "failed",
                detail: Some("orphan trigger: running entry has no run_uuid to track".into()),
            },
            Err(error) => {
                eprintln!("core: automation lock probe failed: {}", error.message);
                ObservedRunStatus::Unreachable
            }
        };
    };
    let Some(stream) = client::connect_existing(paths) else {
        return ObservedRunStatus::Unreachable;
    };
    let attempt = run.attempt.unwrap_or(1);
    let params = serde_json::json!({"run_id": run_uuid, "attempt": attempt});
    match client::call(&stream, "run.get", params) {
        Ok(view) => match view["state"].as_str() {
            Some("completed") => ObservedRunStatus::Terminal { status: "succeeded", detail: None },
            Some("failed") => ObservedRunStatus::Terminal { status: "failed", detail: None },
            Some("cancelled") => ObservedRunStatus::Terminal { status: "cancelled", detail: None },
            Some("pending" | "ready" | "active" | "waiting" | "verifying") => ObservedRunStatus::Running,
            _ => ObservedRunStatus::Unreachable,
        },
        Err(error) if error.kind == "not_found" => ObservedRunStatus::Terminal {
            status: "failed",
            detail: Some(format!("dispatched run {run_uuid} was not found in core")),
        },
        Err(_) => ObservedRunStatus::Unreachable,
    }
}

fn reconcile_running_with(
    file: &mut AutomationFile,
    mut observe: impl FnMut(&AutomationRun) -> ObservedRunStatus,
) -> bool {
    let mut changed = false;
    let ended = now();
    for run in file.runs.values_mut() {
        if run.status != "running" {
            continue;
        }
        if let ObservedRunStatus::Terminal { status, detail } = observe(run) {
            run.status = status.into();
            run.ended_ms = Some(ended);
            if let Some(detail) = detail {
                run.stderr_summary = Some(detail);
            }
            changed = true;
        }
    }
    changed
}

fn reconcile_running_state(paths: &Paths) -> Result<(), RpcError> {
    let snapshot: Vec<(String, AutomationRun)> = with_state_lock(paths, || {
        let file = load(paths)?;
        Ok(file
            .runs
            .iter()
            .filter(|(_, run)| run.status == "running")
            .map(|(key, run)| (key.clone(), run.clone()))
            .collect())
    })?;
    if snapshot.is_empty() {
        return Ok(());
    }
    let updates: BTreeMap<String, ObservedRunStatus> = snapshot
        .iter()
        .filter_map(|(key, run)| match observe_run(paths, run) {
            status @ ObservedRunStatus::Terminal { .. } => Some((key.clone(), status)),
            ObservedRunStatus::Running | ObservedRunStatus::Unreachable => None,
        })
        .collect();
    if updates.is_empty() {
        return Ok(());
    }
    with_state_lock(paths, || {
        let mut file = load(paths)?;
        let changed = reconcile_running_with(&mut file, |run| {
            let key = run_key(&run.checkout, &run.automation_id, &run.node_id);
            updates.get(&key).cloned().unwrap_or(ObservedRunStatus::Unreachable)
        });
        if changed {
            save(paths, &file)?;
        }
        Ok(())
    })
}

fn checkouts_for(file: &AutomationFile, explicit: Option<&Path>) -> Vec<PathBuf> {
    if let Some(checkout) = explicit {
        return vec![checkout.to_path_buf()];
    }
    file.checkouts.iter().map(PathBuf::from).collect()
}

fn current_minute() -> (String, u32, u32, u32, u32, u32) {
    let now = time::OffsetDateTime::now_utc();
    let minute =
        format!("{:04}-{:02}-{:02}T{:02}:{:02}Z", now.year(), now.month() as u8, now.day(), now.hour(), now.minute());
    let weekday = (now.weekday().number_from_monday() % 7) as u32;
    (minute, now.minute() as u32, now.hour() as u32, now.day() as u32, now.month() as u8 as u32, weekday)
}

fn field_matches(field: &str, value: u32) -> bool {
    for part in field.split(',') {
        if let Some((start, end)) = part.split_once('-')
            && let (Ok(start), Ok(end)) = (start.parse::<u32>(), end.parse::<u32>())
            && start <= value
            && value <= end
        {
            return true;
        }
        if let Some((base, step)) = part.split_once('/') {
            let base = if base == "*" {
                0
            } else {
                let Ok(base) = base.parse::<u32>() else {
                    continue;
                };
                base
            };
            let Ok(step) = step.parse::<u32>() else {
                continue;
            };
            if step == 0 || value < base {
                continue;
            }
            if (value - base) % step == 0 {
                return true;
            }
            continue;
        }
        if let Ok(base) = part.parse::<u32>()
            && value == base
        {
            return true;
        }
    }
    false
}

fn cron_matches(expression: &str, minute: u32, hour: u32, day: u32, month: u32, weekday: u32) -> bool {
    let fields: Vec<&str> = expression.split_whitespace().collect();
    if fields.len() != 5 {
        return false;
    }
    let matches = |field: &str, value: u32| field == "*" || field_matches(field, value);
    matches(fields[0], minute)
        && matches(fields[1], hour)
        && matches(fields[2], day)
        && matches(fields[3], month)
        && matches(fields[4], weekday)
}

fn due_cron(trigger: &Option<AutomationTrigger>) -> bool {
    let Some(AutomationTrigger::Cron { expression }) = trigger else {
        return false;
    };
    let (_, minute, hour, day, month, weekday) = current_minute();
    cron_matches(expression, minute, hour, day, month, weekday)
}

fn event_dedupe_key(checkout: &str, event: &str, payload: Option<&str>) -> String {
    let digest = payload
        .map(|payload| {
            let bytes = Sha256::digest(payload.as_bytes());
            bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
        })
        .unwrap_or_else(|| "none".into());
    format!("{checkout}|{event}|{digest}")
}

pub fn register(paths: &Paths, checkout: &str) -> Result<serde_json::Value, RpcError> {
    let path = canonical_checkout(checkout)?;
    let text = checkout_text(&path);
    let (inserted, checkouts) = with_state_lock(paths, || {
        let mut file = load(paths)?;
        let inserted = file.checkouts.insert(text.clone());
        if inserted {
            save(paths, &file)?;
        }
        Ok((inserted, file.checkouts))
    })?;
    Ok(serde_json::json!({"checkout": text, "registered": inserted, "checkouts": checkouts}))
}

pub fn list(paths: &Paths, checkout: &str) -> Result<serde_json::Value, RpcError> {
    let path = canonical_checkout(checkout)?;
    let listed = list_automations(&path)?;
    let file = load(paths)?;
    let checkout_text = checkout_text(&path);
    let automations: Vec<serde_json::Value> = listed
        .automations
        .iter()
        .map(|auto| {
            serde_json::json!({
                "id": auto.id,
                "title": auto.definition.title,
                "definition_id": auto.definition.definition_id,
                "trigger": trigger_text(&auto.definition.trigger),
                "enabled": auto.definition.enabled,
                "file": auto.relative_path,
                "nodes": auto.definition.nodes.iter().map(|node| serde_json::json!({
                    "id": node.id,
                    "title": node.title,
                    "kind": property(node, "KIND").unwrap_or("command"),
                })).collect::<Vec<_>>(),
            })
        })
        .collect();
    let runs: Vec<&AutomationRun> = file.runs.values().filter(|run| run.checkout == checkout_text).collect();
    Ok(serde_json::json!({
        "checkout": checkout_text,
        "automations": automations,
        "issues": listed.issues,
        "runs": runs,
    }))
}

pub fn show(paths: &Paths, checkout: &str, auto_id: &str) -> Result<serde_json::Value, RpcError> {
    let path = canonical_checkout(checkout)?;
    let auto = show_automation(&path, auto_id)?;
    let checkout_text = checkout_text(&path);
    let file = load(paths)?;
    let runs: Vec<&AutomationRun> =
        file.runs.values().filter(|run| run.checkout == checkout_text && run.automation_id == auto_id).collect();
    Ok(serde_json::json!({
        "id": auto.id,
        "title": auto.definition.title,
        "definition_id": auto.definition.definition_id,
        "trigger": trigger_text(&auto.definition.trigger),
        "enabled": auto.definition.enabled,
        "file": auto.file_path,
        "relative_path": auto.relative_path,
        "properties": auto.definition.properties,
        "nodes": auto.definition.nodes.iter().map(|node| serde_json::json!({
            "id": node.id,
            "title": node.title,
            "kind": property(node, "KIND").unwrap_or("command"),
            "properties": node.properties,
        })).collect::<Vec<_>>(),
        "runs": runs,
    }))
}

enum TriggerClaim<'a> {
    Cron { key: &'a str, minute: &'a str },
    Event,
}

enum ClaimState {
    AlreadyFired,
    Skipped,
    Admitted,
}

enum AdmissionOutcome {
    AlreadyFired,
    Skipped,
    Executed(Vec<AutomationRun>),
    Failed(RpcError),
}

fn admit_and_execute(
    paths: &Paths,
    checkout: &Path,
    auto: &LoadedAutomation,
    trigger: &str,
    claim: TriggerClaim<'_>,
) -> Result<AdmissionOutcome, RpcError> {
    let checkout_text = checkout_text(checkout);
    let auto_lock = try_lock_automation(paths, &checkout_text, &auto.id)?;
    let state = with_state_lock(paths, || {
        let mut file = load(paths)?;
        if let TriggerClaim::Cron { key, minute } = claim {
            if file.last_cron.get(key).map(String::as_str) == Some(minute) {
                return Ok(ClaimState::AlreadyFired);
            }
            file.last_cron.insert(key.to_string(), minute.to_string());
        }
        if !auto.definition.enabled {
            skipped(&mut file, &checkout_text, auto, trigger, "disabled");
            save(paths, &file)?;
            return Ok(ClaimState::Skipped);
        }
        if auto_lock.is_none() || is_running(&file, &checkout_text, &auto.id) {
            skipped(&mut file, &checkout_text, auto, trigger, "running");
            save(paths, &file)?;
            return Ok(ClaimState::Skipped);
        }
        record_placeholder(&mut file, &checkout_text, auto, trigger);
        save(paths, &file)?;
        Ok(ClaimState::Admitted)
    })?;
    match state {
        ClaimState::AlreadyFired => return Ok(AdmissionOutcome::AlreadyFired),
        ClaimState::Skipped => return Ok(AdmissionOutcome::Skipped),
        ClaimState::Admitted => {}
    }
    let outcome = match execute_nodes(paths, checkout, auto, trigger) {
        Ok(executed) => {
            with_state_lock(paths, || {
                let mut file = load(paths)?;
                file.runs.remove(&run_key(&checkout_text, &auto.id, "*"));
                for run in &executed {
                    record_run(&mut file, run.clone());
                }
                save(paths, &file)?;
                Ok(())
            })?;
            AdmissionOutcome::Executed(executed)
        }
        Err(error) => {
            with_state_lock(paths, || {
                let mut file = load(paths)?;
                record_failed(&mut file, &checkout_text, auto, trigger, &error);
                save(paths, &file)?;
                Ok(())
            })?;
            AdmissionOutcome::Failed(error)
        }
    };
    drop(auto_lock);
    Ok(outcome)
}

pub fn tick(paths: &Paths, checkout: Option<&str>) -> Result<serde_json::Value, RpcError> {
    let explicit = match checkout {
        Some(raw) => Some(canonical_checkout(raw)?),
        None => None,
    };
    let (targets, checkouts_after_init, has_running) = with_state_lock(paths, || {
        let mut file = load(paths)?;
        if let Some(checkout) = &explicit
            && file.checkouts.insert(checkout_text(checkout))
        {
            save(paths, &file)?;
        }
        let targets = checkouts_for(&file, explicit.as_deref());
        let has_running = file.runs.values().any(|run| run.status == "running");
        Ok((targets, file.checkouts, has_running))
    })?;
    if targets.is_empty() && !has_running {
        return Ok(
            serde_json::json!({"runs": Vec::<AutomationRun>::new(), "issues": Vec::<serde_json::Value>::new(), "checkouts": checkouts_after_init}),
        );
    }
    if has_running {
        reconcile_running_state(paths)?;
    }
    let mut issues = Vec::new();
    let mut runs = Vec::new();
    for checkout in targets {
        let listed = match list_automations(&checkout) {
            Ok(listed) => listed,
            Err(error) => {
                issues.push(serde_json::json!({"checkout": checkout_text(&checkout), "kind": error.kind, "error": error.message}));
                continue;
            }
        };
        issues.extend(listed.issues.iter().cloned());
        let checkout_text = checkout_text(&checkout);
        for auto in listed.automations {
            if !due_cron(&auto.definition.trigger) {
                continue;
            }
            let trigger = trigger_text(&auto.definition.trigger);
            let key = auto_key(&checkout_text, &auto.id);
            let minute = current_minute().0;
            match admit_and_execute(
                paths,
                &checkout,
                &auto,
                &trigger,
                TriggerClaim::Cron { key: &key, minute: &minute },
            )? {
                AdmissionOutcome::Executed(executed) => runs.extend(executed),
                AdmissionOutcome::Failed(error) => {
                    issues.push(serde_json::json!({"automation_id": auto.id, "checkout": checkout_text, "kind": error.kind, "error": error.message}));
                }
                AdmissionOutcome::AlreadyFired | AdmissionOutcome::Skipped => {}
            }
        }
    }
    let checkouts = load(paths)?.checkouts;
    Ok(serde_json::json!({"runs": runs, "issues": issues, "checkouts": checkouts}))
}

pub fn emit(paths: &Paths, checkout: &str, event: &str, payload: Option<&str>) -> Result<serde_json::Value, RpcError> {
    let checkout = canonical_checkout(checkout)?;
    let checkout_text = checkout_text(&checkout);
    let key = event_dedupe_key(&checkout_text, event, payload);
    reconcile_running_state(paths)?;
    let listed = list_automations(&checkout)?;
    let claimed = with_state_lock(paths, || {
        let mut file = load(paths)?;
        if file.events.contains_key(&key) {
            return Ok(false);
        }
        file.events.insert(key.clone(), now());
        file.checkouts.insert(checkout_text.clone());
        save(paths, &file)?;
        Ok(true)
    })?;
    if !claimed {
        return Ok(
            serde_json::json!({"duplicate": true, "event": event, "runs": Vec::<AutomationRun>::new(), "matched": false}),
        );
    }
    let mut runs = Vec::new();
    let mut matched = false;
    let issues = listed.issues;
    for auto in listed.automations {
        let trigger_matches = matches!(
            &auto.definition.trigger,
            Some(AutomationTrigger::Event { event: trigger_event }) if trigger_event.as_str() == event
        );
        if !trigger_matches {
            continue;
        }
        matched = true;
        let trigger = trigger_text(&auto.definition.trigger);
        match admit_and_execute(paths, &checkout, &auto, &trigger, TriggerClaim::Event)? {
            AdmissionOutcome::Executed(executed) => runs.extend(executed),
            AdmissionOutcome::Failed(error) => return Err(error),
            AdmissionOutcome::AlreadyFired | AdmissionOutcome::Skipped => {}
        }
    }
    Ok(serde_json::json!({"duplicate": false, "event": event, "runs": runs, "issues": issues, "matched": matched}))
}

pub async fn daemon_loop(paths: Paths) {
    loop {
        let paths = paths.clone();
        match tokio::task::spawn_blocking(move || tick(&paths, None)).await {
            Ok(Ok(value)) => {
                if let Some(issues) = value["issues"].as_array() {
                    for issue in issues {
                        eprintln!("core: automation tick issue: {issue}");
                    }
                }
            }
            Ok(Err(error)) => {
                if error.kind != KIND_UNAVAILABLE {
                    eprintln!("core: automation tick ({}): {}", error.kind, error.message);
                }
            }
            Err(error) => {
                eprintln!("core: automation tick task failed: {error}");
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
