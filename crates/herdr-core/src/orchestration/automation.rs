//! Automation-v1: read-only tspec definitions, an explicit automation table,
//! cron/event triggering, and command or dispatched-agent node execution.

use crate::client;
use crate::paths::Paths;
use crate::rpc::RpcError;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

pub const FILE: &str = "automation.json";
pub const KIND_UNAVAILABLE: &str = "automation_unavailable";
pub const KIND_UNREADABLE: &str = "automation_unreadable";
pub const KIND_INVALID: &str = "automation_invalid";
pub const KIND_SCRIPT_PATH: &str = "automation_script_path";
pub const KIND_AGENT: &str = "automation_agent";
pub const TSPEC_BIN: &str = "tspec";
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

fn err(kind: &'static str, message: String, hint: impl Into<String>) -> RpcError {
    RpcError::new(kind, message, hint)
}

fn now() -> u64 {
    crate::runtime::now_ms()
}

fn automation_path(paths: &Paths) -> PathBuf {
    paths.state.join(crate::orchestration::DIR).join(FILE)
}

fn canonical_checkout(checkout: &str) -> PathBuf {
    std::fs::canonicalize(checkout).unwrap_or_else(|_| PathBuf::from(checkout))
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
    let parent = path.parent().ok_or_else(|| err(KIND_UNREADABLE, "automation state has no parent".into(), "inspect paths"))?;
    std::fs::create_dir_all(parent).map_err(|e| {
        err(KIND_UNREADABLE, format!("cannot create {}: {e}", parent.display()), "inspect the state directory")
    })?;
    let bytes = serde_json::to_vec_pretty(file).map_err(|e| {
        err(KIND_UNREADABLE, format!("cannot encode automation state: {e}"), "inspect the state directory")
    })?;
    crate::paths::write_atomic(&path, &bytes)
        .map_err(|e| err(KIND_UNREADABLE, format!("cannot write {}: {e}", path.display()), "inspect the state directory"))?;
    if let Some(parent) = path.parent() {
        let _ = crate::paths::sync_dir(Some(parent));
    }
    Ok(())
}

fn find_tspec() -> Result<PathBuf, RpcError> {
    let extensions: Vec<String> = if cfg!(windows) {
        std::env::var("PATHEXT")
            .unwrap_or_else(|_| ".EXE;.CMD;.BAT;.COM".into())
            .split(';')
            .map(|ext| ext.to_string())
            .collect()
    } else {
        vec![String::new()]
    };
    for directory in std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()) {
        for extension in &extensions {
            let candidate = directory.join(format!("tspec{extension}"));
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
    }
    Err(err(
        "tspec_unavailable",
        "tspec was not found on PATH".into(),
        "install tspec and put it on PATH",
    ))
}

fn tspec_package() -> Result<(String, String), RpcError> {
    let executable = find_tspec()?;
    let real = std::fs::canonicalize(&executable).unwrap_or(executable.clone());
    let root = real
        .parent()
        .and_then(Path::parent)
        .ok_or_else(|| err("tspec_unavailable", format!("cannot resolve tspec root from {}", executable.display()), "install tspec with dist/core/automation.js"))?;
    let module = root.join("dist/core/automation.js");
    if !module.is_file() {
        return Err(err(
            "tspec_unavailable",
            format!("tspec at {} does not expose the automation module {}", executable.display(), module.display()),
            "install a tspec build with dist/core/automation.js",
        ));
    }
    let version = std::fs::read(root.join("package.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .and_then(|value| value["version"].as_str().map(str::to_string))
        .unwrap_or_else(|| "unknown".into());
    Ok((module.to_string_lossy().into_owned(), version))
}

fn bridge(checkout: &Path, action: &str, auto_id: Option<&str>) -> Result<serde_json::Value, RpcError> {
    let (module, version) = tspec_package()?;
    let mut command = Command::new(NODE_BIN);
    command.args(["--input-type=module", "-e", AUTOMATION_BRIDGE, "--", &module, action]);
    command.arg(checkout);
    if let Some(auto_id) = auto_id {
        command.arg(auto_id);
    }
    command.current_dir(checkout).env("TSPEC_AUTOMATION_VERSION", &version);
    let output = command.output().map_err(|e| {
        err("tspec_unavailable", format!("cannot run the automation bridge: {e}"), "check node and tspec installation")
    })?;
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    if !output.status.success() {
        let kind = if stderr.contains("automation module is missing") { "tspec_unavailable" } else { KIND_INVALID };
        return Err(err(kind, format!("automation bridge failed: {stderr}"), "fix the automation definition or tspec installation"));
    }
    serde_json::from_slice(&output.stdout).map_err(|e| {
        err(KIND_INVALID, format!("automation bridge returned invalid JSON: {e}"), "inspect the tspec automation module")
    })
}

fn list_automations(checkout: &Path) -> Result<AutomationList, RpcError> {
    let value = bridge(checkout, "list", None)?;
    serde_json::from_value(value).map_err(|e| {
        err(KIND_INVALID, format!("automation list has an unexpected shape: {e}"), "inspect the tspec automation module")
    })
}

fn show_automation(checkout: &Path, auto_id: &str) -> Result<LoadedAutomation, RpcError> {
    let value = bridge(checkout, "show", Some(auto_id))?;
    serde_json::from_value(value).map_err(|e| {
        err(KIND_INVALID, format!("automation {auto_id} has an unexpected shape: {e}"), "inspect auto.org and the tspec automation module")
    })
}

fn property<'a>(node: &'a AutomationNode, key: &str) -> Option<&'a str> {
    node.properties
        .iter()
        .find(|(candidate, _)| candidate.eq_ignore_ascii_case(key))
        .map(|(_, value)| value.as_str())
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
    file.runs.values().any(|run| {
        run.checkout == checkout && run.automation_id == auto_id && run.status == "running"
    })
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

fn read_limited(reader: impl Read + Send + 'static) -> std::thread::JoinHandle<Vec<u8>> {
    std::thread::spawn(move || {
        let mut body = Vec::new();
        let _ = reader.take(OUTPUT_LIMIT_BYTES as u64 + 1).read_to_end(&mut body);
        body
    })
}

pub fn validate_command_paths(command: &str) -> Result<(), RpcError> {
    for raw in command.split_whitespace() {
        let token = raw.trim_matches(|c| matches!(c, '\'' | '"' | ';'));
        if token.is_empty() || token.starts_with('-') || token.contains('=') {
            continue;
        }
        let path = Path::new(token);
        if path.is_absolute() || token.starts_with("./") || token.starts_with("../") || token.contains('\\') {
            return Err(err(KIND_SCRIPT_PATH, format!("command path {token:?} is absolute or escapes scripts/"), "use a relative path under scripts/"));
        }
        if token.contains('/') {
            if !token.starts_with("scripts/") {
                return Err(err(KIND_SCRIPT_PATH, format!("command path {token:?} is outside scripts/"), "use a relative path under scripts/"));
            }
            let normalized = Path::new("scripts").join(token.strip_prefix("scripts/").unwrap_or(token));
            let mut components = normalized.components();
            if components.any(|part| matches!(part, std::path::Component::ParentDir)) {
                return Err(err(KIND_SCRIPT_PATH, format!("command path {token:?} escapes scripts/"), "use a relative path under scripts/"));
            }
        }
    }
    Ok(())
}

fn command_timeout(node: &AutomationNode) -> Duration {
    property(node, "TIMEOUT")
        .and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|seconds| *seconds > 0 && *seconds <= COMMAND_TIMEOUT_SECS)
        .map(Duration::from_secs)
        .unwrap_or(Duration::from_secs(COMMAND_TIMEOUT_SECS))
}

fn execute_command(dir: &Path, node: &AutomationNode, checkout: &str, auto: &LoadedAutomation, trigger: &str) -> Result<AutomationRun, RpcError> {
    let command = property(node, "CMD").filter(|value| !value.trim().is_empty()).ok_or_else(|| {
        err(KIND_INVALID, format!("command node {} has no :CMD:", node.id), "add a :CMD: property")
    })?;
    validate_command_paths(command)?;
    let started = now();
    let timeout = command_timeout(node);
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(command)
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| err(KIND_INVALID, format!("cannot start command node {}: {e}", node.id), "check the script and interpreter"))?;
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
                return Err(err(KIND_INVALID, format!("cannot wait for command node {}: {e}", node.id), "inspect the command"));
            }
        }
    };
    let stdout = stdout.and_then(|thread| thread.join().ok()).unwrap_or_default();
    let stderr = stderr.and_then(|thread| thread.join().ok()).unwrap_or_default();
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
    })
}

fn direct_task_key(auto_id: &str, node_id: &str) -> String {
    let raw = format!("automation-{auto_id}-{node_id}");
    let key: String = raw
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') { c } else { '-' })
        .collect();
    let key = key.trim_matches('-').to_string();
    if key.is_empty() { "automation-node".into() } else { key.chars().take(128).collect() }
}

fn dispatch_agent(paths: &Paths, checkout: &Path, auto: &LoadedAutomation, node: &AutomationNode, trigger: &str) -> Result<AutomationRun, RpcError> {
    let program = property(node, "PROGRAM").filter(|value| !value.trim().is_empty()).ok_or_else(|| {
        err(KIND_AGENT, format!("agent node {} has no :PROGRAM: and no configured default", node.id), "add a :PROGRAM: property")
    })?;
    let role = property(node, "ROLE").filter(|value| !value.trim().is_empty()).unwrap_or("executor");
    let token = std::env::var(crate::orchestration::identity::COORDINATOR_TOKEN)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| crate::orchestration::identity::coordinator_token_from_file(&paths.coordinator_token_path))
        .ok_or_else(|| err(KIND_AGENT, "coordinator token is required to dispatch an agent node".into(), "run as the coordinator"))?;
    let argv: Vec<String> = program.split_whitespace().map(str::to_string).collect();
    let params = serde_json::json!({
        "checkout": checkout_text(checkout),
        "direct": true,
        "task_id": direct_task_key(&auto.id, &node.id),
        "title": node.title,
        "prompt": node.title,
        "role": role,
        "whole_repo": true,
        "program": argv,
        "coordinator_token": token,
    });
    let stream = client::connect_or_start(paths).map_err(|e| err(KIND_AGENT, format!("cannot connect to core for agent node {}: {}", node.id, e.message), "start the core"))?;
    let result = client::call(&stream, "run.delegate", params).map_err(|e| err(KIND_AGENT, format!("agent node {} dispatch failed: {}", node.id, e.message), "inspect the run"))?;
    let started = now();
    let run_uuid = result["run"]["run_uuid"].as_str().or_else(|| result["run"]["run_id"].as_str()).map(str::to_string);
    Ok(AutomationRun {
        automation_id: auto.id.clone(),
        node_id: node.id.clone(),
        checkout: checkout_text(checkout),
        trigger: trigger.into(),
        status: "running".into(),
        started_ms: started,
        ended_ms: None,
        exit_code: None,
        timed_out: false,
        output_summary: Some(result.to_string()),
        stderr_summary: None,
        skip_reason: None,
        run_uuid,
    })
}

fn execute_nodes(paths: &Paths, file: &mut AutomationFile, checkout: &Path, auto: &LoadedAutomation, trigger: &str) -> Result<Vec<AutomationRun>, RpcError> {
    let checkout_text = checkout_text(checkout);
    let mut runs = Vec::new();
    for node in &auto.definition.nodes {
        let kind = property(node, "KIND").unwrap_or("command").to_ascii_lowercase();
        let run = match kind.as_str() {
            "command" => execute_command(Path::new(&auto.dir), node, &checkout_text, auto, trigger)?,
            "agent" => dispatch_agent(paths, checkout, auto, node, trigger)?,
            other => {
                return Err(err(KIND_INVALID, format!("node {} has unsupported :KIND: {other}", node.id), "use command or agent"));
            }
        };
        record_run(file, run.clone());
        runs.push(run);
    }
    Ok(runs)
}

fn checkouts_for(file: &AutomationFile, explicit: Option<&str>) -> Vec<PathBuf> {
    if let Some(checkout) = explicit {
        return vec![canonical_checkout(checkout)];
    }
    file.checkouts.iter().map(PathBuf::from).collect()
}

fn current_minute() -> (String, u32, u32, u32, u32, u32) {
    let now = time::OffsetDateTime::now_utc();
    let minute = format!("{:04}-{:02}-{:02}T{:02}:{:02}Z", now.year(), now.month() as u8, now.day(), now.hour(), now.minute());
    let weekday = (now.weekday().number_from_monday() % 7) as u32;
    (minute, now.minute() as u32, now.hour() as u32, now.day() as u32, now.month() as u8 as u32, weekday)
}

fn field_matches(field: &str, value: u32) -> bool {
    for part in field.split(',') {
        if let Some((start, end)) = part.split_once('-')
            && let (Ok(start), Ok(end)) = (start.parse::<u32>(), end.parse::<u32>())
            && start <= value && value <= end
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
    let digest = payload.map(|payload| {
        let bytes = Sha256::digest(payload.as_bytes());
        bytes.iter().map(|b| format!("{b:02x}")).collect::<String>()
    }).unwrap_or_else(|| "none".into());
    format!("{checkout}|{event}|{digest}")
}

fn events_for(file: &AutomationFile, checkout: &str, event: &str) -> bool {
    file.events.keys().any(|key| key.starts_with(&format!("{checkout}|{event}|")))
}

pub fn register(paths: &Paths, checkout: &str) -> Result<serde_json::Value, RpcError> {
    let path = canonical_checkout(checkout);
    let text = checkout_text(&path);
    let mut file = load(paths)?;
    let inserted = file.checkouts.insert(text.clone());
    if inserted {
        save(paths, &file)?;
    }
    Ok(serde_json::json!({"checkout": text, "registered": inserted, "checkouts": file.checkouts}))
}

pub fn list(paths: &Paths, checkout: &str) -> Result<serde_json::Value, RpcError> {
    let path = canonical_checkout(checkout);
    let listed = list_automations(&path)?;
    let file = load(paths)?;
    let checkout_text = checkout_text(&path);
    let automations: Vec<serde_json::Value> = listed.automations.iter().map(|auto| serde_json::json!({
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
    })).collect();
    let runs: Vec<&AutomationRun> = file.runs.values().filter(|run| run.checkout == checkout_text).collect();
    Ok(serde_json::json!({
        "checkout": checkout_text,
        "automations": automations,
        "issues": listed.issues,
        "runs": runs,
    }))
}

pub fn show(paths: &Paths, checkout: &str, auto_id: &str) -> Result<serde_json::Value, RpcError> {
    let path = canonical_checkout(checkout);
    let auto = show_automation(&path, auto_id)?;
    let checkout_text = checkout_text(&path);
    let file = load(paths)?;
    let runs: Vec<&AutomationRun> = file.runs.values().filter(|run| run.checkout == checkout_text && run.automation_id == auto_id).collect();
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

pub fn tick(paths: &Paths, checkout: Option<&str>) -> Result<serde_json::Value, RpcError> {
    let explicit = checkout.map(canonical_checkout);
    let mut file = load(paths)?;
    if let Some(checkout) = &explicit {
        file.checkouts.insert(checkout_text(checkout));
    }
    let targets = checkouts_for(&file, explicit.as_deref().map(|path| path.to_str().unwrap_or_default()));
    let mut issues = Vec::new();
    let mut runs = Vec::new();
    for checkout in targets {
        let listed = match list_automations(&checkout) {
            Ok(listed) => listed,
            Err(error) => {
                issues.push(serde_json::json!({"checkout": checkout_text(&checkout), "error": error.message}));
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
            if file.last_cron.get(&key) == Some(&minute) {
                continue;
            }
            file.last_cron.insert(key, minute);
            if !auto.definition.enabled {
                skipped(&mut file, &checkout_text, &auto, &trigger, "disabled");
                continue;
            }
            if is_running(&file, &checkout_text, &auto.id) {
                skipped(&mut file, &checkout_text, &auto, &trigger, "running");
                continue;
            }
            match execute_nodes(paths, &mut file, &checkout, &auto, &trigger) {
                Ok(executed) => runs.extend(executed),
                Err(error) => {
                    issues.push(serde_json::json!({"automation_id": auto.id, "checkout": checkout_text, "error": error.message}));
                }
            }
        }
    }
    save(paths, &file)?;
    Ok(serde_json::json!({"runs": runs, "issues": issues, "checkouts": file.checkouts}))
}

pub fn emit(paths: &Paths, checkout: &str, event: &str, payload: Option<&str>) -> Result<serde_json::Value, RpcError> {
    let checkout = canonical_checkout(checkout);
    let checkout_text = checkout_text(&checkout);
    let key = event_dedupe_key(&checkout_text, event, payload);
    let mut file = load(paths)?;
    if file.events.contains_key(&key) {
        return Ok(serde_json::json!({"duplicate": true, "event": event, "runs": Vec::<AutomationRun>::new()}));
    }
    file.events.insert(key, now());
    file.checkouts.insert(checkout_text.clone());
    let listed = list_automations(&checkout)?;
    let mut runs = Vec::new();
    let issues = listed.issues;
    for auto in listed.automations {
        let trigger_matches = matches!(&auto.definition.trigger, Some(AutomationTrigger::Event { event: trigger_event }) if trigger_event.as_str() == event);
        if !trigger_matches {
            continue;
        }
        let trigger = trigger_text(&auto.definition.trigger);
        if !auto.definition.enabled {
            skipped(&mut file, &checkout_text, &auto, &trigger, "disabled");
            continue;
        }
        if is_running(&file, &checkout_text, &auto.id) {
            skipped(&mut file, &checkout_text, &auto, &trigger, "running");
            continue;
        }
        let executed = execute_nodes(paths, &mut file, &checkout, &auto, &trigger)?;
        runs.extend(executed);
    }
    save(paths, &file)?;
    Ok(serde_json::json!({"duplicate": false, "event": event, "runs": runs, "issues": issues, "matched": events_for(&file, &checkout_text, event)}))
}

pub async fn daemon_loop(paths: Paths) {
    loop {
        let paths = paths.clone();
        let _ = tokio::task::spawn_blocking(move || {
            if let Err(error) = tick(&paths, None)
                && !error.message.contains("tspec was not found") {
                    eprintln!("core: automation tick: {}", error.message);
                }
        })
        .await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write as _;

    #[test]
    fn cron_matches_wildcards_ranges_and_steps() {
        assert!(cron_matches("* * * * *", 31, 23, 30, 12, 4));
        assert!(cron_matches("*/5 0-2 * * *", 25, 2, 1, 1, 1));
        assert!(cron_matches("0,30 1 1,15 * 1-5", 0, 1, 15, 7, 3));
        assert!(!cron_matches("*/5 3 * * *", 25, 2, 1, 1, 1));
        assert!(!cron_matches("bad", 1, 1, 1, 1, 1));
    }

    #[test]
    fn command_paths_are_limited_to_scripts() {
        assert!(validate_command_paths("scripts/check.sh").is_ok());
        assert!(validate_command_paths("node scripts/check.mjs --all").is_ok());
        assert_eq!(validate_command_paths("/bin/sh").unwrap_err().kind, KIND_SCRIPT_PATH);
        assert_eq!(validate_command_paths("scripts/../escape.sh").unwrap_err().kind, KIND_SCRIPT_PATH);
        assert_eq!(validate_command_paths("other/check.sh").unwrap_err().kind, KIND_SCRIPT_PATH);
    }

    #[test]
    fn automation_file_round_trips_and_refuses_other_formats() {
        let root = crate::test_tmp().join(format!("hc-automation-file-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&root).unwrap();
        let paths = Paths {
            socket: root.join("core.sock"),
            holder_socket: root.join("holder.sock"),
            state: root.join("state"),
            config: root.join("config.toml"),
            coordinator_token_path: root.join("token"),
        };
        let mut file = AutomationFile { format_version: 1, ..Default::default() };
        file.checkouts.insert("/repo".into());
        save(&paths, &file).unwrap();
        assert_eq!(load(&paths).unwrap().checkouts, BTreeSet::from(["/repo".to_string()]));
        let bad = AutomationFile { format_version: 2, ..Default::default() };
        save(&paths, &bad).unwrap();
        assert_eq!(load(&paths).unwrap_err().kind, KIND_UNREADABLE);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn a_command_node_records_exit_and_bounded_output() {
        let root = crate::test_tmp().join(format!("hc-automation-command-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(root.join("scripts")).unwrap();
        let mut script = std::fs::File::create(root.join("scripts/check.sh")).unwrap();
        writeln!(script, "printf 'ok-output'; printf 'err-output' >&2").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(root.join("scripts/check.sh"), std::fs::Permissions::from_mode(0o755)).unwrap();
        }
        let auto = LoadedAutomation {
            id: "demo".into(),
            dir: root.to_string_lossy().into_owned(),
            file_path: root.join("auto.org").to_string_lossy().into_owned(),
            relative_path: "auto.org".into(),
            definition: AutomationDefinition {
                definition_id: "demo".into(),
                title: "Demo".into(),
                trigger: Some(AutomationTrigger::Event { event: "change.archived".into() }),
                enabled: true,
                properties: BTreeMap::new(),
                nodes: vec![AutomationNode {
                    id: "check".into(),
                    title: "Check".into(),
                    properties: BTreeMap::from([("KIND".into(), "command".into()), ("CMD".into(), "sh scripts/check.sh".into())]),
                }],
            },
        };
        let mut file = AutomationFile { format_version: 1, ..Default::default() };
        let run = execute_command(&root, &auto.definition.nodes[0], "/repo", &auto, "event change.archived").unwrap();
        record_run(&mut file, run.clone());
        assert_eq!(run.status, "succeeded");
        assert_eq!(run.exit_code, Some(0));
        assert!(run.output_summary.as_deref().is_some_and(|text| text.contains("ok-output")));
        std::fs::remove_dir_all(root).unwrap();
    }
}
