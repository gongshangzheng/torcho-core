use crate::api::Ctx;
use crate::api::terminal_io::MAX_READ_BATCH_BYTES;
use crate::api::types::{GraphListParams, RunView};
use crate::orchestration::batch::{BatchItemState, BatchScopeKey, BatchStatus, BatchTable, BatchTaskIdentity};
use crate::orchestration::core_sm::AgentRow;
use crate::orchestration::core_store::OutboxIntentKind;
use crate::orchestration::git;
use crate::orchestration::graph;
use crate::orchestration::occupancy::AuthoritativeFacts;
use crate::orchestration::run::Run;
use crate::orchestration::types::{ProvisioningReceipt, WorkspaceRecord};
use crate::orchestration::workspace::{MANDATORY_ITEMS, PreflightReport};
use crate::rpc::RpcError;
use crate::runtime::State;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct Items<T> {
    pub items: Vec<T>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct RunSnapshot {
    pub run_uuid: String,
    pub node_uuid: String,
    pub node_kind: Option<crate::orchestration::core_sm::NodeKind>,
    pub title: Option<String>,
    pub agent_uuid: String,
    pub decision_pending: Option<crate::api::types::DecisionPendingView>,
    pub worktree_uuid: Option<String>,
    pub attempt: u32,
    pub state: String,
    pub revision: u64,
    pub summary: Option<String>,
    pub outcome: Option<String>,
    pub ended: Option<bool>,
    pub exit_code: Option<i32>,
    pub duration_ms: Option<u64>,
    pub output_summary: Option<String>,
    pub failure_reason: Option<String>,
    pub termination_reason: Option<String>,
    pub stdout_path: Option<String>,
    pub stderr_path: Option<String>,
    pub stdout_summary: Option<String>,
    pub stderr_summary: Option<String>,
    pub stdout_truncated: Option<bool>,
    pub stderr_truncated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env_keys: Vec<String>,
    pub full: RunView,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct RunItem {
    #[serde(flatten)]
    pub minimal: RunMinimal,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub full: Option<RunView>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct RunMinimal {
    pub run_uuid: String,
    pub node_uuid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_kind: Option<crate::orchestration::core_sm::NodeKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub agent_uuid: String,
    pub worktree_uuid: Option<String>,
    pub attempt: u32,
    pub state: String,
    pub revision: u64,
    pub summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub termination_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stdout_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stderr_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stdout_summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stderr_summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stdout_truncated: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stderr_truncated: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env_keys: Vec<String>,
}

fn select<'a, T>(values: &'a BTreeMap<String, T>, ids: &[String]) -> Result<Vec<&'a T>, RpcError> {
    let missing: Vec<&str> = ids.iter().filter(|id| !values.contains_key(*id)).map(String::as_str).collect();
    if !missing.is_empty() {
        return Err(RpcError::new("not_found", format!("unknown IDs: {missing:?}"), "check all requested IDs"));
    }
    Ok(ids.iter().map(|id| &values[id]).collect())
}

pub fn run_get_batch(
    runs: &BTreeMap<String, RunSnapshot>,
    ids: &[String],
    full: bool,
) -> Result<Items<RunItem>, RpcError> {
    Ok(Items {
        items: select(runs, ids)?
            .into_iter()
            .map(|r| RunItem {
                minimal: RunMinimal {
                    run_uuid: r.run_uuid.clone(),
                    node_uuid: r.node_uuid.clone(),
                    node_kind: r.node_kind,
                    title: r.title.clone(),
                    agent_uuid: r.agent_uuid.clone(),
                    worktree_uuid: r.worktree_uuid.clone(),
                    attempt: r.attempt,
                    state: r.state.clone(),
                    revision: r.revision,
                    summary: r.summary.clone(),
                    outcome: r.outcome.clone(),
                    ended: r.ended,
                    exit_code: r.exit_code,
                    duration_ms: r.duration_ms,
                    output_summary: r.output_summary.clone(),
                    failure_reason: r.failure_reason.clone(),
                    termination_reason: r.termination_reason.clone(),
                    stdout_path: r.stdout_path.clone(),
                    stderr_path: r.stderr_path.clone(),
                    stdout_summary: r.stdout_summary.clone(),
                    stderr_summary: r.stderr_summary.clone(),
                    stdout_truncated: r.stdout_truncated,
                    stderr_truncated: r.stderr_truncated,
                    cwd: r.cwd.clone(),
                    env_keys: r.env_keys.clone(),
                },
                full: full.then(|| r.full.clone()),
            })
            .collect(),
    })
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct BatchItemView {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<BatchTaskIdentity>,
    #[serde(default)]
    pub target: crate::orchestration::batch::BatchExecutionTarget,
    pub node_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_kind: Option<crate::orchestration::core_sm::NodeKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    pub agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_handle: Option<String>,
    pub worktree_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_label: Option<crate::terminals::TerminalLabel>,
    pub attempt: Option<u32>,
    pub state: BatchItemState,
    pub stage: Option<String>,
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub termination_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stdout_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stderr_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stdout_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stderr_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stdout_truncated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stderr_truncated: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env_keys: Vec<String>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct BatchView {
    pub request_id: String,
    pub batch_id: String,
    pub status: BatchStatus,
    pub fingerprint: String,
    pub source_sha256: BTreeMap<String, String>,
    pub items: Vec<BatchItemView>,
}

pub fn batch_get(
    table: &BatchTable,
    core_id: &str,
    store_id: &str,
    ids: &[String],
) -> Result<Items<BatchView>, RpcError> {
    let mut found = Vec::with_capacity(ids.len());
    let mut missing = Vec::new();
    for id in ids {
        match table.get(&BatchScopeKey::new(core_id, store_id, id)) {
            Ok(record) => found.push(record),
            Err(err) if err.kind == "not_found" => missing.push(id.as_str()),
            Err(err) => return Err(err),
        }
    }
    if !missing.is_empty() {
        return Err(RpcError::new("not_found", format!("unknown IDs: {missing:?}"), "check all requested IDs"));
    }
    Ok(Items {
        items: found
            .into_iter()
            .map(|r| BatchView {
                request_id: r.request_id().into(),
                batch_id: r.batch_id.clone(),
                status: r.status,
                fingerprint: r.content_fingerprint().into(),
                source_sha256: r.source_sha256.clone(),
                items: r
                    .items
                    .iter()
                    .map(|i| BatchItemView {
                        run_uuid: None,
                        task: i.task.clone(),
                        target: i.target.clone(),
                        node_uuid: i.node_uuid.clone(),
                        node_kind: None,
                        title: None,
                        summary: None,
                        agent_uuid: i.agent_uuid.clone(),
                        node_handle: None,
                        agent_handle: None,
                        worktree_uuid: i.worktree_uuid.clone(),
                        terminal: i.reserved_terminal_id.clone(),
                        terminal_label: None,
                        attempt: i.attempt,
                        state: i.state,
                        stage: i.stage.clone(),
                        reason: i.reason.clone(),
                        ended: None,
                        outcome: None,
                        exit_code: None,
                        duration_ms: None,
                        output_summary: None,
                        failure_reason: None,
                        termination_reason: None,
                        stdout_path: None,
                        stderr_path: None,
                        stdout_summary: None,
                        stderr_summary: None,
                        stdout_truncated: None,
                        stderr_truncated: None,
                        cwd: None,
                        env_keys: Vec::new(),
                    })
                    .collect(),
            })
            .collect(),
    })
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct GraphLeaf {
    pub id: String,
    pub files: Vec<String>,
    pub resources: Vec<String>,
    pub conflict_holders: Vec<String>,
    #[serde(default)]
    pub claimable_by: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub out_of_scope: Option<String>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct GraphSnapshot {
    pub change: String,
    pub ready: usize,
    pub waves: Vec<Vec<String>>,
    pub counts: graph::Counts,
    pub leaves: Vec<GraphLeaf>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct GraphItem {
    pub change: String,
    pub ready: usize,
    pub waves: Vec<Vec<String>>,
    pub counts: graph::Counts,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub leaves: Option<Vec<GraphLeaf>>,
}

pub fn graph_list(
    graphs: &BTreeMap<String, GraphSnapshot>,
    ids: &[String],
    full: bool,
) -> Result<Items<GraphItem>, RpcError> {
    Ok(Items {
        items: select(graphs, ids)?
            .into_iter()
            .map(|g| GraphItem {
                change: g.change.clone(),
                ready: g.ready,
                waves: g.waves.clone(),
                counts: g.counts.clone(),
                leaves: full.then(|| g.leaves.clone()),
            })
            .collect(),
    })
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct PreflightGate {
    pub name: String,
    pub blocked: bool,
    pub fact: String,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct WorktreeSnapshot {
    pub worktree_uuid: String,
    pub handle: String,
    pub state: String,
    pub retention_intents: Vec<String>,
    pub active_agents: Vec<String>,
    pub retention_intent_handles: Vec<String>,
    pub active_agent_handles: Vec<String>,
    pub preflight: Vec<PreflightGate>,
}

pub fn workspace_preflight_batch(
    worktrees: &BTreeMap<String, WorktreeSnapshot>,
    ids: &[String],
) -> Result<Items<WorktreeSnapshot>, RpcError> {
    Ok(Items { items: select(worktrees, ids)?.into_iter().cloned().collect() })
}

pub const MAX_READ_BATCH_ITEMS: usize = 64;
pub const READ_BATCH_OPERATION: &str = "run.read_batch";

#[derive(Clone, Debug)]
pub struct TerminalSnapshot {
    pub text: String,
    pub complete: bool,
}

#[derive(Clone, Debug)]
pub struct ReadRequest {
    pub id: String,
    pub max_bytes: usize,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct TerminalReadError {
    pub kind: String,
    pub message: String,
    pub hint: String,
}

impl From<RpcError> for TerminalReadError {
    fn from(error: RpcError) -> Self {
        Self { kind: error.kind, message: error.message, hint: error.hint }
    }
}

#[derive(Serialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct TerminalItem {
    pub id: String,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub text: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub complete: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub truncated: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<TerminalReadError>,
}

impl TerminalItem {
    fn ok(id: String, text: String, complete: bool, truncated: bool) -> Self {
        Self { id, ok: true, text: Some(text), complete: Some(complete), truncated: Some(truncated), error: None }
    }

    fn err(id: String, error: RpcError) -> Self {
        Self { id, ok: false, text: None, complete: None, truncated: None, error: Some(error.into()) }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TargetLocation {
    Local {
        terminal_id: u32,
        terminal_address: String,
        bound_pid: Option<u32>,
        bound_started_ms: Option<u64>,
    },
    Remote {
        machine_id: String,
        terminal_address: String,
        bound_pid: Option<u32>,
        bound_started_ms: Option<u64>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedTarget {
    pub run_id: String,
    pub attempt: u32,
    pub worktree_uuid: Option<String>,
    pub location: TargetLocation,
    pub operation: &'static str,
}

#[derive(Clone, Debug, Default)]
pub struct ReadCallerAuth {
    pub bound_run: Option<(String, crate::orchestration::roles::Role)>,
    pub coordinator_authorized: bool,
}

pub(in crate::api) fn truncate_utf8_tail(text: &str, max_bytes: usize) -> (&str, bool) {
    let mut start = text.len().saturating_sub(max_bytes);
    while !text.is_char_boundary(start) {
        start += 1;
    }
    (&text[start..], start != 0)
}

fn validate_read_batch_requests(requests: &[ReadRequest]) -> Result<(), RpcError> {
    if requests.len() > MAX_READ_BATCH_ITEMS {
        return Err(RpcError::invalid_params(format!(
            "run.read_batch accepts at most {MAX_READ_BATCH_ITEMS} items, got {}",
            requests.len()
        )));
    }
    for request in requests {
        if request.max_bytes > MAX_READ_BATCH_BYTES {
            return Err(RpcError::invalid_params(format!(
                "run.read_batch request {:?} max_bytes {} exceeds {MAX_READ_BATCH_BYTES} bytes",
                request.id, request.max_bytes
            )));
        }
    }
    Ok(())
}

fn enforce_response_limit(result: &Items<TerminalItem>) -> Result<(), RpcError> {
    let encoded_len = serde_json::to_vec(result)
        .map_err(|error| RpcError::new("internal", format!("cannot encode run.read_batch result: {error}"), ""))?
        .len();
    if encoded_len > MAX_READ_BATCH_BYTES {
        return Err(RpcError::new(
            "response_too_large",
            format!("run.read_batch response exceeds {MAX_READ_BATCH_BYTES} bytes ({encoded_len} bytes)"),
            "request fewer items or smaller max_bytes",
        ));
    }
    Ok(())
}

pub fn run_read_batch(
    results: &BTreeMap<String, Result<TerminalSnapshot, RpcError>>,
    requests: &[ReadRequest],
) -> Result<Items<TerminalItem>, RpcError> {
    validate_read_batch_requests(requests)?;
    let items = requests
        .iter()
        .map(|request| match results.get(&request.id) {
            Some(Ok(terminal)) => {
                let (text, truncated) = truncate_utf8_tail(&terminal.text, request.max_bytes);
                TerminalItem::ok(request.id.clone(), text.into(), terminal.complete && !truncated, truncated)
            }
            Some(Err(error)) => TerminalItem::err(request.id.clone(), error.clone()),
            None => TerminalItem::err(
                request.id.clone(),
                RpcError::new("not_found", format!("unknown ID: {}", request.id), "check all requested IDs"),
            ),
        })
        .collect();
    let batch = Items { items };
    enforce_response_limit(&batch)?;
    Ok(batch)
}

fn agent_for_run<'a>(st: &'a State, record: &Run) -> Option<&'a AgentRow> {
    let state = st.orchestration.core.state();
    state.agents.get(&record.agent_uuid).or_else(|| {
        record
            .terminal
            .as_deref()
            .and_then(|address| state.agents.values().find(|agent| agent.terminal_address.as_deref() == Some(address)))
    })
}

fn run_snapshot(st: &State, record: &Run) -> RunSnapshot {
    let state = st.orchestration.core.state();
    let agent = agent_for_run(st, record);
    let node = state.nodes.get(&record.node_uuid);
    let node_uuid = record.node_uuid.clone();
    let revision = node.map(|node| node.revision).unwrap_or(0);
    let agent_uuid = record.agent_uuid.clone();
    let worktree_uuid = agent.and_then(|agent| agent.worktree_uuid.clone()).or_else(|| record.workspace_id.clone());
    let deterministic = state.deterministic_results.get(&node_uuid).cloned();
    let decision_pending = node.and_then(|node| super::pending_decision(state, node));
    let full = super::run_view_in_state(Some(st), record);
    RunSnapshot {
        run_uuid: record.run_id.clone(),
        node_uuid,
        node_kind: node.map(|n| n.node_kind),
        title: node.map(|n| n.title.clone()).or_else(|| record.task.title.clone()),
        agent_uuid,
        decision_pending,
        worktree_uuid,
        attempt: record.attempt,
        state: node
            .map(|node| super::wire(&node.state))
            .unwrap_or_else(|| super::wire(&crate::orchestration::core_sm::NodeState::Pending)),
        revision,
        summary: node.map(|n| n.summary.clone()).or_else(|| record.task.title.clone()),
        outcome: deterministic.as_ref().map(|r| r.outcome.clone()),
        ended: deterministic.as_ref().map(|r| r.ended),
        exit_code: deterministic.as_ref().and_then(|r| r.exit_code),
        duration_ms: deterministic.as_ref().and_then(|r| r.duration_ms),
        output_summary: deterministic.as_ref().and_then(|r| r.output_summary.clone()),
        failure_reason: deterministic.as_ref().and_then(|r| r.failure_reason.clone()),
        termination_reason: deterministic.as_ref().and_then(|r| r.termination_reason.clone()),
        stdout_path: deterministic.as_ref().and_then(|r| r.stdout_path.clone()),
        stderr_path: deterministic.as_ref().and_then(|r| r.stderr_path.clone()),
        stdout_summary: deterministic.as_ref().and_then(|r| r.stdout_summary.clone()),
        stderr_summary: deterministic.as_ref().and_then(|r| r.stderr_summary.clone()),
        stdout_truncated: deterministic.as_ref().and_then(|r| r.stdout_truncated),
        stderr_truncated: deterministic.as_ref().and_then(|r| r.stderr_truncated),
        cwd: full.cwd.clone(),
        env_keys: deterministic.as_ref().map(|r| r.env_keys.clone()).unwrap_or_default(),
        full,
    }
}

pub(super) fn node_run_snapshot(st: &State, node: &crate::orchestration::core_sm::NodeRow) -> RunSnapshot {
    let state = st.orchestration.core.state();
    let item = state
        .batches
        .records
        .values()
        .flat_map(|record| record.items.iter().map(move |item| (record, item)))
        .find(|(_, item)| item.node_uuid.as_deref() == Some(node.node_uuid.as_str()));
    let item = item.map(|(_, item)| item);
    let deterministic = state.deterministic_results.get(&node.node_uuid).cloned();
    let agent = item.and_then(|item| item.agent_uuid.as_deref()).and_then(|id| state.agents.get(id)).or_else(|| {
        state.agents.values().find(|agent| agent.node_queue.iter().any(|entry| entry.node_uuid == node.node_uuid))
    });
    let is_cmd =
        item.is_some_and(|item| matches!(item.target, crate::orchestration::batch::BatchExecutionTarget::Cmd { .. }));
    let bound_run = state
        .runs
        .values()
        .filter(|run| run.node_uuid == node.node_uuid && run.attempt == node.attempt)
        .max_by_key(|run| run.attempt);
    let acceptance = bound_run.map(|run| run.acceptance.clone()).unwrap_or_default();
    let run_uuid = bound_run.map(|run| run.run_id.clone()).unwrap_or_else(|| node.node_uuid.clone());
    let decision_pending = super::pending_decision(state, node);
    let park_reason = node.wait.as_ref().map(|wait| super::park_reason_view(wait, node.park_cause));
    let wake_payloads = st.orchestration.core.wake_payloads_for(&node.node_uuid);
    let release_records = st.orchestration.core.release_records_for(&node.node_uuid);
    let pause_records = st.orchestration.core.pause_records_for(&node.node_uuid);
    let full = RunView {
        run_id: run_uuid.clone(),
        handle: st.orchestration.core.run_handle(&run_uuid).map(str::to_string),
        run_uuid: Some(run_uuid.clone()),
        node_uuid: Some(node.node_uuid.clone()),
        node_kind: Some(node.node_kind),
        agent_uuid: agent.map(|agent| agent.agent_uuid.clone()),
        decision_pending: decision_pending.clone(),
        attempt: node.attempt,
        state: node.state.name().to_string(),
        role: if is_cmd { "cmd".into() } else { "worker".into() },
        work_role: "executor".into(),
        acceptance,
        survival: "ephemeral_parent".into(),
        reclaim_policy: "when_done".into(),
        terminal: item.and_then(|item| item.reserved_terminal_id.clone()),
        terminal_label: item
            .and_then(|item| item.reserved_terminal_id.as_deref())
            .and_then(|addr| st.reg.resolve_terminal_label_by_address(addr)),
        workspace_id: item.and_then(|item| item.worktree_uuid.clone()),
        machine: None,
        change: String::new(),
        leaf: String::new(),
        source: None,
        task_id: None,
        title: Some(node.title.clone()),
        summary: Some(node.summary.clone()),
        claim: None,
        park_reason,
        wake_payloads,
        release_records,
        pause_records,
        report_status: "unknown".into(),
        report_location: None,
        outcome: deterministic.as_ref().map(|r| r.outcome.clone()),
        parent_terminal: None,
        parent_exited_ms: None,
        handover: None,
        rounds: Vec::new(),
        chain: None,
        latest_commit: None,
        hot_dirs: Vec::new(),
        hot_info_error: None,
        ended: deterministic.as_ref().map(|r| r.ended),
        exit_code: deterministic.as_ref().and_then(|r| r.exit_code),
        exit_signal: bound_run.and_then(|run| run.last_exit.signal),
        verification_commit: bound_run.and_then(|run| {
            run.evidence.commit.clone().or_else(|| {
                run.verify.as_ref().map(|verify| verify.commit.clone()).filter(|commit| !commit.trim().is_empty())
            })
        }),
        acceptance_recorded: bound_run.and_then(|run| {
            if run.evidence.recorded {
                Some(true)
            } else if run.evidence.recorded_ms.is_some() {
                Some(false)
            } else {
                None
            }
        }),
        duration_ms: deterministic.as_ref().and_then(|r| r.duration_ms),
        output_summary: deterministic.as_ref().and_then(|r| r.output_summary.clone()),
        failure_reason: deterministic.as_ref().and_then(|r| r.failure_reason.clone()),
        termination_reason: deterministic.as_ref().and_then(|r| r.termination_reason.clone()),
        stdout_path: deterministic.as_ref().and_then(|r| r.stdout_path.clone()),
        stderr_path: deterministic.as_ref().and_then(|r| r.stderr_path.clone()),
        stdout_summary: deterministic.as_ref().and_then(|r| r.stdout_summary.clone()),
        stderr_summary: deterministic.as_ref().and_then(|r| r.stderr_summary.clone()),
        stdout_truncated: deterministic.as_ref().and_then(|r| r.stdout_truncated),
        stderr_truncated: deterministic.as_ref().and_then(|r| r.stderr_truncated),
        cwd: deterministic.as_ref().and_then(|r| r.cwd.clone()),
        env_keys: deterministic.as_ref().map(|r| r.env_keys.clone()).unwrap_or_default(),
    };
    RunSnapshot {
        run_uuid,
        node_uuid: node.node_uuid.clone(),
        node_kind: Some(node.node_kind),
        title: Some(node.title.clone()),
        agent_uuid: agent.map(|agent| agent.agent_uuid.clone()).unwrap_or_default(),
        decision_pending,
        worktree_uuid: item.and_then(|item| item.worktree_uuid.clone()),
        attempt: node.attempt,
        state: node.state.name().to_string(),
        revision: node.revision,
        summary: Some(node.summary.clone()),
        outcome: full.outcome.clone(),
        ended: full.ended,
        exit_code: full.exit_code,
        duration_ms: full.duration_ms,
        output_summary: full.output_summary.clone(),
        failure_reason: full.failure_reason.clone(),
        termination_reason: full.termination_reason.clone(),
        stdout_path: full.stdout_path.clone(),
        stderr_path: full.stderr_path.clone(),
        stdout_summary: full.stdout_summary.clone(),
        stderr_summary: full.stderr_summary.clone(),
        stdout_truncated: full.stdout_truncated,
        stderr_truncated: full.stderr_truncated,
        cwd: full.cwd.clone(),
        env_keys: full.env_keys.clone(),
        full,
    }
}

fn run_snapshots(st: &State) -> BTreeMap<String, RunSnapshot> {
    let mut latest: BTreeMap<&str, &Run> = BTreeMap::new();
    for record in st.orchestration.core.runs().values() {
        match latest.get(record.run_id.as_str()) {
            Some(existing) if existing.attempt >= record.attempt => {}
            _ => {
                latest.insert(record.run_id.as_str(), record);
            }
        }
    }
    let mut snapshots: BTreeMap<String, RunSnapshot> =
        latest.into_iter().map(|(id, record)| (id.to_string(), run_snapshot(st, record))).collect();
    for node in st.orchestration.core.state().nodes.values() {
        if snapshots.contains_key(&node.node_uuid)
            || st.orchestration.core.state().runs.values().any(|run| run.node_uuid == node.node_uuid)
        {
            continue;
        }
        snapshots.insert(node.node_uuid.clone(), node_run_snapshot(st, node));
    }
    snapshots
}

/// Facts read from an existing run record for the human acceptance summary.
/// The projection writes no files and copies no Spec prose; it references the
/// Spec leaf and the declared verification commands instead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct HumanAcceptanceFacts {
    pub run_uuid: String,
    pub state: String,
    pub change: Option<String>,
    pub leaf: Option<String>,
    pub spec_root: Option<std::path::PathBuf>,
    pub criteria_commands: Vec<String>,
    pub outcome: Option<String>,
    pub exit_code: Option<i32>,
    pub exit_signal: Option<i32>,
    pub failure_reason: Option<String>,
    pub verification_commit: Option<String>,
    pub acceptance_recorded: Option<bool>,
}

#[derive(Serialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct HumanAcceptanceSummary {
    pub run_uuid: String,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leaf: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub spec_scenarios: Vec<String>,
    pub criteria_commands: Vec<String>,
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verification_commit: Option<String>,
    pub failed_items: Vec<String>,
}

#[cfg(test)]
pub(crate) fn human_acceptance_facts_from_run(
    record: &Run,
    node_state: &str,
    spec_root: Option<&Path>,
) -> HumanAcceptanceFacts {
    let change = (record.task.source == crate::orchestration::run::TaskSource::OpenSpec
        && !record.task.change.trim().is_empty())
    .then(|| record.task.change.trim().to_string());
    let leaf = (!record.task.leaf.trim().is_empty()).then(|| record.task.leaf.trim().to_string());
    let acceptance_recorded = if record.evidence.recorded {
        Some(true)
    } else if record.evidence.recorded_ms.is_some() {
        Some(false)
    } else {
        None
    };
    HumanAcceptanceFacts {
        run_uuid: record.run_id.clone(),
        state: node_state.to_string(),
        change,
        leaf,
        spec_root: spec_root.map(Path::to_path_buf),
        criteria_commands: record.acceptance.clone(),
        outcome: record.outcome.as_ref().map(|outcome| super::wire(outcome)),
        exit_code: record.last_exit.code,
        exit_signal: record.last_exit.signal,
        failure_reason: record.last_exit.reason.clone(),
        verification_commit: record.evidence.commit.clone().or_else(|| {
            record.verify.as_ref().map(|verify| verify.commit.clone()).filter(|commit| !commit.trim().is_empty())
        }),
        acceptance_recorded,
    }
}

pub(crate) fn human_acceptance_facts_from_view(full: &serde_json::Value) -> HumanAcceptanceFacts {
    let source = full["source"].as_str();
    HumanAcceptanceFacts {
        run_uuid: full["run_uuid"].as_str().or_else(|| full["run_id"].as_str()).unwrap_or("-").to_string(),
        state: full["state"].as_str().unwrap_or("unknown").to_string(),
        change: if source == Some("direct") { None } else { full["change"].as_str().map(str::to_string) },
        leaf: full["leaf"].as_str().map(str::to_string),
        spec_root: full["cwd"].as_str().map(str::trim).filter(|s| !s.is_empty()).map(std::path::PathBuf::from),
        criteria_commands: full["acceptance"]
            .as_array()
            .map(|items| items.iter().filter_map(serde_json::Value::as_str).map(str::to_string).collect())
            .unwrap_or_default(),
        outcome: full["outcome"].as_str().map(str::to_string),
        exit_code: full["exit_code"].as_i64().and_then(|code| i32::try_from(code).ok()),
        exit_signal: full["exit_signal"].as_i64().and_then(|signal| i32::try_from(signal).ok()),
        failure_reason: full["failure_reason"].as_str().map(str::to_string),
        verification_commit: full["verification_commit"].as_str().map(str::to_string),
        acceptance_recorded: full["acceptance_recorded"].as_bool(),
    }
}

fn is_safe_change_slug(change: &str) -> bool {
    !change.is_empty()
        && change != "."
        && change != ".."
        && !change.contains('/')
        && !change.contains('\\')
        && !change.contains('\0')
}

fn collect_spec_scenario_titles(dir: &Path, change_root: &Path, out: &mut Vec<(String, String)>) {
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    let mut paths: Vec<std::path::PathBuf> = entries.filter_map(|entry| entry.ok().map(|e| e.path())).collect();
    paths.sort();
    for path in paths {
        if path.is_dir() {
            collect_spec_scenario_titles(&path, change_root, out);
            continue;
        }
        if path.file_name().and_then(|name| name.to_str()) != Some("spec.org") {
            continue;
        }
        let Ok(rel) = path.strip_prefix(change_root) else { continue };
        let rel_str = rel.to_string_lossy().replace('\\', "/");
        let Ok(text) = std::fs::read_to_string(&path) else { continue };
        for line in text.lines() {
            let trimmed = line.trim_start();
            let stars = trimmed.bytes().take_while(|b| *b == b'*').count();
            if stars >= 2
                && let Some(title) = trimmed[stars..].strip_prefix(" Scenario:")
            {
                let title = title.trim();
                if !title.is_empty() {
                    out.push((rel_str.clone(), title.to_string()));
                }
            }
        }
    }
}

/// Resolves live `spec.org` scenario titles referenced by the matching leaf's
/// `Criteria` section in `tasks.org`. Only heading titles are returned; body
/// prose is never copied and no files are written.
fn resolve_spec_scenarios(root: &Path, change: &str, leaf: &str) -> Option<(String, Vec<String>)> {
    if !is_safe_change_slug(change) {
        return None;
    }
    let planning_rel = graph::resolve_planning_dir(root)?;
    let planning_str = planning_rel.to_string_lossy().replace('\\', "/");
    let change_root = root.join(&planning_rel).join("changes").join(change);
    let tasks_path = change_root.join("tasks.org");
    if !tasks_path.is_file() {
        return None;
    }
    let spec_ref = format!("{planning_str}/changes/{change}/tasks.org#{leaf}");
    let Ok(tasks_text) = std::fs::read_to_string(&tasks_path) else {
        return Some((spec_ref, Vec::new()));
    };
    let mut candidate_level: usize = 0;
    let mut in_properties = false;
    let mut task_level: Option<usize> = None;
    let mut criteria_level: Option<usize> = None;
    let mut criteria_lines: Vec<&str> = Vec::new();
    for line in tasks_text.lines() {
        let trimmed = line.trim();
        let stars = trimmed.bytes().take_while(|b| *b == b'*').count();
        if stars > 0 && trimmed.as_bytes().get(stars) == Some(&b' ') {
            let heading = trimmed[stars + 1..].trim();
            if let Some(level) = criteria_level
                && stars <= level
            {
                criteria_level = None;
            }
            if let Some(level) = task_level {
                if stars <= level {
                    break;
                }
                if stars == level + 1 && heading == "Criteria" {
                    criteria_level = Some(stars);
                    continue;
                }
            } else {
                candidate_level = stars;
                in_properties = false;
                continue;
            }
        }
        if criteria_level.is_some() {
            criteria_lines.push(line);
            continue;
        }
        if task_level.is_none() && candidate_level > 0 {
            if trimmed == ":PROPERTIES:" {
                in_properties = true;
            } else if trimmed == ":END:" {
                in_properties = false;
            } else if in_properties
                && (trimmed.strip_prefix(":ID:").map(str::trim) == Some(leaf)
                    || trimmed.strip_prefix(":HANDLE:").map(str::trim) == Some(leaf))
            {
                task_level = Some(candidate_level);
                in_properties = false;
            }
        }
    }
    if criteria_lines.is_empty() {
        return Some((spec_ref, Vec::new()));
    }
    let criteria_text = criteria_lines.join("\n");
    let mut live_scenarios = Vec::new();
    collect_spec_scenario_titles(&change_root.join("specs"), &change_root, &mut live_scenarios);
    let mut matched = Vec::new();
    for (rel_path, title) in live_scenarios {
        if criteria_text.contains(&title) {
            let reference = format!("{planning_str}/changes/{change}/{rel_path}#{title}");
            if !matched.contains(&reference) {
                matched.push(reference);
            }
        }
    }
    Some((spec_ref, matched))
}

pub(crate) fn project_human_acceptance_summary(facts: &HumanAcceptanceFacts) -> HumanAcceptanceSummary {
    let change = facts.change.as_deref().map(str::trim).filter(|value| !value.is_empty()).map(str::to_string);
    let leaf = facts.leaf.as_deref().map(str::trim).filter(|value| !value.is_empty()).map(str::to_string);
    let (spec_ref, spec_scenarios) = match (change.as_deref(), leaf.as_deref()) {
        (Some(change), Some(leaf)) if is_safe_change_slug(change) => {
            if let Some(root) = facts.spec_root.as_deref()
                && let Some((spec_ref, scenarios)) = resolve_spec_scenarios(root, change, leaf)
            {
                (Some(spec_ref), scenarios)
            } else {
                (Some(format!(".torcho/tspec/changes/{change}/tasks.org#{leaf}")), Vec::new())
            }
        }
        _ => (None, Vec::new()),
    };
    let mut failed_items = Vec::new();
    if let Some(code) = facts.exit_code.filter(|code| *code != 0) {
        failed_items.push(format!("exit_code={code}"));
    } else if let Some(signal) = facts.exit_signal {
        failed_items.push(format!("signal={signal}"));
    }
    if let Some(reason) = facts.failure_reason.as_deref().filter(|reason| !reason.trim().is_empty()) {
        failed_items.push(reason.to_string());
    }
    if facts.state == "failed" && failed_items.is_empty() {
        failed_items.push("node_failed".into());
    } else if facts.state == "cancelled" {
        failed_items.push("node_cancelled".into());
    }
    if facts.acceptance_recorded == Some(false) {
        failed_items.push("acceptance_not_passed".into());
    }
    if facts.criteria_commands.is_empty() {
        failed_items.push("no_acceptance_commands_declared".into());
    }
    let outcome = if facts.acceptance_recorded == Some(true) && facts.state == "completed" {
        "passed".to_string()
    } else if (!failed_items.is_empty() && matches!(facts.state.as_str(), "failed" | "cancelled"))
        || facts.acceptance_recorded == Some(false)
    {
        "failed".to_string()
    } else if let Some(recorded) = facts.outcome.as_deref().map(str::trim).filter(|outcome| !outcome.is_empty()) {
        recorded.to_string()
    } else {
        match facts.state.as_str() {
            "completed" => "completed".to_string(),
            "failed" | "cancelled" => "failed".to_string(),
            _ => "pending".to_string(),
        }
    };
    HumanAcceptanceSummary {
        run_uuid: facts.run_uuid.clone(),
        state: facts.state.clone(),
        change,
        leaf,
        spec_ref,
        spec_scenarios,
        criteria_commands: facts.criteria_commands.clone(),
        outcome,
        verification_commit: facts.verification_commit.clone(),
        failed_items,
    }
}

pub(crate) fn format_human_acceptance_summary(summary: &HumanAcceptanceSummary) -> String {
    let mut lines =
        vec![format!("acceptance: run={} state={} outcome={}", summary.run_uuid, summary.state, summary.outcome)];
    if let Some(spec_ref) = &summary.spec_ref {
        lines.push(format!("spec_ref: {spec_ref}"));
    }
    if !summary.spec_scenarios.is_empty() {
        lines.push(format!("spec_scenarios: {}", summary.spec_scenarios.join("; ")));
    }
    if !summary.criteria_commands.is_empty() {
        lines.push(format!("criteria_commands: {}", summary.criteria_commands.join(" && ")));
    }
    if let Some(commit) = &summary.verification_commit {
        lines.push(format!("verification_commit: {commit}"));
    }
    if !summary.failed_items.is_empty() {
        lines.push(format!("failed_items: {}", summary.failed_items.join(", ")));
    }
    lines.join("\n")
}

#[allow(dead_code)]
pub fn run_get_batch_from_core(core: Ctx<'_>, ids: &[String], full: bool) -> Result<Items<RunItem>, RpcError> {
    super::hydrate_runs(core)?;
    let st = core.lock();
    let snapshots = run_snapshots(&st);
    run_get_batch(&snapshots, ids, full)
}

#[allow(dead_code)]
pub fn batch_get_from_core(core: Ctx<'_>, store_id: &str, ids: &[String]) -> Result<Items<BatchView>, RpcError> {
    let st = core.lock();
    let mut result = batch_get(&st.orchestration.core.state().batches, &core.info.id, store_id, ids)?;
    let state = st.orchestration.core.state();
    for view in &mut result.items {
        for item in &mut view.items {
            item.run_uuid = item
                .node_uuid
                .as_deref()
                .and_then(|node| state.runs.values().filter(|run| run.node_uuid == node).max_by_key(|run| run.attempt))
                .map(|run| run.run_id.clone());
            item.node_handle =
                item.node_uuid.as_deref().and_then(|id| state.nodes.get(id)).map(|node| node.handle.clone());
            if let Some(node) = item.node_uuid.as_deref().and_then(|id| state.nodes.get(id)) {
                item.node_kind = Some(node.node_kind);
                item.title = Some(node.title.clone());
                item.summary = Some(node.summary.clone());
            }
            item.agent_handle = item
                .agent_uuid
                .as_deref()
                .and_then(|id| state.agents.get(id))
                .and_then(|agent| super::handles::bound_agent_label(&st.reg.terminals, agent));
            if item.terminal.is_none() {
                item.terminal = item
                    .node_uuid
                    .as_deref()
                    .and_then(|node| {
                        state
                            .batches
                            .records
                            .values()
                            .flat_map(|record| record.items.iter())
                            .find(|row| row.node_uuid.as_deref() == Some(node))
                    })
                    .and_then(|row| row.reserved_terminal_id.clone());
            }
            item.terminal_label =
                item.terminal.as_deref().and_then(|addr| st.reg.resolve_terminal_label_by_address(addr));
            if let Some(result) = item.node_uuid.as_deref().and_then(|node| state.deterministic_results.get(node)) {
                item.ended = Some(result.ended);
                item.outcome = Some(result.outcome.clone());
                item.exit_code = result.exit_code;
                item.duration_ms = result.duration_ms;
                item.output_summary = result.output_summary.clone();
                item.failure_reason = result.failure_reason.clone();
                item.termination_reason = result.termination_reason.clone();
                item.stdout_path = result.stdout_path.clone();
                item.stderr_path = result.stderr_path.clone();
                item.stdout_summary = result.stdout_summary.clone();
                item.stderr_summary = result.stderr_summary.clone();
                item.stdout_truncated = result.stdout_truncated;
                item.stderr_truncated = result.stderr_truncated;
                item.cwd = result.cwd.clone();
                item.env_keys = result.env_keys.clone();
            }
        }
    }
    Ok(result)
}

fn conflict_holders(report: &graph::Report) -> BTreeMap<String, Vec<String>> {
    let mut holders: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for row in &report.leaves {
        for conflict in &row.conflicts {
            let holder = match &conflict.holder {
                graph::HeldBy::Run { run_id, .. } => run_id.clone(),
                graph::HeldBy::Leaf { leaf, .. } => leaf.clone(),
                graph::HeldBy::Direct { task_id, .. } => task_id.clone(),
            };
            holders.entry(row.id.clone()).or_default().insert(holder);
        }
    }
    holders.into_iter().map(|(id, set)| (id, set.into_iter().collect())).collect()
}

fn runnable_waves(leaves: &[graph::Leaf]) -> Vec<Vec<String>> {
    let ready: Vec<&graph::Leaf> = leaves.iter().filter(|leaf| graph::startable(leaf)).collect();
    let mut by_dependency: BTreeMap<&str, &str> = BTreeMap::new();
    for leaf in &ready {
        if !leaf.id.is_empty() {
            by_dependency.insert(leaf.id.as_str(), leaf.id.as_str());
        }
        if !leaf.position.is_empty() {
            by_dependency.insert(leaf.position.as_str(), leaf.id.as_str());
        }
    }
    let ready_by_key: BTreeMap<&str, &graph::Leaf> =
        ready.iter().filter(|leaf| !leaf.id.is_empty()).map(|leaf| (leaf.id.as_str(), *leaf)).collect();
    let mut memo: BTreeMap<&str, usize> = BTreeMap::new();
    let mut waves: BTreeMap<usize, Vec<String>> = BTreeMap::new();
    for leaf in ready {
        let key = leaf.id.as_str();
        if key.is_empty() {
            continue;
        }
        let mut visiting = BTreeSet::new();
        let depth = wave_depth(key, &ready_by_key, &by_dependency, &mut memo, &mut visiting);
        waves.entry(depth).or_default().push(leaf.id.clone());
    }
    waves.into_values().collect()
}

fn wave_depth<'a>(
    key: &'a str,
    ready: &BTreeMap<&'a str, &'a graph::Leaf>,
    by_dependency: &BTreeMap<&'a str, &'a str>,
    memo: &mut BTreeMap<&'a str, usize>,
    visiting: &mut BTreeSet<&'a str>,
) -> usize {
    if let Some(depth) = memo.get(key) {
        return *depth;
    }
    if !visiting.insert(key) {
        return 0;
    }
    let mut depth = 0;
    if let Some(leaf) = ready.get(key) {
        for dependency in &leaf.dependencies {
            if let Some(dep) = by_dependency.get(dependency.as_str()).copied()
                && ready.contains_key(dep)
            {
                depth = depth.max(wave_depth(dep, ready, by_dependency, memo, visiting) + 1);
            }
        }
    }
    visiting.remove(key);
    memo.insert(key, depth);
    depth
}

fn graph_snapshot(change: &str, leaves: &[graph::Leaf], report: &graph::Report) -> GraphSnapshot {
    let holders = conflict_holders(report);
    let rows: BTreeMap<&str, &graph::LeafReport> = report.leaves.iter().map(|row| (row.id.as_str(), row)).collect();
    GraphSnapshot {
        change: change.to_string(),
        ready: report.counts.ready,
        waves: runnable_waves(leaves),
        counts: report.counts.clone(),
        leaves: leaves
            .iter()
            .map(|leaf| {
                let row = rows.get(leaf.id.as_str()).copied();
                GraphLeaf {
                    id: leaf.id.clone(),
                    files: leaf.files.clone(),
                    resources: leaf.resources.clone(),
                    conflict_holders: holders.get(&leaf.id).cloned().unwrap_or_default(),
                    claimable_by: row.map(|row| row.claimable_by.clone()).unwrap_or_default(),
                    out_of_scope: row.and_then(|row| row.out_of_scope.clone()),
                }
            })
            .collect(),
    }
}

#[allow(dead_code)]
pub async fn graph_list_from_core(
    core: Ctx<'_>,
    checkout: &str,
    changes: &[String],
    full: bool,
) -> Result<Items<GraphItem>, RpcError> {
    let mut snapshots = BTreeMap::new();
    let mut seen = BTreeSet::new();
    let mut failures = Vec::new();
    let mut first_error: Option<RpcError> = None;
    for change in changes {
        if !seen.insert(change.as_str()) {
            continue;
        }
        let target = graph::Target { checkout: Path::new(checkout), change };
        let report =
            super::graph_list(core, GraphListParams { change: change.clone(), checkout: checkout.to_string() }).await;
        match report {
            Ok(report) => match graph::read_snapshot_async_cached(&target).await {
                Ok(snapshot) => {
                    snapshots.insert(change.clone(), graph_snapshot(change, &snapshot.leaves, &report));
                }
                Err(error) => {
                    failures.push(format!("{change}: {}", error.message));
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                }
            },
            Err(error) => {
                failures.push(format!("{change}: {}", error.message));
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
    }
    if let Some(error) = first_error {
        return Err(RpcError::new(
            &error.kind,
            format!("batch graph read failed: {}", failures.join("; ")),
            error.hint,
        ));
    }
    graph_list(&snapshots, changes, full)
}

fn latest_run<'a>(st: &'a State, run_id: &str) -> Option<&'a Run> {
    st.orchestration.core.runs().values().filter(|run| run.run_id == run_id).max_by_key(|run| run.attempt)
}

/// The local terminal whose contents are still this run's own: the original
/// program while it is live, or its final screen once it has finished. `None`
/// for a run on another machine, a terminal that is gone, or a live terminal
/// whose program was replaced.
fn readable_terminal(st: &State, run: &Run) -> Option<u32> {
    if run.machine.is_some() {
        return None;
    }
    let address = run.terminal.as_deref()?;
    let id = crate::terminals::parse_id(address).filter(|id| crate::terminals::address(*id) == address)?;
    let terminal = st.reg.terminals.get(&id)?;
    if terminal.address != address {
        return None;
    }
    if !terminal.is_live() {
        return run.bound_started_ms.is_none_or(|started| terminal.created_ms == started).then_some(id);
    }
    let (Some(bound_pid), Some(bound_started_ms)) = (run.bound_pid, run.bound_started_ms) else {
        return None;
    };
    crate::api::terminal_io::is_original_program(terminal, bound_pid, bound_started_ms).then_some(id)
}

/// Resolve a run's latest attempt and its local or remote terminal binding
/// into a single `ResolvedTarget` without falling back across machines.
fn resolve_read_target(st: &State, run_id: &str) -> Result<ResolvedTarget, RpcError> {
    let run = latest_run(st, run_id).ok_or_else(|| {
        RpcError::new(
            "not_found",
            format!("run {run_id} was not found"),
            "check all requested IDs",
        )
    })?;
    let address = run.terminal.as_deref().ok_or_else(|| {
        RpcError::new(
            "not_found",
            format!("run {run_id} is not bound to a readable terminal"),
            "check all requested IDs",
        )
    })?;
    if let Some(machine_ref) = run.machine.as_deref() {
        let matches: Vec<&crate::machines::Machine> =
            st.machines.iter().filter(|m| m.id == machine_ref || m.name == machine_ref).collect();
        let machine = match matches.as_slice() {
            [machine] => *machine,
            [] => {
                return Err(RpcError::new(
                    "machine_unknown",
                    format!("run {run_id} references unknown machine {machine_ref:?}"),
                    "check added machines with `hc machine ls`",
                ));
            }
            _ => {
                return Err(RpcError::invalid_params(format!(
                    "run {run_id} references ambiguous machine {machine_ref:?}"
                )));
            }
        };
        let local_address = match address.split_once('/') {
            Some((prefix, rest)) if prefix == machine.id || prefix == machine.name => rest,
            Some((prefix, _)) => {
                return Err(RpcError::new(
                    "binding_lost",
                    format!("run {run_id} terminal {address:?} does not belong to machine {prefix:?}"),
                    "verify the run's remote terminal binding",
                ));
            }
            None => address,
        };
        crate::terminals::parse_id(local_address)
            .filter(|id| crate::terminals::address(*id) == local_address)
            .ok_or_else(|| {
                RpcError::new(
                    "binding_lost",
                    format!("run {run_id} remote terminal address {address:?} is invalid"),
                    "verify the run's remote terminal binding",
                )
            })?;
        return Ok(ResolvedTarget {
            run_id: run.run_id.clone(),
            attempt: run.attempt,
            worktree_uuid: run.workspace_id.clone(),
            location: TargetLocation::Remote {
                machine_id: machine.id.clone(),
                terminal_address: local_address.to_string(),
                bound_pid: run.bound_pid,
                bound_started_ms: run.bound_started_ms,
            },
            operation: READ_BATCH_OPERATION,
        });
    }
    let id = readable_terminal(st, run).ok_or_else(|| {
        RpcError::new(
            "not_found",
            format!("run {run_id} is not bound to a readable local terminal"),
            "check all requested IDs",
        )
    })?;
    Ok(ResolvedTarget {
        run_id: run.run_id.clone(),
        attempt: run.attempt,
        worktree_uuid: run.workspace_id.clone(),
        location: TargetLocation::Local {
            terminal_id: id,
            terminal_address: address.to_string(),
            bound_pid: run.bound_pid,
            bound_started_ms: run.bound_started_ms,
        },
        operation: READ_BATCH_OPERATION,
    })
}

fn target_scope(target: &ResolvedTarget) -> String {
    match &target.location {
        TargetLocation::Local { .. } => format!("run/{}", target.run_id),
        TargetLocation::Remote { machine_id, .. } => format!("machine/{machine_id}/run/{}", target.run_id),
    }
}

fn authorize_scope(core: Ctx<'_>, auth: &ReadCallerAuth, scope: &str, operation: &str) -> Result<(), RpcError> {
    use crate::orchestration::authority::{
        AuthorityDomain, GateDecision, KIND_NEEDS_AUTHORITY, Principal, permission_denied_error,
    };
    use crate::orchestration::roles::Operation;

    if let Some((agent_uuid, _role)) = &auth.bound_run {
        {
            let st = core.lock();
            if st.orchestration.core.has_incomplete_role_switch(agent_uuid) {
                return Err(RpcError::new(
                    crate::orchestration::core_store::KIND_RECOVERY_REQUIRED,
                    format!("agent {agent_uuid} has an incomplete role-switch intent; operations are paused"),
                    "recover or reconcile the failed role switch before retrying",
                ));
            }
        }
        let dir = super::orch_dir(core.core);
        let file = crate::orchestration::persistence::load_authority(&dir)?;
        let store = super::authority_store_from_file(&file)?;
        let principal = Principal::Agent(agent_uuid.clone());
        let now = crate::runtime::now_ms();
        return match store.evaluate(
            &principal,
            Operation::RunRead.grant_action(),
            scope,
            AuthorityDomain::ScopedGrant,
            None,
            now,
        ) {
            GateDecision::Allow { .. } => Ok(()),
            GateDecision::Ask { wait_owner, .. } => Err(RpcError::new(
                KIND_NEEDS_AUTHORITY,
                format!("{operation} on {scope} requires approval (wait_owner={wait_owner:?})"),
                "obtain approval from a matching principal",
            )),
            GateDecision::Deny { reason, .. } => Err(permission_denied_error(reason)),
        };
    }
    if auth.coordinator_authorized {
        super::require_coordinator_at(
            &super::orch_dir(core.core),
            true,
            Operation::RunRead.grant_action(),
            crate::runtime::now_ms(),
        )?;
        return Ok(());
    }
    Err(permission_denied_error(format!(
        "{operation} requires coordinator_token or an authorized run capability"
    )))
}

fn authorize_target(core: Ctx<'_>, auth: &ReadCallerAuth, target: &ResolvedTarget) -> Result<(), RpcError> {
    authorize_scope(core, auth, &target_scope(target), target.operation)
}

pub(in crate::api) fn authorize_run_log(
    core: Ctx<'_>,
    auth: &ReadCallerAuth,
    run_id: &str,
    machine_id: Option<&str>,
) -> Result<(), RpcError> {
    let scope = machine_id.map_or_else(|| format!("run/{run_id}"), |machine| format!("machine/{machine}/run/{run_id}"));
    authorize_scope(core, auth, &scope, "run.log")
}

pub async fn run_read_batch_from_core(
    core: Ctx<'_>,
    requests: &[ReadRequest],
    auth: ReadCallerAuth,
) -> Result<Items<TerminalItem>, RpcError> {
    validate_read_batch_requests(requests)?;
    let mut max_bytes_by_id: BTreeMap<String, usize> = BTreeMap::new();
    for request in requests {
        max_bytes_by_id
            .entry(request.id.clone())
            .and_modify(|current| *current = (*current).max(request.max_bytes))
            .or_insert(request.max_bytes);
    }
    let resolved: BTreeMap<String, Result<ResolvedTarget, RpcError>> = {
        let st = core.lock();
        max_bytes_by_id.keys().map(|id| (id.clone(), resolve_read_target(&st, id))).collect()
    };
    let mut results = BTreeMap::new();
    for (run_id, target_result) in resolved {
        let target = match target_result {
            Ok(target) => target,
            Err(error) => {
                results.insert(run_id, Err(error));
                continue;
            }
        };
        if let Err(error) = authorize_target(core, &auth, &target) {
            results.insert(run_id, Err(error));
            continue;
        }
        match target.location.clone() {
            TargetLocation::Local { terminal_id, .. } => {
                let expected = target.clone();
                let check_run_id = run_id.clone();
                let check: Arc<crate::runtime::TerminalCheck> = Arc::new(move |st: &State| {
                    if resolve_read_target(st, &check_run_id).is_ok_and(|current| current == expected) {
                        return Ok(());
                    }
                    Err(RpcError::new(
                        "not_found",
                        format!("run {check_run_id} is no longer bound to a readable local terminal"),
                        "check all requested IDs",
                    ))
                });
                let read = crate::api::terminal_io::read(core, terminal_id, usize::MAX, None, Some(check)).await?;
                if let Err(error) = authorize_target(core, &auth, &target) {
                    results.insert(run_id, Err(error));
                    continue;
                }
                results.insert(run_id, Ok(TerminalSnapshot { text: read.text, complete: read.complete }));
            }
            TargetLocation::Remote { machine_id, terminal_address, bound_pid, bound_started_ms } => {
                let machine = core.lock().machines.iter().find(|m| m.id == machine_id).cloned();
                let Some(machine) = machine else {
                    results.insert(
                        run_id,
                        Err(RpcError::new(
                            "machine_unknown",
                            format!("machine {machine_id:?} is no longer registered"),
                            "check added machines with `hc machine ls`",
                        )),
                    );
                    continue;
                };
                let max_bytes = max_bytes_by_id.get(&run_id).copied().unwrap_or(0);
                let params = serde_json::json!({
                    "terminal": terminal_address,
                    "bound_pid": bound_pid,
                    "bound_started_ms": bound_started_ms,
                    "max_bytes": max_bytes,
                });
                let remote_result = crate::remote::forward(core.core, &machine, "terminal.read_bound", params).await;
                let still_bound = resolve_read_target(&core.lock(), &run_id).is_ok_and(|current| current == target);
                if !still_bound {
                    return Err(RpcError::new(
                        "not_found",
                        format!("run {run_id} is no longer bound to the original remote terminal"),
                        "check all requested IDs",
                    ));
                }
                if let Err(error) = authorize_target(core, &auth, &target) {
                    results.insert(run_id, Err(error));
                    continue;
                }
                match remote_result {
                    Ok(value) => match serde_json::from_value::<crate::api::TerminalReadBoundResult>(value) {
                        Ok(read) => {
                            results.insert(
                                run_id,
                                Ok(TerminalSnapshot { text: read.text, complete: read.complete && !read.truncated }),
                            );
                        }
                        Err(error) => {
                            results.insert(
                                run_id,
                                Err(RpcError::new(
                                    "internal",
                                    format!("invalid remote terminal.read_bound response: {error}"),
                                    "upgrade the remote herdr-core",
                                )),
                            );
                        }
                    },
                    Err(error) => {
                        results.insert(run_id, Err(error));
                    }
                }
            }
        }
    }
    run_read_batch(&results, requests)
}

struct WorktreeMetadata {
    worktree_uuid: String,
    handle: String,
    state: String,
    retention_intents: Vec<String>,
    active_agents: Vec<String>,
    retention_intent_handles: Vec<String>,
    active_agent_handles: Vec<String>,
}

impl WorktreeMetadata {
    fn snapshot(self, preflight: Vec<PreflightGate>) -> WorktreeSnapshot {
        WorktreeSnapshot {
            worktree_uuid: self.worktree_uuid,
            handle: self.handle,
            state: self.state,
            retention_intents: self.retention_intents,
            active_agents: self.active_agents,
            retention_intent_handles: self.retention_intent_handles,
            active_agent_handles: self.active_agent_handles,
            preflight,
        }
    }
}

struct WorkspacePreflightInput {
    record: WorkspaceRecord,
    receipt: Option<ProvisioningReceipt>,
    authoritative: AuthoritativeFacts,
}

struct WorktreePreflightInput {
    metadata: WorktreeMetadata,
    workspace: Option<WorkspacePreflightInput>,
}

fn worktree_metadata(st: &State, worktree_uuid: &str) -> Option<WorktreeMetadata> {
    let state = st.orchestration.core.state();
    let workspace_exists = st.orchestration.workspaces.workspaces.contains_key(worktree_uuid);
    let bound = state.worktree_bindings.get(worktree_uuid).cloned();
    let mut retention = BTreeSet::new();
    let mut active = BTreeSet::new();
    let mut referenced = bound.is_some();
    for agent in state.agents.values() {
        if agent.worktree_uuid.as_deref() == Some(worktree_uuid) {
            referenced = true;
            if !agent.state.is_terminal() {
                active.insert(agent.agent_uuid.clone());
            }
        }
        if agent.worktree_retention_intent_key.as_ref().is_some_and(|(_, worktree)| worktree == worktree_uuid) {
            referenced = true;
            retention.insert(agent.agent_uuid.clone());
        }
    }
    for intent in state.outbox.values() {
        if let OutboxIntentKind::WorktreeRetain { agent_uuid, worktree_uuid: retained } = &intent.kind
            && retained == worktree_uuid
        {
            referenced = true;
            retention.insert(agent_uuid.clone());
        }
    }
    if let Some(holder) = bound {
        referenced = true;
        active.insert(holder);
    }
    if !workspace_exists && !referenced {
        return None;
    }
    let state_name = if state.worktree_bindings.contains_key(worktree_uuid) {
        "leased"
    } else if workspace_exists {
        "retained"
    } else {
        "ready"
    };
    let agent_handle = |agent_uuid: &str| {
        state
            .agents
            .get(agent_uuid)
            .and_then(|agent| super::handles::bound_agent_label(&st.reg.terminals, agent))
    };
    let active_agent_handles = active.iter().filter_map(|uuid| agent_handle(uuid)).collect();
    let retention_intent_handles = retention.iter().filter_map(|uuid| agent_handle(uuid)).collect();
    Some(WorktreeMetadata {
        worktree_uuid: worktree_uuid.to_string(),
        handle: st
            .orchestration
            .core
            .worktree_handle(worktree_uuid)
            .unwrap_or(worktree_uuid)
            .to_string(),
        state: state_name.to_string(),
        retention_intents: retention.into_iter().collect(),
        active_agents: active.into_iter().collect(),
        retention_intent_handles,
        active_agent_handles,
    })
}

async fn preflight_target(common_dir: &str) -> Result<String, String> {
    let main_checkout = git::main_worktree(Path::new(common_dir))
        .await
        .map_err(|error| format!("cannot resolve the main checkout from {common_dir}: {}", error.message))?;
    let branch = git::current_branch(&main_checkout).await.map_err(|error| error.message)?;
    if branch.is_empty() {
        return Err(format!("main checkout at {} is detached; no target branch can be named", main_checkout.display()));
    }
    Ok(branch)
}

fn blocked_workspace_gates(workspace_id: &str) -> Vec<PreflightGate> {
    let fact = format!("workspace {workspace_id} has no registered workspace record; preflight cannot be evaluated");
    MANDATORY_ITEMS
        .iter()
        .map(|name| PreflightGate { name: (*name).to_string(), blocked: true, fact: fact.clone() })
        .collect()
}

pub async fn workspace_preflight_batch_from_core(
    core: Ctx<'_>,
    ids: &[String],
) -> Result<Items<WorktreeSnapshot>, RpcError> {
    let (plans, exclude_pids) = {
        let st = core.lock();
        st.orchestration.workspaces.ensure_readable()?;
        st.orchestration.workspaces.ensure_receipts_readable()?;
        let exclude_pids: Vec<u32> =
            std::iter::once(std::process::id()).chain(st.holders.iter().map(|holder| holder.pid)).collect();
        let mut plans = BTreeMap::new();
        for id in ids {
            if plans.contains_key(id) {
                continue;
            }
            let Some(metadata) = worktree_metadata(&st, id) else {
                continue;
            };
            let workspace = st.orchestration.workspaces.workspaces.get(id).cloned().map(|record| {
                let receipt = st.orchestration.workspaces.receipt_for(id).cloned();
                let authoritative = super::workspace::authoritative_facts(&st, &record.workspace_id, record.generation);
                WorkspacePreflightInput { record, receipt, authoritative }
            });
            plans.insert(id.clone(), WorktreePreflightInput { metadata, workspace });
        }
        let missing: Vec<&str> = ids.iter().filter(|id| !plans.contains_key(id.as_str())).map(String::as_str).collect();
        if !missing.is_empty() {
            return Err(RpcError::new("not_found", format!("unknown IDs: {missing:?}"), "check all requested IDs"));
        }
        (plans, exclude_pids)
    };
    let barrier_path = super::barrier(core.core.as_ref()).path().to_path_buf();
    crate::orchestration::workspace::ensure_no_barrier(&barrier_path)?;
    let mut snapshots = BTreeMap::new();
    for (worktree_uuid, plan) in plans {
        let preflight = match plan.workspace {
            Some(workspace) => {
                let report = match preflight_target(&workspace.record.common_dir).await {
                    Ok(target) => {
                        PreflightReport::evaluate(
                            &workspace.record,
                            workspace.receipt.as_ref(),
                            &workspace.authoritative,
                            &barrier_path,
                            &target,
                            &exclude_pids,
                        )
                        .await?
                    }
                    Err(target_error) => {
                        PreflightReport::evaluate_with_unresolved_target(
                            &workspace.record,
                            workspace.receipt.as_ref(),
                            &workspace.authoritative,
                            &barrier_path,
                            target_error,
                            &exclude_pids,
                        )
                        .await?
                    }
                };
                report
                    .items
                    .into_iter()
                    .map(|item| PreflightGate { name: item.name.to_string(), blocked: item.blocked, fact: item.fact })
                    .collect()
            }
            None => blocked_workspace_gates(&worktree_uuid),
        };
        snapshots.insert(worktree_uuid, plan.metadata.snapshot(preflight));
    }
    workspace_preflight_batch(&snapshots, ids)
}

#[cfg(test)]
mod tests;
