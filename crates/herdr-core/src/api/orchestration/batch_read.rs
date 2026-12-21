use crate::api::Ctx;
use crate::api::types::{GraphListParams, RunView};
use crate::orchestration::batch::{BatchItemState, BatchScopeKey, BatchStatus, BatchTable, BatchTaskIdentity};
use crate::orchestration::core_sm::AgentRow;
use crate::orchestration::core_store::OutboxIntentKind;
use crate::orchestration::graph;
use crate::orchestration::run::Run;
use crate::rpc::RpcError;
use crate::runtime::State;
use schemars::JsonSchema;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct Items<T> {
    pub items: Vec<T>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct RunSnapshot {
    pub node_uuid: String,
    pub agent_uuid: String,
    pub worktree_uuid: Option<String>,
    pub attempt: u32,
    pub state: String,
    pub revision: u64,
    pub summary: Option<String>,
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
    pub node_uuid: String,
    pub agent_uuid: String,
    pub worktree_uuid: Option<String>,
    pub attempt: u32,
    pub state: String,
    pub revision: u64,
    pub summary: Option<String>,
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
                    node_uuid: r.node_uuid.clone(),
                    agent_uuid: r.agent_uuid.clone(),
                    worktree_uuid: r.worktree_uuid.clone(),
                    attempt: r.attempt,
                    state: r.state.clone(),
                    revision: r.revision,
                    summary: r.summary.clone(),
                },
                full: full.then(|| r.full.clone()),
            })
            .collect(),
    })
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct BatchItemView {
    pub task: BatchTaskIdentity,
    pub node_uuid: Option<String>,
    pub agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_handle: Option<String>,
    pub worktree_uuid: Option<String>,
    pub attempt: Option<u32>,
    pub state: BatchItemState,
    pub stage: Option<String>,
    pub reason: Option<String>,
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
                        task: i.task.clone(),
                        node_uuid: i.node_uuid.clone(),
                        agent_uuid: i.agent_uuid.clone(),
                        node_handle: None,
                        agent_handle: None,
                        worktree_uuid: i.worktree_uuid.clone(),
                        attempt: i.attempt,
                        state: i.state,
                        stage: i.stage.clone(),
                        reason: i.reason.clone(),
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
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct GraphSnapshot {
    pub change: String,
    pub ready: usize,
    pub waves: Vec<Vec<String>>,
    pub leaves: Vec<GraphLeaf>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct GraphItem {
    pub change: String,
    pub ready: usize,
    pub waves: Vec<Vec<String>>,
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
    pub state: String,
    pub retention_intents: Vec<String>,
    pub active_agents: Vec<String>,
    pub preflight: Vec<PreflightGate>,
}

pub fn workspace_preflight_batch(
    worktrees: &BTreeMap<String, WorktreeSnapshot>,
    ids: &[String],
) -> Result<Items<WorktreeSnapshot>, RpcError> {
    Ok(Items { items: select(worktrees, ids)?.into_iter().cloned().collect() })
}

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

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct TerminalItem {
    pub id: String,
    pub text: String,
    pub complete: bool,
    pub truncated: bool,
}

pub fn run_read_batch(
    terminals: &BTreeMap<String, TerminalSnapshot>,
    requests: &[ReadRequest],
) -> Result<Items<TerminalItem>, RpcError> {
    let ids: Vec<_> = requests.iter().map(|r| r.id.clone()).collect();
    let selected = select(terminals, &ids)?;
    Ok(Items {
        items: requests
            .iter()
            .zip(selected)
            .map(|(request, terminal)| {
                let mut start = terminal.text.len().saturating_sub(request.max_bytes);
                while !terminal.text.is_char_boundary(start) {
                    start += 1;
                }
                TerminalItem {
                    id: request.id.clone(),
                    text: terminal.text[start..].into(),
                    complete: terminal.complete && start == 0,
                    truncated: start != 0,
                }
            })
            .collect(),
    })
}

fn agent_for_run<'a>(st: &'a State, record: &Run) -> Option<&'a AgentRow> {
    let state = st.orchestration.core.state();
    state.agents.get(&record.run_id).or_else(|| {
        record
            .terminal
            .as_deref()
            .and_then(|address| state.agents.values().find(|agent| agent.terminal_address.as_deref() == Some(address)))
    })
}

fn run_snapshot(st: &State, record: &Run) -> RunSnapshot {
    let state = st.orchestration.core.state();
    let agent = agent_for_run(st, record);
    let node_uuid = state
        .nodes
        .get(&record.run_id)
        .map(|node| node.node_uuid.clone())
        .or_else(|| agent.and_then(|agent| agent.node_queue.first().map(|entry| entry.node_uuid.clone())))
        .unwrap_or_else(|| record.run_id.clone());
    let revision = state.nodes.get(&node_uuid).map(|node| node.revision).unwrap_or(0);
    let agent_uuid = agent.map(|agent| agent.agent_uuid.clone()).unwrap_or_else(|| record.run_id.clone());
    let worktree_uuid = agent.and_then(|agent| agent.worktree_uuid.clone()).or_else(|| record.workspace_id.clone());
    RunSnapshot {
        node_uuid,
        agent_uuid,
        worktree_uuid,
        attempt: record.attempt,
        state: super::wire(&record.state),
        revision,
        summary: record.task.title.clone(),
        full: super::run_view_in_state(Some(st), record),
    }
}

fn run_snapshots(st: &State) -> BTreeMap<String, RunSnapshot> {
    let mut latest: BTreeMap<&str, &Run> = BTreeMap::new();
    for record in st.orchestration.runs.runs.values() {
        match latest.get(record.run_id.as_str()) {
            Some(existing) if existing.attempt >= record.attempt => {}
            _ => {
                latest.insert(record.run_id.as_str(), record);
            }
        }
    }
    latest.into_iter().map(|(id, record)| (id.to_string(), run_snapshot(st, record))).collect()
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
            item.node_handle =
                item.node_uuid.as_deref().and_then(|id| state.nodes.get(id)).map(|node| node.handle.clone());
            item.agent_handle =
                item.agent_uuid.as_deref().and_then(|id| state.agents.get(id)).map(|agent| agent.handle.clone());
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
    GraphSnapshot {
        change: change.to_string(),
        ready: report.counts.ready,
        waves: runnable_waves(leaves),
        leaves: leaves
            .iter()
            .map(|leaf| GraphLeaf {
                id: leaf.id.clone(),
                files: leaf.files.clone(),
                resources: leaf.resources.clone(),
                conflict_holders: holders.get(&leaf.id).cloned().unwrap_or_default(),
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

fn run_terminal_id(st: &State, run_id: &str) -> Option<u32> {
    let run = st.orchestration.runs.runs.values().filter(|run| run.run_id == run_id).max_by_key(|run| run.attempt)?;
    let address = run.terminal.as_deref()?;
    crate::terminals::parse_id(address).filter(|id| crate::terminals::address(*id) == address)
}

#[allow(dead_code)]
pub fn run_read_batch_from_core(core: Ctx<'_>, requests: &[ReadRequest]) -> Result<Items<TerminalItem>, RpcError> {
    let st = core.lock();
    let core_ref: &crate::runtime::Core = core.core;
    let mut snapshots = BTreeMap::new();
    for request in requests {
        if snapshots.contains_key(&request.id) {
            continue;
        }
        let Some(terminal_id) = run_terminal_id(&st, &request.id) else { continue };
        let Some(terminal) = st.reg.terminals.get(&terminal_id) else { continue };
        let text = core_ref.screen_text(&st, terminal_id);
        let complete = terminal.screen == "exact" && text.is_some() && !(terminal.full_screen && !terminal.is_live());
        snapshots.insert(request.id.clone(), TerminalSnapshot { text: text.unwrap_or_default(), complete });
    }
    run_read_batch(&snapshots, requests)
}

fn worktree_snapshot(st: &State, worktree_uuid: &str) -> Option<WorktreeSnapshot> {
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
    Some(WorktreeSnapshot {
        worktree_uuid: worktree_uuid.to_string(),
        state: state_name.to_string(),
        retention_intents: retention.into_iter().collect(),
        active_agents: active.into_iter().collect(),
        preflight: Vec::new(),
    })
}

#[allow(dead_code)]
pub fn workspace_preflight_batch_from_core(core: Ctx<'_>, ids: &[String]) -> Result<Items<WorktreeSnapshot>, RpcError> {
    let st = core.lock();
    let mut snapshots = BTreeMap::new();
    for id in ids {
        if snapshots.contains_key(id) {
            continue;
        }
        if let Some(snapshot) = worktree_snapshot(&st, id) {
            snapshots.insert(id.clone(), snapshot);
        }
    }
    workspace_preflight_batch(&snapshots, ids)
}

#[cfg(test)]
mod tests;
