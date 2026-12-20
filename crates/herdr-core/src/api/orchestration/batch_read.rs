use crate::orchestration::batch::{BatchItemState, BatchScopeKey, BatchStatus, BatchTable, BatchTaskIdentity};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct Items<T> {
    pub items: Vec<T>,
}

use crate::api::types::RunView;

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

#[cfg(test)]
mod tests;
