//! Append-only runtime Node causal graph storage validation and read-only
//! slice projection over `CoreStateFile.edges`.

use super::{CoreStateFile, CoreStore, KIND_NOT_FOUND, KIND_RECOVERY_REQUIRED};
use crate::orchestration::core_sm::{
    KIND_INVALID_TRANSITION, NodeKind, NodeState, RuntimeEdge, RuntimeEdgeKind, validate_node_summary,
    validate_node_title,
};
use crate::rpc::RpcError;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeGraphSlice {
    pub root_node_uuids: Vec<String>,
    pub selected_node_uuid: Option<String>,
    pub node_uuids: Vec<String>,
    pub edges: Vec<RuntimeEdge>,
    pub omitted_edge_count: usize,
}

fn has_cycle(edges: &[RuntimeEdge], kind: RuntimeEdgeKind) -> Option<String> {
    let mut adj: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut nodes: BTreeSet<&str> = BTreeSet::new();
    for edge in edges.iter().filter(|e| e.kind == kind) {
        adj.entry(edge.from_node_uuid.as_str()).or_default().push(edge.to_node_uuid.as_str());
        nodes.insert(edge.from_node_uuid.as_str());
        nodes.insert(edge.to_node_uuid.as_str());
    }
    let mut state: BTreeMap<&str, u8> = BTreeMap::new();
    fn dfs<'a>(
        node: &'a str,
        adj: &BTreeMap<&'a str, Vec<&'a str>>,
        state: &mut BTreeMap<&'a str, u8>,
    ) -> Option<String> {
        state.insert(node, 1);
        if let Some(nexts) = adj.get(node) {
            for &next in nexts {
                match state.get(next).copied().unwrap_or(0) {
                    1 => return Some(next.to_string()),
                    0 => {
                        if let Some(cycle) = dfs(next, adj, state) {
                            return Some(cycle);
                        }
                    }
                    _ => {}
                }
            }
        }
        state.insert(node, 2);
        None
    }
    for node in nodes {
        if state.get(node).copied().unwrap_or(0) == 0
            && let Some(cycle) = dfs(node, &adj, &mut state)
        {
            return Some(cycle);
        }
    }
    None
}

fn validate_edge_set(
    nodes: &BTreeMap<String, crate::orchestration::core_sm::NodeRow>,
    edges: &[RuntimeEdge],
    error_kind: &str,
) -> Result<(), RpcError> {
    let err = |msg: String| {
        RpcError::new(
            error_kind,
            msg,
            "inspect core-state.json runtime node graph; edges are append-only and must stay valid",
        )
    };
    let mut edge_uuids: BTreeSet<&str> = BTreeSet::new();
    let mut triples: BTreeSet<(RuntimeEdgeKind, &str, &str)> = BTreeSet::new();
    let mut spawned_parent: BTreeMap<&str, &str> = BTreeMap::new();

    for edge in edges {
        if edge.edge_uuid.trim().is_empty() {
            return Err(err("runtime edge has empty edge_uuid".into()));
        }
        if !edge_uuids.insert(edge.edge_uuid.as_str()) {
            return Err(err(format!("duplicate runtime edge_uuid {}", edge.edge_uuid)));
        }
        if edge.origin.trim().is_empty() {
            return Err(err(format!("runtime edge {} has empty origin", edge.edge_uuid)));
        }
        if edge.from_node_uuid == edge.to_node_uuid {
            return Err(err(format!("runtime edge {} is a self-loop on {}", edge.edge_uuid, edge.from_node_uuid)));
        }
        let Some(from_node) = nodes.get(&edge.from_node_uuid) else {
            return Err(err(format!(
                "runtime edge {} references missing from_node_uuid {}",
                edge.edge_uuid, edge.from_node_uuid
            )));
        };
        if !nodes.contains_key(&edge.to_node_uuid) {
            return Err(err(format!(
                "runtime edge {} references missing to_node_uuid {}",
                edge.edge_uuid, edge.to_node_uuid
            )));
        }
        if !triples.insert((edge.kind, edge.from_node_uuid.as_str(), edge.to_node_uuid.as_str())) {
            return Err(err(format!(
                "duplicate runtime edge ({}, {}, {})",
                edge.kind.name(),
                edge.from_node_uuid,
                edge.to_node_uuid
            )));
        }
        if edge.kind == RuntimeEdgeKind::Spawned
            && let Some(existing) = spawned_parent.insert(edge.to_node_uuid.as_str(), edge.from_node_uuid.as_str())
        {
            return Err(err(format!(
                "node {} has multiple incoming spawned edges (from {existing} and {})",
                edge.to_node_uuid, edge.from_node_uuid
            )));
        }
        if edge.kind == RuntimeEdgeKind::Verifies && from_node.node_kind != NodeKind::Verify {
            return Err(err(format!(
                "verifies edge {} source node {} has kind {}, expected verify",
                edge.edge_uuid,
                edge.from_node_uuid,
                from_node.node_kind.name()
            )));
        }
    }

    for kind in [
        RuntimeEdgeKind::Spawned,
        RuntimeEdgeKind::DependsOn,
        RuntimeEdgeKind::RetryOf,
        RuntimeEdgeKind::Supersedes,
    ] {
        if let Some(cycle_node) = has_cycle(edges, kind) {
            return Err(err(format!("runtime {} edges contain a cycle involving node {cycle_node}", kind.name())));
        }
    }

    for node_id in nodes.keys() {
        let mut cursor = node_id.as_str();
        let mut visited: BTreeSet<&str> = BTreeSet::new();
        while let Some(&parent) = spawned_parent.get(cursor) {
            if !visited.insert(cursor) {
                return Err(err(format!("spawned chain for node {node_id} contains a cycle at {cursor}")));
            }
            cursor = parent;
        }
    }
    Ok(())
}

pub fn build_node_graph_slice(
    state: &CoreStateFile,
    selected_node_uuid: Option<&str>,
    visible_nodes: &BTreeSet<String>,
) -> Result<NodeGraphSlice, RpcError> {
    let mut incoming_spawned: BTreeMap<&str, &str> = BTreeMap::new();
    let mut outgoing_spawned: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for edge in &state.edges {
        if edge.kind == RuntimeEdgeKind::Spawned {
            incoming_spawned.insert(edge.to_node_uuid.as_str(), edge.from_node_uuid.as_str());
            outgoing_spawned.entry(edge.from_node_uuid.as_str()).or_default().push(edge.to_node_uuid.as_str());
        }
    }

    let selected_set: BTreeSet<String> = match selected_node_uuid {
        Some(target) => {
            if !state.nodes.contains_key(target) {
                return Err(RpcError::new(
                    KIND_NOT_FOUND,
                    format!("node {target} not found"),
                    "check the node UUID or handle",
                ));
            }
            if !visible_nodes.contains(target) {
                return Err(RpcError::new(
                    "role_denied",
                    format!("node {target} is outside the authorized graph scope"),
                    "request a node inside your authorized session or worktree scope",
                ));
            }
            let mut set = BTreeSet::new();
            set.insert(target.to_string());
            let mut cursor = target;
            while let Some(&parent) = incoming_spawned.get(cursor) {
                if !visible_nodes.contains(parent) {
                    break;
                }
                if !set.insert(parent.to_string()) {
                    break;
                }
                cursor = parent;
            }
            let mut queue = VecDeque::from([target]);
            while let Some(curr) = queue.pop_front() {
                if let Some(children) = outgoing_spawned.get(curr) {
                    for &child in children {
                        if visible_nodes.contains(child) && set.insert(child.to_string()) {
                            queue.push_back(child);
                        }
                    }
                }
            }
            set
        }
        None => visible_nodes.iter().filter(|id| state.nodes.contains_key(*id)).cloned().collect(),
    };

    let mut edges = Vec::new();
    let mut omitted_edge_count = 0usize;
    let mut has_visible_spawned_parent: BTreeSet<&str> = BTreeSet::new();
    for edge in &state.edges {
        let from_in = selected_set.contains(&edge.from_node_uuid);
        let to_in = selected_set.contains(&edge.to_node_uuid);
        if from_in && to_in {
            if edge.kind == RuntimeEdgeKind::Spawned {
                has_visible_spawned_parent.insert(edge.to_node_uuid.as_str());
            }
            edges.push(edge.clone());
        } else if from_in || to_in {
            omitted_edge_count += 1;
        }
    }
    edges.sort_by(|a, b| {
        (a.created_ms, a.kind, a.from_node_uuid.as_str(), a.to_node_uuid.as_str(), a.edge_uuid.as_str()).cmp(&(
            b.created_ms,
            b.kind,
            b.from_node_uuid.as_str(),
            b.to_node_uuid.as_str(),
            b.edge_uuid.as_str(),
        ))
    });

    let root_node_uuids: Vec<String> =
        selected_set.iter().filter(|id| !has_visible_spawned_parent.contains(id.as_str())).cloned().collect();
    let node_uuids: Vec<String> = selected_set.into_iter().collect();
    Ok(NodeGraphSlice {
        root_node_uuids,
        selected_node_uuid: selected_node_uuid.map(str::to_string),
        node_uuids,
        edges,
        omitted_edge_count,
    })
}

impl CoreStore {
    pub fn edges(&self) -> &[RuntimeEdge] {
        &self.state.edges
    }

    pub fn resolve_caller_node(&self, caller_terminal: Option<&str>) -> Result<Option<String>, RpcError> {
        let Some(caller) = caller_terminal else { return Ok(None) };
        let mut matches: Vec<String> = self
            .state
            .runs
            .values()
            .filter(|run| !self.run_state(run).is_terminal() && run.terminal.as_deref() == Some(caller))
            .map(|run| run.node_uuid.clone())
            .collect();
        matches.sort();
        matches.dedup();
        match matches.len() {
            0 => Ok(None),
            1 => Ok(Some(matches.remove(0))),
            _ => Err(RpcError::new(
                "ambiguous_upstream",
                format!("caller terminal {caller} maps to multiple active nodes: {matches:?}"),
                "dispatch from an unambiguous run terminal or top-level coordinator context",
            )),
        }
    }

    pub fn append_spawned_for_caller(
        &mut self,
        caller_terminal: Option<&str>,
        child_node_uuid: &str,
        origin: &str,
    ) -> Result<bool, RpcError> {
        let Some(parent_node_uuid) = self.resolve_caller_node(caller_terminal)? else {
            return Ok(false);
        };
        if parent_node_uuid == child_node_uuid {
            return Ok(false);
        }
        self.append_edge(RuntimeEdge {
            edge_uuid: crate::platform::random_hex(),
            kind: RuntimeEdgeKind::Spawned,
            from_node_uuid: parent_node_uuid,
            to_node_uuid: child_node_uuid.to_string(),
            created_ms: crate::runtime::now_ms(),
            origin: origin.to_string(),
        })
    }

    pub fn append_typed_edge(
        &mut self,
        kind: RuntimeEdgeKind,
        from_node_uuid: &str,
        to_node_uuid: &str,
        origin: &str,
    ) -> Result<bool, RpcError> {
        self.append_edge(RuntimeEdge {
            edge_uuid: crate::platform::random_hex(),
            kind,
            from_node_uuid: from_node_uuid.to_string(),
            to_node_uuid: to_node_uuid.to_string(),
            created_ms: crate::runtime::now_ms(),
            origin: origin.to_string(),
        })
    }

    pub fn append_edge(&mut self, edge: RuntimeEdge) -> Result<bool, RpcError> {
        if self.state.edges.iter().any(|existing| {
            existing.kind == edge.kind
                && existing.from_node_uuid == edge.from_node_uuid
                && existing.to_node_uuid == edge.to_node_uuid
        }) {
            return Ok(false);
        }
        if let Some(target) = self.state.nodes.get(&edge.to_node_uuid) {
            if edge.kind == RuntimeEdgeKind::RetryOf && !matches!(target.state, NodeState::Failed | NodeState::Cancelled)
            {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    format!(
                        "retry_of target node {} must be failed or cancelled, found {}",
                        target.node_uuid,
                        target.state.name()
                    ),
                    "retry only a failed or cancelled node",
                ));
            }
            if edge.kind == RuntimeEdgeKind::Supersedes && !target.state.is_terminal() {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    format!(
                        "supersedes target node {} must be terminal, found {}",
                        target.node_uuid,
                        target.state.name()
                    ),
                    "supersede only a terminal node",
                ));
            }
        }
        let mut candidate = self.state.edges.clone();
        candidate.push(edge.clone());
        validate_edge_set(&self.state.nodes, &candidate, KIND_INVALID_TRANSITION)?;
        self.state.edges.push(edge);
        Ok(true)
    }

    pub(crate) fn validate_node_graph(&self) -> Result<(), RpcError> {
        for node in self.state.nodes.values() {
            validate_node_title(&node.title).map_err(|err| {
                RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("node {} has invalid title: {}", node.node_uuid, err.message),
                    "stop startup in recovery barrier and inspect core-state.json",
                )
            })?;
            validate_node_summary(&node.summary).map_err(|err| {
                RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("node {} has invalid summary: {}", node.node_uuid, err.message),
                    "stop startup in recovery barrier and inspect core-state.json",
                )
            })?;
        }
        validate_edge_set(&self.state.nodes, &self.state.edges, KIND_RECOVERY_REQUIRED)
    }
}
