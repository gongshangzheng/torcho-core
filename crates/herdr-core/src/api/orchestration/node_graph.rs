//! Read-only `node.graph` RPC handler projecting persisted runtime Node metadata,
//! append-only typed edges, and separated Agent organizational parents inside
//! the caller's authorized Session or Worktree scope.

use super::Ctx;
use super::handles::resolve_node;
use crate::api::types::{
    NodeChildView, NodeGetParams, NodeGetResult, NodeGraphCommandView, NodeGraphNodeView, NodeGraphParams, NodeGraphResult,
};
use crate::orchestration::core_sm::{AgentRow, RuntimeEdgeKind};
use crate::orchestration::core_store::{CoreStateFile, build_node_graph_slice};
use crate::orchestration::{identity, roles};
use crate::rpc::RpcError;
use std::collections::BTreeSet;

fn agent_for_node<'a>(state: &'a CoreStateFile, node_uuid: &str) -> Option<&'a AgentRow> {
    state
        .runs
        .values()
        .filter(|run| run.node_uuid == node_uuid)
        .max_by_key(|run| run.attempt)
        .and_then(|run| state.agents.get(&run.agent_uuid))
        .or_else(|| {
            state
                .batches
                .records
                .values()
                .flat_map(|record| record.items.iter())
                .find(|item| item.node_uuid.as_deref() == Some(node_uuid))
                .and_then(|item| item.agent_uuid.as_deref())
                .and_then(|id| state.agents.get(id))
        })
        .or_else(|| {
            state.agents.values().find(|agent| agent.node_queue.iter().any(|entry| entry.node_uuid == node_uuid))
        })
}

fn worktree_for_node(state: &CoreStateFile, node_uuid: &str) -> Option<String> {
    state
        .runs
        .values()
        .filter(|run| run.node_uuid == node_uuid)
        .max_by_key(|run| run.attempt)
        .and_then(|run| {
            run.workspace_id
                .clone()
                .or_else(|| state.agents.get(&run.agent_uuid).and_then(|agent| agent.worktree_uuid.clone()))
        })
        .or_else(|| {
            state
                .batches
                .records
                .values()
                .flat_map(|record| record.items.iter())
                .find(|item| item.node_uuid.as_deref() == Some(node_uuid))
                .and_then(|item| item.worktree_uuid.clone())
        })
        .or_else(|| agent_for_node(state, node_uuid).and_then(|agent| agent.worktree_uuid.clone()))
}

fn nodes_for_worktree(state: &CoreStateFile, worktree_uuid: &str) -> BTreeSet<String> {
    state
        .nodes
        .keys()
        .filter(|node_uuid| worktree_for_node(state, node_uuid).as_deref() == Some(worktree_uuid))
        .cloned()
        .collect()
}

fn authorized_node_scope(
    core: Ctx<'_>,
    st: &crate::runtime::State,
    method: &str,
    caller: Option<&str>,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
    coordinator_token: Option<&str>,
) -> Result<(bool, BTreeSet<String>, Option<String>), RpcError> {
    if let Some(err) = st.orchestration.core_error() {
        return Err(err.clone());
    }
    let bound_run = super::invoking_run(st, run_capability, run_generation)
        .map(|run| roles::recorded_role(run).map(|role| (run.run_id.clone(), role)))
        .transpose()?;
    let suppressed = bound_run.is_none()
        && caller.is_some_and(|caller| roles::active_run_for_terminal(&st.orchestration.core, caller).is_some());
    let coordinator = bound_run.is_none() && !suppressed && identity::coordinator(core.core, coordinator_token);
    if !coordinator && bound_run.is_none() {
        return Err(RpcError::new(
            "role_denied",
            format!("{method} requires valid coordinator.token credentials or a bound run capability"),
            "pass --coordinator-token or query from an authorized run terminal",
        ));
    }

    let state = st.orchestration.core.state();
    let (visible, caller_worktree) = if coordinator {
        (state.nodes.keys().cloned().collect::<BTreeSet<_>>(), None)
    } else {
        let (run_id, _) = bound_run.expect("bound run checked above");
        let Some(run) = state.runs.get(&run_id) else {
            return Err(RpcError::new("not_found", format!("run {run_id} not found"), "reload orchestration state"));
        };
        let wt = worktree_for_node(state, &run.node_uuid);
        let mut nodes = match wt.as_deref() {
            Some(wt_id) => nodes_for_worktree(state, wt_id),
            None => BTreeSet::new(),
        };
        nodes.insert(run.node_uuid.clone());
        (nodes, wt)
    };
    Ok((coordinator, visible, caller_worktree))
}

fn resolve_visible_node(
    state: &CoreStateFile,
    raw: &str,
    visible: &BTreeSet<String>,
) -> Result<String, RpcError> {
    if !crate::orchestration::handles::is_canonical_id(raw) {
        let matches: Vec<&str> = state
            .nodes
            .values()
            .filter(|node| node.handle == raw && visible.contains(&node.node_uuid))
            .map(|node| node.node_uuid.as_str())
            .collect();
        match matches.as_slice() {
            [id] => return Ok((*id).to_string()),
            [] => {}
            _ => {
                return Err(RpcError::new(
                    "ambiguous_handle",
                    format!("ambiguous node handle {raw:?} in the caller scope"),
                    "narrow the caller scope and retry",
                ));
            }
        }
    }
    if state.nodes.contains_key(raw) && visible.contains(raw) {
        return Ok(raw.to_string());
    }
    Err(RpcError::new(
        "not_found",
        format!("node {raw} not found"),
        "run `torcho get --graph` to inspect visible nodes",
    ))
}

fn ensure_coordinator_active_if_used(
    core: Ctx<'_>,
    caller: Option<&str>,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
    coordinator_token: Option<&str>,
) -> Result<(), RpcError> {
    let uses_coordinator = {
        let st = core.lock();
        if st.orchestration.core_error().is_some() {
            return Ok(());
        }
        super::invoking_run(&st, run_capability, run_generation).is_none()
            && caller.is_none_or(|caller| roles::active_run_for_terminal(&st.orchestration.core, caller).is_none())
            && identity::coordinator(core.core, coordinator_token)
    };
    if uses_coordinator {
        super::require_coordinator_active(core.core, coordinator_token)?;
    }
    Ok(())
}

pub(in crate::api) async fn node_graph(core: Ctx<'_>, p: NodeGraphParams) -> Result<NodeGraphResult, RpcError> {
    if core.peer.is_some() || crate::api::from_afar(core) {
        return Err(RpcError::new(
            "role_denied",
            "node.graph requires a local authorized control connection",
            "query node.graph locally with coordinator.token or a bound run capability",
        ));
    }
    ensure_coordinator_active_if_used(
        core,
        p.caller.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.coordinator_token.as_deref(),
    )?;
    let st = core.lock();
    let (coordinator, mut visible, caller_worktree) = authorized_node_scope(
        core,
        &st,
        "node.graph",
        p.caller.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.coordinator_token.as_deref(),
    )?;
    let state = st.orchestration.core.state();

    if let Some(session_uuid) = p.session_uuid.as_deref() {
        let Some(session) = state.sessions.get(session_uuid) else {
            return Err(RpcError::new(
                "not_found",
                format!("session {session_uuid} not found"),
                "check the session_uuid and retry",
            ));
        };
        if !coordinator && caller_worktree.as_deref() != Some(session.worktree_uuid.as_str()) {
            return Err(RpcError::new(
                "role_denied",
                format!("session {session_uuid} belongs to another worktree"),
                "query only sessions inside your authorized worktree scope",
            ));
        }
        visible = visible.intersection(&session.graph.nodes).cloned().collect();
    }

    if let Some(worktree_uuid) = p.worktree_uuid.as_deref() {
        let exists = state.worktrees.contains_key(worktree_uuid)
            || st.orchestration.workspaces.workspaces.contains_key(worktree_uuid);
        if !exists {
            return Err(RpcError::new(
                "not_found",
                format!("worktree {worktree_uuid} not found"),
                "check the worktree_uuid and retry",
            ));
        }
        if !coordinator && caller_worktree.as_deref() != Some(worktree_uuid) {
            return Err(RpcError::new(
                "role_denied",
                format!("worktree {worktree_uuid} is outside the authorized scope"),
                "query only your authorized worktree scope",
            ));
        }
        let wt_nodes = nodes_for_worktree(state, worktree_uuid);
        visible = visible.intersection(&wt_nodes).cloned().collect();
    }

    let selected = p.node_id.as_deref().map(|raw| resolve_node(&st.orchestration.core, raw)).transpose()?;
    let slice = build_node_graph_slice(state, selected.as_deref(), &visible)?;

    let nodes = slice
        .node_uuids
        .iter()
        .filter_map(|id| state.nodes.get(id))
        .map(|node| {
            let mut parent_node_uuids: Vec<String> = slice
                .edges
                .iter()
                .filter(|edge| edge.kind == RuntimeEdgeKind::Spawned && edge.to_node_uuid == node.node_uuid)
                .map(|edge| edge.from_node_uuid.clone())
                .collect();
            parent_node_uuids.sort();
            parent_node_uuids.dedup();
            let agent = agent_for_node(state, &node.node_uuid);
            let command = state.deterministic_results.get(&node.node_uuid).map(|res| NodeGraphCommandView {
                ended: res.ended,
                termination_reason: res.termination_reason.clone(),
                exit_code: res.exit_code,
                duration_ms: res.duration_ms,
                output_summary: res.output_summary.clone(),
                failure_reason: res.failure_reason.clone(),
                stdout_summary: res.stdout_summary.clone(),
                stderr_summary: res.stderr_summary.clone(),
                stdout_truncated: res.stdout_truncated,
                stderr_truncated: res.stderr_truncated,
                env_keys: res.env_keys.clone(),
            });
            NodeGraphNodeView {
                node_uuid: node.node_uuid.clone(),
                handle: node.handle.clone(),
                node_kind: node.node_kind,
                title: node.title.clone(),
                summary: node.summary.clone(),
                state: node.state,
                attempt: node.attempt,
                revision: node.revision,
                worktree_uuid: worktree_for_node(state, &node.node_uuid),
                parent_node_uuids,
                agent_uuid: agent.map(|a| a.agent_uuid.clone()),
                agent_parent_uuid: agent.and_then(|a| a.parent_agent_uuid.clone()),
                command,
            }
        })
        .collect();

    Ok(NodeGraphResult {
        root_node_uuids: slice.root_node_uuids,
        selected_node_uuid: slice.selected_node_uuid,
        nodes,
        edges: slice.edges,
        omitted_edge_count: slice.omitted_edge_count,
    })
}

pub(in crate::api) async fn node_get(core: Ctx<'_>, p: NodeGetParams) -> Result<NodeGetResult, RpcError> {
    if core.peer.is_some() || crate::api::from_afar(core) {
        return Err(RpcError::new(
            "role_denied",
            "node.get requires a local authorized control connection",
            "query node.get locally with coordinator.token or a bound run capability",
        ));
    }
    ensure_coordinator_active_if_used(
        core,
        p.caller.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.coordinator_token.as_deref(),
    )?;
    let st = core.lock();
    let (_, visible, _) = authorized_node_scope(
        core,
        &st,
        "node.get",
        p.caller.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.coordinator_token.as_deref(),
    )?;
    let state = st.orchestration.core.state();
    let node_uuid = resolve_visible_node(state, &p.node, &visible)?;
    let node = state.nodes.get(&node_uuid).ok_or_else(|| {
        RpcError::new(
            "not_found",
            format!("node {} not found", p.node),
            "run `torcho get --graph` to inspect visible nodes",
        )
    })?;
    let agent = agent_for_node(state, &node_uuid);
    let current_run = state.runs.values().filter(|run| run.node_uuid == node_uuid).max_by_key(|run| run.attempt);
    let children = agent
        .into_iter()
        .filter_map(|agent| {
            let handle = super::handles::bound_agent_label(&st.reg.terminals, agent)?;
            Some(NodeChildView { handle, state: agent.state })
        })
        .collect();
    Ok(NodeGetResult {
        handle: node.handle.clone(),
        node_kind: node.node_kind,
        state: node.state,
        attempt: node.attempt,
        revision: node.revision,
        title: node.title.clone(),
        summary: node.summary.clone(),
        worktree: worktree_for_node(state, &node_uuid)
            .and_then(|worktree_uuid| st.orchestration.core.worktree_handle(&worktree_uuid))
            .map(str::to_string),
        run: current_run.and_then(|run| st.orchestration.core.run_handle(&run.run_id)).map(str::to_string),
        children,
        wait_reason: node.wait.as_ref().map(|wait| wait.reason_label()),
    })
}
