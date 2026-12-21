//! RPC handlers for the `core-engine` surface (`agent.*`, `decision.*`,
//! and `group.*`) backed directly by the daemon's single-writer `CoreStore`
//! (`core-state.json`, `format_version = 3`). Mutating methods verify
//! `coordinator.token`.

use super::Ctx;
use super::handles::{resolve_agent, resolve_node};
use crate::api::types::{
    AgentChildrenParams, AgentChildrenResult, AgentParentParams, AgentParentResult, DecisionAnswerParams,
    DecisionAnswerResult, DecisionEscalateParams, DecisionStartParams, DecisionStatusParams, DecisionStatusResult,
    DecisionTickItem, DecisionTickParams, DecisionTickResult, DecisionTreePutParams, DecisionTreePutResult,
    GroupClaimParams, GroupClaimResult, GroupCreateParams, GroupView, GroupWakeParams,
};
use crate::orchestration::collab::{
    ClaimAffinityInput, CreateGroupSpec, check_claim_board_affinity, create_group, project_compact_child,
    validate_claim_board_claim, wake_group,
};
use crate::orchestration::core_sm::AgentState;
use crate::orchestration::core_store::{AdmissionTx, CoreStore};
use crate::orchestration::identity;
use crate::rpc::RpcError;
use std::collections::BTreeSet;

fn require_coordinator(core: Ctx<'_>, token: Option<&str>) -> Result<(), RpcError> {
    if identity::coordinator(core, token) {
        return Ok(());
    }
    Err(RpcError::new(
        "role_denied",
        "this mutating orchestration method requires valid coordinator.token credentials",
        "pass --coordinator-token or run with TORCHO_COORDINATOR_TOKEN matching coordinator.token",
    ))
}

fn parse_agent_state(raw: &str) -> Result<AgentState, RpcError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "created" => Ok(AgentState::Created),
        "ready" => Ok(AgentState::Ready),
        "idle" => Ok(AgentState::Idle),
        "active" => Ok(AgentState::Active),
        "retiring" => Ok(AgentState::Retiring),
        "retired" => Ok(AgentState::Retired),
        "failed" => Ok(AgentState::Failed),
        "quarantined" => Ok(AgentState::Quarantined),
        other => Err(RpcError::invalid_params(format!("unknown agent status filter {other:?}"))),
    }
}

fn parse_principal(raw: &str) -> Result<crate::orchestration::authority::Principal, RpcError> {
    let (kind, id) = raw
        .split_once(':')
        .ok_or_else(|| RpcError::invalid_params(format!("wait_owner {raw:?} must be human:<id> or agent:<uuid>")))?;
    let principal = match kind {
        "human" => crate::orchestration::authority::Principal::Human(id.to_string()),
        "agent" => crate::orchestration::authority::Principal::Agent(id.to_string()),
        other => return Err(RpcError::invalid_params(format!("wait_owner kind {other:?} must be human or agent"))),
    };
    principal.validate()?;
    Ok(principal)
}

fn agent_children_in(store: &CoreStore, p: AgentChildrenParams) -> Result<AgentChildrenResult, RpcError> {
    let filter = p.status.as_deref().map(parse_agent_state).transpose()?;
    let rows: Vec<_> = store
        .state()
        .agents
        .values()
        .filter(|a| a.parent_agent_uuid.as_deref() == Some(p.parent_agent_uuid.as_str()))
        .filter(|a| filter.is_none_or(|s| a.state == s))
        .cloned()
        .collect();
    if p.verbose {
        return Ok(AgentChildrenResult { parent_agent_uuid: p.parent_agent_uuid, children: Vec::new(), details: rows });
    }
    let children = rows.iter().map(|a| project_compact_child(a, "subagent", &a.display_name)).collect();
    Ok(AgentChildrenResult { parent_agent_uuid: p.parent_agent_uuid, children, details: Vec::new() })
}

fn agent_parent_in(store: &CoreStore, p: AgentParentParams) -> Result<AgentParentResult, RpcError> {
    let child =
        store.state().agents.get(&p.agent_uuid).ok_or_else(|| {
            RpcError::new("not_found", format!("agent {} not found", p.agent_uuid), "check agent_uuid")
        })?;
    let parent = child
        .parent_agent_uuid
        .as_deref()
        .and_then(|pid| store.state().agents.get(pid))
        .map(|a| project_compact_child(a, "parent", &a.display_name));
    Ok(AgentParentResult { agent_uuid: p.agent_uuid, parent })
}

fn check_core_ready(st: &crate::runtime::State) -> Result<(), RpcError> {
    if let Some(err) = st.orchestration.core_error() {
        return Err(err.clone());
    }
    Ok(())
}

pub(in crate::api) async fn agent_children(
    core: Ctx<'_>,
    p: AgentChildrenParams,
) -> Result<AgentChildrenResult, RpcError> {
    let st = core.lock();
    check_core_ready(&st)?;
    let parent_agent_uuid = resolve_agent(&st.orchestration.core, &p.parent_agent_uuid)?;
    agent_children_in(&st.orchestration.core, AgentChildrenParams { parent_agent_uuid, ..p })
}

pub(in crate::api) async fn agent_parent(core: Ctx<'_>, p: AgentParentParams) -> Result<AgentParentResult, RpcError> {
    let st = core.lock();
    check_core_ready(&st)?;
    let agent_uuid = resolve_agent(&st.orchestration.core, &p.agent_uuid)?;
    agent_parent_in(&st.orchestration.core, AgentParentParams { agent_uuid, ..p })
}

pub(in crate::api) async fn decision_tree_put(
    core: Ctx<'_>,
    p: DecisionTreePutParams,
) -> Result<DecisionTreePutResult, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    st.orchestration.core.put_decision_tree(p.tree.clone())?;
    st.orchestration.save_core_state()?;
    Ok(DecisionTreePutResult { tree_id: p.tree.tree_id, root_id: p.tree.root_id, max_depth: p.tree.max_depth })
}

pub(in crate::api) async fn decision_start(
    core: Ctx<'_>,
    p: DecisionStartParams,
) -> Result<DecisionAnswerResult, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let owner = parse_principal(&p.wait_owner)?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let now = crate::runtime::now_ms();
    let receipt = st.orchestration.core.start_decision_with_path(
        &node_uuid,
        &p.tree_id,
        &owner,
        p.decision_path.as_deref(),
        now,
        p.ttl_seconds.saturating_mul(1000),
    )?;
    st.orchestration.save_core_state()?;
    let node_state = st.orchestration.core.state().nodes[&node_uuid].state;
    Ok(DecisionAnswerResult {
        node_uuid,
        node_state,
        chosen_path: receipt.chosen_path,
        leaf_action: receipt.leaf_action,
        cursor: receipt.cursor,
        pending_hint: receipt.pending_hint,
    })
}

pub(in crate::api) async fn decision_answer(
    core: Ctx<'_>,
    p: DecisionAnswerParams,
) -> Result<DecisionAnswerResult, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let receipt =
        st.orchestration.core.answer_decision(&node_uuid, &p.slug, p.reason.as_deref(), crate::runtime::now_ms())?;
    st.orchestration.save_core_state()?;
    let node_state = st.orchestration.core.state().nodes[&node_uuid].state;
    Ok(DecisionAnswerResult {
        node_uuid,
        node_state,
        chosen_path: receipt.chosen_path,
        leaf_action: receipt.leaf_action,
        cursor: receipt.cursor,
        pending_hint: receipt.pending_hint,
    })
}

pub(in crate::api) async fn decision_escalate(
    core: Ctx<'_>,
    p: DecisionEscalateParams,
) -> Result<DecisionStatusResult, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let owner = parse_principal(&p.wait_owner)?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    st.orchestration.core.escalate_decision(&node_uuid, &owner, &p.reason)?;
    st.orchestration.save_core_state()?;
    decision_status_in(&st, &node_uuid)
}

pub(in crate::api) async fn decision_tick(
    core: Ctx<'_>,
    p: DecisionTickParams,
) -> Result<DecisionTickResult, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let now = p.now_ms.unwrap_or_else(crate::runtime::now_ms);
    let converged = st
        .orchestration
        .core
        .tick_decision(now)?
        .into_iter()
        .map(|o| DecisionTickItem { node_uuid: o.node_uuid, action: o.action, chosen_path: o.chosen_path })
        .collect();
    st.orchestration.save_core_state()?;
    Ok(DecisionTickResult { converged })
}

fn decision_status_in(st: &crate::runtime::State, node_uuid: &str) -> Result<DecisionStatusResult, RpcError> {
    let node_uuid = resolve_node(&st.orchestration.core, node_uuid)?;
    let status = st.orchestration.core.decision_status(&node_uuid)?;
    let node_state = st.orchestration.core.state().nodes[&node_uuid].state;
    Ok(DecisionStatusResult { node_uuid, node_state, cursor: status.cursor, pending_hint: status.pending_hint })
}

pub(in crate::api) async fn decision_status(
    core: Ctx<'_>,
    p: DecisionStatusParams,
) -> Result<DecisionStatusResult, RpcError> {
    let st = core.lock();
    check_core_ready(&st)?;
    decision_status_in(&st, &p.node_uuid)
}

pub(in crate::api) async fn group_create(core: Ctx<'_>, p: GroupCreateParams) -> Result<GroupView, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let owner = resolve_agent(&st.orchestration.core, &p.owner_agent_uuid)?;
    let initial_members: BTreeSet<String> =
        p.initial_members.iter().map(|id| resolve_agent(&st.orchestration.core, id)).collect::<Result<_, _>>()?;
    let group = create_group(CreateGroupSpec {
        group_uuid: p.group_uuid,
        mode: p.mode,
        owner_agent_uuid: owner,
        initial_members,
        acceptance_gate: p.acceptance_gate,
        history_ref: p.history_ref,
    })?;
    st.orchestration.core.insert_group(group.clone())?;
    st.orchestration.save_core_state()?;
    Ok(GroupView { group })
}

pub(in crate::api) async fn group_claim(core: Ctx<'_>, p: GroupClaimParams) -> Result<GroupClaimResult, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let claimant = resolve_agent(&st.orchestration.core, &p.claimant_agent_uuid)?;
    let group =
        st.orchestration.core.state().groups.get(&p.group_uuid).ok_or_else(|| {
            RpcError::new("not_found", format!("group {} not found", p.group_uuid), "check group_uuid")
        })?;
    let node = st
        .orchestration
        .core
        .state()
        .nodes
        .get(&node_uuid)
        .ok_or_else(|| RpcError::new("not_found", format!("node {} not found", node_uuid), "check node_uuid"))?;
    validate_claim_board_claim(group, node, &claimant)?;
    check_claim_board_affinity(&ClaimAffinityInput {
        has_dependency_link: p.has_dependency_link,
        shared_module_or_file_affinity: p.shared_module_or_file_affinity,
        permission_matches: p.permission_matches,
    })?;
    let receipt = st.orchestration.core.tx_admission(AdmissionTx {
        node_uuid,
        expected_node_revision: p.expected_node_revision,
        agent_uuid: claimant,
        expected_agent_revision: p.expected_agent_revision,
        admission_id: p.admission_id,
        worktree_uuid: p.worktree_uuid,
    })?;
    st.orchestration.save_core_state()?;
    Ok(GroupClaimResult {
        node_revision: receipt.node_revision,
        agent_revision: receipt.agent_revision,
        expected_attempt: receipt.expected_attempt,
    })
}

pub(in crate::api) async fn group_wake(core: Ctx<'_>, p: GroupWakeParams) -> Result<GroupView, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let mut group = st
        .orchestration
        .core
        .state()
        .groups
        .get(&p.group_uuid)
        .ok_or_else(|| RpcError::new("not_found", format!("group {} not found", p.group_uuid), "check group_uuid"))?
        .clone();
    let actor = resolve_agent(&st.orchestration.core, &p.actor_agent_uuid)?;
    wake_group(&mut group, &actor)?;
    st.orchestration.core.update_group(group.clone())?;
    st.orchestration.save_core_state()?;
    Ok(GroupView { group })
}
