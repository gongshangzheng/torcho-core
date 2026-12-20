//! RPC handlers for the `core-engine` surface (`agent.*`, `decision.*`,
//! and `group.*`) backed directly by the daemon's single-writer `CoreStore`
//! (`core-state.json`, `format_version = 1`). Mutating methods verify
//! `coordinator.token`.

use super::Ctx;
use super::handles::{resolve_agent, resolve_node};
use crate::api::types::{
    AgentChildrenParams, AgentChildrenResult, AgentParentParams, AgentParentResult, DecisionClaimParams,
    DecisionForwardParams, DecisionListParams, DecisionListResult, DecisionOpenParams, DecisionPostGroupParams,
    DecisionSubmitParams, DecisionSubmitResult, DecisionView, GroupClaimParams, GroupClaimResult, GroupCreateParams,
    GroupView, GroupWakeParams,
};
use crate::orchestration::collab::{
    ClaimAffinityInput, CreateGroupSpec, check_claim_board_affinity, create_group, project_compact_child,
    validate_claim_board_claim, wake_group,
};
use crate::orchestration::core_sm::{AgentState, NodeState, NodeWaitInfo};
use crate::orchestration::core_store::{AdmissionTx, CoreStore, DecisionOption, DecisionOutcome};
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

fn resolve_decision_key(id: &str, actor: &str) -> String {
    if id.contains(':') {
        return id.to_string();
    }
    if let Some(seq) = id.strip_prefix("dec-") {
        return format!("{actor}:{seq}");
    }
    id.to_string()
}

fn decision_owner_handle(
    store: &CoreStore,
    decision: &crate::orchestration::core_store::DecisionRecord,
) -> Result<String, RpcError> {
    let owner = if matches!(decision.claim_state, crate::orchestration::core_store::DecisionClaimState::Unclaimed) {
        &store
            .state()
            .groups
            .get(&decision.decision_owner)
            .ok_or_else(|| {
                RpcError::new(
                    "not_found",
                    format!("group {} not found", decision.decision_owner),
                    "check decision group",
                )
            })?
            .owner_agent_uuid
    } else {
        &decision.decision_owner
    };
    store
        .state()
        .agents
        .get(owner)
        .map(|agent| agent.handle.clone())
        .ok_or_else(|| RpcError::new("not_found", format!("agent {owner} not found"), "check decision owner"))
}

fn decision_view(
    store: &CoreStore,
    decision: crate::orchestration::core_store::DecisionRecord,
) -> Result<DecisionView, RpcError> {
    let short_id = decision.key.short_id();
    let owner_handle = decision_owner_handle(store, &decision)?;
    Ok(DecisionView { decision, short_id, owner_handle })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::core_sm::{AgentRow, AgentWindowMode, GroupMode};
    use crate::orchestration::core_store::{
        DecisionClaimState, DecisionKey, DecisionRecord, DecisionStage, DecisionState,
    };
    use crate::orchestration::sandbox::EnforcementState;

    #[test]
    fn decision_owner_handle_tracks_group_owner_and_claimant() {
        let mut store = CoreStore::empty();
        for (id, handle) in [("owner", "planner-1"), ("claimant", "worker-1")] {
            store
                .insert_agent(AgentRow {
                    agent_uuid: id.into(),
                    handle: handle.into(),
                    display_name: id.into(),
                    revision: 0,
                    state: AgentState::Created,
                    parent_agent_uuid: None,
                    worktree_uuid: None,
                    node_queue: vec![],
                    inbox: vec![],
                    worktree_retention_intent_key: None,
                    revocation_epoch: 0,
                    sandbox_state: EnforcementState::Disabled,
                    window_mode: AgentWindowMode::Headless,
                    terminal_address: None,
                })
                .unwrap();
        }
        store
            .insert_group(
                create_group(CreateGroupSpec {
                    group_uuid: "group".into(),
                    mode: GroupMode::Hierarchical,
                    owner_agent_uuid: "owner".into(),
                    initial_members: BTreeSet::new(),
                    acceptance_gate: None,
                    history_ref: None,
                })
                .unwrap(),
            )
            .unwrap();
        let mut decision = DecisionRecord {
            key: DecisionKey { owner_agent_uuid: "group".into(), seq: 1 },
            node_uuid: "node".into(),
            stage: DecisionStage::Initial,
            decision_owner: "group".into(),
            group_uuid: Some("group".into()),
            claim_state: DecisionClaimState::Unclaimed,
            options: vec![],
            state: DecisionState::Open,
            revision: 0,
            parent_decision_key: None,
        };
        assert_eq!(decision_owner_handle(&store, &decision).unwrap(), "planner-1");
        decision.decision_owner = "claimant".into();
        decision.claim_state = DecisionClaimState::Claimed { winner_agent_uuid: "claimant".into() };
        assert_eq!(decision_owner_handle(&store, &decision).unwrap(), "worker-1");
    }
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

pub(in crate::api) async fn decision_list(
    core: Ctx<'_>,
    p: DecisionListParams,
) -> Result<DecisionListResult, RpcError> {
    let st = core.lock();
    check_core_ready(&st)?;
    let owner = p.owner_agent_uuid.as_deref().map(|id| resolve_agent(&st.orchestration.core, id)).transpose()?;
    let decisions = st
        .orchestration
        .core
        .state()
        .decisions
        .values()
        .filter(|d| owner.as_deref().is_none_or(|o| d.decision_owner == o))
        .cloned()
        .collect();
    Ok(DecisionListResult { decisions })
}

pub(in crate::api) async fn decision_open(core: Ctx<'_>, p: DecisionOpenParams) -> Result<DecisionView, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let owner = resolve_agent(&st.orchestration.core, &p.owner_agent_uuid)?;
    let node = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let opts = p.options.into_iter().map(|o| DecisionOption { option_id: o.option_id, meaning: o.meaning }).collect();
    let decision = st.orchestration.core.open_decision(&owner, &node, p.group_uuid, opts)?;
    let view = decision_view(&st.orchestration.core, decision)?;
    st.orchestration.save_core_state()?;
    Ok(view)
}

pub(in crate::api) async fn decision_submit(
    core: Ctx<'_>,
    p: DecisionSubmitParams,
) -> Result<DecisionSubmitResult, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let actor = resolve_agent(&st.orchestration.core, &p.actor_agent_uuid)?;
    let key = resolve_decision_key(&p.decision_id, &actor);
    let node_uuid = st.orchestration.core.state().decisions.get(&key).map(|d| d.node_uuid.clone());
    let decision = st
        .orchestration
        .core
        .state()
        .decisions
        .get(&key)
        .ok_or_else(|| RpcError::new("not_found", format!("decision {key} not found"), "check decision_id"))?;
    let owner_handle = decision_owner_handle(&st.orchestration.core, decision)?;
    let outcome = st.orchestration.core.submit_decision(&key, &actor, &p.choice, &p.reason)?;
    if let DecisionOutcome::SuspendedNeedsAuthority { node_state: NodeState::Waiting, ref reason, .. } = outcome
        && let Some(node_uuid) = node_uuid
        && let Some(exec) = st.orchestration.runs.runs.values().find(|r| r.run_id == node_uuid).cloned()
        && exec.state == NodeState::Active
    {
        let mut next = exec;
        next.state = NodeState::Waiting;
        next.wait = Some(NodeWaitInfo {
            wait_reason: format!("needs_authority: {reason}"),
            wait_owner: actor.clone(),
            release_event: "signal_ready".into(),
            return_point: "decide".into(),
        });
        let _ = st.orchestration.runs.put(next);
    }
    st.orchestration.save_core_state()?;
    Ok(match outcome {
        DecisionOutcome::Committed { key, choice: _, reason } => DecisionSubmitResult {
            outcome: "committed".into(),
            owner_handle,
            decision_id: Some(key.storage_key()),
            short_id: Some(key.short_id()),
            node_state: None,
            invalid_choice: None,
            reason: Some(reason),
            routing_decision: None,
        },
        DecisionOutcome::RoutingRequired { parent_key, routing_decision } => DecisionSubmitResult {
            outcome: "routing_required".into(),
            owner_handle,
            decision_id: Some(parent_key.storage_key()),
            short_id: Some(routing_decision.key.short_id()),
            node_state: None,
            invalid_choice: None,
            reason: None,
            routing_decision: Some(routing_decision),
        },
        DecisionOutcome::SuspendedNeedsAuthority { key, node_state, invalid_choice, reason } => DecisionSubmitResult {
            outcome: "suspended_needs_authority".into(),
            owner_handle,
            decision_id: Some(key.storage_key()),
            short_id: Some(key.short_id()),
            node_state: Some(node_state),
            invalid_choice,
            reason: Some(reason),
            routing_decision: None,
        },
    })
}

pub(in crate::api) async fn decision_forward(
    core: Ctx<'_>,
    p: DecisionForwardParams,
) -> Result<DecisionView, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let actor = resolve_agent(&st.orchestration.core, &p.actor_agent_uuid)?;
    let target = resolve_agent(&st.orchestration.core, &p.target_agent_uuid)?;
    let key = resolve_decision_key(&p.decision_id, &actor);
    let decision = st.orchestration.core.forward_decision(&key, &actor, &target, &p.reason)?;
    let view = decision_view(&st.orchestration.core, decision)?;
    st.orchestration.save_core_state()?;
    Ok(view)
}

pub(in crate::api) async fn decision_post_group(
    core: Ctx<'_>,
    p: DecisionPostGroupParams,
) -> Result<DecisionView, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let actor = resolve_agent(&st.orchestration.core, &p.actor_agent_uuid)?;
    let key = resolve_decision_key(&p.decision_id, &actor);
    let decision = st.orchestration.core.post_decision_to_group(&key, &actor, &p.group_uuid, &p.reason)?;
    let view = decision_view(&st.orchestration.core, decision)?;
    st.orchestration.save_core_state()?;
    Ok(view)
}

pub(in crate::api) async fn decision_claim(core: Ctx<'_>, p: DecisionClaimParams) -> Result<DecisionView, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let claimant = resolve_agent(&st.orchestration.core, &p.claimant_agent_uuid)?;
    let decision = st.orchestration.core.claim_group_decision(&p.decision_id, &claimant, p.expected_revision)?;
    let view = decision_view(&st.orchestration.core, decision)?;
    st.orchestration.save_core_state()?;
    Ok(view)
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
