//! RPC handlers for the new `core-engine` surface (`agent.*`, `decision.*`,
//! and `group.*`) backed directly by `CoreStore` (`core-state.json`,
//! `format_version = 1`). Mutating methods verify `coordinator.token`.

use super::{Ctx, orch_dir};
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
use crate::orchestration::core_sm::AgentState;
use crate::orchestration::core_store::{AdmissionTx, CoreStore, DecisionOption, DecisionOutcome};
use crate::orchestration::identity;
use crate::rpc::RpcError;
use std::collections::BTreeSet;
use std::path::Path;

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

pub(super) fn agent_children_at(dir: &Path, p: AgentChildrenParams) -> Result<AgentChildrenResult, RpcError> {
    let store = CoreStore::load(dir)?;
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

pub(super) fn agent_parent_at(dir: &Path, p: AgentParentParams) -> Result<AgentParentResult, RpcError> {
    let store = CoreStore::load(dir)?;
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

pub(in crate::api) async fn agent_children(
    core: Ctx<'_>,
    p: AgentChildrenParams,
) -> Result<AgentChildrenResult, RpcError> {
    agent_children_at(&orch_dir(core), p)
}

pub(in crate::api) async fn agent_parent(core: Ctx<'_>, p: AgentParentParams) -> Result<AgentParentResult, RpcError> {
    agent_parent_at(&orch_dir(core), p)
}

pub(in crate::api) async fn decision_list(
    core: Ctx<'_>,
    p: DecisionListParams,
) -> Result<DecisionListResult, RpcError> {
    let store = CoreStore::load(&orch_dir(core))?;
    let decisions = store
        .state()
        .decisions
        .values()
        .filter(|d| p.owner_agent_uuid.as_deref().is_none_or(|o| d.decision_owner == o))
        .cloned()
        .collect();
    Ok(DecisionListResult { decisions })
}

pub(in crate::api) async fn decision_open(core: Ctx<'_>, p: DecisionOpenParams) -> Result<DecisionView, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let dir = orch_dir(core);
    let mut store = CoreStore::load(&dir)?;
    let opts = p.options.into_iter().map(|o| DecisionOption { option_id: o.option_id, meaning: o.meaning }).collect();
    let decision = store.open_decision(&p.owner_agent_uuid, &p.node_uuid, p.group_uuid, opts)?;
    store.save(&dir)?;
    let short_id = decision.key.short_id();
    Ok(DecisionView { decision, short_id })
}

pub(in crate::api) async fn decision_submit(
    core: Ctx<'_>,
    p: DecisionSubmitParams,
) -> Result<DecisionSubmitResult, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let dir = orch_dir(core);
    let mut store = CoreStore::load(&dir)?;
    let key = resolve_decision_key(&p.decision_id, &p.actor_agent_uuid);
    let outcome = store.submit_decision(&key, &p.actor_agent_uuid, &p.choice, &p.reason)?;
    store.save(&dir)?;
    Ok(match outcome {
        DecisionOutcome::Committed { key, choice: _, reason } => DecisionSubmitResult {
            outcome: "committed".into(),
            decision_id: Some(key.storage_key()),
            short_id: Some(key.short_id()),
            node_state: None,
            invalid_choice: None,
            reason: Some(reason),
            routing_decision: None,
        },
        DecisionOutcome::RoutingRequired { parent_key, routing_decision } => DecisionSubmitResult {
            outcome: "routing_required".into(),
            decision_id: Some(parent_key.storage_key()),
            short_id: Some(routing_decision.key.short_id()),
            node_state: None,
            invalid_choice: None,
            reason: None,
            routing_decision: Some(routing_decision),
        },
        DecisionOutcome::SuspendedNeedsAuthority { key, node_state, invalid_choice, reason } => DecisionSubmitResult {
            outcome: "suspended_needs_authority".into(),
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
    let dir = orch_dir(core);
    let mut store = CoreStore::load(&dir)?;
    let key = resolve_decision_key(&p.decision_id, &p.actor_agent_uuid);
    let decision = store.forward_decision(&key, &p.actor_agent_uuid, &p.target_agent_uuid, &p.reason)?;
    store.save(&dir)?;
    let short_id = decision.key.short_id();
    Ok(DecisionView { decision, short_id })
}

pub(in crate::api) async fn decision_post_group(
    core: Ctx<'_>,
    p: DecisionPostGroupParams,
) -> Result<DecisionView, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let dir = orch_dir(core);
    let mut store = CoreStore::load(&dir)?;
    let key = resolve_decision_key(&p.decision_id, &p.actor_agent_uuid);
    let decision = store.post_decision_to_group(&key, &p.actor_agent_uuid, &p.group_uuid, &p.reason)?;
    store.save(&dir)?;
    let short_id = decision.key.short_id();
    Ok(DecisionView { decision, short_id })
}

pub(in crate::api) async fn decision_claim(core: Ctx<'_>, p: DecisionClaimParams) -> Result<DecisionView, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let dir = orch_dir(core);
    let mut store = CoreStore::load(&dir)?;
    let decision = store.claim_group_decision(&p.decision_id, &p.claimant_agent_uuid, p.expected_revision)?;
    store.save(&dir)?;
    let short_id = decision.key.short_id();
    Ok(DecisionView { decision, short_id })
}

pub(in crate::api) async fn group_create(core: Ctx<'_>, p: GroupCreateParams) -> Result<GroupView, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let dir = orch_dir(core);
    let mut store = CoreStore::load(&dir)?;
    let initial_members: BTreeSet<String> = p.initial_members.into_iter().collect();
    let group = create_group(CreateGroupSpec {
        group_uuid: p.group_uuid,
        mode: p.mode,
        owner_agent_uuid: p.owner_agent_uuid,
        initial_members,
        acceptance_gate: p.acceptance_gate,
        history_ref: p.history_ref,
    })?;
    store.insert_group(group.clone())?;
    store.save(&dir)?;
    Ok(GroupView { group })
}

pub(in crate::api) async fn group_claim(core: Ctx<'_>, p: GroupClaimParams) -> Result<GroupClaimResult, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let dir = orch_dir(core);
    let mut store = CoreStore::load(&dir)?;
    let group =
        store.state().groups.get(&p.group_uuid).ok_or_else(|| {
            RpcError::new("not_found", format!("group {} not found", p.group_uuid), "check group_uuid")
        })?;
    let node = store
        .state()
        .nodes
        .get(&p.node_uuid)
        .ok_or_else(|| RpcError::new("not_found", format!("node {} not found", p.node_uuid), "check node_uuid"))?;
    validate_claim_board_claim(group, node, &p.claimant_agent_uuid)?;
    check_claim_board_affinity(&ClaimAffinityInput {
        has_dependency_link: p.has_dependency_link,
        shared_module_or_file_affinity: p.shared_module_or_file_affinity,
        permission_matches: p.permission_matches,
    })?;
    let receipt = store.tx_admission(AdmissionTx {
        node_uuid: p.node_uuid,
        expected_node_revision: p.expected_node_revision,
        agent_uuid: p.claimant_agent_uuid,
        expected_agent_revision: p.expected_agent_revision,
        admission_id: p.admission_id,
        worktree_uuid: p.worktree_uuid,
    })?;
    store.save(&dir)?;
    Ok(GroupClaimResult {
        node_revision: receipt.node_revision,
        agent_revision: receipt.agent_revision,
        expected_attempt: receipt.expected_attempt,
    })
}

pub(in crate::api) async fn group_wake(core: Ctx<'_>, p: GroupWakeParams) -> Result<GroupView, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let dir = orch_dir(core);
    let mut store = CoreStore::load(&dir)?;
    let mut group = store
        .state()
        .groups
        .get(&p.group_uuid)
        .ok_or_else(|| RpcError::new("not_found", format!("group {} not found", p.group_uuid), "check group_uuid"))?
        .clone();
    wake_group(&mut group, &p.actor_agent_uuid)?;
    store.update_group(group.clone())?;
    store.save(&dir)?;
    Ok(GroupView { group })
}
