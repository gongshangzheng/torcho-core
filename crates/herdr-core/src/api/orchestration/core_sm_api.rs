//! RPC handlers for the `core-engine` surface (`decision.*` and `group.*`)
//! backed directly by the daemon's single-writer `CoreStore`
//! (`core-state.json`, `format_version = 6`). Mutating methods verify
//! `coordinator.token`.

use super::Ctx;
use super::handles::{resolve_agent, resolve_node};
use crate::api::types::{
    DecisionAnswerParams, DecisionAnswerResult, DecisionClaimGroupParams, DecisionClaimGroupResult,
    DecisionEscalateParams, DecisionStartParams, DecisionStatusParams, DecisionStatusResult, DecisionTickItem,
    DecisionTickParams, DecisionTickResult, DecisionTreePutParams, DecisionTreePutResult, GroupClaimParams,
    GroupClaimResult, GroupCreateParams, GroupView, NodeAttentionResult, NodeBlockParams, NodeConfirmScopeParams,
    NodeConfirmScopeResult, NodePauseParams, NodeRecordReleaseParams, NodeRequirementsChangedParams, NodeResumeParams,
};
use crate::orchestration::authority::{Principal, WriteScope, write_scope};
use crate::orchestration::collab::{
    CreateGroupSpec, check_claim_board_affinity, claim_affinity_from_state, create_group, validate_claim_board_claim,
};
use crate::orchestration::core_store::{AdmissionTx, ConfirmationStatus};
use crate::orchestration::types::{ReleaseKind, ScopeConfirmation, WaitOwner};
use crate::rpc::RpcError;
use std::collections::BTreeSet;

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

fn check_core_ready(st: &crate::runtime::State) -> Result<(), RpcError> {
    if let Some(err) = st.orchestration.core_error() {
        return Err(err.clone());
    }
    Ok(())
}

fn node_attention_in(st: &crate::runtime::State, node_uuid: &str) -> Result<NodeAttentionResult, RpcError> {
    let node = st
        .orchestration
        .core
        .state()
        .nodes
        .get(node_uuid)
        .ok_or_else(|| RpcError::new("not_found", format!("node {node_uuid} not found"), "check node_uuid"))?;
    Ok(NodeAttentionResult {
        node_uuid: node.node_uuid.clone(),
        node_state: node.state,
        wait: node.wait.clone(),
        pause_records: st.orchestration.core.pause_records_for(&node.node_uuid),
        release_records: st.orchestration.core.release_records_for(&node.node_uuid),
        wake_payloads: st.orchestration.core.wake_payloads_for(&node.node_uuid),
    })
}

pub(in crate::api) async fn node_pause(core: Ctx<'_>, p: NodePauseParams) -> Result<NodeAttentionResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:node_pause")?;
    let owner = WaitOwner::parse(&p.wait_owner)?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let now = p.now_ms.unwrap_or_else(crate::runtime::now_ms);
    st.orchestration.core.apply_human_pause(&node_uuid, &owner, p.reason.as_deref().unwrap_or(""), now)?;
    st.orchestration.save_core_state()?;
    node_attention_in(&st, &node_uuid)
}

pub(in crate::api) async fn node_requirements_changed(
    core: Ctx<'_>,
    p: NodeRequirementsChangedParams,
) -> Result<NodeAttentionResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:node_requirements_changed")?;
    let owner = WaitOwner::parse(&p.wait_owner)?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let now = p.now_ms.unwrap_or_else(crate::runtime::now_ms);
    st.orchestration.core.apply_requirements_change(&node_uuid, &owner, p.detail.as_deref().unwrap_or(""), now)?;
    st.orchestration.save_core_state()?;
    node_attention_in(&st, &node_uuid)
}

pub(in crate::api) async fn node_block(core: Ctx<'_>, p: NodeBlockParams) -> Result<NodeAttentionResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:node_block")?;
    let owner = WaitOwner::parse(&p.wait_owner)?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let now = p.now_ms.unwrap_or_else(crate::runtime::now_ms);
    st.orchestration.core.apply_block(
        &node_uuid,
        p.wait_cause,
        &owner,
        &p.wait_detail,
        &p.return_point,
        p.wake,
        now,
    )?;
    st.orchestration.save_core_state()?;
    node_attention_in(&st, &node_uuid)
}

pub(in crate::api) async fn node_confirm_scope(
    core: Ctx<'_>,
    p: NodeConfirmScopeParams,
) -> Result<NodeConfirmScopeResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:node_confirm_scope")?;
    let confirmer = WaitOwner::parse(&p.confirmer)?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let now = p.now_ms.unwrap_or_else(crate::runtime::now_ms);
    let confirmation = ScopeConfirmation {
        token: p.token,
        node_uuid,
        scope_version: p.scope_version,
        confirmer,
        confirmed_ms: now,
        expires_at_ms: p.expires_at_ms.unwrap_or_else(|| now.saturating_add(3_600_000)),
        status: ConfirmationStatus::Active,
        expired_ms: None,
        consumed_ms: None,
    };
    st.orchestration.core.record_scope_confirmation(confirmation.clone())?;
    st.orchestration.save_core_state()?;
    Ok(NodeConfirmScopeResult { confirmation })
}

pub(in crate::api) async fn node_resume(core: Ctx<'_>, p: NodeResumeParams) -> Result<NodeAttentionResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:node_resume")?;
    let authority = super::load_authority_store(&super::orch_dir(core))?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let now = p.now_ms.unwrap_or_else(crate::runtime::now_ms);
    let resumed =
        st.orchestration.core.resume_paused_node(&node_uuid, p.confirmation_token.as_deref(), &authority, now);
    st.orchestration.save_core_state()?;
    resumed?;
    node_attention_in(&st, &node_uuid)
}

pub(in crate::api) async fn node_record_release(
    core: Ctx<'_>,
    p: NodeRecordReleaseParams,
) -> Result<NodeAttentionResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:node_record_release")?;
    let event = match p.event.as_str() {
        "info_supplied" => ReleaseKind::InfoSupplied,
        "signoff_granted" => ReleaseKind::SignoffGranted,
        "signoff_rejected" => ReleaseKind::SignoffRejected,
        "authority_consumed" => ReleaseKind::AuthorityConsumed,
        "scope_confirmed" => ReleaseKind::ScopeConfirmed,
        "resumed" => ReleaseKind::Resumed,
        other => {
            return Err(RpcError::invalid_params(format!(
                "unknown release event {other:?}; expected info_supplied, signoff_granted, signoff_rejected, or authority_consumed"
            )));
        }
    };
    if matches!(event, ReleaseKind::ScopeConfirmed | ReleaseKind::Resumed) {
        return Err(RpcError::invalid_params(
            "scope confirmations use node.confirm_scope and resumes are recorded when the node resumes",
        ));
    }
    let principal = WaitOwner::parse(&p.principal)?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let now = p.now_ms.unwrap_or_else(crate::runtime::now_ms);
    st.orchestration.core.record_release_event(&node_uuid, event, &principal, now)?;
    st.orchestration.save_core_state()?;
    node_attention_in(&st, &node_uuid)
}

pub(in crate::api) async fn decision_tree_put(
    core: Ctx<'_>,
    p: DecisionTreePutParams,
) -> Result<DecisionTreePutResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:decision_tree_put")?;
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
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:decision_start")?;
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
    let node = &st.orchestration.core.state().nodes[&node_uuid];
    let node_state = node.state;
    let needs_you_id = node.wait.as_ref().and_then(|w| w.needs_you_id.clone());
    Ok(DecisionAnswerResult {
        node_uuid,
        node_state,
        chosen_path: receipt.chosen_path,
        leaf_action: receipt.leaf_action,
        cursor: receipt.cursor,
        pending_hint: receipt.pending_hint,
        needs_you_id,
    })
}

pub(in crate::api) async fn decision_answer(
    core: Ctx<'_>,
    p: DecisionAnswerParams,
) -> Result<DecisionAnswerResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:decision_answer")?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let receipt =
        st.orchestration.core.answer_decision(&node_uuid, &p.slug, p.reason.as_deref(), crate::runtime::now_ms())?;
    st.orchestration.save_core_state()?;
    let node = &st.orchestration.core.state().nodes[&node_uuid];
    let node_state = node.state;
    let needs_you_id = node.wait.as_ref().and_then(|w| w.needs_you_id.clone());
    Ok(DecisionAnswerResult {
        node_uuid,
        node_state,
        chosen_path: receipt.chosen_path,
        leaf_action: receipt.leaf_action,
        cursor: receipt.cursor,
        pending_hint: receipt.pending_hint,
        needs_you_id,
    })
}

pub(in crate::api) async fn decision_claim_group(
    core: Ctx<'_>,
    p: DecisionClaimGroupParams,
) -> Result<DecisionClaimGroupResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:group_decision_claim")?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let claimant = resolve_agent(&st.reg, &st.orchestration.core, &p.claimant_agent_uuid)?;
    let receipt = st.orchestration.core.claim_group_decision(&node_uuid, &claimant, p.expected_node_revision)?;
    st.orchestration.save_core_state()?;
    Ok(DecisionClaimGroupResult {
        node_uuid,
        group_uuid: receipt.group_uuid,
        winner_agent_uuid: receipt.winner_agent_uuid,
        node_revision: receipt.node_revision,
        needs_you_id: receipt.needs_you_id,
    })
}

pub(in crate::api) async fn decision_escalate(
    core: Ctx<'_>,
    p: DecisionEscalateParams,
) -> Result<DecisionStatusResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:decision_escalate")?;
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
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:decision_tick")?;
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
    let node = &st.orchestration.core.state().nodes[&node_uuid];
    let node_state = node.state;
    let needs_you_id = node.wait.as_ref().and_then(|w| w.needs_you_id.clone());
    Ok(DecisionStatusResult {
        node_uuid,
        node_state,
        cursor: status.cursor,
        pending_hint: status.pending_hint,
        needs_you_id,
    })
}

pub(in crate::api) async fn decision_status(
    core: Ctx<'_>,
    p: DecisionStatusParams,
) -> Result<DecisionStatusResult, RpcError> {
    super::gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        crate::orchestration::roles::Operation::RunRead,
    )?;
    let st = core.lock();
    check_core_ready(&st)?;
    decision_status_in(&st, &p.node_uuid)
}

pub(in crate::api) async fn group_create(core: Ctx<'_>, p: GroupCreateParams) -> Result<GroupView, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:group_create")?;
    let group = {
        let mut st = core.lock();
        check_core_ready(&st)?;
        st.orchestration.sync_group_boards();
        let owner = resolve_agent(&st.reg, &st.orchestration.core, &p.owner_agent_uuid)?;
        let initial_members: BTreeSet<String> = p
            .initial_members
            .iter()
            .map(|id| resolve_agent(&st.reg, &st.orchestration.core, id))
            .collect::<Result<_, _>>()?;
        if let Some(existing) = st.orchestration.core.state().groups.get(&p.group_uuid).cloned() {
            let board_id = existing.board_id.clone().ok_or_else(|| {
                RpcError::new(
                    crate::orchestration::swarm::KIND_UNRESOLVED,
                    format!("group {} exists without a persisted board_id", p.group_uuid),
                    "legacy groups without a board link are not guessed; create a new group",
                )
            })?;
            board_id.validate()?;
            let mut requested_members = initial_members;
            requested_members.insert(owner.clone());
            let same_request = existing.mode == p.mode
                && existing.owner_agent_uuid == owner
                && existing.acceptance_gate == p.acceptance_gate
                && existing.history_ref == p.history_ref
                && existing.member_agent_uuids == requested_members;
            if !same_request {
                return Err(RpcError::new(
                    crate::orchestration::swarm::KIND_INVALID_TRANSITION,
                    format!("group {} already exists with different parameters", p.group_uuid),
                    "use a fresh group_uuid or retry the exact same group.create request",
                ));
            }
            if st
                .orchestration
                .core
                .state()
                .groups
                .values()
                .any(|other| other.group_uuid != p.group_uuid && other.board_id.as_ref() == Some(&board_id))
            {
                return Err(RpcError::new(
                    crate::orchestration::swarm::KIND_INVALID_BINDING,
                    format!("board {board_id} is claimed by another group"),
                    "each Group and Board form one immutable correspondence",
                ));
            }
            if st
                .orchestration
                .swarm
                .boards_naming_group(&p.group_uuid)
                .iter()
                .any(|naming| naming != &board_id)
            {
                return Err(RpcError::new(
                    crate::orchestration::swarm::KIND_INVALID_BINDING,
                    format!("group {} has more than one subordinate board", p.group_uuid),
                    "one Group has exactly one subordinate Board",
                ));
            }
            let existing_owner =
                st.orchestration.swarm.raw_board(&board_id)?.map(|board| board.group_uuid.clone());
            match existing_owner {
                Some(owner) if owner.as_deref() == Some(p.group_uuid.as_str()) => {}
                Some(_) => {
                    return Err(RpcError::new(
                        crate::orchestration::swarm::KIND_INVALID_BINDING,
                        format!("board {board_id} belongs to another group"),
                        "Group to Board correspondence is immutable",
                    ));
                }
                None => {
                    st.orchestration.swarm.create_group(
                        &p.group_uuid,
                        &board_id,
                        &existing.owner_agent_uuid,
                        &p.group_uuid,
                        None,
                        crate::runtime::now_ms(),
                    )?;
                }
            }
            st.orchestration.swarm.bind_group_board(&p.group_uuid, &board_id)?;
            existing
        } else {
            let board_id = match st.orchestration.swarm.boards_naming_group(&p.group_uuid).as_slice() {
                [] => (0..8)
                    .map(|_| crate::platform::random_hex())
                    .filter_map(|raw| crate::orchestration::swarm::BoardId::parse(&raw).ok())
                    .find(|candidate| {
                        !st.orchestration.swarm.board_key_taken(candidate)
                            && !st
                                .orchestration
                                .core
                                .state()
                                .groups
                                .values()
                                .any(|group| group.board_id.as_ref() == Some(candidate))
                    })
                    .ok_or_else(|| {
                        RpcError::new(
                            "unavailable",
                            "could not allocate an unused board_id",
                            "retry group.create",
                        )
                    })?,
                [single] => {
                    let Some(raw) = st
                        .orchestration
                        .swarm
                        .raw_board(single)?
                        .map(|board| (board.group_uuid.clone(), board.owner_agent_uuid.clone()))
                    else {
                        return Err(RpcError::new(
                            crate::orchestration::swarm::KIND_UNRESOLVED,
                            format!("board {single} disappeared from the swarm table"),
                            "retry group.create",
                        ));
                    };
                    let recoverable = raw.0.as_deref() == Some(p.group_uuid.as_str())
                        && raw.1.as_deref() == Some(owner.as_str());
                    let claimed_elsewhere = st
                        .orchestration
                        .core
                        .state()
                        .groups
                        .values()
                        .any(|other| other.board_id.as_ref() == Some(single));
                    if !recoverable || claimed_elsewhere {
                        return Err(RpcError::new(
                            crate::orchestration::swarm::KIND_INVALID_BINDING,
                            format!("board {single} conflicts with group {}", p.group_uuid),
                            "a Board cannot be adopted or rebound by another Group",
                        ));
                    }
                    single.clone()
                }
                _ => {
                    return Err(RpcError::new(
                        crate::orchestration::swarm::KIND_INVALID_BINDING,
                        format!("multiple boards name group {}", p.group_uuid),
                        "one Group has exactly one subordinate Board",
                    ));
                }
            };
            let group = create_group(CreateGroupSpec {
                group_uuid: p.group_uuid.clone(),
                board_id: board_id.clone(),
                mode: p.mode,
                owner_agent_uuid: owner.clone(),
                initial_members,
                acceptance_gate: p.acceptance_gate,
                history_ref: p.history_ref,
            })?;
            if st.orchestration.swarm.raw_board(&board_id)?.is_none() {
                st.orchestration.swarm.create_group(
                    &p.group_uuid,
                    &board_id,
                    &owner,
                    &p.group_uuid,
                    None,
                    crate::runtime::now_ms(),
                )?;
            }
            st.orchestration.core.insert_group(group.clone())?;
            st.orchestration.sync_group_boards();
            group
        }
    };
    {
        let mut st = core.lock();
        st.orchestration.save_core_state()?;
        st.orchestration.save_swarm();
    }
    core.flush_saved().await?;
    Ok(GroupView { group })
}

pub(in crate::api) async fn group_claim(core: Ctx<'_>, p: GroupClaimParams) -> Result<GroupClaimResult, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:group_claim")?;
    let authority = super::load_authority_store(&super::orch_dir(core))?;
    let mut st = core.lock();
    check_core_ready(&st)?;
    let node_uuid = resolve_node(&st.orchestration.core, &p.node_uuid)?;
    let claimant = resolve_agent(&st.reg, &st.orchestration.core, &p.claimant_agent_uuid)?;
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
    let claimant_agent = st.orchestration.core.state().agents.get(&claimant).ok_or_else(|| {
        RpcError::new("not_found", format!("agent {claimant} not found"), "check claimant_agent_uuid")
    })?;
    let permission_matches = !matches!(
        write_scope(&authority.snapshot_for(&Principal::Agent(claimant.clone()), crate::runtime::now_ms())),
        WriteScope::Empty
    );
    check_claim_board_affinity(&claim_affinity_from_state(
        &st.orchestration.core.state().nodes,
        &st.orchestration.core.state().edges,
        claimant_agent,
        &node_uuid,
        permission_matches,
    ))?;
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
