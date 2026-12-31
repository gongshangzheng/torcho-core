//! Pure `Group` mode invariants (`hierarchical`, `claim_board`, `best_of_n`),
//! owner-only `Wake` enforcement, non-sender `DeliverMessage` planning with
//! `joined_seq` watermarks, compact default query/report projections, and the
//! single-line (`<= 120` chars) contextual CLI selection prompt formatter.

use crate::orchestration::core_sm::{
    AgentRow, AgentState, CollaborationSignals, GroupMode, GroupRow, GroupState, KIND_ACCEPTANCE_REQUIRED,
    KIND_INVALID_TRANSITION, KIND_RESERVATION_CONFLICT, NodeRow, NodeState, RuntimeEdge, RuntimeEdgeKind,
    SelectionRecommendation, evaluate_collaboration_selection, validate_group_creation,
};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_SELECTION_HINT_CHARS: usize = 120;
pub const MAX_COMPACT_SUMMARY_CHARS: usize = 120;
pub const KIND_AFFINITY_MISMATCH: &str = "affinity_mismatch";
pub const ROLE_COLLAB_ENTRY_HINT: &str =
    "Use torcho decision answer for pending choice questions; collab hints appear only when thresholds trigger.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HintSurface {
    Report,
    Decide,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClaimAffinityInput {
    pub has_dependency_link: bool,
    pub shared_module_or_file_affinity: bool,
    pub permission_matches: bool,
}

pub fn check_claim_board_affinity(input: &ClaimAffinityInput) -> Result<(), RpcError> {
    if !input.permission_matches {
        return Err(RpcError::new(
            KIND_AFFINITY_MISMATCH,
            "claimant permissions do not cover the target Ready leaf",
            "pick a Ready leaf inside the claimant's granted scope",
        ));
    }
    if !input.has_dependency_link && !input.shared_module_or_file_affinity {
        return Err(RpcError::new(
            KIND_AFFINITY_MISMATCH,
            "claim_board leaf lacks dependency link or module/file affinity with current task",
            "claim only a newlyReady dependent or high-affinity Ready leaf, never an unrelated idle task",
        ));
    }
    Ok(())
}

pub fn claim_affinity_from_state(
    nodes: &BTreeMap<String, NodeRow>,
    edges: &[RuntimeEdge],
    claimant: &AgentRow,
    target_node_uuid: &str,
    permission_matches: bool,
) -> ClaimAffinityInput {
    let queued: BTreeSet<&str> = claimant.node_queue.iter().map(|entry| entry.node_uuid.as_str()).collect();
    let dependencies: Vec<&str> = edges
        .iter()
        .filter(|edge| edge.kind == RuntimeEdgeKind::DependsOn && edge.from_node_uuid == target_node_uuid)
        .map(|edge| edge.to_node_uuid.as_str())
        .collect();
    let has_dependency_link = dependencies.iter().any(|dependency| {
        queued.contains(dependency)
            || nodes.get(*dependency).is_some_and(|node| {
                node.queue_reservation.as_ref().is_some_and(|reservation| reservation.agent_uuid == claimant.agent_uuid)
            })
    });
    let shared_module_or_file_affinity =
        nodes.get(target_node_uuid).is_some_and(|node| node.code_writers.contains(&claimant.agent_uuid))
            || dependencies.iter().any(|dependency| {
                nodes.get(*dependency).is_some_and(|node| node.code_writers.contains(&claimant.agent_uuid))
            });
    ClaimAffinityInput { has_dependency_link, shared_module_or_file_affinity, permission_matches }
}

/// Emits at most one line (`<= 120` chars) only on the allowed low-token surfaces.
/// When `in_group` is `false` on `Decide`, never mentions `Group`.
pub fn format_contextual_cli_hint(
    surface: HintSurface,
    in_group: bool,
    signals: &CollaborationSignals,
) -> Option<String> {
    if surface == HintSurface::Decide && !in_group {
        return None;
    }
    format_selection_hint(signals)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateGroupSpec {
    pub group_uuid: String,
    pub board_id: crate::orchestration::swarm::BoardId,
    pub mode: GroupMode,
    pub owner_agent_uuid: String,
    pub initial_members: BTreeSet<String>,
    pub acceptance_gate: Option<String>,
    pub history_ref: Option<String>,
}

pub fn create_group(spec: CreateGroupSpec) -> Result<GroupRow, RpcError> {
    validate_group_creation(spec.mode, &spec.owner_agent_uuid, spec.acceptance_gate.as_deref())?;
    let mut member_agent_uuids = spec.initial_members;
    member_agent_uuids.insert(spec.owner_agent_uuid.clone());
    let joined_seq: BTreeMap<String, u64> = member_agent_uuids.iter().map(|id| (id.clone(), 0)).collect();
    Ok(GroupRow {
        group_uuid: spec.group_uuid,
        board_id: Some(spec.board_id),
        revision: 0,
        state: GroupState::Active,
        mode: spec.mode,
        owner_agent_uuid: spec.owner_agent_uuid,
        member_agent_uuids,
        joined_seq,
        acceptance_gate: spec.acceptance_gate,
        history_ref: spec.history_ref,
    })
}

pub fn join_member(group: &mut GroupRow, agent_uuid: &str, current_seq: u64) -> Result<(), RpcError> {
    group.member_agent_uuids.insert(agent_uuid.to_string());
    group.joined_seq.entry(agent_uuid.to_string()).or_insert(current_seq);
    group.revision = group.revision.saturating_add(1);
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupMessage {
    pub message_id: String,
    pub sender_agent_uuid: String,
    pub seq: u64,
    pub pointer: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct PlannedDelivery {
    pub idempotency_key: String,
    pub group_uuid: String,
    pub message_id: String,
    pub recipient_agent_uuid: String,
    pub history_ref: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupMessagePlan {
    pub history_entry: String,
    pub deliveries: Vec<PlannedDelivery>,
}

/// Plans post-commit `DeliverMessage` intents for the Active group.
pub fn plan_group_message(group: &GroupRow, msg: &GroupMessage) -> Result<GroupMessagePlan, RpcError> {
    let history_entry = format!("{}:{}:{}", group.group_uuid, msg.seq, msg.pointer);
    let deliveries = group
        .member_agent_uuids
        .iter()
        .filter(|member| member.as_str() != msg.sender_agent_uuid)
        .filter(|member| msg.seq > group.joined_seq.get(*member).copied().unwrap_or(0))
        .map(|member| PlannedDelivery {
            idempotency_key: format!("deliver:{}:{}:{member}", group.group_uuid, msg.message_id),
            group_uuid: group.group_uuid.clone(),
            message_id: msg.message_id.clone(),
            recipient_agent_uuid: member.clone(),
            history_ref: history_entry.clone(),
        })
        .collect();
    Ok(GroupMessagePlan { history_entry, deliveries })
}

pub fn validate_claim_board_claim(group: &GroupRow, node: &NodeRow, claimant_agent_uuid: &str) -> Result<(), RpcError> {
    if group.mode != GroupMode::ClaimBoard {
        return Err(RpcError::new(
            KIND_INVALID_TRANSITION,
            format!("group {} uses mode {:?}, not claim_board", group.group_uuid, group.mode),
            "use a claim_board Group for atomic leaf claiming",
        ));
    }
    if group.state != GroupState::Active {
        return Err(RpcError::new(
            KIND_INVALID_TRANSITION,
            format!("claim_board group {} is {:?}, not Active", group.group_uuid, group.state),
            "ensure the owner wakes or activates the Group before claiming",
        ));
    }
    if group.acceptance_gate.as_deref().is_none_or(|g| g.trim().is_empty()) {
        return Err(RpcError::new(
            KIND_ACCEPTANCE_REQUIRED,
            format!("claim_board group {} lacks an objective acceptance_gate", group.group_uuid),
            "bind a test, check command, or independent Verifier acceptance gate",
        ));
    }
    if !group.member_agent_uuids.contains(claimant_agent_uuid) {
        return Err(RpcError::new(
            KIND_INVALID_TRANSITION,
            format!("agent {claimant_agent_uuid} is not a member of group {}", group.group_uuid),
            "join the Group before claiming a leaf Node",
        ));
    }
    if node.state != NodeState::Ready {
        return Err(RpcError::new(
            KIND_INVALID_TRANSITION,
            format!("node {} is {:?}, only Ready nodes can be claimed", node.node_uuid, node.state),
            "wait until dependencies are satisfied before claiming",
        ));
    }
    if node.queue_reservation.is_some() {
        return Err(RpcError::new(
            KIND_RESERVATION_CONFLICT,
            format!("node {} is already reserved", node.node_uuid),
            "claim an unclaimed Ready leaf instead",
        ));
    }
    Ok(())
}

pub fn validate_best_of_n_launch(group: &GroupRow, candidate_worktrees: &[String]) -> Result<(), RpcError> {
    if group.mode != GroupMode::BestOfN {
        return Err(RpcError::new(
            KIND_INVALID_TRANSITION,
            format!("group {} uses mode {:?}, not best_of_n", group.group_uuid, group.mode),
            "use a best_of_n Group for parallel exploratory candidates",
        ));
    }
    if group.state != GroupState::Active {
        return Err(RpcError::new(
            KIND_INVALID_TRANSITION,
            format!("best_of_n group {} is {:?}, not Active", group.group_uuid, group.state),
            "ensure the Group is Active before launching candidates",
        ));
    }
    if group.acceptance_gate.as_deref().is_none_or(|g| g.trim().is_empty()) {
        return Err(RpcError::new(
            KIND_ACCEPTANCE_REQUIRED,
            format!("best_of_n group {} lacks an objective acceptance_gate", group.group_uuid),
            "bind an objective check before launching parallel candidates",
        ));
    }
    let unique: BTreeSet<&str> = candidate_worktrees.iter().map(String::as_str).collect();
    if unique.len() < 2 || candidate_worktrees.len() != unique.len() {
        return Err(RpcError::new(
            KIND_INVALID_TRANSITION,
            "best_of_n requires at least 2 distinct isolated candidate worktrees",
            "assign a unique worktree UUID to each candidate",
        ));
    }
    Ok(())
}

fn single_line_truncated(text: &str, max_chars: usize) -> String {
    let cleaned: String = text.chars().map(|c| if c == '\n' || c == '\r' { ' ' } else { c }).collect();
    let trimmed = cleaned.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_string();
    }
    let keep = max_chars.saturating_sub(3);
    let mut out: String = trimmed.chars().take(keep).collect();
    out.push_str("...");
    out
}

/// Default low-token payload for child agent summaries without detailed rows.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct CompactAgentSummary {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handle: Option<String>,
    pub role: String,
    pub state: AgentState,
    pub summary: String,
}

pub fn project_compact_child(
    agent: &AgentRow,
    terminal_label: Option<&crate::terminals::TerminalLabel>,
    role: &str,
    one_line_summary: &str,
) -> CompactAgentSummary {
    let handle = terminal_label
        .filter(|label| {
            label.space == crate::terminals::CHILD_LABEL_SPACE
                && agent.terminal_address.as_deref() == Some(label.terminal_id.as_str())
                && label.owner.as_deref() == Some(agent.agent_uuid.as_str())
        })
        .map(|label| label.label.clone());
    CompactAgentSummary {
        id: agent.agent_uuid.clone(),
        handle,
        role: role.to_string(),
        state: agent.state,
        summary: single_line_truncated(one_line_summary, MAX_COMPACT_SUMMARY_CHARS),
    }
}

/// Default low-token report payload omitting raw logs and full diffs.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct CompactNodeReport {
    pub node_uuid: String,
    pub state: NodeState,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pointer: Option<String>,
}

pub fn project_compact_report(
    node_uuid: &str,
    state: NodeState,
    summary: &str,
    pointer: Option<&str>,
) -> CompactNodeReport {
    CompactNodeReport {
        node_uuid: node_uuid.to_string(),
        state,
        summary: single_line_truncated(summary, MAX_COMPACT_SUMMARY_CHARS),
        pointer: pointer.map(|p| single_line_truncated(p, MAX_COMPACT_SUMMARY_CHARS)),
    }
}

/// Returns at most one line (`<= 120` chars) suggesting a collaboration mode transition.
pub fn format_selection_hint(signals: &CollaborationSignals) -> Option<String> {
    let hint = match evaluate_collaboration_selection(signals) {
        SelectionRecommendation::SingleAgent => return None,
        SelectionRecommendation::SingleSubagent => {
            "Hint: shared contract with tight coupling; consider one delegate_child subagent."
        }
        SelectionRecommendation::Hierarchical => "Hint: shared cross-subagent contract; consider a hierarchical Group.",
        SelectionRecommendation::ClaimBoard => {
            "Hint: multiple ready leaves with acceptance gate; consider a claim_board Group."
        }
        SelectionRecommendation::BestOfN => {
            "Hint: uncertain approach with acceptance gate; consider a best_of_n Group."
        }
    };
    debug_assert!(!hint.contains('\n') && !hint.contains('\r'));
    debug_assert!(hint.chars().count() <= MAX_SELECTION_HINT_CHARS);
    Some(hint.to_string())
}

#[cfg(test)]
mod tests;
