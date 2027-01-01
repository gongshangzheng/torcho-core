//! Single-snapshot transactions for `DecisionTree` definitions and the
//! per-`Node` `DecisionCursor`: start, answer, explicit escalate, timeout tick,
//! and the read-only status projection.

use super::{CoreStateFile, CoreStore, KIND_RECOVERY_REQUIRED, not_found, revision_conflict};
use crate::orchestration::authority::Principal;
use crate::orchestration::core_sm::{
    GroupState, KIND_INVALID_TRANSITION, KIND_SELF_VERIFICATION_DENIED, NodeEvent, NodeRow, NodeState,
    NodeTransitionContext, NodeWaitInfo, ResumeState, apply_node_event, transition_handoff_release,
};
use crate::orchestration::decision_tree::{
    AdvanceOutcome, DecisionCursor, DecisionPathOutcome, DecisionTree, KIND_DECISION_CLAIM_CONFLICT, LeafAction,
    OPTION_NEEDS_AUTHORITY, RoutingAvailability, RoutingChoice,
};
use crate::orchestration::types::{ReleaseKind, ReleaseRecord, WaitOwner, WaitReason};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecisionStatus {
    pub cursor: Option<DecisionCursor>,
    pub pending_hint: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecisionAnswerReceipt {
    pub cursor: Option<DecisionCursor>,
    pub chosen_path: Vec<String>,
    pub leaf_action: Option<LeafAction>,
    pub pending_hint: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DecisionRoutingRecord {
    pub tree_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub winner_agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecisionGroupClaimReceipt {
    pub group_uuid: String,
    pub winner_agent_uuid: String,
    pub node_revision: u64,
    pub needs_you_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecisionEscalation {
    pub tree_id: String,
    pub question_id: String,
    pub chosen_path: Vec<String>,
    pub return_point: String,
    pub needs_you_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecisionTickOutcome {
    pub node_uuid: String,
    pub action: LeafAction,
    pub chosen_path: Vec<String>,
}

fn pending_reason(tree_id: &str, question_id: &str) -> String {
    format!("{tree_id}/{question_id}")
}

fn routing_reason(reason: Option<&str>) -> Option<String> {
    reason.map(str::trim).filter(|reason| !reason.is_empty()).map(str::to_string)
}

fn decision_return_point(tree_id: &str, chosen_path: &[String]) -> String {
    format!("decision_tree:{tree_id}:{}", chosen_path.join("/"))
}

fn decision_recovery(detail: String) -> RpcError {
    RpcError::new(
        KIND_RECOVERY_REQUIRED,
        format!("decision state invalid: {detail}"),
        "stop and inspect core-state.json; the decision cursor invariant was violated",
    )
}

fn invalid_decision_state(detail: String) -> RpcError {
    RpcError::new(
        KIND_INVALID_TRANSITION,
        detail,
        "start a decision cursor only on an Active node without an existing cursor",
    )
}

fn require_decision_pending_wait<'a>(
    node_uuid: &str,
    wait: Option<&'a mut NodeWaitInfo>,
) -> Result<&'a mut NodeWaitInfo, RpcError> {
    let wait = wait.ok_or_else(|| decision_recovery(format!("node {node_uuid} cursor node has no wait record")))?;
    if wait.wait_cause != WaitReason::DecisionPending {
        return Err(decision_recovery(format!(
            "node {node_uuid} cursor wait has cause {}, expected decision_pending",
            wait.wait_cause.as_str()
        )));
    }
    Ok(wait)
}

fn routing_availability_for_state(state: &CoreStateFile, node: &NodeRow) -> RoutingAvailability {
    let has_parent = match node.wait.as_ref().map(|wait| &wait.wait_owner) {
        Some(WaitOwner::Agent(agent_uuid)) => state
            .agents
            .get(agent_uuid)
            .and_then(|agent| agent.parent_agent_uuid.as_deref())
            .is_some_and(|parent| state.agents.contains_key(parent)),
        _ => false,
    };
    RoutingAvailability { has_parent, has_group: active_group_for_owner(state, node).is_some() }
}

/// Routing carries no explicit Group target, so `post_group` is offered only when the owner's Active membership is unambiguous.
fn active_group_for_owner(state: &CoreStateFile, node: &NodeRow) -> Option<String> {
    let WaitOwner::Agent(owner) = node.wait.as_ref().map(|wait| &wait.wait_owner)? else {
        return None;
    };
    let mut groups = state.groups.values().filter(|group| {
        group.state == GroupState::Active
            && (group.owner_agent_uuid == *owner || group.member_agent_uuids.contains(owner))
    });
    let group_uuid = groups.next()?.group_uuid.clone();
    groups.next().is_none().then_some(group_uuid)
}

pub(crate) fn pending_hint_for_state(
    state: &CoreStateFile,
    node: &NodeRow,
    tree: &DecisionTree,
    cursor: &DecisionCursor,
) -> String {
    if cursor.in_routing_stage() {
        tree.routing_hint(cursor, routing_availability_for_state(state, node))
    } else {
        tree.pending_hint(cursor)
    }
}

impl CoreStore {
    pub fn allocate_decision_seq(&mut self, owner_key: &str) -> u64 {
        self.next_handle_seq(&crate::orchestration::handles::decision_category(owner_key))
    }

    pub fn decision_handle_for(&self, node_uuid: &str) -> Option<String> {
        self.state
            .decision_routing
            .get(node_uuid)
            .and_then(|record| record.owner_seq)
            .map(crate::orchestration::handles::decision_handle)
    }

    pub fn decision_qualified_handle_for(&self, node_uuid: &str) -> Option<String> {
        let record = self.state.decision_routing.get(node_uuid)?;
        let owner_key = record.owner_key.as_deref()?;
        let seq = record.owner_seq?;
        let short_owner = owner_key
            .strip_prefix("agent:")
            .and_then(|agent_uuid| self.state.agents.get(agent_uuid))
            .filter(|agent| !agent.handle.trim().is_empty())
            .map(|agent| agent.handle.as_str())
            .unwrap_or(owner_key);
        Some(format!("{short_owner}/{}", crate::orchestration::handles::decision_handle(seq)))
    }

    pub fn node_uuid_by_decision_handle(&self, owner_key: &str, raw: &str) -> Result<Option<String>, RpcError> {
        let seq = crate::orchestration::handles::parse_decision_handle(raw)?;
        Ok(self
            .state
            .decision_routing
            .iter()
            .find(|(_, record)| record.owner_key.as_deref() == Some(owner_key) && record.owner_seq == Some(seq))
            .map(|(node_uuid, _)| node_uuid.clone()))
    }

    pub fn put_decision_tree(&mut self, tree: DecisionTree) -> Result<(), RpcError> {
        tree.validate()?;
        self.state.decision_trees.insert(tree.tree_id.clone(), tree);
        Ok(())
    }

    /// Starts a cursor on an Active node and suspends it to
    /// `Waiting(decision_pending)` under `wait_owner`.
    pub fn start_decision(
        &mut self,
        node_uuid: &str,
        tree_id: &str,
        wait_owner: &Principal,
        now_ms: u64,
        ttl_ms: u64,
    ) -> Result<DecisionCursor, RpcError> {
        let receipt = self.start_decision_with_path(node_uuid, tree_id, wait_owner, None, now_ms, ttl_ms)?;
        Ok(receipt.cursor.expect("a start without a decision path always suspends pending"))
    }

    /// Validates an optional explicit `question_id=option_slug,...` path from
    /// the root. A complete path executes its leaf action immediately; any
    /// missing or invalid step suspends at the first unresolved question.
    pub fn start_decision_with_path(
        &mut self,
        node_uuid: &str,
        tree_id: &str,
        wait_owner: &Principal,
        decision_path: Option<&str>,
        now_ms: u64,
        ttl_ms: u64,
    ) -> Result<DecisionAnswerReceipt, RpcError> {
        wait_owner.validate()?;
        let tree = self.state.decision_trees.get(tree_id).cloned().ok_or_else(|| not_found("decision tree", tree_id))?;
        let mut node = self.state.nodes.get(node_uuid).cloned().ok_or_else(|| not_found("node", node_uuid))?;
        if node.decision_cursor.is_some() {
            return Err(invalid_decision_state(format!("node {node_uuid} already holds a decision cursor")));
        }
        if node.state != NodeState::Active {
            return Err(invalid_decision_state(format!(
                "node {node_uuid} must be Active to start a decision cursor, found {}",
                node.state.name()
            )));
        }
        let outcome = tree.follow_decision_path(now_ms, ttl_ms, decision_path);
        self.state.decision_routing.remove(node_uuid);
        let cursor = match &outcome {
            DecisionPathOutcome::Pending { cursor } | DecisionPathOutcome::Leaf { cursor, .. } => cursor.clone(),
        };
        let needs_you_id = self.allocate_needs_you_id();
        let wait = NodeWaitInfo {
            wait_cause: WaitReason::DecisionPending,
            wait_detail: pending_reason(&cursor.tree_id, &cursor.current_question_id),
            wait_owner: WaitOwner::from_principal(wait_owner),
            release_event: "signal_ready".to_string(),
            return_point: "decision_tree".to_string(),
            resume_state: ResumeState::Active,
            needs_you_id: Some(needs_you_id),
        };
        apply_node_event(
            &mut node,
            NodeEvent::Block,
            &NodeTransitionContext { wait_info: Some(wait), ..Default::default() },
        )?;
        let receipt = match outcome {
            DecisionPathOutcome::Pending { cursor } => {
                node.revision = node.revision.saturating_add(cursor.chosen_path.len() as u64);
                let chosen_path = cursor.chosen_path.clone();
                let pending_hint = Some(tree.pending_hint(&cursor));
                node.decision_cursor = Some(cursor.clone());
                if let Some(wait) = node.wait.as_ref() {
                    let owner_key = wait.wait_owner.as_wire();
                    let owner_seq = self.allocate_decision_seq(&owner_key);
                    self.state.decision_routing.insert(
                        node.node_uuid.clone(),
                        DecisionRoutingRecord {
                            tree_id: cursor.tree_id.clone(),
                            owner_key: Some(owner_key),
                            owner_seq: Some(owner_seq),
                            group_uuid: None,
                            winner_agent_uuid: None,
                            reason: None,
                        },
                    );
                    self.record_wake(&node, wait, None, now_ms)?;
                }
                DecisionAnswerReceipt { cursor: Some(cursor), chosen_path, leaf_action: None, pending_hint }
            }
            DecisionPathOutcome::Leaf { cursor, action } => {
                node.revision = node.revision.saturating_add(cursor.chosen_path.len().saturating_sub(1) as u64);
                node.decision_cursor = Some(cursor.clone());
                self.apply_decision_exit(&mut node, &cursor, action, "escalate", now_ms)?;
                DecisionAnswerReceipt {
                    cursor: None,
                    chosen_path: cursor.chosen_path,
                    leaf_action: Some(action),
                    pending_hint: None,
                }
            }
        };
        self.state.nodes.insert(node.node_uuid.clone(), node);
        Ok(receipt)
    }

    pub fn answer_decision(
        &mut self,
        node_uuid: &str,
        slug: &str,
        reason: Option<&str>,
        now_ms: u64,
    ) -> Result<DecisionAnswerReceipt, RpcError> {
        let mut node = self.state.nodes.get(node_uuid).cloned().ok_or_else(|| not_found("node", node_uuid))?;
        let mut cursor = node.decision_cursor.clone().ok_or_else(|| not_found("decision cursor", node_uuid))?;
        if self
            .state
            .decision_routing
            .get(node_uuid)
            .is_some_and(|record| record.group_uuid.is_some() && record.winner_agent_uuid.is_none())
        {
            return Err(RpcError::new(
                KIND_DECISION_CLAIM_CONFLICT,
                format!("Group decision for node {node_uuid} must be claimed before it can be answered"),
                "claim the decision with the current revision; only the first claimant may answer it",
            ));
        }
        let tree = self
            .state
            .decision_trees
            .get(&cursor.tree_id)
            .cloned()
            .ok_or_else(|| decision_recovery(format!("node {node_uuid} cursor references unknown tree {:?}", cursor.tree_id)))?;
        if cursor.in_routing_stage() {
            return self.answer_routing(&mut node, &tree, &mut cursor, slug, reason, now_ms);
        }
        match tree.advance(&mut cursor, slug, now_ms)? {
            AdvanceOutcome::Routing => {
                require_decision_pending_wait(node_uuid, node.wait.as_mut())?;
                node.decision_cursor = Some(cursor.clone());
                node.revision = node.revision.saturating_add(1);
                let pending_hint = pending_hint_for_state(&self.state, &node, &tree, &cursor);
                if let Some(wait) = node.wait.as_ref() {
                    self.record_wake(&node, wait, None, now_ms)?;
                }
                let chosen_path = cursor.chosen_path.clone();
                self.state.nodes.insert(node.node_uuid.clone(), node);
                Ok(DecisionAnswerReceipt {
                    cursor: Some(cursor),
                    chosen_path,
                    leaf_action: None,
                    pending_hint: Some(pending_hint),
                })
            }
            AdvanceOutcome::Question => {
                let wait = require_decision_pending_wait(node_uuid, node.wait.as_mut())?;
                wait.wait_detail = pending_reason(&cursor.tree_id, &cursor.current_question_id);
                node.decision_cursor = Some(cursor.clone());
                node.revision = node.revision.saturating_add(1);
                if let Some(wait) = node.wait.as_ref() {
                    self.record_wake(&node, wait, None, now_ms)?;
                }
                let pending_hint = pending_hint_for_state(&self.state, &node, &tree, &cursor);
                let chosen_path = cursor.chosen_path.clone();
                self.state.nodes.insert(node.node_uuid.clone(), node);
                Ok(DecisionAnswerReceipt { cursor: Some(cursor), chosen_path, leaf_action: None, pending_hint: Some(pending_hint) })
            }
            AdvanceOutcome::Leaf(action) => {
                let detail = reason.map(str::trim).filter(|reason| !reason.is_empty()).unwrap_or("escalate");
                self.apply_decision_exit(&mut node, &cursor, action, detail, now_ms)?;
                self.state.nodes.insert(node.node_uuid.clone(), node);
                Ok(DecisionAnswerReceipt {
                    cursor: None,
                    chosen_path: cursor.chosen_path,
                    leaf_action: Some(action),
                    pending_hint: None,
                })
            }
        }
    }

    fn answer_routing(
        &mut self,
        node: &mut NodeRow,
        tree: &DecisionTree,
        cursor: &mut DecisionCursor,
        slug: &str,
        reason: Option<&str>,
        now_ms: u64,
    ) -> Result<DecisionAnswerReceipt, RpcError> {
        let choice = tree.choose_routing(cursor, routing_availability_for_state(&self.state, node), slug, now_ms)?;
        require_decision_pending_wait(&node.node_uuid, node.wait.as_mut())?;
        match choice {
            RoutingChoice::ForwardParent => {
                let owner = match node.wait.as_ref().map(|wait| &wait.wait_owner) {
                    Some(WaitOwner::Agent(agent_uuid)) => agent_uuid.clone(),
                    _ => {
                        return Err(decision_recovery(format!(
                            "node {} routing cursor has no agent wait_owner",
                            node.node_uuid
                        )));
                    }
                };
                let parent = self
                    .state
                    .agents
                    .get(&owner)
                    .and_then(|agent| agent.parent_agent_uuid.clone())
                    .filter(|parent| self.state.agents.contains_key(parent))
                    .ok_or_else(|| {
                        decision_recovery(format!(
                            "node {} cannot forward to a missing parent of agent {owner}",
                            node.node_uuid
                        ))
                    })?;
                let next_cursor = DecisionCursor {
                    tree_id: cursor.tree_id.clone(),
                    current_question_id: tree.root_id.clone(),
                    chosen_path: Vec::new(),
                    expires_at: cursor.expires_at,
                };
                let parent_owner_key = format!("agent:{parent}");
                let parent_owner_seq = self.allocate_decision_seq(&parent_owner_key);
                let wait = require_decision_pending_wait(&node.node_uuid, node.wait.as_mut())?;
                wait.wait_owner = WaitOwner::Agent(parent);
                wait.wait_detail = pending_reason(&next_cursor.tree_id, &next_cursor.current_question_id);
                wait.needs_you_id = Some(self.allocate_needs_you_id());
                node.decision_cursor = Some(next_cursor.clone());
                node.revision = node.revision.saturating_add(1);
                if let Some(wait) = node.wait.as_ref() {
                    self.record_wake(node, wait, None, now_ms)?;
                }
                let pending_hint = tree.pending_hint(&next_cursor);
                let chosen_path = cursor.chosen_path.clone();
                self.state.decision_routing.insert(
                    node.node_uuid.clone(),
                    DecisionRoutingRecord {
                        tree_id: next_cursor.tree_id.clone(),
                        owner_key: Some(parent_owner_key),
                        owner_seq: Some(parent_owner_seq),
                        group_uuid: None,
                        winner_agent_uuid: None,
                        reason: routing_reason(reason),
                    },
                );
                self.state.nodes.insert(node.node_uuid.clone(), node.clone());
                Ok(DecisionAnswerReceipt {
                    cursor: Some(next_cursor),
                    chosen_path,
                    leaf_action: None,
                    pending_hint: Some(pending_hint),
                })
            }
            RoutingChoice::PostGroup => {
                let group_uuid = active_group_for_owner(&self.state, node).ok_or_else(|| {
                    decision_recovery(format!(
                        "node {} has no single Active Group for routing owner",
                        node.node_uuid
                    ))
                })?;
                let group = self
                    .state
                    .groups
                    .get(&group_uuid)
                    .cloned()
                    .ok_or_else(|| decision_recovery(format!("node {} routing lost group {group_uuid}", node.node_uuid)))?;
                if !self.state.agents.contains_key(&group.owner_agent_uuid) {
                    return Err(decision_recovery(format!(
                        "node {} routing group {group_uuid} references missing owner {}",
                        node.node_uuid, group.owner_agent_uuid
                    )));
                }
                let next_cursor = DecisionCursor {
                    tree_id: cursor.tree_id.clone(),
                    current_question_id: tree.root_id.clone(),
                    chosen_path: Vec::new(),
                    expires_at: cursor.expires_at,
                };
                let group_owner_key = format!("agent:{}", group.owner_agent_uuid);
                let group_owner_seq = self.allocate_decision_seq(&group_owner_key);
                let wait = require_decision_pending_wait(&node.node_uuid, node.wait.as_mut())?;
                wait.wait_owner = WaitOwner::Agent(group.owner_agent_uuid.clone());
                wait.wait_detail = pending_reason(&next_cursor.tree_id, &next_cursor.current_question_id);
                wait.needs_you_id = Some(self.allocate_needs_you_id());
                node.decision_cursor = Some(next_cursor.clone());
                node.revision = node.revision.saturating_add(1);
                if let Some(wait) = node.wait.as_ref() {
                    self.record_wake(node, wait, None, now_ms)?;
                }
                let pending_hint = tree.pending_hint(&next_cursor);
                let chosen_path = cursor.chosen_path.clone();
                self.state.decision_routing.insert(
                    node.node_uuid.clone(),
                    DecisionRoutingRecord {
                        tree_id: next_cursor.tree_id.clone(),
                        owner_key: Some(group_owner_key),
                        owner_seq: Some(group_owner_seq),
                        group_uuid: Some(group_uuid.clone()),
                        winner_agent_uuid: None,
                        reason: routing_reason(reason),
                    },
                );
                self.state.nodes.insert(node.node_uuid.clone(), node.clone());
                Ok(DecisionAnswerReceipt {
                    cursor: Some(next_cursor),
                    chosen_path,
                    leaf_action: None,
                    pending_hint: Some(pending_hint),
                })
            }
            RoutingChoice::NeedsAuthority => {
                let owner = self.needs_authority_owner(node)?;
                if let Some(wait) = node.wait.as_mut() {
                    wait.wait_owner = owner;
                }
                let detail = reason.map(str::trim).filter(|reason| !reason.is_empty()).unwrap_or(OPTION_NEEDS_AUTHORITY);
                self.apply_decision_exit(node, cursor, LeafAction::Escalate, detail, now_ms)?;
                self.state.nodes.insert(node.node_uuid.clone(), node.clone());
                Ok(DecisionAnswerReceipt {
                    cursor: None,
                    chosen_path: cursor.chosen_path.clone(),
                    leaf_action: Some(LeafAction::Escalate),
                    pending_hint: None,
                })
            }
        }
    }

    pub fn claim_group_decision(
        &mut self,
        node_uuid: &str,
        claimant_agent_uuid: &str,
        expected_node_revision: u64,
    ) -> Result<DecisionGroupClaimReceipt, RpcError> {
        let mut node = self.state.nodes.get(node_uuid).cloned().ok_or_else(|| not_found("node", node_uuid))?;
        if node.revision != expected_node_revision {
            return Err(revision_conflict("node", node_uuid, expected_node_revision, node.revision));
        }
        let record = self
            .state
            .decision_routing
            .get(node_uuid)
            .cloned()
            .ok_or_else(|| decision_recovery(format!("node {node_uuid} has no posted Group decision")))?;
        let group_uuid = record.group_uuid.clone().ok_or_else(|| {
            decision_recovery(format!("node {node_uuid} decision routing record has no group_uuid"))
        })?;
        let group = self
            .state
            .groups
            .get(&group_uuid)
            .ok_or_else(|| decision_recovery(format!("node {node_uuid} references missing group {group_uuid}")))?;
        if group.state != GroupState::Active
            || (group.owner_agent_uuid.as_str() != claimant_agent_uuid
                && !group.member_agent_uuids.contains(claimant_agent_uuid))
        {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("agent {claimant_agent_uuid} is not an Active member of Group {group_uuid}"),
                "claim only decisions in an Active Group that contains the claimant",
            ));
        }
        if record.winner_agent_uuid.is_some() {
            return Err(RpcError::new(
                KIND_DECISION_CLAIM_CONFLICT,
                format!("Group decision for node {node_uuid} is already claimed"),
                "do not re-claim a decision that has a winner",
            ));
        }
        if !self.state.agents.contains_key(claimant_agent_uuid) {
            return Err(not_found("agent", claimant_agent_uuid));
        }
        if node.state == NodeState::Verifying && node.code_writers.contains(claimant_agent_uuid) {
            return Err(RpcError::new(
                KIND_SELF_VERIFICATION_DENIED,
                format!("code writer {claimant_agent_uuid} cannot claim the verification decision for node {node_uuid}"),
                "leave verification decisions to an independent Group member",
            ));
        }
        if !self.state.agents.contains_key(&group.owner_agent_uuid) {
            return Err(decision_recovery(format!(
                "Group {group_uuid} owner {} is missing",
                group.owner_agent_uuid
            )));
        }
        let wait = require_decision_pending_wait(node_uuid, node.wait.as_mut())?;
        let needs_you_id = self.allocate_needs_you_id();
        let winner_owner_key = format!("agent:{claimant_agent_uuid}");
        let winner_owner_seq = self.allocate_decision_seq(&winner_owner_key);
        wait.wait_owner = WaitOwner::Agent(claimant_agent_uuid.to_string());
        wait.needs_you_id = Some(needs_you_id.clone());
        node.revision = node.revision.saturating_add(1);
        if let Some(wait) = node.wait.as_ref() {
            self.record_wake(&node, wait, None, crate::runtime::now_ms())?;
        }
        let mut claimed = record;
        claimed.owner_key = Some(winner_owner_key);
        claimed.owner_seq = Some(winner_owner_seq);
        claimed.winner_agent_uuid = Some(claimant_agent_uuid.to_string());
        self.state.decision_routing.insert(node_uuid.to_string(), claimed);
        self.state.nodes.insert(node_uuid.to_string(), node.clone());
        Ok(DecisionGroupClaimReceipt {
            group_uuid,
            winner_agent_uuid: claimant_agent_uuid.to_string(),
            node_revision: node.revision,
            needs_you_id,
        })
    }

    fn needs_authority_owner(&self, node: &NodeRow) -> Result<WaitOwner, RpcError> {
        let current = node
            .wait
            .as_ref()
            .map(|wait| &wait.wait_owner)
            .ok_or_else(|| decision_recovery(format!("node {} cursor node has no wait record", node.node_uuid)))?;
        Ok(match current {
            WaitOwner::Agent(agent_uuid) => self
                .state
                .agents
                .get(agent_uuid)
                .and_then(|agent| agent.parent_agent_uuid.as_deref())
                .filter(|parent| self.state.agents.contains_key(*parent))
                .map(|parent| WaitOwner::Agent(parent.to_string()))
                .unwrap_or_else(|| current.clone()),
            _ => current.clone(),
        })
    }

    pub fn escalate_decision(
        &mut self,
        node_uuid: &str,
        wait_owner: &Principal,
        reason: &str,
    ) -> Result<DecisionEscalation, RpcError> {
        wait_owner.validate()?;
        let reason = reason.trim();
        if reason.is_empty() {
            return Err(RpcError::invalid_params("decision escalate reason must not be empty"));
        }
        let mut node = self.state.nodes.get(node_uuid).cloned().ok_or_else(|| not_found("node", node_uuid))?;
        let cursor = node.decision_cursor.clone().ok_or_else(|| not_found("decision cursor", node_uuid))?;
        if !self.state.decision_trees.contains_key(&cursor.tree_id) {
            return Err(decision_recovery(format!(
                "node {node_uuid} cursor references unknown tree {:?}",
                cursor.tree_id
            )));
        }
        let return_point = decision_return_point(&cursor.tree_id, &cursor.chosen_path);
        let needs_you_id =
            node.wait.as_ref().and_then(|w| w.needs_you_id.clone()).unwrap_or_else(|| self.allocate_needs_you_id());
        let resume_state = node.wait.as_ref().map(|w| w.resume_state).unwrap_or(ResumeState::Active);
        node.decision_cursor = None;
        let wait = NodeWaitInfo {
            wait_cause: WaitReason::NeedsAuthority,
            wait_detail: reason.to_string(),
            wait_owner: WaitOwner::from_principal(wait_owner),
            release_event: "signal_ready".to_string(),
            return_point: return_point.clone(),
            resume_state,
            needs_you_id: Some(needs_you_id.clone()),
        };
        self.record_wake(&node, &wait, None, crate::runtime::now_ms())?;
        node.wait = Some(wait);
        node.revision = node.revision.saturating_add(1);
        self.state.decision_routing.remove(node_uuid);
        self.state.nodes.insert(node.node_uuid.clone(), node);
        Ok(DecisionEscalation {
            tree_id: cursor.tree_id,
            question_id: cursor.current_question_id,
            chosen_path: cursor.chosen_path,
            return_point,
            needs_you_id,
        })
    }

    pub fn tick_decision(&mut self, now_ms: u64) -> Result<Vec<DecisionTickOutcome>, RpcError> {
        let mut due = Vec::new();
        for node in self.state.nodes.values() {
            let Some(cursor) = node.decision_cursor.as_ref() else { continue };
            let tree = self.state.decision_trees.get(&cursor.tree_id).ok_or_else(|| {
                decision_recovery(format!(
                    "node {} cursor references unknown tree {:?}",
                    node.node_uuid, cursor.tree_id
                ))
            })?;
            if let Some(action) = tree.timeout_action_at(cursor, now_ms) {
                due.push((node.node_uuid.clone(), cursor.clone(), action));
            }
        }
        let mut outcomes = Vec::new();
        for (node_uuid, cursor, action) in due {
            let mut node = self.state.nodes.get(&node_uuid).cloned().ok_or_else(|| not_found("node", &node_uuid))?;
            self.apply_decision_exit(&mut node, &cursor, action, "timeout", now_ms)?;
            self.state.nodes.insert(node_uuid.clone(), node);
            outcomes.push(DecisionTickOutcome { node_uuid, action, chosen_path: cursor.chosen_path });
        }
        Ok(outcomes)
    }

    pub fn decision_status(&self, node_uuid: &str) -> Result<DecisionStatus, RpcError> {
        let node = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?;
        let Some(cursor) = node.decision_cursor.as_ref() else {
            return Ok(DecisionStatus { cursor: None, pending_hint: None });
        };
        let tree = self
            .state
            .decision_trees
            .get(&cursor.tree_id)
            .ok_or_else(|| decision_recovery(format!("node {node_uuid} cursor references unknown tree {:?}", cursor.tree_id)))?;
        Ok(DecisionStatus {
            cursor: Some(cursor.clone()),
            pending_hint: Some(pending_hint_for_state(&self.state, node, tree, cursor)),
        })
    }

    pub(crate) fn validate_decision_cursors(&self) -> Result<(), RpcError> {
        for node in self.state.nodes.values() {
            let Some(cursor) = node.decision_cursor.as_ref() else { continue };
            if node.state != NodeState::Waiting {
                return Err(decision_recovery(format!(
                    "node {} carries a decision cursor in state {}",
                    node.node_uuid,
                    node.state.name()
                )));
            }
            let Some(tree) = self.state.decision_trees.get(&cursor.tree_id) else {
                return Err(decision_recovery(format!(
                    "node {} cursor references unknown tree {:?}",
                    node.node_uuid, cursor.tree_id
                )));
            };
            if !tree.questions.contains_key(&cursor.current_question_id) {
                return Err(decision_recovery(format!(
                    "node {} cursor references unknown question {:?}",
                    node.node_uuid, cursor.current_question_id
                )));
            }
        }
        let mut seen_owner_seqs: std::collections::BTreeSet<(&str, u64)> = std::collections::BTreeSet::new();
        for (node_uuid, record) in &self.state.decision_routing {
            let node = self.state.nodes.get(node_uuid).ok_or_else(|| {
                decision_recovery(format!("decision routing record references missing node {node_uuid}"))
            })?;
            let cursor = node.decision_cursor.as_ref().ok_or_else(|| {
                decision_recovery(format!("decision routing record for node {node_uuid} has no cursor"))
            })?;
            if cursor.tree_id != record.tree_id {
                return Err(decision_recovery(format!(
                    "node {node_uuid} routing record tree {:?} does not match cursor tree {:?}",
                    record.tree_id, cursor.tree_id
                )));
            }
            match (record.owner_key.as_deref(), record.owner_seq) {
                (Some(owner_key), Some(owner_seq)) => {
                    if owner_seq == 0 {
                        return Err(decision_recovery(format!(
                            "node {node_uuid} decision routing owner_seq must be >= 1"
                        )));
                    }
                    let current_seq = self
                        .state
                        .handle_seq
                        .get(&crate::orchestration::handles::decision_category(owner_key))
                        .copied()
                        .unwrap_or(0);
                    if owner_seq > current_seq {
                        return Err(decision_recovery(format!(
                            "node {node_uuid} decision {owner_key}/dec-{owner_seq} exceeds handle_seq[{}] = {current_seq}",
                            crate::orchestration::handles::decision_category(owner_key)
                        )));
                    }
                    if !seen_owner_seqs.insert((owner_key, owner_seq)) {
                        return Err(decision_recovery(format!(
                            "duplicate decision handle {owner_key}/dec-{owner_seq} on node {node_uuid}"
                        )));
                    }
                    let actual_owner = node.wait.as_ref().map(|wait| wait.wait_owner.as_wire());
                    if actual_owner.as_deref() != Some(owner_key) {
                        return Err(decision_recovery(format!(
                            "node {node_uuid} decision owner_key {owner_key} does not match wait_owner {actual_owner:?}"
                        )));
                    }
                }
                (None, None) => {}
                _ => {
                    return Err(decision_recovery(format!(
                        "node {node_uuid} decision routing record must store both owner_key and owner_seq or neither"
                    )));
                }
            }
            let Some(group_uuid) = record.group_uuid.as_deref() else { continue };
            let group = self.state.groups.get(group_uuid).ok_or_else(|| {
                decision_recovery(format!("node {node_uuid} routing record references missing Group {group_uuid}"))
            })?;
            if group.state != GroupState::Active {
                return Err(decision_recovery(format!(
                    "node {node_uuid} routing record references non-Active Group {group_uuid}"
                )));
            }
            let expected_owner = record.winner_agent_uuid.as_deref().unwrap_or(group.owner_agent_uuid.as_str());
            if !self.state.agents.contains_key(expected_owner) {
                return Err(decision_recovery(format!(
                    "node {node_uuid} routing record owner {expected_owner} is missing"
                )));
            }
            let expected_wait_owner = WaitOwner::Agent(expected_owner.to_string());
            if node.wait.as_ref().map(|wait| &wait.wait_owner) != Some(&expected_wait_owner) {
                return Err(decision_recovery(format!(
                    "node {node_uuid} routing owner {expected_owner} is not its current wait_owner"
                )));
            }
        }
        Ok(())
    }

    fn apply_decision_exit(
        &mut self,
        node: &mut NodeRow,
        cursor: &DecisionCursor,
        action: LeafAction,
        reason: &str,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        let released_wait = node.wait.clone();
        match action {
            LeafAction::Continue => {
                node.decision_cursor = None;
                apply_node_event(
                    node,
                    NodeEvent::SignalReady,
                    &NodeTransitionContext {
                        release_condition_revalidated: true,
                        release_record_matches: true,
                        ..Default::default()
                    },
                )?;
                if let Some(wait) = released_wait {
                    self.push_release_record(
                        &node.node_uuid,
                        ReleaseRecord {
                            event: ReleaseKind::Resumed,
                            principal: wait.wait_owner.clone(),
                            wait_id: wait.wait_id(&node.node_uuid),
                            recorded_ms: now_ms,
                        },
                    );
                }
            }
            LeafAction::Replan => {
                node.decision_cursor = None;
                apply_node_event(
                    node,
                    NodeEvent::SignalReady,
                    &NodeTransitionContext {
                        release_condition_revalidated: true,
                        release_record_matches: true,
                        ..Default::default()
                    },
                )?;
                if let Some(wait) = released_wait {
                    self.push_release_record(
                        &node.node_uuid,
                        ReleaseRecord {
                            event: ReleaseKind::Resumed,
                            principal: wait.wait_owner.clone(),
                            wait_id: wait.wait_id(&node.node_uuid),
                            recorded_ms: now_ms,
                        },
                    );
                }
                let tr = transition_handoff_release(node.state)?;
                node.state = tr.next_state;
                node.revision = node.revision.saturating_add(1);
            }
            LeafAction::Cancel => {
                node.decision_cursor = None;
                apply_node_event(node, NodeEvent::Cancel, &NodeTransitionContext::default())?;
            }
            LeafAction::Escalate => {
                let wait_owner = node
                    .wait
                    .as_ref()
                    .map(|w| w.wait_owner.clone())
                    .ok_or_else(|| decision_recovery(format!("node {} cursor has no recorded wait_owner", node.node_uuid)))?;
                let needs_you_id = node
                    .wait
                    .as_ref()
                    .and_then(|w| w.needs_you_id.clone())
                    .unwrap_or_else(|| self.allocate_needs_you_id());
                let resume_state = node.wait.as_ref().map(|w| w.resume_state).unwrap_or(ResumeState::Active);
                node.decision_cursor = None;
                let wait = NodeWaitInfo {
                    wait_cause: WaitReason::NeedsAuthority,
                    wait_detail: reason.to_string(),
                    wait_owner,
                    release_event: "signal_ready".to_string(),
                    return_point: decision_return_point(&cursor.tree_id, &cursor.chosen_path),
                    resume_state,
                    needs_you_id: Some(needs_you_id),
                };
                self.record_wake(node, &wait, None, now_ms)?;
                node.wait = Some(wait);
                node.revision = node.revision.saturating_add(1);
            }
        }
        self.state.decision_routing.remove(&node.node_uuid);
        Ok(())
    }
}
