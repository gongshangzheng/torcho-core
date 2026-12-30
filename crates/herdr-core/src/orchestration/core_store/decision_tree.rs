//! Single-snapshot transactions for `DecisionTree` definitions and the
//! per-`Node` `DecisionCursor`: start, answer, explicit escalate, timeout tick,
//! and the read-only status projection.

use super::{CoreStateFile, CoreStore, KIND_RECOVERY_REQUIRED, not_found};
use crate::orchestration::authority::Principal;
use crate::orchestration::core_sm::{
    KIND_INVALID_TRANSITION, NodeEvent, NodeRow, NodeState, NodeTransitionContext, NodeWaitInfo, ResumeState,
    apply_node_event, transition_handoff_release,
};
use crate::orchestration::decision_tree::{
    AdvanceOutcome, DecisionCursor, DecisionPathOutcome, DecisionTree, LeafAction, OPTION_NEEDS_AUTHORITY,
    RoutingAvailability, RoutingChoice,
};
use crate::orchestration::types::{ReleaseKind, ReleaseRecord, WaitOwner, WaitReason};
use crate::rpc::RpcError;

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
    RoutingAvailability { has_parent }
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
        Ok(())
    }
}
