//! Shared-checkout task write-domain admission, explicit `--force` overlap
//! grants with once-only notifications, claim release, and durable
//! `WriteScopeRequest` queuing/CAS transactions inside `core-state.json` v6.

use super::{CoreStore, KIND_RECOVERY_REQUIRED, not_found, revision_conflict};
use crate::orchestration::core_sm::{
    AgentEvent, AgentTransitionContext, KIND_INVALID_TRANSITION, KIND_RESERVATION_CONFLICT, NodeEvent, NodeRow,
    NodeState, NodeTransitionContext, NodeWaitInfo, QueueEntry, QueueReservation, RuntimeEdge, RuntimeEdgeKind,
    transition_agent, transition_node,
};
use crate::orchestration::write_scope::{
    ClaimParticipant, ConflictPair, ConflictVerdict, KIND_FORCE_UNAUTHORIZED, KIND_INVALID_SCOPE, KIND_WRITE_CONFLICT,
    NotificationChannel, OverlapNotification, ScopeEntry, WriteScopeRequestContext, WriteScopeRequestEvent,
    WriteScopeRequestState, build_release_notification, evaluate_write_conflicts, normalize_scope_path,
    transition_write_scope_request,
};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TaskWriteClaim {
    pub node_uuid: String,
    pub agent_uuid: String,
    pub visible_handle: String,
    pub worktree_uuid: String,
    pub worktree_generation: u64,
    pub scope_version: u64,
    pub scopes: Vec<ScopeEntry>,
    pub upstream_can_manage: bool,
    pub scope_state_unknown: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ApprovedOverlapRecord {
    pub pair: ConflictPair,
    pub approver: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedAdmissionItem {
    pub node_uuid: String,
    pub expected_node_revision: u64,
    pub agent_uuid: String,
    pub expected_agent_revision: u64,
    pub admission_id: String,
    pub scopes: Vec<ScopeEntry>,
    pub force: bool,
    pub upstream_can_manage: bool,
    pub visible_handle: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedAdmissionTx {
    pub worktree_uuid: String,
    pub worktree_generation: u64,
    pub approver: String,
    pub items: Vec<SharedAdmissionItem>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SharedAdmissionReceipt {
    pub approved_overlaps: Vec<ConflictPair>,
    pub first_task_messages: Vec<OverlapNotification>,
    pub steer_notifications: Vec<OverlapNotification>,
    pub node_revisions: BTreeMap<String, u64>,
    pub agent_revisions: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueWriteScopeRequestTx {
    pub request_id: String,
    pub requester_agent_uuid: String,
    pub node_uuid: String,
    pub worktree_uuid: String,
    pub worktree_generation: u64,
    pub scope_version: u64,
    pub permission_epoch: u64,
    pub delta_digest: String,
    pub requested_scopes: Vec<ScopeEntry>,
    /// `None` routes to the human approval channel without enqueueing Agent work.
    pub approver_agent_uuid: Option<String>,
    /// Set when the authorized Agent approver is already waiting on the requester.
    pub approver_waiting_on_requester: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueWriteScopeRequestReceipt {
    pub record: super::session_scope::WriteScopeRequestRecord,
    pub reused: bool,
    pub queued_decision_node: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApproveWriteScopeRequestTx {
    pub request_id: String,
    pub expected_revision: u64,
    pub approver: String,
    pub force: bool,
    pub upstream_can_manage: bool,
    pub requester_handle: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApproveWriteScopeRequestReceipt {
    pub record: super::session_scope::WriteScopeRequestRecord,
    pub approved_overlaps: Vec<ConflictPair>,
}

fn format_conflicts(conflicts: &[ConflictPair]) -> String {
    conflicts
        .iter()
        .map(|p| {
            let tag = if p.uncertain { " (uncertain)" } else { "" };
            format!(
                "{} vs {} @ {}[gen={}]: {}{tag}",
                p.left_handle, p.right_handle, p.worktree_uuid, p.generation, p.intersection
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

fn validate_normalized_scopes(scopes: &[ScopeEntry], label: &str) -> Result<(), RpcError> {
    if scopes.is_empty() {
        return Err(RpcError::new(
            KIND_INVALID_SCOPE,
            format!("{label} must declare at least one write scope; empty declaration grants no project write access"),
            "specify relative file or directory paths, or assign an exclusive worktree",
        ));
    }
    for entry in scopes {
        let raw = match entry {
            ScopeEntry::WholeTree => continue,
            ScopeEntry::File(p) | ScopeEntry::Dir(p) | ScopeEntry::Pattern(p) => p,
        };
        let norm = normalize_scope_path(raw)?;
        if norm != *raw {
            return Err(RpcError::new(
                KIND_INVALID_SCOPE,
                format!("{label} path {raw:?} is not normalized ({norm:?})"),
                "use normalized relative paths without redundant segments",
            ));
        }
    }
    Ok(())
}

fn overlap_key(pair: &ConflictPair) -> String {
    format!(
        "overlap:{}:{}:{}:{}:{}",
        pair.worktree_uuid, pair.generation, pair.left_task, pair.right_task, pair.intersection
    )
}

fn overlap_release_key(pair: &ConflictPair, released_task: &str, remaining_task: &str) -> String {
    format!(
        "overlap_release:{}:{}:{}:{}:{}",
        pair.worktree_uuid, pair.generation, released_task, remaining_task, pair.intersection
    )
}

fn pair_notification_key(pair: &ConflictPair, recipient: &str) -> String {
    format!("{}:to:{recipient}", overlap_key(pair))
}

fn push_unique_overlap(target: &mut Vec<ApprovedOverlapRecord>, record: ApprovedOverlapRecord) {
    if !target.iter().any(|existing| existing.pair == record.pair) {
        target.push(record);
    }
}

fn resolve_visible_handle(bound_handle: Option<&str>, existing: Option<&str>, agent_uuid: &str) -> String {
    bound_handle
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .or_else(|| existing.map(str::trim).filter(|h| !h.is_empty()))
        .map(str::to_string)
        .unwrap_or_else(|| agent_uuid.to_string())
}

impl CoreStore {
    pub fn task_write_claim(&self, node_uuid: &str) -> Option<&TaskWriteClaim> {
        self.state.task_write_claims.get(node_uuid)
    }

    pub fn task_write_claims(&self) -> &BTreeMap<String, TaskWriteClaim> {
        &self.state.task_write_claims
    }

    pub fn approved_overlaps(&self) -> &[ApprovedOverlapRecord] {
        &self.state.approved_overlaps
    }

    fn verify_worktree_generation(&self, worktree_uuid: &str, generation: u64) -> Result<(), RpcError> {
        if let Some(wt) = self.state.worktrees.get(worktree_uuid)
            && wt.generation != generation
        {
            return Err(RpcError::new(
                super::worktree::KIND_WORKSPACE_MISMATCH,
                format!("worktree {worktree_uuid} generation mismatch: expected {generation}, found {}", wt.generation),
                "reload the worktree record and retry against the current generation",
            ));
        }
        Ok(())
    }

    /// Atomically admits one or more tasks onto a shared Worktree generation,
    /// enforcing task write-domain exclusion, per-pair `--force` authorization,
    /// zero-mutation refusal, and once-only overlap notifications.
    pub fn tx_shared_admission(&mut self, req: SharedAdmissionTx) -> Result<SharedAdmissionReceipt, RpcError> {
        self.validate_decision_cursors()?;
        if req.worktree_uuid.trim().is_empty() || req.approver.trim().is_empty() || req.items.is_empty() {
            return Err(RpcError::invalid_params("shared admission requires non-empty worktree_uuid, approver, and items"));
        }
        self.verify_worktree_generation(&req.worktree_uuid, req.worktree_generation)?;

        let mut seen_nodes = BTreeSet::new();
        let mut incoming_participants = Vec::with_capacity(req.items.len());
        let mut staged_nodes = Vec::with_capacity(req.items.len());
        let mut staged_agents: BTreeMap<String, crate::orchestration::core_sm::AgentRow> = BTreeMap::new();

        for item in &req.items {
            if !seen_nodes.insert(item.node_uuid.clone()) {
                return Err(RpcError::invalid_params(format!("duplicate node {} in shared admission batch", item.node_uuid)));
            }
            validate_normalized_scopes(&item.scopes, &format!("admission item {}", item.node_uuid))?;
            self.check_handoff_barrier(&item.node_uuid, Some(&req.worktree_uuid))?;

            let node = self.state.nodes.get(&item.node_uuid).ok_or_else(|| not_found("node", &item.node_uuid))?.clone();
            if node.revision != item.expected_node_revision {
                return Err(revision_conflict("node", &node.node_uuid, item.expected_node_revision, node.revision));
            }
            if node.queue_reservation.is_some() {
                return Err(RpcError::new(
                    KIND_RESERVATION_CONFLICT,
                    format!("node {} already holds a queue_reservation", node.node_uuid),
                    "release the existing reservation before admitting again",
                ));
            }

            let agent = if let Some(already) = staged_agents.get(&item.agent_uuid) {
                already.clone()
            } else {
                let fresh = self.state.agents.get(&item.agent_uuid).ok_or_else(|| not_found("agent", &item.agent_uuid))?.clone();
                if fresh.revision != item.expected_agent_revision {
                    return Err(revision_conflict("agent", &fresh.agent_uuid, item.expected_agent_revision, fresh.revision));
                }
                fresh
            };
            if let Some(bound) = agent.worktree_uuid.as_deref()
                && bound != req.worktree_uuid
            {
                return Err(RpcError::new(
                    super::worktree::KIND_WORKSPACE_MISMATCH,
                    format!("agent {} is bound to {bound}, refusing to migrate to {}", agent.agent_uuid, req.worktree_uuid),
                    "target an agent bound to this worktree or allocate a new one",
                ));
            }
            transition_agent(
                agent.state,
                AgentEvent::EnqueueNode,
                &AgentTransitionContext { worktree_exclusive_holder_matches: true, ..Default::default() },
            )?;

            incoming_participants.push(ClaimParticipant {
                task_id: node.node_uuid.clone(),
                visible_handle: resolve_visible_handle(item.visible_handle.as_deref(), None, &agent.agent_uuid),
                worktree_uuid: req.worktree_uuid.clone(),
                generation: req.worktree_generation,
                scopes: item.scopes.clone(),
                existing: false,
                force: item.force,
                upstream_can_manage: item.upstream_can_manage,
                scope_state_unknown: false,
            });
            staged_nodes.push(node);
            staged_agents.insert(agent.agent_uuid.clone(), agent);
        }

        let existing_participants: Vec<ClaimParticipant> = self
            .state
            .task_write_claims
            .values()
            .filter(|claim| claim.worktree_uuid == req.worktree_uuid && claim.worktree_generation == req.worktree_generation)
            .map(|claim| ClaimParticipant {
                task_id: claim.node_uuid.clone(),
                visible_handle: claim.visible_handle.clone(),
                worktree_uuid: claim.worktree_uuid.clone(),
                generation: claim.worktree_generation,
                scopes: claim.scopes.clone(),
                existing: true,
                force: false,
                upstream_can_manage: claim.upstream_can_manage,
                scope_state_unknown: claim.scope_state_unknown,
            })
            .collect();

        let (approved_overlaps, notifications) = match evaluate_write_conflicts(&existing_participants, &incoming_participants) {
            ConflictVerdict::Rejected { conflicts, reason } => {
                return Err(RpcError::new(
                    KIND_WRITE_CONFLICT,
                    format!("{reason}: {}", format_conflicts(&conflicts)),
                    "narrow write scopes, target a distinct exclusive worktree, or retry with authorized --force",
                ));
            }
            ConflictVerdict::Admitted { approved_overlaps, notifications } => (approved_overlaps, notifications),
        };

        let mut node_revisions = BTreeMap::new();
        let mut agent_revisions = BTreeMap::new();
        for (item, mut node) in req.items.into_iter().zip(staged_nodes) {
            let agent = staged_agents.get_mut(&item.agent_uuid).expect("agent staged above");
            let expected_attempt = node.attempt;
            node.queue_reservation =
                Some(QueueReservation { agent_uuid: agent.agent_uuid.clone(), admission_id: item.admission_id.clone() });
            node.revision = node.revision.saturating_add(1);
            node_revisions.insert(node.node_uuid.clone(), node.revision);
            agent.node_queue.push(QueueEntry {
                node_uuid: node.node_uuid.clone(),
                admission_id: item.admission_id,
                expected_attempt,
            });
            agent.worktree_uuid = Some(req.worktree_uuid.clone());
            agent.revision = agent.revision.saturating_add(1);
            agent_revisions.insert(agent.agent_uuid.clone(), agent.revision);

            self.state.task_write_claims.insert(
                node.node_uuid.clone(),
                TaskWriteClaim {
                    node_uuid: node.node_uuid.clone(),
                    agent_uuid: agent.agent_uuid.clone(),
                    visible_handle: resolve_visible_handle(item.visible_handle.as_deref(), None, &agent.agent_uuid),
                    worktree_uuid: req.worktree_uuid.clone(),
                    worktree_generation: req.worktree_generation,
                    scope_version: 1,
                    scopes: item.scopes,
                    upstream_can_manage: item.upstream_can_manage,
                    scope_state_unknown: false,
                },
            );
            self.state.nodes.insert(node.node_uuid.clone(), node);
        }
        for (id, agent) in staged_agents {
            self.state.agents.insert(id, agent);
        }

        for pair in &approved_overlaps {
            push_unique_overlap(
                &mut self.state.approved_overlaps,
                ApprovedOverlapRecord { pair: pair.clone(), approver: req.approver.clone(), request_id: None },
            );
        }

        let (first_task_messages, steer_notifications) = self.record_overlap_notifications(&approved_overlaps, notifications);
        Ok(SharedAdmissionReceipt {
            approved_overlaps,
            first_task_messages,
            steer_notifications,
            node_revisions,
            agent_revisions,
        })
    }

    fn record_overlap_notifications(
        &mut self,
        approved: &[ConflictPair],
        notifications: Vec<OverlapNotification>,
    ) -> (Vec<OverlapNotification>, Vec<OverlapNotification>) {
        let mut first_task_messages = Vec::new();
        let mut steer_notifications = Vec::new();
        for (idx, note) in notifications.into_iter().enumerate() {
            let pair = &approved[idx / 2];
            let key = pair_notification_key(pair, &note.recipient_task);
            if !self.state.overlap_notifications_sent.insert(key) {
                continue;
            }
            match note.channel {
                NotificationChannel::FirstTaskMessage => first_task_messages.push(note),
                NotificationChannel::Steer => {
                    self.state.queued_notifications.entry(note.recipient_task.clone()).or_default().push(note.body.clone());
                    steer_notifications.push(note);
                }
            }
        }
        (first_task_messages, steer_notifications)
    }

    /// Releases a task's write-domain claim only when stop is confirmed; retains
    /// the claim marked unknown otherwise. Emits once-only `steer` release
    /// notifications to surviving overlap counterparties.
    pub fn tx_release_task_write_claim(
        &mut self,
        node_uuid: &str,
        confirmed_stopped: bool,
    ) -> Result<Vec<OverlapNotification>, RpcError> {
        let Some(claim) = self.state.task_write_claims.get(node_uuid).cloned() else {
            return Ok(Vec::new());
        };
        if !confirmed_stopped {
            if let Some(entry) = self.state.task_write_claims.get_mut(node_uuid) {
                entry.scope_state_unknown = true;
            }
            return Ok(Vec::new());
        }
        self.state.task_write_claims.remove(node_uuid);
        let mut released_notifications = Vec::new();
        let mut kept = Vec::with_capacity(self.state.approved_overlaps.len());
        for record in std::mem::take(&mut self.state.approved_overlaps) {
            let pair = &record.pair;
            let matches_wt =
                pair.worktree_uuid == claim.worktree_uuid && pair.generation == claim.worktree_generation;
            let remaining = if matches_wt && pair.left_task == node_uuid {
                Some(&pair.right_task)
            } else if matches_wt && pair.right_task == node_uuid {
                Some(&pair.left_task)
            } else {
                None
            };
            if let Some(remaining_task) = remaining {
                if self.state.task_write_claims.contains_key(remaining_task) {
                    let key = overlap_release_key(pair, node_uuid, remaining_task);
                    if self.state.overlap_notifications_sent.insert(key) {
                        let note = build_release_notification(
                            remaining_task,
                            &claim.visible_handle,
                            &claim.worktree_uuid,
                            &pair.intersection,
                        );
                        self.state
                            .queued_notifications
                            .entry(note.recipient_task.clone())
                            .or_default()
                            .push(note.body.clone());
                        released_notifications.push(note);
                    }
                }
            } else {
                kept.push(record);
            }
        }
        self.state.approved_overlaps = kept;
        Ok(released_notifications)
    }

    /// Atomically persists a `WriteScopeRequest`, parks the requesting Node in
    /// `Waiting(needs_authority)` with a return point, and routes exactly one
    /// durable decision Node reference to an eligible Agent approver (or zero
    /// queued items for a human approver). Exact replay returns the existing record.
    pub fn tx_queue_write_scope_request(
        &mut self,
        req: QueueWriteScopeRequestTx,
    ) -> Result<QueueWriteScopeRequestReceipt, RpcError> {
        if req.request_id.trim().is_empty()
            || req.worktree_uuid.trim().is_empty()
            || req.delta_digest.trim().is_empty()
        {
            return Err(RpcError::invalid_params(
                "write-scope request requires non-empty request_id, worktree_uuid, and delta_digest",
            ));
        }
        validate_normalized_scopes(&req.requested_scopes, &format!("write-scope request {}", req.request_id))?;

        if let Some(existing) = self.state.write_scope_requests.get(&req.request_id).cloned() {
            let matches = existing.requester_agent_uuid == req.requester_agent_uuid
                && existing.node_uuid == req.node_uuid
                && existing.worktree_uuid == req.worktree_uuid
                && existing.worktree_generation == req.worktree_generation
                && existing.scope_version == req.scope_version
                && existing.permission_epoch == req.permission_epoch
                && existing.delta_digest == req.delta_digest
                && existing.requested_scopes == req.requested_scopes;
            if !matches {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    format!("write-scope request {} already exists with different parameters", req.request_id),
                    "use a fresh request_id for a distinct scope extension request",
                ));
            }
            let queued_decision_node = existing.decision_node_uuid.clone();
            return Ok(QueueWriteScopeRequestReceipt { record: existing, reused: true, queued_decision_node });
        }

        self.verify_worktree_generation(&req.worktree_uuid, req.worktree_generation)?;
        let requester_agent = self
            .state
            .agents
            .get(&req.requester_agent_uuid)
            .ok_or_else(|| not_found("agent", &req.requester_agent_uuid))?
            .clone();
        if requester_agent.worktree_uuid.as_deref() != Some(req.worktree_uuid.as_str()) {
            return Err(RpcError::new(
                super::worktree::KIND_WORKSPACE_MISMATCH,
                format!(
                    "requester agent {} is bound to {:?}, not {}",
                    req.requester_agent_uuid, requester_agent.worktree_uuid, req.worktree_uuid
                ),
                "submit the request for the requester's bound worktree",
            ));
        }
        if let Some(claim) = self.state.task_write_claims.get(&req.node_uuid)
            && claim.scope_version != req.scope_version
        {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!(
                    "write-scope request {} scope_version {} does not match current claim version {}",
                    req.request_id, req.scope_version, claim.scope_version
                ),
                "reload the task claim and retry against the current scope_version",
            ));
        }
        let mut requester_node = self.state.nodes.get(&req.node_uuid).ok_or_else(|| not_found("node", &req.node_uuid))?.clone();

        let (wait_owner, queued_decision_node, decision_insert) = match req.approver_agent_uuid.as_deref() {
            Some(approver_id) => {
                if approver_id == req.requester_agent_uuid {
                    return Err(RpcError::new(
                        KIND_FORCE_UNAUTHORIZED,
                        "requester cannot approve its own write-scope extension",
                        "route the request to an authorized upstream approver",
                    ));
                }
                let mut approver = self.state.agents.get(approver_id).ok_or_else(|| not_found("agent", approver_id))?.clone();
                if let Some(existing_wait_node) = req.approver_waiting_on_requester.clone() {
                    if !self.state.nodes.contains_key(&existing_wait_node) {
                        return Err(not_found("node", &existing_wait_node));
                    }
                    (
                        crate::orchestration::types::WaitOwner::Agent(approver_id.to_string()),
                        Some(existing_wait_node),
                        None,
                    )
                } else {
                    transition_agent(
                        approver.state,
                        AgentEvent::EnqueueNode,
                        &AgentTransitionContext { worktree_exclusive_holder_matches: true, ..Default::default() },
                    )?;
                    let decision_uuid = format!("decision-{}", req.request_id);
                    let handle = self.allocate_node_handle();
                    let decision_node = NodeRow {
                        node_uuid: decision_uuid.clone(),
                        handle,
                        node_kind: crate::orchestration::core_sm::NodeKind::Decision,
                        title: format!("write-scope {}", req.request_id),
                        summary: format!("write-scope decision for request {}", req.request_id),
                        revision: 0,
                        state: NodeState::Ready,
                        attempt: 0,
                        queue_reservation: Some(QueueReservation {
                            agent_uuid: approver_id.to_string(),
                            admission_id: format!("wsr:{}", req.request_id),
                        }),
                        wait: None,
                        park_cause: None,
                        code_writers: BTreeSet::new(),
                        deterministic_receipt: None,
                        decision_cursor: None,
                    };
                    approver.node_queue.push(QueueEntry {
                        node_uuid: decision_uuid.clone(),
                        admission_id: format!("wsr:{}", req.request_id),
                        expected_attempt: 0,
                    });
                    approver.revision = approver.revision.saturating_add(1);
                    (
                        crate::orchestration::types::WaitOwner::Agent(approver_id.to_string()),
                        Some(decision_uuid),
                        Some((decision_node, approver)),
                    )
                }
            }
            None => (crate::orchestration::types::WaitOwner::Human("owner".into()), None, None),
        };

        let resume_state = match requester_node.state {
            NodeState::Active => crate::orchestration::core_sm::ResumeState::Active,
            NodeState::Waiting => requester_node
                .wait
                .as_ref()
                .map(|wait| wait.resume_state)
                .unwrap_or(crate::orchestration::core_sm::ResumeState::Active),
            _ => {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    format!(
                        "node {} cannot request write-scope extension from state {}",
                        req.node_uuid,
                        requester_node.state.name()
                    ),
                    "submit write-scope requests only from an Active or Waiting task node",
                ));
            }
        };
        let wait_info = NodeWaitInfo {
            wait_cause: crate::orchestration::types::WaitReason::NeedsAuthority,
            wait_detail: format!("write-scope request {} awaits a decision", req.request_id),
            wait_owner,
            release_event: "signal_ready".into(),
            return_point: format!("write_scope_request:{}", req.request_id),
            resume_state,
            needs_you_id: None,
        };
        if requester_node.state == NodeState::Active {
            let tr = transition_node(
                requester_node.state,
                NodeEvent::Block,
                &NodeTransitionContext { wait_info: Some(wait_info.clone()), ..Default::default() },
            )?;
            requester_node.state = tr.next_state;
            requester_node.wait = Some(wait_info.clone());
            requester_node.revision = requester_node.revision.saturating_add(1);
        } else if requester_node.state == NodeState::Waiting {
            wait_info.validate()?;
            requester_node.wait = Some(wait_info.clone());
            requester_node.revision = requester_node.revision.saturating_add(1);
        }
        self.record_wake(&requester_node, &wait_info, None, crate::runtime::now_ms())?;

        let record = super::session_scope::WriteScopeRequestRecord {
            request_id: req.request_id,
            state: WriteScopeRequestState::Pending,
            revision: 0,
            requester_agent_uuid: req.requester_agent_uuid,
            node_uuid: req.node_uuid.clone(),
            worktree_uuid: req.worktree_uuid,
            worktree_generation: req.worktree_generation,
            scope_version: req.scope_version,
            permission_epoch: req.permission_epoch,
            delta_digest: req.delta_digest,
            requested_scopes: req.requested_scopes,
            decision_node_uuid: queued_decision_node.clone(),
            approved_overlaps: Vec::new(),
            reason: None,
        };
        let created_decision_uuid = if let Some((decision_node, approver)) = decision_insert {
            let decision_uuid = decision_node.node_uuid.clone();
            self.state.nodes.insert(decision_uuid.clone(), decision_node);
            self.state.agents.insert(approver.agent_uuid.clone(), approver);
            Some(decision_uuid)
        } else {
            None
        };
        self.state.nodes.insert(requester_node.node_uuid.clone(), requester_node);
        if let Some(decision_uuid) = created_decision_uuid {
            self.append_edge(RuntimeEdge {
                edge_uuid: crate::platform::random_hex(),
                kind: RuntimeEdgeKind::Spawned,
                from_node_uuid: req.node_uuid.clone(),
                to_node_uuid: decision_uuid,
                created_ms: crate::runtime::now_ms(),
                origin: format!("write_scope_request:{}", record.request_id),
            })?;
        }
        self.state.write_scope_requests.insert(record.request_id.clone(), record.clone());
        Ok(QueueWriteScopeRequestReceipt { record, reused: false, queued_decision_node })
    }

    /// Evaluates conflicts for a `Pending` `WriteScopeRequest` and transitions
    /// `Pending -> Applying` only when disjoint or explicitly forced with
    /// management authority over every conflicting pair. Plain conflicts keep
    /// the request `Pending` at the same revision with zero side effects.
    pub fn tx_approve_write_scope_request(
        &mut self,
        tx: ApproveWriteScopeRequestTx,
    ) -> Result<ApproveWriteScopeRequestReceipt, RpcError> {
        let mut req = self
            .state
            .write_scope_requests
            .get(&tx.request_id)
            .ok_or_else(|| not_found("write_scope_request", &tx.request_id))?
            .clone();
        if req.revision != tx.expected_revision {
            return Err(revision_conflict("write_scope_request", &tx.request_id, tx.expected_revision, req.revision));
        }
        let node = self.state.nodes.get(&req.node_uuid).ok_or_else(|| not_found("node", &req.node_uuid))?;
        if node.state.is_terminal() {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("node {} is terminal; cannot approve stale write-scope request {}", req.node_uuid, req.request_id),
                "refuse the stale request instead of approving it",
            ));
        }
        let agent = self.state.agents.get(&req.requester_agent_uuid).ok_or_else(|| not_found("agent", &req.requester_agent_uuid))?;
        if agent.worktree_uuid.as_deref() != Some(req.worktree_uuid.as_str()) {
            return Err(RpcError::new(
                super::worktree::KIND_WORKSPACE_MISMATCH,
                format!("agent {} binding changed; cannot approve write-scope request {}", req.requester_agent_uuid, req.request_id),
                "refuse the stale request instead of approving it",
            ));
        }
        self.verify_worktree_generation(&req.worktree_uuid, req.worktree_generation)?;
        if let Some(claim) = self.state.task_write_claims.get(&req.node_uuid)
            && claim.scope_version != req.scope_version
        {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!(
                    "write-scope request {} scope_version {} is stale (current {})",
                    req.request_id, req.scope_version, claim.scope_version
                ),
                "refuse the stale request and submit against the current scope_version",
            ));
        }

        let existing: Vec<ClaimParticipant> = self
            .state
            .task_write_claims
            .values()
            .filter(|c| {
                c.node_uuid != req.node_uuid
                    && c.worktree_uuid == req.worktree_uuid
                    && c.worktree_generation == req.worktree_generation
            })
            .map(|c| ClaimParticipant {
                task_id: c.node_uuid.clone(),
                visible_handle: c.visible_handle.clone(),
                worktree_uuid: c.worktree_uuid.clone(),
                generation: c.worktree_generation,
                scopes: c.scopes.clone(),
                existing: true,
                force: false,
                upstream_can_manage: c.upstream_can_manage,
                scope_state_unknown: c.scope_state_unknown,
            })
            .collect();
        let incoming = [ClaimParticipant {
            task_id: req.node_uuid.clone(),
            visible_handle: resolve_visible_handle(
                tx.requester_handle.as_deref(),
                self.state.task_write_claims.get(&req.node_uuid).map(|c| c.visible_handle.as_str()),
                &agent.agent_uuid,
            ),
            worktree_uuid: req.worktree_uuid.clone(),
            generation: req.worktree_generation,
            scopes: req.requested_scopes.clone(),
            existing: false,
            force: tx.force,
            upstream_can_manage: tx.upstream_can_manage,
            scope_state_unknown: false,
        }];
        let verdict = evaluate_write_conflicts(&existing, &incoming);
        let (disjoint, forced_ok, approved_overlaps) = match verdict {
            ConflictVerdict::Admitted { approved_overlaps, .. } => {
                (approved_overlaps.is_empty(), !approved_overlaps.is_empty() && tx.force, approved_overlaps)
            }
            ConflictVerdict::Rejected { conflicts, reason } => {
                let _ = transition_write_scope_request(
                    req.state,
                    WriteScopeRequestEvent::Approve,
                    WriteScopeRequestContext { valid: true, disjoint: false, forced_with_all_pairs_authorized: false, ..Default::default() },
                );
                return Err(RpcError::new(
                    KIND_WRITE_CONFLICT,
                    format!("{reason}: {}", format_conflicts(&conflicts)),
                    "resolve the conflict or explicitly approve with authorized --force on the same pending request",
                ));
            }
        };
        req.state = transition_write_scope_request(
            req.state,
            WriteScopeRequestEvent::Approve,
            WriteScopeRequestContext {
                valid: true,
                disjoint,
                forced_with_all_pairs_authorized: forced_ok,
                ..Default::default()
            },
        )?;
        req.approved_overlaps = approved_overlaps.clone();
        req.reason = Some(format!("approved_by:{}", tx.approver));
        req.revision = req.revision.saturating_add(1);
        self.state.write_scope_requests.insert(req.request_id.clone(), req.clone());
        Ok(ApproveWriteScopeRequestReceipt { record: req, approved_overlaps })
    }

    /// Confirms sandbox enforcement for an `Applying` `WriteScopeRequest`,
    /// merges the task-scoped delta into `TaskWriteClaim`, bumps `scope_version`,
    /// persists approved overlaps, and queues once-only `steer` notifications.
    pub fn tx_confirm_write_scope_request(
        &mut self,
        request_id: &str,
        expected_revision: u64,
        sandbox_confirmed_and_current: bool,
        requester_handle: Option<&str>,
    ) -> Result<(super::session_scope::WriteScopeRequestRecord, Vec<OverlapNotification>), RpcError> {
        let mut req = self
            .state
            .write_scope_requests
            .get(request_id)
            .ok_or_else(|| not_found("write_scope_request", request_id))?
            .clone();
        if req.revision != expected_revision {
            return Err(revision_conflict("write_scope_request", request_id, expected_revision, req.revision));
        }
        req.state = transition_write_scope_request(
            req.state,
            WriteScopeRequestEvent::Confirm,
            WriteScopeRequestContext { sandbox_confirmed_and_current, ..Default::default() },
        )?;
        req.revision = req.revision.saturating_add(1);

        let agent_handle = resolve_visible_handle(requester_handle, None, &req.requester_agent_uuid);
        let claim = self.state.task_write_claims.entry(req.node_uuid.clone()).or_insert_with(|| TaskWriteClaim {
            node_uuid: req.node_uuid.clone(),
            agent_uuid: req.requester_agent_uuid.clone(),
            visible_handle: agent_handle,
            worktree_uuid: req.worktree_uuid.clone(),
            worktree_generation: req.worktree_generation,
            scope_version: req.scope_version,
            scopes: Vec::new(),
            upstream_can_manage: false,
            scope_state_unknown: false,
        });
        for scope in &req.requested_scopes {
            if !claim.scopes.contains(scope) {
                claim.scopes.push(scope.clone());
            }
        }
        claim.scope_version = claim.scope_version.saturating_add(1);

        let approver = req
            .reason
            .as_deref()
            .and_then(|r| r.strip_prefix("approved_by:"))
            .unwrap_or("upstream")
            .to_string();
        let mut steer_notes = Vec::new();
        for pair in &req.approved_overlaps {
            push_unique_overlap(
                &mut self.state.approved_overlaps,
                ApprovedOverlapRecord {
                    pair: pair.clone(),
                    approver: approver.clone(),
                    request_id: Some(req.request_id.clone()),
                },
            );
            for (recipient, other_handle) in [
                (pair.left_task.as_str(), pair.right_handle.as_str()),
                (pair.right_task.as_str(), pair.left_handle.as_str()),
            ] {
                let key = pair_notification_key(pair, recipient);
                if self.state.overlap_notifications_sent.insert(key) {
                    let body = format!(
                        "write-domain overlap: you and {other_handle} may both write {} in worktree {}; coordinate edits",
                        pair.intersection, pair.worktree_uuid
                    );
                    self.state.queued_notifications.entry(recipient.to_string()).or_default().push(body.clone());
                    steer_notes.push(OverlapNotification {
                        recipient_task: recipient.to_string(),
                        channel: NotificationChannel::Steer,
                        body,
                    });
                }
            }
        }
        self.state.write_scope_requests.insert(req.request_id.clone(), req.clone());
        Ok((req, steer_notes))
    }

    /// Refuses a `Pending` `WriteScopeRequest` and removes any obsolete queued
    /// decision Node reference from the approver's `TaskQueue`.
    pub fn tx_refuse_write_scope_request(
        &mut self,
        request_id: &str,
        expected_revision: u64,
        reason: impl Into<String>,
    ) -> Result<super::session_scope::WriteScopeRequestRecord, RpcError> {
        let mut req = self
            .state
            .write_scope_requests
            .get(request_id)
            .ok_or_else(|| not_found("write_scope_request", request_id))?
            .clone();
        if req.revision != expected_revision {
            return Err(revision_conflict("write_scope_request", request_id, expected_revision, req.revision));
        }
        req.state = transition_write_scope_request(
            req.state,
            WriteScopeRequestEvent::Refuse,
            WriteScopeRequestContext { rejected_or_revoked_or_expired_or_stale: true, ..Default::default() },
        )?;
        req.reason = Some(reason.into());
        req.revision = req.revision.saturating_add(1);
        if let Some(decision_uuid) = req.decision_node_uuid.as_deref() {
            for agent in self.state.agents.values_mut() {
                let before = agent.node_queue.len();
                agent.node_queue.retain(|e| e.node_uuid != decision_uuid);
                if agent.node_queue.len() != before {
                    agent.revision = agent.revision.saturating_add(1);
                }
            }
            if let Some(decision_node) = self.state.nodes.get_mut(decision_uuid)
                && decision_node.queue_reservation.as_ref().is_some_and(|r| r.admission_id == format!("wsr:{request_id}"))
            {
                decision_node.queue_reservation = None;
                decision_node.revision = decision_node.revision.saturating_add(1);
            }
        }
        self.state.write_scope_requests.insert(req.request_id.clone(), req.clone());
        Ok(req)
    }

    pub(crate) fn validate_shared_scope(&self) -> Result<(), RpcError> {
        for (key, claim) in &self.state.task_write_claims {
            if key != &claim.node_uuid || claim.worktree_uuid.trim().is_empty() || claim.scopes.is_empty() {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("task_write_claim {key:?} has mismatched key or empty worktree/scopes"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if !self.state.nodes.contains_key(&claim.node_uuid) {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("task_write_claim {key} references missing node {}", claim.node_uuid),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if !self.state.agents.contains_key(&claim.agent_uuid) {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("task_write_claim {key} references missing agent {}", claim.agent_uuid),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            validate_normalized_scopes(&claim.scopes, &format!("task_write_claim {key}")).map_err(|err| {
                RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    err.message,
                    "stop startup in recovery barrier and inspect core-state.json",
                )
            })?;
        }
        Ok(())
    }
}
