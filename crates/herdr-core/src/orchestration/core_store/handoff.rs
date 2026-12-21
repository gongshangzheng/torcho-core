use super::*;
use crate::orchestration::authority::{AuthorityDomain, AuthorityStore};
use crate::orchestration::core_sm::{transition_handoff_release, transition_handoff_resume, validate_handoff_intent};
use crate::orchestration::handoff::{HandoffAuditIntent, HandoffAuditRecord, HandoffPhase, authorize_handoff};

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct HandoffTransaction {
    pub record: HandoffAuditRecord,
    pub attempt: u32,
}

impl HandoffTransaction {
    pub(super) fn blocks_reconciliation(&self, agent: &str) -> bool {
        match self.record.phase {
            HandoffPhase::Requested | HandoffPhase::SourceExited => self.record.request.source_agent_uuid == agent,
            HandoffPhase::Admitted => self.record.request.target_agent_uuid == agent,
            _ => false,
        }
    }
}

impl CoreStore {
    pub(super) fn check_handoff_barrier(&self, node: &str, worktree: Option<&str>) -> Result<(), RpcError> {
        if self.state.handoffs.values().any(|h| {
            !matches!(h.record.phase, HandoffPhase::Completed | HandoffPhase::Failed)
                && (h.record.request.node_uuid == node || worktree == Some(h.record.request.worktree_uuid.as_str()))
        }) {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                "handoff holds a node or worktree barrier",
                "finish or recover the handoff",
            ));
        }
        Ok(())
    }

    fn update_handoff(&mut self, transaction: HandoffTransaction) {
        self.state.handoff_audit.push(HandoffAuditIntent {
            sequence: self.state.handoff_audit.len() as u64,
            record: transaction.record.clone(),
        });
        self.state.handoffs.insert(transaction.record.request.handoff_id.clone(), transaction);
    }

    pub fn tx_handoff_request(
        &mut self,
        record: HandoffAuditRecord,
        authority: &AuthorityStore,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        let req = &record.request;
        req.validate()?;
        if record.phase != HandoffPhase::Requested || record.actual_revision.is_some() || record.result.is_some() {
            return Err(RpcError::invalid_params("handoff must start in requested phase"));
        }
        if self.state.handoffs.contains_key(&req.handoff_id) {
            return Err(RpcError::invalid_params("handoff ID already exists"));
        }
        self.check_handoff_barrier(&req.node_uuid, Some(&req.worktree_uuid))?;
        authorize_handoff(
            req,
            authority,
            &record.source_grant_id,
            &record.target_grant_id,
            "code:write",
            &req.worktree_uuid,
            AuthorityDomain::ScopedGrant,
            now_ms,
        )?;
        for reference in &record.references {
            reference.authorize(authority, &req.target_agent_uuid, now_ms)?;
        }
        let node = self.state.nodes.get(&req.node_uuid).ok_or_else(|| not_found("node", &req.node_uuid))?;
        if node.revision != req.expected_revision {
            return Err(revision_conflict("node", &node.node_uuid, req.expected_revision, node.revision));
        }
        let source =
            self.state.agents.get(&req.source_agent_uuid).ok_or_else(|| not_found("agent", &req.source_agent_uuid))?;
        let target =
            self.state.agents.get(&req.target_agent_uuid).ok_or_else(|| not_found("agent", &req.target_agent_uuid))?;
        transition_handoff_release(node.state)?;
        if source.state != AgentState::Active
            || source.node_queue.len() != 1
            || !source.node_queue.first().is_some_and(|e| {
                e.node_uuid == node.node_uuid
                    && node
                        .queue_reservation
                        .as_ref()
                        .is_some_and(|r| r.agent_uuid == source.agent_uuid && r.admission_id == e.admission_id)
            })
            || source.worktree_uuid.as_deref() != Some(req.worktree_uuid.as_str())
            || self.state.worktree_bindings.get(&req.worktree_uuid) != Some(&source.agent_uuid)
            || !matches!(target.state, AgentState::Ready | AgentState::Idle)
            || !target.node_queue.is_empty()
            || target.terminal_address.is_some()
            || target.worktree_uuid.as_deref().is_some_and(|wt| wt != req.worktree_uuid)
        {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                "handoff source or target is not eligible",
                "inspect reservations, agent state and worktree binding",
            ));
        }
        let attempt = node.attempt;
        self.update_handoff(HandoffTransaction { record, attempt });
        Ok(())
    }

    pub fn tx_handoff_source_exited(&mut self, id: &str, node_uuid: &str, attempt: u32) -> Result<(), RpcError> {
        let mut h = self.state.handoffs.get(id).ok_or_else(|| not_found("handoff", id))?.clone();
        let node = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?;
        validate_handoff_intent(node, &h.record.request.node_uuid, attempt, id, &h.record.request.handoff_id)?;
        if h.attempt != attempt || h.record.phase != HandoffPhase::Requested {
            return Err(RpcError::new(
                KIND_STALE_INTENT,
                "stale handoff exit observation",
                "inspect the current handoff",
            ));
        }
        if node.revision != h.record.request.expected_revision {
            return Err(revision_conflict("node", node_uuid, h.record.request.expected_revision, node.revision));
        }
        h.record.phase = HandoffPhase::SourceExited;
        self.update_handoff(h);
        Ok(())
    }

    pub fn tx_handoff_release(
        &mut self,
        id: &str,
        expected_node_revision: u64,
        expected_agent_revision: u64,
    ) -> Result<(), RpcError> {
        let mut h = self.state.handoffs.get(id).ok_or_else(|| not_found("handoff", id))?.clone();
        let req = &h.record.request;
        let mut node = self.state.nodes.get(&req.node_uuid).ok_or_else(|| not_found("node", &req.node_uuid))?.clone();
        let mut source = self
            .state
            .agents
            .get(&req.source_agent_uuid)
            .ok_or_else(|| not_found("agent", &req.source_agent_uuid))?
            .clone();
        if node.revision != expected_node_revision || node.revision != req.expected_revision {
            return Err(revision_conflict("node", &node.node_uuid, expected_node_revision, node.revision));
        }
        if source.revision != expected_agent_revision {
            return Err(revision_conflict("agent", &source.agent_uuid, expected_agent_revision, source.revision));
        }
        validate_handoff_intent(&node, &req.node_uuid, h.attempt, id, &req.handoff_id)?;
        if h.record.phase != HandoffPhase::SourceExited
            || source.state != AgentState::Active
            || source.node_queue.len() != 1
            || !source.node_queue.first().is_some_and(|e| {
                e.node_uuid == node.node_uuid
                    && node
                        .queue_reservation
                        .as_ref()
                        .is_some_and(|r| r.agent_uuid == source.agent_uuid && r.admission_id == e.admission_id)
            })
            || self.state.worktree_bindings.get(&req.worktree_uuid) != Some(&source.agent_uuid)
        {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                "handoff release preconditions changed",
                "inspect the current holder",
            ));
        }
        node.state = transition_handoff_release(node.state)?.next_state;
        node.queue_reservation = None;
        node.revision = node.revision.saturating_add(1);
        source.node_queue.clear();
        source.worktree_uuid = None;
        source.state = AgentState::Retired;
        source.revision = source.revision.saturating_add(1);
        self.state.worktree_bindings.remove(&req.worktree_uuid);
        h.record.phase = HandoffPhase::Released;
        h.record.actual_revision = Some(node.revision);
        self.state.nodes.insert(node.node_uuid.clone(), node);
        self.state.agents.insert(source.agent_uuid.clone(), source);
        self.update_handoff(h);
        Ok(())
    }

    pub fn tx_handoff_cancel(&mut self, id: &str) -> Result<(), RpcError> {
        let mut h = self.state.handoffs.get(id).ok_or_else(|| not_found("handoff", id))?.clone();
        if h.record.phase != HandoffPhase::Requested {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                "handoff cannot be cancelled in this phase",
                "inspect or recover the handoff",
            ));
        }
        h.record.phase = HandoffPhase::Failed;
        h.record.result = Some("cancelled before release".into());
        self.update_handoff(h);
        Ok(())
    }

    pub fn tx_handoff_finish(
        &mut self,
        id: &str,
        node_uuid: &str,
        attempt: u32,
        started: bool,
    ) -> Result<(), RpcError> {
        let mut h = self.state.handoffs.get(id).ok_or_else(|| not_found("handoff", id))?.clone();
        let req = &h.record.request;
        let mut node = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?.clone();
        validate_handoff_intent(&node, &req.node_uuid, attempt, id, &req.handoff_id)?;
        let mut target = self
            .state
            .agents
            .get(&req.target_agent_uuid)
            .ok_or_else(|| not_found("agent", &req.target_agent_uuid))?
            .clone();
        if h.record.phase != HandoffPhase::Admitted
            || h.attempt != attempt
            || h.record.actual_revision != Some(node.revision)
            || target.state != AgentState::Active
            || target.node_queue.len() != 1
            || !target.node_queue.first().is_some_and(|e| {
                e.node_uuid == node.node_uuid
                    && node
                        .queue_reservation
                        .as_ref()
                        .is_some_and(|r| r.agent_uuid == target.agent_uuid && r.admission_id == e.admission_id)
            })
            || self.state.worktree_bindings.get(&req.worktree_uuid) != Some(&target.agent_uuid)
        {
            return Err(RpcError::new(KIND_STALE_INTENT, "stale handoff start result", "inspect the current handoff"));
        }
        if started {
            h.record.phase = HandoffPhase::Completed;
            h.record.result = Some("successor started".into());
        } else {
            node.state = transition_handoff_release(node.state)?.next_state;
            node.queue_reservation = None;
            node.revision = node.revision.saturating_add(1);
            target.node_queue.clear();
            target.worktree_uuid = None;
            target.state = AgentState::Idle;
            target.revision = target.revision.saturating_add(1);
            self.state.worktree_bindings.remove(&req.worktree_uuid);
            h.record.phase = HandoffPhase::Released;
            h.record.actual_revision = Some(node.revision);
            h.record.result = Some("successor start failed".into());
            self.state.nodes.insert(node.node_uuid.clone(), node);
            self.state.agents.insert(target.agent_uuid.clone(), target);
        }
        self.update_handoff(h);
        Ok(())
    }

    pub fn tx_handoff_admit(
        &mut self,
        id: &str,
        expected_node_revision: u64,
        expected_agent_revision: u64,
        admission_id: &str,
        authority: &AuthorityStore,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        let mut h = self.state.handoffs.get(id).ok_or_else(|| not_found("handoff", id))?.clone();
        let req = &h.record.request;
        let mut node = self.state.nodes.get(&req.node_uuid).ok_or_else(|| not_found("node", &req.node_uuid))?.clone();
        let mut target = self
            .state
            .agents
            .get(&req.target_agent_uuid)
            .ok_or_else(|| not_found("agent", &req.target_agent_uuid))?
            .clone();
        if node.revision != expected_node_revision {
            return Err(revision_conflict("node", &node.node_uuid, expected_node_revision, node.revision));
        }
        if target.revision != expected_agent_revision {
            return Err(revision_conflict("agent", &target.agent_uuid, expected_agent_revision, target.revision));
        }
        validate_handoff_intent(&node, &req.node_uuid, h.attempt, id, &req.handoff_id)?;
        authorize_handoff(
            req,
            authority,
            &h.record.source_grant_id,
            &h.record.target_grant_id,
            "code:write",
            &req.worktree_uuid,
            AuthorityDomain::ScopedGrant,
            now_ms,
        )?;
        for reference in &h.record.references {
            reference.authorize(authority, &req.target_agent_uuid, now_ms)?;
        }
        if h.record.phase != HandoffPhase::Released
            || h.record.actual_revision != Some(node.revision)
            || node.queue_reservation.is_some()
            || self.state.worktree_bindings.contains_key(&req.worktree_uuid)
            || !target.node_queue.is_empty()
            || !matches!(target.state, AgentState::Ready | AgentState::Idle)
            || target.terminal_address.is_some()
            || target.worktree_uuid.as_deref().is_some_and(|wt| wt != req.worktree_uuid)
            || admission_id.trim().is_empty()
        {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                "handoff admission preconditions changed",
                "inspect reservations and binding",
            ));
        }
        let ctx = NodeTransitionContext {
            queue_head_matches: true,
            queue_entry_token_matches: true,
            agent_ready_or_idle: true,
            queue_membership_count: 1,
            ..Default::default()
        };
        node.state = transition_handoff_resume(node.state, &ctx)?.next_state;
        node.queue_reservation =
            Some(QueueReservation { agent_uuid: target.agent_uuid.clone(), admission_id: admission_id.into() });
        node.revision = node.revision.saturating_add(1);
        target.node_queue.push(QueueEntry {
            node_uuid: node.node_uuid.clone(),
            admission_id: admission_id.into(),
            expected_attempt: node.attempt,
        });
        target.worktree_uuid = Some(req.worktree_uuid.clone());
        target.state = AgentState::Active;
        target.revision = target.revision.saturating_add(1);
        self.state.worktree_bindings.insert(req.worktree_uuid.clone(), target.agent_uuid.clone());
        h.record.phase = HandoffPhase::Admitted;
        h.record.result = None;
        h.record.actual_revision = Some(node.revision);
        self.state.nodes.insert(node.node_uuid.clone(), node);
        self.state.agents.insert(target.agent_uuid.clone(), target);
        self.update_handoff(h);
        Ok(())
    }
}
