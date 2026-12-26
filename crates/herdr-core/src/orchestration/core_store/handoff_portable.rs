use super::handoff::{admitted_target_valid, validate_portable_target_spec};
use super::{CoreStore, HandoffLaunchState, HandoffTargetSpec, not_found};
use crate::orchestration::core_sm::{
    AgentState, KIND_INVALID_TRANSITION, KIND_RESERVATION_CONFLICT, KIND_STALE_INTENT, transition_handoff_release,
    validate_handoff_intent,
};
use crate::orchestration::handoff::{HandoffMode, HandoffPhase};
use crate::orchestration::handoff_portable::{HandoffDelivery, HandoffDeliveryOutcome};
use crate::orchestration::role_adapters::SessionRef;
use crate::rpc::RpcError;

impl CoreStore {
    pub fn tx_handoff_begin_offline_launch(
        &mut self,
        id: &str,
        reserved_terminal_id: &str,
        target_spec: HandoffTargetSpec,
        target_session: SessionRef,
    ) -> Result<(), RpcError> {
        if reserved_terminal_id.trim().is_empty() {
            return Err(RpcError::invalid_params("reserved_terminal_id must be non-blank"));
        }
        target_spec.validate()?;
        validate_portable_target_spec(&target_spec)?;
        if target_session.agent != "pi" || target_session.native_session_id.trim().is_empty() {
            return Err(RpcError::invalid_params("portable target_session must be a fresh pi session reference"));
        }
        let mut h = self.state.handoffs.get(id).ok_or_else(|| not_found("handoff", id))?.clone();
        if !h.record.request.is_offline_portable() {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                "offline launch requires an offline conversation handoff",
                "inspect the handoff",
            ));
        }
        if h.record.phase != HandoffPhase::Requested || h.launch_state.is_some() {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                "offline handoff launch requires a requested handoff with no prior launch",
                "inspect the handoff",
            ));
        }
        let target = self
            .state
            .agents
            .get(&h.record.request.target_agent_uuid)
            .ok_or_else(|| not_found("agent", &h.record.request.target_agent_uuid))?
            .clone();
        if !matches!(target.state, AgentState::Ready | AgentState::Idle)
            || !target.node_queue.is_empty()
            || target.terminal_address.is_some()
            || target.worktree_uuid.is_some()
        {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                "offline handoff target is not eligible",
                "use a fresh target agent with no queue, worktree or terminal",
            ));
        }
        h.target_spec = Some(target_spec);
        h.portable
            .as_mut()
            .ok_or_else(|| RpcError::invalid_params("portable handoff has no portable state"))?
            .target_session = Some(target_session);
        h.launch_state = Some(HandoffLaunchState::PendingStart);
        h.reserved_terminal_id = Some(reserved_terminal_id.to_owned());
        h.record.phase = HandoffPhase::Admitted;
        h.record.result = None;
        self.update_handoff(h);
        Ok(())
    }

    pub fn tx_handoff_portable_started(
        &mut self,
        id: &str,
        node_uuid: Option<&str>,
        attempt: u32,
        reserved_terminal_id: &str,
        target_session: Option<SessionRef>,
    ) -> Result<(), RpcError> {
        let mut h = self.state.handoffs.get(id).ok_or_else(|| not_found("handoff", id))?.clone();
        if h.record.request.mode != HandoffMode::Portable {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                "portable launch completion requires portable mode",
                "inspect the handoff",
            ));
        }
        if h.record.phase != HandoffPhase::Admitted
            || h.launch_state != Some(HandoffLaunchState::PendingStart)
            || h.reserved_terminal_id.as_deref() != Some(reserved_terminal_id)
        {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                "portable launch is not pending at the reserved terminal",
                "inspect the current handoff",
            ));
        }
        let target = self
            .state
            .agents
            .get(&h.record.request.target_agent_uuid)
            .ok_or_else(|| not_found("agent", &h.record.request.target_agent_uuid))?
            .clone();
        if let Some(node_uuid) = node_uuid {
            if h.record.request.is_offline_portable() {
                return Err(RpcError::invalid_params("offline handoff has no target node"));
            }
            let req = &h.record.request;
            let request_node = req.node_uuid.as_deref().ok_or_else(|| {
                RpcError::new(KIND_INVALID_TRANSITION, "managed handoff requires a node", "inspect the handoff")
            })?;
            let node = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?;
            validate_handoff_intent(node, request_node, attempt, id, &req.handoff_id)?;
            if h.attempt != attempt || !admitted_target_valid(&self.state, &h, node, &target) {
                return Err(RpcError::new(
                    KIND_STALE_INTENT,
                    "stale portable handoff launch intent",
                    "inspect the current handoff",
                ));
            }
        } else if !h.record.request.is_offline_portable() || h.attempt != attempt {
            return Err(RpcError::new(
                KIND_STALE_INTENT,
                "stale offline portable handoff launch intent",
                "inspect the current handoff",
            ));
        }
        let mut target = target;
        if target.terminal_address.as_deref().is_some_and(|addr| addr != reserved_terminal_id) {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                "target agent already references a different terminal address",
                "inspect runtime and core state",
            ));
        }
        if let Some(session) = target_session {
            if session.agent != "pi" || session.native_session_id.trim().is_empty() {
                return Err(RpcError::invalid_params("portable target_session must reference pi"));
            }
            h.portable
                .as_mut()
                .ok_or_else(|| RpcError::invalid_params("portable handoff has no portable state"))?
                .target_session = Some(session);
        }
        if target.terminal_address.as_deref() != Some(reserved_terminal_id) {
            target.terminal_address = Some(reserved_terminal_id.to_owned());
            target.revision = target.revision.saturating_add(1);
            self.state.agents.insert(target.agent_uuid.clone(), target);
        }
        h.launch_state = Some(HandoffLaunchState::Started);
        h.record.result = None;
        self.update_handoff(h);
        Ok(())
    }

    pub fn tx_handoff_record_delivery(
        &mut self,
        id: &str,
        delivery: HandoffDelivery,
        target_session: Option<SessionRef>,
    ) -> Result<(), RpcError> {
        let mut h = self.state.handoffs.get(id).ok_or_else(|| not_found("handoff", id))?.clone();
        if h.record.request.mode != HandoffMode::Portable {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                "delivery outcome belongs to portable handoff",
                "inspect the handoff",
            ));
        }
        if h.record.phase != HandoffPhase::Admitted
            || !matches!(h.launch_state, Some(HandoffLaunchState::Started | HandoffLaunchState::PendingStart))
        {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                "portable handoff is not awaiting delivery confirmation",
                "inspect the current handoff",
            ));
        }
        if delivery.outcome == HandoffDeliveryOutcome::Delivered && (!delivery.sent || delivery.started != Some(true)) {
            return Err(RpcError::invalid_params("delivered outcome requires sent=true and started=true"));
        }
        if let Some(session) = target_session.clone() {
            h.portable
                .as_mut()
                .ok_or_else(|| RpcError::invalid_params("portable handoff has no portable state"))?
                .target_session = Some(session);
        }
        let portable =
            h.portable.as_mut().ok_or_else(|| RpcError::invalid_params("portable handoff has no portable state"))?;
        portable.delivery = Some(delivery.clone());
        let mut target = self
            .state
            .agents
            .get(&h.record.request.target_agent_uuid)
            .ok_or_else(|| not_found("agent", &h.record.request.target_agent_uuid))?
            .clone();
        if delivery.outcome == HandoffDeliveryOutcome::Delivered {
            let Some(session) = h.portable.as_ref().and_then(|portable| portable.target_session.clone()) else {
                return Err(RpcError::invalid_params("delivered portable handoff requires a target session reference"));
            };
            target.session = Some(session);
            target.revision = target.revision.saturating_add(1);
            self.state.agents.insert(target.agent_uuid.clone(), target);
            h.record.phase = HandoffPhase::Completed;
            h.record.result = Some("portable handoff delivered".into());
            h.launch_state = Some(HandoffLaunchState::Started);
            self.update_handoff(h);
            return Ok(());
        }
        if let Some(node_uuid) = h.record.request.node_uuid.clone() {
            let mut node = self.state.nodes.get(&node_uuid).ok_or_else(|| not_found("node", &node_uuid))?.clone();
            node.state = transition_handoff_release(node.state)?.next_state;
            node.queue_reservation = None;
            node.revision = node.revision.saturating_add(1);
            if let Some(worktree_uuid) = h.record.request.worktree_uuid.as_deref() {
                self.state.worktree_bindings.remove(worktree_uuid);
            }
            h.record.actual_revision = Some(node.revision);
            self.state.nodes.insert(node.node_uuid.clone(), node);
        }
        target.node_queue.clear();
        target.worktree_uuid = None;
        target.terminal_address = None;
        target.state = AgentState::Idle;
        target.revision = target.revision.saturating_add(1);
        self.state.agents.insert(target.agent_uuid.clone(), target);
        h.record.phase = HandoffPhase::Failed;
        h.record.result = delivery.reason.clone().or_else(|| {
            Some(match delivery.outcome {
                HandoffDeliveryOutcome::Unconfirmed => "portable handoff delivery unconfirmed".into(),
                HandoffDeliveryOutcome::Failed => "portable handoff delivery failed".into(),
                HandoffDeliveryOutcome::Delivered => "portable handoff delivered".into(),
            })
        });
        h.launch_state = Some(HandoffLaunchState::Failed);
        self.update_handoff(h);
        Ok(())
    }
}
