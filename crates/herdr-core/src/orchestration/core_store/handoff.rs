use super::*;
use crate::orchestration::authority::{AuthorityDomain, AuthorityStore};
use crate::orchestration::core_sm::{
    AgentEvent, AgentTransitionContext, AgentWindowMode, KIND_PARENT_INTEGRITY, transition_agent,
    transition_handoff_release, transition_handoff_resume, validate_handoff_intent,
};
use crate::orchestration::handoff::{
    HandoffAuditIntent, HandoffAuditRecord, HandoffMode, HandoffPhase, authorize_handoff, mode_a_compatible,
};

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct HandoffTargetSpec {
    pub agent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_home: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
}

impl HandoffTargetSpec {
    pub fn validate(&self) -> Result<(), RpcError> {
        if self.agent.trim().is_empty() {
            return Err(RpcError::invalid_params("handoff target_spec.agent must be non-blank"));
        }
        for (label, value) in [
            ("model", &self.model),
            ("provider", &self.provider),
            ("account_home", &self.account_home),
        ] {
            if value.as_deref().is_some_and(|text| text.trim().is_empty()) {
                return Err(RpcError::invalid_params(format!(
                    "handoff target_spec.{label} must be non-blank when set"
                )));
            }
        }
        Ok(())
    }
}

fn default_target_state() -> AgentState {
    AgentState::Ready
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct HandoffTargetInit {
    pub role_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_agent_uuid: Option<String>,
    #[serde(default = "default_target_state")]
    pub state: AgentState,
    #[serde(default)]
    pub window_mode: AgentWindowMode,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HandoffLaunchState {
    PendingStart,
    Started,
    Failed,
    LaunchAmbiguous,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandoffLaunchObservation {
    Live,
    Absent,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HandoffLaunchRecovery {
    NoAction,
    AdoptExisting,
    SafeToRetryAfterFail,
    KeepAmbiguousBarrier,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct HandoffTransaction {
    pub record: HandoffAuditRecord,
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_spec: Option<HandoffTargetSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_state: Option<HandoffLaunchState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserved_terminal_id: Option<String>,
    /// What compact_control observed for a compact-mode handoff.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compact_outcome: Option<String>,
}

impl HandoffTransaction {
    pub(super) fn blocks_reconciliation(&self, agent: &str) -> bool {
        match self.record.phase {
            HandoffPhase::Requested | HandoffPhase::Compacting | HandoffPhase::SourceExited => {
                self.record.request.source_agent_uuid == agent
            }
            HandoffPhase::Admitted => self.record.request.target_agent_uuid == agent,
            _ => false,
        }
    }
}

fn admitted_target_valid(state: &CoreStateFile, h: &HandoffTransaction, node: &NodeRow, target: &AgentRow) -> bool {
    let req = &h.record.request;
    h.record.phase == HandoffPhase::Admitted
        && h.record.actual_revision == Some(node.revision)
        && target.state == AgentState::Active
        && target.node_queue.len() == 1
        && target.node_queue.first().is_some_and(|e| {
            e.node_uuid == node.node_uuid
                && node
                    .queue_reservation
                    .as_ref()
                    .is_some_and(|r| r.agent_uuid == target.agent_uuid && r.admission_id == e.admission_id)
        })
        && state.worktree_bindings.get(&req.worktree_uuid) == Some(&target.agent_uuid)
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
        self.tx_handoff_request_with_target(record, None, None, authority, now_ms)
    }

    pub fn tx_handoff_request_with_target(
        &mut self,
        record: HandoffAuditRecord,
        target_spec: Option<HandoffTargetSpec>,
        target_init: Option<HandoffTargetInit>,
        authority: &AuthorityStore,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        let mut record = record;
        record.request.validate()?;
        if let Some(spec) = &target_spec {
            spec.validate()?;
        }
        if record.mode != record.request.mode || record.source_session != record.request.source_session {
            return Err(RpcError::invalid_params("handoff audit mode and source_session must match the request"));
        }
        if record.phase != HandoffPhase::Requested || record.actual_revision.is_some() || record.result.is_some() {
            return Err(RpcError::invalid_params("handoff must start in requested phase"));
        }
        if record.request.mode == HandoffMode::FullSession
            && let Some(spec) = &target_spec
        {
            mode_a_compatible(&record.request.source_session, spec)?;
        }
        if record.request.mode == HandoffMode::Compact {
            record.phase = HandoffPhase::Compacting;
        }
        let req = &record.request;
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
        {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                "handoff source or target is not eligible",
                "inspect reservations, agent state and worktree binding",
            ));
        }
        let attempt = node.attempt;
        if let Some(init) = target_init {
            if self.state.agents.contains_key(&req.target_agent_uuid) {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    format!("target agent {} already exists", req.target_agent_uuid),
                    "omit target_init for an existing target or use a fresh target_agent_uuid",
                ));
            }
            if !matches!(init.state, AgentState::Ready | AgentState::Idle) {
                return Err(RpcError::invalid_params("handoff target_init.state must be ready or idle"));
            }
            validate_role_token(&init.role_token)?;
            if let Some(parent) = &init.parent_agent_uuid
                && (parent == &req.target_agent_uuid || !self.state.agents.contains_key(parent))
            {
                return Err(RpcError::new(
                    KIND_PARENT_INTEGRITY,
                    format!("handoff target {} references invalid parent_agent_uuid {parent}", req.target_agent_uuid),
                    "specify an existing parent_agent_uuid distinct from the target",
                ));
            }
            let handle = self.allocate_agent_handle(&init.role_token)?;
            let display_name = init.display_name.unwrap_or_else(|| handle.clone());
            self.insert_agent(AgentRow {
                agent_uuid: req.target_agent_uuid.clone(),
                handle,
                display_name,
                revision: 0,
                state: init.state,
                parent_agent_uuid: init.parent_agent_uuid,
                worktree_uuid: None,
                node_queue: Vec::new(),
                inbox: Vec::new(),
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: EnforcementState::Disabled,
                window_mode: init.window_mode,
                terminal_address: None,
                session: None,
            })?;
        } else {
            let target = self
                .state
                .agents
                .get(&req.target_agent_uuid)
                .ok_or_else(|| not_found("agent", &req.target_agent_uuid))?;
            if !matches!(target.state, AgentState::Ready | AgentState::Idle)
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
        }
        self.update_handoff(HandoffTransaction {
            record,
            attempt,
            target_spec,
            launch_state: None,
            reserved_terminal_id: None,
            compact_outcome: None,
        });
        Ok(())
    }

    pub fn tx_handoff_source_exited(&mut self, id: &str, node_uuid: &str, attempt: u32) -> Result<(), RpcError> {
        let mut h = self.state.handoffs.get(id).ok_or_else(|| not_found("handoff", id))?.clone();
        let node = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?;
        validate_handoff_intent(node, &h.record.request.node_uuid, attempt, id, &h.record.request.handoff_id)?;
        if h.attempt != attempt
            || !matches!(h.record.phase, HandoffPhase::Requested | HandoffPhase::Compacting)
        {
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
        let agent_transition = transition_agent(source.state, AgentEvent::Retire, &AgentTransitionContext::default())?;
        source.node_queue.clear();
        source.worktree_uuid = None;
        source.state = agent_transition.next_state;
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
        if !matches!(h.record.phase, HandoffPhase::Requested | HandoffPhase::Compacting) {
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

    /// Records what compact_control observed for a compact-mode handoff and
    /// writes a fallback summary onto the request; Unavailable fails the handoff.
    pub fn tx_handoff_compact_outcome(
        &mut self,
        id: &str,
        outcome: crate::orchestration::session_ops::CompactOutcome,
        summary: Option<&str>,
    ) -> Result<(), RpcError> {
        let mut h = self.state.handoffs.get(id).ok_or_else(|| not_found("handoff", id))?.clone();
        if h.record.phase != HandoffPhase::Compacting {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                "handoff is not compacting",
                "inspect the current handoff",
            ));
        }
        let name = match outcome {
            crate::orchestration::session_ops::CompactOutcome::Native => "native",
            crate::orchestration::session_ops::CompactOutcome::FallbackSummary => "fallback_summary",
            crate::orchestration::session_ops::CompactOutcome::Unavailable => "unavailable",
        };
        h.compact_outcome = Some(name.into());
        if outcome == crate::orchestration::session_ops::CompactOutcome::FallbackSummary
            && let Some(summary) = summary.filter(|text| !text.trim().is_empty())
        {
            h.record.request.summary = summary.to_string();
        }
        if outcome == crate::orchestration::session_ops::CompactOutcome::Unavailable {
            h.record.phase = HandoffPhase::Failed;
            h.record.result = Some("handoff_compact_unavailable".into());
        }
        self.update_handoff(h);
        Ok(())
    }

    pub fn tx_handoff_begin_launch(
        &mut self,
        id: &str,
        node_uuid: &str,
        attempt: u32,
        reserved_terminal_id: &str,
        target_spec: Option<HandoffTargetSpec>,
    ) -> Result<(), RpcError> {
        if reserved_terminal_id.trim().is_empty() {
            return Err(RpcError::invalid_params("reserved_terminal_id must be non-blank"));
        }
        if let Some(spec) = &target_spec {
            spec.validate()?;
        }
        let mut h = self.state.handoffs.get(id).ok_or_else(|| not_found("handoff", id))?.clone();
        let req = &h.record.request;
        let node = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?;
        validate_handoff_intent(node, &req.node_uuid, attempt, id, &req.handoff_id)?;
        let target =
            self.state.agents.get(&req.target_agent_uuid).ok_or_else(|| not_found("agent", &req.target_agent_uuid))?;
        if h.attempt != attempt || !admitted_target_valid(&self.state, &h, node, target) {
            return Err(RpcError::new(
                KIND_STALE_INTENT,
                "stale handoff launch intent",
                "inspect the current handoff",
            ));
        }
        if matches!(
            h.launch_state,
            Some(HandoffLaunchState::PendingStart | HandoffLaunchState::Started | HandoffLaunchState::LaunchAmbiguous)
        ) {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                "handoff launch is already pending, started, or ambiguous",
                "inspect runtime and holder registries before retrying",
            ));
        }
        if h.launch_state == Some(HandoffLaunchState::Failed)
            && h.reserved_terminal_id.as_deref() == Some(reserved_terminal_id)
        {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                "cannot reuse a failed reserved terminal ID for retry",
                "reserve a fresh terminal ID before retrying launch",
            ));
        }
        if let Some(spec) = target_spec {
            h.target_spec = Some(spec);
        }
        h.launch_state = Some(HandoffLaunchState::PendingStart);
        h.reserved_terminal_id = Some(reserved_terminal_id.to_owned());
        h.record.result = None;
        self.update_handoff(h);
        Ok(())
    }

    pub fn tx_handoff_mark_launch_ambiguous(
        &mut self,
        id: &str,
        node_uuid: &str,
        attempt: u32,
        reason: Option<String>,
    ) -> Result<(), RpcError> {
        let mut h = self.state.handoffs.get(id).ok_or_else(|| not_found("handoff", id))?.clone();
        let req = &h.record.request;
        let node = self.state.nodes.get(node_uuid).ok_or_else(|| not_found("node", node_uuid))?;
        validate_handoff_intent(node, &req.node_uuid, attempt, id, &req.handoff_id)?;
        let target =
            self.state.agents.get(&req.target_agent_uuid).ok_or_else(|| not_found("agent", &req.target_agent_uuid))?;
        if h.attempt != attempt || !admitted_target_valid(&self.state, &h, node, target) {
            return Err(RpcError::new(
                KIND_STALE_INTENT,
                "stale handoff launch ambiguity update",
                "inspect the current handoff",
            ));
        }
        if h.launch_state != Some(HandoffLaunchState::PendingStart) {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                "handoff launch can only become ambiguous from pending_start",
                "inspect the current launch state",
            ));
        }
        h.launch_state = Some(HandoffLaunchState::LaunchAmbiguous);
        h.record.result = reason.or_else(|| Some("successor launch outcome ambiguous".into()));
        self.update_handoff(h);
        Ok(())
    }

    pub fn reconcile_handoff_launch(
        &mut self,
        id: &str,
        observation: HandoffLaunchObservation,
    ) -> Result<HandoffLaunchRecovery, RpcError> {
        let mut h = self.state.handoffs.get(id).ok_or_else(|| not_found("handoff", id))?.clone();
        if h.record.phase != HandoffPhase::Admitted
            || !matches!(h.launch_state, Some(HandoffLaunchState::PendingStart | HandoffLaunchState::LaunchAmbiguous))
        {
            return Ok(HandoffLaunchRecovery::NoAction);
        }
        match observation {
            HandoffLaunchObservation::Live => {
                let mut target = self
                    .state
                    .agents
                    .get(&h.record.request.target_agent_uuid)
                    .ok_or_else(|| not_found("agent", &h.record.request.target_agent_uuid))?
                    .clone();
                if let Some(reserved) = h.reserved_terminal_id.as_deref() {
                    if target.terminal_address.as_deref().is_some_and(|addr| addr != reserved) {
                        return Err(RpcError::new(
                            KIND_RESERVATION_CONFLICT,
                            "target agent already references a different terminal address",
                            "inspect runtime and core state before adopting",
                        ));
                    }
                    if target.terminal_address.is_none() {
                        target.terminal_address = Some(reserved.to_owned());
                        target.revision = target.revision.saturating_add(1);
                        self.state.agents.insert(target.agent_uuid.clone(), target);
                    }
                }
                h.launch_state = Some(HandoffLaunchState::Started);
                h.record.result = Some("reserved terminal observed live on recovery".into());
                self.update_handoff(h);
                Ok(HandoffLaunchRecovery::AdoptExisting)
            }
            HandoffLaunchObservation::Absent => {
                h.launch_state = Some(HandoffLaunchState::Failed);
                h.record.result = Some("reserved terminal confirmed absent on recovery".into());
                self.update_handoff(h);
                Ok(HandoffLaunchRecovery::SafeToRetryAfterFail)
            }
            HandoffLaunchObservation::Unknown => {
                h.launch_state = Some(HandoffLaunchState::LaunchAmbiguous);
                h.record.result = Some("reserved terminal status unknown on recovery".into());
                self.update_handoff(h);
                Ok(HandoffLaunchRecovery::KeepAmbiguousBarrier)
            }
        }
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
        if h.attempt != attempt || !admitted_target_valid(&self.state, &h, &node, &target) {
            return Err(RpcError::new(KIND_STALE_INTENT, "stale handoff start result", "inspect the current handoff"));
        }
        if started {
            if h.launch_state == Some(HandoffLaunchState::Failed) {
                return Err(RpcError::new(
                    KIND_INVALID_TRANSITION,
                    "cannot complete handoff after a failed launch",
                    "retry with a fresh reserved terminal ID first",
                ));
            }
            if let Some(reserved) = h.reserved_terminal_id.as_deref() {
                if target.terminal_address.as_deref().is_some_and(|addr| addr != reserved) {
                    return Err(RpcError::new(
                        KIND_RESERVATION_CONFLICT,
                        "target agent already references a different terminal address",
                        "inspect runtime and core state before completing",
                    ));
                }
                if target.terminal_address.is_none() {
                    target.terminal_address = Some(reserved.to_owned());
                    target.revision = target.revision.saturating_add(1);
                    self.state.agents.insert(target.agent_uuid.clone(), target);
                }
            }
            h.launch_state = Some(HandoffLaunchState::Started);
            h.record.phase = HandoffPhase::Completed;
            h.record.result = Some("successor started".into());
        } else {
            if matches!(h.launch_state, Some(HandoffLaunchState::LaunchAmbiguous | HandoffLaunchState::Started)) {
                return Err(RpcError::new(
                    KIND_RESERVATION_CONFLICT,
                    "cannot release handoff while launch is ambiguous or started",
                    "verify runtime and holder registries before releasing",
                ));
            }
            node.state = transition_handoff_release(node.state)?.next_state;
            node.queue_reservation = None;
            node.revision = node.revision.saturating_add(1);
            target.node_queue.clear();
            target.worktree_uuid = None;
            target.state = AgentState::Idle;
            target.revision = target.revision.saturating_add(1);
            self.state.worktree_bindings.remove(&req.worktree_uuid);
            h.launch_state = Some(HandoffLaunchState::Failed);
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
        h.launch_state = None;
        h.reserved_terminal_id = None;
        self.state.nodes.insert(node.node_uuid.clone(), node);
        self.state.agents.insert(target.agent_uuid.clone(), target);
        self.update_handoff(h);
        Ok(())
    }
}
