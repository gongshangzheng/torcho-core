//! Pure three-entity core state machine (`Node`, `Agent`, `Group`), immutable
//! `parent_agent_uuid` tree validator, and collaboration-selection signal
//! evaluator. Contains no IO, clocks, process spawning, or production callers.

use crate::orchestration::decision_tree::DecisionCursor;
use crate::orchestration::role_adapters::SessionRef;
use crate::orchestration::sandbox::EnforcementState;
use crate::orchestration::types::{RecoveryOwner, WaitOwner, WaitReason, WakeDraft};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const KIND_INVALID_TRANSITION: &str = "invalid_transition";
pub const KIND_REVISION_CONFLICT: &str = "revision_conflict";
pub const KIND_RESERVATION_CONFLICT: &str = "reservation_conflict";
pub const KIND_STALE_INTENT: &str = "stale_intent";
pub const KIND_ACCEPTANCE_REQUIRED: &str = "acceptance_required";
pub const KIND_OWNER_REQUIRED: &str = "owner_required";
pub const KIND_PARENT_INTEGRITY: &str = "parent_integrity_error";
pub const KIND_SELF_VERIFICATION_DENIED: &str = crate::orchestration::authority::KIND_SELF_VERIFICATION_DENIED;
pub const KIND_DECISION_PENDING: &str = "decision_pending";

fn invalid_transition(entity: &str, state: &str, event: &str) -> RpcError {
    RpcError::new(
        KIND_INVALID_TRANSITION,
        format!("{entity} cannot apply event {event} in state {state}"),
        "inspect current state and revision before submitting a legal event",
    )
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum NodeState {
    Pending,
    Ready,
    Active,
    Waiting,
    Verifying,
    Completed,
    Failed,
    Cancelled,
}

impl NodeState {
    pub const ALL: [NodeState; 8] = [
        NodeState::Pending,
        NodeState::Ready,
        NodeState::Active,
        NodeState::Waiting,
        NodeState::Verifying,
        NodeState::Completed,
        NodeState::Failed,
        NodeState::Cancelled,
    ];

    pub fn name(self) -> &'static str {
        match self {
            NodeState::Pending => "pending",
            NodeState::Ready => "ready",
            NodeState::Active => "active",
            NodeState::Waiting => "waiting",
            NodeState::Verifying => "verifying",
            NodeState::Completed => "completed",
            NodeState::Failed => "failed",
            NodeState::Cancelled => "cancelled",
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, NodeState::Completed | NodeState::Failed | NodeState::Cancelled)
    }
}

/// Core `Node` events. `Retry` is intentionally absent from this contract.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum NodeEvent {
    DependenciesSatisfied,
    Activate,
    Block,
    SignalReady,
    NormalTurnEnd,
    DeterministicCompleted,
    VerificationPassed,
    HumanPause,
    RequirementsChanged,
    Fail,
    Cancel,
    ExecutorLost,
    ClaimBoardClaim,
    HandoffRelease,
    SettleLive,
}

impl NodeEvent {
    pub const ALL: [NodeEvent; 15] = [
        NodeEvent::DependenciesSatisfied,
        NodeEvent::Activate,
        NodeEvent::Block,
        NodeEvent::SignalReady,
        NodeEvent::NormalTurnEnd,
        NodeEvent::DeterministicCompleted,
        NodeEvent::VerificationPassed,
        NodeEvent::HumanPause,
        NodeEvent::RequirementsChanged,
        NodeEvent::Fail,
        NodeEvent::Cancel,
        NodeEvent::ExecutorLost,
        NodeEvent::ClaimBoardClaim,
        NodeEvent::HandoffRelease,
        NodeEvent::SettleLive,
    ];

    pub fn name(self) -> &'static str {
        match self {
            NodeEvent::DependenciesSatisfied => "dependencies_satisfied",
            NodeEvent::Activate => "activate",
            NodeEvent::Block => "block",
            NodeEvent::SignalReady => "signal_ready",
            NodeEvent::NormalTurnEnd => "normal_turn_end",
            NodeEvent::DeterministicCompleted => "deterministic_completed",
            NodeEvent::VerificationPassed => "verification_passed",
            NodeEvent::HumanPause => "human_pause",
            NodeEvent::RequirementsChanged => "requirements_changed",
            NodeEvent::Fail => "fail",
            NodeEvent::Cancel => "cancel",
            NodeEvent::ExecutorLost => "executor_lost",
            NodeEvent::ClaimBoardClaim => "claim_board_claim",
            NodeEvent::HandoffRelease => "handoff_release",
            NodeEvent::SettleLive => "settle_live",
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct QueueReservation {
    pub agent_uuid: String,
    pub admission_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NodeWaitInfo {
    pub wait_cause: WaitReason,
    pub wait_detail: String,
    pub wait_owner: WaitOwner,
    pub release_event: String,
    pub return_point: String,
    pub resume_state: ResumeState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs_you_id: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResumeState {
    Pending,
    Ready,
    Active,
    Verifying,
}

impl ResumeState {
    pub fn from_node_state(state: NodeState) -> Result<Self, RpcError> {
        match state {
            NodeState::Pending => Ok(Self::Pending),
            NodeState::Ready => Ok(Self::Ready),
            NodeState::Active => Ok(Self::Active),
            NodeState::Verifying => Ok(Self::Verifying),
            _ => Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("node state {} cannot enter Waiting", state.name()),
                "resume only nodes in Pending, Ready, Active, or Verifying",
            )),
        }
    }

    pub fn node_state(self) -> NodeState {
        match self {
            Self::Pending => NodeState::Pending,
            Self::Ready => NodeState::Ready,
            Self::Active => NodeState::Active,
            Self::Verifying => NodeState::Verifying,
        }
    }
}

impl NodeWaitInfo {
    pub fn validate(&self) -> Result<(), RpcError> {
        self.wait_owner.validate()?;
        if self.release_event != "signal_ready" && self.release_event != "cancel" {
            return Err(RpcError::invalid_params("release_event must be signal_ready or cancel"));
        }
        if self.return_point.trim().is_empty() {
            return Err(RpcError::invalid_params("return_point must not be blank"));
        }
        let valid_owner = match self.wait_cause {
            WaitReason::PausedByHuman => matches!(self.wait_owner, WaitOwner::Human(_)),
            WaitReason::OrphanedObserved => matches!(self.wait_owner, WaitOwner::RecoveryOwner(_)),
            WaitReason::NeedsAuthority
            | WaitReason::DecisionPending
            | WaitReason::NeedsInfo
            | WaitReason::NeedsSignoff => {
                matches!(self.wait_owner, WaitOwner::Human(_) | WaitOwner::Agent(_))
            }
        };
        if !valid_owner {
            return Err(RpcError::invalid_params(format!(
                "wait_owner is not valid for wait_cause {}",
                self.wait_cause.as_str()
            )));
        }
        if self.wait_cause == WaitReason::OrphanedObserved && self.release_event != "cancel" {
            return Err(RpcError::invalid_params("orphaned_observed waits release only by cancel"));
        }
        if self.wait_cause != WaitReason::OrphanedObserved && self.release_event == "cancel" {
            return Err(RpcError::invalid_params("only orphaned_observed waits use release_event cancel"));
        }
        Ok(())
    }

    pub fn wait_id(&self, node_uuid: &str) -> String {
        self.needs_you_id
            .clone()
            .unwrap_or_else(|| format!("wait:{node_uuid}:{}:{}", self.wait_cause.as_str(), self.return_point))
    }

    pub fn reason_label(&self) -> String {
        if self.wait_detail.trim().is_empty() {
            self.wait_cause.as_str().to_string()
        } else {
            format!("{}: {}", self.wait_cause.as_str(), self.wait_detail)
        }
    }

    pub fn recovery_owner(value: RecoveryOwner) -> WaitOwner {
        WaitOwner::RecoveryOwner(value)
    }
}

/// Typed cause recorded when a Node enters `Waiting`.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ParkCause {
    HolderLost,
    StoppedByRestart,
    NoTerminalToAdopt,
    LineDisconnected,
    OrphanedObserved,
    Other,
    #[default]
    Unspecified,
}

impl ParkCause {
    pub fn name(&self) -> &'static str {
        match self {
            ParkCause::HolderLost => "holder_lost",
            ParkCause::StoppedByRestart => "stopped_by_restart",
            ParkCause::NoTerminalToAdopt => "no_terminal_to_adopt",
            ParkCause::LineDisconnected => "line_disconnected",
            ParkCause::OrphanedObserved => "orphaned_observed",
            ParkCause::Other => "other",
            ParkCause::Unspecified => "unspecified",
        }
    }

    pub fn is_unknown_exit(&self) -> bool {
        matches!(
            self,
            ParkCause::HolderLost
                | ParkCause::StoppedByRestart
                | ParkCause::NoTerminalToAdopt
                | ParkCause::LineDisconnected
        )
    }
}

pub const MAX_NODE_TITLE_CHARS: usize = 120;
pub const MAX_NODE_SUMMARY_CHARS: usize = 1024;

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum NodeKind {
    Root,
    Task,
    Prompt,
    Verify,
    Command,
    Decision,
}

impl NodeKind {
    pub const ALL: [NodeKind; 6] =
        [NodeKind::Root, NodeKind::Task, NodeKind::Prompt, NodeKind::Verify, NodeKind::Command, NodeKind::Decision];

    pub fn name(self) -> &'static str {
        match self {
            NodeKind::Root => "root",
            NodeKind::Task => "task",
            NodeKind::Prompt => "prompt",
            NodeKind::Verify => "verify",
            NodeKind::Command => "command",
            NodeKind::Decision => "decision",
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeEdgeKind {
    Spawned,
    Verifies,
    RetryOf,
    Supersedes,
    DependsOn,
    HandedOffTo,
}

impl RuntimeEdgeKind {
    pub const ALL: [RuntimeEdgeKind; 6] = [
        RuntimeEdgeKind::Spawned,
        RuntimeEdgeKind::Verifies,
        RuntimeEdgeKind::RetryOf,
        RuntimeEdgeKind::Supersedes,
        RuntimeEdgeKind::DependsOn,
        RuntimeEdgeKind::HandedOffTo,
    ];

    pub fn name(self) -> &'static str {
        match self {
            RuntimeEdgeKind::Spawned => "spawned",
            RuntimeEdgeKind::Verifies => "verifies",
            RuntimeEdgeKind::RetryOf => "retry_of",
            RuntimeEdgeKind::Supersedes => "supersedes",
            RuntimeEdgeKind::DependsOn => "depends_on",
            RuntimeEdgeKind::HandedOffTo => "handed_off_to",
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RuntimeEdge {
    pub edge_uuid: String,
    pub kind: RuntimeEdgeKind,
    pub from_node_uuid: String,
    pub to_node_uuid: String,
    pub created_ms: u64,
    pub origin: String,
}

pub fn validate_node_title(raw: &str) -> Result<String, RpcError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(RpcError::invalid_params("node title must not be empty"));
    }
    if trimmed.chars().any(char::is_control) {
        return Err(RpcError::invalid_params("node title must be a single line without control characters"));
    }
    if trimmed.chars().count() > MAX_NODE_TITLE_CHARS {
        return Err(RpcError::invalid_params(format!("node title exceeds {MAX_NODE_TITLE_CHARS} characters")));
    }
    Ok(trimmed.to_string())
}

pub fn validate_node_summary(raw: &str) -> Result<String, RpcError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(RpcError::invalid_params("node summary must not be empty"));
    }
    if trimmed.chars().count() > MAX_NODE_SUMMARY_CHARS {
        return Err(RpcError::invalid_params(format!("node summary exceeds {MAX_NODE_SUMMARY_CHARS} characters")));
    }
    Ok(trimmed.to_string())
}

fn fallback_single_line(raw: &str, max_chars: usize) -> String {
    let first_non_empty = raw.lines().map(str::trim).find(|line| !line.is_empty()).unwrap_or("");
    let mut out = String::new();
    for word in first_non_empty.split_whitespace() {
        let cleaned: String = word.chars().filter(|c| !c.is_control()).collect();
        if cleaned.is_empty() {
            continue;
        }
        if !out.is_empty() {
            out.push(' ');
        }
        out.push_str(&cleaned);
    }
    out.chars().take(max_chars).collect::<String>().trim().to_string()
}

pub fn normalize_node_metadata(
    kind: NodeKind,
    explicit_title: Option<&str>,
    explicit_summary: Option<&str>,
    fallback_title: &str,
    fallback_summary: &str,
) -> Result<(String, String), RpcError> {
    let title = match explicit_title {
        Some(raw) if !raw.trim().is_empty() => validate_node_title(raw)?,
        _ => {
            let candidate = fallback_single_line(fallback_title, MAX_NODE_TITLE_CHARS);
            if candidate.is_empty() { kind.name().to_string() } else { candidate }
        }
    };
    let summary = match explicit_summary {
        Some(raw) if !raw.trim().is_empty() => validate_node_summary(raw)?,
        _ => {
            let candidate: String = fallback_summary.trim().chars().take(MAX_NODE_SUMMARY_CHARS).collect();
            let candidate = candidate.trim();
            if candidate.is_empty() { title.clone() } else { candidate.to_string() }
        }
    };
    Ok((title, summary))
}

/// Core `Node` row. Carries `attempt`, intentionally omitting `generation`.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct NodeRow {
    pub node_uuid: String,
    pub handle: String,
    pub node_kind: NodeKind,
    pub title: String,
    pub summary: String,
    pub revision: u64,
    pub state: NodeState,
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_reservation: Option<QueueReservation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<NodeWaitInfo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub park_cause: Option<ParkCause>,
    #[serde(default)]
    pub code_writers: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deterministic_receipt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_cursor: Option<DecisionCursor>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PromptSettlement {
    pub turn_key_matches: bool,
    pub normal_turn_end: bool,
    pub final_message_captured: bool,
    pub return_recorded: bool,
    pub delivery_key: Option<String>,
    pub pending_wait: bool,
}

impl PromptSettlement {
    pub fn ready(&self) -> bool {
        self.turn_key_matches
            && self.normal_turn_end
            && self.final_message_captured
            && self.return_recorded
            && self.delivery_key.as_deref().is_some_and(|key| !key.trim().is_empty())
            && !self.pending_wait
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct NodeTransitionContext {
    pub node_kind: Option<NodeKind>,
    pub actor_agent_uuid: Option<String>,
    pub queue_head_matches: bool,
    pub queue_entry_token_matches: bool,
    pub claim_board_valid: bool,
    pub agent_ready_or_idle: bool,
    pub queue_membership_count: usize,
    pub wait_info: Option<NodeWaitInfo>,
    pub release_condition_revalidated: bool,
    pub release_record_matches: bool,
    pub cancel_outranks_resume: bool,
    pub wake: Option<WakeDraft>,
    pub deterministic_receipt: Option<String>,
    pub settle_live_allowed: bool,
    pub prompt_settlement: Option<PromptSettlement>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeTransition {
    pub next_state: NodeState,
    pub increment_attempt: bool,
    pub emit_head_ended: bool,
    pub emit_remove_queued_node: bool,
    pub clear_wait: bool,
    pub record_receipt: bool,
}

pub fn transition_node(
    state: NodeState,
    event: NodeEvent,
    ctx: &NodeTransitionContext,
) -> Result<NodeTransition, RpcError> {
    let stay = |next_state| NodeTransition {
        next_state,
        increment_attempt: false,
        emit_head_ended: false,
        emit_remove_queued_node: false,
        clear_wait: false,
        record_receipt: false,
    };
    let block_from =
        matches!(state, NodeState::Ready | NodeState::Active | NodeState::Verifying) && event == NodeEvent::Block;
    let pause_from = matches!(state, NodeState::Pending | NodeState::Ready | NodeState::Active | NodeState::Verifying)
        && matches!(event, NodeEvent::HumanPause | NodeEvent::RequirementsChanged);
    if block_from || pause_from {
        let wait_info = ctx.wait_info.as_ref().ok_or_else(|| invalid_transition("node", state.name(), event.name()))?;
        wait_info.validate()?;
        if wait_info.resume_state.node_state() != state {
            return Err(invalid_transition("node", state.name(), event.name()));
        }
        let is_pause_event = matches!(event, NodeEvent::HumanPause | NodeEvent::RequirementsChanged);
        let is_pause_cause = matches!(wait_info.wait_cause, WaitReason::PausedByHuman);
        if is_pause_event != is_pause_cause {
            return Err(invalid_transition("node", state.name(), event.name()));
        }
        return Ok(stay(NodeState::Waiting));
    }
    match (state, event) {
        (NodeState::Pending, NodeEvent::DependenciesSatisfied) => Ok(stay(NodeState::Ready)),
        (NodeState::Pending, NodeEvent::Cancel) => Ok(stay(NodeState::Cancelled)),
        (NodeState::Ready, NodeEvent::Activate) => {
            if !ctx.queue_head_matches
                || !ctx.queue_entry_token_matches
                || !ctx.agent_ready_or_idle
                || ctx.queue_membership_count != 1
            {
                return Err(invalid_transition("node", state.name(), event.name()));
            }
            Ok(NodeTransition { next_state: NodeState::Active, increment_attempt: true, ..stay(NodeState::Active) })
        }
        (NodeState::Ready, NodeEvent::Cancel) => {
            if ctx.queue_membership_count > 1 {
                return Err(invalid_transition("node", state.name(), event.name()));
            }
            Ok(NodeTransition {
                next_state: NodeState::Cancelled,
                emit_remove_queued_node: ctx.queue_membership_count == 1,
                ..stay(NodeState::Cancelled)
            })
        }
        (NodeState::Active, NodeEvent::NormalTurnEnd) => {
            if ctx.node_kind == Some(NodeKind::Prompt) {
                if !ctx.prompt_settlement.as_ref().is_some_and(PromptSettlement::ready) {
                    return Err(invalid_transition("node", state.name(), event.name()));
                }
                Ok(NodeTransition {
                    next_state: NodeState::Completed,
                    emit_head_ended: true,
                    ..stay(NodeState::Completed)
                })
            } else if ctx.prompt_settlement.is_some() {
                Err(invalid_transition("node", state.name(), event.name()))
            } else {
                Ok(stay(NodeState::Verifying))
            }
        }
        (NodeState::Active, NodeEvent::DeterministicCompleted) => {
            if ctx.deterministic_receipt.as_deref().is_none_or(|s| s.trim().is_empty()) {
                return Err(invalid_transition("node", state.name(), event.name()));
            }
            Ok(NodeTransition { next_state: NodeState::Verifying, record_receipt: true, ..stay(NodeState::Verifying) })
        }
        (NodeState::Active, NodeEvent::Fail) => {
            Ok(NodeTransition { next_state: NodeState::Failed, emit_head_ended: true, ..stay(NodeState::Failed) })
        }
        (NodeState::Active, NodeEvent::Cancel) => {
            Ok(NodeTransition { next_state: NodeState::Cancelled, emit_head_ended: true, ..stay(NodeState::Cancelled) })
        }
        (NodeState::Active, NodeEvent::ExecutorLost) => {
            if !ctx.queue_entry_token_matches {
                return Err(RpcError::new(
                    KIND_STALE_INTENT,
                    "ExecutorLost intent token does not match current Node execution",
                    "ignore stale intent without mutating Node state",
                ));
            }
            Ok(NodeTransition { next_state: NodeState::Ready, increment_attempt: true, ..stay(NodeState::Ready) })
        }
        (NodeState::Active, NodeEvent::HandoffRelease) => Ok(stay(NodeState::Ready)),
        (NodeState::Active, NodeEvent::SettleLive) => {
            if !ctx.settle_live_allowed {
                return Err(invalid_transition("node", state.name(), event.name()));
            }
            Ok(stay(NodeState::Completed))
        }
        (NodeState::Ready, NodeEvent::ClaimBoardClaim) => {
            if !ctx.claim_board_valid {
                return Err(invalid_transition("node", state.name(), event.name()));
            }
            Ok(stay(NodeState::Ready))
        }
        (NodeState::Waiting, NodeEvent::SignalReady) => {
            if !ctx.release_condition_revalidated || !ctx.release_record_matches || ctx.cancel_outranks_resume {
                return Err(invalid_transition("node", state.name(), event.name()));
            }
            let resume =
                ctx.wait_info.as_ref().ok_or_else(|| invalid_transition("node", state.name(), event.name()))?;
            resume.validate()?;
            if resume.release_event != "signal_ready" || resume.wait_cause == WaitReason::OrphanedObserved {
                return Err(invalid_transition("node", state.name(), event.name()));
            }
            let next = resume.resume_state.node_state();
            Ok(NodeTransition { next_state: next, clear_wait: true, ..stay(next) })
        }
        (NodeState::Waiting, NodeEvent::HumanPause | NodeEvent::RequirementsChanged) => {
            let wait_info =
                ctx.wait_info.as_ref().ok_or_else(|| invalid_transition("node", state.name(), event.name()))?;
            wait_info.validate()?;
            if wait_info.wait_cause != WaitReason::PausedByHuman {
                return Err(invalid_transition("node", state.name(), event.name()));
            }
            Ok(stay(NodeState::Waiting))
        }
        (NodeState::Waiting, NodeEvent::Cancel) => Ok(NodeTransition {
            next_state: NodeState::Cancelled,
            emit_head_ended: true,
            clear_wait: true,
            ..stay(NodeState::Cancelled)
        }),
        (NodeState::Verifying, NodeEvent::VerificationPassed) => {
            if ctx.actor_agent_uuid.as_deref().is_none_or(|s| s.trim().is_empty()) {
                return Err(invalid_transition("node", state.name(), event.name()));
            }
            Ok(NodeTransition { next_state: NodeState::Completed, emit_head_ended: true, ..stay(NodeState::Completed) })
        }
        (NodeState::Verifying, NodeEvent::Fail) => {
            Ok(NodeTransition { next_state: NodeState::Failed, emit_head_ended: true, ..stay(NodeState::Failed) })
        }
        (NodeState::Verifying, NodeEvent::Cancel) => {
            Ok(NodeTransition { next_state: NodeState::Cancelled, emit_head_ended: true, ..stay(NodeState::Cancelled) })
        }
        _ => Err(invalid_transition("node", state.name(), event.name())),
    }
}

pub fn validate_handoff_intent(
    row: &NodeRow,
    node_uuid: &str,
    attempt: u32,
    token: &str,
    current_token: &str,
) -> Result<(), RpcError> {
    if row.node_uuid != node_uuid || row.attempt != attempt || token.is_empty() || token != current_token {
        return Err(RpcError::new(
            KIND_STALE_INTENT,
            "handoff intent does not match current Node execution",
            "ignore stale intent without mutating Node state",
        ));
    }
    Ok(())
}

pub fn transition_handoff_release(state: NodeState) -> Result<NodeTransition, RpcError> {
    if state != NodeState::Active {
        return Err(invalid_transition("node", state.name(), "handoff_release"));
    }
    Ok(NodeTransition {
        next_state: NodeState::Ready,
        increment_attempt: false,
        emit_head_ended: false,
        emit_remove_queued_node: false,
        clear_wait: false,
        record_receipt: false,
    })
}

pub fn transition_handoff_resume(state: NodeState, ctx: &NodeTransitionContext) -> Result<NodeTransition, RpcError> {
    let mut transition = transition_node(state, NodeEvent::Activate, ctx)?;
    transition.increment_attempt = false;
    Ok(transition)
}

/// Applies `transition_node` with no-self-verification enforced against `row.code_writers`.
pub fn apply_node_event(
    row: &mut NodeRow,
    event: NodeEvent,
    ctx: &NodeTransitionContext,
) -> Result<NodeTransition, RpcError> {
    if event == NodeEvent::VerificationPassed
        && row.state == NodeState::Verifying
        && let Some(actor) = ctx.actor_agent_uuid.as_deref()
        && row.code_writers.contains(actor)
    {
        return Err(RpcError::new(
            KIND_SELF_VERIFICATION_DENIED,
            format!("agent {actor} wrote code for node {} and cannot sign VerificationPassed", row.node_uuid),
            "route VerificationPassed to an independent principal with matching grant",
        ));
    }
    reject_unresolved_decision_cursor(row, event)?;
    let mut effective_ctx = ctx.clone();
    if row.state == NodeState::Waiting && event == NodeEvent::SignalReady && effective_ctx.wait_info.is_none() {
        effective_ctx.wait_info = row.wait.clone();
    }
    effective_ctx.node_kind = Some(row.node_kind);
    let tr = transition_node(row.state, event, &effective_ctx)?;
    row.state = tr.next_state;
    if tr.increment_attempt {
        row.attempt = row.attempt.saturating_add(1);
    }
    if matches!(event, NodeEvent::Block | NodeEvent::HumanPause | NodeEvent::RequirementsChanged) {
        row.wait = ctx.wait_info.clone();
    } else if tr.clear_wait || event == NodeEvent::Cancel {
        row.wait = None;
    }
    if tr.record_receipt {
        row.deterministic_receipt = ctx.deterministic_receipt.clone();
    }
    if event == NodeEvent::Cancel || (row.decision_cursor.is_some() && row.state != NodeState::Waiting) {
        row.decision_cursor = None;
    }
    row.revision = row.revision.saturating_add(1);
    Ok(tr)
}

pub(crate) fn reject_unresolved_decision_cursor(row: &NodeRow, event: NodeEvent) -> Result<(), RpcError> {
    if row.decision_cursor.is_some() && !matches!(event, NodeEvent::Cancel | NodeEvent::Fail) {
        return Err(RpcError::new(
            KIND_DECISION_PENDING,
            format!("node {} has an unresolved decision cursor and cannot apply event {}", row.node_uuid, event.name()),
            "answer the current decision question or wait for its exit before advancing the node",
        ));
    }
    Ok(())
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum AgentState {
    Ready,
    Idle,
    Active,
    Failed,
    Retired,
}

impl AgentState {
    pub const ALL: [AgentState; 5] =
        [AgentState::Ready, AgentState::Idle, AgentState::Active, AgentState::Failed, AgentState::Retired];

    pub fn name(self) -> &'static str {
        match self {
            AgentState::Ready => "ready",
            AgentState::Idle => "idle",
            AgentState::Active => "active",
            AgentState::Failed => "failed",
            AgentState::Retired => "retired",
        }
    }

    /// `Retired` is the sole terminal state; `Failed` keeps its outgoing exits.
    pub fn is_terminal(self) -> bool {
        self == AgentState::Retired
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum AgentEvent {
    EnqueueNode,
    RemoveQueuedNode,
    DispatchStart,
    HeadEnded,
    Retire,
    RuntimeFailed,
    SettleLive,
}

impl AgentEvent {
    pub const ALL: [AgentEvent; 7] = [
        AgentEvent::EnqueueNode,
        AgentEvent::RemoveQueuedNode,
        AgentEvent::DispatchStart,
        AgentEvent::HeadEnded,
        AgentEvent::Retire,
        AgentEvent::RuntimeFailed,
        AgentEvent::SettleLive,
    ];

    pub fn name(self) -> &'static str {
        match self {
            AgentEvent::EnqueueNode => "enqueue_node",
            AgentEvent::RemoveQueuedNode => "remove_queued_node",
            AgentEvent::DispatchStart => "dispatch_start",
            AgentEvent::HeadEnded => "head_ended",
            AgentEvent::Retire => "retire",
            AgentEvent::RuntimeFailed => "runtime_failed",
            AgentEvent::SettleLive => "settle_live",
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AgentWindowMode {
    /// Replaces the 2026-12-14 default-headless convention: spawned Subagents are visible by default.
    #[default]
    Visible,
    Headless,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct QueueEntry {
    pub node_uuid: String,
    pub admission_id: String,
    pub expected_attempt: u32,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct AgentRow {
    pub agent_uuid: String,
    pub handle: String,
    pub display_name: String,
    pub revision: u64,
    pub state: AgentState,
    /// Immutable first-class parent pointer; `None` only for root agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
    #[serde(default)]
    pub node_queue: Vec<QueueEntry>,
    #[serde(default)]
    pub inbox: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_retention_intent_key: Option<(String, String)>,
    #[serde(default)]
    pub revocation_epoch: u64,
    #[serde(default = "default_enforcement_state")]
    pub sandbox_state: EnforcementState,
    #[serde(default)]
    pub window_mode: AgentWindowMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_address: Option<String>,
    /// Native session identity written by dispatch and `--fork` dispatch; read-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<SessionRef>,
}

impl AgentRow {
    pub fn validate_session(&self) -> Result<(), RpcError> {
        match &self.session {
            Some(session) => session.validate(),
            None => Ok(()),
        }
    }
}

fn default_enforcement_state() -> EnforcementState {
    EnforcementState::Disabled
}

#[derive(Clone, Debug, Default)]
pub struct AgentTransitionContext {
    pub queue_empty: bool,
    pub queue_entry_token_matches: bool,
    pub removing_head: bool,
    pub worktree_exclusive_holder_matches: bool,
    pub settle_live_allowed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentTransition {
    pub next_state: AgentState,
    pub clear_queue: bool,
    pub ensure_retention_intent: bool,
    pub emit_executor_lost_for_head: bool,
}

pub fn transition_agent(
    state: AgentState,
    event: AgentEvent,
    ctx: &AgentTransitionContext,
) -> Result<AgentTransition, RpcError> {
    let stay = |next_state| AgentTransition {
        next_state,
        clear_queue: false,
        ensure_retention_intent: false,
        emit_executor_lost_for_head: false,
    };
    let exit_to = |next_state| AgentTransition {
        next_state,
        clear_queue: true,
        ensure_retention_intent: true,
        emit_executor_lost_for_head: state == AgentState::Active,
    };
    if state == AgentState::Retired {
        return Err(invalid_transition("agent", state.name(), event.name()));
    }
    match (state, event) {
        (AgentState::Ready | AgentState::Idle | AgentState::Active, AgentEvent::EnqueueNode) => {
            if !ctx.worktree_exclusive_holder_matches {
                return Err(invalid_transition("agent", state.name(), event.name()));
            }
            Ok(stay(state))
        }
        (AgentState::Ready | AgentState::Idle | AgentState::Active, AgentEvent::RemoveQueuedNode) => {
            if !ctx.queue_entry_token_matches {
                return Err(RpcError::new(
                    KIND_STALE_INTENT,
                    "RemoveQueuedNode token does not match queue entry",
                    "ignore stale intent without changing Agent queue",
                ));
            }
            let next = if ctx.removing_head && state == AgentState::Active { AgentState::Idle } else { state };
            Ok(stay(next))
        }
        (AgentState::Ready | AgentState::Idle, AgentEvent::DispatchStart) => {
            if !ctx.queue_entry_token_matches {
                return Err(invalid_transition("agent", state.name(), event.name()));
            }
            Ok(stay(AgentState::Active))
        }
        (AgentState::Active, AgentEvent::HeadEnded) => {
            if !ctx.queue_entry_token_matches {
                return Err(RpcError::new(
                    KIND_STALE_INTENT,
                    "HeadEnded token does not match active head entry",
                    "ignore stale intent without changing Agent state",
                ));
            }
            Ok(stay(AgentState::Idle))
        }
        (AgentState::Active, AgentEvent::SettleLive) => {
            if !ctx.settle_live_allowed {
                return Err(invalid_transition("agent", state.name(), event.name()));
            }
            Ok(stay(AgentState::Idle))
        }
        (_, AgentEvent::Retire) => Ok(exit_to(AgentState::Retired)),
        (_, AgentEvent::RuntimeFailed) => Ok(exit_to(AgentState::Failed)),
        _ => Err(invalid_transition("agent", state.name(), event.name())),
    }
}

/// What a kill acts on: three disjoint entities with disjoint effects. A
/// cancel ends a Run attempt, a retire ends an executor, a terminal stop only
/// releases the resource; no request may blend them.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum StopEffect {
    CancelRun,
    RetireAgent,
    StopTerminal,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ResolvedKillTarget {
    Run { run_id: String, attempt: u32 },
    Agent { agent_uuid: String },
    Terminal { address: String },
}

impl ResolvedKillTarget {
    pub fn effect(&self) -> StopEffect {
        match self {
            Self::Run { .. } => StopEffect::CancelRun,
            Self::Agent { .. } => StopEffect::RetireAgent,
            Self::Terminal { .. } => StopEffect::StopTerminal,
        }
    }
}

/// What the stop effect observed about its target. `stopped` stays `None`
/// when the end could not be observed; the record then carries machine,
/// address and error instead of claiming the process exited.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct StopEvidence {
    pub effect: StopEffect,
    pub stopped: Option<bool>,
    pub observed_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Pure kill authorization shape: Run-operation authority yields the cancel;
/// bare terminal access only ever yields the resource stop, never the Run
/// operation; a caller with neither signals nothing.
pub fn kill_effect(run_operation: bool, terminal_only: bool) -> Option<StopEffect> {
    if run_operation {
        Some(StopEffect::CancelRun)
    } else if terminal_only {
        Some(StopEffect::StopTerminal)
    } else {
        None
    }
}

/// Retire refuses an executor that is not proven idle: an Active state or any
/// queued node means unconfirmed work, and the refusal precedes every signal.
pub fn retire_proven_idle(state: AgentState, queue_len: usize) -> Result<(), RpcError> {
    if matches!(state, AgentState::Ready | AgentState::Idle) && queue_len == 0 {
        Ok(())
    } else {
        Err(RpcError::new(
            KIND_INVALID_TRANSITION,
            format!(
                "agent in state {} with {queue_len} queued nodes is not proven idle; retire refused before any signal",
                state.name()
            ),
            "drain the queue and confirm the executor is idle, or cancel its runs first",
        ))
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum GroupState {
    Active,
}

impl GroupState {
    pub const ALL: [GroupState; 1] = [GroupState::Active];

    pub fn name(self) -> &'static str {
        match self {
            GroupState::Active => "active",
        }
    }

    pub fn is_terminal(self) -> bool {
        false
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GroupMode {
    Hierarchical,
    ClaimBoard,
    BestOfN,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct GroupRow {
    pub group_uuid: String,
    /// Immutable owning-board reference; the Group class owns `board_id` as
    /// a typed attribute. Legacy rows without it stay unresolved rather than
    /// being guessed from titles, `history_ref`, or member sets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub board_id: Option<crate::orchestration::swarm::BoardId>,
    pub revision: u64,
    pub state: GroupState,
    pub mode: GroupMode,
    pub owner_agent_uuid: String,
    #[serde(default)]
    pub member_agent_uuids: BTreeSet<String>,
    #[serde(default)]
    pub joined_seq: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acceptance_gate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_ref: Option<String>,
}

pub fn validate_group_creation(
    mode: GroupMode,
    owner_agent_uuid: &str,
    acceptance_gate: Option<&str>,
) -> Result<(), RpcError> {
    if owner_agent_uuid.trim().is_empty() {
        return Err(RpcError::new(
            KIND_OWNER_REQUIRED,
            "every Group must declare a non-empty owner_agent_uuid",
            "pass the coordinating agent UUID as owner_agent_uuid",
        ));
    }
    if matches!(mode, GroupMode::ClaimBoard | GroupMode::BestOfN) && acceptance_gate.is_none_or(|g| g.trim().is_empty())
    {
        return Err(RpcError::new(
            KIND_ACCEPTANCE_REQUIRED,
            format!("Group mode {mode:?} requires an objective acceptance_gate before creation"),
            "bind a test, check command, or independent Verifier acceptance gate",
        ));
    }
    Ok(())
}

/// Validates that every non-null `parent_agent_uuid` resolves to a known Agent and forms no cycle.
pub fn validate_parent_tree(agents: &[AgentRow]) -> Result<(), RpcError> {
    let by_id: BTreeMap<&str, Option<&str>> =
        agents.iter().map(|a| (a.agent_uuid.as_str(), a.parent_agent_uuid.as_deref())).collect();
    for (&id, &parent) in &by_id {
        let mut cursor = parent;
        let mut visited = BTreeSet::new();
        visited.insert(id);
        while let Some(p) = cursor {
            if !visited.insert(p) {
                return Err(RpcError::new(
                    KIND_PARENT_INTEGRITY,
                    format!("parent_agent_uuid cycle detected involving agent {id}"),
                    "stop startup reconciliation and inspect persisted parent pointers",
                ));
            }
            let Some(&next) = by_id.get(p) else {
                return Err(RpcError::new(
                    KIND_PARENT_INTEGRITY,
                    format!("agent {id} references missing parent_agent_uuid {p}"),
                    "stop startup reconciliation and inspect persisted parent pointers",
                ));
            };
            cursor = next;
        }
    }
    Ok(())
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq, Eq)]
pub struct CollaborationSignals {
    pub parallel_ready_leaves: usize,
    pub has_objective_acceptance_gate: bool,
    pub strongly_dependent: bool,
    pub uncertain_approach_or_retries: bool,
    pub shared_cross_subagent_contract: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SelectionRecommendation {
    SingleAgent,
    SingleSubagent,
    Hierarchical,
    ClaimBoard,
    BestOfN,
}

/// Pure signal evaluator for the lightweight collaboration-selection state machine.
pub fn evaluate_collaboration_selection(signals: &CollaborationSignals) -> SelectionRecommendation {
    if signals.strongly_dependent {
        if signals.shared_cross_subagent_contract {
            return SelectionRecommendation::SingleSubagent;
        }
        return SelectionRecommendation::SingleAgent;
    }
    if signals.uncertain_approach_or_retries && signals.has_objective_acceptance_gate {
        return SelectionRecommendation::BestOfN;
    }
    if signals.parallel_ready_leaves >= 2 && signals.has_objective_acceptance_gate {
        return SelectionRecommendation::ClaimBoard;
    }
    if signals.shared_cross_subagent_contract {
        return SelectionRecommendation::Hierarchical;
    }
    SelectionRecommendation::SingleAgent
}

#[cfg(test)]
mod tests;
