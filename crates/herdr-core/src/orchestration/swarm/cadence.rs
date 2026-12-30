use super::monitor::{MonitorFacts, StallReason, unread_mentions_for};
use super::{Board, MemberState, Message, RpcError, Table, group_not_found, member_killed, member_not_found};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const DEFAULT_QUIET_MS: u64 = 180_000;
pub const DEFAULT_REPEAT_MS: u64 = 600_000;
pub const DEFAULT_MAX_ALERTS: u32 = 3;
pub const DEFAULT_REVIVE_INTERVAL_MS: u64 = 120_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MonitorPolicy {
    pub quiet_ms: u64,
    pub repeat_ms: u64,
    pub max_alerts: u32,
}

impl Default for MonitorPolicy {
    fn default() -> Self {
        Self {
            quiet_ms: DEFAULT_QUIET_MS,
            repeat_ms: DEFAULT_REPEAT_MS,
            max_alerts: DEFAULT_MAX_ALERTS,
        }
    }
}

impl MonitorPolicy {
    pub fn validate(&self) -> Result<(), RpcError> {
        if self.quiet_ms == 0 {
            return Err(RpcError::invalid_params("quiet_ms must be greater than zero"));
        }
        if self.repeat_ms == 0 {
            return Err(RpcError::invalid_params("repeat_ms must be greater than zero"));
        }
        if self.max_alerts == 0 {
            return Err(RpcError::invalid_params("max_alerts must be greater than zero"));
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq, JsonSchema)]
pub struct MonitorCadence {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quiet_since_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_alert_ms: Option<u64>,
    #[serde(default)]
    pub alert_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_failure_ms: Option<u64>,
}

impl MonitorCadence {
    pub fn is_empty(&self) -> bool {
        self.quiet_since_ms.is_none()
            && self.last_alert_ms.is_none()
            && self.alert_count == 0
            && self.last_failure_ms.is_none()
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum RecordedDeliveryStatus {
    Delivered,
    Undelivered,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
pub struct ReviveRecord {
    pub member: String,
    pub unread_seqs: Vec<u64>,
    pub wake_seq: u64,
    pub attempted_ms: u64,
    pub status: RecordedDeliveryStatus,
    pub reason: String,
    pub state_after: MemberState,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
pub struct NudgeRecord {
    pub member: String,
    pub wake_seq: u64,
    pub attempted_ms: u64,
    pub status: RecordedDeliveryStatus,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RevivePlan {
    pub member: String,
    pub unread_seqs: Vec<u64>,
    pub wake_seq: u64,
    pub message: Message,
}

#[derive(Clone, Debug, PartialEq)]
pub struct NudgePlan {
    pub member: String,
    pub wake_seq: u64,
    pub message: Message,
}

fn is_coordinator(member: &super::Member) -> bool {
    member
        .role
        .as_deref()
        .is_some_and(|role| role.trim().eq_ignore_ascii_case("coordinator"))
}

pub fn revive_plan(
    board: &Board,
    member: &str,
    now_ms: u64,
    interval_ms: u64,
) -> Result<RevivePlan, RpcError> {
    if board.removed_members.iter().any(|removed| removed == member) {
        return Err(member_killed(member, board.board_id.as_str()));
    }
    let entry = board
        .members
        .iter()
        .find(|entry| entry.name == member)
        .ok_or_else(|| member_not_found(member, board.board_id.as_str()))?;
    if entry.state == MemberState::Killed {
        return Err(member_killed(member, board.board_id.as_str()));
    }
    if entry.state != MemberState::Stopped {
        return Err(RpcError::new(
            super::KIND_INVALID_TRANSITION,
            format!("member {member:?} is not stopped"),
            "only stopped workers with pending mentions can be revived",
        ));
    }
    if is_coordinator(entry) {
        return Err(RpcError::new(
            super::KIND_INVALID_TRANSITION,
            format!("member {member:?} is a coordinator and cannot be revived"),
            "only stopped workers with pending mentions can be revived",
        ));
    }
    if entry.last_revive_ms.is_some_and(|last| now_ms.saturating_sub(last) < interval_ms) {
        return Err(RpcError::new(
            "rate_limited",
            format!("member {member:?} was revived recently"),
            "wait for the revive interval before trying again",
        ));
    }
    let unread_seqs = unread_mentions_for(entry, &board.messages);
    let Some(wake_seq) = unread_seqs.last().copied() else {
        return Err(RpcError::new(
            "no_pending_mentions",
            format!("member {member:?} has no pending mentions"),
            "nothing to revive; wait for a new mention",
        ));
    };
    let message = board
        .messages
        .iter()
        .find(|message| message.seq == wake_seq)
        .cloned()
        .ok_or_else(|| member_not_found(member, board.board_id.as_str()))?;
    Ok(RevivePlan { member: member.to_string(), unread_seqs, wake_seq, message })
}

pub fn revive_plans(
    board: &Board,
    now_ms: u64,
    interval_ms: u64,
) -> Vec<RevivePlan> {
    board
        .members
        .iter()
        .filter(|member| member.state == MemberState::Stopped && !is_coordinator(member))
        .filter_map(|member| revive_plan(board, &member.name, now_ms, interval_ms).ok())
        .collect()
}

pub fn turn_end_nudge_plans(board: &Board) -> Vec<NudgePlan> {
    let mut plans = Vec::new();
    for member in &board.members {
        if member.state != MemberState::Stopped
            || is_coordinator(member)
            || board.removed_members.iter().any(|removed| removed == &member.name)
        {
            continue;
        }
        let Some(wake_seq) = unread_mentions_for(member, &board.messages).last().copied() else { continue };
        if member.last_post_seq.is_some_and(|seq| seq >= wake_seq) {
            continue;
        }
        if member.nudged_wake_seq == Some(wake_seq) {
            continue;
        }
        let Some(message) = board.messages.iter().find(|message| message.seq == wake_seq).cloned() else {
            continue;
        };
        plans.push(NudgePlan { member: member.name.clone(), wake_seq, message });
    }
    plans.sort_by(|left, right| left.member.cmp(&right.member));
    plans
}

pub fn monitor_cadence_alert_eligible(
    cadence: &MonitorCadence,
    reason: StallReason,
    suggested_target: Option<&str>,
    now_ms: u64,
    policy: &MonitorPolicy,
) -> bool {
    observe_cadence(cadence, reason, suggested_target, now_ms, policy).1
}

pub fn observe_cadence(
    current: &MonitorCadence,
    reason: StallReason,
    suggested_target: Option<&str>,
    now_ms: u64,
    policy: &MonitorPolicy,
) -> (MonitorCadence, bool) {
    let actionable = matches!(reason, StallReason::UnreadMention | StallReason::IdleTimeout)
        && suggested_target.is_some();
    let mut next = current.clone();
    if !actionable {
        next.quiet_since_ms = None;
        next.alert_count = 0;
        return (next, false);
    }
    let Some(quiet_since_ms) = next.quiet_since_ms else {
        next.quiet_since_ms = Some(now_ms);
        return (next, false);
    };
    if now_ms.saturating_sub(quiet_since_ms) < policy.quiet_ms {
        return (next, false);
    }
    if next.alert_count >= policy.max_alerts {
        return (next, false);
    }
    if next.last_alert_ms.is_some_and(|last| now_ms.saturating_sub(last) < policy.repeat_ms) {
        return (next, false);
    }
    (next, true)
}

pub fn record_cadence_alert(current: &MonitorCadence, now_ms: u64) -> MonitorCadence {
    let mut next = current.clone();
    next.last_alert_ms = Some(now_ms);
    next.alert_count = next.alert_count.saturating_add(1);
    next
}

impl Table {
    pub fn revive_plan(
        &self,
        board_id: &str,
        member: &str,
        now_ms: u64,
        interval_ms: u64,
    ) -> Result<RevivePlan, RpcError> {
        let board = self.linked_board(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        revive_plan(board, member, now_ms, interval_ms)
    }

    pub fn revive_plans(&self, board_id: &str, now_ms: u64, interval_ms: u64) -> Result<Vec<RevivePlan>, RpcError> {
        let board = self.linked_board(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        Ok(revive_plans(board, now_ms, interval_ms))
    }

    pub fn mark_revive_attempt(&mut self, board_id: &str, member: &str, now_ms: u64) -> Result<(), RpcError> {
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        let entry = board
            .members
            .iter_mut()
            .find(|entry| entry.name == member)
            .ok_or_else(|| member_not_found(member, board_id))?;
        entry.last_revive_ms = Some(now_ms);
        self.mark_dirty();
        Ok(())
    }

    pub fn record_revive(
        &mut self,
        board_id: &str,
        plan: &RevivePlan,
        status: RecordedDeliveryStatus,
        reason: String,
        now_ms: u64,
    ) -> Result<MemberState, RpcError> {
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        let entry = board
            .members
            .iter_mut()
            .find(|entry| entry.name == plan.member)
            .ok_or_else(|| member_not_found(&plan.member, board_id))?;
        if status == RecordedDeliveryStatus::Delivered && entry.state == MemberState::Stopped {
            entry.state = MemberState::Working;
            entry.updated_ms = now_ms;
            entry.wait_cursor = None;
            entry.wait_mentions_only = None;
            entry.nudged_wake_seq = None;
        }
        let state_after = entry.state;
        board.revives.push(ReviveRecord {
            member: plan.member.clone(),
            unread_seqs: plan.unread_seqs.clone(),
            wake_seq: plan.wake_seq,
            attempted_ms: now_ms,
            status,
            reason,
            state_after,
        });
        board.updated_ms = now_ms;
        self.mark_dirty();
        Ok(state_after)
    }

    pub fn turn_end_nudge_plans(&self, board_id: &str) -> Result<Vec<NudgePlan>, RpcError> {
        let board = self.linked_board(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        Ok(turn_end_nudge_plans(board))
    }

    pub fn record_turn_end_nudge(
        &mut self,
        board_id: &str,
        member: &str,
        wake_seq: u64,
        status: RecordedDeliveryStatus,
        reason: String,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        let entry = board
            .members
            .iter_mut()
            .find(|entry| entry.name == member)
            .ok_or_else(|| member_not_found(member, board_id))?;
        entry.nudged_wake_seq = Some(wake_seq);
        board.nudges.push(NudgeRecord { member: member.to_string(), wake_seq, attempted_ms: now_ms, status, reason });
        board.updated_ms = now_ms;
        self.mark_dirty();
        Ok(())
    }

    pub fn observe_monitor_cadence(
        &mut self,
        board_id: &str,
        facts: &MonitorFacts,
        policy: &MonitorPolicy,
        now_ms: u64,
    ) -> Result<(MonitorCadence, bool), RpcError> {
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        let (next, alert) = observe_cadence(
            &board.monitor_cadence,
            facts.reason,
            facts.suggested_target.as_deref(),
            now_ms,
            policy,
        );
        if next != board.monitor_cadence {
            board.monitor_cadence = next.clone();
            self.mark_dirty();
        }
        Ok((next, alert))
    }

    pub fn record_monitor_alert(&mut self, board_id: &str, now_ms: u64) -> Result<MonitorCadence, RpcError> {
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        let next = record_cadence_alert(&board.monitor_cadence, now_ms);
        board.monitor_cadence = next.clone();
        self.mark_dirty();
        Ok(next)
    }

    pub fn record_monitor_failure(&mut self, board_id: &str, now_ms: u64) -> Result<MonitorCadence, RpcError> {
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        board.monitor_cadence.last_failure_ms = Some(now_ms);
        let next = board.monitor_cadence.clone();
        self.mark_dirty();
        Ok(next)
    }

    pub fn restore_monitor_cadence(
        &mut self,
        board_id: &str,
        cadence: &MonitorCadence,
    ) -> Result<(), RpcError> {
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        board.monitor_cadence = cadence.clone();
        self.mark_dirty();
        Ok(())
    }
}
