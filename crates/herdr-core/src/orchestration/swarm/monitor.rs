use super::{Board, MENTION_ALL, Member, MemberState, Message, mentions_of};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ObservedStatus {
    Live,
    Stopped,
    Unknown,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StallReason {
    UnreadMention,
    IdleTimeout,
    ActiveMembers,
    EmptyRoster,
    WaitingOnIdleBoard,
    NoSuggestedTarget,
}

impl StallReason {
    pub fn name(&self) -> &'static str {
        match self {
            StallReason::UnreadMention => "unread_mention",
            StallReason::IdleTimeout => "idle_timeout",
            StallReason::ActiveMembers => "active_members",
            StallReason::EmptyRoster => "empty_roster",
            StallReason::WaitingOnIdleBoard => "waiting_on_idle_board",
            StallReason::NoSuggestedTarget => "no_suggested_target",
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, JsonSchema)]
pub struct MonitorMember {
    pub name: String,
    pub driver: String,
    pub state: MemberState,
    pub updated_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed: Option<ObservedStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, JsonSchema)]
pub struct WaitingMember {
    #[serde(flatten)]
    pub member: MonitorMember,
    pub wait_cursor: Option<u64>,
    pub wait_mentions_only: bool,
    pub unread_seqs: Vec<u64>,
    pub unread_mentions: bool,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, JsonSchema)]
pub struct MonitorFacts {
    pub board_id: String,
    pub head_seq: u64,
    pub last_activity_ms: Option<u64>,
    pub idle_seconds: f64,
    pub idle_for_seconds: Option<f64>,
    pub active_count: usize,
    pub active_members: Vec<String>,
    pub waiting_members: Vec<WaitingMember>,
    pub stopped_members: Vec<MonitorMember>,
    pub stalled: bool,
    pub suggested_target: Option<String>,
    pub reason: StallReason,
}

fn member_summary(member: &Member, observed: Option<ObservedStatus>) -> MonitorMember {
    MonitorMember {
        name: member.name.clone(),
        driver: member.driver.clone(),
        state: member.state,
        updated_ms: member.updated_ms,
        terminal: member.terminal.clone(),
        observed,
        role: member.role.clone(),
        worktree: member.worktree.clone(),
    }
}

fn unread_for(member: &Member, messages: &[Message]) -> (Vec<u64>, bool) {
    let cursor = member.wait_cursor.unwrap_or(0);
    let mentions_only = member.wait_mentions_only.unwrap_or(true);
    let mut unread_seqs = Vec::new();
    let mut unread_mentions = false;
    for message in messages {
        if message.seq <= cursor || message.author == member.name {
            continue;
        }
        let mentions = mentions_of(message);
        let addressed = mentions.iter().any(|mention| mention == &member.name || mention == MENTION_ALL);
        if addressed {
            unread_mentions = true;
        }
        if mentions_only && !addressed {
            continue;
        }
        unread_seqs.push(message.seq);
    }
    (unread_seqs, unread_mentions)
}

pub(super) fn unread_mentions_for(member: &Member, messages: &[Message]) -> Vec<u64> {
    let cursor = member.wait_cursor.unwrap_or(0);
    let mut unread_seqs = Vec::new();
    for message in messages {
        if message.seq <= cursor || message.author == member.name {
            continue;
        }
        let mentions = mentions_of(message);
        if mentions.iter().any(|mention| mention == &member.name || mention == MENTION_ALL)
            && !unread_seqs.contains(&message.seq)
        {
            unread_seqs.push(message.seq);
        }
    }
    unread_seqs
}

/// One-shot, stateless stall inspection. Only reads the board and the optional
/// observation map; no member state is rewritten.
pub fn inspect(
    board: Option<&Board>,
    now_ms: u64,
    idle_seconds: f64,
    observed: &BTreeMap<String, ObservedStatus>,
) -> MonitorFacts {
    let members: &[Member] = board.map(|board| board.members.as_slice()).unwrap_or(&[]);
    let messages: &[Message] = board.map(|board| board.messages.as_slice()).unwrap_or(&[]);
    let head_seq = messages.last().map_or(0, |message| message.seq);
    let last_activity_ms = messages
        .last()
        .map(|message| message.ts_ms)
        .or_else(|| board.filter(|board| !board.members.is_empty()).map(|board| board.updated_ms));
    let idle_for_seconds = last_activity_ms.map(|ts| now_ms.saturating_sub(ts) as f64 / 1000.0);

    let mut active_names = Vec::new();
    let mut waiting = Vec::new();
    let mut stopped = Vec::new();
    for member in members {
        let status = observed.get(&member.name).copied();
        let summary = member_summary(member, status);
        if member.state == MemberState::Killed
            || member.state == MemberState::Stopped
            || status == Some(ObservedStatus::Stopped)
        {
            stopped.push(summary);
            continue;
        }
        if member.state == MemberState::Working {
            active_names.push(member.name.clone());
            continue;
        }
        let (unread_seqs, unread_mentions) = unread_for(member, messages);
        waiting.push(WaitingMember {
            member: summary,
            wait_cursor: member.wait_cursor,
            wait_mentions_only: member.wait_mentions_only.unwrap_or(true),
            unread_seqs,
            unread_mentions,
        });
    }
    active_names.sort();
    waiting.sort_by(|left, right| {
        let left_first = left.unread_seqs.first().copied().unwrap_or(u64::MAX);
        let right_first = right.unread_seqs.first().copied().unwrap_or(u64::MAX);
        (left_first, left.member.name.as_str()).cmp(&(right_first, right.member.name.as_str()))
    });

    let (reason, suggested_target) = if members.is_empty() {
        (StallReason::EmptyRoster, None)
    } else if !active_names.is_empty() {
        (StallReason::ActiveMembers, None)
    } else if let Some(candidate) = waiting.iter().find(|member| !member.unread_seqs.is_empty()) {
        (StallReason::UnreadMention, Some(candidate.member.name.clone()))
    } else if idle_for_seconds.is_none_or(|idle| idle >= idle_seconds) {
        let mut candidates: Vec<&Member> = members
            .iter()
            .filter(|member| member.state != MemberState::Killed && member.state != MemberState::Stopped)
            .filter(|member| observed.get(&member.name) != Some(&ObservedStatus::Stopped))
            .filter(|member| member.terminal.as_deref().is_some_and(|terminal| !terminal.trim().is_empty()))
            .collect();
        candidates
            .sort_by(|left, right| right.updated_ms.cmp(&left.updated_ms).then_with(|| left.name.cmp(&right.name)));
        match candidates.first() {
            Some(candidate) => (StallReason::IdleTimeout, Some(candidate.name.clone())),
            None => (StallReason::NoSuggestedTarget, None),
        }
    } else {
        (StallReason::WaitingOnIdleBoard, None)
    };
    let stalled = matches!(reason, StallReason::UnreadMention | StallReason::IdleTimeout);
    MonitorFacts {
        board_id: board.map(|board| board.board_id.as_str().to_string()).unwrap_or_default(),
        head_seq,
        last_activity_ms,
        idle_seconds,
        idle_for_seconds,
        active_count: active_names.len(),
        active_members: active_names,
        waiting_members: waiting,
        stopped_members: stopped,
        stalled,
        suggested_target,
        reason,
    }
}
