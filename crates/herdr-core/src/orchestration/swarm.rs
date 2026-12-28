//! Swarm boards: persisted rosters and append-only message logs for direct
//! multi-agent coordination under the core's single writer. Pure state and
//! decisions live here; the API handlers own IO, persistence flushes, and
//! terminal delivery.

use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(test)]
mod tests;
pub mod cadence;
mod monitor;
pub use cadence::{
    MonitorCadence, MonitorPolicy, NudgePlan, NudgeRecord, RecordedDeliveryStatus, RevivePlan, ReviveRecord,
    monitor_cadence_alert_eligible, observe_cadence, record_cadence_alert, revive_plan, turn_end_nudge_plans,
};
pub use monitor::{MonitorFacts, MonitorMember, ObservedStatus, StallReason, WaitingMember, inspect};

pub const FILE: &str = "swarm.json";
pub const MENTION_ALL: &str = "all";
pub const MEMBER_NAME_MAX: usize = 24;
pub const DEFAULT_DRIVER: &str = "torcho";
pub const DEFAULT_MONITOR_AUTHOR: &str = "swarm-monitor";
pub const DEFAULT_IDLE_SECONDS: f64 = 300.0;

pub const KIND_UNREADABLE: &str = "unavailable";
pub const KIND_INVALID_TRANSITION: &str = "invalid_transition";
pub const KIND_HISTORICAL_READ_DENIED: &str = "historical_read_denied";
pub const KIND_REVISION_CONFLICT: &str = "revision_conflict";
pub const KIND_GROUP_ARCHIVED: &str = "group_archived";
pub const KIND_NOT_FOUND: &str = "not_found";
pub const KIND_INVALID_BINDING: &str = "invalid_binding";
pub const KIND_UNRESOLVED: &str = "unresolved";

/// A board identifier: a plain `[A-Za-z0-9][A-Za-z0-9._-]*` name without
/// `..`. It is the value type shared by `Group.board_id` and `Board.board_id`.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, JsonSchema)]
#[serde(transparent)]
pub struct BoardId(String);

impl BoardId {
    pub fn parse(value: &str) -> Result<BoardId, RpcError> {
        validate_board_id(value)?;
        Ok(BoardId(value.to_string()))
    }

    pub fn validate(&self) -> Result<(), RpcError> {
        validate_board_id(self.as_str())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for BoardId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<BoardId> for String {
    fn from(value: BoardId) -> Self {
        value.0
    }
}

impl std::borrow::Borrow<str> for BoardId {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for BoardId {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum GroupState {
    #[default]
    Active,
    Waiting,
    Archived,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
pub struct DeliverMessageIntent {
    pub group_uuid: String,
    pub message_id: u64,
    pub recipient_agent_uuid: String,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MemberState {
    Working,
    Waiting,
    Stopped,
    Killed,
}

impl MemberState {
    pub fn name(&self) -> &'static str {
        match self {
            MemberState::Working => "working",
            MemberState::Waiting => "waiting",
            MemberState::Stopped => "stopped",
            MemberState::Killed => "killed",
        }
    }

    pub fn parse(value: &str) -> Result<MemberState, RpcError> {
        match value {
            "working" => Ok(MemberState::Working),
            "waiting" => Ok(MemberState::Waiting),
            "stopped" => Ok(MemberState::Stopped),
            "killed" => Ok(MemberState::Killed),
            other => Err(RpcError::new(
                "invalid_member",
                format!("swarm member state {other:?} must be one of working, waiting, stopped, killed"),
                "use working, waiting, stopped, or killed; killed is terminal",
            )),
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum MessageKind {
    Claim,
    Report,
    Steer,
    Drift,
    Note,
}

impl MessageKind {
    pub fn name(&self) -> &'static str {
        match self {
            MessageKind::Claim => "claim",
            MessageKind::Report => "report",
            MessageKind::Steer => "steer",
            MessageKind::Drift => "drift",
            MessageKind::Note => "note",
        }
    }

    pub fn parse(value: &str) -> Result<MessageKind, RpcError> {
        match value {
            "claim" => Ok(MessageKind::Claim),
            "report" => Ok(MessageKind::Report),
            "steer" => Ok(MessageKind::Steer),
            "drift" => Ok(MessageKind::Drift),
            "note" => Ok(MessageKind::Note),
            other => Err(RpcError::new(
                "invalid_message",
                format!("swarm message kind {other:?} must be one of claim, report, steer, drift, note"),
                "use --kind claim, report, steer, drift, or note",
            )),
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, JsonSchema)]
pub struct Member {
    pub name: String,
    pub driver: String,
    pub state: MemberState,
    pub registered_ms: u64,
    pub updated_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_cursor: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_mentions_only: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_post_seq: Option<u64>,
    #[serde(default)]
    pub joined_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_revive_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nudged_wake_seq: Option<u64>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, JsonSchema)]
pub struct Message {
    pub seq: u64,
    pub ts_ms: u64,
    pub board_id: String,
    pub author: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    pub kind: MessageKind,
    pub body: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mentions: Vec<String>,
}

/// The Board class: a subordinate board owned one-to-one by a Group. The
/// Group owns the authoritative `board_id`; the Board references its owning
/// Group through `group_uuid` and refuses to resolve without that link.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Board {
    pub board_id: BoardId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_uuid: Option<String>,
    pub updated_ms: u64,
    #[serde(default)]
    pub group_state: GroupState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_agent_uuid: Option<String>,
    #[serde(default)]
    pub revision: u64,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub members: Vec<Member>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed_members: Vec<String>,
    #[serde(default)]
    pub messages: Vec<Message>,
    #[serde(default, skip_serializing_if = "MonitorCadence::is_empty")]
    pub monitor_cadence: MonitorCadence,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub revives: Vec<ReviveRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nudges: Vec<NudgeRecord>,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct SwarmFile {
    #[serde(default)]
    pub boards: BTreeMap<BoardId, Board>,
}

impl Board {
    /// The sole linkage check: a Board resolves only when its `board_id`
    /// matches the owning Group's persisted `board_id` in both directions.
    pub fn verify_link(&self, group_board_id: &str, group_uuid: &str) -> Result<(), RpcError> {
        if self.group_uuid.as_deref() != Some(group_uuid) {
            return Err(RpcError::new(
                KIND_INVALID_BINDING,
                format!(
                    "board {:?} does not name group {group_uuid:?} as its owner",
                    self.board_id.as_str()
                ),
                "the Group owns board_id; a Board cannot be adopted by another Group",
            ));
        }
        if self.board_id.as_str() != group_board_id {
            return Err(RpcError::new(
                KIND_INVALID_BINDING,
                format!(
                    "board {:?} does not match the owning Group's board_id {group_board_id:?}",
                    self.board_id.as_str()
                ),
                "read the Group board_id; correspondence is immutable once created",
            ));
        }
        Ok(())
    }
}

/// The swarm table: one file beside the other orchestration tables, written
/// through the same ordered writer. An unreadable file is remembered and
/// never overwritten.
#[derive(Default)]
pub struct Table {
    pub boards: BTreeMap<BoardId, Board>,
    /// group_uuid -> board_id derived from the Group's persisted board_id.
    group_boards: BTreeMap<String, BoardId>,
    /// board_id -> group_uuid derived from the Board's persisted reference.
    board_groups: BTreeMap<BoardId, String>,
    pub unreadable: Option<String>,
    dirty: AtomicBool,
}

impl Table {
    pub fn load(path: &Path) -> Table {
        let (boards, unreadable) = match std::fs::read(path) {
            Ok(bytes) => match serde_json::from_slice::<SwarmFile>(&bytes) {
                Ok(file) => (file.boards, None),
                Err(e) => (Default::default(), Some(format!("{}: {e}", path.display()))),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (Default::default(), None),
            Err(e) => (Default::default(), Some(format!("{}: {e}", path.display()))),
        };
        let mut table = Table { boards, unreadable, ..Default::default() };
        table.index_boards();
        table
    }

    /// Rebuild the reverse Board->Group index from persisted `group_uuid`
    /// values. Conflicting duplicates stay conflicting so reads and writes
    /// fail closed instead of picking one correspondence.
    fn index_boards(&mut self) {
        self.board_groups.clear();
        for (board_id, board) in &self.boards {
            if let Some(group_uuid) = &board.group_uuid {
                self.board_groups.insert(board_id.clone(), group_uuid.clone());
            }
        }
    }

    /// Synchronize the authoritative Group->Board link from core state. A
    /// duplicate board_id across Groups removes the mapping so neither group
    /// resolves.
    pub fn attach_groups(&mut self, groups: &BTreeMap<String, crate::orchestration::core_sm::GroupRow>) {
        self.group_boards.clear();
        let mut seen: BTreeSet<BoardId> = BTreeSet::new();
        let mut conflicts: BTreeSet<BoardId> = BTreeSet::new();
        for (group_uuid, group) in groups {
            let Some(board_id) = &group.board_id else { continue };
            if board_id.validate().is_err() {
                continue;
            }
            if !seen.insert(board_id.clone()) {
                conflicts.insert(board_id.clone());
            }
            self.group_boards.insert(group_uuid.clone(), board_id.clone());
        }
        for board_id in conflicts {
            self.group_boards.retain(|_, mapped| mapped != &board_id);
        }
    }

    pub fn ensure_readable(&self) -> Result<(), RpcError> {
        if let Some(why) = &self.unreadable {
            return Err(RpcError::new(
                KIND_UNREADABLE,
                format!("swarm records cannot be read: {why}"),
                "inspect swarm.json and `torcho doctor` before retrying",
            ));
        }
        Ok(())
    }

    pub fn snapshot(&self) -> SwarmFile {
        SwarmFile { boards: self.boards.clone() }
    }

    pub fn take_dirty(&self) -> bool {
        self.dirty.swap(false, Ordering::SeqCst)
    }

    pub fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::SeqCst);
    }

    fn board_key(board_id: &str) -> Result<BoardId, RpcError> {
        BoardId::parse(board_id)
    }

    /// Resolve a Board only through its persisted Group link. An absent board
    /// stays `Ok(None)`; a present board without a unique matching Group is
    /// rejected as an orphan or conflicting binding.
    fn linked_board(&self, board_id: &str) -> Result<Option<&Board>, RpcError> {
        self.ensure_readable()?;
        let key = Self::board_key(board_id)?;
        let Some(board) = self.boards.get(&key) else { return Ok(None) };
        self.verify_board_link(&key, board)?;
        Ok(Some(board))
    }

    fn linked_board_mut(&mut self, board_id: &str) -> Result<Option<&mut Board>, RpcError> {
        self.ensure_readable()?;
        let key = Self::board_key(board_id)?;
        let Some(board) = self.boards.get(&key) else { return Ok(None) };
        Self::verify_link_with(&key, board, &self.group_boards)?;
        Ok(self.boards.get_mut(&key))
    }

    fn verify_board_link(&self, board_id: &BoardId, board: &Board) -> Result<(), RpcError> {
        Self::verify_link_with(board_id, board, &self.group_boards)
    }

    fn verify_link_with(
        board_id: &BoardId,
        board: &Board,
        group_boards: &BTreeMap<String, BoardId>,
    ) -> Result<(), RpcError> {
        let Some(group_uuid) = board.group_uuid.as_deref() else {
            return Err(RpcError::new(
                KIND_INVALID_BINDING,
                format!("board {board_id:?} has no owning group_uuid"),
                "legacy boards without a Group link are not guessed; recreate the Group through group.create",
            ));
        };
        let Some(group_board_id) = group_boards.get(group_uuid) else {
            return Err(RpcError::new(
                KIND_INVALID_BINDING,
                format!("board {board_id:?} names group {group_uuid:?}, which owns no matching board_id"),
                "a Board exists only as its Group's subordinate board",
            ));
        };
        board.verify_link(group_board_id.as_str(), group_uuid)
    }

    pub fn board(&self, board_id: &str) -> Result<Option<&Board>, RpcError> {
        self.linked_board(board_id)
    }

    pub fn board_mut(&mut self, board_id: &str) -> Result<Option<&mut Board>, RpcError> {
        self.linked_board_mut(board_id)
    }

    /// Resolve the unique Board for a Group UUID using the Group's persisted
    /// board_id. Missing links return `unresolved`.
    pub fn board_for_group(&self, group_uuid: &str) -> Result<Option<&Board>, RpcError> {
        self.ensure_readable()?;
        let Some(board_id) = self.group_boards.get(group_uuid) else {
            return Err(RpcError::new(
                KIND_UNRESOLVED,
                format!("group {group_uuid:?} has no persisted board link"),
                "legacy groups without board_id are not guessed",
            ));
        };
        let Some(board) = self.boards.get(board_id) else {
            return Err(RpcError::new(
                KIND_UNRESOLVED,
                format!("group {group_uuid:?} names board {board_id:?}, which has no Board record"),
                "the Group and Board files are not updated transactionally; retry or inspect both",
            ));
        };
        self.verify_board_link(board_id, board)?;
        Ok(Some(board))
    }

    /// The Group->Board correspondence currently derived from core state.
    pub fn group_board_id(&self, group_uuid: &str) -> Option<&BoardId> {
        self.group_boards.get(group_uuid)
    }

    /// Boards whose persisted `group_uuid` names this Group, regardless of
    /// whether the Group currently claims one of them.
    pub fn boards_naming_group(&self, group_uuid: &str) -> Vec<BoardId> {
        self.boards
            .iter()
            .filter(|(_, board)| board.group_uuid.as_deref() == Some(group_uuid))
            .map(|(board_id, _)| board_id.clone())
            .collect()
    }

    pub fn board_key_taken(&self, board_id: &BoardId) -> bool {
        self.boards.contains_key(board_id) || self.board_groups.contains_key(board_id)
    }

    /// The raw persisted Board for an id, without requiring a Group link.
    /// Only `group.create`'s retry path uses this, to tell a half-written
    /// correspondence from a conflicting one.
    pub fn raw_board(&self, board_id: &BoardId) -> Result<Option<&Board>, RpcError> {
        self.ensure_readable()?;
        Ok(self.boards.get(board_id))
    }

    pub fn join(&mut self, board_id: &str, input: JoinInput, now_ms: u64) -> Result<Member, RpcError> {
        validate_board_id(board_id)?;
        validate_member_name(&input.name)?;
        validate_driver(&input.driver)?;
        let state = match input.state.as_deref() {
            None => MemberState::Working,
            Some(value) => {
                let state = MemberState::parse(value)?;
                if state == MemberState::Killed {
                    return Err(RpcError::new(
                        "invalid_member",
                        "cannot join a swarm member in killed state; killed is terminal",
                        "join as working, waiting, or stopped",
                    ));
                }
                state
            }
        };
        let role = validate_optional_line("role", input.role)?;
        let terminal = validate_optional_line("terminal", input.terminal)?;
        let worktree = validate_optional_line("worktree", input.worktree)?;
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        ensure_group_writable(board)?;
        let existing = board.members.iter().position(|member| member.name == input.name);
        let head_seq = board.messages.last().map_or(0, |last| last.seq);
        let member = if let Some(index) = existing {
            let previous = board.members[index].clone();
            if previous.state == MemberState::Killed {
                return Err(member_killed(&input.name, board_id));
            }
            let updated = Member {
                name: previous.name,
                driver: input.driver,
                state,
                registered_ms: previous.registered_ms,
                updated_ms: now_ms,
                role: role.or(previous.role),
                terminal: terminal.or(previous.terminal),
                worktree: worktree.or(previous.worktree),
                wait_cursor: if state == MemberState::Waiting { previous.wait_cursor } else { None },
                wait_mentions_only: if state == MemberState::Waiting { previous.wait_mentions_only } else { None },
                last_post_seq: previous.last_post_seq,
                joined_seq: previous.joined_seq,
                last_revive_ms: previous.last_revive_ms,
                nudged_wake_seq: if state == MemberState::Stopped { previous.nudged_wake_seq } else { None },
            };
            board.members[index] = updated.clone();
            updated
        } else {
            board.removed_members.retain(|removed| removed != &input.name);
            let created = Member {
                name: input.name,
                driver: input.driver,
                state,
                registered_ms: now_ms,
                updated_ms: now_ms,
                role,
                terminal,
                worktree,
                wait_cursor: None,
                wait_mentions_only: None,
                last_post_seq: None,
                joined_seq: head_seq,
                last_revive_ms: None,
                nudged_wake_seq: None,
            };
            board.members.push(created.clone());
            created
        };
        sort_members(&mut board.members);
        board.updated_ms = now_ms;
        self.mark_dirty();
        Ok(member)
    }

    pub fn set_state(
        &mut self,
        board_id: &str,
        name: &str,
        next: MemberState,
        now_ms: u64,
    ) -> Result<Member, RpcError> {
        validate_board_id(board_id)?;
        validate_member_name(name)?;
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| member_not_found(name, board_id))?;
        ensure_group_writable(board)?;
        let member = board
            .members
            .iter_mut()
            .find(|member| member.name == name)
            .ok_or_else(|| member_not_found(name, board_id))?;
        if member.state == MemberState::Killed && next != MemberState::Killed {
            return Err(member_killed(name, board_id));
        }
        member.state = next;
        member.updated_ms = now_ms;
        if next != MemberState::Waiting {
            member.wait_cursor = None;
            member.wait_mentions_only = None;
        }
        if next != MemberState::Stopped {
            member.nudged_wake_seq = None;
        }
        let updated = member.clone();
        board.updated_ms = now_ms;
        self.mark_dirty();
        Ok(updated)
    }

    pub fn post(&mut self, board_id: &str, input: PostInput, now_ms: u64) -> Result<Message, RpcError> {
        validate_board_id(board_id)?;
        validate_member_name(&input.author)?;
        let author = input.author;
        let body = validate_body(&input.body)?;
        let kind = match input.kind.as_deref() {
            None => MessageKind::Note,
            Some(value) => MessageKind::parse(value)?,
        };
        let worktree = validate_optional_line("worktree", input.worktree)?;
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        ensure_group_writable(board)?;
        let seq = board.messages.last().map_or(1, |last| last.seq + 1);
        let mentions = extract_mentions(&body);
        let message =
            Message { seq, ts_ms: now_ms, board_id: board_id.to_string(), author, worktree, kind, body, mentions };
        board.messages.push(message.clone());
        board.updated_ms = now_ms;
        if is_member_name(&message.author)
            && let Some(member) = board.members.iter_mut().find(|member| member.name == message.author)
            && member.state != MemberState::Killed
        {
            member.last_post_seq = Some(seq);
            member.updated_ms = now_ms;
        }
        self.mark_dirty();
        Ok(message)
    }

    pub fn begin_wait(
        &mut self,
        board_id: &str,
        name: &str,
        cursor: u64,
        mentions_only: bool,
        now_ms: u64,
    ) -> Result<Member, RpcError> {
        validate_board_id(board_id)?;
        validate_member_name(name)?;
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| member_not_found(name, board_id))?;
        ensure_group_writable(board)?;
        let member = board
            .members
            .iter_mut()
            .find(|member| member.name == name)
            .ok_or_else(|| member_not_found(name, board_id))?;
        if member.state == MemberState::Killed {
            return Err(member_killed(name, board_id));
        }
        member.state = MemberState::Waiting;
        member.wait_cursor = Some(cursor);
        member.wait_mentions_only = Some(mentions_only);
        member.updated_ms = now_ms;
        let updated = member.clone();
        board.updated_ms = now_ms;
        self.mark_dirty();
        Ok(updated)
    }

    /// Restore a member left waiting when a wait ends. A member stopped or
    /// killed while blocked keeps that state; only `waiting` becomes `working`.
    pub fn finish_wait(&mut self, board_id: &str, name: &str, now_ms: u64) -> Result<Option<Member>, RpcError> {
        validate_board_id(board_id)?;
        validate_member_name(name)?;
        let Some(board) = self.linked_board_mut(board_id)? else { return Ok(None) };
        let Some(member) = board.members.iter_mut().find(|member| member.name == name) else {
            return Ok(None);
        };
        if member.state != MemberState::Waiting {
            return Ok(Some(member.clone()));
        }
        member.state = MemberState::Working;
        member.wait_cursor = None;
        member.wait_mentions_only = None;
        member.updated_ms = now_ms;
        let updated = member.clone();
        board.updated_ms = now_ms;
        self.mark_dirty();
        Ok(Some(updated))
    }

    /// An already matching wait wakes without entering `waiting`: the member is
    /// observed as working again, matching the reference behavior.
    pub fn mark_working(&mut self, board_id: &str, name: &str, now_ms: u64) -> Result<Member, RpcError> {
        self.set_state(board_id, name, MemberState::Working, now_ms)
    }

    pub fn member(&self, board_id: &str, name: &str) -> Result<Option<Member>, RpcError> {
        validate_board_id(board_id)?;
        validate_member_name(name)?;
        Ok(self
            .linked_board(board_id)?
            .and_then(|board| board.members.iter().find(|member| member.name == name))
            .cloned())
    }

    pub fn create_group(
        &mut self,
        group_uuid: &str,
        board_id: &BoardId,
        owner_agent_uuid: &str,
        title: &str,
        description: Option<&str>,
        now_ms: u64,
    ) -> Result<&Board, RpcError> {
        board_id.validate()?;
        validate_owner_agent_uuid(owner_agent_uuid)?;
        let title = validate_group_title(title)?;
        let description = validate_group_description(description)?;
        self.ensure_readable()?;
        if self.boards.contains_key(board_id) {
            return Err(RpcError::new(
                KIND_INVALID_BINDING,
                format!("board {board_id:?} already exists"),
                "each Group creates one new subordinate Board through group.create",
            ));
        }
        if self.board_groups.get(board_id).is_some_and(|owner| owner != group_uuid)
            || self.group_boards.iter().any(|(owner, bound)| owner != group_uuid && bound == board_id)
        {
            return Err(RpcError::new(
                KIND_INVALID_BINDING,
                format!("board {board_id:?} is already bound to a Group"),
                "board_id must be unique across all Groups and Boards",
            ));
        }
        if self.group_boards.get(group_uuid).is_some_and(|bound| bound != board_id) {
            return Err(RpcError::new(
                KIND_INVALID_BINDING,
                format!("group {group_uuid:?} is already bound to another board"),
                "Group-to-Board correspondence is immutable",
            ));
        }
        let record = Board {
            board_id: board_id.clone(),
            group_uuid: Some(group_uuid.to_string()),
            updated_ms: now_ms,
            group_state: GroupState::Active,
            owner_agent_uuid: Some(owner_agent_uuid.to_string()),
            revision: 1,
            title,
            description,
            ..Default::default()
        };
        self.board_groups.insert(board_id.clone(), group_uuid.to_string());
        self.group_boards.insert(group_uuid.to_string(), board_id.clone());
        self.boards.insert(board_id.clone(), record);
        self.mark_dirty();
        Ok(&self.boards[board_id])
    }

    /// Record the authoritative Group->Board link after core assigns
    /// `GroupRow.board_id`. The Board record must already exist with the same
    /// `group_uuid`.
    pub fn bind_group_board(&mut self, group_uuid: &str, board_id: &BoardId) -> Result<(), RpcError> {
        board_id.validate()?;
        self.ensure_readable()?;
        let Some(board) = self.boards.get(board_id) else {
            return Err(RpcError::new(
                KIND_UNRESOLVED,
                format!("group {group_uuid:?} names missing board {board_id:?}"),
                "Group and Board files are written separately; retry or inspect both",
            ));
        };
        if board.group_uuid.as_deref() != Some(group_uuid) {
            return Err(RpcError::new(
                KIND_INVALID_BINDING,
                format!("board {board_id:?} belongs to another Group"),
                "a Board cannot be adopted or rebound by another Group",
            ));
        }
        if let Some(existing) = self.group_boards.get(group_uuid)
            && existing != board_id
        {
            return Err(RpcError::new(
                KIND_INVALID_BINDING,
                format!("group {group_uuid:?} is already bound to board {existing:?}"),
                "Group-to-Board correspondence is immutable",
            ));
        }
        if self.group_boards.iter().any(|(owner, bound)| owner != group_uuid && bound == board_id) {
            return Err(RpcError::new(
                KIND_INVALID_BINDING,
                format!("board {board_id:?} is already bound to another Group"),
                "each Group and Board form one immutable correspondence",
            ));
        }
        self.group_boards.insert(group_uuid.to_string(), board_id.clone());
        Ok(())
    }

    pub fn update_group_metadata(
        &mut self,
        board_id: &str,
        actor_agent_uuid: &str,
        title: Option<&str>,
        description: Option<&str>,
        now_ms: u64,
    ) -> Result<(String, String, u64), RpcError> {
        validate_board_id(board_id)?;
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        ensure_group_writable(board)?;
        ensure_group_owner(board, actor_agent_uuid)?;
        if let Some(title) = title {
            board.title = validate_group_title(title)?;
        }
        if let Some(description) = description {
            board.description = validate_group_description(Some(description))?;
        }
        board.revision += 1;
        board.updated_ms = now_ms;
        let result = (board.title.clone(), board.description.clone(), board.revision);
        self.mark_dirty();
        Ok(result)
    }

    pub fn group_wait(
        &mut self,
        board_id: &str,
        actor_agent_uuid: &str,
        expected_revision: u64,
        now_ms: u64,
    ) -> Result<u64, RpcError> {
        validate_board_id(board_id)?;
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        ensure_group_owner(board, actor_agent_uuid)?;
        ensure_group_revision(board, expected_revision)?;
        if board.group_state != GroupState::Active {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("group {board_id:?} cannot enter Waiting from {:?}", board.group_state),
                "Wait is accepted only when group is Active",
            ));
        }
        board.group_state = GroupState::Waiting;
        board.revision += 1;
        board.updated_ms = now_ms;
        let revision = board.revision;
        self.mark_dirty();
        Ok(revision)
    }

    pub fn group_wake(
        &mut self,
        board_id: &str,
        actor_agent_uuid: &str,
        expected_revision: u64,
        now_ms: u64,
    ) -> Result<u64, RpcError> {
        validate_board_id(board_id)?;
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        ensure_group_owner(board, actor_agent_uuid)?;
        ensure_group_revision(board, expected_revision)?;
        if board.group_state != GroupState::Waiting {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("group {board_id:?} cannot Wake from {:?}", board.group_state),
                "Wake is accepted only when group is Waiting",
            ));
        }
        board.group_state = GroupState::Active;
        board.revision += 1;
        board.updated_ms = now_ms;
        let revision = board.revision;
        self.mark_dirty();
        Ok(revision)
    }

    pub fn group_abandon_wait(
        &mut self,
        board_id: &str,
        actor_agent_uuid: &str,
        expected_revision: u64,
        timeout_observed: bool,
        now_ms: u64,
    ) -> Result<(u64, Vec<DeliverMessageIntent>), RpcError> {
        validate_board_id(board_id)?;
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        if !timeout_observed {
            ensure_group_owner(board, actor_agent_uuid)?;
        }
        ensure_group_revision(board, expected_revision)?;
        if board.group_state != GroupState::Waiting {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("group {board_id:?} cannot AbandonWait from {:?}", board.group_state),
                "AbandonWait is accepted only when group is Waiting",
            ));
        }
        board.group_state = GroupState::Active;
        board.revision += 1;
        board.updated_ms = now_ms;
        let revision = board.revision;
        self.mark_dirty();
        Ok((revision, Vec::new()))
    }

    pub fn group_archive(
        &mut self,
        board_id: &str,
        actor_agent_uuid: &str,
        expected_revision: u64,
        now_ms: u64,
    ) -> Result<u64, RpcError> {
        validate_board_id(board_id)?;
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        ensure_group_owner(board, actor_agent_uuid)?;
        ensure_group_revision(board, expected_revision)?;
        if board.group_state == GroupState::Archived {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("group {board_id:?} is already Archived"),
                "Archived is terminal",
            ));
        }
        board.group_state = GroupState::Archived;
        board.revision += 1;
        board.updated_ms = now_ms;
        let revision = board.revision;
        self.mark_dirty();
        Ok(revision)
    }

    pub fn remove_member(&mut self, board_id: &str, name: &str, now_ms: u64) -> Result<(), RpcError> {
        validate_board_id(board_id)?;
        validate_member_name(name)?;
        let board = self.linked_board_mut(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        ensure_group_writable(board)?;
        let Some(index) = board.members.iter().position(|member| member.name == name) else {
            return Err(member_not_found(name, board_id));
        };
        board.members.remove(index);
        if !board.removed_members.iter().any(|existing| existing == name) {
            board.removed_members.push(name.to_string());
        }
        board.revision += 1;
        board.updated_ms = now_ms;
        self.mark_dirty();
        Ok(())
    }

    pub fn post_group_message(
        &mut self,
        board_id: &str,
        sender_agent_uuid: &str,
        input: PostInput,
        now_ms: u64,
    ) -> Result<(Message, Vec<DeliverMessageIntent>), RpcError> {
        let message = self.post(board_id, input, now_ms)?;
        let board = self.linked_board(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        let intents = fanout_intents_for_message(board, &message, sender_agent_uuid);
        Ok((message, intents))
    }

    pub fn read_history_for_member(
        &self,
        board_id: &str,
        member_name: &str,
        requested_since: Option<u64>,
        has_historical_read_grant: bool,
    ) -> Result<Vec<Message>, RpcError> {
        validate_board_id(board_id)?;
        validate_member_name(member_name)?;
        let board = self.linked_board(board_id)?.ok_or_else(|| group_not_found(board_id))?;
        let member = board
            .members
            .iter()
            .find(|member| member.name == member_name)
            .ok_or_else(|| member_not_found(member_name, board_id))?;
        if !has_historical_read_grant
            && let Some(since) = requested_since
            && since < member.joined_seq
        {
            return Err(RpcError::new(
                KIND_HISTORICAL_READ_DENIED,
                format!(
                    "member {member_name:?} cannot read messages before joined_seq {} (requested since {since})",
                    member.joined_seq
                ),
                "omit --since to read from joined_seq or obtain an audited historical-read PermissionGrant",
            ));
        }
        let floor = if has_historical_read_grant {
            requested_since.unwrap_or(0)
        } else {
            requested_since.unwrap_or(member.joined_seq).max(member.joined_seq)
        };
        Ok(board.messages.iter().filter(|message| message.seq > floor).cloned().collect())
    }
}

pub fn fanout_intents_for_message(
    board: &Board,
    message: &Message,
    sender_agent_uuid: &str,
) -> Vec<DeliverMessageIntent> {
    if board.group_state != GroupState::Active {
        return Vec::new();
    }
    let mentions = mentions_of(message);
    resolve_wake_targets(&mentions, &message.author, message.seq, &board.members)
        .targets
        .into_iter()
        .map(|target| target.name)
        .filter(|name| {
            name.as_str() != sender_agent_uuid
                && board
                    .members
                    .iter()
                    .any(|member| member.name == name.as_str() && member.state != MemberState::Killed)
        })
        .map(|recipient_agent_uuid| DeliverMessageIntent {
            group_uuid: board
                .group_uuid
                .clone()
                .expect("a validated Board always carries its owning group_uuid"),
            message_id: message.seq,
            recipient_agent_uuid,
        })
        .collect()
}

fn ensure_group_writable(board: &Board) -> Result<(), RpcError> {
    if board.group_state == GroupState::Archived {
        return Err(RpcError::new(
            KIND_GROUP_ARCHIVED,
            format!("group {:?} is Archived and rejects writes", board.board_id),
            "read immutable history under authorized historical-read ACL instead",
        ));
    }
    Ok(())
}

fn ensure_group_owner(board: &Board, actor_agent_uuid: &str) -> Result<(), RpcError> {
    match board.owner_agent_uuid.as_deref() {
        Some(owner) if owner == actor_agent_uuid => Ok(()),
        _ => Err(RpcError::new(
            KIND_INVALID_TRANSITION,
            format!("actor {actor_agent_uuid:?} is not the ownerAgentUUID of group {:?}", board.board_id),
            "only the single Group ownerAgentUUID may coordinate this transition",
        )),
    }
}

fn ensure_group_revision(board: &Board, expected_revision: u64) -> Result<(), RpcError> {
    if board.revision != expected_revision {
        return Err(RpcError::new(
            KIND_REVISION_CONFLICT,
            format!(
                "group {:?} revision mismatch: expected {expected_revision}, actual {}",
                board.board_id, board.revision
            ),
            "reread the Group record and retry with the current revision",
        ));
    }
    Ok(())
}

fn validate_owner_agent_uuid(owner_agent_uuid: &str) -> Result<(), RpcError> {
    if owner_agent_uuid.trim().is_empty() || owner_agent_uuid.contains('\0') {
        return Err(RpcError::invalid_params("group requires a non-blank ownerAgentUUID without NUL"));
    }
    Ok(())
}

fn validate_group_title(title: &str) -> Result<String, RpcError> {
    let trimmed = title.trim();
    if trimmed.is_empty() || title.contains('\0') {
        return Err(RpcError::invalid_params("group title must be non-empty UTF-8 text without NUL"));
    }
    Ok(trimmed.to_string())
}

fn validate_group_description(description: Option<&str>) -> Result<String, RpcError> {
    let value = description.unwrap_or_default();
    if value.contains('\0') {
        return Err(RpcError::invalid_params("group description must not contain NUL"));
    }
    Ok(value.to_string())
}

pub(crate) fn group_not_found(board_id: &str) -> RpcError {
    RpcError::new(
        "not_found",
        format!("group {board_id:?} was not found"),
        "create the Group with ownerAgentUUID and title first",
    )
}

pub struct JoinInput {
    pub name: String,
    pub driver: String,
    pub state: Option<String>,
    pub role: Option<String>,
    pub terminal: Option<String>,
    pub worktree: Option<String>,
}

pub struct PostInput {
    pub author: String,
    pub body: String,
    pub kind: Option<String>,
    pub worktree: Option<String>,
}

pub fn validate_board_id(board_id: &str) -> Result<(), RpcError> {
    let bad = |why: String| {
        RpcError::new(
            "invalid_board",
            format!("board id {board_id:?} {why}"),
            "use a plain board id matching [A-Za-z0-9][A-Za-z0-9._-]* without '..'",
        )
    };
    if board_id.trim().is_empty() {
        return Err(bad("must not be empty".into()));
    }
    if board_id == "." || board_id == ".." || board_id.contains("..") {
        return Err(bad("must not contain '..'".into()));
    }
    let mut bytes = board_id.bytes();
    if !bytes.next().is_some_and(|b| b.is_ascii_alphanumeric()) {
        return Err(bad("must start with an ASCII letter or digit".into()));
    }
    if !bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-')) {
        return Err(bad("may contain only ASCII letters, digits, '.', '_' and '-'".into()));
    }
    Ok(())
}

pub fn is_member_name(value: &str) -> bool {
    if value == MENTION_ALL {
        return false;
    }
    let bytes = value.as_bytes();
    if bytes.is_empty() || bytes.len() > MEMBER_NAME_MAX {
        return false;
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    bytes[1..].iter().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

pub fn validate_member_name(value: &str) -> Result<(), RpcError> {
    if is_member_name(value) {
        return Ok(());
    }
    Err(RpcError::new(
        "invalid_member_name",
        format!(
            "swarm member name {value:?} is invalid: use 1-{MEMBER_NAME_MAX} lowercase ASCII characters matching ^[a-z0-9][a-z0-9_-]{{0,23}}$ and excluding reserved '{MENTION_ALL}'"
        ),
        "use a short lowercase role name; 'all' is reserved for @all broadcasts",
    ))
}

fn validate_driver(driver: &str) -> Result<(), RpcError> {
    if driver == DEFAULT_DRIVER {
        return Ok(());
    }
    Err(RpcError::new(
        "invalid_member",
        format!("swarm member driver {driver:?} must be {DEFAULT_DRIVER:?}"),
        "torcho core delivers wakeups through its own terminal transport; omit --driver or pass torcho",
    ))
}

fn validate_line(field: &str, value: &str) -> Result<String, RpcError> {
    if value.trim().is_empty() {
        return Err(RpcError::new(
            "invalid_member",
            format!("swarm member field {field:?} must be a non-empty string"),
            format!("pass a non-empty single-line --{field}"),
        ));
    }
    if value.chars().any(char::is_control) {
        return Err(RpcError::new(
            "invalid_member",
            format!("swarm member field {field:?} must not contain control characters"),
            format!("pass --{field} on one line"),
        ));
    }
    Ok(value.to_string())
}

fn validate_optional_line(field: &str, value: Option<String>) -> Result<Option<String>, RpcError> {
    value.map(|value| validate_line(field, &value)).transpose()
}

fn validate_body(body: &str) -> Result<String, RpcError> {
    if body.trim().is_empty() {
        return Err(RpcError::new(
            "invalid_message",
            "swarm message body must not be blank",
            "pass --body <text> or --file <path> with a non-blank message",
        ));
    }
    Ok(body.to_string())
}

pub fn member_not_found(name: &str, board_id: &str) -> RpcError {
    RpcError::new(
        "member_not_found",
        format!("swarm member {name:?} is not registered on board {board_id:?}"),
        format!("run `torcho group roster {board_id}` or join it with `torcho group join {board_id} --name {name}`"),
    )
}

pub fn member_killed(name: &str, board_id: &str) -> RpcError {
    RpcError::new(
        "member_killed",
        format!("swarm member {name:?} on board {board_id:?} is killed and cannot be resurrected or changed"),
        "killed is terminal; wake or join a different member",
    )
}

pub fn sort_members(members: &mut [Member]) {
    members.sort_by(|left, right| {
        (left.registered_ms, left.name.as_str()).cmp(&(right.registered_ms, right.name.as_str()))
    });
}

fn is_word_or_address_glue(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'@' | b'.'
                | b'_'
                | b'%'
                | b'+'
                | b'-'
                | b'!'
                | b'#'
                | b'$'
                | b'&'
                | b'\''
                | b'*'
                | b'/'
                | b'='
                | b'?'
                | b'^'
                | b'`'
                | b'{'
                | b'|'
                | b'}'
                | b'~'
        )
}

fn is_name_character(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
}

fn is_name_continuation(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'@')
}

fn fence_marker(trimmed: &str) -> Option<(u8, usize)> {
    let bytes = trimmed.as_bytes();
    let marker = *bytes.first()?;
    if marker != b'`' && marker != b'~' {
        return None;
    }
    let len = bytes.iter().take_while(|byte| **byte == marker).count();
    (len >= 3).then_some((marker, len))
}

fn closes_fence(trimmed: &str, marker: u8, len: usize) -> bool {
    let bytes = trimmed.as_bytes();
    let run = bytes.iter().take_while(|byte| **byte == marker).count();
    run >= len && trimmed[run..].trim().is_empty()
}

fn inline_code_end(line: &str, index: usize) -> Option<usize> {
    let bytes = line.as_bytes();
    let run = bytes[index..].iter().take_while(|byte| **byte == b'`').count();
    let mut cursor = index + run;
    while cursor < bytes.len() {
        if bytes[cursor] == b'`' {
            let close = bytes[cursor..].iter().take_while(|byte| **byte == b'`').count();
            if close == run {
                return Some(cursor + close);
            }
            cursor += close;
        } else {
            cursor += 1;
        }
    }
    None
}

fn double_quote_end(line: &str, index: usize) -> Option<usize> {
    line[index + 1..].find('"').map(|offset| index + 1 + offset + 1)
}

fn scan_line_mentions(line: &str, mentions: &mut Vec<String>) {
    let bytes = line.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] == b'`' {
            let run = bytes[index..].iter().take_while(|byte| **byte == b'`').count();
            if let Some(end) = inline_code_end(line, index) {
                index = end;
            } else {
                index += run;
            }
            continue;
        }
        if bytes[index] == b'"' {
            if let Some(end) = double_quote_end(line, index) {
                index = end;
            } else {
                index += 1;
            }
            continue;
        }
        if bytes[index] != b'@' {
            index += 1;
            continue;
        }
        if index > 0 && (is_word_or_address_glue(bytes[index - 1]) || bytes[index - 1] == b'\\') {
            index += 1;
            continue;
        }
        let mut end = index + 1;
        while end < bytes.len() && is_name_character(bytes[end]) {
            end += 1;
        }
        let token = &line[index + 1..end];
        let next = bytes.get(end).copied();
        if (token != MENTION_ALL && !is_member_name(token)) || next.is_some_and(is_name_continuation) {
            index += 1;
            continue;
        }
        if !mentions.iter().any(|mention| mention == token) {
            mentions.push(token.to_string());
        }
        index = end;
    }
}

/// Deterministic `@mention` extraction shared by post, wait, and monitor.
/// `user@example.com` is never a mention; uppercase and over-long names are
/// ignored; quoted and code text are skipped; names keep first-appearance
/// order and are deduplicated.
pub fn extract_mentions(body: &str) -> Vec<String> {
    let mut mentions: Vec<String> = Vec::new();
    let mut fence: Option<(u8, usize)> = None;
    for raw_line in body.split('\n') {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let trimmed = line.trim_start();
        if let Some((marker, len)) = fence {
            if closes_fence(trimmed, marker, len) {
                fence = None;
            }
            continue;
        }
        if let Some(marker) = fence_marker(trimmed) {
            fence = Some(marker);
            continue;
        }
        if trimmed.starts_with('>') {
            continue;
        }
        scan_line_mentions(line, &mut mentions);
    }
    mentions
}

pub fn mentions_of(message: &Message) -> Vec<String> {
    if message.mentions.is_empty() { extract_mentions(&message.body) } else { message.mentions.clone() }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
pub struct WakeTarget {
    pub name: String,
    pub explicit: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WakeTargets {
    pub broadcast: bool,
    pub targets: Vec<WakeTarget>,
}

/// Deterministic wake target set: `@all` expands to every non-killed member
/// except the author whose joined_seq is before the message, sorted by name;
/// explicit mentions follow in first-appearance order, skipping the author,
/// duplicates, and members whose joined_seq is not before the message. Unknown
/// names stay in the set so delivery reports them instead of dropping them.
pub fn resolve_wake_targets(mentions: &[String], author: &str, message_seq: u64, members: &[Member]) -> WakeTargets {
    let broadcast = mentions.iter().any(|mention| mention == MENTION_ALL);
    let eligible = |name: &str| {
        members.iter().find(|member| member.name == name).is_none_or(|member| member.joined_seq < message_seq)
    };
    let mut explicit_names: Vec<String> = Vec::new();
    for mention in mentions {
        if mention == MENTION_ALL || mention == author || !eligible(mention) {
            continue;
        }
        if !explicit_names.iter().any(|name| name == mention) {
            explicit_names.push(mention.clone());
        }
    }
    let mut ordered: Vec<String> = Vec::new();
    let push = |name: String, ordered: &mut Vec<String>| {
        if !ordered.iter().any(|existing| existing == &name) {
            ordered.push(name);
        }
    };
    if broadcast {
        let mut names: Vec<String> = members
            .iter()
            .filter(|member| {
                member.name != author && member.state != MemberState::Killed && member.joined_seq < message_seq
            })
            .map(|member| member.name.clone())
            .collect();
        names.sort();
        for name in names {
            push(name, &mut ordered);
        }
    }
    for name in &explicit_names {
        push(name.clone(), &mut ordered);
    }
    let targets = ordered
        .into_iter()
        .map(|name| WakeTarget { explicit: explicit_names.iter().any(|explicit| explicit == &name), name })
        .collect();
    WakeTargets { broadcast, targets }
}

pub fn wake_notice(board_id: &str, seq: u64, author: &str, member: &str) -> String {
    format!(
        "[swarm] board {board_id} #{seq} from {author} for @{member}: run `torcho group wait {board_id} --member {member} --since {} --all-messages`",
        seq.saturating_sub(1)
    )
}

pub fn stall_nudge_body(input: &StallNudgeInput) -> String {
    let idle = input
        .idle_for_seconds
        .map(|seconds| format!("{}s", seconds.round() as u64))
        .unwrap_or_else(|| "an unknown time".into());
    let catch_up = if input.anchor_seq > 0 {
        format!(
            " Run `torcho group wait {} --member {} --since {} --all-messages` and move the work forward.",
            input.board_id,
            input.target,
            input.anchor_seq - 1
        )
    } else {
        " Check the board and move the work forward.".into()
    };
    format!(
        "@{} swarm stall on board {}: no member is working (reason {}, idle {idle}, head #{}).{catch_up}",
        input.target,
        input.board_id,
        input.reason.name(),
        input.head_seq,
    )
}

pub struct StallNudgeInput<'a> {
    pub board_id: &'a str,
    pub target: &'a str,
    pub reason: StallReason,
    pub idle_for_seconds: Option<f64>,
    pub head_seq: u64,
    pub anchor_seq: u64,
}

pub fn is_wake_trigger(message: &Message, member: &str, mentions_only: bool) -> bool {
    if message.author == member {
        return false;
    }
    if !mentions_only {
        return true;
    }
    let mentions = mentions_of(message);
    mentions.iter().any(|mention| mention == member || mention == MENTION_ALL)
}

#[derive(Clone, Debug, PartialEq, Default)]
pub struct WaitScan {
    pub messages: Vec<Message>,
    pub matched_seqs: Vec<u64>,
    pub last_seq: u64,
}

pub fn scan_wait(board: Option<&Board>, member: &str, since: u64, mentions_only: bool) -> WaitScan {
    scan_wait_with_grant(board, member, since, mentions_only, false)
}

pub fn scan_wait_with_grant(
    board: Option<&Board>,
    member: &str,
    since: u64,
    mentions_only: bool,
    allow_pre_join: bool,
) -> WaitScan {
    let Some(board) = board else { return WaitScan::default() };
    let effective_since = if allow_pre_join {
        since
    } else {
        let joined_floor = board.members.iter().find(|entry| entry.name == member).map_or(0, |entry| entry.joined_seq);
        since.max(joined_floor)
    };
    let messages: Vec<Message> =
        board.messages.iter().filter(|message| message.seq > effective_since).cloned().collect();
    let matched_seqs: Vec<u64> = messages
        .iter()
        .filter(|message| is_wake_trigger(message, member, mentions_only))
        .map(|message| message.seq)
        .collect();
    WaitScan { messages, matched_seqs, last_seq: board.messages.last().map_or(0, |message| message.seq) }
}
