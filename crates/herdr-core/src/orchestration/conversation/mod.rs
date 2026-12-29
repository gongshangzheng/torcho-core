//! Read-only conversation search: explicit scope, bounded summaries, stable
//! locators, and cursors bound to query, caller, and source version.

pub mod codex;
pub mod index;

use crate::orchestration::swarm::Board;
use crate::rpc::RpcError;

pub const KIND_UNSUPPORTED: &str = "unsupported";
pub const KIND_UNRESOLVED: &str = "unresolved";
pub const KIND_INCOMPLETE: &str = "incomplete";
pub const KIND_UNAVAILABLE: &str = "unavailable";
pub const KIND_STALE_CURSOR: &str = "stale_cursor";
pub const KIND_INVALID_LOCATOR: &str = "invalid_locator";

pub const DEFAULT_LIMIT: usize = 20;
pub const MAX_LIMIT: usize = 100;
pub const MAX_SUMMARY_CHARS: usize = 240;
pub const MAX_CONTEXT: usize = 50;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    Group,
    Subagent,
}

impl Scope {
    pub fn parse(raw: &str) -> Result<Scope, RpcError> {
        match raw {
            "group" => Ok(Scope::Group),
            "subagent" => Ok(Scope::Subagent),
            other => Err(RpcError::invalid_params(format!("conversation scope {other:?} must be group or subagent"))),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Scope::Group => "group",
            Scope::Subagent => "subagent",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Order {
    #[default]
    Descending,
    Ascending,
}

impl Order {
    pub fn parse(raw: &str) -> Result<Order, RpcError> {
        match raw {
            "desc" | "descending" => Ok(Order::Descending),
            "asc" | "ascending" => Ok(Order::Ascending),
            other => Err(RpcError::invalid_params(format!(
                "conversation order {other:?} must be desc or asc"
            ))),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Order::Descending => "desc",
            Order::Ascending => "asc",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SearchQuery {
    pub query: Option<String>,
    pub start_ms: Option<u64>,
    pub end_ms: Option<u64>,
    pub role: Option<String>,
    pub author: Option<String>,
    pub member: Option<String>,
    pub kind: Option<String>,
    pub source: Option<String>,
    pub limit: usize,
    pub order: Order,
}

impl SearchQuery {
    pub fn validate_for(self, scope: Scope) -> Result<SearchQuery, RpcError> {
        if self.limit == 0 || self.limit > MAX_LIMIT {
            return Err(RpcError::invalid_params(format!(
                "conversation limit {} must be between 1 and {MAX_LIMIT}",
                self.limit
            )));
        }
        if let (Some(start), Some(end)) = (self.start_ms, self.end_ms)
            && start > end
        {
            return Err(RpcError::invalid_params("time_start must not be after time_end"));
        }
        match scope {
            Scope::Group => {
                if self.role.is_some() {
                    return Err(RpcError::invalid_params("role is not a valid filter for scope=group"));
                }
                if self.source.as_deref().is_some_and(|source| source != "group") {
                    return Err(RpcError::invalid_params("scope=group accepts only source=group"));
                }
            }
            Scope::Subagent => {
                if self.author.is_some() || self.member.is_some() || self.kind.is_some() {
                    return Err(RpcError::invalid_params(
                        "author, member, and kind are not valid filters for scope=subagent",
                    ));
                }
                if self.source.as_deref().is_some_and(|source| source != "codex") {
                    return Err(RpcError::new(
                        KIND_UNSUPPORTED,
                        "only the codex provider is supported for scope=subagent",
                        "omit --source or pass --source codex",
                    ));
                }
            }
        }
        Ok(self)
    }

    /// Exact description of the filter state, used to bind a cursor.
    pub fn signature(&self) -> String {
        let opt = |value: &Option<String>| value.clone().unwrap_or_default();
        format!(
            "q={:?}|start={:?}|end={:?}|role={}|author={}|member={}|kind={}|source={}|limit={}|order={}",
            self.query,
            self.start_ms,
            self.end_ms,
            opt(&self.role),
            opt(&self.author),
            opt(&self.member),
            opt(&self.kind),
            opt(&self.source),
            self.limit,
            self.order.name()
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CursorState {
    pub scope: String,
    pub target: String,
    pub signature: String,
    pub source_version: String,
    pub caller: String,
    pub authorization: String,
    pub offset: usize,
}

impl CursorState {
    pub fn encode(&self) -> String {
        let payload = serde_json::json!({
            "s": self.scope,
            "t": self.target,
            "q": self.signature,
            "v": self.source_version,
            "c": self.caller,
            "a": self.authorization,
            "o": self.offset,
        });
        base64_url_encode(serde_json::to_vec(&payload).expect("cursor serializes"))
    }

    pub fn decode(raw: &str) -> Result<CursorState, RpcError> {
        let bytes = base64_url_decode(raw).ok_or_else(|| invalid_cursor("cursor is not valid base64url"))?;
        let value: serde_json::Value =
            serde_json::from_slice(&bytes).map_err(|_| invalid_cursor("cursor is not valid JSON"))?;
        let field = |name: &str| {
            value
                .get(name)
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
                .ok_or_else(|| invalid_cursor("cursor is missing a bound field"))
        };
        let offset = value
            .get("o")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| invalid_cursor("cursor is missing its offset"))? as usize;
        Ok(CursorState {
            scope: field("s")?,
            target: field("t")?,
            signature: field("q")?,
            source_version: field("v")?,
            caller: field("c")?,
            authorization: field("a")?,
            offset,
        })
    }

    pub fn check_binding(
        &self,
        scope: Scope,
        target: &str,
        query: &SearchQuery,
        source_version: &str,
        caller: &str,
        authorization: &str,
    ) -> Result<usize, RpcError> {
        if self.scope != scope.name() || self.target != target || self.signature != query.signature() {
            return Err(invalid_params_cursor());
        }
        if self.caller != caller {
            return Err(invalid_params_cursor());
        }
        if self.authorization != authorization || self.source_version != source_version {
            return Err(RpcError::new(
                KIND_STALE_CURSOR,
                "the conversation source or caller authorization changed since this cursor was issued",
                "start a new search from the first page",
            ));
        }
        Ok(self.offset)
    }
}

pub fn invalid_params_cursor() -> RpcError {
    RpcError::new(
        "invalid_params",
        "cursor was issued for a different scope, target, filter, page size, ordering, or caller",
        "start a new search instead of reusing this cursor",
    )
}

fn invalid_cursor(message: &str) -> RpcError {
    RpcError::new("invalid_params", format!("invalid conversation cursor: {message}"), "start a new search")
}

fn base64_url_encode(bytes: Vec<u8>) -> String {
    use base64::Engine as _;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn base64_url_decode(raw: &str) -> Option<Vec<u8>> {
    use base64::Engine as _;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(raw).ok()
}

/// Cut a message to the summary ceiling without splitting a character.
pub fn summarize(text: &str) -> (String, bool) {
    if text.chars().count() <= MAX_SUMMARY_CHARS {
        return (text.to_string(), false);
    }
    let mut out: String = text.chars().take(MAX_SUMMARY_CHARS - 1).collect();
    out.push('…');
    (out, true)
}

/// Return the query terms that occur in the body, lowercased and deduplicated.
pub fn matched_terms(query: Option<&str>, body: &str) -> Vec<String> {
    let Some(query) = query.map(str::trim).filter(|query| !query.is_empty()) else { return Vec::new() };
    let haystack = body.to_lowercase();
    let mut terms = Vec::new();
    for term in query.split_whitespace() {
        let lower = term.to_lowercase();
        if haystack.contains(lower.as_str()) && !terms.contains(&lower) {
            terms.push(lower);
        }
    }
    terms
}

/// Bound the snippet to the summary ceiling while keeping the first match in view.
pub fn snippet_for(body: &str, terms: &[String]) -> (String, bool) {
    let total = body.chars().count();
    if total <= MAX_SUMMARY_CHARS {
        return (body.to_string(), false);
    }
    let lower = body.to_lowercase();
    let Some(hit_byte) = terms.iter().filter_map(|term| lower.find(term.as_str())).min() else {
        return summarize(body);
    };
    let hit_char = lower[..hit_byte].chars().count().min(total);
    let budget = MAX_SUMMARY_CHARS - 2;
    let start = hit_char.saturating_sub(budget / 2).min(total - budget);
    let end = start + budget;
    let mut out = String::new();
    if start > 0 {
        out.push('…');
    }
    out.extend(body.chars().skip(start).take(end - start));
    if end < total {
        out.push('…');
    }
    (out, true)
}

/// Visible group message, decoded from one authoritative Board snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupMessageView {
    pub board_id: String,
    pub seq: u64,
    pub ts_ms: u64,
    pub author: String,
    pub kind: String,
    pub body: String,
}

impl GroupMessageView {
    pub fn locator(&self) -> String {
        format!("group:{}:{}", self.board_id, self.seq)
    }
}

pub fn parse_group_locator(raw: &str) -> Result<(String, u64), RpcError> {
    let rest = raw
        .strip_prefix("group:")
        .ok_or_else(|| RpcError::new(KIND_INVALID_LOCATOR, "locator is not a group message locator", "use a locator returned by conversation search"))?;
    let (board_id, seq) = rest
        .rsplit_once(':')
        .ok_or_else(|| RpcError::new(KIND_INVALID_LOCATOR, "group locator has no seq", "use a locator returned by conversation search"))?;
    crate::orchestration::swarm::validate_board_id(board_id).map_err(|_| {
        RpcError::new(KIND_INVALID_LOCATOR, "group locator has an invalid board_id", "use a locator returned by conversation search")
    })?;
    let seq = seq.parse::<u64>().map_err(|_| {
        RpcError::new(KIND_INVALID_LOCATOR, "group locator has a non-numeric seq", "use a locator returned by conversation search")
    })?;
    Ok((board_id.to_string(), seq))
}

pub fn match_text(query: Option<&str>, body: &str) -> bool {
    let Some(query) = query.map(str::trim).filter(|query| !query.is_empty()) else { return true };
    let haystack = body.to_lowercase();
    query.split_whitespace().all(|term| haystack.contains(term.to_lowercase().as_str()))
}

pub fn match_time(query: &SearchQuery, ts_ms: u64) -> bool {
    query.start_ms.is_none_or(|start| ts_ms >= start) && query.end_ms.is_none_or(|end| ts_ms <= end)
}

/// Filter and order the messages the caller is authorized to see. Permission
/// filtering is applied by the caller before this function, so pagination
/// counts only readable messages.
pub fn select_group_messages(
    messages: &[GroupMessageView],
    query: &SearchQuery,
) -> Vec<GroupMessageView> {
    let mut matched: Vec<GroupMessageView> = messages
        .iter()
        .filter(|message| match_text(query.query.as_deref(), &message.body))
        .filter(|message| match_time(query, message.ts_ms))
        .filter(|message| query.author.as_deref().is_none_or(|author| message.author == author))
        .filter(|message| query.member.as_deref().is_none_or(|author| message.author == author))
        .filter(|message| query.kind.as_deref().is_none_or(|kind| message.kind == kind))
        .cloned()
        .collect();
    sort_group_messages(&mut matched, query.order);
    matched
}

pub fn sort_group_messages(messages: &mut [GroupMessageView], order: Order) {
    let ascending = order == Order::Ascending;
    messages.sort_by(|left, right| {
        let time = left.ts_ms.cmp(&right.ts_ms);
        let position = left.board_id.cmp(&right.board_id).then(left.seq.cmp(&right.seq));
        let combined = time.then(position);
        if ascending { combined } else { combined.reverse() }
    });
}

pub fn from_board(board: &Board) -> Vec<GroupMessageView> {
    board
        .messages
        .iter()
        .map(|message| GroupMessageView {
            board_id: board.board_id.as_str().to_string(),
            seq: message.seq,
            ts_ms: message.ts_ms,
            author: message.author.clone(),
            kind: message.kind.name().to_string(),
            body: message.body.clone(),
        })
        .collect()
}

/// A group message visible to a member at `joined_seq`. `granted` permits
/// reading before the member's join watermark; an explicit pre-join request
/// without it is refused instead of silently clamped.
pub fn filter_by_watermark(
    messages: Vec<GroupMessageView>,
    joined_seq: u64,
    requested_before_join: bool,
    granted: bool,
) -> Result<Vec<GroupMessageView>, RpcError> {
    if requested_before_join && !granted {
        return Err(RpcError::new(
            crate::orchestration::swarm::KIND_HISTORICAL_READ_DENIED,
            format!("cannot search messages before joined_seq {joined_seq} without a historical-read grant"),
            "search only after joined_seq or obtain an audited historical-read PermissionGrant",
        ));
    }
    let floor = if granted { 0 } else { joined_seq };
    Ok(messages.into_iter().filter(|message| message.seq > floor || granted).collect())
}

#[cfg(test)]
mod tests;
