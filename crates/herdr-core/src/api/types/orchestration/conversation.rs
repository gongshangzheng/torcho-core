use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

fn default_conversation_limit() -> usize {
    crate::orchestration::conversation::DEFAULT_LIMIT
}

fn default_conversation_order() -> String {
    crate::orchestration::conversation::Order::Descending.name().to_string()
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct ConversationSearchParams {
    /// Explicit scope: `group` or `subagent`.
    pub scope: String,
    /// Stable target: group UUID, board id, agent UUID, or agent handle.
    pub target: String,
    /// Local lexical query; whitespace-separated terms are all required.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query: Option<String>,
    /// Inclusive lower bound in Unix milliseconds.
    #[arg(long = "time-start")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_start_ms: Option<u64>,
    /// Inclusive upper bound in Unix milliseconds.
    #[arg(long = "time-end")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_end_ms: Option<u64>,
    /// Message role (subagent scope only: user or assistant).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// Message author (group scope only).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    /// Group member author (group scope only).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member: Option<String>,
    /// Message kind (group scope only).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Source filter: group accepts `group`, subagent accepts `codex`.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// Page size, 1 through 100.
    #[arg(long, default_value_t = default_conversation_limit())]
    #[serde(default = "default_conversation_limit")]
    pub limit: usize,
    /// Ordering: `desc` (default) or `asc`.
    #[arg(long, default_value = "desc")]
    #[serde(default = "default_conversation_order")]
    pub order: String,
    /// Opaque cursor returned by a previous page of the same query.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Explicit audited grant allowing reads at or before the member's `joined_seq`.
    #[arg(skip)]
    #[serde(default)]
    pub historical_read_grant: bool,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct ConversationShowParams {
    /// Explicit scope: `group` or `subagent`.
    pub scope: String,
    /// Stable target: group UUID, board id, agent UUID, or agent handle.
    pub target: String,
    /// Stable locator returned by conversation search.
    pub locator: String,
    /// Number of preceding messages to include (0 through 50).
    #[arg(long, default_value_t = 0)]
    #[serde(default)]
    pub before: usize,
    /// Number of following messages to include (0 through 50).
    #[arg(long, default_value_t = 0)]
    #[serde(default)]
    pub after: usize,
    /// Do not summarize adjacent context bodies locally.
    #[arg(long)]
    #[serde(default)]
    pub full: bool,
    /// Explicit audited grant allowing reads at or before the member's `joined_seq`.
    #[arg(skip)]
    #[serde(default)]
    pub historical_read_grant: bool,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct ConversationItemView {
    pub locator: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub snippet: String,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub matched_terms: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub board_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct ConversationShowItem {
    pub locator: String,
    pub body: String,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub board_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item_id: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct ConversationSearchResult {
    pub scope: String,
    pub source: String,
    pub target: String,
    pub source_version: String,
    pub items: Vec<ConversationItemView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct ConversationShowResult {
    pub scope: String,
    pub source: String,
    pub target: String,
    pub source_version: String,
    pub item: ConversationShowItem,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub before: Vec<ConversationItemView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub after: Vec<ConversationItemView>,
    pub truncated_before: bool,
    pub truncated_after: bool,
}
