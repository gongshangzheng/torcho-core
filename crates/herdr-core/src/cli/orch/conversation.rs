use super::*;
use clap::Args;

fn item_line(item: &Value) -> String {
    let locator = item["locator"].as_str().unwrap_or("-");
    let who = item["author"].as_str().or_else(|| item["role"].as_str()).unwrap_or("-");
    let ts = item["ts_ms"].as_u64().map_or_else(|| "-".to_string(), |value| value.to_string());
    let snippet = item["snippet"].as_str().unwrap_or("").replace('\n', " ");
    format!("{locator} · {who} · {ts} · {snippet}")
}

pub(super) fn describe_conversation_search(value: &Value) -> String {
    let mut lines: Vec<String> = value["items"]
        .as_array()
        .into_iter()
        .flatten()
        .map(item_line)
        .collect();
    if lines.is_empty() {
        lines.push("no conversation matches".to_string());
    }
    if value["has_more"] == true
        && let Some(cursor) = value["next_cursor"].as_str()
    {
        lines.push(format!("more: {cursor}"));
    }
    lines.join("\n")
}

#[derive(Args)]
pub(in crate::cli) struct GroupSearchArgs {
    /// Group handle or board id.
    #[arg(value_name = "GROUP_HANDLE")]
    pub group: String,
    /// Local lexical query; whitespace-separated terms are all required.
    #[arg(long)]
    pub query: Option<String>,
    /// Inclusive lower bound in Unix milliseconds.
    #[arg(long = "time-start")]
    pub time_start_ms: Option<u64>,
    /// Inclusive upper bound in Unix milliseconds.
    #[arg(long = "time-end")]
    pub time_end_ms: Option<u64>,
    /// Message author.
    #[arg(long)]
    pub author: Option<String>,
    /// Group member author.
    #[arg(long)]
    pub member: Option<String>,
    /// Message kind.
    #[arg(long)]
    pub kind: Option<String>,
    /// Source filter.
    #[arg(long)]
    pub source: Option<String>,
    /// Page size, 1 through 100.
    #[arg(long, default_value_t = crate::orchestration::conversation::DEFAULT_LIMIT)]
    pub limit: usize,
    /// Ordering: `desc` (default) or `asc`.
    #[arg(long, default_value = "desc")]
    pub order: String,
    /// Opaque cursor returned by a previous page of the same query.
    #[arg(long)]
    pub cursor: Option<String>,
}

pub(in crate::cli) fn run_group_search(paths: &Paths, args: GroupSearchArgs) -> Result<Out, RpcError> {
    let p = crate::api::ConversationSearchParams {
        scope: "group".into(),
        target: args.group,
        query: args.query,
        time_start_ms: args.time_start_ms,
        time_end_ms: args.time_end_ms,
        role: None,
        author: args.author,
        member: args.member,
        kind: args.kind,
        source: args.source,
        limit: args.limit,
        order: args.order,
        cursor: args.cursor,
        historical_read_grant: false,
        caller: None,
        coordinator_token: None,
        run_capability: None,
        run_generation: None,
    };
    let result = call(paths, "orchestration.conversation.search", with_caller(paths, to(&p)))?;
    Ok(Out { human: describe_conversation_search(&result), json: result })
}
