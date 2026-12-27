use super::*;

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

pub(super) fn describe_conversation_show(value: &Value) -> String {
    let item = &value["item"];
    let mut lines = vec![
        item["locator"].as_str().unwrap_or("-").to_string(),
        item["body"].as_str().unwrap_or_default().to_string(),
    ];
    for (label, key) in [("before", "before"), ("after", "after")] {
        for context in value[key].as_array().into_iter().flatten() {
            lines.push(format!("{label} {}", item_line(context)));
        }
    }
    lines.join("\n")
}

pub(super) fn search(paths: &Paths, p: crate::api::ConversationSearchParams) -> Result<Out, RpcError> {
    let result = call(paths, "orchestration.conversation.search", with_caller(paths, to(&p)))?;
    Ok(Out { human: describe_conversation_search(&result), json: result })
}

pub(super) fn show(paths: &Paths, p: crate::api::ConversationShowParams) -> Result<Out, RpcError> {
    let result = call(paths, "orchestration.conversation.show", with_caller(paths, to(&p)))?;
    Ok(Out { human: describe_conversation_show(&result), json: result })
}
