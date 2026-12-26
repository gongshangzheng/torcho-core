use super::orch::with_caller;
use super::output::{clip_chars, clip_title, one_line};
use super::{Out, call, to};

const AGENT_HEAD_MAX_WIDTH: usize = 48;
use crate::api::AgentListParams;
use crate::paths::Paths;
use crate::rpc::RpcError;
use clap::Subcommand;
use serde_json::Value;

#[derive(Subcommand)]
pub(super) enum AgentCmd {
    /// List the caller's direct child agents (--all includes retired direct children).
    Ls(AgentLsArgs),
}

#[derive(clap::Args)]
pub(super) struct AgentLsArgs {
    #[command(flatten)]
    pub params: AgentListParams,
}

pub(super) fn run(paths: &Paths, action: AgentCmd) -> Result<Out, RpcError> {
    match action {
        AgentCmd::Ls(args) => {
            let result = call(paths, "agent.list", with_caller(paths, to(&args.params)))?;
            let human = describe(&result, &args.params);
            Ok(Out { human, json: result })
        }
    }
}

fn describe(result: &Value, params: &AgentListParams) -> String {
    let mut columns =
        vec![("HANDLE", "handle"), ("ROLE", "role"), ("STATE", "state"), ("COMMIT", "commit"), ("TITLE", "title")];
    if params.workspace {
        columns.push(("WORKSPACE", "workspace"));
    }
    if params.parent {
        columns.push(("PARENT", "parent"));
    }
    if params.run {
        columns.push(("RUN", "run"));
    }
    let rows: Vec<Vec<String>> = result["agents"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|row| columns.iter().map(|&(_, key)| cell(row.get(key), key)).collect())
        .collect();
    let mut widths: Vec<usize> = columns.iter().map(|(header, _)| header.chars().count()).collect();
    for row in &rows {
        for (index, value) in row.iter().enumerate() {
            widths[index] = widths[index].max(value.chars().count());
        }
    }
    let mut lines = Vec::with_capacity(rows.len() + 2);
    lines.push(render_line(&columns.iter().map(|(header, _)| (*header).to_string()).collect::<Vec<_>>(), &widths));
    for row in &rows {
        lines.push(render_line(row, &widths));
    }
    if let Some(hidden) = result["hidden"].as_u64().filter(|count| *count > 0) {
        lines.push(format!("{hidden} hidden (--all)"));
    }
    lines.join("\n")
}

fn cell(value: Option<&Value>, key: &str) -> String {
    match value.and_then(Value::as_str).filter(|text| !text.is_empty()) {
        Some(text) if key == "title" => clip_title(text),
        Some(text) if key == "commit" => clip_chars(text.lines().next().unwrap_or(""), AGENT_HEAD_MAX_WIDTH),
        Some(text) => one_line(text),
        None => "-".to_string(),
    }
}

fn render_line(values: &[String], widths: &[usize]) -> String {
    let padded: Vec<String> =
        values.iter().zip(widths).map(|(value, width)| format!("{value:<width$}", width = *width)).collect();
    padded.join("  ").trim_end().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn table_keeps_default_header_with_empty_agents_and_fixed_extra_column_order() {
        let empty = describe(&json!({"agents": []}), &AgentListParams::default());
        assert_eq!(empty, "HANDLE  ROLE  STATE  COMMIT  TITLE");
        let params = AgentListParams { workspace: true, parent: true, run: true, ..Default::default() };
        let text = describe(
            &json!({
                "agents": [{
                    "handle": "executor-1", "role": null, "state": "active", "commit": null, "title": null,
                    "workspace": "ws-one", "parent": null, "run": "node-h"
                }],
                "hidden": 2
            }),
            &params,
        );
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(
            lines[0].split_whitespace().collect::<Vec<_>>(),
            vec!["HANDLE", "ROLE", "STATE", "COMMIT", "TITLE", "WORKSPACE", "PARENT", "RUN"]
        );
        assert!(lines[1].contains("ws-one") && lines[1].contains("node-h"));
        assert_eq!(lines[2], "2 hidden (--all)");

        let long_head = format!("abc1234 {}\nsecond line ignored", "x".repeat(80));
        let bounded = cell(Some(&json!(long_head)), "commit");
        assert!(bounded.chars().count() <= AGENT_HEAD_MAX_WIDTH, "{bounded}");
        assert!(!bounded.contains("second line"), "{bounded}");
    }
}
