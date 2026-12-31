use super::*;
use crate::api::{AgentListParams, IdleOrWorking, InterruptParams, RunSendParams, TerminalForceParams};
use crate::cli::output::{clip_chars, one_line};

const LATEST_MAX_WIDTH: usize = 48;

#[derive(clap::Args)]
pub(super) struct ChildListArgs {
    /// Include retired direct children.
    #[arg(long)]
    pub all: bool,
    /// Append the bound Worktree handle column.
    #[arg(long)]
    pub workspace: bool,
    /// Append the parent agent handle column.
    #[arg(long)]
    pub parent: bool,
    /// Append the bound node handle column.
    #[arg(long)]
    pub run: bool,
}

#[derive(clap::Args)]
pub(super) struct ChildShowArgs {
    /// Direct child handle.
    #[arg(value_name = "CHILD_HANDLE")]
    pub child: String,
}

#[derive(clap::Args)]
pub(super) struct ChildSendArgs {
    /// Direct child handle.
    #[arg(value_name = "CHILD_HANDLE")]
    pub child: String,
    /// Text to paste and submit.
    #[arg(value_name = "TEXT")]
    pub text: String,
    /// Type even if the program is blocked.
    #[arg(long)]
    pub force: bool,
    /// Only type if the status is exactly this.
    #[arg(long = "if", value_name = "STATUS")]
    pub only_if: Option<IdleOrWorking>,
    /// Wait for the turn this send started.
    #[arg(long)]
    pub wait: bool,
    /// With --wait: seconds before the wait checks in.
    #[arg(long, value_parser = seconds)]
    pub timeout: Option<f64>,
}

#[derive(clap::Args)]
pub(super) struct ChildInterruptArgs {
    /// Direct child handle.
    #[arg(value_name = "CHILD_HANDLE")]
    pub child: String,
    /// Seconds to watch for an effect.
    #[arg(long, value_parser = seconds)]
    pub timeout: Option<f64>,
}

#[derive(clap::Args)]
pub(super) struct ChildKillArgs {
    /// Direct child handles, in output order.
    #[arg(required = true, value_name = "CHILD_HANDLE")]
    pub children: Vec<String>,
}

pub(super) fn run(paths: &Paths, action: ChildCmd) -> Result<(Out, i32), RpcError> {
    match action {
        ChildCmd::List(args) => Ok((list(paths, args)?, 0)),
        ChildCmd::Show(args) => Ok((show(paths, args)?, 0)),
        ChildCmd::Send(args) => Ok((send(paths, args)?, 0)),
        ChildCmd::Interrupt(args) => Ok((interrupt(paths, args)?, 0)),
        ChildCmd::Kill(args) => kill(paths, args),
    }
}

fn list(paths: &Paths, args: ChildListArgs) -> Result<Out, RpcError> {
    let params = AgentListParams {
        children: true,
        commands: true,
        all: args.all,
        workspace: args.workspace,
        parent: args.parent,
        run: args.run,
        ..Default::default()
    };
    let result = call(paths, "agent.list", with_caller(paths, to(&params)))?;
    let human = describe_list(&result, &args);
    Ok(Out { human, json: result })
}

fn show(paths: &Paths, args: ChildShowArgs) -> Result<Out, RpcError> {
    let params = AgentListParams {
        child: Some(args.child),
        children: true,
        commands: true,
        all: true,
        workspace: true,
        parent: true,
        run: true,
        ..Default::default()
    };
    let result = call(paths, "agent.list", with_caller(paths, to(&params)))?;
    let row = result["agents"]
        .as_array()
        .into_iter()
        .flatten()
        .next()
        .ok_or_else(|| RpcError::new("not_found", "child not found", "run `torcho child list --all`"))?
        .clone();
    let human = describe_show(&row);
    Ok(Out { human, json: row })
}

fn send(paths: &Paths, args: ChildSendArgs) -> Result<Out, RpcError> {
    let params = RunSendParams {
        run_id: None,
        child: Some(args.child),
        text: Some(args.text),
        parent: None,
        attempt: 1,
        force: args.force,
        only_if: args.only_if,
        wait: args.wait,
        timeout: args.timeout,
        caller: Some(super::super::caller()),
        coordinator_token: None,
        run_capability: None,
        run_generation: None,
    };
    let result = call(paths, "run.send", with_caller(paths, to(&params)))?;
    Ok(Out { human: super::super::output::describe_send(&result), json: result })
}

fn interrupt(paths: &Paths, args: ChildInterruptArgs) -> Result<Out, RpcError> {
    let params = InterruptParams {
        terminal: String::new(),
        child: Some(args.child),
        timeout: args.timeout,
        caller: Some(super::super::caller()),
        coordinator_token: None,
        run_capability: None,
        run_generation: None,
    };
    let result = call(paths, "terminal.interrupt", with_caller(paths, add_auth_keys(to(&params))))?;
    let human =
        format!("sent {}: {}", result["key"].as_str().unwrap_or("?"), result["outcome"].as_str().unwrap_or("?"));
    Ok(Out { human, json: result })
}

fn kill(paths: &Paths, args: ChildKillArgs) -> Result<(Out, i32), RpcError> {
    let params = TerminalForceParams {
        terminal: String::new(),
        children: args.children,
        force: false,
        caller: Some(super::super::caller()),
        coordinator_token: None,
        run_capability: None,
        run_generation: None,
    };
    let payload = call(paths, "terminal.kill", with_caller(paths, add_auth_keys(to(&params))))?;
    let human = describe_kill_results(&payload);
    let failed = payload["results"].as_array().is_some_and(|results| results.iter().any(|item| item["ok"] != true));
    Ok((Out { human, json: payload }, if failed { 1 } else { 0 }))
}

fn describe_list(result: &Value, args: &ChildListArgs) -> String {
    let mut columns = vec!["CHILD", "TYPE", "ROLE", "STATE", "LATEST"];
    if args.workspace {
        columns.push("WORKSPACE");
    }
    if args.parent {
        columns.push("PARENT");
    }
    if args.run {
        columns.push("RUN");
    }
    let rows: Vec<Vec<String>> = result["agents"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|row| {
            let mut cells = vec![
                cell(row.get("handle")),
                cell(row.get("kind")),
                cell(row.get("role")),
                cell(row.get("state")),
                latest(row),
            ];
            if args.workspace {
                cells.push(cell(row.get("workspace")));
            }
            if args.parent {
                cells.push(cell(row.get("parent")));
            }
            if args.run {
                cells.push(cell(row.get("run")));
            }
            cells
        })
        .collect();
    let mut widths: Vec<usize> = columns.iter().map(|header| header.chars().count()).collect();
    for row in &rows {
        for (index, value) in row.iter().enumerate() {
            widths[index] = widths[index].max(value.lines().map(|line| line.chars().count()).max().unwrap_or(0));
        }
    }
    let mut lines = Vec::with_capacity(rows.len() + 2);
    lines.push(render_line(&columns.iter().map(|header| (*header).to_string()).collect::<Vec<_>>(), &widths));
    for row in &rows {
        lines.push(render_line(row, &widths));
    }
    if let Some(hidden) = result["hidden"].as_u64().filter(|count| *count > 0) {
        lines.push(format!("{hidden} hidden (--all)"));
    }
    lines.join("\n")
}

fn describe_show(row: &Value) -> String {
    [
        ("CHILD", cell(row.get("handle"))),
        ("TYPE", cell(row.get("kind"))),
        ("ROLE", cell(row.get("role"))),
        ("STATE", cell(row.get("state"))),
        ("LATEST", latest(row)),
        ("WORKSPACE", cell(row.get("workspace"))),
        ("PARENT", cell(row.get("parent"))),
        ("RUN", cell(row.get("run"))),
    ]
    .into_iter()
    .map(|(label, value)| {
        let mut lines = value.lines();
        let first = lines.next().unwrap_or("-");
        let rest: String = lines.map(|line| format!("\n           {line}")).collect();
        format!("{label:<10} {first}{rest}")
    })
    .collect::<Vec<_>>()
    .join("\n")
}

fn describe_kill_results(payload: &Value) -> String {
    payload["results"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|item| {
            let child = item["child"].as_str().unwrap_or("?");
            if item["ok"] == true {
                format!("killed {child}")
            } else {
                let error = &item["error"];
                format!(
                    "{child}: {}: {}",
                    error["kind"].as_str().or(error["data"]["kind"].as_str()).unwrap_or("error"),
                    error["message"].as_str().or(error["data"]["message"].as_str()).unwrap_or("kill failed")
                )
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn latest(row: &Value) -> String {
    let text = row.get("title").and_then(Value::as_str).filter(|text| !text.is_empty()).map(|text| {
        if row.get("kind").and_then(Value::as_str) == Some("cmd") {
            crate::orchestration::batch_finish::bounded_redacted_cmd_tail(text)
        } else {
            clip_chars(&one_line(text), LATEST_MAX_WIDTH)
        }
    });
    text.filter(|text| !text.is_empty()).unwrap_or_else(|| "-".to_string())
}

fn cell(value: Option<&Value>) -> String {
    value.and_then(Value::as_str).filter(|text| !text.is_empty()).map(one_line).unwrap_or_else(|| "-".to_string())
}

fn render_line(values: &[String], widths: &[usize]) -> String {
    let height = values.iter().map(|value| value.lines().count().max(1)).max().unwrap_or(1);
    (0..height)
        .map(|line| {
            let padded: Vec<String> = values
                .iter()
                .zip(widths)
                .map(|(value, width)| {
                    let cell = value.lines().nth(line).unwrap_or("");
                    format!("{cell:<width$}", width = *width)
                })
                .collect();
            padded.join("  ").trim_end().to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn seconds(raw: &str) -> Result<f64, String> {
    match raw.parse::<f64>() {
        Ok(value) if value.is_finite() && value >= 0.0 => Ok(value),
        _ => Err(format!("expected seconds, 0 or more, got {raw:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn child_list_has_stable_header_and_bounded_latest() {
        let args = ChildListArgs { all: false, workspace: false, parent: false, run: false };
        let text = describe_list(
            &json!({"agents": [{"handle": "worker-1", "role": "executor", "state": "active", "title": "x".repeat(80)}]}),
            &args,
        );
        assert_eq!(
            text.lines().next().unwrap().split_whitespace().collect::<Vec<_>>(),
            vec!["CHILD", "TYPE", "ROLE", "STATE", "LATEST"]
        );
        let latest = text.lines().nth(1).unwrap().split_whitespace().last().unwrap();
        assert!(latest.chars().count() <= LATEST_MAX_WIDTH);
    }

    #[test]
    fn cmd_tail_keeps_two_lines_and_at_most_120_columns() {
        let args = ChildListArgs { all: false, workspace: false, parent: false, run: false };
        let title = format!("first line api_key=sk-1234567890abcdefghijkl\nsecond {}", "z".repeat(130));
        let row = json!({
            "handle": "amber-fox",
            "kind": "cmd",
            "role": "cmd",
            "state": "ended",
            "title": title
        });
        let text = describe_list(&json!({"agents": [row.clone()]}), &args);
        assert_eq!(text.lines().count(), 3, "{text}");
        let tail = latest(&row);
        assert!(tail.chars().count() <= 120, "{tail}");
        assert!(tail.starts_with("first line"), "{tail}");
        assert!(tail.lines().count() == 2, "{tail}");
        assert!(!tail.contains("sk-1234567890abcdefghijkl"), "{tail}");
    }

    #[test]
    fn kill_results_report_each_handle_in_input_order() {
        let payload = json!({
            "results": [
                {"child": "amber-fox", "ok": true, "result": {}},
                {"child": "blue-fox", "ok": false, "error": {"kind": "child_busy", "message": "still working"}}
            ]
        });
        assert_eq!(
            describe_kill_results(&payload).lines().collect::<Vec<_>>(),
            vec!["killed amber-fox", "blue-fox: child_busy: still working"]
        );
    }
}
