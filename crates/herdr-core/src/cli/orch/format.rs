use super::*;
use std::path::Path;

pub(super) fn parse_lines_limit(raw: Option<&str>) -> Result<Option<usize>, RpcError> {
    match raw {
        None => Ok(Some(super::super::output::READ_DEFAULT_LINES)),
        Some("all") => Ok(None),
        Some(text) => text.parse::<usize>().ok().filter(|limit| *limit > 0).map(Some).ok_or_else(|| {
            RpcError::invalid_params(format!("--lines expects a positive integer or `all`, got {text:?}"))
        }),
    }
}

pub(super) fn apply_read_bounds(payload: &mut Value, max_lines: Option<usize>, max_width: usize) {
    match payload {
        Value::Array(items) => {
            for item in items {
                clip_read_item(item, max_lines, max_width);
            }
        }
        Value::Object(_) => clip_read_item(payload, max_lines, max_width),
        _ => {}
    }
}

pub(super) fn clip_read_item(item: &mut Value, max_lines: Option<usize>, max_width: usize) {
    let Some(text) = item["text"].as_str() else { return };
    let bounded = super::super::output::bound_read_text(text, max_lines, max_width);
    if let Some(object) = item.as_object_mut() {
        object.insert("text".into(), json!(bounded));
    }
}

pub(super) fn describe_read_batch(payload: &Value, single: bool) -> String {
    let items: Vec<&Value> =
        if single { vec![payload] } else { payload.as_array().map(|items| items.iter().collect()).unwrap_or_default() };
    let mut blocks = Vec::new();
    for item in items {
        let text = if item["ok"] == false {
            let kind = item["error"]["kind"].as_str().unwrap_or("error");
            let message = item["error"]["message"].as_str().unwrap_or("read failed");
            format!("[hc] error ({kind}): {message}")
        } else {
            let mut text = super::super::output::describe_read(item);
            if item["truncated"] == true {
                text.push_str("\n[hc] truncated at the requested byte limit");
            }
            text
        };
        if single {
            blocks.push(text);
        } else {
            blocks.push(format!("--- {} ---\n{text}", item["id"].as_str().unwrap_or("?")));
        }
    }
    blocks.join("\n")
}

pub(super) fn describe_workspace_preflight_batch(payload: &Value, single: bool) -> String {
    let items: Vec<&Value> =
        if single { vec![payload] } else { payload.as_array().map(|items| items.iter().collect()).unwrap_or_default() };
    let mut blocks = Vec::new();
    for item in items {
        let mut lines = vec![format!(
            "worktree {}: {}",
            item["worktree_uuid"].as_str().unwrap_or("?"),
            item["state"].as_str().unwrap_or("?")
        )];
        if let Some(intents) = item["retention_intents"].as_array().filter(|list| !list.is_empty()) {
            lines.push(format!(
                "  retention intents: {}",
                intents.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", ")
            ));
        }
        if let Some(agents) = item["active_agents"].as_array().filter(|list| !list.is_empty()) {
            lines.push(format!(
                "  active agents: {}",
                agents.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", ")
            ));
        }
        for gate in item["preflight"].as_array().into_iter().flatten() {
            let state = if gate["blocked"] == true { "blocked" } else { "pass" };
            lines.push(format!(
                "  [{state}] {}: {}",
                gate["name"].as_str().unwrap_or_default(),
                gate["fact"].as_str().unwrap_or_default()
            ));
        }
        blocks.push(lines.join("\n"));
    }
    blocks.join("\n\n")
}

pub(super) fn task_label(task: &Value) -> String {
    match task["source"].as_str() {
        Some("openspec") => {
            format!("openspec:{}:{}", task["change"].as_str().unwrap_or("?"), task["org_id"].as_str().unwrap_or("?"))
        }
        Some("direct") => format!("direct:{}", task["task_key"].as_str().unwrap_or("?")),
        _ => task.to_string(),
    }
}

const ATTENTION_STATES: [&str; 4] = ["active", "waiting", "verifying", "failed"];

pub(super) fn select_ls_runs<'a>(result: &'a Value, attention_only: bool) -> (Vec<&'a Value>, u64) {
    let runs: Vec<&Value> = result["runs"].as_array().into_iter().flatten().collect();
    if !attention_only {
        return (runs, 0);
    }
    let (selected, hidden): (Vec<&Value>, Vec<&Value>) =
        runs.into_iter().partition(|run| ATTENTION_STATES.contains(&run["state"].as_str().unwrap_or("")));
    (selected, hidden.len() as u64)
}

pub(super) fn node_handles(paths: &Paths) -> std::collections::BTreeMap<String, String> {
    let dir = paths.state.join(crate::orchestration::DIR);
    crate::orchestration::core_store::CoreStore::load(&dir)
        .map(|store| store.state().nodes.values().map(|node| (node.node_uuid.clone(), node.handle.clone())).collect())
        .unwrap_or_default()
}

pub(super) fn ls_handle(run: &Value, handles: &std::collections::BTreeMap<String, String>) -> String {
    let run_id = run["run_id"].as_str().unwrap_or("?");
    let node_uuid = run["node_uuid"].as_str().unwrap_or(run_id);
    handles.get(node_uuid).cloned().unwrap_or_else(|| run_id.chars().take(super::super::output::SHORT_ID_LEN).collect())
}

pub(super) fn ls_title(run: &Value) -> String {
    if let Some(title) = run["title"].as_str().filter(|title| !title.trim().is_empty()) {
        return super::super::output::clip_title(title);
    }
    let label = match (run["source"].as_str(), run["task_id"].as_str()) {
        (_, Some(task_id)) => format!("direct:{task_id}"),
        (Some("direct"), _) => format!("direct:{}", run["leaf"].as_str().unwrap_or("?")),
        _ => format!("{}/{}", run["change"].as_str().unwrap_or("?"), run["leaf"].as_str().unwrap_or("?")),
    };
    super::super::output::clip_title(&label)
}

pub(super) fn describe_ls(
    selected: &[&Value],
    hidden: u64,
    handles: &std::collections::BTreeMap<String, String>,
) -> String {
    let mut lines: Vec<String> = selected
        .iter()
        .map(|run| {
            let mut line = format!(
                "{} · {} · {} · {}",
                ls_handle(run, handles),
                run["state"].as_str().unwrap_or("?"),
                run["work_role"].as_str().unwrap_or("?"),
                ls_title(run)
            );
            if let Some(commit) = run["latest_commit"].as_object() {
                let short = commit.get("short").and_then(Value::as_str).unwrap_or("?");
                let subject = commit
                    .get("subject")
                    .and_then(Value::as_str)
                    .map(super::super::output::clip_title)
                    .unwrap_or_default();
                if subject.is_empty() {
                    line.push_str(&format!(" · {short}"));
                } else {
                    line.push_str(&format!(" · {short} {subject}"));
                }
            }
            if let Some(dirs) = run["hot_dirs"].as_array().filter(|dirs| !dirs.is_empty()) {
                let joined: Vec<&str> = dirs.iter().filter_map(Value::as_str).collect();
                if !joined.is_empty() {
                    line.push_str(&format!(" · [{}]", joined.join(", ")));
                }
            }
            if let Some(err) = run["hot_info_error"].as_str().filter(|err| !err.trim().is_empty()) {
                line.push_str(&format!(" · hot_info_error={}", super::super::output::clip_title(err)));
            }
            line
        })
        .collect();
    if hidden > 0 {
        lines.push(format!("{hidden} hidden (--all)"));
    }
    lines.join("\n")
}

pub(super) fn compact_ls_json(
    selected: &[&Value],
    hidden: u64,
    handles: &std::collections::BTreeMap<String, String>,
) -> Value {
    let runs: Vec<Value> = selected
        .iter()
        .map(|run| {
            let mut row = json!({
                "handle": ls_handle(run, handles),
                "run_id": run["run_id"],
                "state": run["state"],
                "type": run["work_role"],
                "title": ls_title(run),
            });
            if let Some(obj) = row.as_object_mut() {
                if run["latest_commit"].is_object() {
                    obj.insert("latest_commit".into(), run["latest_commit"].clone());
                }
                if run["hot_dirs"].as_array().is_some_and(|dirs| !dirs.is_empty()) {
                    obj.insert("hot_dirs".into(), run["hot_dirs"].clone());
                }
                if run["hot_info_error"].as_str().is_some_and(|err| !err.trim().is_empty()) {
                    obj.insert("hot_info_error".into(), run["hot_info_error"].clone());
                }
            }
            row
        })
        .collect();
    let mut value = json!({"runs": runs});
    if hidden > 0 {
        value["hidden"] = json!(hidden);
    }
    value
}

#[allow(dead_code)]
pub(super) fn describe_delegate_result(result: &Value) -> String {
    let run = &result["run"];
    let mut line = format!(
        "agent={} node={} state={} role={}",
        result["agent_handle"].as_str().unwrap_or("?"),
        result["node_handle"].as_str().unwrap_or("?"),
        run["state"].as_str().unwrap_or("?"),
        run["work_role"].as_str().unwrap_or("?")
    );
    if let Some(terminal) = result["terminal"].as_str() {
        line.push_str(&format!(" terminal={terminal}"));
    }
    if let Some(task) = run["task_id"].as_str().or_else(|| run["leaf"].as_str()) {
        line.push_str(&format!(" task={task}"));
    }
    line
}

pub(super) fn describe_dispatch_result(result: &Value) -> String {
    let mut head = format!(
        "status={} request_id={} batch_id={}",
        result["status"].as_str().unwrap_or("?"),
        result["request_id"].as_str().unwrap_or("?"),
        result["batch_id"].as_str().unwrap_or("?")
    );
    if let Some(outcome) = result["outcome"].as_str() {
        head.push_str(&format!(" outcome={outcome}"));
    }
    let mut lines = vec![head];
    for item in result["items"].as_array().into_iter().flatten() {
        let label = if item["task"].is_null() {
            item["target"]["kind"].as_str().or_else(|| item["title"].as_str()).unwrap_or("runtime").to_string()
        } else {
            task_label(&item["task"])
        };
        let mut line = format!("  {label} state={}", item["state"].as_str().unwrap_or("?"));
        if let Some(node) = item["node_handle"].as_str() {
            line.push_str(&format!(" node={node}"));
        }
        if let Some(agent) = item["agent_handle"].as_str() {
            line.push_str(&format!(" agent={agent}"));
        }
        if let Some(stage) = item["stage"].as_str() {
            line.push_str(&format!(" stage={stage}"));
        }
        if let Some(reason) = item["reason"].as_str() {
            line.push_str(&format!(" reason={reason}"));
        }
        lines.push(line);
    }
    lines.join("\n")
}

pub(super) fn parse_principal(raw: &str) -> Result<crate::orchestration::authority::Principal, RpcError> {
    use crate::orchestration::authority::Principal;
    let p = if let Some(id) = raw.strip_prefix("human:") {
        Principal::Human(id.into())
    } else if let Some(id) = raw.strip_prefix("agent:") {
        Principal::Agent(id.into())
    } else {
        return Err(RpcError::invalid_params(format!("principal {raw:?} must use `human:<id>` or `agent:<uuid>`")));
    };
    p.validate()?;
    Ok(p)
}

pub(super) fn load_local_authority_store(
    dir: &Path,
) -> Result<(crate::orchestration::types::AuthorityFile, crate::orchestration::authority::AuthorityStore), RpcError> {
    let file = crate::orchestration::persistence::load_authority(dir)?;
    let mut store = crate::orchestration::authority::AuthorityStore::new();
    for grant in file.grants.values().cloned() {
        store.restore_grant(grant)?;
    }
    for req in file.pending_requests.values().cloned() {
        let _ = store.submit_request(req);
    }
    for (node_id, writers) in &file.node_writers {
        for writer in writers {
            store.record_code_write(node_id, &crate::orchestration::authority::Principal::Agent(writer.clone()));
        }
    }
    Ok((file, store))
}
