use super::*;
use crate::api::{WorkspaceMergeParams, WorkspaceRemoveParams};
use clap::{Args, Subcommand};
use std::path::Path;

#[derive(Subcommand)]
pub(super) enum WorktreeCmd {
    /// List caller-visible registered worktrees.
    List,
    /// Show one worktree by persisted handle.
    Show(WorktreeShowArgs),
    /// Evaluate worktree preflight snapshots in bulk without mutating anything.
    Preflight(WorktreePreflightArgs),
    /// Merge a worktree branch into the main checkout.
    Merge(WorktreeMergeArgs),
    /// Remove a worktree after a passing preflight in the same call.
    Remove(WorktreeRemoveArgs),
}

#[derive(Args)]
pub(super) struct WorktreeShowArgs {
    /// Worktree handle.
    #[arg(value_name = "WORKTREE_HANDLE")]
    pub worktree: String,
}

#[derive(Args)]
pub(super) struct WorktreePreflightArgs {
    /// Worktree handles to snapshot, in output order.
    #[arg(required = true, value_name = "WORKTREE_HANDLE")]
    pub worktrees: Vec<String>,
}

#[derive(Args)]
pub(super) struct WorktreeMergeArgs {
    /// Worktree handle.
    #[arg(value_name = "WORKTREE_HANDLE")]
    pub worktree: String,
    /// The main checkout to merge into; omitted uses the parent of the registered common git dir.
    #[arg(value_name = "MAIN_CHECKOUT")]
    pub main_checkout: Option<String>,
    /// Expected target branch in the main checkout.
    #[arg(long = "target-branch")]
    pub target_branch: Option<String>,
}

#[derive(Args)]
pub(super) struct WorktreeRemoveArgs {
    /// Worktree handle.
    #[arg(value_name = "WORKTREE_HANDLE")]
    pub worktree: String,
    /// Branch target to validate against.
    #[arg(value_name = "TARGET")]
    pub target: String,
}

pub(super) fn run(paths: &Paths, action: WorktreeCmd) -> Result<Out, RpcError> {
    match action {
        WorktreeCmd::List => {
            let result = call(paths, "workspace.list", with_caller(paths, add_auth_keys(json!({}))))?;
            let payload = compact_worktree_list(&result);
            let human = describe_worktree_list(&payload);
            Ok(Out { human, json: payload })
        }
        WorktreeCmd::Show(args) => {
            let result = call(
                paths,
                "workspace.list",
                with_caller(paths, add_auth_keys(json!({"worktree": args.worktree}))),
            )?;
            let row = result["workspaces"]
                .as_array()
                .and_then(|rows| rows.first())
                .ok_or_else(|| RpcError::new("not_found", "worktree not found", "run `torcho worktree list`"))?;
            let payload = compact_worktree(row);
            Ok(Out { human: pretty_json(&payload), json: payload })
        }
        WorktreeCmd::Preflight(args) => {
            let single = args.worktrees.len() == 1;
            let params = add_auth_keys(json!({"worktree_uuids": args.worktrees}));
            let result = call(paths, "workspace.preflight_batch", with_caller(paths, params))?;
            let payload = compact_preflight_items(&cli_items_payload(&result, single));
            let human = describe_workspace_preflight_batch(&payload, single);
            Ok(Out { human, json: payload })
        }
        WorktreeCmd::Merge(args) => {
            let main_checkout = match args.main_checkout {
                Some(main_checkout) => main_checkout,
                None => {
                    let result = call(
                        paths,
                        "workspace.list",
                        with_caller(paths, add_auth_keys(json!({"worktree": args.worktree}))),
                    )?;
                    let row = result["workspaces"]
                        .as_array()
                        .and_then(|rows| rows.first())
                        .ok_or_else(|| RpcError::new("not_found", "worktree not found", "run `torcho worktree list`"))?;
                    let common_dir = row["common_dir"].as_str().ok_or_else(|| {
                        RpcError::new(
                            "internal",
                            "workspace.list returned a worktree without common_dir",
                            "upgrade the core and retry",
                        )
                    })?;
                    Path::new(common_dir).parent().map(|path| path.display().to_string()).ok_or_else(|| {
                        RpcError::invalid_params(format!(
                            "cannot derive a main checkout from common_dir {common_dir:?}"
                        ))
                    })?
                }
            };
            let result = call(
                paths,
                "workspace.merge",
                with_caller(
                    paths,
                    add_auth_keys(to(&WorkspaceMergeParams {
                        workspace_id: args.worktree,
                        main_checkout,
                        target_branch: args.target_branch,
                        caller: None,
                        coordinator_token: None,
                        run_capability: None,
                        run_generation: None,
                    })),
                ),
            )?;
            let payload = compact_worktree_result(&result);
            Ok(Out { human: pretty_json(&payload), json: payload })
        }
        WorktreeCmd::Remove(args) => {
            let result = call(
                paths,
                "workspace.remove",
                with_caller(
                    paths,
                    add_auth_keys(to(&WorkspaceRemoveParams {
                        workspace_id: args.worktree,
                        target: args.target,
                        caller: None,
                        coordinator_token: None,
                        run_capability: None,
                        run_generation: None,
                    })),
                ),
            )?;
            let payload = compact_worktree_result(&result);
            Ok(Out { human: pretty_json(&payload), json: payload })
        }
    }
}

fn compact_worktree(row: &Value) -> Value {
    json!({
        "handle": row["handle"],
        "name": row["name"],
        "path": row["path"],
        "branch": row["branch"],
        "created_ms": row["created_ms"],
        "common_dir": row["common_dir"],
    })
}

fn compact_worktree_list(result: &Value) -> Value {
    json!({
        "worktrees": result["workspaces"].as_array().into_iter().flatten().map(compact_worktree).collect::<Vec<_>>(),
        "repos": result["repos"].as_array().into_iter().flatten().map(|repo| json!({
            "name": repo["name"],
            "common_dir": repo["common_dir"],
            "registered_ms": repo["registered_ms"],
        })).collect::<Vec<_>>(),
    })
}

fn compact_worktree_result(result: &Value) -> Value {
    let mut payload = result.clone();
    if let Some(object) = payload.as_object_mut() {
        object.remove("workspace_id");
        object.remove("repo_id");
    }
    payload
}

fn compact_preflight_item(item: &Value) -> Value {
    let mut payload = item.clone();
    if let Some(object) = payload.as_object_mut() {
        object.remove("worktree_uuid");
        if let Some(handles) = object.remove("retention_intent_handles") {
            object.insert("retention_intents".into(), handles);
        }
        if let Some(handles) = object.remove("active_agent_handles") {
            object.insert("active_agents".into(), handles);
        }
    }
    payload
}

fn compact_preflight_items(payload: &Value) -> Value {
    match payload {
        Value::Array(items) => Value::Array(items.iter().map(compact_preflight_item).collect()),
        item => compact_preflight_item(item),
    }
}

fn describe_worktree_list(payload: &Value) -> String {
    let rows = payload["worktrees"].as_array().into_iter().flatten().collect::<Vec<_>>();
    let mut widths = [6, 4, 6];
    for row in &rows {
        for (index, key) in ["handle", "name", "branch"].into_iter().enumerate() {
            widths[index] = widths[index].max(row[key].as_str().unwrap_or("-").chars().count());
        }
    }
    let render = |cells: [String; 3]| {
        format!("{} {} {}", pad(&cells[0], widths[0]), pad(&cells[1], widths[1]), cells[2])
    };
    let mut lines = vec![render(["HANDLE".into(), "NAME".into(), "BRANCH".into()])];
    lines.extend(rows.iter().map(|row| {
        render([
            row["handle"].as_str().unwrap_or("-").to_string(),
            row["name"].as_str().unwrap_or("-").to_string(),
            row["branch"].as_str().unwrap_or("-").to_string(),
        ])
    }));
    lines.join("\n")
}

fn pad(value: &str, width: usize) -> String {
    format!("{value:<width$}")
}
