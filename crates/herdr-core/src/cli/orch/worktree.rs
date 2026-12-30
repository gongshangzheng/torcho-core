use super::*;
use crate::api::{WorkspaceMergeParams, WorkspaceRemoveParams};
use clap::{Args, Subcommand};
use std::path::Path;

#[derive(Subcommand)]
pub(super) enum WorktreeCmd {
    /// List registered repositories and worktrees.
    List,
    /// Show one worktree by handle.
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
        WorktreeCmd::List => one(paths, "workspace.list", json!({})),
        WorktreeCmd::Show(args) => {
            let views = views(paths)?;
            let row = resolve(&views, &args.worktree)?;
            Ok(json_out(row.clone()))
        }
        WorktreeCmd::Preflight(args) => {
            let views = views(paths)?;
            let ids = resolve_many(&views, &args.worktrees)?;
            let single = ids.len() == 1;
            let params = add_auth_keys(json!({"worktree_uuids": ids}));
            let result = call(paths, "workspace.preflight_batch", with_caller(paths, params))?;
            let payload = cli_items_payload(&result, single);
            let human = describe_workspace_preflight_batch(&payload, single);
            Ok(Out { human, json: payload })
        }
        WorktreeCmd::Merge(args) => {
            let views = views(paths)?;
            let view = resolve(&views, &args.worktree)?;
            let workspace_id = worktree_id(view, &args.worktree)?;
            let main_checkout = match args.main_checkout {
                Some(main_checkout) => main_checkout,
                None => {
                    let common_dir = view["common_dir"].as_str().ok_or_else(|| {
                        RpcError::new(
                            "internal",
                            format!("workspace.list returned a worktree without common_dir for {:?}", args.worktree),
                            "upgrade the core and retry",
                        )
                    })?;
                    Path::new(common_dir).parent().map(|path| path.display().to_string()).ok_or_else(|| {
                        RpcError::new(
                            "invalid_params",
                            format!("cannot derive a main checkout from common_dir {common_dir:?}"),
                            "pass MAIN_CHECKOUT explicitly",
                        )
                    })?
                }
            };
            one(
                paths,
                "workspace.merge",
                to(&WorkspaceMergeParams {
                    workspace_id,
                    main_checkout,
                    target_branch: args.target_branch,
                    caller: None,
                    coordinator_token: None,
                    run_capability: None,
                    run_generation: None,
                }),
            )
        }
        WorktreeCmd::Remove(args) => {
            let views = views(paths)?;
            let view = resolve(&views, &args.worktree)?;
            let workspace_id = worktree_id(view, &args.worktree)?;
            one(
                paths,
                "workspace.remove",
                to(&WorkspaceRemoveParams {
                    workspace_id,
                    target: args.target,
                    caller: None,
                    coordinator_token: None,
                    run_capability: None,
                    run_generation: None,
                }),
            )
        }
    }
}

fn views(paths: &Paths) -> Result<Vec<Value>, RpcError> {
    let result = call(paths, "workspace.list", with_caller(paths, json!({})))?;
    Ok(result["workspaces"].as_array().cloned().unwrap_or_default())
}

fn resolve<'a>(views: &'a [Value], handle: &str) -> Result<&'a Value, RpcError> {
    let matches: Vec<&Value> = views
        .iter()
        .filter(|view| view["workspace_id"].as_str() == Some(handle) || view["name"].as_str() == Some(handle))
        .collect();
    match matches.as_slice() {
        [view] => Ok(*view),
        [] => Err(RpcError::new("not_found", format!("worktree {handle:?} not found"), "run `torcho worktree list`")),
        _ => Err(RpcError::invalid_params(format!("worktree handle {handle:?} is ambiguous; use the worktree id"))),
    }
}

fn resolve_many(views: &[Value], handles: &[String]) -> Result<Vec<String>, RpcError> {
    let mut ids = Vec::with_capacity(handles.len());
    let mut missing = Vec::new();
    for handle in handles {
        match resolve(views, handle) {
            Ok(view) => ids.push(worktree_id(view, handle)?),
            Err(error) if error.kind == "not_found" => missing.push(handle.clone()),
            Err(error) => return Err(error),
        }
    }
    if !missing.is_empty() {
        let quoted = missing.iter().map(|handle| format!("{handle:?}")).collect::<Vec<_>>().join(", ");
        return Err(RpcError::new(
            "not_found",
            format!("worktree(s) {quoted} not found"),
            "run `torcho worktree list`",
        ));
    }
    Ok(ids)
}

fn worktree_id(view: &Value, handle: &str) -> Result<String, RpcError> {
    view["workspace_id"].as_str().map(str::to_string).ok_or_else(|| {
        RpcError::new(
            "internal",
            format!("workspace.list returned a worktree without workspace_id for {handle:?}"),
            "upgrade the core and retry",
        )
    })
}
