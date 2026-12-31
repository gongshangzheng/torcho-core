use super::{Out, call, with_caller};
use crate::paths::Paths;
use crate::rpc::RpcError;
use clap::Subcommand;
use serde_json::{Value, json};
use std::path::PathBuf;

#[derive(Subcommand)]
pub(super) enum RoleCmd {
    /// List available role templates and their sources for a checkout.
    List(RoleListArgs),
    /// Show declared permissions and source for one or more roles.
    Show(RoleShowArgs),
}

#[derive(clap::Args)]
pub(super) struct RoleListArgs {
    /// Checkout whose user and repo roles.json are read; defaults to the current directory.
    #[arg(long)]
    pub checkout: Option<PathBuf>,
}

#[derive(clap::Args)]
pub(super) struct RoleShowArgs {
    /// One or more role template names to inspect, in output order.
    #[arg(required = true, value_name = "ROLE")]
    pub roles: Vec<String>,
    /// Checkout whose user and repo roles.json are read; defaults to the current directory.
    #[arg(long)]
    pub checkout: Option<PathBuf>,
}

fn resolve_checkout(given: Option<PathBuf>) -> Result<PathBuf, RpcError> {
    let path = match given {
        Some(path) => path,
        None => std::env::current_dir().map_err(|error| {
            RpcError::new(
                "unavailable",
                format!("cannot resolve the current directory: {error}"),
                "pass --checkout <path>",
            )
        })?,
    };
    std::path::absolute(&path).map_err(|error| {
        RpcError::new(
            "unavailable",
            format!("cannot resolve checkout {}: {error}", path.display()),
            "pass an absolute --checkout <path>",
        )
    })
}

pub(super) fn run_role(action: RoleCmd) -> Result<(Option<Out>, i32), RpcError> {
    let paths = Paths::from_env()?;
    let given = match &action {
        RoleCmd::List(args) => args.checkout.clone(),
        RoleCmd::Show(args) => args.checkout.clone(),
    };
    let checkout = resolve_checkout(given)?;
    let params = json!({"checkout": checkout.display().to_string()});
    let value = call(&paths, "authority.roles_list", with_caller(&paths, params))?;
    let out = match action {
        RoleCmd::List(_) => Out { human: describe_role_list(&value), json: value },
        RoleCmd::Show(args) => {
            let selected = select_roles(&value, &args.roles)?;
            let resolved_checkout = value["checkout"].as_str().unwrap_or("?");
            let human = describe_role_show(resolved_checkout, &selected);
            Out { human, json: json!({"checkout": value["checkout"], "roles": selected}) }
        }
    };
    Ok((Some(out), 0))
}

pub(super) fn select_roles(value: &Value, requested: &[String]) -> Result<Vec<Value>, RpcError> {
    let roles = value["roles"].as_array().map(Vec::as_slice).unwrap_or(&[]);
    let mut selected = Vec::with_capacity(requested.len());
    for name in requested {
        let Some(entry) = roles.iter().find(|role| role["name"].as_str() == Some(name.as_str())) else {
            return Err(RpcError::new("not_found", format!("role {name:?} not found"), "run `torcho role list`"));
        };
        selected.push(entry.clone());
    }
    Ok(selected)
}

pub(super) fn describe_role_list(value: &Value) -> String {
    let checkout = value["checkout"].as_str().unwrap_or("?");
    let roles = value["roles"].as_array().map(Vec::as_slice).unwrap_or(&[]);
    let mut lines = vec![format!("checkout: {checkout}"), format!("roles: {}", roles.len())];
    for role in roles {
        let counts = role["rules"].as_object().map_or(0, |rules| rules.len());
        let preset = role["preset"].as_str().unwrap_or("none");
        lines.push(format!(
            "  {} source={} preset={} rules={counts} digest={}",
            role["name"].as_str().unwrap_or("?"),
            role["source"].as_str().unwrap_or("?"),
            preset,
            role["content_digest"].as_str().unwrap_or("?"),
        ));
    }
    lines.join("\n")
}

pub(super) fn describe_role_show(checkout: &str, roles: &[Value]) -> String {
    let mut lines = vec![format!("checkout: {checkout}")];
    for role in roles {
        let preset = role["preset"].as_str().unwrap_or("none");
        let work_role = role["work_role"].as_str().unwrap_or("none");
        let permission = role["permission"].as_str().unwrap_or("none");
        lines.push(format!(
            "{} source={} preset={} work_role={} permission={} digest={}",
            role["name"].as_str().unwrap_or("?"),
            role["source"].as_str().unwrap_or("?"),
            preset,
            work_role,
            permission,
            role["content_digest"].as_str().unwrap_or("?"),
        ));
        if let Some(rules) = role["rules"].as_object() {
            for (action, tier) in rules {
                lines.push(format!("  {action}: {}", tier.as_str().unwrap_or("?")));
            }
        }
    }
    lines.join("\n")
}
