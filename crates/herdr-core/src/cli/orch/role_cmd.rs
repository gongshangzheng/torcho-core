use super::{Out, call, with_caller};
use crate::paths::Paths;
use crate::rpc::RpcError;
use clap::Subcommand;
use serde_json::{Value, json};
use std::path::PathBuf;

#[derive(Subcommand)]
pub(super) enum RoleCmd {
    /// List the resolved role catalog for a checkout; prompts are not included.
    Catalog(RoleCatalogArgs),
    /// Show the caller's own effective permissions from its run capability.
    #[command(name = "self")]
    SelfCheck(RoleSelfArgs),
}

#[derive(clap::Args)]
pub(super) struct RoleCatalogArgs {
    /// Checkout whose user and repo roles.json are read; defaults to the current directory.
    #[arg(long)]
    pub checkout: Option<PathBuf>,
}

#[derive(clap::Args)]
pub(super) struct RoleSelfArgs {
    /// Checkout used to resolve the role contract; defaults to the caller's workspace.
    #[arg(long)]
    pub checkout: Option<PathBuf>,
}

pub(super) fn run_role(action: RoleCmd) -> Result<(Option<Out>, i32), RpcError> {
    let paths = Paths::from_env()?;
    let catalog = matches!(&action, RoleCmd::Catalog(_));
    let checkout = match &action {
        RoleCmd::Catalog(args) => Some(super::super::role::checkout(args.checkout.clone())?),
        RoleCmd::SelfCheck(args) => super::super::role::resolve_checkout(args.checkout.clone())?,
    };
    let checkout = checkout.map(|path| path.display().to_string());
    let params = match &action {
        RoleCmd::Catalog(_) => json!({"checkout": checkout}),
        RoleCmd::SelfCheck(_) => json!({
            "checkout": checkout,
            "run_capability": null,
            "run_generation": null,
        }),
    };
    let method = if catalog { "authority.roles_list" } else { "authority.self" };
    let value = call(&paths, method, with_caller(&paths, params))?;
    let human = describe_role(&value, catalog);
    Ok((Some(Out { human, json: value }), 0))
}

fn describe_role(value: &Value, catalog: bool) -> String {
    if catalog {
        let checkout = value["checkout"].as_str().unwrap_or("?");
        let roles = value["roles"].as_array().map(Vec::as_slice).unwrap_or(&[]);
        let mut lines = vec![format!("checkout: {checkout}"), format!("roles: {}", roles.len())];
        for role in roles {
            let rules = role["rules"].as_object();
            let counts = rules.map_or(0, |rules| rules.len());
            let preset = role["preset"].as_str().unwrap_or("none");
            lines.push(format!(
                "  {} source={} preset={} rules={counts} digest={}",
                role["name"].as_str().unwrap_or("?"),
                role["source"].as_str().unwrap_or("?"),
                preset,
                role["content_digest"].as_str().unwrap_or("?"),
            ));
        }
        return lines.join("\n");
    }
    let snapshot = &value["snapshot"];
    let rules = snapshot["effective_rules"].as_array().map(Vec::as_slice).unwrap_or(&[]);
    let by_tier = |tier: &str| {
        rules
            .iter()
            .filter(|rule| rule["tier"].as_str() == Some(tier))
            .map(|rule| {
                format!("{} ({})", rule["action"].as_str().unwrap_or("?"), rule["scope"].as_str().unwrap_or("?"))
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    let join = |items: &[&str]| if items.is_empty() { "none".to_string() } else { items.join(", ") };
    let grants = snapshot["active_grant_ids"].as_array().map(Vec::as_slice).unwrap_or(&[]);
    let grant_ids: Vec<&str> = grants.iter().filter_map(Value::as_str).collect();
    let delegation = &value["delegation"];
    let targets: Vec<&str> = delegation["targets"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    let delegation_targets: Vec<&str> =
        delegation["delegation_targets"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    [
        format!("role_name: {}", value["role_name"].as_str().unwrap_or("?")),
        format!("work_role: {}", value["work_role"].as_str().unwrap_or("?")),
        format!("permission: {}", value["permission"].as_str().unwrap_or("?")),
        format!(
            "run: {} attempt {} state {}",
            value["run_id"].as_str().unwrap_or("?"),
            value["attempt"].as_u64().unwrap_or(0),
            value["run_state"].as_str().unwrap_or("?")
        ),
        format!("agent_uuid: {}", value["agent_uuid"].as_str().unwrap_or("?")),
        format!("checkout: {}", value["checkout"].as_str().unwrap_or("?")),
        format!("active_grants: {}", join(&grant_ids)),
        format!("allow: {}", by_tier("allow")),
        format!("ask: {}", by_tier("ask")),
        format!("deny: {}", by_tier("deny")),
        format!(
            "delegation: can_delegate={} can_grant_delegation={} targets={} delegation_targets={}",
            delegation["can_delegate"].as_bool().unwrap_or(false),
            delegation["can_grant_delegation"].as_bool().unwrap_or(false),
            join(&targets),
            join(&delegation_targets)
        ),
        format!("role_contract:\n{}", value["role_contract"].as_str().unwrap_or("")),
        format!("derived_prompt:\n{}", value["derived_prompt"].as_str().unwrap_or("")),
        format!("self_check_command: {}", value["self_check_command"].as_str().unwrap_or("?")),
    ]
    .join("\n")
}
