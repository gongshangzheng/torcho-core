//! `torcho`: the orchestration CLI. One command is one API call through the
//! same client `hc` uses; the tree lives here and only the torcho binary
//! mounts it, so `hc` gains no command. Refusals print the typed kind and
//! the next command, never a bare message.

use super::role::RoleArgs;
use super::skill::SkillAction;
use super::{Out, call, fail, print, to};
use crate::api::{
    DelegateParams, GraphListParams, HandoffCancelParams, HandoffGetParams, HandoffLaunchParams, HandoffRequestParams,
    RunGetParams, RunIdParams, RunListParams, RunReadParams, RunRecoverParams, RunReportParams, RunSendParams,
    RunWaitParams, WorkspaceCleanupOutputParams, WorkspaceCreateParams, WorkspaceMergeParams, WorkspacePreflightParams,
    WorkspaceProvisionPlanParams, WorkspaceRemoveParams,
};
use crate::client;
use crate::paths::Paths;
use crate::rpc::RpcError;
use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use std::io::IsTerminal;
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(name = "torcho", version, about = "torcho: delegate and supervise agent runs over herdr-core")]
struct Cli {
    /// JSON output even in a terminal.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
#[allow(clippy::large_enum_variant)]
enum Cmd {
    /// Delegate one OpenSpec leaf or a direct task: the only way to create a run.
    Delegate(DelegateParams),
    /// List runs (NodeState: pending, ready, active, waiting, verifying, completed, failed, cancelled).
    Ls(RunListParams),
    /// Show one run's metadata and recorded rounds.
    Get(RunGetParams),
    /// Read the screen or history of an active local run's original terminal.
    Read(RunReadParams),
    /// As coordinator, send text to an active local run's original terminal.
    Send(RunSendParams),
    /// Wait for Completed, Failed, Cancelled, or Waiting.
    ///
    /// Waits through Verifying while automatic acceptance runs. On timeout, returns
    /// the current execution with ended: false if it has not reached one of those states.
    Wait(RunWaitParams),
    /// Kill the terminal bound to a run.
    Kill(RunIdParams),
    /// Submit a reasoned decision (`torcho decide <dec-N> --choice <slug> --reason "..."`).
    Decide(super::core_sm::DecisionSubmitArgs),
    /// Record a report disposition for one attempt. Never verifies.
    Report(RunReportParams),
    /// Reconcile the whole layer: prints a plan by default, --apply acts.
    Recover(RunRecoverParams),
    /// Repository workspaces.
    Workspace {
        #[command(subcommand)]
        action: WorkspaceCmd,
    },
    /// Readiness and conflict report for one change.
    Graph(GraphListParams),
    /// Holder, barrier, startup status, and git locks, as observed.
    Doctor(DoctorArgs),
    /// Host and environment identity.
    Id,
    /// Show one work role's permissions, lifecycle defaults, delegation targets, and profile. No ROLE lists all nine.
    Role(RoleArgs),
    /// Inspect grants, revoke chains, approve one-time Ask requests, or switch agent roles.
    Authority {
        #[command(subcommand)]
        action: AuthorityCmd,
    },
    /// Swarm boards: roster, messages, directed wakeup, wait, and stall monitor.
    Swarm {
        #[command(subcommand)]
        action: super::swarm::SwarmCmd,
    },
    /// Query persisted Agent parent-child relationships (compact by default).
    Agent {
        #[command(subcommand)]
        action: super::core_sm::AgentCmd,
    },
    /// Selector decisions: dec-<N>, two-stage unknown routing, forward, and CAS claim.
    Decision {
        #[command(subcommand)]
        action: super::core_sm::DecisionCmd,
    },
    /// Mode-bound Groups: create, claim_board affinity claim, and owner-only wake.
    Group {
        #[command(subcommand)]
        action: super::core_sm::GroupCmd,
    },
    /// Agent handoff: request exclusive takeover, inspect, launch the successor, or cancel.
    Handoff {
        #[command(subcommand)]
        action: HandoffCmd,
    },
    /// Print, install, or verify the built-in torcho skill.
    Skill {
        #[command(subcommand)]
        action: SkillAction,
    },
    /// Inspect optional components, check logical policy digests, or sync peers.
    Config(super::config::ConfigArgs),
}

#[derive(Subcommand)]
enum WorkspaceCmd {
    /// Register a repository and create a workspace branch worktree.
    Create(WorkspaceCreateParams),
    /// Compute the read-only provisioning plan for a candidate workspace without mutating disk.
    ProvisionPlan(WorkspaceProvisionPlanParams),
    /// List registered repositories and workspaces.
    Ls,
    /// Evaluate the six preflight items without mutating anything.
    Preflight(WorkspacePreflightParams),
    /// Merge a workspace branch into the main checkout.
    Merge(WorkspaceMergeParams),
    /// Remove a workspace after a passing preflight in the same call.
    Remove(WorkspaceRemoveParams),
    /// Explicitly clean up an unreferenced external `per-task` output directory with DiscardAuthorization.
    CleanupOutput(WorkspaceCleanupOutputParams),
}

#[derive(Subcommand)]
enum HandoffCmd {
    /// Persist a handoff request and stop the live source terminal.
    Request(HandoffRequestArgs),
    /// Read one persisted handoff transaction.
    Get(HandoffGetParams),
    /// List persisted handoff transactions.
    Ls,
    /// Admit the target and launch the successor on its reserved terminal.
    Launch(HandoffLaunchParams),
    /// Cancel a requested handoff before release.
    Cancel(HandoffCancelParams),
}

#[derive(clap::Args)]
struct HandoffRequestArgs {
    handoff_id: String,
    source_agent_uuid: String,
    target_agent_uuid: String,
    node_uuid: String,
    worktree_uuid: String,
    #[arg(long)]
    expected_revision: u64,
    #[arg(long)]
    summary: String,
    #[arg(long = "next-steps")]
    next_steps: String,
    #[arg(long)]
    reason: String,
    #[arg(long = "source-grant")]
    source_grant_id: String,
    #[arg(long = "target-grant")]
    target_grant_id: String,
    #[arg(long)]
    group_uuid: Option<String>,
    #[arg(long = "target-agent", value_name = "PROGRAM")]
    target_agent: Option<String>,
    #[arg(long = "target-model")]
    target_model: Option<String>,
    #[arg(long = "target-arg", value_name = "ARG")]
    target_args: Vec<String>,
    #[arg(long = "target-role")]
    target_role: Option<String>,
    #[arg(long = "target-name")]
    target_name: Option<String>,
    #[arg(long = "target-parent")]
    target_parent: Option<String>,
    #[arg(long = "target-state", default_value = "ready")]
    target_state: String,
    #[arg(long = "target-window", default_value = "visible")]
    target_window: String,
}

fn handoff_request_params(args: HandoffRequestArgs) -> Result<HandoffRequestParams, RpcError> {
    use crate::orchestration::core_sm::{AgentState, AgentWindowMode};
    use crate::orchestration::core_store::{HandoffTargetInit, HandoffTargetSpec};
    if args.target_agent.is_none() && (args.target_model.is_some() || !args.target_args.is_empty()) {
        return Err(RpcError::invalid_params("--target-model and --target-arg require --target-agent"));
    }
    let state = match args.target_state.as_str() {
        "ready" => AgentState::Ready,
        "idle" => AgentState::Idle,
        other => {
            return Err(RpcError::invalid_params(format!("unknown --target-state {other:?}; expected ready or idle")));
        }
    };
    let window_mode = match args.target_window.as_str() {
        "visible" => AgentWindowMode::Visible,
        "headless" => AgentWindowMode::Headless,
        other => {
            return Err(RpcError::invalid_params(format!(
                "unknown --target-window {other:?}; expected visible or headless"
            )));
        }
    };
    let target_spec =
        args.target_agent.map(|agent| HandoffTargetSpec { agent, model: args.target_model, args: args.target_args });
    let target_init = args.target_role.map(|role_token| HandoffTargetInit {
        role_token,
        display_name: args.target_name,
        parent_agent_uuid: args.target_parent,
        state,
        window_mode,
    });
    Ok(HandoffRequestParams {
        handoff_id: args.handoff_id,
        source_agent_uuid: args.source_agent_uuid,
        target_agent_uuid: args.target_agent_uuid,
        node_uuid: args.node_uuid,
        worktree_uuid: args.worktree_uuid,
        expected_revision: args.expected_revision,
        summary: args.summary,
        next_steps: args.next_steps,
        reason: args.reason,
        source_grant_id: args.source_grant_id,
        target_grant_id: args.target_grant_id,
        group_uuid: args.group_uuid,
        references: Vec::new(),
        target_spec,
        target_init,
        coordinator_token: None,
    })
}

#[derive(Subcommand)]
enum AuthorityCmd {
    /// List active and historical permission grants and optional read-only snapshot.
    List(AuthorityListArgs),
    /// Cascade-revoke a grant and derived grants, preserving uncertain in-flight effects.
    Revoke(AuthorityRevokeArgs),
    /// Approve a pending needs_authority request and issue a single-use scoped grant.
    Approve(AuthorityApproveArgs),
    /// Atomically switch a running agent's role under parent strict proper subset ceiling.
    RoleSwitch(AuthorityRoleSwitchArgs),
    /// Export a read-only EffectivePermissionSnapshot for prompt rendering or OS sandbox.
    Snapshot(AuthoritySnapshotArgs),
}

#[derive(clap::Args)]
struct AuthorityListArgs {
    /// Principal selector as `human:<id>` or `agent:<uuid>`.
    #[arg(long)]
    pub principal: Option<String>,
}

#[derive(clap::Args)]
struct AuthorityRevokeArgs {
    pub grant_id: String,
    /// In-flight effect ids to keep observable as unknown pending reconciliation.
    #[arg(long = "active-effect")]
    pub active_effects: Vec<String>,
}

#[derive(clap::Args)]
struct AuthorityApproveArgs {
    #[arg(long)]
    pub request_id: String,
    /// Approving principal as `human:<id>` or `agent:<uuid>`.
    #[arg(long)]
    pub approver: String,
    #[arg(long)]
    pub approver_grant_id: String,
    #[arg(long)]
    pub expected_digest: String,
    #[arg(long)]
    pub new_grant_id: String,
}

#[derive(clap::Args)]
struct AuthorityRoleSwitchArgs {
    #[arg(long)]
    pub actor: String,
    #[arg(long)]
    pub target_agent: String,
    #[arg(long)]
    pub parent_grant_id: String,
    #[arg(long)]
    pub new_grant_id: String,
    #[arg(long)]
    pub role_name: String,
    #[arg(long = "role-file")]
    pub role_file: Option<String>,
    #[arg(long = "role-json")]
    pub role_json: Option<String>,
    #[arg(long)]
    pub scope: String,
    #[arg(long)]
    pub expires_at_ms: Option<u64>,
    #[arg(long)]
    pub budget_limit: Option<u64>,
    #[arg(long = "identity-prompt")]
    pub identity_prompt: Option<String>,
    #[arg(long)]
    pub worktree_uuid: Option<String>,
    #[arg(long)]
    pub node_attempt: Option<u32>,
    #[arg(long)]
    pub checkout: Option<PathBuf>,
}

#[derive(clap::Args)]
struct AuthoritySnapshotArgs {
    /// Principal selector as `human:<id>` or `agent:<uuid>`.
    pub principal: String,
}

#[derive(clap::Args)]
struct DoctorArgs {
    /// Clear the recovery barrier with this recorded reason instead of only reporting it.
    #[arg(long)]
    pub clear_barrier: Option<String>,
}

pub fn main() -> i32 {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if matches!(args.iter().map(|arg| arg.to_str()).collect::<Vec<_>>().as_slice(), [Some("--skill")]) {
        print!("{}", crate::skill::SUPERVISION);
        return 0;
    }
    client::remember_exe();
    let piped = !std::io::stdout().is_terminal();
    let cli = match Cli::try_parse_from(std::env::args_os().take(1).chain(args.iter().cloned())) {
        Ok(cli) => cli,
        Err(e) => e.exit(),
    };
    let json = cli.json || piped;
    match run(cli.cmd, json) {
        Ok((Some(out), code)) => {
            print(&out, json);
            code
        }
        Ok((None, code)) => code,
        Err(err) => fail(&err, json),
    }
}

pub(super) fn with_caller(paths: &Paths, mut params: Value) -> Value {
    if let (Some(id), Some(map)) = (client::terminal_id(), params.as_object_mut())
        && map.contains_key("caller")
    {
        map.insert("caller".into(), json!(id));
    }
    let in_run = in_run_context();
    if let Some(map) = params.as_object_mut() {
        if map.contains_key("coordinator_token") {
            let token = if in_run { None } else { coordinator_token(paths) };
            map.insert("coordinator_token".into(), json!(token));
        }
        if map.contains_key("run_capability") {
            map.insert("run_capability".into(), json!(env_token()));
        }
        if map.contains_key("run_generation") {
            map.insert("run_generation".into(), json!(env_generation()));
        }
        if map.contains_key("capability_token") && map["capability_token"].is_null() {
            map.insert("capability_token".into(), json!(env_token()));
        }
        if map.contains_key("generation") && map["generation"].is_null() {
            map.insert("generation".into(), json!(env_generation()));
        }
    }
    params
}

fn in_run_context() -> bool {
    ["TORCHO_RUN_ID", "TORCHO_LEASE_TOKEN"].into_iter().any(|key| std::env::var_os(key).is_some())
}

fn env_generation() -> Option<u64> {
    std::env::var("TORCHO_LEASE_GENERATION").ok().and_then(|v| v.parse::<u64>().ok())
}

pub(super) fn one(paths: &Paths, method: &str, params: Value) -> Result<Out, RpcError> {
    let result = call(paths, method, with_caller(paths, params))?;
    Ok(Out { human: serde_json::to_string_pretty(&result).unwrap_or_default(), json: result })
}

fn coordinator_token(paths: &Paths) -> Option<String> {
    if let Ok(value) = std::env::var(crate::orchestration::identity::COORDINATOR_TOKEN) {
        return Some(value.trim().to_string());
    }
    crate::orchestration::identity::coordinator_token_from_file(&paths.coordinator_token_path)
}

fn env_token() -> Option<String> {
    std::env::var("TORCHO_LEASE_TOKEN").ok().filter(|v| !v.is_empty())
}

fn run(cmd: Cmd, json: bool) -> Result<(Option<Out>, i32), RpcError> {
    let cmd = match cmd {
        Cmd::Skill { action } => return super::skill::run(action, json),
        Cmd::Role(args) => return super::role::run(args, json),
        Cmd::Config(args) => return super::config::run(args, json),
        other => other,
    };
    let paths = Paths::from_env()?;
    let out = match cmd {
        Cmd::Delegate(mut p) => {
            if let Some(path) = p.chain.take() {
                let text = std::fs::read_to_string(&path).map_err(|error| {
                    RpcError::new(
                        "invalid_params",
                        format!("cannot read chain file {path}: {error}"),
                        "pass a readable JSON array of chain step objects",
                    )
                })?;
                p.steps = serde_json::from_str(&text).map_err(|error| {
                    RpcError::invalid_params(format!(
                        "chain file {path} is not a JSON array of chain step objects: {error}"
                    ))
                })?;
            }
            one(&paths, "run.delegate", to(&p))?
        }
        Cmd::Ls(p) => one(&paths, "run.list", to(&p))?,
        Cmd::Get(p) => one(&paths, "run.get", to(&p))?,
        Cmd::Read(mut p) => {
            p.caller = Some(super::caller());
            let r = call(&paths, "run.read", to(&p))?;
            Out { human: super::output::describe_read(&r), json: r }
        }
        Cmd::Send(mut p) => {
            p.caller = Some(super::caller());
            let r = call(&paths, "run.send", with_caller(&paths, to(&p)))?;
            Out { human: super::output::describe_send(&r), json: r }
        }
        Cmd::Wait(p) => one(&paths, "run.wait", to(&p))?,
        Cmd::Kill(p) => one(&paths, "run.kill", to(&p))?,
        Cmd::Decide(args) => super::core_sm::run_decision_submit(&paths, args)?,
        Cmd::Report(p) => one(&paths, "run.report", to(&p))?,
        Cmd::Recover(p) => one(&paths, "run.recover", to(&p))?,
        Cmd::Workspace { action } => match action {
            WorkspaceCmd::Create(p) => one(&paths, "workspace.create", to(&p))?,
            WorkspaceCmd::ProvisionPlan(p) => {
                let r = call(&paths, "workspace.provision_plan", with_caller(&paths, to(&p)))?;
                Out { human: super::output::describe_provision_plan(&r), json: r }
            }
            WorkspaceCmd::Ls => one(&paths, "workspace.list", json!({}))?,
            WorkspaceCmd::Preflight(p) => {
                let r = call(&paths, "workspace.preflight", with_caller(&paths, to(&p)))?;
                Out { human: super::output::describe_preflight(&r), json: r }
            }
            WorkspaceCmd::Merge(p) => one(&paths, "workspace.merge", to(&p))?,
            WorkspaceCmd::Remove(p) => one(&paths, "workspace.remove", to(&p))?,
            WorkspaceCmd::CleanupOutput(p) => {
                let r = call(&paths, "workspace.cleanup_output", with_caller(&paths, to(&p)))?;
                Out { human: super::output::describe_cleanup_output(&r), json: r }
            }
        },
        Cmd::Graph(p) => super::core_sm::render_graph_output(call(&paths, "graph.list", to(&p))?),
        Cmd::Handoff { action } => match action {
            HandoffCmd::Request(args) => one(&paths, "handoff.request", to(&handoff_request_params(args)?))?,
            HandoffCmd::Get(p) => one(&paths, "handoff.get", to(&p))?,
            HandoffCmd::Ls => one(&paths, "handoff.list", json!({}))?,
            HandoffCmd::Launch(p) => one(&paths, "handoff.launch", to(&p))?,
            HandoffCmd::Cancel(p) => one(&paths, "handoff.cancel", to(&p))?,
        },
        Cmd::Agent { action } => super::core_sm::run_agent(&paths, action)?,
        Cmd::Decision { action } => super::core_sm::run_decision(&paths, action)?,
        Cmd::Group { action } => super::core_sm::run_group(&paths, action)?,
        Cmd::Doctor(args) => doctor(&paths, args)?,
        Cmd::Id => id(&paths)?,
        Cmd::Authority { action } => run_authority(&paths, action)?,
        Cmd::Swarm { action } => return super::swarm::run(&paths, action),
        Cmd::Role(_) => unreachable!("role returns before resolving paths"),
        Cmd::Skill { .. } => unreachable!("skill commands return before resolving paths"),
        Cmd::Config(_) => unreachable!("config commands return before resolving paths"),
    };
    let _ = json;
    Ok((Some(out), 0))
}

fn parse_principal(raw: &str) -> Result<crate::orchestration::authority::Principal, RpcError> {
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

fn load_local_authority_store(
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

fn run_authority(paths: &Paths, action: AuthorityCmd) -> Result<Out, RpcError> {
    let dir = paths.state.join(crate::orchestration::DIR);
    let now = crate::runtime::now_ms();
    match action {
        AuthorityCmd::List(args) => {
            let principal = args.principal.as_deref().map(parse_principal).transpose()?;
            let (file, store) = load_local_authority_store(&dir)?;
            let grants: Vec<_> =
                file.grants.into_values().filter(|g| principal.as_ref().is_none_or(|who| &g.grantee == who)).collect();
            let snapshot = principal.as_ref().map(|who| store.snapshot_for(who, now));
            let value = json!({"grants": grants, "snapshot": snapshot});
            let human = format!(
                "{} grant(s); deny actions return permission_denied (not requestable), ask actions suspend with needs_authority",
                grants.len()
            );
            Ok(Out { human, json: value })
        }
        AuthorityCmd::Revoke(args) => {
            let (mut file, mut store) = load_local_authority_store(&dir)?;
            let refs: Vec<&str> = args.active_effects.iter().map(String::as_str).collect();
            let report = crate::orchestration::run::authority_gate::revoke_and_record_uncertain_effects(
                &mut store,
                &args.grant_id,
                &refs,
            )?;
            for id in &report.revocation.revoked_grants {
                if let Some(updated) = store.grant(id).cloned() {
                    file.grants.insert(id.clone(), updated);
                }
            }
            for req_id in &report.revocation.revoked_requests {
                if let Some(updated) = store.request(req_id).cloned() {
                    file.pending_requests.insert(req_id.clone(), updated);
                }
            }
            let persistence = crate::orchestration::persistence::AuthorityPersistence::new(&dir)
                .map_err(|e| RpcError::internal(format!("cannot open authority writer: {e}")))?;
            persistence.save_deferred(file);
            persistence
                .flush_blocking()
                .map_err(|e| RpcError::internal(format!("cannot flush authority table: {e}")))?;
            let _ = crate::orchestration::audit::AuthorityAudit::new(&dir).append(
                &crate::orchestration::audit::AuthorityAuditEvent::CascadeRevoked {
                    root_grant_id: args.grant_id,
                    revoked_grants: report.revocation.revoked_grants.clone(),
                    revoked_one_time_grants: report.revocation.revoked_one_time_grants.clone(),
                    revoked_requests: report.revocation.revoked_requests.clone(),
                    ms: now,
                },
            );
            let human = format!(
                "revoked {} grant(s), {} one-time grant(s), {} pending request(s); {} uncertain in-flight effect(s)",
                report.revocation.revoked_grants.len(),
                report.revocation.revoked_one_time_grants.len(),
                report.revocation.revoked_requests.len(),
                report.uncertain_in_flight.len()
            );
            Ok(Out { human, json: serde_json::to_value(report).unwrap_or_default() })
        }
        AuthorityCmd::Approve(args) => {
            let approver = parse_principal(&args.approver)?;
            let (mut file, mut store) = load_local_authority_store(&dir)?;
            let grant = store.approve_request(
                &args.request_id,
                &approver,
                &args.approver_grant_id,
                &args.expected_digest,
                args.new_grant_id,
                now,
            )?;
            if let Some(req) = store.request(&args.request_id).cloned() {
                file.pending_requests.insert(args.request_id.clone(), req);
            }
            file.grants.insert(grant.grant_id.clone(), grant.clone());
            let persistence = crate::orchestration::persistence::AuthorityPersistence::new(&dir)
                .map_err(|e| RpcError::internal(format!("cannot open authority writer: {e}")))?;
            persistence.save_deferred(file);
            persistence
                .flush_blocking()
                .map_err(|e| RpcError::internal(format!("cannot flush authority table: {e}")))?;
            let _ = crate::orchestration::audit::AuthorityAudit::new(&dir).append(
                &crate::orchestration::audit::AuthorityAuditEvent::OneTimeGrantIssued {
                    request_id: args.request_id,
                    grant_id: grant.grant_id.clone(),
                    approver,
                    requester: grant.grantee.clone(),
                    action: grant.rules.first().map(|r| r.action.clone()).unwrap_or_default(),
                    scope: grant.rules.first().map(|r| r.scope.clone()).unwrap_or_default(),
                    params_digest: grant.bound_params_digest.clone().unwrap_or_default(),
                    ms: now,
                },
            );
            let human = format!("issued one-time grant {} (single use, long-term unchanged)", grant.grant_id);
            Ok(Out { human, json: json!({"grant": grant}) })
        }
        AuthorityCmd::RoleSwitch(args) => {
            use crate::orchestration::role_config::templates::{DispatchRoleInput, resolve_role_template};
            if args.role_file.is_some() && args.role_json.is_some() {
                return Err(RpcError::invalid_params("pass either --role-file or --role-json, not both"));
            }
            let actor = parse_principal(&args.actor)?;
            let target_agent = parse_principal(&args.target_agent)?;
            let checkout = args.checkout.unwrap_or_else(|| PathBuf::from("."));
            if paths.socket.exists() {
                let mut params = json!({
                    "actor": actor,
                    "target_agent": target_agent,
                    "parent_grant_id": args.parent_grant_id,
                    "new_grant_id": args.new_grant_id,
                    "role_name": args.role_name,
                    "role_file": args.role_file,
                    "role_json": args.role_json,
                    "scope": args.scope,
                    "expires_at_ms": args.expires_at_ms,
                    "budget_limit": args.budget_limit,
                    "identity_prompt": args.identity_prompt,
                    "worktree_uuid": args.worktree_uuid,
                    "node_attempt": args.node_attempt,
                    "checkout": checkout.display().to_string(),
                    "caller": super::caller(),
                });
                if let Some(token) = coordinator_token(paths) {
                    params["coordinator_token"] = json!(token);
                }
                let value = call(paths, "authority.role_switch", params)?;
                let human = value["message"].as_str().unwrap_or_default().to_string();
                return Ok(Out { human, json: value });
            }
            let roots = crate::orchestration::role_config::Roots::from_env(&checkout);
            let dispatch = match (args.role_file.as_deref(), args.role_json.as_deref()) {
                (Some(path), None) => Some(DispatchRoleInput::RoleFile(Path::new(path))),
                (None, Some(json)) => Some(DispatchRoleInput::InlineJson(json)),
                _ => None,
            };
            let template = resolve_role_template(&args.role_name, &roots, dispatch)?;
            let (mut file, mut store) = load_local_authority_store(&dir)?;
            let receipt = crate::orchestration::admission::switch_agent_role_atomic(
                &mut store,
                &crate::orchestration::admission::RoleSwitchRequest {
                    actor: &actor,
                    target_agent: &target_agent,
                    parent_grant_id: &args.parent_grant_id,
                    new_grant_id: &args.new_grant_id,
                    template: &template,
                    scope: &args.scope,
                    expires_at_ms: args.expires_at_ms,
                    budget_limit: args.budget_limit,
                    identity_prompt_override: args.identity_prompt.as_deref(),
                    worktree_uuid: args.worktree_uuid.as_deref(),
                    node_attempt: args.node_attempt,
                    now_ms: now,
                },
            )?;
            for id in &receipt.revoked_grants {
                if let Some(updated) = store.grant(id).cloned() {
                    file.grants.insert(id.clone(), updated);
                }
            }
            if let Some(new_grant) = store.grant(&receipt.new_grant_id).cloned() {
                file.grants.insert(receipt.new_grant_id.clone(), new_grant);
            }
            let persistence = crate::orchestration::persistence::AuthorityPersistence::new(&dir)
                .map_err(|e| RpcError::internal(format!("cannot open authority writer: {e}")))?;
            persistence.save_deferred(file);
            persistence
                .flush_blocking()
                .map_err(|e| RpcError::internal(format!("cannot flush authority table: {e}")))?;
            let _ = crate::orchestration::audit::AuthorityAudit::new(&dir).append(
                &crate::orchestration::audit::AuthorityAuditEvent::RoleSwitched {
                    agent_uuid: target_agent.agent_uuid().unwrap_or_default().into(),
                    actor,
                    from_preset: None,
                    to_preset: template.preset.clone(),
                    source: template.source.into(),
                    content_digest: Some(template.content_digest),
                    revoked_grants: receipt.revoked_grants.clone(),
                    new_grant_ids: vec![receipt.new_grant_id.clone()],
                    ms: now,
                },
            );
            let error = "no running core daemon; cannot deliver role-switch notification";
            let message = crate::orchestration::admission::role_switch_confirmation(
                &args.target_agent,
                &args.role_name,
                false,
                Some(error),
            );
            let value = json!({
                "revoked_grants": receipt.revoked_grants,
                "new_grant_id": receipt.new_grant_id,
                "derived_prompt": receipt.derived_prompt,
                "worktree_uuid_preserved": receipt.worktree_uuid_preserved,
                "node_attempt_preserved": receipt.node_attempt_preserved,
                "notification_delivered": false,
                "notification_error": error,
                "message": message,
            });
            Ok(Out { human: message, json: value })
        }
        AuthorityCmd::Snapshot(args) => {
            let principal = parse_principal(&args.principal)?;
            let (_, store) = load_local_authority_store(&dir)?;
            let snapshot = store.snapshot_for(&principal, now);
            let human = crate::orchestration::role_adapters::render_permission_prompt(&snapshot, None);
            Ok(Out { human, json: json!({"snapshot": snapshot}) })
        }
    }
}

fn id(paths: &Paths) -> Result<Out, RpcError> {
    let status = call(paths, "server.status", json!({})).ok();
    let host = std::env::var("HOSTNAME")
        .ok()
        .filter(|h| !h.is_empty())
        .or_else(|| status.as_ref().and_then(|s| s["core"]["name"].as_str().map(str::to_string)))
        .unwrap_or_else(|| "localhost".to_string());
    let value = json!({
        "host": host,
        "session": std::env::var("HC_SESSION").unwrap_or_else(|_| "default".into()),
        "socket": paths.socket.display().to_string(),
        "core_id": status.as_ref().and_then(|s| s["core"]["id"].as_str()),
        "version": env!("CARGO_PKG_VERSION"),
    });
    let human = format!(
        "host {} session {} core {}",
        value["host"].as_str().unwrap_or("?"),
        value["session"].as_str().unwrap_or("?"),
        value["core_id"].as_str().unwrap_or("unreachable")
    );
    Ok(Out { human, json: value })
}

fn lock_files(workspace: &Path, common_dir: Option<&str>) -> Vec<String> {
    let mut found = Vec::new();
    let mut dirs: Vec<std::path::PathBuf> = Vec::new();
    let git = workspace.join(".git");
    if let Ok(text) = std::fs::read_to_string(&git) {
        if let Some(dir) = text.strip_prefix("gitdir:") {
            dirs.push(PathBuf::from(dir.trim()));
        }
    } else {
        dirs.push(git);
    }
    if let Some(common) = common_dir {
        dirs.push(PathBuf::from(common));
    }
    for dir in dirs {
        if let Ok(entries) = std::fs::read_dir(&dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.extension().is_some_and(|e| e == "lock") {
                    found.push(path.display().to_string());
                }
            }
        }
    }
    found.sort();
    found.dedup();
    found
}

fn doctor(paths: &Paths, args: DoctorArgs) -> Result<Out, RpcError> {
    let status = call(paths, "server.status", json!({}))?;
    let holder = status["holder"].clone();
    let orch_dir = paths.state.join(crate::orchestration::DIR);
    if let Some(reason) = &args.clear_barrier {
        if in_run_context() {
            return Err(RpcError::new(
                "role_denied",
                "clearing the recovery barrier requires coordinator credentials outside a run terminal",
                "run `torcho doctor --clear-barrier <reason>` from the operator shell",
            ));
        }
        let presented = coordinator_token(paths);
        let expected = match crate::orchestration::identity::coordinator_digest_from_env_and_file(
            &paths.coordinator_token_path,
        ) {
            Ok(Some(exp)) => exp,
            Ok(None) | Err(_) => {
                return Err(RpcError::new(
                    "role_denied",
                    "clearing the recovery barrier requires valid coordinator.token credentials",
                    "configure TORCHO_COORDINATOR_TOKEN or coordinator.token before retrying",
                ));
            }
        };
        let authorized = presented
            .as_deref()
            .and_then(|tok| crate::orchestration::identity::digest(tok).ok())
            .is_some_and(|got| crate::orchestration::identity::digest_eq(&got, &expected));
        if !authorized {
            return Err(RpcError::new(
                "role_denied",
                "clearing the recovery barrier requires valid coordinator.token credentials",
                "configure TORCHO_COORDINATOR_TOKEN or coordinator.token before retrying",
            ));
        }
        let barrier = crate::orchestration::barrier::Barrier::new(&orch_dir);
        let audit = crate::orchestration::audit::Audit::new(&orch_dir);
        barrier.clear(&audit, reason)?;
    }
    let barrier_present = orch_dir.join(crate::orchestration::barrier::FILE).exists();
    let workspaces = call(paths, "workspace.list", json!({}))?;
    let mut git_locks = Vec::new();
    for workspace in workspaces["workspaces"].as_array().cloned().unwrap_or_default() {
        if let Some(path) = workspace["path"].as_str() {
            git_locks.extend(lock_files(Path::new(path), workspace["common_dir"].as_str()));
        }
    }
    let startup_reconciled = status["torcho_startup_reconciled"].as_bool().unwrap_or(true);
    let startup_error = status["torcho_startup_error"].clone();
    let unreadable_tables = status["torcho_unreadable_tables"].as_array().cloned().unwrap_or_default();
    let value = json!({
        "holder": holder,
        "barrier": {"present": barrier_present},
        "startup_reconciled": startup_reconciled,
        "startup_error": startup_error,
        "unreadable_tables": unreadable_tables,
        "git_locks": git_locks,
    });
    let human = format!(
        "holder {} barrier {} startup_reconciled {} unreadable_tables {} git_locks {}{}",
        if value["holder"].is_null() { "none".to_string() } else { value["holder"]["pid"].to_string() },
        if barrier_present { "present" } else { "absent" },
        startup_reconciled,
        unreadable_tables.len(),
        git_locks.len(),
        startup_error.as_str().map(|e| format!(" startup_error=\"{e}\"")).unwrap_or_default()
    );
    Ok(Out { human, json: value })
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    /// The verb-to-method map the acceptance check proves: every verb names
    /// exactly one method from the api table, and every orchestration method
    /// is reached except lease.acquire, which dispatch calls itself.
    fn verb_methods() -> Vec<(String, &'static str)> {
        vec![
            ("delegate".into(), "run.delegate"),
            ("ls".into(), "run.list"),
            ("get".into(), "run.get"),
            ("read".into(), "run.read"),
            ("send".into(), "run.send"),
            ("wait".into(), "run.wait"),
            ("kill".into(), "run.kill"),
            ("decide".into(), "decision.submit"),
            ("report".into(), "run.report"),
            ("recover".into(), "run.recover"),
            ("workspace create".into(), "workspace.create"),
            ("workspace provision-plan".into(), "workspace.provision_plan"),
            ("workspace ls".into(), "workspace.list"),
            ("workspace preflight".into(), "workspace.preflight"),
            ("workspace merge".into(), "workspace.merge"),
            ("workspace remove".into(), "workspace.remove"),
            ("workspace cleanup-output".into(), "workspace.cleanup_output"),
            ("graph".into(), "graph.list"),
            ("swarm join".into(), "swarm.join"),
            ("swarm roster".into(), "swarm.roster"),
            ("swarm state".into(), "swarm.state"),
            ("swarm post".into(), "swarm.post"),
            ("swarm wake".into(), "swarm.wake"),
            ("swarm wait".into(), "swarm.wait"),
            ("swarm monitor".into(), "swarm.monitor"),
            ("agent children".into(), "agent.children"),
            ("agent parent".into(), "agent.parent"),
            ("decision list".into(), "decision.list"),
            ("decision open".into(), "decision.open"),
            ("decision forward".into(), "decision.forward"),
            ("decision post-group".into(), "decision.post_group"),
            ("decision claim".into(), "decision.claim"),
            ("group create".into(), "group.create"),
            ("group claim".into(), "group.claim"),
            ("group wake".into(), "group.wake"),
            ("handoff request".into(), "handoff.request"),
            ("handoff get".into(), "handoff.get"),
            ("handoff ls".into(), "handoff.list"),
            ("handoff launch".into(), "handoff.launch"),
            ("handoff cancel".into(), "handoff.cancel"),
        ]
    }

    fn torcho_verbs() -> Vec<String> {
        let cmd = Cli::command();
        let mut verbs = Vec::new();
        for sub in cmd.get_subcommands() {
            if sub.get_name() == "help" {
                continue;
            }
            let subs: Vec<_> = sub
                .get_subcommands()
                .filter(|s| !s.is_hide_set())
                .map(|s| s.get_name().to_string())
                .collect();
            if subs.is_empty() {
                verbs.push(sub.get_name().to_string());
            } else {
                for one in subs {
                    if one != "help" {
                        verbs.push(format!("{} {one}", sub.get_name()));
                    }
                }
            }
        }
        verbs
    }

    #[test]
    fn every_verb_maps_to_exactly_one_registered_method() {
        let verbs = torcho_verbs();
        let map = verb_methods();
        let mapped: Vec<&str> = map.iter().map(|(_, m)| *m).collect();
        for (verb, method) in &map {
            assert!(verbs.contains(verb), "verb {verb} missing from the clap tree: {verbs:?}");
            assert!(crate::api::METHOD_NAMES.contains(method), "method {method} for verb {verb} is not registered");
        }
        for verb in &verbs {
            if matches!(
                verb.as_str(),
                "doctor"
                    | "id"
                    | "role"
                    | "skill install"
                    | "skill check"
                    | "config list"
                    | "config enable"
                    | "config disable"
                    | "config digest"
                    | "config sync"
                    | "authority list"
                    | "authority revoke"
                    | "authority approve"
                    | "authority role-switch"
                    | "authority snapshot"
            ) {
                continue;
            }
            assert_eq!(map.iter().filter(|(v, _)| v == verb).count(), 1, "verb {verb} maps to exactly one method");
        }
        assert!(!verbs.iter().any(|v| v == "run"), "run is not a verb: {verbs:?}");
        assert!(!verbs.iter().any(|v| v == "lease acquire"), "lease acquire is not a command: {verbs:?}");
        assert!(verbs.iter().any(|v| v == "role"), "offline verb role missing: {verbs:?}");
        for offline in ["skill install", "skill check"] {
            assert!(verbs.iter().any(|v| v == offline), "offline verb {offline} missing: {verbs:?}");
            assert!(
                !crate::api::METHOD_NAMES.iter().any(|method| method.starts_with("skill.")),
                "skill verbs are not RPC methods"
            );
        }
        for offline in ["config list", "config enable", "config disable", "config digest", "config sync"] {
            assert!(verbs.iter().any(|v| v == offline), "offline verb {offline} missing: {verbs:?}");
            assert!(
                !crate::api::METHOD_NAMES.iter().any(|method| method.starts_with("config.")),
                "config verbs are not RPC methods"
            );
        }
        for method in crate::api::METHOD_NAMES.iter().filter(|m| {
            m.starts_with("workspace.")
                || m.starts_with("run.")
                || m.starts_with("swarm.")
                || *m == &"graph.list"
        }) {
            assert!(mapped.contains(method), "method {method} has no verb");
        }
    }

    #[test]
    fn hc_command_set_is_unchanged_by_torcho() {
        let names = crate::cli::command_names();
        for verb in [
            "delegate",
            "workspace",
            "lease",
            "graph",
            "doctor",
            "recover",
            "reap",
            "resume",
            "decide",
            "report",
            "skill",
            "swarm",
            "config",
        ] {
            assert!(!names.iter().any(|n| n == verb), "hc must not gain {verb}: {names:?}");
        }
        for expected in ["kill", "rm", "run", "ls", "get", "wait"] {
            assert!(names.iter().any(|n| n == expected), "hc keeps {expected}: {names:?}");
        }
    }

    #[test]
    fn delegate_workspace_and_ls_handover_flags_parse() {
        let parsed = Cli::try_parse_from([
            "torcho",
            "delegate",
            "/repo",
            "chg",
            "leaf-1",
            "--workspace",
            "ws123",
            "--",
            "echo",
            "hi",
        ])
        .expect("delegate --workspace parses");
        match parsed.cmd {
            Cmd::Delegate(p) => assert_eq!(p.workspace_id.as_deref(), Some("ws123")),
            _ => panic!("expected delegate"),
        }
        let ls = Cli::try_parse_from(["torcho", "ls", "--handover"]).expect("ls --handover parses");
        match ls.cmd {
            Cmd::Ls(p) => assert!(p.handover),
            _ => panic!("expected ls"),
        }
    }

    #[test]
    fn delegate_clap_parses_graph_positionals_direct_flags_and_program_tails() {
        let graph = Cli::try_parse_from([
            "torcho", "delegate", "/repo", "demo", "leaf-1", "--accept", "true", "--", "sh", "-c", "echo hi",
        ])
        .expect("graph delegate parses");
        match graph.cmd {
            Cmd::Delegate(p) => {
                assert!(!p.direct);
                assert_eq!(p.change.as_deref(), Some("demo"));
                assert_eq!(p.leaf_id.as_deref(), Some("leaf-1"));
                assert_eq!(p.accept, vec!["true".to_string()]);
                assert_eq!(p.program, vec!["sh", "-c", "echo hi"]);
                assert_eq!(p.workspace_id, None);
                assert_eq!(p.task_id, None);
                assert_eq!(p.files, None);
                assert!(!p.whole_repo);
                assert!(p.resources.is_empty());
            }
            _ => panic!("expected delegate"),
        }
        assert!(
            Cli::try_parse_from(["torcho", "delegate", "/repo", "demo", "leaf-1", "sh", "-c", "echo hi"]).is_err(),
            "a program tail without -- is refused, not guessed"
        );
        let direct = Cli::try_parse_from([
            "torcho",
            "delegate",
            "/repo",
            "--direct",
            "--task-id",
            "check-readme",
            "--title",
            "Check README",
            "--files",
            "README.md",
            "--files",
            "src/**",
            "--resource",
            "worktree/docs",
            "--resource",
            "gpu",
            "--accept",
            "test -f README.md",
            "--",
            "sh",
            "-c",
            "echo hi",
        ])
        .expect("direct delegate parses");
        match direct.cmd {
            Cmd::Delegate(p) => {
                assert!(p.direct);
                assert_eq!(p.change, None);
                assert_eq!(p.leaf_id, None);
                assert_eq!(p.task_id.as_deref(), Some("check-readme"));
                assert_eq!(p.title.as_deref(), Some("Check README"));
                assert_eq!(p.files, Some(vec!["README.md".to_string(), "src/**".to_string()]));
                assert!(!p.whole_repo);
                assert_eq!(p.resources, vec!["worktree/docs".to_string(), "gpu".to_string()]);
                assert_eq!(p.accept, vec!["test -f README.md".to_string()]);
                assert_eq!(p.program, vec!["sh", "-c", "echo hi"]);
            }
            _ => panic!("expected delegate"),
        }
        let whole = Cli::try_parse_from([
            "torcho",
            "delegate",
            "/repo",
            "--direct",
            "--task-id",
            "check-tree",
            "--whole-repo",
            "--",
            "true",
        ])
        .expect("whole-repo direct delegate parses");
        match whole.cmd {
            Cmd::Delegate(p) => {
                assert!(p.direct && p.whole_repo);
                assert_eq!(p.task_id.as_deref(), Some("check-tree"));
                assert_eq!(p.files, None);
                assert_eq!(p.program, vec!["true"]);
            }
            _ => panic!("expected delegate"),
        }
        let conflicted = Cli::try_parse_from([
            "torcho",
            "delegate",
            "/repo",
            "--direct",
            "--task-id",
            "x",
            "--files",
            "a.rs",
            "--whole-repo",
            "--",
            "true",
        ])
        .expect("clap accepts the two conflicting flags and the RPC validates them");
        match conflicted.cmd {
            Cmd::Delegate(p) => {
                assert!(p.files.is_some() && p.whole_repo);
            }
            _ => panic!("expected delegate"),
        }
        let graph_direct_field =
            Cli::try_parse_from(["torcho", "delegate", "/repo", "demo", "leaf-1", "--files", "a.rs", "--", "true"])
                .expect("clap accepts direct fields in graph mode and the RPC validates them");
        match graph_direct_field.cmd {
            Cmd::Delegate(p) => {
                assert!(!p.direct);
                assert_eq!(p.files, Some(vec!["a.rs".to_string()]));
            }
            _ => panic!("expected delegate"),
        }
        for window in ["auto", "tab", "none"] {
            let parsed = Cli::try_parse_from([
                "torcho", "delegate", "/repo", "demo", "leaf-1", "--window", window, "--", "true",
            ])
            .expect("window value parses");
            match parsed.cmd {
                Cmd::Delegate(p) => assert_eq!(p.window.as_deref(), Some(window)),
                _ => panic!("expected delegate"),
            }
        }
        assert!(
            Cli::try_parse_from(["torcho", "delegate", "/repo", "demo", "leaf-1", "--panel", "none", "--", "true",])
                .is_err(),
            "the retired --panel flag is not accepted"
        );
    }

    #[test]
    fn workspace_provisioning_flags_and_subcommands_parse() {
        let create = Cli::try_parse_from([
            "torcho",
            "workspace",
            "create",
            "/repo",
            "mussel",
            "feat/x",
            "main",
            "--checkout-mode",
            "sparse",
            "--run-id",
            "run-42",
            "--write-domain",
            "crates/herdr-core/src/api",
        ])
        .expect("workspace create provisioning flags parse");
        match create.cmd {
            Cmd::Workspace { action: WorkspaceCmd::Create(p) } => {
                assert_eq!(p.checkout_mode, Some(crate::orchestration::types::CheckoutMode::Sparse));
                assert_eq!(p.run_id.as_deref(), Some("run-42"));
                assert_eq!(p.write_domains, vec!["crates/herdr-core/src/api".to_string()]);
            }
            _ => panic!("expected workspace create"),
        }

        let plan = Cli::try_parse_from([
            "torcho",
            "workspace",
            "provision-plan",
            "/repo",
            "mussel",
            "--checkout-mode",
            "full",
            "--run-id",
            "run-42",
        ])
        .expect("workspace provision-plan parses");
        match plan.cmd {
            Cmd::Workspace { action: WorkspaceCmd::ProvisionPlan(p) } => {
                assert_eq!(p.checkout, "/repo");
                assert_eq!(p.name, "mussel");
                assert_eq!(p.checkout_mode, Some(crate::orchestration::types::CheckoutMode::Full));
                assert_eq!(p.run_id.as_deref(), Some("run-42"));
            }
            _ => panic!("expected workspace provision-plan"),
        }

        let cleanup = Cli::try_parse_from([
            "torcho",
            "workspace",
            "cleanup-output",
            "/shared/results/run-42",
            "--expected-cas-version",
            "3",
            "--retention-policy",
            r#"{"version":1,"allow_explicit_discard":true,"label":"ephemeral"}"#,
            "--authorization",
            r#"{"authorization_id":"auth-1","output_path":"/shared/results/run-42","base_path":"/shared/results","partition_key":"run-42","worktree_uuid":"wt1","generation":1,"policy_version":1,"cas_version":3,"issued_by":"admin","issued_ms":1,"expires_ms":9999999999999,"revoked":false,"signature_hex":"00"}"#,
        ])
        .expect("workspace cleanup-output parses");
        match cleanup.cmd {
            Cmd::Workspace { action: WorkspaceCmd::CleanupOutput(p) } => {
                assert_eq!(p.output_path, "/shared/results/run-42");
                assert_eq!(p.expected_cas_version, 3);
                assert!(p.retention_policy.is_some());
                assert!(p.authorization.is_some());
            }
            _ => panic!("expected workspace cleanup-output"),
        }
    }

    #[test]
    fn authority_subcommands_and_role_json_flags_parse() {
        let delegate = Cli::try_parse_from([
            "torcho",
            "delegate",
            "/repo",
            "demo",
            "leaf-1",
            "--role-json",
            r#"{"name":"AdHoc","permissions":{"rules":{"repo:read":"allow"}}}"#,
            "--identity-prompt",
            "read only",
            "--",
            "true",
        ])
        .expect("delegate parses role-json flags");
        assert!(matches!(delegate.cmd, Cmd::Delegate(p) if p.role_json.is_some() && p.identity_prompt.is_some()));

        let approve = Cli::try_parse_from([
            "torcho",
            "authority",
            "approve",
            "--request-id",
            "r1",
            "--approver",
            "agent:arch-1",
            "--approver-grant-id",
            "g-arch",
            "--expected-digest",
            "abc",
            "--new-grant-id",
            "g-tmp-1",
        ])
        .expect("authority approve parses");
        assert!(matches!(approve.cmd, Cmd::Authority { action: AuthorityCmd::Approve(_) }));

        let revoke = Cli::try_parse_from(["torcho", "authority", "revoke", "g-arch", "--active-effect", "fx-1"])
            .expect("authority revoke parses");
        assert!(matches!(revoke.cmd, Cmd::Authority { action: AuthorityCmd::Revoke(_) }));
    }

    #[test]
    fn sandbox_delegate_flags_parse() {
        let default_run = Cli::try_parse_from(["torcho", "delegate", "/repo", "demo", "leaf-1", "--", "true"])
            .expect("default delegate parses");
        match default_run.cmd {
            Cmd::Delegate(p) => {
                assert_eq!(p.sandbox, None);
                assert!(!p.sandbox_git_commit);
                assert!(!p.sandbox_proxy_lock);
                assert!(!p.sandbox_network);
            }
            _ => panic!("expected delegate"),
        }

        let sandboxed = Cli::try_parse_from([
            "torcho",
            "delegate",
            "/repo",
            "demo",
            "leaf-1",
            "--sandbox",
            "workspace-write-offline",
            "--sandbox-git-commit",
            "--sandbox-proxy-lock",
            "--sandbox-network",
            "--",
            "true",
        ])
        .expect("sandbox flags parse");
        match sandboxed.cmd {
            Cmd::Delegate(p) => {
                assert_eq!(p.sandbox.as_deref(), Some("workspace-write-offline"));
                assert!(p.sandbox_git_commit);
                assert!(p.sandbox_proxy_lock);
                assert!(p.sandbox_network);
            }
            _ => panic!("expected delegate"),
        }

        let readonly = Cli::try_parse_from([
            "torcho",
            "delegate",
            "/repo",
            "demo",
            "leaf-1",
            "--sandbox",
            "readonly",
            "--",
            "true",
        ])
        .expect("readonly sandbox flag parses");
        match readonly.cmd {
            Cmd::Delegate(p) => {
                assert_eq!(p.sandbox.as_deref(), Some("readonly"));
                assert!(!p.sandbox_git_commit);
                assert!(!p.sandbox_proxy_lock);
                assert!(!p.sandbox_network);
            }
            _ => panic!("expected delegate"),
        }
    }

    #[test]
    fn config_clap_parses_list_enable_disable_digest_and_sync() {
        let bare = Cli::try_parse_from(["torcho", "config"]).expect("bare config parses");
        assert!(matches!(bare.cmd, Cmd::Config(args) if args.action.is_none()));
        let list = Cli::try_parse_from(["torcho", "config", "list"]).expect("config list parses");
        assert!(matches!(
            list.cmd,
            Cmd::Config(args) if matches!(args.action, Some(super::super::config::ConfigAction::List))
        ));
        assert!(Cli::try_parse_from(["torcho", "config", "enable"]).is_err(), "enable requires a component");
        let sync = Cli::try_parse_from([
            "torcho",
            "config",
            "sync",
            "--check",
            "--checkout",
            "/local/repo",
            "--remote-checkout",
            "/remote/repo",
            "rohan",
        ])
        .expect("config sync parses");
        assert!(matches!(
            sync.cmd,
            Cmd::Config(args) if matches!(args.action, Some(super::super::config::ConfigAction::Sync(_)))
        ));
    }
}
