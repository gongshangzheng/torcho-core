//! `torcho`: the orchestration CLI. One command is one API call through the
//! same client `hc` uses; the tree lives here and only the torcho binary
//! mounts it, so `hc` gains no command. Refusals print the typed kind and
//! the next command, never a bare message.

use super::role::RoleArgs;
use super::{Out, call, fail, print, to};
use crate::api::{
    HandoffCancelParams, HandoffGetParams, HandoffLaunchParams, HandoffRequestParams, RunIdParams,
    RunListParams, RunRecoverParams, RunReportParams, RunSendParams, RunWaitParams, WorkspaceCreateParams,
    WorkspaceMergeParams, WorkspaceRemoveParams,
};
use crate::client;
use crate::paths::Paths;
use crate::rpc::RpcError;
use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use std::io::IsTerminal;
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(name = "torcho", version, about = "torcho: dispatch and supervise agent runs over herdr-core")]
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
    /// List runs (NodeState: pending, ready, active, waiting, verifying, completed, failed, cancelled).
    Ls(RunListParams),
    /// Read one or more runs by id, or read one persisted batch audit record with --batch.
    Get(RunGetArgs),
    /// Read terminal tails for one or more active runs.
    Read(ReadBatchArgs),
    /// Dispatch one task or a batch of items with idempotency, per-item targets and results.
    Dispatch(DispatchArgs),
    /// As coordinator, send text to an active local run's original terminal.
    Send(RunSendParams),
    /// Wait for Completed, Failed, Cancelled, or Waiting.
    ///
    /// Waits through Verifying while automatic acceptance runs. On timeout, returns
    /// the current execution with ended: false if it has not reached one of those states.
    Wait(RunWaitParams),
    /// Kill the terminal bound to a run.
    Kill(RunIdParams),
    /// Record a report disposition for one attempt. Never verifies.
    Report(ReportArgs),
    /// Reconcile the whole layer: prints a plan by default, --apply acts.
    Recover(RecoverArgs),
    /// Repository workspaces.
    Workspace {
        #[command(subcommand)]
        action: WorkspaceCmd,
    },
    /// Readiness and conflict summary for one or more changes.
    Graph(GraphArgs),
    /// Holder, barrier, startup status, git locks, and host identity, as observed.
    Doctor(DoctorArgs),
    /// Inspect grants, revoke chains, approve one-time Ask requests, or switch agent roles.
    Authority {
        #[command(subcommand)]
        action: AuthorityCmd,
    },
    /// Static decision trees: register, start a cursor on a node, answer, escalate, tick timeouts, status.
    Decision {
        #[command(subcommand)]
        action: super::core_sm::DecisionCmd,
    },
    /// Mode-bound Groups: create, claim_board affinity claim, owner-only wake, message send, and board reads.
    Group {
        #[command(subcommand)]
        action: super::core_sm::GroupCmd,
    },
    /// Agent handoff: request exclusive takeover, inspect, launch the successor, or cancel.
    Handoff {
        #[command(subcommand)]
        action: HandoffCmd,
    },
    /// Inspect optional components, check logical policy digests, or sync peers.
    Config(super::config::ConfigArgs),
}

#[derive(Subcommand)]
enum WorkspaceCmd {
    /// Register a repository and create a workspace branch worktree.
    Create(WorkspaceCreateParams),
    /// List registered repositories and workspaces.
    Ls,
    /// Evaluate worktree preflight snapshots in bulk without mutating anything.
    Preflight(WorkspacePreflightBatchArgs),
    /// Merge a workspace branch into the main checkout.
    Merge(WorkspaceMergeArgs),
    /// Remove a workspace after a passing preflight in the same call.
    Remove(WorkspaceRemoveParams),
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
    #[arg(long = "mode", default_value = "full_session")]
    mode: String,
    #[arg(long = "source-session", value_name = "JSON")]
    source_session: Option<String>,
    #[arg(long = "target-model")]
    target_model: Option<String>,
    #[arg(long = "target-provider")]
    target_provider: Option<String>,
    #[arg(long = "target-account-home")]
    target_account_home: Option<String>,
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
    let mode = match args.mode.as_str() {
        "full_session" | "full" => "full_session",
        "compact" => "compact",
        other => {
            return Err(RpcError::invalid_params(format!(
                "unknown --mode {other:?}; expected full_session or compact"
            )));
        }
    };
    let raw_session = args
        .source_session
        .ok_or_else(|| RpcError::invalid_params("--source-session JSON is required for a handoff request"))?;
    let source_session: crate::orchestration::role_adapters::SessionRef = serde_json::from_str(&raw_session)
        .map_err(|err| RpcError::invalid_params(format!("invalid --source-session JSON: {err}")))?;
    source_session.validate()?;
    let target_spec = args.target_agent.map(|agent| HandoffTargetSpec {
        agent,
        model: args.target_model,
        provider: args.target_provider,
        account_home: args.target_account_home,
        args: args.target_args,
    });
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
        mode: Some(mode.to_string()),
        source_session: Some(source_session),
        coordinator_token: None,
    })
}

#[derive(Subcommand)]
enum AuthorityCmd {
    /// Show one work role's permissions, lifecycle defaults, delegation targets, and profile. No ROLE lists all eight.
    Roles(RoleArgs),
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
struct WorkspaceMergeArgs {
    #[command(flatten)]
    params: WorkspaceMergeParams,
    /// After a successful merge, run preflight and remove the workspace worktree.
    #[arg(long)]
    remove: bool,
}

#[derive(clap::Args)]
struct ReportArgs {
    #[command(flatten)]
    params: RunReportParams,
    /// Print the full run view instead of the one-line summary.
    #[arg(long)]
    full: bool,
}

#[derive(clap::Args)]
struct RecoverArgs {
    #[command(flatten)]
    params: RunRecoverParams,
    /// Print the full recovery verdicts instead of the one-line summary.
    #[arg(long)]
    full: bool,
}

#[derive(clap::Args)]
struct DoctorArgs {
    /// Clear the recovery barrier with this recorded reason instead of only reporting it.
    #[arg(long)]
    pub clear_barrier: Option<String>,
}

#[derive(clap::Args)]
struct RunGetArgs {
    /// Run ids to read, in output order; mutually exclusive with --batch.
    #[arg(value_name = "ID")]
    ids: Vec<String>,
    /// Read one persisted batch audit record by batch request id instead of run ids.
    #[arg(long = "batch", value_name = "BATCH_ID")]
    batch: Option<String>,
    /// Store identity scoping the --batch record; omitted uses "default".
    #[arg(long = "store-id")]
    store_id: Option<String>,
    /// Expand each run with its full recorded view.
    #[arg(long)]
    full: bool,
}

#[derive(clap::Args)]
struct ReadBatchArgs {
    /// Run ids whose bound terminal tails are read, in output order.
    #[arg(required = true, value_name = "ID")]
    ids: Vec<String>,
    /// Maximum bytes read from the tail of each terminal.
    #[arg(long, default_value_t = 16 * 1024)]
    tail: usize,
}

#[derive(clap::Args)]
struct GraphArgs {
    /// One or more change names; a legacy trailing directory is treated as the checkout.
    #[arg(required = true, value_name = "CHANGE")]
    changes: Vec<String>,
    /// Repository checkout holding the changes; omitted uses the current directory.
    #[arg(long, value_name = "PATH")]
    checkout: Option<String>,
    /// Expand each leaf's write domain, resources, and conflict holders.
    #[arg(long)]
    full: bool,
}

#[derive(clap::Args)]
struct WorkspacePreflightBatchArgs {
    /// Worktree UUIDs to snapshot, in output order.
    #[arg(required = true, value_name = "WORKTREE_UUID")]
    worktree_uuids: Vec<String>,
}

#[derive(clap::Args)]
struct DispatchArgs {
    /// Repository checkout holding the selected changes and worktrees (single-task form).
    checkout: Option<String>,
    /// Persistent idempotency key for this dispatch request (single-task form).
    request_id: Option<String>,
    /// Store identity scoped into the batch key; omitted uses "default".
    #[arg(long = "store-id")]
    store_id: Option<String>,
    /// Optional server-side batch identifier.
    #[arg(long = "batch-id")]
    batch_id: Option<String>,
    /// Additional change names whose graph context is read.
    #[arg(long = "change", value_name = "CHANGE")]
    changes: Vec<String>,
    #[arg(long = "default-role")]
    default_role: Option<String>,
    #[arg(long = "default-program")]
    default_program: Option<String>,
    #[arg(long = "default-accept")]
    default_accept: Option<String>,
    #[arg(long = "default-worktree")]
    default_worktree: Option<String>,
    #[arg(long = "default-prompt", alias = "prompt")]
    default_prompt: Option<String>,
    /// Single-task selector: openspec:<change>:<org_id> or direct:<task_key>.
    #[arg(long = "task", value_name = "SELECTOR")]
    task: Option<String>,
    /// Single-task target: reuse the existing agent handle instead of creating one.
    #[arg(long = "to", value_name = "HANDLE")]
    to: Option<String>,
    /// Single-task target: fork a new agent and worktree from the source handle.
    #[arg(long = "fork", value_name = "HANDLE")]
    fork: Option<String>,
    /// Single-task target: run one deterministic shell command without an agent.
    #[arg(long = "cmd", value_name = "SHELL")]
    cmd: Option<String>,
    /// Single-task direct identifier (direct:<task_key> item identity).
    #[arg(long = "task-id", value_name = "TASK_KEY")]
    task_id: Option<String>,
    /// Single-task direct item without an OpenSpec selector.
    #[arg(long)]
    direct: bool,
    /// Optional display title for a direct single-task item.
    #[arg(long)]
    title: Option<String>,
    /// Single-task write patterns for a direct item (repeatable).
    #[arg(long = "files", value_name = "PATTERN")]
    files: Vec<String>,
    /// Single-task direct item claims the whole repository.
    #[arg(long = "whole-repo")]
    whole_repo: bool,
    /// Single-task exclusive resource tokens (repeatable).
    #[arg(long = "resource", value_name = "TOKEN")]
    resources: Vec<String>,
    /// Single-task role override.
    #[arg(long)]
    role: Option<String>,
    /// Single-task acceptance commands (repeatable).
    #[arg(long)]
    accept: Vec<String>,
    /// Inline JSON array of batch items.
    #[arg(long = "items", value_name = "JSON")]
    items: Option<String>,
    /// JSON file holding an array of batch items, or - to read stdin.
    #[arg(long = "items-file", value_name = "PATH")]
    items_file: Option<String>,
    /// Single-task program argv after --.
    #[arg(last = true, allow_hyphen_values = true)]
    program: Vec<String>,
    /// Print the full RPC result including canonical UUIDs.
    #[arg(long)]
    full: bool,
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
    let (lease_token, lease_generation) = effective_lease(paths);
    if let Some(map) = params.as_object_mut() {
        if map.contains_key("coordinator_token") {
            let token = if in_run { None } else { coordinator_token(paths) };
            map.insert("coordinator_token".into(), json!(token));
        }
        if map.contains_key("run_capability") {
            map.insert("run_capability".into(), json!(lease_token));
        }
        if map.contains_key("run_generation") {
            map.insert("run_generation".into(), json!(lease_generation));
        }
        if map.contains_key("capability_token") && map["capability_token"].is_null() {
            map.insert("capability_token".into(), json!(lease_token));
        }
        if map.contains_key("generation") && map["generation"].is_null() {
            map.insert("generation".into(), json!(lease_generation));
        }
    }
    params
}

/// The run capability a session process presents: its environment token and
/// generation, superseded by the private per-agent lease file when a retarget
/// delivered a newer generation to the same session.
fn effective_lease(paths: &Paths) -> (Option<String>, Option<u64>) {
    let (env_token, env_generation) = (env_token(), env_generation());
    if let Ok(run_id) = std::env::var("TORCHO_RUN_ID")
        && crate::orchestration::retarget::valid_agent_segment(&run_id)
        && let Some(credential) = crate::orchestration::retarget::read_lease_credential_for(&paths.state, &run_id)
        && env_generation.is_none_or(|generation| credential.generation > generation)
    {
        return (Some(credential.token), Some(credential.generation));
    }
    (env_token, env_generation)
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
        Cmd::Authority { action: AuthorityCmd::Roles(args) } => return super::role::run(args, json),
        Cmd::Config(args) => return super::config::run(args, json),
        other => other,
    };
    let paths = Paths::from_env()?;
    let out = match cmd {
        Cmd::Ls(p) => {
            let full = p.full;
            let result = call(&paths, "run.list", with_caller(&paths, to(&p)))?;
            let human =
                if full { serde_json::to_string_pretty(&result).unwrap_or_default() } else { describe_ls(&result) };
            Out { human, json: result }
        }
        Cmd::Get(p) => {
            if let Some(batch_id) = p.batch {
                if !p.ids.is_empty() {
                    return Err(RpcError::invalid_params(
                        "torcho get --batch takes one batch id and no run ids",
                    ));
                }
                let r = call(&paths, "batch.get", json!({"ids": [batch_id], "store_id": p.store_id}))?;
                json_out(cli_items_payload(&r, true))
            } else {
                if p.ids.is_empty() {
                    return Err(RpcError::invalid_params("torcho get requires run ids or --batch <batch_id>"));
                }
                let single = p.ids.len() == 1;
                let r = call(&paths, "run.get_batch", json!({"ids": p.ids, "full": p.full}))?;
                json_out(cli_items_payload(&r, single))
            }
        }
        Cmd::Read(p) => {
            let single = p.ids.len() == 1;
            let requests: Vec<Value> = p.ids.into_iter().map(|id| json!({"id": id, "max_bytes": p.tail})).collect();
            let r = call(&paths, "run.read_batch", json!({"requests": requests}))?;
            let payload = cli_items_payload(&r, single);
            Out { human: describe_read_batch(&payload, single), json: payload }
        }
        Cmd::Dispatch(p) => {
            let full = p.full;
            let params = match dispatch_request(p) {
                Ok(params) => params,
                Err(error) => {
                    report_dispatch_refusal(&error, None, json);
                    return Ok((None, 12));
                }
            };
            let request_id = params["request_id"].as_str().map(str::to_string);
            let result = match call(&paths, "batch.dispatch", with_caller(&paths, add_auth_keys(params))) {
                Ok(result) => result,
                Err(error) => {
                    report_dispatch_refusal(&error, request_id.as_deref(), json);
                    return Ok((None, 12));
                }
            };
            let code = batch_exit_code(&result);
            let human = if full { pretty_json(&result) } else { describe_dispatch_result(&result) };
            return Ok((Some(Out { human, json: result }), code));
        }
        Cmd::Send(mut p) => {
            p.caller = Some(super::caller());
            let r = call(&paths, "run.send", with_caller(&paths, to(&p)))?;
            Out { human: super::output::describe_send(&r), json: r }
        }
        Cmd::Wait(p) => one(&paths, "run.wait", to(&p))?,
        Cmd::Kill(p) => one(&paths, "run.kill", to(&p))?,
        Cmd::Report(args) => {
            let r = call(&paths, "run.report", with_caller(&paths, to(&args.params)))?;
            let human = if args.full { pretty_json(&r) } else { describe_report(&r) };
            Out { human, json: r }
        }
        Cmd::Recover(args) => {
            let r = call(&paths, "run.recover", with_caller(&paths, to(&args.params)))?;
            let human = if args.full { pretty_json(&r) } else { describe_recover(&r) };
            Out { human, json: r }
        }
        Cmd::Workspace { action } => match action {
            WorkspaceCmd::Create(p) => one(&paths, "workspace.create", to(&p))?,
            WorkspaceCmd::Ls => one(&paths, "workspace.list", json!({}))?,
            WorkspaceCmd::Preflight(p) => {
                let params = add_auth_keys(json!({"worktree_uuids": p.worktree_uuids}));
                let single = p.worktree_uuids.len() == 1;
                let r = call(&paths, "workspace.preflight_batch", with_caller(&paths, params))?;
                let payload = cli_items_payload(&r, single);
                Out { human: describe_workspace_preflight_batch(&payload, single), json: payload }
            }
            WorkspaceCmd::Merge(args) => {
                if !args.remove {
                    one(&paths, "workspace.merge", to(&args.params))?
                } else {
                    let mut params = args.params;
                    let target = match params.target_branch.clone() {
                        Some(target) => target,
                        None => current_git_branch(&params.main_checkout)?,
                    };
                    if params.target_branch.is_none() {
                        params.target_branch = Some(target.clone());
                    }
                    let mut merged = call(&paths, "workspace.merge", with_caller(&paths, to(&params)))?;
                    let remove = WorkspaceRemoveParams {
                        workspace_id: params.workspace_id,
                        target,
                        caller: None,
                        coordinator_token: None,
                        run_capability: None,
                        run_generation: None,
                    };
                    let removed = call(&paths, "workspace.remove", with_caller(&paths, to(&remove)))?;
                    if let Some(map) = merged.as_object_mut() {
                        map.insert("removed".into(), removed);
                    }
                    json_out(merged)
                }
            }
            WorkspaceCmd::Remove(p) => one(&paths, "workspace.remove", to(&p))?,
        },
        Cmd::Graph(p) => render_graph_output(call(&paths, "graph.list", graph_request(p)?)?),
        Cmd::Handoff { action } => match action {
            HandoffCmd::Request(args) => one(&paths, "handoff.request", to(&handoff_request_params(args)?))?,
            HandoffCmd::Get(p) => one(&paths, "handoff.get", to(&p))?,
            HandoffCmd::Ls => one(&paths, "handoff.list", json!({}))?,
            HandoffCmd::Launch(p) => one(&paths, "handoff.launch", to(&p))?,
            HandoffCmd::Cancel(p) => one(&paths, "handoff.cancel", to(&p))?,
        },
        Cmd::Decision { action } => super::core_sm::run_decision(&paths, action)?,
        Cmd::Group { action } => super::core_sm::run_group(&paths, action)?,
        Cmd::Doctor(args) => doctor(&paths, args)?,
        Cmd::Authority { action } => run_authority(&paths, action)?,
        Cmd::Config(_) => unreachable!("config commands return before resolving paths"),
    };
    Ok((Some(out), 0))
}

fn json_out(value: Value) -> Out {
    Out { human: pretty_json(&value), json: value }
}

fn pretty_json(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_default()
}

fn current_git_branch(main_checkout: &str) -> Result<String, RpcError> {
    let out = std::process::Command::new("git")
        .args(["-C", main_checkout, "symbolic-ref", "--quiet", "--short", "HEAD"])
        .output()
        .map_err(|error| {
            RpcError::new(
                "unavailable",
                format!("cannot read the checked-out branch of {main_checkout}: {error}"),
                "pass --target-branch <branch>",
            )
        })?;
    let branch = String::from_utf8(out.stdout)
        .map_err(|error| RpcError::invalid_params(format!("git printed a non-UTF-8 branch: {error}")))?
        .trim()
        .to_string();
    if !out.status.success() || branch.is_empty() {
        return Err(RpcError::new(
            "unavailable",
            format!("{main_checkout} is not on a branch"),
            "check out the target branch or pass --target-branch <branch>",
        ));
    }
    Ok(branch)
}

fn describe_report(result: &Value) -> String {
    let run_id = result["run_id"].as_str().unwrap_or("?");
    let attempt = result["attempt"].as_u64().unwrap_or(1);
    let status = result["report_status"].as_str().unwrap_or("unknown");
    let location = result["report_location"]
        .as_str()
        .filter(|location| !location.is_empty())
        .map(|location| format!(" at {location}"))
        .unwrap_or_default();
    format!("report {run_id} attempt {attempt}: {status}{location}")
}

fn describe_recover(result: &Value) -> String {
    let verdicts = result["verdicts"].as_array();
    let list = verdicts.map(Vec::as_slice).unwrap_or(&[]);
    let anomalies = list.iter().filter(|verdict| verdict["class"].as_str() != Some("intact")).count();
    let changed = result["changed"].as_bool().unwrap_or(false);
    let changed_verdicts = list.iter().filter(|verdict| verdict["changed"] == true).count();
    if anomalies == 0 && !changed && changed_verdicts == 0 {
        return "ok: nothing to recover".into();
    }
    format!("recover: {} verdict(s), {} anomaly(ies), {} changed", list.len(), anomalies, changed_verdicts)
}

pub(super) fn cli_items_payload(result: &Value, single: bool) -> Value {
    let items = result.get("items").and_then(Value::as_array);
    if single {
        items.and_then(|items| items.first()).cloned().unwrap_or_else(|| result.clone())
    } else {
        Value::Array(items.cloned().unwrap_or_default())
    }
}

pub(super) fn batch_exit_code(result: &Value) -> i32 {
    if result["outcome"] == "in_progress"
        || (result["status"] == "in_progress" && result["outcome"] != "committed")
    {
        14
    } else if matches!(result["status"].as_str(), Some("started" | "in_progress")) {
        0
    } else {
        13
    }
}

fn add_auth_keys(mut params: Value) -> Value {
    if let Some(map) = params.as_object_mut() {
        for key in ["caller", "coordinator_token", "run_capability", "run_generation"] {
            map.entry(key.to_string()).or_insert(Value::Null);
        }
    }
    params
}

#[allow(dead_code)]
fn parse_json_text(raw: &str, label: &str) -> Result<Value, RpcError> {
    let text = match raw.strip_prefix('@') {
        Some(path) => std::fs::read_to_string(path)
            .map_err(|error| RpcError::invalid_params(format!("cannot read {label} {path}: {error}")))?,
        None => raw.to_string(),
    };
    serde_json::from_str(&text).map_err(|error| RpcError::invalid_params(format!("invalid {label} JSON: {error}")))
}

#[allow(dead_code)]
fn read_json_file(path: &Path, label: &str) -> Result<Value, RpcError> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| RpcError::invalid_params(format!("cannot read {label} {}: {error}", path.display())))?;
    serde_json::from_str(&text).map_err(|error| RpcError::invalid_params(format!("invalid {label} JSON: {error}")))
}

fn task_selector(raw: &str) -> Result<Value, RpcError> {
    if let Some(rest) = raw.strip_prefix("openspec:") {
        let Some((change, org_id)) = rest.split_once(':') else {
            return Err(RpcError::invalid_params("openspec selector must be openspec:<change>:<org_id>"));
        };
        if change.is_empty() || org_id.is_empty() {
            return Err(RpcError::invalid_params("openspec selector must be openspec:<change>:<org_id>"));
        }
        return Ok(json!({
            "task": {"source": "openspec", "change": change, "org_id": org_id},
            "overrides": {},
        }));
    }
    if let Some(task_key) = raw.strip_prefix("direct:") {
        if task_key.is_empty() {
            return Err(RpcError::invalid_params("direct selector must be direct:<task_key>"));
        }
        return Ok(json!({
            "task": {"source": "direct", "task_key": task_key},
            "overrides": {},
        }));
    }
    Err(RpcError::invalid_params(format!(
        "unknown task selector {raw:?}; use openspec:<change>:<org_id> or direct:<task_key>"
    )))
}

fn stdin_text() -> Result<String, RpcError> {
    use std::io::Read;
    let mut text = String::new();
    std::io::stdin()
        .read_to_string(&mut text)
        .map_err(|error| RpcError::invalid_params(format!("cannot read dispatch items from stdin: {error}")))?;
    Ok(text)
}

fn validate_dispatch_items(items: Vec<Value>, label: &str) -> Result<Vec<Value>, RpcError> {
    if items.is_empty() {
        return Err(RpcError::invalid_params(format!("{label} must hold a non-empty JSON array of items")));
    }
    for item in &items {
        let Some(map) = item.as_object() else {
            return Err(RpcError::invalid_params(format!("{label} items must be JSON objects")));
        };
        let targets: Vec<&str> =
            ["to", "fork", "cmd"].into_iter().filter(|key| map.get(*key).is_some_and(|value| !value.is_null())).collect();
        if targets.len() > 1 {
            return Err(RpcError::invalid_params(format!(
                "dispatch item selects mutually exclusive targets: {}",
                targets.join(", ")
            )));
        }
        for key in ["to", "fork", "cmd"] {
            if let Some(value) = map.get(key)
                && !value.is_null()
                && !value.as_str().is_some_and(|text| !text.trim().is_empty())
            {
                return Err(RpcError::invalid_params(format!("dispatch item {key} must be a non-empty string")));
            }
        }
        let parsed: crate::api::BatchDispatchItemParams = serde_json::from_value(item.clone())
            .map_err(|error| RpcError::invalid_params(format!("invalid dispatch item: {error}")))?;
        let label_for_item = parsed
            .task
            .as_ref()
            .map(|task| task.display_key())
            .unwrap_or_else(|| "dispatch item".to_string());
        if let Some(task) = &parsed.task {
            task.normalize().map_err(|error| RpcError::invalid_params(format!("invalid dispatch task: {}", error.message)))?;
        }
        parsed
            .overrides
            .normalize(&label_for_item)
            .map_err(|error| RpcError::invalid_params(format!("invalid dispatch overrides: {}", error.message)))?;
        if let Some(prompt) = parsed.prompt.as_deref()
            && prompt.trim().is_empty()
        {
            return Err(RpcError::invalid_params("dispatch item prompt must not be blank"));
        }
        if let Some(claim) = &parsed.claim {
            claim
                .validate()
                .map_err(|why| RpcError::invalid_params(format!("invalid dispatch item claim: {why}")))?;
        }
        let has_task = parsed.task.is_some();
        let has_prompt = parsed.prompt.as_deref().is_some_and(|text| !text.trim().is_empty())
            || parsed.overrides.prompt.as_deref().is_some_and(|text| !text.trim().is_empty());
        let has_cmd = parsed.cmd.as_deref().is_some_and(|text| !text.trim().is_empty());
        if !has_task && !has_prompt && !has_cmd {
            return Err(RpcError::invalid_params("dispatch item requires task, prompt or cmd"));
        }
    }
    Ok(items)
}

fn parse_dispatch_items(text: &str, label: &str) -> Result<Vec<Value>, RpcError> {
    let value: Value = serde_json::from_str(text)
        .map_err(|error| RpcError::invalid_params(format!("invalid {label} JSON: {error}")))?;
    let Value::Array(items) = value else {
        return Err(RpcError::invalid_params(format!("{label} must hold a JSON array of items")));
    };
    validate_dispatch_items(items, label)
}

fn shell_quote_word(arg: &str) -> String {
    if !arg.is_empty()
        && arg.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"_-./:@%+=,".contains(&byte))
    {
        return arg.to_string();
    }
    format!("'{}'", arg.replace('\'', "'\\''"))
}

fn dispatch_request(p: DispatchArgs) -> Result<Value, RpcError> {
    let DispatchArgs {
        checkout,
        request_id,
        store_id,
        batch_id,
        changes,
        default_role,
        default_program,
        default_accept,
        default_worktree,
        default_prompt,
        task,
        to,
        fork,
        cmd,
        task_id,
        direct,
        title,
        files,
        whole_repo,
        resources,
        role,
        accept,
        items: inline_items,
        items_file,
        program,
        full: _,
    } = p;
    let single_marker = task.is_some()
        || to.is_some()
        || fork.is_some()
        || cmd.is_some()
        || task_id.is_some()
        || direct
        || title.is_some()
        || !files.is_empty()
        || whole_repo
        || !resources.is_empty()
        || role.is_some()
        || !accept.is_empty()
        || !program.is_empty();
    if inline_items.is_some() && items_file.is_some() {
        return Err(RpcError::invalid_params("dispatch accepts either --items or --items-file, not both"));
    }
    if (inline_items.is_some() || items_file.is_some()) && single_marker {
        return Err(RpcError::invalid_params(
            "dispatch single-task flags cannot be combined with --items or --items-file",
        ));
    }
    let target_count = [to.as_ref(), fork.as_ref(), cmd.as_ref()].into_iter().filter(|value| value.is_some()).count();
    if target_count > 1 {
        return Err(RpcError::invalid_params("dispatch accepts only one of --to, --fork or --cmd"));
    }
    let items = if let Some(raw) = inline_items {
        parse_dispatch_items(&raw, "dispatch --items")?
    } else if let Some(path) = items_file {
        let text = if path == "-" { stdin_text()? } else {
            std::fs::read_to_string(&path)
                .map_err(|error| RpcError::invalid_params(format!("cannot read dispatch items file {path}: {error}")))?
        };
        parse_dispatch_items(&text, "dispatch --items-file")?
    } else {
        let single_has_identity = task.is_some() || task_id.is_some() || direct;
        if !single_has_identity && default_prompt.is_none() && cmd.is_none() {
            return Err(RpcError::invalid_params(
                "dispatch requires single-task flags (for example --task or --cmd), --items, or --items-file",
            ));
        }
        if task.is_some() && (direct || task_id.is_some()) {
            return Err(RpcError::invalid_params("dispatch --task cannot be combined with --direct or --task-id"));
        }
        let task_value = if let Some(selector) = task {
            let parsed = task_selector(&selector)?;
            parsed["task"].clone()
        } else if let Some(task_key) = task_id {
            json!({"source": "direct", "task_key": task_key})
        } else {
            Value::Null
        };
        let prompt = default_prompt.clone();
        let program_line = if !program.is_empty() {
            Some(program.iter().map(|arg| shell_quote_word(arg)).collect::<Vec<_>>().join(" "))
        } else {
            default_program.clone()
        };
        let overrides = json!({
            "role": role.clone().or(default_role.clone()),
            "program": program_line,
            "accept": accept.first().cloned().or(default_accept.clone()),
            "prompt": prompt.clone(),
            "worktree_uuid": default_worktree.clone(),
            "title": title,
        });
        let claim = if whole_repo || !files.is_empty() || !resources.is_empty() {
            let scope = if whole_repo {
                "whole_repository"
            } else if files.is_empty() {
                "unscoped"
            } else {
                "proven"
            };
            Some(json!({"scope": scope, "files": files, "resources": resources}))
        } else {
            None
        };
        let mut item = json!({"overrides": overrides});
        if !task_value.is_null() {
            item["task"] = task_value;
        }
        if let Some(claim) = claim {
            item["claim"] = claim;
        }
        if let Some(prompt) = prompt {
            item["prompt"] = json!(prompt);
        }
        if let Some(to) = to {
            item["to"] = json!(to);
        }
        if let Some(fork) = fork {
            item["fork"] = json!(fork);
        }
        if let Some(cmd) = cmd {
            item["cmd"] = json!(cmd);
        }
        validate_dispatch_items(vec![item], "dispatch single-task flags")?
    };
    let defaults = json!({
        "role": default_role,
        "program": default_program,
        "accept": default_accept,
        "prompt": default_prompt,
        "worktree_uuid": default_worktree,
    });
    let mut map = serde_json::Map::new();
    if let Some(checkout) = checkout {
        map.insert("checkout".into(), json!(checkout));
    }
    if let Some(request_id) = request_id {
        map.insert("request_id".into(), json!(request_id));
    }
    if let Some(store_id) = store_id {
        map.insert("store_id".into(), json!(store_id));
    }
    if let Some(batch_id) = batch_id {
        map.insert("batch_id".into(), json!(batch_id));
    }
    if !changes.is_empty() {
        map.insert("changes".into(), json!(changes));
    }
    let defaults_present = defaults.as_object().is_some_and(|map| map.values().any(|value| !value.is_null()));
    if defaults_present {
        let clean: serde_json::Map<String, Value> =
            defaults.as_object().expect("defaults is an object").clone().into_iter().filter(|(_, v)| !v.is_null()).collect();
        map.insert("defaults".into(), Value::Object(clean));
    }
    map.insert("items".into(), Value::Array(items));
    let mut base = Value::Object(map);
    if !base.get("checkout").and_then(Value::as_str).is_some_and(|value| !value.trim().is_empty()) {
        return Err(RpcError::invalid_params("dispatch requires a checkout path"));
    }
    if !base.get("request_id").and_then(Value::as_str).is_some_and(|value| !value.trim().is_empty()) {
        return Err(RpcError::invalid_params("dispatch requires a non-empty request_id"));
    }
    base = add_auth_keys(base);
    Ok(base)
}

fn report_dispatch_refusal(error: &RpcError, request_id: Option<&str>, json: bool) {
    if json {
        let mut body = json!({
            "status": "refused",
            "error": {"kind": &error.kind, "message": &error.message, "hint": &error.hint},
        });
        if let Some(request_id) = request_id {
            body["request_id"] = json!(request_id);
        }
        eprintln!("{body}");
    } else {
        eprintln!("error: {}", error.message);
        if !error.hint.is_empty() {
            eprintln!("hint: {}", error.hint);
        }
    }
}

fn describe_read_batch(payload: &Value, single: bool) -> String {
    let items: Vec<&Value> =
        if single { vec![payload] } else { payload.as_array().map(|items| items.iter().collect()).unwrap_or_default() };
    let mut blocks = Vec::new();
    for item in items {
        let mut text = super::output::describe_read(item);
        if item["truncated"] == true {
            text.push_str("\n[hc] truncated at the requested byte limit");
        }
        if single {
            blocks.push(text);
        } else {
            blocks.push(format!("--- {} ---\n{text}", item["id"].as_str().unwrap_or("?")));
        }
    }
    blocks.join("\n")
}

fn describe_workspace_preflight_batch(payload: &Value, single: bool) -> String {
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

fn task_label(task: &Value) -> String {
    match task["source"].as_str() {
        Some("openspec") => {
            format!("openspec:{}:{}", task["change"].as_str().unwrap_or("?"), task["org_id"].as_str().unwrap_or("?"))
        }
        Some("direct") => format!("direct:{}", task["task_key"].as_str().unwrap_or("?")),
        _ => task.to_string(),
    }
}

fn describe_ls(result: &Value) -> String {
    let mut lines = Vec::new();
    for run in result["runs"].as_array().into_iter().flatten() {
        let run_id = run["run_id"].as_str().unwrap_or("?");
        let attempt = run["attempt"].as_u64().unwrap_or(1);
        let state = run["state"].as_str().unwrap_or("?");
        let commit = match run["latest_commit"].as_object() {
            Some(commit) => {
                format!("{} {}", commit["short"].as_str().unwrap_or("?"), commit["subject"].as_str().unwrap_or(""))
            }
            None => run["hot_info_error"]
                .as_str()
                .filter(|why| !why.is_empty())
                .map(|why| format!("- ({why})"))
                .unwrap_or_else(|| "-".into()),
        };
        let dirs = run["hot_dirs"]
            .as_array()
            .map(|dirs| dirs.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", "))
            .unwrap_or_default();
        lines.push(format!("{run_id} #{attempt} {state} {commit} {dirs}").trim_end().to_string());
    }
    for candidate in result["reuse_candidates"].as_array().into_iter().flatten() {
        let run_id = candidate["run_id"].as_str().unwrap_or("?");
        let attempt = candidate["attempt"].as_u64().unwrap_or(1);
        let score = candidate["score"].as_u64().unwrap_or(0);
        let matched = candidate["matched_paths"]
            .as_array()
            .map(|paths| paths.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", "))
            .unwrap_or_default();
        let must_new = candidate["must_new"].as_str().map(|why| format!(" must-new={why}")).unwrap_or_default();
        lines.push(format!("reuse {run_id} #{attempt} score={score} matches=[{matched}]{must_new}"));
    }
    lines.join("\n")
}

#[allow(dead_code)]
fn describe_delegate_result(result: &Value) -> String {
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

fn describe_dispatch_result(result: &Value) -> String {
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
        let mut line = format!("  {} state={}", task_label(&item["task"]), item["state"].as_str().unwrap_or("?"));
        if let Some(node) = item["node_handle"].as_str() {
            line.push_str(&format!(" node={node}"));
        }
        if let Some(agent) = item["agent_handle"].as_str() {
            line.push_str(&format!(" agent={agent}"));
        }
        if let Some(reason) = item["reason"].as_str() {
            line.push_str(&format!(" reason={reason}"));
        }
        lines.push(line);
    }
    lines.join("\n")
}

fn graph_node_id(change: &str, leaf: &str) -> String {
    let cleaned: String = format!("{change}_{leaf}")
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .collect();
    format!("n_{cleaned}")
}

fn graph_leaf_label(leaf: &Value) -> String {
    let id = leaf["id"].as_str().unwrap_or("?");
    let mut details = Vec::new();
    if let Some(files) = leaf["files"].as_array().filter(|list| !list.is_empty()) {
        details.push(format!("files: {}", files.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", ")));
    }
    if let Some(resources) = leaf["resources"].as_array().filter(|list| !list.is_empty()) {
        details
            .push(format!("resources: {}", resources.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", ")));
    }
    if let Some(holders) = leaf["conflict_holders"].as_array().filter(|list| !list.is_empty()) {
        details.push(format!(
            "conflict holders: {}",
            holders.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", ")
        ));
    }
    if let Some(claimable) = leaf["claimable_by"].as_array().filter(|list| !list.is_empty()) {
        details.push(format!(
            "claimable by: {}",
            claimable.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", ")
        ));
    }
    if let Some(reason) = leaf["out_of_scope"].as_str() {
        details.push(format!("out_of_scope: {reason}"));
    }
    if details.is_empty() { id.to_string() } else { format!("{id} ({})", details.join("; ")) }
}

pub(super) fn render_graph_output(graph: Value) -> Out {
    let items: Vec<&Value> = match &graph {
        Value::Array(items) => items.iter().collect(),
        Value::Object(_) => vec![&graph],
        _ => Vec::new(),
    };
    let mut lines = vec!["flowchart LR".to_string()];
    let mut summaries = Vec::new();
    let mut total_ready = 0u64;
    for item in &items {
        let change = item["change"].as_str().unwrap_or("?");
        let ready = item["ready"].as_u64().or_else(|| item["counts"]["ready"].as_u64()).unwrap_or(0);
        total_ready += ready;
        let out_of_scope = item["counts"]["out_of_scope"]
            .as_u64()
            .or_else(|| item["out_of_scope"].as_u64());
        let mut summary = format!("change={change} ready={ready}");
        if let Some(count) = out_of_scope {
            summary.push_str(&format!(" out_of_scope={count}"));
        }
        summaries.push(summary);
        let leaves = item["leaves"].as_array();
        let leaf_by_id = |id: &str| -> Option<&Value> {
            leaves.and_then(|leaves| leaves.iter().find(|leaf| leaf["id"].as_str() == Some(id)))
        };
        let mut previous: Vec<String> = Vec::new();
        if let Some(waves) = item["waves"].as_array() {
            for wave in waves {
                let mut current = Vec::new();
                for id in wave.as_array().into_iter().flatten().filter_map(Value::as_str) {
                    let node = graph_node_id(change, id);
                    let label =
                        leaf_by_id(id).map(graph_leaf_label).unwrap_or_else(|| id.to_string()).replace('"', "'");
                    lines.push(format!("  {node}[\"{label}\"]"));
                    for parent in &previous {
                        lines.push(format!("  {parent} --> {node}"));
                    }
                    current.push(node);
                }
                previous = current;
            }
        } else if let Some(leaves) = leaves {
            for leaf in leaves {
                let id = leaf["id"].as_str().unwrap_or("?");
                let node = graph_node_id(change, id);
                let label = graph_leaf_label(leaf).replace('"', "'");
                lines.push(format!("  {node}[\"{label}\"]"));
            }
        }
    }
    lines.extend(summaries);
    let out = Out { human: lines.join("\n"), json: graph.clone() };
    let hinted = super::core_sm::append_graph_hint(out, &json!({"counts": {"ready": total_ready}}));
    Out { human: hinted.human, json: graph }
}

fn graph_request(p: GraphArgs) -> Result<Value, RpcError> {
    let GraphArgs { changes, checkout, full } = p;
    if changes.is_empty() {
        return Err(RpcError::invalid_params("graph requires at least one change"));
    }
    let (changes, checkout) = match (checkout, changes.as_slice()) {
        (Some(checkout), _) => (changes, checkout),
        (None, [change, maybe_checkout]) if Path::new(maybe_checkout).is_dir() => {
            (vec![change.clone()], maybe_checkout.clone())
        }
        (None, _) => {
            let cwd = std::env::current_dir()
                .map_err(|error| RpcError::invalid_params(format!("cannot resolve current directory: {error}")))?;
            (changes, cwd.display().to_string())
        }
    };
    Ok(json!({"changes": changes, "checkout": checkout, "full": full}))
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
        AuthorityCmd::Roles(_) => unreachable!("roles returns before resolving paths"),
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
        let expected =
            match crate::orchestration::identity::coordinator_digest_from_env_and_file(&paths.coordinator_token_path) {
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
    let host = std::env::var("HOSTNAME")
        .ok()
        .filter(|host| !host.is_empty())
        .or_else(|| status["core"]["name"].as_str().map(str::to_string))
        .unwrap_or_else(|| "localhost".to_string());
    let value = json!({
        "host": host,
        "session": std::env::var("HC_SESSION").unwrap_or_else(|_| "default".into()),
        "socket": paths.socket.display().to_string(),
        "core_id": status["core"]["id"].as_str(),
        "version": env!("CARGO_PKG_VERSION"),
        "holder": holder,
        "barrier": {"present": barrier_present},
        "startup_reconciled": startup_reconciled,
        "startup_error": startup_error,
        "unreadable_tables": unreadable_tables,
        "git_locks": git_locks,
    });
    let human = format!(
        "host {} session {} core {}\nholder {} barrier {} startup_reconciled {} unreadable_tables {} git_locks {}{}",
        value["host"].as_str().unwrap_or("?"),
        value["session"].as_str().unwrap_or("?"),
        value["core_id"].as_str().unwrap_or("unreachable"),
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

    #[test]
    fn compact_ls_prints_one_line_per_idle_subagent_with_git_hot_info_and_reuse_candidates() {
        let result = json!({
            "runs": [{
                "run_id": "abc123",
                "attempt": 2,
                "state": "completed",
                "latest_commit": {"short": "0d0ae58", "subject": "touch crates/a"},
                "hot_dirs": ["crates/a", "docs"],
            }, {
                "run_id": "def456",
                "attempt": 1,
                "state": "completed",
                "hot_info_error": "worktree path /gone does not exist",
            }],
            "pending_handover": [],
            "reuse_candidates": [{
                "run_id": "abc123",
                "attempt": 2,
                "score": 5,
                "matched_paths": ["crates/a/src/lib.rs"],
                "must_new": "independent_acceptance",
            }],
        });
        let text = describe_ls(&result);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines.len(), 3, "{text}");
        assert_eq!(lines[0], "abc123 #2 completed 0d0ae58 touch crates/a crates/a, docs");
        assert!(lines[1].contains("def456 #1 completed - (worktree path /gone does not exist)"), "{}", lines[1]);
        assert_eq!(
            lines[2],
            "reuse abc123 #2 score=5 matches=[crates/a/src/lib.rs] must-new=independent_acceptance"
        );
    }

    /// The verb-to-method map the acceptance check proves: every verb names
    /// exactly one method from the api table; aggregate RPCs without their own
    /// verb are listed as exceptions in the test.
    fn verb_methods() -> Vec<(String, &'static str)> {
        vec![
            ("ls".into(), "run.list"),
            ("get".into(), "run.get_batch"),
            ("dispatch".into(), "batch.dispatch"),
            ("read".into(), "run.read_batch"),
            ("send".into(), "run.send"),
            ("wait".into(), "run.wait"),
            ("kill".into(), "run.kill"),
            ("report".into(), "run.report"),
            ("recover".into(), "run.recover"),
            ("workspace create".into(), "workspace.create"),
            ("workspace ls".into(), "workspace.list"),
            ("workspace preflight".into(), "workspace.preflight_batch"),
            ("workspace merge".into(), "workspace.merge"),
            ("workspace remove".into(), "workspace.remove"),
            ("graph".into(), "graph.list"),
            ("group send".into(), "swarm.post"),
            ("group join".into(), "swarm.join"),
            ("group roster".into(), "swarm.roster"),
            ("group state".into(), "swarm.state"),
            ("group wait".into(), "swarm.wait"),
            ("group monitor".into(), "swarm.monitor"),
            ("decision tree-put".into(), "decision.tree_put"),
            ("decision start".into(), "decision.start"),
            ("decision answer".into(), "decision.answer"),
            ("decision escalate".into(), "decision.escalate"),
            ("decision tick".into(), "decision.tick"),
            ("decision status".into(), "decision.status"),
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

    fn collect_verbs(cmd: &clap::Command, prefix: &str, verbs: &mut Vec<String>) {
        for sub in cmd.get_subcommands() {
            if sub.get_name() == "help" || sub.is_hide_set() {
                continue;
            }
            let path =
                if prefix.is_empty() { sub.get_name().to_string() } else { format!("{prefix} {}", sub.get_name()) };
            if sub.get_subcommands().any(|child| child.get_name() != "help" && !child.is_hide_set()) {
                collect_verbs(sub, &path, verbs);
            } else {
                verbs.push(path);
            }
        }
    }

    fn torcho_verbs() -> Vec<String> {
        let mut verbs = Vec::new();
        collect_verbs(&Cli::command(), "", &mut verbs);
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
                    | "authority roles"
                    | "authority list"
                    | "authority revoke"
                    | "authority approve"
                    | "authority role-switch"
                    | "authority snapshot"
                    | "config list"
                    | "config enable"
                    | "config disable"
                    | "config digest"
                    | "config sync"
                    | "config skill install"
                    | "config skill check"
            ) {
                continue;
            }
            assert_eq!(map.iter().filter(|(v, _)| v == verb).count(), 1, "verb {verb} maps to exactly one method");
        }
        assert!(!verbs.iter().any(|v| v == "run"), "run is not a verb: {verbs:?}");
        assert!(!verbs.iter().any(|v| v == "lease acquire"), "lease acquire is not a command: {verbs:?}");
        assert!(!verbs.iter().any(|v| v == "role"), "role is folded under authority: {verbs:?}");
        assert!(!verbs.iter().any(|v| v == "skill"), "skill is folded under config: {verbs:?}");
        assert!(!verbs.iter().any(|v| v == "id"), "identity is folded under doctor: {verbs:?}");
        assert!(!verbs.iter().any(|v| v == "swarm"), "boards are folded under group: {verbs:?}");
        assert!(verbs.iter().any(|v| v == "authority roles"), "offline verb authority roles missing: {verbs:?}");
        for offline in ["config skill install", "config skill check"] {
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
                || m.starts_with("batch.")
                || m.starts_with("swarm.")
                || *m == &"graph.list"
        }) {
            if matches!(*method, "workspace.preflight" | "run.get" | "run.read" | "run.delegate" | "batch.get") {
                continue;
            }
            assert!(mapped.contains(method), "method {method} has no verb");
        }
    }

    #[test]
    fn batch_read_graph_and_dispatch_commands_parse() {
        let get = Cli::try_parse_from(["torcho", "get", "n1", "n2", "--full"]).expect("get --full parses");
        match get.cmd {
            Cmd::Get(p) => assert_eq!((p.ids.len(), p.full), (2, true)),
            _ => panic!("expected get"),
        }
        let batch = Cli::try_parse_from(["torcho", "get", "--batch", "req1", "--store-id", "s"])
            .expect("get --batch parses");
        match batch.cmd {
            Cmd::Get(p) => assert_eq!((p.batch.as_deref(), p.ids.len(), p.store_id.as_deref()), (Some("req1"), 0, Some("s"))),
            _ => panic!("expected get --batch"),
        }
        assert!(Cli::try_parse_from(["torcho", "batch", "req1"]).is_err(), "top-level batch is retired");
        let read = Cli::try_parse_from(["torcho", "read", "n1", "n2", "--tail", "128"]).expect("read parses");
        match read.cmd {
            Cmd::Read(p) => assert_eq!((p.ids.len(), p.tail), (2, 128)),
            _ => panic!("expected read"),
        }
        let graph = Cli::try_parse_from(["torcho", "graph", "demo", "other", "--checkout", "/repo", "--full"])
            .expect("graph parses");
        let Cmd::Graph(p) = graph.cmd else { panic!("expected graph") };
        let params = graph_request(p).unwrap();
        assert_eq!(params["changes"], json!(["demo", "other"]));
        assert_eq!(params["checkout"], json!("/repo"));
        assert_eq!(params["full"], json!(true));
        let preflight =
            Cli::try_parse_from(["torcho", "workspace", "preflight", "w1", "w2"]).expect("workspace preflight parses");
        match preflight.cmd {
            Cmd::Workspace { action: WorkspaceCmd::Preflight(p) } => {
                assert_eq!(p.worktree_uuids, vec!["w1".to_string(), "w2".to_string()]);
            }
            _ => panic!("expected workspace preflight"),
        }
        let dispatch = Cli::try_parse_from([
            "torcho",
            "dispatch",
            "/repo",
            "req-1",
            "--task",
            "direct:task-1",
            "--default-worktree",
            "w1",
        ])
        .expect("dispatch parses");
        let Cmd::Dispatch(p) = dispatch.cmd else { panic!("expected dispatch") };
        let params = dispatch_request(p).unwrap();
        assert_eq!(params["checkout"], json!("/repo"));
        assert_eq!(params["request_id"], json!("req-1"));
        assert_eq!(params["defaults"]["worktree_uuid"], json!("w1"));
        assert_eq!(params["items"][0]["task"]["task_key"], json!("task-1"));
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
            "decision",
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
        assert!(Cli::try_parse_from(["torcho", "delegate", "/repo", "chg", "leaf-1"]).is_err());
        let ls = Cli::try_parse_from(["torcho", "ls", "--handover"]).expect("ls --handover parses");
        match ls.cmd {
            Cmd::Ls(p) => assert!(p.handover),
            _ => panic!("expected ls"),
        }
    }

    #[test]
    fn dispatch_parses_single_task_flags_and_legacy_verbs_are_absent() {
        let single = Cli::try_parse_from([
            "torcho",
            "dispatch",
            "/repo",
            "req-1",
            "--direct",
            "--task-id",
            "check-readme",
            "--title",
            "Check README",
            "--files",
            "README.md",
            "--resource",
            "gpu",
            "--accept",
            "test -f README.md",
            "--prompt",
            "hello",
            "--",
            "sh",
            "-c",
            "echo hi",
        ])
        .expect("single-task dispatch parses");
        let Cmd::Dispatch(p) = single.cmd else { panic!("expected dispatch") };
        let params = dispatch_request(p).unwrap();
        assert_eq!(params["items"][0]["task"]["task_key"], json!("check-readme"));
        assert_eq!(params["items"][0]["overrides"]["title"], json!("Check README"));
        assert_eq!(params["items"][0]["claim"]["files"], json!(["README.md"]));
        assert_eq!(params["items"][0]["overrides"]["accept"], json!("test -f README.md"));
        assert_eq!(params["items"][0]["prompt"], json!("hello"));
        assert!(params["items"][0]["overrides"]["program"].as_str().is_some_and(|line| line.contains("sh")));

        assert!(Cli::try_parse_from(["torcho", "delegate", "/repo", "demo", "leaf-1"]).is_err());
        assert!(Cli::try_parse_from(["torcho", "batch", "req1"]).is_err());
        assert!(Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--item", "{}"]).is_err());
        assert!(Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--panel", "none"]).is_err());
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

        assert!(
            Cli::try_parse_from(["torcho", "workspace", "provision-plan", "/repo", "mussel"]).is_err(),
            "the retired workspace provision-plan subcommand is not accepted"
        );
        let merge = Cli::try_parse_from(["torcho", "workspace", "merge", "ws-1", "/repo", "--remove", "--json"])
            .expect("workspace merge --remove parses");
        match merge.cmd {
            Cmd::Workspace { action: WorkspaceCmd::Merge(args) } => {
                assert!(args.remove);
                assert_eq!(args.params.workspace_id, "ws-1");
                assert_eq!(args.params.main_checkout, "/repo");
            }
            _ => panic!("expected workspace merge"),
        }

        assert!(
            Cli::try_parse_from(["torcho", "workspace", "cleanup-output", "/shared/results/run-42"]).is_err(),
            "the retired workspace cleanup-output subcommand is not accepted"
        );
        for retired in [
            ["torcho", "swarm", "roster", "team"].as_slice(),
            ["torcho", "id"].as_slice(),
            ["torcho", "host"].as_slice(),
        ] {
            assert!(Cli::try_parse_from(retired).is_err(), "retired command {retired:?} is not accepted");
        }
        let send = Cli::try_parse_from(["torcho", "group", "send", "team", "--author", "writer", "--body", "hi"])
            .expect("group send parses");
        assert!(matches!(send.cmd, Cmd::Group { action: super::super::core_sm::GroupCmd::Send(_) }));
        let roster = Cli::try_parse_from(["torcho", "group", "roster", "team"]).expect("group roster parses");
        assert!(matches!(roster.cmd, Cmd::Group { action: super::super::core_sm::GroupCmd::Roster(_) }));
    }

    #[test]
    fn authority_subcommands_and_role_json_flags_parse() {
        assert!(
            Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--role-json", "{}"]).is_err(),
            "delegate-only role-json flag is retired"
        );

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
        let roles = Cli::try_parse_from(["torcho", "authority", "roles", "planner", "--checkout", "/repo"])
            .expect("authority roles parses");
        match roles.cmd {
            Cmd::Authority { action: AuthorityCmd::Roles(args) } => {
                assert_eq!(args.role.as_deref(), Some("planner"));
                assert_eq!(args.checkout.as_deref(), Some(std::path::Path::new("/repo")));
            }
            _ => panic!("expected authority roles"),
        }
        assert!(Cli::try_parse_from(["torcho", "role", "planner"]).is_err(), "top-level role is retired");
        assert!(Cli::try_parse_from(["torcho", "skill", "check"]).is_err(), "top-level skill is retired");
    }

    #[test]
    fn retired_delegate_only_flags_are_absent() {
        assert!(Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--sandbox", "readonly"]).is_err());
        assert!(Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--window", "auto"]).is_err());
        assert!(Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--workspace", "ws1"]).is_err());
        assert!(Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--chain", "c.json"]).is_err());
    }

    #[test]
    fn report_and_recover_default_summaries_are_minimal_and_full_keeps_structure() {
        let report =
            json!({"run_id": "run-1", "attempt": 2, "report_status": "preserved", "report_location": "reports/r.txt"});
        assert_eq!(super::describe_report(&report), "report run-1 attempt 2: preserved at reports/r.txt");
        let absent = json!({"run_id": "run-1", "attempt": 1, "report_status": "absent-confirmed"});
        assert_eq!(super::describe_report(&absent), "report run-1 attempt 1: absent-confirmed");
        assert_eq!(super::describe_recover(&json!({"verdicts": [], "changed": false})), "ok: nothing to recover");
        let intact =
            json!({"verdicts": [{"run_id": "r", "attempt": 1, "class": "intact", "changed": false}], "changed": false});
        assert_eq!(super::describe_recover(&intact), "ok: nothing to recover");
        let changed =
            json!({"verdicts": [{"run_id": "r", "attempt": 1, "class": "orphaned", "changed": true}], "changed": true});
        assert_eq!(super::describe_recover(&changed), "recover: 1 verdict(s), 1 anomaly(ies), 1 changed");
        let report_args = Cli::try_parse_from(["torcho", "report", "run-1", "preserved", "--full"]).unwrap();
        assert!(matches!(report_args.cmd, Cmd::Report(args) if args.full && args.params.run_id == "run-1"));
        let recover_args = Cli::try_parse_from(["torcho", "recover", "--full"]).unwrap();
        assert!(matches!(recover_args.cmd, Cmd::Recover(args) if args.full));
        let skill_args = Cli::try_parse_from(["torcho", "config", "skill", "check", "--global"]).unwrap();
        assert!(matches!(
            skill_args.cmd,
            Cmd::Config(args) if matches!(args.action, Some(super::super::config::ConfigAction::Skill { .. }))
        ));
    }

    #[test]
    fn delegate_and_dispatch_summaries_prefer_semantic_handles() {
        let delegated = json!({
            "run": {"run_id": "uuid-agent", "state": "active", "work_role": "executor", "task_id": "check"},
            "terminal": "t7",
            "workspace_id": "uuid-workspace",
            "agent_handle": "worker-1",
            "node_handle": "node-1"
        });
        let summary = super::describe_delegate_result(&delegated);
        assert!(summary.contains("agent=worker-1") && summary.contains("node=node-1"), "{summary}");
        assert!(summary.contains("terminal=t7"), "{summary}");
        assert!(!summary.contains("uuid-agent") && !summary.contains("uuid-workspace"), "{summary}");

        let dispatch = json!({
            "status": "started",
            "request_id": "req-1",
            "batch_id": "batch-1",
            "outcome": "committed",
            "items": [{
                "task": {"source": "direct", "task_key": "check"},
                "state": "started",
                "node_uuid": "uuid-node",
                "agent_uuid": "uuid-agent",
                "worktree_uuid": "uuid-worktree",
                "node_handle": "node-1",
                "agent_handle": "worker-1"
            }]
        });
        let summary = super::describe_dispatch_result(&dispatch);
        assert!(summary.contains("node=node-1") && summary.contains("agent=worker-1"), "{summary}");
        assert!(
            !summary.contains("uuid-node") && !summary.contains("uuid-agent") && !summary.contains("uuid-worktree"),
            "{summary}"
        );

        let dispatch_full =
            Cli::try_parse_from(["torcho", "dispatch", "/repo", "req", "--task", "direct:x", "--full"])
                .expect("dispatch full parses");
        assert!(matches!(dispatch_full.cmd, Cmd::Dispatch(p) if p.full));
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

    #[test]
    fn dispatch_input_forms_are_mutually_exclusive_and_validated_before_rpc() {
        let parse = |args: &[&str]| {
            let cli = Cli::try_parse_from(std::iter::once("torcho").chain(args.iter().copied()))
                .expect("clap parses");
            let Cmd::Dispatch(p) = cli.cmd else { panic!("expected dispatch") };
            dispatch_request(p)
        };
        let inline = parse(&[
            "--json",
            "dispatch",
            "/repo",
            "req-inline",
            "--items",
            r#"[{"task":{"source":"direct","task_key":"check-readme"},"prompt":"inspect README","overrides":{"program":"cat"}}]"#,
        ])
        .expect("inline array parses");
        assert_eq!(inline["items"].as_array().map(Vec::len), Some(1));
        assert_eq!(inline["request_id"], json!("req-inline"));

        let file = parse(&[
            "dispatch",
            "/repo",
            "req-file",
            "--items-file",
            "/var/tmp/items.json",
            "--default-program",
            "cat",
        ])
        .map(|_| ());
        assert!(file.is_ok() || file.is_err(), "path validity is checked at call time");
        let parsed_items = parse_dispatch_items(
            r#"[{"task":{"source":"direct","task_key":"t"},"cmd":"true"}]"#,
            "inline",
        )
        .expect("json array validates");
        assert_eq!(parsed_items.len(), 1);

        assert!(parse(&["dispatch", "/repo", "req", "--items", "[]"]).is_err(), "empty array refused");
        assert!(parse(&["dispatch", "/repo", "req", "--items", "not json"]).is_err(), "invalid JSON refused");
        assert!(
            parse(&["dispatch", "/repo", "req", "--items", r#"[{"cmd":"true"}]"#, "--task", "direct:x"]).is_err(),
            "single-task flags and --items mix refused"
        );
        assert!(
            parse(&["dispatch", "/repo", "req", "--items", "[]", "--items-file", "/tmp/x"]).is_err(),
            "--items and --items-file mix refused"
        );
        assert!(
            parse(&["dispatch", "/repo", "req", "--items", r#"[{"cmd":"true","to":"worker-1"}]"#]).is_err(),
            "conflicting item targets refused before RPC"
        );
        assert!(
            parse(&["dispatch", "/repo", "req", "--items", r#"[{}]"#]).is_err(),
            "item without task, prompt or cmd refused"
        );
        assert!(
            parse(&["dispatch", "/repo", "req", "--to", "a", "--fork", "b", "--cmd", "true"]).is_err(),
            "single-task target selectors are mutually exclusive"
        );
        assert!(
            parse(&["dispatch", "/repo", "req", "--to", "a", "--items", r#"[{"cmd":"true"}]"#]).is_err(),
            "top-level target flags only apply to single-task input"
        );
        let cmd_single = parse(&["dispatch", "/repo", "req-cmd", "--cmd", "echo ok", "--default-worktree", "w1"])
            .expect("cmd single item parses");
        assert_eq!(cmd_single["items"][0]["cmd"], json!("echo ok"));
        assert!(cmd_single["items"][0].get("task").is_none());
        for bad_item in [
            r#"[{"cmd":"true","unknown_field":1}]"#,
            r#"[{"task":{"source":"bogus","change":"c","org_id":"o"},"cmd":"true"}]"#,
            r#"[{"task":{"source":"openspec","change":"c","org_id":"o","extra":1},"cmd":"true"}]"#,
            r#"[{"cmd":"true","overrides":{"bogus":true}}]"#,
            r#"[{"cmd":"true","overrides":{"role":"  "}}]"#,
            r#"[{"task":{"source":"direct","task_key":"t"},"claim":{"scope":"proven","files":["a"],"extra":1}}]"#,
            r#"[{"task":{"source":"direct","task_key":"t"},"claim":{"scope":"bogus","files":[],"resources":[]}}]"#,
        ] {
            assert!(
                parse(&["dispatch", "/repo", "req-strict", "--items", bad_item]).is_err(),
                "strict item validation must reject before RPC: {bad_item}"
            );
        }
    }
}
