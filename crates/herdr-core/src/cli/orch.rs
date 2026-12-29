//! `torcho`: the orchestration CLI. One command is one API call through the
//! same client `hc` uses; the tree lives here and only the torcho binary
//! mounts it, so `hc` gains no command. Refusals print the typed kind and
//! the next command, never a bare message.

use super::role::RoleArgs;
use super::{Out, call, print, to, usage_message};
use crate::api::{
    HandoffCancelParams, HandoffGetParams, HandoffLaunchParams, HandoffRequestParams, RunAcceptParams, RunIdParams,
    RunListParams, RunRecoverParams, RunSendParams, RunSettleParams, RunWaitParams, WorkspaceCreateParams,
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
    /// List runs (attention states by default; --all shows every state in compact one-line rows).
    Ls(LsArgs),
    /// Read one or more runs by id, persisted batch audit records with --batch, or the runtime graph with --graph.
    Get(RunGetArgs),
    /// Read terminal tails for one or more active runs.
    Read(ReadBatchArgs),
    /// Dispatch one task or a batch of items with idempotency, per-item targets and results.
    Dispatch(DispatchArgs),
    /// As coordinator, send text to an active local run's original terminal; with --parent, send a current run's text to its direct parent.
    Send(RunSendParams),
    /// Wait for Completed, Failed, Cancelled, or Waiting.
    ///
    /// Waits through Verifying while automatic acceptance runs. On timeout, returns
    /// the current execution with ended: false if it has not reached one of those states.
    Wait(RunWaitParams),
    /// Kill the terminal bound to a run.
    Kill(RunIdParams),
    /// Run the frozen acceptance commands for a live attempt and record the result.
    Accept(RunAcceptParams),
    /// Settle an accepted live attempt as coordinator, keeping its terminal alive.
    Settle(RunSettleParams),
    /// Reconcile the whole layer: prints a plan by default, --apply acts.
    Recover(RecoverArgs),
    /// Repository workspaces.
    Workspace {
        #[command(subcommand)]
        action: WorkspaceCmd,
    },
    /// Confined Worktree working-file read and write (routed through grants and write-domain checks).
    File {
        #[command(subcommand)]
        action: file::WorktreeFileCmd,
    },
    /// Holder, barrier, startup status, git locks, and host identity, as observed (read-only).
    Doctor(DoctorArgs),
    /// Explicit recovery barrier operations.
    Barrier {
        #[command(subcommand)]
        action: BarrierCmd,
    },
    /// Inspect grants, revoke chains, approve one-time Ask requests, or switch agent roles.
    Authority {
        #[command(subcommand)]
        action: AuthorityCmd,
    },
    /// Role catalog and the caller's own effective permissions.
    Role {
        #[command(subcommand)]
        action: RoleCmd,
    },
    /// Static decision trees: register, start a cursor on a node, answer, escalate, tick timeouts, status.
    Decision {
        #[command(subcommand)]
        action: super::core_sm::DecisionCmd,
    },
    /// Node attention: pause, requirements-changed, scope confirmation, and resume with typed owners.
    Node {
        #[command(subcommand)]
        action: super::core_sm::NodeCmd,
    },
    /// Mode-bound Groups: create, claim_board affinity claim, owner-only wake, message send, and board reads.
    Group {
        #[command(subcommand)]
        action: super::core_sm::GroupCmd,
    },
    /// Read-only conversation search and locator reads over group Boards and verified Codex sessions.
    Conversation {
        #[command(subcommand)]
        action: ConversationCmd,
    },
    /// List direct child agents of the verified caller (distinct from Run-level ls).
    Agent {
        #[command(subcommand)]
        action: super::agent::AgentCmd,
    },
    /// Agent handoff: request exclusive takeover, inspect, launch the successor, or cancel.
    Handoff {
        #[command(subcommand)]
        action: HandoffCmd,
    },
    /// Inspect optional components, check logical policy digests, or sync peers.
    Config(super::config::ConfigArgs),
    /// Read, register, tick, or emit an automation-v1 definition.
    Automation {
        #[command(subcommand)]
        action: automation::AutomationCmd,
    },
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
    /// Import an explicit offline agy conversation into a fresh pi session.
    Conversation(HandoffConversationArgs),
    /// Read one persisted handoff transaction.
    Get(HandoffGetParams),
    /// List persisted handoff transactions.
    Ls,
    /// Admit the target and launch the successor on its reserved terminal.
    Launch(HandoffLaunchParams),
    /// Cancel a requested handoff before release.
    Cancel(HandoffCancelParams),
}

#[derive(Subcommand)]
enum ConversationCmd {
    /// Search one explicit group or Codex subagent conversation target.
    Search(crate::api::ConversationSearchParams),
    /// Read one stable locator with optional bounded adjacent context.
    Show(crate::api::ConversationShowParams),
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
        "portable" => "portable",
        other => {
            return Err(RpcError::invalid_params(format!(
                "unknown --mode {other:?}; expected full_session, compact or portable"
            )));
        }
    };
    let source_session = match args.source_session {
        Some(raw_session) => {
            let session: crate::orchestration::role_adapters::SessionRef = serde_json::from_str(&raw_session)
                .map_err(|err| RpcError::invalid_params(format!("invalid --source-session JSON: {err}")))?;
            session.validate()?;
            Some(session)
        }
        None if mode == "portable" => None,
        None => {
            return Err(RpcError::invalid_params("--source-session JSON is required for a handoff request"));
        }
    };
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
        source_agent_uuid: Some(args.source_agent_uuid),
        target_agent_uuid: Some(args.target_agent_uuid),
        node_uuid: Some(args.node_uuid),
        worktree_uuid: Some(args.worktree_uuid),
        expected_revision: Some(args.expected_revision),
        summary: args.summary,
        next_steps: args.next_steps,
        reason: args.reason,
        source_grant_id: Some(args.source_grant_id),
        target_grant_id: Some(args.target_grant_id),
        source_kind: (mode == "portable")
            .then_some(crate::orchestration::handoff_portable::PortableSourceKind::Managed),
        target_cwd: None,
        group_uuid: args.group_uuid,
        references: Vec::new(),
        target_spec,
        target_init,
        mode: Some(mode.to_string()),
        source_session,
        coordinator_token: None,
    })
}

#[derive(clap::Args)]
struct HandoffConversationArgs {
    handoff_id: String,
    #[arg(long = "source-conversation")]
    source_conversation: String,
    #[arg(long = "target-cwd")]
    target_cwd: String,
    #[arg(long = "target-role", default_value = "worker")]
    target_role: String,
    #[arg(long = "target-name")]
    target_name: Option<String>,
    #[arg(long = "target-state", default_value = "ready")]
    target_state: String,
    #[arg(long = "target-window", default_value = "visible")]
    target_window: String,
    #[arg(long, default_value = "")]
    summary: String,
    #[arg(long = "next-steps")]
    next_steps: String,
    #[arg(long)]
    reason: String,
    #[arg(long = "target-model")]
    target_model: Option<String>,
    #[arg(long = "target-provider")]
    target_provider: Option<String>,
    #[arg(long = "target-account-home")]
    target_account_home: Option<String>,
    #[arg(long = "target-arg", value_name = "ARG")]
    target_args: Vec<String>,
}

fn handoff_conversation_params(args: HandoffConversationArgs) -> Result<HandoffRequestParams, RpcError> {
    use crate::orchestration::core_sm::{AgentState, AgentWindowMode};
    use crate::orchestration::core_store::{HandoffTargetInit, HandoffTargetSpec};
    use crate::orchestration::handoff_portable::PortableSourceKind;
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
    let source_session = crate::orchestration::role_adapters::SessionRef {
        agent: "agy".into(),
        native_session_id: args.source_conversation,
        provider: String::new(),
        model: String::new(),
        account_home: String::new(),
    };
    source_session.validate()?;
    let target_spec = HandoffTargetSpec {
        agent: "pi".into(),
        model: args.target_model,
        provider: args.target_provider,
        account_home: args.target_account_home,
        args: args.target_args,
    };
    let target_init = HandoffTargetInit {
        role_token: args.target_role,
        display_name: args.target_name,
        parent_agent_uuid: None,
        state,
        window_mode,
    };
    Ok(HandoffRequestParams {
        handoff_id: args.handoff_id,
        source_agent_uuid: None,
        target_agent_uuid: None,
        node_uuid: None,
        worktree_uuid: None,
        expected_revision: None,
        summary: args.summary,
        next_steps: args.next_steps,
        reason: args.reason,
        source_grant_id: None,
        target_grant_id: None,
        source_kind: Some(PortableSourceKind::OfflineConversation),
        target_cwd: Some(args.target_cwd),
        group_uuid: None,
        references: Vec::new(),
        target_spec: Some(target_spec),
        target_init: Some(target_init),
        mode: Some("portable".into()),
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
    /// Issue initial effective authority grants for active legacy runs that lack one.
    MigrateLegacy(AuthorityMigrateLegacyArgs),
}

#[derive(clap::Args)]
struct AuthorityMigrateLegacyArgs {
    /// Migrate only this agent UUID; omitted scans all active runs.
    #[arg(long)]
    pub agent: Option<String>,
}

#[derive(clap::Args)]
struct AuthorityListArgs {
    /// Principal selector as `human:<id>` or `agent:<uuid>`.
    #[arg(long)]
    pub principal: Option<String>,
    /// Print the complete grant list and snapshot instead of anomalies and a summary.
    #[arg(long)]
    pub full: bool,
}

#[derive(clap::Args)]
struct AuthorityRevokeArgs {
    pub grant_id: String,
    /// In-flight effect ids to keep observable as unknown pending reconciliation.
    #[arg(long = "active-effect")]
    pub active_effects: Vec<String>,
    /// Print the complete revocation report instead of the one-line summary.
    #[arg(long)]
    pub full: bool,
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
    /// Print the complete approval result instead of the one-line summary.
    #[arg(long)]
    pub full: bool,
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
    /// Print the complete role-switch result instead of the one-line summary.
    #[arg(long)]
    pub full: bool,
}

#[derive(clap::Args)]
struct AuthoritySnapshotArgs {
    /// Principal selector as `human:<id>` or `agent:<uuid>`.
    pub principal: String,
    /// Print the complete snapshot instead of anomalies and a summary.
    #[arg(long)]
    pub full: bool,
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
struct RecoverArgs {
    #[command(flatten)]
    params: RunRecoverParams,
    /// Print the full recovery verdicts instead of the one-line summary.
    #[arg(long)]
    full: bool,
}

#[derive(clap::Args)]
struct DoctorArgs {
    /// Print the complete doctor record instead of anomalies and a summary.
    #[arg(long)]
    pub full: bool,
}

#[derive(Subcommand)]
enum BarrierCmd {
    /// Clear the recovery barrier with an audited reason (coordinator outside any run).
    Clear(BarrierClearArgs),
}

#[derive(clap::Args)]
struct BarrierClearArgs {
    /// Non-empty operator reason recorded in the recovery audit log.
    #[arg(long)]
    pub reason: String,
    /// Optional target machine name or core id; must match the core owning the barrier.
    #[arg(long)]
    pub machine: Option<String>,
}

#[derive(clap::Args)]
struct LsArgs {
    /// Run on another connected machine via `machine.exec` (see `hc machine ls`).
    #[arg(long = "on", value_name = "MACHINE")]
    on: Option<String>,
    #[command(flatten)]
    params: RunListParams,
    /// Include every state, including pending, ready, completed, and cancelled history.
    #[arg(long)]
    all: bool,
}

#[derive(clap::Args)]
struct RunGetArgs {
    /// Run on another connected machine via `machine.exec` (see `hc machine ls`).
    #[arg(long = "on", value_name = "MACHINE")]
    on: Option<String>,
    /// Run ids to read, in output order; mutually exclusive with --batch.
    #[arg(value_name = "ID")]
    ids: Vec<String>,
    /// Read one or more persisted batch audit records by request id instead of run ids (repeatable).
    #[arg(long = "batch", value_name = "BATCH_ID", action = clap::ArgAction::Append)]
    batch: Vec<String>,
    /// Store identity scoping the --batch record; omitted uses "default".
    #[arg(long = "store-id")]
    store_id: Option<String>,
    /// Expand each run with its full recorded view.
    #[arg(long)]
    full: bool,
    /// Read the persisted read-only runtime Node causal graph (node.graph).
    #[arg(long)]
    graph: bool,
}

#[derive(clap::Args)]
struct ReadBatchArgs {
    /// Run on another connected machine via `machine.exec` (see `hc machine ls`).
    #[arg(long = "on", value_name = "MACHINE")]
    on: Option<String>,
    /// Run ids whose bound terminal tails are read, in output order.
    #[arg(required = true, value_name = "ID")]
    ids: Vec<String>,
    /// Maximum bytes read from the tail of each terminal.
    #[arg(long, default_value_t = 16 * 1024)]
    tail: usize,
    /// Maximum rendered lines per run, or `all` (default 40).
    #[arg(long, value_name = "N|all")]
    lines: Option<String>,
    /// Maximum rendered characters per line; 0 disables clipping (default 200).
    #[arg(long = "max-width", value_name = "N")]
    max_width: Option<usize>,
}

#[derive(clap::Args)]
struct WorkspacePreflightBatchArgs {
    /// Worktree UUIDs to snapshot, in output order.
    #[arg(required = true, value_name = "WORKTREE_UUID")]
    worktree_uuids: Vec<String>,
}

#[derive(clap::Args)]
struct DispatchArgs {
    /// Run on another connected machine via `machine.exec` (see `hc machine ls`).
    #[arg(long = "on", value_name = "MACHINE")]
    on: Option<String>,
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
    /// New-agent harness: codex or pi (example: --harness codex --model gpt-5.5 --effort high). Single-task only: conflicts with --cmd, --to, --fork, --default-program and trailing program; batch items set overrides.program. Codex effort uses -c model_reasoning_effort, Pi uses --thinking.
    #[arg(long = "harness", value_name = "NAME")]
    harness: Option<String>,
    /// Non-blank model id passed through to the harness --model (requires --harness; no model catalog check).
    #[arg(long = "model", value_name = "ID")]
    model: Option<String>,
    /// Effort level native to --harness: codex none|minimal|low|medium|high|xhigh|max|ultra|persistent, pi off|minimal|low|medium|high|xhigh|max.
    #[arg(long = "effort", value_name = "LEVEL")]
    effort: Option<String>,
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
    /// Require fresh context for independent acceptance; incompatible with --to.
    #[arg(long)]
    independent_acceptance: bool,
    /// Single-task target: fork a new agent and worktree from the source handle.
    #[arg(long = "fork", value_name = "HANDLE")]
    fork: Option<String>,
    /// Single-task target: run one deterministic shell command without an agent.
    #[arg(long = "cmd", value_name = "SHELL")]
    cmd: Option<String>,
    /// Single-task command working directory (relative to a bound worktree, or absolute without one).
    #[arg(long = "cwd", value_name = "DIR")]
    cwd: Option<String>,
    /// Single-task command environment override, KEY=VALUE (repeatable).
    #[arg(long = "env", value_name = "KEY=VALUE")]
    env: Vec<String>,
    /// Single-task direct identifier (direct:<task_key> item identity).
    #[arg(long = "task-id", value_name = "TASK_KEY")]
    task_id: Option<String>,
    /// Single-task direct item without a task-file selector.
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
    /// Inline JSON object declaring a frozen dispatch scope.
    #[arg(long = "scope", value_name = "JSON")]
    scope: Option<String>,
    /// JSON file holding a frozen dispatch scope object, or - to read stdin.
    #[arg(long = "scope-file", value_name = "PATH")]
    scope_file: Option<String>,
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
    // Arguments after `--` belong to the program, so a program's own `--json` never selects torcho output.
    let asked =
        args.iter().map(|arg| arg.to_str()).take_while(|arg| *arg != Some("--")).any(|arg| arg == Some("--json"));
    let cli = match Cli::try_parse_from(std::env::args_os().take(1).chain(args.iter().cloned())) {
        Ok(cli) => cli,
        // Help and version still print to stdout and exit 0; a parse error under --json
        // reports in the envelope every other refusal uses and keeps its exit code.
        Err(e) if !e.use_stderr() || !asked => e.exit(),
        Err(e) => return fail(&RpcError::new("usage", usage_message(&e), "see `torcho --help`"), true),
    };
    let output_json = cli.json || piped;
    let error_json = cli.json;
    match run(cli.cmd, &args, output_json, error_json) {
        Ok((Some(out), code)) => {
            print(&out, output_json);
            code
        }
        Ok((None, code)) => code,
        Err(err) => fail(&err, error_json),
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
        let token = if in_run { None } else { coordinator_token(paths) };
        map.insert("coordinator_token".into(), json!(token));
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

fn run(cmd: Cmd, raw_args: &[std::ffi::OsString], json: bool, error_json: bool) -> Result<(Option<Out>, i32), RpcError> {
    let cmd = match cmd {
        Cmd::Authority { action: AuthorityCmd::Roles(args) } => return super::role::run(args, json),
        Cmd::Role { action } => return run_role(action),
        Cmd::Config(args) => return super::config::run(args, json),
        other => other,
    };
    let paths = Paths::from_env()?;
    let remote_machine = match &cmd {
        Cmd::Ls(args) => args.on.as_deref(),
        Cmd::Get(args) => args.on.as_deref(),
        Cmd::Read(args) => args.on.as_deref(),
        Cmd::Dispatch(args) => args.on.as_deref(),
        _ => None,
    };
    if let Some(machine) = remote_machine {
        let result = run_remote_on_machine(&paths, machine, raw_args)?;
        return Ok((None, emit_exec_result(&result)));
    }
    let out = match cmd {
        Cmd::Role { .. } => unreachable!("role returns before resolving paths"),
        Cmd::Ls(args) => {
            if args.all && (args.params.state.is_some() || args.params.run_id.is_some() || args.params.handover) {
                return Err(RpcError::invalid_params("--all cannot be combined with --state, --run-id, or --handover"));
            }
            let full = args.params.full;
            let explicit = args.params.state.is_some() || args.params.run_id.is_some() || args.params.handover;
            let result = call(&paths, "run.list", with_caller(&paths, to(&args.params)))?;
            if full {
                Out { human: pretty_json(&result), json: result }
            } else if let Some(target) = result.get("reuse_target") {
                let mut human = format!(
                    "Reuse candidates for {}/{}:",
                    target["change"].as_str().unwrap_or_default(),
                    target["leaf_id"].as_str().unwrap_or_default()
                );
                let candidates = result["reuse_candidates"].as_array().map(Vec::as_slice).unwrap_or_default();
                for candidate in candidates {
                    human.push_str(&format!(
                        "\n{} · {} · {} matched",
                        candidate["agent_handle"].as_str().unwrap_or_default(),
                        candidate["source"].as_str().unwrap_or_default(),
                        candidate["score"]
                    ));
                    if let Some(status @ ("missing" | "unsupported" | "error")) = candidate["read_status"].as_str() {
                        human.push_str(&format!(" · Read {status}"));
                    }
                    if let Some(paths) = candidate["representative_paths"].as_array().filter(|paths| !paths.is_empty())
                    {
                        human.push_str(&format!(
                            " · {}",
                            paths.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", ")
                        ));
                    }
                    if let Some(count) = candidate["git"]["changed_files"].as_u64() {
                        human.push_str(&format!(" · {count} files differ from merge base"));
                    }
                }
                if target["independent_acceptance"].as_bool() == Some(true) {
                    human.push_str(" must open new (independent acceptance or blind review)");
                } else if candidates.is_empty() {
                    human.push_str(" none eligible");
                } else {
                    human.push_str("\nConfirm a candidate before dispatching with --to <handle>.");
                }
                Out { human, json: json!({"reuse_target": target, "reuse_candidates": candidates}) }
            } else {
                let (selected, hidden) = select_ls_runs(&result, !args.all && !explicit);
                let handles = node_handles(&paths);
                let mut value = compact_ls_json(&selected, hidden, &handles);
                if args.params.handover {
                    value["pending_handover"] = result["pending_handover"].clone();
                }
                Out { human: describe_ls(&selected, hidden, &handles), json: value }
            }
        }
        Cmd::Get(p) => {
            let full = p.full;
            let (method, params, single) = get_request(p)?;
            let params = if method == "node.graph" { with_caller(&paths, add_auth_keys(params)) } else { params };
            let r = call(&paths, method, params)?;
            let payload = if method == "node.graph" { r } else { cli_items_payload(&r, single) };
            let mut out = json_out(payload.clone());
            if method == "run.get_batch"
                && full
                && let Some(summary) = project_run_acceptance_lines(&payload)
            {
                out.human = format!("{summary}\n\n{}", out.human);
            }
            out
        }
        Cmd::Read(p) => {
            let single = p.ids.len() == 1;
            let max_lines = parse_lines_limit(p.lines.as_deref())?;
            let max_width = p.max_width.unwrap_or(super::output::READ_DEFAULT_WIDTH);
            let requests: Vec<Value> = p.ids.into_iter().map(|id| json!({"id": id, "max_bytes": p.tail})).collect();
            let r = call(&paths, "run.read_batch", with_caller(&paths, add_auth_keys(json!({"requests": requests}))))?;
            let mut payload = cli_items_payload(&r, single);
            apply_read_bounds(&mut payload, max_lines, max_width);
            Out { human: describe_read_batch(&payload, single), json: payload }
        }
        Cmd::Dispatch(p) => {
            let full = p.full;
            let params = match dispatch_request(p) {
                Ok(params) => params,
                Err(error) => {
                    report_dispatch_refusal(&error, None, error_json);
                    let code = if error.kind == "unknown_harness" { error.exit_code() } else { 12 };
                    return Ok((None, code));
                }
            };
            let request_id = params["request_id"].as_str().map(str::to_string);
            let result = match call(&paths, "batch.dispatch", with_caller(&paths, add_auth_keys(params))) {
                Ok(result) => result,
                Err(error) => {
                    report_dispatch_refusal(&error, request_id.as_deref(), error_json);
                    let code = if error.kind == "unknown_harness" { error.exit_code() } else { 12 };
                    return Ok((None, code));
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
        Cmd::Accept(p) => one(&paths, "run.accept", to(&p))?,
        Cmd::Settle(p) => one(&paths, "run.settle", to(&p))?,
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
        Cmd::Handoff { action } => match action {
            HandoffCmd::Request(args) => one(&paths, "handoff.request", to(&handoff_request_params(args)?))?,
            HandoffCmd::Conversation(args) => one(&paths, "handoff.request", to(&handoff_conversation_params(args)?))?,
            HandoffCmd::Get(p) => one(&paths, "handoff.get", to(&p))?,
            HandoffCmd::Ls => one(&paths, "handoff.list", json!({}))?,
            HandoffCmd::Launch(p) => one(&paths, "handoff.launch", to(&p))?,
            HandoffCmd::Cancel(p) => one(&paths, "handoff.cancel", to(&p))?,
        },
        Cmd::Decision { action } => super::core_sm::run_decision(&paths, action)?,
        Cmd::Node { action } => super::core_sm::run_node(&paths, action)?,
        Cmd::Group { action } => super::core_sm::run_group(&paths, action)?,
        Cmd::Conversation { action } => match action {
            ConversationCmd::Search(p) => conversation::search(&paths, p)?,
            ConversationCmd::Show(p) => conversation::show(&paths, p)?,
        },
        Cmd::File { action } => return Ok((file::run_file(&paths, action)?, 0)),
        Cmd::Agent { action } => super::agent::run(&paths, action)?,
        Cmd::Doctor(args) => doctor(&paths, args)?,
        Cmd::Barrier { action } => match action {
            BarrierCmd::Clear(args) => {
                if in_run_context() {
                    return Err(RpcError::new(
                        "role_denied",
                        "clearing the recovery barrier requires coordinator credentials outside a run terminal",
                        "run `torcho barrier clear --reason <reason>` from the operator shell",
                    ));
                }
                let Some(token) = coordinator_token(&paths) else {
                    return Err(RpcError::new(
                        "role_denied",
                        "clearing the recovery barrier requires valid coordinator.token credentials",
                        "configure TORCHO_COORDINATOR_TOKEN or coordinator.token before retrying",
                    ));
                };
                let result = call(
                    &paths,
                    "barrier.clear",
                    json!({
                        "reason": args.reason,
                        "machine": args.machine,
                        "coordinator_token": token,
                    }),
                )?;
                Out {
                    human: format!(
                        "cleared recovery barrier at {} (operation {})",
                        result["barrier_path"].as_str().unwrap_or("?"),
                        result["operation_id"].as_str().unwrap_or("?")
                    ),
                    json: result,
                }
            }
        },
        Cmd::Automation { action } => automation::run(&paths, action)?,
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

pub(super) fn get_request(p: RunGetArgs) -> Result<(&'static str, Value, bool), RpcError> {
    if p.graph {
        if !p.batch.is_empty() {
            return Err(RpcError::invalid_params("torcho get --graph cannot combine with --batch"));
        }
        if p.store_id.is_some() {
            return Err(RpcError::invalid_params("torcho get --graph cannot combine with --store-id"));
        }
        if p.full {
            return Err(RpcError::invalid_params("torcho get --graph cannot combine with --full"));
        }
        if p.ids.len() > 1 {
            return Err(RpcError::invalid_params("torcho get --graph accepts at most one node id or handle"));
        }
        let mut params = json!({});
        if let Some(node_id) = p.ids.into_iter().next() {
            params["node_id"] = json!(node_id);
        }
        Ok(("node.graph", params, true))
    } else if !p.batch.is_empty() {
        if !p.ids.is_empty() {
            return Err(RpcError::invalid_params("torcho get --batch cannot combine with run ids"));
        }
        if p.full {
            return Err(RpcError::invalid_params("torcho get --batch cannot combine with --full"));
        }
        if p.batch.iter().any(|id| id.trim().is_empty()) {
            return Err(RpcError::invalid_params("torcho get --batch requires non-empty batch request ids"));
        }
        let single = p.batch.len() == 1;
        Ok(("batch.get", json!({"ids": p.batch, "store_id": p.store_id}), single))
    } else {
        if p.store_id.is_some() {
            return Err(RpcError::invalid_params("torcho get --store-id requires --batch"));
        }
        if p.ids.is_empty() {
            return Err(RpcError::invalid_params("torcho get requires run ids, --batch <batch_id>, or --graph"));
        }
        let single = p.ids.len() == 1;
        Ok(("run.get_batch", json!({"ids": p.ids, "full": p.full}), single))
    }
}

pub(super) fn cli_items_payload(result: &Value, single: bool) -> Value {
    let items = result.get("items").and_then(Value::as_array);
    if single {
        items.and_then(|items| items.first()).cloned().unwrap_or_else(|| result.clone())
    } else {
        Value::Array(items.cloned().unwrap_or_default())
    }
}

pub(super) fn project_run_acceptance_lines(payload: &Value) -> Option<String> {
    let entries: Vec<&Value> = match payload.as_array() {
        Some(items) => items.iter().collect(),
        None => vec![payload],
    };
    let mut blocks = Vec::new();
    for entry in entries {
        let Some(full) = entry.get("full").filter(|value| value.is_object()) else { continue };
        let run_id = full["run_uuid"].as_str().or_else(|| full["run_id"].as_str()).unwrap_or("-");
        let state = full["state"].as_str().unwrap_or("unknown");
        let change = full["change"].as_str().filter(|value| !value.trim().is_empty());
        let leaf = full["leaf"].as_str().filter(|value| !value.trim().is_empty());
        let source = full["source"].as_str();
        let criteria: Vec<&str> = full["acceptance"]
            .as_array()
            .map(|items| items.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let mut failed_items = Vec::new();
        if let Some(code) = full["exit_code"].as_i64().filter(|code| *code != 0) {
            failed_items.push(format!("exit_code={code}"));
        }
        if let Some(reason) = full["failure_reason"].as_str().filter(|value| !value.trim().is_empty()) {
            failed_items.push(reason.to_string());
        }
        if criteria.is_empty() {
            failed_items.push("no_acceptance_commands_declared".into());
        }
        let outcome = full["outcome"]
            .as_str()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| match state {
                "completed" => "completed",
                "failed" | "cancelled" => "failed",
                _ => "pending",
            });
        let mut lines = vec![format!("acceptance: run={run_id} state={state} outcome={outcome}")];
        if source != Some("direct")
            && let (Some(change), Some(leaf)) = (change, leaf)
        {
            lines.push(format!("spec_ref: .torcho/tspec/changes/{change}/tasks.org#{leaf}"));
        }
        if !criteria.is_empty() {
            lines.push(format!("criteria_commands: {}", criteria.join(" && ")));
        }
        if !failed_items.is_empty() {
            lines.push(format!("failed_items: {}", failed_items.join(", ")));
        }
        blocks.push(lines.join("\n"));
    }
    (!blocks.is_empty()).then(|| blocks.join("\n---\n"))
}

pub(super) fn batch_exit_code(result: &Value) -> i32 {
    if result["outcome"] == "in_progress" || (result["status"] == "in_progress" && result["outcome"] != "committed") {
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
        let targets: Vec<&str> = ["to", "fork", "cmd"]
            .into_iter()
            .filter(|key| map.get(*key).is_some_and(|value| !value.is_null()))
            .collect();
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
        let label_for_item =
            parsed.task.as_ref().map(|task| task.display_key()).unwrap_or_else(|| "dispatch item".to_string());
        if let Some(task) = &parsed.task {
            task.normalize()
                .map_err(|error| RpcError::invalid_params(format!("invalid dispatch task: {}", error.message)))?;
        }
        let mut validation_overrides = parsed.overrides.clone();
        if let Some(cwd) = parsed.cwd.clone() {
            validation_overrides.cwd = Some(cwd);
        }
        for (key, value) in &parsed.env {
            validation_overrides.env.insert(key.clone(), value.clone());
        }
        validation_overrides.normalize(&label_for_item).map_err(|mut error| {
            let hint = error.hint;
            error.message = format!("invalid dispatch overrides: {}", error.message);
            error.hint = hint;
            error
        })?;
        if let Some(prompt) = parsed.prompt.as_deref()
            && prompt.trim().is_empty()
        {
            return Err(RpcError::invalid_params("dispatch item prompt must not be blank"));
        }
        if let Some(claim) = &parsed.claim {
            claim.validate().map_err(|why| RpcError::invalid_params(format!("invalid dispatch item claim: {why}")))?;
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
    if !arg.is_empty() && arg.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"_-./:@%+=,".contains(&byte)) {
        return arg.to_string();
    }
    format!("'{}'", arg.replace('\'', "'\\''"))
}

fn utf8_args(raw: &[std::ffi::OsString]) -> Result<Vec<String>, RpcError> {
    raw.iter()
        .map(|arg| {
            arg.to_str()
                .map(str::to_string)
                .ok_or_else(|| RpcError::invalid_params("--on requires UTF-8 arguments"))
        })
        .collect()
}

fn strip_on_arg(args: &[String]) -> Result<(Option<String>, Vec<String>), RpcError> {
    let mut machine = None;
    let mut forwarded = Vec::with_capacity(args.len());
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == "--" {
            forwarded.push(arg.clone());
            forwarded.extend(iter.cloned());
            break;
        }
        if arg == "--on" {
            let value = iter.next().ok_or_else(|| RpcError::invalid_params("--on requires a machine name"))?;
            if machine.replace(value.clone()).is_some() {
                return Err(RpcError::invalid_params("--on may only be passed once"));
            }
            continue;
        }
        if let Some(value) = arg.strip_prefix("--on=") {
            if machine.replace(value.to_string()).is_some() {
                return Err(RpcError::invalid_params("--on may only be passed once"));
            }
            continue;
        }
        forwarded.push(arg.clone());
    }
    Ok((machine, forwarded))
}

fn reads_stdin(args: &[String]) -> bool {
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == "--" {
            break;
        }
        if matches!(arg.as_str(), "--items-file" | "--scope-file") {
            if iter.next().is_some_and(|value| value == "-") {
                return true;
            }
            continue;
        }
        if matches!(arg.as_str(), "--items-file=-" | "--scope-file=-") {
            return true;
        }
    }
    false
}

fn remote_exec_params(machine: &str, args: &[String], input: Option<String>) -> Result<Value, RpcError> {
    if machine.trim().is_empty() {
        return Err(RpcError::invalid_params("--on requires a non-empty machine name"));
    }
    let mut argv = Vec::with_capacity(args.len() + 1);
    argv.push("torcho".to_string());
    argv.extend(args.iter().cloned());
    let mut params = json!({
        "on": machine,
        "argv": argv,
    });
    if let Some(input) = input {
        params["input"] = Value::String(input);
    }
    Ok(params)
}

fn format_exec_error(machine: &str, mut err: RpcError) -> RpcError {
    if err.kind == "spawn_failed" && err.hint.is_empty() {
        err.hint = format!("install torcho on {machine} or ensure it is on PATH");
    }
    err
}

fn exec_output_parts(result: &Value) -> (Vec<u8>, Vec<u8>, i32) {
    let stdout = crate::put::decode(result["stdout"].as_str().unwrap_or_default()).unwrap_or_default();
    let mut stderr = crate::put::decode(result["stderr"].as_str().unwrap_or_default()).unwrap_or_default();
    if result["truncated"] == true {
        stderr.extend_from_slice(b"[hc] output cut: kept the first 8 MB of stdout, 1 MB of stderr\n");
    }
    let code = match (result["timed_out"].as_bool(), result["code"].as_i64(), result["signal"].as_i64()) {
        (Some(true), _, _) => {
            let ms = result["ms"].as_u64().unwrap_or_default();
            stderr.extend_from_slice(format!("[hc] timed out after {ms} ms: ended\n").as_bytes());
            124
        }
        (_, Some(code), _) => code as i32,
        (_, _, Some(signal)) => 128 + signal as i32,
        _ => 1,
    };
    (stdout, stderr, code)
}

fn emit_exec_result(result: &Value) -> i32 {
    use std::io::Write;
    let (stdout, stderr, code) = exec_output_parts(result);
    let _ = std::io::stdout().write_all(&stdout).and_then(|_| std::io::stdout().flush());
    let _ = std::io::stderr().write_all(&stderr).and_then(|_| std::io::stderr().flush());
    code
}

fn run_remote_on_machine(paths: &Paths, machine: &str, raw_args: &[std::ffi::OsString]) -> Result<Value, RpcError> {
    if machine.trim().is_empty() {
        return Err(RpcError::invalid_params("--on requires a non-empty machine name"));
    }
    let args = utf8_args(raw_args)?;
    let (_, forwarded) = strip_on_arg(&args)?;
    let input = if reads_stdin(&forwarded) {
        Some(crate::put::encode(&super::file::piped(crate::exec::MAX_STDIN)?))
    } else {
        None
    };
    let params = remote_exec_params(machine, &forwarded, input)?;
    call(paths, "machine.exec", params).map_err(|err| format_exec_error(machine, err))
}

mod authority;
mod automation;
mod conversation;
mod dispatch;
mod doctor;
mod error;
mod file;
mod format;
mod role_cmd;
#[cfg(test)]
mod tests;

use authority::*;
use dispatch::*;
use doctor::*;
use error::{fail, report_dispatch_refusal};
use format::*;
use role_cmd::*;
