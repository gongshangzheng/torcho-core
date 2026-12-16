use super::cli_seconds;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct WorkspaceCreateParams {
    /// The repository checkout to register and branch worktrees from.
    pub checkout: String,
    /// The workspace name under the root.
    pub name: String,
    /// The new or existing branch the worktree carries.
    pub branch: String,
    /// The base ref a new branch starts from.
    pub base: String,
    /// The worktrees root; omitted uses the daemon's default root.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct WorkspaceView {
    pub workspace_id: String,
    pub generation: u64,
    pub repo_id: String,
    pub path: String,
    pub branch: String,
    pub created_ms: u64,
    pub common_dir: String,
    pub name: String,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct RepoView {
    pub repo_id: String,
    pub name: String,
    pub common_dir: String,
    pub registered_ms: u64,
}

#[derive(Serialize, JsonSchema)]
pub struct WorkspaceCreateResult {
    #[serde(flatten)]
    pub record: WorkspaceView,
    pub reused: bool,
}

#[derive(Serialize, JsonSchema)]
pub struct WorkspaceListResult {
    pub workspaces: Vec<WorkspaceView>,
    pub repos: Vec<RepoView>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct WorkspacePreflightParams {
    pub workspace_id: String,
    pub target: String,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, JsonSchema)]
pub struct PreflightItemView {
    pub name: String,
    pub kind: String,
    pub hint: String,
    pub blocked: bool,
    pub fact: String,
}

#[derive(Serialize, JsonSchema)]
pub struct PreflightResult {
    pub workspace_id: String,
    pub items: Vec<PreflightItemView>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct WorkspaceMergeParams {
    pub workspace_id: String,
    /// The main checkout to merge into.
    pub main_checkout: String,
    /// Expected target branch in the main checkout; omitted accepts the
    /// checked-out branch after recording it in the result.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_branch: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, JsonSchema)]
pub struct MergeResult {
    pub workspace_id: String,
    pub head_before: String,
    pub head_after: String,
    pub fast_forward: bool,
    pub generation: u64,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct WorkspaceRemoveParams {
    pub workspace_id: String,
    pub target: String,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct LeaseView {
    pub lease_id: String,
    pub generation: u64,
    pub capability_digest: String,
    pub workspace_id: String,
    pub path: String,
    pub terminal: String,
    pub pid: u32,
    pub started_ms: u64,
    pub mode: String,
    pub created_ms: u64,
    pub expires_ms: u64,
    pub verification: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<String>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct LeaseAcquireParams {
    pub workspace_id: String,
    pub terminal: String,
    /// `write` or `read`.
    pub mode: String,
    /// Pre-minted capability digest (delegate only); omitted mints here.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability_digest: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct LeaseListParams {
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
}

#[derive(Serialize, JsonSchema)]
pub struct LeaseListResult {
    pub leases: Vec<LeaseView>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct LeaseHeartbeatParams {
    pub lease_id: String,
    pub generation: u64,
    /// The capability token (hex) from the spawn environment.
    pub capability_token: String,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct LeaseReleaseParams {
    pub lease_id: String,
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    /// The capability token (hex) for an owner release.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capability_token: Option<String>,
    /// Required for a discretionary release by a non-owner.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[arg(long)]
    #[serde(default)]
    pub discretionary: bool,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, JsonSchema)]
pub struct LeaseReleaseResult {
    pub released: String,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct LeaseClearBarrierParams {
    /// Non-empty reason, recorded in the audit.
    pub reason: String,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, JsonSchema)]
pub struct ClearBarrierResult {
    pub cleared: bool,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct HandoverView {
    pub reason: String,
    pub recorded_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub branch: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_exit: Option<serde_json::Value>,
    pub report_status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report_location: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_status: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_by_run_id: Option<String>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct RunView {
    pub run_id: String,
    pub attempt: u32,
    pub state: String,
    pub role: String,
    pub work_role: String,
    #[serde(default)]
    pub acceptance: Vec<String>,
    pub panel: String,
    pub survival: String,
    pub reclaim_policy: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    pub change: String,
    pub leaf: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<crate::orchestration::run::ClaimSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub park_reason: Option<serde_json::Value>,
    pub report_status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report_location: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub outcome: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_terminal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_exited_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handover: Option<HandoverView>,
    /// Ended turns of a long-lived run, oldest first: the round number, the
    /// status word that ended it, the captured final lines, and when the
    /// round note reached the parent terminal (absent while undelivered).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rounds: Vec<RoundView>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct RoundView {
    pub round: u64,
    pub state: String,
    pub ended_ms: u64,
    pub final_text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered_ms: Option<u64>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
#[command(allow_missing_positional = true)]
pub struct DelegateParams {
    /// The repository checkout holding the change or the direct task.
    pub checkout: String,
    /// The change name in the checkout (OpenSpec mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<String>,
    /// The leaf to delegate (OpenSpec mode): a full leaf id, its position, or a unique id prefix of at least 4 characters.
    #[arg(value_terminator = "--")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leaf_id: Option<String>,
    /// Delegate a direct task without an OpenSpec change.
    #[arg(long)]
    #[serde(default)]
    pub direct: bool,
    /// The direct task identifier.
    #[arg(long = "task-id")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Optional display title for a direct run.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Repository-relative write patterns for a direct run (repeatable).
    #[arg(long = "files", value_name = "PATTERN")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<String>>,
    /// Claim the whole repository for a direct run.
    #[arg(long)]
    #[serde(default)]
    pub whole_repo: bool,
    /// Exclusive resource tokens for a direct run (repeatable).
    #[arg(long = "resource", value_name = "TOKEN")]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resources: Vec<String>,
    /// The admitted work role: architect, planner, executor, reviewer, explorer, tester, writer,
    /// researcher, coordinator, or worker; omitted uses the graph role or worker.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// Program and arguments for the run terminal.
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    pub program: Vec<String>,
    /// `none` (default), `observe`, or `lead`.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub panel: Option<String>,
    /// `ephemeral_parent` (one-shot role default) or `independent` (planner, architect, coordinator default).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub survival: Option<String>,
    /// `when_done` (one-shot role default) or `never` (planner, architect, coordinator default).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reclaim_policy: Option<String>,
    /// Shell commands run in the workspace after the run settles.
    #[arg(long)]
    #[serde(default)]
    pub accept: Vec<String>,
    /// Existing workspace id to continue on (successor handover).
    #[arg(long = "workspace")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
}

#[derive(Serialize, JsonSchema)]
pub struct DelegateResult {
    pub run: RunView,
    pub terminal: String,
    pub workspace_id: String,
    pub lease_id: String,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunListParams {
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Filter to runs awaiting successor handover.
    #[arg(long)]
    #[serde(default)]
    pub handover: bool,
}

#[derive(Serialize, JsonSchema)]
pub struct RunListResult {
    pub runs: Vec<RunView>,
    #[serde(default)]
    pub pending_handover: Vec<RunView>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunGetParams {
    pub run_id: String,
    #[arg(long, default_value_t = 1)]
    #[serde(default = "one_attempt")]
    pub attempt: u32,
}

fn one_attempt() -> u32 {
    1
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunWaitParams {
    pub run_id: String,
    #[arg(long, default_value_t = 1)]
    #[serde(default = "one_attempt")]
    pub attempt: u32,
    /// Seconds before the wait checks in; omitted uses the configured
    /// wait timeout.
    #[arg(long, value_parser = cli_seconds)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<f64>,
}

#[derive(Serialize, JsonSchema)]
pub struct RunWaitResult {
    pub run: RunView,
    pub ended: bool,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunIdParams {
    pub run_id: String,
    #[arg(long, default_value_t = 1)]
    #[serde(default = "one_attempt")]
    pub attempt: u32,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunDecideParams {
    pub run_id: String,
    #[arg(long, default_value_t = 1)]
    #[serde(default = "one_attempt")]
    pub attempt: u32,
    /// `accept`, `retry`, or `abort`.
    pub decision: String,
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub basis: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunReportParams {
    pub run_id: String,
    #[arg(long)]
    pub capability_token: Option<String>,
    #[arg(long)]
    pub generation: Option<u64>,
    #[arg(long, default_value_t = 1)]
    #[serde(default = "one_attempt")]
    pub attempt: u32,
    /// `preserved` or `absent-confirmed`.
    pub status: String,
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub basis: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunRecoverParams {
    /// Apply the classification actions; omitted is a dry-run plan.
    #[arg(long)]
    #[serde(default)]
    pub apply: bool,
    /// Restrict to one machine's runs.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, JsonSchema)]
pub struct RecoverVerdictView {
    pub run_id: String,
    pub attempt: u32,
    pub class: String,
    pub detail: String,
    pub action: String,
    pub changed: bool,
}

#[derive(Serialize, JsonSchema)]
pub struct RecoverResult {
    pub verdicts: Vec<RecoverVerdictView>,
    pub changed: bool,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct GraphListParams {
    pub change: String,
    /// The repository checkout holding the change.
    pub checkout: String,
}
