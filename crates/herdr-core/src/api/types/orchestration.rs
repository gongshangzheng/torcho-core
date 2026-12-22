use super::cli_seconds;
use crate::orchestration::occupancy::AdvisoryDiagnostic;
use crate::orchestration::types::{CheckoutMode, PreservedLink, ProvisioningReceipt};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub use crate::api::orchestration::batch_read::{
    BatchItemView, BatchView, GraphItem, GraphLeaf, PreflightGate, RunItem, RunMinimal, TerminalItem, WorktreeSnapshot,
};

fn parse_checkout_mode(raw: &str) -> Result<CheckoutMode, String> {
    match raw.trim() {
        "full" => Ok(CheckoutMode::Full),
        "sparse" => Ok(CheckoutMode::Sparse),
        other => Err(format!("invalid checkout mode {other:?}: expected \"full\" or \"sparse\"")),
    }
}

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
    /// Override tracked checkout mode (`full` or `sparse`).
    #[arg(long, value_parser = parse_checkout_mode)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout_mode: Option<CheckoutMode>,
    /// Stable run or task partition key for `per-task` writable shared outputs.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    /// Repository-relative write-domain path or glob (repeatable; used in `sparse` checkout mode).
    #[arg(long = "write-domain")]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub write_domains: Vec<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provisioning: Option<ProvisioningReceipt>,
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
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preserved: Vec<PreservedLink>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub advisory_diagnostics: Vec<AdvisoryDiagnostic>,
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
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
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
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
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
    pub superseded_by_run_id: Option<String>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct DecisionPendingView {
    pub node_uuid: String,
    pub tree_id: String,
    pub question_id: String,
    pub pending_hint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs_you_id: Option<String>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct RunView {
    pub run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_pending: Option<DecisionPendingView>,
    pub attempt: u32,
    pub state: String,
    pub role: String,
    pub work_role: String,
    #[serde(default)]
    pub acceptance: Vec<String>,
    pub survival: String,
    pub reclaim_policy: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain: Option<ChainView>,
    /// Latest commit observed from the bound worktree when read (idle subagents).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_commit: Option<LatestCommitView>,
    /// Hot directories aggregated from recent commits' changed paths when read.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hot_dirs: Vec<String>,
    /// Why the git observation could not produce hot info, when it failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hot_info_error: Option<String>,
    /// Deterministic command (cmd target) finished flag; absent for other runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended: Option<bool>,
    /// Observed exit code of a deterministic command.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    /// Observed run time of a deterministic command in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<u64>,
    /// Bounded, redacted tail of a deterministic command's terminal output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_summary: Option<String>,
    /// Why a deterministic command failed (nonzero_exit, timeout, start_failed, cancelled).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_reason: Option<String>,
}

#[derive(Serialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
pub struct LatestCommitView {
    pub short: String,
    pub subject: String,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct EvidenceView {
    pub recorded: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recorded_ms: Option<u64>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct AcceptanceOutcomeView {
    pub command: String,
    pub exit_code: i32,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct ChainStepView {
    /// Zero-based position in the ordered chain.
    pub index: usize,
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leaf: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub state: String,
    pub claim: crate::orchestration::run::ClaimSnapshot,
    pub acceptance: Vec<String>,
    pub evidence: EvidenceView,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outcomes: Vec<AcceptanceOutcomeView>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub final_text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt_sent_ms: Option<u64>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct ChainView {
    pub step_count: usize,
    pub verified_count: usize,
    /// Zero-based active step, absent once the chain is complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<usize>,
    pub complete: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_ms: Option<u64>,
    pub steps: Vec<ChainStepView>,
}

#[derive(Serialize, JsonSchema, Clone, Debug)]
pub struct ChainProgressView {
    pub completed: usize,
    pub total: usize,
    /// Zero-based active step, absent once the chain is complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_task: Option<String>,
    pub complete: bool,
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

/// One step in an ordered delegation chain (RPC `steps` array). OpenSpec
/// chain steps name a
/// leaf selector; direct chain steps name a direct task and write scope.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct ChainStepParams {
    /// OpenSpec leaf selector: full id, position, or unique id prefix.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leaf_id: Option<String>,
    /// Direct task identifier (direct chain only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Optional display title for a direct step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Repository-relative write patterns for a direct step.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub files: Option<Vec<String>>,
    /// Claim the whole repository for a direct step.
    #[serde(default)]
    pub whole_repo: bool,
    /// Exclusive resource tokens for a direct step.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resources: Vec<String>,
    /// Non-empty shell acceptance commands run for this step.
    #[serde(default)]
    pub accept: Vec<String>,
    /// Optional prompt sent for this step; omitted uses a generated task prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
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
    /// First prompt typed into the run terminal once the program is ready.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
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
    /// The admitted work role: architect, planner, executor, reviewer, explorer, verifier,
    /// writer, or researcher; omitted uses the graph role or executor. A coordinator
    /// may delegate any role; an architect may delegate any work role within its effective
    /// permission tier (prefer a planner for planned work); a planner may delegate only
    /// executor, reviewer, explorer, verifier, writer, or researcher. A lowered profile
    /// loses delegate.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// Program and arguments for the run terminal.
    #[arg(last = true, allow_hyphen_values = true)]
    pub program: Vec<String>,
    /// `auto` (default), `tab`, or `none`.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<String>,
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
    /// Existing workspace id to continue on (successor handover); coordinator callers only.
    #[arg(long = "workspace")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    /// Retarget an existing idle subagent (handle or UUID) instead of creating a new agent; requires --prompt.
    #[arg(long, value_name = "AGENT")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
    /// Fork from this source Agent (handle or UUID) instead of a cold start.
    #[arg(long, value_name = "SOURCE")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork: Option<String>,
    /// Optional fork cut point (a settled turn or item id passed to the adapter).
    #[arg(long = "fork-through", value_name = "ITEM")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_through: Option<String>,
    /// Ordered chain steps submitted by RPC or passed in the JSON file named by --chain.
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steps: Vec<ChainStepParams>,
    /// CLI-only JSON file holding the ordered chain steps array.
    #[arg(long = "chain", value_name = "PATH")]
    #[serde(skip)]
    #[schemars(skip)]
    pub chain: Option<String>,
    /// RPC-only task_set members for DispatchScope validation.
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_set: Option<Vec<crate::orchestration::dispatch_scope::MemberSpec>>,
    /// RPC-only DispatchTopology (`serial_same_agent` or `parallel_disjoint_worktrees`).
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topology: Option<crate::orchestration::dispatch_scope::DispatchTopology>,
    /// Rejected on single-task direct mode; use `task_set` for ordered members.
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dependencies: Vec<String>,
    /// Authority domain for high-risk or escalated approval (`deployment_admin`, `project_authority`, `scoped_grant`).
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authority_domain: Option<String>,
    /// Whether explicit approval has been recorded for a high-risk scope such as `whole_repo`.
    #[arg(skip)]
    #[serde(default)]
    pub explicitly_approved: bool,
    /// Legacy control field rejected at this boundary; use `--window`.
    #[arg(skip)]
    #[schemars(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub panel: Option<serde_json::Value>,
    /// Path to a strict allowlist role JSON file (fourth template source).
    #[arg(long = "role-file")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_file: Option<String>,
    /// Inline strict allowlist role JSON payload (fourth template source).
    #[arg(long = "role-json")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_json: Option<String>,
    /// Optional role identity framing prompt (never expands hard permissions).
    #[arg(long = "identity-prompt")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_prompt: Option<String>,
    /// Explicit opt-in OS process sandbox mode (`readonly` or `workspace-write-offline`).
    #[arg(long = "sandbox")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<String>,
    /// D2 opt-in: allow protected git commit writes inside the sandbox when granted.
    #[arg(long = "sandbox-git-commit")]
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sandbox_git_commit: bool,
    /// D4 opt-in: allow single-file cargo-window.lock proxy writes with system Python.
    #[arg(long = "sandbox-proxy-lock")]
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sandbox_proxy_lock: bool,
    /// Opt-in outbound network inside the sandbox (still gated by net:outbound=allow).
    #[arg(long = "sandbox-network")]
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sandbox_network: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
    /// Print the full RPC result including canonical UUIDs.
    #[arg(long)]
    #[serde(skip)]
    #[schemars(skip)]
    pub full: bool,
}

#[derive(Serialize, JsonSchema)]
pub struct DelegateResult {
    pub run: RunView,
    pub terminal: String,
    pub workspace_id: String,
    pub agent_handle: String,
    pub node_handle: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<crate::orchestration::authority::Principal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_ms: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityListResult {
    pub grants: Vec<crate::orchestration::authority::PermissionGrant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<crate::orchestration::authority::EffectivePermissionSnapshot>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityIssueParams {
    pub child: crate::orchestration::authority::PermissionGrant,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_capability: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityIssueResult {
    pub grant: crate::orchestration::authority::PermissionGrant,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityRevokeParams {
    pub grant_id: String,
    #[serde(default)]
    pub active_effect_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_capability: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityRevokeResult {
    pub report: crate::orchestration::run::authority_gate::RevocationEffectReport,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityEvaluateParams {
    pub node_id: String,
    pub return_point: String,
    pub requester: crate::orchestration::authority::Principal,
    pub action: String,
    pub scope: String,
    pub domain: crate::orchestration::authority::AuthorityDomain,
    pub params_digest: String,
    pub policy_revision: u64,
    pub request_id: String,
    pub request_expires_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_grant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_capability: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityEvaluateResult {
    pub outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_id: Option<String>,
    pub one_time_consumed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<crate::orchestration::run::authority_gate::AuthorityWaitState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityApproveParams {
    pub request_id: String,
    pub approver: crate::orchestration::authority::Principal,
    pub approver_grant_id: String,
    pub expected_digest: String,
    pub new_grant_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_capability: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityApproveResult {
    pub grant: crate::orchestration::authority::PermissionGrant,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityRoleSwitchParams {
    pub actor: crate::orchestration::authority::Principal,
    pub target_agent: crate::orchestration::authority::Principal,
    pub parent_grant_id: String,
    pub new_grant_id: String,
    pub role_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role_json: Option<String>,
    pub scope: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_limit: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_attempt: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_capability: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityRoleSwitchResult {
    pub revoked_grants: Vec<String>,
    pub new_grant_id: String,
    pub derived_prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid_preserved: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_attempt_preserved: Option<u32>,
    pub notification_delivered: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notification_error: Option<String>,
    pub message: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthoritySnapshotParams {
    pub principal: crate::orchestration::authority::Principal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_ms: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthoritySnapshotResult {
    pub snapshot: crate::orchestration::authority::EffectivePermissionSnapshot,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunListParams {
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none", alias = "run_uuid")]
    pub run_id: Option<String>,
    /// Filter to runs awaiting successor handover.
    #[arg(long)]
    #[serde(default)]
    pub handover: bool,
    /// Target task paths or patterns to rank reusable idle subagents against (repeatable).
    #[arg(long = "path", value_name = "PATH")]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<String>,
    /// Task prompt whose path tokens join the reuse ranking target.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    /// Restrict reuse candidates to subagents whose worktree belongs to this checkout's repository.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout: Option<String>,
    /// The task needs independent acceptance or blind review, so reuse is marked must-new.
    #[arg(long)]
    #[serde(default)]
    pub independent_acceptance: bool,
    /// Print the full structure instead of the compact one-line listing.
    #[arg(long)]
    #[serde(default)]
    pub full: bool,
}

#[derive(Serialize, JsonSchema)]
pub struct RunListResult {
    pub runs: Vec<RunView>,
    #[serde(default)]
    pub pending_handover: Vec<RunView>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reuse_candidates: Vec<ReuseCandidateView>,
}

#[derive(Serialize, Clone, Debug, PartialEq, Eq, JsonSchema)]
pub struct ReuseCandidateView {
    pub run_id: String,
    pub agent_uuid: String,
    pub attempt: u32,
    pub score: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub matched_paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hot_dirs: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub must_new: Option<String>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunGetParams {
    #[serde(alias = "run_uuid")]
    pub run_id: String,
    #[arg(long, default_value_t = 1)]
    #[serde(default = "one_attempt")]
    pub attempt: u32,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunReadParams {
    #[serde(alias = "run_uuid")]
    pub run_id: String,
    #[arg(long, default_value_t = 1)]
    #[serde(default = "one_attempt")]
    pub attempt: u32,
    /// Lines of history above the screen.
    #[arg(long, default_value_t = 0)]
    #[serde(default)]
    pub lines: usize,
    #[arg(skip)]
    pub caller: Option<String>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunSendParams {
    #[serde(alias = "run_uuid")]
    #[arg(value_name = "RUN_ID")]
    pub run_id: Option<String>,
    /// Pasted, then submitted with the program's submit key.
    #[arg(value_name = "TEXT")]
    pub text: Option<String>,
    /// Return text to this process's currently bound Run's direct parent.
    #[arg(long = "parent", value_name = "TEXT")]
    pub parent: Option<String>,
    #[arg(long, default_value_t = 1)]
    #[serde(default = "one_attempt")]
    pub attempt: u32,
    /// Type even if the program is blocked (it may answer its dialog).
    #[arg(long)]
    #[serde(default)]
    pub force: bool,
    /// Only type if the status is exactly this.
    #[arg(long = "if", value_name = "STATUS")]
    #[serde(rename = "if")]
    pub only_if: Option<super::IdleOrWorking>,
    /// Then wait for the turn this send started.
    #[arg(long)]
    #[serde(default)]
    pub wait: bool,
    /// With wait: seconds before it checks in (default: config, else 180).
    #[arg(long, value_parser = cli_seconds)]
    pub timeout: Option<f64>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

fn one_attempt() -> u32 {
    1
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunWaitParams {
    #[serde(alias = "run_uuid")]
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_pending: Option<DecisionPendingView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chain_progress: Option<ChainProgressView>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunIdParams {
    #[serde(alias = "run_uuid")]
    pub run_id: String,
    #[arg(long, default_value_t = 1)]
    #[serde(default = "one_attempt")]
    pub attempt: u32,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunReportParams {
    #[serde(alias = "run_uuid")]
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
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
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

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunGetBatchParams {
    /// Run ids to read, in output order.
    #[arg(value_name = "ID")]
    pub ids: Vec<String>,
    /// Expand each item with the full run view.
    #[arg(long)]
    #[serde(default)]
    pub full: bool,
}

#[derive(Serialize, JsonSchema)]
pub struct RunGetBatchResult {
    pub items: Vec<RunItem>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct BatchGetParams {
    /// Persisted request ids to read, in output order.
    #[arg(value_name = "REQUEST_ID")]
    #[serde(alias = "request_ids")]
    pub ids: Vec<String>,
    /// Store identity scoping the batch records; omitted uses "default".
    #[arg(long = "store-id")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_id: Option<String>,
}

#[derive(Serialize, JsonSchema)]
pub struct BatchGetResult {
    pub items: Vec<BatchView>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct GraphListBatchParams {
    /// Single change name for backward-compatible graph reads.
    #[arg(value_name = "CHANGE")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<String>,
    /// Additional change names for multi-change graph reads.
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changes: Vec<String>,
    /// The repository checkout holding the changes.
    pub checkout: String,
    /// Expand each leaf's write domain, resources, and conflict holders.
    #[arg(long)]
    #[serde(default)]
    pub full: bool,
}

#[derive(Serialize, JsonSchema)]
#[serde(untagged)]
pub enum GraphListResult {
    One(GraphItem),
    Many(Vec<GraphItem>),
}

fn default_run_read_max_bytes() -> usize {
    16 * 1024
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct RunReadBatchRequestParams {
    pub id: String,
    /// Maximum UTF-8 bytes read from the tail of this item's terminal.
    #[serde(default = "default_run_read_max_bytes")]
    pub max_bytes: usize,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct RunReadBatchParams {
    #[arg(skip)]
    pub requests: Vec<RunReadBatchRequestParams>,
}

#[derive(Serialize, JsonSchema)]
pub struct RunReadBatchResult {
    pub items: Vec<TerminalItem>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct WorkspacePreflightBatchParams {
    /// Worktree UUIDs to snapshot, in output order.
    #[arg(value_name = "WORKTREE_UUID")]
    #[serde(alias = "ids")]
    pub worktree_uuids: Vec<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, JsonSchema)]
pub struct WorkspacePreflightBatchResult {
    pub items: Vec<WorktreeSnapshot>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
#[serde(deny_unknown_fields)]
pub struct BatchDispatchItemParams {
    /// Optional task identity; runtime nodes may omit it and rely on prompt or cmd.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<crate::orchestration::batch::BatchTaskIdentity>,
    #[serde(default)]
    pub overrides: crate::orchestration::batch::BatchItemOverride,
    /// Frozen write-scope claim for a direct or runtime item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<crate::orchestration::run::ClaimSnapshot>,
    /// First prompt typed into this item's run terminal once ready.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    /// Reuse an existing agent handle and worktree.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
    /// Fork a new agent and worktree from this source agent handle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork: Option<String>,
    /// Run one deterministic shell command without creating an agent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cmd: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct BatchDispatchScopeEdgeParams {
    pub from: serde_json::Value,
    pub to: serde_json::Value,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default)]
pub struct BatchDispatchScopeParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leaf_id: Option<String>,
    #[serde(default)]
    pub direct: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<crate::orchestration::run::ClaimSnapshot>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dependencies: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_set: Option<Vec<crate::orchestration::dispatch_scope::MemberSpec>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edges: Vec<BatchDispatchScopeEdgeParams>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topology: Option<crate::orchestration::dispatch_scope::DispatchTopology>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct BatchDispatchParams {
    /// Repository checkout holding the selected changes and worktrees.
    pub checkout: String,
    /// Persistent idempotency key for this batch request.
    pub request_id: String,
    /// Store identity scoped into the batch key; omitted uses "default".
    #[arg(long = "store-id")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_id: Option<String>,
    /// Optional server-side batch identifier; omitted generates one.
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_id: Option<String>,
    /// Optional additional change names whose graph context is read.
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub changes: Vec<String>,
    /// Batch-level defaults merged under each item's overrides.
    #[arg(skip)]
    #[serde(default)]
    pub defaults: crate::orchestration::batch::BatchDefaults,
    /// Explicit task selection with per-item overrides.
    #[arg(skip)]
    #[serde(default)]
    pub items: Vec<BatchDispatchItemParams>,
    /// Optional frozen item 128 dispatch scope.
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<BatchDispatchScopeParams>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum BatchDispatchOutcome {
    Committed,
    Replayed,
    InProgress,
}

#[derive(Serialize, JsonSchema)]
pub struct BatchDispatchResult {
    pub outcome: BatchDispatchOutcome,
    #[serde(flatten)]
    pub batch: BatchView,
}

fn swarm_default_driver() -> String {
    crate::orchestration::swarm::DEFAULT_DRIVER.to_string()
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct SwarmJoinParams {
    /// Board id: a plain name [A-Za-z0-9][A-Za-z0-9._-]*.
    pub board_id: String,
    /// Short responsibility name (1-24 lowercase ASCII, excluding `all`).
    #[arg(long)]
    pub name: String,
    /// Member driver; torcho core uses its own terminal transport.
    #[arg(long, default_value = "torcho")]
    #[serde(default = "swarm_default_driver")]
    pub driver: String,
    /// working, waiting, or stopped; killed cannot be joined.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// Optional role word recorded on the member.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    /// Terminal address that receives directed wakeups.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<String>,
    /// Optional worktree context recorded on the member.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    /// Group owner agent UUID (required when creating a new Group).
    #[arg(long = "owner-agent-uuid")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_agent_uuid: Option<String>,
    /// Non-empty display title (required when creating a new Group).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Optional display description for the Group.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmMemberResult {
    pub board_id: String,
    pub member: crate::orchestration::swarm::Member,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct SwarmRosterParams {
    /// Board id to read.
    pub board_id: String,
    /// Also observe each member's terminal liveness; never rewrites the roster.
    #[arg(long)]
    #[serde(default)]
    pub probe: bool,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmProbeView {
    pub member: String,
    pub terminal: String,
    pub status: crate::orchestration::swarm::ObservedStatus,
    pub declared_state: crate::orchestration::swarm::MemberState,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmRosterResult {
    pub board_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_ms: Option<u64>,
    pub members: Vec<crate::orchestration::swarm::Member>,
    pub probed: Vec<SwarmProbeView>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct SwarmStateParams {
    /// Board id.
    pub board_id: String,
    /// Member name.
    pub name: String,
    /// working, waiting, stopped, or killed; killed is terminal.
    pub state: String,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct SwarmPostParams {
    /// Board id.
    pub board_id: String,
    /// Message body; its @name and @all tokens direct wakeups.
    #[arg(long, conflicts_with = "file")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    /// Read the message body from a file instead of --body.
    #[arg(long, value_name = "PATH", conflicts_with = "body")]
    #[serde(skip)]
    #[schemars(skip)]
    pub file: Option<String>,
    /// Authoring member name.
    #[arg(long)]
    pub author: String,
    /// claim, report, steer, drift, or note (default note).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Worktree recorded on the message.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    /// Persist the message without waking its mention targets.
    #[arg(long)]
    #[serde(default)]
    pub no_wake: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SwarmDeliveryStatus {
    Delivered,
    Undelivered,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SwarmDeliveryReason {
    Delivered,
    MemberNotFound,
    MemberStopped,
    MemberKilled,
    NoTerminal,
    TerminalNotFound,
    TerminalStopped,
    SendUnacknowledged,
    SendFailed,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, JsonSchema)]
pub struct SwarmDelivery {
    pub member: String,
    pub status: SwarmDeliveryStatus,
    pub reason: SwarmDeliveryReason,
    pub explicit: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmWakeResult {
    pub board_id: String,
    pub persisted: bool,
    pub appended: bool,
    pub broadcast: bool,
    pub message: crate::orchestration::swarm::Message,
    pub targets: Vec<String>,
    pub deliveries: Vec<SwarmDelivery>,
    pub needs_authority: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authority_domain: Option<crate::orchestration::run::authority::AuthorityDomain>,
    pub warnings: Vec<String>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct SwarmWaitParams {
    /// Board id.
    pub board_id: String,
    /// Registered member name to wait as.
    #[arg(long)]
    pub member: String,
    /// Return messages with seq greater than this cursor.
    #[arg(long, default_value_t = 0)]
    #[serde(default)]
    pub since: u64,
    /// Only messages naming @member or @all (the default).
    #[arg(long, conflicts_with = "all_messages")]
    #[serde(skip)]
    #[schemars(skip)]
    pub mentions_only: bool,
    /// Wake on every non-self message after --since, not only mentions.
    #[arg(long)]
    #[serde(default)]
    pub all_messages: bool,
    /// Seconds before the wait checks in; omitted waits until a match.
    #[arg(long, value_parser = cli_seconds)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<f64>,
    /// Explicit audited grant allowing reads at or before the member's `joined_seq`.
    #[arg(skip)]
    #[serde(default)]
    pub historical_read_grant: bool,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmWaitResult {
    pub board_id: String,
    pub member: String,
    pub since: u64,
    pub mentions_only: bool,
    pub timed_out: bool,
    pub aborted: bool,
    pub matched_seqs: Vec<u64>,
    pub last_seq: u64,
    pub member_state: crate::orchestration::swarm::MemberState,
    pub messages: Vec<crate::orchestration::swarm::Message>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema)]
pub struct SwarmMonitorParams {
    /// Board id.
    pub board_id: String,
    /// Idle threshold in seconds (default 300).
    #[arg(long, value_parser = cli_seconds)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_seconds: Option<f64>,
    /// Correct declared liveness with the core's terminal registry (read-only).
    #[arg(long)]
    #[serde(default)]
    pub probe: bool,
    /// Opt in to one reminder appended for at most one suggested target.
    #[arg(long)]
    #[serde(default)]
    pub wake: bool,
    /// Worktree recorded on the reminder when --wake appends one.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree: Option<String>,
    #[arg(skip)]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    pub caller: Option<String>,
    #[arg(skip)]
    pub run_capability: Option<String>,
    #[arg(skip)]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmMonitorNudge {
    pub message: crate::orchestration::swarm::Message,
    pub target: String,
    pub anchor_seq: u64,
    pub persisted: bool,
    pub needs_authority: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub authority_domain: Option<crate::orchestration::run::authority::AuthorityDomain>,
    pub deliveries: Vec<SwarmDelivery>,
}

#[derive(Serialize, JsonSchema)]
pub struct SwarmMonitorResult {
    #[serde(flatten)]
    pub report: crate::orchestration::swarm::MonitorFacts,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nudge: Option<SwarmMonitorNudge>,
}

fn default_decision_ttl_seconds() -> u64 {
    3600
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct DecisionTreePutParams {
    pub tree: crate::orchestration::decision_tree::DecisionTree,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct DecisionStartParams {
    /// Node UUID or handle of the Active node that must stop at the choice point.
    pub node_uuid: String,
    pub tree_id: String,
    /// Principal recorded as `wait_owner`, as `human:<id>` or `agent:<uuid>`.
    pub wait_owner: String,
    /// Seconds the first question stays answerable; the same deadline covers every later question. Default 3600.
    #[serde(default = "default_decision_ttl_seconds")]
    pub ttl_seconds: u64,
    /// Explicit `question_id=option_slug,...` path from root_id; a complete valid path executes the leaf action immediately.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_path: Option<String>,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct DecisionAnswerParams {
    pub node_uuid: String,
    /// Option slug declared by the current question.
    pub slug: String,
    /// Audit reason kept by the answer path; required when the slug lands on an escalate leaf.
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct DecisionEscalateParams {
    pub node_uuid: String,
    pub wait_owner: String,
    pub reason: String,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct DecisionTickParams {
    /// Only cursors whose `expires_at` is at or before this instant converge; default is now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_ms: Option<u64>,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct DecisionStatusParams {
    pub node_uuid: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct DecisionTreePutResult {
    pub tree_id: String,
    pub root_id: String,
    pub max_depth: u8,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct DecisionAnswerResult {
    pub node_uuid: String,
    pub node_state: crate::orchestration::core_sm::NodeState,
    pub chosen_path: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leaf_action: Option<crate::orchestration::decision_tree::LeafAction>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<crate::orchestration::decision_tree::DecisionCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs_you_id: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct DecisionTickItem {
    pub node_uuid: String,
    pub action: crate::orchestration::decision_tree::LeafAction,
    pub chosen_path: Vec<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct DecisionTickResult {
    pub converged: Vec<DecisionTickItem>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct DecisionStatusResult {
    pub node_uuid: String,
    pub node_state: crate::orchestration::core_sm::NodeState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<crate::orchestration::decision_tree::DecisionCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_hint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub needs_you_id: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct GroupCreateParams {
    pub group_uuid: String,
    pub mode: crate::orchestration::core_sm::GroupMode,
    pub owner_agent_uuid: String,
    #[serde(default)]
    pub initial_members: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acceptance_gate: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_ref: Option<String>,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct GroupClaimParams {
    pub group_uuid: String,
    pub node_uuid: String,
    pub expected_node_revision: u64,
    pub claimant_agent_uuid: String,
    pub expected_agent_revision: u64,
    pub admission_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
    #[serde(default)]
    pub has_dependency_link: bool,
    #[serde(default)]
    pub shared_module_or_file_affinity: bool,
    #[serde(default)]
    pub permission_matches: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct GroupClaimResult {
    pub node_revision: u64,
    pub agent_revision: u64,
    pub expected_attempt: u32,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct GroupView {
    pub group: crate::orchestration::core_sm::GroupRow,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct HandoffRequestParams {
    pub handoff_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    pub summary: String,
    pub next_steps: String,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_grant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_grant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_kind: Option<crate::orchestration::handoff_portable::PortableSourceKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_uuid: Option<String>,
    #[serde(default)]
    pub references: Vec<crate::orchestration::handoff::HandoffReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_spec: Option<crate::orchestration::core_store::HandoffTargetSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_init: Option<crate::orchestration::core_store::HandoffTargetInit>,
    /// Handoff mode: `full_session` (Mode A), `compact` (Mode B), or `portable` (agy to new pi session); required.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// Source session reference bridged into the successor; required.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_session: Option<crate::orchestration::role_adapters::SessionRef>,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct HandoffGetParams {
    pub handoff_id: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct HandoffListResult {
    pub handoffs: Vec<crate::orchestration::core_store::HandoffTransaction>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct HandoffLaunchParams {
    pub handoff_id: String,
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_spec: Option<crate::orchestration::core_store::HandoffTargetSpec>,
    #[arg(skip)]
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct HandoffCancelParams {
    pub handoff_id: String,
    #[arg(skip)]
    #[serde(default)]
    pub coordinator_token: Option<String>,
}
