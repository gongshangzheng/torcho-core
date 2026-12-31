use crate::orchestration::core_store::{FileAccessOp, WorktreeFileGrant};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorktreeFileGrantParams {
    pub grant_id: String,
    pub grantor_agent_uuid: String,
    pub grantee_agent_uuid: String,
    pub machine_id: String,
    pub worktree_uuid: String,
    pub worktree_generation: u64,
    pub path: String,
    #[serde(default)]
    pub is_dir: bool,
    pub ops: Vec<FileAccessOp>,
    #[serde(default)]
    pub delegable: bool,
    pub grantor_permissions: BTreeSet<String>,
    pub grantee_permissions: BTreeSet<String>,
    #[serde(default)]
    pub parent_sandboxed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_sandbox_policy: Option<String>,
    #[serde(default)]
    pub sandbox_policy_parse_ok: bool,
    #[serde(default)]
    pub sandbox_platform_supported: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct WorktreeFileGrantResult {
    pub grant: WorktreeFileGrant,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorktreeFileRevokeParams {
    pub grant_id: String,
    pub sandbox_confirmed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct WorktreeFileRevokeResult {
    pub grant: WorktreeFileGrant,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorktreeFileReadParams {
    /// Target worktree UUID.
    #[arg(long)]
    pub worktree: String,
    /// Relative path inside the worktree.
    pub path: String,
    /// Optional calling agent handle or UUID (must match the authenticated session).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<String>,
    /// First line (1-based) to read.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub offset: Option<usize>,
    /// Maximum number of lines to read.
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uuid: Option<String>,
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_capability: Option<String>,
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_generation: Option<u64>,
}

#[derive(clap::Args, Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorktreeFileWriteParams {
    /// Target worktree UUID.
    #[arg(long)]
    pub worktree: String,
    /// Relative path inside the worktree.
    pub path: String,
    /// Optional calling agent handle or UUID (must match the authenticated session).
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<String>,
    /// Base64 file bytes (populated from stdin by `torcho file write`).
    #[arg(skip)]
    #[serde(default)]
    pub data: String,
    #[arg(long)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uuid: Option<String>,
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_capability: Option<String>,
    #[arg(skip)]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_generation: Option<u64>,
}
