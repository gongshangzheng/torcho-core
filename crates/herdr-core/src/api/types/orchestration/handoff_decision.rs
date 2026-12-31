use super::*;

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
    /// Audit reason kept by the answer path when non-blank; an escalate leaf defaults to `escalate`.
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct DecisionClaimGroupParams {
    /// Node UUID or handle of the decision posted to a Group.
    pub node_uuid: String,
    /// UUID or handle of the Active Group member claiming the decision.
    pub claimant_agent_uuid: String,
    /// Node revision read before the claim; the claim succeeds only if it is unchanged.
    pub expected_node_revision: u64,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct DecisionClaimGroupResult {
    pub node_uuid: String,
    pub group_uuid: String,
    pub winner_agent_uuid: String,
    pub node_revision: u64,
    pub needs_you_id: String,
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
    #[serde(default)]
    pub coordinator_token: Option<String>,
    #[serde(default)]
    pub caller: Option<String>,
    #[serde(default)]
    pub run_capability: Option<String>,
    #[serde(default)]
    pub run_generation: Option<u64>,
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
#[serde(deny_unknown_fields)]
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
