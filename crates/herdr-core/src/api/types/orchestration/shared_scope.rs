use crate::orchestration::core_store::WriteScopeRequestRecord;
use crate::orchestration::write_scope::{ConflictPair, OverlapNotification, ScopeEntry};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SharedAdmissionItemParam {
    pub node_uuid: String,
    pub expected_node_revision: u64,
    pub agent_uuid: String,
    pub expected_agent_revision: u64,
    pub admission_id: String,
    pub scopes: Vec<ScopeEntry>,
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub upstream_can_manage: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DispatchSharedAdmitParams {
    pub worktree_uuid: String,
    pub worktree_generation: u64,
    pub approver: String,
    pub items: Vec<SharedAdmissionItemParam>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct DispatchSharedAdmitResult {
    pub approved_overlaps: Vec<ConflictPair>,
    pub first_task_messages: Vec<OverlapNotification>,
    pub steer_notifications: Vec<OverlapNotification>,
    pub node_revisions: BTreeMap<String, u64>,
    pub agent_revisions: BTreeMap<String, u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DispatchReleaseClaimParams {
    pub node_uuid: String,
    pub confirmed_stopped: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct DispatchReleaseClaimResult {
    pub released_notifications: Vec<OverlapNotification>,
    pub retained_unknown: bool,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WriteScopeRequestSubmitParams {
    pub request_id: String,
    pub requester_agent_uuid: String,
    pub node_uuid: String,
    pub worktree_uuid: String,
    pub worktree_generation: u64,
    pub scope_version: u64,
    pub permission_epoch: u64,
    pub delta_digest: String,
    pub requested_scopes: Vec<ScopeEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approver_agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approver_waiting_on_requester: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct WriteScopeRequestSubmitResult {
    pub record: WriteScopeRequestRecord,
    pub reused: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_decision_node: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WriteScopeRequestApproveParams {
    pub request_id: String,
    pub expected_revision: u64,
    pub approver: String,
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub upstream_can_manage: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct WriteScopeRequestApproveResult {
    pub record: WriteScopeRequestRecord,
    pub approved_overlaps: Vec<ConflictPair>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WriteScopeRequestConfirmParams {
    pub request_id: String,
    pub expected_revision: u64,
    pub sandbox_confirmed_and_current: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct WriteScopeRequestConfirmResult {
    pub record: WriteScopeRequestRecord,
    pub steer_notifications: Vec<OverlapNotification>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WriteScopeRequestRefuseParams {
    pub request_id: String,
    pub expected_revision: u64,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct WriteScopeRequestRefuseResult {
    pub record: WriteScopeRequestRecord,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SessionPersonalDirParams {
    pub agent_uuid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub change: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(default)]
    pub create: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct SessionPersonalDirResult {
    pub agent_uuid: String,
    pub agent_handle: String,
    pub change: String,
    pub relative_dir: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validated_path: Option<String>,
    pub created: bool,
}
