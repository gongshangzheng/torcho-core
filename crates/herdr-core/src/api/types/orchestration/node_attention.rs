use super::*;

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct NodePauseParams {
    pub node_uuid: String,
    /// Human initiator recorded as `wait_owner`, as `human:<id>`.
    pub wait_owner: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_ms: Option<u64>,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct NodeRequirementsChangedParams {
    pub node_uuid: String,
    /// Human initiator recorded as `wait_owner`, as `human:<id>`.
    pub wait_owner: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_ms: Option<u64>,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct NodeResumeParams {
    pub node_uuid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirmation_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_ms: Option<u64>,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct NodeRecordReleaseParams {
    pub node_uuid: String,
    pub event: String,
    /// Principal recorded on the append-only release record, as `human:<id>` or `agent:<uuid>`.
    pub principal: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_ms: Option<u64>,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct NodeBlockParams {
    pub node_uuid: String,
    pub wait_cause: crate::orchestration::types::WaitReason,
    /// Typed wait owner, as `human:<id>`, `agent:<uuid>`, `parent`, or `authority`.
    pub wait_owner: String,
    #[serde(default)]
    pub wait_detail: String,
    pub return_point: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake: Option<crate::orchestration::types::WakeDraft>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_ms: Option<u64>,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct NodeConfirmScopeParams {
    pub node_uuid: String,
    pub token: String,
    pub scope_version: String,
    /// Human confirmer, as `human:<id>`.
    pub confirmer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub now_ms: Option<u64>,
    #[serde(default)]
    pub coordinator_token: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct NodeAttentionResult {
    pub node_uuid: String,
    pub node_state: crate::orchestration::core_sm::NodeState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait: Option<crate::orchestration::core_sm::NodeWaitInfo>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pause_records: Vec<crate::orchestration::types::PauseRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub release_records: Vec<crate::orchestration::types::ReleaseRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wake_payloads: Vec<crate::orchestration::types::WakePayload>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct NodeConfirmScopeResult {
    pub confirmation: crate::orchestration::types::ScopeConfirmation,
}
