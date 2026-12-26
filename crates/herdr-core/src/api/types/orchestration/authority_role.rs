use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityRolesListParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityRoleTemplateView {
    pub name: String,
    pub role_name: String,
    pub work_role: Option<String>,
    pub permission: Option<String>,
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    pub content_digest: String,
    pub rules: BTreeMap<String, crate::orchestration::authority::PermissionTier>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityRolesListResult {
    pub checkout: String,
    pub self_check_command: String,
    pub roles: Vec<AuthorityRoleTemplateView>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthoritySelfParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_capability: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthoritySelfResult {
    pub agent_uuid: String,
    pub run_id: String,
    pub attempt: u32,
    pub role_name: String,
    pub work_role: Option<String>,
    pub permission: Option<String>,
    pub run_state: String,
    pub checkout: String,
    pub self_check_command: String,
    pub derived_prompt: String,
    pub role_contract: String,
    pub delegation: AuthoritySelfDelegationView,
    pub snapshot: crate::orchestration::authority::EffectivePermissionSnapshot,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthoritySelfDelegationView {
    pub can_delegate: bool,
    pub can_grant_delegation: bool,
    pub targets: Vec<String>,
    pub delegation_targets: Vec<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug)]
pub struct AuthorityMigrateLegacyParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub caller: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coordinator_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_capability: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_generation: Option<u64>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct MigratedLegacyGrant {
    pub run_id: String,
    pub agent_uuid: String,
    pub grant_id: String,
    pub work_role: String,
    pub permission: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct AuthorityMigrateLegacyResult {
    pub migrated: Vec<MigratedLegacyGrant>,
    pub skipped: usize,
}
