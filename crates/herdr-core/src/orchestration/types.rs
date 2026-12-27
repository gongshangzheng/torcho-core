//! Record shapes for the orchestration layer: repositories and workspaces.
//! None of them references a run; the run side keeps that reference, so a
//! lost run cannot lock a workspace.

use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub use crate::orchestration::authority::{
    EffectivePermissionSnapshot, GrantStatus, OneTimeGrantRequest, PermissionGrant, PermissionRule, PermissionTier,
    Principal, RequestStatus, RevocationOutcome,
};

pub const AUTHORITY_FILE: &str = "authorities.json";

/// Random ids are 24 hex characters, the length the daemon mints.
pub const ID_LEN: usize = 24;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct RepoRecord {
    pub repo_id: String,
    pub name: String,
    /// Resolved `git rev-parse --git-common-dir`: what every linked worktree shares.
    pub common_dir: String,
    pub registered_ms: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceRecord {
    pub workspace_id: String,
    /// Goes up on every metadata change; identity is id and generation.
    pub generation: u64,
    pub repo_id: String,
    pub path: String,
    pub branch: String,
    pub created_ms: u64,
    /// The common directory the checkout resolved to when it was recorded.
    pub common_dir: String,
    pub name: String,
}

/// The workspace file's on-disk shape.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceFile {
    pub repos: BTreeMap<String, RepoRecord>,
    pub workspaces: BTreeMap<String, WorkspaceRecord>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum CheckoutMode {
    #[default]
    Full,
    Sparse,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ManagedLinkKind {
    Symlink,
    Junction,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ManagedLinkMode {
    Shared,
    PerTask,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ManagedLinkRecord {
    pub worktree_rel_path: String,
    pub target_path: String,
    pub link_kind: ManagedLinkKind,
    pub mode: ManagedLinkMode,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PerTaskOutputRecord {
    pub worktree_rel_path: String,
    pub logical_root: String,
    pub base_path: String,
    pub partition_key: String,
    pub output_path: String,
    pub worktree_uuid: String,
    pub generation: u64,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PreservedLink {
    pub worktree_rel_path: String,
    pub target_path: String,
    pub link_kind: ManagedLinkKind,
    pub mode: ManagedLinkMode,
}

/// Sole holder identity enforcing bidirectional one-to-one worktree-to-agent
/// exclusivity and Git lock holder attribution under the 2d3a35f contract.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(deny_unknown_fields)]
pub struct WorktreeHolderKey {
    pub agent_uuid: String,
    pub worktree_uuid: String,
    pub generation: u64,
}

impl WorktreeHolderKey {
    pub fn matches_worktree(&self, worktree_uuid: &str, generation: u64) -> bool {
        self.worktree_uuid == worktree_uuid && self.generation == generation
    }
}

/// Node waiting reason; callers record a typed, closed set of causes.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WaitReason {
    NeedsAuthority,
    DecisionPending,
    NeedsInfo,
    NeedsSignoff,
    PausedByHuman,
    OrphanedObserved,
}

impl WaitReason {
    pub const ALL: [WaitReason; 6] = [
        WaitReason::NeedsAuthority,
        WaitReason::DecisionPending,
        WaitReason::NeedsInfo,
        WaitReason::NeedsSignoff,
        WaitReason::PausedByHuman,
        WaitReason::OrphanedObserved,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            WaitReason::NeedsAuthority => "needs_authority",
            WaitReason::DecisionPending => "decision_pending",
            WaitReason::NeedsInfo => "needs_info",
            WaitReason::NeedsSignoff => "needs_signoff",
            WaitReason::PausedByHuman => "paused_by_human",
            WaitReason::OrphanedObserved => "orphaned_observed",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WaitOwner {
    Human(String),
    Agent(String),
    RecoveryOwner(RecoveryOwner),
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryOwner {
    Parent,
    Authority,
}

impl WaitOwner {
    pub fn parse(raw: &str) -> Result<Self, RpcError> {
        let owner = match raw {
            "parent" => Self::RecoveryOwner(RecoveryOwner::Parent),
            "authority" => Self::RecoveryOwner(RecoveryOwner::Authority),
            _ => {
                let Some((kind, id)) = raw.split_once(':') else {
                    return Err(RpcError::invalid_params(format!(
                        "wait_owner {raw:?} must be human:<id>, agent:<uuid>, parent, or authority"
                    )));
                };
                if id.trim().is_empty() {
                    return Err(RpcError::invalid_params("wait_owner id must not be blank"));
                }
                match kind {
                    "human" => Self::Human(id.to_string()),
                    "agent" => Self::Agent(id.to_string()),
                    _ => {
                        return Err(RpcError::invalid_params(format!(
                            "wait_owner kind {kind:?} must be human, agent, parent, or authority"
                        )));
                    }
                }
            }
        };
        owner.validate()?;
        Ok(owner)
    }

    pub fn validate(&self) -> Result<(), RpcError> {
        match self {
            Self::Human(id) | Self::Agent(id) if id.trim().is_empty() => {
                Err(RpcError::invalid_params("wait_owner id must not be blank"))
            }
            _ => Ok(()),
        }
    }

    pub fn as_wire(&self) -> String {
        match self {
            Self::Human(id) => format!("human:{id}"),
            Self::Agent(id) => format!("agent:{id}"),
            Self::RecoveryOwner(RecoveryOwner::Parent) => "parent".into(),
            Self::RecoveryOwner(RecoveryOwner::Authority) => "authority".into(),
        }
    }

    pub fn from_principal(principal: &Principal) -> Self {
        match principal {
            Principal::Human(id) => Self::Human(id.clone()),
            Principal::Agent(id) => Self::Agent(id.clone()),
        }
    }
}

impl Serialize for WaitOwner {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.as_wire())
    }
}

impl JsonSchema for WaitOwner {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "WaitOwner".into()
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^(?:human:.+|agent:.+|parent|authority)$"
        })
    }
}

impl<'de> Deserialize<'de> for WaitOwner {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(|err| serde::de::Error::custom(err.message))
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WakeEventKind {
    Decision,
    Authority,
    Info,
    Signoff,
}

impl WakeEventKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Decision => "decision",
            Self::Authority => "authority",
            Self::Info => "info",
            Self::Signoff => "signoff",
        }
    }

    pub fn for_wait(cause: WaitReason) -> Option<Self> {
        match cause {
            WaitReason::DecisionPending => Some(Self::Decision),
            WaitReason::NeedsAuthority => Some(Self::Authority),
            WaitReason::NeedsInfo => Some(Self::Info),
            WaitReason::NeedsSignoff => Some(Self::Signoff),
            WaitReason::PausedByHuman | WaitReason::OrphanedObserved => None,
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WakeOption {
    pub id: String,
    pub label: String,
    pub impact: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WakeDraft {
    pub question: String,
    pub basis: String,
    pub options: Vec<WakeOption>,
    pub recommendation: String,
    pub impact: String,
}

impl WakeDraft {
    pub fn validate(&self) -> Result<(), RpcError> {
        if self.question.trim().is_empty()
            || self.basis.trim().is_empty()
            || self.recommendation.trim().is_empty()
            || self.impact.trim().is_empty()
        {
            return Err(RpcError::invalid_params(
                "wake payload requires non-blank question, basis, recommendation, and impact",
            ));
        }
        if self.options.is_empty() {
            return Err(RpcError::invalid_params("wake payload requires at least one option"));
        }
        let mut ids = std::collections::BTreeSet::new();
        for option in &self.options {
            if option.id.trim().is_empty()
                || option.label.trim().is_empty()
                || option.impact.trim().is_empty()
                || !ids.insert(option.id.as_str())
            {
                return Err(RpcError::invalid_params(
                    "wake options require unique non-blank semantic ids, labels, and impacts",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WakePayload {
    pub wake_id: String,
    pub node_uuid: String,
    pub kind: WakeEventKind,
    pub question: String,
    pub basis: String,
    pub options: Vec<WakeOption>,
    pub recommendation: String,
    pub impact: String,
    pub recorded_ms: u64,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReleaseKind {
    InfoSupplied,
    SignoffGranted,
    SignoffRejected,
    ScopeConfirmed,
    AuthorityConsumed,
    Resumed,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReleaseRecord {
    pub event: ReleaseKind,
    pub principal: WaitOwner,
    pub wait_id: String,
    pub recorded_ms: u64,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PauseKind {
    HumanPause,
    RequirementsChanged,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PauseRecord {
    pub event: PauseKind,
    pub node_uuid: String,
    pub wait_id: String,
    pub principal: WaitOwner,
    pub wait_detail: String,
    pub resume_state: crate::orchestration::core_sm::ResumeState,
    pub recorded_ms: u64,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConfirmationStatus {
    Active,
    Expired,
    Consumed,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ScopeConfirmation {
    pub token: String,
    pub node_uuid: String,
    pub scope_version: String,
    pub confirmer: WaitOwner,
    pub confirmed_ms: u64,
    pub expires_at_ms: u64,
    pub status: ConfirmationStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expired_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumed_ms: Option<u64>,
}

/// Backend-authoritative receipt for a provisioned worktree generation; never
/// written into the worktree root (`.worktree.json` is forbidden).
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ProvisioningReceipt {
    pub worktree_uuid: String,
    pub generation: u64,
    pub provisioned_ms: u64,
    pub checkout_mode: CheckoutMode,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sparse_rules: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub managed_links: Vec<ManagedLinkRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub per_task_outputs: Vec<PerTaskOutputRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub copied_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exclusive_holder: Option<WorktreeHolderKey>,
}

impl ProvisioningReceipt {
    pub fn is_exclusively_held_by(&self, holder: &WorktreeHolderKey) -> bool {
        holder.matches_worktree(&self.worktree_uuid, self.generation) && self.exclusive_holder.as_ref() == Some(holder)
    }
}

/// The authority table's on-disk shape.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
pub struct AuthorityFile {
    #[serde(default)]
    pub grants: BTreeMap<String, PermissionGrant>,
    #[serde(default)]
    pub pending_requests: BTreeMap<String, OneTimeGrantRequest>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub node_writers: BTreeMap<String, Vec<String>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub role_grants: BTreeMap<String, RoleGrant>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct RoleGrant {
    pub role_name: String,
    #[serde(default)]
    pub work_role: Option<String>,
    #[serde(default)]
    pub permission: Option<crate::orchestration::roles::Role>,
    pub scope: String,
    pub role_contract: String,
}

/// Read-only permission projection for downstream consumers such as
/// `torcho-os-sandbox` (item 84); exposes no mutation path back to the store.
#[derive(Serialize, Clone, Debug, PartialEq, Eq)]
pub struct ReadOnlyPermissionSnapshot(EffectivePermissionSnapshot);

impl ReadOnlyPermissionSnapshot {
    pub fn new(snapshot: EffectivePermissionSnapshot) -> Self {
        ReadOnlyPermissionSnapshot(snapshot)
    }

    pub fn get(&self) -> &EffectivePermissionSnapshot {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    fn keys_of(value: &Value, into: &mut Vec<String>) {
        match value {
            Value::Object(fields) => {
                for (key, field) in fields {
                    into.push(key.clone());
                    keys_of(field, into);
                }
            }
            Value::Array(items) => items.iter().for_each(|item| keys_of(item, into)),
            _ => {}
        }
    }

    fn keys<T: Serialize>(value: &T) -> Vec<String> {
        let mut keys = Vec::new();
        keys_of(&serde_json::to_value(value).expect("serializes"), &mut keys);
        keys
    }

    #[test]
    fn no_run_field_outside_runs() {
        let repo = RepoRecord {
            repo_id: "0123456789abcdef01234569".into(),
            name: "torcho-core".into(),
            common_dir: "/r/.git".into(),
            registered_ms: 1,
        };
        let workspace = WorkspaceRecord {
            workspace_id: "0123456789abcdef01234568".into(),
            generation: 3,
            repo_id: repo.repo_id.clone(),
            path: "/w/mussel".into(),
            branch: "gongshangzheng/child1".into(),
            created_ms: 2,
            common_dir: repo.common_dir.clone(),
            name: "mussel".into(),
        };

        for (what, keys) in [
            ("repo", keys(&repo)),
            ("workspace", keys(&workspace)),
            (
                "workspace file",
                keys(&WorkspaceFile {
                    repos: BTreeMap::from([(repo.repo_id.clone(), repo.clone())]),
                    workspaces: BTreeMap::from([(workspace.workspace_id.clone(), workspace.clone())]),
                }),
            ),
        ] {
            for key in keys {
                assert!(
                    !key.to_ascii_lowercase().contains("run"),
                    "{what} carries a run-shaped field {key:?}; the run reference belongs on the Run record"
                );
            }
        }
    }
}
