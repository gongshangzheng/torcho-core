//! Record shapes for the orchestration layer: repositories, workspaces, and
//! write leases. None of them references a run; the run side keeps that
//! reference, so a lost run cannot lock a workspace or hide a lease.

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
/// A lease outlives a slow heartbeat but not an abandoned one.
pub const LEASE_HEARTBEAT_MS: u64 = 15 * 60 * 1000;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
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

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum LeaseMode {
    Read,
    Write,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Verification {
    Active,
    Stale,
    Blocked,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct LeaseRecord {
    pub lease_id: String,
    /// New on every acquisition of the same workspace; a superseded one is refused.
    pub generation: u64,
    /// Hex SHA-256 of the write token. The token itself is never stored.
    pub capability_digest: String,
    pub workspace_id: String,
    pub path: String,
    pub terminal: String,
    pub pid: u32,
    /// The bound terminal's creation time, so a reused pid cannot pass for it.
    pub started_ms: u64,
    pub mode: LeaseMode,
    pub created_ms: u64,
    /// Renewal horizon: evidence for a person, never a verdict.
    pub expires_ms: u64,
    pub verification: Verification,
    /// Why it classifies as blocked, when it does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<String>,
}

/// The workspace file's on-disk shape.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct WorkspaceFile {
    pub repos: BTreeMap<String, RepoRecord>,
    pub workspaces: BTreeMap<String, WorkspaceRecord>,
}

/// The lease file's on-disk shape.
#[derive(Serialize, Deserialize, Default, Clone, Debug, PartialEq)]
pub struct LeaseFile {
    pub leases: BTreeMap<String, LeaseRecord>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub generations: BTreeMap<String, u64>,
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

/// Node waiting reason for privileged intervention; `needs_human` is disallowed
/// by the 2d3a35f contract so callers must record `needs_authority`.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum WaitReason {
    NeedsAuthority,
}

impl WaitReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            WaitReason::NeedsAuthority => "needs_authority",
        }
    }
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

    fn sample_lease() -> LeaseRecord {
        LeaseRecord {
            lease_id: "0123456789abcdef01234567".into(),
            generation: 1,
            capability_digest: "00".repeat(32),
            workspace_id: "0123456789abcdef01234568".into(),
            path: "/w/mussel".into(),
            terminal: "t7".into(),
            pid: 42,
            started_ms: 1,
            mode: LeaseMode::Write,
            created_ms: 2,
            expires_ms: 3,
            verification: Verification::Blocked,
            blocked: Some("its holder is gone".into()),
        }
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
        let lease = sample_lease();

        for (what, keys) in [
            ("repo", keys(&repo)),
            ("workspace", keys(&workspace)),
            ("lease", keys(&lease)),
            (
                "workspace file",
                keys(&WorkspaceFile {
                    repos: BTreeMap::from([(repo.repo_id.clone(), repo.clone())]),
                    workspaces: BTreeMap::from([(workspace.workspace_id.clone(), workspace.clone())]),
                }),
            ),
            (
                "lease file",
                keys(&LeaseFile {
                    leases: BTreeMap::from([(lease.lease_id.clone(), lease.clone())]),
                    generations: BTreeMap::new(),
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

    #[test]
    fn a_record_round_trips_through_json() {
        let lease = sample_lease();
        let text = serde_json::to_vec(&lease).expect("serializes");
        assert_eq!(serde_json::from_slice::<LeaseRecord>(&text).expect("parses"), lease);
        assert!(!String::from_utf8_lossy(&text).contains("run"));
    }
}
