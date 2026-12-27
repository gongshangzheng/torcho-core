//! `~/.config/torcho/config.toml` peer declarations and cross-machine logical
//! policy digests (`roles.json` and `.torcho/provisioning.toml`).
//!
//! Host-local absolute paths and `coordinator.token` are excluded from both
//! digest calculation and peer sync payloads.

use crate::orchestration::authority::{PermissionTier, is_global_deny_action, permission_denied_error};
use crate::orchestration::provisioning::config::{REPO_CONFIG_REL_PATH, parse_repo_config};
use crate::orchestration::role_config::templates::RoleTemplateJson;
use crate::rpc::RpcError;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};

pub const CONFIG_FILE_NAME: &str = "config.toml";
pub const KIND_INVALID_CONFIG: &str = "invalid_config";
pub const KIND_CONFIG_DRIFT: &str = "config_drift";
pub const SLOT_USER_ROLES_JSON: &str = "user_roles_json";
pub const SLOT_REPO_ROLES_JSON: &str = "repo_roles_json";
pub const SLOT_REPO_PROVISIONING_TOML: &str = "repo_provisioning_toml";
pub const SYNC_HINT: &str = "run `torcho config sync` to align roles.json and provisioning.toml across peers";

const ALLOWED_SLOTS: &[&str] = &[SLOT_USER_ROLES_JSON, SLOT_REPO_ROLES_JSON, SLOT_REPO_PROVISIONING_TOML];

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TorchoConfig {
    /// Peer host names reusing Torcho/Orca machine identifiers.
    #[serde(default)]
    pub peers: Vec<String>,
    /// Experimental switches, all off by default.
    #[serde(default)]
    pub experimental: ExperimentalConfig,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExperimentalConfig {
    /// Reuse an Idle agent holding a Leased worktree when its write scope
    /// covers the task; off means every dispatch creates a new agent.
    #[serde(default)]
    pub reuse_idle_agent_by_write_scope: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyDigestSummary {
    pub digest: String,
    pub slot_digests: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PolicyBundle {
    pub digest: String,
    pub slot_digests: BTreeMap<String, String>,
    pub slots: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DriftReport {
    pub peer: String,
    pub local_digest: String,
    pub remote_digest: String,
    pub differing_slots: Vec<String>,
}

pub fn torcho_config_dir(xdg_config_home: Option<&Path>, home: Option<&Path>) -> Option<PathBuf> {
    let root = xdg_config_home
        .filter(|path| !path.as_os_str().is_empty())
        .map(Path::to_path_buf)
        .or_else(|| home.filter(|path| !path.as_os_str().is_empty()).map(|home| home.join(".config")))?;
    Some(root.join("torcho"))
}

pub fn torcho_config_path(xdg_config_home: Option<&Path>, home: Option<&Path>) -> Option<PathBuf> {
    torcho_config_dir(xdg_config_home, home).map(|dir| dir.join(CONFIG_FILE_NAME))
}

pub fn user_roles_path(config_dir: &Path) -> PathBuf {
    match config_dir.parent() {
        Some(base) => base.join("torcho-core").join("templates").join("roles.json"),
        None => config_dir.join("torcho-core").join("templates").join("roles.json"),
    }
}

pub fn repo_roles_path(checkout: &Path) -> PathBuf {
    checkout.join(".torcho").join("config").join("roles.json")
}

pub fn repo_provisioning_path(checkout: &Path) -> PathBuf {
    checkout.join(REPO_CONFIG_REL_PATH)
}

pub fn validate_peer_name(name: &str) -> Result<(), RpcError> {
    let trimmed = name.trim();
    if trimmed.is_empty()
        || trimmed != name
        || trimmed.starts_with('-')
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || trimmed.chars().any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(RpcError::new(
            KIND_INVALID_CONFIG,
            format!("invalid peer name {name:?}"),
            "use a plain Torcho/Orca host identifier with no whitespace, slashes, or leading '-'",
        ));
    }
    Ok(())
}

pub fn parse_torcho_config(toml_text: &str) -> Result<TorchoConfig, RpcError> {
    let config: TorchoConfig = toml::from_str(toml_text).map_err(|error| {
        RpcError::new(
            KIND_INVALID_CONFIG,
            format!("invalid torcho {CONFIG_FILE_NAME}: {error}"),
            "only `peers` and `[experimental]` switches are allowed in ~/.config/torcho/config.toml",
        )
    })?;
    let mut seen = BTreeSet::new();
    for peer in &config.peers {
        validate_peer_name(peer)?;
        if !seen.insert(peer.as_str()) {
            return Err(RpcError::new(
                KIND_INVALID_CONFIG,
                format!("duplicate peer {peer:?} in torcho {CONFIG_FILE_NAME}"),
                "list each peer once in `peers`",
            ));
        }
    }
    Ok(config)
}

pub fn load_torcho_config(path: &Path) -> Result<TorchoConfig, RpcError> {
    match std::fs::read_to_string(path) {
        Ok(text) => parse_torcho_config(&text),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(TorchoConfig::default()),
        Err(error) => Err(RpcError::new(
            KIND_INVALID_CONFIG,
            format!("cannot read {}: {error}", path.display()),
            "check file permissions on ~/.config/torcho/config.toml",
        )),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes).iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn overall_digest(slot_digests: &BTreeMap<String, String>) -> String {
    let bytes = serde_json::to_vec(slot_digests).expect("BTreeMap<String, String> serializes");
    sha256_hex(&bytes)
}

fn normalize_roles_json(text: &str, label: &str) -> Result<(String, String), RpcError> {
    let mut entries: Vec<RoleTemplateJson> = serde_json::from_str(text).map_err(|error| {
        RpcError::new(
            KIND_INVALID_CONFIG,
            format!("{label}: invalid roles.json schema: {error}"),
            "use valid roles.json entries with only name, permissions, and optional identity_prompt",
        )
    })?;
    for entry in &mut entries {
        if entry.name.trim().is_empty() {
            return Err(RpcError::new(
                KIND_INVALID_CONFIG,
                format!("{label}: role name must be non-blank"),
                "set a non-empty name for every role entry",
            ));
        }
        for (action, tier) in &entry.permissions.rules {
            if action.trim().is_empty() {
                return Err(RpcError::new(
                    KIND_INVALID_CONFIG,
                    format!("{label}: permission action must be non-blank"),
                    "remove blank permission action keys from roles.json",
                ));
            }
            if is_global_deny_action(action) && *tier != PermissionTier::Deny {
                return Err(permission_denied_error(format!(
                    "{label}: global deny redline {action:?} cannot be set to {tier:?}"
                )));
            }
        }
        entry.permissions.extends.sort();
    }
    entries.sort_by(|left, right| left.name.cmp(&right.name));
    let canonical = serde_json::to_vec(&entries).expect("RoleTemplateJson serializes");
    let mut pretty = serde_json::to_string_pretty(&entries).expect("RoleTemplateJson serializes");
    pretty.push('\n');
    Ok((sha256_hex(&canonical), pretty))
}

fn normalize_provisioning_toml(text: &str, label: &str) -> Result<(String, String), RpcError> {
    let parsed = parse_repo_config(text)
        .map_err(|error| RpcError::new(KIND_INVALID_CONFIG, format!("{label}: {}", error.message), error.hint))?;
    let canonical = serde_json::to_vec(&parsed).expect("RepoProvisioningConfig serializes");
    let normalized_text = if text.ends_with('\n') { text.to_string() } else { format!("{text}\n") };
    Ok((sha256_hex(&canonical), normalized_text))
}

fn read_optional_file(path: &Path) -> Result<Option<String>, RpcError> {
    match std::fs::symlink_metadata(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(RpcError::new(
            KIND_INVALID_CONFIG,
            format!("cannot inspect {}: {error}", path.display()),
            "check path permissions and retry",
        )),
        Ok(meta) if meta.file_type().is_symlink() => Err(RpcError::new(
            KIND_INVALID_CONFIG,
            format!("{} is a symlink; refusing to read policy config through a symlink", path.display()),
            "replace it with a regular file or manage it explicitly",
        )),
        Ok(_) => std::fs::read_to_string(path).map(Some).map_err(|error| {
            RpcError::new(
                KIND_INVALID_CONFIG,
                format!("cannot read {}: {error}", path.display()),
                "check file permissions and retry",
            )
        }),
    }
}

/// Builds a canonical logical policy bundle for the selected scope.
/// Never reads `coordinator.token` or host-local `config.toml` paths.
pub fn collect_policy_bundle(config_dir: Option<&Path>, checkout: Option<&Path>) -> Result<PolicyBundle, RpcError> {
    let mut slot_digests = BTreeMap::new();
    let mut slots = BTreeMap::new();

    if let Some(dir) = config_dir {
        let path = user_roles_path(dir);
        if let Some(text) = read_optional_file(&path)? {
            let (digest, content) = normalize_roles_json(&text, &path.display().to_string())?;
            slot_digests.insert(SLOT_USER_ROLES_JSON.to_string(), digest);
            slots.insert(SLOT_USER_ROLES_JSON.to_string(), content);
        }
    }

    if let Some(root) = checkout {
        let roles_path = repo_roles_path(root);
        if let Some(text) = read_optional_file(&roles_path)? {
            let (digest, content) = normalize_roles_json(&text, &roles_path.display().to_string())?;
            slot_digests.insert(SLOT_REPO_ROLES_JSON.to_string(), digest);
            slots.insert(SLOT_REPO_ROLES_JSON.to_string(), content);
        }
        let prov_path = repo_provisioning_path(root);
        if let Some(text) = read_optional_file(&prov_path)? {
            let (digest, content) = normalize_provisioning_toml(&text, &prov_path.display().to_string())?;
            slot_digests.insert(SLOT_REPO_PROVISIONING_TOML.to_string(), digest);
            slots.insert(SLOT_REPO_PROVISIONING_TOML.to_string(), content);
        }
    }

    let digest = overall_digest(&slot_digests);
    Ok(PolicyBundle { digest, slot_digests, slots })
}

impl PolicyBundle {
    pub fn summary(&self) -> PolicyDigestSummary {
        PolicyDigestSummary { digest: self.digest.clone(), slot_digests: self.slot_digests.clone() }
    }

    /// Re-validates every slot name, schema, redline, and digest integrity on receipt.
    pub fn validate(&self, allow_repo_slots: bool) -> Result<PolicyBundle, RpcError> {
        let mut slot_digests = BTreeMap::new();
        let mut slots = BTreeMap::new();
        for (slot, content) in &self.slots {
            if slot.contains("coordinator.token") || !ALLOWED_SLOTS.contains(&slot.as_str()) {
                return Err(RpcError::new(
                    KIND_INVALID_CONFIG,
                    format!("disallowed policy bundle slot {slot:?}"),
                    "only logical roles.json and provisioning.toml slots may be synced; coordinator.token and absolute paths are forbidden",
                ));
            }
            if !allow_repo_slots && slot != SLOT_USER_ROLES_JSON {
                return Err(RpcError::new(
                    KIND_INVALID_CONFIG,
                    format!("repo slot {slot:?} requires --checkout on the receiver"),
                    "pass --remote-checkout <path> when syncing repo-level policy configs",
                ));
            }
            let (digest, normalized) = match slot.as_str() {
                SLOT_USER_ROLES_JSON | SLOT_REPO_ROLES_JSON => normalize_roles_json(content, slot)?,
                SLOT_REPO_PROVISIONING_TOML => normalize_provisioning_toml(content, slot)?,
                _ => unreachable!("checked ALLOWED_SLOTS above"),
            };
            slot_digests.insert(slot.clone(), digest);
            slots.insert(slot.clone(), normalized);
        }
        for key in self.slot_digests.keys() {
            if !self.slots.contains_key(key) {
                return Err(RpcError::new(
                    KIND_INVALID_CONFIG,
                    format!("policy bundle lists digest for missing slot {key:?}"),
                    "regenerate the bundle with `torcho config sync`",
                ));
            }
        }
        if slot_digests != self.slot_digests {
            return Err(RpcError::new(
                KIND_INVALID_CONFIG,
                "policy bundle slot digest mismatch",
                "regenerate the bundle with `torcho config sync`",
            ));
        }
        let digest = overall_digest(&slot_digests);
        if digest != self.digest {
            return Err(RpcError::new(
                KIND_INVALID_CONFIG,
                format!("policy bundle overall digest mismatch (expected {}, computed {digest})", self.digest),
                "regenerate the bundle with `torcho config sync`",
            ));
        }
        Ok(PolicyBundle { digest, slot_digests, slots })
    }
}

pub fn diff_digests(local: &PolicyDigestSummary, remote: &PolicyDigestSummary, peer: &str) -> Option<DriftReport> {
    if local == remote {
        return None;
    }
    let mut keys = BTreeSet::new();
    keys.extend(local.slot_digests.keys().cloned());
    keys.extend(remote.slot_digests.keys().cloned());
    let differing_slots: Vec<String> =
        keys.into_iter().filter(|key| local.slot_digests.get(key) != remote.slot_digests.get(key)).collect();
    Some(DriftReport {
        peer: peer.to_string(),
        local_digest: local.digest.clone(),
        remote_digest: remote.digest.clone(),
        differing_slots,
    })
}

/// Fail-closed gate for cross-machine policy-dependent commands.
pub fn check_peer_digest_match(
    local: &PolicyDigestSummary,
    remote: &PolicyDigestSummary,
    peer: &str,
) -> Result<(), RpcError> {
    if let Some(report) = diff_digests(local, remote, peer) {
        let slots = if report.differing_slots.is_empty() {
            "overall".to_string()
        } else {
            report.differing_slots.join(", ")
        };
        return Err(RpcError::new(
            KIND_CONFIG_DRIFT,
            format!(
                "policy config drift against peer {peer:?} in [{slots}] (local={}, remote={})",
                &report.local_digest[..report.local_digest.len().min(12)],
                &report.remote_digest[..report.remote_digest.len().min(12)],
            ),
            SYNC_HINT,
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    static SEQ: AtomicU32 = AtomicU32::new(0);

    fn temp_dir(label: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "torcho-orch-config-test-{}-{}-{label}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn parse_torcho_config_validates_peers_and_rejects_unknown_fields() {
        let parsed = parse_torcho_config("peers = [\"rohan\", \"gondor\"]\n").unwrap();
        assert_eq!(parsed.peers, vec!["rohan", "gondor"]);
        assert!(parse_torcho_config("extra = true\n").is_err());
        assert!(parse_torcho_config("peers = [\"-bad\"]\n").is_err());
        assert!(parse_torcho_config("peers = [\"a/b\"]\n").is_err());
        assert!(parse_torcho_config("peers = [\"rohan\", \"rohan\"]\n").is_err());
    }

    #[test]
    fn experimental_switch_defaults_off_and_loads_under_deny_unknown_fields() {
        let default = parse_torcho_config("peers = []\n").unwrap();
        assert!(!default.experimental.reuse_idle_agent_by_write_scope);
        let enabled = parse_torcho_config("[experimental]\nreuse_idle_agent_by_write_scope = true\n").unwrap();
        assert!(enabled.experimental.reuse_idle_agent_by_write_scope);
        let disabled = parse_torcho_config("[experimental]\nreuse_idle_agent_by_write_scope = false\n").unwrap();
        assert!(!disabled.experimental.reuse_idle_agent_by_write_scope);
        assert!(parse_torcho_config("[experimental]\nunknown_switch = true\n").is_err());
    }

    #[test]
    fn logical_digest_ignores_formatting_paths_and_coordinator_token() {
        let a = temp_dir("a");
        let b = temp_dir("b");
        let (cfg_a, cfg_b) = (a.join("cfg"), b.join("cfg"));
        let (repo_a, repo_b) = (a.join("repo-alpha"), b.join("repo-beta"));
        std::fs::create_dir_all(&cfg_a).unwrap();
        std::fs::create_dir_all(&cfg_b).unwrap();
        std::fs::create_dir_all(repo_a.join(".torcho")).unwrap();
        std::fs::create_dir_all(repo_b.join(".torcho")).unwrap();

        std::fs::write(cfg_a.join("coordinator.token"), "secret-a\n").unwrap();
        std::fs::write(cfg_b.join("coordinator.token"), "secret-b\n").unwrap();
        std::fs::write(cfg_a.join("config.toml"), "peers = [\"peer-1\"]\n").unwrap();
        std::fs::write(cfg_b.join("config.toml"), "peers = [\"peer-2\"]\n").unwrap();

        std::fs::create_dir_all(a.join("torcho-core/templates")).unwrap();
        std::fs::create_dir_all(b.join("torcho-core/templates")).unwrap();
        std::fs::write(
            a.join("torcho-core/templates/roles.json"),
            r#"[{"name":"B","permissions":{"rules":{"repo:read":"allow"}}},{"name":"A","permissions":{"extends":["Verifier","Executor"],"rules":{"test:run":"allow"}}}]"#,
        )
        .unwrap();
        std::fs::write(
            b.join("torcho-core/templates/roles.json"),
            "[\n  {\"name\":\"A\",\"permissions\":{\"extends\":[\"Executor\",\"Verifier\"],\"rules\":{\"test:run\":\"allow\"}}},\n  {\"name\":\"B\",\"permissions\":{\"rules\":{\"repo:read\":\"allow\"}}}\n]\n",
        )
        .unwrap();
        std::fs::write(repo_a.join(".torcho/provisioning.toml"), "version = 1\n[checkout]\nmode = \"full\"\n")
            .unwrap();
        std::fs::write(
            repo_b.join(".torcho/provisioning.toml"),
            "# peer comment\nversion = 1\n\n[checkout]\nmode = \"full\"\n",
        )
        .unwrap();

        let bundle_a = collect_policy_bundle(Some(&cfg_a), Some(&repo_a)).unwrap();
        let bundle_b = collect_policy_bundle(Some(&cfg_b), Some(&repo_b)).unwrap();
        assert_eq!(bundle_a.digest, bundle_b.digest);
        assert_eq!(bundle_a.slot_digests, bundle_b.slot_digests);
        assert!(check_peer_digest_match(&bundle_a.summary(), &bundle_b.summary(), "rohan").is_ok());

        std::fs::write(repo_b.join(".torcho/provisioning.toml"), "version = 1\n[checkout]\nmode = \"sparse\"\n")
            .unwrap();
        let drifted = collect_policy_bundle(Some(&cfg_b), Some(&repo_b)).unwrap();
        let err = check_peer_digest_match(&bundle_a.summary(), &drifted.summary(), "rohan").unwrap_err();
        assert_eq!(err.kind, KIND_CONFIG_DRIFT);
        assert!(err.message.contains(SLOT_REPO_PROVISIONING_TOML));
        assert!(err.hint.contains("torcho config sync"));

        let _ = std::fs::remove_dir_all(a);
        let _ = std::fs::remove_dir_all(b);
    }

    #[test]
    fn bundle_validate_rejects_coordinator_token_and_tampered_digest() {
        let dir = temp_dir("bundle");
        let bundle = collect_policy_bundle(Some(&dir), None).unwrap();
        let mut with_token = bundle.clone();
        with_token.slots.insert("coordinator.token".into(), "secret".into());
        assert!(with_token.validate(true).is_err());

        let mut tampered = bundle;
        tampered.digest = "deadbeef".into();
        assert!(tampered.validate(true).is_err());
        let _ = std::fs::remove_dir_all(dir);
    }
}
