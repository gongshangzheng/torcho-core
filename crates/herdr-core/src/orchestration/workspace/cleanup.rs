//! Explicit, authorized cleanup of external `per-task` output directories.
//!
//! Deleting a worktree never deletes shared roots or `per-task` outputs. An
//! explicit cleanup call succeeds only after verifying: (1) physical child
//! containment under `base_path` disjoint from protected shared roots, (2) a
//! versioned CAS check showing zero `EvidenceRecord` / `ArtifactRef`
//! references, (3) an explicit versioned retention policy allowing discard,
//! and (4) a valid, unrevoked, unexpired HMAC-SHA256 `DiscardAuthorization`
//! bound to the exact output target and versions. Refusals requiring
//! privileged approval carry `WaitReason::NeedsAuthority`.

use crate::orchestration::provisioning::validate_partition_key;
use crate::orchestration::types::{PerTaskOutputRecord, WaitReason};
use crate::orchestration::workspace::Table;
use crate::platform::fs_link::{self, EntryKind};
use crate::rpc::RpcError;
use aws_lc_rs::hmac;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

pub const OUTPUT_CLEANUP_AUDIT_FILE: &str = "output-cleanup-audit.jsonl";

pub const KIND_CLEANUP_TARGET_INVALID: &str = "cleanup_target_invalid";
pub const KIND_OUTPUT_NOT_FOUND: &str = "output_not_found";
pub const KIND_CLEANUP_CAS_CONFLICT: &str = "cleanup_cas_conflict";
pub const KIND_OUTPUT_REFERENCED: &str = "output_referenced";
pub const KIND_RETENTION_POLICY_DENIED: &str = "retention_policy_denied";
pub const KIND_AUTHORIZATION_MISSING: &str = "discard_authorization_missing";
pub const KIND_AUTHORIZATION_REVOKED: &str = "discard_authorization_revoked";
pub const KIND_AUTHORIZATION_EXPIRED: &str = "discard_authorization_expired";
pub const KIND_AUTHORIZATION_MISMATCH: &str = "discard_authorization_mismatch";
pub const KIND_AUTHORIZATION_INVALID: &str = "discard_authorization_invalid";
pub const KIND_OUTPUT_ACTIVELY_HELD: &str = "output_actively_held";

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct EvidenceRef {
    pub id: String,
    pub output_path: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ArtifactRef {
    pub id: String,
    pub output_path: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct OutputReferenceState {
    pub cas_version: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub evidence_refs: Vec<EvidenceRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artifact_refs: Vec<ArtifactRef>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionPolicy {
    pub version: u32,
    pub allow_explicit_discard: bool,
    pub label: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DiscardAuthorization {
    pub authorization_id: String,
    pub output_path: String,
    pub base_path: String,
    pub partition_key: String,
    pub worktree_uuid: String,
    pub generation: u64,
    pub policy_version: u32,
    pub cas_version: u64,
    pub issued_by: String,
    pub issued_ms: u64,
    pub expires_ms: u64,
    #[serde(default)]
    pub revoked: bool,
    pub signature_hex: String,
}

#[derive(Clone, Debug)]
pub struct CleanupOutputRequest {
    pub target: PerTaskOutputRecord,
    pub expected_cas_version: u64,
    pub reference_state: OutputReferenceState,
    pub retention_policy: Option<RetentionPolicy>,
    pub authorization: Option<DiscardAuthorization>,
    pub signing_key: Vec<u8>,
    pub now_ms: u64,
    pub audit_dir: Option<PathBuf>,
    pub shared_roots_to_protect: Vec<PathBuf>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CleanupOutputReceipt {
    pub authorization_id: String,
    pub output_path: String,
    pub base_path: String,
    pub partition_key: String,
    pub worktree_uuid: String,
    pub generation: u64,
    pub policy_version: u32,
    pub cas_version: u64,
    pub issued_by: String,
    pub removed_ms: u64,
    pub audit_path: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum OutputCleanupAuditEvent {
    Attempt {
        authorization_id: String,
        output_path: String,
        worktree_uuid: String,
        generation: u64,
        partition_key: String,
        policy_version: u32,
        cas_version: u64,
        issued_by: String,
        ms: u64,
    },
    Result {
        authorization_id: String,
        output_path: String,
        worktree_uuid: String,
        generation: u64,
        partition_key: String,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        ms: u64,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CleanupOutputError {
    pub kind: &'static str,
    pub message: String,
    pub hint: String,
    pub wait_reason: Option<WaitReason>,
}

impl CleanupOutputError {
    fn new(kind: &'static str, message: impl Into<String>, hint: impl Into<String>) -> Self {
        Self { kind, message: message.into(), hint: hint.into(), wait_reason: None }
    }

    fn needs_authority(kind: &'static str, message: impl Into<String>, hint: impl Into<String>) -> Self {
        Self { kind, message: message.into(), hint: hint.into(), wait_reason: Some(WaitReason::NeedsAuthority) }
    }

    pub fn into_rpc_error(self) -> RpcError {
        let message = match self.wait_reason {
            Some(reason) => format!("{} (wait_reason={})", self.message, reason.as_str()),
            None => self.message,
        };
        RpcError::new(self.kind, message, self.hint)
    }
}

impl From<CleanupOutputError> for RpcError {
    fn from(value: CleanupOutputError) -> Self {
        value.into_rpc_error()
    }
}

fn canonical_payload_for_auth(auth: &DiscardAuthorization) -> Vec<u8> {
    let fields = [
        "torcho-discard-authorization-v1",
        &auth.authorization_id,
        &auth.output_path,
        &auth.base_path,
        &auth.partition_key,
        &auth.worktree_uuid,
        &auth.generation.to_string(),
        &auth.policy_version.to_string(),
        &auth.cas_version.to_string(),
        &auth.issued_by,
        &auth.issued_ms.to_string(),
        &auth.expires_ms.to_string(),
        if auth.revoked { "1" } else { "0" },
    ];
    let mut out = Vec::new();
    for field in fields {
        let bytes = field.as_bytes();
        out.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
        out.extend_from_slice(bytes);
    }
    out
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

fn decode_hex(hex: &str) -> Option<Vec<u8>> {
    if !hex.len().is_multiple_of(2) || hex.is_empty() {
        return None;
    }
    let bytes = hex.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        let text = std::str::from_utf8(pair).ok()?;
        out.push(u8::from_str_radix(text, 16).ok()?);
    }
    Some(out)
}

/// Signs a `DiscardAuthorization` in place using HMAC-SHA256 over its
/// length-prefixed canonical payload.
pub fn sign_discard_authorization(auth: &mut DiscardAuthorization, signing_key: &[u8]) {
    let key = hmac::Key::new(hmac::HMAC_SHA256, signing_key);
    let payload = canonical_payload_for_auth(auth);
    let tag = hmac::sign(&key, &payload);
    auth.signature_hex = encode_hex(tag.as_ref());
}

/// Verifies a `DiscardAuthorization`'s HMAC-SHA256 signature using constant-time
/// comparison.
pub fn verify_discard_authorization(auth: &DiscardAuthorization, signing_key: &[u8]) -> bool {
    if signing_key.is_empty() {
        return false;
    }
    let Some(sig_bytes) = decode_hex(&auth.signature_hex) else {
        return false;
    };
    let key = hmac::Key::new(hmac::HMAC_SHA256, signing_key);
    let payload = canonical_payload_for_auth(auth);
    hmac::verify(&key, &payload, &sig_bytes).is_ok()
}

fn append_audit_event(path: &Path, event: &OutputCleanupAuditEvent) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut line = serde_json::to_vec(event)?;
    line.push(b'\n');
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    file.write_all(&line)?;
    file.sync_all()
}

fn paths_overlap(a: &Path, b: &Path) -> bool {
    a == b || a.starts_with(b) || b.starts_with(a)
}

fn canonical_or_self(path: &Path) -> PathBuf {
    fs_link::resolve_physical_ancestor(path).unwrap_or_else(|_| path.to_path_buf())
}

fn validate_target_directory(
    target: &PerTaskOutputRecord,
    shared_roots_to_protect: &[PathBuf],
) -> Result<(PathBuf, PathBuf), CleanupOutputError> {
    validate_partition_key(&target.partition_key).map_err(|e| {
        CleanupOutputError::new(
            KIND_CLEANUP_TARGET_INVALID,
            format!("invalid per-task partition key {:?}: {}", target.partition_key, e.message),
            "provide a valid partition key matching ^[A-Za-z0-9][A-Za-z0-9._-]*$",
        )
    })?;

    let base_raw = Path::new(&target.base_path);
    let output_raw = Path::new(&target.output_path);
    if !base_raw.is_absolute() || !output_raw.is_absolute() {
        return Err(CleanupOutputError::new(
            KIND_CLEANUP_TARGET_INVALID,
            "per-task cleanup base_path and output_path must be absolute paths",
            "pass the recorded canonical PerTaskOutputRecord paths",
        ));
    }

    let inspection = fs_link::inspect_link(output_raw).map_err(|e| {
        CleanupOutputError::new(
            KIND_CLEANUP_TARGET_INVALID,
            format!("cannot inspect per-task output {}: {e}", output_raw.display()),
            "verify directory permissions and path validity",
        )
    })?;
    match inspection.kind {
        EntryKind::Missing => {
            return Err(CleanupOutputError::new(
                KIND_OUTPUT_NOT_FOUND,
                format!("per-task output directory {} does not exist", output_raw.display()),
                "verify the output path before retrying cleanup",
            ));
        }
        EntryKind::Directory => {}
        other => {
            return Err(CleanupOutputError::new(
                KIND_CLEANUP_TARGET_INVALID,
                format!("refusing to delete non-directory per-task output {} (found {other})", output_raw.display()),
                "cleanup_per_task_output only removes real per-task output directories, never links or files",
            ));
        }
    }

    let canonical_base = fs_link::resolve_physical_ancestor(base_raw).map_err(|e| {
        CleanupOutputError::new(
            KIND_CLEANUP_TARGET_INVALID,
            format!("invalid per-task base_path {}: {e}", base_raw.display()),
            "check base_path containment before retrying cleanup",
        )
    })?;
    let canonical_output = fs_link::ensure_parent_within(&canonical_base, output_raw).map_err(|e| {
        CleanupOutputError::new(
            KIND_CLEANUP_TARGET_INVALID,
            format!("per-task output {} escapes base {}: {e}", output_raw.display(), canonical_base.display()),
            "only direct <base>/<run-id> child directories may be cleaned",
        )
    })?;
    let expected_child = canonical_base.join(&target.partition_key);
    if canonical_output != expected_child || canonical_output == canonical_base {
        return Err(CleanupOutputError::new(
            KIND_CLEANUP_TARGET_INVALID,
            format!(
                "per-task output {} does not match expected child {}",
                canonical_output.display(),
                expected_child.display()
            ),
            "only the exact <base>/<partition_key> directory may be cleaned",
        ));
    }

    for protected in shared_roots_to_protect {
        let canonical_protected = fs_link::resolve_physical_ancestor(protected).map_err(|e| {
            CleanupOutputError::new(
                KIND_CLEANUP_TARGET_INVALID,
                format!("cannot resolve protected shared root {}: {e}", protected.display()),
                "fix the protected shared root path before retrying cleanup",
            )
        })?;
        if paths_overlap(&canonical_output, &canonical_protected) {
            return Err(CleanupOutputError::needs_authority(
                KIND_CLEANUP_TARGET_INVALID,
                format!(
                    "refusing to delete {} because it overlaps protected shared root {}",
                    canonical_output.display(),
                    canonical_protected.display()
                ),
                "shared roots are protected and never deleted by per-task cleanup",
            ));
        }
    }

    Ok((canonical_base, canonical_output))
}

fn check_references(canonical_output: &Path, req: &CleanupOutputRequest) -> Result<(), CleanupOutputError> {
    if req.reference_state.cas_version != req.expected_cas_version {
        return Err(CleanupOutputError::new(
            KIND_CLEANUP_CAS_CONFLICT,
            format!(
                "reference CAS version mismatch for {}: expected {}, observed {}",
                canonical_output.display(),
                req.expected_cas_version,
                req.reference_state.cas_version
            ),
            "re-read the current EvidenceRecord/ArtifactRef reference state and CAS version before retrying",
        ));
    }

    let mut blocking_refs = Vec::new();
    for ev in &req.reference_state.evidence_refs {
        let ref_path = canonical_or_self(Path::new(&ev.output_path));
        if paths_overlap(canonical_output, &ref_path) {
            blocking_refs.push(format!("EvidenceRecord {}", ev.id));
        }
    }
    for art in &req.reference_state.artifact_refs {
        let ref_path = canonical_or_self(Path::new(&art.output_path));
        if paths_overlap(canonical_output, &ref_path) {
            blocking_refs.push(format!("ArtifactRef {}", art.id));
        }
    }

    if !blocking_refs.is_empty() {
        return Err(CleanupOutputError::needs_authority(
            KIND_OUTPUT_REFERENCED,
            format!(
                "per-task output {} is still referenced by {}",
                canonical_output.display(),
                blocking_refs.join(", ")
            ),
            "wait until all EvidenceRecord and ArtifactRef references are cleared or escalate with waitReason=needs_authority",
        ));
    }
    Ok(())
}

fn check_policy(req: &CleanupOutputRequest) -> Result<&RetentionPolicy, CleanupOutputError> {
    let Some(policy) = req.retention_policy.as_ref() else {
        return Err(CleanupOutputError::needs_authority(
            KIND_RETENTION_POLICY_DENIED,
            format!("no retention policy supplied for per-task output {}", req.target.output_path),
            "supply an explicit versioned retention policy allowing discard and escalate with waitReason=needs_authority",
        ));
    };
    if policy.version == 0 || !policy.allow_explicit_discard {
        return Err(CleanupOutputError::needs_authority(
            KIND_RETENTION_POLICY_DENIED,
            format!("retention policy {:?} (v{}) does not authorize explicit discard", policy.label, policy.version),
            "obtain an approved versioned retention policy permitting explicit discard (waitReason=needs_authority)",
        ));
    }
    Ok(policy)
}

fn check_authorization<'a>(
    req: &'a CleanupOutputRequest,
    canonical_base: &Path,
    canonical_output: &Path,
    policy: &RetentionPolicy,
) -> Result<&'a DiscardAuthorization, CleanupOutputError> {
    let Some(auth) = req.authorization.as_ref() else {
        return Err(CleanupOutputError::needs_authority(
            KIND_AUTHORIZATION_MISSING,
            format!("missing DiscardAuthorization for per-task output {}", canonical_output.display()),
            "request a signed DiscardAuthorization from the authority owner (waitReason=needs_authority)",
        ));
    };
    if auth.revoked {
        return Err(CleanupOutputError::needs_authority(
            KIND_AUTHORIZATION_REVOKED,
            format!("DiscardAuthorization {} has been revoked", auth.authorization_id),
            "request a fresh unrevoked DiscardAuthorization from the authority owner (waitReason=needs_authority)",
        ));
    }
    if req.now_ms < auth.issued_ms || req.now_ms >= auth.expires_ms {
        return Err(CleanupOutputError::needs_authority(
            KIND_AUTHORIZATION_EXPIRED,
            format!(
                "DiscardAuthorization {} is expired or not yet valid (now_ms={}, valid={}..{})",
                auth.authorization_id, req.now_ms, auth.issued_ms, auth.expires_ms
            ),
            "request a fresh unexpired DiscardAuthorization from the authority owner (waitReason=needs_authority)",
        ));
    }

    let auth_base = canonical_or_self(Path::new(&auth.base_path));
    let auth_output = canonical_or_self(Path::new(&auth.output_path));
    if auth_output != canonical_output
        || auth_base != canonical_base
        || auth.partition_key != req.target.partition_key
        || auth.worktree_uuid != req.target.worktree_uuid
        || auth.generation != req.target.generation
        || auth.policy_version != policy.version
        || auth.cas_version != req.expected_cas_version
    {
        return Err(CleanupOutputError::needs_authority(
            KIND_AUTHORIZATION_MISMATCH,
            format!(
                "DiscardAuthorization {} scope does not match target output, generation, policy version, or CAS version",
                auth.authorization_id
            ),
            "issue a DiscardAuthorization scoped to the exact output path, worktree_uuid, generation, policy_version, and cas_version (waitReason=needs_authority)",
        ));
    }

    if !verify_discard_authorization(auth, &req.signing_key) {
        return Err(CleanupOutputError::needs_authority(
            KIND_AUTHORIZATION_INVALID,
            format!("DiscardAuthorization {} signature verification failed", auth.authorization_id),
            "provide a valid authority-signed DiscardAuthorization (waitReason=needs_authority)",
        ));
    }

    Ok(auth)
}

/// Removes a validated `per-task` output directory without following symlinks
/// or junctions into external targets.
fn remove_per_task_dir_safe(dir: &Path) -> io::Result<()> {
    let entries = std::fs::read_dir(dir)?;
    for entry in entries {
        let entry = entry?;
        let child = entry.path();
        match fs_link::inspect_link(&child).map_err(|e| io::Error::other(e.to_string()))?.kind {
            EntryKind::Link(_) => {
                fs_link::remove_link_only(&child).map_err(|e| io::Error::other(e.to_string()))?;
            }
            EntryKind::Directory => remove_per_task_dir_safe(&child)?,
            EntryKind::File | EntryKind::Other => std::fs::remove_file(&child)?,
            EntryKind::Missing => {}
        }
    }
    std::fs::remove_dir(dir)
}

/// Explicitly deletes one `per-task` output directory only when CAS-verified
/// zero `EvidenceRecord`/`ArtifactRef` references, an explicit versioned
/// retention policy, and a valid signed unexpired `DiscardAuthorization` are
/// all present. Writes durable audit events when `audit_dir` is configured.
pub fn cleanup_per_task_output(req: &CleanupOutputRequest) -> Result<CleanupOutputReceipt, CleanupOutputError> {
    let (canonical_base, canonical_output) = validate_target_directory(&req.target, &req.shared_roots_to_protect)?;
    check_references(&canonical_output, req)?;
    let policy = check_policy(req)?;
    let auth = check_authorization(req, &canonical_base, &canonical_output, policy)?;

    let audit_path = req.audit_dir.as_ref().map(|dir| dir.join(OUTPUT_CLEANUP_AUDIT_FILE));
    if let Some(path) = &audit_path {
        let attempt = OutputCleanupAuditEvent::Attempt {
            authorization_id: auth.authorization_id.clone(),
            output_path: canonical_output.to_string_lossy().into_owned(),
            worktree_uuid: req.target.worktree_uuid.clone(),
            generation: req.target.generation,
            partition_key: req.target.partition_key.clone(),
            policy_version: policy.version,
            cas_version: req.expected_cas_version,
            issued_by: auth.issued_by.clone(),
            ms: req.now_ms,
        };
        append_audit_event(path, &attempt).map_err(|e| {
            CleanupOutputError::new(
                KIND_CLEANUP_TARGET_INVALID,
                format!("cannot append cleanup audit event to {}: {e}", path.display()),
                "ensure the audit directory is writable before deleting per-task output",
            )
        })?;
    }

    let remove_res = remove_per_task_dir_safe(&canonical_output);
    if let Some(path) = &audit_path {
        let result_event = OutputCleanupAuditEvent::Result {
            authorization_id: auth.authorization_id.clone(),
            output_path: canonical_output.to_string_lossy().into_owned(),
            worktree_uuid: req.target.worktree_uuid.clone(),
            generation: req.target.generation,
            partition_key: req.target.partition_key.clone(),
            ok: remove_res.is_ok(),
            error: remove_res.as_ref().err().map(|e| e.to_string()),
            ms: req.now_ms,
        };
        let _ = append_audit_event(path, &result_event);
    }

    remove_res.map_err(|e| {
        CleanupOutputError::new(
            KIND_CLEANUP_TARGET_INVALID,
            format!("failed to remove per-task output {}: {e}", canonical_output.display()),
            "inspect directory permissions and retry cleanup",
        )
    })?;

    Ok(CleanupOutputReceipt {
        authorization_id: auth.authorization_id.clone(),
        output_path: canonical_output.to_string_lossy().into_owned(),
        base_path: canonical_base.to_string_lossy().into_owned(),
        partition_key: req.target.partition_key.clone(),
        worktree_uuid: req.target.worktree_uuid.clone(),
        generation: req.target.generation,
        policy_version: policy.version,
        cas_version: req.expected_cas_version,
        issued_by: auth.issued_by.clone(),
        removed_ms: req.now_ms,
        audit_path: audit_path.map(|p| p.to_string_lossy().into_owned()),
    })
}

/// Runs [`cleanup_per_task_output`] while also rejecting cleanup if an active
/// worktree in `table` still holds an exclusive agent binding for this output,
/// and removes the cleaned entry from backend `retained_outputs` / receipt state.
pub fn cleanup_per_task_output_in_table(
    table: &mut Table,
    req: &CleanupOutputRequest,
) -> Result<CleanupOutputReceipt, CleanupOutputError> {
    table.ensure_readable().map_err(|e| CleanupOutputError::new(KIND_CLEANUP_TARGET_INVALID, e.message, e.hint))?;
    if let Some(why) = &table.receipts_unreadable {
        return Err(CleanupOutputError::new(
            KIND_CLEANUP_TARGET_INVALID,
            format!("provisioning receipts cannot be read: {why}"),
            "inspect provisioning-receipts.json before cleaning outputs",
        ));
    }

    let canonical_target = canonical_or_self(Path::new(&req.target.output_path));
    if let Some(receipt) = table.receipts.get(&req.target.worktree_uuid)
        && let Some(holder) = &receipt.exclusive_holder
        && table.workspaces.contains_key(&req.target.worktree_uuid)
    {
        return Err(CleanupOutputError::needs_authority(
            KIND_OUTPUT_ACTIVELY_HELD,
            format!(
                "per-task output {} is bound to active holder (agent_uuid={}, worktree_uuid={}, generation={})",
                canonical_target.display(),
                holder.agent_uuid,
                holder.worktree_uuid,
                holder.generation
            ),
            "wait for the bound agent to exit and release its binding before cleaning output (waitReason=needs_authority)",
        ));
    }

    let receipt = cleanup_per_task_output(req)?;
    let key = receipt.output_path.clone();
    table.retained_outputs.remove(&key);
    if let Some(prov) = table.receipts.get_mut(&req.target.worktree_uuid) {
        prov.per_task_outputs.retain(|entry| canonical_or_self(Path::new(&entry.output_path)) != canonical_target);
    }
    if let Err(e) = table.persist_receipts_if_configured() {
        return Err(CleanupOutputError::new(KIND_CLEANUP_TARGET_INVALID, e.message, e.hint));
    }
    Ok(receipt)
}
