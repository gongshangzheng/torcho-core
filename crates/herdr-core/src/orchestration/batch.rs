//! Batch dispatch audit records, server-computed SHA-256 content fingerprints,
//! `(core_id, store_id, request_id)` idempotency lookup, and terminal-guarded
//! single-snapshot cleanup. Stores no credentials or bearer/holder tokens.

use crate::orchestration::core_store::{CoreStore, KIND_NOT_FOUND, KIND_RECOVERY_REQUIRED};
use crate::orchestration::identity::{digest_eq, hex_digest};
use crate::orchestration::roles::Role;
use crate::orchestration::run::valid_direct_task_id;
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::Path;

pub const BATCH_STATE_FILE: &str = "batches.json";
pub const BATCH_FORMAT_VERSION: u32 = 1;

pub const KIND_IDEMPOTENCY_CONFLICT: &str = "idempotency_conflict";
pub const KIND_BATCH_IN_PROGRESS: &str = "in_progress";
pub const KIND_BATCH_CLEANUP_BLOCKED: &str = "batch_cleanup_blocked";
pub const KIND_BATCH_NOT_FOUND: &str = KIND_NOT_FOUND;

fn validate_non_empty<'a>(field: &str, value: &'a str) -> Result<&'a str, RpcError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(RpcError::invalid_params(format!("{field} must not be empty")));
    }
    if trimmed.chars().any(char::is_control) {
        return Err(RpcError::invalid_params(format!("{field} must not contain control characters")));
    }
    Ok(trimmed)
}

fn normalize_opt(field: &str, value: Option<&str>) -> Result<Option<String>, RpcError> {
    match value {
        Some(raw) => Ok(Some(validate_non_empty(field, raw)?.to_string())),
        None => Ok(None),
    }
}

fn normalize_role(field: &str, value: Option<&str>) -> Result<Option<String>, RpcError> {
    match value {
        Some(raw) => {
            let trimmed = validate_non_empty(field, raw)?.to_ascii_lowercase();
            let parsed = Role::parse(&trimmed)?;
            Ok(Some(parsed.name().to_string()))
        }
        None => Ok(None),
    }
}

/// Scoped idempotency identity: `(core_id, store_id, request_id)`.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(deny_unknown_fields)]
pub struct BatchScopeKey {
    pub core_id: String,
    pub store_id: String,
    pub request_id: String,
}

impl BatchScopeKey {
    pub fn new(core_id: impl Into<String>, store_id: impl Into<String>, request_id: impl Into<String>) -> Self {
        Self { core_id: core_id.into(), store_id: store_id.into(), request_id: request_id.into() }
    }

    pub fn validate(&self) -> Result<Self, RpcError> {
        Ok(Self {
            core_id: validate_non_empty("core_id", &self.core_id)?.to_string(),
            store_id: validate_non_empty("store_id", &self.store_id)?.to_string(),
            request_id: validate_non_empty("request_id", &self.request_id)?.to_string(),
        })
    }

    /// Injective length-prefixed encoding safe for JSON object keys.
    pub fn storage_key(&self) -> String {
        format!("{}:{}:{}:{}:{}", self.core_id.len(), self.core_id, self.store_id.len(), self.store_id, self.request_id)
    }
}

/// Persistent task identity with separate namespaces for OpenSpec `orgId` and direct task keys.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(tag = "source", rename_all = "snake_case", deny_unknown_fields)]
pub enum BatchTaskIdentity {
    #[serde(rename = "openspec")]
    OpenSpec {
        change: String,
        org_id: String,
    },
    Direct {
        task_key: String,
    },
}

impl BatchTaskIdentity {
    pub fn normalize(&self) -> Result<Self, RpcError> {
        match self {
            BatchTaskIdentity::OpenSpec { change, org_id } => Ok(BatchTaskIdentity::OpenSpec {
                change: validate_non_empty("change", change)?.to_string(),
                org_id: validate_non_empty("org_id", org_id)?.to_string(),
            }),
            BatchTaskIdentity::Direct { task_key } => {
                let key = validate_non_empty("task_key", task_key)?;
                if !valid_direct_task_id(key) {
                    return Err(RpcError::invalid_params(format!(
                        "direct task_key {key:?} must be 1 to 128 ASCII bytes starting alphanumeric, then alphanumerics, dots, underscores, or hyphens"
                    )));
                }
                Ok(BatchTaskIdentity::Direct { task_key: key.to_string() })
            }
        }
    }

    pub fn change(&self) -> Option<&str> {
        match self {
            BatchTaskIdentity::OpenSpec { change, .. } => Some(change.as_str()),
            BatchTaskIdentity::Direct { .. } => None,
        }
    }

    pub fn display_key(&self) -> String {
        match self {
            BatchTaskIdentity::OpenSpec { change, org_id } => format!("openspec:{change}:id:{org_id}"),
            BatchTaskIdentity::Direct { task_key } => format!("direct:{task_key}"),
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BatchDefaults {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accept: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
}

impl BatchDefaults {
    fn normalize(&self) -> Result<Self, RpcError> {
        Ok(Self {
            role: normalize_role("defaults.role", self.role.as_deref())?,
            program: normalize_opt("defaults.program", self.program.as_deref())?,
            accept: normalize_opt("defaults.accept", self.accept.as_deref())?,
            worktree_uuid: normalize_opt("defaults.worktree_uuid", self.worktree_uuid.as_deref())?,
        })
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BatchItemOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accept: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
}

impl BatchItemOverride {
    fn normalize(&self, label: &str) -> Result<Self, RpcError> {
        Ok(Self {
            role: normalize_role(&format!("{label}.role"), self.role.as_deref())?,
            program: normalize_opt(&format!("{label}.program"), self.program.as_deref())?,
            accept: normalize_opt(&format!("{label}.accept"), self.accept.as_deref())?,
            worktree_uuid: normalize_opt(&format!("{label}.worktree_uuid"), self.worktree_uuid.as_deref())?,
        })
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct EffectiveItemConfig {
    pub role: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub program: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accept: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
}

impl EffectiveItemConfig {
    fn resolve(defaults: &BatchDefaults, overrides: &BatchItemOverride) -> Self {
        Self {
            role: overrides
                .role
                .clone()
                .or_else(|| defaults.role.clone())
                .unwrap_or_else(|| Role::Worker.name().to_string()),
            program: overrides.program.clone().or_else(|| defaults.program.clone()),
            accept: overrides.accept.clone().or_else(|| defaults.accept.clone()),
            worktree_uuid: overrides.worktree_uuid.clone().or_else(|| defaults.worktree_uuid.clone()),
        }
    }
}

/// Caller-supplied request fields used to derive the server-side fingerprint.
/// Deliberately omits `content_fingerprint` and rejects unknown fields.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BatchFingerprintItem {
    pub task: BatchTaskIdentity,
    #[serde(default)]
    pub overrides: BatchItemOverride,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BatchFingerprintInput {
    pub scope: BatchScopeKey,
    pub repo_id: String,
    #[serde(default)]
    pub changes: Vec<String>,
    #[serde(default)]
    pub defaults: BatchDefaults,
    pub items: Vec<BatchFingerprintItem>,
    #[serde(default)]
    pub source_sha256: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_digest: Option<String>,
}

#[derive(Serialize)]
struct CanonicalFingerprintItem {
    task: BatchTaskIdentity,
    overrides: BatchItemOverride,
    effective: EffectiveItemConfig,
}

#[derive(Serialize)]
struct CanonicalFingerprintPayload {
    core_id: String,
    store_id: String,
    repo_id: String,
    changes: Vec<String>,
    defaults: BatchDefaults,
    items: Vec<CanonicalFingerprintItem>,
    source_sha256: BTreeMap<String, String>,
    scope_digest: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NormalizedBatch {
    pub scope: BatchScopeKey,
    pub repo_id: String,
    pub changes: Vec<String>,
    pub defaults: BatchDefaults,
    pub items: Vec<(BatchTaskIdentity, BatchItemOverride, EffectiveItemConfig)>,
    pub source_sha256: BTreeMap<String, String>,
    pub scope_digest: Option<String>,
    content_fingerprint: String,
}

impl NormalizedBatch {
    pub fn content_fingerprint(&self) -> &str {
        &self.content_fingerprint
    }
}

/// Validates, canonicalizes, and computes the server-side SHA-256 `content_fingerprint`.
pub fn compute_content_fingerprint(input: &BatchFingerprintInput) -> Result<NormalizedBatch, RpcError> {
    let scope = input.scope.validate()?;
    let repo_id = validate_non_empty("repo_id", &input.repo_id)?.to_string();
    if input.items.is_empty() {
        return Err(RpcError::invalid_params("batch must contain at least one item"));
    }

    let defaults = input.defaults.normalize()?;
    let mut changes = BTreeSet::new();
    for change in &input.changes {
        changes.insert(validate_non_empty("changes", change)?.to_string());
    }

    let mut source_sha256 = BTreeMap::new();
    for (change, sha) in &input.source_sha256 {
        let key = validate_non_empty("source_sha256 key", change)?.to_string();
        let val = validate_non_empty("source_sha256 value", sha)?.to_ascii_lowercase();
        source_sha256.insert(key, val);
    }

    let scope_digest = match input.scope_digest.as_deref() {
        Some(raw) => Some(validate_non_empty("scope_digest", raw)?.to_ascii_lowercase()),
        None => None,
    };

    let mut seen = BTreeSet::new();
    let mut duplicates = Vec::new();
    let mut items = Vec::with_capacity(input.items.len());
    for entry in &input.items {
        let task = entry.task.normalize()?;
        if !seen.insert(task.clone()) {
            duplicates.push(task.display_key());
            continue;
        }
        if let Some(change) = task.change() {
            changes.insert(change.to_string());
        }
        let overrides = entry.overrides.normalize(&task.display_key())?;
        let effective = EffectiveItemConfig::resolve(&defaults, &overrides);
        items.push((task, overrides, effective));
    }
    if !duplicates.is_empty() {
        return Err(RpcError::invalid_params(format!("duplicate batch task selectors: {}", duplicates.join(", "))));
    }
    items.sort_by(|a, b| a.0.cmp(&b.0));

    let changes_vec: Vec<String> = changes.into_iter().collect();
    let canonical = CanonicalFingerprintPayload {
        core_id: scope.core_id.clone(),
        store_id: scope.store_id.clone(),
        repo_id: repo_id.clone(),
        changes: changes_vec.clone(),
        defaults: defaults.clone(),
        items: items
            .iter()
            .map(|(task, overrides, effective)| CanonicalFingerprintItem {
                task: task.clone(),
                overrides: overrides.clone(),
                effective: effective.clone(),
            })
            .collect(),
        source_sha256: source_sha256.clone(),
        scope_digest: scope_digest.clone(),
    };
    let bytes = serde_json::to_vec(&canonical)
        .map_err(|e| RpcError::internal(format!("cannot serialize canonical batch fingerprint payload: {e}")))?;
    let content_fingerprint = hex_digest(&bytes);

    Ok(NormalizedBatch {
        scope,
        repo_id,
        changes: changes_vec,
        defaults,
        items,
        source_sha256,
        scope_digest,
        content_fingerprint,
    })
}

/// Persisted batch lifecycle states. Pre-commit `refused` batches are never stored.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BatchStatus {
    InProgress,
    Started,
    Partial,
    Failed,
}

/// Per-item persisted dispatch outcome states.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BatchItemState {
    Pending,
    Started,
    Failed,
    Unknown,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BatchItem {
    pub task: BatchTaskIdentity,
    pub effective: EffectiveItemConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
    pub state: BatchItemState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// Committed batch audit record. `content_fingerprint` is private so callers
/// cannot overwrite the server-computed digest after construction.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BatchRecord {
    pub batch_id: String,
    pub scope: BatchScopeKey,
    pub repo_id: String,
    pub changes: Vec<String>,
    content_fingerprint: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub source_sha256: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_digest: Option<String>,
    pub status: BatchStatus,
    pub items: Vec<BatchItem>,
    pub created_ms: u64,
    pub updated_ms: u64,
}

impl BatchRecord {
    pub fn content_fingerprint(&self) -> &str {
        &self.content_fingerprint
    }

    pub fn request_id(&self) -> &str {
        &self.scope.request_id
    }

    pub fn core_id(&self) -> &str {
        &self.scope.core_id
    }

    pub fn store_id(&self) -> &str {
        &self.scope.store_id
    }

    pub fn recompute_status(&mut self, now_ms: u64) {
        let mut any_pending = false;
        let mut any_started = false;
        let mut all_started = !self.items.is_empty();
        for item in &self.items {
            match item.state {
                BatchItemState::Pending => {
                    any_pending = true;
                    all_started = false;
                }
                BatchItemState::Started => {
                    any_started = true;
                }
                BatchItemState::Failed | BatchItemState::Unknown => {
                    all_started = false;
                }
            }
        }
        self.status = if any_pending {
            BatchStatus::InProgress
        } else if all_started {
            BatchStatus::Started
        } else if any_started {
            BatchStatus::Partial
        } else {
            BatchStatus::Failed
        };
        self.updated_ms = now_ms;
    }

    pub fn record_item_outcome(
        &mut self,
        task: &BatchTaskIdentity,
        state: BatchItemState,
        attempt: Option<u32>,
        stage: Option<String>,
        reason: Option<String>,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        let item = self.items.iter_mut().find(|item| &item.task == task).ok_or_else(|| {
            RpcError::new(
                KIND_BATCH_NOT_FOUND,
                format!("batch item {} not found", task.display_key()),
                "check task identity",
            )
        })?;
        item.state = state;
        if attempt.is_some() {
            item.attempt = attempt;
        }
        item.stage = stage;
        item.reason = reason;
        self.recompute_status(now_ms);
        Ok(())
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BatchCommitItem {
    pub task: BatchTaskIdentity,
    #[serde(default)]
    pub overrides: BatchItemOverride,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
}

/// Input for Stage 1 atomic commit. Has no `content_fingerprint` field and
/// rejects unknown fields so callers cannot inject a digest or credentials.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BatchCommitInput {
    pub batch_id: String,
    pub scope: BatchScopeKey,
    pub repo_id: String,
    #[serde(default)]
    pub changes: Vec<String>,
    #[serde(default)]
    pub defaults: BatchDefaults,
    pub items: Vec<BatchCommitItem>,
    #[serde(default)]
    pub source_sha256: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_digest: Option<String>,
    pub now_ms: u64,
}

impl BatchCommitInput {
    pub fn fingerprint_input(&self) -> BatchFingerprintInput {
        BatchFingerprintInput {
            scope: self.scope.clone(),
            repo_id: self.repo_id.clone(),
            changes: self.changes.clone(),
            defaults: self.defaults.clone(),
            items: self
                .items
                .iter()
                .map(|i| BatchFingerprintItem { task: i.task.clone(), overrides: i.overrides.clone() })
                .collect(),
            source_sha256: self.source_sha256.clone(),
            scope_digest: self.scope_digest.clone(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IdempotencyLookup<'a> {
    Miss,
    Hit(&'a BatchRecord),
    InProgress(&'a BatchRecord),
    Conflict { existing_batch_id: String, existing_fingerprint: String, request_fingerprint: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommitOutcome {
    Committed(BatchRecord),
    Replayed(BatchRecord),
    InProgress(BatchRecord),
}

/// Paired idempotency index and audit records sharing one lifecycle and snapshot.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BatchTable {
    pub format_version: u32,
    #[serde(default)]
    pub idempotency: BTreeMap<String, String>,
    #[serde(default)]
    pub records: BTreeMap<String, BatchRecord>,
}

impl Default for BatchTable {
    fn default() -> Self {
        Self { format_version: BATCH_FORMAT_VERSION, idempotency: BTreeMap::new(), records: BTreeMap::new() }
    }
}

impl BatchTable {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.idempotency.is_empty() && self.records.is_empty()
    }

    /// Verifies exact 1:1 bijection between `idempotency` and `records` (no half-state).
    pub fn check_integrity(&self) -> Result<(), RpcError> {
        if self.format_version != BATCH_FORMAT_VERSION {
            return Err(RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!(
                    "batch store format_version {} does not match expected {BATCH_FORMAT_VERSION}",
                    self.format_version
                ),
                "inspect batch state before continuing",
            ));
        }
        for (storage_key, batch_id) in &self.idempotency {
            let record = self.records.get(batch_id).ok_or_else(|| {
                RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("idempotency entry {storage_key:?} references missing batch {batch_id}"),
                    "inspect batch store for half-state corruption",
                )
            })?;
            if record.scope.storage_key() != *storage_key {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("idempotency entry {storage_key:?} disagrees with batch {batch_id} scope"),
                    "inspect batch store for half-state corruption",
                ));
            }
        }
        for (batch_id, record) in &self.records {
            let storage_key = record.scope.storage_key();
            if self.idempotency.get(&storage_key).map(String::as_str) != Some(batch_id.as_str()) {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("batch record {batch_id} is missing matching idempotency entry"),
                    "inspect batch store for half-state corruption",
                ));
            }
        }
        Ok(())
    }

    pub fn load(dir: &Path) -> Result<Self, RpcError> {
        let path = dir.join(BATCH_STATE_FILE);
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Self::empty()),
            Err(e) => return Err(RpcError::internal(format!("cannot read {}: {e}", path.display()))),
        };
        let table: Self = serde_json::from_slice(&bytes).map_err(|e| {
            RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!("{} is corrupt or has unsupported fields: {e}", path.display()),
                "stop and inspect batch state file",
            )
        })?;
        table.check_integrity()?;
        Ok(table)
    }

    pub fn save(&self, dir: &Path) -> Result<(), RpcError> {
        self.check_integrity()?;
        std::fs::create_dir_all(dir)
            .map_err(|e| RpcError::internal(format!("cannot create {}: {e}", dir.display())))?;
        let path = dir.join(BATCH_STATE_FILE);
        let bytes = serde_json::to_vec_pretty(self)
            .map_err(|e| RpcError::internal(format!("cannot serialize batch state: {e}")))?;
        crate::paths::write_atomic(&path, &bytes)
            .map_err(|e| RpcError::internal(format!("cannot write {}: {e}", path.display())))?;
        crate::paths::sync_dir(Some(dir))
            .map_err(|e| RpcError::internal(format!("cannot sync {}: {e}", dir.display())))?;
        Ok(())
    }

    fn not_found_err(request_id: &str) -> RpcError {
        RpcError::new(
            KIND_BATCH_NOT_FOUND,
            format!("batch request_id {request_id} not found for this core/store"),
            "check request_id, core_id, and store_id",
        )
    }

    fn corrupt_ref_err(request_id: &str, batch_id: &str) -> RpcError {
        RpcError::new(
            KIND_RECOVERY_REQUIRED,
            format!("idempotency entry for request_id {request_id} references missing batch {batch_id}"),
            "inspect batch store for half-state corruption",
        )
    }

    fn resolve_key(&self, scope: &BatchScopeKey) -> Result<(String, String), RpcError> {
        let scope = scope.validate()?;
        let storage_key = scope.storage_key();
        let batch_id =
            self.idempotency.get(&storage_key).ok_or_else(|| Self::not_found_err(&scope.request_id))?.clone();
        let record = self.records.get(&batch_id).ok_or_else(|| Self::corrupt_ref_err(&scope.request_id, &batch_id))?;
        if record.scope != scope {
            return Err(Self::not_found_err(&scope.request_id));
        }
        Ok((storage_key, batch_id))
    }

    /// Evaluates `(core_id, store_id, request_id)` against existing records.
    /// Fingerprint mismatch is checked before `in_progress` so divergent payloads
    /// always surface `Conflict`.
    pub fn lookup(&self, scope: &BatchScopeKey, request_fingerprint: &str) -> Result<IdempotencyLookup<'_>, RpcError> {
        let scope = scope.validate()?;
        let Some(batch_id) = self.idempotency.get(&scope.storage_key()) else {
            return Ok(IdempotencyLookup::Miss);
        };
        let record = self.records.get(batch_id).ok_or_else(|| Self::corrupt_ref_err(&scope.request_id, batch_id))?;
        if record.scope != scope {
            return Ok(IdempotencyLookup::Miss);
        }
        if !digest_eq(record.content_fingerprint(), request_fingerprint) {
            return Ok(IdempotencyLookup::Conflict {
                existing_batch_id: record.batch_id.clone(),
                existing_fingerprint: record.content_fingerprint().to_string(),
                request_fingerprint: request_fingerprint.to_string(),
            });
        }
        if record.status == BatchStatus::InProgress {
            Ok(IdempotencyLookup::InProgress(record))
        } else {
            Ok(IdempotencyLookup::Hit(record))
        }
    }

    pub fn get(&self, scope: &BatchScopeKey) -> Result<&BatchRecord, RpcError> {
        let (_, batch_id) = self.resolve_key(scope)?;
        Ok(&self.records[&batch_id])
    }

    pub fn get_mut(&mut self, scope: &BatchScopeKey) -> Result<&mut BatchRecord, RpcError> {
        let (_, batch_id) = self.resolve_key(scope)?;
        Ok(self.records.get_mut(&batch_id).expect("resolve_key verified entry"))
    }

    /// Commits a new batch record and its idempotency mapping together.
    /// Recomputes `content_fingerprint` server-side from `input`.
    pub fn commit(&mut self, input: &BatchCommitInput) -> Result<CommitOutcome, RpcError> {
        self.check_integrity()?;
        let batch_id = validate_non_empty("batch_id", &input.batch_id)?.to_string();
        let normalized = compute_content_fingerprint(&input.fingerprint_input())?;

        match self.lookup(&normalized.scope, normalized.content_fingerprint())? {
            IdempotencyLookup::Hit(record) => return Ok(CommitOutcome::Replayed(record.clone())),
            IdempotencyLookup::InProgress(record) => return Ok(CommitOutcome::InProgress(record.clone())),
            IdempotencyLookup::Conflict { existing_batch_id, existing_fingerprint, request_fingerprint } => {
                return Err(RpcError::new(
                    KIND_IDEMPOTENCY_CONFLICT,
                    format!(
                        "request_id {} already committed as batch {existing_batch_id} with fingerprint {existing_fingerprint}, not {request_fingerprint}",
                        normalized.scope.request_id
                    ),
                    "use a new request_id for modified batch content",
                ));
            }
            IdempotencyLookup::Miss => {}
        }

        if self.records.contains_key(&batch_id) {
            return Err(RpcError::invalid_params(format!("batch_id {batch_id:?} already exists")));
        }

        let mut bindings = BTreeMap::new();
        for item in &input.items {
            let task = item.task.normalize()?;
            let node_uuid = normalize_opt("node_uuid", item.node_uuid.as_deref())?;
            let agent_uuid = normalize_opt("agent_uuid", item.agent_uuid.as_deref())?;
            bindings.insert(task, (node_uuid, agent_uuid, item.attempt));
        }

        let items: Vec<BatchItem> = normalized
            .items
            .iter()
            .map(|(task, _overrides, effective)| {
                let (node_uuid, agent_uuid, attempt) = bindings.get(task).cloned().unwrap_or((None, None, None));
                BatchItem {
                    task: task.clone(),
                    effective: effective.clone(),
                    node_uuid,
                    agent_uuid,
                    worktree_uuid: effective.worktree_uuid.clone(),
                    attempt,
                    state: BatchItemState::Pending,
                    stage: None,
                    reason: None,
                }
            })
            .collect();

        let record = BatchRecord {
            batch_id: batch_id.clone(),
            scope: normalized.scope.clone(),
            repo_id: normalized.repo_id,
            changes: normalized.changes,
            content_fingerprint: normalized.content_fingerprint,
            source_sha256: normalized.source_sha256,
            scope_digest: normalized.scope_digest,
            status: BatchStatus::InProgress,
            items,
            created_ms: input.now_ms,
            updated_ms: input.now_ms,
        };

        let storage_key = record.scope.storage_key();
        self.idempotency.insert(storage_key, batch_id.clone());
        self.records.insert(batch_id, record.clone());
        Ok(CommitOutcome::Committed(record))
    }

    pub fn cleanup_blockers(&self, record: &BatchRecord, core: &CoreStore) -> Vec<String> {
        let mut blockers = Vec::new();
        if record.status == BatchStatus::InProgress {
            blockers.push("batch status is in_progress".to_string());
        }
        let state = core.state();
        for item in &record.items {
            if let Some(node_uuid) = item.node_uuid.as_deref() {
                match state.nodes.get(node_uuid) {
                    Some(node) if node.state.is_terminal() => {}
                    Some(node) => {
                        blockers.push(format!("node {node_uuid} is non-terminal ({})", node.state.name()));
                    }
                    None => {
                        blockers.push(format!("node {node_uuid} is missing from core state"));
                    }
                }
            }
            if let Some(agent_uuid) = item.agent_uuid.as_deref() {
                match state.agents.get(agent_uuid) {
                    Some(agent) if agent.state.is_terminal() => {}
                    Some(agent) => {
                        blockers.push(format!("agent {agent_uuid} is still active ({})", agent.state.name()));
                    }
                    None => {
                        blockers.push(format!("agent {agent_uuid} is missing from core state"));
                    }
                }
            }
            if let Some(wt) = item.worktree_uuid.as_deref()
                && let Some(holder) = state.worktree_bindings.get(wt)
                && item.agent_uuid.as_deref() == Some(holder.as_str())
            {
                blockers.push(format!("worktree {wt} is still bound to agent {holder}"));
            }
        }
        blockers
    }

    /// Removes both the idempotency mapping and audit record together once all
    /// bound `Node` rows are terminal, all `Agent` rows are `Retired`, and no
    /// worktree binding remains.
    pub fn cleanup(&mut self, scope: &BatchScopeKey, core: &CoreStore) -> Result<BatchRecord, RpcError> {
        self.check_integrity()?;
        let (storage_key, batch_id) = self.resolve_key(scope)?;
        let record = &self.records[&batch_id];
        let blockers = self.cleanup_blockers(record, core);
        if !blockers.is_empty() {
            return Err(RpcError::new(
                KIND_BATCH_CLEANUP_BLOCKED,
                format!("cannot clean batch {}: {}", record.request_id(), blockers.join("; ")),
                "wait until every Node is terminal, every Agent is retired, and worktree bindings are released",
            ));
        }
        self.idempotency.remove(&storage_key);
        Ok(self.records.remove(&batch_id).expect("resolve_key verified entry"))
    }

    /// Runs cleanup on a cloned snapshot and commits in memory only after
    /// `persist` succeeds, preventing half-state across memory and disk.
    pub fn cleanup_in_snapshot(
        &mut self,
        scope: &BatchScopeKey,
        core: &CoreStore,
        persist: impl FnOnce(&BatchTable) -> Result<(), RpcError>,
    ) -> Result<BatchRecord, RpcError> {
        let mut next = self.clone();
        let removed = next.cleanup(scope, core)?;
        persist(&next)?;
        *self = next;
        Ok(removed)
    }
}

#[cfg(test)]
mod tests;
