//! Batch dispatch audit records, server-computed SHA-256 content fingerprints,
//! `(core_id, store_id, request_id)` idempotency lookup, and terminal-guarded
//! single-snapshot cleanup. Stores no credentials or bearer/holder tokens.

use crate::orchestration::core_store::{CoreStore, KIND_NOT_FOUND, KIND_RECOVERY_REQUIRED};
use crate::orchestration::identity::{digest_eq, hex_digest};
use crate::orchestration::roles::WorkRole;
use crate::orchestration::run::valid_direct_task_id;
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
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

fn normalize_prompt(field: &str, value: Option<&str>) -> Result<Option<String>, RpcError> {
    match value.map(str::trim) {
        Some("") => Err(RpcError::invalid_params(format!("{field} must not be empty"))),
        Some(prompt) => Ok(Some(prompt.to_string())),
        None => Ok(None),
    }
}

fn normalize_role(field: &str, value: Option<&str>) -> Result<Option<String>, RpcError> {
    match value {
        Some(raw) => {
            let trimmed = validate_non_empty(field, raw)?.to_ascii_lowercase();
            let parsed = WorkRole::parse(&trimmed)?;
            Ok(Some(parsed.name().to_string()))
        }
        None => Ok(None),
    }
}

fn normalize_env(field: &str, env: &BTreeMap<String, String>) -> Result<BTreeMap<String, String>, RpcError> {
    let mut out = BTreeMap::new();
    for (key, value) in env {
        let mut chars = key.chars();
        let valid_key = match chars.next() {
            Some(first) if first.is_ascii_alphabetic() || first == '_' => {
                chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
            }
            _ => false,
        };
        if !valid_key {
            return Err(RpcError::invalid_params(format!(
                "{field} key {key:?} must be a valid environment variable name"
            )));
        }
        if value.contains('\0') {
            return Err(RpcError::invalid_params(format!("{field}.{key} must not contain NUL")));
        }
        out.insert(key.clone(), value.clone());
    }
    Ok(out)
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

/// Per-item execution target: at most one of reuse, fork or deterministic command.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum BatchExecutionTarget {
    #[default]
    New,
    To {
        handle: String,
    },
    Fork {
        handle: String,
    },
    Cmd {
        shell: String,
    },
}

impl BatchExecutionTarget {
    pub fn label(&self) -> String {
        match self {
            BatchExecutionTarget::New => "new".into(),
            BatchExecutionTarget::To { handle } => format!("to:{handle}"),
            BatchExecutionTarget::Fork { handle } => format!("fork:{handle}"),
            BatchExecutionTarget::Cmd { shell } => format!("cmd:{shell}"),
        }
    }

    fn normalize(&self, label: &str) -> Result<Self, RpcError> {
        match self {
            BatchExecutionTarget::New => Ok(BatchExecutionTarget::New),
            BatchExecutionTarget::To { handle } => Ok(BatchExecutionTarget::To {
                handle: validate_non_empty(&format!("{label}.to"), handle)?.to_string(),
            }),
            BatchExecutionTarget::Fork { handle } => Ok(BatchExecutionTarget::Fork {
                handle: validate_non_empty(&format!("{label}.fork"), handle)?.to_string(),
            }),
            BatchExecutionTarget::Cmd { shell } => Ok(BatchExecutionTarget::Cmd {
                shell: validate_non_empty(&format!("{label}.cmd"), shell)?.to_string(),
            }),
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
    pub prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
}

impl BatchDefaults {
    pub(crate) fn normalize(&self) -> Result<Self, RpcError> {
        Ok(Self {
            role: normalize_role("defaults.role", self.role.as_deref())?,
            program: normalize_opt("defaults.program", self.program.as_deref())?,
            accept: normalize_opt("defaults.accept", self.accept.as_deref())?,
            prompt: normalize_prompt("defaults.prompt", self.prompt.as_deref())?,
            worktree_uuid: normalize_opt("defaults.worktree_uuid", self.worktree_uuid.as_deref())?,
            timeout_ms: normalize_timeout("defaults.timeout_ms", self.timeout_ms)?,
            cwd: normalize_opt("defaults.cwd", self.cwd.as_deref())?,
            env: normalize_env("defaults.env", &self.env)?,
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
    pub prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
}

impl BatchItemOverride {
    pub(crate) fn normalize(&self, label: &str) -> Result<Self, RpcError> {
        Ok(Self {
            role: normalize_role(&format!("{label}.role"), self.role.as_deref())?,
            program: normalize_opt(&format!("{label}.program"), self.program.as_deref())?,
            accept: normalize_opt(&format!("{label}.accept"), self.accept.as_deref())?,
            prompt: normalize_prompt(&format!("{label}.prompt"), self.prompt.as_deref())?,
            worktree_uuid: normalize_opt(&format!("{label}.worktree_uuid"), self.worktree_uuid.as_deref())?,
            title: normalize_opt(&format!("{label}.title"), self.title.as_deref())?,
            timeout_ms: normalize_timeout(&format!("{label}.timeout_ms"), self.timeout_ms)?,
            cwd: normalize_opt(&format!("{label}.cwd"), self.cwd.as_deref())?,
            env: normalize_env(&format!("{label}.env"), &self.env)?,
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
    pub prompt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env_keys: Vec<String>,
}

impl EffectiveItemConfig {
    fn resolve(defaults: &BatchDefaults, overrides: &BatchItemOverride) -> Self {
        let env_keys: Vec<String> = defaults.env.keys().chain(overrides.env.keys()).cloned().collect::<BTreeSet<_>>().into_iter().collect();
        Self {
            role: overrides
                .role
                .clone()
                .or_else(|| defaults.role.clone())
                .unwrap_or_else(|| WorkRole::Executor.name().to_string()),
            program: overrides.program.clone().or_else(|| defaults.program.clone()),
            accept: overrides.accept.clone().or_else(|| defaults.accept.clone()),
            prompt: overrides.prompt.clone().or_else(|| defaults.prompt.clone()),
            worktree_uuid: overrides.worktree_uuid.clone().or_else(|| defaults.worktree_uuid.clone()),
            title: overrides.title.clone(),
            timeout_ms: overrides.timeout_ms.or(defaults.timeout_ms),
            cwd: overrides.cwd.clone().or_else(|| defaults.cwd.clone()),
            env_keys,
        }
    }
}

fn normalize_timeout(field: &str, value: Option<u64>) -> Result<Option<u64>, RpcError> {
    match value {
        Some(0) => Err(RpcError::invalid_params(format!("{field} must be a positive number of milliseconds"))),
        other => Ok(other),
    }
}

/// Caller-supplied request fields used to derive the server-side fingerprint.
/// Deliberately omits `content_fingerprint` and rejects unknown fields.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BatchFingerprintItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<BatchTaskIdentity>,
    #[serde(default)]
    pub overrides: BatchItemOverride,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<crate::orchestration::run::ClaimSnapshot>,
    #[serde(default)]
    pub target: BatchExecutionTarget,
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
    task: Option<BatchTaskIdentity>,
    overrides: BatchItemOverride,
    effective: EffectiveItemConfig,
    claim: Option<crate::orchestration::run::ClaimSnapshot>,
    target: BatchExecutionTarget,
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
pub struct NormalizedBatchItem {
    pub task: Option<BatchTaskIdentity>,
    pub overrides: BatchItemOverride,
    pub effective: EffectiveItemConfig,
    pub claim: Option<crate::orchestration::run::ClaimSnapshot>,
    pub target: BatchExecutionTarget,
}

impl NormalizedBatchItem {
    pub fn display_key(&self, index: usize) -> String {
        self.task.as_ref().map(BatchTaskIdentity::display_key).unwrap_or_else(|| format!("item:{index}"))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NormalizedBatch {
    pub scope: BatchScopeKey,
    pub repo_id: String,
    pub changes: Vec<String>,
    pub defaults: BatchDefaults,
    pub items: Vec<NormalizedBatchItem>,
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
    for (index, entry) in input.items.iter().enumerate() {
        let task = entry.task.as_ref().map(BatchTaskIdentity::normalize).transpose()?;
        if let Some(task) = &task {
            if !seen.insert(task.clone()) {
                duplicates.push(task.display_key());
                continue;
            }
            if let Some(change) = task.change() {
                changes.insert(change.to_string());
            }
        }
        let label = task.as_ref().map(BatchTaskIdentity::display_key).unwrap_or_else(|| format!("item:{index}"));
        let overrides = entry.overrides.normalize(&label)?;
        let effective = EffectiveItemConfig::resolve(&defaults, &overrides);
        let target = entry.target.normalize(&label)?;
        let claim = match &entry.claim {
            Some(claim) => {
                claim.validate().map_err(|why| RpcError::invalid_params(format!("{label}.claim: {why}")))?;
                Some(claim.clone())
            }
            None => None,
        };
        let has_cmd = matches!(target, BatchExecutionTarget::Cmd { .. });
        let has_prompt = effective.prompt.as_deref().is_some_and(|text| !text.trim().is_empty());
        if task.is_none() && !has_prompt && !has_cmd {
            return Err(RpcError::invalid_params(format!(
                "{label} must provide task, prompt or cmd to create a runtime Node"
            )));
        }
        items.push(NormalizedBatchItem { task, overrides, effective, claim, target });
    }
    if !duplicates.is_empty() {
        return Err(RpcError::invalid_params(format!("duplicate batch task selectors: {}", duplicates.join(", "))));
    }

    let changes_vec: Vec<String> = changes.into_iter().collect();
    let canonical = CanonicalFingerprintPayload {
        core_id: scope.core_id.clone(),
        store_id: scope.store_id.clone(),
        repo_id: repo_id.clone(),
        changes: changes_vec.clone(),
        defaults: defaults.clone(),
        items: items
            .iter()
            .map(|item| CanonicalFingerprintItem {
                task: item.task.clone(),
                overrides: item.overrides.clone(),
                effective: item.effective.clone(),
                claim: item.claim.clone(),
                target: item.target.clone(),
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

/// Atomic binding state exposed for batch-item reconciliation.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BindingState {
    Bound,
    Failed,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ObservedLaunch {
    Confirmed { terminal_address: String, initial_snapshot_observed: bool },
    Failed { reason: String },
    Unknown { reason: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservedBindingFacts {
    pub run_uuid: Option<String>,
    pub node_uuid: Option<String>,
    pub agent_uuid: Option<String>,
    pub run_node_uuid: Option<String>,
    pub run_agent_uuid: Option<String>,
    pub parent_declared: bool,
    pub parent_resolved: bool,
    pub capability_digest: Option<String>,
    pub capability_digest_matched: bool,
    pub launch: ObservedLaunch,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BindingDecision {
    Bound {
        terminal_address: String,
        run_uuid: String,
        node_uuid: String,
        agent_uuid: String,
        capability_digest: Option<String>,
    },
    Failed {
        reason: String,
    },
    Unknown {
        reason: String,
    },
}

/// Pure atomic success predicate: `Bound` is returned only when launch is
/// confirmed with a readable initial snapshot, all three UUIDs are distinct
/// and mutually consistent, any declared parent resolves, and any capability
/// digest matches.
pub fn decide_batch_binding(facts: &ObservedBindingFacts) -> BindingDecision {
    let (terminal_address, initial_snapshot_observed) = match &facts.launch {
        ObservedLaunch::Failed { reason } => return BindingDecision::Failed { reason: reason.clone() },
        ObservedLaunch::Unknown { reason } => return BindingDecision::Unknown { reason: reason.clone() },
        ObservedLaunch::Confirmed { terminal_address, initial_snapshot_observed } => {
            (terminal_address, *initial_snapshot_observed)
        }
    };
    if terminal_address.trim().is_empty() || !initial_snapshot_observed {
        return BindingDecision::Failed {
            reason: "terminal address is blank or initial snapshot was not observed".into(),
        };
    }
    let (Some(run_uuid), Some(node_uuid), Some(agent_uuid)) = (
        facts.run_uuid.as_deref().filter(|s| !s.trim().is_empty()),
        facts.node_uuid.as_deref().filter(|s| !s.trim().is_empty()),
        facts.agent_uuid.as_deref().filter(|s| !s.trim().is_empty()),
    ) else {
        return BindingDecision::Failed { reason: "run_uuid, node_uuid, and agent_uuid are required".into() };
    };
    if run_uuid == node_uuid || run_uuid == agent_uuid || node_uuid == agent_uuid {
        return BindingDecision::Failed { reason: "run_uuid, node_uuid, and agent_uuid must be distinct".into() };
    }
    if facts.run_node_uuid.as_deref() != Some(node_uuid) || facts.run_agent_uuid.as_deref() != Some(agent_uuid) {
        return BindingDecision::Failed {
            reason: "run references do not match the committed node and agent identities".into(),
        };
    }
    if facts.parent_declared && !facts.parent_resolved {
        return BindingDecision::Failed { reason: "declared parent could not be resolved".into() };
    }
    if let Some(digest) = &facts.capability_digest
        && (digest.trim().is_empty() || !facts.capability_digest_matched)
    {
        return BindingDecision::Failed { reason: "capability digest is blank or did not match".into() };
    }
    BindingDecision::Bound {
        terminal_address: terminal_address.clone(),
        run_uuid: run_uuid.to_string(),
        node_uuid: node_uuid.to_string(),
        agent_uuid: agent_uuid.to_string(),
        capability_digest: facts.capability_digest.clone(),
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BatchItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<BatchTaskIdentity>,
    #[serde(default)]
    pub target: BatchExecutionTarget,
    pub effective: EffectiveItemConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserved_terminal_id: Option<String>,
    pub state: BatchItemState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl BatchItem {
    pub fn binding_state(&self) -> Option<BindingState> {
        match self.state {
            BatchItemState::Pending => None,
            BatchItemState::Started => Some(BindingState::Bound),
            BatchItemState::Failed => Some(BindingState::Failed),
            BatchItemState::Unknown => Some(BindingState::Unknown),
        }
    }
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
        task: &Option<BatchTaskIdentity>,
        state: BatchItemState,
        attempt: Option<u32>,
        stage: Option<String>,
        reason: Option<String>,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        let item = self.items.iter_mut().find(|item| &item.task == task).ok_or_else(|| {
            RpcError::new(
                KIND_BATCH_NOT_FOUND,
                format!(
                    "batch item {} not found",
                    task.as_ref().map(BatchTaskIdentity::display_key).unwrap_or_else(|| "runtime".into())
                ),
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<BatchTaskIdentity>,
    #[serde(default)]
    pub overrides: BatchItemOverride,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<crate::orchestration::run::ClaimSnapshot>,
    #[serde(default)]
    pub target: BatchExecutionTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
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
                .map(|i| BatchFingerprintItem {
                    task: i.task.clone(),
                    overrides: i.overrides.clone(),
                    claim: i.claim.clone(),
                    target: i.target.clone(),
                })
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

        if input.items.len() != normalized.items.len() {
            return Err(RpcError::invalid_params("batch bindings must match normalized items one to one"));
        }
        let mut bindings = Vec::with_capacity(input.items.len());
        for item in &input.items {
            bindings.push((
                normalize_opt("node_uuid", item.node_uuid.as_deref())?,
                normalize_opt("agent_uuid", item.agent_uuid.as_deref())?,
                item.attempt,
            ));
        }

        let items: Vec<BatchItem> = normalized
            .items
            .iter()
            .enumerate()
            .map(|(index, item)| {
                let (node_uuid, agent_uuid, attempt) = bindings[index].clone();
                BatchItem {
                    task: item.task.clone(),
                    target: item.target.clone(),
                    effective: item.effective.clone(),
                    node_uuid,
                    agent_uuid,
                    worktree_uuid: input.items[index]
                        .worktree_uuid
                        .clone()
                        .or_else(|| item.effective.worktree_uuid.clone()),
                    attempt,
                    reserved_terminal_id: None,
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
