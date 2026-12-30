//! The recovery barrier: present while an operator must inspect recovery
//! state. Mutating workspace operations refuse while it is set, and only an
//! operator clears it with a reason recorded in the recovery audit log.

use crate::orchestration::audit::{Audit, AuditEvent};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::io;
use std::path::{Path, PathBuf};

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConditionStatus {
    Met,
    Unmet,
    Unknown,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct BarrierConditionOutcome {
    pub id: String,
    pub status: ConditionStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BarrierWaitStatus {
    Satisfied,
    Unmet,
    Timeout,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct BarrierWaitDecision {
    pub status: BarrierWaitStatus,
    pub timed_out: bool,
    pub conditions: Vec<BarrierConditionOutcome>,
}

/// Evaluates explicit barrier condition snapshots without rewriting unknown or
/// timeout outcomes into satisfaction.
pub fn evaluate_barrier_conditions(conditions: &[BarrierConditionOutcome], timed_out: bool) -> BarrierWaitDecision {
    let all_met = !conditions.is_empty() && conditions.iter().all(|c| c.status == ConditionStatus::Met);
    let status = if all_met {
        BarrierWaitStatus::Satisfied
    } else if timed_out {
        BarrierWaitStatus::Timeout
    } else {
        BarrierWaitStatus::Unmet
    };
    BarrierWaitDecision { status, timed_out: timed_out && !all_met, conditions: conditions.to_vec() }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct BarrierClearReceipt {
    pub operation_id: String,
    pub ms: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
struct BarrierEntry {
    detail: String,
    ms: u64,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
struct BarrierDoc {
    detail: String,
    entries: Vec<BarrierEntry>,
}

pub const FILE: &str = ".recovery-barrier.json";

/// The typed refusal every barriered operation raises: it names the barrier
/// file and the way out.
pub fn barrier_error(path: &Path, operation: &str) -> RpcError {
    RpcError::new(
        "recovery_required",
        format!("{} is blocked by the recovery barrier at {}", operation, path.display()),
        "a person must inspect the audit log beside it, then run `torcho recover barrier clear --reason <reason>`",
    )
}

#[derive(Clone)]
pub struct Barrier {
    path: PathBuf,
}

impl Barrier {
    pub fn new(dir: &Path) -> Barrier {
        Barrier { path: dir.join(FILE) }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn is_set(&self) -> bool {
        self.path.exists()
    }

    /// Raises the barrier. Called after an operation whose result could not be
    /// persisted, so the file lands even if the process dies right after.
    /// Preserves prior barrier entries without truncation.
    pub fn raise(&self, detail: &str) -> io::Result<()> {
        let mut entries = match std::fs::read(&self.path) {
            Ok(bytes) => {
                let doc: BarrierDoc = serde_json::from_slice(&bytes)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("{}: {e}", self.path.display())))?;
                if doc.entries.is_empty() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("{}: the barrier carries no entries", self.path.display()),
                    ));
                }
                doc.entries
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e),
        };
        if !entries.iter().any(|entry| entry.detail == detail) {
            entries.push(BarrierEntry { detail: detail.to_string(), ms: crate::runtime::now_ms() });
        }
        let doc = BarrierDoc { detail: detail.to_string(), entries };
        let bytes = serde_json::to_vec(&doc)?;
        crate::paths::write_atomic(&self.path, &bytes)?;
        crate::paths::sync_dir(self.path.parent())
    }

    /// Clears the barrier for a person, appending the reason to the audit log
    /// first, so the act of clearing is itself auditable.
    pub fn clear(&self, audit: &Audit, reason: &str) -> Result<BarrierClearReceipt, RpcError> {
        if reason.trim().is_empty() {
            return Err(RpcError::invalid_params("clearing the recovery barrier requires a non-empty reason"));
        }
        let operation_id = crate::platform::random_hex();
        let ms = crate::runtime::now_ms();
        audit
            .append(&AuditEvent::BarrierCleared {
                operation_id: operation_id.clone(),
                reason: reason.to_string(),
                ms,
            })
            .map_err(|e| RpcError::internal(format!("cannot append the barrier clearing to the audit log: {e}")))?;
        std::fs::remove_file(&self.path)
            .map_err(|e: io::Error| RpcError::internal(format!("cannot clear {}: {e}", self.path.display())))?;
        Ok(BarrierClearReceipt { operation_id, ms })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("hc-barrier-{tag}-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch");
        dir
    }

    #[test]
    fn a_barrier_blocks_and_clears_with_an_audited_reason() {
        let dir = scratch("round");
        let barrier = Barrier::new(&dir);
        let audit = Audit::new(&dir);
        assert!(!barrier.is_set(), "starts clear");
        assert!(
            barrier.path().ends_with(FILE),
            "the barrier is named .recovery-barrier.json: {}",
            barrier.path().display()
        );

        barrier.raise("test detail").expect("raise");
        assert!(barrier.is_set());
        let err = barrier_error(barrier.path(), "workspace.remove");
        assert_eq!(err.kind, "recovery_required", "the refusal is typed");
        assert!(err.message.contains(FILE), "names the barrier file: {}", err.message);
        assert!(err.hint.contains("barrier clear --reason"), "names the next command: {}", err.hint);
        assert!(
            barrier_error(barrier.path(), "workspace.preflight").message.contains("workspace.preflight"),
            "names the operation"
        );

        assert!(barrier.clear(&audit, "").is_err(), "an empty reason is refused");
        assert!(barrier.is_set(), "the barrier survives a refused clear");
        barrier.clear(&audit, "inspected the audit, the delete did not run").expect("clears");
        assert!(!barrier.is_set(), "cleared");
        assert!(
            matches!(audit.read().expect("parses").last(), Some(AuditEvent::BarrierCleared { reason, .. }) if reason.contains("inspected"))
        );
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn raise_preserves_prior_entries_and_refuses_old_barrier_shapes() {
        let dir = scratch("preserve");
        let barrier = Barrier::new(&dir);
        barrier.raise("first cause").expect("raise first");
        barrier.raise("second cause").expect("raise second");
        barrier.raise("second cause").expect("dedup second");
        let doc: BarrierDoc = serde_json::from_slice(&std::fs::read(barrier.path()).expect("read")).expect("parse");
        assert_eq!(doc.detail, "second cause");
        assert_eq!(doc.entries.len(), 2);
        assert_eq!(doc.entries[0].detail, "first cause");
        assert_eq!(doc.entries[1].detail, "second cause");
        std::fs::write(barrier.path(), br#"{"detail":"old shape"}"#).expect("old shape");
        assert!(barrier.raise("third cause").is_err(), "a barrier without entries is not migrated");
        assert_eq!(std::fs::read(barrier.path()).expect("unchanged"), br#"{"detail":"old shape"}"#);
        std::fs::write(barrier.path(), b"plain text old barrier").expect("old raw");
        assert!(barrier.raise("fourth cause").is_err(), "a raw-text barrier is not migrated");
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn evaluate_barrier_conditions_never_equates_timeout_or_unknown_with_satisfied() {
        let met = |id: &str| BarrierConditionOutcome {
            id: id.into(),
            status: ConditionStatus::Met,
            observed_ms: Some(10),
            detail: None,
        };
        let unmet = |id: &str| BarrierConditionOutcome {
            id: id.into(),
            status: ConditionStatus::Unmet,
            observed_ms: Some(11),
            detail: Some("pending".into()),
        };
        let unknown = |id: &str| BarrierConditionOutcome {
            id: id.into(),
            status: ConditionStatus::Unknown,
            observed_ms: Some(12),
            detail: Some("probe timed out".into()),
        };

        let timeout = evaluate_barrier_conditions(&[met("c1"), met("c2"), unknown("c3")], true);
        assert_eq!(timeout.status, BarrierWaitStatus::Timeout);
        assert!(timeout.timed_out);
        assert_eq!(timeout.conditions.len(), 3);
        assert_eq!(timeout.conditions[0].status, ConditionStatus::Met);
        assert_eq!(timeout.conditions[1].status, ConditionStatus::Met);
        assert_eq!(timeout.conditions[2].status, ConditionStatus::Unknown);
        assert_eq!(timeout.conditions[2].detail.as_deref(), Some("probe timed out"));

        let pending = evaluate_barrier_conditions(&[met("c1"), unmet("c2")], false);
        assert_eq!(pending.status, BarrierWaitStatus::Unmet);
        assert!(!pending.timed_out);

        let empty_timeout = evaluate_barrier_conditions(&[], true);
        assert_eq!(empty_timeout.status, BarrierWaitStatus::Timeout);
        assert!(empty_timeout.timed_out);
        assert_eq!(evaluate_barrier_conditions(&[], false).status, BarrierWaitStatus::Unmet);

        let ok = evaluate_barrier_conditions(&[met("c1"), met("c2")], false);
        assert_eq!(ok.status, BarrierWaitStatus::Satisfied);
        assert!(!ok.timed_out);
    }
}
