//! Deletion and barrier audit: an append-only log beside the records it
//! describes. Every line is one JSON object and every append is flushed, so a
//! torn tail means a crash mid-line and is read as an error, never skipped.

use crate::orchestration::authority::{AuthorityDomain, Principal};
use crate::rpc::RpcError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

pub const FILE: &str = "lease-audit.jsonl";
pub const AUTHORITY_AUDIT_FILE: &str = "authority-audit.jsonl";

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum AuditEvent {
    /// Written before the record disappears.
    Attempt {
        operation_id: String,
        lease_id: String,
        workspace_id: String,
        /// "release" or "prune".
        action: String,
        #[serde(default)]
        discretionary: bool,
        #[serde(default)]
        reason: Option<String>,
        ms: u64,
    },
    /// Written after the deletion is on disk.
    Result {
        operation_id: String,
        lease_id: String,
        ms: u64,
        ok: bool,
        #[serde(default)]
        discretionary: bool,
        #[serde(default)]
        reason: Option<String>,
    },
    /// A person cleared the recovery barrier with a reason.
    BarrierCleared { operation_id: String, reason: String, ms: u64 },
}

/// Append-only audit events for the authority table. Never carries raw tokens
/// or credential material.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum AuthorityAuditEvent {
    GrantIssued {
        grant_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_grant_id: Option<String>,
        issuer: Principal,
        grantee: Principal,
        domain: AuthorityDomain,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        preset: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content_digest: Option<String>,
        one_time: bool,
        ms: u64,
    },
    AttenuationRefused {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_grant_id: Option<String>,
        issuer: Principal,
        grantee: Principal,
        reason: String,
        ms: u64,
    },
    PermissionDenied {
        principal: Principal,
        action: String,
        scope: String,
        domain: AuthorityDomain,
        reason: String,
        requestable: bool,
        ms: u64,
    },
    NeedsAuthoritySuspended {
        node_id: String,
        requester: Principal,
        action: String,
        scope: String,
        domain: AuthorityDomain,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        wait_owner: Option<Principal>,
        request_id: String,
        request_digest: String,
        ms: u64,
    },
    OneTimeGrantIssued {
        request_id: String,
        grant_id: String,
        approver: Principal,
        requester: Principal,
        action: String,
        scope: String,
        params_digest: String,
        ms: u64,
    },
    OneTimeGrantConsumed {
        grant_id: String,
        grantee: Principal,
        action: String,
        scope: String,
        params_digest: String,
        ms: u64,
    },
    CascadeRevoked {
        root_grant_id: String,
        revoked_grants: Vec<String>,
        revoked_one_time_grants: Vec<String>,
        revoked_requests: Vec<String>,
        ms: u64,
    },
    RoleSwitched {
        agent_uuid: String,
        actor: Principal,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from_preset: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        to_preset: Option<String>,
        source: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        content_digest: Option<String>,
        revoked_grants: Vec<String>,
        new_grant_ids: Vec<String>,
        ms: u64,
    },
}

#[derive(Clone)]
pub struct AuthorityAudit {
    path: PathBuf,
}

impl AuthorityAudit {
    pub fn new(dir: &Path) -> AuthorityAudit {
        AuthorityAudit { path: dir.join(AUTHORITY_AUDIT_FILE) }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn append(&self, event: &AuthorityAuditEvent) -> io::Result<()> {
        let mut line = serde_json::to_vec(event)?;
        line.push(b'\n');
        let mut file = OpenOptions::new().create(true).append(true).open(&self.path)?;
        file.write_all(&line)?;
        file.sync_all()
    }

    pub fn read(&self) -> Result<Vec<AuthorityAuditEvent>, RpcError> {
        let bytes = match std::fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(RpcError::internal(format!("cannot read {}: {e}", self.path.display()))),
        };
        if bytes.is_empty() {
            return Ok(Vec::new());
        }
        if !bytes.ends_with(b"\n") {
            return Err(RpcError::new(
                "recovery_required",
                format!("authority audit log {} has a torn tail without a trailing newline", self.path.display()),
                format!("inspect {} before continuing authority mutations", self.path.display()),
            ));
        }
        let text = std::str::from_utf8(&bytes).map_err(|e| {
            RpcError::new(
                "recovery_required",
                format!("authority audit log {} is not valid UTF-8: {e}", self.path.display()),
                format!("inspect {} before continuing authority mutations", self.path.display()),
            )
        })?;
        let mut events = Vec::new();
        for (index, line) in text.lines().enumerate() {
            let Ok(event) = serde_json::from_str::<AuthorityAuditEvent>(line) else {
                return Err(RpcError::new(
                    "recovery_required",
                    format!(
                        "authority audit log {} line {} is not a whole authority audit event",
                        self.path.display(),
                        index + 1
                    ),
                    format!("inspect {} before continuing authority mutations", self.path.display()),
                ));
            };
            events.push(event);
        }
        Ok(events)
    }
}

#[derive(Clone)]
pub struct Audit {
    path: PathBuf,
}

impl Audit {
    pub fn new(dir: &Path) -> Audit {
        Audit { path: dir.join(FILE) }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Appends one event and fsyncs it before returning. The audit line is the
    /// durable half of a deletion, so it is on disk before the caller acts on
    /// the fact it records.
    pub fn append(&self, event: &AuditEvent) -> io::Result<()> {
        let mut line = serde_json::to_vec(event)?;
        line.push(b'\n');
        let mut file = OpenOptions::new().create(true).append(true).open(&self.path)?;
        file.write_all(&line)?;
        file.sync_all()
    }

    /// Every complete line. A torn tail (a final line without a newline, or
    /// anything that does not parse) is a typed error naming the log path,
    /// because the state the audit describes is uncertain.
    pub fn read(&self) -> Result<Vec<AuditEvent>, RpcError> {
        let bytes = match std::fs::read(&self.path) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(RpcError::internal(format!("cannot read {}: {e}", self.path.display()))),
        };
        if bytes.is_empty() {
            return Ok(Vec::new());
        }
        if !bytes.ends_with(b"\n") {
            return Err(RpcError::new(
                "recovery_required",
                format!("audit log {} has a torn tail without a trailing newline", self.path.display()),
                format!(
                    "inspect {} and clear the recovery barrier with `torcho lease clear-barrier --reason ...`",
                    self.path.display()
                ),
            ));
        }
        let text = std::str::from_utf8(&bytes).map_err(|e| {
            RpcError::new(
                "recovery_required",
                format!("audit log {} is not valid UTF-8: {e}", self.path.display()),
                format!(
                    "inspect {} and clear the recovery barrier with `torcho lease clear-barrier --reason ...`",
                    self.path.display()
                ),
            )
        })?;
        let mut events = Vec::new();
        for (index, line) in text.lines().enumerate() {
            let Ok(event) = serde_json::from_str::<AuditEvent>(line) else {
                return Err(RpcError::new(
                    "recovery_required",
                    format!("audit log {} line {} is not a whole audit event", self.path.display(), index + 1),
                    format!(
                        "inspect {} and clear the recovery barrier with `torcho lease clear-barrier --reason ...`",
                        self.path.display()
                    ),
                ));
            };
            events.push(event);
        }
        Ok(events)
    }
}

/// Scans `audit` for torn tails or unpaired `Attempt` lines after the latest
/// `BarrierCleared` boundary.
pub fn scan_incomplete(audit: &Audit) -> Result<(), RpcError> {
    let events = audit.read()?;
    let start = events.iter().rposition(|e| matches!(e, AuditEvent::BarrierCleared { .. })).map_or(0, |i| i + 1);
    let mut pending: BTreeMap<String, (&str, &str, &str)> = BTreeMap::new();
    for event in &events[start..] {
        match event {
            AuditEvent::Attempt { operation_id, lease_id, workspace_id, action, .. } => {
                pending.insert(operation_id.clone(), (lease_id, workspace_id, action));
            }
            AuditEvent::Result { operation_id, .. } => {
                pending.remove(operation_id);
            }
            AuditEvent::BarrierCleared { .. } => {}
        }
    }
    if let Some((operation_id, (lease_id, workspace_id, action))) = pending.into_iter().next() {
        return Err(RpcError::new(
            "recovery_required",
            format!(
                "audit log {} has incomplete operation {operation_id} (lease {lease_id}, workspace {workspace_id}, action {action})",
                audit.path().display()
            ),
            format!(
                "inspect {} and clear the recovery barrier with `torcho lease clear-barrier --reason ...`",
                audit.path().display()
            ),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("hc-audit-{tag}-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch");
        dir
    }

    fn attempt(id: &str) -> AuditEvent {
        AuditEvent::Attempt {
            operation_id: id.into(),
            lease_id: "lease".into(),
            workspace_id: "ws".into(),
            action: "release".into(),
            discretionary: false,
            reason: None,
            ms: 1,
        }
    }

    #[test]
    fn appended_events_round_trip_and_a_torn_tail_is_a_typed_error() {
        let dir = scratch("torn");
        let audit = Audit::new(&dir);
        assert_eq!(audit.read().expect("missing log is empty"), Vec::new());
        audit.append(&attempt("op-1")).expect("append");
        audit.append(&attempt("op-2")).expect("append");
        let events = audit.read().expect("parses");
        assert_eq!(events.len(), 2);
        assert_eq!(events[1], attempt("op-2"));

        // A crash mid-append leaves bytes without a newline or an unknown shape.
        use std::io::Write as _;
        let mut log = OpenOptions::new().append(true).open(audit.path()).expect("open");
        log.write_all(b"{\"event\":\"cut_off\"").expect("torn tail");
        drop(log);
        let err = audit.read().expect_err("a torn tail is not silently skipped");
        assert_eq!(err.kind, "recovery_required");
        assert!(err.message.contains("lease-audit.jsonl"), "names the log: {}", err.message);
        assert!(err.hint.contains("clear-barrier"), "names the way out: {}", err.hint);
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn valid_json_without_trailing_newline_is_a_torn_tail() {
        let dir = scratch("no-nl");
        let audit = Audit::new(&dir);
        let raw = serde_json::to_vec(&attempt("op-1")).expect("serializes");
        std::fs::write(audit.path(), raw).expect("write without newline");
        let err = audit.read().expect_err("missing trailing newline is torn");
        assert_eq!(err.kind, "recovery_required");
        assert!(err.message.contains("trailing newline"), "{}", err.message);
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn scan_incomplete_catches_unpaired_attempts_after_latest_barrier_cleared() {
        let dir = scratch("scan");
        let audit = Audit::new(&dir);
        assert!(scan_incomplete(&audit).is_ok());

        audit.append(&attempt("old-unpaired")).expect("append");
        assert_eq!(scan_incomplete(&audit).unwrap_err().kind, "recovery_required");

        audit
            .append(&AuditEvent::BarrierCleared { operation_id: "clr-1".into(), reason: "checked".into(), ms: 2 })
            .expect("clear");
        assert!(scan_incomplete(&audit).is_ok(), "prior unpaired attempt before BarrierCleared is cleared");

        audit.append(&attempt("op-2")).expect("append attempt");
        let err = scan_incomplete(&audit).unwrap_err();
        assert_eq!(err.kind, "recovery_required");
        assert!(err.message.contains("op-2"), "{}", err.message);

        audit
            .append(&AuditEvent::Result {
                operation_id: "op-2".into(),
                lease_id: "lease".into(),
                ms: 3,
                ok: true,
                discretionary: false,
                reason: None,
            })
            .expect("append result");
        assert!(scan_incomplete(&audit).is_ok());
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn authority_audit_events_round_trip_without_credential_keys_and_reject_torn_tails() {
        let dir = scratch("auth-audit");
        let audit = AuthorityAudit::new(&dir);
        let events = vec![
            AuthorityAuditEvent::GrantIssued {
                grant_id: "g-1".into(),
                parent_grant_id: None,
                issuer: Principal::Human("owner".into()),
                grantee: Principal::Agent("arch-1".into()),
                domain: AuthorityDomain::ProjectAuthority,
                preset: Some("Architect".into()),
                source: Some("builtin".into()),
                content_digest: Some("abc123".into()),
                one_time: false,
                ms: 1,
            },
            AuthorityAuditEvent::AttenuationRefused {
                parent_grant_id: Some("g-1".into()),
                issuer: Principal::Agent("arch-1".into()),
                grantee: Principal::Agent("plan-1".into()),
                reason: "equal authority".into(),
                ms: 2,
            },
            AuthorityAuditEvent::PermissionDenied {
                principal: Principal::Agent("plan-1".into()),
                action: "git:push".into(),
                scope: "origin/main".into(),
                domain: AuthorityDomain::ProjectAuthority,
                reason: "hard denied".into(),
                requestable: false,
                ms: 3,
            },
            AuthorityAuditEvent::NeedsAuthoritySuspended {
                node_id: "node-1".into(),
                requester: Principal::Agent("plan-1".into()),
                action: "worktree:merge_remove".into(),
                scope: "wt-1".into(),
                domain: AuthorityDomain::ProjectAuthority,
                wait_owner: Some(Principal::Agent("arch-1".into())),
                request_id: "req-1".into(),
                request_digest: "deadbeef".into(),
                ms: 4,
            },
            AuthorityAuditEvent::OneTimeGrantIssued {
                request_id: "req-1".into(),
                grant_id: "g-tmp-1".into(),
                approver: Principal::Agent("arch-1".into()),
                requester: Principal::Agent("plan-1".into()),
                action: "worktree:merge_remove".into(),
                scope: "wt-1".into(),
                params_digest: "params-1".into(),
                ms: 5,
            },
            AuthorityAuditEvent::OneTimeGrantConsumed {
                grant_id: "g-tmp-1".into(),
                grantee: Principal::Agent("plan-1".into()),
                action: "worktree:merge_remove".into(),
                scope: "wt-1".into(),
                params_digest: "params-1".into(),
                ms: 6,
            },
            AuthorityAuditEvent::CascadeRevoked {
                root_grant_id: "g-1".into(),
                revoked_grants: vec!["g-1".into(), "g-tmp-1".into()],
                revoked_one_time_grants: vec!["g-tmp-1".into()],
                revoked_requests: vec!["req-2".into()],
                ms: 7,
            },
            AuthorityAuditEvent::RoleSwitched {
                agent_uuid: "exec-1".into(),
                actor: Principal::Agent("arch-1".into()),
                from_preset: Some("Executor".into()),
                to_preset: Some("Verifier".into()),
                source: "builtin".into(),
                content_digest: Some("def456".into()),
                revoked_grants: vec!["g-exec".into()],
                new_grant_ids: vec!["g-ver".into()],
                ms: 8,
            },
        ];

        for ev in &events {
            audit.append(ev).expect("append");
            let val = serde_json::to_value(ev).expect("serialize");
            for key in val.as_object().expect("object").keys() {
                let lower = key.to_ascii_lowercase();
                assert!(!lower.contains("token") && !lower.contains("secret") && !lower.contains("password"));
            }
        }
        assert_eq!(audit.read().expect("read"), events);

        let mut file = OpenOptions::new().append(true).open(audit.path()).expect("open");
        file.write_all(b"{\"event\":\"grant_issued\"").expect("torn");
        drop(file);
        assert_eq!(audit.read().expect_err("torn tail").kind, "recovery_required");
        std::fs::remove_dir_all(dir).expect("clean up");
    }
}
