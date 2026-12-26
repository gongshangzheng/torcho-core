//! Barrier and authority audit logs: append-only JSONL logs where every line
//! is flushed so a torn tail means a crash mid-line and is read as an error.

use crate::orchestration::authority::{AuthorityDomain, Principal};
use crate::rpc::RpcError;
use serde::{Deserialize, Serialize};
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

pub const FILE: &str = "recovery-audit.jsonl";
pub const AUTHORITY_AUDIT_FILE: &str = "authority-audit.jsonl";

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum AuditEvent {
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
                    "inspect {} and clear the recovery barrier with `torcho barrier clear --reason <reason>`",
                    self.path.display()
                ),
            ));
        }
        let text = std::str::from_utf8(&bytes).map_err(|e| {
            RpcError::new(
                "recovery_required",
                format!("audit log {} is not valid UTF-8: {e}", self.path.display()),
                format!(
                    "inspect {} and clear the recovery barrier with `torcho barrier clear --reason <reason>`",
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
                        "inspect {} and clear the recovery barrier with `torcho barrier clear --reason <reason>`",
                        self.path.display()
                    ),
                ));
            };
            events.push(event);
        }
        Ok(events)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("hc-audit-{tag}-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch");
        dir
    }

    fn cleared(id: &str) -> AuditEvent {
        AuditEvent::BarrierCleared { operation_id: id.into(), reason: "checked".into(), ms: 1 }
    }

    #[test]
    fn appended_events_round_trip_and_a_torn_tail_is_a_typed_error() {
        let dir = scratch("torn");
        let audit = Audit::new(&dir);
        assert_eq!(audit.read().expect("missing log is empty"), Vec::new());
        audit.append(&cleared("op-1")).expect("append");
        audit.append(&cleared("op-2")).expect("append");
        let events = audit.read().expect("parses");
        assert_eq!(events.len(), 2);
        assert_eq!(events[1], cleared("op-2"));

        use std::io::Write as _;
        let mut log = OpenOptions::new().append(true).open(audit.path()).expect("open");
        log.write_all(b"{\"event\":\"cut_off\"").expect("torn tail");
        drop(log);
        let err = audit.read().expect_err("a torn tail is not silently skipped");
        assert_eq!(err.kind, "recovery_required");
        assert!(err.message.contains(FILE), "names the log: {}", err.message);
        assert!(err.hint.contains("barrier clear --reason"), "names the way out: {}", err.hint);
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn valid_json_without_trailing_newline_is_a_torn_tail() {
        let dir = scratch("no-nl");
        let audit = Audit::new(&dir);
        let raw = serde_json::to_vec(&cleared("op-1")).expect("serializes");
        std::fs::write(audit.path(), raw).expect("write without newline");
        let err = audit.read().expect_err("missing trailing newline is torn");
        assert_eq!(err.kind, "recovery_required");
        assert!(err.message.contains("trailing newline"), "{}", err.message);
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
