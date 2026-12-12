//! Deletion and barrier audit: an append-only log beside the records it
//! describes. Every line is one JSON object and every append is flushed, so a
//! torn tail means a crash mid-line and is read as an error, never skipped.

use crate::rpc::RpcError;
use serde::{Deserialize, Serialize};
use std::fs::OpenOptions;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

pub const FILE: &str = "lease-audit.jsonl";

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
        let file = match OpenOptions::new().read(true).open(&self.path) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(RpcError::internal(format!("cannot read {}: {e}", self.path.display()))),
        };
        let mut events = Vec::new();
        for (index, line) in BufReader::new(file).lines().enumerate() {
            let line = line.map_err(|e| RpcError::internal(format!("cannot read {}: {e}", self.path.display())))?;
            let Ok(event) = serde_json::from_str::<AuditEvent>(&line) else {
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
}
