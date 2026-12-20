//! Worktree occupancy: authoritative backend holdings and optional external
//! process diagnostics.
//!
//! Cross-platform removal is governed strictly by backend-authoritative facts
//! (unexited Agent bindings, Git lock holders, pending retention intents, and
//! active write leases) and fails closed if authoritative state is unreadable.
//! External process scanners (`lsof` on macOS, `/proc` on Linux) are advisory
//! only: permission warnings, timeouts, observed external PIDs, or platforms
//! without a scanner are recorded as diagnostics and never hard-block removal.

use crate::orchestration::leases;
use crate::orchestration::types::{LeaseMode, ProvisioningReceipt, Verification, WorkspaceRecord, WorktreeHolderKey};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::Path;
use std::time::Duration;

pub const OCCUPANCY_TIMEOUT: Duration = Duration::from_secs(10);

pub const KIND_OCCUPIED: &str = "workspace_occupied";
pub const KIND_LEASE_HELD: &str = "lease_held";

/// A pending retention intent `(agent_uuid, worktree_uuid)` that blocks
/// worktree removal until explicitly cleared.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(deny_unknown_fields)]
pub struct RetentionIntent {
    pub agent_uuid: String,
    pub worktree_uuid: String,
}

/// Backend-authoritative facts governing cross-platform worktree removal.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AuthoritativeFacts {
    pub agent_bindings: Vec<WorktreeHolderKey>,
    pub git_lock_holders: Vec<WorktreeHolderKey>,
    pub retention_intents: Vec<RetentionIntent>,
    pub unreadable: Option<String>,
}

/// Pure decision result of authoritative occupancy evaluation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AuthoritativeVerdict {
    Clear,
    Blocked { kind: &'static str, reasons: Vec<String> },
}

/// Outcome of an optional, non-blocking external process scan (`lsof` / `/proc`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdvisoryScan {
    Clear,
    ObservedPids(Vec<u32>),
    Warning(String),
    Unavailable(String),
}

/// One non-blocking advisory diagnostic attached to a preflight report.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AdvisoryDiagnostic {
    pub source: String,
    pub code: String,
    pub message: String,
}

/// Controls how preflight obtains optional external process diagnostics.
#[derive(Clone, Debug)]
pub enum AdvisoryProbe<'a> {
    Live { exclude_pids: &'a [u32] },
    LiveWithTimeout { exclude_pids: &'a [u32], timeout: Duration },
    Provided(AdvisoryScan),
}

impl AdvisoryScan {
    pub fn into_diagnostic(&self, tree: &Path) -> Option<AdvisoryDiagnostic> {
        match self {
            Self::Clear => None,
            Self::ObservedPids(pids) => {
                let list = pids.iter().map(u32::to_string).collect::<Vec<_>>().join(", ");
                Some(AdvisoryDiagnostic {
                    source: "external_process_scan".into(),
                    code: "external_processes_observed".into(),
                    message: format!("advisory: external process(es) {list} working inside {}", tree.display()),
                })
            }
            Self::Warning(message) => Some(AdvisoryDiagnostic {
                source: "external_process_scan".into(),
                code: "scanner_warning".into(),
                message: message.clone(),
            }),
            Self::Unavailable(message) => Some(AdvisoryDiagnostic {
                source: "external_process_scan".into(),
                code: "scanner_unavailable".into(),
                message: message.clone(),
            }),
        }
    }
}

fn format_holder(holder: &WorktreeHolderKey, current_generation: u64) -> String {
    if holder.generation == current_generation {
        format!(
            "(agent_uuid={}, worktree_uuid={}, generation={})",
            holder.agent_uuid, holder.worktree_uuid, holder.generation
        )
    } else {
        format!(
            "(agent_uuid={}, worktree_uuid={}, generation={}, stale; current={current_generation})",
            holder.agent_uuid, holder.worktree_uuid, holder.generation
        )
    }
}

/// Formats any authoritative Git lock holders attributed to `record`'s worktree
/// (including stale-generation holders).
pub fn git_lock_holder_blockers(record: &WorkspaceRecord, facts: &AuthoritativeFacts) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut blockers = Vec::new();
    for holder in &facts.git_lock_holders {
        if holder.worktree_uuid == record.workspace_id && seen.insert(holder.clone()) {
            blockers.push(format!("git lock holder {}", format_holder(holder, record.generation)));
        }
    }
    blockers
}

/// Evaluates cross-platform authoritative occupancy facts without performing IO.
pub fn evaluate_authoritative_occupancy(
    record: &WorkspaceRecord,
    leases: &leases::Table,
    receipt: Option<&ProvisioningReceipt>,
    facts: &AuthoritativeFacts,
) -> AuthoritativeVerdict {
    let mut occupancy_reasons = Vec::new();
    let mut lease_reasons = Vec::new();

    if let Some(unreadable) = &facts.unreadable {
        occupancy_reasons.push(format!("authoritative occupancy state cannot be read: {unreadable}"));
    }

    let mut seen_bindings = BTreeSet::new();
    for holder in &facts.agent_bindings {
        if holder.worktree_uuid == record.workspace_id && seen_bindings.insert(holder.clone()) {
            occupancy_reasons.push(format!("active agent binding {}", format_holder(holder, record.generation)));
        }
    }
    if let Some(holder) = receipt.and_then(|r| r.exclusive_holder.as_ref())
        && holder.worktree_uuid == record.workspace_id
        && seen_bindings.insert(holder.clone())
    {
        occupancy_reasons.push(format!("active agent binding {}", format_holder(holder, record.generation)));
    }

    let mut seen_intents = BTreeSet::new();
    for intent in &facts.retention_intents {
        if intent.worktree_uuid == record.workspace_id && seen_intents.insert(intent.clone()) {
            occupancy_reasons.push(format!(
                "pending retention intent (agent_uuid={}, worktree_uuid={})",
                intent.agent_uuid, intent.worktree_uuid
            ));
        }
    }

    if let Some(unreadable) = &leases.unreadable {
        lease_reasons.push(format!("the lease table cannot be read: {unreadable}"));
    } else {
        for held in leases.leases.values().filter(|lease| {
            lease.workspace_id == record.workspace_id
                && lease.mode == LeaseMode::Write
                && lease.verification != Verification::Stale
        }) {
            lease_reasons.push(format!(
                "write lease {} held by terminal {} ({:?})",
                held.lease_id, held.terminal, held.verification
            ));
        }
    }

    if occupancy_reasons.is_empty() && lease_reasons.is_empty() {
        return AuthoritativeVerdict::Clear;
    }

    let kind = if occupancy_reasons.is_empty() { KIND_LEASE_HELD } else { KIND_OCCUPIED };
    occupancy_reasons.extend(lease_reasons);
    AuthoritativeVerdict::Blocked { kind, reasons: occupancy_reasons }
}

/// Whether `cwd` is `tree` itself or inside it. Both sides are canonical
/// where the filesystem allows, because `/tmp` and `/private/tmp` disagree.
fn inside(cwd: &Path, tree: &Path) -> bool {
    let cwd = cwd.canonicalize().unwrap_or_else(|_| cwd.to_path_buf());
    let tree = tree.canonicalize().unwrap_or_else(|_| tree.to_path_buf());
    cwd == tree || cwd.starts_with(&tree)
}

/// Parse `lsof -w -F pcn -a -d cwd` stdout into an [`AdvisoryScan`].
pub fn parse_lsof_output(stdout: &str, tree: &Path, exclude: &[u32]) -> AdvisoryScan {
    let mut pid: Option<u32> = None;
    let mut occupied: Vec<u32> = Vec::new();
    for line in stdout.lines() {
        if line.is_empty() {
            continue;
        }
        let (field, value) = line.split_at(1);
        match field {
            "p" => match value.parse::<u32>() {
                Ok(found) => pid = Some(found),
                Err(_) => return AdvisoryScan::Warning(format!("lsof output cannot be parsed: {line:?}")),
            },
            "c" | "f" => {}
            "n" => {
                if let Some(owner) = pid
                    && !exclude.contains(&owner)
                    && inside(Path::new(value), tree)
                    && !occupied.contains(&owner)
                {
                    occupied.push(owner);
                }
            }
            _ => return AdvisoryScan::Warning(format!("lsof output cannot be parsed: {line:?}")),
        }
    }
    if occupied.is_empty() { AdvisoryScan::Clear } else { AdvisoryScan::ObservedPids(occupied) }
}

/// Pure interpretation of an `lsof` process outcome into a non-blocking
/// [`AdvisoryScan`].
pub fn interpret_lsof_output(
    exit_code: Option<i32>,
    stdout: &str,
    stderr: &str,
    tree: &Path,
    exclude: &[u32],
) -> AdvisoryScan {
    if exit_code != Some(0) {
        let code_text = exit_code.map_or_else(|| "signal".to_string(), |c| c.to_string());
        return AdvisoryScan::Warning(format!("lsof exited {code_text}: {}", stderr.trim()));
    }
    if !stderr.trim().is_empty() {
        return AdvisoryScan::Warning(format!("lsof warned: {}", stderr.trim()));
    }
    parse_lsof_output(stdout, tree, exclude)
}

/// Runs the platform's optional external process scanner as advisory evidence.
pub async fn scan_advisory_async(tree: &Path, exclude: &[u32]) -> AdvisoryScan {
    scan_advisory_with_timeout(tree, exclude, OCCUPANCY_TIMEOUT).await
}

/// Runs the platform's optional external process scanner with an explicit timeout.
pub async fn scan_advisory_with_timeout(tree: &Path, exclude: &[u32], timeout: Duration) -> AdvisoryScan {
    #[cfg(target_os = "macos")]
    {
        scan_lsof_async(tree, exclude, timeout).await
    }
    #[cfg(target_os = "linux")]
    {
        let tree = tree.to_path_buf();
        let exclude = exclude.to_vec();
        match tokio::time::timeout(timeout, tokio::task::spawn_blocking(move || scan_proc(&tree, &exclude))).await {
            Ok(Ok(scan)) => scan,
            Ok(Err(e)) => AdvisoryScan::Warning(format!("advisory occupancy scan task failed: {e}")),
            Err(_) => AdvisoryScan::Warning(format!("advisory occupancy scan timed out after {}s", timeout.as_secs())),
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux")))]
    {
        let _ = (tree, exclude, timeout);
        AdvisoryScan::Unavailable("no external process scanner on this platform".into())
    }
}

/// `lsof -w -F pcn -a -d cwd`, argv only. Output anomalies, stderr warnings,
/// non-zero exits, or timeouts degrade to [`AdvisoryScan::Warning`].
#[cfg(target_os = "macos")]
async fn scan_lsof_async(tree: &Path, exclude: &[u32], timeout: Duration) -> AdvisoryScan {
    let _permit = crate::orchestration::subprocess_permit().await;
    let mut cmd = tokio::process::Command::new("lsof");
    cmd.args(["-w", "-F", "pcn", "-a", "-d", "cwd"]).kill_on_drop(true);
    let output = match tokio::time::timeout(timeout, cmd.output()).await {
        Ok(Ok(output)) => output,
        Ok(Err(e)) if e.kind() == std::io::ErrorKind::NotFound => {
            return AdvisoryScan::Unavailable(format!("lsof is not available: {e}"));
        }
        Ok(Err(e)) => return AdvisoryScan::Warning(format!("lsof cannot run: {e}")),
        Err(_) => return AdvisoryScan::Warning(format!("lsof timed out after {}s", timeout.as_secs())),
    };
    interpret_lsof_output(
        output.status.code(),
        &String::from_utf8_lossy(&output.stdout),
        &String::from_utf8_lossy(&output.stderr),
        tree,
        exclude,
    )
}

/// `/proc/<pid>/cwd` symlinks on Linux, returned as advisory diagnostics.
#[cfg(target_os = "linux")]
fn scan_proc(tree: &Path, exclude: &[u32]) -> AdvisoryScan {
    let proc_dir = match std::fs::read_dir("/proc") {
        Ok(dir) => dir,
        Err(e) => return AdvisoryScan::Warning(format!("cannot list /proc: {e}")),
    };
    let mut occupied: Vec<u32> = Vec::new();
    let mut unreadable_count = 0usize;
    for entry in proc_dir.flatten() {
        let name = entry.file_name();
        let Ok(pid) = name.to_string_lossy().parse::<u32>() else { continue };
        if exclude.contains(&pid) {
            continue;
        }
        match std::fs::read_link(entry.path().join("cwd")) {
            Ok(cwd) => {
                if inside(&cwd, tree) {
                    occupied.push(pid);
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => unreadable_count += 1,
        }
    }
    if !occupied.is_empty() {
        AdvisoryScan::ObservedPids(occupied)
    } else if unreadable_count > 0 {
        AdvisoryScan::Warning(format!("skipped {unreadable_count} unreadable /proc/<pid>/cwd entries"))
    } else {
        AdvisoryScan::Clear
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Child, Command};

    fn spawn_sleep_in(dir: &Path) -> Child {
        Command::new("sleep").arg("60").current_dir(dir).spawn().expect("spawn sleep in tree")
    }

    #[tokio::test]
    async fn advisory_scan_observes_process_and_skips_named_exclusions() {
        let dir = std::env::temp_dir().join(format!("hc-occ-test-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(dir.join("sub")).expect("tree");
        let mut sleeper = spawn_sleep_in(&dir.join("sub"));
        let pid = sleeper.id();
        let found = scan_advisory_async(&dir, &[std::process::id()]).await;
        let cleared = scan_advisory_async(&dir, &[std::process::id(), pid]).await;
        sleeper.kill().expect("kill sleeper by its pid");
        let _ = sleeper.wait();
        assert_eq!(found, AdvisoryScan::ObservedPids(vec![pid]), "the occupant is reported as advisory pid");
        assert_eq!(cleared, AdvisoryScan::Clear, "a named exclusion is not reported");
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[tokio::test]
    async fn zero_timeout_returns_advisory_warning() {
        let dir = std::env::temp_dir();
        let scan = scan_advisory_with_timeout(&dir, &[std::process::id()], Duration::ZERO).await;
        assert!(matches!(scan, AdvisoryScan::Warning(ref msg) if msg.contains("timed out")), "{scan:?}");
    }
}
