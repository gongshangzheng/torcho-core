//! Single-writer leases bound to a live terminal. One decision function runs
//! under the core state lock and asserts it; facts are gathered before the
//! lock, the decision does no IO, and every deletion follows the audited order.

use crate::orchestration::audit::Audit;
use crate::orchestration::barrier::Barrier;
use crate::orchestration::types::{LEASE_HEARTBEAT_MS, LeaseMode, LeaseRecord, Verification};
use crate::rpc::RpcError;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

mod release;
#[cfg(test)]
mod tests;

pub use release::{
    AuditedReleaseParams, OwnerAuth, ReleaseOutcome, audited_delete, release_audited_async, release_audited_blocking,
    release_table_audited_blocking, sync_directory,
};

pub const FILE: &str = "leases.json";

/// The lease table: loaded from its file, remembered as unreadable when the
/// file cannot be trusted, and marked dirty for the snapshot writer.
#[derive(Default)]
pub struct Table {
    pub leases: BTreeMap<String, LeaseRecord>,
    /// Monotonic per-workspace lease generation counter persisted in `leases.json`.
    pub generations: BTreeMap<String, u64>,
    /// Workspace path per workspace id, for the lease records this store mints.
    pub workspace_paths: BTreeMap<String, String>,
    /// Set when the file could not be read. Records that cannot be read must
    /// never be read as released, so every decision blocks while set.
    pub unreadable: Option<String>,
    dirty: std::sync::atomic::AtomicBool,
}

impl Table {
    pub fn clone_for_read(&self) -> Table {
        Table {
            leases: self.leases.clone(),
            generations: self.generations.clone(),
            workspace_paths: self.workspace_paths.clone(),
            unreadable: self.unreadable.clone(),
            dirty: std::sync::atomic::AtomicBool::new(false),
        }
    }

    /// Never fails: an unreadable file is remembered, never silently cleared.
    pub fn load(path: &Path) -> Table {
        let parse = |bytes: &[u8]| {
            serde_json::from_slice::<crate::orchestration::types::LeaseFile>(bytes)
                .map_err(|e| format!("{}: {e}", path.display()))
        };
        let (leases, generations, unreadable) = match std::fs::read(path) {
            Ok(bytes) => match parse(&bytes) {
                Ok(file) => (file.leases, file.generations, None),
                Err(e) => (Default::default(), Default::default(), Some(e)),
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (Default::default(), Default::default(), None),
            Err(e) => (Default::default(), Default::default(), Some(format!("{}: {e}", path.display()))),
        };
        Table {
            leases,
            generations,
            workspace_paths: Default::default(),
            unreadable,
            dirty: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn peek_next_generation(&self, workspace_id: &str) -> u64 {
        let persisted = self.generations.get(workspace_id).copied().unwrap_or(0);
        let active =
            self.leases.values().filter(|l| l.workspace_id == workspace_id).map(|l| l.generation).max().unwrap_or(0);
        persisted.max(active) + 1
    }

    pub fn next_generation(&mut self, workspace_id: &str) -> u64 {
        let next = self.peek_next_generation(workspace_id);
        self.generations.insert(workspace_id.to_string(), next);
        next
    }

    pub fn snapshot(&self) -> crate::orchestration::types::LeaseFile {
        crate::orchestration::types::LeaseFile { leases: self.leases.clone(), generations: self.generations.clone() }
    }

    pub fn take_dirty(&self) -> bool {
        self.dirty.swap(false, std::sync::atomic::Ordering::SeqCst)
    }

    pub fn mark_dirty(&self) {
        self.dirty.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// One write token per acquisition: 32 bytes from the platform CSPRNG.
pub const TOKEN_BYTES: usize = 32;

/// What the decision needs about the terminal a lease binds, gathered under the
/// state lock from the terminal registry: no probing, no IO.
#[derive(Clone, Debug, PartialEq)]
pub struct TerminalFacts {
    pub address: String,
    /// Live, with the pid and creation time a lease binds to.
    pub state: TerminalState,
    pub pid: u32,
    pub started_ms: u64,
    /// The observed exit, when the holder proved the program ended.
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TerminalState {
    Live,
    /// Finished with the exit above: the holder proved the process exited.
    Finished,
}

impl TerminalFacts {
    /// Stale means the holder proved the process exited: finished with an exit
    /// code or a signal. Expiry is never evidence.
    pub fn exit_is_proven(&self) -> bool {
        self.state == TerminalState::Finished && (self.exit_code.is_some() || self.signal.is_some())
    }
}

/// Facts gathered before the lock: whether the recovery barrier stands, and how
/// the lease file was read.
#[derive(Clone, Debug, Default)]
pub struct Facts {
    pub barrier: bool,
    /// Set when the lease file could not be read: no record can be trusted, so
    /// every decision blocks.
    pub unreadable: Option<String>,
}

/// What a caller asks the decision for. The token digest is filled by
/// [`acquire`]; the token itself never reaches a record.
#[derive(Clone, Debug)]
pub struct Request {
    /// "acquire", "heartbeat", "release", "prune", or "list".
    pub action: &'static str,
    pub workspace_id: String,
    pub lease_id: Option<String>,
    /// The generation the caller claims; None for callers that own none yet.
    pub generation: Option<u64>,
    /// Hex digest of the presented capability; None where no capability applies.
    pub capability_digest: Option<String>,
    /// True when an acquire's digest was minted by the caller (the daemon's
    /// delegate path) before terminal start, rather than by ~Store::apply~.
    pub capability_supplied: bool,
    pub terminal: Option<String>,
    pub mode: Option<LeaseMode>,
    pub now_ms: u64,
}

/// The verdict plus the records to write. The decision itself performs no IO;
/// the caller applies and persists these.
#[derive(Debug)]
pub enum Verdict {
    Grant {
        record: LeaseRecord,
    },
    Extend {
        record: LeaseRecord,
    },
    Release {
        remove_lease_id: String,
    },
    /// Records are unchanged; the reason is for the caller's report.
    Keep {
        reason: &'static str,
    },
}

/// The error kinds a lease decision produces, so tests and callers assert on
/// kinds and fields rather than message text.
pub const KIND_BARRIER: &str = "recovery_required";
pub const KIND_HELD: &str = "workspace_busy";
pub const KIND_NOT_LIVE: &str = "terminal_not_live";
pub const KIND_FORBIDDEN: &str = "capability_mismatch";
pub const KIND_NOT_FOUND: &str = "lease_not_found";
pub const KIND_UNREADABLE: &str = "unavailable";
pub const KIND_DIGEST_INVALID: &str = "invalid_capability_digest";
pub const KIND_DIGEST_TAKEN: &str = "capability_digest_taken";

fn supplied_digest(table: &Table, request: &Request) -> Result<Option<String>, RpcError> {
    let Some(digest) = &request.capability_digest else {
        if request.capability_supplied {
            return Err(err(
                KIND_DIGEST_INVALID,
                "capability_supplied is set but no digest was supplied".into(),
                "mint the capability first (`torcho delegate` does), then pass its digest".into(),
            ));
        }
        return Ok(None);
    };
    if !request.capability_supplied {
        return Err(err(
            KIND_DIGEST_INVALID,
            "a capability digest was supplied without recording it as caller-supplied".into(),
            "set capability_supplied alongside the digest, as `torcho delegate` does".into(),
        ));
    }
    let valid = digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    if !valid {
        return Err(err(
            KIND_DIGEST_INVALID,
            format!("capability digest {digest:?} is not exactly 64 lowercase hex characters"),
            "mint a 256-bit capability and pass its hex digest unchanged; `torcho delegate` does this".into(),
        ));
    }
    if request.mode == Some(LeaseMode::Read) {
        return Err(err(
            KIND_DIGEST_INVALID,
            "a read lease carries no capability, so a supplied digest is refused".into(),
            "acquire read leases without a digest; write leases carry the capability".into(),
        ));
    }
    if table
        .leases
        .values()
        .any(|lease| lease.verification != Verification::Stale && lease.capability_digest == *digest)
    {
        return Err(err(
            KIND_DIGEST_TAKEN,
            format!("capability digest {digest:?} is already carried by a live lease"),
            "mint a fresh capability per acquisition; `torcho delegate` does this".into(),
        ));
    }
    Ok(Some(digest.clone()))
}

fn err(kind: &'static str, message: String, hint: String) -> RpcError {
    RpcError::new(kind, message, hint)
}

fn capability_hint() -> String {
    "the capability is held by the terminal's own process; to free the workspace run `torcho lease release` as its owner or with a discretionary reason".into()
}

/// The one decision point. Called only while `Core.state` is held, with facts
/// already gathered; asserts the lock in debug builds and performs no IO.
pub fn decide(
    table: &BTreeMap<String, LeaseRecord>,
    request: &Request,
    facts: &Facts,
    terminal: Option<&TerminalFacts>,
) -> Result<Verdict, RpcError> {
    debug_assert!(crate::runtime::holding_state_lock(), "decide runs under the core state lock");
    if facts.barrier {
        return Err(err(
            KIND_BARRIER,
            format!("{} is blocked by the recovery barrier", request.action),
            barrier_hint(),
        ));
    }
    if let Some(why) = &facts.unreadable {
        return Err(err(
            KIND_UNREADABLE,
            format!("lease records cannot be read: {why}"),
            "the records are uncertain, so no lease decision can be taken until a person inspects them".into(),
        ));
    }
    match request.action {
        "acquire" => decide_acquire(table, request, facts, terminal),
        "heartbeat" => decide_heartbeat(table, request),
        "release" => decide_release(table, request, terminal),
        "prune" => decide_prune(table, request),
        "list" => Ok(Verdict::Keep { reason: "list writes nothing" }),
        other => Err(RpcError::invalid_params(format!("unknown lease action {other:?}"))),
    }
}

pub(crate) fn barrier_hint() -> String {
    "a person must inspect the audit log, then run `torcho lease clear-barrier --reason ...`".into()
}

fn decide_acquire(
    table: &BTreeMap<String, LeaseRecord>,
    request: &Request,
    facts: &Facts,
    terminal: Option<&TerminalFacts>,
) -> Result<Verdict, RpcError> {
    let terminal = terminal.ok_or_else(|| {
        err(
            KIND_NOT_LIVE,
            format!("workspace {} has no terminal to bind", request.workspace_id),
            "a lease binds a live terminal; dispatch one first".into(),
        )
    })?;
    if terminal.state != TerminalState::Live {
        return Err(err(
            KIND_NOT_LIVE,
            format!("terminal {} is not live", terminal.address),
            "a lease binds a live terminal; dispatch one first".into(),
        ));
    }
    let mode = request.mode.ok_or_else(|| RpcError::invalid_params("acquire requires a lease mode"))?;
    if facts.barrier {
        unreachable!("the barrier is checked before this point");
    }
    let held = table.values().any(|lease| {
        lease.workspace_id == request.workspace_id
            && lease.mode == LeaseMode::Write
            && lease.verification != Verification::Stale
    });
    if held {
        let lease = table
            .values()
            .find(|l| l.workspace_id == request.workspace_id && l.mode == LeaseMode::Write)
            .expect("held");
        let hint = if lease.verification == Verification::Blocked {
            "its exit fact is unknown, so the lease cannot be reclaimed; run `torcho lease list` and, if a person decides so, `torcho lease release --reason ...`".to_string()
        } else {
            capability_hint()
        };
        return Err(err(
            KIND_HELD,
            format!("workspace {} already holds a write lease {}", request.workspace_id, lease.lease_id),
            hint,
        ));
    }
    let lease = LeaseRecord {
        lease_id: crate::platform::random_hex(),
        generation: 1,
        capability_digest: String::new(),
        workspace_id: request.workspace_id.clone(),
        path: String::new(),
        terminal: terminal.address.clone(),
        pid: terminal.pid,
        started_ms: terminal.started_ms,
        mode,
        created_ms: request.now_ms,
        expires_ms: request.now_ms + LEASE_HEARTBEAT_MS,
        verification: Verification::Active,
        blocked: None,
    };
    Ok(Verdict::Grant { record: lease })
}

fn decide_heartbeat(table: &BTreeMap<String, LeaseRecord>, request: &Request) -> Result<Verdict, RpcError> {
    let lease = lease_for(table, request)?;
    check_capability(lease, request)?;
    let mut renewed = lease.clone();
    renewed.expires_ms = request.now_ms + LEASE_HEARTBEAT_MS;
    Ok(Verdict::Extend { record: renewed })
}

fn decide_release(
    table: &BTreeMap<String, LeaseRecord>,
    request: &Request,
    terminal: Option<&TerminalFacts>,
) -> Result<Verdict, RpcError> {
    let lease = lease_for(table, request)?;
    let bound = terminal.filter(|t| t.address == lease.terminal);
    let exit_proven = bound.is_some_and(|t| t.exit_is_proven());
    let owner_alive = match bound {
        Some(t) => matches!(t.state, TerminalState::Live),
        None => lease.verification != Verification::Blocked,
    };
    match (&lease.verification, owner_alive, exit_proven) {
        (Verification::Stale, _, _) | (_, false, true) => {}
        (Verification::Active | Verification::Blocked, true, _) => {
            return Err(err(
                "discretion_release",
                format!("lease {} is bound to live terminal {}", lease.lease_id, lease.terminal),
                "its owner is not proven dead; run `torcho lease release --reason ...` to release it as a person, and the audit will record a discretionary release".into(),
            ));
        }
        (Verification::Blocked, _, _) => {
            return Ok(Verdict::Keep { reason: "blocked leases are never released automatically" });
        }
        (_, false, _) => return Ok(Verdict::Keep { reason: "the exit fact is unknown, so the lease stays" }),
    }
    Ok(Verdict::Release { remove_lease_id: lease.lease_id.clone() })
}

fn decide_prune(table: &BTreeMap<String, LeaseRecord>, request: &Request) -> Result<Verdict, RpcError> {
    let lease = lease_for(table, request)?;
    if lease.verification != Verification::Stale {
        return Ok(Verdict::Keep {
            reason: "not stale; blocked records are never collected and expiry alone never reclaims",
        });
    }
    Ok(Verdict::Release { remove_lease_id: lease.lease_id.clone() })
}

fn lease_for<'a>(table: &'a BTreeMap<String, LeaseRecord>, request: &Request) -> Result<&'a LeaseRecord, RpcError> {
    let lease = match (&request.lease_id, &request.workspace_id) {
        (Some(id), _) => table.get(id),
        (None, workspace) if !workspace.is_empty() => table.values().find(|l| &l.workspace_id == workspace).or(None),
        _ => None,
    };
    lease.ok_or_else(|| {
        err(KIND_NOT_FOUND, "no lease for this call".into(), "run `torcho lease list` to see what is held".into())
    })
}

fn check_capability(lease: &LeaseRecord, request: &Request) -> Result<(), RpcError> {
    let presented = request
        .capability_digest
        .as_deref()
        .ok_or_else(|| err(KIND_FORBIDDEN, "this call carries no capability".into(), capability_hint()))?;
    let generation = request
        .generation
        .ok_or_else(|| err(KIND_FORBIDDEN, "this call carries no lease generation".into(), capability_hint()))?;
    if generation != lease.generation {
        return Err(err(
            KIND_FORBIDDEN,
            format!("lease {} is at generation {}, not {}", lease.lease_id, lease.generation, generation),
            capability_hint(),
        ));
    }
    if !crate::orchestration::identity::digest_eq(presented, &lease.capability_digest) {
        return Err(err(
            KIND_FORBIDDEN,
            format!("the capability presented does not match lease {}", lease.lease_id),
            capability_hint(),
        ));
    }
    Ok(())
}

/// Runs a test under the same lock-depth bookkeeping `Core::lock` uses, so the
/// debug assertion in [`decide`] is exercised for real without a daemon.
#[cfg(test)]
pub(crate) fn under_state_lock_for_tests<T>(f: impl FnOnce() -> T) -> T {
    crate::runtime::take_state_lock_depth_for_tests();
    let out = f();
    crate::runtime::release_state_lock_depth_for_tests();
    out
}

/// The store a lease table lives beside, wired to its files.
pub struct Store {
    pub dir: PathBuf,
    pub barrier: Barrier,
    pub audit: Audit,
}

impl Store {
    pub fn new(dir: &Path) -> Store {
        Store { dir: dir.to_path_buf(), barrier: Barrier::new(dir), audit: Audit::new(dir) }
    }

    /// Applies Grant, Extend, and Keep decisions in memory under `Core.state`.
    /// Deletions (`Verdict::Release`) must go through `release_audited_async` or
    /// `release_audited_blocking` so `leases.json` is written only by the
    /// single ordered writer outside `Core.state`.
    pub fn apply(
        &self,
        table: &mut Table,
        request: &Request,
        facts: &Facts,
        terminal: Option<&TerminalFacts>,
    ) -> Result<ApplyOutcome, RpcError> {
        #[cfg(test)]
        crate::runtime::take_state_lock_depth_for_tests();
        let verdict = decide(&table.leases, request, facts, terminal);
        #[cfg(test)]
        crate::runtime::release_state_lock_depth_for_tests();
        let verdict = verdict?;
        match verdict {
            Verdict::Grant { record } => {
                let supplied = supplied_digest(table, request)?;
                let path = table.workspace_paths.get(&record.workspace_id).cloned().unwrap_or_default();
                let terminal = terminal.expect("grant implies terminal");
                let acquire = Acquire::new(&record.workspace_id, &path, terminal, request.now_ms);
                let mut record = record;
                record.lease_id = acquire.record.lease_id.clone();
                record.generation = table.next_generation(&record.workspace_id);
                let token = match supplied {
                    Some(digest) => {
                        record.capability_digest = digest;
                        Vec::new()
                    }
                    None => {
                        record.capability_digest = acquire.digest.clone();
                        acquire.token
                    }
                };
                table.leases.insert(record.lease_id.clone(), record.clone());
                table.mark_dirty();
                Ok(ApplyOutcome::Granted { lease: record, token })
            }
            Verdict::Extend { record } => {
                table.leases.insert(record.lease_id.clone(), record.clone());
                table.mark_dirty();
                Ok(ApplyOutcome::Extended { lease: record })
            }
            Verdict::Release { .. } => {
                Err(RpcError::internal("lease deletion must use release_audited_async or release_audited_blocking"))
            }
            Verdict::Keep { reason } => Ok(ApplyOutcome::Kept { reason }),
        }
    }

    /// Prunes the stale set one audited deletion at a time through the single
    /// ordered `Writer`, stopping at the first error or kept lease.
    pub fn prune(
        &self,
        table: &mut Table,
        writer: &crate::orchestration::persistence::Writer,
        facts: &Facts,
        now_ms: u64,
    ) -> Result<PruneOutcome, RpcError> {
        if facts.barrier {
            return Err(err(KIND_BARRIER, "prune is blocked by the recovery barrier".into(), barrier_hint()));
        }
        if let Some(why) = &facts.unreadable {
            return Err(err(
                KIND_UNREADABLE,
                format!("lease records cannot be read: {why}"),
                "the records are uncertain, so no lease decision can be taken until a person inspects them".into(),
            ));
        }
        let stale: Vec<String> = table
            .leases
            .values()
            .filter(|lease| lease.verification == Verification::Stale)
            .map(|lease| lease.lease_id.clone())
            .collect();
        let mut released = Vec::new();
        for lease_id in stale {
            let req = AuditedReleaseParams {
                lease_id: lease_id.clone(),
                action: "prune",
                discretionary: false,
                reason: None,
                now_ms,
                owner_auth: None,
                run_decide: true,
            };
            match release_table_audited_blocking(self, writer, table, &req, None)? {
                ReleaseOutcome::Released => released.push(lease_id),
                ReleaseOutcome::Kept(reason) => return Ok(PruneOutcome { released, stopped: Some(reason) }),
            }
        }
        Ok(PruneOutcome { released, stopped: None })
    }

    /// The acquire path, as apply for Grant: decide, mint, store the digest,
    /// return the token for the terminal's spawn environment.
    pub fn try_acquire(
        &self,
        table: &mut Table,
        workspace_id: &str,
        path: &str,
        terminal: &TerminalFacts,
        now_ms: u64,
    ) -> Result<LeaseRecord, RpcError> {
        table.workspace_paths.insert(workspace_id.to_string(), path.to_string());
        let request = Request {
            action: "acquire",
            workspace_id: workspace_id.to_string(),
            lease_id: None,
            generation: None,
            capability_digest: None,
            capability_supplied: false,
            terminal: Some(terminal.address.clone()),
            mode: Some(LeaseMode::Write),
            now_ms,
        };
        let facts = Facts { barrier: self.barrier.is_set(), unreadable: None };
        match self.apply(table, &request, &facts, Some(terminal))? {
            ApplyOutcome::Granted { lease, token } => {
                let _ = token;
                Ok(lease)
            }
            _ => Err(crate::rpc::RpcError::internal("unexpected verdict")),
        }
    }
}

/// What [`Store::apply`] did.
#[derive(Debug)]
pub enum ApplyOutcome {
    /// New lease; the token goes to the terminal's spawn environment only.
    Granted {
        lease: LeaseRecord,
        token: Vec<u8>,
    },
    Extended {
        lease: LeaseRecord,
    },
    Kept {
        reason: &'static str,
    },
}

/// What [`Store::prune`] did: every audited release it made, and why it
/// stopped early, if it did.
#[derive(Debug)]
pub struct PruneOutcome {
    pub released: Vec<String>,
    pub stopped: Option<&'static str>,
}

/// The daemon's lease tables, wired to their files.
pub struct LeaseTables {
    pub table: Table,
    pub store: Store,
}

impl LeaseTables {
    pub fn new(state_dir: &Path) -> std::io::Result<LeaseTables> {
        let dir = state_dir.join(super::DIR);
        std::fs::create_dir_all(&dir)?;
        Ok(LeaseTables { table: Table::load(&dir.join(FILE)), store: Store::new(&dir) })
    }
}

/// Classifies every lease bound to a finished terminal at the moment the
/// daemon observes the exit.
pub fn classify_on_finish(table: &mut Table, terminal: &TerminalFacts, now_ms: u64) -> usize {
    let mut classified = 0;
    for lease in table.leases.values_mut() {
        if lease.terminal != terminal.address {
            continue;
        }
        if terminal.exit_is_proven() {
            lease.verification = Verification::Stale;
            lease.blocked = None;
        } else {
            lease.verification = Verification::Blocked;
            let why = match (terminal.exit_code, terminal.signal) {
                (None, None) => "the terminal finished without an observed exit fact".to_string(),
                (code, signal) => format!("the terminal finished with exit {code:?} signal {signal:?}"),
            };
            lease.blocked = Some(why);
        }
        lease.expires_ms = lease.expires_ms.max(now_ms);
        classified += 1;
    }
    if classified > 0 {
        table.mark_dirty();
    }
    classified
}

/// The write capability: 32 bytes from the platform CSPRNG.
pub fn mint_capability() -> (Vec<u8>, String) {
    let mut bytes = [0u8; TOKEN_BYTES];
    crate::platform::random_bytes(&mut bytes);
    let digest = hex_digest(&bytes);
    (bytes.to_vec(), digest)
}

pub fn hex_digest(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

/// Owned-write lease for one workspace, applied by callers that already hold
/// the state lock. Kept here so the acquire path is testable without a daemon.
pub struct Acquire {
    pub token: Vec<u8>,
    pub digest: String,
    pub record: LeaseRecord,
}

impl Acquire {
    /// Binds a fresh lease to the given terminal facts and mints the capability.
    /// The token goes only to the terminal's spawn environment; the digest is
    /// all a record ever holds (I16).
    pub fn new(workspace_id: &str, path: &str, terminal: &TerminalFacts, now_ms: u64) -> Acquire {
        let (token, digest) = mint_capability();
        let record = LeaseRecord {
            lease_id: crate::platform::random_hex(),
            generation: 1,
            capability_digest: digest.clone(),
            workspace_id: workspace_id.to_string(),
            path: path.to_string(),
            terminal: terminal.address.clone(),
            pid: terminal.pid,
            started_ms: terminal.started_ms,
            mode: LeaseMode::Write,
            created_ms: now_ms,
            expires_ms: now_ms + LEASE_HEARTBEAT_MS,
            verification: Verification::Active,
            blocked: None,
        };
        Acquire { token, digest, record }
    }
}
