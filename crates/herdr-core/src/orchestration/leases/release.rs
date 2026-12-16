use crate::orchestration::audit::{Audit, AuditEvent};
use crate::orchestration::barrier::Barrier;
use crate::orchestration::persistence::Writer;
use crate::orchestration::types::LeaseRecord;
use crate::rpc::RpcError;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use super::{
    Facts, KIND_BARRIER, KIND_FORBIDDEN, KIND_UNREADABLE, Request, Store, Table, TerminalFacts, Verdict, barrier_hint,
    decide,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReleaseOutcome {
    Released,
    Kept(&'static str),
}

pub struct OwnerAuth {
    pub generation: Option<u64>,
    pub capability_digest: Option<String>,
}

pub struct AuditedReleaseParams {
    pub lease_id: String,
    pub action: &'static str,
    pub discretionary: bool,
    pub reason: Option<String>,
    pub now_ms: u64,
    pub owner_auth: Option<OwnerAuth>,
    pub run_decide: bool,
}

pub(crate) fn check_release_preconditions(
    table: &Table,
    store: &Store,
    req: &AuditedReleaseParams,
    terminal: Option<&TerminalFacts>,
) -> Result<Option<String>, RpcError> {
    if store.barrier.is_set() {
        return Err(RpcError::new(
            KIND_BARRIER,
            format!("{} is blocked by the recovery barrier", req.action),
            barrier_hint(),
        ));
    }
    if let Some(why) = &table.unreadable {
        return Err(RpcError::new(
            KIND_UNREADABLE,
            format!("lease records cannot be read: {why}"),
            "the records are uncertain, so no lease decision can be taken until a person inspects them",
        ));
    }
    let lease = table.leases.get(&req.lease_id).ok_or_else(|| {
        RpcError::new(
            "not_found",
            format!("no lease {}", req.lease_id),
            "run `torcho ls` and `torcho workspace ls` to see what exists",
        )
    })?;
    if req.discretionary {
        if req.reason.as_deref().is_none_or(|r| r.trim().is_empty()) {
            return Err(RpcError::invalid_params("a discretionary release requires a non-empty reason"));
        }
        return Ok(Some(lease.workspace_id.clone()));
    }
    if let Some(auth) = &req.owner_auth {
        let matches_gen = auth.generation == Some(lease.generation);
        let matches_digest = auth
            .capability_digest
            .as_deref()
            .is_some_and(|presented| crate::orchestration::identity::digest_eq(presented, &lease.capability_digest));
        if !matches_gen || !matches_digest {
            return Err(RpcError::new(
                KIND_FORBIDDEN,
                "the capability does not match the target lease and generation",
                "present the owner's capability or use a coordinator discretionary release with a reason",
            ));
        }
        return Ok(Some(lease.workspace_id.clone()));
    }
    if req.run_decide {
        let request = Request {
            action: if req.action == "prune" { "prune" } else { "release" },
            workspace_id: lease.workspace_id.clone(),
            lease_id: Some(req.lease_id.clone()),
            generation: Some(lease.generation),
            capability_digest: Some(lease.capability_digest.clone()),
            capability_supplied: false,
            terminal: None,
            mode: None,
            now_ms: req.now_ms,
        };
        let facts = Facts { barrier: false, unreadable: None };
        match decide(&table.leases, &request, &facts, terminal) {
            Ok(Verdict::Release { .. }) => {}
            Ok(Verdict::Keep { reason }) => {
                return Err(RpcError::new("not_released", reason, "inspect torcho doctor"));
            }
            Ok(other) => return Err(RpcError::internal(format!("release produced {other:?}"))),
            Err(e) => return Err(e),
        }
    }
    Ok(Some(lease.workspace_id.clone()))
}

fn append_attempt(
    audit: &Audit,
    operation_id: &str,
    workspace_id: &str,
    req: &AuditedReleaseParams,
) -> Result<(), RpcError> {
    audit
        .append(&AuditEvent::Attempt {
            operation_id: operation_id.to_string(),
            lease_id: req.lease_id.clone(),
            workspace_id: workspace_id.to_string(),
            action: req.action.to_string(),
            discretionary: req.discretionary,
            reason: req.reason.clone(),
            ms: req.now_ms,
        })
        .map_err(|e| RpcError::internal(format!("cannot append the audit attempt: {e}")))
}

fn raise_barrier(barrier: &Barrier, detail: &str, user_msg: &str) -> RpcError {
    if let Err(io_err) = barrier.raise(detail) {
        return RpcError::internal(format!("{detail}; also failed to write recovery barrier: {io_err}"));
    }
    RpcError::new(KIND_BARRIER, user_msg, barrier_hint())
}

fn append_result(
    audit: &Audit,
    barrier: &Barrier,
    operation_id: &str,
    req: &AuditedReleaseParams,
) -> Result<(), RpcError> {
    if let Err(e) = audit.append(&AuditEvent::Result {
        operation_id: operation_id.to_string(),
        lease_id: req.lease_id.clone(),
        ms: crate::runtime::now_ms(),
        ok: true,
        discretionary: req.discretionary,
        reason: req.reason.clone(),
    }) {
        let message = e.to_string();
        return Err(raise_barrier(
            barrier,
            &format!(
                "the result line for lease {} could not be written: {message}; operation {operation_id}",
                req.lease_id
            ),
            &format!("lease {} was deleted but its audit result could not be persisted: {message}", req.lease_id),
        ));
    }
    Ok(())
}

fn remove_and_enqueue(table: &mut Table, writer: &Writer, lease_id: &str) -> Result<u64, RpcError> {
    table.leases.remove(lease_id);
    table.mark_dirty();
    let bytes = serde_json::to_vec(&table.snapshot())
        .map_err(|e| RpcError::internal(format!("cannot serialize the lease table: {e}")))?;
    let _ = table.take_dirty();
    Ok(writer.save_sync_dir(bytes))
}

/// Unified out-of-lock audited lease release serialized by `Core.lease_release_gate`.
pub async fn release_audited_async(
    core: &crate::runtime::Core,
    req: AuditedReleaseParams,
    terminal: Option<TerminalFacts>,
) -> Result<ReleaseOutcome, RpcError> {
    let _gate = core.lease_release_gate.lock().await;
    let store = Store::new(&core.paths.state.join(crate::orchestration::DIR));

    let (workspace_id, writer) = {
        let st = core.lock();
        let ws = match check_release_preconditions(&st.orchestration.leases, &store, &req, terminal.as_ref()) {
            Ok(Some(ws)) => ws,
            Ok(None) => return Ok(ReleaseOutcome::Released),
            Err(e) if e.kind == "not_released" && req.action == "prune" => {
                return Ok(ReleaseOutcome::Kept("not stale; blocked records are never collected"));
            }
            Err(e) => return Err(e),
        };
        let writer =
            st.orchestration.leases_writer().ok_or_else(|| RpcError::internal("leases writer is unavailable"))?;
        (ws, writer)
    };

    let operation_id = crate::platform::random_hex();
    let audit = store.audit.clone();
    let op_clone = operation_id.clone();
    let ws_clone = workspace_id.clone();
    let req_attempt = AuditedReleaseParams {
        lease_id: req.lease_id.clone(),
        action: req.action,
        discretionary: req.discretionary,
        reason: req.reason.clone(),
        now_ms: req.now_ms,
        owner_auth: None,
        run_decide: false,
    };
    tokio::task::spawn_blocking(move || append_attempt(&audit, &op_clone, &ws_clone, &req_attempt))
        .await
        .map_err(|e| RpcError::internal(format!("audit attempt task failed: {e}")))??;

    let version = {
        let mut st = core.lock();
        remove_and_enqueue(&mut st.orchestration.leases, &writer, &req.lease_id)?
    };

    let flush_res = tokio::time::timeout(Duration::from_secs(10), writer.flush_version(version)).await;
    let flush_err = match flush_res {
        Ok(Ok(())) => None,
        Ok(Err(e)) => Some(e.to_string()),
        Err(_) => Some("persistence timed out".to_string()),
    };
    if let Some(message) = flush_err {
        let barrier = store.barrier.clone();
        let lease_id = req.lease_id.clone();
        let detail = format!("the record file or directory for lease {lease_id} could not be flushed: {message}");
        let user_msg = format!("lease {lease_id} was deleted but its record file could not be flushed: {message}");
        let err = tokio::task::spawn_blocking(move || raise_barrier(&barrier, &detail, &user_msg))
            .await
            .map_err(|e| RpcError::internal(format!("barrier task failed: {e}")))?;
        return Err(err);
    }

    let audit = store.audit.clone();
    let barrier = store.barrier.clone();
    let op_clone = operation_id.clone();
    tokio::task::spawn_blocking(move || append_result(&audit, &barrier, &op_clone, &req))
        .await
        .map_err(|e| RpcError::internal(format!("audit result task failed: {e}")))??;

    Ok(ReleaseOutcome::Released)
}

/// Blocking audited lease release for `Core::start` (before Tokio starts) with
/// `Core.state` dropped around all disk I/O and fsyncs.
pub fn release_audited_blocking(
    core: &crate::runtime::Core,
    req: AuditedReleaseParams,
    terminal: Option<&TerminalFacts>,
) -> Result<ReleaseOutcome, RpcError> {
    let store = Store::new(&core.paths.state.join(crate::orchestration::DIR));
    let (workspace_id, writer) = {
        let st = core.lock();
        let ws = match check_release_preconditions(&st.orchestration.leases, &store, &req, terminal) {
            Ok(Some(ws)) => ws,
            Ok(None) => return Ok(ReleaseOutcome::Released),
            Err(e) if e.kind == "not_released" && req.action == "prune" => {
                return Ok(ReleaseOutcome::Kept("not stale; blocked records are never collected"));
            }
            Err(e) => return Err(e),
        };
        let writer =
            st.orchestration.leases_writer().ok_or_else(|| RpcError::internal("leases writer is unavailable"))?;
        (ws, writer)
    };

    let operation_id = crate::platform::random_hex();
    append_attempt(&store.audit, &operation_id, &workspace_id, &req)?;

    let version = {
        let mut st = core.lock();
        remove_and_enqueue(&mut st.orchestration.leases, &writer, &req.lease_id)?
    };

    if let Err(e) = writer.flush_version_blocking(version) {
        let message = e.to_string();
        return Err(raise_barrier(
            &store.barrier,
            &format!("the record file or directory for lease {} could not be flushed: {message}", req.lease_id),
            &format!("lease {} was deleted but its record file could not be flushed: {message}", req.lease_id),
        ));
    }

    append_result(&store.audit, &store.barrier, &operation_id, &req)?;
    Ok(ReleaseOutcome::Released)
}

/// Blocking audited lease release for standalone `Table` + `Writer` (unit tests and `Store::prune`).
pub fn release_table_audited_blocking(
    store: &Store,
    writer: &Writer,
    table: &mut Table,
    req: &AuditedReleaseParams,
    terminal: Option<&TerminalFacts>,
) -> Result<ReleaseOutcome, RpcError> {
    let workspace_id = match check_release_preconditions(table, store, req, terminal) {
        Ok(Some(ws)) => ws,
        Ok(None) => return Ok(ReleaseOutcome::Released),
        Err(e) if e.kind == "not_released" && req.action == "prune" => {
            return Ok(ReleaseOutcome::Kept("not stale; blocked records are never collected"));
        }
        Err(e) => return Err(e),
    };
    let operation_id = crate::platform::random_hex();
    append_attempt(&store.audit, &operation_id, &workspace_id, req)?;
    let version = remove_and_enqueue(table, writer, &req.lease_id)?;
    if let Err(e) = writer.flush_version_blocking(version) {
        let message = e.to_string();
        return Err(raise_barrier(
            &store.barrier,
            &format!("the record file or directory for lease {} could not be flushed: {message}", req.lease_id),
            &format!("lease {} was deleted but its record file could not be flushed: {message}", req.lease_id),
        ));
    }
    append_result(&store.audit, &store.barrier, &operation_id, req)?;
    Ok(ReleaseOutcome::Released)
}

/// One audited deletion, in the fixed order: attempt (append, fsync), delete
/// with a completed record write, directory fsync, result (append, fsync).
#[allow(clippy::too_many_arguments)]
pub fn audited_delete(
    audit: &Audit,
    barrier: &Barrier,
    leases: &mut BTreeMap<String, LeaseRecord>,
    lease_id: &str,
    action: &'static str,
    reason: Option<&str>,
    now_ms: u64,
    persist: impl FnOnce(&BTreeMap<String, LeaseRecord>) -> Result<(), RpcError>,
    sync_dir: &dyn Fn() -> Result<(), RpcError>,
) -> Result<(), RpcError> {
    let operation_id = crate::platform::random_hex();
    let workspace_id = leases.get(lease_id).map(|l| l.workspace_id.clone()).unwrap_or_default();
    audit
        .append(&AuditEvent::Attempt {
            operation_id: operation_id.clone(),
            lease_id: lease_id.to_string(),
            workspace_id,
            action: action.to_string(),
            discretionary: action == "release_discretionary",
            reason: reason.map(str::to_owned),
            ms: now_ms,
        })
        .map_err(|e| RpcError::internal(format!("cannot append the audit attempt: {e}")))?;
    leases.remove(lease_id);
    if let Err(e) = persist(leases) {
        let message = e.message;
        return Err(raise_barrier(
            barrier,
            &format!("the record file for lease {lease_id} could not be rewritten: {message}"),
            &format!("lease {lease_id} was deleted but its record file could not be rewritten: {message}"),
        ));
    }
    if let Err(e) = sync_dir() {
        let message = e.message;
        return Err(raise_barrier(
            barrier,
            &format!("the directory could not be flushed after deleting lease {lease_id}: {message}"),
            &format!("lease {lease_id} was deleted but its directory could not be flushed: {message}"),
        ));
    }
    if let Err(e) = audit.append(&AuditEvent::Result {
        operation_id: operation_id.clone(),
        lease_id: lease_id.to_string(),
        ms: crate::runtime::now_ms(),
        ok: true,
        discretionary: action == "release_discretionary",
        reason: reason.map(str::to_owned),
    }) {
        let message = e.to_string();
        return Err(raise_barrier(
            barrier,
            &format!("the result line for lease {lease_id} could not be written: {message}; operation {operation_id}"),
            &format!("lease {lease_id} was deleted but its audit result could not be persisted: {message}"),
        ));
    }
    Ok(())
}

/// The production directory flush: open the directory and sync_all it, so the
/// record-file removal is durable before the result line claims it happened.
pub fn sync_directory(dir: &Path) -> Result<(), RpcError> {
    let opened =
        std::fs::File::open(dir).map_err(|e| RpcError::internal(format!("cannot open {}: {e}", dir.display())))?;
    opened.sync_all().map_err(|e| RpcError::internal(format!("cannot flush {}: {e}", dir.display())))
}
