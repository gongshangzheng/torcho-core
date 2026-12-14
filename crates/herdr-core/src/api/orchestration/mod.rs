//! Orchestration method handlers: the wire boundary for the workspace,
//! lease, run, and graph methods. Each handler resolves the caller's role
//! (child 4), checks it, and calls the shipped function named in the child
//! design's method table. Decisions stay in the orchestration modules;
//! this file only gathers facts, calls, and persists.

use super::*;
use crate::orchestration::graph;
use crate::orchestration::leases::{ApplyOutcome, Facts as LeaseFacts, Request, Store, TerminalFacts, TerminalState};
use crate::orchestration::roles::{Operation, Role};
use crate::orchestration::run::transition::Observed;
use crate::orchestration::run::{Event, Run, State as RunState};
use crate::orchestration::types::{LeaseMode, Verification};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

fn orch_dir(core: &Core) -> PathBuf {
    core.paths.state.join(crate::orchestration::DIR)
}

fn store(core: &Core) -> Store {
    Store::new(&orch_dir(core))
}

fn wire<T: serde::Serialize>(value: &T) -> String {
    serde_json::to_value(value).ok().and_then(|v| v.as_str().map(str::to_string)).unwrap_or_default()
}

fn lease_view(record: &crate::orchestration::types::LeaseRecord) -> LeaseView {
    LeaseView {
        lease_id: record.lease_id.clone(),
        generation: record.generation,
        capability_digest: record.capability_digest.clone(),
        workspace_id: record.workspace_id.clone(),
        path: record.path.clone(),
        terminal: record.terminal.clone(),
        pid: record.pid,
        started_ms: record.started_ms,
        mode: wire(&record.mode),
        created_ms: record.created_ms,
        expires_ms: record.expires_ms,
        verification: wire(&record.verification),
        blocked: record.blocked.clone(),
    }
}

fn workspace_view(record: &crate::orchestration::types::WorkspaceRecord) -> WorkspaceView {
    WorkspaceView {
        workspace_id: record.workspace_id.clone(),
        generation: record.generation,
        repo_id: record.repo_id.clone(),
        path: record.path.clone(),
        branch: record.branch.clone(),
        created_ms: record.created_ms,
        common_dir: record.common_dir.clone(),
        name: record.name.clone(),
    }
}

fn run_view(record: &Run) -> RunView {
    RunView {
        run_id: record.run_id.clone(),
        attempt: record.attempt,
        state: wire(&record.state),
        role: record.role.clone(),
        acceptance: record.acceptance.clone(),
        panel: wire(&record.panel),
        survival: wire(&record.survival),
        reclaim_policy: wire(&record.reclaim_policy),
        terminal: record.terminal.clone(),
        workspace_id: record.workspace_id.clone(),
        lease_id: record.lease_id.clone(),
        machine: record.machine.clone(),
        change: record.task.change.clone(),
        leaf: record.task.leaf.clone(),
        park_reason: record.park_reason.as_ref().and_then(|p| serde_json::to_value(p).ok()),
        report_status: wire(&record.report.status),
        report_location: record.report.location.clone(),
    }
}

fn gate(core: &Core, token: Option<&str>, operation: Operation) -> Result<Role, RpcError> {
    let role = if crate::orchestration::identity::coordinator(core, token) { Role::Coordinator } else { Role::Worker };
    crate::orchestration::roles::decide(role, operation)?;
    Ok(role)
}

/// Persist what the handler changed and publish the documents for it: the
/// one place a mutating handler ends, so publication happens on phase and
/// classification changes only.
async fn save(core: &Core) -> Result<(), RpcError> {
    {
        let mut st = core.lock();
        st.orchestration.save_dirty();
        crate::orchestration::docs::publish(core, &mut st);
    }
    core.flush_saved().await
}

fn terminal_facts(st: &crate::runtime::State, address: &str) -> Option<TerminalFacts> {
    let terminal = st.reg.terminals.values().find(|t| t.address == address)?;
    Some(TerminalFacts {
        address: terminal.address.clone(),
        state: if terminal.is_live() { TerminalState::Live } else { TerminalState::Finished },
        pid: terminal.pid.unwrap_or(0),
        started_ms: terminal.created_ms,
        exit_code: terminal.exit_code,
        signal: terminal.signal,
    })
}

fn not_found(what: &str, id: &str) -> RpcError {
    RpcError::new(
        "not_found",
        format!("no {what} {id}"),
        "run `torcho ls` and `torcho workspace ls` to see what exists".to_string(),
    )
}

mod delegate;
mod lease;
mod run;
mod workspace;

pub(in crate::api) use delegate::*;
pub(in crate::api) use lease::*;
pub(in crate::api) use run::*;
pub(in crate::api) use workspace::*;

pub(super) enum ReservationKind {
    Creating,
    Removing,
}

pub(super) struct WorkspaceReservation {
    core: Arc<Core>,
    kind: ReservationKind,
    key: String,
    armed: bool,
}

impl WorkspaceReservation {
    pub(super) fn new(core: Arc<Core>, kind: ReservationKind, key: String) -> Self {
        Self { core, kind, key, armed: true }
    }

    pub(super) fn release(mut self, st: &mut crate::runtime::State) {
        self.remove_from(st);
        self.armed = false;
    }

    fn remove_from(&self, st: &mut crate::runtime::State) {
        match self.kind {
            ReservationKind::Creating => {
                st.orchestration.workspaces.creating_workspaces.remove(&self.key);
            }
            ReservationKind::Removing => {
                st.orchestration.workspaces.removing_workspaces.remove(&self.key);
            }
        }
    }
}

impl Drop for WorkspaceReservation {
    fn drop(&mut self) {
        if self.armed {
            let mut st = self.core.lock();
            self.remove_from(&mut st);
        }
    }
}

pub(super) async fn graph_list(core: Ctx<'_>, p: GraphListParams) -> Result<graph::Report, RpcError> {
    if !core.startup_reconciled() {
        let detail = core.lock().orchestration.startup_error().map(|e| format!(": {e}")).unwrap_or_default();
        return Err(RpcError::new(
            crate::orchestration::admission::KIND_STARTUP,
            format!(
                "the startup reconcile of run records has not completed, so graph admission is unavailable{detail}"
            ),
            "run `torcho doctor` to inspect startup errors or clear the recovery barrier",
        ));
    }
    let checkout = PathBuf::from(&p.checkout);
    let target = graph::Target { checkout: &checkout, change: &p.change };
    let source = match graph::read_async(&target).await {
        Ok(leaves) => Ok(graph::GraphFacts { leaves, accepted: graph::accepted_async(&target).await }),
        Err(e) => Err(e),
    };
    let common = crate::orchestration::git::common_dir(&checkout).await.ok();
    let repo_id = {
        let st = core.lock();
        common
            .as_deref()
            .and_then(|c| st.orchestration.workspaces.repo_by_common_dir(c))
            .map(|r| r.repo_id)
            .unwrap_or_default()
    };
    let (target_result, live_runs) = plan_target(core, &checkout, &p.change, &source).await?;
    Ok(graph::report(&p.change, &repo_id, &source, &target_result, &live_runs, now_ms()))
}
