//! The run side of layer-wide recovery: classify every record into one of four
//! classes and act per class. Idempotent by construction — every action is a
//! function of observed state, so a second pass finds nothing to change — and
//! never verification: no evidence is written and no acceptance is rerun.

use crate::orchestration::leases::{Store, TerminalFacts, TerminalState};
use crate::orchestration::run::parking::{RELEASE_CONDITION, park_cause};
use crate::orchestration::run::transition::Observed;
use crate::orchestration::run::verdict::TerminalObservation;
use crate::orchestration::run::{Event, Outcome, ParkCause, ParkKind, Run, State, Survival, Table, make_handover};
use crate::orchestration::workspace;
use crate::rpc::RpcError;
use crate::terminals::Terminal;
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    Intact,
    Orphaned,
    Unknown,
    Missing,
    /// The run's machine line has not settled yet, so nothing is judged: the
    /// record is left byte-identical and classified again when the line settles.
    Deferred,
}

/// A machine line as the reconcile may read it: settled one way, the other, or
/// not yet settled. A line that has never been dialed is not a failed line, and
/// treating the two alike is what turned every restart into manual work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Line {
    Connected,
    Failed,
    NotYetKnown,
}

impl Class {
    pub fn name(&self) -> &'static str {
        match self {
            Class::Intact => "intact",
            Class::Orphaned => "orphaned",
            Class::Unknown => "unknown",
            Class::Missing => "missing",
            Class::Deferred => "deferred",
        }
    }
}

/// What classification reads, gathered by the caller before any lock: terminal
/// records, workspace records, and the connectedness of each machine line.
pub struct Facts<'a> {
    pub terminals: &'a BTreeMap<u32, Terminal>,
    pub workspaces: &'a workspace::Table,
    /// Each machine line's settled state. A machine with no entry here has not
    /// been dialed yet, so its runs are deferred rather than parked.
    pub lines: &'a BTreeMap<String, Line>,
    pub now_ms: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Verdict {
    pub run_id: String,
    pub attempt: u32,
    pub class: Class,
    pub detail: String,
    pub action: String,
    pub changed: bool,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Report {
    pub verdicts: Vec<Verdict>,
    pub changed: bool,
}

fn terminal_for<'a>(facts: &'a Facts<'_>, address: Option<&str>) -> Option<&'a Terminal> {
    let address = address?;
    facts.terminals.values().find(|t| t.address == address)
}

fn workspace_kept(facts: &Facts<'_>, record: &Run) -> bool {
    record
        .workspace_id
        .as_ref()
        .and_then(|id| facts.workspaces.workspaces.get(id))
        .is_some_and(|w| std::path::Path::new(&w.path).exists())
}

/// The line a record depends on: a local run depends on no line, so it reads as
/// connected, and a machine with no entry has not settled yet.
pub fn line_of(facts: &Facts<'_>, record: &Run) -> Line {
    match record.machine.as_ref() {
        None => Line::Connected,
        Some(machine) => facts.lines.get(machine).copied().unwrap_or(Line::NotYetKnown),
    }
}

fn line_connected(facts: &Facts<'_>, record: &Run) -> Option<bool> {
    match line_of(facts, record) {
        Line::Connected => Some(true),
        Line::Failed => Some(false),
        Line::NotYetKnown => None,
    }
}

/// The lease instance this run holds, when the table still carries it.
pub fn lease_of<'a>(
    leases: &'a crate::orchestration::leases::Table,
    record: &Run,
) -> Option<&'a crate::orchestration::types::LeaseRecord> {
    let id = record.lease_id.as_deref()?;
    leases.leases.get(id)
}

fn parent_finished(record: &Run, terminal: &Terminal, facts: &Facts<'_>) -> bool {
    if record.survival != Survival::EphemeralParent {
        return false;
    }
    if record.parent_exited_ms.is_some() {
        return true;
    }
    let parent_addr = record.parent_terminal.as_deref().or(terminal.parent.as_deref());
    let Some(parent) = parent_addr else {
        return false;
    };
    match facts.terminals.values().find(|t| t.address == parent) {
        Some(t) => !t.is_live(),
        None => !parent.contains('/'),
    }
}

/// Classify one record. Order matters: a finished record is intact (nothing to
/// do), then an exit observed under a finished parent is orphaned, then a record
/// this core cannot trust is unknown, and only a record whose terminal and
/// worktree are both gone is missing.
pub fn classify(record: &Run, facts: &Facts<'_>, leases: &crate::orchestration::leases::Table) -> (Class, String) {
    if record.state.is_terminal() || record.outcome == Some(Outcome::Missing) {
        return (Class::Intact, format!("run {} is already {}", record.run_id, record.state.name()));
    }
    let Some(address) = record.terminal.as_deref() else {
        return if workspace_kept(facts, record) {
            (Class::Unknown, format!("run {} names no terminal while its worktree stands", record.run_id))
        } else {
            (Class::Missing, format!("run {} names no terminal and its worktree is gone", record.run_id))
        };
    };
    let line = line_of(facts, record);
    if line == Line::NotYetKnown {
        return (
            Class::Deferred,
            format!(
                "run {} waits on machine {} whose line is not yet known",
                record.run_id,
                record.machine.as_deref().unwrap_or_default()
            ),
        );
    }
    if line == Line::Failed {
        return (
            Class::Unknown,
            format!(
                "machine {} line failed, so the mirror for {address} cannot be refreshed",
                record.machine.as_deref().unwrap_or_default()
            ),
        );
    }
    let Some(terminal) = terminal_for(facts, Some(address)) else {
        return if workspace_kept(facts, record) {
            (Class::Unknown, format!("terminal {address} is absent from the registry while the worktree still exists"))
        } else {
            (Class::Missing, format!("terminal {address} and the worktree are both gone"))
        };
    };
    let observed = TerminalObservation::from_terminal(terminal);
    if observed.exit_proven {
        if matches!(record.state, State::Settled | State::Verified) {
            return (
                Class::Intact,
                format!("terminal {address} exited with an observed fact; the run keeps its chain state"),
            );
        }
        if parent_finished(record, terminal, facts) {
            return (
                Class::Orphaned,
                format!("terminal {address} exited with an observed fact after its parent finished"),
            );
        }
        return (
            Class::Intact,
            format!("terminal {address} exited with an observed fact; the run keeps its chain state"),
        );
    }
    if park_cause(record, Some(terminal), line_connected(facts, record)).is_some() {
        return (Class::Unknown, format!("terminal {address} has no observable exit fact"));
    }
    let lease_matches = lease_of(leases, record).is_none_or(|lease| lease.terminal == address);
    if observed.live_with_pid && lease_matches && workspace_kept(facts, record) {
        return (Class::Intact, format!("terminal {address} is live and bound; the run keeps running"));
    }
    (Class::Unknown, format!("terminal {address} is live without a pid, so its program is unproven"))
}

/// Park an orphaned run in the Blocked-class orphan park. Nobody may resume it;
/// the abandon edge is its only way out.
fn park_orphaned(runs: &mut Table, record: &Run, detail: &str, now_ms: u64) -> Result<Run, RpcError> {
    let observed = Observed {
        park_kind: Some(ParkKind::Blocked),
        park_cause: Some(ParkCause::OrphanedObserved),
        park_detail: format!("orphaned_observed: {detail}"),
        park_release: RELEASE_CONDITION.into(),
        now_ms,
        ..Observed::default()
    };
    crate::orchestration::run::transition::apply(runs, &record.run_id, record.attempt, Event::Park, &observed)
}

fn park_unknown(runs: &mut Table, record: &Run, facts: &Facts<'_>, detail: &str) -> Result<Run, RpcError> {
    let terminal = terminal_for(facts, record.terminal.as_deref());
    let cause =
        terminal.and_then(|t| park_cause(record, Some(t), line_connected(facts, record))).unwrap_or(ParkCause::Other);
    let observed = Observed {
        park_kind: Some(ParkKind::NeedsAuthority),
        park_cause: Some(cause),
        park_detail: format!("recovery classified the run unknown: {detail}"),
        park_release: RELEASE_CONDITION.into(),
        now_ms: facts.now_ms,
        ..Observed::default()
    };
    crate::orchestration::run::transition::apply(runs, &record.run_id, record.attempt, Event::Park, &observed)
}

fn terminal_to_facts(t: &Terminal) -> TerminalFacts {
    TerminalFacts {
        address: t.address.clone(),
        state: if t.is_live() { TerminalState::Live } else { TerminalState::Finished },
        pid: t.pid.unwrap_or(0),
        started_ms: t.created_ms,
        exit_code: t.exit_code,
        signal: t.signal,
    }
}

/// Release the run's lease through the unified audited path.
fn release_lease(
    leases: &mut crate::orchestration::leases::Table,
    store: &Store,
    record: &Run,
    terminal: Option<&Terminal>,
    now_ms: u64,
) -> Result<(), RpcError> {
    let Some(lease) = lease_of(leases, record).cloned() else { return Ok(()) };
    let writer = crate::orchestration::persistence::Writer::new(store.dir.join(crate::orchestration::leases::FILE))
        .map_err(|e| RpcError::internal(format!("cannot open leases writer: {e}")))?;
    let bound = terminal.map(terminal_to_facts);
    let req = crate::orchestration::leases::AuditedReleaseParams {
        lease_id: lease.lease_id,
        action: "release",
        discretionary: false,
        reason: None,
        now_ms,
        owner_auth: None,
        run_decide: true,
    };
    match crate::orchestration::leases::release_table_audited_blocking(store, &writer, leases, &req, bound.as_ref())? {
        crate::orchestration::leases::ReleaseOutcome::Released => Ok(()),
        crate::orchestration::leases::ReleaseOutcome::Kept(reason) => Err(RpcError::new(
            "write_lease_not_verified_released",
            format!("lease for run {} was not released: {reason}", record.run_id),
            "the exit fact or the lease record is not yet enough to release; inspect `torcho lease list`",
        )),
    }
}

pub struct PendingOrphanRelease {
    pub run_id: String,
    pub attempt: u32,
    pub class: Class,
    pub detail: String,
    pub lease_id: Option<String>,
    pub terminal: Option<TerminalFacts>,
    pub park_wrote: bool,
}

fn park_unfinished_chain(runs: &mut Table, record: &Run, facts: &Facts<'_>) -> Result<(String, bool), RpcError> {
    let verified = record.chain_verified_count();
    let total = record.chain.as_ref().map_or(0, |chain| chain.steps.len());
    let observed = Observed {
        park_kind: Some(ParkKind::NeedsAuthority),
        park_cause: Some(ParkCause::Other),
        park_detail: format!(
            "chain_restart: recovery found an unfinished chain with {verified} of {total} steps verified; existing evidence is preserved and no step was advanced or re-verified"
        ),
        park_release: "decide retry after confirming the terminal and lease, or kill the terminal and abort".into(),
        now_ms: facts.now_ms,
        ..Observed::default()
    };
    crate::orchestration::run::transition::apply(runs, &record.run_id, record.attempt, Event::Park, &observed)?;
    Ok((
        "parked the unfinished chain for an explicit coordinator decision without advancing or re-verifying steps"
            .to_string(),
        true,
    ))
}

pub fn plan_reconcile(
    runs: &mut Table,
    leases: &crate::orchestration::leases::Table,
    facts: &Facts<'_>,
    store: &Store,
    only_machine: Option<&str>,
) -> Result<(Report, Vec<PendingOrphanRelease>), RpcError> {
    let mut report = Report::default();
    let mut pending_orphans = Vec::new();
    for record in runs.runs.values().cloned().collect::<Vec<_>>() {
        if let Some(machine) = only_machine
            && record.machine.as_deref() != Some(machine)
        {
            continue;
        }
        let (class, detail) = classify(&record, facts, leases);
        let (action, changed) = match class {
            Class::Intact => {
                if record.state == State::Executing
                    && record.chain.as_ref().is_some_and(|chain| chain.completed_ms.is_none())
                {
                    park_unfinished_chain(runs, &record, facts)?
                } else {
                    let mut stamped = false;
                    if matches!(record.state, State::Settled | State::Verified)
                        && terminal_for(facts, record.terminal.as_deref())
                            .is_some_and(|t| parent_finished(&record, t, facts))
                        && (record.parent_exited_ms.is_none() || record.handover.is_none())
                    {
                        let mut next = record.clone();
                        if next.parent_exited_ms.is_none() {
                            next.parent_exited_ms = Some(facts.now_ms);
                        }
                        if next.handover.is_none() {
                            next.handover =
                                Some(make_handover(&next, facts.workspaces, "parent_exited_unreaped", facts.now_ms));
                        }
                        runs.put(next)?;
                        stamped = true;
                    }
                    ("rebind and keep the chain state".to_string(), stamped)
                }
            }
            Class::Deferred => (
                format!(
                    "left untouched: {} line is not yet known, and the pass re-runs when it settles",
                    record.machine.as_deref().unwrap_or_default()
                ),
                false,
            ),
            Class::Orphaned => {
                let already_parked = record.state == State::Blocked
                    && record.park_reason.as_ref().is_some_and(|park| park.cause == ParkCause::OrphanedObserved);
                let (parked, park_wrote) = if already_parked {
                    (record.clone(), false)
                } else {
                    (park_orphaned(runs, &record, &detail, facts.now_ms)?, true)
                };
                if store.barrier.is_set() {
                    (
                        "stays parked in the orphaned Blocked park with its lease: the run cannot be abandoned because the recovery barrier stands after an unconfirmed lease deletion, so the audited release cannot be verified".to_string(),
                        park_wrote,
                    )
                } else {
                    let terminal = terminal_for(facts, parked.terminal.as_deref());
                    let exit_observed = parked
                        .last_exit
                        .observed_ms
                        .is_some_and(|_| parked.last_exit.code.is_some() || parked.last_exit.signal.is_some())
                        || terminal.is_some_and(|t| TerminalObservation::from_terminal(t).exit_proven);
                    if !exit_observed {
                        (
                            "stays parked in the orphaned Blocked park with its lease: the run cannot be abandoned because the child's exit fact is not observed".to_string(),
                            park_wrote,
                        )
                    } else if !workspace_kept(facts, &parked) {
                        (
                            "stays parked in the orphaned Blocked park with its lease: the run cannot be abandoned because the workspace was not kept, so nothing is handed over".to_string(),
                            park_wrote,
                        )
                    } else {
                        let lease_id = lease_of(leases, &parked).map(|l| l.lease_id.clone());
                        pending_orphans.push(PendingOrphanRelease {
                            run_id: record.run_id.clone(),
                            attempt: record.attempt,
                            class,
                            detail,
                            lease_id,
                            terminal: terminal.map(terminal_to_facts),
                            park_wrote,
                        });
                        continue;
                    }
                }
            }
            Class::Unknown => {
                if record.state == State::NeedsAuthority {
                    ("already parked holding its lease".to_string(), false)
                } else {
                    park_unknown(runs, &record, facts, &detail)?;
                    ("parked in NeedsAuthority holding its lease".to_string(), true)
                }
            }
            Class::Missing => {
                let mut next = record.clone();
                next.outcome = Some(Outcome::Missing);
                runs.put(next)?;
                ("marked missing and named; nothing deleted".to_string(), true)
            }
        };
        report.changed |= changed;
        report.verdicts.push(Verdict {
            run_id: record.run_id.clone(),
            attempt: record.attempt,
            class,
            detail,
            action,
            changed,
        });
    }
    Ok((report, pending_orphans))
}

pub fn finish_orphaned(
    runs: &mut Table,
    workspaces: &crate::orchestration::workspace::Table,
    report: &mut Report,
    pending: PendingOrphanRelease,
    release_result: Result<(), RpcError>,
    now_ms: u64,
) -> Result<(), RpcError> {
    if let Err(err) = release_result {
        report.changed |= pending.park_wrote;
        report.verdicts.push(Verdict {
            run_id: pending.run_id,
            attempt: pending.attempt,
            class: pending.class,
            detail: pending.detail,
            action: format!(
                "stays parked in the orphaned Blocked park with its lease: the run cannot be abandoned because the write lease was not released through the audited path: {}",
                err.message
            ),
            changed: pending.park_wrote,
        });
        return Ok(());
    }
    let Some(mut record) = runs.get(&pending.run_id, pending.attempt).cloned() else {
        return Ok(());
    };
    let ws_kept = record
        .workspace_id
        .as_deref()
        .is_some_and(|id| workspaces.workspaces.get(id).is_some_and(|w| Path::new(&w.path).is_dir()));
    if !ws_kept {
        report.changed |= pending.park_wrote;
        report.verdicts.push(Verdict {
            run_id: pending.run_id,
            attempt: pending.attempt,
            class: pending.class,
            detail: pending.detail,
            action: "stays parked in the orphaned Blocked park with its lease: the run cannot be abandoned because the workspace was not kept, so nothing is handed over".to_string(),
            changed: pending.park_wrote,
        });
        return Ok(());
    }
    if record.parent_exited_ms.is_none() {
        record.parent_exited_ms = Some(now_ms);
    }
    if record.handover.is_none() {
        record.handover = Some(make_handover(&record, workspaces, "orphaned", now_ms));
    }
    runs.put(record)?;
    let observed = Observed {
        exit_observed: true,
        lease_released_or_absent: true,
        workspace_kept: true,
        now_ms,
        ..Observed::default()
    };
    let closed = crate::orchestration::run::transition::apply(
        runs,
        &pending.run_id,
        pending.attempt,
        Event::Abandon,
        &observed,
    )?;
    report.changed = true;
    report.verdicts.push(Verdict {
        run_id: pending.run_id,
        attempt: pending.attempt,
        class: pending.class,
        detail: pending.detail,
        action: format!(
            "released the lease in audit order and abandoned into {} with outcome {:?}",
            closed.state.name(),
            closed.outcome
        ),
        changed: true,
    });
    Ok(())
}

/// Close an orphaned run: release the lease, then abandon through the single
/// automatic skip. Both facts are required, and a failed release leaves the run
/// parked with its diagnostic naming the audited release as the blocker.
fn close_orphaned(
    runs: &mut Table,
    leases: &mut crate::orchestration::leases::Table,
    record: &Run,
    facts: &Facts<'_>,
    store: &Store,
) -> Result<Result<Run, String>, RpcError> {
    if store.barrier.is_set() {
        return Ok(Err(
            "the recovery barrier stands after an unconfirmed lease deletion, so the audited release cannot be verified"
                .to_string(),
        ));
    }
    let terminal = terminal_for(facts, record.terminal.as_deref());
    let exit_observed = record
        .last_exit
        .observed_ms
        .is_some_and(|_| record.last_exit.code.is_some() || record.last_exit.signal.is_some())
        || terminal.is_some_and(|t| TerminalObservation::from_terminal(t).exit_proven);
    if !exit_observed {
        return Ok(Err("the child's exit fact is not observed".to_string()));
    }
    if let Err(err) = release_lease(leases, store, record, terminal, facts.now_ms) {
        return Ok(Err(format!("the write lease was not released through the audited path: {}", err.message)));
    }
    if !workspace_kept(facts, record) {
        return Ok(Err("the workspace was not kept, so nothing is handed over".to_string()));
    }
    if let Some(mut next) = runs.get(&record.run_id, record.attempt).cloned() {
        if next.parent_exited_ms.is_none() {
            next.parent_exited_ms = Some(facts.now_ms);
        }
        if next.handover.is_none() {
            next.handover = Some(make_handover(&next, facts.workspaces, "orphaned", facts.now_ms));
        }
        runs.put(next)?;
    }
    let observed = Observed {
        exit_observed: true,
        lease_released_or_absent: true,
        workspace_kept: true,
        now_ms: facts.now_ms,
        ..Observed::default()
    };
    crate::orchestration::run::transition::apply(runs, &record.run_id, record.attempt, Event::Abandon, &observed)
        .map(Ok)
}

/// Reconcile every record: classify, then act per class. A second call in a row
/// finds every record in its class's resting state and changes nothing.
pub fn reconcile(
    runs: &mut Table,
    leases: &mut crate::orchestration::leases::Table,
    facts: &Facts<'_>,
    store: &Store,
) -> Result<Report, RpcError> {
    reconcile_where(runs, leases, facts, store, None)
}

/// Re-classify the runs on one machine, called when its line settles. The same
/// body as the layer-wide pass, filtered to the records that were waiting.
pub fn reconcile_machine(
    runs: &mut Table,
    leases: &mut crate::orchestration::leases::Table,
    facts: &Facts<'_>,
    store: &Store,
    machine: &str,
) -> Result<Report, RpcError> {
    reconcile_where(runs, leases, facts, store, Some(machine))
}

fn reconcile_where(
    runs: &mut Table,
    leases: &mut crate::orchestration::leases::Table,
    facts: &Facts<'_>,
    store: &Store,
    only_machine: Option<&str>,
) -> Result<Report, RpcError> {
    let mut report = Report::default();
    for record in runs.runs.values().cloned().collect::<Vec<_>>() {
        if let Some(machine) = only_machine
            && record.machine.as_deref() != Some(machine)
        {
            continue;
        }
        let (class, detail) = classify(&record, facts, leases);
        let (action, changed) = match class {
            Class::Intact => {
                if record.state == State::Executing
                    && record.chain.as_ref().is_some_and(|chain| chain.completed_ms.is_none())
                {
                    park_unfinished_chain(runs, &record, facts)?
                } else {
                    let mut stamped = false;
                    if matches!(record.state, State::Settled | State::Verified)
                        && terminal_for(facts, record.terminal.as_deref())
                            .is_some_and(|t| parent_finished(&record, t, facts))
                        && (record.parent_exited_ms.is_none() || record.handover.is_none())
                    {
                        let mut next = record.clone();
                        if next.parent_exited_ms.is_none() {
                            next.parent_exited_ms = Some(facts.now_ms);
                        }
                        if next.handover.is_none() {
                            next.handover =
                                Some(make_handover(&next, facts.workspaces, "parent_exited_unreaped", facts.now_ms));
                        }
                        runs.put(next)?;
                        stamped = true;
                    }
                    ("rebind and keep the chain state".to_string(), stamped)
                }
            }
            Class::Deferred => (
                format!(
                    "left untouched: {} line is not yet known, and the pass re-runs when it settles",
                    record.machine.as_deref().unwrap_or_default()
                ),
                false,
            ),
            Class::Orphaned => {
                let already_parked = record.state == State::Blocked
                    && record.park_reason.as_ref().is_some_and(|park| park.cause == ParkCause::OrphanedObserved);
                let (parked, park_wrote) = if already_parked {
                    (record.clone(), false)
                } else {
                    (park_orphaned(runs, &record, &detail, facts.now_ms)?, true)
                };
                {
                    match close_orphaned(runs, leases, &parked, facts, store)? {
                        Ok(closed) => {
                            report.changed = true;
                            report.verdicts.push(Verdict {
                                run_id: record.run_id.clone(),
                                attempt: record.attempt,
                                class,
                                detail,
                                action: format!(
                                    "released the lease in audit order and abandoned into {} with outcome {:?}",
                                    closed.state.name(),
                                    closed.outcome
                                ),
                                changed: true,
                            });
                            continue;
                        }
                        Err(blocker) => (
                            format!(
                                "stays parked in the orphaned Blocked park with its lease: the run cannot be abandoned because {blocker}"
                            ),
                            park_wrote,
                        ),
                    }
                }
            }
            Class::Unknown => {
                if record.state == State::NeedsAuthority {
                    ("already parked holding its lease".to_string(), false)
                } else {
                    park_unknown(runs, &record, facts, &detail)?;
                    ("parked in NeedsAuthority holding its lease".to_string(), true)
                }
            }
            Class::Missing => {
                let mut next = record.clone();
                next.outcome = Some(Outcome::Missing);
                runs.put(next)?;
                ("marked missing and named; nothing deleted".to_string(), true)
            }
        };
        report.changed |= changed;
        report.verdicts.push(Verdict {
            run_id: record.run_id.clone(),
            attempt: record.attempt,
            class,
            detail,
            action,
            changed,
        });
    }
    Ok(report)
}

pub fn count(report: &Report, class: Class) -> usize {
    report.verdicts.iter().filter(|v| v.class == class).count()
}

#[cfg(test)]
mod tests;
