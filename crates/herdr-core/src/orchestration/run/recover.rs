//! Recovery classifier and reconciler over `core_sm::NodeState` (8 states).
//! Idempotent by construction and never verifies evidence.

use crate::orchestration::barrier::Barrier;
use crate::orchestration::core_sm::{NodeEvent, NodeState, NodeWaitInfo, ResumeState};
use crate::orchestration::core_store::CoreStore;
use crate::orchestration::run::parking::park_cause;
use crate::orchestration::run::transition::Observed;
use crate::orchestration::run::{Outcome, ParkCause, Run, Survival, make_handover};
use crate::orchestration::types::{RecoveryOwner, WaitOwner, WaitReason};
use crate::orchestration::workspace;
use crate::rpc::RpcError;
use crate::runtime::TerminalObservation;
use crate::terminals::Terminal;
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    Intact,
    Orphaned,
    Unknown,
    Missing,
    Deferred,
}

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

pub struct Facts<'a> {
    pub terminals: &'a BTreeMap<u32, Terminal>,
    pub workspaces: &'a workspace::Table,
    pub lines: &'a BTreeMap<String, Line>,
    pub now_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Verdict {
    pub run_id: String,
    pub attempt: u32,
    pub class: Class,
    pub detail: String,
    pub action: String,
    pub changed: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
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
        .is_some_and(|w| Path::new(&w.path).exists())
}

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

pub fn classify(store: &CoreStore, record: &Run, facts: &Facts<'_>) -> (Class, String) {
    let state = store.run_state(record);
    if state.is_terminal() || (record.outcome == Some(Outcome::Missing) && state != NodeState::Active) {
        return (Class::Intact, format!("execution {} is already {}", record.run_id, state.name()));
    }
    let Some(address) = record.terminal.as_deref() else {
        return if workspace_kept(facts, record) {
            (Class::Unknown, format!("execution {} names no terminal while its worktree stands", record.run_id))
        } else {
            (Class::Missing, format!("execution {} names no terminal and its worktree is gone", record.run_id))
        };
    };
    let line = line_of(facts, record);
    if line == Line::NotYetKnown {
        return (
            Class::Deferred,
            format!(
                "execution {} waits on machine {} whose line is not yet known",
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
        if state == NodeState::Verifying {
            return (
                Class::Intact,
                format!("terminal {address} exited with an observed fact; execution stays verifying"),
            );
        }
        if parent_finished(record, terminal, facts) {
            return (
                Class::Orphaned,
                format!("terminal {address} exited with an observed fact after its parent finished"),
            );
        }
        return (Class::Intact, format!("terminal {address} exited with an observed fact"));
    }
    if park_cause(record, Some(terminal), line_connected(facts, record)).is_some() {
        return (Class::Unknown, format!("terminal {address} has no observable exit fact"));
    }
    if observed.live_with_pid && workspace_kept(facts, record) {
        return (Class::Intact, format!("terminal {address} is live and bound"));
    }
    (Class::Unknown, format!("terminal {address} is live without a pid, so its program is unproven"))
}

fn wait_orphaned(runs: &mut CoreStore, record: &Run, detail: &str, now_ms: u64) -> Result<Run, RpcError> {
    if runs.run_state(record) != NodeState::Active {
        return Ok(record.clone());
    }
    let wait_info = NodeWaitInfo {
        wait_cause: WaitReason::OrphanedObserved,
        wait_detail: detail.to_string(),
        wait_owner: WaitOwner::RecoveryOwner(if record.parent_terminal.is_some() {
            RecoveryOwner::Parent
        } else {
            RecoveryOwner::Authority
        }),
        release_event: "cancel".into(),
        return_point: "orphan_converge".into(),
        resume_state: ResumeState::Active,
        needs_you_id: None,
    };
    let observed = Observed::with_wait(now_ms, wait_info, ParkCause::OrphanedObserved);
    crate::orchestration::run::transition::apply(runs, &record.run_id, record.attempt, NodeEvent::Block, &observed)
}

fn wait_for_recovery(
    runs: &mut CoreStore,
    record: &Run,
    detail: &str,
    cause: ParkCause,
    now_ms: u64,
) -> Result<bool, RpcError> {
    if runs.run_state(record) != NodeState::Active {
        return Ok(false);
    }
    let wait_info = NodeWaitInfo {
        wait_cause: WaitReason::NeedsAuthority,
        wait_detail: detail.to_string(),
        wait_owner: runs.wait_owner_for_parent(record),
        release_event: "signal_ready".into(),
        return_point: "recover".into(),
        resume_state: ResumeState::Active,
        needs_you_id: None,
    };
    let observed = Observed::with_wait(now_ms, wait_info, cause);
    crate::orchestration::run::transition::apply(runs, &record.run_id, record.attempt, NodeEvent::Block, &observed)?;
    Ok(true)
}

pub struct PendingOrphanRelease {
    pub run_id: String,
    pub attempt: u32,
    pub class: Class,
    pub detail: String,
    pub park_wrote: bool,
}

fn wait_unfinished_chain(runs: &mut CoreStore, record: &Run, facts: &Facts<'_>) -> Result<(String, bool), RpcError> {
    let verified = record.chain_verified_count();
    let total = record.chain.as_ref().map_or(0, |chain| chain.steps.len());
    let wait_info = NodeWaitInfo {
        wait_cause: WaitReason::NeedsAuthority,
        wait_detail: format!(
            "chain_restart: recovery found an unfinished chain with {verified} of {total} steps verified"
        ),
        wait_owner: runs.wait_owner_for_parent(record),
        release_event: "signal_ready".into(),
        return_point: "chain".into(),
        resume_state: ResumeState::Active,
        needs_you_id: None,
    };
    let observed = Observed::with_wait(facts.now_ms, wait_info, ParkCause::Other);
    crate::orchestration::run::transition::apply(runs, &record.run_id, record.attempt, NodeEvent::Block, &observed)?;
    Ok(("moved unfinished chain to waiting for explicit decision".to_string(), true))
}

pub fn plan_reconcile(
    runs: &mut CoreStore,
    facts: &Facts<'_>,
    barrier: &Barrier,
    only_machine: Option<&str>,
) -> Result<(Report, Vec<PendingOrphanRelease>), RpcError> {
    let mut report = Report::default();
    let mut pending_orphans = Vec::new();
    for record in runs.runs().values().cloned().collect::<Vec<_>>() {
        if let Some(machine) = only_machine
            && record.machine.as_deref() != Some(machine)
        {
            continue;
        }
        let state = runs.run_state(&record);
        let (class, detail) = classify(runs, &record, facts);
        let (action, changed) = match class {
            Class::Intact => {
                if state == NodeState::Active && record.chain.as_ref().is_some_and(|chain| chain.completed_ms.is_none())
                {
                    wait_unfinished_chain(runs, &record, facts)?
                } else {
                    let mut stamped = false;
                    if state == NodeState::Verifying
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
                    ("rebind and keep state".to_string(), stamped)
                }
            }
            Class::Deferred => (
                format!("left untouched: {} line is not yet known", record.machine.as_deref().unwrap_or_default()),
                false,
            ),
            Class::Orphaned => {
                let already_waiting =
                    state == NodeState::Waiting && runs.run_park_cause(&record) == Some(ParkCause::OrphanedObserved);
                let (parked, park_wrote) = if already_waiting {
                    (record.clone(), false)
                } else {
                    let updated = wait_orphaned(runs, &record, &detail, facts.now_ms)?;
                    let wrote = runs.run_state(&updated) != state;
                    (updated, wrote)
                };
                if barrier.is_set() {
                    ("stays waiting: recovery barrier stands".to_string(), park_wrote)
                } else {
                    let terminal = terminal_for(facts, parked.terminal.as_deref());
                    let exit_observed = parked
                        .last_exit
                        .observed_ms
                        .is_some_and(|_| parked.last_exit.code.is_some() || parked.last_exit.signal.is_some())
                        || terminal.is_some_and(|t| TerminalObservation::from_terminal(t).exit_proven);
                    if !exit_observed {
                        ("stays waiting: child exit fact is not observed".to_string(), park_wrote)
                    } else if !workspace_kept(facts, &parked) {
                        ("stays waiting: workspace was not kept".to_string(), park_wrote)
                    } else {
                        pending_orphans.push(PendingOrphanRelease {
                            run_id: record.run_id.clone(),
                            attempt: record.attempt,
                            class,
                            detail,
                            park_wrote,
                        });
                        continue;
                    }
                }
            }
            Class::Unknown => {
                if state == NodeState::Waiting {
                    ("already waiting for authority".to_string(), false)
                } else {
                    let terminal = terminal_for(facts, record.terminal.as_deref());
                    let cause = terminal
                        .and_then(|t| park_cause(&record, Some(t), line_connected(facts, &record)))
                        .unwrap_or(ParkCause::Other);
                    let moved = wait_for_recovery(
                        runs,
                        &record,
                        &format!("recovery classified unknown: {detail}"),
                        cause,
                        facts.now_ms,
                    )?;
                    let msg = if moved {
                        "moved to waiting (needs_authority)".to_string()
                    } else {
                        format!("unknown observed while in {}", state.name())
                    };
                    (msg, moved)
                }
            }
            Class::Missing => {
                let mut next = record.clone();
                next.outcome = Some(Outcome::Missing);
                runs.put(next)?;
                let moved = wait_for_recovery(
                    runs,
                    &record,
                    &format!("recovery_required: {detail}"),
                    ParkCause::NoTerminalToAdopt,
                    facts.now_ms,
                )?;
                let msg = if moved {
                    "marked missing and moved to waiting (needs_authority); nothing deleted".to_string()
                } else {
                    format!("marked missing while in {}; nothing deleted", state.name())
                };
                (msg, true)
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
    runs: &mut CoreStore,
    workspaces: &crate::orchestration::workspace::Table,
    report: &mut Report,
    pending: PendingOrphanRelease,
    now_ms: u64,
) -> Result<(), RpcError> {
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
            action: "stays waiting: workspace was not kept".to_string(),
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
    let observed = Observed::cancel(now_ms, Outcome::Orphaned, "orphaned_observed converged to cancelled");
    let closed = crate::orchestration::run::transition::apply(
        runs,
        &pending.run_id,
        pending.attempt,
        NodeEvent::Cancel,
        &observed,
    )?;
    let closed_state = runs.run_state(&closed);
    report.changed = true;
    report.verdicts.push(Verdict {
        run_id: pending.run_id,
        attempt: pending.attempt,
        class: pending.class,
        detail: pending.detail,
        action: format!("cancelled into {} with outcome {:?}", closed_state.name(), closed.outcome),
        changed: true,
    });
    Ok(())
}

pub fn reconcile(runs: &mut CoreStore, facts: &Facts<'_>, barrier: &Barrier) -> Result<Report, RpcError> {
    reconcile_where(runs, facts, barrier, None)
}

pub fn reconcile_machine(
    runs: &mut CoreStore,
    facts: &Facts<'_>,
    barrier: &Barrier,
    machine: &str,
) -> Result<Report, RpcError> {
    reconcile_where(runs, facts, barrier, Some(machine))
}

fn reconcile_where(
    runs: &mut CoreStore,
    facts: &Facts<'_>,
    barrier: &Barrier,
    only_machine: Option<&str>,
) -> Result<Report, RpcError> {
    let (mut report, pending) = plan_reconcile(runs, facts, barrier, only_machine)?;
    for item in pending {
        finish_orphaned(runs, facts.workspaces, &mut report, item, facts.now_ms)?;
    }
    Ok(report)
}

pub fn count(report: &Report, class: Class) -> usize {
    report.verdicts.iter().filter(|v| v.class == class).count()
}

#[cfg(test)]
mod tests;
