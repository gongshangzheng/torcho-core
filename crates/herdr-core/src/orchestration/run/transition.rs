//! The transition table: one decision function over a record, an event, and the
//! facts observed before the lock. It performs no IO, writes nothing, and answers
//! either the edge to apply or a typed refusal naming the legal next events.

use crate::orchestration::run::{
    Edge, Event, ParkCause, ParkKind, ParkReason, ReclaimPolicy, Run, State, Table, trim_history,
};
use crate::rpc::RpcError;

pub const KIND_ILLEGAL: &str = "illegal_transition";
pub const KIND_PRECONDITION: &str = "precondition_unmet";

/// Facts gathered before the lock. Each edge reads only the fields its
/// precondition names; the rest stay false and are never consulted.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Observed {
    pub now_ms: u64,
    /// The admission spec is valid: task, role, and both policy fields named.
    pub precondition_satisfied: bool,
    /// What the resume precondition is called, for the refusal that names it.
    pub precondition_name: String,
    pub workspace_created: bool,
    pub terminal_live_with_pid: bool,
    pub program_started: bool,
    pub lease_held_for_run: bool,
    pub exit_observed: bool,
    pub report_recorded: bool,
    pub evidence_recorded: bool,
    pub evidence_commit_matches_head: bool,
    pub closeout_completed: bool,
    /// The workspace was kept deliberately: worktree and branch stay.
    pub workspace_kept: bool,
    pub lease_released_or_absent: bool,
    pub report_disposed: bool,
    pub no_live_terminal_bound: bool,
    pub park_kind: Option<ParkKind>,
    pub park_cause: Option<ParkCause>,
    pub park_detail: String,
    pub park_release: String,
    pub decide_reason: String,
    pub decide_basis: String,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct EdgeDraft {
    pub to: State,
    pub skip: bool,
}

pub fn not_found(run_id: &str, attempt: u32) -> RpcError {
    RpcError::new("not_found", format!("no run {run_id} attempt {attempt}"), "run `torcho ls` to see the recorded runs")
}

fn illegal(record: Option<&Run>, event: Event) -> RpcError {
    let (state, legal) = match record {
        Some(record) => (record.state.name().to_string(), legal_next_for(record)),
        None => ("(no record)".to_string(), vec![Event::Delegate]),
    };
    let legal = legal.iter().map(|e| e.name()).collect::<Vec<_>>().join(", ");
    RpcError::new(
        KIND_ILLEGAL,
        format!("{event:?} from {state} is not a legal transition; legal next events from {state}: {legal}"),
        "follow the chain Admitted, Provisioned, Executing, Settled, Verified, Reaped, Terminated, parking only through park, resume, and decide",
    )
}

fn unmet(event: Event, what: &str) -> RpcError {
    RpcError::new(
        KIND_PRECONDITION,
        format!("{} requires {what}, which is not observed", event.name()),
        "satisfy the precondition, or park the run naming it",
    )
}

pub fn legal_next(state: State) -> Vec<Event> {
    match state {
        State::Admitted => vec![Event::Provision, Event::Park, Event::DecideAbort],
        State::Provisioned => vec![Event::Execute, Event::Park],
        State::Executing => vec![Event::Settle, Event::Park],
        State::Settled => vec![Event::Verify, Event::Park],
        State::Verified => vec![Event::Reap, Event::Park],
        State::Reaped => vec![Event::Terminate, Event::Park],
        State::Terminated => Vec::new(),
        State::Blocked => vec![Event::Resume, Event::Park, Event::Abandon, Event::DecideAbort],
        State::NeedsAuthority => vec![Event::DecideAccept, Event::DecideRetry, Event::DecideAbort],
    }
}

/// Whether a run is parked in NeedsAuthority specifically because verification
/// failed or could not record valid evidence from Settled.
pub fn is_verification_park(record: &Run) -> bool {
    let settled = record.state == State::NeedsAuthority
        && record.parked_from == Some(State::Settled)
        && (record.park_reason.as_ref().is_some_and(|park| park.detail.starts_with("evidence_"))
            || (record.evidence.recorded_ms.is_some() && !record.evidence.recorded));
    let chain_step =
        record.state == State::NeedsAuthority && record.parked_from == Some(State::Executing) && record.chain.is_some();
    settled || chain_step
}

/// The legal events from one record's state. The orphaned park is the single
/// Blocked record that may not resume and may be abandoned instead; a
/// verification park may only retry or abort.
pub fn legal_next_for(record: &Run) -> Vec<Event> {
    if record.state == State::Blocked
        && record.park_reason.as_ref().is_some_and(|park| park.cause == ParkCause::OrphanedObserved)
    {
        return vec![Event::Abandon];
    }
    if is_verification_park(record) {
        return vec![Event::DecideRetry, Event::DecideAbort];
    }
    legal_next(record.state)
}

/// The one decision function. Pure over its inputs: the caller applies the edge
/// and persists the result.
pub fn step(record: Option<&Run>, event: Event, observed: &Observed) -> Result<EdgeDraft, RpcError> {
    debug_assert!(crate::runtime::holding_state_lock(), "step runs under the core state lock");
    let Some(record) = record else {
        return match event {
            Event::Delegate if observed.precondition_satisfied => Ok(EdgeDraft { to: State::Admitted, skip: false }),
            Event::Delegate => Err(unmet(event, "a valid spec: task, role, and both policy fields named")),
            _ => Err(illegal(None, event)),
        };
    };
    let from = record.state;
    let draft = match event {
        Event::Delegate => return Err(illegal(Some(record), event)),
        Event::Provision => {
            if from != State::Admitted {
                return Err(illegal(Some(record), event));
            }
            if !observed.workspace_created {
                return Err(unmet(event, "workspace creation for this run"));
            }
            if !observed.terminal_live_with_pid {
                return Err(unmet(event, "a live terminal for this run, with a pid"));
            }
            if !observed.lease_held_for_run {
                return Err(unmet(event, "lease acquisition for this run"));
            }
            EdgeDraft { to: State::Provisioned, skip: false }
        }
        Event::Execute => {
            if from != State::Provisioned {
                return Err(illegal(Some(record), event));
            }
            if !observed.program_started {
                let what = if observed.precondition_name.is_empty() {
                    "the observed program start (program_started_ms and pid)".to_string()
                } else {
                    observed.precondition_name.clone()
                };
                return Err(unmet(event, &what));
            }
            EdgeDraft { to: State::Executing, skip: false }
        }
        Event::Settle => {
            if from != State::Executing {
                return Err(illegal(Some(record), event));
            }
            let report_settles = record.reclaim_policy == ReclaimPolicy::Never && observed.report_recorded;
            if !observed.exit_observed && !report_settles {
                return Err(unmet(event, "the observed exit fact"));
            }
            EdgeDraft { to: State::Settled, skip: false }
        }
        Event::Verify => {
            if from != State::Settled {
                return Err(illegal(Some(record), event));
            }
            if !observed.evidence_recorded {
                return Err(unmet(event, "recorded task evidence"));
            }
            if !observed.evidence_commit_matches_head {
                return Err(unmet(event, "evidence whose commit equals the workspace branch head"));
            }
            EdgeDraft { to: State::Verified, skip: false }
        }
        Event::Reap => {
            if from != State::Verified {
                return Err(illegal(Some(record), event));
            }
            if !observed.closeout_completed {
                return Err(unmet(event, "completed workspace closeout"));
            }
            if !observed.lease_released_or_absent {
                return Err(unmet(event, "the write lease verified released or absent"));
            }
            EdgeDraft { to: State::Reaped, skip: false }
        }
        Event::Terminate => {
            if from != State::Reaped {
                return Err(illegal(Some(record), event));
            }
            if !observed.report_disposed {
                return Err(unmet(event, "a report disposition preserved or absent-confirmed for this attempt"));
            }
            if !observed.no_live_terminal_bound {
                return Err(unmet(event, "no live terminal bound to this run"));
            }
            EdgeDraft { to: State::Terminated, skip: false }
        }
        Event::Park => {
            if from.is_terminal() || from == State::NeedsAuthority {
                return Err(illegal(Some(record), event));
            }
            let Some(kind) = observed.park_kind else {
                return Err(unmet(event, "a named park kind and the condition that releases it"));
            };
            if kind == ParkKind::NeedsAuthority && observed.park_cause.is_none_or(|cause| cause == ParkCause::Unspecified) {
                return Err(unmet(event, "a typed park cause"));
            }
            if from == State::Blocked && kind == ParkKind::Blocked {
                return Err(illegal(Some(record), event));
            }
            if from == State::Blocked
                && record.park_reason.as_ref().is_some_and(|park| park.cause == ParkCause::OrphanedObserved)
            {
                return Err(illegal(Some(record), event));
            }
            EdgeDraft {
                to: match kind {
                    ParkKind::Blocked => State::Blocked,
                    ParkKind::NeedsAuthority => State::NeedsAuthority,
                },
                skip: false,
            }
        }
        Event::Resume => {
            if from != State::Blocked
                || record.park_reason.as_ref().is_some_and(|park| park.cause == ParkCause::OrphanedObserved)
            {
                return Err(illegal(Some(record), event));
            }
            if !observed.precondition_satisfied {
                let what = if observed.precondition_name.is_empty() {
                    record
                        .park_reason
                        .as_ref()
                        .map(|park| park.release_condition.clone())
                        .unwrap_or_else(|| "its named precondition".into())
                } else {
                    observed.precondition_name.clone()
                };
                return Err(unmet(event, &what));
            }
            let Some(parked_from) = record.parked_from else {
                return Err(illegal(Some(record), event));
            };
            EdgeDraft { to: parked_from, skip: false }
        }
        Event::Abandon => {
            let orphaned = from == State::Blocked
                && record.park_reason.as_ref().is_some_and(|park| park.cause == ParkCause::OrphanedObserved);
            if !orphaned {
                return Err(illegal(Some(record), event));
            }
            if !observed.exit_observed {
                return Err(unmet(event, "the child's observed exit fact"));
            }
            if !observed.lease_released_or_absent {
                return Err(unmet(event, "the write lease released through the audited path, or absent"));
            }
            if !observed.workspace_kept {
                return Err(unmet(event, "the workspace kept deliberately, worktree and branch staying"));
            }
            EdgeDraft { to: State::Terminated, skip: true }
        }
        Event::DecideAccept | Event::DecideRetry | Event::DecideAbort => {
            // Abort is also the legal exit for a run that never executed: an
            // Admitted (or Blocked from Admitted) run whose terminal is gone
            // has no chain edge left, so a person terminates it by decision.
            let orphaned = from == State::Blocked
                && record.park_reason.as_ref().is_some_and(|park| park.cause == ParkCause::OrphanedObserved);
            let abortable =
                event == Event::DecideAbort && matches!(from, State::Admitted | State::Blocked) && !orphaned;
            if from != State::NeedsAuthority && !abortable {
                return Err(illegal(Some(record), event));
            }
            if abortable && !observed.no_live_terminal_bound {
                return Err(unmet(event, "no live terminal bound to this run"));
            }
            if event == Event::DecideAccept && is_verification_park(record) {
                return Err(RpcError::new(
                    KIND_ILLEGAL,
                    "decide accept cannot clear a verification park; legal next events: decide retry, decide abort"
                        .to_string(),
                    "use `torcho decide <run> retry --reason ...` to re-run acceptance or `torcho decide <run> abort --reason ... --basis ...` to terminate the run",
                ));
            }
            if observed.decide_reason.trim().is_empty() {
                return Err(RpcError::new(
                    KIND_PRECONDITION,
                    format!("{} requires a non-empty reason", event.name()),
                    "state the reason for the decision; it is recorded on the run",
                ));
            }
            if event == Event::DecideAbort && observed.decide_basis.trim().is_empty() {
                return Err(RpcError::new(
                    KIND_PRECONDITION,
                    "decide abort requires a stated basis".to_string(),
                    "state the basis for abandoning the run; it is recorded as a skip",
                ));
            }
            match event {
                Event::DecideAbort => EdgeDraft { to: State::Terminated, skip: true },
                _ => {
                    let Some(parked_from) = record.parked_from else {
                        return Err(illegal(Some(record), event));
                    };
                    EdgeDraft { to: parked_from, skip: false }
                }
            }
        }
    };
    Ok(draft)
}

/// Decide one event against the stored record and, when admissible, write the
/// updated record. A refusal writes nothing.
pub fn apply(
    table: &mut Table,
    run_id: &str,
    attempt: u32,
    event: Event,
    observed: &Observed,
) -> Result<Run, RpcError> {
    let current = table.get(run_id, attempt).cloned().ok_or_else(|| not_found(run_id, attempt))?;
    #[cfg(test)]
    crate::runtime::take_state_lock_depth_for_tests();
    let draft = step(Some(&current), event, observed);
    #[cfg(test)]
    crate::runtime::release_state_lock_depth_for_tests();
    let draft = draft?;
    let mut next = current;
    apply_edge(&mut next, event, &draft, observed);
    table.put(next)
}

/// Apply an admissible draft to a clone of the record: stamp the edge, move the
/// state, and discharge or take the park. The caller writes the result.
pub fn apply_edge(record: &mut Run, event: Event, draft: &EdgeDraft, observed: &Observed) {
    let from = record.state;
    let was_parked = from.is_parked();
    let edge = Edge {
        event,
        from: Some(from),
        to: draft.to,
        skip: draft.skip,
        ms: observed.now_ms,
        note: if matches!(event, Event::DecideAccept | Event::DecideRetry | Event::DecideAbort) {
            observed.decide_reason.clone()
        } else {
            String::new()
        },
        basis: if event == Event::DecideAbort { observed.decide_basis.clone() } else { String::new() },
    };
    record.history.push(edge);
    trim_history(&mut record.history);
    record.state = draft.to;
    record.updated_ms = observed.now_ms;
    if draft.to.is_parked() {
        if !was_parked {
            record.parked_from = Some(from);
        }
        record.park_reason = Some(ParkReason {
            kind: match draft.to {
                State::Blocked => ParkKind::Blocked,
                _ => ParkKind::NeedsAuthority,
            },
            cause: observed.park_cause.unwrap_or_default(),
            detail: observed.park_detail.clone(),
            release_condition: observed.park_release.clone(),
        });
    } else {
        record.parked_from = None;
        record.park_reason = None;
        if event == Event::DecideAbort {
            record.outcome = Some(crate::orchestration::run::Outcome::Aborted);
        }
        if event == Event::Abandon {
            record.outcome = Some(crate::orchestration::run::Outcome::Orphaned);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::{Outcome, Table, sample_record, with_lock};

    fn recorded(table: &Table, run_id: &str, attempt: u32) -> Vec<u8> {
        serde_json::to_vec(table.get(run_id, attempt).expect("recorded")).expect("serializes")
    }

    fn table_with(record: Run) -> Table {
        let mut table = Table::default();
        table.runs.insert((record.run_id.clone(), record.attempt), record);
        table
    }

    #[test]
    fn every_transition_table_row() {
        let ok = |extra: Observed| Observed { precondition_satisfied: true, now_ms: 2000, ..extra };
        let parked = |from: State, kind: ParkKind| {
            let mut r = sample_record(from);
            r.state = if matches!(kind, ParkKind::Blocked) { State::Blocked } else { State::NeedsAuthority };
            r.parked_from = Some(from);
            r.park_reason = Some(ParkReason {
                cause: ParkCause::HolderLost,
                kind,
                detail: "observed".into(),
                release_condition: "the condition".into(),
            });
            r
        };
        let mut never_recorded = sample_record(State::Executing);
        never_recorded.reclaim_policy = ReclaimPolicy::Never;
        let orphan_parked = |from: State| {
            let mut r = sample_record(from);
            r.state = State::Blocked;
            r.parked_from = Some(from);
            r.park_reason = Some(ParkReason {
                cause: ParkCause::OrphanedObserved,
                kind: ParkKind::Blocked,
                detail: "orphaned_observed: terminal t7 exited after its parent finished".into(),
                release_condition: "the abandon edge".into(),
            });
            r
        };
        let rows: Vec<(Option<Run>, Event, Observed, State, bool)> = vec![
            (None, Event::Delegate, ok(Observed::default()), State::Admitted, false),
            (
                Some(sample_record(State::Admitted)),
                Event::Provision,
                Observed {
                    workspace_created: true,
                    terminal_live_with_pid: true,
                    lease_held_for_run: true,
                    now_ms: 2000,
                    ..Observed::default()
                },
                State::Provisioned,
                false,
            ),
            (
                Some(sample_record(State::Provisioned)),
                Event::Execute,
                Observed { program_started: true, now_ms: 2000, ..Observed::default() },
                State::Executing,
                false,
            ),
            (
                Some(sample_record(State::Executing)),
                Event::Settle,
                Observed { exit_observed: true, now_ms: 2000, ..Observed::default() },
                State::Settled,
                false,
            ),
            (
                Some(never_recorded),
                Event::Settle,
                Observed { report_recorded: true, now_ms: 2000, ..Observed::default() },
                State::Settled,
                false,
            ),
            (
                Some(sample_record(State::Settled)),
                Event::Verify,
                Observed {
                    evidence_recorded: true,
                    evidence_commit_matches_head: true,
                    now_ms: 2000,
                    ..Observed::default()
                },
                State::Verified,
                false,
            ),
            (
                Some(sample_record(State::Verified)),
                Event::Reap,
                Observed {
                    closeout_completed: true,
                    lease_released_or_absent: true,
                    now_ms: 2000,
                    ..Observed::default()
                },
                State::Reaped,
                false,
            ),
            (
                Some(sample_record(State::Reaped)),
                Event::Terminate,
                Observed { report_disposed: true, no_live_terminal_bound: true, now_ms: 2000, ..Observed::default() },
                State::Terminated,
                false,
            ),
            (
                Some(sample_record(State::Executing)),
                Event::Park,
                Observed {
                    park_kind: Some(ParkKind::Blocked),
                    park_detail: "lease refused".into(),
                    park_release: "the lease is granted".into(),
                    now_ms: 2000,
                    ..Observed::default()
                },
                State::Blocked,
                false,
            ),
            (
                Some(sample_record(State::Executing)),
                Event::Park,
                Observed {
                    park_kind: Some(ParkKind::NeedsAuthority),
                    park_cause: Some(ParkCause::HolderLost),
                    park_detail: "exit unknown".into(),
                    park_release: "a decide".into(),
                    now_ms: 2000,
                    ..Observed::default()
                },
                State::NeedsAuthority,
                false,
            ),
            (
                Some(parked(State::Provisioned, ParkKind::Blocked)),
                Event::Resume,
                ok(Observed::default()),
                State::Provisioned,
                false,
            ),
            (
                Some(parked(State::Settled, ParkKind::NeedsAuthority)),
                Event::DecideAccept,
                Observed {
                    decide_reason: "accept".into(),
                    decide_basis: "read the output".into(),
                    now_ms: 2000,
                    ..Observed::default()
                },
                State::Settled,
                false,
            ),
            (
                Some(parked(State::Settled, ParkKind::NeedsAuthority)),
                Event::DecideRetry,
                Observed {
                    decide_reason: "again".into(),
                    decide_basis: "transient".into(),
                    now_ms: 2000,
                    ..Observed::default()
                },
                State::Settled,
                false,
            ),
            (
                Some(orphan_parked(State::Executing)),
                Event::Abandon,
                Observed {
                    exit_observed: true,
                    lease_released_or_absent: true,
                    workspace_kept: true,
                    now_ms: 2000,
                    ..Observed::default()
                },
                State::Terminated,
                true,
            ),
            (
                Some(parked(State::Settled, ParkKind::NeedsAuthority)),
                Event::DecideAbort,
                Observed {
                    decide_reason: "stop".into(),
                    decide_basis: "the work is abandoned".into(),
                    now_ms: 2000,
                    ..Observed::default()
                },
                State::Terminated,
                true,
            ),
            (
                Some(sample_record(State::Admitted)),
                Event::DecideAbort,
                Observed {
                    decide_reason: "terminal died".into(),
                    decide_basis: "terminal t7 is finished".into(),
                    no_live_terminal_bound: true,
                    now_ms: 2000,
                    ..Observed::default()
                },
                State::Terminated,
                true,
            ),
            (
                Some(parked(State::Admitted, ParkKind::Blocked)),
                Event::DecideAbort,
                Observed {
                    decide_reason: "terminal died".into(),
                    decide_basis: "terminal t7 is finished".into(),
                    no_live_terminal_bound: true,
                    now_ms: 2000,
                    ..Observed::default()
                },
                State::Terminated,
                true,
            ),
        ];
        assert_eq!(rows.len(), 17, "one test row per master table row");
        with_lock(|| {
            for (record, event, observed, to, skip) in &rows {
                let draft = step(record.as_ref(), *event, observed).unwrap_or_else(|e| {
                    panic!("{:?} from {:?} is admissible: {}", event, record.as_ref().map(|r| r.state), e.message)
                });
                assert_eq!(draft.to, *to, "{event:?}");
                assert_eq!(draft.skip, *skip, "{event:?} skip flag");
                if *skip {
                    assert_eq!(draft.to, State::Terminated);
                }
            }
        });
        // A when_done run does not settle on a report alone: the report-settles
        // row is the never policy's, and this is its refusal.
        let mut when_done = sample_record(State::Executing);
        when_done.reclaim_policy = ReclaimPolicy::WhenDone;
        let refused = with_lock(|| {
            step(
                Some(&when_done),
                Event::Settle,
                &Observed { report_recorded: true, now_ms: 2000, ..Observed::default() },
            )
            .expect_err("a report alone settles only a never run")
        });
        assert_eq!(refused.kind, KIND_PRECONDITION);
    }

    #[test]
    fn chain_is_monotone() {
        let mut table = table_with(sample_record(State::Admitted));
        let id = "0123456789abcdef01234567";
        let ready = Observed {
            precondition_satisfied: true,
            workspace_created: true,
            terminal_live_with_pid: true,
            lease_held_for_run: true,
            program_started: true,
            now_ms: 2000,
            ..Observed::default()
        };
        for (event, observed, to) in [
            (Event::Provision, ready.clone(), State::Provisioned),
            (Event::Execute, ready.clone(), State::Executing),
            (Event::Settle, Observed { exit_observed: true, now_ms: 2000, ..Observed::default() }, State::Settled),
            (
                Event::Verify,
                Observed {
                    evidence_recorded: true,
                    evidence_commit_matches_head: true,
                    now_ms: 2000,
                    ..Observed::default()
                },
                State::Verified,
            ),
            (
                Event::Reap,
                Observed {
                    closeout_completed: true,
                    lease_released_or_absent: true,
                    now_ms: 2000,
                    ..Observed::default()
                },
                State::Reaped,
            ),
            (
                Event::Terminate,
                Observed { report_disposed: true, no_live_terminal_bound: true, now_ms: 2000, ..Observed::default() },
                State::Terminated,
            ),
        ] {
            let next = apply(&mut table, id, 1, event, &observed).expect("chain edge applies");
            assert_eq!(next.state, to, "{event:?}");
        }
        let err = apply(&mut table, id, 1, Event::Provision, &ready).expect_err("no edge leaves Terminated");
        assert_eq!(err.kind, KIND_ILLEGAL);
        assert!(err.message.contains("Terminated"), "names the state: {}", err.message);
    }

    /// Every state a record can be in, including both park shapes, so the
    /// skip-capable set is enumerated rather than trusted from prose.
    fn enumerable_states() -> Vec<(State, Option<Run>)> {
        let chain = [
            State::Admitted,
            State::Provisioned,
            State::Executing,
            State::Settled,
            State::Verified,
            State::Reaped,
            State::Terminated,
        ];
        let mut shapes: Vec<(State, Option<Run>)> =
            chain.into_iter().map(|state| (state, Some(sample_record(state)))).collect();
        let mut blocked = sample_record(State::Blocked);
        blocked.parked_from = Some(State::Executing);
        blocked.park_reason = Some(ParkReason {
            cause: ParkCause::HolderLost,
            kind: ParkKind::Blocked,
            detail: "holder_lost".into(),
            release_condition: "the lease is granted".into(),
        });
        shapes.push((State::Blocked, Some(blocked)));
        let mut orphaned = sample_record(State::Blocked);
        orphaned.parked_from = Some(State::Executing);
        orphaned.park_reason = Some(ParkReason {
            cause: ParkCause::OrphanedObserved,
            kind: ParkKind::Blocked,
            detail: "orphaned_observed".into(),
            release_condition: "the abandon edge".into(),
        });
        shapes.push((State::Blocked, Some(orphaned)));
        let mut human = sample_record(State::NeedsAuthority);
        human.parked_from = Some(State::Settled);
        human.park_reason = Some(ParkReason {
            cause: ParkCause::HolderLost,
            kind: ParkKind::NeedsAuthority,
            detail: "holder_lost".into(),
            release_condition: "a decide".into(),
        });
        shapes.push((State::NeedsAuthority, Some(human)));
        shapes
    }

    fn all_events() -> Vec<Event> {
        vec![
            Event::Delegate,
            Event::Provision,
            Event::Execute,
            Event::Settle,
            Event::Verify,
            Event::Reap,
            Event::Terminate,
            Event::Park,
            Event::Resume,
            Event::DecideAccept,
            Event::DecideRetry,
            Event::DecideAbort,
            Event::Abandon,
        ]
    }

    fn everything_observed() -> Observed {
        Observed {
            precondition_satisfied: true,
            workspace_created: true,
            terminal_live_with_pid: true,
            program_started: true,
            lease_held_for_run: true,
            exit_observed: true,
            report_recorded: true,
            evidence_recorded: true,
            evidence_commit_matches_head: true,
            closeout_completed: true,
            workspace_kept: true,
            lease_released_or_absent: true,
            report_disposed: true,
            no_live_terminal_bound: true,
            park_kind: Some(ParkKind::Blocked),
            park_cause: Some(ParkCause::Other),
            park_detail: "observed".into(),
            park_release: "the condition".into(),
            decide_reason: "reason".into(),
            decide_basis: "basis".into(),
            now_ms: 2000,
            ..Observed::default()
        }
    }

    #[test]
    fn abort_and_abandon_are_the_only_skips() {
        let mut capable = Vec::new();
        with_lock(|| {
            for (label, record) in enumerable_states() {
                for event in all_events() {
                    match step(record.as_ref(), event, &everything_observed()) {
                        Ok(draft) => {
                            if draft.skip {
                                capable.push((label, event, draft.to));
                            }
                            assert!(
                                draft.to == State::Terminated || !draft.skip,
                                "a skip always ends Terminated: {label:?} + {event:?}"
                            );
                        }
                        Err(err) => {
                            assert!(
                                err.kind == KIND_ILLEGAL || err.kind == KIND_PRECONDITION,
                                "{label:?} + {event:?}: {}",
                                err.message
                            );
                        }
                    }
                }
            }
        });
        assert_eq!(
            capable,
            vec![
                (State::Admitted, Event::DecideAbort, State::Terminated),
                (State::Blocked, Event::DecideAbort, State::Terminated),
                (State::Blocked, Event::Abandon, State::Terminated),
                (State::NeedsAuthority, Event::DecideAbort, State::Terminated),
            ],
            "skip-capable pairs: abort from Admitted, Blocked, or NeedsAuthority by a person, and the orphaned abandon by the daemon"
        );
    }

    #[test]
    fn a_skip_is_rejected() {
        let cases: Vec<(State, Event)> = vec![
            (State::Admitted, Event::Execute),
            (State::Admitted, Event::Settle),
            (State::Admitted, Event::Terminate),
            (State::Admitted, Event::Abandon),
            (State::Provisioned, Event::DecideAbort),
            (State::Provisioned, Event::Settle),
            (State::Provisioned, Event::Verify),
            (State::Executing, Event::Verify),
            (State::Executing, Event::Reap),
            (State::Executing, Event::Terminate),
            (State::Executing, Event::Abandon),
            (State::Settled, Event::Reap),
            (State::Settled, Event::Terminate),
            (State::Verified, Event::Terminate),
            (State::Reaped, Event::Provision),
            (State::Terminated, Event::Execute),
            (State::Terminated, Event::Abandon),
            (State::Blocked, Event::Execute),
            (State::NeedsAuthority, Event::Resume),
            (State::NeedsAuthority, Event::Abandon),
            (State::Executing, Event::Resume),
        ];
        let observed = everything_observed();
        for (state, event) in cases {
            let mut record = sample_record(state);
            if state.is_parked() {
                record.parked_from = Some(State::Executing);
                record.park_reason = Some(ParkReason {
                    cause: ParkCause::HolderLost,
                    kind: if state == State::Blocked { ParkKind::Blocked } else { ParkKind::NeedsAuthority },
                    detail: "observed".into(),
                    release_condition: "the condition".into(),
                });
            }
            let before = serde_json::to_vec(&record).expect("serializes");
            let err = with_lock(|| step(Some(&record), event, &observed)).expect_err("illegal edge refused");
            assert_eq!(err.kind, KIND_ILLEGAL, "{state:?} + {event:?}: {}", err.message);
            assert_eq!(serde_json::to_vec(&record).expect("serializes"), before, "the record is not written");
            let mut table = table_with(record.clone());
            let applied =
                apply(&mut table, "0123456789abcdef01234567", 1, event, &observed).expect_err("apply refuses too");
            assert_eq!(applied.kind, KIND_ILLEGAL, "{state:?} + {event:?}");
            assert_eq!(recorded(&table, "0123456789abcdef01234567", 1), before, "the stored record is unchanged");
        }
    }

    #[test]
    fn the_orphaned_abandon_needs_all_three_facts() {
        let mut record = sample_record(State::Blocked);
        record.parked_from = Some(State::Executing);
        record.park_reason = Some(ParkReason {
            cause: ParkCause::OrphanedObserved,
            kind: ParkKind::Blocked,
            detail: "orphaned_observed".into(),
            release_condition: "the abandon edge".into(),
        });
        let complete = Observed {
            exit_observed: true,
            lease_released_or_absent: true,
            workspace_kept: true,
            now_ms: 3000,
            ..Observed::default()
        };
        with_lock(|| {
            assert!(
                step(Some(&record), Event::Abandon, &complete).expect("all three facts").skip,
                "the abandon is a skip"
            );
            let no_exit = Observed { exit_observed: false, ..complete.clone() };
            assert_eq!(step(Some(&record), Event::Abandon, &no_exit).expect_err("exit").kind, KIND_PRECONDITION);
            let no_release = Observed { lease_released_or_absent: false, ..complete.clone() };
            let err = step(Some(&record), Event::Abandon, &no_release).expect_err("lease");
            assert_eq!(err.kind, KIND_PRECONDITION);
            assert!(err.message.contains("audited"), "names the audited release: {}", err.message);
            let no_keep = Observed { workspace_kept: false, ..complete };
            let err = step(Some(&record), Event::Abandon, &no_keep).expect_err("workspace");
            assert!(err.message.contains("workspace kept"), "names it: {}", err.message);
            assert!(
                step(Some(&record), Event::Resume, &everything_observed()).is_err(),
                "an orphaned park cannot resume"
            );
        });
    }

    #[test]
    fn abort_from_admitted_needs_no_live_terminal() {
        let record = sample_record(State::Admitted);
        let decided = Observed {
            decide_reason: "stop".into(),
            decide_basis: "terminal t7 finished".into(),
            now_ms: 2000,
            ..Observed::default()
        };
        with_lock(|| {
            let err = step(Some(&record), Event::DecideAbort, &decided).expect_err("live terminal refuses abort");
            assert_eq!(err.kind, KIND_PRECONDITION, "{}", err.message);
            assert!(err.message.contains("no live terminal"), "{}", err.message);
            let gone = Observed { no_live_terminal_bound: true, ..decided };
            assert!(step(Some(&record), Event::DecideAbort, &gone).expect("dead terminal aborts").skip);
        });
    }

    #[test]
    fn reported_state_reloads_after_a_restart() {
        let dir = std::env::temp_dir().join(format!("hc-run-restart-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch");
        let path = dir.join(crate::orchestration::run::FILE);
        let mut table = table_with(sample_record(State::Admitted));
        let id = "0123456789abcdef01234567";
        let observed = Observed {
            workspace_created: true,
            terminal_live_with_pid: true,
            lease_held_for_run: true,
            now_ms: 2000,
            ..Observed::default()
        };
        let reported = apply(&mut table, id, 1, Event::Provision, &observed).expect("provision applies");
        assert_eq!(reported.state, State::Provisioned);
        std::fs::write(&path, crate::orchestration::run::encode_file(&table.snapshot().runs).expect("v2 bytes"))
            .expect("write");

        let reloaded = Table::load(&path);
        let again = reloaded.get(id, 1).expect("the run reloads");
        assert_eq!(again.state, reported.state, "the reported state is the reloaded state");
        assert_eq!(again.updated_ms, reported.updated_ms);
        assert_eq!(again.history, reported.history, "the reported edge survives the restart");
        std::fs::remove_dir_all(dir).expect("clean up");
    }

    #[test]
    fn an_abort_skip_is_recorded_as_a_skip() {
        let mut record = sample_record(State::NeedsAuthority);
        record.parked_from = Some(State::Executing);
        record.park_reason = Some(ParkReason {
            cause: ParkCause::HolderLost,
            kind: ParkKind::NeedsAuthority,
            detail: "exit unknown".into(),
            release_condition: "a decide".into(),
        });
        let mut table = table_with(record);
        let id = "0123456789abcdef01234567";
        let ended = apply(
            &mut table,
            id,
            1,
            Event::DecideAbort,
            &Observed {
                decide_reason: "abandoned".into(),
                decide_basis: "the workspace is stale".into(),
                now_ms: 3000,
                ..Observed::default()
            },
        )
        .expect("abort applies");
        assert_eq!(ended.state, State::Terminated);
        assert_eq!(ended.outcome, Some(Outcome::Aborted));
        assert!(ended.last_edge_was_a_skip(), "the history marks the skip");
        let edge = ended.history.last().expect("edge recorded");
        assert_eq!(edge.event, Event::DecideAbort);
        assert_eq!(edge.from, Some(State::NeedsAuthority));
        assert_eq!(edge.note, "abandoned");
        assert_eq!(edge.basis, "the workspace is stale");
        assert!(ended.parked_from.is_none() && ended.park_reason.is_none(), "the park is discharged");
    }

    #[test]
    fn decide_accept_refuses_verification_park() {
        for detail in [
            "evidence_not_recorded: exit code 1",
            "evidence_commit_matches_head: moved",
            "evidence_dirty_worktree: uncommitted",
        ] {
            let mut record = sample_record(State::NeedsAuthority);
            record.parked_from = Some(State::Settled);
            record.evidence.recorded = false;
            record.evidence.recorded_ms = Some(1500);
            record.park_reason = Some(ParkReason {
                kind: ParkKind::NeedsAuthority,
                cause: ParkCause::Other,
                detail: detail.into(),
                release_condition: "a torcho decide retry".into(),
            });
            assert_eq!(legal_next_for(&record), vec![Event::DecideRetry, Event::DecideAbort]);

            let before = serde_json::to_vec(&record).expect("serializes");
            let mut table = table_with(record.clone());
            let observed = Observed { decide_reason: "skip".into(), now_ms: 2000, ..Observed::default() };
            let err = apply(&mut table, &record.run_id, 1, Event::DecideAccept, &observed)
                .expect_err("accept refused on verification park");
            assert_eq!(err.kind, KIND_ILLEGAL);
            assert!(err.message.contains("decide retry") && err.message.contains("decide abort"), "{}", err.message);
            assert_eq!(recorded(&table, &record.run_id, 1), before, "record stays unchanged");

            with_lock(|| {
                let retry = step(Some(&record), Event::DecideRetry, &observed).expect("retry allowed");
                assert_eq!(retry, EdgeDraft { to: State::Settled, skip: false });
                let abort = step(
                    Some(&record),
                    Event::DecideAbort,
                    &Observed { decide_reason: "stop".into(), decide_basis: "wontfix".into(), ..observed.clone() },
                )
                .expect("abort allowed");
                assert_eq!(abort, EdgeDraft { to: State::Terminated, skip: true });
            });
        }

        let mut holder_park = sample_record(State::NeedsAuthority);
        holder_park.parked_from = Some(State::Settled);
        holder_park.park_reason = Some(ParkReason {
            kind: ParkKind::NeedsAuthority,
            cause: ParkCause::HolderLost,
            detail: "holder_lost".into(),
            release_condition: "a decide".into(),
        });
        with_lock(|| {
            let accept = step(
                Some(&holder_park),
                Event::DecideAccept,
                &Observed { decide_reason: "ok".into(), now_ms: 2000, ..Observed::default() },
            )
            .expect("non-verification park still allows accept");
            assert_eq!(accept, EdgeDraft { to: State::Settled, skip: false });
        });
    }
}
