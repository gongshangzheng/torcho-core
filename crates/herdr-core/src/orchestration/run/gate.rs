//! The reclaim gate: one conjunction of five conditions, read from stored
//! facts, with every unmet condition named. A partial match parks the run and
//! never reclaims it; a ~never~ run is excluded before the verdict.

use crate::orchestration::run::transition::Observed;
use crate::orchestration::run::verdict::{AcceptanceOutcome, TerminalObservation, acceptance_passed, report_disposed};
use crate::orchestration::run::{Event, ParkCause, ParkKind, ReclaimPolicy, Run, Table};
use crate::rpc::RpcError;
use crate::terminals::Terminal;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Blocker {
    EvidenceNotRecorded,
    ExitNotProven,
    WorktreeNotSettled,
    WriteLeaseNotVerifiedReleased,
    ReportNotDisposed,
}

impl Blocker {
    pub fn name(&self) -> &'static str {
        match self {
            Blocker::EvidenceNotRecorded => "evidence_not_recorded",
            Blocker::ExitNotProven => "exit_not_proven",
            Blocker::WorktreeNotSettled => "worktree_not_settled",
            Blocker::WriteLeaseNotVerifiedReleased => "write_lease_not_verified_released",
            Blocker::ReportNotDisposed => "report_not_disposed",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct GateInputs {
    pub acceptance_passed: bool,
    pub exit_confirmed: bool,
    pub worktree_settled: bool,
    pub lease_released_or_absent: bool,
    pub report_preserved: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GateReport {
    pub inputs: GateInputs,
    /// Every unmet condition, in the master's order. Empty when all hold.
    pub blockers: Vec<Blocker>,
    /// True only when every condition holds and the run may be reclaimed.
    pub reclaimable: bool,
    /// True when ~reclaim_policy never~ excluded the run before the verdict.
    pub never_excluded: bool,
}

impl GateReport {
    pub fn blocker_names(&self) -> Vec<&'static str> {
        self.blockers.iter().map(|b| b.name()).collect()
    }
}

/// Evaluate the five conditions as one conjunction. The inputs are facts the
/// caller gathered; nothing here reads a file, a process, or prose.
pub fn evaluate(record: &Run, inputs: GateInputs) -> GateReport {
    let mut blockers = Vec::new();
    if !inputs.acceptance_passed {
        blockers.push(Blocker::EvidenceNotRecorded);
    }
    if !inputs.exit_confirmed {
        blockers.push(Blocker::ExitNotProven);
    }
    if !inputs.worktree_settled {
        blockers.push(Blocker::WorktreeNotSettled);
    }
    if !inputs.lease_released_or_absent {
        blockers.push(Blocker::WriteLeaseNotVerifiedReleased);
    }
    if !inputs.report_preserved {
        blockers.push(Blocker::ReportNotDisposed);
    }
    let never_excluded = record.reclaim_policy == ReclaimPolicy::Never;
    GateReport { reclaimable: blockers.is_empty() && !never_excluded, blockers, never_excluded, inputs }
}

/// Gather the gate's inputs from the record itself and its terminal, plus the
/// two facts only the caller can supply: the workspace settlement and the
/// verified lease release.
pub fn evaluate_facts(
    record: &Run,
    terminal: &Terminal,
    acceptance: &[AcceptanceOutcome],
    worktree_settled: bool,
    lease_released_or_absent: bool,
) -> GateReport {
    let observed = TerminalObservation::from_terminal(terminal);
    let exit_recorded = record.last_exit.observed_ms.is_some()
        && (record.last_exit.code.is_some() || record.last_exit.signal.is_some());
    evaluate(
        record,
        GateInputs {
            acceptance_passed: acceptance_passed(acceptance),
            exit_confirmed: observed.exit_proven || exit_recorded,
            worktree_settled,
            lease_released_or_absent,
            report_preserved: report_disposed(record),
        },
    )
}

/// Act on a gate verdict. A hold reaps the run through the transition table. A
/// partial match parks it in ~NeedsAuthority~ naming every blocker. A ~never~ run
/// is left exactly as it stands.
pub fn reclaim(
    runs: &mut Table,
    run_id: &str,
    attempt: u32,
    report: &GateReport,
    now_ms: u64,
) -> Result<Option<Run>, RpcError> {
    let record = runs
        .get(run_id, attempt)
        .cloned()
        .ok_or_else(|| crate::orchestration::run::transition::not_found(run_id, attempt))?;
    if record.reclaim_policy == ReclaimPolicy::Never {
        return Ok(None);
    }
    if report.reclaimable {
        let observed = Observed {
            closeout_completed: report.inputs.worktree_settled,
            lease_released_or_absent: true,
            now_ms,
            ..Observed::default()
        };
        return crate::orchestration::run::transition::apply(runs, run_id, attempt, Event::Reap, &observed).map(Some);
    }
    let names = report.blocker_names().join(", ");
    let observed = Observed {
        park_kind: Some(ParkKind::NeedsAuthority),
        park_cause: Some(ParkCause::Other),
        park_detail: format!("reclaim gate blocked: {names}"),
        park_release: "a torcho decide decision with a non-empty reason and its basis".into(),
        now_ms,
        ..Observed::default()
    };
    crate::orchestration::run::transition::apply(runs, run_id, attempt, Event::Park, &observed).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::ReportStatus;
    use crate::orchestration::run::{State, sample_record};
    use crate::terminals::{NewTerminal, Registry};

    fn all_hold() -> GateInputs {
        GateInputs {
            acceptance_passed: true,
            exit_confirmed: true,
            worktree_settled: true,
            lease_released_or_absent: true,
            report_preserved: true,
        }
    }

    fn table_with(record: Run) -> Table {
        let mut table = Table::default();
        table.runs.insert((record.run_id.clone(), record.attempt), record);
        table
    }

    fn finished_terminal() -> (Registry, u32) {
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("creates");
        reg.finish(id, Some(0), None, "exited", 2000);
        (reg, id)
    }

    #[test]
    fn each_blocker_is_reproduced_singly() {
        let record = sample_record(State::Verified);
        let cases = [
            (GateInputs { acceptance_passed: false, ..all_hold() }, Blocker::EvidenceNotRecorded),
            (GateInputs { exit_confirmed: false, ..all_hold() }, Blocker::ExitNotProven),
            (GateInputs { worktree_settled: false, ..all_hold() }, Blocker::WorktreeNotSettled),
            (GateInputs { lease_released_or_absent: false, ..all_hold() }, Blocker::WriteLeaseNotVerifiedReleased),
            (GateInputs { report_preserved: false, ..all_hold() }, Blocker::ReportNotDisposed),
        ];
        for (inputs, blocker) in cases {
            let report = evaluate(&record, inputs);
            assert!(!report.reclaimable, "{blocker:?} blocks");
            assert_eq!(report.blockers, vec![blocker]);
            assert_eq!(report.blocker_names(), vec![blocker.name()]);
        }
        let ready = evaluate(&record, all_hold());
        assert!(ready.reclaimable && ready.blockers.is_empty() && !ready.never_excluded);
    }

    #[test]
    fn reaped_requires_lease_release() {
        let record = sample_record(State::Verified);
        let mut table = table_with(record.clone());
        let inputs = GateInputs { lease_released_or_absent: false, ..all_hold() };
        let report = evaluate(&record, inputs);
        let parked = reclaim(&mut table, &record.run_id, 1, &report, 3000)
            .expect("a partial match is handled")
            .expect("the run is parked, not dropped");
        assert_eq!(parked.state, State::NeedsAuthority, "never reaped on a partial match");
        assert_eq!(report.blockers, vec![Blocker::WriteLeaseNotVerifiedReleased]);
        let park = parked.park_reason.expect("named");
        assert!(park.detail.contains("write_lease_not_verified_released"), "{}", park.detail);
        assert_eq!(park.cause, ParkCause::Other, "a gate park is not an unknown-exit park");
    }

    #[test]
    fn reclaim_never_is_never_reclaimed() {
        let mut record = sample_record(State::Verified);
        record.reclaim_policy = ReclaimPolicy::Never;
        let mut table = table_with(record.clone());
        let before = serde_json::to_vec(&record).expect("serializes");
        let report = evaluate(&record, all_hold());
        assert!(report.never_excluded && !report.reclaimable, "all five hold and still excluded");
        let acted = reclaim(&mut table, &record.run_id, 1, &report, 3000).expect("evaluated");
        assert!(acted.is_none(), "never means never");
        assert_eq!(
            serde_json::to_vec(table.get(&record.run_id, 1).expect("still there")).expect("serializes"),
            before,
            "the record is untouched"
        );
    }

    #[test]
    fn reap_does_not_wait_for_the_round() {
        let first = sample_record(State::Verified);
        let mut sibling = sample_record(State::Executing);
        sibling.run_id = "0123456789abcdef01234568".into();
        sibling.terminal = Some("t8".into());
        let mut table = table_with(first.clone());
        table.put(sibling.clone()).expect("sibling admitted");

        let (reg, tid) = finished_terminal();
        let mut ready = first.clone();
        ready.report = crate::orchestration::run::Report {
            status: ReportStatus::Preserved,
            location: Some("tail".into()),
            reason: None,
            confirmation_basis: None,
            attempt: 1,
        };
        let acceptance = vec![AcceptanceOutcome { command: "cargo test".into(), exit_code: 0 }];
        let report = evaluate_facts(&ready, &reg.terminals[&tid], &acceptance, true, true);
        assert!(report.reclaimable, "facts gathered from the record and terminal: {:?}", report.blockers);
        let reaped = reclaim(&mut table, &first.run_id, 1, &report, 3000).expect("reap applies").expect("reaped");
        assert_eq!(reaped.state, State::Reaped);

        let sibling_after = table.get(&sibling.run_id, 1).expect("sibling stands");
        assert_eq!(sibling_after.state, State::Executing, "the sibling was not waited for, nor touched");
        assert_eq!(sibling_after.history.len(), sibling.history.len());
    }
}
