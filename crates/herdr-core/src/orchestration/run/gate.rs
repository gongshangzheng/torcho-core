//! Pure completion-gate evaluator kept for callers inspecting evidence, exit
//! proof, workspace settlement, and report disposition. Manual `reap`/`close`
//! actions are retired; `core_sm` auto-completes verified nodes.

use crate::orchestration::run::verdict::{AcceptanceOutcome, acceptance_passed, report_disposed};
use crate::orchestration::run::{ReclaimPolicy, Run};
use crate::runtime::TerminalObservation;
use crate::terminals::Terminal;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Blocker {
    EvidenceNotRecorded,
    ExitNotProven,
    WorktreeNotSettled,
    ReportNotDisposed,
}

impl Blocker {
    pub fn name(&self) -> &'static str {
        match self {
            Blocker::EvidenceNotRecorded => "evidence_not_recorded",
            Blocker::ExitNotProven => "exit_not_proven",
            Blocker::WorktreeNotSettled => "worktree_not_settled",
            Blocker::ReportNotDisposed => "report_not_disposed",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GateInputs {
    pub acceptance_passed: bool,
    pub exit_confirmed: bool,
    pub worktree_settled: bool,
    pub report_preserved: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GateReport {
    pub inputs: GateInputs,
    pub blockers: Vec<Blocker>,
    pub reclaimable: bool,
    pub never_excluded: bool,
}

impl GateReport {
    pub fn blocker_names(&self) -> Vec<&'static str> {
        self.blockers.iter().map(|b| b.name()).collect()
    }
}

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
    if !inputs.report_preserved {
        blockers.push(Blocker::ReportNotDisposed);
    }
    let never_excluded = record.reclaim_policy == ReclaimPolicy::Never;
    GateReport { reclaimable: blockers.is_empty() && !never_excluded, blockers, never_excluded, inputs }
}

pub fn evaluate_facts(
    record: &Run,
    terminal: &Terminal,
    acceptance: &[AcceptanceOutcome],
    worktree_settled: bool,
) -> GateReport {
    let observed = TerminalObservation::from_terminal(terminal);
    let exit_recorded = record.last_exit.observed_ms.is_some() && record.last_exit.code == Some(0);
    evaluate(
        record,
        GateInputs {
            acceptance_passed: acceptance_passed(acceptance),
            exit_confirmed: if observed.exit_proven { observed.exit_code == Some(0) } else { exit_recorded },
            worktree_settled,
            report_preserved: report_disposed(record),
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::core_sm::NodeState;
    use crate::orchestration::run::sample_record;

    fn all_hold() -> GateInputs {
        GateInputs {
            acceptance_passed: true,
            exit_confirmed: true,
            worktree_settled: true,
            report_preserved: true,
        }
    }

    #[test]
    fn each_blocker_is_reported_singly_and_never_excludes_reclaim() {
        let mut record = sample_record(NodeState::Completed);
        for (inputs, blocker) in [
            (GateInputs { acceptance_passed: false, ..all_hold() }, Blocker::EvidenceNotRecorded),
            (GateInputs { exit_confirmed: false, ..all_hold() }, Blocker::ExitNotProven),
            (GateInputs { worktree_settled: false, ..all_hold() }, Blocker::WorktreeNotSettled),
            (GateInputs { report_preserved: false, ..all_hold() }, Blocker::ReportNotDisposed),
        ] {
            let report = evaluate(&record, inputs);
            assert!(!report.reclaimable);
            assert_eq!(report.blockers, vec![blocker]);
        }
        assert!(evaluate(&record, all_hold()).reclaimable);
        record.reclaim_policy = ReclaimPolicy::Never;
        assert!(evaluate(&record, all_hold()).never_excluded);
    }

    #[test]
    fn nonzero_exit_is_not_confirmed_by_facts() {
        use crate::terminals::{NewTerminal, Registry};
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("terminal creates");
        reg.finish(id, Some(2), None, "exited", 2000);
        let passing = [AcceptanceOutcome { command: "true".into(), exit_code: 0 }];
        let report = evaluate_facts(&sample_record(NodeState::Verifying), &reg.terminals[&id], &passing, true);
        assert!(report.blocker_names().contains(&"exit_not_proven"), "{:?}", report.blockers);
    }
}
