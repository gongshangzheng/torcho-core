//! The exit fact, acceptance results, and the per-attempt report disposition:
//! what establishes a run's exit, what verifies it, and what the gate reads
//! about its report. Everything here reads the terminal record; nothing writes
//! to it.

use crate::orchestration::run::{LastExit, Report, ReportStatus, Run};
use crate::rpc::RpcError;
use crate::terminals::Terminal;
use serde::{Deserialize, Serialize};

/// The terminal facts a run decision reads, gathered from one terminal record.
/// The record is copied out under the state lock by the caller; these are the
/// fields the run side may look at, and no others enter a decision.
#[derive(Clone, Debug, PartialEq)]
pub struct TerminalObservation {
    pub address: String,
    /// State is live and a pid stands and no loss is recorded.
    pub live_with_pid: bool,
    pub program_lost: bool,
    pub pid: Option<u32>,
    /// program_started_ms is set, a pid stands, and the program is not lost.
    pub program_started: bool,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub reason: Option<String>,
    /// The holder proved the program ended: not live, with a code or a signal.
    pub exit_proven: bool,
}

impl TerminalObservation {
    pub fn from_terminal(terminal: &Terminal) -> TerminalObservation {
        let lost = terminal.program_lost();
        let live = terminal.is_live();
        let finished = !live;
        TerminalObservation {
            address: terminal.address.clone(),
            live_with_pid: live && terminal.pid.is_some() && !lost,
            program_lost: lost,
            pid: terminal.pid,
            program_started: terminal.program_started_ms.is_some() && terminal.pid.is_some() && !lost,
            exit_code: terminal.exit_code,
            signal: terminal.signal,
            reason: terminal.reason.clone(),
            exit_proven: finished && (terminal.exit_code.is_some() || terminal.signal.is_some()),
        }
    }

    /// The observed exit as it belongs on the record, when one was proven.
    pub fn proven_exit(&self, now_ms: u64) -> Option<LastExit> {
        self.exit_proven.then(|| LastExit {
            code: self.exit_code,
            signal: self.signal,
            reason: self.reason.clone(),
            observed_ms: Some(now_ms),
        })
    }
}

/// Record the terminal's proven exit on the run. Returns whether an exit was
/// recorded; an unproven terminal changes nothing.
pub fn record_exit_fact(record: &mut Run, observed: &TerminalObservation, now_ms: u64) -> bool {
    match observed.proven_exit(now_ms) {
        Some(exit) => {
            record.last_exit = exit;
            true
        }
        None => false,
    }
}

/// Establish the exit fact from a recorded decide basis instead of a terminal
/// record. The basis is required: a decision that states nothing proves nothing.
pub fn exit_from_decision(
    record: &mut Run,
    code: Option<i32>,
    signal: Option<i32>,
    reason: &str,
    basis: &str,
    now_ms: u64,
) -> Result<(), RpcError> {
    if basis.trim().is_empty() {
        return Err(RpcError::new(
            "precondition_unmet",
            "an exit fact from a decision requires its stated basis".to_string(),
            "state the basis for treating the exit as established; it is recorded on the run",
        ));
    }
    if code.is_none() && signal.is_none() {
        return Err(RpcError::invalid_params("an exit fact needs an exit code or a signal"));
    }
    record.last_exit = LastExit { code, signal, reason: Some(reason.to_string()), observed_ms: Some(now_ms) };
    Ok(())
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct AcceptanceOutcome {
    pub command: String,
    pub exit_code: i32,
}

/// Acceptance passed when at least one declared command ran and every one of
/// them exited zero. An empty set is not a pass.
pub fn acceptance_passed(outcomes: &[AcceptanceOutcome]) -> bool {
    !outcomes.is_empty() && outcomes.iter().all(|o| o.exit_code == 0)
}

/// Record an attempt's evidence. Evidence is recorded only when the acceptance
/// commands passed and a commit is named; a failing acceptance run records the
/// commit's absence rather than a pass.
pub fn record_evidence(record: &mut Run, commit: &str, outcomes: &[AcceptanceOutcome], now_ms: u64) {
    record.evidence.recorded = acceptance_passed(outcomes) && !commit.trim().is_empty();
    record.evidence.commit = (!commit.trim().is_empty()).then(|| commit.to_string());
    record.evidence.recorded_ms = Some(now_ms);
}

/// The blocker that keeps a run out of ~Verified~, or none when it may verify.
/// Verification needs both facts: the proven exit and the passed acceptance.
/// A driver report, a status word, or prose is not an input here.
pub fn verification_blocker(observed: &TerminalObservation, outcomes: &[AcceptanceOutcome]) -> Option<String> {
    if !observed.exit_proven {
        return Some(format!(
            "exit_not_proven: terminal {} carries no observed exit (state, exit_code, and signal read from its record)",
            observed.address
        ));
    }
    if observed.exit_code != Some(0) {
        let ended = match (observed.exit_code, observed.signal) {
            (Some(code), _) => format!("exit code {code}"),
            (None, Some(signal)) => format!("signal {signal}"),
            (None, None) => "no exit code".to_string(),
        };
        return Some(format!(
            "exit_nonzero: terminal {} ended with {ended}; nonzero exit cannot verify even when acceptance passed",
            observed.address
        ));
    }
    if let Some(failed) = outcomes.iter().find(|o| o.exit_code != 0) {
        return Some(format!(
            "evidence_not_recorded: acceptance command {:?} failed with exit code {}",
            failed.command, failed.exit_code
        ));
    }
    if outcomes.is_empty() {
        return Some("evidence_not_recorded: no acceptance commands were run for this attempt".to_string());
    }
    None
}

/// Record a report disposition against one attempt. Recording changes no run
/// state: it names the attempt the report belongs to and stores the fields the
/// gate reads, and refuses a disposition it cannot stand behind.
pub fn record_report(
    record: &mut Run,
    attempt: u32,
    status: ReportStatus,
    location: Option<String>,
    reason: Option<String>,
    confirmation_basis: Option<String>,
) -> Result<(), RpcError> {
    if attempt != record.attempt {
        return Err(RpcError::new(
            "report_not_disposed",
            format!("report for attempt {attempt} does not belong to run attempt {}", record.attempt),
            "record the report against the attempt it was captured for",
        ));
    }
    let non_empty = |value: &Option<String>| value.as_deref().is_some_and(|s| !s.trim().is_empty());
    match status {
        ReportStatus::Preserved if !non_empty(&location) => {
            return Err(RpcError::new(
                "report_not_disposed",
                "a preserved report needs its captured body".to_string(),
                "capture the trailing terminal output, then record it as preserved",
            ));
        }
        ReportStatus::AbsentConfirmed if !non_empty(&reason) || !non_empty(&confirmation_basis) => {
            return Err(RpcError::new(
                "report_not_disposed",
                "an absent-confirmed report needs both a reason reference and a confirmation basis".to_string(),
                "state why no report exists and how that was confirmed",
            ));
        }
        ReportStatus::Unknown => {
            return Err(RpcError::invalid_params("recording an unknown disposition records nothing"));
        }
        _ => {}
    }
    record.report = Report { status, location, reason, confirmation_basis, attempt };
    Ok(())
}

/// Whether this attempt's report is disposed: preserved with a body, or
/// absent-confirmed with both parts, and bound to this attempt.
pub fn report_disposed(record: &Run) -> bool {
    if record.report.attempt != record.attempt {
        return false;
    }
    let non_empty = |value: &Option<String>| value.as_deref().is_some_and(|s| !s.trim().is_empty());
    match record.report.status {
        ReportStatus::Preserved => non_empty(&record.report.location),
        ReportStatus::AbsentConfirmed => {
            non_empty(&record.report.reason) && non_empty(&record.report.confirmation_basis)
        }
        ReportStatus::Unknown => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::core_sm::NodeState;
    use crate::orchestration::run::{Evidence, sample_record};
    use crate::terminals::{NewTerminal, Registry};

    fn terminal_with(pid: Option<u32>, started: bool, keep: bool) -> (Registry, u32) {
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), keep, ..Default::default() }, 1000)
            .expect("terminal creates");
        {
            let t = reg.terminals.get_mut(&id).expect("record");
            t.pid = pid;
            t.program_started_ms = started.then_some(1500);
        }
        (reg, id)
    }

    fn observe(reg: &Registry, id: u32) -> TerminalObservation {
        TerminalObservation::from_terminal(&reg.terminals[&id])
    }

    #[test]
    fn driver_success_is_not_exit_proof() {
        let (reg, id) = terminal_with(Some(42), true, false);
        let observed = observe(&reg, id);
        assert!(observed.live_with_pid && observed.program_started, "the program is running");
        assert!(!observed.exit_proven, "running is not an exit");
        let driver_says_success = true;
        assert!(driver_says_success, "the driver claim exists to be ignored");
        let mut record = sample_record(NodeState::Active);
        assert!(!record_exit_fact(&mut record, &observed, 2000), "no exit fact is recorded");
        assert_eq!(record.last_exit, LastExit::default(), "last_exit stays empty");
        assert_eq!(record.state, NodeState::Active, "the run does not settle on a claim");

        let basisless = exit_from_decision(&mut record, Some(0), None, "exited", "  ", 2000);
        assert!(basisless.is_err(), "a decision without a basis establishes nothing");
        assert_eq!(record.last_exit, LastExit::default());
        exit_from_decision(&mut record, Some(0), None, "exited", "the helper confirmed the program ended", 2000)
            .expect("a stated basis establishes the fact");
        assert_eq!(record.last_exit.code, Some(0));
        assert_eq!(record.last_exit.observed_ms, Some(2000));
    }

    #[test]
    fn exit_zero_is_not_acceptance() {
        let (mut reg, id) = terminal_with(Some(42), true, false);
        reg.finish(id, Some(0), None, "exited", 2000);
        let observed = observe(&reg, id);
        assert!(observed.exit_proven && observed.exit_code == Some(0), "the holder proved a zero exit");

        let failing = vec![AcceptanceOutcome { command: "cargo test --lib".into(), exit_code: 1 }];
        let blocker = verification_blocker(&observed, &failing).expect("blocked");
        assert!(
            blocker.contains("cargo test --lib") && blocker.contains("exit code 1"),
            "names the failure: {blocker}"
        );

        let mut record = sample_record(NodeState::Verifying);
        record_evidence(&mut record, "abc123", &failing, 3000);
        assert!(!record.evidence.recorded, "failing acceptance is not recorded evidence");

        let passing = vec![AcceptanceOutcome { command: "cargo test --lib".into(), exit_code: 0 }];
        assert!(verification_blocker(&observed, &passing).is_none(), "both facts together verify");
        record_evidence(&mut record, "abc123", &passing, 3000);
        assert!(record.evidence.recorded && record.evidence.commit.as_deref() == Some("abc123"));

        let (live_reg, live_id) = terminal_with(Some(7), true, false);
        let unproven = observe(&live_reg, live_id);
        let blocked = verification_blocker(&unproven, &passing).expect("blocked the other way");
        assert!(blocked.contains("exit_not_proven"), "passing acceptance cannot stand in for the exit: {blocked}");
        let empty = verification_blocker(&observed, &[]).expect("no commands, no evidence");
        assert!(empty.contains("evidence_not_recorded"), "{empty}");
    }

    #[test]
    fn nonzero_or_signaled_exit_is_not_zero_exit() {
        let (mut reg, id) = terminal_with(Some(42), true, false);
        reg.finish(id, Some(2), None, "exited", 2000);
        let observed = observe(&reg, id);
        assert!(observed.exit_proven && observed.exit_code == Some(2));
        let passing = vec![AcceptanceOutcome { command: "cargo test --lib".into(), exit_code: 0 }];
        let blocker = verification_blocker(&observed, &passing).expect("nonzero exit cannot verify");
        assert!(blocker.contains("exit_nonzero") && blocker.contains("exit code 2"), "{blocker}");

        let (mut reg, id) = terminal_with(Some(43), true, false);
        reg.finish(id, None, Some(9), "signaled", 2000);
        let observed = observe(&reg, id);
        assert!(observed.exit_proven && observed.exit_code.is_none());
        let blocker = verification_blocker(&observed, &passing).expect("signaled exit cannot verify");
        assert!(blocker.contains("exit_nonzero") && blocker.contains("signal 9"), "{blocker}");
    }

    #[test]
    fn a_report_is_disposed_per_attempt_and_changes_no_state() {
        let mut record = sample_record(NodeState::Verifying);
        assert!(!report_disposed(&record), "no disposition yet");
        record_report(&mut record, 1, ReportStatus::Preserved, Some("tail captured".into()), None, None)
            .expect("preserved records");
        assert!(report_disposed(&record));
        assert_eq!(record.state, NodeState::Verifying, "recording a report moves nothing");

        record.attempt = 2;
        assert!(!report_disposed(&record), "attempt 1's report cannot satisfy attempt 2");
        let wrong = record_report(&mut record, 1, ReportStatus::Preserved, Some("stale".into()), None, None);
        assert!(wrong.is_err(), "a stale attempt is refused");

        record_report(
            &mut record,
            2,
            ReportStatus::AbsentConfirmed,
            None,
            Some("worker produced no output".into()),
            Some("terminal read at settle returned empty".into()),
        )
        .expect("absent-confirmed records");
        assert!(report_disposed(&record));
        assert_eq!(record.state, NodeState::Verifying, "still no state change");

        let mut half = sample_record(NodeState::Verifying);
        let refused = record_report(&mut half, 1, ReportStatus::AbsentConfirmed, None, Some("no output".into()), None);
        assert!(refused.is_err(), "half of absent-confirmed is refused, not stored as disposed");
        assert!(!report_disposed(&half));
        assert_eq!(half.report.status, ReportStatus::Unknown);
        assert_eq!(half.evidence, Evidence::default(), "nothing else moved");
    }
}
