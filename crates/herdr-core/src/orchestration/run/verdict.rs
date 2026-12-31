//! The exit fact, acceptance results, and the per-attempt report disposition:
//! what establishes a run's exit, what verifies it, and what the gate reads
//! about its report. Everything here reads the terminal record; nothing writes
//! to it.

use crate::orchestration::core_sm::{NodeRow, NodeState, PromptSettlement};
use crate::orchestration::run::{LastExit, Report, ReportStatus, Round, Run};
use crate::rpc::RpcError;
use crate::runtime::TerminalObservation;
use serde::{Deserialize, Serialize};

impl TerminalObservation {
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

/// Typed orchestration fact separating a conversational turn end from an
/// executor process exit. Neither variant records acceptance evidence or
/// completes a Run by itself.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum RunFactEvent {
    TurnEnded {
        run_id: String,
        attempt: u32,
        turn_key: String,
        report_status: ReportStatus,
        waiting: bool,
        observed_ms: u64,
    },
    ExecutorExited {
        run_id: String,
        attempt: u32,
        code: Option<i32>,
        signal: Option<i32>,
        reason: Option<String>,
        observed_ms: u64,
    },
}

impl RunFactEvent {
    pub fn turn_ended(record: &Run, turn_key: impl Into<String>, waiting: bool, observed_ms: u64) -> Self {
        Self::TurnEnded {
            run_id: record.run_id.clone(),
            attempt: record.attempt,
            turn_key: turn_key.into(),
            report_status: record.report.status,
            waiting,
            observed_ms,
        }
    }

    pub fn executor_exited(record: &Run, observed: &TerminalObservation, observed_ms: u64) -> Option<Self> {
        observed.exit_proven.then(|| Self::ExecutorExited {
            run_id: record.run_id.clone(),
            attempt: record.attempt,
            code: observed.exit_code,
            signal: observed.signal,
            reason: observed.reason.clone(),
            observed_ms,
        })
    }
}

/// Apply a typed orchestration fact without conflating turn completion,
/// executor exit, and acceptance evidence. Returns whether `last_exit` changed.
pub fn apply_fact_event(record: &mut Run, event: &RunFactEvent) -> bool {
    match event {
        RunFactEvent::TurnEnded { .. } => false,
        RunFactEvent::ExecutorExited { run_id, attempt, code, signal, reason, observed_ms } => {
            if run_id != &record.run_id || *attempt != record.attempt {
                return false;
            }
            record.last_exit = LastExit {
                code: *code,
                signal: *signal,
                reason: reason.clone(),
                observed_ms: Some(*observed_ms),
            };
            true
        }
    }
}

/// Stable key binding a turn-end fact and prompt return delivery to one Run
/// attempt and turn number.
pub fn prompt_turn_key(record: &Run, turn: u64) -> String {
    format!("{}:{}:turn-{turn}", record.run_id, record.attempt)
}

/// Record a turn-end fact without writing executor exit or acceptance evidence.
pub fn record_turn_end_fact(record: &mut Run, turn: u64, waiting: bool, now_ms: u64) -> RunFactEvent {
    let event = RunFactEvent::turn_ended(record, prompt_turn_key(record, turn), waiting, now_ms);
    let _ = apply_fact_event(record, &event);
    event
}

/// Derive `PromptSettlement` from a typed turn-end fact, the persisted round,
/// and the Node's live wait state.
pub fn prompt_settlement_for_turn(
    record: &Run,
    node: &NodeRow,
    event: &RunFactEvent,
    round: &Round,
    return_recorded: bool,
) -> PromptSettlement {
    let expected_key = prompt_turn_key(record, round.round);
    let has_return_target =
        record.parent_terminal.as_deref().is_some_and(|p| !p.trim().is_empty()) || round.delivered_ms.is_some();
    let recorded = return_recorded && has_return_target;
    let (turn_key_matches, event_waiting, delivery_key) = match event {
        RunFactEvent::TurnEnded { run_id, attempt, turn_key, waiting, .. } => {
            let matches = run_id == &record.run_id && *attempt == record.attempt && turn_key == &expected_key;
            let key = (matches && recorded).then(|| format!("delivery:{turn_key}"));
            (matches, *waiting, key)
        }
        RunFactEvent::ExecutorExited { .. } => (false, false, None),
    };
    PromptSettlement {
        turn_key_matches,
        normal_turn_end: round.state == "done",
        final_message_captured: !round.final_text.trim().is_empty(),
        return_recorded: recorded,
        delivery_key,
        pending_wait: event_waiting || node.wait.is_some() || node.state == NodeState::Waiting,
    }
}

/// Record the terminal's proven exit on the run. Returns whether an exit was
/// recorded; an unproven terminal changes nothing.
pub fn record_exit_fact(record: &mut Run, observed: &TerminalObservation, now_ms: u64) -> bool {
    match RunFactEvent::executor_exited(record, observed, now_ms) {
        Some(event) => apply_fact_event(record, &event),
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

        let mut half = sample_record(NodeState::Verifying);
        let refused = record_report(&mut half, 1, ReportStatus::AbsentConfirmed, None, Some("no output".into()), None);
        assert!(refused.is_err(), "half of absent-confirmed is refused, not stored as disposed");
        assert!(!report_disposed(&half));
        assert_eq!(half.report.status, ReportStatus::Unknown);
        assert_eq!(half.evidence, Evidence::default(), "nothing else moved");
    }

    #[test]
    fn turn_ended_and_executor_exited_are_disjoint_typed_events() {
        let mut record = sample_record(NodeState::Active);
        let turn_event = RunFactEvent::turn_ended(&record, "turn-1", true, 1500);
        let turn_json = serde_json::to_value(&turn_event).expect("serialize turn_ended");
        assert_eq!(turn_json["event"], "turn_ended");
        assert_eq!(serde_json::from_value::<RunFactEvent>(turn_json).expect("round-trip"), turn_event);
        assert!(!apply_fact_event(&mut record, &turn_event));
        assert_eq!(record.last_exit, LastExit::default(), "turn_ended must not write last_exit");
        assert_eq!(record.evidence, Evidence::default(), "turn_ended must not write evidence");

        let (mut reg, id) = terminal_with(Some(77), true, false);
        reg.finish(id, Some(0), None, "exited", 2000);
        let observed = observe(&reg, id);
        let exit_event = RunFactEvent::executor_exited(&record, &observed, 2500).expect("proven exit event");
        let exit_json = serde_json::to_value(&exit_event).expect("serialize executor_exited");
        assert_eq!(exit_json["event"], "executor_exited");
        assert_eq!(serde_json::from_value::<RunFactEvent>(exit_json).expect("round-trip"), exit_event);

        let mut stale_attempt = record.clone();
        stale_attempt.attempt = 2;
        assert!(!apply_fact_event(&mut stale_attempt, &exit_event));
        assert_eq!(stale_attempt.last_exit, LastExit::default());

        let mut other_run = record.clone();
        other_run.run_id = "other-run".into();
        assert!(!apply_fact_event(&mut other_run, &exit_event));
        assert_eq!(other_run.last_exit, LastExit::default());

        assert!(apply_fact_event(&mut record, &exit_event));
        assert_eq!(record.last_exit.code, Some(0));
        assert_eq!(record.last_exit.reason.as_deref(), Some("exited"));
        assert_eq!(record.last_exit.observed_ms, Some(2500));
        assert_eq!(record.evidence, Evidence::default(), "executor_exited must not write evidence");
    }

    #[test]
    fn prompt_settlement_for_turn_requires_matching_returned_turn_and_rejects_exit_or_wait() {
        let mut record = sample_record(NodeState::Active);
        record.parent_terminal = Some("t-parent".into());
        let node = NodeRow {
            node_uuid: record.node_uuid.clone(),
            handle: "prompt-1".into(),
            node_kind: crate::orchestration::core_sm::NodeKind::Prompt,
            title: "prompt".into(),
            summary: "prompt".into(),
            revision: 1,
            state: NodeState::Active,
            attempt: 1,
            queue_reservation: None,
            wait: None,
            park_cause: None,
            code_writers: std::collections::BTreeSet::new(),
            deterministic_receipt: None,
            decision_cursor: None,
        };
        let done_round = Round {
            round: 2,
            state: "done".into(),
            ended_ms: 2000,
            final_text: "answer".into(),
            delivered_ms: None,
        };
        let event = record_turn_end_fact(&mut record, 2, false, 2000);
        assert_eq!(record.last_exit, LastExit::default());
        assert_eq!(record.evidence, Evidence::default());

        let ready = prompt_settlement_for_turn(&record, &node, &event, &done_round, true);
        assert!(ready.ready(), "recorded round for parent requires no file or read receipt: {ready:?}");
        assert_eq!(ready.delivery_key.as_deref(), Some("delivery:0123456789abcdef01234567:1:turn-2"));

        let waiting_event = record_turn_end_fact(&mut record, 2, true, 2000);
        assert!(!prompt_settlement_for_turn(&record, &node, &waiting_event, &done_round, true).ready());

        let mut waiting_node = node.clone();
        waiting_node.state = NodeState::Waiting;
        assert!(!prompt_settlement_for_turn(&record, &waiting_node, &event, &done_round, true).ready());

        let mut node_with_wait = node.clone();
        node_with_wait.wait = Some(crate::orchestration::core_sm::NodeWaitInfo {
            wait_cause: crate::orchestration::types::WaitReason::NeedsAuthority,
            wait_detail: "awaiting reply".into(),
            wait_owner: crate::orchestration::types::WaitOwner::Human("owner".into()),
            release_event: "signal_ready".into(),
            return_point: "execute".into(),
            resume_state: crate::orchestration::core_sm::ResumeState::Active,
            needs_you_id: None,
        });
        assert!(!prompt_settlement_for_turn(&record, &node_with_wait, &event, &done_round, true).ready());

        let wrong_turn = Round { round: 1, ..done_round.clone() };
        assert!(!prompt_settlement_for_turn(&record, &node, &event, &wrong_turn, true).ready());

        let interrupted = Round { state: "idle".into(), ..done_round.clone() };
        assert!(!prompt_settlement_for_turn(&record, &node, &event, &interrupted, true).ready());

        let blank = Round { final_text: "  \n".into(), ..done_round.clone() };
        assert!(!prompt_settlement_for_turn(&record, &node, &event, &blank, true).ready());

        assert!(!prompt_settlement_for_turn(&record, &node, &event, &done_round, false).ready());

        let mut no_parent = record.clone();
        no_parent.parent_terminal = None;
        assert!(!prompt_settlement_for_turn(&no_parent, &node, &event, &done_round, true).ready());
        let delivered = Round { delivered_ms: Some(2100), ..done_round.clone() };
        assert!(prompt_settlement_for_turn(&no_parent, &node, &event, &delivered, true).ready());

        let (mut reg, id) = terminal_with(Some(77), true, false);
        reg.finish(id, Some(0), None, "exited", 2000);
        let exit_event = RunFactEvent::executor_exited(&record, &observe(&reg, id), 2500).expect("exit");
        assert!(!prompt_settlement_for_turn(&record, &node, &exit_event, &done_round, true).ready());
    }
}
