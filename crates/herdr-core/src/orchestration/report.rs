//! Report capture at settle: the worker's trailing output, read once, bounded,
//! and stored beside the run record. The worker reports by finishing; no
//! reporting command exists. The verdict half — what the disposition means,
//! what verifies a run — is child 2's `run/verdict.rs`, which this module
//! calls and does not change.

use crate::orchestration::run::verdict;
use crate::orchestration::run::{Report, ReportStatus, Run, Table};
use crate::rpc::RpcError;
use crate::terminals::Terminal;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The body is capped and kept from the end: a summary at the very start of a
/// huge final segment loses its beginning, but the cap is recorded and the
/// terminal's own scrollback still holds the rest for a person.
pub const REPORT_BODY_MAX_BYTES: usize = 256 * 1024;

/// The reason an empty trailing output records. Silence after the last turn is
/// a legitimate disposition (absent-confirmed), never a failure.
pub const EMPTY_REASON: &str = "no output after the last turn";

/// The stored body's file name, relative to the orchestration state directory:
/// `reports/<run_id>-<attempt>.txt`.
pub fn body_file_name(run_id: &str, attempt: u32) -> String {
    format!("reports/{run_id}-{attempt}.txt")
}

/// Keep the trailing side of the body within the cap, returning the kept tail
/// and whether truncation happened.
pub fn cap_body(body: &str) -> (String, bool) {
    let bytes = body.as_bytes();
    if bytes.len() <= REPORT_BODY_MAX_BYTES {
        return (body.to_string(), false);
    }
    let mut start = bytes.len() - REPORT_BODY_MAX_BYTES;
    while start < bytes.len() && (*bytes.get(start).unwrap_or(&b' ') & 0xC0) == 0x80 {
        start += 1;
    }
    (String::from_utf8_lossy(&bytes[start..]).into_owned(), true)
}

/// What the settle path hands the capture: the trailing text, read from the
/// held state. `trailing` is the plain screen text at settle time, which is
/// after the worker's last turn ended — the settle edge requires the exit
/// fact, and a process cannot print after it ended.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Captured {
    pub trailing: Option<String>,
}

/// Read the same text `terminal.read` serves, from the source it serves it
/// from: the live screen, or the written snapshot for a finished terminal.
/// The one read path: against the state the caller already holds, so the
/// production settle path and tests read trailing text the same way. A
/// whitespace-only tail is filtered here, so empty output means absent.
pub fn trailing_in_state(core: &crate::runtime::Core, st: &crate::runtime::State, terminal: &Terminal) -> Captured {
    let trailing = core.screen_text(st, terminal_id_of(core, terminal));
    Captured { trailing: trailing.filter(|text| !text.trim_end().is_empty()) }
}

/// The production settle capture: read the trailing text from the held
/// state, then store and record it through `capture_at_settle`.
pub fn capture_settled(
    core: &crate::runtime::Core,
    st: &mut crate::runtime::State,
    terminal: &Terminal,
) -> Result<CaptureOutcome, RpcError> {
    let captured = trailing_in_state(core, st, terminal);
    capture_at_settle(core, &mut st.orchestration.runs, terminal, &captured)
}

fn terminal_id_of(core: &crate::runtime::Core, terminal: &Terminal) -> u32 {
    crate::terminals::parse_id(&terminal.address)
        .or_else(|| {
            // A machine-prefixed address (machine/t7): the id after the slash.
            terminal.address.rsplit('/').next().and_then(crate::terminals::parse_id)
        })
        .unwrap_or_else(|| {
            panic!(
                "terminal address {:?} carries no id; capture cannot read {}",
                terminal.address,
                core.paths.state.display()
            )
        })
}

/// Capture at settle, idempotent across a second sighting of the same finish.
/// A non-empty trailing output is stored beside the record and recorded as
/// `preserved`; an empty one records nothing and leaves the disposition
/// unknown until `absent-confirmed` is stated. Runs whose report is already
/// disposed are left untouched.
pub fn capture_at_settle(
    core: &crate::runtime::Core,
    runs: &mut Table,
    terminal: &Terminal,
    captured: &Captured,
) -> Result<CaptureOutcome, RpcError> {
    let Some(record) =
        runs.runs.values().find(|record| record.terminal.as_deref() == Some(terminal.address.as_str())).cloned()
    else {
        return Ok(CaptureOutcome::NoRun);
    };
    if record.report.status == ReportStatus::Preserved || record.report.status == ReportStatus::AbsentConfirmed {
        return Ok(CaptureOutcome::Already(record.attempt));
    }
    let Some(body) = captured.trailing.as_deref() else {
        return Ok(CaptureOutcome::Empty(record.attempt));
    };
    let (kept, truncated) = cap_body(body);
    if kept.trim_end().is_empty() {
        return Ok(CaptureOutcome::Empty(record.attempt));
    }
    let name = body_file_name(&record.run_id, record.attempt);
    let path = bodies_dir(&core.paths.state).join(format!("{}-{}.txt", record.run_id, record.attempt));
    std::fs::create_dir_all(bodies_dir(&core.paths.state))
        .map_err(|e| RpcError::internal(format!("cannot create {}: {e}", bodies_dir(&core.paths.state).display())))?;
    crate::paths::write_atomic(&path, kept.as_bytes())
        .map_err(|e| RpcError::internal(format!("cannot store the report body {}: {e}", path.display())))?;
    let mut next = record.clone();
    verdict::record_report(
        &mut next,
        record.attempt,
        ReportStatus::Preserved,
        Some(name.clone()),
        truncated.then(|| format!("truncated at {REPORT_BODY_MAX_BYTES} bytes, kept from the end")),
        None,
    )?;
    runs.put(next)?;
    Ok(CaptureOutcome::Stored { run_id: record.run_id, attempt: record.attempt, location: name })
}

/// Record the absent disposition for a settled run whose trailing output was
/// empty. This is the legitimate silence path: a reason reference with the
/// fixed wording and a confirmation basis naming what was read, recorded
/// through child 2's `record_report` under the caller's role check.
pub fn record_absent_from_capture(record: &mut Run, captured: &Captured, basis: &str) -> Result<(), RpcError> {
    if captured.trailing.as_deref().is_some_and(|body| !body.trim_end().is_empty()) {
        return Err(RpcError::invalid_params(
            "an absent-confirmed disposition contradicts a captured body; record it as preserved",
        ));
    }
    verdict::record_report(
        record,
        record.attempt,
        ReportStatus::AbsentConfirmed,
        None,
        Some(EMPTY_REASON.to_string()),
        Some(basis.to_string()),
    )
}

pub fn bodies_dir(state: &Path) -> PathBuf {
    state.join(crate::orchestration::DIR).join("reports")
}

/// What a capture did, for the caller's one-line log.
#[derive(Clone, Debug, PartialEq)]
pub enum CaptureOutcome {
    /// No run is bound to this terminal: nothing to capture for.
    NoRun,
    /// The disposition already stands; a second sighting changes nothing.
    Already(u32),
    /// No trailing output; the disposition stays unknown until stated.
    Empty(u32),
    Stored {
        run_id: String,
        attempt: u32,
        location: String,
    },
}

/// The state a settled record is in, read by the tests and by the caller that
/// reports a disposition by hand.
pub fn disposition_of(runs: &Table, run_id: &str, attempt: u32) -> Option<(ReportStatus, Report)> {
    runs.get(run_id, attempt).map(|record| (record.report.status, record.report.clone()))
}

/// Whether the capture handed the right attempt: the report on the record is
/// bound to the record's own attempt, so a capture for attempt N cannot
/// satisfy attempt N+1. Child 2's `report_disposed` reads this binding.
pub fn bound_to_own_attempt(record: &Run) -> bool {
    record.report.attempt == record.attempt
}

// Acceptance commands: the declared per-leaf commands that run in the run's
// workspace after the worker's exit fact was observed. Passing is the pair
// child 2's verdict module reads; this module owns getting the facts to it.
//
// The commands are declared per task leaf in the change's tasks.org, read
// through the OpenSpec CLI's leaf document with a serde-default field — the
// daemon never parses Org text. Until the CLI fork reports the `accept` key
// the leaf model does not yet carry, the declared set is empty, and child
// 2's shipped `acceptance_passed` refuses an empty set: no acceptance, no
// verified run. That is the fail-closed reading.

use crate::orchestration::run::verdict::AcceptanceOutcome;

/// Seconds one acceptance command may run. The leaf may ask for less through
/// its declaration; `exec` caps at its own MAX_TIMEOUT.
pub const ACCEPTANCE_TIMEOUT_SECONDS: f64 = 60.0;

/// One declared command and its result. `declared` is the leaf's spelling;
/// the outcome is the recorded fact the verify evidence reads.
#[derive(Clone, Debug, PartialEq)]
pub struct DeclaredCommand {
    pub command: String,
}

impl DeclaredCommand {
    pub fn outcome(&self, exit_code: i32) -> AcceptanceOutcome {
        AcceptanceOutcome { command: self.command.clone(), exit_code }
    }
}

/// What one command's run produced, from the daemon's exec result.
#[derive(Clone, Debug, PartialEq)]
pub enum CommandResult {
    Ran {
        exit_code: i32,
    },
    /// The command could not be run, or was ended early: a failure naming why,
    /// never a skip.
    Failed {
        why: String,
    },
}

impl CommandResult {
    /// The recorded outcome: a non-zero exit, a signal, a timeout, or a
    /// command that could not start is a failure with its reason. Exit code
    /// zero alone is the pass.
    pub fn outcome(&self, declared: &DeclaredCommand) -> AcceptanceOutcome {
        match self {
            CommandResult::Ran { exit_code: 0 } => {
                AcceptanceOutcome { command: declared.command.clone(), exit_code: 0 }
            }
            CommandResult::Ran { exit_code } => {
                AcceptanceOutcome { command: declared.command.clone(), exit_code: *exit_code }
            }
            CommandResult::Failed { why } => {
                AcceptanceOutcome { command: format!("{} (could not run: {why})", declared.command), exit_code: -1 }
            }
        }
    }
}

/// Run one declared command in the run's workspace through the daemon's exec:
/// no terminal, outside the state lock, with a timeout. A `line` is run by
/// that shell, as the leaf declared it.
pub async fn run_one(
    core: &std::sync::Arc<crate::runtime::Core>,
    declared: &DeclaredCommand,
    workspace_path: &str,
    timeout: Option<f64>,
) -> Result<CommandResult, RpcError> {
    let params = crate::api::ExecParams {
        line: Some(declared.command.clone()),
        argv: Vec::new(),
        on: None,
        cwd: Some(workspace_path.to_string()),
        env: Vec::new(),
        timeout: Some(timeout.unwrap_or(ACCEPTANCE_TIMEOUT_SECONDS)),
        input: None,
        stdin: false,
    };
    let result = crate::exec::run(core, params, false).await;
    match result {
        Ok(result) if result.timed_out => {
            Ok(CommandResult::Failed { why: format!("timed out after {} ms", result.ms) })
        }
        Ok(result) => match (result.code, result.signal) {
            (Some(code), _) => Ok(CommandResult::Ran { exit_code: code }),
            (None, Some(signal)) => Ok(CommandResult::Failed { why: format!("ended by signal {signal}") }),
            (None, None) => Ok(CommandResult::Failed { why: "ended with no exit code and no signal".into() }),
        },
        Err(err) => Ok(CommandResult::Failed { why: format!("{}: {}", err.kind, err.message) }),
    }
}

/// Run the declared set, in declaration order, and stop at the first failure
/// only after recording it: every declared command's outcome lands in the
/// answer, and a command that cannot run is a failure naming why. The set is
/// the caller's to declare; an empty set answers empty and child 2's
/// `acceptance_passed` refuses it.
pub async fn run_all(
    core: &std::sync::Arc<crate::runtime::Core>,
    declared: &[DeclaredCommand],
    workspace_path: &str,
    timeout: Option<f64>,
) -> Result<Vec<AcceptanceOutcome>, RpcError> {
    let mut outcomes = Vec::with_capacity(declared.len());
    for command in declared {
        let result = run_one(core, command, workspace_path, timeout).await?;
        outcomes.push(result.outcome(command));
    }
    Ok(outcomes)
}

/// Record the attempt's acceptance: the outcomes and the workspace branch head
/// the evidence names, through child 2's shipped `record_evidence`. The verify
/// edge stays child 2's; this is the write the edge reads.
pub fn record_acceptance(record: &mut Run, commit: &str, outcomes: &[AcceptanceOutcome], now_ms: u64) {
    verdict::record_evidence(record, commit, outcomes, now_ms);
}

/// I26's both directions, read off the recorded facts: the verified pair is
/// the proven exit plus the passed acceptance; neither substitutes for the
/// other. Child 2's `verification_blocker` is the authority; this wrapper
/// names the answer for the capture side.
pub fn acceptance_verdict(
    observed: &verdict::TerminalObservation,
    outcomes: &[AcceptanceOutcome],
) -> Result<(), String> {
    match verdict::verification_blocker(observed, outcomes) {
        Some(blocker) => Err(blocker),
        None => Ok(()),
    }
}

/// Whether the recorded acceptance stands: at least one command ran and every
/// one exited zero. An empty set is not a pass.
pub fn acceptance_passed(outcomes: &[AcceptanceOutcome]) -> bool {
    verdict::acceptance_passed(outcomes)
}

#[derive(Clone, Debug)]
struct VerificationCandidate {
    run_id: String,
    attempt: u32,
    revision: (usize, u64),
    acceptance: Vec<DeclaredCommand>,
    workspace_path: Option<String>,
}

fn candidates(core: &Arc<crate::runtime::Core>) -> Vec<VerificationCandidate> {
    let mut inflight = core.verification_inflight.lock().unwrap_or_else(|p| p.into_inner());
    let st = core.lock();
    st.orchestration
        .runs
        .runs
        .values()
        .filter(|record| {
            record.state == crate::orchestration::run::State::Settled && record.evidence.recorded_ms.is_none()
        })
        .filter_map(|record| {
            let key = (record.run_id.clone(), record.attempt);
            if !inflight.insert(key.clone()) {
                return None;
            }
            Some(VerificationCandidate {
                run_id: key.0,
                attempt: key.1,
                revision: (record.history.len(), record.updated_ms),
                acceptance: record.acceptance.iter().cloned().map(|command| DeclaredCommand { command }).collect(),
                workspace_path: record.workspace_id.as_deref().and_then(|id| {
                    st.orchestration.workspaces.workspaces.get(id).map(|workspace| workspace.path.clone())
                }),
            })
        })
        .collect()
}

fn release_candidate(core: &Arc<crate::runtime::Core>, candidate: &VerificationCandidate) {
    let mut inflight = core.verification_inflight.lock().unwrap_or_else(|p| p.into_inner());
    inflight.remove(&(candidate.run_id.clone(), candidate.attempt));
    core.changed.notify_waiters();
}

fn head(path: &str) -> Result<String, RpcError> {
    crate::orchestration::git::verify_commit(Path::new(path), "HEAD")
}

async fn verify_one(core: Arc<crate::runtime::Core>, candidate: VerificationCandidate) {
    let result = async {
        let Some(workspace_path) = candidate.workspace_path.as_deref() else {
            return Err("workspace path is missing".to_string());
        };
        let before = head(workspace_path).map_err(|error| error.message)?;
        let outcomes =
            run_all(&core, &candidate.acceptance, workspace_path, None).await.map_err(|error| error.message)?;
        let after = head(workspace_path).map_err(|error| error.message)?;
        Ok((before, after, outcomes))
    }
    .await;

    {
        let mut st = core.lock();
        let Some(current) = st.orchestration.runs.get(&candidate.run_id, candidate.attempt).cloned() else {
            drop(st);
            release_candidate(&core, &candidate);
            return;
        };
        if current.state != crate::orchestration::run::State::Settled
            || (current.history.len(), current.updated_ms) != candidate.revision
            || current.evidence.recorded_ms.is_some()
        {
            drop(st);
            release_candidate(&core, &candidate);
            return;
        }
        let now = crate::runtime::now_ms();
        let (success, detail, commit, outcomes) = match result {
            Ok((before, after, outcomes)) if before == after && acceptance_passed(&outcomes) => {
                (true, String::new(), before, outcomes)
            }
            Ok((before, after, outcomes)) if before != after => (
                false,
                format!("evidence_commit_matches_head: workspace HEAD changed from {before} to {after}"),
                before,
                outcomes,
            ),
            Ok((_, _, outcomes)) => {
                let detail = outcomes
                    .iter()
                    .find(|outcome| outcome.exit_code != 0)
                    .map(|outcome| {
                        if outcome.command.contains("(could not run: unavailable: ") {
                            return format!(
                                "evidence_not_recorded: exec capacity rejected acceptance command {:?}",
                                outcome.command
                            );
                        }
                        format!(
                            "evidence_not_recorded: acceptance command {:?} failed with exit code {}",
                            outcome.command, outcome.exit_code
                        )
                    })
                    .unwrap_or_else(|| "evidence_not_recorded: no acceptance commands were declared".into());
                (false, detail, String::new(), outcomes)
            }
            Err(detail) => (false, format!("evidence_not_recorded: {detail}"), String::new(), Vec::new()),
        };
        let mut next = current;
        if success {
            verdict::record_evidence(&mut next, &commit, &outcomes, now);
        } else {
            verdict::record_evidence(&mut next, "", &[], now);
        }
        let event =
            if success { crate::orchestration::run::Event::Verify } else { crate::orchestration::run::Event::Park };
        let observed = crate::orchestration::run::transition::Observed {
            evidence_recorded: success,
            evidence_commit_matches_head: success,
            park_kind: (!success).then_some(crate::orchestration::run::ParkKind::NeedsHuman),
            park_cause: (!success).then_some(crate::orchestration::run::ParkCause::Other),
            park_detail: detail,
            park_release: "a torcho decide retry after the verification condition is addressed".into(),
            now_ms: now,
            ..Default::default()
        };
        if let Ok(edge) = crate::orchestration::run::transition::step(Some(&next), event, &observed) {
            crate::orchestration::run::transition::apply_edge(&mut next, event, &edge, &observed);
            if let Err(error) = st.orchestration.runs.put(next) {
                eprintln!("core: cannot store verification for {}: {}", candidate.run_id, error.message);
            } else {
                core.save(&st);
            }
        }
    }
    if let Err(error) = core.flush_saved().await {
        eprintln!("core: cannot persist verification for {}: {}", candidate.run_id, error.message);
    }
    core.changed.notify_waiters();
    release_candidate(&core, &candidate);
}

/// Start the event-driven verifier. Startup selection happens before the first
/// wait, and a completed record is never selected again without decide retry.
pub async fn verify_loop(core: Arc<crate::runtime::Core>) {
    loop {
        let changed = core.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        for candidate in candidates(&core) {
            tokio::spawn(verify_one(core.clone(), candidate));
        }
        if core.lock().stopping {
            return;
        }
        changed.await;
    }
}

#[cfg(test)]
mod acceptance_tests {
    use super::*;
    use crate::api::CoreInfo;
    use crate::orchestration::run::verdict::TerminalObservation;
    use crate::orchestration::run::{State, sample_record};
    use crate::paths::Paths;
    use crate::runtime::Core;
    use crate::terminals::{NewTerminal, Registry};

    fn core_for(tag: &str) -> (std::sync::Arc<Core>, std::path::PathBuf) {
        let root = crate::test_tmp().join(format!("hc-report-{tag}-{}", crate::platform::random_hex()));
        let paths = Paths {
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
            state: root.join("state"),
            config: root.join("config.toml"),
        };
        paths.create_dirs().expect("dirs");
        let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).expect("core starts");
        (core, root)
    }

    fn terminal_with_output(core: &Core, output: &str) -> Terminal {
        let settings = crate::config::load(&core.paths.config).expect("settings");
        let mut st = core.lock();
        let id = st
            .reg
            .create(NewTerminal { argv: vec!["sh".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("terminal creates");
        let mut screen = ghostty_vt::Terminal::new(80, 24, settings.history_bytes());
        screen.write(output.as_bytes());
        st.screens.insert(id, screen);
        st.reg.terminals[&id].clone()
    }

    fn runs_with_terminal(terminal: &Terminal) -> Table {
        let mut record = sample_record(State::Settled);
        record.terminal = Some(terminal.address.clone());
        let mut runs = Table::default();
        runs.put(record).expect("record");
        runs
    }

    #[test]
    fn captured_without_a_reporting_command() {
        let (core, _root) = core_for("capture");
        let terminal = terminal_with_output(&core, "build ok\ntests 4 passed\nevidence: abc123\n");
        let mut runs = runs_with_terminal(&terminal);
        let captured = trailing_in_state(&core, &core.lock(), &terminal);
        // The screen is what terminal.read would serve; the capture reads it
        // whole, every line of the worker's output included.
        let body = captured.trailing.clone().expect("a body");
        assert!(body.contains("build ok") && body.contains("tests 4 passed") && body.contains("evidence: abc123"));
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("capture");
        let CaptureOutcome::Stored { run_id, attempt, location } = outcome else { panic!("stored, got {outcome:?}") };
        assert_eq!(attempt, 1);
        assert_eq!(location, format!("reports/{run_id}-1.txt"));
        let stored =
            std::fs::read(bodies_dir(&core.paths.state).join(format!("{run_id}-1.txt"))).expect("body on disk");
        assert_eq!(stored, body.as_bytes());
        let (status, report) = disposition_of(&runs, &run_id, 1).expect("record");
        assert_eq!(status, ReportStatus::Preserved);
        assert_eq!(report.location.as_deref(), Some(location.as_str()));
        assert!(crate::orchestration::run::verdict::report_disposed(runs.get(&run_id, 1).expect("record")));
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }

    #[test]
    fn silence_after_the_last_turn_is_absent() {
        let (core, _root) = core_for("silence");
        // A terminal whose screen is empty after the last turn: capture reads
        // nothing, nothing is stored, the disposition stays unknown, and the
        // absent disposition is then recorded with the fixed reason.
        let terminal = terminal_with_output(&core, "");
        let captured = trailing_in_state(&core, &core.lock(), &terminal);
        assert_eq!(captured.trailing, None, "silence is not a body");
        let mut runs = runs_with_terminal(&terminal);
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("capture");
        assert_eq!(outcome, CaptureOutcome::Empty(1));
        let (status, _) = disposition_of(&runs, &sample_record(State::Settled).run_id, 1).expect("record");
        assert_eq!(status, ReportStatus::Unknown);
        assert!(!crate::orchestration::run::verdict::report_disposed(
            runs.get(&sample_record(State::Settled).run_id, 1).expect("record")
        ));
        // The absent disposition records through child 2's function with the
        // fixed reason and a stated basis, and the gate then sees it disposed.
        let mut record = runs.get(&sample_record(State::Settled).run_id, 1).expect("record").clone();
        record_absent_from_capture(&mut record, &captured, "the settle-time screen read returned empty")
            .expect("absent records");
        assert_eq!(record.report.status, ReportStatus::AbsentConfirmed);
        assert_eq!(record.report.reason.as_deref(), Some(EMPTY_REASON));
        assert_eq!(record.report.confirmation_basis.as_deref(), Some("the settle-time screen read returned empty"));
        assert!(crate::orchestration::run::verdict::report_disposed(&record));
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }

    #[test]
    fn the_body_is_capped_and_stored_beside_the_record() {
        let (core, _root) = core_for("cap");
        let long = "x".repeat(REPORT_BODY_MAX_BYTES + 4096);
        let terminal = terminal_with_output(&core, &long);
        let captured = trailing_in_state(&core, &core.lock(), &terminal);
        let mut runs = runs_with_terminal(&terminal);
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("capture");
        let CaptureOutcome::Stored { run_id, attempt, location } = outcome else { panic!("stored") };
        assert!(location.ends_with(&format!("{run_id}-{attempt}.txt")));
        let stored =
            std::fs::read(bodies_dir(&core.paths.state).join(format!("{run_id}-{attempt}.txt"))).expect("body");
        assert_eq!(stored.len(), REPORT_BODY_MAX_BYTES, "kept from the end within the cap");
        let (status, report) = disposition_of(&runs, &run_id, attempt).expect("record");
        assert_eq!(status, ReportStatus::Preserved);
        assert!(
            report.reason.as_deref().is_some_and(|r| r.contains("truncated")),
            "the cap is recorded: {:?}",
            report.reason
        );
        // The body never sits in runs.json: the record stays under one KiB.
        let record = runs.get(&run_id, attempt).expect("record");
        let serialized = serde_json::to_vec(record).expect("serializes");
        assert!(serialized.len() < 1024, "runs.json carries no body: {} bytes", serialized.len());
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }

    #[test]
    fn the_tail_is_taken_at_settle() {
        // The capture reads what the screen holds at settle time: whatever the
        // worker printed before its process ended, including everything after
        // its last turn boundary, and nothing an earlier read would have
        // missed or a later one could add (the process is gone at settle).
        let (core, _root) = core_for("tail");
        let terminal = terminal_with_output(&core, "progress 1\nprogress 2\nFINAL: all done, leftovers in out/\n");
        let captured = trailing_in_state(&core, &core.lock(), &terminal);
        let body = captured.trailing.expect("a body exists");
        assert!(body.contains("FINAL: all done, leftovers in out/"), "the settle-time tail, whole: {body:?}");
        assert!(body.contains("progress 1"), "the screen holds the run's output history");
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }

    #[test]
    fn a_report_for_attempt_n_cannot_satisfy_attempt_n_plus_1() {
        // The capture binds the body to the record's own attempt; child 2's
        // verdict half refuses a superseded attempt. Together: a capture for
        // attempt N hands exactly N, and attempt N+1 starts undisposed.
        let (core, _root) = core_for("attempt");
        let terminal = terminal_with_output(&core, "attempt one body\n");
        let mut runs = runs_with_terminal(&terminal);
        let captured = trailing_in_state(&core, &core.lock(), &terminal);
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("capture");
        let CaptureOutcome::Stored { run_id, attempt, .. } = outcome else { panic!("stored") };
        assert_eq!(attempt, 1);
        let record = runs.get(&run_id, 1).expect("record").clone();
        assert!(bound_to_own_attempt(&record));
        // The run retries as attempt 2: no report is bound, the gate refuses.
        let mut retry = record;
        retry.attempt = 2;
        retry.report = Report::default();
        assert!(!bound_to_own_attempt(&retry) || retry.report.attempt != retry.attempt);
        assert!(!crate::orchestration::run::verdict::report_disposed(&retry));
        // And child 2's own refusal stands behind the capture's binding.
        let stale = crate::orchestration::run::verdict::record_report(
            &mut retry,
            1,
            ReportStatus::Preserved,
            Some("stale".into()),
            None,
            None,
        );
        assert!(stale.is_err(), "attempt 1's report cannot satisfy attempt 2");
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }

    #[test]
    fn a_second_sighting_changes_nothing() {
        let (core, _root) = core_for("idempotent");
        let terminal = terminal_with_output(&core, "the only capture\n");
        let mut runs = runs_with_terminal(&terminal);
        let captured = trailing_in_state(&core, &core.lock(), &terminal);
        let first = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("first");
        let CaptureOutcome::Stored { run_id, .. } = first else { panic!("stored") };
        let before = serde_json::to_vec(runs.get(&run_id, 1).expect("record")).expect("serializes");
        let second = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("second");
        assert_eq!(second, CaptureOutcome::Already(1), "the disposition stands");
        assert_eq!(
            serde_json::to_vec(runs.get(&run_id, 1).expect("record")).expect("serializes"),
            before,
            "nothing is rewritten"
        );
        // A terminal no run is bound to captures nothing.
        let stray = terminal_with_output(&core, "no run here\n");
        let stray_captured = trailing_in_state(&core, &core.lock(), &stray);
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs, &stray, &stray_captured)).expect("no run");
        assert_eq!(outcome, CaptureOutcome::NoRun);
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }

    #[test]
    fn the_exit_fact_and_the_capture_are_one_observation() {
        // I26's capture half: a zero exit with a failing acceptance is not
        // verified, and the capture neither helps nor hinders that verdict.
        // The settle observation carries the proven exit; the capture adds
        // only the body. (The full both-directions proof is leaf 4's, over
        // real acceptance commands.)
        let (core, _root) = core_for("exit");
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("terminal creates");
        reg.finish(id, Some(0), None, "exited", 2000);
        let terminal = reg.terminals[&id].clone();
        let observation = TerminalObservation::from_terminal(&terminal);
        assert!(observation.exit_proven && observation.exit_code == Some(0));
        let mut runs = runs_with_terminal(&terminal);
        let outcome =
            with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &Captured { trailing: Some("done\n".into()) }))
                .expect("capture");
        assert!(matches!(outcome, CaptureOutcome::Stored { .. }));
        drop(core);
        let _ = std::fs::remove_dir_all(_root);
    }
}

#[cfg(test)]
pub(crate) fn with_lock<T>(f: impl FnOnce() -> T) -> T {
    crate::orchestration::run::with_lock(f)
}

#[cfg(test)]
mod cap_tests {
    #[test]
    fn the_cap_keeps_the_tail_and_survives_utf8_boundaries() {
        let (kept, truncated) = super::cap_body(&"a".repeat(super::REPORT_BODY_MAX_BYTES));
        assert!(!truncated && kept.len() == super::REPORT_BODY_MAX_BYTES);
        let body = format!("{}é", "x".repeat(super::REPORT_BODY_MAX_BYTES));
        let (kept, truncated) = super::cap_body(&body);
        assert!(truncated);
        assert!(kept.len() <= super::REPORT_BODY_MAX_BYTES);
        assert!(kept.ends_with('é'), "the kept tail is whole characters");
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use crate::api::CoreInfo;
    use crate::orchestration::run::verdict::TerminalObservation;
    use crate::orchestration::run::{State, sample_record};
    use crate::paths::Paths;
    use crate::runtime::Core;
    use crate::terminals::{NewTerminal, Registry};
    use std::path::PathBuf;
    use std::process::Command as StdCommand;

    fn core_for(tag: &str) -> (std::sync::Arc<Core>, PathBuf) {
        let root = crate::test_tmp().join(format!("hc-accept-{tag}-{}", crate::platform::random_hex()));
        let paths = Paths {
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
            state: root.join("state"),
            config: root.join("config.toml"),
        };
        paths.create_dirs().expect("dirs");
        let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).expect("core starts");
        (core, root)
    }

    /// A scratch git repository standing in for the run's workspace.
    fn workspace(tag: &str, root: &Path) -> PathBuf {
        let dir = root.join(tag);
        std::fs::create_dir_all(&dir).expect("workspace dir");
        let git = |args: &[&str]| {
            let out = StdCommand::new("git").arg("-C").arg(&dir).args(args).output().expect("git runs");
            assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
        };
        git(&["init", "-b", "main"]);
        git(&["config", "user.email", "test@example.invalid"]);
        git(&["config", "user.name", "Test"]);
        std::fs::write(dir.join("file.txt"), "one\n").expect("seed");
        git(&["add", "."]);
        git(&["commit", "-m", "one"]);
        dir
    }

    fn declared(commands: &[&str]) -> Vec<DeclaredCommand> {
        commands.iter().map(|c| DeclaredCommand { command: (*c).to_string() }).collect()
    }

    #[tokio::test]
    async fn acceptance_runs_in_the_workspace() {
        let (core, root) = core_for("run");
        let dir = workspace("ws", &root);
        // The command sees the workspace as its cwd: it writes a file there,
        // and the file exists after the run.
        let commands = declared(&["touch written-by-acceptance.txt"]);
        let outcomes = run_all(&core, &commands, dir.to_str().expect("utf8"), None).await.expect("ran");
        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].exit_code, 0, "the command ran clean: {:?}", outcomes[0]);
        assert!(dir.join("written-by-acceptance.txt").exists(), "the cwd was the workspace");
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn a_command_that_cannot_run_is_a_failure() {
        let (core, root) = core_for("fail");
        let dir = workspace("ws", &root);
        // A program that does not exist: exec answers the shell's 127, which
        // is a failure with the code recorded, not a skip.
        let outcomes = run_all(&core, &declared(&["this-binary-does-not-exist-0dbe31"]), dir.to_str().unwrap(), None)
            .await
            .expect("the answer, not an error");
        assert_eq!(outcomes.len(), 1);
        assert!(outcomes[0].exit_code != 0, "not a pass: {:?}", outcomes[0]);
        assert!(
            outcomes[0].command.contains("this-binary-does-not-exist-0dbe31"),
            "names the command: {:?}",
            outcomes[0].command
        );
        // A command whose cwd the daemon cannot enter cannot run at all: exec
        // refuses with spawn_failed, which is a failure naming why, never a skip.
        let missing = root.join("no-such-workspace-0dbe31");
        let outcome = run_one(&core, &declared(&["true"])[0], missing.to_str().unwrap(), None)
            .await
            .expect("the answer, not an error");
        let failed = outcome.outcome(&declared(&["true"])[0]);
        assert!(failed.exit_code != 0);
        assert!(failed.command.contains("could not run"), "names why: {:?}", failed.command);
        // A command that times out.
        let outcomes = run_all(&core, &declared(&["sleep 30"]), dir.to_str().unwrap(), Some(1.0)).await.expect("ran");
        assert!(outcomes[0].exit_code != 0);
        assert!(outcomes[0].command.contains("timed out"), "names the timeout: {:?}", outcomes[0].command);
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn every_command_must_pass_in_order() {
        let (core, root) = core_for("order");
        let dir = workspace("ws", &root);
        // All pass: the set passes.
        let outcomes = run_all(&core, &declared(&["true", "true"]), dir.to_str().unwrap(), None).await.expect("ran");
        assert!(acceptance_passed(&outcomes), "all zero: {outcomes:?}");
        // One fails: the set fails, and the failing command is named.
        let outcomes =
            run_all(&core, &declared(&["true", "sh -c 'exit 3'"]), dir.to_str().unwrap(), None).await.expect("ran");
        assert!(!acceptance_passed(&outcomes));
        let failed = outcomes.iter().find(|o| o.exit_code != 0).expect("the failure is recorded");
        assert_eq!(failed.exit_code, 3);
        assert!(failed.command.contains("exit 3"), "the failing command with its code: {:?}", failed.command);
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn an_empty_acceptance_set_is_not_a_pass() {
        assert!(!acceptance_passed(&[]), "no command ran, no evidence");
        let (mut reg, id) = {
            let mut reg = Registry::default();
            let id = reg
                .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
                .expect("terminal");
            (reg, id)
        };
        reg.finish(id, Some(0), None, "exited", 2000);
        let observed = TerminalObservation::from_terminal(&reg.terminals[&id]);
        assert!(observed.exit_proven, "the exit half stands");
        let blocker = acceptance_verdict(&observed, &[]).expect_err("the acceptance half does not");
        assert!(blocker.contains("evidence_not_recorded"), "{blocker}");
    }

    #[test]
    fn exit_zero_with_failing_acceptance_is_not_verified() {
        // I26, first direction: the holder proved a zero exit; a declared
        // command failed; the run is not verified and the failing command and
        // its code are reported.
        let (mut reg, id) = {
            let mut reg = Registry::default();
            let id = reg
                .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
                .expect("terminal");
            (reg, id)
        };
        reg.finish(id, Some(0), None, "exited", 2000);
        let observed = TerminalObservation::from_terminal(&reg.terminals[&id]);
        let outcomes = vec![
            AcceptanceOutcome { command: "cargo test --lib".into(), exit_code: 0 },
            AcceptanceOutcome { command: "cargo test --features slow".into(), exit_code: 1 },
        ];
        let blocker = acceptance_verdict(&observed, &outcomes).expect_err("failing acceptance blocks");
        assert!(blocker.contains("cargo test --features slow") && blocker.contains("exit code 1"), "{blocker}");
        // The evidence records the absence of a pass, not a pass.
        let mut record = sample_record(State::Settled);
        record_acceptance(&mut record, "abc123", &outcomes, 3000);
        assert!(!record.evidence.recorded, "failing acceptance is not recorded evidence");
    }

    #[tokio::test]
    async fn passing_acceptance_with_an_unconfirmed_exit_is_not_verified() {
        // I26, second direction: every command passes while the terminal
        // record carries no confirmed exit; the run is not verified and the
        // missing exit fact is named.
        let (core, root) = core_for("unconfirmed");
        let dir = workspace("ws", &root);
        let outcomes = run_all(&core, &declared(&["true"]), dir.to_str().unwrap(), None).await.expect("ran");
        assert!(acceptance_passed(&outcomes), "the acceptance half stands: {outcomes:?}");
        let (mut reg, id) = {
            let mut reg = Registry::default();
            let id = reg
                .create(
                    NewTerminal { argv: vec!["true".into()], cwd: "/".into(), keep: true, ..Default::default() },
                    1000,
                )
                .expect("terminal");
            {
                let t = reg.terminals.get_mut(&id).expect("record");
                t.pid = Some(42);
                t.program_started_ms = Some(1500);
            }
            (reg, id)
        };
        reg.finish(id, None, None, "holder_lost", 2000);
        let observed = TerminalObservation::from_terminal(&reg.terminals[&id]);
        assert!(!observed.exit_proven, "holder loss is not an exit");
        let blocker = acceptance_verdict(&observed, &outcomes).expect_err("the exit half does not stand");
        assert!(blocker.contains("exit_not_proven"), "{blocker}");
        // Child 2's record_evidence reads the acceptance half alone; the
        // verify edge refuses on the exit half. Recorded evidence without a
        // proven exit never reaches Verified.
        let mut record = sample_record(State::Settled);
        record_acceptance(&mut record, "abc123", &outcomes, 3000);
        assert!(record.evidence.recorded, "the acceptance half records");
        let blocker = verdict::verification_blocker(&observed, &outcomes).expect("the pair still refuses");
        assert!(blocker.contains("exit_not_proven"), "{blocker}");
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn the_recorded_evidence_needs_both_facts() {
        // Together, the verified pair: a proven exit and a passing acceptance
        // record evidence; the verify edge reads recorded and the commit.
        let (mut reg, id) = {
            let mut reg = Registry::default();
            let id = reg
                .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
                .expect("terminal");
            (reg, id)
        };
        reg.finish(id, Some(0), None, "exited", 2000);
        let observed = TerminalObservation::from_terminal(&reg.terminals[&id]);
        let outcomes = vec![AcceptanceOutcome { command: "true".into(), exit_code: 0 }];
        assert_eq!(acceptance_verdict(&observed, &outcomes), Ok(()), "both facts hold");
        let mut record = sample_record(State::Settled);
        record_acceptance(&mut record, "abc123", &outcomes, 3000);
        assert!(record.evidence.recorded);
        assert_eq!(record.evidence.commit.as_deref(), Some("abc123"));
    }
}
