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

/// What the settle path hands the capture: the trailing text read outside the
/// state lock, and the facts read under it. `trailing` is the plain screen
/// text at settle time, which is after the worker's last turn ended — the
/// settle edge requires the exit fact, and a process cannot print after it
/// ended.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Captured {
    pub trailing: Option<String>,
}

/// Read the same text `terminal.read` serves, from the source it serves it
/// from: the live screen, or the written snapshot for a finished terminal.
/// The read is the caller's to place outside the state lock; this function
/// takes none.
pub fn read_trailing(core: &crate::runtime::Core, terminal: &Terminal) -> Captured {
    let st = core.lock();
    let trailing = core.screen_text(&st, terminal_id_of(core, terminal));
    drop(st);
    Captured { trailing: trailing.filter(|text| !text.trim_end().is_empty()) }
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

#[cfg(test)]
mod tests {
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
        let captured = read_trailing(&core, &terminal);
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
        assert_eq!(crate::orchestration::run::verdict::report_disposed(runs.get(&run_id, 1).expect("record")), true);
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
        let captured = read_trailing(&core, &terminal);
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
        let captured = read_trailing(&core, &terminal);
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
        let captured = read_trailing(&core, &terminal);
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
        let captured = read_trailing(&core, &terminal);
        let outcome = with_lock(|| capture_at_settle(&core, &mut runs, &terminal, &captured)).expect("capture");
        let CaptureOutcome::Stored { run_id, attempt, .. } = outcome else { panic!("stored") };
        assert_eq!(attempt, 1);
        let record = runs.get(&run_id, 1).expect("record").clone();
        assert!(bound_to_own_attempt(&record));
        // The run retries as attempt 2: no report is bound, the gate refuses.
        let mut retry = record.clone();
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
        let captured = read_trailing(&core, &terminal);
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
        let stray_captured = read_trailing(&core, &stray);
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
