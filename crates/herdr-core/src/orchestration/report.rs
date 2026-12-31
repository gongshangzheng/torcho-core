//! Report capture at settle: the worker's trailing output, read once, bounded,
//! and stored beside the run record. The worker reports by finishing; no
//! reporting command exists. The verdict half — what the disposition means,
//! what verifies a run — is child 2's `run/verdict.rs`, which this module
//! calls and does not change.

use crate::orchestration::core_store::CoreStore;
use crate::orchestration::run::verdict;
use crate::orchestration::run::{Report, ReportStatus, Run};
use crate::rpc::RpcError;
use crate::terminals::Terminal;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The body is capped and kept from the end: a summary at the very start of a
/// huge final segment loses its beginning, but the cap is recorded and the
/// terminal's own scrollback still holds the rest for a person.
pub const REPORT_BODY_MAX_BYTES: usize = 256 * 1024;
pub const RESULT_RETENTION_MS: u64 = 24 * 60 * 60 * 1000;
/// A result larger than one default run-log window is published for native
/// Read beside the parent agent.
pub const RESULT_PUBLISH_MIN_BYTES: usize = 64 * 1024;
pub const PARENT_RESULT_QUOTA_BYTES: u64 = 64 * 1024 * 1024;

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResultFileState {
    Collecting,
    Complete,
    Incomplete,
    Published,
    Withdrawn,
    Expired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResultFileEvent {
    RunSettled,
    RestartOrLoss,
    GapRecovered,
    LongResultPublished,
    AuthorityRevoked,
    RetentionElapsed,
}

#[derive(serde::Serialize, serde::Deserialize, schemars::JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct ResultFileRecord {
    pub run_id: String,
    pub attempt: u32,
    pub state: ResultFileState,
    pub path: String,
    pub incomplete: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_link: Option<String>,
    pub delivered_before_withdraw: bool,
    pub created_ms: u64,
    pub updated_ms: u64,
    pub expires_ms: u64,
}

/// Closed transition table matching `fsms/result-file.mmd`.
pub fn transition_result_file(
    record: &ResultFileRecord,
    event: ResultFileEvent,
    parent_authorized: bool,
    now_ms: u64,
) -> Result<ResultFileRecord, RpcError> {
    let mut next = record.clone();
    match (record.state, event) {
        (ResultFileState::Collecting, ResultFileEvent::RunSettled) => {
            next.state = ResultFileState::Complete;
            next.incomplete = false;
        }
        (ResultFileState::Collecting, ResultFileEvent::RestartOrLoss) => {
            next.state = ResultFileState::Incomplete;
            next.incomplete = true;
        }
        (ResultFileState::Incomplete, ResultFileEvent::GapRecovered) => {
            next.state = ResultFileState::Complete;
            next.incomplete = false;
        }
        (ResultFileState::Complete | ResultFileState::Incomplete, ResultFileEvent::LongResultPublished) => {
            if !parent_authorized {
                return Err(RpcError::new(
                    "role_denied",
                    "publishing a long result requires an authorized parent",
                    "verify parent authorization before publishing",
                ));
            }
            next.state = ResultFileState::Published;
        }
        (ResultFileState::Complete | ResultFileState::Published, ResultFileEvent::AuthorityRevoked) => {
            next.state = ResultFileState::Withdrawn;
            next.parent_link = None;
        }
        (
            ResultFileState::Complete
            | ResultFileState::Incomplete
            | ResultFileState::Published
            | ResultFileState::Withdrawn,
            ResultFileEvent::RetentionElapsed,
        ) => {
            if now_ms < record.expires_ms {
                return Err(RpcError::new(
                    "invalid_transition",
                    format!("result file for {} attempt {} has not expired yet", record.run_id, record.attempt),
                    "wait until expires_ms before expiring the result file",
                ));
            }
            next.state = ResultFileState::Expired;
            next.parent_link = None;
        }
        (state, event) => {
            return Err(RpcError::new(
                "invalid_transition",
                format!("result file event {event:?} is not allowed from state {state:?}"),
                "follow the result-file lifecycle",
            ));
        }
    }
    next.updated_ms = now_ms;
    Ok(next)
}

/// Removes the parent-visible link first, then marks the record `Withdrawn`
/// while preserving `delivered_before_withdraw`.
pub fn withdraw_parent_link(record: &mut ResultFileRecord, now_ms: u64) -> Result<(), RpcError> {
    let next = transition_result_file(record, ResultFileEvent::AuthorityRevoked, false, now_ms)?;
    if let Some(link) = record.parent_link.as_deref()
        && let Err(error) = std::fs::remove_file(link)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        return Err(RpcError::internal(format!("cannot remove parent result link {link}: {error}")));
    }
    *record = next;
    Ok(())
}

/// Removes any parent-visible link and the private result file once the
/// 24-hour retention deadline has elapsed, retaining the metadata reference.
pub fn expire_result_file(state_dir: &Path, record: &mut ResultFileRecord, now_ms: u64) -> Result<(), RpcError> {
    let next = transition_result_file(record, ResultFileEvent::RetentionElapsed, false, now_ms)?;
    if let Some(link) = record.parent_link.as_deref()
        && let Err(error) = std::fs::remove_file(link)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        return Err(RpcError::internal(format!("cannot remove parent result link {link}: {error}")));
    }
    let private_path = state_dir.join(crate::orchestration::DIR).join(&record.path);
    if let Err(error) = std::fs::remove_file(&private_path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        return Err(RpcError::internal(format!("cannot remove expired result {}: {error}", private_path.display())));
    }
    *record = next;
    Ok(())
}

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

/// What Core observed when it read the trailing screen at settle. Reliable
/// emptiness (`Empty`) is distinct from an unreadable or unowned screen
/// (`Unavailable`), which must never be confirmed as absence.
#[derive(Clone, Debug, PartialEq)]
pub enum Captured {
    Body(String),
    Empty { basis: String },
    Unavailable { reason: String },
}

impl Default for Captured {
    fn default() -> Self {
        Captured::Unavailable { reason: "no screen capture was performed".to_string() }
    }
}

/// Read the same text `terminal.read` serves, from the source it serves it
/// from: the live screen, or the written snapshot for a finished terminal.
/// The one read path: against the state the caller already holds, so the
/// production settle path and tests read trailing text the same way. Only a
/// successful read of whitespace-only text yields `Empty`.
pub fn trailing_in_state(core: &crate::runtime::Core, st: &crate::runtime::State, terminal: &Terminal) -> Captured {
    let Some(id) = terminal_id_of(terminal) else {
        return Captured::Unavailable {
            reason: format!("terminal address {:?} carries no local id", terminal.address),
        };
    };
    match core.screen_text_checked(st, id) {
        Ok(text) if text.trim_end().is_empty() => {
            let source =
                if st.screens.contains_key(&id) { "live terminal screen" } else { "saved terminal screen snapshot" };
            Captured::Empty {
                basis: format!(
                    "Core read the {source} for {} at settle and confirmed it contained only whitespace",
                    terminal.address
                ),
            }
        }
        Ok(text) => Captured::Body(text),
        Err(reason) => Captured::Unavailable { reason },
    }
}

/// The production settle capture: read the trailing text from the held
/// state, then store and record it through `capture_at_settle`.
#[cfg(test)]
pub fn capture_settled(
    core: &crate::runtime::Core,
    st: &mut crate::runtime::State,
    terminal: &Terminal,
) -> Result<CaptureOutcome, RpcError> {
    let captured = trailing_in_state(core, st, terminal);
    capture_at_settle(core, &mut st.orchestration.core, terminal, &captured)
}

fn terminal_id_of(terminal: &Terminal) -> Option<u32> {
    crate::terminals::parse_id(&terminal.address).or_else(|| {
        // A machine-prefixed address (machine/t7): the id after the slash.
        terminal.address.rsplit('/').next().and_then(crate::terminals::parse_id)
    })
}

fn local_terminal_id(address: &str) -> Option<u32> {
    crate::terminals::parse_id(address).filter(|id| crate::terminals::address(*id) == address)
}

fn publish_long_result(
    state_dir: &Path,
    parent_dir: &Path,
    run_id: &str,
    attempt: u32,
    now_ms: u64,
) -> Result<Option<PathBuf>, RpcError> {
    let Some(mut record) = result_log::load_result_file_record(state_dir, run_id, attempt)? else {
        return Ok(None);
    };
    if !matches!(record.state, ResultFileState::Complete | ResultFileState::Incomplete) {
        return Ok(None);
    }
    result_log::publish_result_file(state_dir, parent_dir, &mut record, true, Some(PARENT_RESULT_QUOTA_BYTES), now_ms)
        .map(Some)
}

/// Write a capped report body to `reports/<run_id>-<attempt>.txt` via atomic
/// file write. Safe to call on a blocking thread outside `Core.state`.
pub fn write_report_body_blocking(
    state: &Path,
    run_id: &str,
    attempt: u32,
    body: &str,
) -> Result<Option<(String, bool)>, RpcError> {
    let (kept, truncated) = cap_body(body);
    if kept.trim_end().is_empty() {
        return Ok(None);
    }
    let dir = bodies_dir(state);
    std::fs::create_dir_all(&dir).map_err(|e| RpcError::internal(format!("cannot create {}: {e}", dir.display())))?;
    let name = body_file_name(run_id, attempt);
    let path = dir.join(format!("{run_id}-{attempt}.txt"));
    crate::paths::write_atomic(&path, kept.as_bytes())
        .map_err(|e| RpcError::internal(format!("cannot store the report body {}: {e}", path.display())))?;
    Ok(Some((name, truncated)))
}

/// Record `ReportStatus::Preserved` in memory for a run whose report body was
/// already persisted to disk.
pub fn record_preserved_report(
    runs: &mut CoreStore,
    run_id: &str,
    attempt: u32,
    name: String,
    truncated: bool,
) -> Result<CaptureOutcome, RpcError> {
    let Some(mut next) = runs.get(run_id, attempt).cloned() else {
        return Ok(CaptureOutcome::NoRun);
    };
    if next.report.status == ReportStatus::Preserved || next.report.status == ReportStatus::AbsentConfirmed {
        return Ok(CaptureOutcome::Already(attempt));
    }
    verdict::record_report(
        &mut next,
        attempt,
        ReportStatus::Preserved,
        Some(name.clone()),
        truncated.then(|| format!("truncated at {REPORT_BODY_MAX_BYTES} bytes, kept from the end")),
        None,
    )?;
    runs.put(next)?;
    Ok(CaptureOutcome::Stored { run_id: run_id.to_string(), attempt, location: name })
}

/// Capture at settle, idempotent across a second sighting of the same finish.
/// A non-empty trailing output is stored beside the record and recorded as
/// `preserved`; a reliably empty read records `absent-confirmed` with Core's
/// reason and basis; an unavailable or ambiguous read leaves the report
/// unknown and diagnosable. Runs already disposed are left untouched.
pub fn capture_at_settle(
    core: &crate::runtime::Core,
    runs: &mut CoreStore,
    terminal: &Terminal,
    captured: &Captured,
) -> Result<CaptureOutcome, RpcError> {
    let mut bound = runs.runs().values().filter(|record| {
        record.terminal.as_deref() == Some(terminal.address.as_str()) && !runs.run_state(record).is_terminal()
    });
    let Some(first) = bound.next() else {
        return Ok(CaptureOutcome::NoRun);
    };
    if bound.next().is_some() {
        return Ok(CaptureOutcome::Ambiguous);
    }
    let (run_id, attempt) = (first.run_id.clone(), first.attempt);
    if runs.get(&run_id, attempt).is_some_and(|record| {
        record.report.status == ReportStatus::Preserved || record.report.status == ReportStatus::AbsentConfirmed
    }) {
        return Ok(CaptureOutcome::Already(attempt));
    }
    match captured {
        Captured::Body(body) => {
            let Some((name, truncated)) = write_report_body_blocking(&core.paths.state, &run_id, attempt, body)? else {
                return Ok(CaptureOutcome::Unavailable {
                    attempt,
                    reason: format!("captured trailing text for {run_id} attempt {attempt} contained only whitespace"),
                });
            };
            record_preserved_report(runs, &run_id, attempt, name, truncated)
        }
        Captured::Empty { basis } => record_absent_in_store(runs, &run_id, attempt, basis),
        Captured::Unavailable { reason } => Ok(CaptureOutcome::Unavailable { attempt, reason: reason.clone() }),
    }
}

fn record_absent_in_store(
    runs: &mut CoreStore,
    run_id: &str,
    attempt: u32,
    basis: &str,
) -> Result<CaptureOutcome, RpcError> {
    let Some(mut next) = runs.get(run_id, attempt).cloned() else {
        return Ok(CaptureOutcome::NoRun);
    };
    if next.report.status == ReportStatus::Preserved || next.report.status == ReportStatus::AbsentConfirmed {
        return Ok(CaptureOutcome::Already(attempt));
    }
    record_absent_from_capture(&mut next, &Captured::Empty { basis: basis.to_string() }, basis)?;
    runs.put(next)?;
    Ok(CaptureOutcome::AbsentConfirmed { run_id: run_id.to_string(), attempt })
}

/// Record the absent disposition for a settled run whose trailing output
/// Core reliably read as empty. The fixed reason and Core's read basis pass
/// through `verdict::record_report`, so a captured body, an unavailable read,
/// or an already disposed report is refused.
pub fn record_absent_from_capture(record: &mut Run, captured: &Captured, basis: &str) -> Result<(), RpcError> {
    match captured {
        Captured::Body(_) => {
            return Err(RpcError::invalid_params(
                "an absent-confirmed disposition contradicts a captured body; record it as preserved",
            ));
        }
        Captured::Unavailable { reason } => {
            return Err(RpcError::invalid_params(format!("an unavailable capture cannot confirm absence: {reason}")));
        }
        Captured::Empty { .. } => {}
    }
    if basis.trim().is_empty() {
        return Err(RpcError::invalid_params(
            "an absent-confirmed disposition needs a non-empty confirmation basis from Core",
        ));
    }
    if verdict::report_disposed(record) {
        return Err(RpcError::invalid_params("the report disposition is already recorded for this attempt"));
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

/// Persist Core's settle observation outside `Core.state` for the body write,
/// then briefly lock state to record and flush. Unavailable reads only log a
/// diagnostic and leave the report unknown; repeated settles never rewrite a
/// recorded disposition.
pub async fn persist_captured(
    core: &Arc<crate::runtime::Core>,
    run_id: &str,
    attempt: u32,
    captured: &Captured,
) -> CaptureOutcome {
    let parent_result_dir = {
        let st = core.lock();
        let Some(record) = st.orchestration.core.get(run_id, attempt) else {
            return CaptureOutcome::NoRun;
        };
        if record.report.status == ReportStatus::Preserved || record.report.status == ReportStatus::AbsentConfirmed {
            return CaptureOutcome::Already(attempt);
        }
        record
            .parent_terminal
            .as_deref()
            .and_then(local_terminal_id)
            .filter(|id| st.reg.terminals.contains_key(id))
            .map(|id| crate::put::dir(&core.paths.state, id))
    };
    match captured {
        Captured::Body(body) => {
            let state_dir = core.paths.state.clone();
            let run_id_fs = run_id.to_string();
            let body_fs = body.clone();
            let publish_parent_dir =
                (body.len() >= RESULT_PUBLISH_MIN_BYTES).then(|| parent_result_dir.clone()).flatten();
            let written = tokio::task::spawn_blocking(move || {
                let written = write_report_body_blocking(&state_dir, &run_id_fs, attempt, &body_fs)?;
                if let Some((ref name, truncated)) = written {
                    let record = result_log::result_record_for(
                        &run_id_fs,
                        attempt,
                        name.clone(),
                        truncated,
                        crate::runtime::now_ms(),
                    );
                    save_result_file_record(&state_dir, &record)?;
                    if let Some(parent_dir) = publish_parent_dir.as_deref()
                        && let Err(error) =
                            publish_long_result(&state_dir, parent_dir, &run_id_fs, attempt, crate::runtime::now_ms())
                    {
                        eprintln!(
                            "core: cannot publish long result for {run_id_fs} attempt {attempt}: {}",
                            error.message
                        );
                    }
                }
                Ok::<_, RpcError>(written)
            })
            .await;
            let (name, truncated) = match written {
                Ok(Ok(Some(written))) => written,
                Ok(Ok(None)) => {
                    let reason = "captured body write produced no non-empty body".to_string();
                    eprintln!("core: {reason} for {run_id} attempt {attempt}");
                    return CaptureOutcome::Unavailable { attempt, reason };
                }
                Ok(Err(error)) => {
                    eprintln!("core: cannot store report body for {run_id} attempt {attempt}: {}", error.message);
                    return CaptureOutcome::Unavailable { attempt, reason: error.message };
                }
                Err(error) => {
                    let reason = format!("report persistence task failed: {error}");
                    eprintln!("core: {reason} for {run_id} attempt {attempt}");
                    return CaptureOutcome::Unavailable { attempt, reason };
                }
            };
            let (outcome, stored) = {
                let mut st = core.lock();
                match record_preserved_report(&mut st.orchestration.core, run_id, attempt, name, truncated) {
                    Ok(outcome @ CaptureOutcome::Stored { .. }) => {
                        crate::orchestration::docs::publish(core, &mut st);
                        core.save(&st);
                        (outcome, true)
                    }
                    Ok(outcome) => (outcome, false),
                    Err(error) => {
                        eprintln!(
                            "core: cannot record preserved report for {run_id} attempt {attempt}: {}",
                            error.message
                        );
                        (CaptureOutcome::Unavailable { attempt, reason: error.message }, false)
                    }
                }
            };
            if stored {
                let _ = core.flush_saved().await;
            }
            outcome
        }
        Captured::Empty { basis } => {
            let result = {
                let mut st = core.lock();
                match record_absent_in_store(&mut st.orchestration.core, run_id, attempt, basis) {
                    Ok(outcome @ CaptureOutcome::AbsentConfirmed { .. }) => {
                        crate::orchestration::docs::publish(core, &mut st);
                        core.save(&st);
                        Ok(outcome)
                    }
                    Ok(outcome) => Ok(outcome),
                    Err(error) => Err(error),
                }
            };
            match result {
                Ok(outcome) => {
                    if matches!(outcome, CaptureOutcome::AbsentConfirmed { .. }) {
                        let _ = core.flush_saved().await;
                    }
                    outcome
                }
                Err(error) => {
                    eprintln!(
                        "core: cannot record absent-confirmed report for {run_id} attempt {attempt}: {}",
                        error.message
                    );
                    CaptureOutcome::Unavailable { attempt, reason: error.message }
                }
            }
        }
        Captured::Unavailable { reason } => {
            eprintln!(
                "core: report capture for {run_id} attempt {attempt} unavailable; disposition stays unknown: {reason}"
            );
            CaptureOutcome::Unavailable { attempt, reason: reason.clone() }
        }
    }
}

pub fn bodies_dir(state: &Path) -> PathBuf {
    state.join(crate::orchestration::DIR).join("reports")
}

/// What a capture did, for diagnostics and tests.
#[derive(Clone, Debug, PartialEq)]
pub enum CaptureOutcome {
    /// No run is bound to this terminal: nothing to capture for.
    NoRun,
    /// The disposition already stands; a second sighting changes nothing.
    Already(u32),
    /// More than one non-terminal run is bound to the terminal: nothing is written.
    Ambiguous,
    /// Core confirmed empty trailing output and recorded absent-confirmed.
    AbsentConfirmed {
        run_id: String,
        attempt: u32,
    },
    /// The screen could not be read or attributed; the disposition stays unknown.
    Unavailable {
        attempt: u32,
        reason: String,
    },
    Stored {
        run_id: String,
        attempt: u32,
        location: String,
    },
}

/// The state a settled record is in, read by the tests.
pub fn disposition_of(runs: &CoreStore, run_id: &str, attempt: u32) -> Option<(ReportStatus, Report)> {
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
// through the tspec CLI's leaf document with a serde-default field — the
// daemon never parses Org text. Until the CLI fork reports the `accept` key
// the leaf model does not yet carry, the declared set is empty, and child
// 2's shipped `acceptance_passed` refuses an empty set: no acceptance, no
// verified run. That is the fail-closed reading.

use crate::orchestration::run::verdict::AcceptanceOutcome;

/// Seconds one acceptance command may run. The leaf may ask for less through
/// its declaration; `exec` caps at its own MAX_TIMEOUT.
pub const ACCEPTANCE_TIMEOUT_SECONDS: f64 = 60.0;
pub const VERIFIER_PRINCIPAL: &str = "system:verifier";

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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptanceRun {
    pub outcomes: Vec<crate::orchestration::run::AcceptanceOutcomeRecord>,
    pub failure_code: Option<String>,
}

pub async fn run_acceptance_records(
    core: &std::sync::Arc<crate::runtime::Core>,
    commands: &[String],
    workspace_path: &str,
    timeout: Option<f64>,
) -> Result<AcceptanceRun, RpcError> {
    use crate::orchestration::run::{AcceptanceOutcomeRecord, acceptance_command_digest};

    let mut outcomes = Vec::new();
    let mut failure_code: Option<String> = None;
    for (index, command) in commands.iter().enumerate() {
        let params = crate::api::ExecParams {
            line: Some(command.clone()),
            argv: Vec::new(),
            on: None,
            cwd: Some(workspace_path.to_string()),
            env: Vec::new(),
            timeout: Some(timeout.unwrap_or(ACCEPTANCE_TIMEOUT_SECONDS)),
            input: None,
            stdin: false,
        };
        let record = match crate::exec::run(core, params, false).await {
            Ok(result) if result.timed_out => {
                failure_code.get_or_insert_with(|| "command_timed_out".into());
                AcceptanceOutcomeRecord {
                    command_index: index as u32,
                    command_digest: acceptance_command_digest(command),
                    exit_code: None,
                    timed_out: true,
                    signal: None,
                    could_not_run: false,
                }
            }
            Ok(result) => match (result.code, result.signal) {
                (Some(code), _) => {
                    if code != 0 {
                        failure_code.get_or_insert_with(|| "command_failed".into());
                    }
                    AcceptanceOutcomeRecord {
                        command_index: index as u32,
                        command_digest: acceptance_command_digest(command),
                        exit_code: Some(code),
                        timed_out: false,
                        signal: None,
                        could_not_run: false,
                    }
                }
                (None, Some(signal)) => {
                    failure_code.get_or_insert_with(|| "command_signaled".into());
                    AcceptanceOutcomeRecord {
                        command_index: index as u32,
                        command_digest: acceptance_command_digest(command),
                        exit_code: None,
                        timed_out: false,
                        signal: Some(signal),
                        could_not_run: false,
                    }
                }
                (None, None) => {
                    failure_code.get_or_insert_with(|| "command_could_not_run".into());
                    AcceptanceOutcomeRecord {
                        command_index: index as u32,
                        command_digest: acceptance_command_digest(command),
                        exit_code: None,
                        timed_out: false,
                        signal: None,
                        could_not_run: true,
                    }
                }
            },
            Err(_) => {
                failure_code.get_or_insert_with(|| "command_could_not_run".into());
                AcceptanceOutcomeRecord {
                    command_index: index as u32,
                    command_digest: acceptance_command_digest(command),
                    exit_code: None,
                    timed_out: false,
                    signal: None,
                    could_not_run: true,
                }
            }
        };
        let failed = record.exit_code != Some(0) || record.timed_out || record.signal.is_some() || record.could_not_run;
        outcomes.push(record);
        if failed {
            break;
        }
    }
    Ok(AcceptanceRun { outcomes, failure_code })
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
    observed: &crate::runtime::TerminalObservation,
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

#[derive(Default)]
pub(crate) struct VerificationTracker {
    inflight: HashSet<(String, u32)>,
    suppressed: HashMap<(String, u32), (usize, u64)>,
}

#[derive(Clone, Debug)]
struct VerificationCandidate {
    run_id: String,
    attempt: u32,
    revision: (usize, u64),
    acceptance: Vec<DeclaredCommand>,
    workspace_path: Option<String>,
    chain: bool,
    last_exit: crate::orchestration::run::LastExit,
}

enum VerifyRun {
    Stopped,
    ExitFailed(String),
    Dirty { when: &'static str, paths: Vec<String> },
    Completed { before: String, after: String, dirty_after: Vec<String>, outcomes: Vec<AcceptanceOutcome> },
    Chain { expected: String, after: String, dirty: Vec<String> },
    Error(String),
}

struct VerificationVerdict {
    success: bool,
    detail: String,
    commit: String,
    outcomes: Vec<AcceptanceOutcome>,
}

pub(crate) fn is_stopping_outcome(outcome: &AcceptanceOutcome) -> bool {
    outcome.command.contains("(could not run: unavailable: the core stopped during the exec)")
        || outcome.command.contains("(could not run: unavailable: the core is stopping)")
}

pub(crate) fn is_capacity_outcome(outcome: &AcceptanceOutcome) -> bool {
    outcome.command.contains("(could not run: unavailable: ") && outcome.command.contains("execs are running already")
}

fn nonzero_exit_detail(last_exit: &crate::orchestration::run::LastExit) -> Option<String> {
    if let Some(code) = last_exit.code.filter(|code| *code != 0) {
        return Some(format!("exit_nonzero: recorded exit code {code} cannot verify even when acceptance passed"));
    }
    last_exit
        .signal
        .map(|signal| format!("exit_nonzero: recorded signal {signal} cannot verify even when acceptance passed"))
}

fn decide_verification(run: VerifyRun) -> Option<VerificationVerdict> {
    match run {
        VerifyRun::Stopped => None,
        VerifyRun::ExitFailed(detail) => {
            Some(VerificationVerdict { success: false, detail, commit: String::new(), outcomes: Vec::new() })
        }
        VerifyRun::Dirty { when, paths } => Some(VerificationVerdict {
            success: false,
            detail: format!("evidence_dirty_worktree: workspace has uncommitted changes {when}: {}", paths.join(", ")),
            commit: String::new(),
            outcomes: Vec::new(),
        }),
        VerifyRun::Completed { outcomes, .. } if outcomes.iter().any(is_stopping_outcome) => None,
        VerifyRun::Completed { before, after, outcomes, .. } if before != after => Some(VerificationVerdict {
            success: false,
            detail: format!("evidence_commit_matches_head: workspace HEAD changed from {before} to {after}"),
            commit: before,
            outcomes,
        }),
        VerifyRun::Completed { dirty_after, outcomes, .. } if !dirty_after.is_empty() => Some(VerificationVerdict {
            success: false,
            detail: format!(
                "evidence_dirty_worktree: workspace has uncommitted changes after acceptance: {}",
                dirty_after.join(", ")
            ),
            commit: String::new(),
            outcomes,
        }),
        VerifyRun::Completed { before, outcomes, .. } if acceptance_passed(&outcomes) => {
            Some(VerificationVerdict { success: true, detail: String::new(), commit: before, outcomes })
        }
        VerifyRun::Completed { outcomes, .. } => {
            let detail = outcomes
                .iter()
                .find(|outcome| outcome.exit_code != 0)
                .map(|outcome| {
                    if is_capacity_outcome(outcome) {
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
            Some(VerificationVerdict { success: false, detail, commit: String::new(), outcomes })
        }
        VerifyRun::Chain { dirty, .. } if !dirty.is_empty() => Some(VerificationVerdict {
            success: false,
            detail: format!(
                "evidence_dirty_worktree: chain workspace has uncommitted changes after exit: {}",
                dirty.join(", ")
            ),
            commit: String::new(),
            outcomes: Vec::new(),
        }),
        VerifyRun::Chain { expected, after, .. } if expected != after => Some(VerificationVerdict {
            success: false,
            detail: format!(
                "evidence_commit_matches_head: chain workspace HEAD changed from {expected} to {after} after all steps were verified"
            ),
            commit: expected,
            outcomes: Vec::new(),
        }),
        VerifyRun::Chain { expected, .. } => {
            Some(VerificationVerdict { success: true, detail: String::new(), commit: expected, outcomes: Vec::new() })
        }
        VerifyRun::Error(detail) => Some(VerificationVerdict {
            success: false,
            detail: format!("evidence_not_recorded: {detail}"),
            commit: String::new(),
            outcomes: Vec::new(),
        }),
    }
}

fn candidates(core: &Arc<crate::runtime::Core>) -> Vec<VerificationCandidate> {
    let mut tracker = core.lock_verification();
    let st = core.lock();
    if st.stopping {
        return Vec::new();
    }
    tracker.suppressed.retain(|(run_id, attempt), revision| {
        st.orchestration.core.get(run_id, *attempt).is_some_and(|record| {
            st.orchestration.core.run_state(record) == crate::orchestration::core_sm::NodeState::Verifying
                && record.evidence.recorded_ms.is_none()
                && (record.history.len(), record.updated_ms) == *revision
        })
    });
    st.orchestration
        .core
        .runs()
        .values()
        .filter(|record| {
            st.orchestration.core.is_current_attempt(record)
                && st.orchestration.core.run_state(record) == crate::orchestration::core_sm::NodeState::Verifying
                && record.evidence.recorded_ms.is_none()
                && !st.orchestration.core.is_verifier_assignment_run(&record.run_id, &record.node_uuid)
                && !st
                    .orchestration
                    .core
                    .run_node(record)
                    .is_some_and(|node| node.node_kind == crate::orchestration::core_sm::NodeKind::Verify)
        })
        .filter_map(|record| {
            let key = (record.run_id.clone(), record.attempt);
            let revision = (record.history.len(), record.updated_ms);
            if tracker.suppressed.get(&key) == Some(&revision) || !tracker.inflight.insert(key.clone()) {
                return None;
            }
            Some(VerificationCandidate {
                run_id: key.0,
                attempt: key.1,
                revision,
                acceptance: record.acceptance.iter().cloned().map(|command| DeclaredCommand { command }).collect(),
                workspace_path: record
                    .workspace_id
                    .as_deref()
                    .and_then(|id| {
                        st.orchestration.workspaces.workspaces.get(id).map(|workspace| workspace.path.clone())
                    })
                    .or_else(|| {
                        st.orchestration
                            .core
                            .deterministic_result(&record.node_uuid)
                            .and_then(|result| result.cwd.clone())
                    }),
                chain: record.chain.is_some(),
                last_exit: record.last_exit.clone(),
            })
        })
        .collect()
}

fn release_candidate(core: &Arc<crate::runtime::Core>, candidate: &VerificationCandidate, suppress: bool) {
    {
        let mut tracker = core.lock_verification();
        let key = (candidate.run_id.clone(), candidate.attempt);
        if suppress {
            tracker.suppressed.insert(key.clone(), candidate.revision);
        }
        tracker.inflight.remove(&key);
    }
    core.changed.notify_waiters();
}

pub(crate) async fn head_async(path: &str) -> Result<String, RpcError> {
    crate::orchestration::git::verify_commit(Path::new(path), "HEAD").await
}

#[cfg(test)]
pub(crate) async fn tracked_dirty_async(path: &str) -> Result<Vec<String>, RpcError> {
    let text = crate::orchestration::git::tracked_status_porcelain(Path::new(path)).await?;
    Ok(text.lines().map(str::trim).filter(|line| !line.is_empty()).map(str::to_string).collect())
}

pub(crate) async fn worktree_dirty_async(path: &str) -> Result<Vec<String>, RpcError> {
    crate::orchestration::verify_state::worktree_dirty_async(path).await
}

fn code_writers_for_run(st: &crate::runtime::State, run_id: &str) -> std::collections::BTreeSet<String> {
    let core = st.orchestration.core.state();
    let node_uuid = st
        .orchestration
        .core
        .runs()
        .values()
        .filter(|run| run.run_id == run_id)
        .max_by_key(|run| run.attempt)
        .map(|run| run.node_uuid.clone());
    node_uuid.and_then(|uuid| core.nodes.get(&uuid)).map(|node| node.code_writers.clone()).unwrap_or_default()
}

async fn verify_one(core: Arc<crate::runtime::Core>, candidate: VerificationCandidate) {
    let run = if let Some(detail) = nonzero_exit_detail(&candidate.last_exit) {
        VerifyRun::ExitFailed(detail)
    } else if candidate.chain {
        async {
            if core.lock().stopping {
                return VerifyRun::Stopped;
            }
            let expected = {
                let st = core.lock();
                let Some(record) = st.orchestration.core.get(&candidate.run_id, candidate.attempt) else {
                    return VerifyRun::Error("the chain record is missing".to_string());
                };
                record.evidence.commit.clone().or_else(|| {
                    record
                        .chain
                        .as_ref()
                        .and_then(|chain| chain.steps.iter().rev().find(|step| step.evidence.recorded))
                        .and_then(|step| step.evidence.commit.clone())
                })
            };
            let Some(expected) = expected else {
                return VerifyRun::Error("chain evidence names no commit".to_string());
            };
            let Some(workspace_path) = candidate.workspace_path.as_deref() else {
                return VerifyRun::Error("workspace path is missing".to_string());
            };
            let after = match head_async(workspace_path).await {
                Ok(after) => after,
                Err(error) => return VerifyRun::Error(error.message),
            };
            let dirty = match worktree_dirty_async(workspace_path).await {
                Ok(paths) => paths,
                Err(error) => return VerifyRun::Error(error.message),
            };
            VerifyRun::Chain { expected, after, dirty }
        }
        .await
    } else {
        async {
            if core.lock().stopping {
                return VerifyRun::Stopped;
            }
            let Some(workspace_path) = candidate.workspace_path.as_deref() else {
                return VerifyRun::Error("workspace path is missing".to_string());
            };
            let before = match head_async(workspace_path).await {
                Ok(before) => before,
                Err(error) => return VerifyRun::Error(error.message),
            };
            let dirty_before = match worktree_dirty_async(workspace_path).await {
                Ok(paths) => paths,
                Err(error) => return VerifyRun::Error(error.message),
            };
            if !dirty_before.is_empty() {
                return VerifyRun::Dirty { when: "before acceptance", paths: dirty_before };
            }
            let outcomes = match run_all(&core, &candidate.acceptance, workspace_path, None).await {
                Ok(outcomes) => outcomes,
                Err(error) => return VerifyRun::Error(error.message),
            };
            if core.lock().stopping || outcomes.iter().any(is_stopping_outcome) {
                return VerifyRun::Stopped;
            }
            let after = match head_async(workspace_path).await {
                Ok(after) => after,
                Err(error) => return VerifyRun::Error(error.message),
            };
            let dirty_after = match worktree_dirty_async(workspace_path).await {
                Ok(paths) => paths,
                Err(error) => return VerifyRun::Error(error.message),
            };
            VerifyRun::Completed { before, after, dirty_after, outcomes }
        }
        .await
    };
    let dirty = match &run {
        VerifyRun::Dirty { paths, .. } => paths.clone(),
        VerifyRun::Completed { dirty_after, .. } => dirty_after.clone(),
        VerifyRun::Chain { dirty, .. } => dirty.clone(),
        VerifyRun::Stopped | VerifyRun::ExitFailed(_) | VerifyRun::Error(_) => Vec::new(),
    };

    let mut stored = false;
    {
        let mut st = core.lock();
        if st.stopping {
            drop(st);
            release_candidate(&core, &candidate, false);
            return;
        }
        if st.orchestration.core_error().is_some() {
            drop(st);
            release_candidate(&core, &candidate, true);
            return;
        }
        let Some(verdict) = decide_verification(run) else {
            drop(st);
            release_candidate(&core, &candidate, false);
            return;
        };
        let Some(current) = st.orchestration.core.get(&candidate.run_id, candidate.attempt).cloned() else {
            drop(st);
            release_candidate(&core, &candidate, false);
            return;
        };
        let node = st.orchestration.core.run_node(&current).cloned();
        let Some(node) = node else {
            drop(st);
            release_candidate(&core, &candidate, false);
            return;
        };
        if st.orchestration.core.run_state(&current) != crate::orchestration::core_sm::NodeState::Verifying
            || (current.history.len(), current.updated_ms) != candidate.revision
            || current.evidence.recorded_ms.is_some()
            || node.attempt != current.attempt
        {
            drop(st);
            release_candidate(&core, &candidate, false);
            return;
        }
        let now = crate::runtime::now_ms();
        let agent_uuid = current.agent_uuid.clone();
        let node_uuid = current.node_uuid.clone();
        let mut next = current;
        if verdict.success {
            if next.chain.is_some() {
                next.evidence.recorded = true;
                next.evidence.commit = Some(verdict.commit.clone());
                next.evidence.recorded_ms = Some(now);
            } else {
                verdict::record_evidence(&mut next, &verdict.commit, &verdict.outcomes, now);
            }
        } else {
            verdict::record_evidence(&mut next, "", &[], now);
        }
        let event = if verdict.success {
            crate::orchestration::core_sm::NodeEvent::VerificationPassed
        } else {
            crate::orchestration::core_sm::NodeEvent::Fail
        };
        let observed = crate::orchestration::run::transition::Observed {
            now_ms: now,
            ctx: crate::orchestration::core_sm::NodeTransitionContext {
                actor_agent_uuid: Some(VERIFIER_PRINCIPAL.into()),
                ..Default::default()
            },
            note: verdict.detail,
            outcome: Some(if verdict.success {
                crate::orchestration::run::Outcome::Completed
            } else {
                crate::orchestration::run::Outcome::Aborted
            }),
            dirty_paths: dirty,
            code_writers: code_writers_for_run(&st, &candidate.run_id),
            ..Default::default()
        };
        match crate::orchestration::run::transition::step(&next, &node, event, &observed) {
            Ok(edge) => {
                crate::orchestration::run::transition::apply_edge_to(&mut next, node.state, event, &edge, &observed);
                if let Err(error) = st.orchestration.core.put_run(next) {
                    eprintln!("core: cannot store verification for {}: {}", candidate.run_id, error.message);
                } else if let Err(error) = st.orchestration.core.tx_node_event(&node_uuid, event, &observed.ctx) {
                    eprintln!("core: cannot transition node {node_uuid}: {}", error.message);
                } else {
                    if verdict.success
                        && let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(&agent_uuid)
                        && agent.state == crate::orchestration::core_sm::AgentState::Active
                        && agent.node_queue.is_empty()
                    {
                        agent.state = crate::orchestration::core_sm::AgentState::Idle;
                        agent.revision = agent.revision.saturating_add(1);
                    }
                    stored = match st.orchestration.save_core_state() {
                        Ok(()) => true,
                        Err(error) => {
                            eprintln!("core: cannot save verification for {}: {}", candidate.run_id, error.message);
                            false
                        }
                    };
                }
            }
            Err(error) => {
                eprintln!("core: cannot transition verification for {}: {}", candidate.run_id, error.message);
            }
        }
    }
    if stored && let Err(error) = core.flush_saved().await {
        eprintln!("core: cannot persist verification for {}: {}", candidate.run_id, error.message);
    }
    release_candidate(&core, &candidate, !stored);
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

mod result_log;
pub use result_log::{
    REMOTE_RESULT_INLINE_MAX_BYTES, RemoteResultDelivery, RunLogQuery, RunLogSegment, RunLogSegmentRef,
    RunLogTruncation, list_result_file_records, load_result_file_record, mark_result_delivered, publish_result_file,
    read_authorized_run_log, read_run_log_segment, result_meta_path, revoke_result_file_access,
    revoke_result_files_for_scopes, route_remote_result, save_result_file_record, sweep_expired_result_files,
};

#[cfg(test)]
mod tests;
