//! Report capture at settle: the worker's trailing output, read once, bounded,
//! and stored beside the run record. The worker reports by finishing; no
//! reporting command exists. The verdict half — what the disposition means,
//! what verifies a run — is child 2's `run/verdict.rs`, which this module
//! calls and does not change.

use crate::orchestration::run::verdict;
use crate::orchestration::run::{Report, ReportStatus, Run, Table};
use crate::rpc::RpcError;
use crate::terminals::Terminal;
use std::collections::{HashMap, HashSet};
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
    let Some(id) = terminal_id_of(terminal) else {
        eprintln!(
            "core: terminal address {:?} carries no id; capture cannot read {}",
            terminal.address,
            core.paths.state.display()
        );
        return Captured { trailing: None };
    };
    let trailing = core.screen_text(st, id);
    Captured { trailing: trailing.filter(|text| !text.trim_end().is_empty()) }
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
    capture_at_settle(core, &mut st.orchestration.runs, terminal, &captured)
}

fn terminal_id_of(terminal: &Terminal) -> Option<u32> {
    crate::terminals::parse_id(&terminal.address).or_else(|| {
        // A machine-prefixed address (machine/t7): the id after the slash.
        terminal.address.rsplit('/').next().and_then(crate::terminals::parse_id)
    })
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
    runs: &mut Table,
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
    let Some((name, truncated)) = write_report_body_blocking(&core.paths.state, &record.run_id, record.attempt, body)?
    else {
        return Ok(CaptureOutcome::Empty(record.attempt));
    };
    record_preserved_report(runs, &record.run_id, record.attempt, name, truncated)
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
            detail: format!(
                "evidence_dirty_worktree: workspace has uncommitted changes {when}: {}",
                paths.join(", ")
            ),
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
        st.orchestration.runs.get(run_id, *attempt).is_some_and(|record| {
            record.state == crate::orchestration::core_sm::NodeState::Verifying
                && record.evidence.recorded_ms.is_none()
                && (record.history.len(), record.updated_ms) == *revision
        })
    });
    st.orchestration
        .runs
        .runs
        .values()
        .filter(|record| {
            record.state == crate::orchestration::core_sm::NodeState::Verifying && record.evidence.recorded_ms.is_none()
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
                workspace_path: record.workspace_id.as_deref().and_then(|id| {
                    st.orchestration.workspaces.workspaces.get(id).map(|workspace| workspace.path.clone())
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
        .runs
        .runs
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
                let Some(record) = st.orchestration.runs.get(&candidate.run_id, candidate.attempt) else {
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
        let Some(verdict) = decide_verification(run) else {
            drop(st);
            release_candidate(&core, &candidate, false);
            return;
        };
        let Some(current) = st.orchestration.runs.get(&candidate.run_id, candidate.attempt).cloned() else {
            drop(st);
            release_candidate(&core, &candidate, false);
            return;
        };
        if current.state != crate::orchestration::core_sm::NodeState::Verifying
            || (current.history.len(), current.updated_ms) != candidate.revision
            || current.evidence.recorded_ms.is_some()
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
        match crate::orchestration::run::transition::step(&next, event, &observed) {
            Ok(edge) => {
                crate::orchestration::run::transition::apply_edge(&mut next, event, &edge, &observed);
                if let Err(error) = st.orchestration.runs.put(next) {
                    eprintln!("core: cannot store verification for {}: {}", candidate.run_id, error.message);
                } else {
                    if let Some(mut node) = st.orchestration.core.state().nodes.get(&node_uuid).cloned() {
                        if node.state == crate::orchestration::core_sm::NodeState::Active
                            && event == crate::orchestration::core_sm::NodeEvent::VerificationPassed
                        {
                            let _ = crate::orchestration::core_sm::apply_node_event(
                                &mut node,
                                crate::orchestration::core_sm::NodeEvent::NormalTurnEnd,
                                &crate::orchestration::core_sm::NodeTransitionContext::default(),
                            );
                        }
                        if let Err(error) = crate::orchestration::core_sm::apply_node_event(&mut node, event, &observed.ctx) {
                            eprintln!("core: cannot transition node {node_uuid}: {}", error.message);
                        } else {
                            st.orchestration.core.state_mut().nodes.insert(node_uuid.clone(), node);
                        }
                    }
                    if verdict.success
                        && let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(&agent_uuid)
                        && agent.state == crate::orchestration::core_sm::AgentState::Active
                        && agent.node_queue.is_empty()
                    {
                        agent.state = crate::orchestration::core_sm::AgentState::Idle;
                        agent.revision = agent.revision.saturating_add(1);
                    }
                    let runs_snapshot = st.orchestration.runs.runs.clone();
                    st.orchestration.core.replace_runs(&runs_snapshot);
                    core.save(&st);
                    stored = true;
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

#[cfg(test)]
mod tests;
