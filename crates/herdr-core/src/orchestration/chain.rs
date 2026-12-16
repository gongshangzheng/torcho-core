//! The ordered task-chain driver: prompt the current step when its terminal is
//! ready, run that step's acceptance after its turn ends, and advance only on
//! recorded evidence. It never skips a failed step and never kills a completed
//! chain; the coordinator explicitly kills the retained terminal.

use crate::orchestration::report::{self, DeclaredCommand};
use crate::orchestration::run::transition::{self, Observed};
use crate::orchestration::run::verdict::AcceptanceOutcome;
use crate::orchestration::run::{
    ChainStep, Event, Evidence, ParkCause, ParkKind, Run, State as RunState, StepState,
};
use crate::orchestration::types::Verification;
use crate::runtime::{Core, State};
use std::path::Path;
use std::sync::Arc;

const CHAIN_PARK_RELEASE: &str = "address the named chain condition, then `torcho decide <run_id> retry --reason ...` or kill the terminal and abort";

#[derive(Clone)]
enum Phase {
    Prompt { address: String, prompt: String },
    Verify { acceptance: Vec<String> },
}

#[derive(Clone)]
struct Candidate {
    run_id: String,
    attempt: u32,
    index: usize,
    revision: (usize, u64),
    phase: Phase,
}

enum ChainRun {
    Stopped,
    Dirty { when: &'static str, paths: Vec<String> },
    Completed { before: String, after: String, dirty_after: Vec<String>, outcomes: Vec<AcceptanceOutcome> },
    Error(String),
}

struct ChainVerdict {
    success: bool,
    detail: String,
    commit: String,
    outcomes: Vec<AcceptanceOutcome>,
}

fn step_label(step: &ChainStep) -> String {
    if step.task.is_direct() {
        format!("direct task {}", step.task.leaf)
    } else {
        format!("change {} leaf {}", step.task.change, step.task.leaf)
    }
}

fn candidates(core: &Arc<Core>) -> Vec<Candidate> {
    let mut st = core.lock();
    if st.stopping {
        return Vec::new();
    }
    let State { orchestration, chain_inflight, .. } = &mut *st;
    orchestration.runs.runs.values().filter_map(|record| {
        let chain = record.chain.as_ref()?;
        if record.state != RunState::Executing || chain.current >= chain.steps.len() {
            return None;
        }
        let step = &chain.steps[chain.current];
        if step.evidence.recorded_ms.is_some() {
            return None;
        }
        let phase = match step.state {
            StepState::Active if step.prompt_sent_ms.is_none() => {
                let address = record.terminal.clone()?;
                Phase::Prompt { address, prompt: step.prompt.clone() }
            }
            StepState::Verifying => Phase::Verify { acceptance: step.acceptance.clone() },
            _ => return None,
        };
        let key = (record.run_id.clone(), record.attempt);
        if !chain_inflight.insert(key) {
            return None;
        }
        Some(Candidate {
            run_id: record.run_id.clone(),
            attempt: record.attempt,
            index: chain.current,
            revision: (record.history.len(), record.updated_ms),
            phase,
        })
    }).collect()
}

fn release_inflight(core: &Arc<Core>, candidate: &Candidate) {
    core.lock().chain_inflight.remove(&(candidate.run_id.clone(), candidate.attempt));
    core.changed.notify_waiters();
}

fn commit_record(core: &Core, st: &mut State, record: Run) -> bool {
    match st.orchestration.runs.put(record) {
        Ok(_) => {
            st.orchestration.save_dirty();
            crate::orchestration::docs::publish(core, st);
            true
        }
        Err(error) => {
            eprintln!("core: cannot store chain state: {}", error.message);
            false
        }
    }
}

fn park_next(
    core: &Core,
    st: &mut State,
    mut next: Run,
    detail: String,
    cause: ParkCause,
    now_ms: u64,
) -> bool {
    let observed = Observed {
        park_kind: Some(ParkKind::NeedsHuman),
        park_cause: Some(cause),
        park_detail: detail,
        park_release: CHAIN_PARK_RELEASE.into(),
        now_ms,
        ..Observed::default()
    };
    match transition::step(Some(&next), Event::Park, &observed) {
        Ok(edge) => {
            transition::apply_edge(&mut next, Event::Park, &edge, &observed);
            commit_record(core, st, next)
        }
        Err(error) => {
            eprintln!("core: cannot park chain {}: {}", next.run_id, error.message);
            false
        }
    }
}

fn still_active(record: &Run, candidate: &Candidate) -> bool {
    record.state == RunState::Executing
        && record.chain.as_ref().is_some_and(|chain| {
            chain.current == candidate.index
                && chain.steps.get(candidate.index).is_some_and(|step| {
                    step.state == StepState::Active
                        && step.prompt_sent_ms.is_none()
                        && step.evidence.recorded_ms.is_none()
                })
        })
}

fn still_verifying(record: &Run, candidate: &Candidate) -> bool {
    record.state == RunState::Executing
        && (record.history.len(), record.updated_ms) == candidate.revision
        && record.chain.as_ref().is_some_and(|chain| {
            chain.current == candidate.index
                && chain.steps.get(candidate.index).is_some_and(|step| {
                    step.state == StepState::Verifying && step.evidence.recorded_ms.is_none()
                })
        })
}

fn preflight(st: &State, record: &Run, _index: usize) -> Result<(), String> {
    let address = record.terminal.as_deref().ok_or_else(|| "terminal is not bound".to_string())?;
    let terminal = st
        .reg
        .terminals
        .values()
        .find(|terminal| terminal.address == address)
        .ok_or_else(|| format!("terminal {address} is absent from the registry"))?;
    if !terminal.is_live() {
        return Err(format!("terminal {address} is not live"));
    }
    let lease_id = record.lease_id.as_deref().ok_or_else(|| "write lease is not recorded".to_string())?;
    let lease = st
        .orchestration
        .leases
        .leases
        .get(lease_id)
        .ok_or_else(|| format!("write lease {lease_id} is absent"))?;
    match lease.verification {
        Verification::Active => {}
        Verification::Stale => return Err(format!("write lease {lease_id} is stale")),
        Verification::Blocked => return Err(format!("write lease {lease_id} is blocked")),
    }
    if lease.terminal.as_str() != address {
        return Err(format!("write lease {lease_id} is bound to terminal {}, not {address}", lease.terminal));
    }
    let workspace_id = record.workspace_id.as_deref().ok_or_else(|| "workspace is not recorded".to_string())?;
    if lease.workspace_id != workspace_id {
        return Err(format!(
            "write lease {lease_id} belongs to workspace {}, not {workspace_id}",
            lease.workspace_id
        ));
    }
    let workspace = st
        .orchestration
        .workspaces
        .workspaces
        .get(workspace_id)
        .ok_or_else(|| format!("workspace {workspace_id} is absent"))?;
    if !Path::new(&workspace.path).is_dir() {
        return Err(format!("workspace {workspace_id} path {} is absent", workspace.path));
    }
    if let Some(chain) = &record.chain {
        if let Some(expected) = chain.workspace_path.as_deref()
            && expected != workspace.path.as_str()
        {
            return Err(format!(
                "workspace {workspace_id} path changed from {expected} to {}",
                workspace.path
            ));
        }
        if let Some(expected) = chain.branch.as_deref()
            && expected != workspace.branch.as_str()
        {
            return Err(format!(
                "workspace {workspace_id} branch changed from {expected} to {}",
                workspace.branch
            ));
        }
    }
    Ok(())
}

fn park_precondition(
    core: &Core,
    st: &mut State,
    record: Run,
    index: usize,
    stage: &str,
    why: String,
    now: u64,
) -> bool {
    let chain = record.chain.as_ref();
    let total = chain.map_or(0, |c| c.steps.len());
    let label = chain.and_then(|c| c.steps.get(index)).map(step_label).unwrap_or_default();
    let detail = format!("chain step {}/{} ({label}) {stage} precondition unmet: {why}", index + 1, total);
    park_next(core, st, record, detail, ParkCause::Other, now)
}

fn park_prompt_park(
    core: &Core,
    st: &mut State,
    record: Run,
    index: usize,
    detail: String,
    now: u64,
) -> bool {
    let chain = record.chain.as_ref();
    let total = chain.map_or(0, |c| c.steps.len());
    let label = chain.and_then(|c| c.steps.get(index)).map(step_label).unwrap_or_default();
    let full = format!("chain step {}/{} ({label}) prompt not delivered: {detail}", index + 1, total);
    park_next(core, st, record, full, ParkCause::Other, now)
}

async fn prompt_candidate(core: Arc<Core>, candidate: Candidate, address: String, prompt: String) {
    let index = candidate.index;
    let now = crate::runtime::now_ms();
    let id = {
        let mut st = core.lock();
        if st.stopping {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        }
        let Some(record) = st.orchestration.runs.get(&candidate.run_id, candidate.attempt).cloned() else {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        };
        if !still_active(&record, &candidate) {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        }
        if let Err(why) = preflight(&st, &record, index) {
            let _ = park_precondition(&core, &mut st, record, index, "prompt", why, now);
            drop(st);
            if let Err(error) = core.flush_saved().await {
                eprintln!("core: cannot persist chain prompt park: {}", error.message);
            }
            release_inflight(&core, &candidate);
            core.changed.notify_waiters();
            return;
        }
        match crate::terminals::parse_id(&address) {
            Some(id) => id,
            None => {
                let _ = park_prompt_park(
                    &core,
                    &mut st,
                    record,
                    index,
                    format!("terminal address {address} is not a local terminal id"),
                    now,
                );
                drop(st);
                if let Err(error) = core.flush_saved().await {
                    eprintln!("core: cannot persist chain prompt park: {}", error.message);
                }
                release_inflight(&core, &candidate);
                core.changed.notify_waiters();
                return;
            }
        }
    };
    let timeout = crate::templates::ready_timeout();
    let _ = core
        .wait_for(timeout, |st| st.reg.terminals.get(&id).is_none_or(|t| t.reported || !t.is_live()))
        .await;
    let ready_now = crate::runtime::now_ms();
    let ready = {
        let mut st = core.lock();
        if st.stopping {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        }
        let Some(record) = st.orchestration.runs.get(&candidate.run_id, candidate.attempt).cloned() else {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        };
        if !still_active(&record, &candidate) {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        }
        if let Err(why) = preflight(&st, &record, index) {
            let _ = park_precondition(&core, &mut st, record, index, "prompt", why, ready_now);
            drop(st);
            if let Err(error) = core.flush_saved().await {
                eprintln!("core: cannot persist chain prompt park: {}", error.message);
            }
            release_inflight(&core, &candidate);
            core.changed.notify_waiters();
            return;
        }
        let state = st.reg.terminals.get(&id).map(|t| (t.is_live(), t.reported));
        match state {
            Some((true, true)) => true,
            Some((true, false)) => {
                let _ = park_prompt_park(
                    &core,
                    &mut st,
                    record,
                    index,
                    format!("terminal {address} did not report OSC 7501 status within {}s", timeout.as_secs()),
                    ready_now,
                );
                false
            }
            _ => {
                let _ = park_prompt_park(
                    &core,
                    &mut st,
                    record,
                    index,
                    format!("terminal {address} exited or is absent before the prompt was sent"),
                    ready_now,
                );
                false
            }
        }
    };
    if !ready {
        if let Err(error) = core.flush_saved().await {
            eprintln!("core: cannot persist chain prompt park: {}", error.message);
        }
        release_inflight(&core, &candidate);
        core.changed.notify_waiters();
        return;
    }
    let sent = core.send(id, &prompt, false, None).await;
    let now = crate::runtime::now_ms();
    let mut stored = false;
    {
        let mut st = core.lock();
        if st.stopping {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        }
        let Some(mut record) = st.orchestration.runs.get(&candidate.run_id, candidate.attempt).cloned() else {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        };
        match sent {
            Ok(_) => {
                let same_step = record.state == RunState::Executing
                    && record.chain.as_ref().is_some_and(|chain| {
                        chain.current == index
                            && chain.steps.get(index).is_some_and(|step| {
                                matches!(step.state, StepState::Active | StepState::Verifying)
                                    && step.prompt_sent_ms.is_none()
                                    && step.evidence.recorded_ms.is_none()
                            })
                    });
                if same_step {
                    if let Some(chain) = record.chain.as_mut() {
                        chain.steps[index].prompt_sent_ms = Some(now);
                    }
                    record.updated_ms = now;
                    stored = commit_record(&core, &mut st, record);
                }
            }
            Err(error) => {
                if still_active(&record, &candidate) {
                    stored = park_prompt_park(
                        &core,
                        &mut st,
                        record,
                        index,
                        format!("{}: {}", error.kind, error.message),
                        now,
                    );
                }
            }
        }
    }
    if stored
        && let Err(error) = core.flush_saved().await
    {
        eprintln!("core: cannot persist chain prompt state: {}", error.message);
    }
    release_inflight(&core, &candidate);
    core.changed.notify_waiters();
}

fn decide_chain_verdict(run: ChainRun) -> Option<ChainVerdict> {
    match run {
        ChainRun::Stopped => None,
        ChainRun::Dirty { when, paths } => Some(ChainVerdict {
            success: false,
            detail: format!(
                "evidence_dirty_worktree: workspace has uncommitted tracked changes {when}: {}",
                paths.join(", ")
            ),
            commit: String::new(),
            outcomes: Vec::new(),
        }),
        ChainRun::Error(detail) => Some(ChainVerdict {
            success: false,
            detail: format!("evidence_not_recorded: {detail}"),
            commit: String::new(),
            outcomes: Vec::new(),
        }),
        ChainRun::Completed { outcomes, .. } if outcomes.iter().any(report::is_stopping_outcome) => None,
        ChainRun::Completed { before, after, outcomes, .. } if before != after => Some(ChainVerdict {
            success: false,
            detail: format!("evidence_commit_matches_head: workspace HEAD changed from {before} to {after}"),
            commit: before,
            outcomes,
        }),
        ChainRun::Completed { dirty_after, outcomes, .. } if !dirty_after.is_empty() => Some(ChainVerdict {
            success: false,
            detail: format!(
                "evidence_dirty_worktree: workspace has uncommitted tracked changes after acceptance: {}",
                dirty_after.join(", ")
            ),
            commit: String::new(),
            outcomes,
        }),
        ChainRun::Completed { before, outcomes, .. } if report::acceptance_passed(&outcomes) => Some(ChainVerdict {
            success: true,
            detail: String::new(),
            commit: before,
            outcomes,
        }),
        ChainRun::Completed { outcomes, .. } => {
            let detail = outcomes
                .iter()
                .find(|outcome| outcome.exit_code != 0)
                .map(|outcome| {
                    if report::is_capacity_outcome(outcome) {
                        format!(
                            "evidence_not_recorded: exec capacity rejected acceptance command {:?}",
                            outcome.command
                        )
                    } else {
                        format!(
                            "evidence_not_recorded: acceptance command {:?} failed with exit code {}",
                            outcome.command, outcome.exit_code
                        )
                    }
                })
                .unwrap_or_else(|| "evidence_not_recorded: no acceptance commands were declared".into());
            Some(ChainVerdict { success: false, detail, commit: String::new(), outcomes })
        }
    }
}

async fn verify_candidate(core: Arc<Core>, candidate: Candidate, acceptance: Vec<String>) {
    let index = candidate.index;
    let now = crate::runtime::now_ms();
    let workspace_path = {
        let mut st = core.lock();
        if st.stopping {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        }
        let Some(record) = st.orchestration.runs.get(&candidate.run_id, candidate.attempt).cloned() else {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        };
        if !still_verifying(&record, &candidate) {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        }
        if let Err(why) = preflight(&st, &record, index) {
            let _ = park_precondition(&core, &mut st, record, index, "acceptance", why, now);
            drop(st);
            if let Err(error) = core.flush_saved().await {
                eprintln!("core: cannot persist chain acceptance park: {}", error.message);
            }
            release_inflight(&core, &candidate);
            core.changed.notify_waiters();
            return;
        }
        let Some(path) = record.workspace_id.as_deref().and_then(|id| {
            st.orchestration.workspaces.workspaces.get(id).map(|workspace| workspace.path.clone())
        }) else {
            let detail = format!(
                "chain step {}/{} acceptance precondition unmet: workspace path is missing",
                index + 1,
                record.chain.as_ref().map_or(0, |c| c.steps.len())
            );
            let _ = park_next(&core, &mut st, record, detail, ParkCause::Other, now);
            drop(st);
            if let Err(error) = core.flush_saved().await {
                eprintln!("core: cannot persist chain acceptance park: {}", error.message);
            }
            release_inflight(&core, &candidate);
            core.changed.notify_waiters();
            return;
        };
        path
    };
    let declared: Vec<DeclaredCommand> =
        acceptance.into_iter().map(|command| DeclaredCommand { command }).collect();
    let run = async {
        if core.lock().stopping {
            return ChainRun::Stopped;
        }
        let before = match report::head_async(&workspace_path).await {
            Ok(before) => before,
            Err(error) => return ChainRun::Error(error.message),
        };
        let dirty_before = match report::tracked_dirty_async(&workspace_path).await {
            Ok(paths) => paths,
            Err(error) => return ChainRun::Error(error.message),
        };
        if !dirty_before.is_empty() {
            return ChainRun::Dirty { when: "before acceptance", paths: dirty_before };
        }
        let outcomes = match report::run_all(&core, &declared, &workspace_path, None).await {
            Ok(outcomes) => outcomes,
            Err(error) => return ChainRun::Error(error.message),
        };
        if core.lock().stopping || outcomes.iter().any(report::is_stopping_outcome) {
            return ChainRun::Stopped;
        }
        let after = match report::head_async(&workspace_path).await {
            Ok(after) => after,
            Err(error) => return ChainRun::Error(error.message),
        };
        let dirty_after = match report::tracked_dirty_async(&workspace_path).await {
            Ok(paths) => paths,
            Err(error) => return ChainRun::Error(error.message),
        };
        ChainRun::Completed { before, after, dirty_after, outcomes }
    }
    .await;
    let now = crate::runtime::now_ms();
    let mut stored = false;
    {
        let mut st = core.lock();
        if st.stopping {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        }
        let Some(verdict) = decide_chain_verdict(run) else {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        };
        let Some(mut next) = st.orchestration.runs.get(&candidate.run_id, candidate.attempt).cloned() else {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        };
        if !still_verifying(&next, &candidate) {
            drop(st);
            release_inflight(&core, &candidate);
            return;
        }
        let total = next.chain.as_ref().map_or(0, |chain| chain.steps.len());
        let label = next
            .chain
            .as_ref()
            .and_then(|chain| chain.steps.get(index))
            .map(step_label)
            .unwrap_or_default();
        if verdict.success {
            let evidence = Evidence {
                recorded: true,
                commit: Some(verdict.commit.clone()),
                recorded_ms: Some(now),
            };
            let chain = next.chain.as_mut().expect("chain candidate has a chain");
            chain.steps[index].state = StepState::Verified;
            chain.steps[index].evidence = evidence;
            chain.steps[index].outcomes = verdict.outcomes;
            if index + 1 < total {
                chain.current = index + 1;
                chain.steps[index + 1].state = StepState::Active;
                chain.steps[index + 1].prompt_sent_ms = None;
                next.evidence = Evidence::default();
            } else {
                chain.current = total;
                chain.completed_ms = Some(now);
                next.evidence = Evidence {
                    recorded: true,
                    commit: Some(verdict.commit),
                    recorded_ms: None,
                };
            }
            next.updated_ms = now;
            stored = commit_record(&core, &mut st, next);
        } else {
            let evidence = Evidence {
                recorded: false,
                commit: None,
                recorded_ms: Some(now),
            };
            if let Some(chain) = next.chain.as_mut() {
                chain.steps[index].state = StepState::Failed;
                chain.steps[index].evidence = evidence.clone();
                chain.steps[index].outcomes = verdict.outcomes;
            }
            next.evidence = evidence;
            let detail = format!("chain step {}/{} ({label}) failed: {}", index + 1, total, verdict.detail);
            stored = park_next(&core, &mut st, next, detail, ParkCause::Other, now);
        }
    }
    if stored
        && let Err(error) = core.flush_saved().await
    {
        eprintln!("core: cannot persist chain acceptance state: {}", error.message);
    }
    release_inflight(&core, &candidate);
    core.changed.notify_waiters();
}

/// Start the event-driven chain driver. Startup selection is safe: reloaded
/// unfinished chains are parked by recovery before this loop starts, and
/// completed chains wait for the coordinator's kill without a driver action.
pub async fn chain_loop(core: Arc<Core>) {
    loop {
        let changed = core.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        for candidate in candidates(&core) {
            match candidate.phase.clone() {
                Phase::Prompt { address, prompt } => {
                    tokio::spawn(prompt_candidate(core.clone(), candidate, address, prompt));
                }
                Phase::Verify { acceptance } => {
                    tokio::spawn(verify_candidate(core.clone(), candidate, acceptance));
                }
            }
        }
        if core.lock().stopping {
            return;
        }
        changed.await;
    }
}
