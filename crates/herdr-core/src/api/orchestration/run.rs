use super::*;

pub(in crate::api) async fn run_list(core: Ctx<'_>, p: RunListParams) -> Result<RunListResult, RpcError> {
    hydrate_runs(core)?;
    let st = core.lock();
    let state = p.state.as_deref();
    let run_id = p.run_id.as_deref();
    let mut pending_runs: Vec<&Run> = st
        .orchestration
        .runs
        .runs
        .values()
        .filter(|r| crate::orchestration::run::is_pending_handover(r, &st.orchestration.workspaces))
        .collect();
    pending_runs.sort_by(|a, b| (a.run_id.as_str(), a.attempt).cmp(&(b.run_id.as_str(), b.attempt)));
    let pending_handover: Vec<RunView> = pending_runs.iter().map(|r| run_view_in_state(Some(&st), r)).collect();

    let mut runs: Vec<&Run> = st
        .orchestration
        .runs
        .runs
        .values()
        .filter(|r| state.is_none_or(|s| wire(&r.state) == s))
        .filter(|r| run_id.is_none_or(|id| r.run_id == id))
        .filter(|r| !p.handover || crate::orchestration::run::is_pending_handover(r, &st.orchestration.workspaces))
        .collect();
    runs.sort_by(|a, b| (a.run_id.as_str(), a.attempt).cmp(&(b.run_id.as_str(), b.attempt)));
    Ok(RunListResult { runs: runs.iter().map(|r| run_view_in_state(Some(&st), r)).collect(), pending_handover })
}

pub(super) fn get_run(st: &crate::runtime::State, run_id: &str, attempt: u32) -> Result<Run, RpcError> {
    st.orchestration
        .runs
        .get(run_id, attempt)
        .cloned()
        .ok_or_else(|| crate::orchestration::run::transition::not_found(run_id, attempt))
}

pub(in crate::api) async fn run_get(core: Ctx<'_>, p: RunGetParams) -> Result<RunView, RpcError> {
    hydrate_run(core, &p.run_id, p.attempt)?;
    let st = core.lock();
    Ok(run_view_in_state(Some(&st), &get_run(&st, &p.run_id, p.attempt)?))
}

pub(in crate::api) async fn run_wait(core: Ctx<'_>, p: RunWaitParams) -> Result<RunWaitResult, RpcError> {
    hydrate_run(core, &p.run_id, p.attempt)?;
    let timeout = super::waiting::wait_timeout(core, p.timeout).unwrap_or(Duration::from_secs(180));
    let deadline = std::time::Instant::now() + timeout;
    // A long-lived run stays `Executing` across turns; a wait that starts
    // before a turn ends returns when that turn's round is recorded.
    let start_round =
        { core.lock().orchestration.runs.get(&p.run_id, p.attempt).and_then(|r| r.rounds.last().map(|r| r.round)) };
    loop {
        let notified = core.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        {
            let st = core.lock();
            let record = get_run(&st, &p.run_id, p.attempt)?;
            let chain_complete = record.chain.as_ref().is_some_and(|chain| chain.completed_ms.is_some());
            let ended = matches!(
                record.state,
                RunState::Verified
                    | RunState::Reaped
                    | RunState::Terminated
                    | RunState::Blocked
                    | RunState::NeedsAuthority
            ) || chain_complete
                || (record.chain.is_none()
                    && record.is_long_lived()
                    && record.rounds.last().is_some_and(|r| Some(r.round) != start_round));
            if ended || std::time::Instant::now() >= deadline {
                return Ok(RunWaitResult {
                    chain_progress: super::chain_progress_view(&record),
                    run: run_view(&record),
                    ended,
                });
            }
        }
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        let _ = tokio::time::timeout(remaining, notified).await;
    }
}

pub(in crate::api) async fn run_kill(core: Ctx<'_>, p: RunIdParams) -> Result<RunView, RpcError> {
    hydrate_run(core, &p.run_id, p.attempt)?;
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::RunKill,
    )?;
    let address = {
        let st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        record.terminal.ok_or_else(|| RpcError::invalid_params(format!("run {} has no terminal bound", p.run_id)))?
    };
    let id = resolve(core, &address)?;
    {
        let mut st = core.lock();
        if st.reg.terminals.get(&id).is_some_and(|t| t.is_live()) {
            st.killing.insert(id);
        }
    }
    core.kill(&[id]).await;
    core.flush_saved().await?;
    let st = core.lock();
    Ok(run_view(&get_run(&st, &p.run_id, p.attempt)?))
}

pub(in crate::api) async fn run_reap(core: Ctx<'_>, p: RunIdParams) -> Result<RunView, RpcError> {
    hydrate_run(core, &p.run_id, p.attempt)?;
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::RunReapClose,
    )?;
    let view = {
        let mut st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        if record.chain.is_some() {
            let total = record.chain.as_ref().map_or(0, |chain| chain.steps.len());
            let verified = record.chain_verified_count();
            if !record.chain_complete() {
                return Err(RpcError::new(
                    "precondition_unmet",
                    format!(
                        "chain run {} has {verified} of {total} steps verified; an incomplete chain is not reaped",
                        p.run_id
                    ),
                    format!(
                        "wait for `torcho wait {}` to report chain completion, then kill the terminal and reap after Verified",
                        p.run_id
                    ),
                ));
            }
            if !matches!(record.state, RunState::Verified | RunState::Reaped) {
                return Err(RpcError::new(
                    "precondition_unmet",
                    format!(
                        "chain run {} is {}; reap requires Verified after the observed exit and complete step evidence",
                        p.run_id,
                        record.state.name()
                    ),
                    format!("inspect `torcho get {}` and finish the kill/verify path before reaping", p.run_id),
                ));
            }
        }
        let terminal = record
            .terminal
            .as_deref()
            .and_then(|address| st.reg.terminals.values().find(|t| t.address == address).cloned())
            .ok_or_else(|| {
                RpcError::new(
                    "unavailable",
                    format!("run {} has no terminal record to judge", p.run_id),
                    "run `torcho get` to see the run, and `torcho recover` to classify it",
                )
            })?;
        let observed = crate::orchestration::run::verdict::TerminalObservation::from_terminal(&terminal);
        let exit_recorded = record.last_exit.observed_ms.is_some()
            && (record.last_exit.code.is_some() || record.last_exit.signal.is_some());
        let worktree_settled = !terminal.is_live()
            && record
                .workspace_id
                .as_deref()
                .and_then(|id| st.orchestration.workspaces.workspaces.get(id))
                .is_some_and(|w| Path::new(&w.path).exists());
        let lease_released = match &record.lease_id {
            None => true,
            Some(lease_id) => {
                st.orchestration.leases.leases.get(lease_id).is_none_or(|l| l.verification == Verification::Stale)
            }
        };
        let report = crate::orchestration::run::gate::evaluate(
            &record,
            crate::orchestration::run::gate::GateInputs {
                acceptance_passed: record.evidence.recorded,
                exit_confirmed: observed.exit_proven || exit_recorded,
                worktree_settled,
                lease_released_or_absent: lease_released,
                report_preserved: crate::orchestration::run::verdict::report_disposed(&record),
            },
        );
        match crate::orchestration::run::gate::reclaim(
            &mut st.orchestration.runs,
            &p.run_id,
            p.attempt,
            &report,
            now_ms(),
        )? {
            Some(reaped) => run_view(&reaped),
            None => run_view(&get_run(&st, &p.run_id, p.attempt)?),
        }
    };
    save(core).await?;
    Ok(view)
}

pub(in crate::api) async fn run_close(core: Ctx<'_>, p: RunIdParams) -> Result<RunView, RpcError> {
    hydrate_run(core, &p.run_id, p.attempt)?;
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::RunReapClose,
    )?;
    let view = {
        let mut st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        if record.chain.is_some() && record.state != RunState::Reaped {
            let total = record.chain.as_ref().map_or(0, |chain| chain.steps.len());
            let verified = record.chain_verified_count();
            return Err(RpcError::new(
                "precondition_unmet",
                format!(
                    "chain run {} is {} with {verified} of {total} steps verified; close requires a reaped chain after the observed exit",
                    p.run_id,
                    record.state.name()
                ),
                format!("finish the chain, kill the terminal, verify, reap, then close {}", p.run_id),
            ));
        }
        let no_live = record
            .terminal
            .as_deref()
            .is_none_or(|address| !st.reg.terminals.values().any(|t| t.address == address && t.is_live()));
        let observed = Observed {
            report_disposed: crate::orchestration::run::verdict::report_disposed(&record),
            no_live_terminal_bound: no_live,
            now_ms: now_ms(),
            ..Observed::default()
        };
        run_view(&crate::orchestration::run::transition::apply(
            &mut st.orchestration.runs,
            &p.run_id,
            p.attempt,
            Event::Terminate,
            &observed,
        )?)
    };
    save(core).await?;
    super::role_mount::remove_role_file(&core.paths.state, &p.run_id)?;
    Ok(view)
}

pub(in crate::api) async fn run_resume(core: Ctx<'_>, p: RunIdParams) -> Result<RunView, RpcError> {
    hydrate_run(core, &p.run_id, p.attempt)?;
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::RunResume,
    )?;
    let view = {
        let mut st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        let terminal = record
            .terminal
            .as_deref()
            .and_then(|address| st.reg.terminals.values().find(|t| t.address == address).cloned());
        let observed = terminal.as_ref().map(crate::orchestration::run::verdict::TerminalObservation::from_terminal);
        let mut facts = Observed {
            precondition_satisfied: true,
            workspace_created: record.workspace_id.is_some(),
            terminal_live_with_pid: observed.as_ref().is_some_and(|o| o.live_with_pid),
            program_started: observed.as_ref().is_some_and(|o| o.program_started),
            lease_held_for_run: record.lease_id.is_some(),
            now_ms: now_ms(),
            ..Observed::default()
        };
        // A resume is refused when the parked precondition no longer holds:
        // a bound terminal that is gone or not live, or a missing workspace.
        if record.workspace_id.is_none() {
            facts.precondition_satisfied = false;
        }
        if record.terminal.is_some() && !observed.as_ref().is_some_and(|o| o.live_with_pid || o.exit_proven) {
            facts.precondition_satisfied = false;
        }
        run_view(&crate::orchestration::run::transition::apply(
            &mut st.orchestration.runs,
            &p.run_id,
            p.attempt,
            Event::Resume,
            &facts,
        )?)
    };
    save(core).await?;
    Ok(view)
}

pub(in crate::api) async fn run_decide(core: Ctx<'_>, p: RunDecideParams) -> Result<RunView, RpcError> {
    hydrate_run(core, &p.run_id, p.attempt)?;
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::RunDecide,
    )?;
    let event = match p.decision.as_str() {
        "accept" => Event::DecideAccept,
        "retry" => Event::DecideRetry,
        "abort" => Event::DecideAbort,
        other => return Err(RpcError::invalid_params(format!("decision {other:?} is not accept, retry, or abort"))),
    };
    let observed = Observed {
        decide_reason: p.reason.clone().unwrap_or_default(),
        decide_basis: p.basis.clone().unwrap_or_default(),
        now_ms: now_ms(),
        ..Observed::default()
    };
    // Facts for the abort cleanup, gathered before any lease release: whether
    // a live terminal is still bound, the lease the run holds, and the
    // terminal facts the audited release is judged against.
    let (lease_id, terminal_facts, abort_releases_lease) = {
        let st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        let terminal_live = record
            .terminal
            .as_deref()
            .is_some_and(|address| st.reg.terminals.values().any(|t| t.address == address && t.is_live()));
        if event == Event::DecideAbort
            && record.chain.is_some()
            && record.state == RunState::NeedsAuthority
            && terminal_live
        {
            return Err(RpcError::new(
                "precondition_unmet",
                format!("chain run {} still has a live terminal bound; kill it before aborting", p.run_id),
                format!(
                    "run `torcho kill {}` first, then `torcho decide {} abort --reason ... --basis ...`",
                    p.run_id, p.run_id
                ),
            ));
        }
        if event == Event::DecideRetry
            && record.chain.is_some()
            && record.parked_from == Some(RunState::Executing)
            && !terminal_live
        {
            return Err(RpcError::new(
                "precondition_unmet",
                format!("chain run {} has no live terminal to continue its current step", p.run_id),
                format!(
                    "kill and abort the remaining chain, or use `torcho decide {} abort --reason ... --basis ...`",
                    p.run_id
                ),
            ));
        }
        let mut observed = observed.clone();
        observed.no_live_terminal_bound = !terminal_live;
        crate::orchestration::run::transition::step(Some(&record), event, &observed)?;
        let terminal_facts = record.terminal.as_deref().and_then(|address| {
            st.reg.terminals.values().find(|t| t.address == address).map(|t| TerminalFacts {
                address: t.address.clone(),
                state: if t.is_live() { TerminalState::Live } else { TerminalState::Finished },
                pid: t.pid.unwrap_or(0),
                started_ms: t.created_ms,
                exit_code: t.exit_code,
                signal: t.signal,
            })
        });
        // An abort with no live terminal and a proven exit (or none) releases
        // the lease through the audited path before the record terminates:
        // pre-execution aborts, and the long-lived exit path (kill, then
        // abort from the killed park). An unproven exit keeps the legacy
        // fail-closed lease for a person to judge.
        let exit_proven = terminal_facts.as_ref().is_some_and(|f| f.exit_is_proven());
        let abort_releases_lease = event == Event::DecideAbort
            && matches!(record.state, RunState::Admitted | RunState::Blocked | RunState::NeedsAuthority)
            && (record.state != RunState::NeedsAuthority || exit_proven || terminal_facts.is_none());
        (record.lease_id, terminal_facts, abort_releases_lease)
    };
    // The abort releases the run's lease through the audited path before the
    // record terminates, mirroring the orphaned close.
    if abort_releases_lease && let Some(lease_id) = &lease_id {
        let req = crate::orchestration::leases::AuditedReleaseParams {
            lease_id: lease_id.clone(),
            action: "release",
            discretionary: false,
            reason: None,
            now_ms: now_ms(),
            owner_auth: None,
            run_decide: true,
        };
        match crate::orchestration::leases::release_audited_async(core, req, terminal_facts).await? {
            crate::orchestration::leases::ReleaseOutcome::Released => {}
            crate::orchestration::leases::ReleaseOutcome::Kept(reason) => {
                return Err(RpcError::new(
                    "write_lease_not_verified_released",
                    format!("lease for run {} was not released: {reason}", p.run_id),
                    "inspect `torcho lease list`",
                ));
            }
        }
    }
    let view = {
        let mut st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        let mut observed = observed.clone();
        observed.no_live_terminal_bound = record
            .terminal
            .as_deref()
            .is_none_or(|address| !st.reg.terminals.values().any(|t| t.address == address && t.is_live()));
        let draft = crate::orchestration::run::transition::step(Some(&record), event, &observed)?;
        let mut next = record;
        if event == Event::DecideRetry && crate::orchestration::run::transition::is_verification_park(&next) {
            next.evidence = Default::default();
            if next.chain.is_some() {
                if next.parked_from == Some(RunState::Settled) {
                    if let Some(evidence) =
                        next.chain.as_ref().and_then(|chain| chain.steps.last()).map(|step| step.evidence.clone())
                    {
                        next.evidence = crate::orchestration::run::Evidence {
                            recorded: true,
                            commit: evidence.commit,
                            recorded_ms: None,
                        };
                    }
                } else if let Some(step) = next.chain.as_mut().and_then(|chain| {
                    (chain.current < chain.steps.len())
                        .then_some(chain.current)
                        .and_then(|index| chain.steps.get_mut(index))
                }) {
                    step.evidence = Default::default();
                    step.outcomes.clear();
                    match step.state {
                        crate::orchestration::run::StepState::Failed => {
                            step.state = crate::orchestration::run::StepState::Verifying;
                        }
                        crate::orchestration::run::StepState::Active => {
                            step.prompt_sent_ms = None;
                        }
                        crate::orchestration::run::StepState::Verifying => {}
                        crate::orchestration::run::StepState::Pending
                        | crate::orchestration::run::StepState::Verified => {}
                    }
                }
            }
        }
        crate::orchestration::run::transition::apply_edge(&mut next, event, &draft, &observed);
        run_view(&st.orchestration.runs.put(next)?)
    };
    save(core).await?;
    if event == Event::DecideAbort {
        super::role_mount::remove_role_file(&core.paths.state, &p.run_id)?;
    }
    core.changed.notify_waiters();
    Ok(view)
}

pub(in crate::api) async fn run_report(core: Ctx<'_>, p: RunReportParams) -> Result<RunView, RpcError> {
    hydrate_run(core, &p.run_id, p.attempt)?;
    let status = match p.status.as_str() {
        "preserved" => crate::orchestration::run::ReportStatus::Preserved,
        "absent-confirmed" => crate::orchestration::run::ReportStatus::AbsentConfirmed,
        other => {
            return Err(RpcError::invalid_params(format!("status {other:?} is not preserved or absent-confirmed")));
        }
    };
    let view = {
        let mut st = core.lock();
        let mut record = get_run(&st, &p.run_id, p.attempt)?;
        if matches!(record.state, RunState::Reaped | RunState::Terminated) {
            return Err(RpcError::new(
                "report_not_disposed",
                "this run has finished its report window",
                "read the recorded disposition with torcho get",
            ));
        }
        if !crate::orchestration::identity::coordinator(core, p.coordinator_token.as_deref())
            && !crate::orchestration::identity::owns(
                &st.orchestration.leases,
                &record,
                p.capability_token.as_deref(),
                p.generation,
            )
        {
            return Err(crate::orchestration::roles::RoleRefusal {
                caller_role: Role::Worker,
                operation: Operation::ReportOwnAttempt.name(),
                holding_role: None,
            }
            .error());
        }
        crate::orchestration::run::verdict::record_report(
            &mut record,
            p.attempt,
            status,
            p.location.clone(),
            p.reason.clone(),
            p.basis.clone(),
        )?;
        let saved = st.orchestration.runs.put(record)?;
        run_view(&saved)
    };
    save(core).await?;
    Ok(view)
}

pub(in crate::api) async fn run_recover(core: Ctx<'_>, p: RunRecoverParams) -> Result<RecoverResult, RpcError> {
    hydrate_runs(core)?;
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::RunRecover,
    )?;
    let store = store(core);
    let result = if p.apply {
        let now = now_ms();
        let (mut report, pending) = {
            let mut st = core.lock();
            let state = &mut *st;
            let lines = crate::runtime::line_states(state);
            let facts = crate::orchestration::run::recover::Facts {
                terminals: &state.reg.terminals,
                workspaces: &state.orchestration.workspaces,
                lines: &lines,
                now_ms: now,
            };
            crate::orchestration::run::recover::plan_reconcile(
                &mut state.orchestration.runs,
                &state.orchestration.leases,
                &facts,
                &store,
                p.machine.as_deref(),
            )?
        };
        for item in pending {
            let release_result = match &item.lease_id {
                Some(lease_id) => {
                    let req = crate::orchestration::leases::AuditedReleaseParams {
                        lease_id: lease_id.clone(),
                        action: "release",
                        discretionary: false,
                        reason: None,
                        now_ms: now,
                        owner_auth: None,
                        run_decide: true,
                    };
                    crate::orchestration::leases::release_audited_async(core, req, item.terminal.clone())
                        .await
                        .and_then(|outcome| match outcome {
                            crate::orchestration::leases::ReleaseOutcome::Released => Ok(()),
                            crate::orchestration::leases::ReleaseOutcome::Kept(reason) => Err(RpcError::new(
                                "write_lease_not_verified_released",
                                format!("lease for run {} was not released: {reason}", item.run_id),
                                "inspect `torcho lease list`",
                            )),
                        })
                }
                None => Ok(()),
            };
            let mut st = core.lock();
            let state = &mut *st;
            crate::orchestration::run::recover::finish_orphaned(
                &mut state.orchestration.runs,
                &state.orchestration.workspaces,
                &mut report,
                item,
                release_result,
                now,
            )?;
        }
        report
    } else {
        let st = core.lock();
        let lines = crate::runtime::line_states(&st);
        let facts = crate::orchestration::run::recover::Facts {
            terminals: &st.reg.terminals,
            workspaces: &st.orchestration.workspaces,
            lines: &lines,
            now_ms: now_ms(),
        };
        let mut report = crate::orchestration::run::recover::Report::default();
        for record in st.orchestration.runs.runs.values() {
            if p.machine.as_deref().is_some_and(|m| record.machine.as_deref() != Some(m)) {
                continue;
            }
            let (class, detail) =
                crate::orchestration::run::recover::classify(record, &facts, &st.orchestration.leases);
            report.verdicts.push(crate::orchestration::run::recover::Verdict {
                run_id: record.run_id.clone(),
                attempt: record.attempt,
                class,
                detail,
                action: "plan only; run recover --apply to act".to_string(),
                changed: false,
            });
        }
        report
    };
    if p.apply {
        save(core).await?;
        core.changed.notify_waiters();
    }
    Ok(RecoverResult {
        changed: result.changed,
        verdicts: result
            .verdicts
            .iter()
            .map(|v| RecoverVerdictView {
                run_id: v.run_id.clone(),
                attempt: v.attempt,
                class: v.class.name().to_string(),
                detail: v.detail.clone(),
                action: v.action.clone(),
                changed: v.changed,
            })
            .collect(),
    })
}
