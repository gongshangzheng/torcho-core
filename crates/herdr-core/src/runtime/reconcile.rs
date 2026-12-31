use super::*;

impl Core {
    /// Hand one observed finish to the run side. The caller holds the state lock,
    /// and nothing here touches disk: the run and lease tables only mark
    /// themselves dirty for the ordered writer, and report file persistence is
    /// dispatched off-lock through `notes::Job::PersistReport`.
    pub(crate) fn advance_handoff_after_source_exit(&self, st: &mut State, id: &str) {
        use crate::orchestration::handoff::HandoffPhase;
        let Some(transaction) = st.orchestration.core.state().handoffs.get(id).cloned() else {
            return;
        };
        if !matches!(transaction.record.phase, HandoffPhase::Requested | HandoffPhase::Compacting) {
            return;
        }
        let request = transaction.record.request;
        let Some(node_uuid) = request.node_uuid.as_deref() else {
            return;
        };
        let Some(source_agent_uuid) = request.source_agent_uuid.as_deref() else {
            return;
        };
        if let Err(error) = st.orchestration.core.tx_handoff_source_exited(id, node_uuid, transaction.attempt) {
            let _ = writeln!(io::stderr(), "core: cannot record handoff source exit: {}", error.message);
            return;
        }
        if let Err(error) = st.orchestration.save_core_state() {
            let _ = writeln!(io::stderr(), "core: cannot persist handoff source exit: {}", error.message);
            return;
        }
        let revisions = (
            st.orchestration.core.state().nodes.get(node_uuid).map(|node| node.revision),
            st.orchestration.core.state().agents.get(source_agent_uuid).map(|agent| agent.revision),
        );
        let (Some(node_revision), Some(source_revision)) = revisions else {
            return;
        };
        if let Err(error) = st.orchestration.core.tx_handoff_release(id, node_revision, source_revision) {
            let _ = writeln!(io::stderr(), "core: cannot release handoff: {}", error.message);
            return;
        }
        if let Err(error) = st.orchestration.save_core_state() {
            let _ = writeln!(io::stderr(), "core: cannot persist handoff release: {}", error.message);
        }
    }

    pub(super) fn observe_handoff_exit(&self, st: &mut State, address: &str) {
        use crate::orchestration::handoff::HandoffPhase;
        let awaiting: Vec<String> = st
            .orchestration
            .core
            .state()
            .handoffs
            .iter()
            .filter(|(_, h)| matches!(h.record.phase, HandoffPhase::Requested | HandoffPhase::Compacting))
            .filter(|(_, h)| {
                h.record
                    .request
                    .source_agent_uuid
                    .as_deref()
                    .and_then(|source| st.orchestration.core.state().agents.get(source))
                    .and_then(|agent| agent.terminal_address.as_deref())
                    == Some(address)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in awaiting {
            self.advance_handoff_after_source_exit(st, &id);
        }
    }

    pub(crate) fn recover_absent_compacting_handoff(&self, st: &mut State, id: &str, source_agent_uuid: &str) -> bool {
        use crate::orchestration::handoff::{HandoffMode, HandoffPhase};
        use crate::orchestration::session_ops::{Budget, CompactOutcome, fallback_summary};
        let valid = st.orchestration.core.state().handoffs.get(id).is_some_and(|h| {
            h.record.request.mode == HandoffMode::Compact && h.record.phase == HandoffPhase::Compacting
        });
        if !valid {
            return false;
        }
        let summary = st
            .orchestration
            .core
            .runs()
            .values()
            .filter(|run| run.agent_uuid == source_agent_uuid)
            .max_by_key(|run| run.attempt)
            .and_then(|run| fallback_summary(run, Budget::new(None)));
        let (outcome, text) = match summary.as_deref() {
            Some(text) => (CompactOutcome::FallbackSummary, Some(text)),
            None => (CompactOutcome::Unavailable, None),
        };
        if let Err(error) = st.orchestration.core.tx_handoff_compact_outcome(id, outcome, text) {
            let _ = writeln!(io::stderr(), "core: cannot record compact fallback for {id}: {}", error.message);
            return false;
        }
        if let Err(error) = st.orchestration.save_core_state() {
            let _ = writeln!(io::stderr(), "core: cannot persist compact fallback for {id}: {}", error.message);
            return false;
        }
        if outcome == CompactOutcome::FallbackSummary {
            self.advance_handoff_after_source_exit(st, id);
        }
        true
    }

    pub(super) fn reconcile_handoffs_at_startup(&self) {
        use crate::orchestration::core_store::{HandoffLaunchObservation, HandoffLaunchRecovery, HandoffLaunchState};
        use crate::orchestration::handoff::{HandoffMode, HandoffPhase};
        let mut st = self.lock();
        let pending: Vec<(String, String, u32, Option<String>)> = st
            .orchestration
            .core
            .state()
            .handoffs
            .iter()
            .filter(|(_, h)| {
                h.record.phase == HandoffPhase::Admitted
                    && h.record.request.mode != HandoffMode::Portable
                    && matches!(
                        h.launch_state,
                        Some(HandoffLaunchState::PendingStart | HandoffLaunchState::LaunchAmbiguous)
                    )
            })
            .filter_map(|(id, h)| {
                h.record
                    .request
                    .node_uuid
                    .clone()
                    .map(|node_uuid| (id.clone(), node_uuid, h.attempt, h.reserved_terminal_id.clone()))
            })
            .collect();
        let pending_compacting: Vec<(String, Option<String>, Option<String>)> = st
            .orchestration
            .core
            .state()
            .handoffs
            .iter()
            .filter(|(_, h)| {
                h.record.request.mode == HandoffMode::Compact && h.record.phase == HandoffPhase::Compacting
            })
            .map(|(id, h)| {
                let source_agent_uuid = h.record.request.source_agent_uuid.clone();
                let source_address = source_agent_uuid
                    .as_deref()
                    .and_then(|source| st.orchestration.core.state().agents.get(source))
                    .and_then(|agent| agent.terminal_address.clone());
                (id.clone(), source_agent_uuid, source_address)
            })
            .collect();
        if pending.is_empty() && pending_compacting.is_empty() {
            return;
        }
        let mut changed = false;
        for (id, node_uuid, attempt, reserved) in pending {
            let observation = reserved
                .as_deref()
                .map(|address| handoff_launch_observation(&st, address))
                .unwrap_or(HandoffLaunchObservation::Unknown);
            match st.orchestration.core.reconcile_handoff_launch(&id, observation) {
                Ok(HandoffLaunchRecovery::AdoptExisting) => {
                    match st.orchestration.core.tx_handoff_finish(&id, &node_uuid, attempt, true) {
                        Ok(()) => changed = true,
                        Err(error) => {
                            let _ = writeln!(io::stderr(), "core: cannot adopt handoff launch: {}", error.message);
                        }
                    }
                }
                Ok(HandoffLaunchRecovery::SafeToRetryAfterFail) => {
                    match st.orchestration.core.tx_handoff_finish(&id, &node_uuid, attempt, false) {
                        Ok(()) => changed = true,
                        Err(error) => {
                            let _ = writeln!(io::stderr(), "core: cannot fail handoff launch: {}", error.message);
                        }
                    }
                }
                Ok(HandoffLaunchRecovery::NoAction | HandoffLaunchRecovery::KeepAmbiguousBarrier) => {}
                Err(error) => {
                    let _ = writeln!(io::stderr(), "core: cannot reconcile handoff launch: {}", error.message);
                }
            }
        }
        if changed && let Err(error) = st.orchestration.save_core_state() {
            let _ = writeln!(io::stderr(), "core: cannot persist handoff launch recovery: {}", error.message);
        }
        for (id, source_agent_uuid, source_address) in pending_compacting {
            let observation = source_address
                .as_deref()
                .map(|address| handoff_launch_observation(&st, address))
                .unwrap_or(HandoffLaunchObservation::Unknown);
            match observation {
                HandoffLaunchObservation::Live => {
                    let _ = self.jobs.send(crate::notes::Job::RecoverCompactingHandoff { handoff_id: id });
                }
                HandoffLaunchObservation::Absent => {
                    if let Some(source_agent_uuid) = source_agent_uuid.as_deref() {
                        self.recover_absent_compacting_handoff(&mut st, &id, source_agent_uuid);
                    } else {
                        let _ = writeln!(
                            io::stderr(),
                            "core: keeping compacting handoff {id} barrier: source agent missing"
                        );
                    }
                }
                HandoffLaunchObservation::Unknown => {
                    let _ = writeln!(
                        io::stderr(),
                        "core: keeping compacting handoff {id} barrier: source liveness unknown"
                    );
                }
            }
        }
    }

    pub(super) fn reconcile_batch_launches_at_startup(&self) {
        use crate::orchestration::batch::{BatchItemState, BatchScopeKey};
        use crate::orchestration::core_store::HandoffLaunchObservation;
        let mut st = self.lock();
        let pending: Vec<(BatchScopeKey, String, Option<u32>, String)> = st
            .orchestration
            .core
            .state()
            .batches
            .records
            .values()
            .flat_map(|record| {
                record.items.iter().filter_map(|item| {
                    if item.state != BatchItemState::Unknown {
                        return None;
                    }
                    item.reserved_terminal_id.clone().and_then(|address| {
                        item.node_uuid.clone().map(|node| (record.scope.clone(), node, item.attempt, address))
                    })
                })
            })
            .collect();
        if pending.is_empty() {
            return;
        }
        let mut changed = false;
        for (scope, node_uuid, attempt, address) in pending {
            let mut outcome = match handoff_launch_observation(&st, &address) {
                HandoffLaunchObservation::Live => BatchItemState::Started,
                HandoffLaunchObservation::Absent => BatchItemState::Failed,
                HandoffLaunchObservation::Unknown => BatchItemState::Unknown,
            };
            let mut reason = match outcome {
                BatchItemState::Started => None,
                BatchItemState::Failed => {
                    Some("reserved terminal confirmed absent during startup reconciliation".to_string())
                }
                BatchItemState::Unknown => {
                    Some("reserved terminal outcome remains unknown after startup reconciliation".to_string())
                }
                BatchItemState::Pending => unreachable!("startup observation never yields pending"),
            };
            if outcome == BatchItemState::Started
                && let Some(attempt) = attempt
            {
                let parent_terminal = crate::terminals::parse_id(&address)
                    .and_then(|id| st.reg.terminals.get(&id).and_then(|terminal| terminal.parent.clone()));
                if let Err(error) = st.orchestration.core.tx_batch_launch_started(
                    &scope,
                    &node_uuid,
                    attempt,
                    &address,
                    parent_terminal.as_deref(),
                    now_ms(),
                ) {
                    eprintln!("core: cannot bind reconciled batch launch: {}", error.message);
                    outcome = BatchItemState::Unknown;
                    reason = Some(format!("terminal launch binding failed: {}", error.message));
                }
            }
            match st.orchestration.core.tx_batch_launch_finish(&scope, &node_uuid, outcome, attempt, reason, now_ms()) {
                Ok(_) => changed = true,
                Err(error) => {
                    let _ = writeln!(io::stderr(), "core: cannot reconcile batch launch: {}", error.message);
                }
            }
        }
        if changed && let Err(error) = st.orchestration.save_core_state() {
            let _ = writeln!(io::stderr(), "core: cannot persist batch launch recovery: {}", error.message);
        }
    }

    pub(super) fn observe_run_finish(&self, st: &mut State, id: u32) {
        let Some(terminal) = st.reg.terminals.get(&id).cloned() else { return };
        let batch_output = self.screen_text(st, id);
        let token_file = std::fs::read_to_string(self.paths.config.join("torcho/coordinator.token"))
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let token_env = std::env::var("TORCHO_COORDINATOR_TOKEN").ok().filter(|s| !s.trim().is_empty());
        let restart_env: Vec<String> = terminal.restart_env.values().cloned().collect();
        let command_env = st.command_env_secrets.remove(&id).unwrap_or_default();
        let secrets: Vec<&str> = [token_file.as_deref(), token_env.as_deref()]
            .into_iter()
            .flatten()
            .chain(restart_env.iter().map(String::as_str))
            .chain(command_env.iter().map(String::as_str))
            .collect();
        let batch_actions = crate::orchestration::batch_finish::observe_terminal_finish_with_secrets(
            st,
            &terminal,
            batch_output,
            now_ms(),
            &secrets,
        );
        for job in batch_actions.verify {
            let _ = self.jobs.send(crate::notes::Job::VerifyBatchNode {
                scope: job.scope,
                node_uuid: job.node_uuid,
                workspace_path: job.workspace_path,
            });
        }
        for (scope, agent_uuid) in batch_actions.promote {
            let _ = self.jobs.send(crate::notes::Job::PromoteQueuedBatchNode { scope, agent_uuid });
        }
        let orchestration = &mut st.orchestration;
        let recorded = crate::orchestration::run::hooks::observe_finish_in(
            &mut orchestration.core,
            &orchestration.workspaces,
            &terminal,
            now_ms(),
        );
        match recorded {
            Ok(crate::orchestration::run::hooks::Finish::Ignored)
            | Ok(crate::orchestration::run::hooks::Finish::AlreadyObserved) => return,
            Ok(crate::orchestration::run::hooks::Finish::Verifying)
            | Ok(crate::orchestration::run::hooks::Finish::Recorded) => {
                let candidates: Vec<(String, u32)> = st
                    .orchestration
                    .core
                    .runs()
                    .values()
                    .filter(|r| {
                        r.terminal.as_deref() == Some(terminal.address.as_str())
                            && !st.orchestration.core.run_state(r).is_terminal()
                            && r.report.status != crate::orchestration::run::ReportStatus::Preserved
                            && r.report.status != crate::orchestration::run::ReportStatus::AbsentConfirmed
                    })
                    .map(|r| (r.run_id.clone(), r.attempt))
                    .collect();
                match candidates.as_slice() {
                    [] => {}
                    [(run_id, attempt)] => {
                        let captured = crate::orchestration::report::trailing_in_state(self, st, &terminal);
                        let _ = self.jobs.send(crate::notes::Job::PersistReport {
                            run_id: run_id.clone(),
                            attempt: *attempt,
                            captured,
                        });
                    }
                    _ => {
                        let _ = writeln!(
                            io::stderr(),
                            "core: multiple non-terminal runs share terminal {}; report disposition stays unknown",
                            terminal.address
                        );
                    }
                }
            }
            Ok(crate::orchestration::run::hooks::Finish::OrphanedConverging { run_id, attempt }) => {
                let captured = crate::orchestration::report::trailing_in_state(self, st, &terminal);
                let _ = self.jobs.send(crate::notes::Job::ConvergeOrphan { run_id, attempt, captured });
            }
            Ok(crate::orchestration::run::hooks::Finish::Waiting(_)) => {}
            Err(e) => {
                let _ = writeln!(io::stderr(), "core: cannot record a run finish: {}", e.message);
            }
        }
        crate::orchestration::docs::publish(self, st);
    }

    /// Reconcile the runs the daemon just learned something about: the whole
    /// layer once at startup, or one machine's runs when its line settles. The
    /// once-per-boot guard lives in the orchestration tables.
    pub(crate) fn reconcile_runs(&self, st: &mut State, machine: Option<&str>) {
        let terminals = st.reg.terminals.clone();
        let lines = line_states(st);
        let barrier = crate::orchestration::barrier::Barrier::new(&self.paths.state.join(crate::orchestration::DIR));
        let now = now_ms();
        let reconciled = match machine {
            None => st
                .orchestration
                .reconcile_runs_once(&terminals, &lines, &barrier, now)
                .map(|report| report.map(|r| r.verdicts.len())),
            Some(machine) => st
                .orchestration
                .reconcile_runs_on(machine, &terminals, &lines, &barrier, now)
                .map(|report| Some(report.verdicts.len())),
        };
        match reconciled {
            Ok(Some(count)) => {
                let where_ = machine.unwrap_or("startup");
                let _ = writeln!(io::stderr(), "core: reconciled {count} run records ({where_})");
                if count > 0 {
                    crate::orchestration::docs::publish(self, st);
                }
            }
            Ok(None) => {}
            Err(e) => {
                let _ = writeln!(io::stderr(), "core: cannot reconcile run records: {}", e.message);
            }
        }
        st.orchestration.save_dirty();
        self.changed.notify_waiters();
    }
}
