//! The three daemon hooks: the finish hook where a terminal's end is observed,
//! the parent-death cascade (which stays upstream's `notes::Job::Orphaned` and
//! `die_with_parent`, so this module only sets the spawn flag). The startup
//! reconcile's once-per-boot guard lives in `orchestration::Tables`, beside the
//! records it covers.

use crate::orchestration::leases::{self, TerminalFacts, TerminalState};
use crate::orchestration::run::parking;
use crate::orchestration::run::transition::{self, Observed};
use crate::orchestration::run::verdict::{self, TerminalObservation};
use crate::orchestration::run::{Event, ParkCause, ParkKind, Run, State, Survival, Table};
use crate::rpc::RpcError;
use crate::terminals::Terminal;

/// The spawn flags a run's immutable lifecycle fields imply. `die_with_parent`
/// is the only termination path this change uses: the daemon's existing
/// orphan handling sends the signal, and this module never does.
pub struct SpawnFlags {
    pub die_with_parent: bool,
}

pub fn spawn_flags(record: &Run) -> SpawnFlags {
    SpawnFlags { die_with_parent: record.survival == Survival::EphemeralParent }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Finish {
    Ignored,
    AlreadyObserved,
    Recorded,
    Settled,
    OrphanedConverging { run_id: String, attempt: u32 },
    Parked(ParkCause),
}

fn lease_facts(terminal: &Terminal) -> TerminalFacts {
    TerminalFacts {
        address: terminal.address.clone(),
        state: if terminal.is_live() { TerminalState::Live } else { TerminalState::Finished },
        pid: terminal.pid.unwrap_or(0),
        started_ms: terminal.created_ms,
        exit_code: terminal.exit_code,
        signal: terminal.signal,
    }
}

/// Record one terminal finish against its run. Idempotent: the same terminal is
/// seen twice on some paths, and the second sighting finds the exit fact already
/// recorded and changes nothing.
pub fn observe_finish(
    runs: &mut Table,
    leases: &mut leases::Table,
    terminal: &Terminal,
    now_ms: u64,
) -> Result<Finish, RpcError> {
    let Some(record) = runs
        .runs
        .values()
        .find(|record| record.terminal.as_deref() == Some(terminal.address.as_str()) && !record.state.is_terminal())
        .cloned()
    else {
        return Ok(Finish::Ignored);
    };
    if record.last_exit.observed_ms.is_some() {
        return Ok(Finish::AlreadyObserved);
    }
    leases::classify_on_finish(leases, &lease_facts(terminal), now_ms);
    let observation = TerminalObservation::from_terminal(terminal);
    if observation.exit_proven {
        let mut next = record.clone();
        verdict::record_exit_fact(&mut next, &observation, now_ms);
        runs.put(next)?;
        if record.survival == Survival::EphemeralParent
            && record.parent_exited_ms.is_some()
            && !matches!(record.state, State::Settled | State::Verified | State::Reaped)
        {
            let exit_desc = match (terminal.exit_code, terminal.signal) {
                (Some(code), _) => format!("exit code {code}"),
                (_, Some(sig)) => format!("signal {sig}"),
                _ => "observed exit".to_string(),
            };
            let observed = Observed {
                park_kind: Some(ParkKind::Blocked),
                park_cause: Some(ParkCause::OrphanedObserved),
                park_detail: format!("orphaned_observed: parent exited and child finished with {exit_desc}"),
                park_release: parking::RELEASE_CONDITION.into(),
                now_ms,
                ..Observed::default()
            };
            transition::apply(runs, &record.run_id, record.attempt, Event::Park, &observed)?;
            return Ok(Finish::OrphanedConverging { run_id: record.run_id, attempt: record.attempt });
        }
        if record.state != State::Executing {
            return Ok(Finish::Recorded);
        }
        if record.chain.is_some() && record.chain_complete() {
            let observed =
                Observed { exit_observed: true, lease_held_for_run: true, now_ms, ..Observed::default() };
            transition::apply(runs, &record.run_id, record.attempt, Event::Settle, &observed)?;
            return Ok(Finish::Settled);
        }
        if let Some(chain) = &record.chain
            && !record.chain_complete()
            && observation.reason.as_deref() != Some("killed")
        {
            let verified = chain.steps.iter().filter(|step| {
                step.state == crate::orchestration::run::StepState::Verified
            }).count();
            let remaining = chain
                .steps
                .get(chain.current)
                .map(|step| step.task.leaf.clone())
                .unwrap_or_default();
            let observed = Observed {
                park_kind: Some(ParkKind::NeedsHuman),
                park_cause: Some(ParkCause::Other),
                park_detail: format!(
                    "chain_incomplete: program exited after {verified} of {} steps verified; remaining step {remaining}",
                    chain.steps.len()
                ),
                park_release: parking::RELEASE_CONDITION.into(),
                now_ms,
                ..Observed::default()
            };
            transition::apply(runs, &record.run_id, record.attempt, Event::Park, &observed)?;
            return Ok(Finish::Parked(ParkCause::Other));
        }
    }
    if observation.reason.as_deref() == Some("killed") {
        let exit_desc = match (terminal.exit_code, terminal.signal) {
            (Some(code), _) => format!("exit code {code}"),
            (_, Some(sig)) => format!("signal {sig}"),
            _ => "no exit code and no signal".to_string(),
        };
        let chain_detail = match &record.chain {
            Some(chain) if !record.chain_complete() => {
                let verified = chain.steps.iter().filter(|step| {
                    step.state == crate::orchestration::run::StepState::Verified
                }).count();
                format!("; chain incomplete: {verified}/{} steps verified", chain.steps.len())
            }
            _ => String::new(),
        };
        let observed = Observed {
            park_kind: Some(ParkKind::NeedsHuman),
            park_cause: Some(ParkCause::Other),
            park_detail: format!(
                "killed: terminal {} was killed before a normal exit with {exit_desc}{chain_detail}",
                terminal.address
            ),
            park_release: parking::RELEASE_CONDITION.into(),
            now_ms,
            ..Observed::default()
        };
        transition::apply(runs, &record.run_id, record.attempt, Event::Park, &observed)?;
        return Ok(Finish::Parked(ParkCause::Other));
    }
    if observation.exit_proven {
        let observed = Observed { exit_observed: true, lease_held_for_run: true, now_ms, ..Observed::default() };
        transition::apply(runs, &record.run_id, record.attempt, Event::Settle, &observed)?;
        return Ok(Finish::Settled);
    }
    parking::park_run(runs, &record.run_id, record.attempt, Some(terminal), None, now_ms)?;
    let cause = parking::park_cause(&record, Some(terminal), None).unwrap_or(ParkCause::Other);
    Ok(Finish::Parked(cause))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::{sample_record, with_lock};
    use crate::terminals::{NewTerminal, Registry};

    fn registry_with(address_target: &mut String) -> (Registry, u32) {
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("terminal");
        {
            let t = reg.terminals.get_mut(&id).expect("record");
            t.pid = Some(41);
            t.program_started_ms = Some(1500);
        }
        *address_target = reg.terminals[&id].address.clone();
        (reg, id)
    }

    fn held_lease(address: &str, id: &str) -> leases::Table {
        let mut table = leases::Table::default();
        table.leases.insert(
            id.to_string(),
            crate::orchestration::types::LeaseRecord {
                lease_id: id.into(),
                generation: 1,
                capability_digest: "00".repeat(32),
                workspace_id: "0123456789abcdef01234568".into(),
                path: "/tmp/worktree".into(),
                terminal: address.into(),
                pid: 41,
                started_ms: 1000,
                mode: crate::orchestration::types::LeaseMode::Write,
                created_ms: 1000,
                expires_ms: 8000,
                verification: crate::orchestration::types::Verification::Active,
                blocked: None,
            },
        );
        table
    }

    #[test]
    fn finish_hook_is_idempotent() {
        let mut address = String::new();
        let (mut reg, id) = registry_with(&mut address);
        let mut record = sample_record(State::Executing);
        record.terminal = Some(address.clone());
        let mut runs = Table::default();
        runs.put(record).expect("record");
        let mut leases = held_lease(&address, "0123456789abcdef01234567");
        reg.finish(id, Some(0), None, "exited", 2000);
        let terminal = reg.terminals[&id].clone();
        let first = with_lock(|| observe_finish(&mut runs, &mut leases, &terminal, 3000)).expect("first sighting");
        assert_eq!(first, Finish::Settled);
        let settled = runs.get(&record_run_id(), 1).expect("record");
        let exit = settled.last_exit.clone();
        assert_eq!(settled.state, State::Settled);
        assert_eq!(exit.code, Some(0));
        let before = serde_json::to_vec(&runs.snapshot()).expect("serializes");
        let second = with_lock(|| observe_finish(&mut runs, &mut leases, &terminal, 3500)).expect("second sighting");
        assert_eq!(second, Finish::AlreadyObserved, "the same terminal is seen twice on some paths");
        assert_eq!(serde_json::to_vec(&runs.snapshot()).expect("serializes"), before, "nothing is rewritten");
    }

    #[test]
    fn finish_hook_parks_and_keeps_the_lease_when_no_exit_is_observed() {
        let mut address = String::new();
        let (mut reg, id) = registry_with(&mut address);
        let mut record = sample_record(State::Executing);
        record.terminal = Some(address.clone());
        record.lease_id = Some("0123456789abcdef01234567".into());
        let mut runs = Table::default();
        runs.put(record).expect("record");
        let mut leases = held_lease(&address, "0123456789abcdef01234567");
        reg.finish(id, None, None, "holder_lost", 2000);
        let terminal = reg.terminals[&id].clone();
        let hook = with_lock(|| observe_finish(&mut runs, &mut leases, &terminal, 3000)).expect("hook runs");
        assert_eq!(hook, Finish::Parked(ParkCause::HolderLost));
        let parked = runs.get(&record_run_id(), 1).expect("record");
        assert_eq!(parked.state, State::NeedsHuman);
        assert_eq!(parked.park_reason.as_ref().expect("named").cause, ParkCause::HolderLost);
        assert_eq!(parked.last_exit.code, None, "no exit code is synthesized");
        assert_eq!(parked.last_exit.signal, None, "no signal is synthesized");
        let kept = leases.leases.get("0123456789abcdef01234567").expect("the lease is kept");
        assert_eq!(parked.lease_id.as_deref(), Some("0123456789abcdef01234567"));
        assert_eq!(
            kept.verification,
            crate::orchestration::types::Verification::Blocked,
            "the finish classified the lease and kept it"
        );
        assert!(kept.blocked.is_some(), "the lease names why it is blocked");
        assert!(
            with_lock(|| step_terminate_refused(parked)),
            "no automatic event reaches Terminated from the park, so no second termination path exists"
        );
    }

    #[test]
    fn a_force_killed_terminal_parks_and_never_settles_even_with_passing_acceptance() {
        let mut address = String::new();
        let (mut reg, id) = registry_with(&mut address);
        let mut record = sample_record(State::Executing);
        record.terminal = Some(address.clone());
        record.lease_id = Some("0123456789abcdef01234567".into());
        record.acceptance = vec!["true".into()];
        let mut runs = Table::default();
        runs.put(record).expect("record");
        let mut leases = held_lease(&address, "0123456789abcdef01234567");
        reg.finish(id, None, Some(15), "killed", 2000);
        let terminal = reg.terminals[&id].clone();
        let hook = with_lock(|| observe_finish(&mut runs, &mut leases, &terminal, 3000)).expect("hook runs");
        assert_eq!(hook, Finish::Parked(ParkCause::Other), "a killed terminal parks instead of settling");
        let parked = runs.get(&record_run_id(), 1).expect("record");
        assert_eq!(parked.state, State::NeedsHuman, "a killed terminal never settles");
        assert_eq!(parked.parked_from, Some(State::Executing));
        assert_eq!(parked.last_exit.signal, Some(15), "the observed signal is recorded, never synthesized");
        assert!(!parked.evidence.recorded, "no acceptance pass ever ran");
        let detail = parked.park_reason.as_ref().expect("named").detail.clone();
        assert!(detail.contains("killed"), "the park names the kill: {detail}");
        assert!(detail.contains("exit") && detail.contains("signal"), "the park names the observed fields: {detail}");
        assert_eq!(
            transition::legal_next_for(parked),
            vec![Event::DecideAccept, Event::DecideRetry, Event::DecideAbort],
            "no automatic event reaches Settled or Verified from the park"
        );
    }

    fn record_run_id() -> String {
        sample_record(State::Executing).run_id
    }

    fn step_terminate_refused(record: &Run) -> bool {
        transition::step(Some(record), Event::Terminate, &Observed::default()).is_err()
    }

    #[test]
    fn spawn_flags_follow_survival() {
        let mut ephemeral = sample_record(State::Admitted);
        ephemeral.survival = Survival::EphemeralParent;
        let flags = spawn_flags(&ephemeral);
        assert!(flags.die_with_parent, "the delegated sub-agent dies with its parent");
        let mut independent = sample_record(State::Admitted);
        independent.survival = Survival::Independent;
        let flags = spawn_flags(&independent);
        assert!(!flags.die_with_parent, "an independent run outlives its parent");
    }

    #[test]
    fn parent_exited_ephemeral_child_proven_exit_parks_orphaned_without_settling() {
        let mut address = String::new();
        let (mut reg, id) = registry_with(&mut address);
        let mut record = sample_record(State::Executing);
        record.terminal = Some(address.clone());
        record.survival = Survival::EphemeralParent;
        record.parent_terminal = Some("t1".into());
        record.parent_exited_ms = Some(1900);
        record.lease_id = Some("0123456789abcdef01234567".into());
        let mut runs = Table::default();
        runs.put(record.clone()).expect("record");
        let mut leases = held_lease(&address, "0123456789abcdef01234567");
        reg.finish(id, None, Some(15), "killed", 2000);
        let terminal = reg.terminals[&id].clone();

        let hook = with_lock(|| observe_finish(&mut runs, &mut leases, &terminal, 2100)).expect("hook");
        assert_eq!(hook, Finish::OrphanedConverging { run_id: record.run_id.clone(), attempt: 1 });
        let parked = runs.get(&record.run_id, 1).expect("parked");
        assert_eq!(parked.state, State::Blocked, "skips Settled and parks Blocked(OrphanedObserved)");
        assert_eq!(parked.park_reason.as_ref().expect("reason").cause, ParkCause::OrphanedObserved);
        assert_eq!(parked.last_exit.signal, Some(15));
        assert_eq!(
            leases.leases["0123456789abcdef01234567"].verification,
            crate::orchestration::types::Verification::Stale
        );
    }

    #[test]
    fn parent_exited_holder_lost_stays_needs_human_with_blocked_lease() {
        let mut address = String::new();
        let (mut reg, id) = registry_with(&mut address);
        let mut record = sample_record(State::Executing);
        record.terminal = Some(address.clone());
        record.survival = Survival::EphemeralParent;
        record.parent_terminal = Some("t1".into());
        record.parent_exited_ms = Some(1900);
        record.lease_id = Some("0123456789abcdef01234567".into());
        let mut runs = Table::default();
        runs.put(record.clone()).expect("record");
        let mut leases = held_lease(&address, "0123456789abcdef01234567");
        reg.finish(id, None, None, "holder_lost", 2000);
        let terminal = reg.terminals[&id].clone();

        let hook = with_lock(|| observe_finish(&mut runs, &mut leases, &terminal, 2100)).expect("hook");
        assert_eq!(hook, Finish::Parked(ParkCause::HolderLost));
        let parked = runs.get(&record.run_id, 1).expect("parked");
        assert_eq!(parked.state, State::NeedsHuman);
        assert_eq!(
            leases.leases["0123456789abcdef01234567"].verification,
            crate::orchestration::types::Verification::Blocked
        );
    }

    #[test]
    fn independent_child_settles_normally_after_parent_exit() {
        let mut address = String::new();
        let (mut reg, id) = registry_with(&mut address);
        let mut record = sample_record(State::Executing);
        record.terminal = Some(address.clone());
        record.survival = Survival::Independent;
        record.parent_terminal = Some("t1".into());
        record.parent_exited_ms = Some(1900);
        let mut runs = Table::default();
        runs.put(record.clone()).expect("record");
        let mut leases = held_lease(&address, "0123456789abcdef01234567");
        reg.finish(id, Some(0), None, "exited", 2000);
        let terminal = reg.terminals[&id].clone();

        let hook = with_lock(|| observe_finish(&mut runs, &mut leases, &terminal, 2100)).expect("hook");
        assert_eq!(hook, Finish::Settled);
        assert_eq!(runs.get(&record.run_id, 1).expect("settled").state, State::Settled);
    }
}
