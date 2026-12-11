//! The three daemon hooks: the finish hook where a terminal's end is observed,
//! the parent-death cascade (which stays upstream's `notes::Job::Orphaned` and
//! `die_with_parent`, so this module only sets the spawn flag), and the startup
//! reconcile that runs once before admission resumes.

use crate::orchestration::leases::{self, TerminalFacts, TerminalState};
use crate::orchestration::run::parking;
use crate::orchestration::run::recover::{self, Facts, Report};
use crate::orchestration::run::transition::{self, Observed};
use crate::orchestration::run::verdict::{self, TerminalObservation};
use crate::orchestration::run::{Event, Panel, ParkCause, Run, State, Survival, Table};
use crate::rpc::RpcError;
use crate::terminals::Terminal;

/// The spawn flags a run's immutable lifecycle fields imply. `die_with_parent`
/// is the only termination path this change uses: the daemon's existing
/// orphan handling sends the signal, and this module never does.
pub struct SpawnFlags {
    pub die_with_parent: bool,
    pub outside_panel: bool,
}

pub fn spawn_flags(record: &Run) -> SpawnFlags {
    SpawnFlags {
        die_with_parent: record.survival == Survival::EphemeralParent,
        outside_panel: record.panel == Panel::NoPanel,
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Finish {
    Ignored,
    AlreadyObserved,
    Recorded,
    Settled,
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
        if record.state != State::Executing {
            return Ok(Finish::Recorded);
        }
        let observed = Observed { exit_observed: true, lease_held_for_run: true, now_ms, ..Observed::default() };
        transition::apply(runs, &record.run_id, record.attempt, Event::Settle, &observed)?;
        return Ok(Finish::Settled);
    }
    parking::park_run(runs, &record.run_id, record.attempt, Some(terminal), None, now_ms)?;
    let cause = parking::park_cause(&record, Some(terminal), None).unwrap_or(ParkCause::Other);
    Ok(Finish::Parked(cause))
}

/// The startup reconcile, run exactly once before admission resumes. The guard
/// is the whole point: a second call must not reclassify, because a run parked
/// by the first pass would be re-read as a fresh observation.
#[derive(Default)]
pub struct Startup {
    reconciled: bool,
}

impl Startup {
    pub fn admission_open(&self) -> bool {
        self.reconciled
    }

    pub fn reconcile_once(
        &mut self,
        runs: &mut Table,
        leases: &mut leases::Table,
        facts: &Facts<'_>,
        store: &leases::Store,
    ) -> Result<Option<Report>, RpcError> {
        if self.reconciled {
            return Ok(None);
        }
        let report = recover::reconcile(runs, leases, facts, store)?;
        self.reconciled = true;
        Ok(Some(report))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::{sample_record, with_lock};
    use crate::terminals::{NewTerminal, Registry};

    fn scratch() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("hc-hooks-{}", crate::platform::random_hex()));
        std::fs::create_dir_all(&dir).expect("scratch");
        dir
    }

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
            with_lock(|| step_terminate_refused(&parked)),
            "no automatic event reaches Terminated from the park, so no second termination path exists"
        );
    }

    fn record_run_id() -> String {
        sample_record(State::Executing).run_id
    }

    fn step_terminate_refused(record: &Run) -> bool {
        transition::step(Some(record), Event::Terminate, &Observed::default()).is_err()
    }

    #[test]
    fn spawn_flags_follow_survival_and_panel() {
        let mut ephemeral = sample_record(State::Admitted);
        ephemeral.survival = Survival::EphemeralParent;
        ephemeral.panel = Panel::NoPanel;
        let flags = spawn_flags(&ephemeral);
        assert!(flags.die_with_parent, "the delegated sub-agent dies with its parent");
        assert!(flags.outside_panel);
        let mut independent = sample_record(State::Admitted);
        independent.survival = Survival::Independent;
        independent.panel = Panel::Observe;
        let flags = spawn_flags(&independent);
        assert!(!flags.die_with_parent, "an independent run outlives its parent");
        assert!(!flags.outside_panel);
        assert_eq!(Panel::default(), Panel::NoPanel, "delegate offers no panelled default");
    }

    #[test]
    fn startup_reconcile_runs_once_before_admission() {
        let dir = scratch();
        let store = leases::Store::new(&dir);
        let mut runs = Table::default();
        let mut leases = leases::Table::default();
        let terminals = std::collections::BTreeMap::new();
        let workspaces = crate::orchestration::workspace::Table::default();
        let lines = std::collections::BTreeMap::new();
        let facts = Facts { terminals: &terminals, workspaces: &workspaces, lines: &lines, now_ms: 4000 };
        let mut startup = Startup::default();
        assert!(!startup.admission_open(), "admission waits for the reconcile");
        let first = startup.reconcile_once(&mut runs, &mut leases, &facts, &store).expect("reconcile runs");
        assert!(first.is_some());
        assert!(startup.admission_open(), "admission resumes after one pass");
        let before = serde_json::to_vec(&runs.snapshot()).expect("serializes");
        assert_eq!(
            with_lock(|| startup.reconcile_once(&mut runs, &mut leases, &facts, &store)).expect("second call"),
            None,
            "the reconcile does not run twice"
        );
        assert_eq!(serde_json::to_vec(&runs.snapshot()).expect("serializes"), before);
        std::fs::remove_dir_all(dir).expect("clean up");
    }
}
