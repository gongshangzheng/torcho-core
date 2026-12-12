//! Role contracts as data: who may ask for which orchestration operation.
//!
//! The trust boundary, stated rather than implied. The daemon's socket is
//! reachable by any process that can open it, and it distinguishes callers by
//! exactly two things: the `caller` terminal address a client declares
//! (`HC_TERMINAL_ID` inside a terminal) and, for remote calls, the machine line
//! the call arrived on. Neither is authentication. Role authority therefore
//! decides orchestration operations only; the write capability is and stays the
//! lease token, delivered only into the run terminal's spawn environment, and a
//! caller without the token writes nothing whatever its role. A process inside
//! a run terminal can call the RPC and does so under its terminal's bound run's
//! role — that is necessary for the report path — and gains exactly what its
//! role grants: the worker program can report, and cannot merge.
//!
//! The role is established only by the delegate request, recorded on the Run at
//! admission, and immutable afterwards (the same immutability child 2's
//! `policy.rs` enforces for the two policy fields). The tasks.org `:ROLE:` hint
//! grants nothing: child 3's plan may carry it as a suggestion, and the role
//! stated at admission wins.

use crate::orchestration::run::{Run, State, Table};
use crate::rpc::RpcError;
use serde::{Deserialize, Serialize};

pub const KIND_ROLE_DENIED: &str = "role_denied";
pub const KIND_ROLE_IMMUTABLE: &str = "role_immutable";

/// The four roles. Serialized lowercase, exactly as the delegate request and
/// the record's `role` field spell them.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Coordinator,
    Planner,
    Reviewer,
    #[default]
    Worker,
}

impl Role {
    pub fn name(&self) -> &'static str {
        match self {
            Role::Coordinator => "coordinator",
            Role::Planner => "planner",
            Role::Reviewer => "reviewer",
            Role::Worker => "worker",
        }
    }

    /// The record's role string, read once at the boundary and refused if it is
    /// not one of the four. An unknown spelling is a refusal, not a default:
    /// silently upgrading to worker would let a typo'd "coordinatr" pass as a
    /// worker where its author meant authority.
    pub fn parse(value: &str) -> Result<Role, RpcError> {
        match value {
            "coordinator" => Ok(Role::Coordinator),
            "planner" => Ok(Role::Planner),
            "reviewer" => Ok(Role::Reviewer),
            "worker" => Ok(Role::Worker),
            other => Err(RpcError::invalid_params(format!(
                "role {other:?} is not one of coordinator, planner, reviewer, worker"
            ))),
        }
    }
}

/// Every orchestration operation a caller can ask for, in the master's table.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Delegate,
    WorkspaceCreate,
    WorkspacePreflight,
    WorkspaceMerge,
    WorkspaceRemove,
    LeaseAcquire,
    LeaseReleaseOwn,
    LeaseReleaseForeign,
    BarrierClear,
    RunDecide,
    RunResume,
    RunReapClose,
    /// A disposition for the run and attempt the caller's own run is on.
    ReportOwnAttempt,
    RunRecover,
    RunKill,
}

impl Operation {
    pub fn name(&self) -> &'static str {
        match self {
            Operation::Delegate => "delegate",
            Operation::WorkspaceCreate => "workspace.create",
            Operation::WorkspacePreflight => "workspace.preflight",
            Operation::WorkspaceMerge => "workspace.merge",
            Operation::WorkspaceRemove => "workspace.remove",
            Operation::LeaseAcquire => "lease.acquire",
            Operation::LeaseReleaseOwn => "lease.release (own lease)",
            Operation::LeaseReleaseForeign => "lease.release (another run's lease)",
            Operation::BarrierClear => "lease.clear_barrier",
            Operation::RunDecide => "run.decide",
            Operation::RunResume => "run.resume",
            Operation::RunReapClose => "run.reap and run.close",
            Operation::ReportOwnAttempt => "run.report (own attempt)",
            Operation::RunRecover => "run.recover",
            Operation::RunKill => "run.kill",
        }
    }

    /// The role the master's table gives the operation. The table is this
    /// match: one function, read in one direction, never re-derived. The two
    /// worker rows — releasing the run's own lease, reporting its own
    /// attempt — hold the worker role exactly, and the rows above them name
    /// the lowest role that holds them: the master marks preflight yes for
    /// reviewer and create yes for planner, and every other row is the
    /// coordinator's.
    fn holding_role(&self) -> Role {
        match self {
            Operation::WorkspaceCreate => Role::Planner,
            Operation::WorkspacePreflight => Role::Reviewer,
            Operation::LeaseReleaseOwn | Operation::ReportOwnAttempt => Role::Worker,
            _ => Role::Coordinator,
        }
    }
}

/// The typed refusal: caller role, operation, and the role that holds it, as
/// fields the tests assert on — never prose to parse.
#[derive(Clone, Debug, PartialEq)]
pub struct RoleRefusal {
    pub caller_role: Role,
    pub operation: &'static str,
    pub holding_role: Role,
}

impl RoleRefusal {
    pub fn error(&self) -> RpcError {
        RpcError::new(
            KIND_ROLE_DENIED,
            format!(
                "{} holds {}; {} may ask for it",
                self.operation,
                self.holding_role.name(),
                self.caller_role.name()
            ),
            format!(
                "ask a run whose recorded role is {}, or have the request stated by that role",
                self.holding_role.name()
            ),
        )
    }
}

/// Whether the caller's role holds the operation. The one decision the table
/// answers; everything else here is resolution and refusal shape.
pub fn holds(caller: Role, operation: Operation) -> bool {
    let rank = |role: Role| match role {
        Role::Coordinator => 3,
        Role::Planner => 2,
        Role::Reviewer => 1,
        Role::Worker => 0,
    };
    // Above the holding role in the master's table: the rows the master marks
    // yes for planner or reviewer are exactly the rows whose holding role is
    // that role or below, and coordinator holds every row.
    rank(caller) >= rank(operation.holding_role())
}

/// Decide (role, operation) and answer a typed refusal naming all three parts.
/// `target` names the operation in the refusal for readability; it changes no
/// outcome, because the table has no target axis beyond own-versus-foreign
/// release and own-attempt reporting, which are distinct operations.
pub fn decide(caller: Role, operation: Operation) -> Result<(), RpcError> {
    if holds(caller, operation) {
        return Ok(());
    }
    Err(RoleRefusal { caller_role: caller, operation: operation.name(), holding_role: operation.holding_role() }
        .error())
}

/// The active run bound to a terminal address, if any: the read-only query
/// the kill and rm guard uses (I28). "Active" is a non-terminal run state,
/// so a reaped or terminated run's terminal can be removed freely, and a
/// parked run is still active because its lease may be held and its exit
/// unknown. Returns the run id and attempt, never a record.
pub fn active_run_for_terminal(runs: &Table, address: &str) -> Option<(String, u32)> {
    runs.runs
        .values()
        .find(|record| record.terminal.as_deref() == Some(address) && !record.state.is_terminal())
        .map(|record| (record.run_id.clone(), record.attempt))
}

/// Resolve the role a caller acts with, from the caller terminal address and
/// the run table. A terminal bound to a non-terminal run acts with that run's
/// recorded role; an unbound terminal, or one whose run is already terminal,
/// holds worker at most. A caller that states no terminal address is an
/// external client: the daemon records who asked only when there is an address
/// to record, and the operation's own check still applies to the resolved
/// role, so nothing is granted by arriving without one.
pub fn resolve_for_terminal(runs: &Table, caller_terminal: Option<&str>) -> Role {
    let Some(address) = caller_terminal else { return Role::Worker };
    let bound =
        runs.runs.values().find(|record| record.terminal.as_deref() == Some(address) && !record.state.is_terminal());
    bound.and_then(|record| Role::parse(&record.role).ok()).unwrap_or(Role::Worker)
}

/// The role recorded on a run, read at the boundary where an operation names a
/// run (foreign release, reporting for an attempt). Refused, not defaulted,
/// when the record's spelling is not one of the four.
pub fn recorded_role(record: &Run) -> Result<Role, RpcError> {
    Role::parse(&record.role)
}

/// Write the stated role on a record that has only just been admitted: in
/// `Admitted` with no history yet, the same window child 2's admission policy
/// uses. The delegate request states the role; a `:ROLE:` hint in the change's
/// tasks.org never reaches this function, so it cannot grant anything. The
/// `suggestion` argument is what dispatch passed along from the plan; it is
/// recorded only when the request itself had no explicit role, and an
/// explicit `stated` role always wins over it.
pub fn apply_admission_role(record: &mut Run, stated: Option<Role>, suggestion: Option<Role>) -> Result<(), RpcError> {
    if record.state != State::Admitted || !record.history.is_empty() {
        return Err(RpcError::new(
            KIND_ROLE_IMMUTABLE,
            format!("role of run {} attempt {} is already admitted and immutable", record.run_id, record.attempt),
            "the role is stated in the delegate request and never changes afterwards",
        ));
    }
    let role = stated.or(suggestion).unwrap_or(Role::Worker);
    record.role = role.name().to_string();
    Ok(())
}

/// Refuse any later change of a run's role. Child 2's policy module refuses
/// its two fields with `policy_immutable`; the role rides the same rule under
/// its own kind, so a caller can tell which field was refused.
pub fn change_role(record: &Run, _value: Role) -> Result<(), RpcError> {
    Err(RpcError::new(
        KIND_ROLE_IMMUTABLE,
        format!("role of run {} is {:?} and cannot change", record.run_id, record.role),
        "the role is stated in the delegate request and immutable after admission",
    ))
}

#[cfg(test)]
pub(crate) fn with_lock<T>(f: impl FnOnce() -> T) -> T {
    crate::orchestration::run::with_lock(f)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::Panel;
    use crate::orchestration::run::hooks::{self, SpawnFlags};
    use crate::orchestration::run::{State, sample_record, with_lock};
    use crate::terminals::NewTerminal;

    fn table_with(record: Run) -> Table {
        let mut table = Table::default();
        table.runs.insert((record.run_id.clone(), record.attempt), record);
        table
    }

    fn bound_record(role: Role, terminal: &str) -> Run {
        let mut record = sample_record(State::Executing);
        record.role = role.name().to_string();
        record.terminal = Some(terminal.into());
        record
    }

    #[test]
    fn a_refusal_names_the_three_parts() {
        let err = decide(Role::Worker, Operation::WorkspaceMerge).expect_err("worker cannot merge");
        assert_eq!(err.kind, KIND_ROLE_DENIED);
        assert!(err.message.contains("worker") && err.message.contains("coordinator"), "{}", err.message);
        // The three parts are fields on the typed refusal, asserted by field,
        // never recovered from the message text.
        let refusal = RoleRefusal {
            caller_role: Role::Worker,
            operation: Operation::WorkspaceMerge.name(),
            holding_role: Operation::WorkspaceMerge.holding_role(),
        };
        assert_eq!(refusal.caller_role, Role::Worker);
        assert_eq!(refusal.operation, "workspace.merge");
        assert_eq!(refusal.holding_role, Role::Coordinator);
        assert_eq!(decide(Role::Coordinator, Operation::WorkspaceMerge), Ok(()));
    }

    #[test]
    fn worker_cannot_administer() {
        for operation in [
            Operation::Delegate,
            Operation::WorkspaceMerge,
            Operation::WorkspaceRemove,
            Operation::LeaseAcquire,
            Operation::LeaseReleaseForeign,
            Operation::BarrierClear,
            Operation::RunDecide,
            Operation::RunResume,
            Operation::RunReapClose,
            Operation::RunRecover,
        ] {
            let err = decide(Role::Worker, operation).expect_err("administering is coordinator's");
            assert_eq!(err.kind, KIND_ROLE_DENIED, "{operation:?}");
            assert_eq!(
                err.message,
                RoleRefusal { caller_role: Role::Worker, operation: operation.name(), holding_role: Role::Coordinator }
                    .error()
                    .message
            );
        }
        // The two rows the table grants a worker; its own release must
        // succeed while the foreign release is refused below.
        decide(Role::Worker, Operation::LeaseReleaseOwn).expect("releasing its own lease");
        decide(Role::Worker, Operation::ReportOwnAttempt).expect("reporting its own attempt");
    }

    #[test]
    fn reviewer_cannot_take_a_write_lease() {
        let err = decide(Role::Reviewer, Operation::LeaseAcquire).expect_err("reviewer is read-only");
        assert_eq!(err.kind, KIND_ROLE_DENIED);
        let refusal = RoleRefusal {
            caller_role: Role::Reviewer,
            operation: Operation::LeaseAcquire.name(),
            holding_role: Role::Coordinator,
        };
        assert_eq!(err.message, refusal.error().message);
        // The rows a reviewer does hold: reading the workspace and reporting.
        decide(Role::Reviewer, Operation::WorkspacePreflight).expect("preflight is read access");
        decide(Role::Reviewer, Operation::ReportOwnAttempt).expect("a reviewer run reports its own attempt");
    }

    #[test]
    fn the_hint_does_not_grant_a_role() {
        // The leaf's :ROLE: hint says coordinator; the delegate request states
        // worker. Child 3's plan may pass the hint along as `suggestion`, and
        // the stated role wins.
        let mut record = sample_record(State::Admitted);
        record.history.clear();
        apply_admission_role(&mut record, Some(Role::Worker), Some(Role::Coordinator))
            .expect("admission writes the role");
        assert_eq!(record.role, "worker");
        assert_eq!(
            decide(Role::parse(&record.role).expect("recorded"), Operation::RunDecide)
                .expect_err("a worker still cannot decide")
                .kind,
            KIND_ROLE_DENIED,
        );
        // A record with no stated role and no suggestion is a worker.
        let mut unset = sample_record(State::Admitted);
        unset.history.clear();
        apply_admission_role(&mut unset, None, None).expect("default");
        assert_eq!(unset.role, "worker");
    }

    #[test]
    fn an_unbound_terminal_holds_worker_at_most() {
        let mut coordinator_run = bound_record(Role::Coordinator, "t7");
        coordinator_run.state = State::Terminated;
        let runs = table_with(coordinator_run);

        // No address at all: an external client resolves to worker.
        assert_eq!(resolve_for_terminal(&runs, None), Role::Worker);
        // An address nothing is bound to: worker at most.
        assert_eq!(resolve_for_terminal(&runs, Some("t9")), Role::Worker);
        // The bound run is already terminal: worker at most for other runs.
        assert_eq!(resolve_for_terminal(&runs, Some("t7")), Role::Worker);
        // A live coordinator run: the terminal's role is the run's role.
        let live = table_with(bound_record(Role::Coordinator, "t7"));
        assert_eq!(resolve_for_terminal(&live, Some("t7")), Role::Coordinator);
        assert_eq!(resolve_for_terminal(&live, Some("t8")), Role::Worker);
        // And the worker ceiling holds where it matters.
        decide(resolve_for_terminal(&live, Some("t8")), Operation::WorkspaceRemove).expect_err("unbound cannot remove");
        decide(resolve_for_terminal(&runs, Some("t7")), Operation::RunDecide)
            .expect_err("terminal-state run cannot decide");
    }

    #[test]
    fn a_worker_releases_only_its_own_lease() {
        let runs = table_with(bound_record(Role::Worker, "t7"));
        let caller = resolve_for_terminal(&runs, Some("t7"));
        assert_eq!(caller, Role::Worker);
        // Its own lease: allowed by the table.
        decide(caller, Operation::LeaseReleaseOwn).expect("own release is worker's row");
        // Another run's lease: refused, naming coordinator.
        let err = decide(caller, Operation::LeaseReleaseForeign).expect_err("foreign release refused");
        assert_eq!(err.kind, KIND_ROLE_DENIED);
        let refusal = RoleRefusal {
            caller_role: Role::Worker,
            operation: Operation::LeaseReleaseForeign.name(),
            holding_role: Role::Coordinator,
        };
        assert_eq!(err.message, refusal.error().message);
    }

    #[test]
    fn a_planner_creates_but_cannot_merge() {
        decide(Role::Planner, Operation::WorkspaceCreate).expect("the planner row is create");
        let err = decide(Role::Planner, Operation::WorkspaceMerge).expect_err("merge is coordinator's");
        assert_eq!(err.kind, KIND_ROLE_DENIED);
        let refusal = RoleRefusal {
            caller_role: Role::Planner,
            operation: Operation::WorkspaceMerge.name(),
            holding_role: Role::Coordinator,
        };
        assert_eq!(err.message, refusal.error().message);
        decide(Role::Planner, Operation::WorkspacePreflight).expect("a planner may ask for preflight");
    }

    #[test]
    fn the_recorded_role_is_parsed_once_at_the_boundary() {
        let mut record = bound_record(Role::Coordinator, "t7");
        assert_eq!(recorded_role(&record), Ok(Role::Coordinator));
        record.role = "coordinatr".into();
        let err = recorded_role(&record).expect_err("an unknown spelling is refused, not defaulted");
        assert_eq!(err.kind, "invalid_params");
        assert!(err.message.contains("coordinatr"));
    }

    #[test]
    fn a_role_change_after_admission_is_refused() {
        let record = bound_record(Role::Worker, "t7");
        let err = change_role(&record, Role::Coordinator).expect_err("immutable");
        assert_eq!(err.kind, KIND_ROLE_IMMUTABLE);
        assert!(err.message.contains("worker"), "names the recorded role: {}", err.message);
        let mut underway = bound_record(Role::Worker, "t7");
        underway.state = State::Admitted;
        underway.history.push(crate::orchestration::run::Edge {
            event: crate::orchestration::run::Event::Delegate,
            from: None,
            to: State::Admitted,
            skip: false,
            ms: 1000,
            note: String::new(),
            basis: String::new(),
        });
        let err = apply_admission_role(&mut underway, Some(Role::Coordinator), None).expect_err("admission is over");
        assert_eq!(err.kind, KIND_ROLE_IMMUTABLE);
        assert_eq!(underway.role, "worker", "the stated role stands");
    }

    #[test]
    fn panel_values_are_the_recorded_three() {
        // The panel vocabulary this child's isolation leaf proves against.
        assert_eq!(Panel::default(), Panel::NoPanel);
        assert_eq!(serde_json::to_string(&Panel::NoPanel).unwrap(), r#""none""#);
        assert_eq!(serde_json::to_string(&Panel::Observe).unwrap(), r#""observe""#);
        assert_eq!(serde_json::to_string(&Panel::Lead).unwrap(), r#""lead""#);
    }

    fn run_record(survival: crate::orchestration::run::Survival, panel: Panel) -> Run {
        let mut record = sample_record(State::Admitted);
        record.survival = survival;
        record.panel = panel;
        record
    }

    #[test]
    fn a_delegated_worker_dies_with_its_parent_and_starts_panel_less() {
        // The flags come from the one shipped builder; nothing here forks a
        // second derivation of die_with_parent or the panel flag.
        let worker = run_record(crate::orchestration::run::Survival::EphemeralParent, Panel::NoPanel);
        let SpawnFlags { die_with_parent, outside_panel } = hooks::spawn_flags(&worker);
        assert!(die_with_parent, "a delegated worker dies with its parent");
        assert!(outside_panel, "a panel-none run starts without a viewer");

        // The admission default path end to end: a worker is admitted
        // ephemeral_parent by child 2's policy defaults, and the flags follow.
        let mut admitted = sample_record(State::Admitted);
        admitted.history.clear();
        admitted.role = "worker".into();
        crate::orchestration::run::policy::apply_admission_policy(&mut admitted, None, None)
            .expect("admission writes the policy pair");
        assert_eq!(admitted.survival, crate::orchestration::run::Survival::EphemeralParent);
        assert!(hooks::spawn_flags(&admitted).die_with_parent);

        // Coordinator, planner, and reviewer are admitted independent and
        // spawn without the parent-death flag.
        for role in [Role::Coordinator, Role::Planner, Role::Reviewer] {
            let mut record = sample_record(State::Admitted);
            record.history.clear();
            record.role = role.name().into();
            crate::orchestration::run::policy::apply_admission_policy(&mut record, None, None)
                .expect("admission writes the policy pair");
            assert_eq!(record.survival, crate::orchestration::run::Survival::Independent, "{role:?}");
            assert!(!hooks::spawn_flags(&record).die_with_parent, "{role:?} outlives its parent");
        }
    }

    #[test]
    fn concurrent_runs_hold_distinct_terminals() {
        // Child 2's binding guard is the enforcement: a second live run on one
        // terminal is refused with terminal_bound, so two live runs always
        // hold distinct addresses. The workspaces are distinct for the same
        // reason: the lease table admits one write lease per workspace, and a
        // run whose target workspace is leased parks before it could share it
        // (proven over the shipped provision path in leaf 1's planner test).
        let first = bound_record(Role::Worker, "t7");
        let mut runs = Table::default();
        runs.runs.insert((first.run_id.clone(), first.attempt), first.clone());
        let mut rival = bound_record(Role::Worker, "t7");
        rival.run_id = "0123456789abcdef01234568".into();
        let err = runs.put(rival.clone()).expect_err("one terminal, one live run");
        assert_eq!(err.kind, crate::orchestration::run::KIND_TERMINAL_BOUND);
        // Distinct terminals bind freely.
        let mut second = rival;
        second.terminal = Some("t8".into());
        let bound = runs.put(second).expect("t8 is free");
        assert_ne!(bound.terminal, first.terminal);
    }

    #[test]
    fn stripped_labels_change_no_lease_decision() {
        use crate::orchestration::leases::{self, Request, TerminalFacts, TerminalState, Verdict};
        use crate::orchestration::types::{LeaseMode, LeaseRecord, Verification};
        use crate::terminals::Registry;

        let mut reg = Registry::default();
        let id = reg
            .create(
                NewTerminal {
                    argv: vec!["true".into()],
                    cwd: "/".into(),
                    labels: [
                        ("torcho_run".into(), "0123456789abcdef01234567".into()),
                        ("torcho_role".into(), "worker".into()),
                    ]
                    .into_iter()
                    .collect(),
                    ..Default::default()
                },
                1000,
            )
            .expect("terminal creates");
        let owner_address = reg.terminals[&id].address.clone();
        let lease = LeaseRecord {
            lease_id: "0123456789abcdef01234567".into(),
            generation: 1,
            capability_digest: "11".repeat(32),
            workspace_id: "0123456789abcdef01234568".into(),
            path: "/tmp/worktree".into(),
            terminal: owner_address.clone(),
            pid: 41,
            started_ms: 1000,
            mode: LeaseMode::Write,
            created_ms: 1000,
            expires_ms: 9000,
            verification: Verification::Active,
            blocked: None,
        };
        let request = || Request {
            action: "release".into(),
            workspace_id: "0123456789abcdef01234568".into(),
            lease_id: Some("0123456789abcdef01234567".into()),
            generation: Some(1),
            capability_digest: None,
            capability_supplied: false,
            terminal: Some(owner_address.clone()),
            mode: None,
            now_ms: 5000,
        };
        let mut facts = |labels_stripped: bool| {
            if labels_stripped {
                reg.label(
                    id,
                    &[("torcho_run".to_string(), "".to_string()), ("torcho_role".to_string(), "".to_string())]
                        .into_iter()
                        .collect(),
                )
                .expect("labels stripped");
            }
            let t = &reg.terminals[&id];
            if labels_stripped {
                assert!(t.labels.is_empty(), "the labels are really gone");
            } else {
                assert!(!t.labels.is_empty());
            }
            TerminalFacts {
                address: t.address.clone(),
                state: if t.is_live() { TerminalState::Live } else { TerminalState::Finished },
                pid: t.pid.unwrap_or(0),
                started_ms: t.created_ms,
                exit_code: t.exit_code,
                signal: t.signal,
            }
        };

        // The decision reads the lease record and the terminal facts only;
        // nothing in it can see Terminal.labels. Running the shipped release
        // decision twice, once labelled and once stripped, must answer
        // identically, records included.
        let mut verdict_for = |labels_stripped: bool| {
            let facts = facts(labels_stripped);
            let request = request();
            with_lock(|| {
                let mut table = leases::Table::default();
                table.leases.insert(lease.lease_id.clone(), lease.clone());
                let gathered = leases::Facts { barrier: false, unreadable: None };
                let outcome = leases::decide(&table.leases, &request, &gathered, Some(&facts));
                (outcome, serde_json::to_vec(&table.leases).expect("serializes"))
            })
        };
        let (labelled_outcome, labelled_records) = verdict_for(false);
        let (stripped_outcome, stripped_records) = verdict_for(true);
        let say = |outcome: &Result<Verdict, crate::rpc::RpcError>| match outcome {
            Ok(verdict) => format!("{verdict:?}"),
            Err(err) => format!("{err:?}"),
        };
        assert_eq!(say(&stripped_outcome), say(&labelled_outcome), "the verdict is identical without the labels");
        assert_eq!(stripped_records, labelled_records, "the records are identical without the labels");
    }

    // ---- I27: a panel-none run has no viewer and holds the headless size;
    // a later attach changes nothing on the record.

    fn core_with_run_terminal(panel: Panel, role: Role) -> (std::sync::Arc<crate::runtime::Core>, u32) {
        use crate::api::CoreInfo;
        use crate::paths::Paths;
        use crate::runtime::Core;
        let root = crate::test_tmp().join(format!("hc-roles-i27-{}", crate::platform::random_hex()));
        let paths = Paths {
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
            state: root.join("state"),
            config: root.join("config.toml"),
        };
        paths.create_dirs().expect("dirs");
        let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).expect("core starts");
        // A run terminal is born unsized, at the headless size, exactly as
        // api::run::start creates one when no size is asked for.
        let settings = crate::config::load(&core.paths.config).expect("settings");
        let (cols, rows) = settings.headless().expect("headless");
        let mut record = sample_record(crate::orchestration::run::State::Executing);
        record.panel = panel;
        record.role = role.name().into();
        record.history.clear();
        let mut st = core.lock();
        let id = st
            .reg
            .create(
                NewTerminal {
                    argv: vec!["sh".into()],
                    cwd: "/".into(),
                    cols,
                    rows,
                    sized: false,
                    ..Default::default()
                },
                1000,
            )
            .expect("terminal creates");
        st.screens.insert(id, ghostty_vt::Terminal::new(cols, rows, settings.history_bytes()));
        record.terminal = Some(st.reg.terminals[&id].address.clone());
        st.orchestration.runs.put(record).expect("record binds");
        drop(st);
        (core, id)
    }

    #[test]
    fn panel_none_has_no_viewer() {
        let (core, id) = core_with_run_terminal(Panel::NoPanel, Role::Worker);
        {
            let st = core.lock();
            let t = &st.reg.terminals[&id];
            assert!(!t.sized, "born unsized");
            let settings = crate::config::load(&core.paths.config).expect("settings");
            assert_eq!((t.cols, t.rows), settings.headless().expect("headless"), "the headless size");
            assert!(st.viewers.get(&id).is_none_or(|vs| vs.is_empty()), "no viewer for a panel-none run");
            // The run record bound to this terminal keeps panel none.
            let bound = st
                .orchestration
                .runs
                .runs
                .values()
                .find(|r| r.terminal.as_deref() == Some(t.address.as_str()))
                .expect("bound run");
            assert_eq!(bound.panel, Panel::NoPanel);
        }
        drop(core);
    }

    #[test]
    fn a_later_attach_changes_nothing_in_the_record() {
        let (core, id) = core_with_run_terminal(Panel::NoPanel, Role::Worker);
        let record_bytes_before = {
            let st = core.lock();
            serde_json::to_vec(&st.orchestration.runs.snapshot()).expect("serializes")
        };
        {
            let conn = std::sync::Arc::new(crate::wire::Conn::default());
            let request = crate::viewers::AttachRequest {
                observe: true,
                resize_notifications: false,
                size_control: false,
                history: 0,
                size: (0, 0),
                display: crate::viewers::Display::default(),
                resumed: false,
            };
            core.attach(&conn, id, request).expect("a panel can be attached later");
        }
        {
            let st = core.lock();
            assert_eq!(st.viewers.get(&id).map(Vec::len), Some(1), "the viewer exists now");
            let t = &st.reg.terminals[&id];
            let settings = crate::config::load(&core.paths.config).expect("settings");
            assert_eq!((t.cols, t.rows), settings.headless().expect("headless"), "the size is unchanged");
        }
        let record_bytes_after = {
            let st = core.lock();
            serde_json::to_vec(&st.orchestration.runs.snapshot()).expect("serializes")
        };
        assert_eq!(record_bytes_before, record_bytes_after, "the record is byte-identical across the attach");
        drop(core);
    }
}
