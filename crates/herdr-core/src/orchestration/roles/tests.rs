use super::*;

use crate::orchestration::run::hooks::{self, SpawnFlags};
use crate::orchestration::run::{State, sample_record, with_lock};
use crate::terminals::NewTerminal;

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
    let delegate = decide(Role::Worker, Operation::Delegate).expect_err("worker cannot delegate");
    assert_eq!(delegate.kind, KIND_ROLE_DENIED);
    assert_eq!(
        delegate.message,
        RoleRefusal { caller_role: Role::Worker, operation: Operation::Delegate.name(), holding_role: Role::Planner }
            .error()
            .message
    );
    assert!(delegate.hint.contains("planner-role"), "{}", delegate.hint);
    for operation in [
        Operation::WorkspaceMerge,
        Operation::WorkspaceRemove,
        Operation::LeaseAcquire,
        Operation::LeaseReleaseForeign,
        Operation::BarrierClear,
        Operation::RunDecide,
        Operation::RunResume,
        Operation::RunReapClose,
        Operation::RunRecover,
        Operation::SwarmJoin,
        Operation::SwarmState,
        Operation::SwarmWake,
        Operation::SwarmMonitorWake,
        Operation::RunSend,
        Operation::AuthorityIssue,
        Operation::AuthorityRevoke,
        Operation::AuthorityEvaluate,
        Operation::AuthorityApprove,
        Operation::AuthorityRoleSwitch,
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
    // Rows the table grants a worker; its own release must succeed while
    // the foreign release is refused below.
    decide(Role::Worker, Operation::LeaseReleaseOwn).expect("releasing its own lease");
    decide(Role::Worker, Operation::ReportOwnAttempt).expect("reporting its own attempt");
    decide(Role::Worker, Operation::SwarmPost).expect("posting to a swarm board is worker communication");
    decide(Role::Worker, Operation::SwarmWait).expect("waiting on a swarm board is a worker operation");
}

#[test]
fn swarm_administration_is_coordinator_only_and_participation_is_worker_held() {
    for operation in [Operation::SwarmJoin, Operation::SwarmState, Operation::SwarmWake, Operation::SwarmMonitorWake] {
        let err = decide(Role::Worker, operation).expect_err("swarm administration is coordinator's");
        assert_eq!(err.kind, KIND_ROLE_DENIED, "{operation:?}");
        decide(Role::Coordinator, operation).expect("coordinator holds every swarm row");
    }
    for operation in [Operation::SwarmPost, Operation::SwarmWait] {
        decide(Role::Worker, operation).expect("worker participates on boards");
        decide(Role::Reviewer, operation).expect("reviewer participates on boards");
        decide(Role::Planner, operation).expect("planner participates on boards");
        decide(Role::Coordinator, operation).expect("coordinator participates on boards");
    }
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
    // worker. The stated role wins and the hint can never grant authority.
    assert_eq!(resolve_work_role(Some(WorkRole::Worker), Some(WorkRole::Coordinator)), WorkRole::Worker);
    let mut record = sample_record(State::Admitted);
    record.history.clear();
    apply_admission_role(&mut record, WorkRole::Worker, Role::Worker).expect("admission writes the role");
    assert_eq!(record.work_role.as_deref(), Some("worker"));
    assert_eq!(record.role, "worker");
    assert_eq!(
        decide(Role::parse(&record.role).expect("recorded"), Operation::RunDecide)
            .expect_err("a worker still cannot decide")
            .kind,
        KIND_ROLE_DENIED,
    );
    // A record with no stated role and no suggestion is a worker.
    assert_eq!(resolve_work_role(None, None), WorkRole::Worker);
    let mut unset = sample_record(State::Admitted);
    unset.history.clear();
    let default_role = resolve_work_role(None, None);
    apply_admission_role(&mut unset, default_role, default_role.default_permission()).expect("default");
    assert_eq!(unset.role, "worker");
    assert_eq!(unset.work_role.as_deref(), Some("worker"));
}

#[test]
fn the_operation_table_lists_every_row_once_and_holds_downward() {
    let names: Vec<&str> = Operation::ALL.iter().map(Operation::name).collect();
    assert_eq!(names.len(), 27);
    let unique: std::collections::BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(unique.len(), names.len(), "operation names are distinct: {names:?}");
    for operation in Operation::ALL {
        let holder = operation.holding_role();
        assert!(holds(holder, operation), "{} holds its own row", holder.name());
        let lower = match holder {
            Role::Coordinator => Role::Planner,
            Role::Planner => Role::Reviewer,
            Role::Reviewer => Role::Worker,
            Role::Worker => continue,
        };
        assert!(!holds(lower, operation), "{} is below {}", lower.name(), operation.name());
    }
}

#[test]
fn ten_dispatch_roles_parse_and_rejections_list_the_legal_set() {
    for word in LEGAL_ROLES {
        assert_eq!(WorkRole::parse(word).expect("legal role").name(), word);
    }
    assert_eq!(LEGAL_ROLES.len(), 10);
    for bad in ["omni", "architect2", ""] {
        let err = WorkRole::parse(bad).expect_err("unknown role is refused");
        assert_eq!(err.kind, "invalid_params");
        for word in LEGAL_ROLES {
            assert!(err.message.contains(word), "message misses {word}: {}", err.message);
            assert!(err.hint.contains(word), "hint misses {word}: {}", err.hint);
        }
    }
}

#[test]
fn work_roles_map_to_permission_tiers_and_ceilings() {
    let cases = [
        (WorkRole::Architect, Role::Planner),
        (WorkRole::Planner, Role::Planner),
        (WorkRole::Executor, Role::Worker),
        (WorkRole::Reviewer, Role::Reviewer),
        (WorkRole::Explorer, Role::Reviewer),
        (WorkRole::Tester, Role::Worker),
        (WorkRole::Writer, Role::Worker),
        (WorkRole::Researcher, Role::Reviewer),
        (WorkRole::Coordinator, Role::Coordinator),
        (WorkRole::Worker, Role::Worker),
    ];
    for (work_role, permission) in cases {
        assert_eq!(work_role.default_permission(), permission, "{}", work_role.name());
        assert_eq!(work_role.ceiling(), permission, "{}", work_role.name());
        assert!(work_role.permits(permission), "{}", work_role.name());
    }
    assert!(WorkRole::Architect.permits(Role::Reviewer));
    assert!(!WorkRole::Architect.permits(Role::Coordinator));
    for work_role in [WorkRole::Reviewer, WorkRole::Explorer, WorkRole::Researcher] {
        assert!(work_role.permits(Role::Worker));
        assert!(work_role.permits(Role::Reviewer));
        assert!(!work_role.permits(Role::Planner));
        assert!(!work_role.permits(Role::Coordinator));
    }
    assert!(!WorkRole::Worker.permits(Role::Reviewer));
    assert!(WorkRole::Coordinator.permits(Role::Coordinator));
}

#[test]
fn a_worker_releases_only_its_own_lease() {
    decide(Role::Worker, Operation::LeaseReleaseOwn).expect("own release is worker's row");
    let err = decide(Role::Worker, Operation::LeaseReleaseForeign).expect_err("foreign release refused");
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
    decide(Role::Planner, Operation::Delegate).expect("a planner holds delegate");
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
    for operation in [
        Operation::WorkspaceRemove,
        Operation::LeaseAcquire,
        Operation::LeaseReleaseForeign,
        Operation::BarrierClear,
        Operation::RunDecide,
        Operation::RunResume,
        Operation::RunReapClose,
        Operation::RunRecover,
        Operation::RunKill,
        Operation::SwarmJoin,
        Operation::SwarmState,
        Operation::SwarmWake,
        Operation::SwarmMonitorWake,
        Operation::RunSend,
        Operation::AuthorityIssue,
        Operation::AuthorityRevoke,
        Operation::AuthorityEvaluate,
        Operation::AuthorityApprove,
        Operation::AuthorityRoleSwitch,
    ] {
        decide(Role::Planner, operation).expect_err("planner cannot coordinate");
    }
    decide(Role::Planner, Operation::SwarmPost).expect("planner participates on boards");
    decide(Role::Planner, Operation::SwarmWait).expect("planner waits on boards");
}

#[test]
fn delegation_allows_only_subordinate_work_roles() {
    let allowed = [
        WorkRole::Executor,
        WorkRole::Reviewer,
        WorkRole::Explorer,
        WorkRole::Tester,
        WorkRole::Writer,
        WorkRole::Researcher,
        WorkRole::Worker,
    ];
    for work_role in allowed {
        assert!(may_delegate(Role::Planner, work_role), "planner delegates {}", work_role.name());
    }
    for work_role in [WorkRole::Architect, WorkRole::Planner, WorkRole::Coordinator] {
        assert!(!may_delegate(Role::Planner, work_role), "planner cannot delegate {}", work_role.name());
        let err = delegation_refusal(Role::Planner, work_role, "explicit --role");
        assert_eq!(err.kind, KIND_ROLE_DENIED);
        assert!(err.message.contains("planner") && err.message.contains(work_role.name()), "{}", err.message);
        assert!(err.message.contains("explicit --role"), "{}", err.message);
        for allowed_word in ["executor", "reviewer", "explorer", "tester", "writer", "researcher", "worker"] {
            assert!(err.message.contains(allowed_word), "message misses {allowed_word}: {}", err.message);
        }
    }
    for work_role in LEGAL_ROLES {
        let parsed = WorkRole::parse(work_role).expect("legal work role");
        assert!(may_delegate(Role::Coordinator, parsed), "coordinator delegates {work_role}");
    }
    for caller in [Role::Reviewer, Role::Worker] {
        for work_role in allowed {
            assert!(!may_delegate(caller, work_role), "{} cannot delegate", caller.name());
        }
    }
}

#[test]
fn architect_delegates_planner_and_researcher_stays_a_read_only_subagent() {
    for word in LEGAL_ROLES {
        let target = WorkRole::parse(word).expect("legal role");
        assert!(may_delegate_work_role(Role::Planner, Some(WorkRole::Architect), target), "architect delegates {word}");
    }
    for forbidden in [WorkRole::Architect, WorkRole::Planner, WorkRole::Coordinator] {
        assert!(
            !may_delegate_work_role(Role::Planner, Some(WorkRole::Planner), forbidden),
            "planner still cannot delegate {}",
            forbidden.name()
        );
    }
    let architect_targets = delegation_targets(WorkRole::Architect, Role::Planner);
    for word in ["architect", "planner", "executor", "reviewer", "explorer", "tester", "writer", "researcher", "worker"]
    {
        assert!(architect_targets.contains(&word), "architect targets miss {word}: {architect_targets:?}");
    }
    assert!(!architect_targets.contains(&"coordinator"), "default coordinator ceiling exceeds planner");
    assert_eq!(
        delegation_targets(WorkRole::Planner, Role::Planner),
        vec!["executor", "reviewer", "explorer", "tester", "writer", "researcher", "worker"]
    );
    assert!(delegation_targets(WorkRole::Architect, Role::Reviewer).is_empty());
    assert!(delegation_targets(WorkRole::Researcher, Role::Reviewer).is_empty());
    let guidance = delegation_guidance(WorkRole::Architect, Role::Planner).expect("architect guidance");
    assert!(guidance.contains("prefer delegating a planner"), "{guidance}");
    assert!(guidance.contains("direct delegation of any allowed role is permitted"), "{guidance}");
    assert!(!guidance.contains("may not delegate"), "{guidance}");
    assert!(delegation_guidance(WorkRole::Architect, Role::Reviewer).is_none());
    assert!(delegation_guidance(WorkRole::Planner, Role::Planner).is_none());

    let researcher = WorkRole::Researcher.default_permission();
    assert_eq!(researcher, Role::Reviewer, "researcher keeps the read-only reviewer tier");
    for denied in [
        Operation::Delegate,
        Operation::WorkspaceCreate,
        Operation::WorkspaceMerge,
        Operation::WorkspaceRemove,
        Operation::LeaseAcquire,
        Operation::RunDecide,
    ] {
        assert!(!holds(researcher, denied), "researcher must not hold {}", denied.name());
    }
    assert!(holds(researcher, Operation::WorkspacePreflight));
    assert!(holds(researcher, Operation::ReportOwnAttempt));

    let err = delegation_permission_refusal(
        Role::Planner,
        Some(WorkRole::Architect),
        WorkRole::Coordinator,
        Role::Coordinator,
        "explicit --role",
    );
    assert_eq!(err.kind, KIND_ROLE_DENIED);
    assert!(
        err.message.contains("architect")
            && err.message.contains("coordinator")
            && err.message.contains("effective permission"),
        "{}",
        err.message
    );
}

#[test]
fn the_recorded_role_is_parsed_once_at_the_boundary() {
    let mut record = bound_record(Role::Coordinator, "t7");
    assert_eq!(recorded_role(&record), Ok(Role::Coordinator));
    record.work_role = Some("architect".into());
    assert_eq!(recorded_work_role(&record), Ok(WorkRole::Architect));
    record.work_role = None;
    assert_eq!(recorded_work_role(&record), Ok(WorkRole::Coordinator));
    record.role = "coordinatr".into();
    let err = recorded_role(&record).expect_err("an unknown spelling is refused, not defaulted");
    assert_eq!(err.kind, "invalid_params");
    assert!(err.message.contains("coordinatr"));
    assert_eq!(recorded_work_role(&record).expect_err("unknown work role").kind, "invalid_params");
}

#[test]
fn a_role_change_after_admission_is_refused() {
    let record = bound_record(Role::Worker, "t7");
    let err = change_role(&record, WorkRole::Coordinator).expect_err("immutable");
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
    let err =
        apply_admission_role(&mut underway, WorkRole::Coordinator, Role::Coordinator).expect_err("admission is over");
    assert_eq!(err.kind, KIND_ROLE_IMMUTABLE);
    assert_eq!(underway.role, "worker", "the stated role stands");
}

fn run_record(survival: crate::orchestration::run::Survival) -> Run {
    let mut record = sample_record(State::Admitted);
    record.survival = survival;
    record
}

#[test]
fn a_delegated_worker_dies_with_its_parent() {
    // The flags come from the one shipped builder; nothing here forks a
    // second derivation of die_with_parent.
    let worker = run_record(crate::orchestration::run::Survival::EphemeralParent);
    let SpawnFlags { die_with_parent } = hooks::spawn_flags(&worker);
    assert!(die_with_parent, "a delegated worker dies with its parent");

    // The admission default path end to end: a worker is admitted
    // ephemeral_parent by child 2's policy defaults, and the flags follow.
    let mut admitted = sample_record(State::Admitted);
    admitted.history.clear();
    admitted.role = "worker".into();
    crate::orchestration::run::policy::apply_admission_policy(&mut admitted, None, None)
        .expect("admission writes the policy pair");
    assert_eq!(admitted.survival, crate::orchestration::run::Survival::EphemeralParent);
    assert!(hooks::spawn_flags(&admitted).die_with_parent);

    // Coordinator and planner tiers are admitted independent and spawn
    // without the parent-death flag; reviewer is one-shot.
    for role in [Role::Coordinator, Role::Planner] {
        let mut record = sample_record(State::Admitted);
        record.history.clear();
        record.role = role.name().into();
        record.work_role = Some(role.name().into());
        crate::orchestration::run::policy::apply_admission_policy(&mut record, None, None)
            .expect("admission writes the policy pair");
        assert_eq!(record.survival, crate::orchestration::run::Survival::Independent, "{role:?}");
        assert!(!hooks::spawn_flags(&record).die_with_parent, "{role:?} outlives its parent");
    }
    let mut reviewer = sample_record(State::Admitted);
    reviewer.history.clear();
    reviewer.role = Role::Reviewer.name().into();
    reviewer.work_role = Some("reviewer".into());
    crate::orchestration::run::policy::apply_admission_policy(&mut reviewer, None, None)
        .expect("admission writes the policy pair");
    assert_eq!(reviewer.survival, crate::orchestration::run::Survival::EphemeralParent);
    assert!(hooks::spawn_flags(&reviewer).die_with_parent, "a reviewer dies with its parent");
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
        action: "release",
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

// ---- I27: a run terminal starts headless and unsized with no viewer;
// a later attach changes nothing on the record.

fn core_with_run_terminal(role: Role) -> (std::sync::Arc<crate::runtime::Core>, u32) {
    use crate::api::CoreInfo;
    use crate::paths::Paths;
    use crate::runtime::Core;
    let root = crate::test_tmp().join(format!("hc-roles-i27-{}", crate::platform::random_hex()));
    let paths = Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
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
    record.role = role.name().into();
    record.history.clear();
    let mut st = core.lock();
    let id = st
        .reg
        .create(
            NewTerminal { argv: vec!["sh".into()], cwd: "/".into(), cols, rows, sized: false, ..Default::default() },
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
fn a_run_terminal_starts_headless_with_no_viewer() {
    let (core, id) = core_with_run_terminal(Role::Worker);
    {
        let st = core.lock();
        let t = &st.reg.terminals[&id];
        assert!(!t.sized, "born unsized");
        let settings = crate::config::load(&core.paths.config).expect("settings");
        assert_eq!((t.cols, t.rows), settings.headless().expect("headless"), "the headless size");
        assert!(st.viewers.get(&id).is_none_or(|vs| vs.is_empty()), "no viewer until attach");
    }
    drop(core);
}

#[test]
fn a_later_attach_changes_nothing_in_the_record() {
    let (core, id) = core_with_run_terminal(Role::Worker);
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

#[test]
fn rejects_legacy_control_and_lease_fields_at_boundary() {
    for field in [
        "needs_human",
        "NeedsHuman",
        "panel",
        "survival",
        "reclaim_policy",
        "lease",
        "lease.acquire",
        "lease.release",
        "run.delegate",
    ] {
        let err = reject_legacy_fields(&[field]).expect_err("legacy field must be refused");
        assert_eq!(err.kind, "invalid_params", "{field}");
        assert!(err.message.contains(field), "{}", err.message);
    }
    assert!(reject_legacy_fields(&["needs_authority", "role", "dispatch_scope"]).is_ok());
}

#[test]
fn authorization_intersection_enforces_domain_grant_role_and_approval() {
    let base = AuthorizationInput {
        caller_role: Role::Coordinator,
        operation: Operation::Delegate,
        object_scope: "change:torcho-dispatch-scope",
        caller_domain: AuthorityDomain::ProjectAuthority,
        required_domain: Some("project_authority"),
        has_active_grant: true,
        high_risk: false,
        explicit_approval: false,
        is_project_content_access: false,
        group_membership_only: false,
    };
    assert_eq!(authorize_intersection(&base), Ok(()));

    let missing_domain = AuthorizationInput { required_domain: None, ..base.clone() };
    assert_eq!(
        authorize_intersection(&missing_domain).expect_err("missing domain fails closed").kind,
        KIND_NEEDS_AUTHORITY
    );

    let unknown_domain = AuthorizationInput { required_domain: Some("human_review"), ..base.clone() };
    assert_eq!(
        authorize_intersection(&unknown_domain).expect_err("unknown domain fails closed").kind,
        KIND_NEEDS_AUTHORITY
    );

    let deploy_reading_project = AuthorizationInput {
        caller_domain: AuthorityDomain::DeploymentAdmin,
        has_active_grant: false,
        is_project_content_access: true,
        ..base.clone()
    };
    let err =
        authorize_intersection(&deploy_reading_project).expect_err("deployment admin cannot read project content");
    assert_eq!(err.kind, KIND_NEEDS_AUTHORITY);
    assert!(err.message.contains("project_authority"));

    let membership_only = AuthorizationInput { group_membership_only: true, ..base.clone() };
    let err = authorize_intersection(&membership_only).expect_err("group membership grants no business authority");
    assert_eq!(err.kind, KIND_NEEDS_AUTHORITY);

    let no_grant = AuthorizationInput { has_active_grant: false, ..base.clone() };
    assert_eq!(authorize_intersection(&no_grant).expect_err("missing grant escalates").kind, KIND_NEEDS_AUTHORITY);

    let role_too_low = AuthorizationInput { caller_role: Role::Worker, ..base.clone() };
    assert_eq!(authorize_intersection(&role_too_low).expect_err("role ceiling still applies").kind, KIND_ROLE_DENIED);

    let high_risk_unapproved = AuthorizationInput { high_risk: true, explicit_approval: false, ..base.clone() };
    assert_eq!(
        authorize_intersection(&high_risk_unapproved).expect_err("high risk needs explicit approval").kind,
        KIND_NEEDS_AUTHORITY
    );

    let high_risk_approved = AuthorizationInput { high_risk: true, explicit_approval: true, ..base };
    assert_eq!(authorize_intersection(&high_risk_approved), Ok(()));
}

#[test]
fn grant_only_gates_ignore_role_names_and_enforce_no_self_verification() {
    use crate::orchestration::authority::{
        ACTION_CODE_WRITE, ACTION_VERIFICATION_PASSED, AuthorityDomain, GrantStatus, KIND_SELF_VERIFICATION_DENIED,
        PermissionGrant, PermissionRule, PermissionTier,
    };
    let mut store = AuthorityStore::new();
    let arch = Principal::Agent("arch-1".into());
    let plan = Principal::Agent("plan-1".into());
    store
        .insert_root_grant(PermissionGrant {
            grant_id: "g-arch".into(),
            parent_grant_id: None,
            issuer: Principal::Human("owner".into()),
            grantee: arch.clone(),
            domain: AuthorityDomain::ProjectAuthority,
            rules: vec![
                PermissionRule::new(ACTION_CODE_WRITE, "crates", PermissionTier::Allow),
                PermissionRule::new(ACTION_VERIFICATION_PASSED, "crates", PermissionTier::Allow),
            ],
            expires_at_ms: None,
            budget_limit: None,
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: None,
            preset: Some("Architect".into()),
            source: Some("builtin".into()),
            content_digest: None,
        })
        .unwrap();
    store
        .issue_derived_grant(
            PermissionGrant {
                grant_id: "g-plan".into(),
                parent_grant_id: Some("g-arch".into()),
                issuer: arch.clone(),
                grantee: plan.clone(),
                domain: AuthorityDomain::ProjectAuthority,
                rules: vec![
                    PermissionRule::new(ACTION_CODE_WRITE, "crates/herdr-core", PermissionTier::Allow),
                    PermissionRule::new(ACTION_VERIFICATION_PASSED, "crates/herdr-core", PermissionTier::Allow),
                ],
                expires_at_ms: None,
                budget_limit: None,
                revocation_epoch: 0,
                one_time: false,
                consumed: false,
                status: GrantStatus::Active,
                bound_params_digest: None,
                preset: Some("Planner".into()),
                source: Some("builtin".into()),
                content_digest: None,
            },
            1_000,
        )
        .unwrap();

    let decision = decide_with_grants(
        &store,
        &plan,
        ACTION_CODE_WRITE,
        "crates/herdr-core",
        AuthorityDomain::ProjectAuthority,
        None,
        1_000,
    );
    assert_eq!(decision, GateDecision::Allow { grant_id: "g-plan".into(), one_time: false });

    store.record_code_write("node-1", &plan);
    let err = decide_verification_passed(
        &store,
        "node-1",
        &plan,
        "crates/herdr-core",
        AuthorityDomain::ProjectAuthority,
        1_000,
    )
    .unwrap_err();
    assert_eq!(err.kind, KIND_SELF_VERIFICATION_DENIED);
    decide_verification_passed(&store, "node-1", &arch, "crates/herdr-core", AuthorityDomain::ProjectAuthority, 1_000)
        .unwrap();
}
