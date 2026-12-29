use super::*;

use crate::orchestration::core_sm::NodeState;
use crate::orchestration::run::hooks::{self, SpawnFlags};
use crate::orchestration::run::sample_record;
use crate::terminals::NewTerminal;

fn bound_record(role: Role, terminal: &str) -> Run {
    let mut record = sample_record(NodeState::Active);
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
    assert_eq!(refusal.holding_role, None);
    assert_eq!(decide_with_credential(true, None, Operation::WorkspaceMerge), Ok(()));
}

#[test]
fn worker_cannot_administer() {
    let delegate = decide(Role::Worker, Operation::Delegate).expect_err("worker cannot delegate");
    assert_eq!(delegate.kind, KIND_ROLE_DENIED);
    assert_eq!(
        delegate.message,
        RoleRefusal {
            caller_role: Role::Worker,
            operation: Operation::Delegate.name(),
            holding_role: Some(Role::Planner)
        }
        .error()
        .message
    );
    assert!(delegate.hint.contains("planner-role"), "{}", delegate.hint);
    for operation in [
        Operation::WorkspaceMerge,
        Operation::WorkspaceRemove,
        Operation::RunRecover,
        Operation::SwarmJoin,
        Operation::SwarmState,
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
            RoleRefusal { caller_role: Role::Worker, operation: operation.name(), holding_role: None }.error().message
        );
    }
    // Rows the table grants a worker.
    decide(Role::Worker, Operation::ReportOwnAttempt).expect("reporting its own attempt");
    decide(Role::Worker, Operation::SwarmPost).expect("posting to a swarm board is worker communication");
    decide(Role::Worker, Operation::SwarmWait).expect("waiting on a swarm board is a worker operation");
}

#[test]
fn swarm_administration_is_coordinator_only_and_participation_is_worker_held() {
    for operation in [Operation::SwarmJoin, Operation::SwarmState, Operation::SwarmMonitorWake] {
        let err = decide(Role::Worker, operation).expect_err("swarm administration requires coordinator.token");
        assert_eq!(err.kind, KIND_ROLE_DENIED, "{operation:?}");
        decide_with_credential(true, None, operation).expect("coordinator.token holds every swarm row");
    }
    for operation in [Operation::SwarmPost, Operation::SwarmWait] {
        decide(Role::Worker, operation).expect("worker participates on boards");
        decide(Role::Reviewer, operation).expect("reviewer participates on boards");
        decide(Role::Planner, operation).expect("planner participates on boards");
        decide_with_credential(true, None, operation).expect("coordinator.token participates on boards");
    }
}

#[test]
fn reviewer_is_read_only() {
    let err = decide(Role::Reviewer, Operation::RunKill).expect_err("reviewer is read-only");
    assert_eq!(err.kind, KIND_ROLE_DENIED);
    let refusal = RoleRefusal { caller_role: Role::Reviewer, operation: Operation::RunKill.name(), holding_role: None };
    assert_eq!(err.message, refusal.error().message);
    // The rows a reviewer does hold: reading the workspace and reporting.
    decide(Role::Reviewer, Operation::WorkspacePreflight).expect("preflight is read access");
    decide(Role::Reviewer, Operation::ReportOwnAttempt).expect("a reviewer run reports its own attempt");
}

#[test]
fn the_hint_does_not_grant_a_role() {
    // The leaf's :ROLE: hint says planner; the delegate request states
    // executor. The stated role wins and the hint can never grant authority.
    assert_eq!(resolve_work_role(Some(WorkRole::Executor), Some(WorkRole::Planner)), WorkRole::Executor);
    let mut record = sample_record(NodeState::Pending);
    record.history.clear();
    apply_admission_role(&mut record, NodeState::Pending, WorkRole::Executor, Role::Worker)
        .expect("admission writes the role");
    assert_eq!(record.work_role.as_deref(), Some("executor"));
    assert_eq!(record.role, "worker");
    assert_eq!(
        decide(Role::parse(&record.role).expect("recorded"), Operation::WorkspaceMerge)
            .expect_err("a worker still cannot merge")
            .kind,
        KIND_ROLE_DENIED,
    );
    // A record with no stated role and no suggestion is an executor holding the worker tier.
    assert_eq!(resolve_work_role(None, None), WorkRole::Executor);
    let mut unset = sample_record(NodeState::Pending);
    unset.history.clear();
    let default_role = resolve_work_role(None, None);
    apply_admission_role(&mut unset, NodeState::Pending, default_role, default_role.default_permission())
        .expect("default");
    assert_eq!(unset.role, "worker");
    assert_eq!(unset.work_role.as_deref(), Some("executor"));
}

#[test]
fn the_operation_table_lists_every_row_once_and_holds_downward() {
    let names: Vec<&str> = Operation::ALL.iter().map(Operation::name).collect();
    assert_eq!(names.len(), 20);
    let unique: std::collections::BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(unique.len(), names.len(), "operation names are distinct: {names:?}");
    for operation in Operation::ALL {
        let Some(holder) = operation.holding_role() else {
            assert!(!holds(Role::Planner, operation), "planner cannot hold {}", operation.name());
            assert_eq!(decide_with_credential(true, None, operation), Ok(()));
            continue;
        };
        assert!(holds(holder, operation), "{} holds its own row", holder.name());
        let lower = match holder {
            Role::Planner => Role::Reviewer,
            Role::Reviewer => Role::Worker,
            Role::Worker => continue,
        };
        assert!(!holds(lower, operation), "{} is below {}", lower.name(), operation.name());
    }
}

#[test]
fn eight_dispatch_roles_parse_and_rejections_list_the_legal_set() {
    for word in LEGAL_ROLES {
        assert_eq!(WorkRole::parse(word).expect("legal role").name(), word);
    }
    assert_eq!(LEGAL_ROLES.len(), 8);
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
        (WorkRole::Verifier, Role::Worker),
        (WorkRole::Writer, Role::Worker),
        (WorkRole::Researcher, Role::Reviewer),
    ];
    for (work_role, permission) in cases {
        assert_eq!(work_role.default_permission(), permission, "{}", work_role.name());
        assert_eq!(work_role.ceiling(), permission, "{}", work_role.name());
        assert!(work_role.permits(permission), "{}", work_role.name());
    }
    assert!(WorkRole::Architect.permits(Role::Reviewer));
    for work_role in [WorkRole::Reviewer, WorkRole::Explorer, WorkRole::Researcher] {
        assert!(work_role.permits(Role::Worker));
        assert!(work_role.permits(Role::Reviewer));
        assert!(!work_role.permits(Role::Planner));
    }
    assert!(!WorkRole::Executor.permits(Role::Reviewer));
}

#[test]
fn a_planner_creates_but_cannot_merge() {
    decide(Role::Planner, Operation::Delegate).expect("a planner holds delegate");
    decide(Role::Planner, Operation::WorkspaceCreate).expect("the planner row is create");
    let err = decide(Role::Planner, Operation::WorkspaceMerge).expect_err("merge is coordinator's");
    assert_eq!(err.kind, KIND_ROLE_DENIED);
    let refusal =
        RoleRefusal { caller_role: Role::Planner, operation: Operation::WorkspaceMerge.name(), holding_role: None };
    assert_eq!(err.message, refusal.error().message);
    decide(Role::Planner, Operation::WorkspacePreflight).expect("a planner may ask for preflight");
    for operation in [
        Operation::WorkspaceRemove,
        Operation::RunRecover,
        Operation::RunKill,
        Operation::SwarmJoin,
        Operation::SwarmState,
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
fn delegation_checks_can_delegate_then_can_grant_delegation_for_privileged_targets() {
    let subordinate = [
        WorkRole::Executor,
        WorkRole::Reviewer,
        WorkRole::Explorer,
        WorkRole::Verifier,
        WorkRole::Writer,
        WorkRole::Researcher,
    ];
    for target in subordinate {
        assert_eq!(
            delegation_verdict(Role::Planner, Some(WorkRole::Planner), target),
            DelegationVerdict::Allowed,
            "planner delegates {}",
            target.name()
        );
    }
    for target in [WorkRole::Architect, WorkRole::Planner] {
        assert_eq!(
            delegation_verdict(Role::Planner, Some(WorkRole::Planner), target),
            DelegationVerdict::Denied { key: ACTION_CAN_GRANT_DELEGATION },
            "planner cannot delegate {}",
            target.name()
        );
        let err = delegation_denied_refusal(ACTION_CAN_GRANT_DELEGATION, target, "explicit --role");
        assert_eq!(err.kind, crate::orchestration::authority::KIND_PERMISSION_DENIED);
        assert!(err.message.contains("can_grant_delegation") && err.message.contains(target.name()), "{}", err.message);
        assert!(err.message.contains("explicit --role"), "{}", err.message);
    }
    for caller_work_role in [WorkRole::Executor, WorkRole::Reviewer, WorkRole::Researcher, WorkRole::Verifier] {
        for target in subordinate {
            assert_eq!(
                delegation_verdict(caller_work_role.default_permission(), Some(caller_work_role), target),
                DelegationVerdict::Denied { key: ACTION_CAN_DELEGATE },
                "{} cannot delegate {}",
                caller_work_role.name(),
                target.name()
            );
        }
    }
    assert_eq!(
        delegation_verdict(Role::Reviewer, Some(WorkRole::Architect), WorkRole::Executor),
        DelegationVerdict::Denied { key: ACTION_CAN_DELEGATE },
        "a lowered permission denies can_delegate"
    );
    assert_eq!(
        delegation_verdict(Role::Planner, None, WorkRole::Executor),
        DelegationVerdict::Denied { key: ACTION_CAN_DELEGATE },
        "a record without work_role cannot delegate"
    );
    assert_eq!(
        delegation_verdict(Role::Planner, None, WorkRole::Planner),
        DelegationVerdict::Denied { key: ACTION_CAN_DELEGATE }
    );
}

#[test]
fn architect_delegates_planner_and_researcher_stays_a_read_only_subagent() {
    for word in LEGAL_ROLES {
        let target = WorkRole::parse(word).expect("legal role");
        assert_eq!(
            delegation_verdict(Role::Planner, Some(WorkRole::Architect), target),
            DelegationVerdict::Allowed,
            "architect delegates {word}"
        );
    }
    for forbidden in [WorkRole::Architect, WorkRole::Planner] {
        assert_eq!(
            delegation_verdict(Role::Planner, Some(WorkRole::Planner), forbidden),
            DelegationVerdict::Denied { key: ACTION_CAN_GRANT_DELEGATION },
            "planner still cannot delegate {}",
            forbidden.name()
        );
    }
    assert_eq!(caller_delegation_keys(WorkRole::Architect, Role::Planner), (true, true));
    assert_eq!(caller_delegation_keys(WorkRole::Planner, Role::Planner), (true, false));
    assert_eq!(caller_delegation_keys(WorkRole::Planner, Role::Reviewer), (false, false));
    assert_eq!(caller_delegation_keys(WorkRole::Executor, Role::Worker), (false, false));
    let (architect_targets, architect_delegation_targets) = delegation_targets(WorkRole::Architect, Role::Planner);
    assert_eq!(architect_targets, vec!["executor", "reviewer", "explorer", "verifier", "writer", "researcher"]);
    assert_eq!(architect_delegation_targets, vec!["architect", "planner"]);
    let (planner_targets, planner_delegation_targets) = delegation_targets(WorkRole::Planner, Role::Planner);
    assert_eq!(planner_targets, vec!["executor", "reviewer", "explorer", "verifier", "writer", "researcher"]);
    assert!(planner_delegation_targets.is_empty());
    assert_eq!(delegation_targets(WorkRole::Architect, Role::Reviewer), (Vec::new(), Vec::new()));
    assert_eq!(delegation_targets(WorkRole::Researcher, Role::Reviewer), (Vec::new(), Vec::new()));
    let guidance = delegation_guidance(WorkRole::Architect, Role::Planner).expect("architect guidance");
    assert!(guidance.contains("prefer delegating a planner"), "{guidance}");
    assert!(guidance.contains("direct delegation of any allowed role is permitted"), "{guidance}");
    assert!(!guidance.contains("may not delegate"), "{guidance}");
    assert!(delegation_guidance(WorkRole::Architect, Role::Reviewer).is_none());
    assert!(delegation_guidance(WorkRole::Planner, Role::Planner).is_none());

    let researcher = WorkRole::Researcher.default_permission();
    assert_eq!(researcher, Role::Reviewer, "researcher keeps the read-only reviewer tier");
    for denied in
        [Operation::Delegate, Operation::WorkspaceCreate, Operation::WorkspaceMerge, Operation::WorkspaceRemove]
    {
        assert!(!holds(researcher, denied), "researcher must not hold {}", denied.name());
    }
    assert!(holds(researcher, Operation::WorkspacePreflight));
    assert!(holds(researcher, Operation::ReportOwnAttempt));

    let err = delegation_permission_refusal(
        Role::Reviewer,
        Some(WorkRole::Reviewer),
        WorkRole::Planner,
        Role::Planner,
        "explicit --role",
    );
    assert_eq!(err.kind, KIND_ROLE_DENIED);
    assert!(
        err.message.contains("reviewer")
            && err.message.contains("planner")
            && err.message.contains("effective permission"),
        "{}",
        err.message
    );
}

#[test]
fn the_recorded_role_is_parsed_once_at_the_boundary() {
    let mut record = bound_record(Role::Planner, "t7");
    assert_eq!(recorded_role(&record), Ok(Role::Planner));
    record.work_role = Some("architect".into());
    assert_eq!(recorded_work_role(&record), Ok(WorkRole::Architect));
    record.work_role = None;
    assert_eq!(recorded_work_role(&record), Ok(WorkRole::Planner));
    record.role = "coordinatr".into();
    let err = recorded_role(&record).expect_err("an unknown spelling is refused, not defaulted");
    assert_eq!(err.kind, "invalid_params");
    assert!(err.message.contains("coordinatr"));
    assert_eq!(recorded_work_role(&record).expect_err("unknown work role").kind, "invalid_params");
}

#[test]
fn a_role_change_after_admission_is_refused() {
    let record = bound_record(Role::Worker, "t7");
    let err = change_role(&record, WorkRole::Planner).expect_err("immutable");
    assert_eq!(err.kind, KIND_ROLE_IMMUTABLE);
    assert!(err.message.contains("worker"), "names the recorded role: {}", err.message);
    let mut underway = bound_record(Role::Worker, "t7");
    underway.history.push(crate::orchestration::run::Edge {
        event: crate::orchestration::core_sm::NodeEvent::DependenciesSatisfied,
        from: None,
        to: NodeState::Pending,
        skip: false,
        ms: 1000,
        note: String::new(),
        basis: String::new(),
    });
    let err = apply_admission_role(&mut underway, NodeState::Pending, WorkRole::Planner, Role::Planner)
        .expect_err("admission is over");
    assert_eq!(err.kind, KIND_ROLE_IMMUTABLE);
    assert_eq!(underway.role, "worker", "the stated role stands");
}

#[test]
fn every_operation_has_a_distinct_explicit_grant_action() {
    let actions = Operation::ALL.into_iter().map(Operation::grant_action).collect::<std::collections::BTreeSet<_>>();
    assert_eq!(actions.len(), Operation::ALL.len());
    assert!(actions.iter().all(|action| action.starts_with("operation:")));
    for template in crate::orchestration::role_config::templates::builtin_templates().values() {
        assert!(actions.iter().all(|action| template.rules.contains_key(*action)), "{}", template.name);
    }
}

fn run_record(survival: crate::orchestration::run::Survival) -> Run {
    let mut record = sample_record(NodeState::Pending);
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
    let mut admitted = sample_record(NodeState::Pending);
    admitted.history.clear();
    admitted.role = "worker".into();
    crate::orchestration::run::policy::apply_admission_policy(&mut admitted, NodeState::Pending, None, None)
        .expect("admission writes the policy pair");
    assert_eq!(admitted.survival, crate::orchestration::run::Survival::EphemeralParent);
    assert!(hooks::spawn_flags(&admitted).die_with_parent);

    // Planner tier is admitted independent and spawns without the parent-death flag.
    for role in [Role::Planner] {
        let mut record = sample_record(NodeState::Pending);
        record.history.clear();
        record.role = role.name().into();
        record.work_role = Some(role.name().into());
        crate::orchestration::run::policy::apply_admission_policy(&mut record, NodeState::Pending, None, None)
            .expect("admission writes the policy pair");
        assert_eq!(record.survival, crate::orchestration::run::Survival::Independent, "{role:?}");
        assert!(!hooks::spawn_flags(&record).die_with_parent, "{role:?} outlives its parent");
    }
    let mut reviewer = sample_record(NodeState::Pending);
    reviewer.history.clear();
    reviewer.role = Role::Reviewer.name().into();
    reviewer.work_role = Some("reviewer".into());
    crate::orchestration::run::policy::apply_admission_policy(&mut reviewer, NodeState::Pending, None, None)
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
    let mut first = bound_record(Role::Worker, "t7");
    first.node_uuid = "node-first".into();
    first.agent_uuid = "agent-first".into();
    let mut second = bound_record(Role::Worker, "t7");
    second.run_id = "0123456789abcdef01234568".into();
    second.node_uuid = "node-second".into();
    second.agent_uuid = "agent-second".into();
    let mut runs = crate::orchestration::core_store::CoreStore::empty();
    crate::orchestration::run::test_add_run(&mut runs, first.clone(), NodeState::Active);
    crate::orchestration::run::test_seed_run_unchecked(&mut runs, second.clone(), NodeState::Active);
    let err = runs.validate_runs().expect_err("one terminal, one live run");
    assert_eq!(err.kind, crate::orchestration::core_store::KIND_RECOVERY_REQUIRED);
    assert!(err.message.contains("terminal t7"), "{}", err.message);
    second.terminal = Some("t8".into());
    crate::orchestration::run::test_add_run(&mut runs, second.clone(), NodeState::Active);
    runs.validate_runs().expect("distinct terminals bind freely");
    assert_ne!(second.terminal, first.terminal);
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
    let mut record = sample_record(NodeState::Active);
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
    crate::orchestration::run::test_add_run(&mut st.orchestration.core, record, NodeState::Active);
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
        serde_json::to_vec(&st.orchestration.core.runs().values().collect::<Vec<_>>()).expect("serializes")
    };
    {
        let conn = std::sync::Arc::new(crate::wire::Conn::default());
        let request = crate::viewers::AttachRequest {
            caller: None,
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
        serde_json::to_vec(&st.orchestration.core.runs().values().collect::<Vec<_>>()).expect("serializes")
    };
    assert_eq!(record_bytes_before, record_bytes_after, "the record is byte-identical across the attach");
    drop(core);
}

#[test]
fn rejects_legacy_control_and_lease_fields_at_boundary() {
    for field in ["panel", "survival", "reclaim_policy", "lease", "lease.acquire", "lease.release", "run.delegate"] {
        let err = reject_legacy_fields(&[field]).expect_err("legacy field must be refused");
        assert_eq!(err.kind, "invalid_params", "{field}");
        assert!(err.message.contains(field), "{}", err.message);
    }
    assert!(reject_legacy_fields(&["needs_authority", "role", "dispatch_scope"]).is_ok());
}

#[test]
fn authorization_intersection_enforces_domain_grant_role_and_approval() {
    let base = AuthorizationInput {
        caller_role: Role::Planner,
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
