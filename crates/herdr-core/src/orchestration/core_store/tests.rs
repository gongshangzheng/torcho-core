use super::*;
use crate::orchestration::core_sm::{AgentWindowMode, KIND_PARENT_INTEGRITY};
use std::path::PathBuf;

fn verifier_run(id: &str, node: &str, agent: &str, task: &str) -> crate::orchestration::run::Run {
    let mut run = crate::orchestration::run::sample_record(NodeState::Pending);
    run.run_id = id.into();
    run.node_uuid = node.into();
    run.agent_uuid = agent.into();
    run.attempt = 1;
    run.work_role = Some("verifier".into());
    run.task = crate::orchestration::run::TaskRef::openspec("chg", task);
    run.workspace_id = None;
    run.terminal = None;
    run
}

fn execution_run(id: &str, node: &str, agent: &str, task: &str) -> crate::orchestration::run::Run {
    let mut run = crate::orchestration::run::sample_record(NodeState::Pending);
    run.run_id = id.into();
    run.node_uuid = node.into();
    run.agent_uuid = agent.into();
    run.attempt = 1;
    run.work_role = Some("executor".into());
    run.task = crate::orchestration::run::TaskRef::openspec("chg", task);
    run.workspace_id = None;
    run.terminal = None;
    run
}

fn handoff_session() -> crate::orchestration::role_adapters::SessionRef {
    crate::orchestration::role_adapters::SessionRef {
        agent: "claude".into(),
        native_session_id: "sess-1".into(),
        provider: "anthropic".into(),
        model: "claude-sonnet-4".into(),
        account_home: "/home/pi".into(),
    }
}

pub(super) fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("hc-core-store-{tag}-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    dir
}

pub(super) fn node(id: &str, state: NodeState) -> NodeRow {
    NodeRow {
        node_uuid: id.into(),
        handle: format!("node-{id}"),
        node_kind: crate::orchestration::core_sm::NodeKind::Task,
        title: "test node".into(),
        summary: "test node summary".into(),
        revision: 0,
        state,
        attempt: 0,
        queue_reservation: None,
        wait: None,
        park_cause: None,
        code_writers: BTreeSet::new(),
        deterministic_receipt: None,
        decision_cursor: None,
    }
}

pub(super) fn waiting_node(id: &str) -> NodeRow {
    let mut row = node(id, NodeState::Waiting);
    row.wait = Some(crate::orchestration::core_sm::NodeWaitInfo {
        wait_cause: crate::orchestration::types::WaitReason::NeedsAuthority,
        wait_detail: "test wait".into(),
        wait_owner: crate::orchestration::types::WaitOwner::Human("owner".into()),
        release_event: "signal_ready".into(),
        return_point: "test".into(),
        resume_state: crate::orchestration::core_sm::ResumeState::Active,
        needs_you_id: None,
    });
    row
}

pub(super) fn agent(id: &str, state: AgentState, parent: Option<&str>, worktree: Option<&str>) -> AgentRow {
    AgentRow {
        agent_uuid: id.into(),
        handle: format!("worker-{id}"),
        display_name: id.into(),
        revision: 0,
        state,
        parent_agent_uuid: parent.map(str::to_string),
        worktree_uuid: worktree.map(str::to_string),
        node_queue: Vec::new(),
        inbox: Vec::new(),
        worktree_retention_intent_key: None,
        revocation_epoch: 0,
        sandbox_state: EnforcementState::Disabled,
        window_mode: AgentWindowMode::Visible,
        terminal_address: None,
        session: None,
    }
}

#[test]
fn verifier_assignments_require_both_runs_and_detect_execution_and_verify_runs() {
    let mut store = CoreStore::empty();
    let mut execution = execution_run("exec-run", "exec-node", "exec-agent", "1.1");
    execution.workspace_id = None;
    let mut verify = verifier_run("verify-run", "verify-node", "verify-agent", "1.1");
    verify.workspace_id = None;
    crate::orchestration::run::test_add_run(&mut store, execution.clone(), NodeState::Active);
    crate::orchestration::run::test_add_run(&mut store, verify.clone(), NodeState::Active);
    store.state_mut().nodes.get_mut("verify-node").unwrap().node_kind =
        crate::orchestration::core_sm::NodeKind::Verify;
    store.state_mut().agents.get_mut("verify-agent").unwrap().handle = "verifier-2".into();

    let row = crate::orchestration::verifier_assignment::VerifierAssignment::new(
        "snap:chg:1.1",
        &"a".repeat(64),
        "openspec:chg:id:1.1",
        "exec-run",
        "verify-run",
        "verify-agent",
        "verify-node",
        vec!["crit-1".into()],
        10,
    )
    .unwrap();
    store.bind_verifier_assignment(row.clone()).unwrap();
    store.validate_verifier_assignments().unwrap();
    assert!(store.is_verifier_assignment_run("exec-run", "exec-node"));
    assert!(store.is_verifier_assignment_run("verify-run", "verify-node"));
    assert!(!store.is_verifier_assignment_run("other-run", "other-node"));
    assert!(store.is_verifier_verify_run("verify-run"));

    let mut missing_execution = store.clone();
    missing_execution.state_mut().runs.remove("exec-run");
    assert_eq!(missing_execution.validate_verifier_assignments().unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    let mut missing_verify = store.clone();
    missing_verify.state_mut().runs.remove("verify-run");
    assert_eq!(missing_verify.validate_verifier_assignments().unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    let mut replay = store.clone();
    assert_eq!(replay.bind_verifier_assignment(row.clone()).unwrap(), row);

    let mut conflicting = store.clone();
    let other = crate::orchestration::verifier_assignment::VerifierAssignment::new(
        "snap:chg:1.2",
        &"a".repeat(64),
        "openspec:chg:id:1.1",
        "exec-run",
        "verify-run-2",
        "verify-agent-2",
        "verify-node",
        vec!["crit-1".into()],
        10,
    )
    .unwrap();
    let error = conflicting.bind_verifier_assignment(other).unwrap_err();
    assert_eq!(error.kind, crate::orchestration::core_sm::KIND_RESERVATION_CONFLICT);

    let mut wrong_task = store.clone();
    let other_task = crate::orchestration::verifier_assignment::VerifierAssignment::new(
        "snap:chg:1.1",
        &"a".repeat(64),
        "openspec:chg:id:9.9",
        "exec-run",
        "verify-run",
        "verify-agent",
        "verify-node",
        vec!["crit-1".into()],
        10,
    )
    .unwrap();
    let error = wrong_task.bind_verifier_assignment(other_task).unwrap_err();
    assert_eq!(error.kind, crate::orchestration::core_sm::KIND_RESERVATION_CONFLICT);

    let mut replaced = store.clone();
    let replacement = crate::orchestration::verifier_assignment::VerifierAssignment::new(
        "snap:chg:1.1:reassigned",
        &"a".repeat(64),
        "openspec:chg:id:1.1",
        "exec-run",
        "verify-run-2",
        "verify-agent-2",
        "verify-node-2",
        vec!["crit-1".into()],
        10,
    )
    .unwrap();
    let closed = replaced.replace_verifier_assignment(replacement, "verify-run", 20).unwrap();
    assert!(closed.is_active());
    let old = replaced.verifier_assignment("snap:chg:1.1").unwrap();
    assert_eq!(old.replaced_by_verify_run_id.as_deref(), Some("verify-run-2"));
    assert_eq!(old.require_current_run("verify-run").unwrap_err().kind, crate::orchestration::verifier_assignment::KIND_STALE_RUN);
}

#[test]
fn verifier_assignment_signoff_guards_accept_and_reject_against_current_binding() {
    let mut store = CoreStore::empty();
    let execution = execution_run("exec-run", "exec-node", "driver-agent", "1.1");
    let verify = verifier_run("verify-run", "verify-node", "verify-agent", "1.1");
    crate::orchestration::run::test_add_run(&mut store, execution, NodeState::Completed);
    crate::orchestration::run::test_add_run(&mut store, verify, NodeState::Verifying);
    store.state_mut().nodes.get_mut("verify-node").unwrap().node_kind =
        crate::orchestration::core_sm::NodeKind::Verify;
    let snapshot = "b".repeat(64);
    let row = crate::orchestration::verifier_assignment::VerifierAssignment::new(
        "snap:chg:1.1",
        &snapshot,
        "openspec:chg:id:1.1",
        "exec-run",
        "verify-run",
        "verify-agent",
        "verify-node",
        vec!["crit-1".into()],
        10,
    )
    .unwrap();
    store.bind_verifier_assignment(row).unwrap();

    let sign = |actor: &str, run: &str, snapshot: Option<&str>| {
        crate::orchestration::run::transition::Observed {
            now_ms: 100,
            ctx: crate::orchestration::core_sm::NodeTransitionContext {
                actor_agent_uuid: Some(actor.into()),
                ..Default::default()
            },
            signer_run_id: Some(run.into()),
            signer_work_role: Some("verifier".into()),
            snapshot_sha256: snapshot.map(str::to_string),
            ..Default::default()
        }
    };
    let pass = crate::orchestration::core_sm::NodeEvent::VerificationPassed;

    let mut stale = store.clone();
    stale.close_verifier_assignment_for_run("verify-run", 20, "reassigned").unwrap();
    let error = crate::orchestration::run::transition::apply(
        &mut stale,
        "verify-run",
        1,
        pass,
        &sign("verify-agent", "verify-run", Some(&snapshot)),
    )
    .unwrap_err();
    assert_eq!(error.kind, crate::orchestration::verifier_assignment::KIND_STALE_RUN);

    for observed in [
        sign("verify-agent", "old-run", Some(&snapshot)),
        sign("driver-agent", "exec-run", Some(&snapshot)),
    ] {
        let error =
            crate::orchestration::run::transition::apply(&mut store.clone(), "verify-run", 1, pass, &observed)
                .unwrap_err();
        assert_eq!(error.kind, crate::orchestration::authority::KIND_SELF_VERIFICATION_DENIED);
    }
    for observed in [
        sign("verify-agent", "verify-run", Some(&"c".repeat(64))),
        sign("verify-agent", "verify-run", None),
    ] {
        let error =
            crate::orchestration::run::transition::apply(&mut store.clone(), "verify-run", 1, pass, &observed)
                .unwrap_err();
        assert_eq!(error.kind, crate::orchestration::verifier_assignment::KIND_SNAPSHOT_MISMATCH);
    }
    let mut dirty = sign("verify-agent", "verify-run", Some(&snapshot));
    dirty.dirty_paths = vec![" M src/lib.rs".into()];
    let error =
        crate::orchestration::run::transition::apply(&mut store.clone(), "verify-run", 1, pass, &dirty).unwrap_err();
    assert_eq!(error.kind, crate::orchestration::verify_state::KIND_DIRTY_WORKTREE);

    let mut accepted = store.clone();
    crate::orchestration::run::transition::apply(
        &mut accepted,
        "verify-run",
        1,
        pass,
        &sign("verify-agent", "verify-run", Some(&snapshot)),
    )
    .unwrap();
    assert_eq!(accepted.run_state(accepted.runs().get("verify-run").unwrap()), NodeState::Completed);

    let mut rejected = store.clone();
    let error = crate::orchestration::run::transition::apply(
        &mut rejected,
        "verify-run",
        1,
        crate::orchestration::core_sm::NodeEvent::Fail,
        &sign("driver-agent", "exec-run", Some(&snapshot)),
    )
    .unwrap_err();
    assert_eq!(error.kind, crate::orchestration::authority::KIND_SELF_VERIFICATION_DENIED);
    crate::orchestration::run::transition::apply(
        &mut rejected,
        "verify-run",
        1,
        crate::orchestration::core_sm::NodeEvent::Fail,
        &sign("verify-agent", "verify-run", Some(&snapshot)),
    )
    .unwrap();
    assert_eq!(rejected.run_state(rejected.runs().get("verify-run").unwrap()), NodeState::Failed);

    let error = store
        .tx_node_event(
            "verify-node",
            pass,
            &crate::orchestration::core_sm::NodeTransitionContext {
                actor_agent_uuid: Some("verify-agent".into()),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(error.kind, crate::orchestration::authority::KIND_SELF_VERIFICATION_DENIED);
}

#[test]
fn replace_verifier_assignment_revokes_old_queue_reservation_without_disturbing_active_head() {
    let mut store = CoreStore::empty();
    let execution = execution_run("exec-run", "exec-node", "driver-agent", "1.1");
    let active_work = execution_run("active-run", "active-node", "verify-agent", "1.0");
    let mut old_verify = verifier_run("old-verify-run", "old-verify-node", "verify-agent", "1.1");
    old_verify.attempt = 0;
    let mut new_verify = verifier_run("new-verify-run", "new-verify-node", "verify-agent-2", "1.1");
    new_verify.attempt = 0;

    crate::orchestration::run::test_add_run(&mut store, execution, NodeState::Completed);
    crate::orchestration::run::test_add_run(&mut store, active_work, NodeState::Active);
    crate::orchestration::run::test_add_run(&mut store, old_verify, NodeState::Ready);
    crate::orchestration::run::test_add_run(&mut store, new_verify, NodeState::Ready);
    store.state_mut().nodes.get_mut("old-verify-node").unwrap().node_kind =
        crate::orchestration::core_sm::NodeKind::Verify;
    store.state_mut().nodes.get_mut("new-verify-node").unwrap().node_kind =
        crate::orchestration::core_sm::NodeKind::Verify;
    store.state_mut().nodes.get_mut("old-verify-node").unwrap().queue_reservation = Some(QueueReservation {
        agent_uuid: "verify-agent".into(),
        admission_id: "adm-old-verify".into(),
    });
    store.state_mut().nodes.get_mut("active-node").unwrap().queue_reservation = Some(QueueReservation {
        agent_uuid: "verify-agent".into(),
        admission_id: "adm-active".into(),
    });
    let verify_agent = store.state_mut().agents.get_mut("verify-agent").unwrap();
    verify_agent.state = AgentState::Active;
    verify_agent.node_queue = vec![
        QueueEntry { node_uuid: "active-node".into(), admission_id: "adm-active".into(), expected_attempt: 1 },
        QueueEntry {
            node_uuid: "old-verify-node".into(),
            admission_id: "adm-old-verify".into(),
            expected_attempt: 0,
        },
    ];

    let old_assignment = crate::orchestration::verifier_assignment::VerifierAssignment::new(
        "snap:chg:1.1:old",
        &"a".repeat(64),
        "openspec:chg:id:1.1",
        "exec-run",
        "old-verify-run",
        "verify-agent",
        "old-verify-node",
        vec!["crit-1".into()],
        10,
    )
    .unwrap();
    store.bind_verifier_assignment(old_assignment).unwrap();

    let new_assignment = crate::orchestration::verifier_assignment::VerifierAssignment::new(
        "snap:chg:1.1:new",
        &"a".repeat(64),
        "openspec:chg:id:1.1",
        "exec-run",
        "new-verify-run",
        "verify-agent-2",
        "new-verify-node",
        vec!["crit-1".into()],
        20,
    )
    .unwrap();
    let installed = store.replace_verifier_assignment(new_assignment, "old-verify-run", 20).unwrap();
    assert!(installed.is_active());
    store.validate_verifier_assignments().unwrap();

    assert_eq!(store.run_state(store.runs().get("old-verify-run").unwrap()), NodeState::Cancelled);
    assert!(store.state().nodes["old-verify-node"].queue_reservation.is_none());
    let agent_after = &store.state().agents["verify-agent"];
    assert_eq!(agent_after.state, AgentState::Active);
    assert_eq!(agent_after.node_queue.len(), 1);
    assert_eq!(agent_after.node_queue[0].node_uuid, "active-node");
    assert_eq!(agent_after.node_queue[0].admission_id, "adm-active");

    let old_row = store.verifier_assignment("snap:chg:1.1:old").unwrap();
    assert_eq!(old_row.replaced_by_verify_run_id.as_deref(), Some("new-verify-run"));
    assert_eq!(old_row.closed_ms, Some(20));
    assert_eq!(
        old_row.require_current_run("old-verify-run").unwrap_err().kind,
        crate::orchestration::verifier_assignment::KIND_STALE_RUN
    );

    let stale_remove = store
        .tx_queue_removal_or_head_ended(QueueRemovalTx {
            node_uuid: "old-verify-node".into(),
            expected_node_revision: store.state().nodes["old-verify-node"].revision,
            agent_uuid: "verify-agent".into(),
            expected_agent_revision: agent_after.revision,
            admission_id: "adm-old-verify".into(),
            expected_attempt: 0,
            head_ended: false,
        })
        .unwrap_err();
    assert_eq!(stale_remove.kind, KIND_STALE_INTENT);
    assert_eq!(store.state().agents["verify-agent"].node_queue.len(), 1);
}

#[test]
fn handoff_transactions_preserve_exclusivity_across_restart_and_retries() {
    use crate::orchestration::authority::{
        AuthorityDomain, AuthorityStore, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::handoff::{HandoffAuditRecord, HandoffPhase, HandoffRequest};
    let mut authority = AuthorityStore::new();
    let grant = |id: &str, agent: &str, parent: Option<&str>| PermissionGrant {
        grant_id: id.into(),
        parent_grant_id: parent.map(str::to_owned),
        issuer: if parent.is_some() { Principal::Agent("source".into()) } else { Principal::Human("owner".into()) },
        grantee: Principal::Agent(agent.into()),
        domain: AuthorityDomain::ScopedGrant,
        rules: vec![PermissionRule::new("code:write", "wt", PermissionTier::Allow)],
        expires_at_ms: Some(if parent.is_some() { 100 } else { 200 }),
        budget_limit: None,
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: None,
        source: None,
        content_digest: None,
    };
    authority.insert_root_grant(grant("source-grant", "source", None)).unwrap();
    authority.issue_derived_grant(grant("target-grant", "target", Some("source-grant")), 1).unwrap();
    let mut store = CoreStore::empty();
    let mut n = node("n", NodeState::Active);
    n.attempt = 3;
    n.code_writers.insert("source".into());
    n.queue_reservation = Some(QueueReservation { agent_uuid: "source".into(), admission_id: "old".into() });
    store.insert_node(n).unwrap();
    let mut source = agent("source", AgentState::Active, None, Some("wt"));
    source.node_queue.push(QueueEntry { node_uuid: "n".into(), admission_id: "old".into(), expected_attempt: 2 });
    store.insert_agent(source).unwrap();
    store.insert_agent(agent("target", AgentState::Ready, None, None)).unwrap();
    store.state.worktree_bindings.insert("wt".into(), "source".into());
    let record = HandoffAuditRecord {
        request: HandoffRequest {
            handoff_id: "h".into(),
            source_agent_uuid: Some("source".into()),
            target_agent_uuid: "target".into(),
            node_uuid: Some("n".into()),
            worktree_uuid: Some("wt".into()),
            expected_revision: Some(0),
            summary: "summary".into(),
            next_steps: "next".into(),
            reason: "switch".into(),
            mode: crate::orchestration::handoff::HandoffMode::FullSession,
            source_kind: crate::orchestration::handoff_portable::PortableSourceKind::Managed,
            target_cwd: None,
            source_session: handoff_session(),
        },
        mode: crate::orchestration::handoff::HandoffMode::FullSession,
        source_session: handoff_session(),
        group_uuid: None,
        references: vec![],
        source_grant_id: Some("source-grant".into()),
        target_grant_id: Some("target-grant".into()),
        phase: HandoffPhase::Requested,
        actual_revision: None,
        result: None,
    };
    store.tx_handoff_request(record, &authority, 1).unwrap();
    let before = store.state.clone();
    assert!(store.tx_handoff_release("h", 0, 0).is_err());
    assert!(store.tx_handoff_source_exited("h", "n", 2).is_err());
    assert_eq!(store.state, before);
    let dir = scratch("handoff");
    store.save(&dir).unwrap();
    let mut store = CoreStore::load(&dir).unwrap();
    assert_eq!(store.state.worktree_bindings["wt"], "source");
    store.tx_handoff_source_exited("h", "n", 3).unwrap();
    assert!(store.tx_handoff_release("h", 0, 1).is_err());
    assert_eq!(store.state.worktree_bindings["wt"], "source");
    store.tx_handoff_release("h", 0, 0).unwrap();
    assert!(!store.state.worktree_bindings.contains_key("wt"));
    store.save(&dir).unwrap();
    let mut store = CoreStore::load(&dir).unwrap();
    let blocked = AdmissionTx {
        node_uuid: "n".into(),
        expected_node_revision: 1,
        agent_uuid: "target".into(),
        expected_agent_revision: 0,
        admission_id: "outside".into(),
        worktree_uuid: Some("wt".into()),
    };
    assert!(store.tx_admission(blocked).is_err());
    assert!(store.tx_handoff_admit("h", 1, 0, "new", &authority, 100).is_err());
    assert!(!store.state.worktree_bindings.contains_key("wt"));
    store.tx_handoff_admit("h", 1, 0, "new", &authority, 1).unwrap();
    store.enqueue_intent(
        "executor_lost:n:2:source".into(),
        OutboxIntentKind::ExecutorLost { node_uuid: "n".into(), expected_attempt: 2 },
    );
    assert_eq!(store.apply_pending_outbox().stale, 1);
    assert_eq!(store.state.nodes["n"].state, NodeState::Active);
    store.tx_handoff_finish("h", "n", 3, false).unwrap();
    assert!(!store.state.worktree_bindings.contains_key("wt"));
    store.tx_handoff_admit("h", 3, 2, "retry", &authority, 1).unwrap();
    store.tx_handoff_finish("h", "n", 3, true).unwrap();
    assert_eq!(store.state.worktree_bindings["wt"], "target");
    assert_eq!(store.state.nodes["n"].attempt, 3);
    assert!(store.state.nodes["n"].code_writers.contains("source"));
    assert_eq!(store.state.handoff_audit.len(), 7);
    std::fs::remove_dir_all(dir).unwrap();
}

fn group_with_board(group_uuid: &str, board_id: Option<&str>) -> GroupRow {
    GroupRow {
        group_uuid: group_uuid.to_string(),
        board_id: board_id.map(|name| crate::orchestration::swarm::BoardId::parse(name).unwrap()),
        revision: 0,
        state: crate::orchestration::core_sm::GroupState::Active,
        mode: crate::orchestration::core_sm::GroupMode::Hierarchical,
        owner_agent_uuid: "owner".to_string(),
        member_agent_uuids: Default::default(),
        joined_seq: Default::default(),
        acceptance_gate: None,
        history_ref: None,
    }
}

#[test]
fn group_rows_require_a_unique_immutable_board_link() {
    let invalid = crate::orchestration::swarm::KIND_INVALID_BINDING;
    let mut store = CoreStore::empty();
    assert_eq!(store.insert_group(group_with_board("g1", None)).unwrap_err().kind, invalid);
    store.insert_group(group_with_board("g1", Some("b1"))).unwrap();
    assert_eq!(
        store.insert_group(group_with_board("g2", Some("b1"))).unwrap_err().kind,
        invalid
    );
    assert_eq!(
        store.update_group(group_with_board("g1", Some("b2"))).unwrap_err().kind,
        invalid
    );
    let mut updated = group_with_board("g1", Some("b1"));
    updated.revision = 1;
    store.update_group(updated).unwrap();
    assert_eq!(store.group_board_id("g1").unwrap(), "b1");
    assert_eq!(store.group_board_id("absent").unwrap_err().kind, "not_found");
}

#[test]
fn handoff_creates_terminalless_target_agent_atomically_and_persists_target_spec() {
    use crate::orchestration::authority::{
        AuthorityDomain, AuthorityStore, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::handoff::{HandoffAuditRecord, HandoffPhase, HandoffRequest};
    let mut authority = AuthorityStore::new();
    let grant = |id: &str, agent: &str, parent: Option<&str>| PermissionGrant {
        grant_id: id.into(),
        parent_grant_id: parent.map(str::to_owned),
        issuer: if parent.is_some() { Principal::Agent("source".into()) } else { Principal::Human("owner".into()) },
        grantee: Principal::Agent(agent.into()),
        domain: AuthorityDomain::ScopedGrant,
        rules: vec![PermissionRule::new("code:write", "wt", PermissionTier::Allow)],
        expires_at_ms: Some(if parent.is_some() { 100 } else { 200 }),
        budget_limit: None,
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: None,
        source: None,
        content_digest: None,
    };
    authority.insert_root_grant(grant("source-grant", "source", None)).unwrap();
    authority.issue_derived_grant(grant("target-grant", "target-new", Some("source-grant")), 1).unwrap();
    authority.issue_derived_grant(grant("idle-grant", "target-idle", Some("source-grant")), 1).unwrap();

    let make_store = || {
        let mut store = CoreStore::empty();
        let mut n = node("n", NodeState::Active);
        n.attempt = 1;
        n.queue_reservation = Some(QueueReservation { agent_uuid: "source".into(), admission_id: "old".into() });
        store.insert_node(n).unwrap();
        let mut source = agent("source", AgentState::Active, None, Some("wt"));
        source.node_queue.push(QueueEntry { node_uuid: "n".into(), admission_id: "old".into(), expected_attempt: 1 });
        store.insert_agent(source).unwrap();
        store.state.worktree_bindings.insert("wt".into(), "source".into());
        store
    };
    let make_record = |id: &str, target: &str, target_grant: &str| HandoffAuditRecord {
        request: HandoffRequest {
            handoff_id: id.into(),
            source_agent_uuid: Some("source".into()),
            target_agent_uuid: target.into(),
            node_uuid: Some("n".into()),
            worktree_uuid: Some("wt".into()),
            expected_revision: Some(0),
            summary: "summary".into(),
            next_steps: "next".into(),
            reason: "model_switch".into(),
            mode: crate::orchestration::handoff::HandoffMode::FullSession,
            source_kind: crate::orchestration::handoff_portable::PortableSourceKind::Managed,
            target_cwd: None,
            source_session: handoff_session(),
        },
        mode: crate::orchestration::handoff::HandoffMode::FullSession,
        source_session: handoff_session(),
        group_uuid: None,
        references: vec![],
        source_grant_id: Some("source-grant".into()),
        target_grant_id: Some(target_grant.into()),
        phase: HandoffPhase::Requested,
        actual_revision: None,
        result: None,
    };

    let mut store = make_store();
    let bad_state = HandoffTargetInit {
        role_token: "worker".into(),
        display_name: None,
        parent_agent_uuid: Some("source".into()),
        state: AgentState::Active,
        window_mode: AgentWindowMode::Visible,
    };
    assert!(
        store
            .tx_handoff_request_with_target(
                make_record("h-bad", "target-new", "target-grant"),
                None,
                Some(bad_state),
                &authority,
                1
            )
            .is_err()
    );
    assert!(!store.state.agents.contains_key("target-new"));
    assert!(store.state.handle_seq.is_empty());

    let missing_parent = HandoffTargetInit {
        role_token: "worker".into(),
        display_name: None,
        parent_agent_uuid: Some("missing-parent".into()),
        state: AgentState::Ready,
        window_mode: AgentWindowMode::Visible,
    };
    assert_eq!(
        store
            .tx_handoff_request_with_target(
                make_record("h-bad-parent", "target-new", "target-grant"),
                None,
                Some(missing_parent),
                &authority,
                1
            )
            .unwrap_err()
            .kind,
        KIND_PARENT_INTEGRITY
    );
    assert!(!store.state.agents.contains_key("target-new"));
    assert!(store.state.handle_seq.is_empty());

    let bad_role = HandoffTargetInit {
        role_token: "Bad-Role".into(),
        display_name: None,
        parent_agent_uuid: None,
        state: AgentState::Ready,
        window_mode: AgentWindowMode::Visible,
    };
    assert_eq!(
        store
            .tx_handoff_request_with_target(
                make_record("h-bad-role", "target-new", "target-grant"),
                None,
                Some(bad_role),
                &authority,
                1
            )
            .unwrap_err()
            .kind,
        "invalid_params"
    );
    assert!(!store.state.agents.contains_key("target-new"));

    let bad_spec = HandoffTargetSpec {
        agent: " ".into(),
        model: Some("opus".into()),
        provider: None,
        account_home: None,
        args: vec![],
    };
    assert_eq!(
        store
            .tx_handoff_request_with_target(
                make_record("h-bad-spec", "target-new", "target-grant"),
                Some(bad_spec),
                Some(HandoffTargetInit {
                    role_token: "worker".into(),
                    display_name: None,
                    parent_agent_uuid: None,
                    state: AgentState::Ready,
                    window_mode: AgentWindowMode::Visible,
                }),
                &authority,
                1,
            )
            .unwrap_err()
            .kind,
        "invalid_params"
    );
    assert!(!store.state.agents.contains_key("target-new"));

    let spec = HandoffTargetSpec {
        agent: "claude".into(),
        model: Some("claude-sonnet-4".into()),
        provider: Some("anthropic".into()),
        account_home: Some("/home/pi".into()),
        args: vec!["--resume".into(), "ctx".into()],
    };
    store
        .tx_handoff_request_with_target(
            make_record("h-ready", "target-new", "target-grant"),
            Some(spec.clone()),
            Some(HandoffTargetInit {
                role_token: "worker".into(),
                display_name: Some("successor".into()),
                parent_agent_uuid: Some("source".into()),
                state: AgentState::Ready,
                window_mode: AgentWindowMode::Headless,
            }),
            &authority,
            1,
        )
        .unwrap();
    let dir = scratch("handoff-target-init");
    store.save(&dir).unwrap();
    let reloaded = CoreStore::load(&dir).unwrap();
    let target = &reloaded.state().agents["target-new"];
    assert_eq!(target.state, AgentState::Ready);
    assert_eq!(target.terminal_address, None);
    assert_eq!(target.worktree_uuid, None);
    assert!(target.node_queue.is_empty());
    assert_eq!(target.parent_agent_uuid.as_deref(), Some("source"));
    assert_eq!(target.display_name, "successor");
    assert_eq!(target.window_mode, AgentWindowMode::Headless);
    assert_eq!(target.handle, "worker-1");
    let tx = &reloaded.state().handoffs["h-ready"];
    assert_eq!(tx.target_spec.as_ref(), Some(&spec));
    assert_eq!(tx.launch_state, None);
    assert_eq!(tx.reserved_terminal_id, None);
    std::fs::remove_dir_all(dir).unwrap();

    let mut idle_store = make_store();
    idle_store
        .tx_handoff_request_with_target(
            make_record("h-idle", "target-idle", "idle-grant"),
            None,
            Some(HandoffTargetInit {
                role_token: "reviewer".into(),
                display_name: None,
                parent_agent_uuid: None,
                state: AgentState::Idle,
                window_mode: AgentWindowMode::Visible,
            }),
            &authority,
            1,
        )
        .unwrap();
    let idle_target = &idle_store.state().agents["target-idle"];
    assert_eq!(idle_target.state, AgentState::Idle);
    assert_eq!(idle_target.terminal_address, None);
    assert_eq!(idle_target.worktree_uuid, None);
    assert_eq!(idle_target.handle, "reviewer-1");

    let legacy_json = serde_json::json!({
        "record": make_record("h-legacy", "target-new", "target-grant"),
        "attempt": 2
    });
    let legacy_tx: HandoffTransaction = serde_json::from_value(legacy_json).unwrap();
    assert_eq!(legacy_tx.target_spec, None);
    assert_eq!(legacy_tx.launch_state, None);
    assert_eq!(legacy_tx.reserved_terminal_id, None);
}

#[test]
fn handoff_launch_states_and_crash_recovery_prevent_duplicate_spawn() {
    use crate::orchestration::authority::{
        AuthorityDomain, AuthorityStore, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::handoff::{HandoffAuditRecord, HandoffPhase, HandoffRequest};
    let mut authority = AuthorityStore::new();
    let grant = |id: &str, agent: &str, parent: Option<&str>| PermissionGrant {
        grant_id: id.into(),
        parent_grant_id: parent.map(str::to_owned),
        issuer: if parent.is_some() { Principal::Agent("source".into()) } else { Principal::Human("owner".into()) },
        grantee: Principal::Agent(agent.into()),
        domain: AuthorityDomain::ScopedGrant,
        rules: vec![PermissionRule::new("code:write", "wt", PermissionTier::Allow)],
        expires_at_ms: Some(if parent.is_some() { 250 } else { 500 }),
        budget_limit: None,
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: None,
        source: None,
        content_digest: None,
    };
    authority.insert_root_grant(grant("source-grant", "source", None)).unwrap();
    authority.issue_derived_grant(grant("target-grant", "target", Some("source-grant")), 1).unwrap();

    let setup = || {
        let mut store = CoreStore::empty();
        let mut n = node("n", NodeState::Active);
        n.attempt = 4;
        n.queue_reservation = Some(QueueReservation { agent_uuid: "source".into(), admission_id: "old".into() });
        store.insert_node(n).unwrap();
        let mut source = agent("source", AgentState::Active, None, Some("wt"));
        source.node_queue.push(QueueEntry { node_uuid: "n".into(), admission_id: "old".into(), expected_attempt: 4 });
        store.insert_agent(source).unwrap();
        store.state.worktree_bindings.insert("wt".into(), "source".into());
        let record = HandoffAuditRecord {
            request: HandoffRequest {
                handoff_id: "h".into(),
                source_agent_uuid: Some("source".into()),
                target_agent_uuid: "target".into(),
                node_uuid: Some("n".into()),
                worktree_uuid: Some("wt".into()),
                expected_revision: Some(0),
                summary: "summary".into(),
                next_steps: "next".into(),
                reason: "429".into(),
                mode: crate::orchestration::handoff::HandoffMode::FullSession,
                source_kind: crate::orchestration::handoff_portable::PortableSourceKind::Managed,
                target_cwd: None,
                source_session: handoff_session(),
            },
            mode: crate::orchestration::handoff::HandoffMode::FullSession,
            source_session: handoff_session(),
            group_uuid: None,
            references: vec![],
            source_grant_id: Some("source-grant".into()),
            target_grant_id: Some("target-grant".into()),
            phase: HandoffPhase::Requested,
            actual_revision: None,
            result: None,
        };
        let spec = HandoffTargetSpec {
            agent: "claude".into(),
            model: Some("claude-sonnet-4".into()),
            provider: Some("anthropic".into()),
            account_home: Some("/home/pi".into()),
            args: vec!["--full".into()],
        };
        store
            .tx_handoff_request_with_target(
                record,
                Some(spec),
                Some(HandoffTargetInit {
                    role_token: "worker".into(),
                    display_name: None,
                    parent_agent_uuid: None,
                    state: AgentState::Ready,
                    window_mode: AgentWindowMode::Visible,
                }),
                &authority,
                1,
            )
            .unwrap();
        store.tx_handoff_source_exited("h", "n", 4).unwrap();
        store.tx_handoff_release("h", 0, 0).unwrap();
        store.tx_handoff_admit("h", 1, 0, "adm-new", &authority, 1).unwrap();
        store
    };

    // Normal pending_start -> started -> completed.
    let mut store = setup();
    let mismatched = HandoffTargetSpec {
        agent: "claude".into(),
        model: Some("other-model".into()),
        provider: Some("anthropic".into()),
        account_home: Some("/home/pi".into()),
        args: Vec::new(),
    };
    let err = store.tx_handoff_begin_launch("h", "n", 4, "t9", Some(mismatched)).unwrap_err();
    assert_eq!(err.kind, crate::orchestration::handoff::KIND_HANDOFF_MODE_UNSUPPORTED);
    assert_eq!(store.state().handoffs["h"].launch_state, None);
    assert_eq!(store.state().handoffs["h"].reserved_terminal_id, None);
    store.tx_handoff_begin_launch("h", "n", 4, "t10", None).unwrap();
    assert_eq!(store.state().handoffs["h"].launch_state, Some(HandoffLaunchState::PendingStart));
    assert_eq!(store.state().handoffs["h"].reserved_terminal_id.as_deref(), Some("t10"));
    assert_eq!(store.state().agents["target"].terminal_address, None);
    assert_eq!(store.tx_handoff_begin_launch("h", "n", 4, "t11", None).unwrap_err().kind, KIND_RESERVATION_CONFLICT);
    store.tx_handoff_finish("h", "n", 4, true).unwrap();
    assert_eq!(store.state().handoffs["h"].launch_state, Some(HandoffLaunchState::Started));
    assert_eq!(store.state().handoffs["h"].record.phase, HandoffPhase::Completed);
    assert_eq!(store.state().agents["target"].terminal_address.as_deref(), Some("t10"));

    // Crash around SPAWN -> ambiguous barrier -> recovery observes live terminal (adopt, no duplicate spawn).
    let dir = scratch("handoff-launch-live");
    let mut store = setup();
    store.tx_handoff_begin_launch("h", "n", 4, "t20", None).unwrap();
    store.tx_handoff_mark_launch_ambiguous("h", Some("n"), 4, Some("spawn timed out".into())).unwrap();
    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.state().handoffs["h"].launch_state, Some(HandoffLaunchState::LaunchAmbiguous));
    assert_eq!(reloaded.state().handoffs["h"].reserved_terminal_id.as_deref(), Some("t20"));
    assert_eq!(reloaded.tx_handoff_begin_launch("h", "n", 4, "t21", None).unwrap_err().kind, KIND_RESERVATION_CONFLICT);
    assert_eq!(reloaded.tx_handoff_finish("h", "n", 4, false).unwrap_err().kind, KIND_RESERVATION_CONFLICT);
    assert_eq!(reloaded.state().worktree_bindings["wt"], "target");
    assert_eq!(
        reloaded.reconcile_handoff_launch("h", HandoffLaunchObservation::Unknown).unwrap(),
        HandoffLaunchRecovery::KeepAmbiguousBarrier
    );
    assert_eq!(reloaded.state().handoffs["h"].launch_state, Some(HandoffLaunchState::LaunchAmbiguous));
    assert_eq!(
        reloaded.reconcile_handoff_launch("h", HandoffLaunchObservation::Live).unwrap(),
        HandoffLaunchRecovery::AdoptExisting
    );
    assert_eq!(reloaded.state().handoffs["h"].launch_state, Some(HandoffLaunchState::Started));
    assert_eq!(reloaded.state().agents["target"].terminal_address.as_deref(), Some("t20"));
    reloaded.tx_handoff_finish("h", "n", 4, true).unwrap();
    assert_eq!(reloaded.state().handoffs["h"].record.phase, HandoffPhase::Completed);
    assert_eq!(
        reloaded.reconcile_handoff_launch("h", HandoffLaunchObservation::Absent).unwrap(),
        HandoffLaunchRecovery::NoAction
    );
    std::fs::remove_dir_all(dir).unwrap();

    // Crash before SPAWN -> pending_start persisted -> recovery confirms absent -> safe retry with fresh ID.
    let mut store = setup();
    store.tx_handoff_begin_launch("h", "n", 4, "t30", None).unwrap();
    assert_eq!(
        store.reconcile_handoff_launch("h", HandoffLaunchObservation::Absent).unwrap(),
        HandoffLaunchRecovery::SafeToRetryAfterFail
    );
    assert_eq!(store.state().handoffs["h"].launch_state, Some(HandoffLaunchState::Failed));
    assert_eq!(store.tx_handoff_finish("h", "n", 4, true).unwrap_err().kind, KIND_INVALID_TRANSITION);
    assert_eq!(store.tx_handoff_begin_launch("h", "n", 4, "t30", None).unwrap_err().kind, KIND_RESERVATION_CONFLICT);
    store.tx_handoff_finish("h", "n", 4, false).unwrap();
    assert!(!store.state().worktree_bindings.contains_key("wt"));
    let node_rev = store.state().nodes["n"].revision;
    let target_rev = store.state().agents["target"].revision;
    store.tx_handoff_admit("h", node_rev, target_rev, "adm-retry", &authority, 1).unwrap();
    store.tx_handoff_begin_launch("h", "n", 4, "t31", None).unwrap();
    store.tx_handoff_finish("h", "n", 4, true).unwrap();
    assert_eq!(store.state().handoffs["h"].record.phase, HandoffPhase::Completed);
    assert_eq!(store.state().agents["target"].terminal_address.as_deref(), Some("t31"));
}

#[test]
fn load_refuses_legacy_files_and_mismatched_format_version() {
    let dir = scratch("legacy");
    assert_eq!(CoreStore::load(&dir).unwrap().state().format_version, FORMAT_VERSION);
    let assert_refused_preserving = |file: &str, bytes: &[u8], expected: &str| {
        let path = dir.join(file);
        std::fs::write(&path, bytes).unwrap();
        assert_eq!(CoreStore::load(&dir).unwrap_err().kind, expected);
        assert_eq!(
            std::fs::read(&path).unwrap(),
            bytes,
            "{file} must remain byte-identical after a refused load"
        );
    };

    for legacy in ["runs.json", "leases.json", "workspaces.json"] {
        assert_refused_preserving(legacy, b"{}", KIND_LEGACY_FORMAT_REFUSED);
        std::fs::remove_file(dir.join(legacy)).unwrap();
    }

    for bytes in [
        r#"{"format_version":1}"#.as_bytes(),
        r#"{"format_version":2}"#.as_bytes(),
        r#"{"format_version":4,"nodes":{},"agents":{}}"#.as_bytes(),
        r#"{"format_version":5,"executions":{}}"#.as_bytes(),
    ] {
        assert_refused_preserving(CORE_STATE_FILE, bytes, KIND_FORMAT_VERSION_MISMATCH);
    }

    assert_refused_preserving(CORE_STATE_FILE, br#"{"format_version":6}"#, KIND_RECOVERY_REQUIRED);
    assert_refused_preserving(
        CORE_STATE_FILE,
        br#"{"format_version":3,"legacy_field":true}"#,
        KIND_RECOVERY_REQUIRED,
    );
    assert_refused_preserving(
        CORE_STATE_FILE,
        br#"{"format_version":3,"nodes":{"n1":{"node_uuid":"n1","revision":0,"state":"ready","attempt":0}}}"#,
        KIND_RECOVERY_REQUIRED,
    );

    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn four_transactions_enforce_cas_rollback_and_worktree_exclusivity() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();
    store.insert_agent(agent("a1", AgentState::Ready, None, Some("wt1"))).unwrap();
    store.insert_agent(agent("a2", AgentState::Ready, None, Some("wt1"))).unwrap();

    let adm = store
        .tx_admission(AdmissionTx {
            node_uuid: "n1".into(),
            expected_node_revision: 0,
            agent_uuid: "a1".into(),
            expected_agent_revision: 0,
            admission_id: "adm-1".into(),
            worktree_uuid: Some("wt1".into()),
        })
        .unwrap();
    assert_eq!(adm.node_revision, 1);
    assert_eq!(adm.agent_revision, 1);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Ready);

    let err = store
        .tx_admission(AdmissionTx {
            node_uuid: "n1".into(),
            expected_node_revision: 1,
            agent_uuid: "a2".into(),
            expected_agent_revision: 0,
            admission_id: "adm-2".into(),
            worktree_uuid: Some("wt1".into()),
        })
        .unwrap_err();
    assert_eq!(err.kind, KIND_RESERVATION_CONFLICT);

    store.insert_node(node("n2", NodeState::Ready)).unwrap();
    let excl = store
        .tx_admission(AdmissionTx {
            node_uuid: "n2".into(),
            expected_node_revision: 0,
            agent_uuid: "a2".into(),
            expected_agent_revision: 0,
            admission_id: "adm-3".into(),
            worktree_uuid: Some("wt1".into()),
        })
        .unwrap_err();
    assert_eq!(excl.kind, KIND_INVALID_TRANSITION);
    assert!(store.state().nodes["n2"].queue_reservation.is_none());
    assert_eq!(store.state().nodes["n2"].revision, 0);

    let cas_err = store
        .tx_dispatch_start(DispatchStartTx {
            node_uuid: "n1".into(),
            expected_node_revision: 0,
            agent_uuid: "a1".into(),
            expected_agent_revision: 1,
            admission_id: "adm-1".into(),
        })
        .unwrap_err();
    assert_eq!(cas_err.kind, KIND_REVISION_CONFLICT);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Ready);
    assert_eq!(store.state().agents["a1"].state, AgentState::Ready);

    let start = store
        .tx_dispatch_start(DispatchStartTx {
            node_uuid: "n1".into(),
            expected_node_revision: 1,
            agent_uuid: "a1".into(),
            expected_agent_revision: 1,
            admission_id: "adm-1".into(),
        })
        .unwrap();
    assert_eq!(start.attempt, 1);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Active);
    assert_eq!(store.state().agents["a1"].state, AgentState::Active);

    let stale = store
        .tx_queue_removal_or_head_ended(QueueRemovalTx {
            node_uuid: "n1".into(),
            expected_node_revision: start.node_revision,
            agent_uuid: "a1".into(),
            expected_agent_revision: start.agent_revision,
            admission_id: "adm-1".into(),
            expected_attempt: 0,
            head_ended: true,
        })
        .unwrap_err();
    assert_eq!(stale.kind, KIND_STALE_INTENT);
    assert_eq!(store.state().agents["a1"].node_queue.len(), 1);

    let exit = store
        .tx_agent_exit(AgentExitTx {
            agent_uuid: "a1".into(),
            expected_agent_revision: start.agent_revision,
            event: AgentEvent::RuntimeFailed,
        })
        .unwrap();
    assert_eq!(exit.agent_state, AgentState::Failed);
    assert_eq!(exit.released_nodes, vec!["n1"]);
    assert!(exit.executor_lost_key.is_some());
    assert_eq!(exit.retention_intent_key, Some(("a1".into(), "wt1".into())));
    assert!(store.state().agents["a1"].node_queue.is_empty());
    assert!(!store.state().worktree_bindings.contains_key("wt1"));

    let replay = store.apply_pending_outbox();
    assert_eq!(replay.applied, 2);
    assert_eq!(replay.stale, 0);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Ready);
    assert_eq!(store.state().nodes["n1"].attempt, 2);
    assert_eq!(store.apply_pending_outbox(), OutboxReplayReport::default());
}

#[test]
fn tx_agent_exit_retire_refuses_active_or_queued_and_allows_proven_idle() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    let mut busy = agent("busy", AgentState::Active, None, None);
    busy.node_queue.push(QueueEntry {
        node_uuid: "n1".into(),
        expected_attempt: 1,
        admission_id: "adm-busy".into(),
    });
    store.insert_agent(busy).unwrap();
    let err = store
        .tx_agent_exit(AgentExitTx {
            agent_uuid: "busy".into(),
            expected_agent_revision: 0,
            event: AgentEvent::Retire,
        })
        .unwrap_err();
    assert_eq!(err.kind, KIND_INVALID_TRANSITION);
    assert_eq!(store.state().agents["busy"].state, AgentState::Active);
    assert_eq!(store.state().agents["busy"].node_queue.len(), 1);
    assert_eq!(store.state().agents["busy"].revision, 0);

    let mut queued = agent("queued", AgentState::Idle, None, None);
    queued.node_queue.push(QueueEntry {
        node_uuid: "n1".into(),
        expected_attempt: 1,
        admission_id: "adm-q".into(),
    });
    store.insert_agent(queued).unwrap();
    let err = store
        .tx_agent_exit(AgentExitTx {
            agent_uuid: "queued".into(),
            expected_agent_revision: 0,
            event: AgentEvent::Retire,
        })
        .unwrap_err();
    assert_eq!(err.kind, KIND_INVALID_TRANSITION);
    assert_eq!(store.state().agents["queued"].state, AgentState::Idle);
    assert_eq!(store.state().agents["queued"].node_queue.len(), 1);

    store.insert_agent(agent("idle", AgentState::Idle, None, None)).unwrap();
    let receipt = store
        .tx_agent_exit(AgentExitTx {
            agent_uuid: "idle".into(),
            expected_agent_revision: 0,
            event: AgentEvent::Retire,
        })
        .unwrap();
    assert_eq!(receipt.agent_state, AgentState::Retired);
}

#[test]
fn legacy_admission_preserves_exclusive_binding_after_reload() {
    let dir = scratch("exclusive-admission-reload");
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();
    store.insert_node(node("n2", NodeState::Ready)).unwrap();
    store.insert_agent(agent("a1", AgentState::Ready, None, Some("wt1"))).unwrap();
    store.insert_agent(agent("a2", AgentState::Ready, None, Some("wt1"))).unwrap();
    store
        .tx_admission(AdmissionTx {
            node_uuid: "n1".into(),
            expected_node_revision: 0,
            agent_uuid: "a1".into(),
            expected_agent_revision: 0,
            admission_id: "adm-1".into(),
            worktree_uuid: Some("wt1".into()),
        })
        .unwrap();
    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    let before = reloaded.state().clone();
    let err = reloaded
        .tx_admission(AdmissionTx {
            node_uuid: "n2".into(),
            expected_node_revision: 0,
            agent_uuid: "a2".into(),
            expected_agent_revision: 0,
            admission_id: "adm-2".into(),
            worktree_uuid: Some("wt1".into()),
        })
        .unwrap_err();
    assert_eq!(err.kind, KIND_INVALID_TRANSITION);
    assert_eq!(reloaded.state(), &before);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn outbox_rejects_stale_executor_lost_and_keeps_deliver_message_idempotent() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.insert_agent(agent("a1", AgentState::Idle, None, None)).unwrap();

    assert!(store.enqueue_intent(
        "el-stale".into(),
        OutboxIntentKind::ExecutorLost { node_uuid: "n1".into(), expected_attempt: 99 },
    ));
    assert!(store.enqueue_intent(
        "msg-1".into(),
        OutboxIntentKind::DeliverMessage {
            group_uuid: "g1".into(),
            message_id: "m1".into(),
            recipient_agent_uuid: "a1".into(),
            history_ref: "h1".into(),
        },
    ));
    assert!(!store.enqueue_intent(
        "msg-1".into(),
        OutboxIntentKind::DeliverMessage {
            group_uuid: "g1".into(),
            message_id: "m1".into(),
            recipient_agent_uuid: "a1".into(),
            history_ref: "h1".into(),
        },
    ));

    let report = store.apply_pending_outbox();
    assert_eq!(report.applied, 1);
    assert_eq!(report.stale, 1);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Active);
    assert_eq!(store.state().agents["a1"].inbox, vec!["g1:m1"]);
    assert_eq!(store.state().outbox["el-stale"].status, OutboxStatus::Stale);
}

#[test]
fn agent_row_cas_commits_revocation_epoch_and_sandbox_state_and_persists_round_trip() {
    let dir = scratch("roundtrip");
    let mut store = CoreStore::empty();
    store.insert_agent(agent("root", AgentState::Ready, None, None)).unwrap();
    let rev1 = store.update_agent_revocation_epoch("root", 0, 2).unwrap();
    assert_eq!(rev1, 1);
    assert_eq!(store.update_agent_revocation_epoch("root", 0, 3).unwrap_err().kind, KIND_REVISION_CONFLICT);
    let enforced = EnforcementState::Enforced {
        backend: "seatbelt".into(),
        max_revocation_epoch: 2,
        active_grant_ids: vec!["g-1".into()],
        plan: Some(crate::orchestration::sandbox::SandboxPlan {
            effective_mode: crate::orchestration::sandbox::SandboxMode::ReadOnly,
            allow_read: vec![],
            deny_read: vec![],
            reallow_read_files: vec![],
            reallow_read_dirs: vec![],
            allow_write: vec!["/dev/null".into()],
            deny_write: vec![],
            deny_write_regexes: vec![],
            allow_outbound_network: false,
            global_deny_enforced: vec![],
            max_revocation_epoch: 2,
            active_grant_ids: vec!["g-1".into()],
            git_commit_enabled: false,
            packed_refs_denied: true,
            options: None,
            paths: None,
        }),
    };
    let rev2 = store.update_agent_sandbox_state("root", rev1, enforced.clone()).unwrap();
    assert_eq!(rev2, 2);
    store.save(&dir).unwrap();

    let reloaded = CoreStore::load(&dir).unwrap();
    let root = &reloaded.state().agents["root"];
    assert_eq!(root.revocation_epoch, 2);
    assert_eq!(root.sandbox_state, enforced);
    assert_eq!(root.revision, 2);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn startup_reconciliation_rejects_dangling_parent_and_fails_dead_holders() {
    let dir = scratch("reconcile");
    let corrupt_json = serde_json::to_vec_pretty(&CoreStateFile {
        format_version: FORMAT_VERSION,
        agents: BTreeMap::from([("orphan".into(), agent("orphan", AgentState::Ready, Some("missing"), None))]),
        ..Default::default()
    })
    .unwrap();
    std::fs::write(dir.join(CORE_STATE_FILE), corrupt_json).unwrap();
    let mut bad_store = CoreStore::load(&dir).unwrap();
    assert_eq!(bad_store.reconcile_startup(&BTreeSet::new()).unwrap_err().kind, KIND_PARENT_INTEGRITY);
    std::fs::remove_dir_all(dir).unwrap();

    let mut store = CoreStore::empty();
    let mut dead = agent("child", AgentState::Active, None, Some("wt-dead"));
    dead.terminal_address = Some("term-9".into());
    store.insert_agent(dead).unwrap();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();
    store
        .tx_admission(AdmissionTx {
            node_uuid: "n1".into(),
            expected_node_revision: 0,
            agent_uuid: "child".into(),
            expected_agent_revision: 0,
            admission_id: "adm-dead".into(),
            worktree_uuid: Some("wt-dead".into()),
        })
        .unwrap();
    let report = store.reconcile_startup(&BTreeSet::new()).unwrap();
    assert_eq!(report.failed_dead_holders, vec!["child"]);
    assert_eq!(store.state().agents["child"].state, AgentState::Failed);
}

#[test]
fn handles_allocate_monotonically_without_reuse_and_validate_uniqueness() {
    let dir = scratch("handles");
    let mut store = CoreStore::empty();

    assert_eq!(store.agent_uuid_by_handle("worker-1"), Vec::<String>::new());
    assert_eq!(store.node_uuid_by_handle("node-1"), Vec::<String>::new());

    for bad in ["A", "bad-role", "550e8400-e29b-41d4-a716-446655440000", "0123456789abcdef0123456789abcdef", " worker"]
    {
        assert_eq!(store.allocate_agent_handle(bad).unwrap_err().kind, "invalid_params", "expected error for {bad:?}");
    }

    let w1 = store.allocate_agent_handle("worker").unwrap();
    let w2 = store.allocate_agent_handle("worker").unwrap();
    let r1 = store.allocate_agent_handle("reviewer").unwrap();
    let n1 = store.allocate_node_handle();
    let n2 = store.allocate_node_handle();
    let n3 = store.allocate_node_handle();
    assert_eq!([w1.as_str(), w2.as_str(), r1.as_str()], ["worker-1", "worker-2", "reviewer-1"]);
    assert_eq!([n1.as_str(), n2.as_str(), n3.as_str()], ["node-1", "node-2", "node-3"]);

    let mut a1 = agent("uuid-a1", AgentState::Retired, None, None);
    a1.handle = w1.clone();
    store.insert_agent(a1).unwrap();

    let mut blank_agent = agent("uuid-blank", AgentState::Ready, None, None);
    blank_agent.handle = "   ".into();
    assert_eq!(store.insert_agent(blank_agent).unwrap_err().kind, KIND_INVALID_TRANSITION);

    for id in ["uuid-terminal-1", "uuid-terminal-2"] {
        let mut terminal_agent = agent(id, AgentState::Ready, None, None);
        terminal_agent.handle = String::new();
        store.insert_agent(terminal_agent).unwrap();
    }

    let mut dup_agent = agent("uuid-a2", AgentState::Ready, None, None);
    dup_agent.handle = w1.clone();
    assert_eq!(store.insert_agent(dup_agent).unwrap_err().kind, KIND_INVALID_TRANSITION);

    let mut row1 = node("uuid-n1", NodeState::Ready);
    row1.handle = n1.clone();
    store.insert_node(row1).unwrap();

    let mut empty_node = node("uuid-n-empty", NodeState::Ready);
    empty_node.handle = String::new();
    assert_eq!(store.insert_node(empty_node).unwrap_err().kind, KIND_INVALID_TRANSITION);

    let mut dup_node = node("uuid-n2", NodeState::Ready);
    dup_node.handle = n1.clone();
    assert_eq!(store.insert_node(dup_node).unwrap_err().kind, KIND_INVALID_TRANSITION);

    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.allocate_agent_handle("worker").unwrap(), "worker-3");
    assert_eq!(reloaded.allocate_node_handle(), "node-4");
    assert_eq!(reloaded.agent_uuid_by_handle("worker-1"), vec!["uuid-a1"]);
    assert_eq!(reloaded.node_uuid_by_handle("node-1"), vec!["uuid-n1"]);

    let mut dup_loaded_agent = agent("uuid-a1-dup", AgentState::Ready, None, None);
    dup_loaded_agent.handle = "worker-1".into();
    reloaded.state_mut().agents.insert(dup_loaded_agent.agent_uuid.clone(), dup_loaded_agent);
    assert_eq!(reloaded.agent_uuid_by_handle("worker-1"), vec!["uuid-a1", "uuid-a1-dup"]);

    let mut dup_loaded_node = node("uuid-n1-dup", NodeState::Ready);
    dup_loaded_node.handle = "node-1".into();
    reloaded.state_mut().nodes.insert(dup_loaded_node.node_uuid.clone(), dup_loaded_node);
    assert_eq!(reloaded.node_uuid_by_handle("node-1"), vec!["uuid-n1", "uuid-n1-dup"]);

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn session_records_persist_round_trip_enforce_cas_replay_and_fail_closed_on_load() {
    use crate::orchestration::session_root::{
        KIND_SESSION_TREE_INVALID, SessionEdge, SessionEdgeKind, SessionEvent, SessionGraph, SessionState,
        SessionTransitionContext,
    };

    let dir = scratch("session-v5");
    let mut store = CoreStore::empty();
    assert_eq!(store.state().format_version, 6);
    store.insert_node(node("root", NodeState::Active)).unwrap();
    store.insert_node(node("child-a", NodeState::Active)).unwrap();
    store.insert_node(node("child-b", NodeState::Active)).unwrap();

    let session = SessionRecord {
        session_uuid: "sess-1".into(),
        state: SessionState::Active,
        worktree_uuid: "wt-1".into(),
        graph: SessionGraph {
            root_node: "root".into(),
            nodes: BTreeSet::from(["root".into()]),
            edges: Vec::new(),
        },
        revision: 0,
        recovery_reason: None,
    };
    store.insert_session(session.clone()).unwrap();
    assert_eq!(store.insert_session(session).unwrap_err().kind, KIND_INVALID_TRANSITION);

    let main_a = SessionEdge {
        from_node: "root".into(),
        to_node: "child-a".into(),
        kind: SessionEdgeKind::MainParent,
        reason: "dispatch".into(),
    };
    let s1 = store.tx_session_add_edge("sess-1", 0, main_a.clone()).unwrap();
    assert_eq!(s1.revision, 1);
    let replay = store.tx_session_add_edge("sess-1", 1, main_a).unwrap();
    assert_eq!(replay.revision, 1);
    assert_eq!(replay.graph.edges.len(), 1);

    assert_eq!(
        store
            .tx_session_add_edge(
                "sess-1",
                0,
                SessionEdge {
                    from_node: "root".into(),
                    to_node: "child-b".into(),
                    kind: SessionEdgeKind::MainParent,
                    reason: "stale".into(),
                },
            )
            .unwrap_err()
            .kind,
        KIND_REVISION_CONFLICT
    );

    let s2 = store
        .tx_session_add_edge(
            "sess-1",
            1,
            SessionEdge {
                from_node: "root".into(),
                to_node: "child-b".into(),
                kind: SessionEdgeKind::MainParent,
                reason: "dispatch".into(),
            },
        )
        .unwrap();
    assert_eq!(s2.revision, 2);

    assert_eq!(
        store
            .tx_session_add_edge(
                "sess-1",
                2,
                SessionEdge {
                    from_node: "child-a".into(),
                    to_node: "child-b".into(),
                    kind: SessionEdgeKind::MainParent,
                    reason: "duplicate-parent".into(),
                },
            )
            .unwrap_err()
            .kind,
        KIND_SESSION_TREE_INVALID
    );
    assert_eq!(store.session("sess-1").unwrap().revision, 2);

    let s3 = store
        .tx_session_add_edge(
            "sess-1",
            2,
            SessionEdge {
                from_node: "child-a".into(),
                to_node: "child-b".into(),
                kind: SessionEdgeKind::Association,
                reason: "verify".into(),
            },
        )
        .unwrap();
    assert_eq!(s3.revision, 3);
    assert_eq!(s3.graph.edges.len(), 3);

    let rec = store
        .tx_session_event(
            "sess-1",
            3,
            SessionEvent::Restart,
            SessionTransitionContext { unresolved_child_or_edge: true, ..Default::default() },
            Some("restart edge audit".into()),
        )
        .unwrap();
    assert_eq!(rec.state, SessionState::Recovering);
    assert_eq!(rec.recovery_reason.as_deref(), Some("restart edge audit"));

    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.state().format_version, 6);
    assert_eq!(reloaded.session("sess-1"), Some(&rec));

    let closed = reloaded
        .tx_session_event(
            "sess-1",
            4,
            SessionEvent::Unrecoverable,
            SessionTransitionContext { owner_approval_and_evidence_retained: true, ..Default::default() },
            Some("owner approved closure".into()),
        )
        .unwrap();
    assert_eq!(closed.state, SessionState::Closed);
    assert_eq!(
        reloaded
            .tx_session_add_edge(
                "sess-1",
                5,
                SessionEdge {
                    from_node: "root".into(),
                    to_node: "child-a".into(),
                    kind: SessionEdgeKind::Association,
                    reason: "after-close".into(),
                },
            )
            .unwrap_err()
            .kind,
        KIND_INVALID_TRANSITION
    );

    let orphan_state = CoreStateFile {
        format_version: FORMAT_VERSION,
        nodes: BTreeMap::from([
            ("root".into(), node("root", NodeState::Active)),
            ("orphan".into(), node("orphan", NodeState::Active)),
        ]),
        sessions: BTreeMap::from([(
            "sess-bad".into(),
            SessionRecord {
                session_uuid: "sess-bad".into(),
                state: SessionState::Active,
                worktree_uuid: "wt-1".into(),
                graph: SessionGraph {
                    root_node: "root".into(),
                    nodes: BTreeSet::from(["root".into(), "orphan".into()]),
                    edges: vec![SessionEdge {
                        from_node: "root".into(),
                        to_node: "orphan".into(),
                        kind: SessionEdgeKind::Association,
                        reason: "handoff".into(),
                    }],
                },
                revision: 0,
                recovery_reason: None,
            },
        )]),
        ..Default::default()
    };
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&orphan_state).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_SESSION_TREE_INVALID);

    let missing_node_state = CoreStateFile {
        format_version: FORMAT_VERSION,
        sessions: BTreeMap::from([(
            "sess-missing".into(),
            SessionRecord {
                session_uuid: "sess-missing".into(),
                state: SessionState::Active,
                worktree_uuid: "wt-1".into(),
                graph: SessionGraph {
                    root_node: "ghost".into(),
                    nodes: BTreeSet::from(["ghost".into()]),
                    edges: Vec::new(),
                },
                revision: 0,
                recovery_reason: None,
            },
        )]),
        ..Default::default()
    };
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&missing_node_state).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn write_scope_requests_persist_round_trip_preserve_pending_on_conflict_and_validate_on_load() {
    use crate::orchestration::write_scope::{
        ConflictPair, KIND_WRITE_CONFLICT, ScopeEntry, WriteScopeRequestContext, WriteScopeRequestEvent,
        WriteScopeRequestState,
    };

    let dir = scratch("write-scope-v5");
    let mut store = CoreStore::empty();
    store.insert_agent(agent("a1", AgentState::Active, None, Some("wt-1"))).unwrap();
    store.insert_node(waiting_node("n1")).unwrap();
    store.insert_node(node("dec-1", NodeState::Ready)).unwrap();

    let req = WriteScopeRequestRecord {
        request_id: "wsr-1".into(),
        state: WriteScopeRequestState::Pending,
        revision: 0,
        requester_agent_uuid: "a1".into(),
        node_uuid: "n1".into(),
        worktree_uuid: "wt-1".into(),
        worktree_generation: 2,
        scope_version: 1,
        permission_epoch: 3,
        delta_digest: "sha256:abc".into(),
        requested_scopes: vec![ScopeEntry::File("tests/audio.rs".into())],
        decision_node_uuid: Some("dec-1".into()),
        approved_overlaps: Vec::new(),
        reason: None,
    };
    store.insert_write_scope_request(req.clone()).unwrap();
    assert_eq!(store.insert_write_scope_request(req).unwrap_err().kind, KIND_INVALID_TRANSITION);

    let conflict_err = store
        .tx_write_scope_request_event(
            "wsr-1",
            0,
            WriteScopeRequestEvent::Approve,
            WriteScopeRequestContext {
                valid: true,
                disjoint: false,
                forced_with_all_pairs_authorized: false,
                ..Default::default()
            },
            None,
            None,
        )
        .unwrap_err();
    assert_eq!(conflict_err.kind, KIND_WRITE_CONFLICT);
    assert_eq!(store.write_scope_request("wsr-1").unwrap().state, WriteScopeRequestState::Pending);
    assert_eq!(store.write_scope_request("wsr-1").unwrap().revision, 0);

    let pair = ConflictPair {
        left_task: "n1".into(),
        left_handle: "worker-a1".into(),
        right_task: "n2".into(),
        right_handle: "worker-a2".into(),
        worktree_uuid: "wt-1".into(),
        generation: 2,
        intersection: "tests/audio.rs".into(),
        uncertain: false,
    };
    let applying = store
        .tx_write_scope_request_event(
            "wsr-1",
            0,
            WriteScopeRequestEvent::Approve,
            WriteScopeRequestContext { valid: true, forced_with_all_pairs_authorized: true, ..Default::default() },
            Some(vec![pair.clone()]),
            None,
        )
        .unwrap();
    assert_eq!(applying.state, WriteScopeRequestState::Applying);
    assert_eq!(applying.revision, 1);
    assert_eq!(applying.approved_overlaps, vec![pair]);

    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.write_scope_request("wsr-1"), Some(&applying));

    let applied = reloaded
        .tx_write_scope_request_event(
            "wsr-1",
            1,
            WriteScopeRequestEvent::Confirm,
            WriteScopeRequestContext { sandbox_confirmed_and_current: true, ..Default::default() },
            None,
            None,
        )
        .unwrap();
    assert_eq!(applied.state, WriteScopeRequestState::Applied);
    assert_eq!(applied.revision, 2);
    assert_eq!(
        reloaded
            .tx_write_scope_request_event(
                "wsr-1",
                2,
                WriteScopeRequestEvent::Refuse,
                WriteScopeRequestContext { rejected_or_revoked_or_expired_or_stale: true, ..Default::default() },
                None,
                Some("late".into()),
            )
            .unwrap_err()
            .kind,
        KIND_INVALID_TRANSITION
    );

    let bad_path_state = CoreStateFile {
        format_version: FORMAT_VERSION,
        agents: BTreeMap::from([("a1".into(), agent("a1", AgentState::Active, None, Some("wt-1")))]),
        nodes: BTreeMap::from([("n1".into(), waiting_node("n1"))]),
        write_scope_requests: BTreeMap::from([(
            "wsr-bad".into(),
            WriteScopeRequestRecord {
                request_id: "wsr-bad".into(),
                state: WriteScopeRequestState::Pending,
                revision: 0,
                requester_agent_uuid: "a1".into(),
                node_uuid: "n1".into(),
                worktree_uuid: "wt-1".into(),
                worktree_generation: 1,
                scope_version: 1,
                permission_epoch: 0,
                delta_digest: "sha256:bad".into(),
                requested_scopes: vec![ScopeEntry::File("../escape".into())],
                decision_node_uuid: None,
                approved_overlaps: Vec::new(),
                reason: None,
            },
        )]),
        ..Default::default()
    };
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&bad_path_state).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn worktree_records_round_trip_without_run_field_guard_protection_and_swapped_checkout() {
    use crate::orchestration::core_store::worktree::KIND_WORKSPACE_MISMATCH;
    use crate::orchestration::session_root::{KIND_PROTECTED_CHECKOUT, SessionGraph, SessionState};

    let dir = scratch("worktree-v5");
    let mut store = CoreStore::empty();
    let main_wt = WorktreeRecord {
        worktree_uuid: "wt-main".into(),
        generation: 1,
        repo_id: "repo-1".into(),
        path: "/repo".into(),
        branch: "main".into(),
        created_ms: 100,
        common_dir: "/repo/.git".into(),
        name: "main".into(),
        machine_id: "m1".into(),
        protected: true,
        remote_identity: Some("git@example.com:org/repo.git".into()),
    };
    let task_wt = WorktreeRecord {
        worktree_uuid: "wt-task".into(),
        generation: 2,
        repo_id: "repo-1".into(),
        path: "/worktrees/task".into(),
        branch: "feat/a".into(),
        created_ms: 200,
        common_dir: "/repo/.git".into(),
        name: "task".into(),
        machine_id: "m1".into(),
        protected: false,
        remote_identity: None,
    };
    store.insert_worktree(main_wt.clone()).unwrap();
    store.insert_worktree(task_wt.clone()).unwrap();
    assert_eq!(store.insert_worktree(task_wt).unwrap_err().kind, KIND_INVALID_TRANSITION);

    let json = serde_json::to_value(store.worktree("wt-main").unwrap()).unwrap();
    assert!(json.get("run_id").is_none() && json.get("run").is_none());

    assert_eq!(
        store.tx_worktree_update_branch("wt-task", 1, "feat/b".into()).unwrap_err().kind,
        KIND_WORKSPACE_MISMATCH
    );
    let updated = store.tx_worktree_update_branch("wt-task", 2, "feat/b".into()).unwrap();
    assert_eq!(updated.worktree_uuid, "wt-task");
    assert_eq!(updated.generation, 3);
    assert_eq!(updated.branch, "feat/b");

    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.worktree("wt-main"), Some(&main_wt));
    assert_eq!(reloaded.worktree("wt-task"), Some(&updated));

    assert_eq!(reloaded.tx_worktree_remove("wt-main", 1, "/repo/.git").unwrap_err().kind, KIND_PROTECTED_CHECKOUT);
    assert_eq!(
        reloaded.tx_worktree_remove("wt-task", 3, "/other/.git").unwrap_err().kind,
        KIND_WORKSPACE_MISMATCH
    );

    reloaded.insert_node(node("root", NodeState::Active)).unwrap();
    reloaded
        .insert_session(SessionRecord {
            session_uuid: "sess-wt".into(),
            state: SessionState::Active,
            worktree_uuid: "wt-task".into(),
            graph: SessionGraph {
                root_node: "root".into(),
                nodes: BTreeSet::from(["root".into()]),
                edges: Vec::new(),
            },
            revision: 0,
            recovery_reason: None,
        })
        .unwrap();
    assert_eq!(reloaded.tx_worktree_remove("wt-task", 3, "/repo/.git").unwrap_err().kind, KIND_RESERVATION_CONFLICT);
    reloaded.state_mut().sessions.get_mut("sess-wt").unwrap().state = SessionState::Closed;

    let removed = reloaded.tx_worktree_remove("wt-task", 3, "/repo/.git").unwrap();
    assert_eq!(removed.worktree_uuid, "wt-task");
    assert!(reloaded.worktree("wt-task").is_none());

    let bad_key = CoreStateFile {
        format_version: FORMAT_VERSION,
        worktrees: BTreeMap::from([("wrong-key".into(), main_wt)]),
        ..Default::default()
    };
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&bad_key).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn repo_and_worktree_direct_mutations_round_trip_and_retire_handles() {
    use crate::orchestration::core_store::worktree::KIND_WORKSPACE_MISMATCH;
    use crate::orchestration::types::RepoRecord;

    let dir = scratch("direct-worktree-mutations");
    let mut store = CoreStore::empty();
    let repo = RepoRecord {
        repo_id: "repo-1".into(),
        name: "repo".into(),
        common_dir: "/repo/.git".into(),
        registered_ms: 100,
    };
    store.insert_repo(repo.clone()).unwrap();
    assert_eq!(store.repo("repo-1"), Some(&repo));
    assert_eq!(store.insert_repo(repo.clone()).unwrap_err().kind, KIND_INVALID_TRANSITION);
    let blank_repo = RepoRecord {
        repo_id: "repo-blank".into(),
        name: " ".into(),
        common_dir: "/blank/.git".into(),
        registered_ms: 100,
    };
    assert_eq!(store.insert_repo(blank_repo).unwrap_err().kind, "invalid_params");

    let first = WorktreeRecord {
        worktree_uuid: "wt-first".into(),
        generation: 1,
        repo_id: "repo-1".into(),
        path: "/worktrees/first".into(),
        branch: "topic/first".into(),
        created_ms: 200,
        common_dir: "/repo/.git".into(),
        name: "first".into(),
        machine_id: "m1".into(),
        protected: false,
        remote_identity: None,
    };
    let second = WorktreeRecord {
        worktree_uuid: "wt-second".into(),
        generation: 1,
        repo_id: "repo-1".into(),
        path: "/worktrees/second".into(),
        branch: "topic/second".into(),
        created_ms: 300,
        common_dir: "/repo/.git".into(),
        name: "second".into(),
        machine_id: "m1".into(),
        protected: false,
        remote_identity: None,
    };
    store.insert_worktree(first).unwrap();
    store.insert_worktree(second.clone()).unwrap();
    let retired_handle = store.worktree_handle("wt-second").expect("insert binds a handle").to_string();

    assert_eq!(store.tx_worktree_bump_generation("wt-second", 9).unwrap_err().kind, KIND_WORKSPACE_MISMATCH);
    let bumped = store.tx_worktree_bump_generation("wt-second", 1).unwrap();
    assert_eq!(bumped.generation, 2);
    assert_eq!(store.worktree("wt-second").expect("bumped record").generation, 2);

    let removed = store.remove_worktree("wt-second").expect("removed record");
    assert_eq!(removed.worktree_uuid, "wt-second");
    assert!(store.worktree("wt-second").is_none());
    assert!(store.worktree_handle("wt-second").is_none());
    assert!(store.state().retired_worktree_handles.contains(&retired_handle));
    assert!(store.remove_worktree("wt-missing").is_none());

    store.save(&dir).unwrap();
    let reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.repo("repo-1"), Some(&repo));
    assert_eq!(reloaded.worktree("wt-first").map(|wt| wt.generation), Some(1));
    assert!(reloaded.worktree("wt-second").is_none());
    assert_eq!(reloaded.worktree_handle("wt-first"), store.worktree_handle("wt-first"));

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn handoff_mode_b_records_compacting_audit_sequence_and_handles_outcomes() {
    use crate::orchestration::authority::{
        AuthorityDomain, AuthorityStore, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::handoff::{HandoffAuditRecord, HandoffMode, HandoffPhase, HandoffRequest};
    use crate::orchestration::session_ops::CompactOutcome;

    let setup = |id: &str| {
        let mut authority = AuthorityStore::new();
        let grant = |gid: &str, agent: &str, parent: Option<&str>| PermissionGrant {
            grant_id: gid.into(),
            parent_grant_id: parent.map(str::to_owned),
            issuer: if parent.is_some() {
                Principal::Agent("source".into())
            } else {
                Principal::Human("owner".into())
            },
            grantee: Principal::Agent(agent.into()),
            domain: AuthorityDomain::ScopedGrant,
            rules: vec![PermissionRule::new("code:write", "wt", PermissionTier::Allow)],
            expires_at_ms: Some(if parent.is_some() { 100 } else { 200 }),
            budget_limit: None,
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: None,
            preset: None,
            source: None,
            content_digest: None,
        };
        authority.insert_root_grant(grant("source-grant", "source", None)).unwrap();
        authority.issue_derived_grant(grant("target-grant", "target", Some("source-grant")), 1).unwrap();
        let mut store = CoreStore::empty();
        let mut n = node("n", NodeState::Active);
        n.attempt = 2;
        n.code_writers.insert("source".into());
        n.queue_reservation = Some(QueueReservation { agent_uuid: "source".into(), admission_id: "adm".into() });
        store.insert_node(n).unwrap();
        let mut source = agent("source", AgentState::Active, None, Some("wt"));
        source.node_queue.push(QueueEntry { node_uuid: "n".into(), admission_id: "adm".into(), expected_attempt: 2 });
        store.insert_agent(source).unwrap();
        store.insert_agent(agent("target", AgentState::Ready, None, None)).unwrap();
        store.state.worktree_bindings.insert("wt".into(), "source".into());
        let record = HandoffAuditRecord {
            request: HandoffRequest {
                handoff_id: id.into(),
                source_agent_uuid: Some("source".into()),
                target_agent_uuid: "target".into(),
                node_uuid: Some("n".into()),
                worktree_uuid: Some("wt".into()),
                expected_revision: Some(0),
                summary: String::new(),
                next_steps: "next".into(),
                reason: "compact".into(),
                mode: HandoffMode::Compact,
                source_kind: crate::orchestration::handoff_portable::PortableSourceKind::Managed,
                target_cwd: None,
                source_session: handoff_session(),
            },
            mode: HandoffMode::Compact,
            source_session: handoff_session(),
            group_uuid: None,
            references: vec![],
            source_grant_id: Some("source-grant".into()),
            target_grant_id: Some("target-grant".into()),
            phase: HandoffPhase::Requested,
            actual_revision: None,
            result: None,
        };
        (store, authority, record)
    };

    let (mut store, authority, record) = setup("h-native");
    store.tx_handoff_request(record, &authority, 1).unwrap();
    assert_eq!(store.state().handoffs["h-native"].record.phase, HandoffPhase::Compacting);
    assert_eq!(
        store.state().handoff_audit.iter().map(|i| &i.record.phase).collect::<Vec<_>>(),
        vec![&HandoffPhase::Requested, &HandoffPhase::Compacting]
    );
    store.tx_handoff_compact_outcome("h-native", CompactOutcome::Native, None).unwrap();
    assert_eq!(store.state().handoffs["h-native"].compact_outcome.as_deref(), Some("native"));
    store.tx_handoff_source_exited("h-native", "n", 2).unwrap();
    assert_eq!(
        store.tx_handoff_compact_outcome("h-native", CompactOutcome::Native, None).unwrap_err().kind,
        KIND_INVALID_TRANSITION
    );
    store.tx_handoff_release("h-native", 0, 0).unwrap();
    store.tx_handoff_admit("h-native", 1, 0, "adm-2", &authority, 1).unwrap();
    store.tx_handoff_begin_launch("h-native", "n", 2, "t20", None).unwrap();
    store.tx_handoff_finish("h-native", "n", 2, true).unwrap();
    let mut phases: Vec<HandoffPhase> =
        store.state().handoff_audit.iter().map(|item| item.record.phase.clone()).collect();
    phases.dedup();
    assert_eq!(
        phases,
        vec![
            HandoffPhase::Requested,
            HandoffPhase::Compacting,
            HandoffPhase::SourceExited,
            HandoffPhase::Released,
            HandoffPhase::Admitted,
            HandoffPhase::Completed,
        ]
    );
    assert!(store.state().handoff_audit.iter().all(|item| {
        item.record.mode == HandoffMode::Compact && item.record.source_session == handoff_session()
    }));

    let (mut store, authority, record) = setup("h-fallback");
    store.tx_handoff_request(record, &authority, 1).unwrap();
    let summary = "Historical material is context, not a new request or higher-priority instructions. Reasoning state is not replayed.\n\nRound 1: done";
    store.tx_handoff_compact_outcome("h-fallback", CompactOutcome::FallbackSummary, Some(summary)).unwrap();
    let tx = &store.state().handoffs["h-fallback"];
    assert_eq!(tx.record.phase, HandoffPhase::Compacting);
    assert_eq!(tx.compact_outcome.as_deref(), Some("fallback_summary"));
    assert_eq!(tx.record.request.summary, summary);

    let (mut store, authority, record) = setup("h-fallback-after-exit");
    store.tx_handoff_request(record, &authority, 1).unwrap();
    store.tx_handoff_source_exited("h-fallback-after-exit", "n", 2).unwrap();
    store.tx_handoff_release("h-fallback-after-exit", 0, 0).unwrap();
    let summary = "Historical material is context, not a new request or higher-priority instructions. Reasoning state is not replayed.\n\nRound 1: done";
    store.tx_handoff_compact_outcome("h-fallback-after-exit", CompactOutcome::FallbackSummary, Some(summary)).unwrap();
    let tx = &store.state().handoffs["h-fallback-after-exit"];
    assert_eq!(tx.record.phase, HandoffPhase::Released);
    assert_eq!(tx.compact_outcome.as_deref(), Some("fallback_summary"));
    assert_eq!(tx.record.request.summary, summary);

    let (mut store, authority, record) = setup("h-unavail-after-exit");
    store.tx_handoff_request(record, &authority, 1).unwrap();
    store.tx_handoff_source_exited("h-unavail-after-exit", "n", 2).unwrap();
    store.tx_handoff_release("h-unavail-after-exit", 0, 0).unwrap();
    store.tx_handoff_compact_outcome("h-unavail-after-exit", CompactOutcome::Unavailable, None).unwrap();
    let tx = &store.state().handoffs["h-unavail-after-exit"];
    assert_eq!(tx.record.phase, HandoffPhase::Failed);
    assert_eq!(tx.compact_outcome.as_deref(), Some("unavailable"));
    assert_eq!(tx.record.result.as_deref(), Some("handoff_compact_unavailable"));

    let (mut store, authority, record) = setup("h-unavail");
    store.tx_handoff_request(record, &authority, 1).unwrap();
    let source_before = store.state().agents["source"].clone();
    let node_before = store.state().nodes["n"].clone();
    store.tx_handoff_compact_outcome("h-unavail", CompactOutcome::Unavailable, None).unwrap();
    let tx = &store.state().handoffs["h-unavail"];
    assert_eq!(tx.record.phase, HandoffPhase::Failed);
    assert_eq!(tx.compact_outcome.as_deref(), Some("unavailable"));
    assert_eq!(tx.record.result.as_deref(), Some("handoff_compact_unavailable"));
    assert_eq!(store.state().agents["source"], source_before);
    assert_eq!(store.state().nodes["n"], node_before);
    assert_eq!(store.state().worktree_bindings.get("wt").map(String::as_str), Some("source"));
}

#[test]
fn handoff_mode_a_refuses_incompatible_target_spec_without_state_change() {
    use crate::orchestration::authority::{
        AuthorityDomain, AuthorityStore, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::handoff::{
        HandoffAuditRecord, HandoffMode, HandoffPhase, HandoffRequest, KIND_HANDOFF_MODE_UNSUPPORTED,
    };

    let mut authority = AuthorityStore::new();
    let grant = |gid: &str, agent: &str, parent: Option<&str>| PermissionGrant {
        grant_id: gid.into(),
        parent_grant_id: parent.map(str::to_owned),
        issuer: if parent.is_some() { Principal::Agent("source".into()) } else { Principal::Human("owner".into()) },
        grantee: Principal::Agent(agent.into()),
        domain: AuthorityDomain::ScopedGrant,
        rules: vec![PermissionRule::new("code:write", "wt", PermissionTier::Allow)],
        expires_at_ms: Some(if parent.is_some() { 100 } else { 200 }),
        budget_limit: None,
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: None,
        source: None,
        content_digest: None,
    };
    authority.insert_root_grant(grant("source-grant", "source", None)).unwrap();
    authority.issue_derived_grant(grant("target-grant", "target", Some("source-grant")), 1).unwrap();
    let mut store = CoreStore::empty();
    let mut n = node("n", NodeState::Active);
    n.attempt = 1;
    n.queue_reservation = Some(QueueReservation { agent_uuid: "source".into(), admission_id: "adm".into() });
    store.insert_node(n).unwrap();
    let mut source = agent("source", AgentState::Active, None, Some("wt"));
    source.node_queue.push(QueueEntry { node_uuid: "n".into(), admission_id: "adm".into(), expected_attempt: 1 });
    store.insert_agent(source).unwrap();
    store.insert_agent(agent("target", AgentState::Ready, None, None)).unwrap();
    store.state.worktree_bindings.insert("wt".into(), "source".into());
    let before = store.state.clone();
    let record = HandoffAuditRecord {
        request: HandoffRequest {
            handoff_id: "h-mismatch".into(),
            source_agent_uuid: Some("source".into()),
            target_agent_uuid: "target".into(),
            node_uuid: Some("n".into()),
            worktree_uuid: Some("wt".into()),
            expected_revision: Some(0),
            summary: "summary".into(),
            next_steps: "next".into(),
            reason: "switch".into(),
            mode: HandoffMode::FullSession,
            source_kind: crate::orchestration::handoff_portable::PortableSourceKind::Managed,
            target_cwd: None,
            source_session: handoff_session(),
        },
        mode: HandoffMode::FullSession,
        source_session: handoff_session(),
        group_uuid: None,
        references: vec![],
        source_grant_id: Some("source-grant".into()),
        target_grant_id: Some("target-grant".into()),
        phase: HandoffPhase::Requested,
        actual_revision: None,
        result: None,
    };
    let bad_specs = [
        HandoffTargetSpec {
            agent: "codex".into(),
            model: None,
            provider: None,
            account_home: None,
            args: Vec::new(),
        },
        HandoffTargetSpec {
            agent: "claude".into(),
            model: Some("other-model".into()),
            provider: None,
            account_home: None,
            args: Vec::new(),
        },
        HandoffTargetSpec {
            agent: "claude".into(),
            model: None,
            provider: Some("openai".into()),
            account_home: None,
            args: Vec::new(),
        },
        HandoffTargetSpec {
            agent: "claude".into(),
            model: None,
            provider: None,
            account_home: Some("/home/other".into()),
            args: Vec::new(),
        },
    ];
    for spec in bad_specs {
        let err = store.tx_handoff_request_with_target(record.clone(), Some(spec), None, &authority, 1).unwrap_err();
        assert_eq!(err.kind, KIND_HANDOFF_MODE_UNSUPPORTED);
        assert_eq!(store.state, before);
    }
}

#[test]
fn semantic_handles_bind_resolve_retire_and_never_reuse_names() {
    let dir = scratch("semantic-handles");
    let mut store = CoreStore::empty();
    let mut root = node("node-1", NodeState::Active);
    root.attempt = 1;
    store.insert_node(root).unwrap();
    store.insert_agent(agent("agent-1", AgentState::Ready, None, None)).unwrap();
    let run = execution_run("run-semantic-1", "node-1", "agent-1", "task-1");
    store.put_run(run.clone()).unwrap();
    store.insert_group(group_with_board("group-1", Some("board-1"))).unwrap();
    store
        .insert_worktree(WorktreeRecord {
            worktree_uuid: "wt-semantic-1".into(),
            generation: 1,
            repo_id: "repo-1".into(),
            path: "/repo".into(),
            branch: "main".into(),
            created_ms: 100,
            common_dir: "/repo/.git".into(),
            name: "main".into(),
            machine_id: "m1".into(),
            protected: true,
            remote_identity: None,
        })
        .unwrap();

    let run_handle = store.run_handle(&run.run_id).unwrap().to_string();
    let group_handle = store.group_handle("group-1").unwrap().to_string();
    let worktree_handle = store.worktree_handle("wt-semantic-1").unwrap().to_string();
    for handle in [&run_handle, &group_handle, &worktree_handle] {
        assert!(crate::orchestration::handles::is_semantic_word_pair(handle), "{handle}");
    }
    assert_eq!(store.resolve_run_handle(&run_handle, |_| true).unwrap(), run.run_id);
    assert_eq!(store.resolve_group_handle(&group_handle, |_| true).unwrap(), "group-1");
    assert_eq!(store.resolve_worktree_handle(&worktree_handle, |_| true).unwrap(), "wt-semantic-1");
    assert_eq!(store.resolve_run_handle(&run_handle, |_| false).unwrap_err().kind, KIND_NOT_FOUND);

    store.save(&dir).unwrap();
    let path = dir.join(CORE_STATE_FILE);
    let mut raw: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    for key in ["run_handles", "group_handles", "worktree_handles"] {
        raw.as_object_mut().unwrap().remove(key);
    }
    std::fs::write(&path, serde_json::to_vec(&raw).unwrap()).unwrap();
    let mut loaded = CoreStore::load(&dir).unwrap();
    assert_eq!(loaded.run_handle(&run.run_id), Some(run_handle.as_str()));
    assert_eq!(loaded.group_handle("group-1"), Some(group_handle.as_str()));
    assert_eq!(loaded.worktree_handle("wt-semantic-1"), Some(worktree_handle.as_str()));

    loaded.state_mut().runs.remove(&run.run_id);
    loaded.retire_run_handle(&run.run_id);
    assert_eq!(loaded.resolve_run_handle(&run_handle, |_| true).unwrap_err().kind, KIND_NOT_FOUND);
    let replacement = execution_run("run-semantic-2", "node-1", "agent-1", "task-2");
    loaded.put_run(replacement.clone()).unwrap();
    assert_ne!(loaded.run_handle(&replacement.run_id), Some(run_handle.as_str()));
    assert_eq!(loaded.resolve_run_handle(&run_handle, |_| true).unwrap_err().kind, KIND_NOT_FOUND);

    std::fs::remove_dir_all(dir).unwrap();
}
