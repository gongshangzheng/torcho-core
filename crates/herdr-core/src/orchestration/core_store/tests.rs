use super::*;
use crate::orchestration::authority::Principal;
use crate::orchestration::core_sm::{
    AgentWindowMode, KIND_DECISION_PENDING, KIND_PARENT_INTEGRITY, NodeTransitionContext, NodeWaitInfo,
    apply_node_event,
};
use crate::orchestration::core_store::decision_tree::{DecisionStatus, DecisionTickOutcome};
use crate::orchestration::decision_tree::{
    DecisionCursor, DecisionTree, KIND_DECISION_TREE_CYCLE, LeafAction, NextTarget, QuestionNode,
};
use std::path::PathBuf;

fn handoff_session() -> crate::orchestration::role_adapters::SessionRef {
    crate::orchestration::role_adapters::SessionRef {
        agent: "claude".into(),
        native_session_id: "sess-1".into(),
        provider: "anthropic".into(),
        model: "claude-sonnet-4".into(),
        account_home: "/home/pi".into(),
    }
}

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("hc-core-store-{tag}-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    dir
}

fn node(id: &str, state: NodeState) -> NodeRow {
    NodeRow {
        node_uuid: id.into(),
        handle: format!("node-{id}"),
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

fn agent(id: &str, state: AgentState, parent: Option<&str>, worktree: Option<&str>) -> AgentRow {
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
        provider: None,
        account_home: None,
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
            provider: None,
            account_home: None,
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

    std::fs::write(dir.join("runs.json"), b"{}").unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_LEGACY_FORMAT_REFUSED);
    std::fs::remove_file(dir.join("runs.json")).unwrap();

    std::fs::write(dir.join("leases.json"), b"{}").unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_LEGACY_FORMAT_REFUSED);
    std::fs::remove_file(dir.join("leases.json")).unwrap();

    std::fs::write(dir.join(CORE_STATE_FILE), br#"{"format_version":1}"#).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_FORMAT_VERSION_MISMATCH);

    std::fs::write(dir.join(CORE_STATE_FILE), br#"{"format_version":2}"#).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_FORMAT_VERSION_MISMATCH);

    std::fs::write(dir.join(CORE_STATE_FILE), br#"{"format_version":3,"legacy_field":true}"#).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    std::fs::write(
        dir.join(CORE_STATE_FILE),
        br#"{"format_version":3,"nodes":{"n1":{"node_uuid":"n1","revision":0,"state":"ready","attempt":0}}}"#,
    )
    .unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    std::fs::remove_dir_all(dir).unwrap();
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

    let mut empty_agent = agent("uuid-empty", AgentState::Ready, None, None);
    empty_agent.handle = "   ".into();
    assert_eq!(store.insert_agent(empty_agent).unwrap_err().kind, KIND_INVALID_TRANSITION);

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

fn decision_tree_fixture() -> DecisionTree {
    let question = |id: &str, prompt: &str, pairs: Vec<(&str, NextTarget)>| QuestionNode {
        id: id.to_string(),
        prompt: prompt.to_string(),
        options: pairs.into_iter().map(|(slug, target)| (slug.to_string(), target)).collect(),
    };
    let questions = [
        question(
            "q1",
            "  Pick   a\n path ",
            vec![
                ("go_deeper", NextTarget::Question { id: "q2".into() }),
                ("finish_here", NextTarget::Leaf { action: LeafAction::Continue }),
            ],
        ),
        question(
            "q2",
            "Confirm the leaf",
            vec![
                ("ask_owner", NextTarget::Leaf { action: LeafAction::Escalate }),
                ("cancel_now", NextTarget::Leaf { action: LeafAction::Cancel }),
                ("keep_going", NextTarget::Leaf { action: LeafAction::Continue }),
                ("replan_now", NextTarget::Leaf { action: LeafAction::Replan }),
            ],
        ),
    ];
    DecisionTree {
        tree_id: "triage".into(),
        root_id: "q1".into(),
        max_depth: 3,
        timeout_action: LeafAction::Escalate,
        questions: questions.into_iter().map(|n| (n.id.clone(), n)).collect(),
    }
}

fn store_with_started_decision() -> (CoreStore, Principal) {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();
    let owner = Principal::Human("owner-1".into());
    store.start_decision("n1", "triage", &owner, 1_000, 30_000).unwrap();
    (store, owner)
}

#[test]
fn decision_trees_are_validated_and_persisted_in_the_single_snapshot() {
    let dir = scratch("decision-trees");
    let mut store = CoreStore::empty();
    store.put_decision_tree(decision_tree_fixture()).unwrap();

    let before = store.state().clone();
    let mut cyclic = decision_tree_fixture();
    cyclic
        .questions
        .get_mut("q2")
        .unwrap()
        .options
        .insert("back_to_root".into(), NextTarget::Question { id: "q1".into() });
    assert_eq!(store.put_decision_tree(cyclic).unwrap_err().kind, KIND_DECISION_TREE_CYCLE);
    assert_eq!(store.state(), &before);

    store.save(&dir).unwrap();
    let loaded = CoreStore::load(&dir).unwrap();
    assert_eq!(loaded.state().decision_trees["triage"], decision_tree_fixture());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn decision_start_suspends_the_active_node_and_rejects_bad_starts() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.insert_node(node("n2", NodeState::Ready)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();
    let owner = Principal::Human("owner-1".into());

    let cursor = store.start_decision("n1", "triage", &owner, 1_000, 30_000).unwrap();
    assert_eq!(
        cursor,
        DecisionCursor {
            tree_id: "triage".into(),
            current_question_id: "q1".into(),
            chosen_path: Vec::new(),
            expires_at: 31_000,
        }
    );
    let row = store.state().nodes["n1"].clone();
    assert_eq!(row.state, NodeState::Waiting);
    assert_eq!(row.revision, 1);
    assert_eq!(row.decision_cursor, Some(cursor));
    let wait = row.wait.as_ref().unwrap();
    assert_eq!(wait.wait_reason, "decision_pending: triage/q1");
    assert_eq!(wait.wait_owner, "human:owner-1");
    assert_eq!(wait.release_event, "signal_ready");
    assert_eq!(wait.return_point, "decision_tree");

    assert_eq!(store.start_decision("n1", "triage", &owner, 1_000, 30_000).unwrap_err().kind, KIND_INVALID_TRANSITION);
    assert_eq!(store.start_decision("n2", "triage", &owner, 1_000, 30_000).unwrap_err().kind, KIND_INVALID_TRANSITION);
    assert_eq!(store.start_decision("missing", "triage", &owner, 1_000, 30_000).unwrap_err().kind, KIND_NOT_FOUND);
    assert_eq!(store.start_decision("n2", "missing_tree", &owner, 1_000, 30_000).unwrap_err().kind, KIND_NOT_FOUND);
    assert_eq!(
        store.start_decision("n2", "triage", &Principal::Agent("  ".into()), 1_000, 30_000).unwrap_err().kind,
        "invalid_params"
    );
}

#[test]
fn decision_start_with_complete_path_executes_the_leaf_action_immediately() {
    let make = || {
        let mut store = CoreStore::empty();
        store.insert_node(node("n1", NodeState::Active)).unwrap();
        store.put_decision_tree(decision_tree_fixture()).unwrap();
        store
    };
    let owner = Principal::Human("owner-1".into());

    for (path, action, chosen_path, state, revision) in [
        ("q1=finish_here", LeafAction::Continue, vec!["finish_here"], NodeState::Active, 2),
        ("q1=go_deeper,q2=keep_going", LeafAction::Continue, vec!["go_deeper", "keep_going"], NodeState::Active, 3),
        ("q1=go_deeper,q2=replan_now", LeafAction::Replan, vec!["go_deeper", "replan_now"], NodeState::Ready, 4),
        ("q1=go_deeper,q2=cancel_now", LeafAction::Cancel, vec!["go_deeper", "cancel_now"], NodeState::Cancelled, 3),
    ] {
        let mut store = make();
        let receipt = store.start_decision_with_path("n1", "triage", &owner, Some(path), 1_000, 30_000).unwrap();
        assert_eq!(receipt.leaf_action, Some(action), "{path}");
        assert_eq!(receipt.chosen_path, chosen_path);
        assert_eq!(receipt.cursor, None, "{path}");
        assert_eq!(receipt.pending_hint, None, "{path}");
        let row = &store.state().nodes["n1"];
        assert_eq!(row.state, state, "{path}");
        assert!(row.wait.is_none(), "{path}");
        assert!(row.decision_cursor.is_none(), "{path}");
        assert_eq!(row.revision, revision, "{path}");
    }

    let mut store = make();
    let receipt = store
        .start_decision_with_path("n1", "triage", &owner, Some("q1=go_deeper,q2=ask_owner"), 1_000, 30_000)
        .unwrap();
    assert_eq!(receipt.leaf_action, Some(LeafAction::Escalate));
    assert_eq!(receipt.chosen_path, vec!["go_deeper".to_string(), "ask_owner".to_string()]);
    assert_eq!(receipt.cursor, None);
    assert_eq!(receipt.pending_hint, None);
    let row = &store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Waiting);
    assert!(row.decision_cursor.is_none());
    let wait = row.wait.as_ref().unwrap();
    assert_eq!(wait.wait_reason, "needs_authority: escalate");
    assert_eq!(wait.wait_owner, "human:owner-1");
    assert_eq!(wait.return_point, "decision_tree:triage:go_deeper/ask_owner");
}

#[test]
fn decision_start_with_invalid_or_partial_path_parks_at_the_first_unresolved_node() {
    let make = || {
        let mut store = CoreStore::empty();
        store.insert_node(node("n1", NodeState::Active)).unwrap();
        store.put_decision_tree(decision_tree_fixture()).unwrap();
        store
    };
    let owner = Principal::Human("owner-1".into());

    for (path, question_id, chosen_path) in [
        ("q2=finish_here", "q1", vec![]),
        ("q1=missing_slug", "q1", vec![]),
        ("q1=Keep_going", "q1", vec![]),
        ("q1=go_deeper", "q2", vec!["go_deeper"]),
        ("q1=go_deeper,q2=missing_slug", "q2", vec!["go_deeper"]),
        ("q1=go_deeper,q2=keep_going,extra", "q2", vec!["go_deeper"]),
    ] {
        let mut store = make();
        let receipt = store.start_decision_with_path("n1", "triage", &owner, Some(path), 1_000, 30_000).unwrap();
        assert_eq!(receipt.leaf_action, None, "{path}");
        assert_eq!(receipt.chosen_path, chosen_path, "{path}");
        let cursor = receipt.cursor.expect("pending cursor");
        assert_eq!(cursor.current_question_id, question_id, "{path}");
        assert_eq!(cursor.chosen_path, chosen_path, "{path}");
        let hint = receipt.pending_hint.expect("pending hint");
        assert_eq!(hint.lines().count(), 1, "{path}: {hint}");
        assert!(hint.starts_with(&format!("decision pending: triage/{question_id}")), "{path}: {hint}");
        let row = &store.state().nodes["n1"];
        assert_eq!(row.state, NodeState::Waiting, "{path}");
        assert_eq!(row.revision, 1 + chosen_path.len() as u64, "{path}");
        assert_eq!(row.decision_cursor, Some(cursor), "{path}");
        let wait = row.wait.as_ref().unwrap();
        assert_eq!(wait.wait_reason, format!("decision_pending: triage/{question_id}"), "{path}");
        assert_eq!(wait.wait_owner, "human:owner-1", "{path}");
        assert_eq!(wait.return_point, "decision_tree", "{path}");
    }

    let mut store = make();
    store.start_decision_with_path("n1", "triage", &owner, Some("q1=go_deeper"), 1_000, 30_000).unwrap();
    let answered = store.answer_decision("n1", "keep_going", None, 2_000).unwrap();
    assert_eq!(answered.leaf_action, Some(LeafAction::Continue));
    assert_eq!(store.state().nodes["n1"].state, NodeState::Active);
}

#[test]
fn decision_answer_advances_the_question_and_keeps_the_node_waiting() {
    let (mut store, _) = store_with_started_decision();

    let receipt = store.answer_decision("n1", "go_deeper", None, 2_000).unwrap();
    assert_eq!(receipt.leaf_action, None);
    assert_eq!(receipt.chosen_path, vec!["go_deeper".to_string()]);
    assert_eq!(
        receipt.pending_hint.as_deref(),
        Some(
            "decision pending: triage/q2 (2/3) | Confirm the leaf | options: ask_owner, cancel_now, keep_going, replan_now | expires_at=31000"
        )
    );
    let row = store.state().nodes["n1"].clone();
    assert_eq!(row.state, NodeState::Waiting);
    assert_eq!(row.wait.as_ref().unwrap().wait_reason, "decision_pending: triage/q2");
    assert_eq!(row.decision_cursor.as_ref().unwrap().current_question_id, "q2");
    assert_eq!(row.decision_cursor.as_ref().unwrap().chosen_path, vec!["go_deeper".to_string()]);

    let mut probe = row.clone();
    let err = apply_node_event(
        &mut probe,
        NodeEvent::SignalReady,
        &NodeTransitionContext { release_condition_revalidated: true, ..Default::default() },
    )
    .unwrap_err();
    assert_eq!(err.kind, KIND_DECISION_PENDING);
    assert_eq!(probe.state, NodeState::Waiting);
}

#[test]
fn decision_answer_rejections_leave_node_and_cursor_untouched() {
    let (mut store, _) = store_with_started_decision();
    let before = store.state().nodes["n1"].clone();

    let err = store.answer_decision("n1", "missing_slug", None, 2_000).unwrap_err();
    assert_eq!(err.kind, "unknown_decision_option");
    assert_eq!(store.state().nodes["n1"], before);

    let err = store.answer_decision("n1", "go_deeper", None, 31_000).unwrap_err();
    assert_eq!(err.kind, "decision_cursor_expired");
    assert_eq!(store.state().nodes["n1"], before);

    assert_eq!(store.answer_decision("missing", "go_deeper", None, 2_000).unwrap_err().kind, KIND_NOT_FOUND);
    let mut plain = CoreStore::empty();
    plain.insert_node(node("n1", NodeState::Active)).unwrap();
    assert_eq!(plain.answer_decision("n1", "go_deeper", None, 2_000).unwrap_err().kind, KIND_NOT_FOUND);
}

#[test]
fn decision_leaf_actions_map_to_continue_replan_cancel_and_escalate() {
    let leaf = |slug: &str, reason: Option<&str>| {
        let (mut store, _) = store_with_started_decision();
        store.answer_decision("n1", "go_deeper", None, 2_000).unwrap();
        let receipt = store.answer_decision("n1", slug, reason, 3_000).unwrap();
        (store, receipt)
    };

    let (store, receipt) = leaf("keep_going", None);
    assert_eq!(receipt.leaf_action, Some(LeafAction::Continue));
    assert_eq!(receipt.chosen_path, vec!["go_deeper".to_string(), "keep_going".to_string()]);
    assert_eq!(receipt.cursor, None);
    assert_eq!(receipt.pending_hint, None);
    let row = &store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Active);
    assert!(row.wait.is_none());
    assert!(row.decision_cursor.is_none());

    let (store, _) = leaf("replan_now", None);
    let row = &store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Ready);
    assert!(row.wait.is_none());
    assert!(row.decision_cursor.is_none());

    let (store, _) = leaf("cancel_now", None);
    let row = &store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Cancelled);
    assert!(row.wait.is_none());
    assert!(row.decision_cursor.is_none());

    let (store, receipt) = leaf("ask_owner", Some("owner must decide"));
    assert_eq!(receipt.leaf_action, Some(LeafAction::Escalate));
    let row = &store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Waiting);
    assert!(row.decision_cursor.is_none());
    let wait = row.wait.as_ref().unwrap();
    assert_eq!(wait.wait_reason, "needs_authority: owner must decide");
    assert_eq!(wait.wait_owner, "human:owner-1");
    assert_eq!(wait.return_point, "decision_tree:triage:go_deeper/ask_owner");

    let (store, _) = leaf("ask_owner", None);
    assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().wait_reason, "needs_authority: escalate");
}

#[test]
fn escalate_decision_rewrites_wait_and_returns_the_recovery_payload() {
    let (mut store, _) = store_with_started_decision();
    store.answer_decision("n1", "go_deeper", None, 2_000).unwrap();

    let escalation = store.escalate_decision("n1", &Principal::Human("boss".into()), "  needs approval  ").unwrap();
    assert_eq!(escalation.tree_id, "triage");
    assert_eq!(escalation.question_id, "q2");
    assert_eq!(escalation.chosen_path, vec!["go_deeper".to_string()]);
    assert_eq!(escalation.return_point, "decision_tree:triage:go_deeper");
    assert_eq!(escalation.needs_you_id, "needs-you-1");
    let row = &store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Waiting);
    assert!(row.decision_cursor.is_none());
    let wait = row.wait.as_ref().unwrap();
    assert_eq!(wait.wait_reason, "needs_authority: needs approval");
    assert_eq!(wait.wait_owner, "human:boss");
    assert_eq!(wait.return_point, "decision_tree:triage:go_deeper");
    assert_eq!(wait.needs_you_id.as_deref(), Some("needs-you-1"));
    assert_eq!(store.node_uuid_by_needs_you_id("needs-you-1").unwrap().as_deref(), Some("n1"));
    assert_eq!(store.node_uuid_by_needs_you_id("needs-you-99").unwrap(), None);
    assert_eq!(store.node_uuid_by_needs_you_id("bad").unwrap_err().kind, "invalid_params");
    assert_eq!(
        store.escalate_decision("n1", &Principal::Human("boss".into()), "again").unwrap_err().kind,
        KIND_NOT_FOUND
    );

    let (mut store, _) = store_with_started_decision();
    assert_eq!(
        store.escalate_decision("n1", &Principal::Human("boss".into()), "   ").unwrap_err().kind,
        "invalid_params"
    );
    assert_eq!(store.escalate_decision("n1", &Principal::Agent(" ".into()), "why").unwrap_err().kind, "invalid_params");
    store.escalate_decision("n1", &Principal::Human("boss".into()), "why").unwrap();
    assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().wait_reason, "needs_authority: why");
}

#[test]
fn tick_decision_converges_expired_cursors_in_node_order_and_is_idempotent() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.insert_node(node("n2", NodeState::Active)).unwrap();
    store.insert_node(node("n3", NodeState::Active)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();
    let owner = Principal::Human("owner-1".into());
    store.start_decision("n1", "triage", &owner, 1_000, 1_000).unwrap();
    store.start_decision("n2", "triage", &owner, 1_000, 1_000).unwrap();
    store.start_decision("n3", "triage", &owner, 1_000, 9_000).unwrap();

    assert!(store.tick_decision(1_999).unwrap().is_empty());

    let outcomes = store.tick_decision(2_000).unwrap();
    assert_eq!(
        outcomes,
        vec![
            DecisionTickOutcome { node_uuid: "n1".into(), action: LeafAction::Escalate, chosen_path: Vec::new() },
            DecisionTickOutcome { node_uuid: "n2".into(), action: LeafAction::Escalate, chosen_path: Vec::new() },
        ]
    );
    let row = store.state().nodes["n1"].clone();
    assert_eq!(row.state, NodeState::Waiting);
    assert!(row.decision_cursor.is_none());
    let wait = row.wait.as_ref().unwrap();
    assert_eq!(wait.wait_reason, "needs_authority: timeout");
    assert_eq!(wait.wait_owner, "human:owner-1");
    assert_eq!(wait.return_point, "decision_tree:triage:");
    assert_eq!(wait.needs_you_id.as_deref(), Some("needs-you-1"));
    assert_eq!(store.state().nodes["n2"].wait.as_ref().unwrap().needs_you_id.as_deref(), Some("needs-you-2"));
    assert_eq!(store.state().nodes["n3"].wait.as_ref().unwrap().needs_you_id.as_deref(), Some("needs-you-3"));
    assert!(store.tick_decision(2_000).unwrap().is_empty());

    let outcomes = store.tick_decision(10_000).unwrap();
    assert_eq!(
        outcomes,
        vec![DecisionTickOutcome { node_uuid: "n3".into(), action: LeafAction::Escalate, chosen_path: Vec::new() }]
    );

    let mut replan_store = CoreStore::empty();
    replan_store.insert_node(node("n1", NodeState::Active)).unwrap();
    let mut replan_tree = decision_tree_fixture();
    replan_tree.timeout_action = LeafAction::Replan;
    replan_store.put_decision_tree(replan_tree).unwrap();
    replan_store.start_decision("n1", "triage", &owner, 0, 10).unwrap();
    let outcomes = replan_store.tick_decision(10).unwrap();
    assert_eq!(outcomes[0].action, LeafAction::Replan);
    let row = &replan_store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Ready);
    assert!(row.wait.is_none());
    assert!(row.decision_cursor.is_none());
}

#[test]
fn decision_status_projects_the_cursor_and_pending_hint() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();
    let idle = store.decision_status("n1").unwrap();
    assert_eq!(idle, DecisionStatus { cursor: None, pending_hint: None });
    assert_eq!(store.decision_status("missing").unwrap_err().kind, KIND_NOT_FOUND);

    store.start_decision("n1", "triage", &Principal::Human("owner-1".into()), 1_000, 30_000).unwrap();
    let status = store.decision_status("n1").unwrap();
    assert_eq!(
        status.pending_hint.as_deref(),
        Some("decision pending: triage/q1 (1/3) | Pick a path | options: finish_here, go_deeper | expires_at=31000")
    );
    assert_eq!(status.cursor.unwrap().current_question_id, "q1");

    store.answer_decision("n1", "finish_here", None, 2_000).unwrap();
    assert_eq!(store.decision_status("n1").unwrap(), DecisionStatus { cursor: None, pending_hint: None });
}

#[test]
fn load_and_transactions_reject_invalid_persisted_trees_and_broken_cursors() {
    let dir = scratch("decision-load");

    let mut cyclic = decision_tree_fixture();
    cyclic
        .questions
        .get_mut("q1")
        .unwrap()
        .options
        .insert("loop_home".into(), NextTarget::Question { id: "q1".into() });
    let state = CoreStateFile {
        format_version: FORMAT_VERSION,
        decision_trees: BTreeMap::from([("triage".into(), cyclic)]),
        ..Default::default()
    };
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&state).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_DECISION_TREE_CYCLE);

    let cursor = DecisionCursor {
        tree_id: "triage".into(),
        current_question_id: "q1".into(),
        chosen_path: Vec::new(),
        expires_at: 10,
    };
    let mut broken_cases = Vec::new();
    let mut active_cursor = node("n1", NodeState::Active);
    active_cursor.decision_cursor = Some(cursor.clone());
    broken_cases.push((BTreeMap::from([("triage".into(), decision_tree_fixture())]), active_cursor));

    let mut unknown_tree = node("n1", NodeState::Waiting);
    unknown_tree.decision_cursor = Some(cursor.clone());
    broken_cases.push((BTreeMap::new(), unknown_tree));

    let mut unknown_question = node("n1", NodeState::Waiting);
    unknown_question.decision_cursor = Some(DecisionCursor { current_question_id: "q9".into(), ..cursor.clone() });
    broken_cases.push((BTreeMap::from([("triage".into(), decision_tree_fixture())]), unknown_question));

    for (decision_trees, row) in broken_cases {
        let state = CoreStateFile {
            format_version: FORMAT_VERSION,
            decision_trees,
            nodes: BTreeMap::from([(row.node_uuid.clone(), row)]),
            ..Default::default()
        };
        std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&state).unwrap()).unwrap();
        assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);
    }
    std::fs::remove_dir_all(dir).unwrap();

    let (mut store, _) = store_with_started_decision();
    store.state_mut().nodes.get_mut("n1").unwrap().state = NodeState::Active;
    let err = store
        .tx_admission(AdmissionTx {
            node_uuid: "n1".into(),
            expected_node_revision: 0,
            agent_uuid: "a1".into(),
            expected_agent_revision: 0,
            admission_id: "adm-1".into(),
            worktree_uuid: None,
        })
        .unwrap_err();
    assert_eq!(err.kind, KIND_RECOVERY_REQUIRED);
}

#[test]
fn needs_you_id_persists_monotonically_and_load_rejects_invalid_or_duplicate_links() {
    let dir = scratch("needs-you-links");
    let (mut store, _) = store_with_started_decision();
    assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().needs_you_id.as_deref(), Some("needs-you-1"));
    store.answer_decision("n1", "go_deeper", None, 2_000).unwrap();
    assert_eq!(
        store.state().nodes["n1"].wait.as_ref().unwrap().needs_you_id.as_deref(),
        Some("needs-you-1"),
        "advancing questions preserves the same needs_you_id"
    );
    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.node_uuid_by_needs_you_id("needs-you-1").unwrap().as_deref(), Some("n1"));
    assert_eq!(reloaded.allocate_needs_you_id(), "needs-you-2");

    let mut invalid_row = node("n1", NodeState::Waiting);
    invalid_row.wait = Some(NodeWaitInfo {
        wait_reason: "needs_authority: broken".into(),
        wait_owner: "human:owner".into(),
        release_event: "signal_ready".into(),
        return_point: "test".into(),
        needs_you_id: Some("ny-1".into()),
    });
    let invalid_state = CoreStateFile {
        format_version: FORMAT_VERSION,
        nodes: BTreeMap::from([("n1".into(), invalid_row)]),
        ..Default::default()
    };
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&invalid_state).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    let make_waiting = |uuid: &str| {
        let mut row = node(uuid, NodeState::Waiting);
        row.wait = Some(NodeWaitInfo {
            wait_reason: "needs_authority: dup".into(),
            wait_owner: "human:owner".into(),
            release_event: "signal_ready".into(),
            return_point: "test".into(),
            needs_you_id: Some("needs-you-7".into()),
        });
        row
    };
    let dup_state = CoreStateFile {
        format_version: FORMAT_VERSION,
        nodes: BTreeMap::from([("n1".into(), make_waiting("n1")), ("n2".into(), make_waiting("n2"))]),
        handle_seq: BTreeMap::from([("needs_you".into(), 7)]),
        ..Default::default()
    };
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&dup_state).unwrap()).unwrap();
    let dup_err = CoreStore::load(&dir).unwrap_err();
    assert_eq!(dup_err.kind, KIND_RECOVERY_REQUIRED);
    assert!(dup_err.message.contains("duplicate needs_you_id"), "{}", dup_err.message);

    for lagging_seq in [BTreeMap::new(), BTreeMap::from([("needs_you".into(), 6)])] {
        let lagging_state = CoreStateFile {
            format_version: FORMAT_VERSION,
            nodes: BTreeMap::from([("n1".into(), make_waiting("n1"))]),
            handle_seq: lagging_seq,
            ..Default::default()
        };
        std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&lagging_state).unwrap()).unwrap();
        let err = CoreStore::load(&dir).unwrap_err();
        assert_eq!(err.kind, KIND_RECOVERY_REQUIRED);
        assert!(err.message.contains("above handle_seq[needs_you]"), "{}", err.message);
    }

    std::fs::remove_dir_all(dir).unwrap();
}

fn launch_store() -> (CoreStore, BatchScopeKey, BatchTaskIdentity) {
    use crate::orchestration::batch::{
        BatchCommitInput, BatchCommitItem, BatchDefaults, BatchItemOverride, BatchTaskIdentity,
    };
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();
    store.insert_agent(agent("a1", AgentState::Ready, None, None)).unwrap();
    let mut run = crate::orchestration::run::sample_record(NodeState::Ready);
    run.node_uuid = "n1".into();
    run.agent_uuid = "a1".into();
    run.attempt = 0;
    run.terminal = None;
    run.workspace_id = Some("wt-1".into());
    run.repo_id = Some("repo-1".into());
    store.put_run(run).unwrap();
    let scope = BatchScopeKey::new("core", "store", "req");
    let task = BatchTaskIdentity::Direct { task_key: "direct_1".into() };
    store
        .state_mut()
        .batches
        .commit(&BatchCommitInput {
            batch_id: "batch-1".into(),
            scope: scope.clone(),
            repo_id: "repo-1".into(),
            changes: vec![],
            defaults: BatchDefaults::default(),
            items: vec![BatchCommitItem {
                task: Some(task.clone()),
                overrides: BatchItemOverride { worktree_uuid: Some("wt-1".into()), ..Default::default() },
                claim: None,
                target: Default::default(),
                node_uuid: Some("n1".into()),
                agent_uuid: Some("a1".into()),
                worktree_uuid: None,
                attempt: Some(1),
            }],
            source_sha256: Default::default(),
            scope_digest: None,
            now_ms: 1000,
        })
        .unwrap();
    let admission = store
        .tx_admission(AdmissionTx {
            node_uuid: "n1".into(),
            expected_node_revision: 0,
            agent_uuid: "a1".into(),
            expected_agent_revision: 0,
            admission_id: "adm-1".into(),
            worktree_uuid: Some("wt-1".into()),
        })
        .unwrap();
    store
        .tx_dispatch_start(DispatchStartTx {
            node_uuid: "n1".into(),
            expected_node_revision: admission.node_revision,
            agent_uuid: "a1".into(),
            expected_agent_revision: admission.agent_revision,
            admission_id: "adm-1".into(),
        })
        .unwrap();
    (store, scope, task)
}

#[test]
fn batch_launch_transactions_persist_intent_and_apply_outcomes() {
    let (mut store, scope, _task) = launch_store();
    let intent = store.tx_batch_launch_intent(&scope, "n1", Some("a1"), 1, "t7", 1001).unwrap();
    assert_eq!(intent.items[0].state, BatchItemState::Unknown);
    assert_eq!(intent.items[0].reserved_terminal_id.as_deref(), Some("t7"));
    assert_eq!(intent.items[0].attempt, Some(1));
    assert_eq!(intent.status, BatchStatus::InProgress);
    assert_eq!(
        store.tx_batch_launch_intent(&scope, "n1", Some("a1"), 1, "t8", 1002).unwrap_err().kind,
        KIND_RESERVATION_CONFLICT
    );
    store.tx_batch_launch_started(&scope, "n1", 1, "t7", Some("t1"), 1002).unwrap();
    let run = store
        .state()
        .runs
        .values()
        .find(|run| run.node_uuid == "n1" && run.attempt == 1)
        .expect("dispatch attempt created a run");
    assert_eq!(run.terminal.as_deref(), Some("t7"));
    assert_eq!(run.parent_terminal.as_deref(), Some("t1"));
    let started = store.tx_batch_launch_finish(&scope, "n1", BatchItemState::Started, Some(1), None, 1003).unwrap();
    assert_eq!(started.items[0].state, BatchItemState::Started);
    assert_eq!(started.items[0].reserved_terminal_id.as_deref(), Some("t7"));
    assert_eq!(started.status, BatchStatus::Started);
    assert_eq!(store.state().agents["a1"].terminal_address.as_deref(), Some("t7"));
    assert_eq!(store.state().worktree_bindings.get("wt-1").map(String::as_str), Some("a1"));
    assert_eq!(
        store
            .tx_batch_launch_finish(&scope, "n1", BatchItemState::Failed, Some(1), Some("late".into()), 1004)
            .unwrap_err()
            .kind,
        KIND_INVALID_TRANSITION
    );

    let (mut store, scope, _task) = launch_store();
    store.tx_batch_launch_intent(&scope, "n1", Some("a1"), 1, "t8", 1001).unwrap();
    let unknown = store
        .tx_batch_launch_finish(&scope, "n1", BatchItemState::Unknown, Some(1), Some("ambiguous".into()), 1002)
        .unwrap();
    assert_eq!(unknown.items[0].state, BatchItemState::Unknown);
    assert_eq!(unknown.items[0].reason.as_deref(), Some("ambiguous"));
    assert_eq!(unknown.status, BatchStatus::Failed);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Active);
    assert!(store.state().nodes["n1"].queue_reservation.is_some());
    assert_eq!(store.state().agents["a1"].state, AgentState::Active);
    assert_eq!(store.state().worktree_bindings.get("wt-1").map(String::as_str), Some("a1"));

    let (mut store, scope, _task) = launch_store();
    store.tx_batch_launch_intent(&scope, "n1", Some("a1"), 1, "t9", 1001).unwrap();
    let failed = store
        .tx_batch_launch_finish(&scope, "n1", BatchItemState::Failed, Some(1), Some("spawn failed".into()), 1002)
        .unwrap();
    assert_eq!(failed.items[0].state, BatchItemState::Failed);
    assert_eq!(failed.items[0].reserved_terminal_id.as_deref(), Some("t9"));
    assert_eq!(failed.status, BatchStatus::Failed);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Ready);
    assert!(store.state().nodes["n1"].queue_reservation.is_none());
    assert_eq!(store.state().agents["a1"].state, AgentState::Idle);
    assert!(store.state().agents["a1"].node_queue.is_empty());
    assert!(store.state().agents["a1"].worktree_uuid.is_none());
    assert!(store.state().agents["a1"].terminal_address.is_none());
    assert!(!store.state().worktree_bindings.contains_key("wt-1"));
}

#[test]
fn failed_cmd_launch_records_failed_deterministic_result() {
    use crate::orchestration::batch::{
        BatchCommitInput, BatchCommitItem, BatchDefaults, BatchExecutionTarget, BatchItemOverride, BatchScopeKey,
    };
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();
    let scope = BatchScopeKey::new("core", "store", "req-cmd");
    store
        .state_mut()
        .batches
        .commit(&BatchCommitInput {
            batch_id: "batch-cmd".into(),
            scope: scope.clone(),
            repo_id: "repo-1".into(),
            changes: vec![],
            defaults: BatchDefaults::default(),
            items: vec![BatchCommitItem {
                task: None,
                overrides: BatchItemOverride { worktree_uuid: Some("wt-1".into()), ..Default::default() },
                claim: None,
                target: BatchExecutionTarget::Cmd { shell: "false".into() },
                node_uuid: Some("n1".into()),
                agent_uuid: None,
                worktree_uuid: Some("wt-1".into()),
                attempt: Some(0),
            }],
            source_sha256: Default::default(),
            scope_digest: None,
            now_ms: 1000,
        })
        .unwrap();
    store.tx_batch_launch_intent(&scope, "n1", None, 0, "t4", 1001).unwrap();
    let failed = store
        .tx_batch_launch_finish(&scope, "n1", BatchItemState::Failed, Some(0), Some("spawn failed".into()), 1002)
        .unwrap();
    assert_eq!(failed.items[0].state, BatchItemState::Failed);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Failed);
    let result = &store.state().deterministic_results["n1"];
    assert!(result.ended);
    assert_eq!(result.outcome, "failed");
    assert_eq!(result.failure_reason.as_deref(), Some("spawn failed"));
    assert!(result.exit_code.is_none());
    assert_eq!(result.duration_ms, None);
}

#[test]
fn run_table_references_acceptance_immutability_and_retry_identity() {
    let dir = scratch("runs-v4");
    let mut store = CoreStore::empty();
    let mut run = crate::orchestration::run::sample_record(NodeState::Active);
    run.node_uuid = "node-run-ref".into();
    run.agent_uuid = "agent-run-ref".into();
    run.attempt = 1;
    run.acceptance = vec!["true".into()];
    store.insert_agent(agent("agent-run-ref", AgentState::Active, None, None)).unwrap();
    store
        .insert_node(NodeRow {
            node_uuid: "node-run-ref".into(),
            handle: "node-run-ref".into(),
            revision: 0,
            state: NodeState::Active,
            attempt: 1,
            queue_reservation: None,
            wait: None,
            park_cause: None,
            code_writers: Default::default(),
            deterministic_receipt: None,
            decision_cursor: None,
        })
        .unwrap();
    store.put_run(run.clone()).unwrap();
    let mut changed = run.clone();
    changed.acceptance = vec!["false".into()];
    assert_eq!(store.put_run(changed).unwrap_err().kind, crate::orchestration::core_sm::KIND_INVALID_TRANSITION);

    let old_id = run.run_id.clone();
    let retired = store
        .tx_node_event(
            "node-run-ref",
            NodeEvent::ExecutorLost,
            &NodeTransitionContext { queue_entry_token_matches: true, ..Default::default() },
        )
        .unwrap();
    assert_eq!(retired.attempt, 2);
    assert_eq!(store.state().runs.len(), 2, "retry creates a second attempt record");
    let old = &store.state().runs[&old_id];
    assert_eq!(old, &run, "the earlier attempt record is immutable");
    let new_run = store.state().runs.values().find(|run| run.run_id != old_id).expect("new attempt run");
    assert_ne!(new_run.run_id, old_id);
    assert_eq!(new_run.attempt, 2);
    assert_eq!(new_run.node_uuid, "node-run-ref");
    assert_eq!(new_run.agent_uuid, "agent-run-ref");

    store.save(&dir).unwrap();
    assert!(CoreStore::load(&dir).unwrap().state().runs.len() == 2);
    let broken = CoreStore {
        state: CoreStateFile {
            format_version: FORMAT_VERSION,
            nodes: store.state().nodes.clone(),
            agents: BTreeMap::new(),
            runs: store.state().runs.clone(),
            ..Default::default()
        },
    };
    broken.save(&dir).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);
    std::fs::remove_dir_all(&dir).unwrap();
}
