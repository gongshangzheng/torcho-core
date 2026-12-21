use super::*;
use crate::orchestration::core_sm::{AgentWindowMode, KIND_PARENT_INTEGRITY};
use std::path::PathBuf;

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
        acceptance_gate: Some("cargo test".into()),
        code_writers: BTreeSet::new(),
        deterministic_receipt: None,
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
            source_agent_uuid: "source".into(),
            target_agent_uuid: "target".into(),
            node_uuid: "n".into(),
            worktree_uuid: "wt".into(),
            expected_revision: 0,
            summary: "summary".into(),
            next_steps: "next".into(),
            reason: "switch".into(),
        },
        group_uuid: None,
        references: vec![],
        source_grant_id: "source-grant".into(),
        target_grant_id: "target-grant".into(),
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

    std::fs::write(dir.join(CORE_STATE_FILE), br#"{"format_version":2,"legacy_field":true}"#).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    std::fs::write(
        dir.join(CORE_STATE_FILE),
        br#"{"format_version":2,"nodes":{"n1":{"node_uuid":"n1","revision":0,"state":"ready","attempt":0}}}"#,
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
fn selector_progressive_disclosure_forward_and_single_winner_group_claim() {
    let mut store = CoreStore::empty();
    store.insert_agent(agent("parent", AgentState::Ready, None, None)).unwrap();
    store.insert_agent(agent("child", AgentState::Active, Some("parent"), None)).unwrap();
    store.insert_agent(agent("peer", AgentState::Ready, Some("parent"), None)).unwrap();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store
        .insert_group(crate::orchestration::core_sm::GroupRow {
            group_uuid: "g1".into(),
            revision: 0,
            state: crate::orchestration::core_sm::GroupState::Active,
            mode: crate::orchestration::core_sm::GroupMode::ClaimBoard,
            owner_agent_uuid: "parent".into(),
            member_agent_uuids: ["parent".into(), "child".into(), "peer".into()].into_iter().collect(),
            joined_seq: BTreeMap::new(),
            acceptance_gate: Some("cargo test".into()),
            history_ref: None,
        })
        .unwrap();

    assert!(validate_option_slug("a").is_err());
    assert!(validate_option_slug("550e8400-e29b-41d4-a716-446655440000").is_err());
    validate_option_slug("stay_solo").unwrap();

    let d1 = store
        .open_decision(
            "child",
            "n1",
            Some("g1".into()),
            vec![DecisionOption { option_id: "stay_solo".into(), meaning: "keep working solo".into() }],
        )
        .unwrap();
    assert_eq!(d1.key.short_id(), "dec-1");
    assert_eq!(d1.key.qualified_id("child"), "child/dec-1");
    assert_eq!(d1.options.iter().map(|o| o.option_id.as_str()).collect::<Vec<_>>(), vec!["stay_solo", OPTION_UNKNOWN]);

    assert_eq!(
        store.submit_decision(&d1.key.storage_key(), "child", "stay_solo", "   ").unwrap_err().kind,
        KIND_REASON_REQUIRED
    );

    let routing = match store.submit_decision(&d1.key.storage_key(), "child", OPTION_UNKNOWN, "need input").unwrap() {
        DecisionOutcome::RoutingRequired { routing_decision, .. } => routing_decision,
        other => panic!("expected RoutingRequired, got {other:?}"),
    };
    assert_eq!(
        routing.options.iter().map(|o| o.option_id.as_str()).collect::<Vec<_>>(),
        vec![OPTION_FORWARD_PARENT, OPTION_POST_GROUP, OPTION_NEEDS_AUTHORITY]
    );

    let posted = store.post_decision_to_group(&routing.key.storage_key(), "child", "g1", "ask group").unwrap();
    assert_eq!(posted.claim_state, DecisionClaimState::Unclaimed);
    let claimed = store.claim_group_decision(&posted.key.storage_key(), "peer", 0).unwrap();
    assert_eq!(claimed.decision_owner, "peer");
    assert_eq!(
        store.claim_group_decision(&posted.key.storage_key(), "child", 1).unwrap_err().kind,
        KIND_DECISION_CLAIM_CONFLICT
    );

    let d2 = store
        .open_decision(
            "child",
            "n1",
            None,
            vec![DecisionOption { option_id: "keep_going".into(), meaning: "continue".into() }],
        )
        .unwrap();
    assert_eq!(d2.key.short_id(), "dec-3");
    let invalid_outcome = store.submit_decision(&d2.key.storage_key(), "child", "bogus_option", "typo").unwrap();
    assert!(matches!(
        invalid_outcome,
        DecisionOutcome::SuspendedNeedsAuthority { node_state: NodeState::Waiting, invalid_choice: Some(_), .. }
    ));
    assert_eq!(store.state().nodes["n1"].state, NodeState::Waiting);

    let mut solo = CoreStore::empty();
    solo.insert_agent(agent("solo", AgentState::Active, None, None)).unwrap();
    solo.insert_node(node("ns", NodeState::Active)).unwrap();
    let ds = solo
        .open_decision(
            "solo",
            "ns",
            None,
            vec![DecisionOption { option_id: "ship_it".into(), meaning: "ship change".into() }],
        )
        .unwrap();
    let solo_routing = match solo.submit_decision(&ds.key.storage_key(), "solo", OPTION_UNKNOWN, "unsure").unwrap() {
        DecisionOutcome::RoutingRequired { routing_decision, .. } => routing_decision,
        other => panic!("expected RoutingRequired, got {other:?}"),
    };
    assert_eq!(
        solo_routing.options.iter().map(|o| o.option_id.as_str()).collect::<Vec<_>>(),
        vec![OPTION_NEEDS_AUTHORITY]
    );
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
