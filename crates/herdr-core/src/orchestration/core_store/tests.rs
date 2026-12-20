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
fn load_refuses_legacy_files_and_mismatched_format_version() {
    let dir = scratch("legacy");
    assert_eq!(CoreStore::load(&dir).unwrap().state().format_version, FORMAT_VERSION);

    std::fs::write(dir.join("runs.json"), b"{}").unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_LEGACY_FORMAT_REFUSED);
    std::fs::remove_file(dir.join("runs.json")).unwrap();

    std::fs::write(dir.join("leases.json"), b"{}").unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_LEGACY_FORMAT_REFUSED);
    std::fs::remove_file(dir.join("leases.json")).unwrap();

    std::fs::write(dir.join(CORE_STATE_FILE), br#"{"format_version":2}"#).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_FORMAT_VERSION_MISMATCH);

    std::fs::write(dir.join(CORE_STATE_FILE), br#"{"format_version":1,"legacy_field":true}"#).unwrap();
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
