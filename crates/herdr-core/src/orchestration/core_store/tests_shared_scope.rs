use super::tests::{agent, node, scratch};
use super::*;
use crate::orchestration::core_sm::{AgentState, NodeState};
use crate::orchestration::write_scope::{
    KIND_FORCE_UNAUTHORIZED, KIND_INVALID_SCOPE, KIND_WRITE_CONFLICT, NotificationChannel, ScopeEntry,
    WriteScopeRequestState,
};

fn wt(uuid: &str, generation: u64) -> WorktreeRecord {
    WorktreeRecord {
        worktree_uuid: uuid.into(),
        generation,
        repo_id: "repo-1".into(),
        path: format!("/worktrees/{uuid}"),
        branch: "main".into(),
        created_ms: 1,
        common_dir: "/repo/.git".into(),
        name: uuid.into(),
        machine_id: "m1".into(),
        protected: false,
        remote_identity: None,
    }
}

#[test]
fn shared_admission_allows_disjoint_claims_rejects_empty_and_refuses_cross_worktree_migration() {
    let mut store = CoreStore::empty();
    store.insert_worktree(wt("wt-shared", 1)).unwrap();
    store.insert_worktree(wt("wt-other", 1)).unwrap();
    store.insert_agent(agent("a1", AgentState::Ready, None, Some("wt-shared"))).unwrap();
    store.insert_agent(agent("a2", AgentState::Ready, None, Some("wt-shared"))).unwrap();
    store.insert_agent(agent("a-other", AgentState::Ready, None, Some("wt-other"))).unwrap();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();
    store.insert_node(node("n2", NodeState::Ready)).unwrap();
    store.insert_node(node("n-empty", NodeState::Ready)).unwrap();
    store.insert_node(node("n-migrate", NodeState::Ready)).unwrap();

    let empty_err = store
        .tx_shared_admission(SharedAdmissionTx {
            worktree_uuid: "wt-shared".into(),
            worktree_generation: 1,
            approver: "parent".into(),
            items: vec![SharedAdmissionItem {
                node_uuid: "n-empty".into(),
                expected_node_revision: 0,
                agent_uuid: "a1".into(),
                expected_agent_revision: 0,
                admission_id: "adm-empty".into(),
                scopes: Vec::new(),
                force: false,
                upstream_can_manage: true,
                visible_handle: None,
            }],
        })
        .unwrap_err();
    assert_eq!(empty_err.kind, KIND_INVALID_SCOPE);
    assert!(store.task_write_claims().is_empty());

    let migrate_err = store
        .tx_shared_admission(SharedAdmissionTx {
            worktree_uuid: "wt-shared".into(),
            worktree_generation: 1,
            approver: "parent".into(),
            items: vec![SharedAdmissionItem {
                node_uuid: "n-migrate".into(),
                expected_node_revision: 0,
                agent_uuid: "a-other".into(),
                expected_agent_revision: 0,
                admission_id: "adm-mig".into(),
                scopes: vec![ScopeEntry::File("src/x.rs".into())],
                force: false,
                upstream_can_manage: true,
                visible_handle: None,
            }],
        })
        .unwrap_err();
    assert_eq!(migrate_err.kind, worktree::KIND_WORKSPACE_MISMATCH);
    assert_eq!(store.state().agents["a-other"].worktree_uuid.as_deref(), Some("wt-other"));

    let receipt = store
        .tx_shared_admission(SharedAdmissionTx {
            worktree_uuid: "wt-shared".into(),
            worktree_generation: 1,
            approver: "parent".into(),
            items: vec![
                SharedAdmissionItem {
                    node_uuid: "n1".into(),
                    expected_node_revision: 0,
                    agent_uuid: "a1".into(),
                    expected_agent_revision: 0,
                    admission_id: "adm-1".into(),
                    scopes: vec![ScopeEntry::File("src/a".into())],
                    force: false,
                    upstream_can_manage: true,
                    visible_handle: None,
                },
                SharedAdmissionItem {
                    node_uuid: "n2".into(),
                    expected_node_revision: 0,
                    agent_uuid: "a2".into(),
                    expected_agent_revision: 0,
                    admission_id: "adm-2".into(),
                    scopes: vec![ScopeEntry::File("src/ab".into())],
                    force: false,
                    upstream_can_manage: true,
                    visible_handle: None,
                },
            ],
        })
        .unwrap();
    assert!(receipt.approved_overlaps.is_empty());
    assert!(receipt.first_task_messages.is_empty());
    assert!(receipt.steer_notifications.is_empty());
    assert_eq!(store.task_write_claims().len(), 2);
    assert!(store.write_scope_requests().is_empty());
    assert_eq!(store.worktree("wt-shared").unwrap().generation, 1);
}

#[test]
fn forced_shared_admission_enforces_pair_authority_and_emits_overlap_and_release_once() {
    let dir = scratch("shared-force-v5");
    let mut store = CoreStore::empty();
    store.insert_worktree(wt("wt-1", 2)).unwrap();
    store.insert_agent(agent("a1", AgentState::Ready, None, Some("wt-1"))).unwrap();
    store.insert_agent(agent("a2", AgentState::Ready, None, Some("wt-1"))).unwrap();
    store.insert_agent(agent("a3", AgentState::Ready, None, Some("wt-1"))).unwrap();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();
    store.insert_node(node("n2", NodeState::Ready)).unwrap();
    store.insert_node(node("n3", NodeState::Ready)).unwrap();

    store
        .tx_shared_admission(SharedAdmissionTx {
            worktree_uuid: "wt-1".into(),
            worktree_generation: 2,
            approver: "boss".into(),
            items: vec![SharedAdmissionItem {
                node_uuid: "n1".into(),
                expected_node_revision: 0,
                agent_uuid: "a1".into(),
                expected_agent_revision: 0,
                admission_id: "adm-1".into(),
                scopes: vec![ScopeEntry::Dir("src".into())],
                force: false,
                upstream_can_manage: true,
                visible_handle: None,
            }],
        })
        .unwrap();

    let plain_conflict = store
        .tx_shared_admission(SharedAdmissionTx {
            worktree_uuid: "wt-1".into(),
            worktree_generation: 2,
            approver: "boss".into(),
            items: vec![SharedAdmissionItem {
                node_uuid: "n2".into(),
                expected_node_revision: 0,
                agent_uuid: "a2".into(),
                expected_agent_revision: 0,
                admission_id: "adm-2".into(),
                scopes: vec![ScopeEntry::File("src/audio.rs".into())],
                force: false,
                upstream_can_manage: true,
                visible_handle: None,
            }],
        })
        .unwrap_err();
    assert_eq!(plain_conflict.kind, KIND_WRITE_CONFLICT);
    assert!(plain_conflict.message.contains("src/audio.rs"));
    assert_eq!(store.task_write_claims().len(), 1);
    assert!(store.state().queued_notifications.is_empty());

    let unauth_force = store
        .tx_shared_admission(SharedAdmissionTx {
            worktree_uuid: "wt-1".into(),
            worktree_generation: 2,
            approver: "boss".into(),
            items: vec![SharedAdmissionItem {
                node_uuid: "n2".into(),
                expected_node_revision: 0,
                agent_uuid: "a2".into(),
                expected_agent_revision: 0,
                admission_id: "adm-2".into(),
                scopes: vec![ScopeEntry::File("src/audio.rs".into())],
                force: true,
                upstream_can_manage: false,
                visible_handle: None,
            }],
        })
        .unwrap_err();
    assert_eq!(unauth_force.kind, KIND_WRITE_CONFLICT);
    assert_eq!(store.task_write_claims().len(), 1);

    let one_side_batch = store
        .tx_shared_admission(SharedAdmissionTx {
            worktree_uuid: "wt-1".into(),
            worktree_generation: 2,
            approver: "boss".into(),
            items: vec![
                SharedAdmissionItem {
                    node_uuid: "n2".into(),
                    expected_node_revision: 0,
                    agent_uuid: "a2".into(),
                    expected_agent_revision: 0,
                    admission_id: "adm-2".into(),
                    scopes: vec![ScopeEntry::File("docs/a.md".into())],
                    force: true,
                    upstream_can_manage: true,
                    visible_handle: None,
                },
                SharedAdmissionItem {
                    node_uuid: "n3".into(),
                    expected_node_revision: 0,
                    agent_uuid: "a3".into(),
                    expected_agent_revision: 0,
                    admission_id: "adm-3".into(),
                    scopes: vec![ScopeEntry::File("docs/a.md".into())],
                    force: false,
                    upstream_can_manage: true,
                    visible_handle: None,
                },
            ],
        })
        .unwrap_err();
    assert_eq!(one_side_batch.kind, KIND_WRITE_CONFLICT);
    assert_eq!(store.task_write_claims().len(), 1);

    let admitted = store
        .tx_shared_admission(SharedAdmissionTx {
            worktree_uuid: "wt-1".into(),
            worktree_generation: 2,
            approver: "boss".into(),
            items: vec![SharedAdmissionItem {
                node_uuid: "n2".into(),
                expected_node_revision: 0,
                agent_uuid: "a2".into(),
                expected_agent_revision: 0,
                admission_id: "adm-2".into(),
                scopes: vec![ScopeEntry::File("src/audio.rs".into())],
                force: true,
                upstream_can_manage: true,
                visible_handle: None,
            }],
        })
        .unwrap();
    assert_eq!(admitted.approved_overlaps.len(), 1);
    assert_eq!(admitted.first_task_messages.len(), 1);
    assert_eq!(admitted.first_task_messages[0].recipient_task, "n2");
    assert_eq!(admitted.first_task_messages[0].channel, NotificationChannel::FirstTaskMessage);
    assert_eq!(admitted.steer_notifications.len(), 1);
    assert_eq!(admitted.steer_notifications[0].recipient_task, "n1");
    assert_eq!(store.state().queued_notifications["n1"].len(), 1);

    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.approved_overlaps().len(), 1);
    assert_eq!(reloaded.task_write_claims().len(), 2);

    assert!(reloaded.tx_release_task_write_claim("n2", false).unwrap().is_empty());
    assert!(reloaded.task_write_claim("n2").unwrap().scope_state_unknown);
    assert!(reloaded.task_write_claim("n2").is_some());

    let released = reloaded.tx_release_task_write_claim("n2", true).unwrap();
    assert_eq!(released.len(), 1);
    assert_eq!(released[0].recipient_task, "n1");
    assert!(released[0].body.contains("released"));
    assert!(reloaded.task_write_claim("n2").is_none());
    assert!(reloaded.approved_overlaps().is_empty());
    assert!(reloaded.tx_release_task_write_claim("n2", true).unwrap().is_empty());

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn write_scope_request_queues_once_handles_conflict_then_force_approve_confirm_and_refuse() {
    let dir = scratch("wsr-queue-v5");
    let mut store = CoreStore::empty();
    store.insert_worktree(wt("wt-1", 1)).unwrap();
    store.insert_agent(agent("approver", AgentState::Active, None, Some("wt-1"))).unwrap();
    store.insert_agent(agent("child", AgentState::Active, Some("approver"), Some("wt-1"))).unwrap();
    store.insert_agent(agent("peer", AgentState::Active, Some("approver"), Some("wt-1"))).unwrap();
    store.insert_node(node("n-child", NodeState::Active)).unwrap();
    store.insert_node(node("n-peer", NodeState::Active)).unwrap();
    store.insert_node(node("n-refuse", NodeState::Active)).unwrap();
    store.insert_node(node("n-human", NodeState::Active)).unwrap();
    store.state_mut().task_write_claims.insert(
        "n-child".into(),
        TaskWriteClaim {
            node_uuid: "n-child".into(),
            agent_uuid: "child".into(),
            visible_handle: "worker-child".into(),
            worktree_uuid: "wt-1".into(),
            worktree_generation: 1,
            scope_version: 1,
            scopes: vec![ScopeEntry::File("src/a.rs".into())],
            upstream_can_manage: true,
            scope_state_unknown: false,
        },
    );
    store.state_mut().task_write_claims.insert(
        "n-peer".into(),
        TaskWriteClaim {
            node_uuid: "n-peer".into(),
            agent_uuid: "peer".into(),
            visible_handle: "worker-peer".into(),
            worktree_uuid: "wt-1".into(),
            worktree_generation: 1,
            scope_version: 1,
            scopes: vec![ScopeEntry::File("tests/audio.rs".into())],
            upstream_can_manage: true,
            scope_state_unknown: false,
        },
    );

    let self_err = store
        .tx_queue_write_scope_request(QueueWriteScopeRequestTx {
            request_id: "wsr-self".into(),
            requester_agent_uuid: "child".into(),
            node_uuid: "n-child".into(),
            worktree_uuid: "wt-1".into(),
            worktree_generation: 1,
            scope_version: 1,
            permission_epoch: 0,
            delta_digest: "d0".into(),
            requested_scopes: vec![ScopeEntry::File("tests/audio.rs".into())],
            approver_agent_uuid: Some("child".into()),
            approver_waiting_on_requester: None,
        })
        .unwrap_err();
    assert_eq!(self_err.kind, KIND_FORCE_UNAUTHORIZED);

    let q_req = QueueWriteScopeRequestTx {
        request_id: "wsr-1".into(),
        requester_agent_uuid: "child".into(),
        node_uuid: "n-child".into(),
        worktree_uuid: "wt-1".into(),
        worktree_generation: 1,
        scope_version: 1,
        permission_epoch: 0,
        delta_digest: "d1".into(),
        requested_scopes: vec![ScopeEntry::File("tests/audio.rs".into())],
        approver_agent_uuid: Some("approver".into()),
        approver_waiting_on_requester: None,
    };
    let queued = store.tx_queue_write_scope_request(q_req.clone()).unwrap();
    assert!(!queued.reused);
    assert_eq!(queued.record.state, WriteScopeRequestState::Pending);
    assert_eq!(store.state().nodes["n-child"].state, NodeState::Waiting);
    assert_eq!(store.state().agents["approver"].node_queue.len(), 1);
    assert_eq!(store.task_write_claim("n-child").unwrap().scopes.len(), 1);

    let replay = store.tx_queue_write_scope_request(q_req).unwrap();
    assert!(replay.reused);
    assert_eq!(replay.queued_decision_node, queued.queued_decision_node);
    assert_eq!(store.state().agents["approver"].node_queue.len(), 1);

    let human = store
        .tx_queue_write_scope_request(QueueWriteScopeRequestTx {
            request_id: "wsr-human".into(),
            requester_agent_uuid: "child".into(),
            node_uuid: "n-human".into(),
            worktree_uuid: "wt-1".into(),
            worktree_generation: 1,
            scope_version: 1,
            permission_epoch: 0,
            delta_digest: "dh".into(),
            requested_scopes: vec![ScopeEntry::File("docs/note.md".into())],
            approver_agent_uuid: None,
            approver_waiting_on_requester: None,
        })
        .unwrap();
    assert!(human.queued_decision_node.is_none());
    assert_eq!(store.state().agents["approver"].node_queue.len(), 1);

    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();

    let conflict_err = reloaded
        .tx_approve_write_scope_request(ApproveWriteScopeRequestTx {
            request_id: "wsr-1".into(),
            expected_revision: 0,
            approver: "approver".into(),
            force: false,
            upstream_can_manage: true,
            requester_handle: None,
        })
        .unwrap_err();
    assert_eq!(conflict_err.kind, KIND_WRITE_CONFLICT);
    assert_eq!(reloaded.write_scope_request("wsr-1").unwrap().state, WriteScopeRequestState::Pending);
    assert_eq!(reloaded.write_scope_request("wsr-1").unwrap().revision, 0);

    let applying = reloaded
        .tx_approve_write_scope_request(ApproveWriteScopeRequestTx {
            request_id: "wsr-1".into(),
            expected_revision: 0,
            approver: "approver".into(),
            force: true,
            upstream_can_manage: true,
            requester_handle: None,
        })
        .unwrap();
    assert_eq!(applying.record.state, WriteScopeRequestState::Applying);
    assert_eq!(applying.approved_overlaps.len(), 1);

    let (applied, steer_notes) = reloaded.tx_confirm_write_scope_request("wsr-1", 1, true, None).unwrap();
    assert_eq!(applied.state, WriteScopeRequestState::Applied);
    assert_eq!(reloaded.task_write_claim("n-child").unwrap().scope_version, 2);
    assert_eq!(reloaded.task_write_claim("n-child").unwrap().scopes.len(), 2);
    assert_eq!(steer_notes.len(), 2);
    assert_eq!(reloaded.state().queued_notifications["n-child"].len(), 1);
    assert_eq!(reloaded.state().queued_notifications["n-peer"].len(), 1);

    let q_refuse = reloaded
        .tx_queue_write_scope_request(QueueWriteScopeRequestTx {
            request_id: "wsr-refuse".into(),
            requester_agent_uuid: "child".into(),
            node_uuid: "n-refuse".into(),
            worktree_uuid: "wt-1".into(),
            worktree_generation: 1,
            scope_version: 1,
            permission_epoch: 0,
            delta_digest: "dr".into(),
            requested_scopes: vec![ScopeEntry::File("docs/r.md".into())],
            approver_agent_uuid: Some("approver".into()),
            approver_waiting_on_requester: None,
        })
        .unwrap();
    assert_eq!(reloaded.state().agents["approver"].node_queue.len(), 2);
    let refused = reloaded.tx_refuse_write_scope_request("wsr-refuse", 0, "denied by owner").unwrap();
    assert_eq!(refused.state, WriteScopeRequestState::Closed);
    assert!(
        !reloaded
            .state()
            .agents["approver"]
            .node_queue
            .iter()
            .any(|e| Some(&e.node_uuid) == q_refuse.queued_decision_node.as_ref())
    );

    let bad_claim = CoreStateFile {
        format_version: FORMAT_VERSION,
        task_write_claims: BTreeMap::from([(
            "bad-key".into(),
            TaskWriteClaim {
                node_uuid: "n-child".into(),
                agent_uuid: "child".into(),
                visible_handle: "worker-child".into(),
                worktree_uuid: "wt-1".into(),
                worktree_generation: 1,
                scope_version: 1,
                scopes: vec![ScopeEntry::File("src/a.rs".into())],
                upstream_can_manage: true,
                scope_state_unknown: false,
            },
        )]),
        ..Default::default()
    };
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&bad_claim).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn worktree_file_write_overlap_matching_handles_dirs_and_fails_closed() {
    let mut store = CoreStore::empty();
    store.insert_worktree(wt("wt-1", 1)).unwrap();
    store.insert_agent(agent("a1", AgentState::Active, None, Some("wt-1"))).unwrap();
    store.insert_agent(agent("a2", AgentState::Active, Some("a1"), Some("wt-1"))).unwrap();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.insert_node(node("n2", NodeState::Active)).unwrap();
    store.state_mut().task_write_claims.insert(
        "n1".into(),
        TaskWriteClaim {
            node_uuid: "n1".into(),
            agent_uuid: "a1".into(),
            visible_handle: "amber-owl".into(),
            worktree_uuid: "wt-1".into(),
            worktree_generation: 1,
            scope_version: 1,
            scopes: vec![ScopeEntry::WholeTree],
            upstream_can_manage: true,
            scope_state_unknown: false,
        },
    );

    let set_overlap = |store: &mut CoreStore, intersection: &str| {
        store.state_mut().approved_overlaps = vec![ApprovedOverlapRecord {
            pair: crate::orchestration::write_scope::ConflictPair {
                left_task: "n1".into(),
                left_handle: "amber-owl".into(),
                right_task: "n2".into(),
                right_handle: "cobalt-fox".into(),
                worktree_uuid: "wt-1".into(),
                generation: 1,
                intersection: intersection.into(),
                uncertain: false,
            },
            approver: "coord".into(),
            request_id: None,
        }];
    };

    set_overlap(&mut store, "src/audio.rs");
    assert!(
        store
            .authorize_worktree_file_access("a2", "wt-1", "src/audio.rs", FileAccessOp::Write, Some("n2"), "m1", None)
            .is_ok()
    );
    assert_eq!(
        store
            .authorize_worktree_file_access("a2", "wt-1", "src/other.rs", FileAccessOp::Write, Some("n2"), "m1", None)
            .unwrap_err()
            .kind,
        KIND_WRITE_CONFLICT
    );

    set_overlap(&mut store, "src");
    assert!(
        store
            .authorize_worktree_file_access("a2", "wt-1", "src/audio.rs", FileAccessOp::Write, Some("n2"), "m1", None)
            .is_ok()
    );
    assert_eq!(
        store
            .authorize_worktree_file_access("a2", "wt-1", "src2/audio.rs", FileAccessOp::Write, Some("n2"), "m1", None)
            .unwrap_err()
            .kind,
        KIND_WRITE_CONFLICT
    );

    set_overlap(&mut store, "*");
    assert!(
        store
            .authorize_worktree_file_access("a2", "wt-1", "src/audio.rs", FileAccessOp::Write, Some("n2"), "m1", None)
            .is_ok()
    );

    for bad in ["src/*.rs", "../escape"] {
        set_overlap(&mut store, bad);
        assert_eq!(
            store
                .authorize_worktree_file_access("a2", "wt-1", "src/audio.rs", FileAccessOp::Write, Some("n2"), "m1", None)
                .unwrap_err()
                .kind,
            KIND_WRITE_CONFLICT
        );
    }
}
