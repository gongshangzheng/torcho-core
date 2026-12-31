//! Integration conformance suite for the pure `core-engine` checkpoint
//! (`core_sm`, `core_store`, and `collab`). Exercises zero production callers.

use herdr_core::orchestration::collab::{
    CreateGroupSpec, GroupMessage, MAX_COMPACT_SUMMARY_CHARS, MAX_SELECTION_HINT_CHARS, create_group,
    format_selection_hint, join_member, plan_group_message, project_compact_child, project_compact_report,
    validate_best_of_n_launch, validate_claim_board_claim,
};
use herdr_core::orchestration::core_sm::{
    AgentEvent, AgentRow, AgentState, AgentTransitionContext, AgentWindowMode, CollaborationSignals, GroupMode,
    GroupState, KIND_ACCEPTANCE_REQUIRED, KIND_INVALID_TRANSITION, KIND_PARENT_INTEGRITY, KIND_RESERVATION_CONFLICT,
    KIND_REVISION_CONFLICT, KIND_SELF_VERIFICATION_DENIED, KIND_STALE_INTENT, NodeEvent, NodeRow, NodeState,
    NodeTransitionContext, NodeWaitInfo, ResumeState, apply_node_event, transition_agent, transition_node,
};
use herdr_core::orchestration::core_store::{
    AdmissionTx, AgentExitTx, CORE_STATE_FILE, CoreStateFile, CoreStore, DispatchStartTx, FORMAT_VERSION,
    KIND_FORMAT_VERSION_MISMATCH, KIND_LEGACY_FORMAT_REFUSED, KIND_RECOVERY_REQUIRED, OutboxIntentKind,
    OutboxReplayReport, OutboxStatus, QueueRemovalTx,
};
use herdr_core::orchestration::sandbox::EnforcementState;
use herdr_core::orchestration::swarm::BoardId;
use herdr_core::orchestration::types::{WaitOwner, WaitReason};
use herdr_core::terminals::{CHILD_LABEL_SPACE, LabelSource, TerminalLabel};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static SCRATCH_SEQ: AtomicU64 = AtomicU64::new(0);

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(tag: &str) -> Self {
        let seq = SCRATCH_SEQ.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("hc-core-sm-engine-{tag}-{}-{seq}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("create scratch dir");
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn node(id: &str, state: NodeState) -> NodeRow {
    NodeRow {
        node_uuid: id.into(),
        handle: id.into(),
        node_kind: herdr_core::orchestration::core_sm::NodeKind::Task,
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

fn agent(id: &str, state: AgentState, parent: Option<&str>, worktree: Option<&str>) -> AgentRow {
    AgentRow {
        agent_uuid: id.into(),
        handle: id.into(),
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
        window_mode: AgentWindowMode::default(),
        terminal_address: None,
        session: None,
    }
}

#[test]
fn full_node_agent_group_conformance_matrices() {
    assert_eq!(AgentWindowMode::default(), AgentWindowMode::Visible);
    assert!(!NodeEvent::ALL.iter().any(|e| e.name() == "retry"));
    assert!(!NodeEvent::ALL.iter().any(|e| e.name() == "verification_failed"));
    let node_json = serde_json::to_value(node("schema-check", NodeState::Pending)).unwrap();
    assert!(node_json.get("generation").is_none());

    let default_node_ctx = NodeTransitionContext::default();
    let resume_state = |state| match state {
        NodeState::Pending => ResumeState::Pending,
        NodeState::Ready => ResumeState::Ready,
        NodeState::Verifying => ResumeState::Verifying,
        _ => ResumeState::Active,
    };
    let mut node_allowed = 0usize;
    for state in NodeState::ALL {
        for event in NodeEvent::ALL {
            let ctx = match (state, event) {
                (NodeState::Ready, NodeEvent::Activate) => NodeTransitionContext {
                    queue_head_matches: true,
                    queue_entry_token_matches: true,
                    agent_ready_or_idle: true,
                    queue_membership_count: 1,
                    ..default_node_ctx.clone()
                },
                (NodeState::Ready, NodeEvent::ClaimBoardClaim) => {
                    NodeTransitionContext { claim_board_valid: true, ..default_node_ctx.clone() }
                }
                (NodeState::Ready | NodeState::Active | NodeState::Verifying, NodeEvent::Block) => {
                    NodeTransitionContext {
                        wait_info: Some(NodeWaitInfo {
                            wait_cause: WaitReason::NeedsAuthority,
                            wait_detail: "approval".into(),
                            wait_owner: WaitOwner::Agent("owner".into()),
                            release_event: "signal_ready".into(),
                            return_point: "apply".into(),
                            resume_state: resume_state(state),
                            needs_you_id: None,
                        }),
                        ..default_node_ctx.clone()
                    }
                }
                (
                    NodeState::Pending
                    | NodeState::Ready
                    | NodeState::Active
                    | NodeState::Waiting
                    | NodeState::Verifying,
                    NodeEvent::HumanPause | NodeEvent::RequirementsChanged,
                ) => NodeTransitionContext {
                    wait_info: Some(NodeWaitInfo {
                        wait_cause: WaitReason::PausedByHuman,
                        wait_detail: "paused".into(),
                        wait_owner: WaitOwner::Human("owner".into()),
                        release_event: "signal_ready".into(),
                        return_point: "pause".into(),
                        resume_state: resume_state(state),
                        needs_you_id: None,
                    }),
                    ..default_node_ctx.clone()
                },
                (NodeState::Active, NodeEvent::DeterministicCompleted) => {
                    NodeTransitionContext { deterministic_receipt: Some("rc=0".into()), ..default_node_ctx.clone() }
                }
                (NodeState::Active, NodeEvent::ExecutorLost) => {
                    NodeTransitionContext { queue_entry_token_matches: true, ..default_node_ctx.clone() }
                }
                (NodeState::Active, NodeEvent::SettleLive) => {
                    NodeTransitionContext { settle_live_allowed: true, ..default_node_ctx.clone() }
                }
                (NodeState::Waiting, NodeEvent::SignalReady) => NodeTransitionContext {
                    wait_info: Some(NodeWaitInfo {
                        wait_cause: WaitReason::NeedsAuthority,
                        wait_detail: "approval".into(),
                        wait_owner: WaitOwner::Agent("owner".into()),
                        release_event: "signal_ready".into(),
                        return_point: "apply".into(),
                        resume_state: ResumeState::Active,
                        needs_you_id: None,
                    }),
                    release_condition_revalidated: true,
                    release_record_matches: true,
                    ..default_node_ctx.clone()
                },
                (NodeState::Verifying, NodeEvent::VerificationPassed) => {
                    NodeTransitionContext { actor_agent_uuid: Some("verifier-1".into()), ..default_node_ctx.clone() }
                }
                _ => default_node_ctx.clone(),
            };
            match transition_node(state, event, &ctx) {
                Ok(_) => node_allowed += 1,
                Err(err) => assert_eq!(err.kind, KIND_INVALID_TRANSITION, "Node {state:?} x {event:?}"),
            }
        }
    }
    assert_eq!(node_allowed, 30);

    let mut verify_node = node("n-verify", NodeState::Active);
    verify_node.code_writers.insert("writer-1".into());
    apply_node_event(
        &mut verify_node,
        NodeEvent::DeterministicCompleted,
        &NodeTransitionContext { deterministic_receipt: Some("sha256:ok".into()), ..default_node_ctx.clone() },
    )
    .unwrap();
    assert_eq!(verify_node.state, NodeState::Verifying);
    assert_eq!(
        apply_node_event(
            &mut verify_node,
            NodeEvent::VerificationPassed,
            &NodeTransitionContext { actor_agent_uuid: Some("writer-1".into()), ..default_node_ctx.clone() },
        )
        .unwrap_err()
        .kind,
        KIND_SELF_VERIFICATION_DENIED
    );
    apply_node_event(
        &mut verify_node,
        NodeEvent::VerificationPassed,
        &NodeTransitionContext { actor_agent_uuid: Some("verifier-1".into()), ..default_node_ctx },
    )
    .unwrap();
    assert_eq!(verify_node.state, NodeState::Completed);

    let agent_ctx = AgentTransitionContext {
        queue_empty: true,
        queue_entry_token_matches: true,
        removing_head: true,
        worktree_exclusive_holder_matches: true,
        settle_live_allowed: true,
    };
    let mut agent_allowed = 0usize;
    for state in AgentState::ALL {
        for event in AgentEvent::ALL {
            match transition_agent(state, event, &agent_ctx) {
                Ok(_) => {
                    assert_ne!(state, AgentState::Retired, "Retired must reject {event:?}");
                    agent_allowed += 1;
                }
                Err(err) => assert_eq!(err.kind, KIND_INVALID_TRANSITION, "Agent {state:?} x {event:?}"),
            }
        }
    }
    assert!(agent_allowed > 0);
    assert!(AgentState::Retired.is_terminal());
    assert!(!AgentState::Failed.is_terminal());
    assert_eq!(
        transition_agent(AgentState::Failed, AgentEvent::Retire, &agent_ctx).unwrap().next_state,
        AgentState::Retired
    );
    assert_eq!(GroupState::ALL, [GroupState::Active]);
}

#[test]
fn concurrent_admission_and_dispatch_start_cas_rollback() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();
    store.insert_node(node("n2", NodeState::Ready)).unwrap();
    store.insert_agent(agent("a1", AgentState::Ready, None, Some("wt-shared"))).unwrap();
    store.insert_agent(agent("a2", AgentState::Ready, None, Some("wt-shared"))).unwrap();

    let adm = store
        .tx_admission(AdmissionTx {
            node_uuid: "n1".into(),
            expected_node_revision: 0,
            agent_uuid: "a1".into(),
            expected_agent_revision: 0,
            admission_id: "adm-1".into(),
            worktree_uuid: Some("wt-shared".into()),
        })
        .unwrap();
    assert_eq!(adm.node_revision, 1);
    assert_eq!(adm.agent_revision, 1);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Ready);

    assert_eq!(
        store
            .tx_admission(AdmissionTx {
                node_uuid: "n1".into(),
                expected_node_revision: 0,
                agent_uuid: "a2".into(),
                expected_agent_revision: 0,
                admission_id: "adm-stale".into(),
                worktree_uuid: Some("wt-shared".into()),
            })
            .unwrap_err()
            .kind,
        KIND_REVISION_CONFLICT
    );
    assert_eq!(
        store
            .tx_admission(AdmissionTx {
                node_uuid: "n1".into(),
                expected_node_revision: 1,
                agent_uuid: "a2".into(),
                expected_agent_revision: 0,
                admission_id: "adm-race".into(),
                worktree_uuid: Some("wt-shared".into()),
            })
            .unwrap_err()
            .kind,
        KIND_RESERVATION_CONFLICT
    );
    assert_eq!(
        store
            .tx_admission(AdmissionTx {
                node_uuid: "n2".into(),
                expected_node_revision: 0,
                agent_uuid: "a2".into(),
                expected_agent_revision: 0,
                admission_id: "adm-excl".into(),
                worktree_uuid: Some("wt-shared".into()),
            })
            .unwrap_err()
            .kind,
        KIND_INVALID_TRANSITION
    );
    assert!(store.state().nodes["n2"].queue_reservation.is_none());
    assert_eq!(store.state().nodes["n2"].revision, 0);
    assert!(store.state().agents["a2"].node_queue.is_empty());

    assert_eq!(
        store
            .tx_dispatch_start(DispatchStartTx {
                node_uuid: "n1".into(),
                expected_node_revision: adm.node_revision,
                agent_uuid: "a1".into(),
                expected_agent_revision: 0,
                admission_id: "adm-1".into(),
            })
            .unwrap_err()
            .kind,
        KIND_REVISION_CONFLICT
    );
    assert_eq!(store.state().nodes["n1"].state, NodeState::Ready);
    assert_eq!(store.state().nodes["n1"].attempt, 0);
    assert_eq!(store.state().agents["a1"].state, AgentState::Ready);

    let start = store
        .tx_dispatch_start(DispatchStartTx {
            node_uuid: "n1".into(),
            expected_node_revision: adm.node_revision,
            agent_uuid: "a1".into(),
            expected_agent_revision: adm.agent_revision,
            admission_id: "adm-1".into(),
        })
        .unwrap();
    assert_eq!(start.attempt, 1);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Active);
    assert_eq!(store.state().agents["a1"].state, AgentState::Active);
    assert_eq!(store.state().agents["a1"].node_queue[0].expected_attempt, 1);
}

#[test]
fn agent_exit_retention_dedup_and_executor_lost_delivery() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();
    let mut a1 = agent("a1", AgentState::Ready, None, Some("wt-1"));
    a1.inbox.push("g1:m0".into());
    store.insert_agent(a1).unwrap();

    let adm = store
        .tx_admission(AdmissionTx {
            node_uuid: "n1".into(),
            expected_node_revision: 0,
            agent_uuid: "a1".into(),
            expected_agent_revision: 0,
            admission_id: "adm-1".into(),
            worktree_uuid: Some("wt-1".into()),
        })
        .unwrap();
    let start = store
        .tx_dispatch_start(DispatchStartTx {
            node_uuid: "n1".into(),
            expected_node_revision: adm.node_revision,
            agent_uuid: "a1".into(),
            expected_agent_revision: adm.agent_revision,
            admission_id: "adm-1".into(),
        })
        .unwrap();

    let first_exit = store
        .tx_agent_exit(AgentExitTx {
            agent_uuid: "a1".into(),
            expected_agent_revision: start.agent_revision,
            event: AgentEvent::RuntimeFailed,
        })
        .unwrap();
    assert_eq!(first_exit.agent_state, AgentState::Failed);
    assert_eq!(first_exit.released_nodes, vec!["n1"]);
    assert_eq!(first_exit.retention_intent_key, Some(("a1".into(), "wt-1".into())));
    assert!(first_exit.executor_lost_key.is_some());
    assert_eq!(store.state().agents["a1"].inbox, vec!["g1:m0"]);
    assert!(store.state().agents["a1"].node_queue.is_empty());
    assert!(store.state().nodes["n1"].queue_reservation.is_none());
    assert!(!store.state().worktree_bindings.contains_key("wt-1"));

    let second_exit = store
        .tx_agent_exit(AgentExitTx {
            agent_uuid: "a1".into(),
            expected_agent_revision: first_exit.agent_revision,
            event: AgentEvent::Retire,
        })
        .unwrap_err();
    assert_eq!(second_exit.kind, KIND_INVALID_TRANSITION);
    assert_eq!(store.state().agents["a1"].state, AgentState::Failed);
    assert_eq!(
        store.state().outbox.values().filter(|i| matches!(i.kind, OutboxIntentKind::WorktreeRetain { .. })).count(),
        1
    );
    assert_eq!(
        store.state().outbox.values().filter(|i| matches!(i.kind, OutboxIntentKind::ExecutorLost { .. })).count(),
        1
    );

    let replay = store.apply_pending_outbox();
    assert_eq!(replay.applied, 2);
    assert_eq!(replay.stale, 0);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Ready);
    assert_eq!(store.state().nodes["n1"].attempt, 2);
    assert_eq!(store.apply_pending_outbox(), OutboxReplayReport::default());
}

#[test]
fn stale_intent_rejection_and_deliver_message_idempotency() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();
    store.insert_agent(agent("a1", AgentState::Ready, None, None)).unwrap();

    let adm = store
        .tx_admission(AdmissionTx {
            node_uuid: "n1".into(),
            expected_node_revision: 0,
            agent_uuid: "a1".into(),
            expected_agent_revision: 0,
            admission_id: "adm-1".into(),
            worktree_uuid: None,
        })
        .unwrap();
    let start = store
        .tx_dispatch_start(DispatchStartTx {
            node_uuid: "n1".into(),
            expected_node_revision: adm.node_revision,
            agent_uuid: "a1".into(),
            expected_agent_revision: adm.agent_revision,
            admission_id: "adm-1".into(),
        })
        .unwrap();

    assert_eq!(
        store
            .tx_queue_removal_or_head_ended(QueueRemovalTx {
                node_uuid: "n1".into(),
                expected_node_revision: start.node_revision,
                agent_uuid: "a1".into(),
                expected_agent_revision: start.agent_revision,
                admission_id: "adm-1".into(),
                expected_attempt: 0,
                head_ended: true,
            })
            .unwrap_err()
            .kind,
        KIND_STALE_INTENT
    );
    assert_eq!(store.state().agents["a1"].node_queue.len(), 1);
    assert!(store.state().nodes["n1"].queue_reservation.is_some());

    assert!(store.enqueue_intent(
        "el-stale".into(),
        OutboxIntentKind::ExecutorLost { node_uuid: "n1".into(), expected_attempt: 0 },
    ));
    let key = "deliver:g1:m1:a1".to_string();
    assert!(store.enqueue_intent(
        key.clone(),
        OutboxIntentKind::DeliverMessage {
            group_uuid: "g1".into(),
            message_id: "m1".into(),
            recipient_agent_uuid: "a1".into(),
            history_ref: "g1:1:log://1".into(),
        },
    ));
    assert!(!store.enqueue_intent(
        key,
        OutboxIntentKind::DeliverMessage {
            group_uuid: "g1".into(),
            message_id: "m1".into(),
            recipient_agent_uuid: "a1".into(),
            history_ref: "g1:1:log://1".into(),
        },
    ));

    let report = store.apply_pending_outbox();
    assert_eq!(report.applied, 1);
    assert_eq!(report.stale, 1);
    assert_eq!(store.state().outbox["el-stale"].status, OutboxStatus::Stale);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Active);
    assert_eq!(store.state().nodes["n1"].attempt, 1);
    assert_eq!(store.state().agents["a1"].inbox, vec!["g1:m1"]);
}

#[test]
fn dangling_and_cyclic_parent_pointers_and_legacy_formats_fail_closed() {
    let mut mem = CoreStore::empty();
    assert_eq!(
        mem.insert_agent(agent("orphan", AgentState::Ready, Some("missing"), None)).unwrap_err().kind,
        KIND_PARENT_INTEGRITY
    );

    let dir_dangling = ScratchDir::new("dangling");
    let dangling_state = CoreStateFile {
        format_version: FORMAT_VERSION,
        agents: BTreeMap::from([("orphan".into(), agent("orphan", AgentState::Ready, Some("missing"), None))]),
        ..Default::default()
    };
    std::fs::write(dir_dangling.path().join(CORE_STATE_FILE), serde_json::to_vec(&dangling_state).unwrap()).unwrap();
    let mut loaded_dangling = CoreStore::load(dir_dangling.path()).unwrap();
    assert_eq!(loaded_dangling.reconcile_startup(&BTreeSet::new()).unwrap_err().kind, KIND_PARENT_INTEGRITY);

    let dir_cycle = ScratchDir::new("cycle");
    let cycle_state = CoreStateFile {
        format_version: FORMAT_VERSION,
        agents: BTreeMap::from([
            ("a".into(), agent("a", AgentState::Ready, Some("b"), None)),
            ("b".into(), agent("b", AgentState::Ready, Some("a"), None)),
        ]),
        ..Default::default()
    };
    std::fs::write(dir_cycle.path().join(CORE_STATE_FILE), serde_json::to_vec(&cycle_state).unwrap()).unwrap();
    let mut loaded_cycle = CoreStore::load(dir_cycle.path()).unwrap();
    assert_eq!(loaded_cycle.reconcile_startup(&BTreeSet::new()).unwrap_err().kind, KIND_PARENT_INTEGRITY);

    let dir_legacy = ScratchDir::new("legacy");
    assert_eq!(CoreStore::load(dir_legacy.path()).unwrap().state().format_version, FORMAT_VERSION);
    for legacy in ["runs.json", "leases.json"] {
        std::fs::write(dir_legacy.path().join(legacy), b"{}").unwrap();
        assert_eq!(CoreStore::load(dir_legacy.path()).unwrap_err().kind, KIND_LEGACY_FORMAT_REFUSED);
        std::fs::remove_file(dir_legacy.path().join(legacy)).unwrap();
    }
    std::fs::write(dir_legacy.path().join(CORE_STATE_FILE), br#"{"format_version":99}"#).unwrap();
    assert_eq!(CoreStore::load(dir_legacy.path()).unwrap_err().kind, KIND_FORMAT_VERSION_MISMATCH);
    std::fs::write(dir_legacy.path().join(CORE_STATE_FILE), br#"{"format_version":3,"nodes":{},"agents":{}}"#).unwrap();
    assert_eq!(CoreStore::load(dir_legacy.path()).unwrap_err().kind, KIND_FORMAT_VERSION_MISMATCH);
    std::fs::write(dir_legacy.path().join(CORE_STATE_FILE), br#"{"format_version":4,"nodes":{},"agents":{}}"#).unwrap();
    assert_eq!(CoreStore::load(dir_legacy.path()).unwrap_err().kind, KIND_FORMAT_VERSION_MISMATCH);
    std::fs::write(dir_legacy.path().join(CORE_STATE_FILE), br#"{"format_version":5,"executions":{}}"#).unwrap();
    assert_eq!(CoreStore::load(dir_legacy.path()).unwrap_err().kind, KIND_FORMAT_VERSION_MISMATCH);
    std::fs::write(dir_legacy.path().join(CORE_STATE_FILE), br#"{"format_version":1,"extra":1}"#).unwrap();
    assert_eq!(CoreStore::load(dir_legacy.path()).unwrap_err().kind, KIND_RECOVERY_REQUIRED);
}

#[test]
fn revocation_epoch_and_sandbox_state_cas_commits_persist() {
    let dir = ScratchDir::new("cas-fields");
    let mut store = CoreStore::empty();
    store.insert_agent(agent("root", AgentState::Ready, None, None)).unwrap();

    let rev1 = store.update_agent_revocation_epoch("root", 0, 3).unwrap();
    assert_eq!(rev1, 1);
    assert_eq!(store.update_agent_revocation_epoch("root", 0, 4).unwrap_err().kind, KIND_REVISION_CONFLICT);
    assert_eq!(store.update_agent_revocation_epoch("root", rev1, 2).unwrap_err().kind, KIND_INVALID_TRANSITION);

    let enforced = EnforcementState::Enforced {
        backend: "seatbelt".into(),
        max_revocation_epoch: 3,
        active_grant_ids: vec!["grant-1".into()],
        plan: Some(herdr_core::orchestration::sandbox::SandboxPlan {
            effective_mode: herdr_core::orchestration::sandbox::SandboxMode::ReadOnly,
            allow_read: vec![],
            deny_read: vec![],
            reallow_read_files: vec![],
            reallow_read_dirs: vec![],
            allow_write: vec!["/dev/null".into()],
            deny_write: vec![],
            deny_write_regexes: vec![],
            allow_outbound_network: false,
            global_deny_enforced: vec![],
            max_revocation_epoch: 3,
            active_grant_ids: vec!["grant-1".into()],
            git_commit_enabled: false,
            packed_refs_denied: true,
            options: None,
            paths: None,
        }),
    };
    assert_eq!(store.update_agent_sandbox_state("root", 0, enforced.clone()).unwrap_err().kind, KIND_REVISION_CONFLICT);
    let rev2 = store.update_agent_sandbox_state("root", rev1, enforced.clone()).unwrap();
    assert_eq!(rev2, 2);

    store.save(dir.path()).unwrap();
    let reloaded = CoreStore::load(dir.path()).unwrap();
    let root = &reloaded.state().agents["root"];
    assert_eq!(root.revision, 2);
    assert_eq!(root.revocation_epoch, 3);
    assert_eq!(root.sandbox_state, enforced);
}

#[test]
fn crash_restart_recovery_replay_and_collab_contract() {
    let dir = ScratchDir::new("recovery");
    let mut store = CoreStore::empty();
    store.insert_agent(agent("owner", AgentState::Ready, None, None)).unwrap();
    let mut worker = agent("worker", AgentState::Ready, Some("owner"), Some("wt-w1"));
    worker.terminal_address = Some("term-42".into());
    store.insert_agent(worker).unwrap();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();

    assert_eq!(
        create_group(CreateGroupSpec {
            group_uuid: "g-bad".into(),
            board_id: BoardId::parse("board-g-bad").unwrap(),
            mode: GroupMode::ClaimBoard,
            owner_agent_uuid: "owner".into(),
            initial_members: BTreeSet::new(),
            acceptance_gate: None,
            history_ref: None,
        })
        .unwrap_err()
        .kind,
        KIND_ACCEPTANCE_REQUIRED
    );
    let mut group = create_group(CreateGroupSpec {
        group_uuid: "g-cb".into(),
        board_id: BoardId::parse("board-g-cb").unwrap(),
        mode: GroupMode::ClaimBoard,
        owner_agent_uuid: "owner".into(),
        initial_members: ["worker".to_string()].into_iter().collect(),
        acceptance_gate: Some("cargo test".into()),
        history_ref: None,
    })
    .unwrap();
    join_member(&mut group, "late", 2).unwrap();
    validate_claim_board_claim(&group, &store.state().nodes["n1"], "worker").unwrap();
    store.insert_group(group.clone()).unwrap();

    let bon = create_group(CreateGroupSpec {
        group_uuid: "g-bon".into(),
        board_id: BoardId::parse("board-g-bon").unwrap(),
        mode: GroupMode::BestOfN,
        owner_agent_uuid: "owner".into(),
        initial_members: BTreeSet::new(),
        acceptance_gate: Some("just check".into()),
        history_ref: None,
    })
    .unwrap();
    validate_best_of_n_launch(&bon, &["wt-a".into(), "wt-b".into()]).unwrap();

    let adm = store
        .tx_admission(AdmissionTx {
            node_uuid: "n1".into(),
            expected_node_revision: 0,
            agent_uuid: "worker".into(),
            expected_agent_revision: 0,
            admission_id: "adm-w1".into(),
            worktree_uuid: Some("wt-w1".into()),
        })
        .unwrap();
    let _start = store
        .tx_dispatch_start(DispatchStartTx {
            node_uuid: "n1".into(),
            expected_node_revision: adm.node_revision,
            agent_uuid: "worker".into(),
            expected_agent_revision: adm.agent_revision,
            admission_id: "adm-w1".into(),
        })
        .unwrap();

    let msg_plan = plan_group_message(
        &group,
        &GroupMessage {
            message_id: "m1".into(),
            sender_agent_uuid: "owner".into(),
            seq: 2,
            pointer: "log://m1".into(),
        },
    )
    .unwrap();
    assert_eq!(msg_plan.deliveries.len(), 1);
    assert_eq!(msg_plan.deliveries[0].recipient_agent_uuid, "worker");
    for d in msg_plan.deliveries {
        store.enqueue_intent(
            d.idempotency_key,
            OutboxIntentKind::DeliverMessage {
                group_uuid: d.group_uuid,
                message_id: d.message_id,
                recipient_agent_uuid: d.recipient_agent_uuid,
                history_ref: d.history_ref,
            },
        );
    }

    let label = TerminalLabel {
        label: "amber-fox".into(),
        space: CHILD_LABEL_SPACE.into(),
        source: LabelSource::Dispatch,
        owner: Some("worker".into()),
        terminal_id: "term-42".into(),
    };
    let child_summary = project_compact_child(&store.state().agents["worker"], Some(&label), "worker", "line1\nline2");
    assert_eq!(child_summary.handle.as_deref(), Some("amber-fox"));
    assert_eq!(project_compact_child(&store.state().agents["worker"], None, "worker", "line1\nline2").handle, None);
    assert!(!child_summary.summary.contains('\n'));
    assert!(child_summary.summary.chars().count() <= MAX_COMPACT_SUMMARY_CHARS);
    let node_report = project_compact_report("n1", NodeState::Active, "ok\nptr", Some("log://w1"));
    assert!(!node_report.summary.contains('\n'));
    let hint = format_selection_hint(&CollaborationSignals {
        parallel_ready_leaves: 3,
        has_objective_acceptance_gate: true,
        ..Default::default()
    })
    .expect("expected claim_board hint");
    assert!(!hint.contains('\n') && hint.chars().count() <= MAX_SELECTION_HINT_CHARS);

    store.save(dir.path()).unwrap();

    let mut recovered = CoreStore::load(dir.path()).unwrap();
    let report = recovered.reconcile_startup(&BTreeSet::new()).unwrap();
    assert_eq!(report.failed_dead_holders, vec!["worker"]);
    assert_eq!(report.outbox.applied, 3);
    assert_eq!(report.outbox.stale, 0);
    assert_eq!(recovered.state().agents["worker"].state, AgentState::Failed);
    assert_eq!(recovered.state().agents["worker"].inbox, vec!["g-cb:m1"]);
    assert_eq!(recovered.state().nodes["n1"].state, NodeState::Ready);
    assert_eq!(recovered.state().nodes["n1"].attempt, 2);
    assert!(recovered.state().worktree_bindings.is_empty());
    recovered.save(dir.path()).unwrap();

    let mut second = CoreStore::load(dir.path()).unwrap();
    let second_report = second.reconcile_startup(&BTreeSet::new()).unwrap();
    assert!(second_report.failed_dead_holders.is_empty());
    assert_eq!(second_report.outbox, OutboxReplayReport::default());
    assert_eq!(second.state().agents["worker"].inbox, vec!["g-cb:m1"]);
}
