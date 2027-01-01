use super::*;
use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
use crate::orchestration::sandbox::EnforcementState;
use std::path::PathBuf;

fn scratch(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("hc-batch-{tag}-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

fn scope(core_id: &str, store_id: &str, request_id: &str) -> BatchScopeKey {
    BatchScopeKey::new(core_id, store_id, request_id)
}

fn sample_commit_input(batch_id: &str, core_id: &str, store_id: &str, request_id: &str) -> BatchCommitInput {
    BatchCommitInput {
        batch_id: batch_id.into(),
        scope: scope(core_id, store_id, request_id),
        repo_id: "repo-1".into(),
        changes: vec!["change-a".into()],
        defaults: BatchDefaults {
            role: Some("executor".into()),
            program: Some("claude".into()),
            accept: Some("cargo test".into()),
            prompt: None,
            worktree_uuid: None,
            timeout_ms: None,
            cwd: None,
            env: Default::default(),
        },
        items: vec![
            BatchCommitItem {
                task: Some(BatchTaskIdentity::OpenSpec { change: "change-a".into(), org_id: "org-1".into() }),
                overrides: BatchItemOverride { worktree_uuid: Some("wt-1".into()), ..Default::default() },
                claim: None,
                target: Default::default(),
                node_uuid: Some("n1".into()),
                agent_uuid: Some("a1".into()),
                worktree_uuid: None,
                attempt: Some(1),
            },
            BatchCommitItem {
                task: Some(BatchTaskIdentity::Direct { task_key: "direct_2".into() }),
                overrides: BatchItemOverride {
                    role: Some("reviewer".into()),
                    worktree_uuid: Some("wt-2".into()),
                    ..Default::default()
                },
                claim: None,
                target: Default::default(),
                node_uuid: Some("n2".into()),
                agent_uuid: Some("a2".into()),
                worktree_uuid: None,
                attempt: Some(1),
            },
        ],
        source_sha256: BTreeMap::from([("change-a".into(), "abcdef012345".into())]),
        scope_digest: Some("deadbeef".into()),
        now_ms: 1000,
    }
}

fn node(id: &str, state: NodeState) -> NodeRow {
    NodeRow {
        node_uuid: id.into(),
        handle: format!("node-{id}"),
        node_kind: crate::orchestration::core_sm::NodeKind::Task,
        title: "test node".into(),
        summary: "test node summary".into(),
        revision: 0,
        state,
        attempt: 1,
        queue_reservation: None,
        wait: None,
        park_cause: None,
        code_writers: BTreeSet::new(),
        deterministic_receipt: None,
        decision_cursor: None,
    }
}

fn agent(id: &str, state: AgentState, worktree: Option<&str>) -> AgentRow {
    AgentRow {
        agent_uuid: id.into(),
        handle: format!("worker-{id}"),
        display_name: id.into(),
        revision: 0,
        state,
        parent_agent_uuid: None,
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

fn terminal_core() -> CoreStore {
    let mut core = CoreStore::empty();
    core.insert_node(node("n1", NodeState::Completed)).unwrap();
    core.insert_node(node("n2", NodeState::Cancelled)).unwrap();
    core.insert_agent(agent("a1", AgentState::Retired, Some("wt-1"))).unwrap();
    core.insert_agent(agent("a2", AgentState::Retired, Some("wt-2"))).unwrap();
    core
}

#[test]
fn fingerprint_is_stable_sensitive_and_cannot_be_overridden() {
    let base = sample_commit_input("b1", "core-1", "store-1", "req-1").fingerprint_input();
    let fp = compute_content_fingerprint(&base).unwrap();
    assert_eq!(fp.content_fingerprint().len(), 64);

    // Normalizing whitespace/role casing and sha hex case yields the same digest;
    // item order is part of the fingerprint because queue order follows input order.
    let mut normalized = base.clone();
    normalized.defaults.role = Some("  EXECUTOR ".into());
    normalized.source_sha256.insert("change-a".into(), "ABCDEF012345".into());
    assert_eq!(compute_content_fingerprint(&normalized).unwrap().content_fingerprint(), fp.content_fingerprint());
    let mut reordered = base.clone();
    reordered.items.reverse();
    assert_ne!(compute_content_fingerprint(&reordered).unwrap().content_fingerprint(), fp.content_fingerprint());

    // Every covered field changes the SHA-256 fingerprint.
    let mut diff_core = base.clone();
    diff_core.scope.core_id = "core-2".into();
    assert_ne!(compute_content_fingerprint(&diff_core).unwrap().content_fingerprint(), fp.content_fingerprint());

    let mut diff_store = base.clone();
    diff_store.scope.store_id = "store-2".into();
    assert_ne!(compute_content_fingerprint(&diff_store).unwrap().content_fingerprint(), fp.content_fingerprint());

    let mut diff_repo = base.clone();
    diff_repo.repo_id = "repo-2".into();
    assert_ne!(compute_content_fingerprint(&diff_repo).unwrap().content_fingerprint(), fp.content_fingerprint());

    let mut diff_default = base.clone();
    diff_default.defaults.program = Some("codex".into());
    assert_ne!(compute_content_fingerprint(&diff_default).unwrap().content_fingerprint(), fp.content_fingerprint());

    let mut diff_prompt = base.clone();
    diff_prompt.items[0].overrides.prompt = Some("ship the fix".into());
    assert_ne!(compute_content_fingerprint(&diff_prompt).unwrap().content_fingerprint(), fp.content_fingerprint());

    let mut diff_override = base.clone();
    diff_override.items[0].overrides.accept = Some("cargo check".into());
    assert_ne!(compute_content_fingerprint(&diff_override).unwrap().content_fingerprint(), fp.content_fingerprint());

    let mut diff_wt = base.clone();
    diff_wt.items[0].overrides.worktree_uuid = Some("wt-9".into());
    assert_ne!(compute_content_fingerprint(&diff_wt).unwrap().content_fingerprint(), fp.content_fingerprint());

    let mut diff_sha = base.clone();
    diff_sha.source_sha256.insert("change-a".into(), "000000".into());
    assert_ne!(compute_content_fingerprint(&diff_sha).unwrap().content_fingerprint(), fp.content_fingerprint());

    let mut diff_scope = base.clone();
    diff_scope.scope_digest = Some("cafebabe".into());
    assert_ne!(compute_content_fingerprint(&diff_scope).unwrap().content_fingerprint(), fp.content_fingerprint());

    let mut diff_change = base.clone();
    diff_change.changes.push("change-b".into());
    assert_ne!(compute_content_fingerprint(&diff_change).unwrap().content_fingerprint(), fp.content_fingerprint());

    // OpenSpec org_id and Direct task_key namespaces never collide.
    let openspec_only = BatchFingerprintInput {
        scope: scope("core-1", "store-1", "req-ns"),
        repo_id: "repo-1".into(),
        changes: vec!["c".into()],
        defaults: BatchDefaults::default(),
        items: vec![BatchFingerprintItem {
            task: Some(BatchTaskIdentity::OpenSpec { change: "c".into(), org_id: "same_id".into() }),
            overrides: BatchItemOverride::default(),
            claim: None,
            target: Default::default(),
        }],
        source_sha256: BTreeMap::new(),
        scope_digest: None,
    };
    let direct_only = BatchFingerprintInput {
        items: vec![BatchFingerprintItem {
            task: Some(BatchTaskIdentity::Direct { task_key: "same_id".into() }),
            overrides: BatchItemOverride::default(),
            claim: None,
            target: Default::default(),
        }],
        changes: vec!["c".into()],
        ..openspec_only.clone()
    };
    assert_ne!(
        compute_content_fingerprint(&openspec_only).unwrap().content_fingerprint(),
        compute_content_fingerprint(&direct_only).unwrap().content_fingerprint()
    );

    // Caller cannot supply or override content_fingerprint or inject credentials.
    let injected = serde_json::json!({
        "scope": { "core_id": "core-1", "store_id": "store-1", "request_id": "req-1" },
        "repo_id": "repo-1",
        "items": [{ "task": { "source": "direct", "task_key": "t1" } }],
        "content_fingerprint": "00".repeat(32)
    });
    assert!(serde_json::from_value::<BatchFingerprintInput>(injected).is_err());

    let injected_commit = serde_json::json!({
        "batch_id": "b1",
        "scope": { "core_id": "core-1", "store_id": "store-1", "request_id": "req-1" },
        "repo_id": "repo-1",
        "items": [{ "task": { "source": "direct", "task_key": "t1" } }],
        "now_ms": 1,
        "content_fingerprint": "00".repeat(32)
    });
    assert!(serde_json::from_value::<BatchCommitInput>(injected_commit).is_err());

    let injected_token = serde_json::json!({
        "scope": { "core_id": "core-1", "store_id": "store-1", "request_id": "req-1" },
        "repo_id": "repo-1",
        "items": [{ "task": { "source": "direct", "task_key": "t1" }, "overrides": { "bearer_token": "secret" } }]
    });
    assert!(serde_json::from_value::<BatchFingerprintInput>(injected_token).is_err());
}

#[test]
fn pre_commit_refusals_leave_no_record_and_allow_retry() {
    let mut table = BatchTable::empty();

    let mut missing_req = sample_commit_input("b1", "core-1", "store-1", "  ");
    assert!(table.commit(&missing_req).is_err());
    assert!(table.is_empty());

    missing_req.scope.request_id = "req-1".into();
    missing_req.items.push(missing_req.items[0].clone());
    assert!(table.commit(&missing_req).is_err());
    assert!(table.is_empty());

    let mut bad_role = sample_commit_input("b1", "core-1", "store-1", "req-1");
    bad_role.defaults.role = Some("admin".into());
    assert!(table.commit(&bad_role).is_err());
    assert!(table.is_empty());

    let mut bad_direct = sample_commit_input("b1", "core-1", "store-1", "req-1");
    bad_direct.items[1].task = Some(BatchTaskIdentity::Direct { task_key: "-invalid".into() });
    assert!(table.commit(&bad_direct).is_err());
    assert!(table.is_empty());

    let mut bad_wt = sample_commit_input("b1", "core-1", "store-1", "req-1");
    bad_wt.items[0].worktree_uuid = Some("   ".into());
    assert!(table.commit(&bad_wt).is_err());
    assert!(table.is_empty());

    let mut ctrl_wt = sample_commit_input("b1", "core-1", "store-1", "req-1");
    ctrl_wt.items[0].worktree_uuid = Some("wt\0bad".into());
    assert!(table.commit(&ctrl_wt).is_err());
    assert!(table.is_empty());

    // Retrying with the same request_id once valid succeeds cleanly and trims binding worktree_uuid.
    let mut valid = sample_commit_input("b1", "core-1", "store-1", "req-1");
    valid.items[0].worktree_uuid = Some("  wt-1  ".into());
    let CommitOutcome::Committed(rec) = table.commit(&valid).unwrap() else {
        panic!("expected committed");
    };
    assert_eq!(rec.items[0].worktree_uuid.as_deref(), Some("wt-1"));
    assert_eq!(table.records.len(), 1);
    assert_eq!(table.idempotency.len(), 1);
}

#[test]
fn lookup_distinguishes_miss_in_progress_hit_and_conflict() {
    let mut table = BatchTable::empty();
    let input = sample_commit_input("b1", "core-1", "store-1", "req-1");
    let fp = compute_content_fingerprint(&input.fingerprint_input()).unwrap();

    assert_eq!(table.lookup(&input.scope, fp.content_fingerprint()).unwrap(), IdempotencyLookup::Miss);

    let CommitOutcome::Committed(rec) = table.commit(&input).unwrap() else {
        panic!("expected committed");
    };
    assert_eq!(rec.status, BatchStatus::InProgress);

    // Same content while still processing returns InProgress.
    assert!(matches!(table.lookup(&input.scope, fp.content_fingerprint()).unwrap(), IdempotencyLookup::InProgress(_)));
    assert!(matches!(table.commit(&input).unwrap(), CommitOutcome::InProgress(_)));

    // Different content while processing returns Conflict (idempotency_conflict on commit).
    let mut modified = input.clone();
    modified.batch_id = "b2".into();
    modified.defaults.accept = Some("cargo clippy".into());
    let mod_fp = compute_content_fingerprint(&modified.fingerprint_input()).unwrap();
    assert!(matches!(
        table.lookup(&input.scope, mod_fp.content_fingerprint()).unwrap(),
        IdempotencyLookup::Conflict { .. }
    ));
    assert_eq!(table.commit(&modified).unwrap_err().kind, KIND_IDEMPOTENCY_CONFLICT);
    assert_eq!(table.records.len(), 1);

    // Mark both items started -> BatchStatus::Started -> same content returns Hit/Replayed.
    let t1 = input.items[0].task.clone();
    let t2 = input.items[1].task.clone();
    let rec_mut = table.get_mut(&input.scope).unwrap();
    rec_mut
        .record_item_outcome(&t1, BatchItemState::Started, Some(1), Some("dispatch_start".into()), None, 1010)
        .unwrap();
    rec_mut
        .record_item_outcome(&t2, BatchItemState::Started, Some(1), Some("dispatch_start".into()), None, 1020)
        .unwrap();
    assert_eq!(rec_mut.status, BatchStatus::Started);

    assert!(matches!(table.lookup(&input.scope, fp.content_fingerprint()).unwrap(), IdempotencyLookup::Hit(_)));
    assert!(matches!(table.commit(&input).unwrap(), CommitOutcome::Replayed(_)));
    assert_eq!(table.commit(&modified).unwrap_err().kind, KIND_IDEMPOTENCY_CONFLICT);
}

#[test]
fn cross_core_and_cross_store_isolation() {
    let mut table = BatchTable::empty();
    let input = sample_commit_input("b1", "core-a", "store-1", "req-shared");
    let fp_a = compute_content_fingerprint(&input.fingerprint_input()).unwrap();
    table.commit(&input).unwrap();

    let other_core = scope("core-b", "store-1", "req-shared");
    let other_store = scope("core-a", "store-2", "req-shared");
    assert_eq!(table.lookup(&other_core, fp_a.content_fingerprint()).unwrap(), IdempotencyLookup::Miss);
    assert_eq!(table.lookup(&other_store, fp_a.content_fingerprint()).unwrap(), IdempotencyLookup::Miss);
    assert_eq!(table.get(&other_core).unwrap_err().kind, KIND_BATCH_NOT_FOUND);
    assert_eq!(table.get(&other_store).unwrap_err().kind, KIND_BATCH_NOT_FOUND);

    // Length-prefixed storage_key cannot collide across colon boundaries.
    let k1 = scope("a:b", "c", "r").storage_key();
    let k2 = scope("a", "b:c", "r").storage_key();
    assert_ne!(k1, k2);
}

#[test]
fn cleanup_blocks_non_terminal_and_commits_without_half_state() {
    let dir = scratch("cleanup");
    let mut table = BatchTable::empty();
    let input = sample_commit_input("b1", "core-1", "store-1", "req-1");
    table.commit(&input).unwrap();

    let t1 = input.items[0].task.clone();
    let t2 = input.items[1].task.clone();
    let core_terminal = terminal_core();

    // Still InProgress blocks cleanup even if store rows are terminal.
    assert_eq!(table.cleanup(&input.scope, &core_terminal).unwrap_err().kind, KIND_BATCH_CLEANUP_BLOCKED);

    let rec = table.get_mut(&input.scope).unwrap();
    rec.record_item_outcome(&t1, BatchItemState::Started, Some(1), None, None, 1001).unwrap();
    rec.record_item_outcome(&t2, BatchItemState::Failed, Some(1), Some("spawn".into()), Some("boom".into()), 1002)
        .unwrap();
    assert_eq!(rec.status, BatchStatus::Partial);

    // Non-terminal Node blocks cleanup.
    for state in [NodeState::Pending, NodeState::Ready, NodeState::Active, NodeState::Waiting, NodeState::Verifying] {
        let mut core = terminal_core();
        core.state_mut().nodes.get_mut("n1").unwrap().state = state;
        assert_eq!(table.cleanup(&input.scope, &core).unwrap_err().kind, KIND_BATCH_CLEANUP_BLOCKED);
    }

    // Active / non-Retired Agent blocks cleanup.
    for state in [AgentState::Ready, AgentState::Idle, AgentState::Active, AgentState::Failed] {
        let mut core = terminal_core();
        core.state_mut().agents.get_mut("a2").unwrap().state = state;
        assert_eq!(table.cleanup(&input.scope, &core).unwrap_err().kind, KIND_BATCH_CLEANUP_BLOCKED);
    }

    // Remaining worktree binding blocks cleanup.
    let mut core_bound = terminal_core();
    core_bound.state_mut().worktree_bindings.insert("wt-1".into(), "a1".into());
    assert_eq!(table.cleanup(&input.scope, &core_bound).unwrap_err().kind, KIND_BATCH_CLEANUP_BLOCKED);

    // Missing referenced Node blocks cleanup.
    let mut core_missing = terminal_core();
    core_missing.state_mut().nodes.remove("n1");
    assert_eq!(table.cleanup(&input.scope, &core_missing).unwrap_err().kind, KIND_BATCH_CLEANUP_BLOCKED);

    // Failed persistence leaves both idempotency and records intact (no half-state).
    let mut snapshot = core_terminal.clone();
    assert_eq!(snapshot.allocate_agent_handle("worker").unwrap(), "worker-1");
    snapshot.state_mut().batches = table.clone();
    let handle_seq = snapshot.state().handle_seq.clone();
    snapshot.save(&dir).unwrap();
    let loaded = CoreStore::load(&dir).unwrap();
    assert_eq!(loaded.state(), snapshot.state());
    assert_eq!(loaded.state().handle_seq, handle_seq);
    assert!(!dir.join("batches.json").exists());
    let err = table
        .cleanup_in_snapshot(&input.scope, &core_terminal, |_| Err(RpcError::internal("simulated write failure")))
        .unwrap_err();
    assert_eq!(err.kind, "internal");
    assert_eq!(table.records.len(), 1);
    assert_eq!(table.idempotency.len(), 1);
    table.check_integrity().unwrap();

    // Successful snapshot cleanup removes mapping and audit record atomically.
    let removed = table
        .cleanup_in_snapshot(&input.scope, &core_terminal, |next| {
            snapshot.state_mut().batches = next.clone();
            snapshot.save(&dir)
        })
        .unwrap();
    assert_eq!(removed.batch_id, "b1");
    assert!(table.is_empty());

    let reloaded_core = CoreStore::load(&dir).unwrap();
    let reloaded = &reloaded_core.state().batches;
    assert!(reloaded.is_empty());
    reloaded.check_integrity().unwrap();

    // After cleanup, the same request_id is treated as a fresh Miss.
    let fp = compute_content_fingerprint(&input.fingerprint_input()).unwrap();
    assert_eq!(reloaded.lookup(&input.scope, fp.content_fingerprint()).unwrap(), IdempotencyLookup::Miss);

    // Serialized record contains no credential or token keys.
    let json = serde_json::to_string(&removed).unwrap().to_ascii_lowercase();
    for forbidden in ["token", "credential", "capability", "secret", "password", "authorization"] {
        assert!(!json.contains(forbidden), "unexpected forbidden key {forbidden:?} in {json}");
    }

    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn reserved_terminal_id_defaults_none_and_round_trips_without_breaking_records() {
    let mut table = BatchTable::empty();
    let input = sample_commit_input("b-reserved", "core-1", "store-1", "req-reserved");
    table.commit(&input).unwrap();
    let record = table.get(&input.scope).unwrap();
    assert!(record.items.iter().all(|item| item.reserved_terminal_id.is_none()));
    let mut value = serde_json::to_value(record).unwrap();
    assert!(value["items"][0].get("reserved_terminal_id").is_none());
    let legacy: BatchRecord = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(&legacy, record);
    value["items"][0]["reserved_terminal_id"] = serde_json::json!("t7");
    let updated: BatchRecord = serde_json::from_value(value).unwrap();
    assert_eq!(updated.items[0].reserved_terminal_id.as_deref(), Some("t7"));
}

#[test]
fn runtime_items_allow_optional_task_and_targets_change_the_fingerprint() {
    let runtime = BatchFingerprintInput {
        scope: scope("core-1", "store-1", "req-runtime"),
        repo_id: "repo-1".into(),
        changes: vec![],
        defaults: BatchDefaults::default(),
        items: vec![BatchFingerprintItem {
            task: None,
            overrides: BatchItemOverride { prompt: Some("inspect".into()), ..Default::default() },
            claim: None,
            target: BatchExecutionTarget::New,
        }],
        source_sha256: BTreeMap::new(),
        scope_digest: None,
    };
    let normalized = compute_content_fingerprint(&runtime).unwrap();
    assert!(normalized.items[0].task.is_none());
    assert_eq!(normalized.items[0].effective.prompt.as_deref(), Some("inspect"));

    let mut cmd = runtime.clone();
    cmd.items[0].target = BatchExecutionTarget::Cmd { shell: "true".into() };
    assert_ne!(compute_content_fingerprint(&cmd).unwrap().content_fingerprint(), normalized.content_fingerprint());

    let mut to = runtime.clone();
    to.items[0].target = BatchExecutionTarget::To { handle: "executor-1".into() };
    assert_ne!(compute_content_fingerprint(&to).unwrap().content_fingerprint(), normalized.content_fingerprint());

    let mut empty = runtime.clone();
    empty.items[0].overrides.prompt = None;
    assert!(compute_content_fingerprint(&empty).unwrap_err().message.contains("task, prompt or cmd"));
}

#[test]
fn decide_batch_binding_requires_all_five_facts_and_closes_failed_and_unknown() {
    let valid = ObservedBindingFacts {
        run_uuid: Some("run-1".into()),
        node_uuid: Some("node-1".into()),
        agent_uuid: Some("agent-1".into()),
        run_node_uuid: Some("node-1".into()),
        run_agent_uuid: Some("agent-1".into()),
        parent_declared: true,
        parent_resolved: true,
        capability_digest: Some("sha256:abc".into()),
        capability_digest_matched: true,
        launch: ObservedLaunch::Confirmed { terminal_address: "t7".into(), initial_snapshot_observed: true },
    };
    assert_eq!(
        decide_batch_binding(&valid),
        BindingDecision::Bound {
            terminal_address: "t7".into(),
            run_uuid: "run-1".into(),
            node_uuid: "node-1".into(),
            agent_uuid: "agent-1".into(),
            capability_digest: Some("sha256:abc".into()),
        }
    );

    let mut colliding = valid.clone();
    colliding.run_uuid = Some("node-1".into());
    assert!(matches!(decide_batch_binding(&colliding), BindingDecision::Failed { .. }));

    let mut bad_ref = valid.clone();
    bad_ref.run_agent_uuid = Some("agent-other".into());
    assert!(matches!(decide_batch_binding(&bad_ref), BindingDecision::Failed { .. }));

    let mut no_snapshot = valid.clone();
    no_snapshot.launch = ObservedLaunch::Confirmed { terminal_address: "t7".into(), initial_snapshot_observed: false };
    assert!(matches!(decide_batch_binding(&no_snapshot), BindingDecision::Failed { .. }));

    let mut bad_parent = valid.clone();
    bad_parent.parent_resolved = false;
    assert!(matches!(decide_batch_binding(&bad_parent), BindingDecision::Failed { .. }));

    let mut bad_cap = valid.clone();
    bad_cap.capability_digest_matched = false;
    assert!(matches!(decide_batch_binding(&bad_cap), BindingDecision::Failed { .. }));

    let mut unknown = valid.clone();
    unknown.launch = ObservedLaunch::Unknown { reason: "timeout".into() };
    assert_eq!(decide_batch_binding(&unknown), BindingDecision::Unknown { reason: "timeout".into() });

    let mut failed = valid;
    failed.launch = ObservedLaunch::Failed { reason: "spawn error".into() };
    assert_eq!(decide_batch_binding(&failed), BindingDecision::Failed { reason: "spawn error".into() });
}
