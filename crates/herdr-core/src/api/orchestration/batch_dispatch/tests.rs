use super::*;
use crate::api::CoreInfo;
use crate::api::run::RoleCarrier;
use crate::api::types::RunParams;
use crate::orchestration::batch::{BatchCommitItem, BatchDefaults, BatchItemOverride, BatchStatus};
use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
use crate::orchestration::graph::{Entry, Leaf};
use crate::orchestration::run::with_lock;
use crate::orchestration::sandbox::EnforcementState;
use crate::orchestration::types::WorkspaceRecord;
use crate::paths::Paths;
use crate::runtime::Core;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

fn bind_test_label(
    store: &mut CoreStore,
    reg: &mut crate::terminals::Registry,
    agent_uuid: &str,
    label: &str,
) {
    let id = reg
        .create(
            crate::terminals::NewTerminal { argv: vec!["true".into()], cwd: "/var/tmp".into(), ..Default::default() },
            1000,
        )
        .unwrap();
    let addr = reg.terminals.get(&id).unwrap().address.clone();
    store.state_mut().agents.get_mut(agent_uuid).unwrap().terminal_address = Some(addr);
    reg.assign_terminal_label(
        id,
        crate::terminals::CHILD_LABEL_SPACE,
        Some(label),
        crate::terminals::LabelSource::Dispatch,
        Some(agent_uuid),
    )
    .unwrap();
}

fn fixture() -> (
    PreparedBatch,
    DispatchSnapshot,
    Vec<admission::BatchItem>,
    Vec<AdmissionTx>,
    Vec<Target>,
    Facts,
    Result<Sample, RpcError>,
) {
    let mut store = CoreStore::empty();
    let mut items = Vec::new();
    let mut bindings = Vec::new();
    let mut transactions = Vec::new();
    let mut leaves = Vec::new();
    for i in 1..=2 {
        let node = format!("n{i}");
        let agent = format!("a{i}");
        let worktree = format!("w{i}");
        let task = format!("t{i}");
        store
            .insert_node(NodeRow {
                node_uuid: node.clone(),
                handle: format!("node-{i}"),
                node_kind: crate::orchestration::core_sm::NodeKind::Task,
                title: "test node".into(),
                summary: "test node summary".into(),
                revision: 0,
                state: NodeState::Ready,
                attempt: 0,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: BTreeSet::new(),
                deterministic_receipt: None,
                decision_cursor: None,
            })
            .unwrap();
        store
            .insert_agent(AgentRow {
                agent_uuid: agent.clone(),
                handle: format!("worker-{i}"),
                display_name: agent.clone(),
                revision: 0,
                state: AgentState::Ready,
                parent_agent_uuid: None,
                worktree_uuid: None,
                node_queue: vec![],
                inbox: vec![],
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: EnforcementState::Disabled,
                window_mode: AgentWindowMode::Visible,
                terminal_address: None,
                session: None,
            })
            .unwrap();
        bindings.push(BatchCommitItem {
            task: Some(BatchTaskIdentity::OpenSpec { change: "change".into(), org_id: task.clone() }),
            overrides: BatchItemOverride { worktree_uuid: Some(worktree.clone()), ..Default::default() },
            claim: None,
            target: Default::default(),
            node_uuid: Some(node.clone()),
            agent_uuid: Some(agent.clone()),
            worktree_uuid: None,
            attempt: Some(0),
        });
        items.push(admission::BatchItem {
            key: TaskKey::OpenSpec("change".into(), task.clone()),
            agent_uuid: agent.clone(),
            worktree_uuid: worktree.clone(),
            read_only: false,
            planner: false,
            claim: None,
        });
        transactions.push(AdmissionTx {
            node_uuid: node,
            expected_node_revision: 0,
            agent_uuid: agent,
            expected_agent_revision: 0,
            admission_id: format!("adm{i}"),
            worktree_uuid: Some(worktree),
        });
        leaves.push(Leaf {
            id: task.clone(),
            position: task.clone(),
            title: task,
            state: "TODO".into(),
            files: vec![format!("{i}.rs")],
            entry: Entry { ready: true, blocked_by: vec![] },
            ..Default::default()
        });
    }
    let input = BatchCommitInput {
        batch_id: "batch".into(),
        scope: BatchScopeKey::new("core", "store", "req"),
        repo_id: "repo".into(),
        changes: vec!["change".into()],
        defaults: BatchDefaults { role: Some("executor".into()), program: Some("true".into()), ..Default::default() },
        items: bindings,
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: 1000,
    };
    let prepared = prepare(
        input,
        Path::new("/var/tmp"),
        BTreeMap::from([("change".into(), (Snapshot { source_sha256: "abc".into(), leaves }, Ok(())))]),
        None,
        Role::Planner,
        Some(crate::orchestration::roles::WorkRole::Planner),
    )
    .unwrap();
    let targets = vec![Target { repo_id: "repo".into(), checkout: "/var/tmp".into(), change: "change".into() }];
    let facts = Facts { now_ms: 1000, startup_reconciled: true, ..Default::default() };
    let sample = Ok(Sample {
        host: None,
        load1: 0.1,
        load5: 0.1,
        cpus: 8,
        available_bytes: 16 << 30,
        cpu_free_percent: 100,
        live_run_terminals: Some(0),
        sampled_ms: 1000,
    });
    (prepared, DispatchSnapshot { core: store }, items, transactions, targets, facts, sample)
}

#[test]
fn refusal_and_persist_failure_leave_snapshot_unchanged() {
    let (prepared, mut snapshot, items, transactions, targets, mut facts, sample) = fixture();
    let before = snapshot.core.state().clone();
    facts.startup_reconciled = false;
    let context = AdmissionContext {
        targets: &targets,
        facts: &facts,
        holdings: &[],
        scope: None,
        sample: &sample,
        items: &items,
        transactions: &transactions,
    };
    assert!(with_lock(|| admit(&mut snapshot, &prepared, &context, |_| panic!("refusal must not persist"))).is_err());
    assert_eq!(snapshot.core.state(), &before);
    assert!(snapshot.core.state().batches.is_empty());
    facts.startup_reconciled = true;
    let context = AdmissionContext {
        targets: &targets,
        facts: &facts,
        holdings: &[],
        scope: None,
        sample: &sample,
        items: &items,
        transactions: &transactions,
    };
    assert!(with_lock(|| admit(&mut snapshot, &prepared, &context, |_| Err(RpcError::internal("disk")))).is_err());
    assert_eq!(snapshot.core.state(), &before);
    assert!(snapshot.core.state().batches.is_empty());
}

#[test]
fn write_scope_out_of_scope_refuses_before_tx_admission_and_creates_no_run() {
    let (prepared, mut snapshot, items, transactions, targets, mut facts, sample) = fixture();
    facts.agent_scopes = items
        .iter()
        .map(|item| {
            (
                item.agent_uuid.clone(),
                crate::orchestration::authority::WriteScope::Patterns(vec!["crates/**".into()]),
            )
        })
        .collect();
    let before = snapshot.core.state().clone();
    let context = AdmissionContext {
        targets: &targets,
        facts: &facts,
        holdings: &[],
        scope: None,
        sample: &sample,
        items: &items,
        transactions: &transactions,
    };
    let err = with_lock(|| {
        admit(&mut snapshot, &prepared, &context, |_| panic!("write-scope refusal must not persist"))
    })
    .expect_err("an out-of-scope batch claim is refused");
    assert_eq!(err.kind, "write_scope_out_of_scope");
    assert!(err.message.contains("1.rs"), "{}", err.message);
    assert_eq!(snapshot.core.state(), &before);
    assert!(snapshot.core.state().batches.is_empty());
    assert!(snapshot.core.runs().is_empty());
}

#[test]
fn cmd_item_stages_only_a_node_without_agent_run_or_admission_transaction() {
    let input = BatchCommitInput {
        batch_id: "batch-cmd".into(),
        scope: BatchScopeKey::new("core", "store", "req-cmd"),
        repo_id: "repo".into(),
        changes: Vec::new(),
        defaults: BatchDefaults::default(),
        items: vec![BatchCommitItem {
            task: None,
            overrides: BatchItemOverride { worktree_uuid: Some("w1".into()), ..Default::default() },
            claim: None,
            target: batch::BatchExecutionTarget::Cmd { shell: "true".into() },
            node_uuid: None,
            agent_uuid: None,
            worktree_uuid: None,
            attempt: None,
        }],
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: 1000,
    };
    let mut prepared = PreparedBatch { input, graphs: BTreeMap::new() };
    let mut snapshot = DispatchSnapshot { core: CoreStore::empty() };
    let (items, transactions) = stage_entities(
        &mut snapshot,
        &crate::terminals::Registry::default(),
        &mut prepared,
        &BTreeMap::new(),
        &BTreeMap::new(),
        Some("t1"),
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(items.is_empty());
    assert!(transactions.is_empty());
    assert_eq!(snapshot.core.state().nodes.len(), 1);
    assert!(snapshot.core.state().agents.is_empty());
    assert!(snapshot.core.runs().is_empty());
    let node_uuid = prepared.input.items[0].node_uuid.as_deref().expect("cmd node binding");
    assert!(prepared.input.items[0].agent_uuid.is_none());
    assert_eq!(prepared.input.items[0].attempt, Some(0));
    assert_eq!(snapshot.core.state().nodes[node_uuid].node_kind, crate::orchestration::core_sm::NodeKind::Command);
}

#[test]
fn cmd_static_gate_requires_cwd_before_admission() {
    let input = BatchCommitInput {
        batch_id: "batch-cmd-cwd".into(),
        scope: BatchScopeKey::new("core", "store", "req-cmd-cwd"),
        repo_id: "repo".into(),
        changes: Vec::new(),
        defaults: BatchDefaults::default(),
        items: vec![BatchCommitItem {
            task: None,
            overrides: BatchItemOverride { worktree_uuid: Some("w1".into()), ..Default::default() },
            claim: None,
            target: batch::BatchExecutionTarget::Cmd { shell: "true".into() },
            node_uuid: None,
            agent_uuid: None,
            worktree_uuid: None,
            attempt: None,
        }],
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: 1000,
    };
    let err = check_static_for_gate(
        &input,
        Path::new("/var/tmp"),
        crate::orchestration::roles::Role::Planner,
        Some(crate::orchestration::roles::WorkRole::Planner),
    )
    .unwrap_err();
    assert_eq!(err.kind, "invalid_params");
    assert!(err.message.contains("item:0") && err.message.contains("cwd"), "{}", err.message);
}

#[test]
fn idle_to_target_uses_idle_agent_write_scope_when_no_run_scope_exists() {
    let mut base_store = CoreStore::empty();
    base_store
        .insert_agent(AgentRow {
            agent_uuid: "a-target".into(),
            handle: "worker-1".into(),
            display_name: "worker-1".into(),
            revision: 0,
            state: AgentState::Idle,
            parent_agent_uuid: None,
            worktree_uuid: Some("w1".into()),
            node_queue: vec![],
            inbox: vec![],
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        })
        .unwrap();
    let input = BatchCommitInput {
        batch_id: "batch-idle-scope".into(),
        scope: BatchScopeKey::new("core", "store", "req-idle-scope"),
        repo_id: "repo".into(),
        changes: Vec::new(),
        defaults: BatchDefaults { role: Some("executor".into()), program: Some("true".into()), ..Default::default() },
        items: vec![BatchCommitItem {
            task: None,
            overrides: BatchItemOverride { prompt: Some("follow up".into()), ..Default::default() },
            claim: Some(ClaimSnapshot {
                scope: crate::orchestration::run::ClaimScope::Proven,
                files: vec!["docs/a.md".into()],
                resources: Vec::new(),
                position: None,
            }),
            target: batch::BatchExecutionTarget::To { handle: "worker-1".into() },
            node_uuid: None,
            agent_uuid: None,
            worktree_uuid: None,
            attempt: None,
        }],
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: 1000,
    };
    let mut reg = crate::terminals::Registry::default();
    bind_test_label(&mut base_store, &mut reg, "a-target", "worker-1");
    let mut prepared = PreparedBatch { input, graphs: BTreeMap::new() };
    let mut snapshot = DispatchSnapshot { core: base_store };
    let (items, transactions) = stage_entities(
        &mut snapshot,
        &reg,
        &mut prepared,
        &BTreeMap::new(),
        &BTreeMap::new(),
        Some("t1"),
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(items.is_empty());
    let before = snapshot.core.state().clone();
    let sample = Ok(Sample {
        host: None,
        load1: 0.1,
        load5: 0.1,
        cpus: 8,
        available_bytes: 16 << 30,
        cpu_free_percent: 100,
        live_run_terminals: Some(0),
        sampled_ms: 1000,
    });
    let facts = Facts {
        now_ms: 1000,
        startup_reconciled: true,
        idle_agents: vec![admission::IdleAgentFact {
            agent_uuid: "a-target".into(),
            worktree_uuid: "w1".into(),
            holder_agent_uuid: None,
            write_scope: crate::orchestration::authority::WriteScope::Patterns(vec!["crates/**".into()]),
        }],
        ..Default::default()
    };
    let context = AdmissionContext {
        targets: &[],
        facts: &facts,
        holdings: &[],
        scope: None,
        sample: &sample,
        items: &items,
        transactions: &transactions,
    };
    let err = with_lock(|| admit(&mut snapshot, &prepared, &context, |_| panic!("refusal must not persist")))
        .expect_err("idle to target must be checked against its write scope");
    assert_eq!(err.kind, "write_scope_out_of_scope");
    assert!(err.message.contains("docs/a.md"), "{}", err.message);
    assert_eq!(snapshot.core.state(), &before);
    assert!(snapshot.core.state().batches.is_empty());
    assert!(snapshot.core.state().agents["a-target"].node_queue.is_empty());
}

#[test]
fn concurrent_same_key_commits_once_and_reports_in_progress() {
    let (prepared, snapshot, items, transactions, targets, facts, sample) = fixture();
    let snapshot = Arc::new(Mutex::new(snapshot));
    let commits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    std::thread::scope(|threads| {
        for _ in 0..2 {
            let snapshot = Arc::clone(&snapshot);
            let commits = Arc::clone(&commits);
            let (prepared, items, transactions, targets, facts, sample) =
                (&prepared, &items, &transactions, &targets, &facts, &sample);
            threads.spawn(move || {
                let context =
                    AdmissionContext { targets, facts, holdings: &[], scope: None, sample, items, transactions };
                let mut guard = snapshot.lock().unwrap();
                with_lock(|| {
                    admit(&mut guard, prepared, &context, |_| {
                        commits.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        Ok(())
                    })
                })
                .unwrap()
            });
        }
    });
    assert_eq!(commits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        snapshot.lock().unwrap().core.state().batches.get(&prepared.input.scope).unwrap().status,
        BatchStatus::InProgress
    );
    let context = AdmissionContext {
        targets: &targets,
        facts: &facts,
        holdings: &[],
        scope: None,
        sample: &sample,
        items: &items,
        transactions: &transactions,
    };
    assert!(matches!(
        with_lock(|| admit(&mut snapshot.lock().unwrap(), &prepared, &context, |_| panic!("replay"))).unwrap(),
        CommitOutcome::InProgress(_)
    ));
}

fn test_core() -> (Arc<Core>, PathBuf) {
    let root = crate::test_tmp().join(format!("hc-batch-dispatch-{}", crate::platform::random_hex()));
    let paths = Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        state: root.join("state"),
        config: root.join("config.toml"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
    };
    paths.create_dirs().unwrap();
    let (mut core, root) = (Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).unwrap(), root);
    std::fs::write(root.join("holder-blocked"), b"x").unwrap();
    Arc::get_mut(&mut core).unwrap().paths.holder_socket = root.join("holder-blocked/holder.sock");
    (core, root)
}

fn launch_params() -> RunParams {
    RunParams {
        argv: vec!["true".into()],
        line: None,
        prompt: None,
        size: None,
        display: None,
        name: Some("worker-test".into()),
        cwd: Some("/var/tmp".into()),
        on: None,
        env: BTreeMap::new(),
        labels: Vec::new(),
        parent: None,
        no_parent: true,
        no_notify: true,
        outlive_parent: true,
        rm: false,
        keep: true,
        wait: false,
        bg: true,
        timeout: None,
        caller: None,
    }
}

fn workspace(uuid: &str) -> WorkspaceRecord {
    WorkspaceRecord {
        workspace_id: uuid.into(),
        generation: 1,
        repo_id: "repo".into(),
        path: "/var/tmp".into(),
        branch: format!("branch-{uuid}"),
        created_ms: 1,
        common_dir: "/var/tmp/.git".into(),
        name: uuid.into(),
    }
}

#[tokio::test]
async fn async_start_item_keeps_sibling_and_never_redispatches() {
    let (prepared, mut snapshot, items, transactions, targets, facts, sample) = fixture();
    let context = AdmissionContext {
        targets: &targets,
        facts: &facts,
        holdings: &[],
        scope: None,
        sample: &sample,
        items: &items,
        transactions: &transactions,
    };
    with_lock(|| admit(&mut snapshot, &prepared, &context, |_| Ok(()))).unwrap();
    let (core, root) = test_core();
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    {
        let mut st = core.lock();
        st.orchestration.core = snapshot.core.clone();
        st.orchestration
            .core
            .tx_dispatch_start(DispatchStartTx {
                node_uuid: "n1".into(),
                expected_node_revision: 1,
                agent_uuid: "a1".into(),
                expected_agent_revision: 1,
                admission_id: "adm1".into(),
            })
            .unwrap();
        st.orchestration.core.tx_batch_launch_intent(&prepared.input.scope, "n1", Some("a1"), 1, "t100", 1001).unwrap();
        st.orchestration
            .core
            .tx_batch_launch_finish(&prepared.input.scope, "n1", BatchItemState::Started, Some(1), None, 1002)
            .unwrap();
        st.orchestration.save_core_state().unwrap();
    }
    let tx2 = DispatchStartTx {
        node_uuid: "n2".into(),
        expected_node_revision: 1,
        agent_uuid: "a2".into(),
        expected_agent_revision: 1,
        admission_id: "adm2".into(),
    };
    let now = crate::runtime::now_ms();
    let record =
        start_item(&call, &prepared.input.scope, "n2", tx2.clone(), launch_params(), RoleCarrier::default(), None, now)
            .await
            .unwrap();
    assert_eq!(record.status, BatchStatus::Partial);
    assert_eq!(record.items[0].state, BatchItemState::Started);
    assert_eq!(record.items[1].state, BatchItemState::Failed);
    assert_eq!(record.items[1].stage.as_deref(), Some("external_start"));
    assert!(record.items[1].reserved_terminal_id.is_some());
    {
        let st = core.lock();
        let state = st.orchestration.core.state();
        assert_eq!(state.worktree_bindings.get("w1").map(String::as_str), Some("a1"));
        assert!(!state.worktree_bindings.contains_key("w2"));
        assert_eq!(state.nodes["n2"].state, NodeState::Ready);
        assert!(state.nodes["n2"].queue_reservation.is_none());
        assert_eq!(state.agents["a2"].state, AgentState::Idle);
        assert!(state.agents["a2"].node_queue.is_empty());
        assert!(state.agents["a2"].worktree_uuid.is_none());
    }
    let next_terminal = core.lock().reg.next_id;
    let retried =
        start_item(&call, &prepared.input.scope, "n2", tx2, launch_params(), RoleCarrier::default(), None, now + 1)
            .await
            .unwrap();
    assert_eq!(retried, record);
    assert_eq!(core.lock().reg.next_id, next_terminal);
    drop(call);
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn record_failed_launch_audits_pending_keeps_sibling_and_preserves_unknown() {
    let (prepared, mut snapshot, items, transactions, targets, facts, sample) = fixture();
    let context = AdmissionContext {
        targets: &targets,
        facts: &facts,
        holdings: &[],
        scope: None,
        sample: &sample,
        items: &items,
        transactions: &transactions,
    };
    with_lock(|| admit(&mut snapshot, &prepared, &context, |_| Ok(()))).unwrap();
    let (core, root) = test_core();
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    {
        let mut st = core.lock();
        st.orchestration.core = snapshot.core.clone();
        st.orchestration
            .core
            .tx_dispatch_start(DispatchStartTx {
                node_uuid: "n1".into(),
                expected_node_revision: 1,
                agent_uuid: "a1".into(),
                expected_agent_revision: 1,
                admission_id: "adm1".into(),
            })
            .unwrap();
        st.orchestration.core.tx_batch_launch_intent(&prepared.input.scope, "n1", Some("a1"), 1, "t100", 1001).unwrap();
        st.orchestration
            .core
            .tx_batch_launch_finish(&prepared.input.scope, "n1", BatchItemState::Started, Some(1), None, 1002)
            .unwrap();
        st.orchestration.save_core_state().unwrap();
    }

    let record = record_failed_launch(&call, &prepared.input.scope, "n2", "launch_prepare", "role mount failed".into(), 1003)
        .unwrap();
    assert_eq!(record.status, BatchStatus::Partial);
    assert_eq!(record.items[0].state, BatchItemState::Started);
    assert_eq!(record.items[1].state, BatchItemState::Failed);
    assert_eq!(record.items[1].stage.as_deref(), Some("launch_prepare"));
    assert_eq!(record.items[1].reason.as_deref(), Some("role mount failed"));
    assert_eq!(record.items[1].attempt, Some(0));
    {
        let st = core.lock();
        let state = st.orchestration.core.state();
        assert_eq!(state.worktree_bindings.get("w1").map(String::as_str), Some("a1"));
        assert!(!state.worktree_bindings.contains_key("w2"));
        assert!(state.nodes["n2"].queue_reservation.is_none());
        assert!(state.agents["a2"].node_queue.is_empty());
        assert!(state.agents["a2"].worktree_uuid.is_none());
    }

    // An unknown launch keeps its reservation and binding untouched.
    let (prepared_u, mut snapshot_u, items_u, transactions_u, targets_u, facts_u, sample_u) = fixture();
    let context_u = AdmissionContext {
        targets: &targets_u,
        facts: &facts_u,
        holdings: &[],
        scope: None,
        sample: &sample_u,
        items: &items_u,
        transactions: &transactions_u,
    };
    with_lock(|| admit(&mut snapshot_u, &prepared_u, &context_u, |_| Ok(()))).unwrap();
    {
        let mut st = core.lock();
        st.orchestration.core = snapshot_u.core.clone();
        st.orchestration.core.tx_batch_launch_intent(&prepared_u.input.scope, "n1", Some("a1"), 1, "t101", 2001).unwrap();
    }
    assert!(record_failed_launch(&call, &prepared_u.input.scope, "n1", "launch_prepare", "late err".into(), 2002).is_err());
    {
        let st = core.lock();
        let state = st.orchestration.core.state();
        let rec = state.batches.get(&prepared_u.input.scope).unwrap();
        assert_eq!(rec.items[0].state, BatchItemState::Unknown);
        assert!(state.nodes["n1"].queue_reservation.is_some());
        assert_eq!(state.worktree_bindings.get("w1").map(String::as_str), Some("a1"));
    }

    drop(call);
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn processor_stages_entities_commits_once_and_replays_without_side_effects() {
    let (mut prepared, _snapshot, _items, _transactions, _targets, _facts, _sample) = fixture();
    let (core, root) = test_core();
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    let request = BatchDispatchRequest {
        input: prepared.input.clone(),
        checkout: PathBuf::from("/var/tmp"),
        auto_register: false,
        caller: Role::Planner,
        caller_work_role: Some(crate::orchestration::roles::WorkRole::Planner),
        caller_terminal: Some("t1".into()),
        claims: BTreeMap::new(),
        forks: BTreeMap::new(),
        verifier_bindings: BTreeMap::new(),
        window: None,
    };
    let now = crate::runtime::now_ms();
    let sample = Ok(Sample {
        host: None,
        load1: 0.1,
        load5: 0.1,
        cpus: 8,
        available_bytes: 16 << 30,
        cpu_free_percent: 100,
        live_run_terminals: Some(0),
        sampled_ms: now,
    });
    let missing = dispatch_prepared_with_sample(&call, &mut prepared, &request, None, now, sample.clone()).await;
    assert_eq!(missing.unwrap_err().kind, "invalid_params");
    {
        let st = core.lock();
        assert!(st.orchestration.core.state().nodes.is_empty());
        assert!(st.orchestration.core.state().agents.is_empty());
        assert!(st.orchestration.core.state().batches.is_empty());
        assert!(st.orchestration.core.state().handle_seq.is_empty());
    }
    {
        let mut st = core.lock();
        st.orchestration.workspaces.workspaces.insert("w1".into(), workspace("w1"));
        st.orchestration.workspaces.workspaces.insert("w2".into(), workspace("w2"));
    }
    let committed =
        dispatch_prepared_with_sample(&call, &mut prepared, &request, None, now, sample.clone()).await.unwrap();
    let CommitOutcome::Committed(record) = committed else {
        panic!("expected committed outcome, got {committed:?}");
    };
    assert_eq!(record.status, BatchStatus::Failed);
    assert_eq!(record.items.len(), 2);
    assert!(record.items.iter().all(|item| item.state == BatchItemState::Failed));
    assert!(record.items.iter().all(|item| item.reserved_terminal_id.is_some()));
    let node_ids: BTreeSet<String> = record.items.iter().filter_map(|item| item.node_uuid.clone()).collect();
    let agent_ids: BTreeSet<String> = record.items.iter().filter_map(|item| item.agent_uuid.clone()).collect();
    assert_eq!(node_ids.len(), 2);
    assert_eq!(agent_ids.len(), 2);
    {
        let st = core.lock();
        assert!(
            st.orchestration.core.state().runs.values().all(|run| run.parent_terminal.as_deref() == Some("t1")),
            "batch dispatch must retain the authenticated caller across attempt promotion"
        );
    }
    let next_terminal = core.lock().reg.next_id;
    let live_before = {
        let st = core.lock();
        (
            st.orchestration.core.state().nodes.len(),
            st.orchestration.core.state().agents.len(),
            st.orchestration.core.state().handle_seq.clone(),
        )
    };
    assert_eq!(live_before.0, 2);
    assert_eq!(live_before.1, 2);
    let replayed =
        dispatch_prepared_with_sample(&call, &mut prepared, &request, None, now, sample.clone()).await.unwrap();
    assert!(matches!(replayed, CommitOutcome::Replayed(_)));
    {
        let mut st = core.lock();
        assert_eq!(st.orchestration.core.state().nodes.len(), 2);
        assert_eq!(st.orchestration.core.state().agents.len(), 2);
        assert_eq!(st.orchestration.core.state().handle_seq, live_before.2);
        assert_eq!(st.reg.next_id, next_terminal);
        st.orchestration.core.state_mut().batches.get_mut(&prepared.input.scope).unwrap().status =
            BatchStatus::InProgress;
        st.orchestration.workspaces.workspaces.remove("w1");
    }
    let in_progress = dispatch_prepared_with_sample(&call, &mut prepared, &request, None, now, sample).await.unwrap();
    assert!(matches!(in_progress, CommitOutcome::InProgress(_)));
    {
        let st = core.lock();
        assert_eq!(st.orchestration.core.state().nodes.len(), 2);
        assert_eq!(st.orchestration.core.state().agents.len(), 2);
        assert_eq!(st.orchestration.core.state().handle_seq, live_before.2);
    }
    drop(call);
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn managed_launch_keeps_program_and_prompt_without_a_parent_return_hint() {
    let (argv, line, prompt) = result_launch(Some("pi --model test"), Some("do the work"), false);
    assert!(argv.is_empty(), "ordinary managed launches remain shell lines");
    assert_eq!(line.as_deref(), Some("pi --model test"));
    assert_eq!(prompt.as_deref(), Some("do the work"));

    let (argv, line, prompt) = result_launch(Some("pi --model test"), Some("do the work"), true);
    assert_eq!(argv, vec!["pi".to_string(), "--model".to_string(), "test".to_string()]);
    assert!(line.is_none());
    assert_eq!(prompt.as_deref(), Some("do the work"));
}

#[test]
fn promptless_launch_does_not_inject_first_message() {
    let (argv, line, prompt) = result_launch(Some("sh -c 'exit 0'"), None, false);
    assert!(argv.is_empty());
    assert_eq!(line.as_deref(), Some("sh -c 'exit 0'"));
    assert!(prompt.is_none(), "promptless shell launches must not trigger first_message: {prompt:?}");
}

#[test]
fn batch_admission_facts_receive_the_experimental_reuse_switch() {
    let mut facts = Facts::default();
    super::super::delegate::apply_reuse_idle_switch(&mut facts, false);
    assert!(!facts.reuse_idle_agent_by_write_scope, "default off");
    super::super::delegate::apply_reuse_idle_switch(&mut facts, true);
    assert!(facts.reuse_idle_agent_by_write_scope, "true reaches Facts");
}

#[test]
fn missing_program_error_carries_single_line_actionable_hint() {
    let err = missing_program_error("direct:leaf-a");
    assert_eq!(err.kind, "invalid_params");
    assert!(err.message.contains("direct:leaf-a"), "{}", err.message);
    assert!(!err.hint.is_empty() && !err.hint.contains('\n'), "{}", err.hint);
    for token in ["--harness codex", "--harness pi", "-- <command...>", "--default-program", "overrides.program"] {
        assert!(err.hint.contains(token), "hint missing {token:?}: {}", err.hint);
    }
}

#[test]
fn to_target_reuses_agent_serializes_queue_and_rejects_mismatched_worktree() {
    let mut store = CoreStore::empty();
    store
        .insert_agent(AgentRow {
            agent_uuid: "a-target".into(),
            handle: "worker-1".into(),
            display_name: "worker-1".into(),
            revision: 0,
            state: AgentState::Idle,
            parent_agent_uuid: None,
            worktree_uuid: Some("w1".into()),
            node_queue: vec![],
            inbox: vec![],
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        })
        .unwrap();
    let input = BatchCommitInput {
        batch_id: "batch-to".into(),
        scope: BatchScopeKey::new("core", "store", "req-to"),
        repo_id: "repo".into(),
        changes: Vec::new(),
        defaults: BatchDefaults { role: Some("executor".into()), program: Some("true".into()), ..Default::default() },
        items: (1..=2)
            .map(|i| BatchCommitItem {
                task: None,
                overrides: BatchItemOverride { prompt: Some(format!("step {i}")), ..Default::default() },
                claim: None,
                target: batch::BatchExecutionTarget::To { handle: "worker-1".into() },
                node_uuid: None,
                agent_uuid: None,
                worktree_uuid: None,
                attempt: None,
            })
            .collect(),
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: 1000,
    };
    let mut reg = crate::terminals::Registry::default();
    bind_test_label(&mut store, &mut reg, "a-target", "worker-1");
    let mut prepared = PreparedBatch { input, graphs: BTreeMap::new() };
    let mut snapshot = DispatchSnapshot { core: store };
    let (items, transactions) = stage_entities(
        &mut snapshot,
        &reg,
        &mut prepared,
        &BTreeMap::new(),
        &BTreeMap::new(),
        None,
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(items.is_empty());
    assert_eq!(transactions.len(), 2);
    assert_eq!(snapshot.core.state().agents.len(), 1, "to must not create new agents");

    let facts = Facts { now_ms: 1000, startup_reconciled: true, ..Default::default() };
    let sample = Ok(Sample {
        host: None,
        load1: 0.1,
        load5: 0.1,
        cpus: 8,
        available_bytes: 16 << 30,
        cpu_free_percent: 100,
        live_run_terminals: Some(0),
        sampled_ms: 1000,
    });
    let context = AdmissionContext {
        targets: &[],
        facts: &facts,
        holdings: &[],
        scope: None,
        sample: &sample,
        items: &items,
        transactions: &transactions,
    };
    with_lock(|| admit(&mut snapshot, &prepared, &context, |_| Ok(()))).unwrap();

    let queued = &snapshot.core.state().agents["a-target"].node_queue;
    assert_eq!(queued.len(), 2);
    assert_eq!(queued[0].admission_id, "batch:batch-to:0");
    assert_eq!(queued[1].admission_id, "batch:batch-to:1");
    assert!(snapshot.core.state().nodes[&queued[0].node_uuid].queue_reservation.is_some());
    assert!(snapshot.core.state().nodes[&queued[1].node_uuid].queue_reservation.is_some());
    let first_node = queued[0].node_uuid.clone();
    let record = snapshot.core.state().batches.get(&prepared.input.scope).unwrap();
    assert_eq!(record.items[0].worktree_uuid.as_deref(), Some("w1"));
    snapshot
        .core
        .tx_batch_launch_intent(&prepared.input.scope, &first_node, Some("a-target"), 0, "t100", 1001)
        .unwrap();

    let mismatch = validate_reused_worktree(&snapshot.core, "a-target", "w2", "adm-mismatch").unwrap_err();
    assert_eq!(mismatch.kind, "precondition_unmet");
    assert!(mismatch.message.contains("w1") && mismatch.message.contains("w2"));
}

#[test]
fn to_target_without_bound_worktree_refuses_without_creating_a_node() {
    let mut store = CoreStore::empty();
    store
        .insert_agent(AgentRow {
            agent_uuid: "a-target".into(),
            handle: "worker-1".into(),
            display_name: "worker-1".into(),
            revision: 0,
            state: AgentState::Idle,
            parent_agent_uuid: None,
            worktree_uuid: None,
            node_queue: vec![],
            inbox: vec![],
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        })
        .unwrap();
    let input = BatchCommitInput {
        batch_id: "batch-to-unbound".into(),
        scope: BatchScopeKey::new("core", "store", "req-to-unbound"),
        repo_id: "repo".into(),
        changes: Vec::new(),
        defaults: BatchDefaults { role: Some("executor".into()), program: Some("true".into()), ..Default::default() },
        items: vec![BatchCommitItem {
            task: None,
            overrides: BatchItemOverride {
                prompt: Some("reuse me".into()),
                worktree_uuid: Some("w1".into()),
                ..Default::default()
            },
            claim: None,
            target: batch::BatchExecutionTarget::To { handle: "worker-1".into() },
            node_uuid: None,
            agent_uuid: None,
            worktree_uuid: None,
            attempt: None,
        }],
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: 1000,
    };
    let mut reg = crate::terminals::Registry::default();
    bind_test_label(&mut store, &mut reg, "a-target", "worker-1");
    let mut prepared = PreparedBatch { input, graphs: BTreeMap::new() };
    let mut snapshot = DispatchSnapshot { core: store };
    let err = stage_entities(
        &mut snapshot,
        &reg,
        &mut prepared,
        &BTreeMap::new(),
        &BTreeMap::new(),
        None,
        &BTreeMap::new(),
    )
    .unwrap_err();
    assert_eq!(err.kind, "precondition_unmet");
    assert!(err.message.contains("no bound worktree"), "{}", err.message);
    assert!(snapshot.core.state().nodes.is_empty());
    assert!(snapshot.core.runs().is_empty());
}

#[test]
fn to_launch_failure_keeps_reused_worktree_lease_and_releases_queue_head() {
    let mut store = CoreStore::empty();
    store
        .insert_agent(AgentRow {
            agent_uuid: "a-target".into(),
            handle: "worker-1".into(),
            display_name: "worker-1".into(),
            revision: 0,
            state: AgentState::Idle,
            parent_agent_uuid: None,
            worktree_uuid: Some("w1".into()),
            node_queue: vec![],
            inbox: vec![],
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        })
        .unwrap();
    let input = BatchCommitInput {
        batch_id: "batch-to-failed-launch".into(),
        scope: BatchScopeKey::new("core", "store", "req-to-failed-launch"),
        repo_id: "repo".into(),
        changes: Vec::new(),
        defaults: BatchDefaults { role: Some("executor".into()), program: Some("true".into()), ..Default::default() },
        items: (0..2)
            .map(|index| BatchCommitItem {
                task: None,
                overrides: BatchItemOverride { prompt: Some(format!("step {index}")), ..Default::default() },
                claim: None,
                target: batch::BatchExecutionTarget::To { handle: "worker-1".into() },
                node_uuid: None,
                agent_uuid: None,
                worktree_uuid: None,
                attempt: None,
            })
            .collect(),
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: 1000,
    };
    let mut reg = crate::terminals::Registry::default();
    bind_test_label(&mut store, &mut reg, "a-target", "worker-1");
    let mut prepared = PreparedBatch { input, graphs: BTreeMap::new() };
    let mut snapshot = DispatchSnapshot { core: store };
    let (items, transactions) = stage_entities(
        &mut snapshot,
        &reg,
        &mut prepared,
        &BTreeMap::new(),
        &BTreeMap::new(),
        None,
        &BTreeMap::new(),
    )
    .unwrap();
    let facts = Facts { now_ms: 1000, startup_reconciled: true, ..Default::default() };
    let sample = Ok(Sample {
        host: None,
        load1: 0.1,
        load5: 0.1,
        cpus: 8,
        available_bytes: 16 << 30,
        cpu_free_percent: 100,
        live_run_terminals: Some(0),
        sampled_ms: 1000,
    });
    let context = AdmissionContext {
        targets: &[],
        facts: &facts,
        holdings: &[],
        scope: None,
        sample: &sample,
        items: &items,
        transactions: &transactions,
    };
    with_lock(|| admit(&mut snapshot, &prepared, &context, |_| Ok(()))).unwrap();

    let scope = prepared.input.scope.clone();
    let first = snapshot.core.state().agents["a-target"].node_queue[0].clone();
    let second = snapshot.core.state().agents["a-target"].node_queue[1].clone();
    let node_revision = snapshot.core.state().nodes[&first.node_uuid].revision;
    let agent_revision = snapshot.core.state().agents["a-target"].revision;
    snapshot
        .core
        .tx_dispatch_start(DispatchStartTx {
            node_uuid: first.node_uuid.clone(),
            expected_node_revision: node_revision,
            agent_uuid: "a-target".into(),
            expected_agent_revision: agent_revision,
            admission_id: first.admission_id.clone(),
        })
        .unwrap();
    let record = snapshot
        .core
        .tx_batch_launch_finish(
            &scope,
            &first.node_uuid,
            BatchItemState::Failed,
            Some(1),
            Some("spawn failed".into()),
            1002,
        )
        .unwrap();
    assert_eq!(record.items[0].state, BatchItemState::Failed);
    assert_eq!(record.items[1].state, BatchItemState::Pending);
    let state = snapshot.core.state();
    assert_eq!(state.nodes[&first.node_uuid].state, NodeState::Ready);
    assert_eq!(state.agents["a-target"].state, AgentState::Idle);
    assert_eq!(state.agents["a-target"].worktree_uuid.as_deref(), Some("w1"));
    assert_eq!(state.worktree_bindings.get("w1").map(String::as_str), Some("a-target"));
    assert_eq!(state.agents["a-target"].node_queue.len(), 1);
    assert_eq!(state.agents["a-target"].node_queue[0].node_uuid, second.node_uuid);
}

#[tokio::test]
async fn queued_to_promotion_drains_pending_heads_after_synchronous_launch_failures() {
    let (core, root) = test_core();
    let scope = BatchScopeKey::new("core", "store", "req-promote-failures");
    let node_uuids = ["n-to-1", "n-to-2", "n-to-3"];
    {
        let mut st = core.lock();
        let mut missing_worktree = workspace("w1");
        missing_worktree.path = root.join("missing-worktree").display().to_string();
        st.orchestration.workspaces.workspaces.insert("w1".into(), missing_worktree);
        st.orchestration.workspaces.workspaces.insert("w2".into(), workspace("w2"));
        st.orchestration
            .core
            .insert_agent(AgentRow {
                agent_uuid: "a-target".into(),
                handle: "worker-1".into(),
                display_name: "worker-1".into(),
                revision: 0,
                state: AgentState::Idle,
                parent_agent_uuid: None,
                worktree_uuid: Some("w2".into()),
                node_queue: vec![],
                inbox: vec![],
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: EnforcementState::Disabled,
                window_mode: AgentWindowMode::Visible,
                terminal_address: None,
                session: None,
            })
            .unwrap();
        for node_uuid in node_uuids {
            st.orchestration
                .core
                .insert_node(NodeRow {
                    node_uuid: node_uuid.into(),
                    handle: format!("handle-{node_uuid}"),
                    node_kind: crate::orchestration::core_sm::NodeKind::Prompt,
                    title: "queued prompt".into(),
                    summary: "queued prompt".into(),
                    revision: 0,
                    state: NodeState::Ready,
                    attempt: 0,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: BTreeSet::new(),
                    deterministic_receipt: None,
                    decision_cursor: None,
                })
                .unwrap();
        }
        st.orchestration
            .core
            .state_mut()
            .worktree_bindings
            .insert("w1".into(), "a-target".into());
        st.orchestration
            .core
            .state_mut()
            .batches
            .commit(&BatchCommitInput {
                batch_id: "batch-promote-failures".into(),
                scope: scope.clone(),
                repo_id: "repo".into(),
                changes: Vec::new(),
                defaults: BatchDefaults {
                    role: Some("executor".into()),
                    program: Some("true".into()),
                    ..Default::default()
                },
                items: node_uuids
                    .iter()
                    .enumerate()
                    .map(|(index, node_uuid)| BatchCommitItem {
                        task: None,
                        overrides: BatchItemOverride {
                            prompt: Some(format!("queued step {index}")),
                            worktree_uuid: Some("w1".into()),
                            ..Default::default()
                        },
                        claim: None,
                        target: batch::BatchExecutionTarget::To { handle: "worker-1".into() },
                        node_uuid: Some((*node_uuid).into()),
                        agent_uuid: Some("a-target".into()),
                        worktree_uuid: None,
                        attempt: Some(0),
                    })
                    .collect(),
                source_sha256: BTreeMap::new(),
                scope_digest: None,
                now_ms: 1000,
            })
            .unwrap();
        for (index, node_uuid) in node_uuids.iter().enumerate() {
            let admission_id = format!("batch:batch-promote-failures:{index}");
            if let Some(node) = st.orchestration.core.state_mut().nodes.get_mut(*node_uuid) {
                node.queue_reservation = Some(crate::orchestration::core_sm::QueueReservation {
                    agent_uuid: "a-target".into(),
                    admission_id: admission_id.clone(),
                });
            }
            let agent = st.orchestration.core.state_mut().agents.get_mut("a-target").unwrap();
            agent.node_queue.push(crate::orchestration::core_sm::QueueEntry {
                node_uuid: (*node_uuid).into(),
                admission_id,
                expected_attempt: 0,
            });
        }
        st.orchestration.save_core_state().unwrap();
    }

    promote_queued_node(core.clone(), scope.clone(), "a-target".into()).await;

    let st = core.lock();
    assert!(st.orchestration.core.state().agents["a-target"].node_queue.is_empty());
    let record = st.orchestration.core.state().batches.get(&scope).unwrap();
    assert!(record.items.iter().all(|item| item.state == BatchItemState::Failed), "{record:?}");
    drop(st);
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn cmd_and_to_write_domain_guards_block_conflicting_writers_and_allow_same_to_queue() {
    let mut st = crate::runtime::State::default();
    st.orchestration.core = CoreStore::empty();
    for (uuid, handle, state, wt) in [
        ("a1", "worker-1", AgentState::Idle, "w1"),
        ("a2", "worker-2", AgentState::Active, "w2"),
    ] {
        st.orchestration
            .core
            .insert_agent(AgentRow {
                agent_uuid: uuid.into(),
                handle: handle.into(),
                display_name: handle.into(),
                revision: 0,
                state,
                parent_agent_uuid: None,
                worktree_uuid: Some(wt.into()),
                node_queue: vec![],
                inbox: vec![],
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: EnforcementState::Disabled,
                window_mode: AgentWindowMode::Visible,
                terminal_address: None,
                session: None,
            })
            .unwrap();
    }
    bind_test_label(&mut st.orchestration.core, &mut st.reg, "a1", "worker-1");
    bind_test_label(&mut st.orchestration.core, &mut st.reg, "a2", "worker-2");
    st.orchestration.core.state_mut().worktree_bindings.insert("w2".into(), "a2".into());
    assert_eq!(validate_cmd_target(&st.orchestration.core, Some("w2"), None, "adm-cmd").unwrap_err().kind, "precondition_unmet");
    assert_eq!(
        validate_reused_worktree(&st.orchestration.core, "a1", "w2", "adm-other").unwrap_err().kind,
        "precondition_unmet"
    );

    let shared_claim = ClaimSnapshot {
        scope: crate::orchestration::run::ClaimScope::Proven,
        files: vec!["src/a.rs".into()],
        resources: Vec::new(),
        position: None,
    };
    let same_to_input = BatchCommitInput {
        batch_id: "batch-same-to".into(),
        scope: BatchScopeKey::new("core", "store", "req-same-to"),
        repo_id: "repo".into(),
        changes: Vec::new(),
        defaults: BatchDefaults { role: Some("executor".into()), program: Some("true".into()), ..Default::default() },
        items: (0..2)
            .map(|i| BatchCommitItem {
                task: None,
                overrides: BatchItemOverride { prompt: Some(format!("step {i}")), ..Default::default() },
                claim: Some(shared_claim.clone()),
                target: batch::BatchExecutionTarget::To { handle: "worker-1".into() },
                node_uuid: None,
                agent_uuid: None,
                worktree_uuid: None,
                attempt: None,
            })
            .collect(),
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: 1000,
    };
    let norm_same = batch::compute_content_fingerprint(&same_to_input.fingerprint_input()).unwrap();
    validate_target_write_domains(&st, &norm_same, &same_to_input).unwrap();

    let mut diff_targets = same_to_input;
    diff_targets.items[1].target = batch::BatchExecutionTarget::To { handle: "worker-2".into() };
    let norm_diff = batch::compute_content_fingerprint(&diff_targets.fingerprint_input()).unwrap();
    assert_eq!(
        validate_target_write_domains(&st, &norm_diff, &diff_targets).unwrap_err().kind,
        "precondition_unmet"
    );
}

#[test]
fn to_item_write_scope_out_of_scope_refuses_and_in_scope_commits() {
    let mut base_store = CoreStore::empty();
    base_store
        .insert_agent(AgentRow {
            agent_uuid: "a-target".into(),
            handle: "worker-1".into(),
            display_name: "worker-1".into(),
            revision: 0,
            state: AgentState::Active,
            parent_agent_uuid: None,
            worktree_uuid: Some("w1".into()),
            node_queue: vec![],
            inbox: vec![],
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        })
        .unwrap();
    let mut reg = crate::terminals::Registry::default();
    bind_test_label(&mut base_store, &mut reg, "a-target", "worker-1");
    let make_to_prepared = |batch_id: &str,
                            req_id: &str,
                            task: Option<BatchTaskIdentity>,
                            claim: Option<ClaimSnapshot>,
                            graphs: Graphs|
     -> PreparedBatch {
        let has_openspec = matches!(task, Some(BatchTaskIdentity::OpenSpec { .. }));
        let input = BatchCommitInput {
            batch_id: batch_id.into(),
            scope: BatchScopeKey::new("core", "store", req_id),
            repo_id: "repo".into(),
            changes: if has_openspec { vec!["change".into()] } else { Vec::new() },
            defaults: BatchDefaults {
                role: Some("executor".into()),
                program: Some("true".into()),
                ..Default::default()
            },
            items: vec![BatchCommitItem {
                task,
                overrides: BatchItemOverride { prompt: Some("follow up".into()), ..Default::default() },
                claim,
                target: batch::BatchExecutionTarget::To { handle: "worker-1".into() },
                node_uuid: None,
                agent_uuid: None,
                worktree_uuid: None,
                attempt: None,
            }],
            source_sha256: if has_openspec {
                BTreeMap::from([("change".into(), "abc".into())])
            } else {
                BTreeMap::new()
            },
            scope_digest: None,
            now_ms: 1000,
        };
        PreparedBatch { input, graphs }
    };
    let sample = Ok(Sample {
        host: None,
        load1: 0.1,
        load5: 0.1,
        cpus: 8,
        available_bytes: 16 << 30,
        cpu_free_percent: 100,
        live_run_terminals: Some(0),
        sampled_ms: 1000,
    });
    let facts = Facts {
        now_ms: 1000,
        startup_reconciled: true,
        agent_scopes: BTreeMap::from([(
            "a-target".into(),
            crate::orchestration::authority::WriteScope::Patterns(vec!["crates/**".into()]),
        )]),
        ..Default::default()
    };

    let mut snapshot = DispatchSnapshot { core: base_store.clone() };
    let mut prepared = make_to_prepared(
        "batch-to-claim-oos",
        "req-to-claim-oos",
        None,
        Some(ClaimSnapshot {
            scope: crate::orchestration::run::ClaimScope::Proven,
            files: vec!["docs/a.md".into()],
            resources: Vec::new(),
            position: None,
        }),
        BTreeMap::new(),
    );
    let (items, transactions) = stage_entities(
        &mut snapshot,
        &reg,
        &mut prepared,
        &BTreeMap::new(),
        &BTreeMap::new(),
        Some("t1"),
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(items.is_empty());
    let before = snapshot.core.state().clone();
    let context = AdmissionContext {
        targets: &[],
        facts: &facts,
        holdings: &[],
        scope: None,
        sample: &sample,
        items: &items,
        transactions: &transactions,
    };
    let err = with_lock(|| admit(&mut snapshot, &prepared, &context, |_| panic!("refusal must not persist")))
        .expect_err("out-of-scope explicit claim on to item must be refused");
    assert_eq!(err.kind, "write_scope_out_of_scope");
    assert!(err.message.contains("docs/a.md"), "{}", err.message);
    assert_eq!(snapshot.core.state(), &before);
    assert!(snapshot.core.state().batches.is_empty());
    assert!(snapshot.core.state().agents["a-target"].node_queue.is_empty());

    let mut snapshot_os = DispatchSnapshot { core: base_store.clone() };
    let graphs = BTreeMap::from([(
        "change".into(),
        Ok(GraphFacts {
            leaves: vec![Leaf {
                id: "t1".into(),
                position: "t1".into(),
                title: "t1".into(),
                state: "TODO".into(),
                files: vec!["docs/b.md".into()],
                entry: Entry { ready: true, blocked_by: vec![] },
                ..Default::default()
            }],
            accepted: Ok(()),
        }),
    )]);
    let mut prepared_os = make_to_prepared(
        "batch-to-os-oos",
        "req-to-os-oos",
        Some(BatchTaskIdentity::OpenSpec { change: "change".into(), org_id: "t1".into() }),
        None,
        graphs,
    );
    let (items_os, transactions_os) = stage_entities(
        &mut snapshot_os,
        &reg,
        &mut prepared_os,
        &BTreeMap::new(),
        &BTreeMap::new(),
        Some("t1"),
        &BTreeMap::new(),
    )
    .unwrap();
    assert!(items_os.is_empty());
    let before_os = snapshot_os.core.state().clone();
    let context_os = AdmissionContext {
        targets: &[],
        facts: &facts,
        holdings: &[],
        scope: None,
        sample: &sample,
        items: &items_os,
        transactions: &transactions_os,
    };
    let err_os = with_lock(|| admit(&mut snapshot_os, &prepared_os, &context_os, |_| panic!("refusal must not persist")))
        .expect_err("out-of-scope OpenSpec claim on to item must be refused");
    assert_eq!(err_os.kind, "write_scope_out_of_scope");
    assert!(err_os.message.contains("docs/b.md"), "{}", err_os.message);
    assert_eq!(snapshot_os.core.state(), &before_os);
    assert!(snapshot_os.core.state().batches.is_empty());
    assert!(snapshot_os.core.state().agents["a-target"].node_queue.is_empty());

    let mut snapshot_ok = DispatchSnapshot { core: base_store };
    let mut prepared_ok = make_to_prepared(
        "batch-to-claim-ok",
        "req-to-claim-ok",
        None,
        Some(ClaimSnapshot {
            scope: crate::orchestration::run::ClaimScope::Proven,
            files: vec!["crates/a.rs".into()],
            resources: Vec::new(),
            position: None,
        }),
        BTreeMap::new(),
    );
    let (items_ok, transactions_ok) = stage_entities(
        &mut snapshot_ok,
        &reg,
        &mut prepared_ok,
        &BTreeMap::new(),
        &BTreeMap::new(),
        Some("t1"),
        &BTreeMap::new(),
    )
    .unwrap();
    let context_ok = AdmissionContext {
        targets: &[],
        facts: &facts,
        holdings: &[],
        scope: None,
        sample: &sample,
        items: &items_ok,
        transactions: &transactions_ok,
    };
    let outcome = with_lock(|| admit(&mut snapshot_ok, &prepared_ok, &context_ok, |_| Ok(()))).unwrap();
    assert!(matches!(outcome, CommitOutcome::Committed(_)));
    assert_eq!(snapshot_ok.core.state().agents["a-target"].node_queue.len(), 1);
}

#[test]
fn queued_parent_terminal_reads_latest_non_blank_parent_from_staged_runs() {
    let mut base_store = CoreStore::empty();
    base_store
        .insert_agent(AgentRow {
            agent_uuid: "a-target".into(),
            handle: "worker-1".into(),
            display_name: "worker-1".into(),
            revision: 0,
            state: AgentState::Idle,
            parent_agent_uuid: None,
            worktree_uuid: Some("w1".into()),
            node_queue: vec![],
            inbox: vec![],
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        })
        .unwrap();
    let make_prepared = |batch_id: &str, req_id: &str| PreparedBatch {
        input: BatchCommitInput {
            batch_id: batch_id.into(),
            scope: BatchScopeKey::new("core", "store", req_id),
            repo_id: "repo".into(),
            changes: Vec::new(),
            defaults: BatchDefaults {
                role: Some("executor".into()),
                program: Some("true".into()),
                ..Default::default()
            },
            items: vec![BatchCommitItem {
                task: None,
                overrides: BatchItemOverride { prompt: Some("queued step".into()), ..Default::default() },
                claim: None,
                target: batch::BatchExecutionTarget::To { handle: "worker-1".into() },
                node_uuid: None,
                agent_uuid: None,
                worktree_uuid: None,
                attempt: None,
            }],
            source_sha256: BTreeMap::new(),
            scope_digest: None,
            now_ms: 1000,
        },
        graphs: BTreeMap::new(),
    };

    let mut reg = crate::terminals::Registry::default();
    bind_test_label(&mut base_store, &mut reg, "a-target", "worker-1");
    let mut snapshot = DispatchSnapshot { core: base_store.clone() };
    let mut prepared = make_prepared("batch-parent", "req-parent");
    stage_entities(
        &mut snapshot,
        &reg,
        &mut prepared,
        &BTreeMap::new(),
        &BTreeMap::new(),
        Some("t1"),
        &BTreeMap::new(),
    )
    .unwrap();
    let node_uuid = prepared.input.items[0].node_uuid.as_deref().unwrap().to_string();
    assert_eq!(queued_parent_terminal(snapshot.core.runs(), &node_uuid).as_deref(), Some("t1"));

    let mut newer = snapshot.core.runs().values().find(|run| run.node_uuid == node_uuid).unwrap().clone();
    newer.run_id = "run-attempt-2".into();
    newer.attempt = 2;
    newer.parent_terminal = Some("t2".into());
    snapshot.core.state_mut().runs.insert(newer.run_id.clone(), newer);
    assert_eq!(queued_parent_terminal(snapshot.core.runs(), &node_uuid).as_deref(), Some("t2"));

    snapshot.core.state_mut().runs.get_mut("run-attempt-2").unwrap().parent_terminal = Some("   ".into());
    assert_eq!(queued_parent_terminal(snapshot.core.runs(), &node_uuid), None);
    assert_eq!(queued_parent_terminal(snapshot.core.runs(), "missing"), None);

    let mut snapshot_none = DispatchSnapshot { core: base_store };
    let mut prepared_none = make_prepared("batch-parent-none", "req-parent-none");
    stage_entities(
        &mut snapshot_none,
        &reg,
        &mut prepared_none,
        &BTreeMap::new(),
        &BTreeMap::new(),
        None,
        &BTreeMap::new(),
    )
        .unwrap();
    let node_none = prepared_none.input.items[0].node_uuid.as_deref().unwrap();
    assert_eq!(queued_parent_terminal(snapshot_none.core.runs(), node_none), None);
}

#[test]
fn cmd_dispatch_policy_gate_requires_human_for_gh_pr_create_and_blocks_project_weakening() {
    use crate::orchestration::authority::{
        AuthorityDomain, AuthorityStore, GrantStatus, KIND_NEEDS_AUTHORITY, PermissionGrant, PermissionRule,
        PermissionTier, PolicyEffect, PolicyLayer, PolicyRule, PolicySelector, Principal,
    };
    use crate::orchestration::run::authority_gate::GateActionOutcome;

    let grant = |grant_id: &str, grantee: Principal| PermissionGrant {
        grant_id: grant_id.into(),
        parent_grant_id: None,
        issuer: Principal::Human("owner".into()),
        grantee,
        domain: AuthorityDomain::ProjectAuthority,
        rules: vec![PermissionRule::new("cmd:exec", "*", PermissionTier::Allow)],
        expires_at_ms: Some(10_000),
        budget_limit: Some(10),
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: None,
        source: None,
        content_digest: None,
    };

    let worker = Principal::Agent("worker-1".into());
    let parent = Principal::Agent("parent-1".into());
    let owner = Principal::Human("owner".into());
    let mut store = AuthorityStore::new();
    store.insert_root_grant(grant("g-worker", worker.clone())).unwrap();
    store.insert_root_grant(grant("g-parent", parent.clone())).unwrap();
    store.insert_root_grant(grant("g-owner", owner.clone())).unwrap();

    let global_rules = [PolicyRule {
        name: "pr-requires-owner".into(),
        when: PolicySelector {
            command_prefix: vec!["gh pr create".into(), "gh pr merge".into()],
            ..Default::default()
        },
        effect: PolicyEffect::AskHuman,
        reason: "owner must approve PR mutations".into(),
    }];
    let project_rules = [PolicyRule {
        name: "pr-requires-owner".into(),
        when: PolicySelector { command_prefix: vec!["gh pr create".into()], ..Default::default() },
        effect: PolicyEffect::EscalateParent,
        reason: "project tries to weaken".into(),
    }];

    let result = evaluate_cmd_policy_gate(
        &mut store,
        &CmdPolicyGateParams {
            node_uuid: "node-pr",
            command: "gh pr create --draft",
            worktree_uuid: Some("wt-1"),
            repo_id: "repo-1",
            requester: &worker,
            verified_parent: Some(&parent),
            now_ms: 1_000,
            global_rules: &global_rules,
            project_rules: &project_rules,
        },
    )
    .unwrap();
    let rule = result.matched_rule.expect("gh pr create matches global ask_human rule");
    assert_eq!(rule.layer, PolicyLayer::Global);
    assert_eq!(rule.effect, PolicyEffect::AskHuman);
    assert_eq!(rule.reason, "owner must approve PR mutations");
    match result.outcome {
        GateActionOutcome::WaitingAuthority(wait) => {
            assert_eq!(wait.wait_reason, KIND_NEEDS_AUTHORITY);
            assert_eq!(wait.wait_owner, Some(owner));
            assert_eq!(wait.action, "cmd:exec");
            assert_eq!(wait.scope, "wt-1");
            assert!(store.request(&wait.request_id).is_some());
        }
        other => panic!("expected WaitingAuthority, got {other:?}"),
    }
}

#[tokio::test]
async fn cmd_authority_wait_bridge_blocks_ready_node_records_wake_and_reports_parent_status() {
    use crate::orchestration::authority::{
        AuthorityDomain, AuthorityStore, GrantStatus, KIND_NEEDS_AUTHORITY, PermissionGrant, PermissionRule,
        PermissionTier, PolicyEffect, PolicyLayer, PolicyRule, PolicySelector, Principal,
    };
    use crate::orchestration::core_sm::NodeKind;
    use crate::orchestration::run::authority_gate::GateActionOutcome;
    use crate::orchestration::types::{WaitOwner, WaitReason, WakeEventKind};

    let (core, root) = test_core();
    let orch_dir = root.join("state/orchestration");
    let worker = Principal::Agent("worker-1".into());
    let parent = Principal::Agent("parent-1".into());
    let make_grant = |id: &str, grantee: Principal| PermissionGrant {
        grant_id: id.into(),
        parent_grant_id: None,
        issuer: Principal::Human("owner".into()),
        grantee,
        domain: AuthorityDomain::ProjectAuthority,
        rules: vec![PermissionRule::new("cmd:exec", "*", PermissionTier::Allow)],
        expires_at_ms: None,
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
    let mut store = AuthorityStore::new();
    store.insert_root_grant(make_grant("g-worker", worker.clone())).unwrap();
    store.insert_root_grant(make_grant("g-parent", parent.clone())).unwrap();
    let rules = [PolicyRule {
        name: "esc-cmd".into(),
        when: PolicySelector { command_prefix: vec!["gh pr merge".into()], ..Default::default() },
        effect: PolicyEffect::EscalateParent,
        reason: "merge needs parent review".into(),
    }];
    let node_uuid = "cmd-node-1";
    {
        let mut st = core.lock();
        st.orchestration
            .core
            .insert_agent(AgentRow {
                agent_uuid: "parent-1".into(),
                handle: "parent-1".into(),
                display_name: "parent-1".into(),
                revision: 0,
                state: AgentState::Active,
                parent_agent_uuid: None,
                worktree_uuid: None,
                node_queue: Vec::new(),
                inbox: Vec::new(),
                worktree_retention_intent_key: None,
                revocation_epoch: 0,
                sandbox_state: EnforcementState::Disabled,
                window_mode: AgentWindowMode::Visible,
                terminal_address: None,
                session: None,
            })
            .unwrap();
        st.orchestration
            .core
            .insert_node(NodeRow {
                node_uuid: node_uuid.into(),
                handle: "cmd-1".into(),
                node_kind: NodeKind::Command,
                title: "gh pr merge 7".into(),
                summary: "gh pr merge 7".into(),
                revision: 0,
                state: NodeState::Ready,
                attempt: 0,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: BTreeSet::new(),
                deterministic_receipt: None,
                decision_cursor: None,
            })
            .unwrap();
        st.orchestration.save_core_state().unwrap();
    }
    let result = evaluate_cmd_policy_gate(
        &mut store,
        &CmdPolicyGateParams {
            node_uuid,
            command: "gh pr merge 7",
            worktree_uuid: Some("wt-1"),
            repo_id: "repo-1",
            requester: &worker,
            verified_parent: Some(&parent),
            now_ms: 2_000,
            global_rules: &rules,
            project_rules: &[],
        },
    )
    .unwrap();
    let wait = match result.outcome {
        GateActionOutcome::WaitingAuthority(wait) => wait,
        other => panic!("expected WaitingAuthority, got {other:?}"),
    };
    let mut file = crate::orchestration::persistence::load_authority(&orch_dir).unwrap();
    file.pending_requests.insert(wait.request_id.clone(), store.request(&wait.request_id).unwrap().clone());
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: false };
    let err = super::super::bridge_authority_wait(
        &call,
        &orch_dir,
        file,
        &wait,
        &worker,
        result.matched_rule.as_ref(),
        2_000,
    )
    .await
    .unwrap();
    assert_eq!(err.kind, KIND_NEEDS_AUTHORITY);
    assert!(err.message.contains("esc-cmd"), "{}", err.message);
    assert!(err.message.contains("needs_you_id="), "{}", err.message);
    assert!(err.message.contains("parent_notified=none"), "{}", err.message);
    assert_eq!(result.matched_rule.as_ref().map(|r| r.layer), Some(PolicyLayer::Global));

    let persisted = crate::orchestration::persistence::load_authority(&orch_dir).unwrap();
    assert!(persisted.pending_requests.contains_key(&wait.request_id));
    let st = core.lock();
    let node = st.orchestration.core.state().nodes.get(node_uuid).unwrap();
    assert_eq!(node.state, NodeState::Waiting);
    let node_wait = node.wait.as_ref().unwrap();
    assert_eq!(node_wait.wait_cause, WaitReason::NeedsAuthority);
    assert_eq!(node_wait.wait_owner, WaitOwner::Agent("parent-1".into()));
    assert!(node_wait.needs_you_id.is_some());
    assert!(st.orchestration.core.state().wake_payloads.iter().any(|payload| {
        payload.node_uuid == node_uuid
            && payload.kind == WakeEventKind::Authority
            && payload.question.contains("esc-cmd")
            && payload.question.contains("merge needs parent review")
    }));
    drop(st);
    drop(core);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn timeout_batch_cmd_preserves_observed_exit_code_and_marks_terminal_killing() {
    let (core, root) = test_core();
    let scope = BatchScopeKey::new("core", "store", "req-cmd-timeout-unit");
    let started_ms = crate::runtime::now_ms().saturating_sub(250);
    let term_id = {
        let mut st = core.lock();
        let term_id = st
            .reg
            .create(
                crate::terminals::NewTerminal {
                    argv: vec!["sleep".into(), "5".into()],
                    cwd: "/var/tmp".into(),
                    identity: "test".into(),
                    ..Default::default()
                },
                started_ms,
            )
            .unwrap();
        let address = crate::terminals::address(term_id);
        st.orchestration
            .core
            .insert_node(NodeRow {
                node_uuid: "n-cmd-to".into(),
                handle: "node-cmd-to".into(),
                node_kind: crate::orchestration::core_sm::NodeKind::Command,
                title: "sleep 5".into(),
                summary: "sleep 5".into(),
                revision: 0,
                state: NodeState::Active,
                attempt: 1,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: BTreeSet::new(),
                deterministic_receipt: None,
                decision_cursor: None,
            })
            .unwrap();
        st.orchestration
            .core
            .state_mut()
            .batches
            .commit(&BatchCommitInput {
                batch_id: "batch-cmd-to".into(),
                scope: scope.clone(),
                repo_id: "repo".into(),
                changes: Vec::new(),
                defaults: BatchDefaults::default(),
                items: vec![BatchCommitItem {
                    task: None,
                    overrides: BatchItemOverride {
                        worktree_uuid: Some("w1".into()),
                        timeout_ms: Some(250),
                        ..Default::default()
                    },
                    claim: None,
                    target: batch::BatchExecutionTarget::Cmd { shell: "sleep 5".into() },
                    node_uuid: Some("n-cmd-to".into()),
                    agent_uuid: None,
                    worktree_uuid: Some("w1".into()),
                    attempt: Some(1),
                }],
                source_sha256: BTreeMap::new(),
                scope_digest: None,
                now_ms: 1000,
            })
            .unwrap();
        st.orchestration.core.state_mut().batches.get_mut(&scope).unwrap().items[0].reserved_terminal_id =
            Some(address);
        st.reg.terminals.get_mut(&term_id).unwrap().exit_code = Some(17);
        term_id
    };

    timeout_batch_cmd(&core, &scope, "n-cmd-to").await;

    let st = core.lock();
    let result = st.orchestration.core.deterministic_result("n-cmd-to").expect("timeout result");
    assert!(result.ended);
    assert_eq!(result.outcome, "failed");
    assert_eq!(result.termination_reason.as_deref(), Some("timeout"));
    assert_eq!(result.failure_reason.as_deref(), Some("timeout"));
    assert_eq!(result.exit_code, Some(17));
    let duration_ms = result.duration_ms.expect("timeout duration is observed");
    assert!((250..5_000).contains(&duration_ms), "unexpected observed timeout duration {duration_ms}");
    assert_eq!(st.orchestration.core.state().nodes["n-cmd-to"].state, NodeState::Failed);
    assert!(!st.killing.contains(&term_id));
    assert_eq!(st.reg.terminals[&term_id].reason.as_deref(), Some("killed"));
    drop(st);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn fast_cmd_finish_before_launch_settlement_activates_node_and_classifies_signal_exit() {
    let (core, root) = test_core();
    let mut st = core.lock();

    let setup_cmd = |st: &mut crate::runtime::State, req_id: &str, node_uuid: &str, shell: &str| {
        let scope = BatchScopeKey::new("core", "store", req_id);
        let term_id = st
            .reg
            .create(
                crate::terminals::NewTerminal {
                    argv: vec!["sh".into(), "-c".into(), shell.into()],
                    cwd: "/var/tmp".into(),
                    identity: "test".into(),
                    ..Default::default()
                },
                1000,
            )
            .unwrap();
        let addr = crate::terminals::address(term_id);
        st.orchestration
            .core
            .insert_node(NodeRow {
                node_uuid: node_uuid.into(),
                handle: format!("handle-{node_uuid}"),
                node_kind: crate::orchestration::core_sm::NodeKind::Command,
                title: shell.into(),
                summary: shell.into(),
                revision: 0,
                state: NodeState::Ready,
                attempt: 0,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: BTreeSet::new(),
                deterministic_receipt: None,
                decision_cursor: None,
            })
            .unwrap();
        st.orchestration
            .core
            .state_mut()
            .batches
            .commit(&BatchCommitInput {
                batch_id: format!("batch-{req_id}"),
                scope: scope.clone(),
                repo_id: "repo".into(),
                changes: Vec::new(),
                defaults: BatchDefaults::default(),
                items: vec![BatchCommitItem {
                    task: None,
                    overrides: BatchItemOverride { worktree_uuid: Some("w1".into()), ..Default::default() },
                    claim: None,
                    target: batch::BatchExecutionTarget::Cmd { shell: shell.into() },
                    node_uuid: Some(node_uuid.into()),
                    agent_uuid: None,
                    worktree_uuid: Some("w1".into()),
                    attempt: Some(0),
                }],
                source_sha256: BTreeMap::new(),
                scope_digest: None,
                now_ms: 1000,
            })
            .unwrap();
        st.orchestration.core.tx_batch_launch_intent(&scope, node_uuid, None, 0, &addr, 1001).unwrap();
        (scope, term_id)
    };

    let (ok_scope, ok_term) = setup_cmd(&mut st, "req-fast-ok", "n-fast-ok", "true");
    st.reg.finish(ok_term, Some(0), None, "exited", 1010);
    let ok_terminal = st.reg.terminals[&ok_term].clone();
    crate::orchestration::batch_finish::observe_terminal_finish_with_secrets(&mut st, &ok_terminal, None, 1010, &[]);
    let ok_node = &st.orchestration.core.state().nodes["n-fast-ok"];
    assert_eq!(ok_node.state, NodeState::Verifying);
    assert_eq!(ok_node.attempt, 1);
    assert_eq!(ok_node.deterministic_receipt.as_deref(), Some("exit_code=0 duration_ms=10"));
    let ok_res = st.orchestration.core.deterministic_result("n-fast-ok").expect("ok result");
    assert_eq!(ok_res.termination_reason.as_deref(), Some("succeeded"));
    assert_eq!(ok_res.exit_code, Some(0));
    let settled = st
        .orchestration
        .core
        .tx_batch_launch_finish(&ok_scope, "n-fast-ok", BatchItemState::Started, Some(0), None, 1011)
        .unwrap();
    assert_eq!(settled.items[0].state, BatchItemState::Started);
    assert_eq!(settled.items[0].attempt, Some(1));

    let (_sig_scope, sig_term) = setup_cmd(&mut st, "req-fast-sig", "n-fast-sig", "kill -TERM $$");
    st.reg.finish(sig_term, None, Some(15), "exited", 1020);
    let sig_terminal = st.reg.terminals[&sig_term].clone();
    crate::orchestration::batch_finish::observe_terminal_finish_with_secrets(&mut st, &sig_terminal, None, 1020, &[]);
    let sig_node = &st.orchestration.core.state().nodes["n-fast-sig"];
    assert_eq!(sig_node.state, NodeState::Failed);
    assert_eq!(sig_node.attempt, 1);
    let sig_res = st.orchestration.core.deterministic_result("n-fast-sig").expect("sig result");
    assert_eq!(sig_res.termination_reason.as_deref(), Some("failed"));
    assert!(sig_res.exit_code.is_none());
    assert_eq!(sig_res.failure_reason.as_deref(), Some("signal_15"));

    let (_can_scope, can_term) = setup_cmd(&mut st, "req-fast-can", "n-fast-can", "sleep 5");
    st.reg.finish(can_term, None, None, "killed", 1030);
    let can_terminal = st.reg.terminals[&can_term].clone();
    crate::orchestration::batch_finish::observe_terminal_finish_with_secrets(&mut st, &can_terminal, None, 1030, &[]);
    let can_node = &st.orchestration.core.state().nodes["n-fast-can"];
    assert_eq!(can_node.state, NodeState::Cancelled);
    assert_eq!(can_node.attempt, 0);
    let can_res = st.orchestration.core.deterministic_result("n-fast-can").expect("cancel result");
    assert_eq!(can_res.termination_reason.as_deref(), Some("canceled"));
    assert!(can_res.exit_code.is_none());
    assert_eq!(can_res.failure_reason.as_deref(), Some("cancelled"));

    drop(st);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn cancel_before_process_start_leaves_no_child_and_settles_failed_launch() {
    use crate::api::run::{PreallocatedSpawnCheck, classify_preallocated_spawn};

    let (core, root) = test_core();
    let scope = BatchScopeKey::new("core", "store", "req-cmd-prestart-cancel");
    let term_id = {
        let mut st = core.lock();
        let term_id = st
            .reg
            .create(
                crate::terminals::NewTerminal {
                    argv: vec!["sh".into(), "-c".into(), "sleep 30".into()],
                    cwd: "/var/tmp".into(),
                    identity: "test".into(),
                    ..Default::default()
                },
                1000,
            )
            .unwrap();
        let address = crate::terminals::address(term_id);
        let terminal = st.reg.terminals.get_mut(&term_id).expect("created terminal");
        terminal.holder = Some("holder-prestart".into());
        terminal.reason = Some("spawn_pending".into());
        assert_eq!(
            classify_preallocated_spawn(st.reg.terminals.get(&term_id), true, false, false, false),
            PreallocatedSpawnCheck::ReadyToSpawn
        );
        st.orchestration
            .core
            .insert_node(NodeRow {
                node_uuid: "n-cmd-pre".into(),
                handle: "node-cmd-pre".into(),
                node_kind: crate::orchestration::core_sm::NodeKind::Command,
                title: "sleep 30".into(),
                summary: "sleep 30".into(),
                revision: 0,
                state: NodeState::Ready,
                attempt: 0,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: BTreeSet::new(),
                deterministic_receipt: None,
                decision_cursor: None,
            })
            .unwrap();
        st.orchestration
            .core
            .state_mut()
            .batches
            .commit(&BatchCommitInput {
                batch_id: "batch-cmd-pre".into(),
                scope: scope.clone(),
                repo_id: "repo".into(),
                changes: Vec::new(),
                defaults: BatchDefaults::default(),
                items: vec![BatchCommitItem {
                    task: None,
                    overrides: BatchItemOverride { worktree_uuid: Some("w1".into()), ..Default::default() },
                    claim: None,
                    target: batch::BatchExecutionTarget::Cmd { shell: "sleep 30".into() },
                    node_uuid: Some("n-cmd-pre".into()),
                    agent_uuid: None,
                    worktree_uuid: Some("w1".into()),
                    attempt: Some(0),
                }],
                source_sha256: BTreeMap::new(),
                scope_digest: None,
                now_ms: 1000,
            })
            .unwrap();
        st.orchestration.core.tx_batch_launch_intent(&scope, "n-cmd-pre", None, 0, &address, 1001).unwrap();
        st.killing.insert(term_id);
        term_id
    };

    core.kill(&[term_id]).await;

    let mut st = core.lock();
    let terminal = st.reg.terminals[&term_id].clone();
    assert!(!terminal.is_live(), "terminal must be finished after pre-start cancel");
    assert_eq!(terminal.reason.as_deref(), Some("killed"));
    assert!(terminal.pid.is_none(), "pre-start cancel must not leave a spawned child pid");
    assert!(terminal.exit_code.is_none());
    assert_eq!(
        classify_preallocated_spawn(Some(&terminal), true, false, false, false),
        PreallocatedSpawnCheck::ConfirmedAbsent,
        "preallocated spawn guard must refuse to send SPAWN after cancel"
    );
    assert!(st.orchestration.core.state().agents.is_empty());
    assert!(st.orchestration.core.runs().is_empty());

    let node = st.orchestration.core.state().nodes["n-cmd-pre"].clone();
    assert_eq!(node.state, NodeState::Cancelled);
    assert_eq!(node.attempt, 0);
    let result = st.orchestration.core.deterministic_result("n-cmd-pre").cloned().expect("cancel result");
    assert!(result.ended);
    assert_eq!(result.outcome, "cancelled");
    assert_eq!(result.termination_reason.as_deref(), Some("canceled"));
    assert_eq!(result.failure_reason.as_deref(), Some("cancelled"));
    assert!(result.exit_code.is_none());

    let settled = st
        .orchestration
        .core
        .tx_batch_launch_finish(
            &scope,
            "n-cmd-pre",
            BatchItemState::Failed,
            Some(0),
            Some("spawn_ambiguous".into()),
            1050,
        )
        .expect("late failed launch settlement preserves pre-start cancel");
    assert_eq!(settled.items[0].state, BatchItemState::Failed);
    assert_eq!(settled.items[0].attempt, Some(0));
    assert_eq!(st.orchestration.core.state().nodes["n-cmd-pre"].state, NodeState::Cancelled);
    assert_eq!(st.orchestration.core.state().nodes["n-cmd-pre"].revision, node.revision);
    assert_eq!(st.orchestration.core.deterministic_result("n-cmd-pre"), Some(&result));

    crate::orchestration::batch_finish::observe_terminal_finish_with_secrets(&mut st, &terminal, None, 1060, &[]);
    assert_eq!(st.orchestration.core.state().nodes["n-cmd-pre"].state, NodeState::Cancelled);
    assert_eq!(st.orchestration.core.state().nodes["n-cmd-pre"].revision, node.revision);
    assert_eq!(st.orchestration.core.deterministic_result("n-cmd-pre"), Some(&result));

    drop(st);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn verifier_binding_rejects_fork_target_before_staging() {
    let mut store = CoreStore::empty();
    store
        .insert_agent(AgentRow {
            agent_uuid: "source-1".into(),
            handle: "worker-1".into(),
            display_name: "worker-1".into(),
            revision: 0,
            state: AgentState::Idle,
            parent_agent_uuid: None,
            worktree_uuid: Some("w1".into()),
            node_queue: Vec::new(),
            inbox: Vec::new(),
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        })
        .unwrap();
    let input = BatchCommitInput {
        batch_id: "batch-verify-fork".into(),
        scope: BatchScopeKey::new("core", "store", "req-verify-fork"),
        repo_id: "repo".into(),
        changes: vec!["chg".into()],
        defaults: BatchDefaults {
            role: Some("verifier".into()),
            program: Some("true".into()),
            ..Default::default()
        },
        items: vec![BatchCommitItem {
            task: Some(BatchTaskIdentity::OpenSpec { change: "chg".into(), org_id: "1.1".into() }),
            overrides: BatchItemOverride {
                worktree_uuid: Some("w1".into()),
                ..Default::default()
            },
            claim: None,
            target: batch::BatchExecutionTarget::Fork { handle: "worker-1".into() },
            node_uuid: None,
            agent_uuid: None,
            worktree_uuid: None,
            attempt: None,
        }],
        source_sha256: BTreeMap::from([("chg".into(), "abc".into())]),
        scope_digest: None,
        now_ms: 1000,
    };
    let bindings = BTreeMap::from([(
        "openspec:chg:id:1.1".into(),
        crate::orchestration::verifier_assignment::VerifierDispatchBinding {
            assignment_key: "snap:chg:1.1".into(),
            snapshot_sha256: "a".repeat(64),
            task_key: "openspec:chg:id:1.1".into(),
            execution_run_id: "exec-run".into(),
            criterion_ids: vec!["crit-1".into()],
            replace_verify_run_id: None,
        },
    )]);
    let err = reject_forked_verifier_bindings(&input, &bindings).unwrap_err();
    assert_eq!(err.kind, "invalid_params");
    assert!(err.message.contains("must not fork"), "{}", err.message);

    let mut reg = crate::terminals::Registry::default();
    bind_test_label(&mut store, &mut reg, "source-1", "worker-1");
    let mut prepared = PreparedBatch { input, graphs: BTreeMap::new() };
    let mut snapshot = DispatchSnapshot { core: store };
    let err = stage_entities(
        &mut snapshot,
        &reg,
        &mut prepared,
        &BTreeMap::new(),
        &BTreeMap::new(),
        None,
        &bindings,
    )
    .unwrap_err();
    assert_eq!(err.kind, "invalid_params");
    assert!(snapshot.core.state().nodes.is_empty());
    assert!(snapshot.core.runs().is_empty());
    assert!(snapshot.core.verifier_assignments().is_empty());
}

#[tokio::test]
async fn promote_queued_verifier_rejects_stale_reservations_and_advances_to_newer_work() {
    use crate::orchestration::core_sm::{NodeKind, QueueEntry, QueueReservation};
    use crate::orchestration::run::{TaskRef, sample_record, test_add_run};
    use crate::orchestration::verifier_assignment::VerifierAssignment;

    let (core, root) = test_core();
    let scope = BatchScopeKey::new("core", "store", "req-stale-verifier-promote");
    {
        let mut st = core.lock();
        st.orchestration.workspaces.workspaces.insert("w1".into(), workspace("w1"));

        let mut exec_run = sample_record(NodeState::Completed);
        exec_run.run_id = "exec-run".into();
        exec_run.node_uuid = "exec-node".into();
        exec_run.agent_uuid = "driver-1".into();
        exec_run.attempt = 1;
        exec_run.terminal = None;
        exec_run.workspace_id = None;
        exec_run.work_role = Some("executor".into());
        exec_run.task = TaskRef::openspec("chg", "1.1");
        test_add_run(&mut st.orchestration.core, exec_run, NodeState::Completed);

        let mut stale_run = sample_record(NodeState::Ready);
        stale_run.run_id = "stale-verify-run".into();
        stale_run.node_uuid = "stale-verify-node".into();
        stale_run.agent_uuid = "v1".into();
        stale_run.attempt = 0;
        stale_run.terminal = None;
        stale_run.workspace_id = None;
        stale_run.work_role = Some("verifier".into());
        stale_run.task = TaskRef::openspec("chg", "1.1");
        test_add_run(&mut st.orchestration.core, stale_run, NodeState::Ready);
        st.orchestration.core.state_mut().nodes.get_mut("stale-verify-node").unwrap().node_kind = NodeKind::Verify;

        let mut active_run = sample_record(NodeState::Ready);
        active_run.run_id = "active-verify-run".into();
        active_run.node_uuid = "active-verify-node".into();
        active_run.agent_uuid = "v2".into();
        active_run.attempt = 0;
        active_run.terminal = None;
        active_run.workspace_id = None;
        active_run.work_role = Some("verifier".into());
        active_run.task = TaskRef::openspec("chg", "1.1");
        test_add_run(&mut st.orchestration.core, active_run, NodeState::Ready);
        st.orchestration.core.state_mut().nodes.get_mut("active-verify-node").unwrap().node_kind = NodeKind::Verify;

        let mut wrong_role_run = sample_record(NodeState::Ready);
        wrong_role_run.run_id = "wrong-role-run".into();
        wrong_role_run.node_uuid = "wrong-role-node".into();
        wrong_role_run.agent_uuid = "v1".into();
        wrong_role_run.attempt = 0;
        wrong_role_run.terminal = None;
        wrong_role_run.workspace_id = None;
        wrong_role_run.work_role = Some("verifier".into());
        wrong_role_run.task = TaskRef::openspec("chg", "1.2");
        test_add_run(&mut st.orchestration.core, wrong_role_run, NodeState::Ready);
        st.orchestration.core.state_mut().nodes.get_mut("wrong-role-node").unwrap().node_kind = NodeKind::Verify;

        let mut exec_run_2 = sample_record(NodeState::Completed);
        exec_run_2.run_id = "exec-run-2".into();
        exec_run_2.node_uuid = "exec-node-2".into();
        exec_run_2.agent_uuid = "driver-1".into();
        exec_run_2.attempt = 1;
        exec_run_2.terminal = None;
        exec_run_2.workspace_id = None;
        exec_run_2.work_role = Some("executor".into());
        exec_run_2.task = TaskRef::openspec("chg", "1.2");
        test_add_run(&mut st.orchestration.core, exec_run_2, NodeState::Completed);

        st.orchestration
            .core
            .insert_node(NodeRow {
                node_uuid: "newer-node".into(),
                handle: "node-newer".into(),
                node_kind: NodeKind::Prompt,
                title: "newer work".into(),
                summary: "newer work".into(),
                revision: 0,
                state: NodeState::Ready,
                attempt: 0,
                queue_reservation: Some(QueueReservation {
                    agent_uuid: "v1".into(),
                    admission_id: "adm-newer".into(),
                }),
                wait: None,
                park_cause: None,
                code_writers: BTreeSet::new(),
                deterministic_receipt: None,
                decision_cursor: None,
            })
            .unwrap();

        let mut closed = VerifierAssignment::new(
            "snap:chg:1.1:old",
            &"a".repeat(64),
            "openspec:chg:id:1.1",
            "exec-run",
            "stale-verify-run",
            "v1",
            "stale-verify-node",
            vec!["crit-1".into()],
            10,
        )
        .unwrap();
        closed.closed_ms = Some(15);
        closed.close_reason = Some("reassigned".into());
        closed.replaced_by_verify_run_id = Some("active-verify-run".into());
        st.orchestration.core.bind_verifier_assignment(closed).unwrap();

        let active = VerifierAssignment::new(
            "snap:chg:1.1:new",
            &"a".repeat(64),
            "openspec:chg:id:1.1",
            "exec-run",
            "active-verify-run",
            "v2",
            "active-verify-node",
            vec!["crit-1".into()],
            20,
        )
        .unwrap();
        st.orchestration.core.bind_verifier_assignment(active).unwrap();

        let wrong_role_assignment = VerifierAssignment::new(
            "snap:chg:1.2",
            &"b".repeat(64),
            "openspec:chg:id:1.2",
            "exec-run-2",
            "wrong-role-run",
            "v1",
            "wrong-role-node",
            vec!["crit-2".into()],
            21,
        )
        .unwrap();
        st.orchestration.core.bind_verifier_assignment(wrong_role_assignment).unwrap();

        for (node_uuid, adm) in [
            ("stale-verify-node", "adm-stale"),
            ("wrong-role-node", "adm-wrong-role"),
        ] {
            st.orchestration.core.state_mut().nodes.get_mut(node_uuid).unwrap().queue_reservation =
                Some(QueueReservation { agent_uuid: "v1".into(), admission_id: adm.into() });
        }

        let agent = st.orchestration.core.state_mut().agents.get_mut("v1").unwrap();
        agent.state = AgentState::Idle;
        agent.worktree_uuid = Some("w1".into());
        agent.node_queue = vec![
            QueueEntry {
                node_uuid: "stale-verify-node".into(),
                admission_id: "adm-stale".into(),
                expected_attempt: 0,
            },
            QueueEntry {
                node_uuid: "wrong-role-node".into(),
                admission_id: "adm-wrong-role".into(),
                expected_attempt: 0,
            },
            QueueEntry { node_uuid: "newer-node".into(), admission_id: "adm-newer".into(), expected_attempt: 0 },
        ];
        st.orchestration.core.state_mut().worktree_bindings.insert("w1".into(), "v1".into());
        st.orchestration
            .core
            .state_mut()
            .batches
            .commit(&BatchCommitInput {
                batch_id: "batch-stale-verifier".into(),
                scope: scope.clone(),
                repo_id: "repo".into(),
                changes: Vec::new(),
                defaults: BatchDefaults {
                    role: Some("verifier".into()),
                    program: Some("true".into()),
                    ..Default::default()
                },
                items: vec![
                    BatchCommitItem {
                        task: Some(BatchTaskIdentity::OpenSpec { change: "chg".into(), org_id: "1.1".into() }),
                        overrides: BatchItemOverride {
                            worktree_uuid: Some("w1".into()),
                            ..Default::default()
                        },
                        claim: None,
                        target: batch::BatchExecutionTarget::To { handle: "v1".into() },
                        node_uuid: Some("stale-verify-node".into()),
                        agent_uuid: Some("v1".into()),
                        worktree_uuid: Some("w1".into()),
                        attempt: Some(0),
                    },
                    BatchCommitItem {
                        task: Some(BatchTaskIdentity::OpenSpec { change: "chg".into(), org_id: "1.2".into() }),
                        overrides: BatchItemOverride {
                            role: Some("executor".into()),
                            worktree_uuid: Some("w1".into()),
                            ..Default::default()
                        },
                        claim: None,
                        target: batch::BatchExecutionTarget::To { handle: "v1".into() },
                        node_uuid: Some("wrong-role-node".into()),
                        agent_uuid: Some("v1".into()),
                        worktree_uuid: Some("w1".into()),
                        attempt: Some(0),
                    },
                    BatchCommitItem {
                        task: None,
                        overrides: BatchItemOverride {
                            role: Some("executor".into()),
                            prompt: Some("newer".into()),
                            worktree_uuid: Some("w1".into()),
                            ..Default::default()
                        },
                        claim: None,
                        target: batch::BatchExecutionTarget::To { handle: "v1".into() },
                        node_uuid: Some("newer-node".into()),
                        agent_uuid: Some("v1".into()),
                        worktree_uuid: Some("w1".into()),
                        attempt: Some(0),
                    },
                ],
                source_sha256: BTreeMap::new(),
                scope_digest: None,
                now_ms: 1000,
            })
            .unwrap();
        st.orchestration.save_core_state().unwrap();
    }

    promote_queued_node(core.clone(), scope.clone(), "v1".into()).await;

    let st = core.lock();
    assert!(st.orchestration.core.state().agents["v1"].node_queue.is_empty());
    assert!(st.orchestration.core.state().nodes["stale-verify-node"].queue_reservation.is_none());
    assert!(st.orchestration.core.state().nodes["wrong-role-node"].queue_reservation.is_none());
    assert!(st.orchestration.core.verifier_assignment("snap:chg:1.1:new").unwrap().is_active());
    assert!(st.orchestration.core.verifier_assignment("snap:chg:1.2").unwrap().is_active());
    let record = st.orchestration.core.state().batches.get(&scope).unwrap();
    assert_eq!(record.items[0].state, BatchItemState::Failed);
    assert_eq!(record.items[0].stage.as_deref(), Some("dequeue_recheck"));
    assert!(
        record.items[0].reason.as_deref().is_some_and(|reason| reason.contains("no active assignment")),
        "{:?}",
        record.items[0].reason
    );
    assert_eq!(record.items[1].state, BatchItemState::Failed);
    assert_eq!(record.items[1].stage.as_deref(), Some("dequeue_recheck"));
    assert!(
        record.items[1].reason.as_deref().is_some_and(|reason| reason.contains("non-verifier role")),
        "{:?}",
        record.items[1].reason
    );
    assert_eq!(record.items[2].state, BatchItemState::Failed);
    assert_eq!(record.items[2].stage.as_deref(), Some("external_start"));
    drop(st);
    drop(core);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn prompt_terminal_finish_skips_normal_turn_end_and_verify() {
    let (core, root) = test_core();
    let mut st = core.lock();
    st.orchestration.workspaces.workspaces.insert(
        "w1".into(),
        WorkspaceRecord {
            workspace_id: "w1".into(),
            generation: 1,
            repo_id: "repo".into(),
            path: root.to_string_lossy().into_owned(),
            branch: "main".into(),
            created_ms: 1000,
            common_dir: root.join(".git").to_string_lossy().into_owned(),
            name: "w1".into(),
        },
    );
    let scope = BatchScopeKey::new("core", "store", "req-prompt-exit");
    let term_id = st
        .reg
        .create(
            crate::terminals::NewTerminal {
                argv: vec!["true".into()],
                cwd: "/var/tmp".into(),
                identity: "test".into(),
                ..Default::default()
            },
            1000,
        )
        .unwrap();
    let addr = crate::terminals::address(term_id);
    st.orchestration
        .core
        .insert_node(NodeRow {
            node_uuid: "n-prompt-exit".into(),
            handle: "handle-n-prompt-exit".into(),
            node_kind: crate::orchestration::core_sm::NodeKind::Prompt,
            title: "prompt".into(),
            summary: "prompt".into(),
            revision: 0,
            state: NodeState::Active,
            attempt: 1,
            queue_reservation: None,
            wait: None,
            park_cause: None,
            code_writers: BTreeSet::new(),
            deterministic_receipt: None,
            decision_cursor: None,
        })
        .unwrap();
    st.orchestration
        .core
        .state_mut()
        .batches
        .commit(&BatchCommitInput {
            batch_id: "batch-req-prompt-exit".into(),
            scope: scope.clone(),
            repo_id: "repo".into(),
            changes: Vec::new(),
            defaults: BatchDefaults::default(),
            items: vec![BatchCommitItem {
                task: None,
                overrides: BatchItemOverride {
                    worktree_uuid: Some("w1".into()),
                    prompt: Some("prompt task".into()),
                    ..Default::default()
                },
                claim: None,
                target: batch::BatchExecutionTarget::New,
                node_uuid: Some("n-prompt-exit".into()),
                agent_uuid: None,
                worktree_uuid: Some("w1".into()),
                attempt: Some(1),
            }],
            source_sha256: BTreeMap::new(),
            scope_digest: None,
            now_ms: 1000,
        })
        .unwrap();
    st.orchestration.core.tx_batch_launch_intent(&scope, "n-prompt-exit", None, 1, &addr, 1001).unwrap();
    st.reg.finish(term_id, Some(0), None, "exited", 1010);
    let terminal = st.reg.terminals[&term_id].clone();
    let actions = crate::orchestration::batch_finish::observe_terminal_finish_with_secrets(
        &mut st,
        &terminal,
        None,
        1010,
        &[],
    );
    assert!(actions.verify.is_empty(), "prompt terminal exit must not enqueue verify");
    assert!(actions.promote.is_empty(), "prompt terminal exit must not promote queue head");
    assert_eq!(st.orchestration.core.state().nodes["n-prompt-exit"].state, NodeState::Active);
    drop(st);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn to_target_omits_program_only_when_agent_has_live_bound_terminal() {
    let input = BatchCommitInput {
        batch_id: "batch-to-no-program".into(),
        scope: BatchScopeKey::new("core", "store", "req-to-no-program"),
        repo_id: "repo".into(),
        changes: Vec::new(),
        defaults: BatchDefaults { role: Some("executor".into()), ..Default::default() },
        items: vec![BatchCommitItem {
            task: None,
            overrides: BatchItemOverride {
                prompt: Some("follow up".into()),
                worktree_uuid: Some("w1".into()),
                ..Default::default()
            },
            claim: None,
            target: batch::BatchExecutionTarget::To { handle: "a1".into() },
            node_uuid: None,
            agent_uuid: None,
            worktree_uuid: None,
            attempt: None,
        }],
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: 1000,
    };
    let normalized = batch::compute_content_fingerprint(&input.fingerprint_input()).unwrap();
    validate_static(Path::new("/var/tmp"), &normalized, Role::Planner, Some(WorkRole::Architect))
        .expect("static validation allows --to without program");

    let mut new_input = input.clone();
    new_input.items[0].target = batch::BatchExecutionTarget::New;
    let new_normalized = batch::compute_content_fingerprint(&new_input.fingerprint_input()).unwrap();
    assert_eq!(
        validate_static(Path::new("/var/tmp"), &new_normalized, Role::Planner, Some(WorkRole::Architect))
            .unwrap_err()
            .kind,
        "invalid_params"
    );

    let mut st = crate::runtime::State::default();
    st.orchestration.core = CoreStore::empty();
    st.orchestration.workspaces.workspaces.insert("w1".into(), workspace("w1"));
    st.orchestration
        .core
        .insert_agent(AgentRow {
            agent_uuid: "a1".into(),
            handle: "worker-1".into(),
            display_name: "worker-1".into(),
            revision: 0,
            state: AgentState::Idle,
            parent_agent_uuid: None,
            worktree_uuid: Some("w1".into()),
            node_queue: vec![],
            inbox: vec![],
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        })
        .unwrap();
    let prepared = PreparedBatch { input, graphs: BTreeMap::new() };
    assert_eq!(validate_batch_configs(&st, &prepared).unwrap_err().kind, "invalid_params");

    let term_id = st
        .reg
        .create(
            crate::terminals::NewTerminal {
                argv: vec!["true".into()],
                cwd: "/var/tmp".into(),
                identity: "test".into(),
                ..Default::default()
            },
            1000,
        )
        .unwrap();
    st.orchestration.core.state_mut().agents.get_mut("a1").unwrap().terminal_address =
        Some(crate::terminals::address(term_id));
    validate_batch_configs(&st, &prepared)
        .expect("live bound terminal lets --to reuse without program");
}

#[test]
fn new_item_stages_empty_agent_handle_without_touching_agent_handle_seq() {
    let input = BatchCommitInput {
        batch_id: "batch-new-no-agent-seq".into(),
        scope: BatchScopeKey::new("core", "store", "req-new-no-agent-seq"),
        repo_id: "repo".into(),
        changes: Vec::new(),
        defaults: BatchDefaults { role: Some("executor".into()), program: Some("true".into()), ..Default::default() },
        items: vec![BatchCommitItem {
            task: None,
            overrides: BatchItemOverride {
                prompt: Some("run task".into()),
                worktree_uuid: Some("w1".into()),
                ..Default::default()
            },
            claim: None,
            target: batch::BatchExecutionTarget::New,
            node_uuid: None,
            agent_uuid: None,
            worktree_uuid: None,
            attempt: None,
        }],
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: 1000,
    };
    let mut prepared = PreparedBatch { input, graphs: BTreeMap::new() };
    let mut snapshot = DispatchSnapshot { core: CoreStore::empty() };
    stage_entities(
        &mut snapshot,
        &crate::terminals::Registry::default(),
        &mut prepared,
        &BTreeMap::new(),
        &BTreeMap::new(),
        None,
        &BTreeMap::new(),
    )
    .unwrap();
    let agent_uuid = prepared.input.items[0].agent_uuid.as_deref().expect("new agent uuid");
    assert_eq!(snapshot.core.state().agents[agent_uuid].handle, "");
    assert!(snapshot.core.state().handle_seq.keys().all(|key| !key.starts_with("agent:")));
}

#[test]
fn validate_target_write_domains_allows_same_to_agent_with_active_run_in_own_worktree() {
    use crate::orchestration::run::{TaskRef, sample_record, test_add_run};

    let mut st = crate::runtime::State::default();
    st.orchestration.core = CoreStore::empty();
    let shared_claim = ClaimSnapshot {
        scope: crate::orchestration::run::ClaimScope::Proven,
        files: vec!["src/a.rs".into()],
        resources: Vec::new(),
        position: None,
    };
    let mut active = sample_record(NodeState::Active);
    active.run_id = "active-v1".into();
    active.node_uuid = "node-active-v1".into();
    active.agent_uuid = "v1".into();
    active.workspace_id = Some("w1".into());
    active.claim = Some(shared_claim.clone());
    active.task = TaskRef::openspec("chg", "1.0");
    active.terminal = None;
    test_add_run(&mut st.orchestration.core, active, NodeState::Active);
    {
        let agent = st.orchestration.core.state_mut().agents.get_mut("v1").unwrap();
        agent.state = AgentState::Active;
        agent.worktree_uuid = Some("w1".into());
    }
    st.orchestration
        .core
        .insert_agent(AgentRow {
            agent_uuid: "v2".into(),
            handle: "v2".into(),
            display_name: "v2".into(),
            revision: 0,
            state: AgentState::Idle,
            parent_agent_uuid: None,
            worktree_uuid: Some("w1".into()),
            node_queue: Vec::new(),
            inbox: Vec::new(),
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        })
        .unwrap();

    let same_agent = BatchCommitInput {
        batch_id: "batch-to-same-active".into(),
        scope: BatchScopeKey::new("core", "store", "req-to-same-active"),
        repo_id: "repo".into(),
        changes: Vec::new(),
        defaults: BatchDefaults { role: Some("verifier".into()), program: Some("true".into()), ..Default::default() },
        items: vec![BatchCommitItem {
            task: Some(BatchTaskIdentity::OpenSpec { change: "chg".into(), org_id: "1.1".into() }),
            overrides: BatchItemOverride { worktree_uuid: Some("w1".into()), ..Default::default() },
            claim: Some(shared_claim),
            target: batch::BatchExecutionTarget::To { handle: "v1".into() },
            node_uuid: None,
            agent_uuid: None,
            worktree_uuid: None,
            attempt: None,
        }],
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: 1000,
    };
    let norm_same = batch::compute_content_fingerprint(&same_agent.fingerprint_input()).unwrap();
    validate_target_write_domains(&st, &norm_same, &same_agent).unwrap();

    let mut other_agent = same_agent;
    other_agent.items[0].target = batch::BatchExecutionTarget::To { handle: "v2".into() };
    let norm_other = batch::compute_content_fingerprint(&other_agent.fingerprint_input()).unwrap();
    assert_eq!(
        validate_target_write_domains(&st, &norm_other, &other_agent).unwrap_err().kind,
        "precondition_unmet"
    );
}

#[tokio::test]
async fn busy_agent_verifier_queues_once_across_replay_and_restart() {
    use crate::orchestration::core_sm::{QueueEntry, QueueReservation};
    use crate::orchestration::run::{TaskRef, sample_record, test_add_run};
    use crate::orchestration::verifier_assignment::VerifierDispatchBinding;

    let (core, root) = test_core();
    let now = crate::runtime::now_ms();
    {
        let mut st = core.lock();
        st.orchestration.workspaces.workspaces.insert("w1".into(), workspace("w1"));

        let mut exec_run = sample_record(NodeState::Completed);
        exec_run.run_id = "exec-run".into();
        exec_run.node_uuid = "exec-node".into();
        exec_run.agent_uuid = "driver-1".into();
        exec_run.attempt = 1;
        exec_run.terminal = None;
        exec_run.workspace_id = None;
        exec_run.work_role = Some("executor".into());
        exec_run.task = TaskRef::openspec("chg", "1.1");
        test_add_run(&mut st.orchestration.core, exec_run, NodeState::Completed);

        let mut active_run = sample_record(NodeState::Active);
        active_run.run_id = "active-run".into();
        active_run.node_uuid = "active-node".into();
        active_run.agent_uuid = "v1".into();
        active_run.attempt = 1;
        active_run.terminal = None;
        active_run.workspace_id = Some("w1".into());
        active_run.work_role = Some("executor".into());
        active_run.task = TaskRef::openspec("chg", "1.0");
        test_add_run(&mut st.orchestration.core, active_run, NodeState::Active);
        st.orchestration.core.state_mut().nodes.get_mut("active-node").unwrap().queue_reservation =
            Some(QueueReservation { agent_uuid: "v1".into(), admission_id: "adm-active".into() });
        {
            let agent = st.orchestration.core.state_mut().agents.get_mut("v1").unwrap();
            agent.state = AgentState::Active;
            agent.worktree_uuid = Some("w1".into());
            agent.node_queue = vec![QueueEntry {
                node_uuid: "active-node".into(),
                admission_id: "adm-active".into(),
                expected_attempt: 1,
            }];
        }
        st.orchestration.core.state_mut().worktree_bindings.insert("w1".into(), "v1".into());
        let mut core_copy = st.orchestration.core.clone();
        bind_test_label(&mut core_copy, &mut st.reg, "v1", "verifier-1");
        st.orchestration.core = core_copy;
        st.orchestration.save_core_state().unwrap();
    }

    let initial_input = BatchCommitInput {
        batch_id: "batch-busy-verifier".into(),
        scope: BatchScopeKey::new("core", "store", "req-busy-verifier"),
        repo_id: "repo".into(),
        changes: Vec::new(),
        defaults: BatchDefaults {
            role: Some("verifier".into()),
            program: Some("true".into()),
            ..Default::default()
        },
        items: vec![BatchCommitItem {
            task: Some(BatchTaskIdentity::OpenSpec { change: "chg".into(), org_id: "1.1".into() }),
            overrides: BatchItemOverride { worktree_uuid: Some("w1".into()), ..Default::default() },
            claim: None,
            target: batch::BatchExecutionTarget::To { handle: "verifier-1".into() },
            node_uuid: None,
            agent_uuid: None,
            worktree_uuid: None,
            attempt: None,
        }],
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: now,
    };
    let binding = VerifierDispatchBinding {
        assignment_key: "snap:chg:1.1".into(),
        snapshot_sha256: "a".repeat(64),
        task_key: "openspec:chg:id:1.1".into(),
        execution_run_id: "exec-run".into(),
        criterion_ids: vec!["crit-b".into(), "crit-a".into(), "crit-a".into()],
        replace_verify_run_id: None,
    };
    let request = BatchDispatchRequest {
        input: initial_input.clone(),
        checkout: PathBuf::from("/var/tmp"),
        auto_register: false,
        caller: Role::Planner,
        caller_work_role: Some(WorkRole::Planner),
        caller_terminal: None,
        claims: BTreeMap::new(),
        forks: BTreeMap::new(),
        verifier_bindings: BTreeMap::from([("openspec:chg:id:1.1".into(), binding.clone())]),
        window: None,
    };
    let sample = Ok(Sample {
        host: None,
        load1: 0.1,
        load5: 0.1,
        cpus: 8,
        available_bytes: 16 << 30,
        cpu_free_percent: 100,
        live_run_terminals: Some(1),
        sampled_ms: now,
    });
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };

    let mut prepared = PreparedBatch { input: initial_input.clone(), graphs: BTreeMap::new() };
    if !crate::platform::sandbox::is_supported() {
        let err = dispatch_prepared_with_sample(&call, &mut prepared, &request, None, now, sample).await.unwrap_err();
        assert_eq!(err.kind, "sandbox_unsupported_platform");
        let st = core.lock();
        assert_eq!(st.orchestration.core.state().agents["v1"].node_queue.len(), 1);
        assert!(st.orchestration.core.verifier_assignments().is_empty());
        drop(st);
        drop(call);
        drop(core);
        let _ = std::fs::remove_dir_all(&root);
        return;
    }

    let CommitOutcome::Committed(record) =
        dispatch_prepared_with_sample(&call, &mut prepared, &request, None, now, sample.clone()).await.unwrap()
    else {
        panic!("expected committed outcome");
    };
    let verify_node_uuid = record.items[0].node_uuid.clone().expect("verify node uuid");
    assert_eq!(record.items[0].state, BatchItemState::Pending);
    let runs_after_commit = {
        let st = core.lock();
        let agent = &st.orchestration.core.state().agents["v1"];
        assert_eq!(agent.state, AgentState::Active);
        assert_eq!(agent.node_queue.len(), 2);
        assert_eq!(agent.node_queue[0].node_uuid, "active-node");
        assert_eq!(agent.node_queue[1].node_uuid, verify_node_uuid);
        let assignment = st.orchestration.core.verifier_assignment("snap:chg:1.1").unwrap();
        assert!(assignment.is_active());
        assert_eq!(assignment.criterion_ids, vec!["crit-a", "crit-b"]);
        assert_eq!(assignment.execution_run_id, "exec-run");
        assert_eq!(st.orchestration.core.verifier_assignments().len(), 1);
        st.orchestration.core.runs().len()
    };

    let mut reordered_request = BatchDispatchRequest {
        input: initial_input.clone(),
        checkout: PathBuf::from("/var/tmp"),
        auto_register: false,
        caller: Role::Planner,
        caller_work_role: Some(WorkRole::Planner),
        caller_terminal: None,
        claims: BTreeMap::new(),
        forks: BTreeMap::new(),
        verifier_bindings: BTreeMap::from([(
            "openspec:chg:id:1.1".into(),
            VerifierDispatchBinding {
                criterion_ids: vec!["crit-b".into(), "crit-a".into()],
                ..binding.clone()
            },
        )]),
        window: None,
    };
    let mut replay_prepared = PreparedBatch { input: initial_input.clone(), graphs: BTreeMap::new() };
    let CommitOutcome::InProgress(replayed) =
        dispatch_prepared_with_sample(&call, &mut replay_prepared, &reordered_request, None, now, sample.clone())
            .await
            .unwrap()
    else {
        panic!("expected in-progress replay outcome");
    };
    assert_eq!(replayed.items[0].node_uuid.as_deref(), Some(verify_node_uuid.as_str()));

    for bad_binding in [
        VerifierDispatchBinding { snapshot_sha256: "b".repeat(64), ..binding.clone() },
        VerifierDispatchBinding { criterion_ids: vec!["crit-c".into()], ..binding.clone() },
        VerifierDispatchBinding { replace_verify_run_id: Some("prior-run".into()), ..binding.clone() },
    ] {
        reordered_request.verifier_bindings = BTreeMap::from([("openspec:chg:id:1.1".into(), bad_binding)]);
        let mut bad_prepared = PreparedBatch { input: initial_input.clone(), graphs: BTreeMap::new() };
        let err = dispatch_prepared_with_sample(&call, &mut bad_prepared, &reordered_request, None, now, sample.clone())
            .await
            .unwrap_err();
        assert_eq!(err.kind, batch::KIND_IDEMPOTENCY_CONFLICT);
    }

    let reloaded = CoreStore::load(&root.join("state").join(crate::orchestration::DIR)).unwrap();
    assert_eq!(reloaded.state().agents["v1"].node_queue.len(), 2);
    assert_eq!(reloaded.state().agents["v1"].node_queue[1].node_uuid, verify_node_uuid);
    assert_eq!(reloaded.verifier_assignments().len(), 1);
    assert_eq!(reloaded.runs().len(), runs_after_commit);
    {
        let mut st = core.lock();
        st.orchestration.core = reloaded;
    }

    let mut post_restart_prepared = PreparedBatch { input: initial_input, graphs: BTreeMap::new() };
    let CommitOutcome::InProgress(after_restart) =
        dispatch_prepared_with_sample(&call, &mut post_restart_prepared, &request, None, now, sample).await.unwrap()
    else {
        panic!("expected in-progress replay outcome after restart");
    };
    assert_eq!(after_restart.items[0].node_uuid.as_deref(), Some(verify_node_uuid.as_str()));
    {
        let st = core.lock();
        assert_eq!(st.orchestration.core.state().agents["v1"].node_queue.len(), 2);
        assert_eq!(st.orchestration.core.verifier_assignments().len(), 1);
        assert_eq!(st.orchestration.core.runs().len(), runs_after_commit);
    }
    drop(call);
    drop(core);
    let _ = std::fs::remove_dir_all(&root);
}

#[tokio::test]
async fn declined_verifier_dispatch_creates_no_resources_and_never_reroutes() {
    use crate::orchestration::run::{TaskRef, sample_record, test_add_run};
    use crate::orchestration::verifier_assignment::VerifierDispatchBinding;

    let (core, root) = test_core();
    let now = crate::runtime::now_ms();
    {
        let mut st = core.lock();
        let mut missing_ws = workspace("w-missing");
        missing_ws.path = root.join("missing-worktree").display().to_string();
        st.orchestration.workspaces.workspaces.insert("w-missing".into(), missing_ws);
        st.orchestration.workspaces.workspaces.insert("w-driver".into(), workspace("w-driver"));
        st.orchestration.workspaces.workspaces.insert("w2".into(), workspace("w2"));

        let mut exec_run = sample_record(NodeState::Completed);
        exec_run.run_id = "exec-run".into();
        exec_run.node_uuid = "exec-node".into();
        exec_run.agent_uuid = "driver-1".into();
        exec_run.attempt = 1;
        exec_run.terminal = None;
        exec_run.workspace_id = None;
        exec_run.work_role = Some("executor".into());
        exec_run.task = TaskRef::openspec("chg", "1.1");
        test_add_run(&mut st.orchestration.core, exec_run, NodeState::Completed);
        st.orchestration.core.state_mut().agents.get_mut("driver-1").unwrap().worktree_uuid = Some("w-driver".into());

        for (agent_uuid, wt) in [("v1", "w-missing"), ("v2", "w2")] {
            st.orchestration
                .core
                .insert_agent(AgentRow {
                    agent_uuid: agent_uuid.into(),
                    handle: agent_uuid.into(),
                    display_name: agent_uuid.into(),
                    revision: 0,
                    state: AgentState::Idle,
                    parent_agent_uuid: None,
                    worktree_uuid: Some(wt.into()),
                    node_queue: Vec::new(),
                    inbox: Vec::new(),
                    worktree_retention_intent_key: None,
                    revocation_epoch: 0,
                    sandbox_state: EnforcementState::Disabled,
                    window_mode: AgentWindowMode::Visible,
                    terminal_address: None,
                    session: None,
                })
                .unwrap();
        }
        st.orchestration.save_core_state().unwrap();
    }

    let sample = Ok(Sample {
        host: None,
        load1: 0.1,
        load5: 0.1,
        cpus: 8,
        available_bytes: 16 << 30,
        cpu_free_percent: 100,
        live_run_terminals: Some(0),
        sampled_ms: now,
    });
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    let make_input = |req_id: &str, role: &str, target: batch::BatchExecutionTarget, wt: &str| BatchCommitInput {
        batch_id: format!("batch-{req_id}"),
        scope: BatchScopeKey::new("core", "store", req_id),
        repo_id: "repo".into(),
        changes: Vec::new(),
        defaults: BatchDefaults { role: Some(role.into()), program: Some("true".into()), ..Default::default() },
        items: vec![BatchCommitItem {
            task: Some(BatchTaskIdentity::OpenSpec { change: "chg".into(), org_id: "1.1".into() }),
            overrides: BatchItemOverride { worktree_uuid: Some(wt.into()), ..Default::default() },
            claim: None,
            target,
            node_uuid: None,
            agent_uuid: None,
            worktree_uuid: None,
            attempt: None,
        }],
        source_sha256: BTreeMap::new(),
        scope_digest: None,
        now_ms: now,
    };
    let valid_binding = VerifierDispatchBinding {
        assignment_key: "snap:chg:1.1".into(),
        snapshot_sha256: "a".repeat(64),
        task_key: "openspec:chg:id:1.1".into(),
        execution_run_id: "exec-run".into(),
        criterion_ids: vec!["crit-1".into()],
        replace_verify_run_id: None,
    };
    let assert_clean = |core: &Arc<Core>| {
        let st = core.lock();
        assert_eq!(st.orchestration.core.state().nodes.len(), 1);
        assert_eq!(st.orchestration.core.runs().len(), 1);
        assert!(st.orchestration.core.verifier_assignments().is_empty());
        assert!(st.orchestration.core.state().batches.is_empty());
        assert!(st.orchestration.core.state().agents["v1"].node_queue.is_empty());
        assert!(st.orchestration.core.state().agents["v2"].node_queue.is_empty());
    };

    let fork_input = make_input(
        "req-decline-fork",
        "verifier",
        batch::BatchExecutionTarget::Fork { handle: "v1".into() },
        "w-missing",
    );
    let fork_req = BatchDispatchRequest {
        input: fork_input.clone(),
        checkout: PathBuf::from("/var/tmp"),
        auto_register: false,
        caller: Role::Planner,
        caller_work_role: Some(WorkRole::Planner),
        caller_terminal: None,
        claims: BTreeMap::new(),
        forks: BTreeMap::new(),
        verifier_bindings: BTreeMap::from([("openspec:chg:id:1.1".into(), valid_binding.clone())]),
        window: None,
    };
    let mut fork_prepared = PreparedBatch { input: fork_input, graphs: BTreeMap::new() };
    assert_eq!(
        dispatch_prepared_with_sample(&call, &mut fork_prepared, &fork_req, None, now, sample.clone())
            .await
            .unwrap_err()
            .kind,
        "invalid_params"
    );
    assert_clean(&core);

    if !crate::platform::sandbox::is_supported() {
        drop(call);
        drop(core);
        let _ = std::fs::remove_dir_all(&root);
        return;
    }

    for (req_id, role, target, wt, binding, expected_kind) in [
        (
            "req-decline-missing-exec",
            "verifier",
            batch::BatchExecutionTarget::To { handle: "v1".into() },
            "w-missing",
            VerifierDispatchBinding { execution_run_id: "missing-exec-run".into(), ..valid_binding.clone() },
            "not_found",
        ),
        (
            "req-decline-driver",
            "verifier",
            batch::BatchExecutionTarget::To { handle: "driver-1".into() },
            "w-driver",
            valid_binding.clone(),
            "snapshot_mismatch",
        ),
        (
            "req-decline-task",
            "verifier",
            batch::BatchExecutionTarget::To { handle: "v1".into() },
            "w-missing",
            VerifierDispatchBinding { task_key: "openspec:chg:id:9.9".into(), ..valid_binding.clone() },
            "snapshot_mismatch",
        ),
        (
            "req-decline-role",
            "executor",
            batch::BatchExecutionTarget::To { handle: "v1".into() },
            "w-missing",
            valid_binding.clone(),
            "invalid_params",
        ),
    ] {
        let input = make_input(req_id, role, target, wt);
        let req = BatchDispatchRequest {
            input: input.clone(),
            checkout: PathBuf::from("/var/tmp"),
            auto_register: false,
            caller: Role::Planner,
            caller_work_role: Some(WorkRole::Planner),
            caller_terminal: None,
            claims: BTreeMap::new(),
            forks: BTreeMap::new(),
            verifier_bindings: BTreeMap::from([("openspec:chg:id:1.1".into(), binding)]),
            window: None,
        };
        let mut prepared = PreparedBatch { input, graphs: BTreeMap::new() };
        let err = dispatch_prepared_with_sample(&call, &mut prepared, &req, None, now, sample.clone())
            .await
            .unwrap_err();
        assert_eq!(err.kind, expected_kind, "{req_id}: {}", err.message);
        assert_clean(&core);
    }

    let launch_fail_input = make_input(
        "req-launch-fail-verifier",
        "verifier",
        batch::BatchExecutionTarget::To { handle: "v1".into() },
        "w-missing",
    );
    let launch_fail_req = BatchDispatchRequest {
        input: launch_fail_input.clone(),
        checkout: PathBuf::from("/var/tmp"),
        auto_register: false,
        caller: Role::Planner,
        caller_work_role: Some(WorkRole::Planner),
        caller_terminal: None,
        claims: BTreeMap::new(),
        forks: BTreeMap::new(),
        verifier_bindings: BTreeMap::from([("openspec:chg:id:1.1".into(), valid_binding)]),
        window: None,
    };
    let mut launch_prepared = PreparedBatch { input: launch_fail_input.clone(), graphs: BTreeMap::new() };
    let CommitOutcome::Committed(failed) =
        dispatch_prepared_with_sample(&call, &mut launch_prepared, &launch_fail_req, None, now, sample.clone())
            .await
            .unwrap()
    else {
        panic!("expected committed failed launch");
    };
    assert_eq!(failed.items[0].state, BatchItemState::Failed);
    assert_eq!(failed.items[0].stage.as_deref(), Some("launch_prepare"));
    {
        let st = core.lock();
        let assignment = st.orchestration.core.verifier_assignment("snap:chg:1.1").unwrap();
        assert!(!assignment.is_active());
        assert_eq!(assignment.close_reason.as_deref(), Some("verifier_launch_failed"));
        assert!(st.orchestration.core.state().agents["v2"].node_queue.is_empty());
        assert_eq!(st.orchestration.core.runs().values().filter(|run| run.agent_uuid == "v2").count(), 0);
    }
    let mut replay_prepared = PreparedBatch { input: launch_fail_input, graphs: BTreeMap::new() };
    let CommitOutcome::Replayed(replayed) =
        dispatch_prepared_with_sample(&call, &mut replay_prepared, &launch_fail_req, None, now, sample).await.unwrap()
    else {
        panic!("expected replayed failed launch");
    };
    assert_eq!(replayed.items[0].state, BatchItemState::Failed);
    assert_eq!(replayed.items[0].node_uuid, failed.items[0].node_uuid);
    drop(call);
    drop(core);
    let _ = std::fs::remove_dir_all(&root);
}
