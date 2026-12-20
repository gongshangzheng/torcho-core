use super::*;
use crate::orchestration::batch::{BatchCommitItem, BatchDefaults, BatchItemOverride, BatchStatus};
use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
use crate::orchestration::graph::{Entry, Leaf};
use crate::orchestration::run::with_lock;
use crate::orchestration::sandbox::EnforcementState;
use std::sync::{Arc, Mutex};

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
                revision: 0,
                state: NodeState::Ready,
                attempt: 0,
                queue_reservation: None,
                wait: None,
                acceptance_gate: Some("test".into()),
                code_writers: BTreeSet::new(),
                deterministic_receipt: None,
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
            })
            .unwrap();
        bindings.push(BatchCommitItem {
            task: BatchTaskIdentity::OpenSpec { change: "change".into(), org_id: task.clone() },
            overrides: BatchItemOverride { worktree_uuid: Some(worktree.clone()), ..Default::default() },
            node_uuid: Some(node.clone()),
            agent_uuid: Some(agent.clone()),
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
        defaults: BatchDefaults { role: Some("worker".into()), ..Default::default() },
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
        None,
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

#[test]
fn failed_or_unknown_start_keeps_sibling_and_never_redispatches() {
    for outcome in [BatchItemState::Failed, BatchItemState::Unknown] {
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
        let tx = |i: usize| DispatchStartTx {
            node_uuid: transactions[i].node_uuid.clone(),
            expected_node_revision: 1,
            agent_uuid: transactions[i].agent_uuid.clone(),
            expected_agent_revision: 1,
            admission_id: transactions[i].admission_id.clone(),
        };
        let task1 = &prepared.input.items[0].task;
        let task2 = &prepared.input.items[1].task;
        start_item(&mut snapshot, &prepared.input.scope, task1, tx(0), 1001, |_| Ok(()), |_| Ok(())).unwrap();
        let record = start_item(
            &mut snapshot,
            &prepared.input.scope,
            task2,
            tx(1),
            1002,
            |_| Ok(()),
            |_| {
                Err(if outcome == BatchItemState::Failed {
                    StartFailure::Failed("connection lost".into())
                } else {
                    StartFailure::Unknown("connection lost".into())
                })
            },
        )
        .unwrap();
        assert_eq!(record.status, BatchStatus::Partial);
        assert_eq!(record.items[0].state, BatchItemState::Started);
        assert_eq!(record.items[1].state, outcome);
        assert_eq!(record.items[1].reason.as_deref(), Some("connection lost"));
        assert_eq!(record.items[1].stage.as_deref(), Some("external_start"));
        assert_eq!(snapshot.core.state().worktree_bindings.get("w2").map(String::as_str), Some("a2"));
        start_item(
            &mut snapshot,
            &prepared.input.scope,
            task2,
            tx(1),
            1003,
            |_| panic!("must not persist"),
            |_| panic!("must not restart"),
        )
        .unwrap();
    }
}
