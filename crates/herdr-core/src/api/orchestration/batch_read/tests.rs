use super::*;
use crate::orchestration::batch::{
    BatchCommitInput, BatchCommitItem, BatchDefaults, BatchItemOverride, BatchScopeKey, BatchTable, BatchTaskIdentity,
};
use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
use crate::orchestration::core_store::OutboxIntentKind;
use crate::orchestration::graph::{self, Conflict, Crash, HeldBy, LeafReport};
use crate::orchestration::run::sample_record;
use crate::orchestration::sandbox::EnforcementState;
use crate::orchestration::types::WorkspaceRecord;
use std::collections::BTreeMap;

fn run(id: &str) -> RunSnapshot {
    RunSnapshot {
        run_uuid: format!("run-{id}"),
        node_uuid: id.into(),
        agent_uuid: format!("agent-{id}"),
        decision_pending: None,
        worktree_uuid: Some(format!("worktree-{id}")),
        attempt: 1,
        state: "verifying".into(),
        revision: 3,
        summary: Some("waiting".into()),
        outcome: None,
        ended: None,
        exit_code: None,
        duration_ms: None,
        output_summary: None,
        failure_reason: None,
        full: RunView {
            run_id: format!("run-{id}"),
            run_uuid: Some(format!("run-{id}")),
            node_uuid: Some(id.into()),
            agent_uuid: Some(format!("agent-{id}")),
            decision_pending: None,
            attempt: 1,
            state: "verifying".into(),
            role: "worker".into(),
            work_role: "code".into(),
            acceptance: vec!["check".into()],
            survival: "default".into(),
            reclaim_policy: "default".into(),
            terminal: None,
            workspace_id: None,
            machine: None,
            change: "change".into(),
            leaf: "leaf".into(),
            source: None,
            task_id: None,
            title: None,
            claim: None,
            park_reason: None,
            report_status: "pending".into(),
            report_location: None,
            outcome: None,
            parent_terminal: None,
            parent_exited_ms: None,
            handover: None,
            rounds: vec![],
            chain: None,
            latest_commit: None,
            hot_dirs: Vec::new(),
            hot_info_error: None,
            ended: None,
            exit_code: None,
            duration_ms: None,
            output_summary: None,
            failure_reason: None,
        },
    }
}

#[test]
fn run_selection_is_ordered_atomic_and_minimal() {
    let runs = BTreeMap::from([("a".into(), run("a")), ("b".into(), run("b"))]);
    let before = serde_json::to_value(&runs).unwrap();
    let ids = vec!["b".into(), "a".into(), "b".into()];
    let minimal = run_get_batch(&runs, &ids, false).unwrap();
    assert_eq!(minimal.items.iter().map(|r| r.minimal.node_uuid.as_str()).collect::<Vec<_>>(), ["b", "a", "b"]);
    assert!(serde_json::to_value(&minimal).unwrap()["items"][0].get("full").is_none());
    assert_eq!(run_get_batch(&runs, &ids, true).unwrap().items[0].full.as_ref().unwrap().acceptance[0], "check");
    let err = run_get_batch(&runs, &["x".into(), "a".into(), "y".into()], true).unwrap_err();
    assert_eq!(err.kind, "not_found");
    assert!(err.message.contains("x") && err.message.contains("y"));
    assert_eq!(serde_json::to_value(&runs).unwrap(), before);
}

#[test]
fn batch_lookup_is_scoped_and_atomic() {
    let mut table = BatchTable::empty();
    for id in ["first", "second"] {
        table
            .commit(&BatchCommitInput {
                batch_id: format!("batch-{id}"),
                scope: BatchScopeKey::new("core", "store", id),
                repo_id: "repo".into(),
                changes: vec![],
                defaults: BatchDefaults::default(),
                items: vec![BatchCommitItem {
                    task: Some(BatchTaskIdentity::Direct { task_key: id.into() }),
                    overrides: BatchItemOverride::default(),
                    claim: None,
                    target: Default::default(),
                    node_uuid: Some("node".into()),
                    agent_uuid: Some("agent".into()),
                    worktree_uuid: None,
                    attempt: Some(1),
                }],
                source_sha256: BTreeMap::new(),
                scope_digest: None,
                now_ms: 1,
            })
            .unwrap();
    }
    let before = serde_json::to_value(&table).unwrap();
    let ids = vec!["second".to_string(), "first".to_string()];
    let found = batch_get(&table, "core", "store", &ids).unwrap();
    assert_eq!(found.items.iter().map(|i| i.request_id.as_str()).collect::<Vec<_>>(), ["second", "first"]);
    assert!(serde_json::to_string(&found).unwrap().find("effective").is_none());
    let err = batch_get(&table, "other-core", "store", &ids).unwrap_err();
    assert_eq!(err.kind, "not_found");
    assert!(err.message.contains("first") && err.message.contains("second"));
    assert_eq!(serde_json::to_value(&table).unwrap(), before);
}

#[test]
fn graph_workspace_and_terminal_reads_preserve_order_and_limits() {
    let graphs = BTreeMap::from([(
        "a".into(),
        GraphSnapshot {
            change: "a".into(),
            ready: 1,
            waves: vec![vec!["leaf".into()]],
            leaves: vec![GraphLeaf { id: "leaf".into(), files: vec![], resources: vec![], conflict_holders: vec![] }],
        },
    )]);
    assert!(graph_list(&graphs, &["a".into()], false).unwrap().items[0].leaves.is_none());
    assert!(graph_list(&graphs, &["a".into()], true).unwrap().items[0].leaves.is_some());
    let missing = graph_list(&graphs, &["x".into(), "a".into(), "y".into()], false).unwrap_err();
    assert!(missing.message.contains("x") && missing.message.contains("y"));
    let worktrees = BTreeMap::from([(
        "w".into(),
        WorktreeSnapshot {
            worktree_uuid: "w".into(),
            state: "retained".into(),
            retention_intents: vec!["agent".into()],
            active_agents: vec!["agent".into()],
            preflight: vec![],
        },
    )]);
    assert_eq!(workspace_preflight_batch(&worktrees, &["w".into()]).unwrap().items[0].active_agents, ["agent"]);
    assert_eq!(workspace_preflight_batch(&worktrees, &["missing".into()]).unwrap_err().kind, "not_found");
    let outputs = BTreeMap::from([("a".into(), TerminalSnapshot { text: "aé🙂".into(), complete: true })]);
    let reads = run_read_batch(
        &outputs,
        &[ReadRequest { id: "a".into(), max_bytes: 5 }, ReadRequest { id: "a".into(), max_bytes: 20 }],
    )
    .unwrap();
    assert_eq!(reads.items[0].text, "🙂");
    assert!(reads.items[0].truncated);
    assert_eq!(reads.items[1].text, "aé🙂");
    assert!(!reads.items[1].truncated);
    let missing = run_read_batch(
        &outputs,
        &[ReadRequest { id: "x".into(), max_bytes: 1 }, ReadRequest { id: "y".into(), max_bytes: 1 }],
    )
    .unwrap_err();
    assert!(missing.message.contains("x") && missing.message.contains("y"));
}

fn agent(uuid: &str, state: AgentState, worktree: Option<&str>) -> AgentRow {
    AgentRow {
        agent_uuid: uuid.into(),
        handle: format!("worker-{uuid}"),
        display_name: uuid.into(),
        revision: 2,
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

fn workspace(uuid: &str) -> WorkspaceRecord {
    WorkspaceRecord {
        workspace_id: uuid.into(),
        generation: 1,
        repo_id: "repo".into(),
        path: format!("/var/tmp/{uuid}"),
        branch: format!("branch-{uuid}"),
        created_ms: 1000,
        common_dir: "/var/tmp/repo/.git".into(),
        name: uuid.into(),
    }
}

#[test]
fn run_snapshots_come_from_latest_attempt_and_new_entity_rows() {
    let mut st = State::default();
    let mut older = sample_record(NodeState::Waiting);
    older.attempt = 1;
    older.task.title = Some("first".into());
    let node_uuid = older.node_uuid.clone();
    older.run_id = "run-old".into();
    older.terminal = None;
    st.orchestration.core.put_run(older.clone()).unwrap();
    let mut newer = sample_record(NodeState::Verifying);
    newer.run_id = "run-new".into();
    newer.attempt = 2;
    newer.node_uuid = node_uuid.clone();
    newer.agent_uuid = older.agent_uuid.clone();
    newer.task.title = Some("second".into());
    st.orchestration.core.put_run(newer).unwrap();
    st.orchestration
        .core
        .insert_node(NodeRow {
            node_uuid: node_uuid.clone(),
            handle: "node-1".into(),
            revision: 7,
            state: NodeState::Verifying,
            attempt: 2,
            queue_reservation: None,
            wait: None,
            park_cause: None,
            code_writers: Default::default(),
            deterministic_receipt: None,
            decision_cursor: None,
        })
        .unwrap();
    let mut worker = agent(&older.agent_uuid, AgentState::Active, Some("wt-1"));
    worker.terminal_address = Some("t7".into());
    st.orchestration.core.insert_agent(worker).unwrap();

    let snapshots = run_snapshots(&st);
    let snapshot = &snapshots["run-new"];
    assert_eq!(snapshot.node_uuid, node_uuid);
    assert_eq!(snapshot.agent_uuid, older.agent_uuid);
    assert_eq!(snapshot.worktree_uuid.as_deref(), Some("wt-1"));
    assert_eq!(snapshot.attempt, 2);
    assert_eq!(snapshot.state, "verifying");
    assert_eq!(snapshot.revision, 7);
    assert_eq!(snapshot.summary.as_deref(), Some("second"));
    assert_eq!(snapshot.full.attempt, 2);
    assert_eq!(latest_run(&st, "run-new").map(|run| run.attempt), Some(2));
    assert!(latest_run(&st, "missing").is_none());
}

#[test]
fn worktree_snapshots_read_state_retention_and_active_bindings() {
    let mut st = State::default();
    st.orchestration.workspaces.workspaces.insert("wt-1".into(), workspace("wt-1"));
    st.orchestration.workspaces.workspaces.insert("wt-2".into(), workspace("wt-2"));
    let mut retained = agent("a1", AgentState::Active, Some("wt-1"));
    retained.worktree_retention_intent_key = Some(("a1".into(), "wt-1".into()));
    st.orchestration.core.insert_agent(retained).unwrap();
    st.orchestration.core.insert_agent(agent("a2", AgentState::Retired, Some("wt-1"))).unwrap();
    st.orchestration.core.state_mut().worktree_bindings.insert("wt-1".into(), "a1".into());
    assert!(st.orchestration.core.enqueue_intent(
        "retain-a3".into(),
        OutboxIntentKind::WorktreeRetain { agent_uuid: "a3".into(), worktree_uuid: "wt-1".into() },
    ));

    let leased = worktree_snapshot(&st, "wt-1").unwrap();
    assert_eq!(leased.state, "leased");
    assert_eq!(leased.active_agents, ["a1"]);
    assert_eq!(leased.retention_intents, ["a1", "a3"]);
    assert!(leased.preflight.is_empty());
    let retained = worktree_snapshot(&st, "wt-2").unwrap();
    assert_eq!(retained.state, "retained");
    assert!(retained.active_agents.is_empty());
    assert!(worktree_snapshot(&st, "missing").is_none());
}

#[test]
fn graph_snapshots_layer_runnable_waves_and_name_conflict_holders() {
    let ready = |id: &str, position: &str, dependencies: Vec<&str>| graph::Leaf {
        id: id.into(),
        position: position.into(),
        state: "TODO".into(),
        entry: graph::Entry { ready: true, blocked_by: Vec::new() },
        dependencies: dependencies.into_iter().map(str::to_string).collect(),
        ..Default::default()
    };
    let leaves = vec![
        okay_leaf("a", "1.1"),
        ready("b", "1.2", vec!["a"]),
        graph::Leaf { id: "done".into(), position: "1.3".into(), state: "DONE".into(), ..Default::default() },
    ];
    let report = graph::Report {
        counts: graph::Counts { ready: 2, ..Default::default() },
        leaves: vec![
            LeafReport { id: "a".into(), ..Default::default() },
            LeafReport {
                id: "b".into(),
                conflicts: vec![Conflict {
                    candidate: "b".into(),
                    candidate_position: "1.2".into(),
                    holder: HeldBy::Run {
                        run_id: "holder-run".into(),
                        attempt: 1,
                        state: "active".into(),
                        leaf: "x".into(),
                        position: "2.1".into(),
                    },
                    crash: Crash::Resource { token: "gpu".into() },
                    wait: None,
                    cancel: None,
                }],
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let snapshot = graph_snapshot("change", &leaves, &report);
    assert_eq!(snapshot.change, "change");
    assert_eq!(snapshot.ready, 2);
    assert_eq!(snapshot.waves, vec![vec!["a".to_string()], vec!["b".to_string()]]);
    assert_eq!(snapshot.leaves.len(), 3);
    assert_eq!(snapshot.leaves[0].id, "a");
    assert!(snapshot.leaves[0].conflict_holders.is_empty());
    assert_eq!(snapshot.leaves[1].conflict_holders, ["holder-run"]);
}

fn okay_leaf(id: &str, position: &str) -> graph::Leaf {
    graph::Leaf {
        id: id.into(),
        position: position.into(),
        state: "TODO".into(),
        entry: graph::Entry { ready: true, blocked_by: Vec::new() },
        ..Default::default()
    }
}

fn read_core() -> (std::sync::Arc<crate::runtime::Core>, std::path::PathBuf) {
    let root = crate::test_tmp().join(format!("hc-batch-read-{}", crate::platform::random_hex()));
    let paths = crate::paths::Paths {
        coordinator_token_path: root.join("torcho/coordinator.token"),
        state: root.join("state"),
        config: root.join("config.toml"),
        socket: root.join("run/core.sock"),
        holder_socket: root.join("run/core.holder.sock"),
    };
    paths.create_dirs().unwrap();
    let (mut core, root) = (
        crate::runtime::Core::start(paths, crate::api::CoreInfo { id: "test".into(), name: "test".into() }).unwrap(),
        root,
    );
    std::fs::write(root.join("holder-blocked"), b"x").unwrap();
    std::sync::Arc::get_mut(&mut core).unwrap().paths.holder_socket = root.join("holder-blocked/holder.sock");
    (core, root)
}

fn terminal(st: &mut State, id: u32, created_ms: u64) -> &mut crate::terminals::Terminal {
    st.reg
        .create_with_id(
            id,
            crate::terminals::NewTerminal {
                argv: vec!["sh".into()],
                cwd: "/var/tmp".into(),
                cols: 80,
                rows: 24,
                ..Default::default()
            },
            created_ms,
        )
        .unwrap();
    st.reg.terminals.get_mut(&id).unwrap()
}

fn screen(st: &mut State, id: u32, text: &str) {
    let mut screen = ghostty_vt::Terminal::new(80, 24, 10 << 20);
    screen.write(text.as_bytes());
    st.screens.insert(id, screen);
}

fn bound_run(id: &str, terminal: &str, pid: Option<u32>, started_ms: Option<u64>) -> Run {
    let mut record = sample_record(NodeState::Active);
    record.run_id = id.into();
    record.node_uuid = format!("node-{id}");
    record.agent_uuid = format!("agent-{id}");
    record.terminal = Some(terminal.into());
    record.bound_pid = pid;
    record.bound_started_ms = started_ms;
    record
}

#[tokio::test]
async fn batch_read_reuses_terminal_read_bounds_and_full_screen_semantics() {
    let (core, root) = read_core();
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    {
        let mut st = core.lock();
        let finished = terminal(&mut st, 1, 1000);
        finished.state = "finished".into();
        finished.printed = 1500;
        let history = (0..1500).map(|line| format!("history-{line}\r\n")).collect::<String>();
        screen(&mut st, 1, &history);
        st.orchestration.core.put_run(bound_run("finished", "t1", None, Some(1000))).unwrap();

        let full_screen = terminal(&mut st, 2, 1000);
        full_screen.pid = Some(4242);
        full_screen.program_started_ms = Some(1000);
        let mut alt = ghostty_vt::Terminal::new(80, 24, 10 << 20);
        alt.write(b"\x1b[?1049h\x1b[2;3Hfull-screen-marker");
        st.screens.insert(2, alt);
        st.orchestration.core.put_run(bound_run("full-screen", "t2", Some(4242), Some(1000))).unwrap();
    }

    let read = run_read_batch_from_core(
        &call,
        &[
            ReadRequest { id: "finished".into(), max_bytes: 1 << 20 },
            ReadRequest { id: "full-screen".into(), max_bytes: 1 << 20 },
        ],
    )
    .await
    .unwrap();

    assert_eq!(read.items.len(), 2);
    assert!(read.items[0].text.contains("history-1499"), "{read:?}");
    assert!(!read.items[0].text.contains("history-1\n"), "history beyond the terminal read bound: {read:?}");
    assert!(!read.items[0].complete, "dropped history must be reported: {read:?}");
    assert!(read.items[1].text.contains("full-screen-marker"), "{read:?}");
    assert!(!read.items[1].complete, "an unstitched full-screen read is incomplete: {read:?}");

    drop(call);
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn batch_read_skips_runs_bound_to_another_program_or_machine() {
    let (core, root) = read_core();
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    {
        let mut st = core.lock();
        let replaced = terminal(&mut st, 3, 5000);
        replaced.pid = Some(4242);
        replaced.program_started_ms = Some(5000);
        screen(&mut st, 3, "replaced-program-secret\r\n");

        let recovered = terminal(&mut st, 4, 5000);
        recovered.pid = Some(4243);
        recovered.program_started_ms = Some(5001);
        recovered.restart_delay_ms = 1500;
        screen(&mut st, 4, "recovered-program-secret\r\n");

        let local = terminal(&mut st, 5, 5000);
        local.pid = Some(4244);
        local.program_started_ms = Some(5000);
        screen(&mut st, 5, "local-terminal-secret\r\n");

        st.orchestration.core.put_run(bound_run("replaced", "t3", Some(9999), Some(5000))).unwrap();
        st.orchestration.core.put_run(bound_run("recovered", "t4", Some(4243), Some(5000))).unwrap();
        let mut remote = bound_run("remote", "t5", Some(4244), Some(5000));
        remote.machine = Some("rohan".into());
        st.orchestration.core.put_run(remote).unwrap();
        st.orchestration.core.put_run(bound_run("gone", "t99", Some(1), Some(1))).unwrap();
    }

    let error = run_read_batch_from_core(
        &call,
        &[
            ReadRequest { id: "replaced".into(), max_bytes: 4096 },
            ReadRequest { id: "recovered".into(), max_bytes: 4096 },
            ReadRequest { id: "remote".into(), max_bytes: 4096 },
            ReadRequest { id: "gone".into(), max_bytes: 4096 },
        ],
    )
    .await
    .unwrap_err();

    assert_eq!(error.kind, "not_found");
    for id in ["replaced", "recovered", "remote", "gone"] {
        assert!(error.message.contains(id), "{id} missing from {error:?}");
    }
    assert!(!format!("{error:?}").contains("secret"), "an unreadable run leaked terminal text: {error:?}");

    drop(call);
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn batch_read_returns_bound_terminals_in_request_order() {
    let (core, root) = read_core();
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    {
        let mut st = core.lock();
        let live = terminal(&mut st, 6, 1000);
        live.pid = Some(4242);
        live.program_started_ms = Some(1000);
        live.printed = 40;
        let history = (0..40).map(|line| format!("live-{line}\r\n")).collect::<String>();
        screen(&mut st, 6, &history);

        let finished = terminal(&mut st, 7, 2000);
        finished.state = "finished".into();
        finished.printed = 2;
        screen(&mut st, 7, "final-screen\r\n");

        st.orchestration.core.put_run(bound_run("live", "t6", Some(4242), Some(1000))).unwrap();
        st.orchestration.core.put_run(bound_run("finished", "t7", Some(4243), Some(2000))).unwrap();
    }

    let read = run_read_batch_from_core(
        &call,
        &[
            ReadRequest { id: "finished".into(), max_bytes: 4096 },
            ReadRequest { id: "live".into(), max_bytes: 4096 },
            ReadRequest { id: "live".into(), max_bytes: 4096 },
        ],
    )
    .await
    .unwrap();

    assert_eq!(read.items.iter().map(|item| item.id.as_str()).collect::<Vec<_>>(), ["finished", "live", "live"]);
    assert!(read.items[0].text.contains("final-screen") && read.items[0].complete, "{read:?}");
    assert!(read.items[1].text.contains("live-39") && read.items[1].complete, "{read:?}");
    assert_eq!(
        (read.items[1].text.clone(), read.items[1].complete, read.items[1].truncated),
        (read.items[2].text.clone(), read.items[2].complete, read.items[2].truncated)
    );

    drop(call);
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

struct NoopWaker;

impl std::task::Wake for NoopWaker {
    fn wake(self: std::sync::Arc<Self>) {}
}

fn poll_once<F: std::future::Future>(mut future: std::pin::Pin<&mut F>) -> std::task::Poll<F::Output> {
    let waker = std::task::Waker::from(std::sync::Arc::new(NoopWaker));
    let mut context = std::task::Context::from_waker(&waker);
    future.as_mut().poll(&mut context)
}

#[tokio::test]
async fn batch_read_fails_closed_when_run_disappears_or_rebinds_during_read() {
    let (core, root) = read_core();
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    {
        let mut st = core.lock();
        let original = terminal(&mut st, 8, 1000);
        original.pid = Some(4242);
        original.program_started_ms = Some(1000);
        let mut alt = ghostty_vt::Terminal::new(80, 24, 10 << 20);
        alt.write(b"\x1b[?1049h\x1b[?1000h\x1b[?1006h\x1b[2;3Horiginal-secret");
        assert!(!alt.wheel(true).is_empty(), "alternate screen must accept wheel events to await stitch queue");
        st.screens.insert(8, alt);

        let replacement = terminal(&mut st, 9, 2000);
        replacement.pid = Some(5555);
        replacement.program_started_ms = Some(2000);
        screen(&mut st, 9, "replacement-secret\r\n");

        st.orchestration.core.put_run(bound_run("rebind", "t8", Some(4242), Some(1000))).unwrap();
        st.orchestration.core.put_run(bound_run("gone", "t8", Some(4242), Some(1000))).unwrap();
    }

    let queue = core.lock().queues.entry(8).or_default().clone();
    {
        let guard = queue.clone().lock_owned().await;
        let rebind_requests = [ReadRequest { id: "rebind".into(), max_bytes: 4096 }];
        let mut rebind_fut = std::pin::pin!(run_read_batch_from_core(&call, &rebind_requests));
        assert!(poll_once(rebind_fut.as_mut()).is_pending(), "read must suspend inside stitch_guarded");
        core.lock().orchestration.core.put_run(bound_run("rebind", "t9", Some(5555), Some(2000))).unwrap();
        drop(guard);
        let rebind_err = rebind_fut.await.unwrap_err();
        assert_eq!(rebind_err.kind, "not_found");
        assert!(rebind_err.message.contains("rebind"), "{rebind_err:?}");
        assert!(!format!("{rebind_err:?}").contains("secret"), "rebinding leaked terminal text: {rebind_err:?}");
    }

    {
        let guard = queue.lock_owned().await;
        let gone_requests = [ReadRequest { id: "gone".into(), max_bytes: 4096 }];
        let mut gone_fut = std::pin::pin!(run_read_batch_from_core(&call, &gone_requests));
        assert!(poll_once(gone_fut.as_mut()).is_pending(), "read must suspend inside stitch_guarded");
        core.lock().orchestration.core.state_mut().runs.retain(|_, run| run.run_id != "gone");
        drop(guard);
        let gone_err = gone_fut.await.unwrap_err();
        assert_eq!(gone_err.kind, "not_found");
        assert!(gone_err.message.contains("gone"), "{gone_err:?}");
        assert!(!format!("{gone_err:?}").contains("secret"), "removed run leaked terminal text: {gone_err:?}");
    }

    drop(call);
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}
