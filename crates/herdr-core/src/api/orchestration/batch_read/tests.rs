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
        node_kind: Some(crate::orchestration::core_sm::NodeKind::Task),
        title: Some("waiting title".into()),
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
        termination_reason: None,
        stdout_path: None,
        stderr_path: None,
        stdout_summary: None,
        stderr_summary: None,
        stdout_truncated: None,
        stderr_truncated: None,
        cwd: None,
        env_keys: Vec::new(),
        full: RunView {
            run_id: format!("run-{id}"),
            handle: None,
            run_uuid: Some(format!("run-{id}")),
            node_uuid: Some(id.into()),
            node_kind: Some(crate::orchestration::core_sm::NodeKind::Task),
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
            terminal_label: None,
            workspace_id: None,
            machine: None,
            change: "change".into(),
            leaf: "leaf".into(),
            source: None,
            task_id: None,
            title: None,
            summary: Some("waiting".into()),
            claim: None,
            park_reason: None,
            wake_payloads: Vec::new(),
            release_records: Vec::new(),
            pause_records: Vec::new(),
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
            exit_signal: None,
            verification_commit: None,
            acceptance_recorded: None,
            duration_ms: None,
            output_summary: None,
            failure_reason: None,
            termination_reason: None,
            stdout_path: None,
            stderr_path: None,
            stdout_summary: None,
            stderr_summary: None,
            stdout_truncated: None,
            stderr_truncated: None,
            cwd: None,
            env_keys: Vec::new(),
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
    let store_err = batch_get(&table, "core", "other-store", &ids).unwrap_err();
    assert_eq!(store_err.kind, "not_found");
    assert!(store_err.message.contains("first") && store_err.message.contains("second"));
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
            counts: graph::Counts { ready: 1, out_of_scope: 2, ..Default::default() },
            leaves: vec![GraphLeaf {
                id: "leaf".into(),
                files: vec![],
                resources: vec![],
                conflict_holders: vec![],
                claimable_by: vec!["agent-1".into()],
                out_of_scope: None,
            }],
        },
    )]);
    let min = graph_list(&graphs, &["a".into()], false).unwrap();
    assert!(min.items[0].leaves.is_none());
    assert_eq!(min.items[0].counts.out_of_scope, 2);
    let full = graph_list(&graphs, &["a".into()], true).unwrap();
    let full_leaves = full.items[0].leaves.as_ref().unwrap();
    assert_eq!(full_leaves[0].claimable_by, ["agent-1"]);
    assert_eq!(full_leaves[0].out_of_scope, None);
    let missing = graph_list(&graphs, &["x".into(), "a".into(), "y".into()], false).unwrap_err();
    assert!(missing.message.contains("x") && missing.message.contains("y"));
    let worktrees = BTreeMap::from([
        (
            "w1".into(),
            WorktreeSnapshot {
                worktree_uuid: "w1".into(),
                handle: "amber-fox".into(),
                state: "retained".into(),
                retention_intents: vec!["agent".into()],
                active_agents: vec!["agent".into()],
                retention_intent_handles: vec!["agent-handle".into()],
                active_agent_handles: vec!["agent-handle".into()],
                preflight: vec![],
            },
        ),
        (
            "w2".into(),
            WorktreeSnapshot {
                worktree_uuid: "w2".into(),
                handle: "blue-owl".into(),
                state: "ready".into(),
                retention_intents: vec![],
                active_agents: vec![],
                retention_intent_handles: vec![],
                active_agent_handles: vec![],
                preflight: vec![],
            },
        ),
    ]);
    let preflight = workspace_preflight_batch(&worktrees, &["w2".into(), "w1".into()]).unwrap();
    assert_eq!(
        preflight.items.iter().map(|item| item.worktree_uuid.as_str()).collect::<Vec<_>>(),
        ["w2", "w1"]
    );
    assert_eq!(preflight.items[1].active_agents, ["agent"]);
    let missing_wt = workspace_preflight_batch(&worktrees, &["missing-a".into(), "w1".into(), "missing-b".into()]).unwrap_err();
    assert_eq!(missing_wt.kind, "not_found");
    assert!(missing_wt.message.contains("missing-a") && missing_wt.message.contains("missing-b"));
    let outputs = BTreeMap::from([("a".into(), Ok(TerminalSnapshot { text: "aé🙂".into(), complete: true }))]);
    let reads = run_read_batch(
        &outputs,
        &[ReadRequest { id: "a".into(), max_bytes: 5 }, ReadRequest { id: "a".into(), max_bytes: 20 }],
    )
    .unwrap();
    assert!(reads.items[0].ok);
    assert_eq!(reads.items[0].text.as_deref(), Some("🙂"));
    assert_eq!(reads.items[0].truncated, Some(true));
    assert_eq!(reads.items[0].complete, Some(false));
    assert!(reads.items[1].ok);
    assert_eq!(reads.items[1].text.as_deref(), Some("aé🙂"));
    assert_eq!(reads.items[1].truncated, Some(false));
    assert_eq!(reads.items[1].complete, Some(true));
    let missing = run_read_batch(
        &outputs,
        &[ReadRequest { id: "x".into(), max_bytes: 1 }, ReadRequest { id: "y".into(), max_bytes: 1 }],
    )
    .unwrap();
    assert_eq!(missing.items.len(), 2);
    assert!(!missing.items[0].ok && missing.items[0].text.is_none());
    assert_eq!(missing.items[0].error.as_ref().map(|e| e.kind.as_str()), Some("not_found"));
    assert!(missing.items[0].error.as_ref().unwrap().message.contains("x"));
    assert!(!missing.items[1].ok && missing.items[1].text.is_none());
    assert_eq!(missing.items[1].error.as_ref().map(|e| e.kind.as_str()), Some("not_found"));
    assert!(missing.items[1].error.as_ref().unwrap().message.contains("y"));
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
            node_kind: crate::orchestration::core_sm::NodeKind::Task,
            title: "second".into(),
            summary: "second".into(),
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

    let leased = worktree_metadata(&st, "wt-1").unwrap();
    assert_eq!(leased.state, "leased");
    assert_eq!(leased.active_agents, ["a1"]);
    assert_eq!(leased.retention_intents, ["a1", "a3"]);
    let retained = worktree_metadata(&st, "wt-2").unwrap();
    assert_eq!(retained.state, "retained");
    assert!(retained.active_agents.is_empty());
    assert!(worktree_metadata(&st, "missing").is_none());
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

#[test]
fn graph_snapshots_and_list_expose_claimable_by_out_of_scope_and_counts() {
    let leaves = vec![
        graph::Leaf {
            id: "in-scope".into(),
            position: "1.1".into(),
            state: "TODO".into(),
            files: vec!["crates/a.rs".into()],
            entry: graph::Entry { ready: true, blocked_by: Vec::new() },
            ..Default::default()
        },
        graph::Leaf {
            id: "out-scope".into(),
            position: "1.2".into(),
            state: "TODO".into(),
            files: vec!["docs/a.md".into()],
            entry: graph::Entry { ready: true, blocked_by: Vec::new() },
            ..Default::default()
        },
    ];
    let source = Ok(graph::GraphFacts { leaves: leaves.clone(), accepted: Ok(()) });
    let result = crate::orchestration::admission::TargetResult {
        repo_id: "repo1".into(),
        change: "demo".into(),
        agent_scopes: BTreeMap::from([(
            "agent-1".to_string(),
            crate::orchestration::authority::WriteScope::Patterns(vec!["crates/**".into()]),
        )]),
        ..Default::default()
    };
    let report = graph::report("demo", "repo1", &source, &result, &[], 1_000);
    let snapshot = graph_snapshot("demo", &leaves, &report);
    assert_eq!(snapshot.ready, 1);
    assert_eq!(snapshot.counts.ready, 1);
    assert_eq!(snapshot.counts.out_of_scope, 1);
    assert_eq!(snapshot.leaves[0].claimable_by, vec!["agent-1".to_string()]);
    assert_eq!(snapshot.leaves[0].out_of_scope, None);
    assert!(snapshot.leaves[1].claimable_by.is_empty());
    assert!(snapshot.leaves[1].out_of_scope.as_deref().is_some_and(|reason| reason.contains("docs/a.md")));

    let graphs = BTreeMap::from([("demo".into(), snapshot)]);
    let min_json = serde_json::to_value(graph_list(&graphs, &["demo".into()], false).unwrap()).unwrap();
    let min_item = &min_json["items"][0];
    assert_eq!(min_item["ready"], 1);
    assert_eq!(min_item["counts"]["ready"], 1);
    assert_eq!(min_item["counts"]["out_of_scope"], 1);
    assert!(min_item.get("leaves").is_none());

    let full_json = serde_json::to_value(graph_list(&graphs, &["demo".into()], true).unwrap()).unwrap();
    let full_item = &full_json["items"][0];
    assert_eq!(full_item["counts"]["out_of_scope"], 1);
    let in_scope = &full_item["leaves"][0];
    assert_eq!(in_scope["claimable_by"], serde_json::json!(["agent-1"]));
    assert!(in_scope.get("out_of_scope").is_none());
    let out_scope = &full_item["leaves"][1];
    assert_eq!(out_scope["claimable_by"], serde_json::json!([]));
    assert!(out_scope["out_of_scope"].as_str().is_some_and(|reason| reason.contains("docs/a.md")));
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

fn coordinator_auth() -> ReadCallerAuth {
    ReadCallerAuth { bound_run: None, coordinator_authorized: true }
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
        coordinator_auth(),
    )
    .await
    .unwrap();

    assert_eq!(read.items.len(), 2);
    assert!(read.items[0].ok && read.items[0].text.as_deref().unwrap().contains("history-1499"), "{read:?}");
    assert!(!read.items[0].text.as_deref().unwrap().contains("history-1\n"), "history beyond the terminal read bound: {read:?}");
    assert_eq!(read.items[0].complete, Some(false), "dropped history must be reported: {read:?}");
    assert!(read.items[1].ok && read.items[1].text.as_deref().unwrap().contains("full-screen-marker"), "{read:?}");
    assert_eq!(read.items[1].complete, Some(false), "an unstitched full-screen read is incomplete: {read:?}");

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

    let read = run_read_batch_from_core(
        &call,
        &[
            ReadRequest { id: "replaced".into(), max_bytes: 4096 },
            ReadRequest { id: "recovered".into(), max_bytes: 4096 },
            ReadRequest { id: "remote".into(), max_bytes: 4096 },
            ReadRequest { id: "gone".into(), max_bytes: 4096 },
        ],
        coordinator_auth(),
    )
    .await
    .unwrap();

    assert_eq!(read.items.len(), 4);
    for (item, expected_id, expected_kind) in [
        (&read.items[0], "replaced", "not_found"),
        (&read.items[1], "recovered", "not_found"),
        (&read.items[2], "remote", "machine_unknown"),
        (&read.items[3], "gone", "not_found"),
    ] {
        assert_eq!(item.id, expected_id, "{item:?}");
        assert!(!item.ok, "{item:?}");
        assert!(item.text.is_none(), "an unreadable run leaked terminal text: {item:?}");
        assert_eq!(item.error.as_ref().map(|e| e.kind.as_str()), Some(expected_kind), "{item:?}");
    }
    assert!(!format!("{read:?}").contains("secret"), "an unreadable run leaked terminal text: {read:?}");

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
        coordinator_auth(),
    )
    .await
    .unwrap();

    assert_eq!(read.items.iter().map(|item| item.id.as_str()).collect::<Vec<_>>(), ["finished", "live", "live"]);
    assert!(read.items[0].ok && read.items[0].text.as_deref().unwrap().contains("final-screen") && read.items[0].complete == Some(true), "{read:?}");
    assert!(read.items[1].ok && read.items[1].text.as_deref().unwrap().contains("live-39") && read.items[1].complete == Some(true), "{read:?}");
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
        let mut rebind_fut = std::pin::pin!(run_read_batch_from_core(&call, &rebind_requests, coordinator_auth()));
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
        let mut gone_fut = std::pin::pin!(run_read_batch_from_core(&call, &gone_requests, coordinator_auth()));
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

#[test]
fn batch_read_enforces_item_count_and_response_byte_limits() {
    let too_many: Vec<ReadRequest> =
        (0..=MAX_READ_BATCH_ITEMS).map(|i| ReadRequest { id: format!("r-{i}"), max_bytes: 16 }).collect();
    let count_err = run_read_batch(&BTreeMap::new(), &too_many).unwrap_err();
    assert_eq!(count_err.kind, "invalid_params");
    assert!(count_err.message.contains("64"), "{count_err:?}");

    let item_err =
        run_read_batch(&BTreeMap::new(), &[ReadRequest { id: "r1".into(), max_bytes: MAX_READ_BATCH_BYTES + 1 }])
            .unwrap_err();
    assert_eq!(item_err.kind, "invalid_params");

    let large = "x".repeat(600 * 1024);
    let outputs = BTreeMap::from([
        ("a".into(), Ok(TerminalSnapshot { text: large.clone(), complete: true })),
        ("b".into(), Ok(TerminalSnapshot { text: large, complete: true })),
    ]);
    let size_err = run_read_batch(
        &outputs,
        &[
            ReadRequest { id: "a".into(), max_bytes: MAX_READ_BATCH_BYTES },
            ReadRequest { id: "b".into(), max_bytes: MAX_READ_BATCH_BYTES },
        ],
    )
    .unwrap_err();
    assert_eq!(size_err.kind, "response_too_large");
}

#[tokio::test]
async fn batch_read_mixed_authority_never_returns_unauthorized_text() {
    use crate::orchestration::authority::{
        AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::roles::{Operation, Role};

    let (core, root) = read_core();
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    {
        let mut st = core.lock();
        for (tid, run_id, text) in [(10, "allowed", "allowed-marker"), (11, "denied", "denied-secret")] {
            let t = terminal(&mut st, tid, 1000);
            t.pid = Some(1000 + tid);
            t.program_started_ms = Some(1000);
            screen(&mut st, tid, &format!("{text}\r\n"));
            st.orchestration
                .core
                .put_run(bound_run(run_id, &format!("t{tid}"), Some(1000 + tid), Some(1000)))
                .unwrap();
        }
        let local_same_addr = terminal(&mut st, 12, 1000);
        local_same_addr.pid = Some(1012);
        local_same_addr.program_started_ms = Some(1000);
        screen(&mut st, 12, "local-fallback-secret\r\n");
        let mut remote = bound_run("remote", "t12", Some(1012), Some(1000));
        remote.machine = Some("rohan".into());
        st.orchestration.core.put_run(remote).unwrap();
        st.machines.push(crate::machines::Machine {
            name: "rohan".into(),
            target: "rohan.invalid".into(),
            via: false,
            temporary: false,
            session: None,
            id: "m-rohan".into(),
            host: "rohan".into(),
            version: "test".into(),
            keeps_running_after_logout: None,
            logout_linger_user: None,
        });
    }
    let dir = core.paths.state.join(crate::orchestration::DIR);
    let mut authority = crate::orchestration::persistence::load_authority(&dir).unwrap();
    authority.grants.insert(
        "grant-reader".into(),
        PermissionGrant {
            grant_id: "grant-reader".into(),
            parent_grant_id: None,
            issuer: Principal::Human("coordinator".into()),
            grantee: Principal::Agent("reader-agent".into()),
            domain: AuthorityDomain::ScopedGrant,
            rules: vec![PermissionRule::new(Operation::RunRead.grant_action(), "run/allowed", PermissionTier::Allow)],
            expires_at_ms: None,
            budget_limit: None,
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: None,
            preset: None,
            source: Some("test".into()),
            content_digest: None,
        },
    );
    let persistence = crate::orchestration::persistence::AuthorityPersistence::new(&dir).unwrap();
    persistence.save_deferred(authority);
    persistence.flush_blocking().unwrap();

    let requests = [
        ReadRequest { id: "allowed".into(), max_bytes: 4096 },
        ReadRequest { id: "denied".into(), max_bytes: 4096 },
        ReadRequest { id: "remote".into(), max_bytes: 4096 },
    ];
    let mixed = run_read_batch_from_core(
        &call,
        &requests,
        ReadCallerAuth { bound_run: Some(("reader-agent".into(), Role::Reviewer)), coordinator_authorized: false },
    )
    .await
    .unwrap();
    assert_eq!(mixed.items.len(), 3);
    assert!(mixed.items[0].ok && mixed.items[0].text.as_deref().unwrap().contains("allowed-marker"), "{mixed:?}");
    assert!(!mixed.items[1].ok && mixed.items[1].text.is_none(), "{mixed:?}");
    assert_eq!(mixed.items[1].error.as_ref().map(|e| e.kind.as_str()), Some("permission_denied"));
    assert!(!mixed.items[2].ok && mixed.items[2].text.is_none(), "{mixed:?}");
    assert_eq!(mixed.items[2].error.as_ref().map(|e| e.kind.as_str()), Some("permission_denied"));
    assert!(!format!("{mixed:?}").contains("secret"), "unauthorized text leaked: {mixed:?}");

    let unauth = run_read_batch_from_core(&call, &requests, ReadCallerAuth::default()).await.unwrap();
    for item in &unauth.items {
        assert!(!item.ok && item.text.is_none(), "{item:?}");
        assert_eq!(item.error.as_ref().map(|e| e.kind.as_str()), Some("permission_denied"));
    }
    assert!(!format!("{unauth:?}").contains("marker") && !format!("{unauth:?}").contains("secret"));

    drop(call);
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn terminal_read_bound_checks_original_binding_at_target() {
    let (core, root) = read_core();
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    {
        let mut st = core.lock();
        let live = terminal(&mut st, 13, 2000);
        live.pid = Some(7777);
        live.program_started_ms = Some(2000);
        screen(&mut st, 13, "remote-bound-ok\r\n");

        let recovered = terminal(&mut st, 14, 2000);
        recovered.pid = Some(8888);
        recovered.program_started_ms = Some(2001);
        recovered.restart_delay_ms = 500;
        screen(&mut st, 14, "remote-recovered-secret\r\n");
    }

    let ok = crate::api::terminal_io::terminal_read_bound(
        &call,
        crate::api::TerminalReadBoundParams {
            terminal: "t13".into(),
            bound_pid: Some(7777),
            bound_started_ms: Some(2000),
            max_bytes: 4096,
        },
    )
    .await
    .unwrap();
    assert!(ok.text.contains("remote-bound-ok"), "{ok:?}");

    let wrong_pid = crate::api::terminal_io::terminal_read_bound(
        &call,
        crate::api::TerminalReadBoundParams {
            terminal: "t13".into(),
            bound_pid: Some(9999),
            bound_started_ms: Some(2000),
            max_bytes: 4096,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(wrong_pid.kind, "binding_lost");

    let recovered = crate::api::terminal_io::terminal_read_bound(
        &call,
        crate::api::TerminalReadBoundParams {
            terminal: "t14".into(),
            bound_pid: Some(8888),
            bound_started_ms: Some(2000),
            max_bytes: 4096,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(recovered.kind, "binding_lost");

    let hop = crate::api::terminal_io::terminal_read_bound(
        &call,
        crate::api::TerminalReadBoundParams {
            terminal: "other/t13".into(),
            bound_pid: Some(7777),
            bound_started_ms: Some(2000),
            max_bytes: 4096,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(hop.kind, "binding_lost");

    drop(call);
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn all_orchestration_views_project_the_same_bound_terminal_label_and_clear_on_finish() {
    let mut st = State::default();
    let tid = st
        .reg
        .create(
            crate::terminals::NewTerminal {
                argv: vec!["sleep".into(), "30".into()],
                cwd: "/".into(),
                ..Default::default()
            },
            1000,
        )
        .unwrap();
    let addr = crate::terminals::address(tid);
    let label = st
        .reg
        .assign_terminal_label(
            tid,
            "ws-1",
            Some("worker-1"),
            crate::terminals::LabelSource::Workspace,
            Some("owner-a"),
        )
        .unwrap();

    let mut record = sample_record(NodeState::Active);
    record.terminal = Some(addr.clone());
    record.work_role = Some("executor".into());
    st.orchestration.core.put_run(record.clone()).unwrap();
    let node = NodeRow {
        node_uuid: record.node_uuid.clone(),
        handle: "node-1".into(),
        node_kind: crate::orchestration::core_sm::NodeKind::Task,
        title: "test node".into(),
        summary: "test node summary".into(),
        revision: 1,
        state: NodeState::Active,
        attempt: record.attempt,
        queue_reservation: None,
        wait: None,
        park_cause: None,
        code_writers: Default::default(),
        deterministic_receipt: None,
        decision_cursor: None,
    };
    st.orchestration.core.insert_node(node).unwrap();
    let run_snapshot = super::run_snapshot(&st, &record);
    assert_eq!(run_snapshot.full.terminal_label.as_ref(), Some(&label));
    assert_eq!(crate::api::orchestration::run_view_in_state(Some(&st), &record).terminal_label.as_ref(), Some(&label));
    assert_eq!(st.reg.terminal_label_view(tid).as_ref(), Some(&label));
    assert_eq!(st.reg.resolve_terminal_label_by_address(&addr).as_ref(), Some(&label));
    assert_eq!(st.reg.terminals[&tid].terminal_label.as_ref(), Some(&label));

    // Finishing the terminal clears every label projection immediately.
    st.reg.finish(tid, Some(0), None, "exited", 2000);
    assert_eq!(super::run_snapshot(&st, &record).full.terminal_label, None);
    assert_eq!(crate::api::orchestration::run_view_in_state(Some(&st), &record).terminal_label, None);
    assert_eq!(st.reg.terminal_label_view(tid), None);
    assert_eq!(st.reg.resolve_terminal_label_by_address(&addr), None);
    assert_eq!(st.reg.resolve_by_label("ws-1", "worker-1").unwrap_err().kind, "not_found");
}

#[tokio::test]
async fn workspace_preflight_batch_blocks_referenced_workspace_without_record() {
    let (core, root) = read_core();
    {
        let mut st = core.lock();
        st.orchestration.core.state_mut().worktree_bindings.insert("wt-orphan".into(), "agent-orphan".into());
    }
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    let result = workspace_preflight_batch_from_core(&call, &["wt-orphan".into()]).await.expect("preflight snapshot");
    assert_eq!(result.items.len(), 1);
    let snapshot = &result.items[0];
    assert_eq!(snapshot.worktree_uuid, "wt-orphan");
    assert_eq!(snapshot.preflight.len(), 6);
    assert!(snapshot.preflight.iter().all(|gate| gate.blocked), "{snapshot:?}");
    assert!(snapshot.preflight.iter().all(|gate| gate.fact.contains("no registered workspace record")), "{snapshot:?}");
    drop(call);
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn workspace_preflight_batch_rejects_remote_connection_before_state_probe() {
    let (mut core, root) = read_core();
    let token = "44".repeat(32);
    std::sync::Arc::get_mut(&mut core).unwrap().coordinator_digest =
        Some(crate::orchestration::identity::digest(&token).expect("digest"));
    let conn = std::sync::Arc::new(crate::wire::Conn::for_network());
    let call = crate::api::Call { core: &core, conn: Some(&conn), peer: None, plain: None, can_wait: true };
    let error = crate::api::dispatch(
        &call,
        "workspace.preflight_batch",
        serde_json::json!({"worktree_uuids": ["missing"], "coordinator_token": token}),
    )
    .await
    .expect_err("remote workspace preflight must be rejected");
    assert_eq!(error.kind, "space_mismatch", "{error:?}");
    assert!(error.message.contains("machine"), "{error:?}");
    drop(call);
    drop(conn);
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn human_acceptance_summary_projects_existing_records_and_references_spec() {
    let mut passed = sample_record(NodeState::Completed);
    passed.run_id = "run-pass".into();
    passed.task = crate::orchestration::run::TaskRef::openspec("torcho-human-attention", "leaf-1");
    passed.acceptance = vec!["cargo test --lib".into()];
    passed.evidence = crate::orchestration::run::Evidence {
        recorded: true,
        commit: Some("abc1234".into()),
        recorded_ms: Some(100),
    };
    let summary = project_human_acceptance_summary(&human_acceptance_facts_from_run(&passed, "completed", None));
    assert_eq!(summary.outcome, "passed");
    assert_eq!(summary.spec_ref.as_deref(), Some(".torcho/tspec/changes/torcho-human-attention/tasks.org#leaf-1"));
    assert_eq!(summary.criteria_commands, vec!["cargo test --lib"]);
    assert_eq!(summary.verification_commit.as_deref(), Some("abc1234"));
    assert!(summary.failed_items.is_empty());
    let rendered = format_human_acceptance_summary(&summary);
    assert!(rendered.contains("outcome=passed") && rendered.contains("spec_ref: .torcho/tspec/changes/torcho-human-attention/tasks.org#leaf-1"));
    assert!(rendered.contains("verification_commit: abc1234"));

    let mut failed = sample_record(NodeState::Failed);
    failed.run_id = "run-fail".into();
    failed.task = crate::orchestration::run::TaskRef::openspec("torcho-human-attention", "leaf-2");
    failed.acceptance = vec!["cargo test --lib".into()];
    failed.last_exit.code = Some(2);
    failed.evidence = crate::orchestration::run::Evidence {
        recorded: false,
        commit: None,
        recorded_ms: Some(200),
    };
    let failed_summary = project_human_acceptance_summary(&human_acceptance_facts_from_run(&failed, "failed", None));
    assert_eq!(failed_summary.outcome, "failed");
    assert_eq!(failed_summary.failed_items, vec!["exit_code=2", "acceptance_not_passed"]);

    let mut direct = sample_record(NodeState::Active);
    direct.run_id = "run-direct".into();
    direct.task = crate::orchestration::run::TaskRef::direct("direct-1", None);
    direct.acceptance.clear();
    let direct_summary = project_human_acceptance_summary(&human_acceptance_facts_from_run(&direct, "active", None));
    assert_eq!(direct_summary.outcome, "pending");
    assert!(direct_summary.spec_ref.is_none());
    assert_eq!(direct_summary.failed_items, vec!["no_acceptance_commands_declared"]);
}

#[test]
fn human_acceptance_summary_references_spec_without_copying_spec_text_or_writing_files() {
    let root = std::env::temp_dir().join(format!("hc-acceptance-summary-{}", crate::platform::random_hex()));
    let spec_dir = root.join(".torcho/tspec/changes/torcho-human-attention/specs/orchestration/human-attention");
    std::fs::create_dir_all(&spec_dir).unwrap();
    std::fs::write(
        spec_dir.join("spec.org"),
        "* Requirement: Acceptance\n*** Scenario: SPEC_TEXT_SENTINEL\n- *WHEN* a\n- *THEN* b\n",
    )
    .unwrap();
    let before: Vec<_> = std::fs::read_dir(&root).unwrap().map(|entry| entry.unwrap().file_name()).collect();

    let mut record = sample_record(NodeState::Completed);
    record.run_id = "run-summary".into();
    record.task = crate::orchestration::run::TaskRef::openspec("torcho-human-attention", "leaf-1");
    record.acceptance = vec!["cargo test --lib".into()];
    let summary = project_human_acceptance_summary(&human_acceptance_facts_from_run(&record, "completed", None));
    let rendered = format_human_acceptance_summary(&summary);
    assert!(rendered.contains("spec_ref: .torcho/tspec/changes/torcho-human-attention/tasks.org#leaf-1"));
    assert!(!rendered.contains("SPEC_TEXT_SENTINEL"), "summary must not copy spec prose: {rendered}");
    let after: Vec<_> = std::fs::read_dir(&root).unwrap().map(|entry| entry.unwrap().file_name()).collect();
    assert_eq!(before, after, "projection must not create files");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn human_acceptance_facts_from_view_matches_run_record_projection() {
    let mut record = sample_record(NodeState::Completed);
    record.run_id = "run-view".into();
    record.task = crate::orchestration::run::TaskRef::openspec("torcho-human-attention", "leaf-1");
    record.acceptance = vec!["cargo test --lib".into()];
    record.last_exit.signal = Some(15);
    record.evidence =
        crate::orchestration::run::Evidence { recorded: false, commit: Some("def5678".into()), recorded_ms: Some(300) };
    let view = serde_json::to_value(crate::api::orchestration::run_view_in_state(None, &record)).unwrap();
    let from_view_summary = project_human_acceptance_summary(&human_acceptance_facts_from_view(&view));
    let from_run_summary = project_human_acceptance_summary(&human_acceptance_facts_from_run(&record, "pending", None));

    assert_eq!(from_view_summary, from_run_summary);
    assert_eq!(from_view_summary.verification_commit.as_deref(), Some("def5678"));
    assert!(from_view_summary.failed_items.contains(&"signal=15".into()));
    assert!(from_view_summary.failed_items.contains(&"acceptance_not_passed".into()));
}

#[test]
fn human_acceptance_summary_projects_live_spec_scenarios_without_copying_prose() {
    let root = std::env::temp_dir().join(format!("hc-acceptance-scenarios-{}", crate::platform::random_hex()));
    let change_dir = root.join(".torcho/tspec/changes/torcho-human-attention");
    let spec_dir = change_dir.join("specs/orchestration/human-attention");
    std::fs::create_dir_all(&spec_dir).unwrap();
    std::fs::write(
        change_dir.join("tasks.org"),
        "* TODO Project summary\n:PROPERTIES:\n:ID: e04b8774-e590-4c1d-93f3-865999dc474c\n:HANDLE: leaf-1\n:END:\n** Criteria\n对应 specs/orchestration/human-attention 的 Human acceptance summary is projected from existing records 场景。\n** Evidences\nUNREFERENCED_SENTINEL\n",
    )
    .unwrap();
    std::fs::write(
        spec_dir.join("spec.org"),
        "* Requirement: Acceptance\n*** Scenario: Human acceptance summary is projected from existing records\n- *WHEN* WHEN_PROSE_SENTINEL\n- *THEN* THEN_PROSE_SENTINEL\n*** Scenario: UNREFERENCED_SENTINEL\n- *WHEN* hidden\n- *THEN* hidden\n",
    )
    .unwrap();
    let before: Vec<_> = std::fs::read_dir(&root).unwrap().map(|entry| entry.unwrap().file_name()).collect();

    let mut record = sample_record(NodeState::Completed);
    record.run_id = "run-live-spec".into();
    record.task = crate::orchestration::run::TaskRef::openspec("torcho-human-attention", "leaf-1");
    record.acceptance = vec!["cargo test --lib".into()];
    let facts = human_acceptance_facts_from_run(&record, "completed", Some(&root));
    let summary = project_human_acceptance_summary(&facts);
    let expected =
        ".torcho/tspec/changes/torcho-human-attention/specs/orchestration/human-attention/spec.org#Human acceptance summary is projected from existing records";
    assert_eq!(summary.spec_scenarios, vec![expected]);
    let rendered = format_human_acceptance_summary(&summary);
    assert!(rendered.contains(&format!("spec_scenarios: {expected}")), "{rendered}");
    assert!(!rendered.contains("WHEN_PROSE_SENTINEL"), "{rendered}");
    assert!(!rendered.contains("THEN_PROSE_SENTINEL"), "{rendered}");
    assert!(!rendered.contains("UNREFERENCED_SENTINEL"), "{rendered}");

    let mut traversal = facts;
    traversal.change = Some("../escape".into());
    let traversal_summary = project_human_acceptance_summary(&traversal);
    assert!(traversal_summary.spec_ref.is_none());
    assert!(traversal_summary.spec_scenarios.is_empty());

    let after: Vec<_> = std::fs::read_dir(&root).unwrap().map(|entry| entry.unwrap().file_name()).collect();
    assert_eq!(before, after, "projection must not create files");
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn coordinator_revocation_blocks_batch_read_immediately() {
    use crate::orchestration::authority::{
        AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::roles::Operation;

    let (core, root) = read_core();
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    {
        let mut st = core.lock();
        let t = terminal(&mut st, 20, 1000);
        t.pid = Some(2020);
        t.program_started_ms = Some(1000);
        screen(&mut st, 20, "coordinator-revoked-secret\r\n");
        st.orchestration.core.put_run(bound_run("revoked-read", &crate::terminals::address(20), Some(2020), Some(1000))).unwrap();
    }
    let dir = core.paths.state.join(crate::orchestration::DIR);
    let mut authority = crate::orchestration::persistence::load_authority(&dir).unwrap();
    authority.grants.insert(
        "g-coordinator".into(),
        PermissionGrant {
            grant_id: "g-coordinator".into(),
            parent_grant_id: None,
            issuer: Principal::Human("owner".into()),
            grantee: Principal::Human("coordinator".into()),
            domain: AuthorityDomain::ProjectAuthority,
            rules: vec![PermissionRule::new(Operation::RunRead.grant_action(), "*", PermissionTier::Allow)],
            expires_at_ms: None,
            budget_limit: None,
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status: GrantStatus::Revoked,
            bound_params_digest: None,
            preset: None,
            source: Some("test".into()),
            content_digest: None,
        },
    );
    let persistence = crate::orchestration::persistence::AuthorityPersistence::new(&dir).unwrap();
    persistence.save_deferred(authority);
    persistence.flush_blocking().unwrap();

    let read = run_read_batch_from_core(
        &call,
        &[ReadRequest { id: "revoked-read".into(), max_bytes: 4096 }],
        coordinator_auth(),
    )
    .await
    .expect("revoked coordinator grant must block run.read_batch");
    assert_eq!(read.items.len(), 1, "{read:?}");
    let item = &read.items[0];
    assert_eq!(item.id, "revoked-read");
    assert!(!item.ok, "{item:?}");
    let error = item.error.as_ref().expect("revoked read must report an error");
    assert_eq!(error.kind, "permission_denied", "{error:?}");
    assert!(
        error.message.contains("revoked") || error.message.contains("expired") || error.message.contains("inactive"),
        "{error:?}"
    );

    drop(call);
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn gate_enforces_coordinator_grant_revocation_and_corruption() {
    use crate::orchestration::authority::{
        AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::roles::Operation;
    use crate::orchestration::types::{AUTHORITY_FILE, AuthorityFile};

    let (core, root) = read_core();
    let dir = core.paths.state.join(crate::orchestration::DIR);
    let persistence = crate::orchestration::persistence::AuthorityPersistence::new(&dir).unwrap();

    assert_eq!(super::super::check_effective_authority(&core, None, true, Operation::RunKill).unwrap(), None);

    let grant = |status: GrantStatus| PermissionGrant {
        grant_id: "g-coordinator".into(),
        parent_grant_id: None,
        issuer: Principal::Human("owner".into()),
        grantee: Principal::Human("coordinator".into()),
        domain: AuthorityDomain::ProjectAuthority,
        rules: vec![PermissionRule::new(Operation::RunKill.grant_action(), "*", PermissionTier::Allow)],
        expires_at_ms: None,
        budget_limit: None,
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status,
        bound_params_digest: None,
        preset: None,
        source: Some("test".into()),
        content_digest: None,
    };
    persistence.save_deferred(AuthorityFile {
        grants: BTreeMap::from([("g-coordinator".into(), grant(GrantStatus::Active))]),
        ..AuthorityFile::default()
    });
    persistence.flush_blocking().unwrap();
    assert_eq!(super::super::check_effective_authority(&core, None, true, Operation::RunKill).unwrap(), None);
    assert_eq!(
        super::super::check_effective_authority(&core, None, true, Operation::WorkspaceRemove).unwrap_err().kind,
        "permission_denied"
    );

    persistence.save_deferred(AuthorityFile {
        grants: BTreeMap::from([("g-coordinator".into(), grant(GrantStatus::Revoked))]),
        ..AuthorityFile::default()
    });
    persistence.flush_blocking().unwrap();
    assert_eq!(
        super::super::check_effective_authority(&core, None, true, Operation::RunKill).unwrap_err().kind,
        "permission_denied"
    );

    std::fs::write(dir.join(AUTHORITY_FILE), b"{broken").unwrap();
    assert_eq!(
        super::super::check_effective_authority(&core, None, true, Operation::RunKill).unwrap_err().kind,
        "recovery_required"
    );

    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn run_view_resolves_spec_root_from_workspace_for_agent_runs() {
    let (core, root) = read_core();
    let workspace = root.join("workspace");
    let change_dir = workspace.join(".torcho/tspec/changes/torcho-human-attention");
    let spec_dir = change_dir.join("specs/orchestration/human-attention");
    std::fs::create_dir_all(&spec_dir).unwrap();
    std::fs::write(
        change_dir.join("tasks.org"),
        "* TODO Project summary\n:PROPERTIES:\n:HANDLE: leaf-ws\n:END:\n** Criteria\n对应 Human acceptance summary is projected from existing records。\n",
    )
    .unwrap();
    std::fs::write(
        spec_dir.join("spec.org"),
        "* Requirement: Acceptance\n*** Scenario: Human acceptance summary is projected from existing records\n- *WHEN* WS_PROSE_SENTINEL\n- *THEN* WS_THEN_SENTINEL\n",
    )
    .unwrap();

    let mut record = sample_record(NodeState::Completed);
    record.run_id = "run-ws".into();
    record.workspace_id = Some("wt-spec".into());
    record.task = crate::orchestration::run::TaskRef::openspec("torcho-human-attention", "leaf-ws");
    record.acceptance = vec!["cargo test --lib".into()];
    record.evidence = crate::orchestration::run::Evidence {
        recorded: true,
        commit: Some("feed123".into()),
        recorded_ms: Some(400),
    };
    let snapshot = {
        let mut st = core.lock();
        st.orchestration.workspaces.workspaces.insert(
            "wt-spec".into(),
            WorkspaceRecord {
                workspace_id: "wt-spec".into(),
                generation: 1,
                repo_id: "repo-1".into(),
                path: workspace.to_string_lossy().into_owned(),
                branch: "main".into(),
                created_ms: 1,
                common_dir: workspace.join(".git").to_string_lossy().into_owned(),
                name: "workspace".into(),
            },
        );
        super::run_snapshot(&st, &record)
    };
    assert_eq!(snapshot.cwd.as_deref(), Some(workspace.to_string_lossy().as_ref()));
    assert_eq!(snapshot.full.cwd.as_deref(), Some(workspace.to_string_lossy().as_ref()));

    let full = serde_json::to_value(&snapshot.full).unwrap();
    let summary = project_human_acceptance_summary(&human_acceptance_facts_from_view(&full));
    let expected =
        ".torcho/tspec/changes/torcho-human-attention/specs/orchestration/human-attention/spec.org#Human acceptance summary is projected from existing records";
    assert_eq!(summary.spec_scenarios, vec![expected]);
    let rendered = format_human_acceptance_summary(&summary);
    assert!(!rendered.contains("WS_PROSE_SENTINEL"), "{rendered}");
    assert!(!rendered.contains("WS_THEN_SENTINEL"), "{rendered}");

    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn barrier_clear_fails_closed_when_coordinator_grant_is_revoked_or_corrupt() {
    use crate::orchestration::authority::{
        AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::types::{AUTHORITY_FILE, AuthorityFile};

    let (mut core, root) = read_core();
    let token = "55".repeat(32);
    std::sync::Arc::get_mut(&mut core).unwrap().coordinator_digest =
        Some(crate::orchestration::identity::digest(&token).expect("digest"));
    let dir = core.paths.state.join(crate::orchestration::DIR);
    let persistence = crate::orchestration::persistence::AuthorityPersistence::new(&dir).unwrap();
    persistence.save_deferred(AuthorityFile {
        grants: BTreeMap::from([(
            "g-coordinator".into(),
            PermissionGrant {
                grant_id: "g-coordinator".into(),
                parent_grant_id: None,
                issuer: Principal::Human("owner".into()),
                grantee: Principal::Human("coordinator".into()),
                domain: AuthorityDomain::ProjectAuthority,
                rules: vec![PermissionRule::new("operation:barrier_clear", "*", PermissionTier::Allow)],
                expires_at_ms: None,
                budget_limit: None,
                revocation_epoch: 0,
                one_time: false,
                consumed: false,
                status: GrantStatus::Revoked,
                bound_params_digest: None,
                preset: None,
                source: Some("test".into()),
                content_digest: None,
            },
        )]),
        ..AuthorityFile::default()
    });
    persistence.flush_blocking().unwrap();

    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    let params = crate::api::types::BarrierClearParams {
        reason: "revoked-test".into(),
        machine: None,
        coordinator_token: Some(token.clone()),
        caller: None,
        run_capability: None,
        run_generation: None,
    };
    assert_eq!(super::super::barrier_clear(&call, params).await.unwrap_err().kind, "permission_denied");

    std::fs::write(dir.join(AUTHORITY_FILE), b"{broken").unwrap();
    let params = crate::api::types::BarrierClearParams {
        reason: "corrupt-test".into(),
        machine: None,
        coordinator_token: Some(token),
        caller: None,
        run_capability: None,
        run_generation: None,
    };
    assert_eq!(super::super::barrier_clear(&call, params).await.unwrap_err().kind, "recovery_required");

    drop(call);
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn node_run_snapshot_and_run_view_project_wake_and_release_records() {
    use crate::orchestration::types::{ReleaseKind, WaitOwner, WaitReason, WakeEventKind};

    let (core, root) = read_core();
    let run = bound_run("wake-proj", "t1", None, Some(1_000));
    let node_uuid = run.node_uuid.clone();
    {
        let mut st = core.lock();
        crate::orchestration::run::test_add_run(&mut st.orchestration.core, run.clone(), NodeState::Active);
        st.orchestration
            .core
            .apply_block(
                &node_uuid,
                WaitReason::NeedsInfo,
                &WaitOwner::Human("alice".into()),
                "missing API token scope",
                "execute",
                None,
                2_000,
            )
            .unwrap();
        st.orchestration
            .core
            .record_release_event(&node_uuid, ReleaseKind::InfoSupplied, &WaitOwner::Human("alice".into()), 3_000)
            .unwrap();
        let expected_wakes = st.orchestration.core.wake_payloads_for(&node_uuid);
        let expected_releases = st.orchestration.core.release_records_for(&node_uuid);
        assert_eq!(expected_wakes.len(), 1);
        assert_eq!(expected_wakes[0].kind, WakeEventKind::Info);
        assert_eq!(expected_releases.len(), 1);
        assert_eq!(expected_releases[0].event, ReleaseKind::InfoSupplied);

        let view = super::super::run_view_in_state(Some(&st), &run);
        assert_eq!(view.wake_payloads, expected_wakes);
        assert_eq!(view.release_records, expected_releases);

        let node = st.orchestration.core.state().nodes.get(&node_uuid).unwrap();
        let snapshot = node_run_snapshot(&st, node);
        assert_eq!(snapshot.full.wake_payloads, expected_wakes);
        assert_eq!(snapshot.full.release_records, expected_releases);
    }
    drop(core);
    std::fs::remove_dir_all(root).unwrap();
}
