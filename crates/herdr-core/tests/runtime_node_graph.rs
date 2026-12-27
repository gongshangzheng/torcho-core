#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, session_stopped, start, torcho_bin};
use herdr_core::orchestration::core_sm::{
    AgentRow, AgentState, AgentWindowMode, NodeKind, NodeRow, NodeState, RuntimeEdge, RuntimeEdgeKind,
    normalize_node_metadata, validate_node_summary, validate_node_title,
};
use herdr_core::orchestration::core_store::{
    CORE_STATE_FILE, CoreStore, FORMAT_VERSION, KIND_FORMAT_VERSION_MISMATCH, KIND_RECOVERY_REQUIRED, SessionRecord,
    WorktreeRecord,
};
use herdr_core::orchestration::run::DeterministicResult;
use herdr_core::orchestration::sandbox::EnforcementState;
use herdr_core::orchestration::session_root::{SessionEdge, SessionEdgeKind, SessionGraph, SessionState};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::path::PathBuf;

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(label: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "torcho-node-graph-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn mk_agent(id: &str, parent: Option<&str>, worktree: Option<&str>) -> AgentRow {
    AgentRow {
        agent_uuid: id.into(),
        handle: id.into(),
        display_name: format!("{id} display"),
        revision: 0,
        state: AgentState::Ready,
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

fn mk_node(id: &str, handle: &str, kind: NodeKind, title: &str, summary: &str, state: NodeState) -> NodeRow {
    NodeRow {
        node_uuid: id.into(),
        handle: handle.into(),
        node_kind: kind,
        title: title.into(),
        summary: summary.into(),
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

fn mk_edge(uuid: &str, kind: RuntimeEdgeKind, from: &str, to: &str, origin: &str, ms: u64) -> RuntimeEdge {
    RuntimeEdge {
        edge_uuid: uuid.into(),
        kind,
        from_node_uuid: from.into(),
        to_node_uuid: to.into(),
        created_ms: ms,
        origin: origin.into(),
    }
}

fn torcho_cmd(s: &common::Session, args: &[&str]) -> std::process::Output {
    s.program(torcho_bin()).args(args).output().expect("torcho runs")
}

#[test]
fn v6_store_persists_metadata_edges_and_fails_closed() {
    assert_eq!(FORMAT_VERSION, 6);

    let (cmd_title, cmd_summary) =
        normalize_node_metadata(NodeKind::Command, None, Some("   "), "cargo test -p herdr-core", "cargo test -p herdr-core")
            .unwrap();
    assert_eq!(cmd_title, "cargo test -p herdr-core");
    assert_eq!(cmd_summary, "cargo test -p herdr-core");

    let (explicit_title, explicit_summary) =
        normalize_node_metadata(NodeKind::Task, Some("  Explicit title  "), Some("  Explicit summary  "), "fb-t", "fb-s")
            .unwrap();
    assert_eq!(explicit_title, "Explicit title");
    assert_eq!(explicit_summary, "Explicit summary");

    assert!(validate_node_title("").is_err());
    assert!(validate_node_title("   ").is_err());
    assert!(validate_node_title("line1\nline2").is_err());
    assert!(validate_node_title(&"a".repeat(121)).is_err());
    assert!(validate_node_summary("").is_err());
    assert!(validate_node_summary(&"b".repeat(1025)).is_err());

    let bad_kind: Result<NodeKind, _> = serde_json::from_str("\"bogus\"");
    assert!(bad_kind.is_err());

    let dir = ScratchDir::new("store");
    let mut store = CoreStore::empty();
    for (idx, kind) in NodeKind::ALL.iter().enumerate() {
        store
            .insert_node(mk_node(
                &format!("n-{idx}"),
                &format!("node-{idx}"),
                *kind,
                &format!("title {}", kind.name()),
                &format!("summary {}", kind.name()),
                NodeState::Ready,
            ))
            .unwrap();
    }

    assert_eq!(store.append_edge(mk_edge("e1", RuntimeEdgeKind::Spawned, "n-0", "n-1", "test:root", 10)).unwrap(), true);
    assert_eq!(
        store.append_edge(mk_edge("e1-dup", RuntimeEdgeKind::Spawned, "n-0", "n-1", "test:root", 11)).unwrap(),
        false
    );
    assert!(store.append_edge(mk_edge("e-self", RuntimeEdgeKind::DependsOn, "n-1", "n-1", "test", 12)).is_err());
    assert!(store.append_edge(mk_edge("e-miss", RuntimeEdgeKind::DependsOn, "n-1", "missing", "test", 13)).is_err());
    assert!(store.append_edge(mk_edge("e-empty-orig", RuntimeEdgeKind::DependsOn, "n-1", "n-2", " ", 14)).is_err());
    assert!(store.append_edge(mk_edge("e-reparent", RuntimeEdgeKind::Spawned, "n-2", "n-1", "test", 15)).is_err());
    assert!(store.append_edge(mk_edge("e-cycle", RuntimeEdgeKind::Spawned, "n-1", "n-0", "test", 16)).is_err());
    assert!(store.append_edge(mk_edge("e-bad-ver", RuntimeEdgeKind::Verifies, "n-1", "n-0", "test", 17)).is_err());
    assert_eq!(store.append_edge(mk_edge("e-ver", RuntimeEdgeKind::Verifies, "n-3", "n-1", "test:verify", 18)).unwrap(), true);
    assert_eq!(store.append_edge(mk_edge("e-dep1", RuntimeEdgeKind::DependsOn, "n-1", "n-2", "test:dep", 19)).unwrap(), true);
    assert!(store.append_edge(mk_edge("e-dep-cyc", RuntimeEdgeKind::DependsOn, "n-2", "n-1", "test:dep", 20)).is_err());

    store.save(&dir.0).unwrap();
    let raw: Value = serde_json::from_slice(&std::fs::read(dir.0.join(CORE_STATE_FILE)).unwrap()).unwrap();
    assert_eq!(raw["format_version"], 6);
    assert_eq!(raw["edges"].as_array().unwrap().len(), 3);

    let reloaded = CoreStore::load(&dir.0).unwrap();
    assert_eq!(reloaded.edges().len(), 3);
    assert_eq!(reloaded.state().nodes["n-4"].node_kind, NodeKind::Command);
    assert_eq!(reloaded.state().nodes["n-4"].title, "title command");

    let bad_dir = ScratchDir::new("bad");
    std::fs::write(bad_dir.0.join(CORE_STATE_FILE), br#"{"format_version":5}"#).unwrap();
    assert_eq!(CoreStore::load(&bad_dir.0).unwrap_err().kind, KIND_FORMAT_VERSION_MISMATCH);

    std::fs::write(bad_dir.0.join(CORE_STATE_FILE), br#"{"format_version":6}"#).unwrap();
    assert_eq!(CoreStore::load(&bad_dir.0).unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    std::fs::write(
        bad_dir.0.join(CORE_STATE_FILE),
        br#"{"format_version":6,"edges":[],"nodes":{"n1":{"node_uuid":"n1","handle":"node-1","revision":0,"state":"ready","attempt":0}}}"#,
    )
    .unwrap();
    assert_eq!(CoreStore::load(&bad_dir.0).unwrap_err().kind, KIND_RECOVERY_REQUIRED);
}

#[test]
fn node_graph_rpc_and_cli_get_graph_end_to_end() {
    let s = session_stopped();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();

    let mut store = CoreStore::empty();
    let wt_a_path = s.root.join("wt-a");
    let wt_b_path = s.root.join("wt-b");
    let common_dir = s.root.join("repo/.git");
    std::fs::create_dir_all(&wt_a_path).unwrap();
    std::fs::create_dir_all(&wt_b_path).unwrap();
    std::fs::create_dir_all(&common_dir).unwrap();
    store
        .insert_worktree(WorktreeRecord {
            worktree_uuid: "wt-a".into(),
            generation: 1,
            repo_id: "repo-1".into(),
            path: wt_a_path.display().to_string(),
            branch: "feat/a".into(),
            created_ms: 1,
            common_dir: common_dir.display().to_string(),
            name: "wt-a".into(),
            machine_id: "local".into(),
            protected: false,
            remote_identity: None,
        })
        .unwrap();
    store
        .insert_worktree(WorktreeRecord {
            worktree_uuid: "wt-b".into(),
            generation: 1,
            repo_id: "repo-1".into(),
            path: wt_b_path.display().to_string(),
            branch: "feat/b".into(),
            created_ms: 1,
            common_dir: common_dir.display().to_string(),
            name: "wt-b".into(),
            machine_id: "local".into(),
            protected: false,
            remote_identity: None,
        })
        .unwrap();

    let mut a_root = mk_agent("agent-root", None, Some("wt-a"));
    a_root.node_queue.push(herdr_core::orchestration::core_sm::QueueEntry {
        node_uuid: "node-root".into(),
        admission_id: "adm-root".into(),
        expected_attempt: 0,
    });
    let mut a_task = mk_agent("agent-task", Some("agent-root"), Some("wt-a"));
    a_task.node_queue.push(herdr_core::orchestration::core_sm::QueueEntry {
        node_uuid: "node-task".into(),
        admission_id: "adm-task".into(),
        expected_attempt: 0,
    });
    let mut a_verify = mk_agent("agent-verify", Some("agent-root"), Some("wt-a"));
    a_verify.node_queue.push(herdr_core::orchestration::core_sm::QueueEntry {
        node_uuid: "node-verify".into(),
        admission_id: "adm-verify".into(),
        expected_attempt: 0,
    });
    let mut a_cmd = mk_agent("agent-cmd", None, Some("wt-a"));
    a_cmd.node_queue.push(herdr_core::orchestration::core_sm::QueueEntry {
        node_uuid: "node-cmd".into(),
        admission_id: "adm-cmd".into(),
        expected_attempt: 0,
    });
    let mut a_priv = mk_agent("agent-priv", None, Some("wt-b"));
    a_priv.node_queue.push(herdr_core::orchestration::core_sm::QueueEntry {
        node_uuid: "node-priv".into(),
        admission_id: "adm-priv".into(),
        expected_attempt: 0,
    });
    for agent in [a_root, a_task, a_verify, a_cmd, a_priv] {
        store.insert_agent(agent).unwrap();
    }

    store
        .insert_node(mk_node("node-root", "root-h", NodeKind::Root, "Session root", "Top coordination root", NodeState::Completed))
        .unwrap();
    store
        .insert_node(mk_node("node-task", "task-h", NodeKind::Task, "Implement slice", "Implement graph slice", NodeState::Active))
        .unwrap();
    store
        .insert_node(mk_node("node-verify", "verify-h", NodeKind::Verify, "Verify slice", "Check graph invariants", NodeState::Verifying))
        .unwrap();
    store
        .insert_node(mk_node("node-cmd", "cmd-h", NodeKind::Command, "cargo test", "cargo test", NodeState::Verifying))
        .unwrap();
    store
        .insert_node(mk_node("node-priv", "priv-h", NodeKind::Task, "Private task", "Other worktree task", NodeState::Ready))
        .unwrap();

    store.set_deterministic_result(
        "node-cmd",
        DeterministicResult {
            ended: true,
            outcome: "succeeded".into(),
            exit_code: Some(0),
            duration_ms: Some(42),
            output_summary: Some("ok".into()),
            failure_reason: None,
        },
    );

    store.append_edge(mk_edge("e-sp-1", RuntimeEdgeKind::Spawned, "node-root", "node-task", "dispatch:1", 10)).unwrap();
    store.append_edge(mk_edge("e-sp-2", RuntimeEdgeKind::Spawned, "node-task", "node-verify", "dispatch:2", 20)).unwrap();
    store.append_edge(mk_edge("e-sp-3", RuntimeEdgeKind::Spawned, "node-task", "node-cmd", "dispatch:3", 30)).unwrap();
    store.append_edge(mk_edge("e-vf-1", RuntimeEdgeKind::Verifies, "node-verify", "node-task", "verify:2", 40)).unwrap();
    store.append_edge(mk_edge("e-dp-priv", RuntimeEdgeKind::DependsOn, "node-task", "node-priv", "dep:cross", 50)).unwrap();

    store
        .insert_session(SessionRecord {
            session_uuid: "sess-a".into(),
            state: SessionState::Active,
            worktree_uuid: "wt-a".into(),
            graph: SessionGraph {
                root_node: "node-root".into(),
                nodes: BTreeSet::from(["node-root".into(), "node-task".into()]),
                edges: vec![SessionEdge {
                    kind: SessionEdgeKind::MainParent,
                    from_node: "node-root".into(),
                    to_node: "node-task".into(),
                    reason: "dispatch".into(),
                }],
            },
            revision: 0,
            recovery_reason: None,
        })
        .unwrap();

    store.save(&dir).unwrap();
    start(&s);

    let unauth = s.connect().call(1, "node.graph", json!({}));
    assert_eq!(unauth["error"]["data"]["kind"], "role_denied", "{unauth}");

    let bad_field = s.connect().call(
        2,
        "node.graph",
        json!({"coordinator_token": COORDINATOR, "edge_kind": "spawned"}),
    );
    assert!(bad_field.get("error").is_some(), "unknown edge_kind rejected: {bad_field}");

    let wt_a = s.connect().call(
        3,
        "node.graph",
        json!({"coordinator_token": COORDINATOR, "worktree_uuid": "wt-a"}),
    );
    let result = &wt_a["result"];
    assert_eq!(result["root_node_uuids"], json!(["node-root"]), "{wt_a}");
    assert_eq!(result["omitted_edge_count"], 1, "{wt_a}");
    let node_ids: Vec<&str> = result["nodes"].as_array().unwrap().iter().map(|n| n["node_uuid"].as_str().unwrap()).collect();
    assert_eq!(node_ids, vec!["node-cmd", "node-root", "node-task", "node-verify"], "{wt_a}");
    assert_eq!(result["edges"].as_array().unwrap().len(), 4, "{wt_a}");

    let task_node = result["nodes"].as_array().unwrap().iter().find(|n| n["node_uuid"] == "node-task").unwrap();
    assert_eq!(task_node["node_kind"], "task");
    assert_eq!(task_node["title"], "Implement slice");
    assert_eq!(task_node["summary"], "Implement graph slice");
    assert_eq!(task_node["parent_node_uuids"], json!(["node-root"]));
    assert_eq!(task_node["agent_parent_uuid"], "agent-root");

    let cmd_node = result["nodes"].as_array().unwrap().iter().find(|n| n["node_uuid"] == "node-cmd").unwrap();
    assert_eq!(cmd_node["node_kind"], "command");
    assert_eq!(cmd_node["command"]["exit_code"], 0);
    assert_eq!(cmd_node["command"]["output_summary"], "ok");
    assert!(cmd_node["command"].get("stdout_path").is_none());

    let sess = s.connect().call(
        4,
        "node.graph",
        json!({"coordinator_token": COORDINATOR, "session_uuid": "sess-a"}),
    );
    let sess_ids: Vec<&str> =
        sess["result"]["nodes"].as_array().unwrap().iter().map(|n| n["node_uuid"].as_str().unwrap()).collect();
    assert_eq!(sess_ids, vec!["node-root", "node-task"], "{sess}");

    let sliced_1 = s.connect().call(
        5,
        "node.graph",
        json!({"coordinator_token": COORDINATOR, "node_id": "task-h"}),
    );
    let sliced_2 = s.connect().call(
        6,
        "node.graph",
        json!({"coordinator_token": COORDINATOR, "node_id": "task-h"}),
    );
    assert_eq!(sliced_1["result"], sliced_2["result"]);
    assert_eq!(sliced_1["result"]["selected_node_uuid"], "node-task");
    let slice_ids: Vec<&str> =
        sliced_1["result"]["nodes"].as_array().unwrap().iter().map(|n| n["node_uuid"].as_str().unwrap()).collect();
    assert_eq!(slice_ids, vec!["node-cmd", "node-priv", "node-root", "node-task", "node-verify"].into_iter().filter(|id| *id != "node-priv").collect::<Vec<_>>());

    let cli_graph = torcho_cmd(&s, &["--json", "get", "task-h", "--graph"]);
    assert!(cli_graph.status.success(), "stderr={}", String::from_utf8_lossy(&cli_graph.stderr));
    let cli_json: Value = serde_json::from_slice(&cli_graph.stdout).unwrap();
    assert_eq!(cli_json, sliced_1["result"]);

    let conflict_batch = torcho_cmd(&s, &["--json", "get", "--graph", "--batch", "req-1"]);
    assert!(!conflict_batch.status.success());

    let conflict_multi = torcho_cmd(&s, &["--json", "get", "--graph", "n1", "n2"]);
    assert!(!conflict_multi.status.success());

    let removed_graph_verb = torcho_cmd(&s, &["graph", "demo"]);
    assert!(!removed_graph_verb.status.success());
}
