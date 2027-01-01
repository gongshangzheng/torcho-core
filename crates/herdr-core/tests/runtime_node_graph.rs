#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, session_stopped, start, torcho_bin, workspace_create as rpc_workspace_create};
use herdr_core::orchestration::authority::{
    ACTION_CODE_WRITE, AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
};
use herdr_core::orchestration::core_sm::{
    AgentRow, AgentState, AgentWindowMode, NodeKind, NodeRow, NodeState, RuntimeEdge, RuntimeEdgeKind,
    normalize_node_metadata, validate_node_summary, validate_node_title,
};
use herdr_core::orchestration::core_store::{
    CORE_STATE_FILE, CoreStore, FORMAT_VERSION, KIND_FORMAT_VERSION_MISMATCH, KIND_RECOVERY_REQUIRED, SessionRecord,
    WorktreeRecord,
};
use herdr_core::orchestration::persistence::AuthorityPersistence;
use herdr_core::orchestration::run::DeterministicResult;
use herdr_core::orchestration::sandbox::EnforcementState;
use herdr_core::orchestration::session_root::{SessionEdge, SessionEdgeKind, SessionGraph, SessionState};
use herdr_core::orchestration::types::AuthorityFile;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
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
            termination_reason: Some("succeeded".into()),
            exit_code: Some(0),
            duration_ms: Some(42),
            output_summary: Some("ok".into()),
            failure_reason: None,
            stdout_path: Some("/var/tmp/private/stdout.log".into()),
            stderr_path: Some("/var/tmp/private/stderr.log".into()),
            stdout_summary: Some("ok stdout".into()),
            stderr_summary: Some("warn stderr".into()),
            stdout_truncated: Some(false),
            stderr_truncated: Some(false),
            cwd: Some("/var/tmp/work".into()),
            env_keys: vec!["CMD_KEY".into()],
        },
    );

    store.append_edge(mk_edge("e-sp-1", RuntimeEdgeKind::Spawned, "node-root", "node-task", "dispatch:1", 10)).unwrap();
    store.append_edge(mk_edge("e-sp-2", RuntimeEdgeKind::Spawned, "node-task", "node-verify", "dispatch:2", 20)).unwrap();
    store.append_edge(mk_edge("e-sp-3", RuntimeEdgeKind::Spawned, "node-task", "node-cmd", "dispatch:3", 30)).unwrap();
    store.append_edge(mk_edge("e-vf-1", RuntimeEdgeKind::Verifies, "node-verify", "node-task", "verify:2", 40)).unwrap();
    store.append_edge(mk_edge("e-dp-priv", RuntimeEdgeKind::DependsOn, "node-task", "node-priv", "dep:cross", 50)).unwrap();

    assert!(store.append_typed_edge(RuntimeEdgeKind::RetryOf, "node-task", "node-root", "retry:bad").is_err());
    assert!(store.append_typed_edge(RuntimeEdgeKind::Supersedes, "node-verify", "node-task", "sup:bad").is_err());
    assert_eq!(store.append_typed_edge(RuntimeEdgeKind::Supersedes, "node-task", "node-root", "sup:ok").unwrap(), true);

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
    assert_eq!(result["edges"].as_array().unwrap().len(), 5, "{wt_a}");

    let task_node = result["nodes"].as_array().unwrap().iter().find(|n| n["node_uuid"] == "node-task").unwrap();
    assert_eq!(task_node["node_kind"], "task");
    assert_eq!(task_node["title"], "Implement slice");
    assert_eq!(task_node["summary"], "Implement graph slice");
    assert_eq!(task_node["parent_node_uuids"], json!(["node-root"]));
    assert_eq!(task_node["agent_parent_uuid"], "agent-root");

    let cmd_node = result["nodes"].as_array().unwrap().iter().find(|n| n["node_uuid"] == "node-cmd").unwrap();
    assert_eq!(cmd_node["node_kind"], "command");
    assert_eq!(cmd_node["command"]["exit_code"], 0);
    assert_eq!(cmd_node["command"]["termination_reason"], "succeeded");
    assert_eq!(cmd_node["command"]["output_summary"], "ok");
    assert_eq!(cmd_node["command"]["stdout_summary"], "ok stdout");
    assert_eq!(cmd_node["command"]["stderr_summary"], "warn stderr");
    assert_eq!(cmd_node["command"]["stdout_truncated"], false);
    assert_eq!(cmd_node["command"]["stderr_truncated"], false);
    assert!(cmd_node["command"].get("stdout_path").is_none());
    assert!(cmd_node["command"].get("stderr_path").is_none());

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

#[test]
fn handoff_finish_creates_successor_node_and_handed_off_to_edge_and_enforces_retry_supersede_states() {
    use herdr_core::orchestration::authority::{
        AuthorityDomain, AuthorityStore, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use herdr_core::orchestration::core_sm::QueueEntry;
    use herdr_core::orchestration::core_store::{HandoffTargetInit, HandoffTargetSpec};
    use herdr_core::orchestration::handoff::{HandoffAuditRecord, HandoffMode, HandoffPhase, HandoffRequest};
    use herdr_core::orchestration::handoff_portable::PortableSourceKind;
    use herdr_core::orchestration::role_adapters::SessionRef;

    let mut store = CoreStore::empty();
    let mut source_node = mk_node("n-src", "src-h", NodeKind::Task, "Active task", "Task being handed off", NodeState::Active);
    source_node.attempt = 4;
    source_node.queue_reservation = Some(herdr_core::orchestration::core_sm::QueueReservation {
        agent_uuid: "a-src".into(),
        admission_id: "adm-old".into(),
    });
    source_node.code_writers.insert("a-src".into());
    store.insert_node(source_node).unwrap();
    store.insert_node(mk_node("n-failed", "fail-h", NodeKind::Task, "Failed task", "Failed", NodeState::Failed)).unwrap();
    store
        .insert_node(mk_node("n-cancelled", "can-h", NodeKind::Task, "Cancelled task", "Cancelled", NodeState::Cancelled))
        .unwrap();
    store.insert_node(mk_node("n-retry", "ret-h", NodeKind::Task, "Retry task", "Retries", NodeState::Ready)).unwrap();
    store
        .insert_node(mk_node("n-done", "done-h", NodeKind::Task, "Done task", "Completed", NodeState::Completed))
        .unwrap();

    assert!(store.append_typed_edge(RuntimeEdgeKind::RetryOf, "n-retry", "n-src", "retry:active").is_err());
    assert!(store.append_typed_edge(RuntimeEdgeKind::RetryOf, "n-retry", "n-done", "retry:done").is_err());
    assert_eq!(store.append_typed_edge(RuntimeEdgeKind::RetryOf, "n-retry", "n-failed", "retry:failed").unwrap(), true);
    assert_eq!(
        store.append_typed_edge(RuntimeEdgeKind::RetryOf, "n-retry", "n-cancelled", "retry:cancelled").unwrap(),
        true
    );
    assert!(store.append_typed_edge(RuntimeEdgeKind::Supersedes, "n-retry", "n-src", "sup:active").is_err());
    assert_eq!(store.append_typed_edge(RuntimeEdgeKind::Supersedes, "n-retry", "n-done", "sup:done").unwrap(), true);

    let mut a_src = mk_agent("a-src", None, Some("wt-h"));
    a_src.state = AgentState::Active;
    a_src.node_queue.push(QueueEntry { node_uuid: "n-src".into(), admission_id: "adm-old".into(), expected_attempt: 4 });
    store.insert_agent(a_src).unwrap();
    let dir = ScratchDir::new("handoff-edge");
    store.save(&dir.0).unwrap();
    let mut raw: Value = serde_json::from_slice(&std::fs::read(dir.0.join(CORE_STATE_FILE)).unwrap()).unwrap();
    raw["worktree_bindings"]["wt-h"] = json!("a-src");
    std::fs::write(dir.0.join(CORE_STATE_FILE), serde_json::to_vec(&raw).unwrap()).unwrap();
    let mut store = CoreStore::load(&dir.0).unwrap();

    let mut authority = AuthorityStore::new();
    let grant = |id: &str, agent: &str, parent: Option<&str>| PermissionGrant {
        grant_id: id.into(),
        parent_grant_id: parent.map(str::to_owned),
        issuer: if parent.is_some() { Principal::Agent("a-src".into()) } else { Principal::Human("owner".into()) },
        grantee: Principal::Agent(agent.into()),
        domain: AuthorityDomain::ScopedGrant,
        rules: vec![PermissionRule::new("code:write", "wt-h", PermissionTier::Allow)],
        expires_at_ms: Some(if parent.is_some() { 250 } else { 500 }),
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
    authority.insert_root_grant(grant("g-src", "a-src", None)).unwrap();
    authority.issue_derived_grant(grant("g-dst", "a-dst", Some("g-src")), 1).unwrap();

    let session_ref = SessionRef {
        agent: "claude".into(),
        native_session_id: "sess-1".into(),
        provider: "anthropic".into(),
        model: "claude-sonnet-4".into(),
        account_home: "/tmp/acct".into(),
    };
    let record = HandoffAuditRecord {
        request: HandoffRequest {
            handoff_id: "h-1".into(),
            source_agent_uuid: Some("a-src".into()),
            target_agent_uuid: "a-dst".into(),
            node_uuid: Some("n-src".into()),
            worktree_uuid: Some("wt-h".into()),
            expected_revision: Some(0),
            summary: "summary".into(),
            next_steps: "next".into(),
            reason: "429".into(),
            mode: HandoffMode::FullSession,
            source_kind: PortableSourceKind::Managed,
            target_cwd: None,
            source_session: session_ref.clone(),
        },
        mode: HandoffMode::FullSession,
        source_session: session_ref,
        group_uuid: None,
        references: vec![],
        source_grant_id: Some("g-src".into()),
        target_grant_id: Some("g-dst".into()),
        phase: HandoffPhase::Requested,
        actual_revision: None,
        result: None,
    };
    let spec = HandoffTargetSpec {
        agent: "claude".into(),
        model: Some("claude-sonnet-4".into()),
        provider: Some("anthropic".into()),
        account_home: Some("/tmp/acct".into()),
        args: vec![],
    };
    store
        .tx_handoff_request_with_target(
            record,
            Some(spec),
            Some(HandoffTargetInit {
                role_token: "worker".into(),
                display_name: None,
                parent_agent_uuid: None,
                state: AgentState::Ready,
                window_mode: AgentWindowMode::Visible,
            }),
            &authority,
            1,
        )
        .unwrap();
    store.tx_handoff_source_exited("h-1", "n-src", 4).unwrap();
    store.tx_handoff_release("h-1", 0, 0).unwrap();
    store.tx_handoff_admit("h-1", 1, 0, "adm-new", &authority, 1).unwrap();
    store.tx_handoff_begin_launch("h-1", "n-src", 4, "t50", None).unwrap();
    store.tx_handoff_finish("h-1", "n-src", 4, false).unwrap();
    assert!(
        !store.edges().iter().any(|e| e.kind == RuntimeEdgeKind::HandedOffTo),
        "failed handoff finish must not emit handed_off_to"
    );

    store.tx_handoff_admit("h-1", 3, 2, "adm-retry", &authority, 2).unwrap();
    store.tx_handoff_begin_launch("h-1", "n-src", 4, "t51", None).unwrap();
    store.tx_handoff_finish("h-1", "n-src", 4, true).unwrap();

    store.save(&dir.0).unwrap();
    let reloaded = CoreStore::load(&dir.0).unwrap();
    let handed: Vec<&RuntimeEdge> =
        reloaded.edges().iter().filter(|e| e.kind == RuntimeEdgeKind::HandedOffTo).collect();
    assert_eq!(handed.len(), 1);
    let edge = handed[0];
    assert_eq!(edge.from_node_uuid, "n-src");
    assert_ne!(edge.to_node_uuid, "n-src");
    assert_eq!(edge.origin, "handoff:h-1:attempt:4");
    let succ = &reloaded.state().nodes[&edge.to_node_uuid];
    assert_eq!(succ.node_kind, NodeKind::Task);
    assert_eq!(succ.title, "Active task");
    assert_eq!(succ.summary, "Task being handed off");
    assert_eq!(succ.attempt, 4);
    assert_eq!(succ.state, NodeState::Active);
    assert_eq!(succ.code_writers, BTreeSet::from(["a-dst".into()]));
    assert_eq!(reloaded.state().nodes["n-src"].state, NodeState::Active);
}

#[test]
fn cmd_dispatch_captures_separated_bounded_redacted_stdout_and_stderr_logs() {
    let s = session_stopped();
    start(&s);
    let repo = common::orchestration::scratch_repo_with_tspec(&s.root);
    let ws_json = rpc_workspace_create(&s, &repo.display().to_string(), "wcmd", "branch/wcmd", "HEAD");
    let ws_id = ws_json["workspace_id"].as_str().unwrap();

    let shell = format!(
        "printf '%05000d\\n' 1; printf 'STDOUT_ONLY_MARKER api_key=sk-1234567890abcdefghijkl {COORDINATOR}\\n'; printf 'STDERR_ONLY_MARKER\\n' >&2"
    );
    let items = serde_json::to_string(&json!([{ "cmd": shell }])).unwrap();
    let dispatch = torcho_cmd(
        &s,
        &["--json", "dispatch", &repo.display().to_string(), "req-cmd-logs", "--default-worktree", ws_id, "--input", &items],
    );
    assert!(dispatch.status.success(), "stderr={}", String::from_utf8_lossy(&dispatch.stderr));

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    let item = loop {
        let out = torcho_cmd(&s, &["--json", "get", "--batch", "req-cmd-logs"]);
        assert!(out.status.success(), "stderr={}", String::from_utf8_lossy(&out.stderr));
        let body: Value = serde_json::from_slice(&out.stdout).unwrap();
        let row = body["items"][0].clone();
        if row["ended"] == true {
            break row;
        }
        assert!(std::time::Instant::now() < deadline, "timed out waiting for cmd finish: {body}");
        std::thread::sleep(std::time::Duration::from_millis(100));
    };

    assert_eq!(item["node_kind"], "command", "{item}");
    assert_eq!(item["termination_reason"], "succeeded", "{item}");
    assert_eq!(item["exit_code"], 0, "{item}");
    let node_uuid = item["node_uuid"].as_str().unwrap();
    let stdout_path = std::path::PathBuf::from(item["stdout_path"].as_str().expect("stdout_path"));
    let stderr_path = std::path::PathBuf::from(item["stderr_path"].as_str().expect("stderr_path"));
    assert_ne!(stdout_path, stderr_path);
    assert!(stdout_path.is_file() && stderr_path.is_file());

    let raw_stdout = std::fs::read_to_string(&stdout_path).unwrap();
    let raw_stderr = std::fs::read_to_string(&stderr_path).unwrap();
    assert!(raw_stdout.len() > 5000);
    assert!(raw_stdout.contains("STDOUT_ONLY_MARKER") && !raw_stdout.contains("STDERR_ONLY_MARKER"));
    assert!(raw_stderr.contains("STDERR_ONLY_MARKER") && !raw_stderr.contains("STDOUT_ONLY_MARKER"));

    let stdout_summary = item["stdout_summary"].as_str().expect("stdout_summary");
    let stderr_summary = item["stderr_summary"].as_str().expect("stderr_summary");
    assert_eq!(item["stdout_truncated"], true, "{item}");
    assert_eq!(item["stderr_truncated"], false, "{item}");
    assert!(stdout_summary.len() <= 4096, "len={}", stdout_summary.len());
    assert!(stdout_summary.starts_with("[truncated]\n"), "{stdout_summary}");
    assert!(stdout_summary.contains("STDOUT_ONLY_MARKER"));
    assert!(!stdout_summary.contains("STDERR_ONLY_MARKER"));
    assert!(!stdout_summary.contains("sk-1234567890abcdefghijkl"));
    assert!(!stdout_summary.contains(COORDINATOR));
    assert!(stdout_summary.contains("[redacted]") || stdout_summary.contains("[REDACTED"));
    assert!(stderr_summary.contains("STDERR_ONLY_MARKER"));
    assert!(!stderr_summary.contains("STDOUT_ONLY_MARKER"));

    let graph_out = torcho_cmd(&s, &["--json", "get", node_uuid, "--graph"]);
    assert!(graph_out.status.success(), "stderr={}", String::from_utf8_lossy(&graph_out.stderr));
    let graph: Value = serde_json::from_slice(&graph_out.stdout).unwrap();
    let gnode = graph["nodes"].as_array().unwrap().iter().find(|n| n["node_uuid"] == node_uuid).unwrap();
    assert_eq!(gnode["node_kind"], "command");
    assert_eq!(gnode["command"]["termination_reason"], "succeeded");
    assert_eq!(gnode["command"]["exit_code"], 0);
    assert_eq!(gnode["command"]["stdout_truncated"], true);
    assert_eq!(gnode["command"]["stderr_truncated"], false);
    assert!(gnode["command"]["stdout_summary"].as_str().unwrap().contains("STDOUT_ONLY_MARKER"));
    assert!(gnode["command"]["stderr_summary"].as_str().unwrap().contains("STDERR_ONLY_MARKER"));
    assert!(!gnode["command"]["stdout_summary"].as_str().unwrap().contains(COORDINATOR));
    assert!(gnode["command"].get("stdout_path").is_none());
    assert!(gnode["command"].get("stderr_path").is_none());
}

#[test]
fn cmd_timeout_records_timeout_and_keeps_first_observation() {
    let s = session_stopped();
    start(&s);
    let repo = common::orchestration::scratch_repo_with_tspec(&s.root);
    let ws = workspace_create(&s, &repo, "cmd-timeout", "cmd/timeout");
    let ws_id = ws["workspace_id"].as_str().expect("workspace id");

    let items = serde_json::to_string(&json!([{
        "cmd": "sleep 5",
        "overrides": {"worktree_uuid": ws_id, "timeout_ms": 300}
    }]))
    .unwrap();
    let dispatched = torcho_ok(
        &s,
        &["--json", "dispatch", &repo.display().to_string(), "req-cmd-timeout", "--input", &items],
    );
    let item = wait_batch_item(&s, "req-cmd-timeout");
    assert_eq!(item["ended"], true, "{dispatched} {item}");
    assert_eq!(item["outcome"], "failed", "{item}");
    assert_eq!(item["termination_reason"], "timeout", "{item}");
    assert_eq!(item["failure_reason"], "timeout", "{item}");
    let duration_ms = item["duration_ms"].as_u64().expect("observed timeout duration_ms");
    assert!((250..5_000).contains(&duration_ms), "unexpected observed timeout duration {duration_ms}: {item}");
    assert!(item.get("exit_code").is_none() || item["exit_code"].is_null(), "{item}");
    let node_uuid = item["node_uuid"].as_str().expect("node uuid");
    let state = core_state(&s);
    assert_eq!(state["nodes"][node_uuid]["node_kind"], "command", "{state}");
    assert_eq!(state["nodes"][node_uuid]["state"], "failed", "{state}");

    let run = torcho_ok(&s, &["--json", "get", node_uuid]);
    assert_eq!(run["outcome"], "failed", "{run}");
    assert_eq!(run["termination_reason"], "timeout", "{run}");
    assert_eq!(run["failure_reason"], "timeout", "{run}");

    let graph = torcho_ok(&s, &["--json", "get", node_uuid, "--graph"]);
    let gnode = graph_node(&graph, node_uuid);
    assert_eq!(gnode["node_kind"], "command", "{gnode}");
    assert_eq!(gnode["command"]["ended"], true, "{gnode}");
    assert_eq!(gnode["command"]["termination_reason"], "timeout", "{gnode}");
    assert_eq!(gnode["command"]["failure_reason"], "timeout", "{gnode}");
    assert!(gnode["command"].get("exit_code").is_none(), "{gnode}");
    assert!(gnode["command"].get("stdout_path").is_none(), "{gnode}");
    assert!(gnode["command"].get("stderr_path").is_none(), "{gnode}");

    // A command that exits 0 inside the timeout window but verifies slowly must keep its
    // succeeded result when the timeout task fires after the first terminal observation.
    let ws_race = workspace_create(&s, &repo, "cmd-timeout-race", "cmd/timeout-race");
    let race_items = serde_json::to_string(&json!([{
        "cmd": "true",
        "overrides": {
            "worktree_uuid": ws_race["workspace_id"],
            "timeout_ms": 500,
            "accept": "sleep 2"
        }
    }]))
    .unwrap();
    torcho_ok(
        &s,
        &["--json", "dispatch", &repo.display().to_string(), "req-cmd-timeout-race", "--input", &race_items],
    );
    let race = wait_batch_item(&s, "req-cmd-timeout-race");
    assert_eq!(race["ended"], true, "{race}");
    assert_eq!(race["outcome"], "succeeded", "{race}");
    assert_eq!(race["termination_reason"], "succeeded", "{race}");
    assert_eq!(race["exit_code"], 0, "{race}");
    let race_node = race["node_uuid"].as_str().expect("race node");
    std::thread::sleep(std::time::Duration::from_millis(900));
    let settled = core_state(&s);
    assert!(
        matches!(settled["nodes"][race_node]["state"].as_str(), Some("verifying" | "completed")),
        "timeout task must not overwrite a succeeded first observation: {settled}"
    );
    let after = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-timeout-race"]);
    assert_eq!(after["items"][0]["outcome"], "succeeded", "{after}");
    assert_eq!(after["items"][0]["termination_reason"], "succeeded", "{after}");
    assert_eq!(after["items"][0]["exit_code"], 0, "{after}");
    let race_graph = torcho_ok(&s, &["--json", "get", race_node, "--graph"]);
    assert_eq!(graph_node(&race_graph, race_node)["command"]["termination_reason"], "succeeded");
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn cmd_cancel_and_first_terminal_observation_win() {
    let s = session_stopped();
    start(&s);
    let repo = common::orchestration::scratch_repo_with_tspec(&s.root);
    let ws = workspace_create(&s, &repo, "cmd-cancel", "cmd/cancel");
    let ws_id = ws["workspace_id"].as_str().expect("workspace id");
    let shell = common::run(&s, &["--keep"]);
    let shell_before = common::get(&s, &shell);
    assert_eq!(shell_before["state"], "live", "{shell_before}");
    let shell_pid = shell_before["pid"].as_u64().expect("shell pid");

    let items = serde_json::to_string(&json!([{
        "cmd": "sleep 30",
        "overrides": {"worktree_uuid": ws_id}
    }]))
    .unwrap();
    let out = s
        .program(torcho_bin())
        .env("HC_TERMINAL_ID", &shell)
        .args(["--json", "dispatch", &repo.display().to_string(), "req-cmd-cancel", "--input", &items])
        .output()
        .expect("torcho runs");
    assert!(
        out.status.success(),
        "torcho dispatch failed ({:?}): stdout={} stderr={}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let dispatched: Value = serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|error| panic!("torcho dispatch bad JSON ({error}): {}", String::from_utf8_lossy(&out.stdout)));
    let node_uuid = dispatched["items"][0]["node_uuid"].as_str().expect("node uuid").to_string();
    wait_node_state(&s, &node_uuid, "active");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    let running = loop {
        let body = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-cancel"]);
        let row = body["items"][0].clone();
        if row["terminal"].is_string() {
            break row;
        }
        assert!(std::time::Instant::now() < deadline, "timed out waiting for cmd terminal: {body}");
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    assert_eq!(running["attempt"], 1, "{running}");
    assert!(running["run_uuid"].is_null(), "cmd has no Run: {running}");
    let before_state = core_state(&s);
    assert!(
        before_state["agents"].as_object().is_some_and(|agents| agents.is_empty()),
        "cmd has no Agent: {before_state}"
    );
    assert!(
        before_state.get("runs").is_none_or(|runs| runs.as_object().is_some_and(|m| m.is_empty())),
        "cmd has no Run: {before_state}"
    );
    let terminal = running["terminal"].as_str().expect("cmd terminal").to_string();
    s.json(&["kill", &terminal]);

    let ended = wait_batch_item(&s, "req-cmd-cancel");
    assert_eq!(ended["ended"], true, "{ended}");
    assert_eq!(ended["outcome"], "cancelled", "{ended}");
    assert_eq!(ended["termination_reason"], "canceled", "{ended}");
    assert!(ended.get("exit_code").is_none() || ended["exit_code"].is_null(), "{ended}");
    let state = core_state(&s);
    assert_eq!(state["nodes"][&node_uuid]["state"], "cancelled", "{state}");
    let graph = torcho_ok(&s, &["--json", "get", &node_uuid, "--graph"]);
    let gnode = graph_node(&graph, &node_uuid);
    assert_eq!(gnode["command"]["ended"], true, "{gnode}");
    assert_eq!(gnode["command"]["termination_reason"], "canceled", "{gnode}");
    assert!(gnode["command"].get("exit_code").is_none(), "{gnode}");

    std::thread::sleep(std::time::Duration::from_millis(300));
    let before = std::fs::read(core_state_path(&s)).expect("core-state bytes");
    s.json(&["kill", &terminal]);
    let after = std::fs::read(core_state_path(&s)).expect("core-state bytes");
    assert_eq!(after, before, "repeated cancel of an ended command must not rewrite core-state");

    let cmd_term = common::get(&s, &terminal);
    assert_eq!(cmd_term["parent"].as_str(), Some(shell.as_str()), "command terminal keeps parent shell: {cmd_term}");
    assert_eq!(cmd_term["state"], "finished", "{cmd_term}");
    assert_eq!(cmd_term["reason"], "killed", "{cmd_term}");
    assert_eq!(cmd_term["keep"], true, "{cmd_term}");
    let shell_after = common::get(&s, &shell);
    assert_eq!(shell_after["state"], "live", "parent managed shell must stay live: {shell_after}");
    assert_eq!(shell_after["pid"].as_u64(), Some(shell_pid), "parent managed shell must not be rebuilt: {shell_after}");
    s.json(&["send", &shell, "echo shell-$((40+2))"]);
    common::wait_until("parent managed shell answers after command cancel", || {
        common::text(&s, &shell).contains("shell-42")
    });

    // A command that already exited 0 and is verifying must keep succeeded on a late kill.
    let ws_race = workspace_create(&s, &repo, "cmd-cancel-race", "cmd/cancel-race");
    let race_items = serde_json::to_string(&json!([{
        "cmd": "true",
        "overrides": {"worktree_uuid": ws_race["workspace_id"], "accept": "sleep 2"}
    }]))
    .unwrap();
    let race_dispatch = torcho_ok(
        &s,
        &["--json", "dispatch", &repo.display().to_string(), "req-cmd-cancel-race", "--input", &race_items],
    );
    let race_node = race_dispatch["items"][0]["node_uuid"].as_str().expect("race node").to_string();
    let race = wait_batch_item(&s, "req-cmd-cancel-race");
    assert_eq!(race["outcome"], "succeeded", "{race}");
    assert_eq!(race["termination_reason"], "succeeded", "{race}");
    assert_eq!(race["exit_code"], 0, "{race}");
    assert!(race["run_uuid"].is_null(), "cmd has no Run: {race}");
    let race_terminal = race["terminal"].as_str().expect("race terminal");
    s.json(&["kill", race_terminal]);
    let settled = core_state(&s);
    assert_ne!(settled["nodes"][&race_node]["state"], "cancelled", "{settled}");
    let result = &settled["deterministic_results"][&race_node];
    assert_eq!(result["outcome"], "succeeded", "{result}");
    assert_eq!(result["termination_reason"], "succeeded", "{result}");
    assert_eq!(result["exit_code"], 0, "{result}");
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn cmd_cwd_env_override_and_validation_zero_side_effects() {
    let s = session_stopped();
    start(&s);
    let repo = common::orchestration::scratch_repo_with_tspec(&s.root);
    let ws = workspace_create(&s, &repo, "cmd-cwd-env", "cmd/cwd-env");
    let ws_id = ws["workspace_id"].as_str().expect("workspace id").to_string();
    let ws_path = PathBuf::from(ws["path"].as_str().expect("workspace path"));
    let nested = ws_path.join("nested/cmd");
    std::fs::create_dir_all(&nested).unwrap();
    let nested_canon = std::fs::canonicalize(&nested).unwrap().display().to_string();

    let shell = "printf 'PWD=%s\\n' \"$PWD\"; printf 'ALPHA=%s\\n' \"$CMD_ALPHA\"; \
        if [ -n \"$CMD_BETA\" ]; then printf 'ENV_OK\\n'; fi; \
        printf 'BETA=%s\\n' \"$CMD_BETA\"";
    let dispatched = torcho_ok(
        &s,
        &[
            "--json",
            "dispatch",
            &repo.display().to_string(),
            "req-cmd-cwd-env",
            "--default-worktree",
            &ws_id,
            "--cmd",
            shell,
            "--cwd",
            "nested/cmd",
            "--env",
            "CMD_ALPHA=short-secret",
            "--env",
            "CMD_BETA=visible-ok-value",
        ],
    );
    let node_uuid = dispatched["items"][0]["node_uuid"].as_str().expect("node uuid").to_string();
    let item = wait_batch_item(&s, "req-cmd-cwd-env");
    assert_eq!(item["outcome"], "succeeded", "{item}");
    assert_eq!(item["exit_code"], 0, "{item}");
    assert_eq!(item["cwd"], nested_canon.as_str(), "{item}");
    assert_eq!(item["env_keys"], json!(["CMD_ALPHA", "CMD_BETA"]), "{item}");
    let summary = item["output_summary"].as_str().expect("output_summary");
    assert!(summary.contains("ENV_OK"), "env override reached the child: {summary}");
    assert!(summary.contains(&format!("PWD={nested_canon}")), "cwd override reached the child: {summary}");
    assert!(summary.contains("[redacted]"), "{summary}");
    assert!(!summary.contains("short-secret"), "{summary}");
    assert!(!summary.contains("visible-ok-value"), "{summary}");

    let stdout_path = PathBuf::from(item["stdout_path"].as_str().expect("stdout_path"));
    let raw = std::fs::read_to_string(&stdout_path).unwrap();
    assert!(raw.contains("ALPHA=short-secret"), "raw private log keeps the raw value: {raw}");
    assert!(raw.contains("BETA=visible-ok-value"), "{raw}");

    let state_bytes = std::fs::read(core_state_path(&s)).expect("core-state");
    let state_text = String::from_utf8_lossy(&state_bytes);
    assert!(!state_text.contains("short-secret"), "core-state must not persist env values");
    assert!(!state_text.contains("visible-ok-value"), "core-state must not persist env values");
    let terminals_text = std::fs::read_to_string(s.root.join("state/herdr-core/test/terminals.json")).unwrap();
    assert!(!terminals_text.contains("short-secret"), "terminals.json must not persist cmd env values");
    assert!(!terminals_text.contains("visible-ok-value"), "terminals.json must not persist cmd env values");

    let run = torcho_ok(&s, &["--json", "get", &node_uuid]);
    assert_eq!(run["cwd"], nested_canon.as_str(), "{run}");
    assert_eq!(run["env_keys"], json!(["CMD_ALPHA", "CMD_BETA"]), "{run}");
    let run_text = run.to_string();
    assert!(!run_text.contains("short-secret") && !run_text.contains("visible-ok-value"), "{run}");
    let batch_text = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-cwd-env"]).to_string();
    assert!(!batch_text.contains("short-secret") && !batch_text.contains("visible-ok-value"), "{batch_text}");
    let graph = torcho_ok(&s, &["--json", "get", &node_uuid, "--graph"]);
    let gnode = graph_node(&graph, &node_uuid);
    assert_eq!(gnode["command"]["env_keys"], json!(["CMD_ALPHA", "CMD_BETA"]), "{gnode}");
    assert!(gnode["command"].get("cwd").is_none(), "{gnode}");
    assert!(gnode["command"].get("stdout_path").is_none(), "{gnode}");
    assert!(gnode["command"].get("stderr_path").is_none(), "{gnode}");
    let graph_text = graph.to_string();
    assert!(!graph_text.contains("short-secret") && !graph_text.contains("visible-ok-value"), "{graph_text}");
    wait_node_state(&s, &node_uuid, "completed");

    // Explicit absolute cwd with no bound worktree works and does not inherit another command's env.
    let second_items = serde_json::to_string(&json!([{
        "cmd": "if [ -z \"$CMD_ALPHA\" ]; then printf 'NO_INHERIT\\n'; fi; printf 'CWD=%s\\n' \"$PWD\"",
        "cwd": nested_canon,
    }]))
    .unwrap();
    let second = torcho_ok(
        &s,
        &["--json", "dispatch", &repo.display().to_string(), "req-cmd-abs-cwd", "--input", &second_items],
    );
    let second_node = second["items"][0]["node_uuid"].as_str().expect("second node").to_string();
    assert!(
        second["items"][0].get("worktree_uuid").is_none() || second["items"][0]["worktree_uuid"].is_null(),
        "no worktree binding for absolute cwd: {second}"
    );
    let second_item = wait_batch_item(&s, "req-cmd-abs-cwd");
    assert_eq!(second_item["outcome"], "succeeded", "{second_item}");
    assert_eq!(second_item["cwd"], nested_canon.as_str(), "{second_item}");
    let second_summary = second_item["output_summary"].as_str().expect("second summary");
    assert!(second_summary.contains("NO_INHERIT"), "second command must not inherit first env: {second_summary}");
    assert!(second_summary.contains(&format!("CWD={nested_canon}")), "{second_summary}");
    wait_node_state(&s, &second_node, "completed");

    let state_before = std::fs::read(core_state_path(&s)).expect("core-state before invalid");
    let log_dir = s.root.join("state/herdr-core/test/orchestration/cmd-logs");
    let logs_before: Vec<_> = std::fs::read_dir(&log_dir).unwrap().map(|entry| entry.unwrap().file_name()).collect();

    let mut conn = long_conn(&s);
    let missing = nested.join("does-not-exist").display().to_string();
    let invalid_cases = [
        json!({"cmd": "   ", "cwd": nested_canon}),
        json!({"cmd": "true", "cwd": nested_canon, "env": {"BAD-KEY": "x"}}),
        json!({"cmd": "true", "cwd": nested_canon, "env": {"CMD_ALPHA": "a\u{0}b"}}),
        json!({"cmd": "true", "cwd": nested_canon, "overrides": {"timeout_ms": 0}}),
        json!({"cmd": "true", "cwd": missing}),
        json!({"cmd": "true", "overrides": {"worktree_uuid": ws_id, "cwd": "/tmp"}}),
        json!({"cmd": "true", "cwd": "nested/cmd"}),
        json!({"cmd": "true"}),
    ];
    for (index, item) in invalid_cases.iter().enumerate() {
        let reply = rpc(
            &mut conn,
            index as u64 + 10,
            "batch.dispatch",
            json!({
                "checkout": repo.display().to_string(),
                "request_id": format!("req-cmd-invalid-{index}"),
                "coordinator_token": COORDINATOR,
                "items": [item],
            }),
        );
        assert!(reply.get("error").is_some(), "invalid case {index} must be refused: {reply}");
        assert_eq!(reply["error"]["code"], -32602, "case {index}: {reply}");
        assert_eq!(reply["error"]["data"]["kind"], "invalid_params", "case {index}: {reply}");
    }
    let state_after = std::fs::read(core_state_path(&s)).expect("core-state after invalid");
    assert_eq!(state_after, state_before, "invalid dispatch requests must not mutate core-state");
    let logs_after: Vec<_> = std::fs::read_dir(&log_dir).unwrap().map(|entry| entry.unwrap().file_name()).collect();
    assert_eq!(logs_after.len(), logs_before.len(), "invalid dispatch requests must not create cmd logs");

    let cli_bad = torcho_cmd(
        &s,
        &[
            "--json",
            "dispatch",
            &repo.display().to_string(),
            "req-cmd-bad-cli-env",
            "--cmd",
            "true",
            "--cwd",
            &nested_canon,
            "--env",
            "BAD-KEY=x",
        ],
    );
    assert_eq!(cli_bad.status.code(), Some(12), "stderr={}", String::from_utf8_lossy(&cli_bad.stderr));
    let cli_err: Value = serde_json::from_slice(&cli_bad.stderr).expect("cli refusal json");
    assert_eq!(cli_err["status"], "refused", "{cli_err}");
    assert_eq!(cli_err["error"]["kind"], "invalid_params", "{cli_err}");
    let state_cli = std::fs::read(core_state_path(&s)).expect("core-state after cli invalid");
    assert_eq!(state_cli, state_before, "CLI env refusal must not mutate core-state");
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn corrupt_persisted_edges_fail_closed_on_load() {
    let dir = ScratchDir::new("corrupt-edges");
    let base_nodes = json!({
        "n1": {"node_uuid":"n1","handle":"h1","node_kind":"task","title":"t1","summary":"s1","revision":0,"state":"ready","attempt":0},
        "n2": {"node_uuid":"n2","handle":"h2","node_kind":"task","title":"t2","summary":"s2","revision":0,"state":"ready","attempt":0},
        "n3": {"node_uuid":"n3","handle":"h3","node_kind":"task","title":"t3","summary":"s3","revision":0,"state":"ready","attempt":0}
    });
    let cases: [(&str, Value); 8] = [
        ("dangling", json!([{"edge_uuid":"e1","kind":"depends_on","from_node_uuid":"n1","to_node_uuid":"missing","created_ms":1,"origin":"t"}])),
        ("self_loop", json!([{"edge_uuid":"e1","kind":"depends_on","from_node_uuid":"n1","to_node_uuid":"n1","created_ms":1,"origin":"t"}])),
        ("dup_triple", json!([
            {"edge_uuid":"e1","kind":"depends_on","from_node_uuid":"n1","to_node_uuid":"n2","created_ms":1,"origin":"t"},
            {"edge_uuid":"e2","kind":"depends_on","from_node_uuid":"n1","to_node_uuid":"n2","created_ms":2,"origin":"t"}
        ])),
        ("dup_uuid", json!([
            {"edge_uuid":"e1","kind":"depends_on","from_node_uuid":"n1","to_node_uuid":"n2","created_ms":1,"origin":"t"},
            {"edge_uuid":"e1","kind":"depends_on","from_node_uuid":"n2","to_node_uuid":"n3","created_ms":2,"origin":"t"}
        ])),
        ("multi_spawned_parent", json!([
            {"edge_uuid":"e1","kind":"spawned","from_node_uuid":"n1","to_node_uuid":"n3","created_ms":1,"origin":"t"},
            {"edge_uuid":"e2","kind":"spawned","from_node_uuid":"n2","to_node_uuid":"n3","created_ms":2,"origin":"t"}
        ])),
        ("spawned_cycle", json!([
            {"edge_uuid":"e1","kind":"spawned","from_node_uuid":"n1","to_node_uuid":"n2","created_ms":1,"origin":"t"},
            {"edge_uuid":"e2","kind":"spawned","from_node_uuid":"n2","to_node_uuid":"n1","created_ms":2,"origin":"t"}
        ])),
        ("depends_cycle", json!([
            {"edge_uuid":"e1","kind":"depends_on","from_node_uuid":"n1","to_node_uuid":"n2","created_ms":1,"origin":"t"},
            {"edge_uuid":"e2","kind":"depends_on","from_node_uuid":"n2","to_node_uuid":"n1","created_ms":2,"origin":"t"}
        ])),
        ("bad_verifies_source", json!([
            {"edge_uuid":"e1","kind":"verifies","from_node_uuid":"n1","to_node_uuid":"n2","created_ms":1,"origin":"t"}
        ])),
    ];
    for (label, edges) in cases {
        let doc = json!({
            "format_version": 6,
            "nodes": base_nodes,
            "edges": edges
        });
        std::fs::write(dir.0.join(CORE_STATE_FILE), serde_json::to_vec(&doc).unwrap()).unwrap();
        let err = CoreStore::load(&dir.0).expect_err(&format!("case {label} must fail closed"));
        assert_eq!(err.kind, KIND_RECOVERY_REQUIRED, "case {label}: {err:?}");
    }
}

#[test]
fn caller_resolution_and_mutating_rpc_edge_field_rejection() {
    use herdr_core::orchestration::run::{ClaimSnapshot, Run, TaskRef};

    let mut store = CoreStore::empty();
    store.insert_agent(mk_agent("a-1", None, None)).unwrap();
    store.insert_agent(mk_agent("a-2", None, None)).unwrap();
    store.insert_node(mk_node("n-1", "h-1", NodeKind::Task, "t1", "s1", NodeState::Active)).unwrap();
    store.insert_node(mk_node("n-2", "h-2", NodeKind::Task, "t2", "s2", NodeState::Active)).unwrap();
    store.insert_node(mk_node("n-child", "h-c", NodeKind::Task, "tc", "sc", NodeState::Ready)).unwrap();

    let mk_run = |run_id: &str, node_uuid: &str, agent_uuid: &str, terminal: &str| Run {
        run_id: run_id.into(),
        node_uuid: node_uuid.into(),
        agent_uuid: agent_uuid.into(),
        attempt: 0,
        revision: 0,
        reclaim_policy: herdr_core::orchestration::run::ReclaimPolicy::WhenDone,
        survival: herdr_core::orchestration::run::Survival::EphemeralParent,
        role: "worker".into(),
        work_role: Some("executor".into()),
        task: TaskRef::direct(run_id, None),
        acceptance: Vec::new(),
        acceptance_record: None,
        retained_attempts: Vec::new(),
        settlement: None,
        machine: None,
        terminal: Some(terminal.into()),
        workspace_id: None,
        repo_id: None,
        claim: Some(ClaimSnapshot::whole_repository(Vec::new(), Vec::new())),
        handover_claim_change: None,
        capability_digest: None,
        capability_generation: None,
        bound_pid: None,
        bound_started_ms: None,
        parent_terminal: None,
        parent_exited_ms: None,
        handover: None,
        evidence: Default::default(),
        verify: None,
        report: Default::default(),
        last_exit: Default::default(),
        stop_evidence: None,
        outcome: None,
        rounds: Vec::new(),
        chain: None,
        created_ms: 1,
        updated_ms: 1,
        history: Vec::new(),
    };

    store.put_run(mk_run("r-1", "n-1", "a-1", "t-live")).unwrap();
    assert_eq!(store.resolve_caller_node(None).unwrap(), None);
    assert_eq!(store.resolve_caller_node(Some("t-unknown")).unwrap(), None);
    assert_eq!(store.resolve_caller_node(Some("t-live")).unwrap().as_deref(), Some("n-1"));
    assert!(store.put_run(mk_run("r-2", "n-2", "a-2", "t-live")).is_err());

    assert_eq!(store.append_spawned_for_caller(Some("t-live"), "n-child", "dispatch:child").unwrap(), true);
    assert_eq!(store.edges().len(), 1);
    assert_eq!(store.edges()[0].kind, RuntimeEdgeKind::Spawned);
    assert_eq!(store.edges()[0].from_node_uuid, "n-1");
    assert_eq!(store.edges()[0].to_node_uuid, "n-child");

    let s = session_stopped();
    start(&s);
    for (id, method, payload) in [
        (
            1,
            "batch.dispatch",
            json!({"checkout":"/tmp","request_id":"req-edge","coordinator_token":COORDINATOR,"edge_kind":"verifies"}),
        ),
        (
            2,
            "batch.dispatch",
            json!({"checkout":"/tmp","request_id":"req-edge-item","coordinator_token":COORDINATOR,"items":[{"cmd":"true","from_node_uuid":"n1","to_node_uuid":"n2"}]}),
        ),
        (
            3,
            "run.delegate",
            json!({"checkout":"/tmp","edge_kind":"spawned","coordinator_token":COORDINATOR}),
        ),
        (
            4,
            "handoff.request",
            json!({"handoff_id":"h-bad","target_agent_uuid":"a-2","summary":"s","next_steps":"n","reason":"r","from_node_uuid":"n1","to_node_uuid":"n2"}),
        ),
    ] {
        let reply = s.connect().call(id, method, payload);
        assert!(reply.get("error").is_some(), "{method} must reject client edge fields: {reply}");
        assert_eq!(reply["error"]["code"], -32602, "{method}: {reply}");
    }
}

fn rpc(conn: &mut common::Conn, id: u64, method: &str, params: Value) -> Value {
    conn.call(id, method, params)
}

fn long_conn(s: &common::Session) -> common::Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(std::time::Duration::from_secs(60))).expect("read timeout");
    common::Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

fn git(dir: &std::path::Path, args: &[&str]) {
    let out = std::process::Command::new("git").args(args).current_dir(dir).output().expect("git runs");
    assert!(out.status.success(), "git {args:?} in {}: {}", dir.display(), String::from_utf8_lossy(&out.stderr));
}

fn torcho_ok(s: &common::Session, args: &[&str]) -> Value {
    let out = torcho_cmd(s, args);
    assert!(
        out.status.success(),
        "torcho {args:?} failed ({:?}): stdout={} stderr={}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|error| panic!("torcho {args:?} bad JSON ({error}): {}", String::from_utf8_lossy(&out.stdout)))
}

fn core_state_path(s: &common::Session) -> PathBuf {
    s.root.join("state/herdr-core/test/orchestration/core-state.json")
}

fn core_state(s: &common::Session) -> Value {
    serde_json::from_slice(&std::fs::read(core_state_path(s)).expect("core-state")).expect("core-state JSON")
}

fn state_file_bytes(s: &common::Session) -> (Vec<u8>, Vec<u8>) {
    (
        std::fs::read(core_state_path(s)).expect("core-state"),
        std::fs::read(s.root.join("state/herdr-core/test/terminals.json")).expect("terminals.json"),
    )
}

fn wait_batch_item(s: &common::Session, request_id: &str) -> Value {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let body = torcho_ok(s, &["--json", "get", "--batch", request_id]);
        let item = body["items"][0].clone();
        if item["ended"] == true {
            return item;
        }
        assert!(std::time::Instant::now() < deadline, "timed out waiting for batch item {request_id}: {body}");
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

fn wait_node_state(s: &common::Session, node_uuid: &str, want: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let state = core_state(s);
        if state["nodes"][node_uuid]["state"] == want {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for node {node_uuid} state {want}: {state}"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

fn graph_node(graph: &Value, node_uuid: &str) -> Value {
    graph["nodes"]
        .as_array()
        .expect("graph nodes")
        .iter()
        .find(|node| node["node_uuid"] == node_uuid)
        .cloned()
        .unwrap_or_else(|| panic!("missing graph node {node_uuid}: {graph}"))
}

fn edit_core_state(s: &common::Session, edit: impl FnOnce(&mut Value)) {
    let path = core_state_path(s);
    let mut doc: Value = std::fs::read(&path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_else(|| json!({"format_version": 6, "edges": []}));
    edit(&mut doc);
    std::fs::create_dir_all(path.parent().expect("state dir")).expect("state dir");
    std::fs::write(&path, serde_json::to_vec_pretty(&doc).expect("encode")).expect("write core-state");
}

fn stop_core(s: &common::Session) {
    let stop = s.hc(&["server", "stop"]);
    assert!(stop.status.success(), "server stop: {}", String::from_utf8_lossy(&stop.stderr));
}

fn workspace_create(s: &common::Session, repo: &std::path::Path, name: &str, branch: &str) -> Value {
    rpc_workspace_create(s, &repo.display().to_string(), name, branch, "HEAD")
}

fn seed_edge_state(s: &common::Session, rows: &[Value]) {
    stop_core(s);
    edit_core_state(s, |doc| {
        for key in ["nodes", "agents", "runs", "handle_seq", "worktree_bindings"] {
            if !doc[key].is_object() {
                doc[key] = json!({});
            }
        }
        for row in rows {
            let node_uuid = row["node_uuid"].as_str().expect("node_uuid");
            let agent_uuid = row["agent_uuid"].as_str().expect("agent_uuid");
            let run_id = row["run_uuid"].as_str().expect("run_uuid");
            let task_key = row["task_key"].as_str().expect("task_key");
            let change = row["change"].as_str().unwrap_or("");
            let source = row["source"].as_str().unwrap_or("direct");
            let state = row["state"].as_str().unwrap_or("completed");
            let workspace = &row["workspace"];
            let mut node = json!({
                "node_uuid": node_uuid,
                "handle": row["node_handle"],
                "node_kind": "task",
                "title": row["title"],
                "summary": row["summary"],
                "revision": 1,
                "state": state,
                "attempt": 1,
                "code_writers": [agent_uuid],
            });
            if let Some(kind) = row["node_kind"].as_str() {
                node["node_kind"] = json!(kind);
            }
            doc["nodes"][node_uuid] = node;
            doc["agents"][agent_uuid] = json!({
                "agent_uuid": agent_uuid,
                "handle": row["agent_handle"],
                "display_name": row["agent_handle"],
                "revision": 1,
                "state": row["agent_state"],
                "worktree_uuid": workspace["workspace_id"],
                "node_queue": [],
                "inbox": [],
                "revocation_epoch": 0,
                "sandbox_state": {"state": "disabled"},
                "window_mode": "visible",
            });
            doc["runs"][run_id] = json!({
                "run_id": run_id,
                "node_uuid": node_uuid,
                "agent_uuid": agent_uuid,
                "attempt": 1,
                "reclaim_policy": "when_done",
                "survival": "ephemeral_parent",
                "role": "worker",
                "work_role": "executor",
                "task": {"change": change, "leaf": task_key, "source": source},
                "acceptance": ["true"],
                "claim": {"scope": "proven", "files": ["f.txt"], "resources": [], "position": null},
                "terminal": "t-seed",
                "workspace_id": workspace["workspace_id"],
                "repo_id": workspace["repo_id"],
                "evidence": {"recorded": false},
                "report": {"status": "unknown", "attempt": 0},
                "last_exit": {},
                "created_ms": 1,
                "updated_ms": row["updated_ms"],
                "history": [],
            });
            if let Some(binding) = row["worktree_binding"].as_bool().filter(|bound| *bound) {
                assert!(binding);
                doc["worktree_bindings"][workspace["workspace_id"].as_str().expect("workspace id")] = json!(agent_uuid);
            }
        }
        doc["handle_seq"]["node"] = json!(rows.len());
    });
    start(s);
}

fn graph_edges(graph: &Value) -> Vec<&Value> {
    graph["edges"].as_array().map(|edges| edges.iter().collect()).unwrap_or_default()
}

fn find_edge<'a>(edges: &'a [&'a Value], kind: &str, from: &str, to: &str) -> &'a Value {
    edges
        .iter()
        .copied()
        .find(|edge| edge["kind"] == kind && edge["from_node_uuid"] == from && edge["to_node_uuid"] == to)
        .unwrap_or_else(|| panic!("missing edge {kind} {from} -> {to} in {edges:?}"))
}

const LEAF_A_CRITERIA_SHA256: &str = "ef4dc5b5f404e1b1f84db1305ad5a257d9767e09e82246abda328fde29f965b7";

fn batch_edge_repo(root: &std::path::Path) -> PathBuf {
    let repo = common::orchestration::scratch_repo_with_tspec(root);
    let tasks = format!(
        "#+TITLE: Tasks\n#+STARTUP: num\n#+TSPEC_TASK_MODEL: workflow-v1\n#+TODO: TODO DOING WAITING | DONE CANCELLED ABORTED\n\n\
* TODO Demo parent\n:PROPERTIES:\n:ID: 11111111-1111-4111-8111-111111111111\n:END:\nParent.\n\
** DONE Demo leaf A\n:PROPERTIES:\n:ID: leaf-a\n:END:\nDo A.\n\
*** Criteria\nA works.\n\
*** Evidences\n\
**** [PASS] 2026-12-27T00:00:00.000Z pass\n:PROPERTIES:\n:ID: 22222222-2222-4222-8222-222222222222\n:SLUG: record-1\n:RESULT: pass\n:CRITERIA_SHA256: {LEAF_A_CRITERIA_SHA256}\n:RECORDED_AT: 2026-12-27T00:00:00.000Z\n:END:\nA works.\n\
** TODO Demo leaf B\n:PROPERTIES:\n:ID: leaf-b\n:DEPENDS_ON: leaf-a\n:END:\nDo B.\n\
** TODO Demo leaf C\n:PROPERTIES:\n:ID: leaf-c\n:END:\nDo C.\n"
    );
    std::fs::write(repo.join(".torcho/tspec/changes/demo/tasks.org"), tasks).expect("tasks");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "seed batch edge graph"]);
    repo
}

#[test]
fn batch_dispatch_emits_depends_on_and_verifies_edges_from_openspec_graph() {
    let mut s = session_stopped();
    assert!(common::orchestration::attach_tspec_bin(&mut s).is_some(), "tspec and node must be on PATH");
    let repo = batch_edge_repo(&s.root);
    start(&s);
    let ws_b = workspace_create(&s, &repo, "edge-b", "edge/b");
    let ws_c = workspace_create(&s, &repo, "edge-c", "edge/c");
    let prior_a_node = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    let prior_a_run = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa1";
    let prior_c_node = "cccccccccccccccccccccccccccccccc";
    let prior_c_run = "ccccccccccccccccccccccccccccccc1";
    seed_edge_state(
        &s,
        &[
            json!({
                "node_uuid": prior_a_node,
                "node_handle": "node-a",
                "title": "Demo leaf A",
                "summary": "Demo leaf A",
                "agent_uuid": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa2",
                "agent_handle": "executor-a",
                "agent_state": "retired",
                "run_uuid": prior_a_run,
                "task_key": "leaf-a",
                "change": "demo",
                "source": "openspec",
                "state": "completed",
                "workspace": ws_b,
                "updated_ms": 10,
            }),
            json!({
                "node_uuid": prior_c_node,
                "node_handle": "node-c",
                "title": "Demo leaf C",
                "summary": "Demo leaf C",
                "agent_uuid": "ccccccccccccccccccccccccccccccc2",
                "agent_handle": "executor-c",
                "agent_state": "retired",
                "run_uuid": prior_c_run,
                "task_key": "leaf-c",
                "change": "demo",
                "source": "openspec",
                "state": "completed",
                "workspace": ws_c,
                "updated_ms": 20,
            }),
        ],
    );
    let mut conn = long_conn(&s);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(240);
    let reply = loop {
        let reply = rpc(
            &mut conn,
            1,
            "batch.dispatch",
            json!({
                "checkout": repo.display().to_string(),
                "request_id": "req-edge-batch",
                "batch_id": "edge-batch",
                "coordinator_token": COORDINATOR,
                "items": [
                    {
                        "task": {"source": "openspec", "change": "demo", "org_id": "leaf-b"},
                        "overrides": {"worktree_uuid": ws_b["workspace_id"], "program": "sleep 60"}
                    },
                    {
                        "task": {"source": "openspec", "change": "demo", "org_id": "leaf-c"},
                        "overrides": {"role": "verifier", "worktree_uuid": ws_c["workspace_id"], "program": "sleep 60"}
                    }
                ],
            }),
        );
        if reply.get("result").is_some() {
            break reply;
        }
        let message = reply["error"]["message"].as_str().unwrap_or_default();
        let resource_held =
            message.contains("resource_pressure") || message.contains("window") || message.contains("floor");
        assert!(resource_held && std::time::Instant::now() < deadline, "batch.dispatch failed: {reply}");
        std::thread::sleep(std::time::Duration::from_secs(2));
    };
    let result = &reply["result"];
    let items = result["items"].as_array().expect("batch items");
    assert_eq!(items.len(), 2, "{reply}");
    let b_node = items[0]["node_uuid"].as_str().expect("b node");
    let c_node = items[1]["node_uuid"].as_str().expect("c node");
    assert_eq!(items[0]["node_kind"], "task", "{reply}");
    assert_eq!(items[1]["node_kind"], "verify", "{reply}");

    let state = core_state(&s);
    let edges: Vec<&Value> = state["edges"].as_array().expect("edges").iter().collect();
    let depends_on = find_edge(&edges, "depends_on", b_node, prior_a_node);
    assert_eq!(depends_on["origin"], "batch_dispatch:batch:edge-batch:0:dep:leaf-a", "{depends_on}");
    let verifies = find_edge(&edges, "verifies", c_node, prior_c_node);
    assert_eq!(verifies["origin"], "batch_dispatch:batch:edge-batch:1:verifies", "{verifies}");

    let graph = rpc(&mut conn, 2, "node.graph", json!({"coordinator_token": COORDINATOR}));
    assert!(graph.get("result").is_some(), "node.graph failed: {graph}");
    let graph_edges = graph_edges(&graph["result"]);
    assert_eq!(find_edge(&graph_edges, "depends_on", b_node, prior_a_node)["origin"], depends_on["origin"]);
    assert_eq!(find_edge(&graph_edges, "verifies", c_node, prior_c_node)["origin"], verifies["origin"]);
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn run_delegate_verifier_emits_verifies_edge_to_prior_run() {
    let mut s = session_stopped();
    assert!(common::orchestration::attach_tspec_bin(&mut s).is_some(), "tspec and node must be on PATH");
    let repo = common::orchestration::scratch_repo_with_tspec(&s.root);
    start(&s);
    let ws = workspace_create(&s, &repo, "delegate-verify", "delegate/verify");
    let prior_node = "dddddddddddddddddddddddddddddddd";
    let prior_run = "ddddddddddddddddddddddddddddddd1";
    seed_edge_state(
        &s,
        &[json!({
            "node_uuid": prior_node,
            "node_handle": "node-verify-target",
            "title": "verify-task",
            "summary": "verify-task",
            "agent_uuid": "ddddddddddddddddddddddddddddddd2",
            "agent_handle": "executor-v",
            "agent_state": "retired",
            "run_uuid": prior_run,
            "task_key": "verify-task",
            "source": "direct",
            "state": "completed",
            "workspace": ws,
            "updated_ms": 30,
        })],
    );
    let mut conn = long_conn(&s);
    let reply = common::orchestration::delegate_call(
        &mut conn,
        1,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "verify-task",
            "role": "verifier",
            "files": ["f.txt"],
            "program": ["sh", "-c", "sleep 60"],
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(reply.get("result").is_some(), "run.delegate failed: {reply}");
    let verify_node = reply["result"]["run"]["node_uuid"].as_str().expect("verify node");
    assert_eq!(reply["result"]["run"]["node_kind"], "verify", "{reply}");

    let state = core_state(&s);
    let edges: Vec<&Value> = state["edges"].as_array().expect("edges").iter().collect();
    let verifies = find_edge(&edges, "verifies", verify_node, prior_node);
    assert_eq!(verifies["origin"], format!("delegate:{verify_node}:verifies"), "{verifies}");

    let graph = rpc(&mut conn, 2, "node.graph", json!({"coordinator_token": COORDINATOR}));
    assert!(graph.get("result").is_some(), "node.graph failed: {graph}");
    assert_eq!(
        find_edge(&graph_edges(&graph["result"]), "verifies", verify_node, prior_node)["origin"],
        verifies["origin"]
    );
    let _ = s.hc(&["server", "stop"]);
}

fn enforced_verifier_sandbox(workspace: &Value) -> Value {
    use herdr_core::orchestration::authority::{EffectivePermissionSnapshot, Principal};
    use herdr_core::orchestration::sandbox::{SandboxMode, SandboxOptions, SandboxPlan, SandboxRuntimePaths};
    use herdr_core::orchestration::types::ReadOnlyPermissionSnapshot;

    let workspace_dir = std::fs::canonicalize(workspace["path"].as_str().expect("workspace path"))
        .expect("canonical workspace path");
    let paths = SandboxRuntimePaths {
        workspace_dir: workspace_dir.clone(),
        git_dir: workspace_dir.join(".git"),
        git_common_dir: workspace_dir.join(".git"),
        target_dir: workspace_dir.join("target"),
        rustup_home: workspace_dir.join(".rustup"),
        cargo_home: workspace_dir.join(".cargo"),
        cargo_registry_dir: None,
        cargo_window_lock: None,
        sandbox_tmpdir: workspace_dir.join(".sandbox-tmp"),
        state_root: workspace_dir.join(".state"),
        coordinator_token: workspace_dir.join(".coordinator-token"),
        role_file: workspace_dir.join(".role.md"),
        user_secret_dirs: Vec::new(),
    };
    let snapshot = ReadOnlyPermissionSnapshot::new(EffectivePermissionSnapshot {
        principal: Principal::Agent("eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".into()),
        active_grant_ids: Vec::new(),
        max_revocation_epoch: 0,
        effective_rules: Vec::new(),
    });
    let plan = SandboxPlan::project(
        &snapshot,
        &SandboxOptions { mode: SandboxMode::ReadOnly, ..Default::default() },
        &paths,
    )
    .expect("read-only verifier sandbox plan");
    serde_json::to_value(EnforcementState::Enforced {
        backend: "seatbelt".into(),
        max_revocation_epoch: 0,
        active_grant_ids: Vec::new(),
        plan: Some(plan),
    })
    .expect("enforced sandbox state")
}

fn seed_idle_retarget_agent(
    s: &common::Session,
    workspace: &Value,
    prior_state: &str,
    prior_role: &str,
    verifier_sandbox: bool,
) -> (String, String) {
    let agent_uuid = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    let node_uuid = "ffffffffffffffffffffffffffffffff";
    let run_uuid = "fffffffffffffffffffffffffffffff1";
    stop_core(s);
    edit_core_state(s, |doc| {
        for key in ["nodes", "agents", "runs", "handle_seq", "worktree_bindings"] {
            if !doc[key].is_object() {
                doc[key] = json!({});
            }
        }
        doc["agents"][agent_uuid] = json!({
            "agent_uuid": agent_uuid,
            "handle": "executor-retarget",
            "display_name": "executor retarget",
            "revision": 1,
            "state": "idle",
            "worktree_uuid": workspace["workspace_id"],
            "node_queue": [],
            "inbox": [],
            "revocation_epoch": 0,
            "sandbox_state": if verifier_sandbox { enforced_verifier_sandbox(workspace) } else { json!({"state": "disabled"}) },
            "window_mode": "visible",
            "terminal_address": "t1",
        });
        doc["nodes"][node_uuid] = json!({
            "node_uuid": node_uuid,
            "handle": "node-retarget",
            "node_kind": "task",
            "title": "retarget-task",
            "summary": "retarget-task",
            "revision": 1,
            "state": prior_state,
            "attempt": 1,
            "code_writers": [agent_uuid],
        });
        doc["runs"][run_uuid] = json!({
            "run_id": run_uuid,
            "node_uuid": node_uuid,
            "agent_uuid": agent_uuid,
            "attempt": 1,
            "reclaim_policy": "when_done",
            "survival": "ephemeral_parent",
            "role": "worker",
            "work_role": prior_role,
            "task": {"change": "", "leaf": "retarget-task", "source": "direct"},
            "acceptance": ["true"],
            "claim": {"scope": "proven", "files": ["f.txt"], "resources": [], "position": null},
            "terminal": "t1",
            "workspace_id": workspace["workspace_id"],
            "repo_id": workspace["repo_id"],
            "evidence": {"recorded": false},
            "report": {"status": "unknown", "attempt": 0},
            "last_exit": {},
            "created_ms": 1,
            "updated_ms": 40,
            "history": [],
        });
        doc["worktree_bindings"][workspace["workspace_id"].as_str().expect("workspace id")] = json!(agent_uuid);
        doc["handle_seq"]["node"] = json!(1);
    });
    start(s);
    let mut conn = long_conn(s);
    let launched = rpc(
        &mut conn,
        1,
        "terminal.run",
        json!({
            "argv": ["sh", "-c", "read line; echo \"GOT-$line\"; exit 0"],
            "cwd": workspace["path"],
            "name": "retarget-session",
            "keep": true,
        }),
    );
    assert!(launched.get("result").is_some(), "terminal.run failed: {launched}");
    assert_eq!(launched["result"]["address"], "t1", "{launched}");
    let assigned = rpc(
        &mut conn,
        1001,
        "terminal.label_assign",
        json!({
            "terminal": "t1",
            "space": herdr_core::terminals::CHILD_LABEL_SPACE,
            "label": "executor-retarget",
            "source": "dispatch",
            "owner": agent_uuid,
        }),
    );
    assert!(assigned.get("result").is_some(), "terminal.label_assign failed: {assigned}");
    std::thread::sleep(std::time::Duration::from_millis(600));
    (node_uuid.to_string(), run_uuid.to_string())
}

fn retarget_delegate(s: &common::Session, repo: &std::path::Path, role: Option<&str>, id: u64) -> Value {
    let mut conn = long_conn(s);
    let mut params = json!({
        "checkout": repo.display().to_string(),
        "direct": true,
        "task_id": "retarget-task",
        "to": "executor-retarget",
        "prompt": "next attempt",
        "files": ["f.txt"],
        "program": [],
        "accept": ["true"],
        "coordinator_token": COORDINATOR,
    });
    if let Some(role) = role {
        params["role"] = json!(role);
    }
    rpc(&mut conn, id, "run.delegate", params)
}

#[test]
fn run_retarget_emits_retry_of_supersedes_and_verifies_edges() {
    for (prior_state, role, expected_kind, expected_origin_suffix) in [
        ("failed", None, "retry_of", ":retry"),
        ("cancelled", None, "retry_of", ":retry"),
        ("completed", None, "supersedes", ":supersedes"),
        ("completed", Some("verifier"), "verifies", ":verifies"),
    ] {
        let mut s = session_stopped();
        assert!(common::orchestration::attach_tspec_bin(&mut s).is_some(), "tspec and node must be on PATH");
        let repo = common::orchestration::scratch_repo_with_tspec(&s.root);
        start(&s);
        let ws = workspace_create(&s, &repo, "retarget-edges", "retarget/edges");
        let (prior_node, _prior_run) =
            seed_idle_retarget_agent(&s, &ws, prior_state, "executor", role == Some("verifier"));
        let reply = retarget_delegate(&s, &repo, role, 2);
        assert!(reply.get("result").is_some(), "retarget failed ({prior_state}/{role:?}): {reply}");
        let new_node = reply["result"]["run"]["node_uuid"].as_str().expect("new node");
        let state = core_state(&s);
        let edges: Vec<&Value> = state["edges"].as_array().expect("edges").iter().collect();
        let edge = find_edge(&edges, expected_kind, new_node, &prior_node);
        assert_eq!(edge["origin"], format!("retarget:{new_node}{expected_origin_suffix}"), "{edge}");

        let mut conn = long_conn(&s);
        let graph = rpc(&mut conn, 3, "node.graph", json!({"coordinator_token": COORDINATOR}));
        assert!(graph.get("result").is_some(), "node.graph failed: {graph}");
        assert_eq!(
            find_edge(&graph_edges(&graph["result"]), expected_kind, new_node, &prior_node)["origin"],
            edge["origin"]
        );
        let _ = s.hc(&["server", "stop"]);
    }
}

#[test]
fn core_sm_group_and_decision_rpcs_do_not_create_runtime_edges() {
    let s = session_stopped();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    let mut store = CoreStore::empty();
    for id in ["parent-1", "child-1", "peer-1"] {
        store.insert_agent(mk_agent(id, None, None)).unwrap();
    }
    store.insert_node(mk_node("node-1", "h-1", NodeKind::Task, "task one", "summary one", NodeState::Active)).unwrap();
    store.insert_node(mk_node("node-ready", "h-2", NodeKind::Task, "task two", "summary two", NodeState::Ready)).unwrap();
    let mut dependency = mk_node("node-dep", "h-dep", NodeKind::Task, "dep", "dep", NodeState::Completed);
    dependency.code_writers.insert("peer-1".into());
    store.insert_node(dependency).unwrap();
    store.append_typed_edge(RuntimeEdgeKind::DependsOn, "node-ready", "node-dep", "test:depends").unwrap();
    store.save(&dir).unwrap();
    let persistence = AuthorityPersistence::new(&dir).expect("authority writer");
    persistence.save_deferred(AuthorityFile {
        grants: BTreeMap::from([(
            "grant-peer".into(),
            PermissionGrant {
                grant_id: "grant-peer".into(),
                parent_grant_id: None,
                issuer: Principal::Human("owner".into()),
                grantee: Principal::Agent("peer-1".into()),
                domain: AuthorityDomain::ProjectAuthority,
                rules: vec![PermissionRule::new(ACTION_CODE_WRITE, "crates/**", PermissionTier::Allow)],
                expires_at_ms: Some(u64::MAX / 2),
                budget_limit: None,
                revocation_epoch: 0,
                one_time: false,
                consumed: false,
                status: GrantStatus::Active,
                bound_params_digest: None,
                preset: None,
                source: None,
                content_digest: None,
            },
        )]),
        ..AuthorityFile::default()
    });
    persistence.flush_blocking().expect("flush authority");
    start(&s);

    let mut conn = long_conn(&s);
    let created = rpc(
        &mut conn,
        1,
        "group.create",
        json!({
            "group_uuid": "grp-edge",
            "mode": "claim_board",
            "owner_agent_uuid": "parent-1",
            "initial_members": ["child-1", "peer-1"],
            "acceptance_gate": "cargo test",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(created.get("result").is_some(), "group.create failed: {created}");
    let claimed = rpc(
        &mut conn,
        2,
        "group.claim",
        json!({
            "group_uuid": "grp-edge",
            "node_uuid": "node-ready",
            "expected_node_revision": 0,
            "claimant_agent_uuid": "peer-1",
            "expected_agent_revision": 0,
            "admission_id": "adm-edge",
            "has_dependency_link": false,
            "shared_module_or_file_affinity": false,
            "permission_matches": false,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(claimed.get("result").is_some(), "group.claim failed: {claimed}");

    let tree = json!({
        "tree_id": "triage",
        "root_id": "q1",
        "max_depth": 3,
        "timeout_action": "escalate",
        "questions": {
            "q1": {
                "id": "q1",
                "prompt": "Keep the API shape?",
                "options": {
                    "keep_shape": {"kind": "question", "id": "q2"},
                    "cancel_now": {"kind": "leaf", "action": "cancel"}
                }
            },
            "q2": {
                "id": "q2",
                "prompt": "Who signs off?",
                "options": {
                    "proceed": {"kind": "leaf", "action": "continue"}
                }
            }
        }
    });
    let put = rpc(&mut conn, 3, "decision.tree_put", json!({"tree": tree, "coordinator_token": COORDINATOR}));
    assert!(put.get("result").is_some(), "decision.tree_put failed: {put}");
    let started = rpc(
        &mut conn,
        4,
        "decision.start",
        json!({
            "node_uuid": "node-1",
            "tree_id": "triage",
            "wait_owner": "human:owner-1",
            "ttl_seconds": 3600,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(started.get("result").is_some(), "decision.start failed: {started}");

    let state = core_state(&s);
    assert_eq!(state["format_version"], 6);
    assert_eq!(state["edges"].as_array().map(Vec::len).unwrap_or_default(), 1, "{state}");
    assert_eq!(state["edges"][0]["origin"], "test:depends", "{state}");
    assert_eq!(state["nodes"].as_object().unwrap().len(), 3);
    assert_eq!(state["nodes"]["node-1"]["state"], "waiting", "{state}");
    assert_eq!(state["nodes"]["node-1"]["decision_cursor"]["tree_id"], "triage", "{state}");
    assert_eq!(state["nodes"]["node-ready"]["revision"], 1, "{state}");
    assert_eq!(state["agents"]["peer-1"]["node_queue"].as_array().unwrap().len(), 1, "{state}");
    let graph = rpc(&mut conn, 5, "node.graph", json!({"coordinator_token": COORDINATOR}));
    assert!(graph.get("result").is_some(), "node.graph failed: {graph}");
    let edges = graph_edges(&graph["result"]);
    assert_eq!(edges.len(), 1, "{graph}");
    assert_eq!(find_edge(&edges, "depends_on", "node-ready", "node-dep")["origin"], "test:depends");
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn write_scope_request_decision_node_gets_spawned_edge_and_node_graph_visibility() {
    let s = session_stopped();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    let wt_path = s.root.join("wt-wsr");
    let common_dir = s.root.join("repo/.git");
    std::fs::create_dir_all(&wt_path).unwrap();
    std::fs::create_dir_all(&common_dir).unwrap();
    let mut store = CoreStore::empty();
    store
        .insert_worktree(WorktreeRecord {
            worktree_uuid: "wt-1".into(),
            generation: 1,
            repo_id: "repo-1".into(),
            path: wt_path.display().to_string(),
            branch: "feat/wsr".into(),
            created_ms: 1,
            common_dir: common_dir.display().to_string(),
            name: "wt-1".into(),
            machine_id: "local".into(),
            protected: false,
            remote_identity: None,
        })
        .unwrap();
    store.insert_agent(mk_agent("approver", None, Some("wt-1"))).unwrap();
    store.insert_agent(mk_agent("child", Some("approver"), Some("wt-1"))).unwrap();
    store
        .insert_node(mk_node("n-child", "h-child", NodeKind::Task, "child task", "child summary", NodeState::Active))
        .unwrap();
    store.save(&dir).unwrap();
    start(&s);

    let mut conn = long_conn(&s);
    let request = json!({
        "request_id": "wsr-rpc-1",
        "requester_agent_uuid": "child",
        "node_uuid": "n-child",
        "worktree_uuid": "wt-1",
        "worktree_generation": 1,
        "scope_version": 1,
        "permission_epoch": 0,
        "delta_digest": "d1",
        "requested_scopes": [{"kind": "file", "value": "tests/ab.rs"}],
        "approver_agent_uuid": "approver",
        "coordinator_token": COORDINATOR,
    });
    let submitted = rpc(&mut conn, 1, "authority.write_scope_request", request.clone());
    assert!(submitted.get("result").is_some(), "write_scope_request failed: {submitted}");
    let decision_uuid = submitted["result"]["queued_decision_node"].as_str().expect("queued_decision_node");
    assert_eq!(decision_uuid, "decision-wsr-rpc-1", "{submitted}");
    assert_eq!(submitted["result"]["reused"], false, "{submitted}");

    let state = core_state(&s);
    assert_eq!(state["format_version"], 6);
    assert_eq!(state["nodes"][decision_uuid]["node_kind"], "decision", "{state}");
    assert_eq!(state["nodes"][decision_uuid]["state"], "ready", "{state}");
    assert_eq!(state["nodes"]["n-child"]["state"], "waiting", "{state}");
    assert_eq!(state["agents"]["approver"]["node_queue"].as_array().unwrap().len(), 1, "{state}");
    let edges: Vec<&Value> = state["edges"].as_array().expect("edges").iter().collect();
    let spawned = find_edge(&edges, "spawned", "n-child", decision_uuid);
    assert_eq!(spawned["origin"], "write_scope_request:wsr-rpc-1", "{spawned}");

    let graph = rpc(&mut conn, 2, "node.graph", json!({"coordinator_token": COORDINATOR, "node_id": "n-child"}));
    assert!(graph.get("result").is_some(), "node.graph failed: {graph}");
    let graph_edges = graph_edges(&graph["result"]);
    let graph_edge = find_edge(&graph_edges, "spawned", "n-child", decision_uuid);
    assert_eq!(graph_edge["origin"], spawned["origin"]);

    let replay = rpc(&mut conn, 3, "authority.write_scope_request", request);
    assert!(replay.get("result").is_some(), "replay failed: {replay}");
    assert_eq!(replay["result"]["reused"], true, "{replay}");
    assert_eq!(replay["result"]["queued_decision_node"], decision_uuid, "{replay}");
    let state = core_state(&s);
    assert_eq!(
        state["edges"].as_array().unwrap().iter().filter(|e| e["kind"] == "spawned").count(),
        1,
        "replay must not duplicate the spawned edge: {state}"
    );
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn cmd_dispatch_launch_emits_spawned_edge_from_authenticated_parent() {
    let mut s = session_stopped();
    assert!(common::orchestration::attach_tspec_bin(&mut s).is_some(), "tspec and node must be on PATH");
    let repo = common::orchestration::scratch_repo_with_tspec(&s.root);
    start(&s);
    let _seed = workspace_create(&s, &repo, "planner-seed", "planner/seed");

    let mut conn = long_conn(&s);
    let cap_file = s.root.join("planner-cap.txt");
    let program = format!(
        "printf '%s|%s' \"$TORCHO_LEASE_TOKEN\" \"$TORCHO_LEASE_GENERATION\" > '{}'; sleep 60",
        cap_file.display()
    );
    let planner_reply = common::orchestration::delegate_call(
        &mut conn,
        1,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "planner-parent",
            "title": "Planner parent",
            "files": ["f.txt"],
            "role": "planner",
            "program": ["sh", "-c", program],
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(planner_reply.get("result").is_some(), "planner delegate failed: {planner_reply}");
    let planner = &planner_reply["result"];
    let planner_node = planner["run"]["node_uuid"].as_str().expect("planner node").to_string();
    let planner_terminal = planner["terminal"].as_str().expect("planner terminal").to_string();
    let planner_run = planner["run"]["run_id"].as_str().expect("planner run").to_string();
    assert_eq!(planner["run"]["work_role"], "planner", "{planner_reply}");
    common::wait_until("planner writes capability", || {
        std::fs::read_to_string(&cap_file).is_ok_and(|text| text.contains('|'))
    });
    let cap_text = std::fs::read_to_string(&cap_file).expect("capability file");
    let (planner_token, planner_generation) = cap_text.split_once('|').expect("token|generation");
    assert_eq!(planner_token.len(), 64, "{cap_text}");
    let planner_generation: u64 = planner_generation.parse().expect("generation");

    let cmd_ws = workspace_create(&s, &repo, "cmd-spawn-ws", "cmd/spawn");
    let cmd_ws_id = cmd_ws["workspace_id"].as_str().expect("cmd workspace id").to_string();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(240);
    let dispatched = loop {
        let reply = rpc(
            &mut conn,
            2,
            "batch.dispatch",
            json!({
                "checkout": repo.display().to_string(),
                "request_id": "req-cmd-spawn",
                "batch_id": "cmd-spawn",
                "caller": planner_terminal,
                "run_capability": planner_token,
                "run_generation": planner_generation,
                "items": [{
                    "cmd": "true",
                    "overrides": {"worktree_uuid": cmd_ws_id, "accept": "true"}
                }],
            }),
        );
        if reply.get("result").is_some() {
            break reply;
        }
        let message = reply["error"]["message"].as_str().unwrap_or_default();
        let resource_held =
            message.contains("resource_pressure") || message.contains("window") || message.contains("floor");
        assert!(resource_held && std::time::Instant::now() < deadline, "batch.dispatch failed: {reply}");
        std::thread::sleep(std::time::Duration::from_secs(2));
    };
    let item = &dispatched["result"]["items"][0];
    assert_eq!(item["node_kind"], "command", "{dispatched}");
    let cmd_node = item["node_uuid"].as_str().expect("cmd node").to_string();

    let state = core_state(&s);
    assert_eq!(state["format_version"], 6);
    assert_eq!(state["nodes"][&cmd_node]["node_kind"], "command", "{state}");
    let edges: Vec<&Value> = state["edges"].as_array().expect("edges").iter().collect();
    let spawned = find_edge(&edges, "spawned", &planner_node, &cmd_node);
    assert_eq!(spawned["origin"], "batch_dispatch:batch:cmd-spawn:0", "{spawned}");
    assert_eq!(
        edges.iter().filter(|edge| edge["kind"] == "spawned" && edge["to_node_uuid"] == cmd_node).count(),
        1,
        "command node has exactly one spawned parent: {edges:?}"
    );

    let graph = rpc(&mut conn, 3, "node.graph", json!({"coordinator_token": COORDINATOR, "node_id": planner_node}));
    assert!(graph.get("result").is_some(), "node.graph failed: {graph}");
    let graph_edges = graph_edges(&graph["result"]);
    let graph_edge = find_edge(&graph_edges, "spawned", &planner_node, &cmd_node);
    assert_eq!(graph_edge["origin"], spawned["origin"]);
    let killed = rpc(
        &mut conn,
        4,
        "run.kill",
        json!({"run_id": planner_run, "attempt": 1, "coordinator_token": COORDINATOR}),
    );
    assert!(killed.get("result").is_some(), "planner kill failed: {killed}");
    let _ = s.hc(&["server", "stop"]);
}

fn delegate_grant(grant_id: &str, agent_uuid: &str) -> Value {
    json!({
        "child": {
            "grant_id": grant_id,
            "parent_grant_id": null,
            "issuer": {"kind": "human", "id": "coordinator"},
            "grantee": {"kind": "agent", "id": agent_uuid},
            "domain": "scoped_grant",
            "rules": [{"action": "operation:delegate", "scope": "*", "tier": "allow"}],
            "expires_at_ms": null,
            "budget_limit": null,
            "revocation_epoch": 0,
            "one_time": false,
            "consumed": false,
            "status": "active",
            "bound_params_digest": null,
            "preset": null,
            "source": null,
            "content_digest": null,
        },
        "coordinator_token": COORDINATOR,
    })
}

#[test]
fn run_bound_dispatch_refuses_missing_or_unknown_caller_without_side_effects() {
    use common::orchestration::TOKEN;
    use herdr_core::terminals::{NewTerminal, Registry};

    let s = session_stopped();
    let repo = common::orchestration::scratch_repo_with_tspec(&s.root);
    start(&s);
    let ws = workspace_create(&s, &repo, "caller-missing", "caller/missing");
    let ws_id = ws["workspace_id"].as_str().expect("workspace id").to_string();
    let repo_id = ws["repo_id"].as_str().expect("repo id").to_string();
    let now = herdr_core::runtime::now_ms();
    let digest = herdr_core::orchestration::identity::digest(TOKEN).expect("token digest");

    stop_core(&s);
    let mut registry = Registry::default();
    let terminal = registry
        .create(NewTerminal { argv: vec!["sh".into()], cwd: s.root.display().to_string(), ..Default::default() }, now)
        .expect("terminal");
    assert_eq!(terminal, 1);
    registry.finish(terminal, Some(0), None, "exited", now);
    std::fs::write(
        s.root.join("state/herdr-core/test/terminals.json"),
        serde_json::to_vec(&registry).expect("terminals"),
    )
    .expect("write terminals");
    edit_core_state(&s, |doc| {
        for key in ["nodes", "agents", "runs"] {
            if !doc[key].is_object() {
                doc[key] = json!({});
            }
        }
        doc["agents"]["a-caller"] = json!({
            "agent_uuid": "a-caller",
            "handle": "a-caller",
            "display_name": "caller agent",
            "revision": 1,
            "state": "ready",
            "worktree_uuid": ws_id.as_str(),
            "node_queue": [],
            "inbox": [],
            "revocation_epoch": 0,
            "sandbox_state": {"state": "disabled"},
            "window_mode": "visible",
        });
        doc["nodes"]["n-caller"] = json!({
            "node_uuid": "n-caller",
            "handle": "n-caller",
            "node_kind": "task",
            "title": "caller task",
            "summary": "caller task",
            "revision": 1,
            "state": "active",
            "attempt": 1,
            "code_writers": ["a-caller"],
        });
        doc["runs"]["r-caller"] = json!({
            "run_uuid": "r-caller",
            "node_uuid": "n-caller",
            "agent_uuid": "a-caller",
            "attempt": 1,
            "reclaim_policy": "when_done",
            "survival": "ephemeral_parent",
            "role": "planner",
            "work_role": "planner",
            "task": {"change": "", "leaf": "caller-task", "source": "direct"},
            "acceptance": [],
            "terminal": "t1",
            "workspace_id": ws_id.as_str(),
            "repo_id": repo_id.as_str(),
            "claim": {"scope": "unscoped", "files": [], "resources": []},
            "capability_digest": digest.as_str(),
            "capability_generation": 1,
            "bound_pid": std::process::id(),
            "bound_started_ms": now,
            "evidence": {"recorded": false},
            "report": {"status": "unknown", "attempt": 0},
            "last_exit": {},
            "created_ms": 1,
            "updated_ms": 1,
            "history": [],
        });
    });
    start(&s);

    let mut conn = long_conn(&s);
    let issued = rpc(&mut conn, 1, "authority.issue", delegate_grant("g-caller-delegate", "a-caller"));
    assert!(issued.get("result").is_some(), "authority.issue failed: {issued}");

    let before = state_file_bytes(&s);
    for (id, label, caller) in [(10u64, "omitted", None), (11, "unknown", Some("t-unknown"))] {
        let mut batch = json!({
            "checkout": repo.display().to_string(),
            "request_id": format!("req-caller-missing-{label}"),
            "batch_id": format!("caller-missing-{label}"),
            "run_capability": TOKEN,
            "run_generation": 1,
            "items": [{"cmd": "true", "overrides": {"worktree_uuid": ws_id.as_str(), "accept": "true"}}],
        });
        if let Some(caller) = caller {
            batch["caller"] = json!(caller);
        }
        let reply = rpc(&mut conn, id, "batch.dispatch", batch);
        assert_eq!(reply["error"]["data"]["kind"], "missing_upstream", "{label} batch: {reply}");
        assert_eq!(state_file_bytes(&s), before, "{label} batch refusal must not change core state or terminals");

        let mut delegate = json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": format!("caller-missing-{label}"),
            "files": ["f.txt"],
            "role": "executor",
            "program": ["sleep", "60"],
            "run_capability": TOKEN,
            "run_generation": 1,
        });
        if let Some(caller) = caller {
            delegate["caller"] = json!(caller);
        }
        let reply = rpc(&mut conn, id + 20, "run.delegate", delegate);
        assert_eq!(reply["error"]["data"]["kind"], "missing_upstream", "{label} delegate: {reply}");
        assert_eq!(state_file_bytes(&s), before, "{label} delegate refusal must not change core state or terminals");
    }
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn run_bound_dispatch_refuses_ambiguous_caller_without_side_effects() {
    use common::orchestration::TOKEN;
    use herdr_core::terminals::{NewTerminal, Registry};

    let s = session_stopped();
    let repo = common::orchestration::scratch_repo_with_tspec(&s.root);
    start(&s);
    let ws = workspace_create(&s, &repo, "caller-ambiguous", "caller/ambiguous");
    let ws_id = ws["workspace_id"].as_str().expect("workspace id").to_string();
    let repo_id = ws["repo_id"].as_str().expect("repo id").to_string();
    let now = herdr_core::runtime::now_ms();
    let digest = herdr_core::orchestration::identity::digest(TOKEN).expect("token digest");

    stop_core(&s);
    let mut registry = Registry::default();
    for expected in 1..=2 {
        let terminal = registry
            .create(
                NewTerminal { argv: vec!["sh".into()], cwd: s.root.display().to_string(), ..Default::default() },
                now,
            )
            .expect("terminal");
        assert_eq!(terminal, expected);
        registry.finish(terminal, Some(0), None, "exited", now);
    }
    std::fs::write(
        s.root.join("state/herdr-core/test/terminals.json"),
        serde_json::to_vec(&registry).expect("terminals"),
    )
    .expect("write terminals");
    edit_core_state(&s, |doc| {
        for key in ["nodes", "agents", "runs"] {
            if !doc[key].is_object() {
                doc[key] = json!({});
            }
        }
        for agent in ["a-caller", "a-other"] {
            doc["agents"][agent] = json!({
                "agent_uuid": agent,
                "handle": agent,
                "display_name": agent,
                "revision": 1,
                "state": "ready",
                "worktree_uuid": ws_id.as_str(),
                "node_queue": [],
                "inbox": [],
                "revocation_epoch": 0,
                "sandbox_state": {"state": "disabled"},
                "window_mode": "visible",
            });
        }
        for (node, title, attempt) in [("n-caller", "caller task", 1u32), ("n-other", "other task", 2u32)] {
            doc["nodes"][node] = json!({
                "node_uuid": node,
                "handle": node,
                "node_kind": "task",
                "title": title,
                "summary": title,
                "revision": 1,
                "state": "active",
                "attempt": attempt,
                "code_writers": [],
            });
        }
        doc["runs"]["r-caller"] = json!({
            "run_uuid": "r-caller",
            "node_uuid": "n-caller",
            "agent_uuid": "a-caller",
            "attempt": 1,
            "reclaim_policy": "when_done",
            "survival": "ephemeral_parent",
            "role": "planner",
            "work_role": "planner",
            "task": {"change": "", "leaf": "caller-task", "source": "direct"},
            "acceptance": [],
            "terminal": "t1",
            "workspace_id": ws_id.as_str(),
            "repo_id": repo_id.as_str(),
            "claim": {"scope": "unscoped", "files": [], "resources": []},
            "capability_digest": digest.as_str(),
            "capability_generation": 1,
            "bound_pid": std::process::id(),
            "bound_started_ms": now,
            "evidence": {"recorded": false},
            "report": {"status": "unknown", "attempt": 0},
            "last_exit": {},
            "created_ms": 1,
            "updated_ms": 1,
            "history": [],
        });
        doc["runs"]["r-other-current"] = json!({
            "run_uuid": "r-other-current",
            "node_uuid": "n-other",
            "agent_uuid": "a-other",
            "attempt": 2,
            "reclaim_policy": "when_done",
            "survival": "ephemeral_parent",
            "role": "worker",
            "work_role": "executor",
            "task": {"change": "", "leaf": "other-task", "source": "direct"},
            "acceptance": [],
            "terminal": "t2",
            "workspace_id": ws_id.as_str(),
            "repo_id": repo_id.as_str(),
            "claim": {"scope": "unscoped", "files": [], "resources": []},
            "evidence": {"recorded": false},
            "report": {"status": "unknown", "attempt": 0},
            "last_exit": {},
            "created_ms": 1,
            "updated_ms": 1,
            "history": [],
        });
        doc["runs"]["r-other-stale"] = json!({
            "run_uuid": "r-other-stale",
            "node_uuid": "n-other",
            "agent_uuid": "a-other",
            "attempt": 1,
            "reclaim_policy": "when_done",
            "survival": "ephemeral_parent",
            "role": "worker",
            "work_role": "executor",
            "task": {"change": "", "leaf": "other-stale-task", "source": "direct"},
            "acceptance": [],
            "terminal": "t1",
            "workspace_id": ws_id.as_str(),
            "repo_id": repo_id.as_str(),
            "claim": {"scope": "unscoped", "files": [], "resources": []},
            "evidence": {"recorded": false},
            "report": {"status": "unknown", "attempt": 0},
            "last_exit": {},
            "created_ms": 1,
            "updated_ms": 1,
            "history": [],
        });
    });
    start(&s);

    let mut conn = long_conn(&s);
    let issued = rpc(&mut conn, 1, "authority.issue", delegate_grant("g-ambiguous-delegate", "a-caller"));
    assert!(issued.get("result").is_some(), "authority.issue failed: {issued}");

    let before = state_file_bytes(&s);
    let batch = rpc(
        &mut conn,
        10,
        "batch.dispatch",
        json!({
            "checkout": repo.display().to_string(),
            "request_id": "req-caller-ambiguous",
            "batch_id": "caller-ambiguous",
            "caller": "t1",
            "run_capability": TOKEN,
            "run_generation": 1,
            "items": [{"cmd": "true", "overrides": {"worktree_uuid": ws_id.as_str(), "accept": "true"}}],
        }),
    );
    assert_eq!(batch["error"]["data"]["kind"], "ambiguous_upstream", "{batch}");
    assert_eq!(state_file_bytes(&s), before, "ambiguous batch refusal must not change core state or terminals");

    let delegate = rpc(
        &mut conn,
        11,
        "run.delegate",
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "caller-ambiguous",
            "files": ["f.txt"],
            "role": "executor",
            "program": ["sleep", "60"],
            "caller": "t1",
            "run_capability": TOKEN,
            "run_generation": 1,
        }),
    );
    assert_eq!(delegate["error"]["data"]["kind"], "ambiguous_upstream", "{delegate}");
    assert_eq!(state_file_bytes(&s), before, "ambiguous delegate refusal must not change core state or terminals");
    let _ = s.hc(&["server", "stop"]);
}

fn worktree_record(root: &std::path::Path, worktree_uuid: &str) -> WorktreeRecord {
    let wt_path = root.join("worktrees").join(worktree_uuid);
    let common_dir = root.join("repo/.git");
    std::fs::create_dir_all(&wt_path).unwrap();
    std::fs::create_dir_all(&common_dir).unwrap();
    WorktreeRecord {
        worktree_uuid: worktree_uuid.into(),
        generation: 1,
        repo_id: "repo-1".into(),
        path: wt_path.display().to_string(),
        branch: format!("feat/{worktree_uuid}"),
        created_ms: 1,
        common_dir: common_dir.display().to_string(),
        name: worktree_uuid.into(),
        machine_id: "local".into(),
        protected: false,
        remote_identity: None,
    }
}

fn queued_agent(id: &str, parent: Option<&str>, worktree: &str, node_uuid: &str) -> AgentRow {
    let mut agent = mk_agent(id, parent, Some(worktree));
    agent.node_queue.push(herdr_core::orchestration::core_sm::QueueEntry {
        node_uuid: node_uuid.into(),
        admission_id: format!("adm-{id}"),
        expected_attempt: 0,
    });
    agent
}

#[test]
fn six_node_kind_matrix_keeps_causal_tree_worktree_view_and_private_paths_absent_across_restart() {
    let s = session_stopped();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    let mut store = CoreStore::empty();
    store.insert_worktree(worktree_record(&s.root, "wt-matrix")).unwrap();

    let rows = [
        ("n-f", "h-f", NodeKind::Root, "root", NodeState::Completed, None),
        ("n-a", "h-a", NodeKind::Task, "task", NodeState::Active, Some("n-f")),
        ("n-b", "h-b", NodeKind::Prompt, "prompt", NodeState::Ready, Some("n-f")),
        ("n-c", "h-c", NodeKind::Verify, "verify", NodeState::Verifying, Some("n-f")),
        ("n-d", "h-d", NodeKind::Command, "command", NodeState::Completed, Some("n-f")),
        ("n-e", "h-e", NodeKind::Decision, "decision", NodeState::Ready, Some("n-f")),
    ];
    for (node_uuid, handle, kind, label, state, _) in rows {
        store
            .insert_node(mk_node(
                node_uuid,
                handle,
                kind,
                &format!("{label} title"),
                &format!("{label} summary"),
                state,
            ))
            .unwrap();
    }
    store.insert_agent(mk_agent("agent-parent", None, Some("wt-matrix"))).unwrap();
    for (node_uuid, _, _, label, _, _) in rows {
        store
            .insert_agent(queued_agent(&format!("agent-{label}"), Some("agent-parent"), "wt-matrix", node_uuid))
            .unwrap();
    }
    for (from, to, origin) in [
        ("n-f", "n-a", "dispatch:task"),
        ("n-f", "n-b", "dispatch:prompt"),
        ("n-f", "n-c", "dispatch:verify"),
        ("n-f", "n-d", "dispatch:command"),
        ("n-f", "n-e", "write_scope_request:matrix"),
    ] {
        store.append_edge(mk_edge(&format!("e-{from}-{to}"), RuntimeEdgeKind::Spawned, from, to, origin, 10)).unwrap();
    }
    store.append_edge(mk_edge("e-verify-task", RuntimeEdgeKind::Verifies, "n-c", "n-a", "verify:matrix", 20)).unwrap();
    store
        .append_edge(mk_edge("e-dep-task-prompt", RuntimeEdgeKind::DependsOn, "n-a", "n-b", "dep:matrix", 30))
        .unwrap();
    store.set_deterministic_result(
        "n-d",
        DeterministicResult {
            ended: true,
            outcome: "succeeded".into(),
            termination_reason: Some("succeeded".into()),
            exit_code: Some(0),
            duration_ms: Some(12),
            output_summary: Some("matrix ok".into()),
            failure_reason: None,
            stdout_path: Some("/private/stdout-matrix.log".into()),
            stderr_path: Some("/private/stderr-matrix.log".into()),
            stdout_summary: Some("matrix stdout".into()),
            stderr_summary: Some("matrix stderr".into()),
            stdout_truncated: Some(false),
            stderr_truncated: Some(false),
            cwd: Some("/private/cwd-matrix".into()),
            env_keys: vec!["MATRIX_KEY".into()],
        },
    );
    store.save(&dir).unwrap();
    start(&s);

    let mut conn = long_conn(&s);
    let before = rpc(&mut conn, 1, "node.graph", json!({"coordinator_token": COORDINATOR}));
    assert!(before.get("result").is_some(), "node.graph failed: {before}");
    let graph = &before["result"];
    let node_ids: Vec<&str> =
        graph["nodes"].as_array().unwrap().iter().map(|node| node["node_uuid"].as_str().unwrap()).collect();
    assert_eq!(node_ids, vec!["n-a", "n-b", "n-c", "n-d", "n-e", "n-f"], "{graph}");
    assert_eq!(graph["root_node_uuids"], json!(["n-f"]), "{graph}");
    let kinds: Vec<&str> =
        graph["nodes"].as_array().unwrap().iter().map(|node| node["node_kind"].as_str().unwrap()).collect();
    assert_eq!(kinds, vec!["task", "prompt", "verify", "command", "decision", "root"], "{graph}");
    for node_uuid in ["n-a", "n-b", "n-c", "n-d", "n-e"] {
        assert_eq!(graph_node(graph, node_uuid)["parent_node_uuids"], json!(["n-f"]), "{graph}");
    }
    assert!(
        graph_node(graph, "n-f").get("parent_node_uuids").is_none(),
        "root node must carry no parent_node_uuids: {graph}"
    );
    let task = graph_node(graph, "n-a");
    assert_eq!(task["agent_parent_uuid"], "agent-parent", "{task}");
    assert_ne!(task["agent_parent_uuid"], task["parent_node_uuids"][0], "{task}");
    let command = graph_node(graph, "n-d");
    assert_eq!(command["command"]["termination_reason"], "succeeded", "{command}");
    assert_eq!(command["command"]["exit_code"], 0, "{command}");
    assert_eq!(command["command"]["stdout_summary"], "matrix stdout", "{command}");
    assert!(command["command"].get("stdout_path").is_none(), "{command}");
    assert!(command["command"].get("stderr_path").is_none(), "{command}");
    assert!(command["command"].get("cwd").is_none(), "{command}");
    for private in ["/private/stdout-matrix.log", "/private/stderr-matrix.log", "/private/cwd-matrix"] {
        assert!(!before.to_string().contains(private), "graph leaked private path {private}: {before}");
    }
    let edges = graph_edges(graph);
    assert_eq!(edges.len(), 7, "{graph}");
    find_edge(&edges, "verifies", "n-c", "n-a");
    find_edge(&edges, "depends_on", "n-a", "n-b");

    let worktree_view =
        rpc(&mut conn, 2, "node.graph", json!({"coordinator_token": COORDINATOR, "worktree_uuid": "wt-matrix"}));
    assert!(worktree_view.get("result").is_some(), "worktree node.graph failed: {worktree_view}");
    assert_eq!(worktree_view["result"], before["result"], "worktree view must collect all six nodes");

    stop_core(&s);
    start(&s);
    let mut conn = long_conn(&s);
    let after = rpc(&mut conn, 3, "node.graph", json!({"coordinator_token": COORDINATOR}));
    assert!(after.get("result").is_some(), "node.graph after restart failed: {after}");
    assert_eq!(after["result"], before["result"], "restart must restore the same graph slice");
    for private in ["/private/stdout-matrix.log", "/private/stderr-matrix.log", "/private/cwd-matrix"] {
        assert!(!after.to_string().contains(private), "restarted graph leaked private path {private}: {after}");
    }
    let persisted = core_state(&s);
    assert_eq!(persisted["edges"].as_array().unwrap().len(), 7, "{persisted}");
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn node_graph_does_not_derive_edges_from_prose_titles_or_summaries() {
    let s = session_stopped();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    let mut store = CoreStore::empty();
    store.insert_worktree(worktree_record(&s.root, "wt-prose")).unwrap();
    store
        .insert_node(mk_node(
            "n-prose-a",
            "h-prose-a",
            NodeKind::Root,
            "verifies retry_of depends on handed_off_to",
            "This node verifies n-prose-b, retry_of n-prose-b, depends on n-prose-b, handed_off_to n-prose-b",
            NodeState::Completed,
        ))
        .unwrap();
    store
        .insert_node(mk_node(
            "n-prose-b",
            "h-prose-b",
            NodeKind::Task,
            "verifies n-prose-a",
            "Claims retry_of n-prose-a and supersedes n-prose-a without any committed edge",
            NodeState::Ready,
        ))
        .unwrap();
    store.save(&dir).unwrap();
    start(&s);

    let before_bytes = std::fs::read(core_state_path(&s)).expect("core-state before reads");
    let mut conn = long_conn(&s);
    let first = rpc(&mut conn, 1, "node.graph", json!({"coordinator_token": COORDINATOR}));
    let second = rpc(&mut conn, 2, "node.graph", json!({"coordinator_token": COORDINATOR}));
    assert!(first.get("result").is_some(), "node.graph failed: {first}");
    assert_eq!(first["result"], second["result"], "repeated reads must be identical");
    assert_eq!(first["result"]["edges"], json!([]), "prose must not create edges: {first}");
    assert_eq!(first["result"]["root_node_uuids"], json!(["n-prose-a", "n-prose-b"]), "{first}");
    assert_eq!(first["result"]["nodes"].as_array().unwrap().len(), 2, "{first}");
    let after_bytes = std::fs::read(core_state_path(&s)).expect("core-state after reads");
    assert_eq!(after_bytes, before_bytes, "graph reads must not rewrite core-state");
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn graph_read_and_run_log_read_enforce_separate_permissions_for_a_bound_run() {
    use common::orchestration::TOKEN;
    use herdr_core::orchestration::run::{ClaimSnapshot, ReclaimPolicy, Run, Survival, TaskRef};
    use herdr_core::terminals::{NewTerminal, Registry};

    let s = session_stopped();
    let state_dir = s.root.join("state/herdr-core/test");
    let dir = state_dir.join("orchestration");
    std::fs::create_dir_all(&dir).unwrap();

    let now = herdr_core::runtime::now_ms();
    let mut registry = Registry::default();
    let terminal_id = registry
        .create(NewTerminal { argv: vec!["sh".into()], cwd: s.root.display().to_string(), ..Default::default() }, now)
        .unwrap();
    assert_eq!(terminal_id, 1);
    registry.finish(terminal_id, Some(0), None, "exited", now);
    std::fs::write(state_dir.join("terminals.json"), serde_json::to_vec(&registry).unwrap()).unwrap();

    let mut store = CoreStore::empty();
    store.insert_worktree(worktree_record(&s.root, "wt-perm")).unwrap();
    let mut perm_node = mk_node("node-perm-1", "h-perm-1", NodeKind::Task, "perm task", "perm task", NodeState::Active);
    perm_node.attempt = 1;
    store.insert_node(perm_node).unwrap();
    store.insert_agent(mk_agent("agent-perm-1", None, Some("wt-perm"))).unwrap();
    store
        .put_run(Run {
            run_id: "run-perm-1".into(),
            node_uuid: "node-perm-1".into(),
            agent_uuid: "agent-perm-1".into(),
            attempt: 1,
            revision: 0,
            reclaim_policy: ReclaimPolicy::WhenDone,
            survival: Survival::EphemeralParent,
            role: "worker".into(),
            work_role: Some("executor".into()),
            task: TaskRef::direct("perm-task", None),
            acceptance: Vec::new(),
            acceptance_record: None,
            retained_attempts: Vec::new(),
            settlement: None,
            machine: None,
            terminal: Some("t1".into()),
            workspace_id: Some("wt-perm".into()),
            repo_id: Some("repo-1".into()),
            claim: Some(ClaimSnapshot::whole_repository(Vec::new(), Vec::new())),
            handover_claim_change: None,
            capability_digest: Some(herdr_core::orchestration::identity::digest(TOKEN).unwrap()),
            capability_generation: Some(1),
            bound_pid: Some(std::process::id()),
            bound_started_ms: Some(now),
            parent_terminal: None,
            parent_exited_ms: None,
            handover: None,
            evidence: Default::default(),
            verify: None,
            report: Default::default(),
            last_exit: Default::default(),
            stop_evidence: None,
            outcome: None,
            rounds: Vec::new(),
            chain: None,
            created_ms: 1,
            updated_ms: 1,
            history: Vec::new(),
        })
        .unwrap();
    store.save(&dir).unwrap();
    start(&s);

    let mut conn = long_conn(&s);
    let graph = rpc(&mut conn, 1, "node.graph", json!({"run_capability": TOKEN, "run_generation": 1}));
    assert!(graph.get("result").is_some(), "bound run must read the graph: {graph}");
    assert_eq!(graph_node(&graph["result"], "node-perm-1")["node_kind"], "task", "{graph}");
    assert_eq!(graph["result"]["nodes"].as_array().unwrap().len(), 1, "{graph}");

    let read_params = json!({
        "requests": [{"id": "run-perm-1", "max_bytes": 64}],
        "run_capability": TOKEN,
        "run_generation": 1,
    });
    let denied = rpc(&mut conn, 2, "run.read_batch", read_params.clone());
    assert!(denied.get("result").is_some(), "run.read_batch must report item-level refusal: {denied}");
    let item = &denied["result"]["items"][0];
    assert_eq!(item["ok"], false, "{denied}");
    assert_eq!(item["error"]["kind"], "permission_denied", "{denied}");

    let issued = rpc(
        &mut conn,
        3,
        "authority.issue",
        json!({
            "child": {
                "grant_id": "g-run-read",
                "parent_grant_id": null,
                "issuer": {"kind": "human", "id": "coordinator"},
                "grantee": {"kind": "agent", "id": "agent-perm-1"},
                "domain": "scoped_grant",
                "rules": [{"action": "operation:run_read", "scope": "run/run-perm-1", "tier": "allow"}],
                "expires_at_ms": null,
                "budget_limit": null,
                "revocation_epoch": 0,
                "one_time": false,
                "consumed": false,
                "status": "active",
                "bound_params_digest": null,
                "preset": null,
                "source": null,
                "content_digest": null,
            },
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(issued.get("result").is_some(), "authority.issue failed: {issued}");

    let allowed = rpc(&mut conn, 4, "run.read_batch", read_params);
    assert!(allowed.get("result").is_some(), "run.read_batch failed: {allowed}");
    let item = &allowed["result"]["items"][0];
    assert_eq!(item["ok"], true, "scoped run_read grant must allow the log read: {allowed}");
    let graph_after = rpc(&mut conn, 5, "node.graph", json!({"run_capability": TOKEN, "run_generation": 1}));
    assert_eq!(graph_after["result"], graph["result"], "log grant must not change graph read");
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn rpc_created_decision_edge_survives_core_restart_unchanged() {
    let s = session_stopped();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    let mut store = CoreStore::empty();
    store.insert_worktree(worktree_record(&s.root, "wt-restart")).unwrap();
    store.insert_agent(mk_agent("approver", None, Some("wt-restart"))).unwrap();
    store.insert_agent(mk_agent("child", Some("approver"), Some("wt-restart"))).unwrap();
    let mut child_node =
        mk_node("n-child", "h-child", NodeKind::Task, "child task", "child summary", NodeState::Active);
    child_node.attempt = 1;
    store.insert_node(child_node).unwrap();
    store.save(&dir).unwrap();
    start(&s);

    let mut conn = long_conn(&s);
    let submitted = rpc(
        &mut conn,
        1,
        "authority.write_scope_request",
        json!({
            "request_id": "wsr-restart-1",
            "requester_agent_uuid": "child",
            "node_uuid": "n-child",
            "worktree_uuid": "wt-restart",
            "worktree_generation": 1,
            "scope_version": 1,
            "permission_epoch": 0,
            "delta_digest": "d1",
            "requested_scopes": [{"kind": "file", "value": "tests/restart.rs"}],
            "approver_agent_uuid": "approver",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(submitted.get("result").is_some(), "write_scope_request failed: {submitted}");
    let decision_uuid = submitted["result"]["queued_decision_node"].as_str().expect("decision node");
    assert_eq!(decision_uuid, "decision-wsr-restart-1", "{submitted}");

    let before = rpc(&mut conn, 2, "node.graph", json!({"coordinator_token": COORDINATOR}));
    assert!(before.get("result").is_some(), "node.graph failed: {before}");
    let edges = graph_edges(&before["result"]);
    let spawned = find_edge(&edges, "spawned", "n-child", decision_uuid);
    assert_eq!(spawned["origin"], "write_scope_request:wsr-restart-1", "{spawned}");

    stop_core(&s);
    start(&s);
    let mut conn = long_conn(&s);
    let after = rpc(&mut conn, 3, "node.graph", json!({"coordinator_token": COORDINATOR}));
    assert!(after.get("result").is_some(), "node.graph after restart failed: {after}");
    assert_eq!(after["result"], before["result"], "RPC-created edge must survive restart unchanged");
    let persisted = core_state(&s);
    assert_eq!(persisted["edges"].as_array().unwrap().len(), 1, "{persisted}");
    assert_eq!(persisted["nodes"][decision_uuid]["node_kind"], "decision", "{persisted}");
    assert!(!after.to_string().contains("stdout_path"), "graph must not expose private paths: {after}");
    let _ = s.hc(&["server", "stop"]);
}
