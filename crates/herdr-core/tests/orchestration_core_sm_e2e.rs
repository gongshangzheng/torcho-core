#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, session_stopped, start};
use common::{Conn, Session};
use herdr_core::orchestration::core_sm::{AgentState, AgentWindowMode, NodeRow, NodeState};
use herdr_core::orchestration::core_store::{CORE_STATE_FILE, CoreStore};
use herdr_core::orchestration::sandbox::EnforcementState;
use serde_json::json;
use std::collections::BTreeSet;
use std::time::Duration;

fn long_conn(s: &Session) -> Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(Duration::from_secs(30))).expect("read timeout");
    Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

fn triage_tree() -> serde_json::Value {
    json!({
    "tree_id": "triage",
    "root_id": "q1",
    "max_depth": 2,
    "timeout_action": "escalate",
    "questions": {
        "q1": {
            "id": "q1",
            "prompt": "Keep the API shape?",
            "options": {
                "keep-shape": {"kind": "leaf", "action": "continue"},
                "break-shape": {"kind": "leaf", "action": "escalate"}
            }
        }
    }
    })
}

fn seed_core_state(s: &Session) {
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).expect("orchestration dir");
    let mut store = CoreStore::empty();
    let mk_agent = |id: &str, state: AgentState, parent: Option<&str>| herdr_core::orchestration::core_sm::AgentRow {
        agent_uuid: id.into(),
        handle: id.into(),
        display_name: format!("{id} summary"),
        revision: 0,
        state,
        parent_agent_uuid: parent.map(str::to_string),
        worktree_uuid: None,
        node_queue: Vec::new(),
        inbox: Vec::new(),
        worktree_retention_intent_key: None,
        revocation_epoch: 0,
        sandbox_state: EnforcementState::Disabled,
        window_mode: AgentWindowMode::Visible,
        terminal_address: None,
        session: None,
    };
    store.insert_agent(mk_agent("parent-1", AgentState::Ready, None)).unwrap();
    store.insert_agent(mk_agent("child-1", AgentState::Active, Some("parent-1"))).unwrap();
    store.insert_agent(mk_agent("peer-1", AgentState::Ready, Some("parent-1"))).unwrap();
    store
        .insert_node(NodeRow {
            node_uuid: "node-1".into(),
            handle: "node-1".into(),
            revision: 0,
            state: NodeState::Active,
            attempt: 1,
            queue_reservation: None,
            wait: None,
            acceptance_gate: Some("cargo test".into()),
            code_writers: BTreeSet::new(),
            deterministic_receipt: None,
            decision_cursor: None,
        })
        .unwrap();
    store
        .insert_node(NodeRow {
            node_uuid: "node-ready".into(),
            handle: "node-ready".into(),
            revision: 0,
            state: NodeState::Ready,
            attempt: 0,
            queue_reservation: None,
            wait: None,
            acceptance_gate: Some("cargo test".into()),
            code_writers: BTreeSet::new(),
            deterministic_receipt: None,
            decision_cursor: None,
        })
        .unwrap();
    store.save(&dir).unwrap();
}

#[test]
fn core_sm_rpcs_enforce_compact_queries_decision_tree_exits_affinity_and_cas_claim() {
    let s = session_stopped();
    seed_core_state(&s);
    start(&s);
    let mut conn = long_conn(&s);

    let children = conn.call(1, "agent.children", json!({"parent_agent_uuid": "parent-1", "status": "active"}));
    let list = children["result"]["children"].as_array().expect("compact children");
    assert_eq!(list.len(), 1, "{children}");
    assert_eq!(list[0]["id"], "child-1");
    assert!(children["result"].get("details").is_none(), "compact mode omits details: {children}");

    let verbose = conn.call(2, "agent.children", json!({"parent_agent_uuid": "parent-1", "verbose": true}));
    assert_eq!(verbose["result"]["details"].as_array().expect("details").len(), 2, "{verbose}");

    let parent = conn.call(3, "agent.parent", json!({"agent_uuid": "child-1"}));
    assert_eq!(parent["result"]["parent"]["id"], "parent-1", "{parent}");

    let missing_gate = conn.call(
        4,
        "group.create",
        json!({
            "group_uuid": "g-bad",
            "mode": "claim_board",
            "owner_agent_uuid": "parent-1",
            "initial_members": ["child-1", "peer-1"],
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(missing_gate["error"]["data"]["kind"], "acceptance_required", "{missing_gate}");

    let created = conn.call(
        5,
        "group.create",
        json!({
            "group_uuid": "g-1",
            "mode": "claim_board",
            "owner_agent_uuid": "parent-1",
            "initial_members": ["child-1", "peer-1"],
            "acceptance_gate": "cargo test",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(created["result"]["group"]["group_uuid"], "g-1", "{created}");

    let no_affinity = conn.call(
        6,
        "group.claim",
        json!({
            "group_uuid": "g-1",
            "node_uuid": "node-ready",
            "expected_node_revision": 0,
            "claimant_agent_uuid": "peer-1",
            "expected_agent_revision": 0,
            "admission_id": "adm-no-aff",
            "has_dependency_link": false,
            "shared_module_or_file_affinity": false,
            "permission_matches": true,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(no_affinity["error"]["data"]["kind"], "affinity_mismatch", "{no_affinity}");

    let claimed_leaf = conn.call(
        7,
        "group.claim",
        json!({
            "group_uuid": "g-1",
            "node_uuid": "node-ready",
            "expected_node_revision": 0,
            "claimant_agent_uuid": "peer-1",
            "expected_agent_revision": 0,
            "admission_id": "adm-ok",
            "has_dependency_link": true,
            "permission_matches": true,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(claimed_leaf["result"]["node_revision"], 1, "{claimed_leaf}");

    let denied = conn.call(
        8,
        "decision.tree_put",
        json!({
            "tree": triage_tree(),
        }),
    );
    assert_eq!(denied["error"]["data"]["kind"], "role_denied", "{denied}");

    let put = conn.call(
        9,
        "decision.tree_put",
        json!({ "tree": triage_tree(), "coordinator_token": COORDINATOR }),
    );
    assert_eq!(put["result"]["tree_id"], "triage", "{put}");

    let started = conn.call(
        10,
        "decision.start",
        json!({
            "node_uuid": "node-1",
            "tree_id": "triage",
            "wait_owner": "human:owner-1",
            "ttl_seconds": 3600,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(started["result"]["node_state"], "waiting", "{started}");
    assert!(
        started["result"]["pending_hint"]
            .as_str()
            .unwrap()
            .starts_with("decision pending: triage/q1 (1/2) | Keep the API shape? | options: break-shape, keep-shape | expires_at="),
        "{}",
        started
    );

    let unknown = conn.call(
        11,
        "decision.answer",
        json!({ "node_uuid": "node-1", "slug": "not_a_real_choice", "coordinator_token": COORDINATOR }),
    );
    assert_eq!(unknown["error"]["data"]["kind"], "unknown_decision_option", "{unknown}");

    let answered = conn.call(
        12,
        "decision.answer",
        json!({ "node_uuid": "node-1", "slug": "break-shape", "coordinator_token": COORDINATOR }),
    );
    assert_eq!(answered["result"]["leaf_action"], "escalate", "{answered}");
    assert_eq!(answered["result"]["node_state"], "waiting", "{answered}");
    assert_eq!(answered["result"]["pending_hint"], json!(null), "{answered}");

    let status = conn.call(13, "decision.status", json!({"node_uuid": "node-1"}));
    assert_eq!(status["result"]["cursor"], json!(null), "{status}");
    assert_eq!(status["result"]["pending_hint"], json!(null), "{status}");

    let state_path = s.root.join("state/herdr-core/test/orchestration").join(CORE_STATE_FILE);
    assert!(state_path.exists());
    assert!(!s.root.join("state/herdr-core/test/orchestration/runs.json").exists());
}

#[test]
fn core_sm_rpcs_refuse_legacy_runs_json_closed() {
    let s = session_stopped();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("runs.json"), b"{}").unwrap();
    start(&s);
    let mut conn = long_conn(&s);
    let reply = conn.call(1, "agent.children", json!({"parent_agent_uuid": "parent-1"}));
    assert_eq!(reply["error"]["data"]["kind"], "legacy_format_refused", "{reply}");
}
