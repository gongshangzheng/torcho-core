#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, session_stopped, start};
use herdr_core::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
use herdr_core::orchestration::core_store::{CoreStateFile, CoreStore};
use herdr_core::orchestration::sandbox::EnforcementState;
use serde_json::json;

const PARENT: &str = "11111111-1111-4111-8111-111111111111";
const CHILD: &str = "22222222-2222-4222-8222-222222222222";
const NODE: &str = "33333333-3333-4333-8333-333333333333";
const MISSING: &str = "44444444-4444-4444-8444-444444444444";

fn agent(id: &str, handle: String, parent: Option<&str>, state: AgentState) -> AgentRow {
    AgentRow {
        agent_uuid: id.into(),
        handle,
        display_name: id.into(),
        revision: 0,
        state,
        parent_agent_uuid: parent.map(str::to_string),
        worktree_uuid: None,
        node_queue: vec![],
        inbox: vec![],
        worktree_retention_intent_key: None,
        revocation_epoch: 0,
        sandbox_state: EnforcementState::Disabled,
        window_mode: AgentWindowMode::Visible,
        terminal_address: None,
        session: None,
    }
}

#[test]
fn handles_resolve_and_survive_restart() {
    let s = session_stopped();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    let mut store = CoreStore::empty();
    let parent = store.allocate_agent_handle("planner").unwrap();
    let child = store.allocate_agent_handle("worker").unwrap();
    let retired = store.allocate_agent_handle("worker").unwrap();
    assert_eq!((&*parent, &*child, &*retired), ("planner-1", "worker-1", "worker-2"));
    store.insert_agent(agent(PARENT, parent, None, AgentState::Ready)).unwrap();
    store.insert_agent(agent(CHILD, child, Some(PARENT), AgentState::Active)).unwrap();
    store.insert_agent(agent(MISSING, retired, Some(PARENT), AgentState::Failed)).unwrap();
    let node = store.allocate_node_handle();
    assert_eq!(node, "node-1");
    store
        .insert_node(NodeRow {
            node_uuid: NODE.into(),
            handle: node,
            revision: 0,
            state: NodeState::Active,
            attempt: 1,
            queue_reservation: None,
            wait: None,
            acceptance_gate: None,
            code_writers: Default::default(),
            deterministic_receipt: None,
            decision_cursor: None,
        })
        .unwrap();
    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.allocate_agent_handle("worker").unwrap(), "worker-3");
    assert_eq!(reloaded.allocate_agent_handle("planner").unwrap(), "planner-2");
    assert_eq!(reloaded.allocate_node_handle(), "node-2");
    start(&s);
    let mut conn = s.connect();
    for id in [PARENT, "planner-1"] {
        let result = conn.call(1, "agent.children", json!({"parent_agent_uuid": id}));
        let children = result["result"]["children"].as_array().unwrap();
        assert!(children.iter().any(|a| a["id"] == CHILD && a["handle"] == "worker-1"), "{result}");
    }
    for id in [CHILD, "worker-1"] {
        let result = conn.call(2, "agent.parent", json!({"agent_uuid": id}));
        assert_eq!(result["result"]["parent"]["id"], PARENT, "{result}");
        assert_eq!(result["result"]["parent"]["handle"], "planner-1", "{result}");
    }
    for id in ["99999999-9999-4999-8999-999999999999", "unknown-99"] {
        let result = conn.call(3, "agent.parent", json!({"agent_uuid": id}));
        assert_eq!(result["error"]["data"]["kind"], "not_found", "{result}");
    }
    let tree = json!({
        "tree_id": "triage", "root_id": "q1", "max_depth": 1, "timeout_action": "escalate",
        "questions": {"q1": {"id": "q1", "prompt": "Proceed?", "options": {"yes": {"kind": "leaf", "action": "continue"}}}}
    });
    let put = conn.call(3, "decision.tree_put", json!({"tree": tree, "coordinator_token": COORDINATOR}));
    assert_eq!(put["result"]["tree_id"], "triage", "{put}");
    for id in ["99999999-9999-4999-8999-999999999999", "node-99"] {
        let result = conn.call(
            4,
            "decision.start",
            json!({"node_uuid": id, "tree_id": "triage", "wait_owner": "human:owner-1", "coordinator_token": COORDINATOR}),
        );
        assert_eq!(result["error"]["data"]["kind"], "not_found", "{result}");
    }
    let started = conn.call(
        5,
        "decision.start",
        json!({"node_uuid": "node-1", "tree_id": "triage", "wait_owner": "human:owner-1", "coordinator_token": COORDINATOR}),
    );
    assert_eq!(started["result"]["node_state"], "waiting", "{started}");
    assert!(
        started["result"]["pending_hint"]
            .as_str()
            .unwrap()
            .starts_with("decision pending: triage/q1 (1/1) | Proceed? | options: yes | expires_at="),
        "{started}"
    );
    drop(conn);
    s.json(&["server", "stop"]);
    start(&s);
    let result = s.connect().call(6, "agent.parent", json!({"agent_uuid": "worker-1"}));
    assert_eq!(result["result"]["parent"]["id"], PARENT, "{result}");
    let status = s.connect().call(7, "decision.status", json!({"node_uuid": "node-1"}));
    assert_eq!(status["result"]["cursor"]["current_question_id"], "q1", "{status}");
}

#[test]
fn duplicate_import_reports_all_candidates() {
    let s = session_stopped();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    let mut state = CoreStateFile::default();
    for id in [PARENT, CHILD] {
        state.agents.insert(id.into(), agent(id, "worker-1".into(), None, AgentState::Ready));
    }
    for id in [PARENT, CHILD] {
        state.nodes.insert(
            id.into(),
            NodeRow {
                node_uuid: id.into(),
                handle: "node-1".into(),
                revision: 0,
                state: NodeState::Active,
                attempt: 1,
                queue_reservation: None,
                wait: None,
                acceptance_gate: None,
                code_writers: Default::default(),
                deterministic_receipt: None,
                decision_cursor: None,
            },
        );
    }
    std::fs::write(dir.join("core-state.json"), serde_json::to_vec(&state).unwrap()).unwrap();
    start(&s);
    let result = s.connect().call(1, "agent.parent", json!({"agent_uuid": "worker-1"}));
    assert_eq!(result["error"]["data"]["kind"], "invalid_params", "{result}");
    let message = result["error"]["message"].as_str().unwrap();
    assert!(message.contains(PARENT) && message.contains(CHILD), "{result}");
    let result = s.connect().call(
        2,
        "decision.start",
        json!({"node_uuid": "node-1", "tree_id": "triage", "wait_owner": "human:owner-1",
        "coordinator_token": COORDINATOR}),
    );
    assert_eq!(result["error"]["data"]["kind"], "invalid_params", "{result}");
    let message = result["error"]["message"].as_str().unwrap();
    assert!(message.contains(PARENT) && message.contains(CHILD), "{result}");
}
