#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, scratch_repo_with_tspec, session_stopped, start, torcho_bin};
use herdr_core::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
use herdr_core::orchestration::core_store::{CoreStateFile, CoreStore};
use herdr_core::orchestration::handles::{is_semantic_word_pair, semantic_word_pair};
use herdr_core::orchestration::sandbox::EnforcementState;
use herdr_core::terminals::CHILD_LABEL_SPACE;
use serde_json::{Value, json};
use std::time::Duration;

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
    store.insert_agent(agent(PARENT, String::new(), None, AgentState::Ready)).unwrap();
    store.insert_agent(agent(CHILD, String::new(), Some(PARENT), AgentState::Active)).unwrap();
    store.insert_agent(agent(MISSING, String::new(), Some(PARENT), AgentState::Failed)).unwrap();
    let node = store.allocate_node_handle();
    assert_eq!(node, "node-1");
    store
        .insert_node(NodeRow {
            node_uuid: NODE.into(),
            handle: node,
            node_kind: herdr_core::orchestration::core_sm::NodeKind::Task,
            title: "test node".into(),
            summary: "test node summary".into(),
            revision: 0,
            state: NodeState::Active,
            attempt: 1,
            queue_reservation: None,
            wait: None,
            park_cause: None,
            code_writers: Default::default(),
            deterministic_receipt: None,
            decision_cursor: None,
        })
        .unwrap();
    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.allocate_node_handle(), "node-2");
    start(&s);
    let mut conn = s.connect();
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
            .starts_with("decision pending: triage/q1 (1/1) | Proceed? | options: unknown, yes | expires_at="),
        "{started}"
    );

    let t1 = s.json(&["run", "--bg", "--", "sh", "-c", "sleep 60"])["address"]
        .as_str()
        .expect("t1 address")
        .to_string();
    let t2 = s.json(&["run", "--bg", "--", "sh", "-c", "sleep 60"])["address"]
        .as_str()
        .expect("t2 address")
        .to_string();
    let semantic = semantic_word_pair(CHILD, 0);
    let assigned = conn.call(
        10,
        "terminal.label_assign",
        json!({
            "terminal": t1,
            "space": CHILD_LABEL_SPACE,
            "label": semantic,
            "source": "dispatch",
            "owner": CHILD
        }),
    );
    assert_eq!(assigned["result"]["terminal_id"], t1, "{assigned}");
    assert_eq!(assigned["result"]["label"], semantic, "{assigned}");
    assert_eq!(assigned["result"]["space"], CHILD_LABEL_SPACE, "{assigned}");
    assert_eq!(assigned["result"]["source"], "dispatch", "{assigned}");
    assert_eq!(assigned["result"]["owner"], CHILD, "{assigned}");
    let expected_t1 = assigned["result"].clone();

    let collision = conn.call(
        11,
        "terminal.label_assign",
        json!({
            "terminal": t2,
            "space": CHILD_LABEL_SPACE,
            "label": semantic,
            "source": "dispatch",
            "owner": MISSING
        }),
    );
    assert_eq!(collision["error"]["data"]["kind"], "label_taken", "{collision}");
    assert!(collision["error"]["message"].as_str().is_some_and(|m| m.contains(&t1)), "{collision}");
    assert!(s.json(&["get", &t2]).get("terminal_label").is_none(), "collision must leave t2 unlabeled");
    let after_collision = conn.call(
        12,
        "terminal.label_resolve",
        json!({"space": CHILD_LABEL_SPACE, "label": semantic}),
    );
    assert_eq!(after_collision["result"], expected_t1, "{after_collision}");

    let renamed = conn.call(
        13,
        "terminal.label",
        json!({"terminal": t1, "labels": {"role": "reviewer", "name": "renamed"}}),
    );
    assert!(renamed.get("result").is_some(), "{renamed}");
    let after_rename = conn.call(
        14,
        "terminal.label_resolve",
        json!({"space": CHILD_LABEL_SPACE, "label": semantic}),
    );
    assert_eq!(after_rename["result"], expected_t1, "{after_rename}");
    assert_eq!(s.json(&["get", &t1])["terminal_label"], expected_t1);

    let _ = s.json(&["kill", "--force", &t1]);
    common::wait_until_for("t1 finishes", Duration::from_secs(10), || {
        s.json(&["get", &t1])["state"] == "finished"
    });
    let retired_resolve = conn.call(
        15,
        "terminal.label_resolve",
        json!({"space": CHILD_LABEL_SPACE, "label": semantic}),
    );
    assert_eq!(retired_resolve["error"]["data"]["kind"], "not_found", "{retired_resolve}");
    let reuse_before_restart = conn.call(
        16,
        "terminal.label_assign",
        json!({
            "terminal": t2,
            "space": CHILD_LABEL_SPACE,
            "label": semantic,
            "source": "dispatch",
            "owner": MISSING
        }),
    );
    assert_eq!(reuse_before_restart["error"]["data"]["kind"], "label_taken", "{reuse_before_restart}");
    assert!(
        reuse_before_restart["error"]["message"].as_str().is_some_and(|m| m.contains("retired")),
        "{reuse_before_restart}"
    );
    assert!(s.json(&["get", &t2]).get("terminal_label").is_none(), "retired refusal must leave t2 unlabeled");
    let _ = s.json(&["kill", "--force", &t2]);

    drop(conn);
    s.json(&["server", "stop"]);
    start(&s);
    let mut restarted = s.connect();
    let status = restarted.call(7, "decision.status", json!({"node_uuid": "node-1", "coordinator_token": COORDINATOR}));
    assert_eq!(status["result"]["cursor"]["current_question_id"], "q1", "{status}");

    let t3 = s.json(&["run", "--bg", "--", "sh", "-c", "sleep 60"])["address"]
        .as_str()
        .expect("t3 address")
        .to_string();
    let reuse_after_restart = restarted.call(
        17,
        "terminal.label_assign",
        json!({
            "terminal": t3,
            "space": CHILD_LABEL_SPACE,
            "label": semantic,
            "source": "dispatch",
            "owner": MISSING
        }),
    );
    assert_eq!(reuse_after_restart["error"]["data"]["kind"], "label_taken", "{reuse_after_restart}");
    assert!(
        reuse_after_restart["error"]["message"].as_str().is_some_and(|m| m.contains("retired")),
        "{reuse_after_restart}"
    );
    assert!(s.json(&["get", &t3]).get("terminal_label").is_none(), "retired refusal must leave t3 unlabeled");
    let _ = s.json(&["kill", "--force", &t3]);
}

#[test]
fn three_surface_parity_uses_same_bound_terminal_label() {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();

    let items = json!([{
        "task": {"source": "direct", "task_key": "parity-task"},
        "claim": {"scope": "proven", "files": ["parity.txt"], "resources": []},
        "overrides": {"program": "sh -c 'sleep 60'"}
    }])
    .to_string();
    let dispatched = s
        .program(torcho_bin())
        .args(["--json", "dispatch", &repo_s, "req-semantic-parity", "--input", &items])
        .output()
        .expect("torcho dispatch runs");
    assert_eq!(
        dispatched.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&dispatched.stdout),
        String::from_utf8_lossy(&dispatched.stderr)
    );
    let dispatch_json: Value = serde_json::from_slice(&dispatched.stdout).expect("dispatch json");
    let item = &dispatch_json["items"][0];
    let dt = item["terminal"].as_str().expect("dispatched terminal");
    let agent_uuid = item["agent_uuid"].as_str().expect("agent_uuid");
    let d_label = &item["terminal_label"];
    let label_str = d_label["label"].as_str().expect("terminal_label.label");
    assert!(is_semantic_word_pair(label_str), "{item}");
    assert_eq!(d_label["terminal_id"], dt, "{item}");
    assert_eq!(d_label["space"], CHILD_LABEL_SPACE, "{item}");
    assert_eq!(d_label["source"], "dispatch", "{item}");
    assert_eq!(d_label["owner"], agent_uuid, "{item}");

    let mut conn = s.connect();
    let summary = conn.call(
        1,
        "agent.list",
        json!({"caller": null, "coordinator_token": COORDINATOR, "children": true}),
    );
    let summary_handles: Vec<&str> = summary["result"]["agents"]
        .as_array()
        .expect("agent.list agents array")
        .iter()
        .filter_map(|row| row["handle"].as_str())
        .collect();
    assert!(summary_handles.contains(&label_str), "child summary missing {label_str}: {summary}");

    let resolved = conn.call(
        2,
        "terminal.label_resolve",
        json!({"space": CHILD_LABEL_SPACE, "label": label_str}),
    );
    assert_eq!(resolved["result"], *d_label, "{resolved}");
    assert_eq!(s.json(&["get", dt])["terminal_label"], *d_label);

    let _ = s.json(&["kill", "--force", dt]);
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
                node_kind: herdr_core::orchestration::core_sm::NodeKind::Task,
                title: "test node".into(),
                summary: "test node summary".into(),
                revision: 0,
                state: NodeState::Active,
                attempt: 1,
                queue_reservation: None,
                wait: None,
                park_cause: None,
                code_writers: Default::default(),
                deterministic_receipt: None,
                decision_cursor: None,
            },
        );
    }
    std::fs::write(dir.join("core-state.json"), serde_json::to_vec(&state).unwrap()).unwrap();
    start(&s);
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
