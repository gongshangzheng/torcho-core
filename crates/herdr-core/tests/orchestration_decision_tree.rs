#![cfg(unix)]

mod common;

use common::Session;
use common::orchestration::{COORDINATOR, session_stopped, start};
use herdr_core::orchestration::core_sm::{NodeRow, NodeState};
use herdr_core::orchestration::core_store::{CORE_STATE_FILE, CoreStore};
use serde_json::{Value, json};

const NODE: &str = "11111111-1111-4111-8111-111111111111";

fn tree(tree_id: &str, max_depth: u8, questions: Value) -> Value {
    json!({ "tree_id": tree_id, "root_id": "q1", "max_depth": max_depth, "timeout_action": "escalate", "questions": questions })
}

fn triage() -> Value {
    tree(
        "triage",
        3,
        json!({
            "q1": {
                "id": "q1",
                "prompt": "  Keep   the\n API shape? ",
                "options": {
                    "keep-shape": {"kind": "question", "id": "q2"},
                    "cancel_now": {"kind": "leaf", "action": "cancel"}
                }
            },
            "q2": {
                "id": "q2",
                "prompt": "Who signs off?",
                "options": {
                    "proceed": {"kind": "leaf", "action": "continue"},
                    "replan_it": {"kind": "leaf", "action": "replan"},
                    "ask_can": {"kind": "leaf", "action": "escalate"}
                }
            }
        }),
    )
}

fn seed(s: &Session, state: Option<Value>) {
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).expect("orchestration dir");
    let bytes = match state {
        Some(value) => serde_json::to_vec_pretty(&value).unwrap(),
        None => {
            let mut store = CoreStore::empty();
            store
                .insert_node(NodeRow {
                    node_uuid: NODE.into(),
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
                })
                .unwrap();
            store.save(&dir).unwrap();
            return;
        }
    };
    std::fs::write(dir.join(CORE_STATE_FILE), bytes).unwrap();
}

fn read_node(s: &Session) -> Value {
    let bytes = std::fs::read(s.root.join("state/herdr-core/test/orchestration").join(CORE_STATE_FILE)).unwrap();
    serde_json::from_slice::<Value>(&bytes).unwrap()["nodes"][NODE].clone()
}

fn start_tree(s: &Session, tree: Value) -> (Value, Value) {
    let mut conn = s.connect();
    let put = conn.call(1, "decision.tree_put", json!({"tree": tree, "coordinator_token": COORDINATOR}));
    assert!(put["result"]["tree_id"].is_string(), "{put}");
    let started = conn.call(
        2,
        "decision.start",
        json!({"node_uuid": "node-1", "tree_id": tree["tree_id"], "wait_owner": "human:can", "coordinator_token": COORDINATOR}),
    );
    (put, started)
}

#[test]
fn static_validation_rejects_cycle_depth_dangling_and_bad_slug_without_mutating_state() {
    let s = session_stopped();
    seed(&s, None);
    start(&s);
    let mut conn = s.connect();

    let cycle = tree(
        "cycle",
        3,
        json!({"q1": {"id": "q1", "prompt": "loop", "options": {"back": {"kind": "question", "id": "q1"}}}}),
    );
    let reply = conn.call(1, "decision.tree_put", json!({"tree": cycle, "coordinator_token": COORDINATOR}));
    assert_eq!(reply["error"]["data"]["kind"], "decision_tree_cycle", "{reply}");

    let too_deep = tree(
        "deep",
        3,
        json!({
            "q1": {"id": "q1", "prompt": "a", "options": {"next": {"kind": "question", "id": "q2"}}},
            "q2": {"id": "q2", "prompt": "b", "options": {"next": {"kind": "question", "id": "q3"}}},
            "q3": {"id": "q3", "prompt": "c", "options": {"next": {"kind": "question", "id": "q4"}}},
            "q4": {"id": "q4", "prompt": "d", "options": {"done": {"kind": "leaf", "action": "continue"}}}
        }),
    );
    let reply = conn.call(2, "decision.tree_put", json!({"tree": too_deep, "coordinator_token": COORDINATOR}));
    assert_eq!(reply["error"]["data"]["kind"], "decision_tree_depth_exceeded", "{reply}");

    let declared = tree(
        "declared",
        4,
        json!({"q1": {"id": "q1", "prompt": "a", "options": {"done": {"kind": "leaf", "action": "continue"}}}}),
    );
    let reply = conn.call(3, "decision.tree_put", json!({"tree": declared, "coordinator_token": COORDINATOR}));
    assert_eq!(reply["error"]["data"]["kind"], "decision_tree_depth_exceeded", "{reply}");

    let dangling = tree(
        "dangling",
        3,
        json!({"q1": {"id": "q1", "prompt": "a", "options": {"next": {"kind": "question", "id": "ghost"}}}}),
    );
    let reply = conn.call(4, "decision.tree_put", json!({"tree": dangling, "coordinator_token": COORDINATOR}));
    assert_eq!(reply["error"]["data"]["kind"], "decision_tree_dangling_ref", "{reply}");

    let bad_slug = tree(
        "slug",
        3,
        json!({"q1": {"id": "q1", "prompt": "a", "options": {"Use-Cache": {"kind": "leaf", "action": "continue"}}}}),
    );
    let reply = conn.call(5, "decision.tree_put", json!({"tree": bad_slug, "coordinator_token": COORDINATOR}));
    assert_eq!(reply["error"]["data"]["kind"], "decision_tree_invalid_definition", "{reply}");

    let unknown_action = tree(
        "action",
        3,
        json!({"q1": {"id": "q1", "prompt": "a", "options": {"done": {"kind": "leaf", "action": "pause"}}}}),
    );
    let reply = conn.call(6, "decision.tree_put", json!({"tree": unknown_action, "coordinator_token": COORDINATOR}));
    assert_eq!(reply["error"]["data"]["kind"], "invalid_params", "{reply}");

    let denied = conn.call(7, "decision.tree_put", json!({"tree": triage()}));
    assert_eq!(denied["error"]["data"]["kind"], "role_denied", "{denied}");

    let kebab = tree(
        "kebab",
        3,
        json!({"q1": {"id": "q1", "prompt": "a", "options": {"keep-shape": {"kind": "leaf", "action": "continue"}}}}),
    );
    let reply = conn.call(8, "decision.tree_put", json!({"tree": kebab, "coordinator_token": COORDINATOR}));
    assert_eq!(reply["result"]["tree_id"], "kebab", "{reply}");

    let state: Value = serde_json::from_slice(
        &std::fs::read(s.root.join("state/herdr-core/test/orchestration").join(CORE_STATE_FILE)).unwrap(),
    )
    .unwrap();
    let trees: Vec<&str> = state["decision_trees"].as_object().unwrap().keys().map(String::as_str).collect();
    assert_eq!(trees, vec!["kebab"], "{trees:?}");
}

#[test]
fn node_cannot_advance_while_a_question_is_pending_and_the_hint_is_one_line() {
    let s = session_stopped();
    seed(&s, None);
    start(&s);
    let (_, started) = start_tree(&s, triage());
    assert_eq!(started["result"]["node_state"], "waiting", "{started}");
    let hint = started["result"]["pending_hint"].as_str().expect("hint");
    assert_eq!(hint.lines().count(), 1, "{hint}");
    assert!(
        hint.starts_with(
            "decision pending: triage/q1 (1/3) | Keep the API shape? | options: cancel_now, keep-shape, unknown | expires_at="
        ),
        "{hint}"
    );

    let mut conn = s.connect();
    let status = conn.call(3, "decision.status", json!({"node_uuid": "node-1", "coordinator_token": COORDINATOR}));
    assert_eq!(status["result"]["pending_hint"].as_str(), Some(hint), "{status}");

    let wrong = conn.call(
        4,
        "decision.answer",
        json!({"node_uuid": "node-1", "slug": "proceed", "coordinator_token": COORDINATOR}),
    );
    assert_eq!(wrong["error"]["data"]["kind"], "unknown_decision_option", "{wrong}");
    let status = conn.call(5, "decision.status", json!({"node_uuid": "node-1", "coordinator_token": COORDINATOR}));
    assert_eq!(status["result"]["pending_hint"].as_str(), Some(hint), "cursor unchanged after rejection");
    let on_disk: Value = serde_json::from_slice(
        &std::fs::read(s.root.join("state/herdr-core/test/orchestration").join(CORE_STATE_FILE)).unwrap(),
    )
    .unwrap();
    assert_eq!(on_disk["nodes"][NODE]["state"], "waiting", "{on_disk}");
    assert_eq!(on_disk["nodes"][NODE]["wait"]["wait_cause"], "decision_pending", "{on_disk}");
    assert_eq!(on_disk["nodes"][NODE]["wait"]["wait_detail"], "triage/q1", "{on_disk}");

    let advanced = conn.call(
        6,
        "decision.answer",
        json!({"node_uuid": "node-1", "slug": "keep-shape", "coordinator_token": COORDINATOR}),
    );
    assert_eq!(advanced["result"]["node_state"], "waiting", "{advanced}");
    assert_eq!(advanced["result"]["chosen_path"], json!(["keep-shape"]), "{advanced}");
    assert!(
        advanced["result"]["pending_hint"].as_str().unwrap().starts_with(
            "decision pending: triage/q2 (2/3) | Who signs off? | options: ask_can, proceed, replan_it, unknown | expires_at="
        ),
        "{}",
        advanced
    );
}

#[test]
fn three_exits_cover_leaf_actions_explicit_escalate_and_default_timeout() {
    for (slug, leaf, state) in
        [("proceed", "continue", "active"), ("replan_it", "replan", "ready"), ("cancel_now", "cancel", "cancelled")]
    {
        let s = session_stopped();
        seed(&s, None);
        start(&s);
        let mut conn = s.connect();
        conn.call(1, "decision.tree_put", json!({"tree": triage(), "coordinator_token": COORDINATOR}));
        conn.call(2, "decision.start", json!({"node_uuid": "node-1", "tree_id": "triage", "wait_owner": "human:can", "coordinator_token": COORDINATOR}));
        if slug != "cancel_now" {
            conn.call(
                3,
                "decision.answer",
                json!({"node_uuid": "node-1", "slug": "keep-shape", "coordinator_token": COORDINATOR}),
            );
        }
        let answered = conn.call(
            4,
            "decision.answer",
            json!({"node_uuid": "node-1", "slug": slug, "coordinator_token": COORDINATOR}),
        );
        assert_eq!(answered["result"]["leaf_action"], leaf, "{answered}");
        assert_eq!(answered["result"]["node_state"], state, "{answered}");
        assert_eq!(answered["result"]["pending_hint"], json!(null), "{answered}");
        let status = conn.call(5, "decision.status", json!({"node_uuid": "node-1", "coordinator_token": COORDINATOR}));
        assert_eq!(status["result"]["cursor"], json!(null), "{status}");
    }

    let s = session_stopped();
    seed(&s, None);
    start(&s);
    let mut conn = s.connect();
    conn.call(1, "decision.tree_put", json!({"tree": triage(), "coordinator_token": COORDINATOR}));
    conn.call(2, "decision.start", json!({"node_uuid": "node-1", "tree_id": "triage", "wait_owner": "human:can", "coordinator_token": COORDINATOR}));
    conn.call(
        3,
        "decision.answer",
        json!({"node_uuid": "node-1", "slug": "keep-shape", "coordinator_token": COORDINATOR}),
    );
    let escalated = conn.call(
        4,
        "decision.answer",
        json!({"node_uuid": "node-1", "slug": "ask_can", "reason": "needs a signature", "coordinator_token": COORDINATOR}),
    );
    assert_eq!(escalated["result"]["leaf_action"], "escalate", "{escalated}");
    assert_eq!(escalated["result"]["node_state"], "waiting", "{escalated}");
    let on_disk = read_node(&s);
    assert_eq!(on_disk["wait"]["wait_cause"], "needs_authority", "{on_disk}");
    assert_eq!(on_disk["wait"]["wait_detail"], "needs a signature", "{on_disk}");
    assert_eq!(on_disk["wait"]["wait_owner"], "human:can", "{on_disk}");
    assert_eq!(on_disk["wait"]["return_point"], "decision_tree:triage:keep-shape/ask_can", "{on_disk}");

    let s = session_stopped();
    seed(&s, None);
    start(&s);
    let mut conn = s.connect();
    conn.call(1, "decision.tree_put", json!({"tree": triage(), "coordinator_token": COORDINATOR}));
    let started = conn.call(
        2,
        "decision.start",
        json!({"node_uuid": "node-1", "tree_id": "triage", "wait_owner": "human:can", "ttl_seconds": 0, "coordinator_token": COORDINATOR}),
    );
    let expires_at = started["result"]["cursor"]["expires_at"].as_u64().unwrap();
    let expired = conn.call(
        3,
        "decision.answer",
        json!({"node_uuid": "node-1", "slug": "cancel_now", "coordinator_token": COORDINATOR}),
    );
    assert_eq!(expired["error"]["data"]["kind"], "decision_cursor_expired", "{expired}");
    let early = conn.call(4, "decision.tick", json!({"now_ms": expires_at - 1, "coordinator_token": COORDINATOR}));
    assert_eq!(early["result"]["converged"], json!([]), "{early}");
    let ticked = conn.call(5, "decision.tick", json!({"now_ms": expires_at, "coordinator_token": COORDINATOR}));
    assert_eq!(ticked["result"]["converged"][0]["node_uuid"], NODE, "{ticked}");
    assert_eq!(ticked["result"]["converged"][0]["action"], "escalate", "{ticked}");
    let on_disk = read_node(&s);
    assert_eq!(on_disk["wait"]["wait_cause"], "needs_authority", "{on_disk}");
    assert_eq!(on_disk["wait"]["wait_detail"], "timeout", "{on_disk}");
    assert_eq!(on_disk["wait"]["wait_owner"], "human:can", "{on_disk}");
    assert_eq!(on_disk["wait"]["return_point"], "decision_tree:triage:", "{on_disk}");
    let again = conn.call(7, "decision.tick", json!({"now_ms": expires_at + 1, "coordinator_token": COORDINATOR}));
    assert_eq!(again["result"]["converged"], json!([]), "repeat tick is idempotent");
}

#[test]
fn explicit_escalate_clears_the_cursor_and_keeps_recovery_data() {
    let s = session_stopped();
    seed(&s, None);
    start(&s);
    let mut conn = s.connect();
    conn.call(1, "decision.tree_put", json!({"tree": triage(), "coordinator_token": COORDINATOR}));
    conn.call(2, "decision.start", json!({"node_uuid": "node-1", "tree_id": "triage", "wait_owner": "human:can", "coordinator_token": COORDINATOR}));
    conn.call(
        3,
        "decision.answer",
        json!({"node_uuid": "node-1", "slug": "keep-shape", "coordinator_token": COORDINATOR}),
    );
    let escalated = conn.call(
        4,
        "decision.escalate",
        json!({"node_uuid": "node-1", "wait_owner": "agent:22222222-2222-4222-8222-222222222222", "reason": "  owner must decide  ", "coordinator_token": COORDINATOR}),
    );
    assert_eq!(escalated["result"]["node_state"], "waiting", "{escalated}");
    assert_eq!(escalated["result"]["cursor"], json!(null), "{escalated}");
    assert_eq!(escalated["result"]["needs_you_id"], "needs-you-1", "{escalated}");
    let on_disk = read_node(&s);
    assert_eq!(on_disk["wait"]["wait_cause"], "needs_authority", "{on_disk}");
    assert_eq!(on_disk["wait"]["wait_detail"], "owner must decide", "{on_disk}");
    assert_eq!(on_disk["wait"]["wait_owner"], "agent:22222222-2222-4222-8222-222222222222", "{on_disk}");
    assert_eq!(on_disk["wait"]["return_point"], "decision_tree:triage:keep-shape", "{on_disk}");
    assert_eq!(on_disk["wait"]["needs_you_id"], "needs-you-1", "{on_disk}");
    let again = conn.call(
        6,
        "decision.escalate",
        json!({"node_uuid": "node-1", "wait_owner": "human:can", "reason": "again", "coordinator_token": COORDINATOR}),
    );
    assert_eq!(again["error"]["data"]["kind"], "not_found", "{again}");
}

#[test]
fn decision_start_with_complete_path_executes_the_leaf_immediately() {
    let s = session_stopped();
    seed(&s, None);
    start(&s);
    let mut conn = s.connect();
    conn.call(1, "decision.tree_put", json!({"tree": triage(), "coordinator_token": COORDINATOR}));
    let started = conn.call(
        2,
        "decision.start",
        json!({
            "node_uuid": "node-1",
            "tree_id": "triage",
            "wait_owner": "human:can",
            "decision_path": "q1=keep-shape,q2=proceed",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(started["result"]["node_state"], "active", "{started}");
    assert_eq!(started["result"]["leaf_action"], "continue", "{started}");
    assert_eq!(started["result"]["chosen_path"], json!(["keep-shape", "proceed"]), "{started}");
    assert_eq!(started["result"]["cursor"], json!(null), "{started}");
    assert_eq!(started["result"]["pending_hint"], json!(null), "{started}");
    let on_disk = read_node(&s);
    assert_eq!(on_disk["state"], "active", "{on_disk}");
    assert_eq!(on_disk["wait"], json!(null), "{on_disk}");
    assert_eq!(on_disk["decision_cursor"], json!(null), "{on_disk}");

    let s = session_stopped();
    seed(&s, None);
    start(&s);
    let mut conn = s.connect();
    conn.call(1, "decision.tree_put", json!({"tree": triage(), "coordinator_token": COORDINATOR}));
    let started = conn.call(
        2,
        "decision.start",
        json!({
            "node_uuid": "node-1",
            "tree_id": "triage",
            "wait_owner": "human:can",
            "decision_path": "q1=keep-shape,q2=ask_can",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(started["result"]["node_state"], "waiting", "{started}");
    assert_eq!(started["result"]["leaf_action"], "escalate", "{started}");
    assert_eq!(started["result"]["cursor"], json!(null), "{started}");
    let on_disk = read_node(&s);
    assert_eq!(on_disk["wait"]["wait_cause"], "needs_authority", "{on_disk}");
    assert_eq!(on_disk["wait"]["wait_detail"], "escalate", "{on_disk}");
    assert_eq!(on_disk["wait"]["wait_owner"], "human:can", "{on_disk}");
    assert_eq!(on_disk["wait"]["return_point"], "decision_tree:triage:keep-shape/ask_can", "{on_disk}");
}

#[test]
fn decision_start_with_missing_invalid_or_partial_path_parks_at_the_first_unresolved_question() {
    for (path, question_id, chosen_path) in [
        ("q2=proceed", "q1", json!([])),
        ("q1=Keep-Shape", "q1", json!([])),
        ("q1=keep-shape", "q2", json!(["keep-shape"])),
        ("q1=keep-shape,q2=missing", "q2", json!(["keep-shape"])),
        ("q1=keep-shape,q2=proceed,q3=extra", "q2", json!(["keep-shape"])),
    ] {
        let s = session_stopped();
        seed(&s, None);
        start(&s);
        let mut conn = s.connect();
        conn.call(1, "decision.tree_put", json!({"tree": triage(), "coordinator_token": COORDINATOR}));
        let started = conn.call(
            2,
            "decision.start",
            json!({
                "node_uuid": "node-1",
                "tree_id": "triage",
                "wait_owner": "human:can",
                "decision_path": path,
                "coordinator_token": COORDINATOR,
            }),
        );
        assert_eq!(started["result"]["node_state"], "waiting", "{path}: {started}");
        assert_eq!(started["result"]["leaf_action"], json!(null), "{path}: {started}");
        assert_eq!(started["result"]["chosen_path"], chosen_path, "{path}: {started}");
        assert_eq!(started["result"]["cursor"]["current_question_id"], question_id, "{path}: {started}");
        let hint = started["result"]["pending_hint"].as_str().expect("pending hint");
        assert_eq!(hint.lines().count(), 1, "{path}: {hint}");
        assert!(hint.starts_with(&format!("decision pending: triage/{question_id}")), "{path}: {hint}");
        let on_disk = read_node(&s);
        assert_eq!(on_disk["state"], "waiting", "{path}: {on_disk}");
        assert_eq!(on_disk["wait"]["wait_cause"], "decision_pending", "{path}");
        assert_eq!(on_disk["wait"]["wait_detail"], format!("triage/{question_id}"), "{path}");
        assert_eq!(on_disk["decision_cursor"]["current_question_id"], question_id, "{path}");
        assert_eq!(on_disk["decision_cursor"]["chosen_path"], chosen_path, "{path}");
    }

    let s = session_stopped();
    seed(&s, None);
    start(&s);
    let mut conn = s.connect();
    conn.call(1, "decision.tree_put", json!({"tree": triage(), "coordinator_token": COORDINATOR}));
    conn.call(
        2,
        "decision.start",
        json!({
            "node_uuid": "node-1",
            "tree_id": "triage",
            "wait_owner": "human:can",
            "decision_path": "q1=keep-shape",
            "coordinator_token": COORDINATOR,
        }),
    );
    let answered = conn.call(
        3,
        "decision.answer",
        json!({"node_uuid": "node-1", "slug": "proceed", "coordinator_token": COORDINATOR}),
    );
    assert_eq!(answered["result"]["leaf_action"], "continue", "{answered}");
    assert_eq!(answered["result"]["chosen_path"], json!(["keep-shape", "proceed"]), "{answered}");
    assert_eq!(answered["result"]["node_state"], "active", "{answered}");
}

#[test]
fn format_version_2_and_legacy_decision_fields_are_refused_on_startup() {
    let s = session_stopped();
    seed(&s, Some(json!({"format_version": 2, "nodes": {}})));
    start(&s);
    let reply = s.connect().call(1, "decision.status", json!({"node_uuid": NODE, "coordinator_token": COORDINATOR}));
    assert_eq!(reply["error"]["data"]["kind"], "format_version_mismatch", "{reply}");

    let s = session_stopped();
    seed(&s, Some(json!({"format_version": 3, "decisions": {}, "decision_seq": {}})));
    start(&s);
    let reply = s.connect().call(1, "decision.status", json!({"node_uuid": NODE, "coordinator_token": COORDINATOR}));
    assert_eq!(reply["error"]["data"]["kind"], "recovery_required", "{reply}");
    let message = reply["error"]["message"].as_str().unwrap();
    assert!(message.contains("decisions") || message.contains("unknown field"), "{message}");
}
