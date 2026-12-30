#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, session_stopped, start, torcho_bin};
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
            node_kind: herdr_core::orchestration::core_sm::NodeKind::Task,
            title: "test node".into(),
            summary: "test node summary".into(),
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
    store
        .insert_node(NodeRow {
            node_uuid: "node-ready".into(),
            handle: "node-ready".into(),
            node_kind: herdr_core::orchestration::core_sm::NodeKind::Task,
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
        .insert_node(NodeRow {
            node_uuid: "node-verifying".into(),
            handle: "node-verifying".into(),
            node_kind: herdr_core::orchestration::core_sm::NodeKind::Task,
            title: "test verifying node".into(),
            summary: "test verifying node summary".into(),
            revision: 0,
            state: NodeState::Verifying,
            attempt: 1,
            queue_reservation: None,
            wait: None,
            park_cause: None,
            code_writers: BTreeSet::new(),
            deterministic_receipt: None,
            decision_cursor: None,
        })
        .unwrap();
    store.save(&dir).unwrap();
}

fn torcho_json(s: &Session, args: &[&str]) -> serde_json::Value {
    let out = s.program(torcho_bin()).args(args).output().expect("torcho runs");
    assert!(out.status.success(), "torcho {args:?} failed: {}", String::from_utf8_lossy(&out.stderr));
    serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|error| panic!("torcho {args:?}: bad json ({error}): {}", String::from_utf8_lossy(&out.stdout)))
}

fn torcho_error(s: &Session, args: &[&str]) -> serde_json::Value {
    let out = s.program(torcho_bin()).args(args).output().expect("torcho runs");
    assert!(!out.status.success(), "torcho {args:?} unexpectedly succeeded");
    serde_json::from_slice(&out.stderr).unwrap_or_else(|error| {
        panic!("torcho {args:?}: bad json error ({error}): {}", String::from_utf8_lossy(&out.stderr))
    })
}

#[test]
fn core_sm_rpcs_enforce_compact_queries_decision_tree_exits_affinity_and_cas_claim() {
    let s = session_stopped();
    seed_core_state(&s);
    start(&s);
    let mut conn = long_conn(&s);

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

    let put = conn.call(9, "decision.tree_put", json!({ "tree": triage_tree(), "coordinator_token": COORDINATOR }));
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
        started["result"]["pending_hint"].as_str().unwrap().starts_with(
            "decision pending: triage/q1 (1/2) | Keep the API shape? | options: break-shape, keep-shape, unknown | expires_at="
        ),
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

    let denied = conn.call(13, "decision.status", json!({"node_uuid": "node-1"}));
    assert_eq!(denied["error"]["data"]["kind"], "role_denied", "{denied}");
    let status = conn.call(14, "decision.status", json!({"node_uuid": "node-1", "coordinator_token": COORDINATOR}));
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
    let reply = conn.call(1, "decision.status", json!({"node_uuid": "node-1", "coordinator_token": COORDINATOR}));
    assert_eq!(reply["error"]["data"]["kind"], "legacy_format_refused", "{reply}");
}

#[test]
fn node_attention_requirements_changed_and_resume_state_are_wired_through_api_and_cli() {
    let s = session_stopped();
    seed_core_state(&s);
    start(&s);
    let mut conn = long_conn(&s);

    let api = conn.call(
        20,
        "node.requirements_changed",
        json!({
            "node_uuid": "node-1",
            "wait_owner": "human:api-owner",
            "detail": "scope narrowed",
            "now_ms": 1000,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(api["result"]["node_state"], "waiting", "{api}");
    assert_eq!(api["result"]["wait"]["wait_cause"], "paused_by_human", "{api}");
    assert_eq!(api["result"]["wait"]["wait_owner"], "human:api-owner", "{api}");
    assert_eq!(api["result"]["wait"]["resume_state"], "active", "{api}");
    assert_eq!(api["result"]["pause_records"][0]["event"], "requirements_changed", "{api}");
    assert_eq!(api["result"]["pause_records"][0]["principal"], "human:api-owner", "{api}");
    assert_eq!(api["result"]["pause_records"][0]["wait_detail"], "scope narrowed", "{api}");

    let repeated = conn.call(
        21,
        "node.requirements_changed",
        json!({
            "node_uuid": "node-1",
            "wait_owner": "human:api-owner",
            "detail": "scope narrowed",
            "now_ms": 1001,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(repeated["result"]["node_state"], "waiting", "{repeated}");
    assert_eq!(repeated["result"]["pause_records"].as_array().map(Vec::len), Some(1), "{repeated}");

    let changed = conn.call(
        22,
        "node.requirements_changed",
        json!({
            "node_uuid": "node-1",
            "wait_owner": "human:api-owner",
            "detail": "scope narrowed again",
            "now_ms": 1002,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(changed["result"]["pause_records"].as_array().map(Vec::len), Some(2), "{changed}");
    assert_eq!(changed["result"]["pause_records"][0]["wait_detail"], "scope narrowed", "{changed}");
    assert_eq!(changed["result"]["pause_records"][1]["wait_detail"], "scope narrowed again", "{changed}");

    let cli = torcho_json(
        &s,
        &[
            "--json",
            "node",
            "requirements-changed",
            "--node",
            "node-ready",
            "--owner",
            "human:cli-owner",
            "--detail",
            "scope replaced",
            "--now-ms",
            "2000",
        ],
    );
    assert_eq!(cli["node_state"], "waiting", "{cli}");
    assert_eq!(cli["wait"]["wait_cause"], "paused_by_human", "{cli}");
    assert_eq!(cli["wait"]["wait_owner"], "human:cli-owner", "{cli}");
    assert_eq!(cli["wait"]["resume_state"], "ready", "{cli}");
    assert_eq!(cli["pause_records"][0]["event"], "requirements_changed", "{cli}");
    assert_eq!(cli["pause_records"][0]["resume_state"], "ready", "{cli}");

    let rejected = torcho_error(
        &s,
        &[
            "--json",
            "node",
            "requirements-changed",
            "--node",
            "node-ready",
            "--owner",
            "agent:not-human",
            "--detail",
            "invalid owner",
            "--now-ms",
            "2001",
        ],
    );
    assert_eq!(rejected["error"]["kind"], "invalid_params", "{rejected}");
    assert!(
        rejected["error"]["message"].as_str().is_some_and(|message| message.contains("human wait_owner")),
        "{rejected}"
    );

    let verifying = torcho_json(
        &s,
        &[
            "--json",
            "node",
            "pause",
            "--node",
            "node-verifying",
            "--owner",
            "human:cli-owner",
            "--reason",
            "pause before signoff",
            "--now-ms",
            "3000",
        ],
    );
    assert_eq!(verifying["node_state"], "waiting", "{verifying}");
    assert_eq!(verifying["wait"]["resume_state"], "verifying", "{verifying}");
    assert_eq!(verifying["pause_records"][0]["resume_state"], "verifying", "{verifying}");

    drop(conn);
    assert!(s.hc(&["server", "stop"]).status.success());
    start(&s);
    let state: serde_json::Value = serde_json::from_slice(
        &std::fs::read(s.root.join("state/herdr-core/test/orchestration/core-state.json")).expect("core-state"),
    )
    .expect("core-state json");
    assert_eq!(state["nodes"]["node-1"]["state"], "waiting", "{state}");
    assert_eq!(state["nodes"]["node-1"]["wait"]["resume_state"], "active", "{state}");
    assert_eq!(state["nodes"]["node-ready"]["state"], "waiting", "{state}");
    assert_eq!(state["nodes"]["node-ready"]["wait"]["resume_state"], "ready", "{state}");
    assert_eq!(state["nodes"]["node-verifying"]["state"], "waiting", "{state}");
    assert_eq!(state["nodes"]["node-verifying"]["wait"]["resume_state"], "verifying", "{state}");
}
