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
fn core_sm_rpcs_enforce_compact_queries_two_stage_decisions_affinity_and_cas_claim() {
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
        "decision.open",
        json!({
            "owner_agent_uuid": "child-1",
            "node_uuid": "node-1",
            "group_uuid": "g-1",
            "options": [{"option_id": "stay_solo", "meaning": "continue solo"}],
        }),
    );
    assert_eq!(denied["error"]["data"]["kind"], "role_denied", "{denied}");

    let opened = conn.call(
        9,
        "decision.open",
        json!({
            "owner_agent_uuid": "child-1",
            "node_uuid": "node-1",
            "group_uuid": "g-1",
            "options": [{"option_id": "stay_solo", "meaning": "continue solo"}],
            "coordinator_token": COORDINATOR,
        }),
    );
    let dec_short = opened["result"]["short_id"].as_str().expect("short_id").to_string();
    assert_eq!(dec_short, "dec-1", "{opened}");
    let opts: Vec<&str> = opened["result"]["decision"]["options"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["option_id"].as_str().unwrap())
        .collect();
    assert_eq!(opts, vec!["stay_solo", "unknown"]);

    let no_reason = conn.call(
        10,
        "decision.submit",
        json!({
            "decision_id": dec_short,
            "actor_agent_uuid": "child-1",
            "choice": "unknown",
            "reason": "  ",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(no_reason["error"]["data"]["kind"], "reason_required", "{no_reason}");

    let stage2 = conn.call(
        11,
        "decision.submit",
        json!({
            "decision_id": "dec-1",
            "actor_agent_uuid": "child-1",
            "choice": "unknown",
            "reason": "need guidance",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(stage2["result"]["outcome"], "routing_required", "{stage2}");
    let routing_id = stage2["result"]["short_id"].as_str().unwrap().to_string();
    let routing_opts: Vec<&str> = stage2["result"]["routing_decision"]["options"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["option_id"].as_str().unwrap())
        .collect();
    assert_eq!(routing_opts, vec!["forward_parent", "post_group", "needs_authority"]);

    let posted = conn.call(
        12,
        "decision.post_group",
        json!({
            "decision_id": routing_id,
            "actor_agent_uuid": "child-1",
            "group_uuid": "g-1",
            "reason": "group triage",
            "coordinator_token": COORDINATOR,
        }),
    );
    let posted_key = posted["result"]["decision"]["key"]["owner_agent_uuid"].as_str().unwrap();
    let posted_seq = posted["result"]["decision"]["key"]["seq"].as_u64().unwrap();
    let posted_storage = format!("{posted_key}:{posted_seq}");
    let winner = conn.call(
        13,
        "decision.claim",
        json!({
            "decision_id": posted_storage,
            "claimant_agent_uuid": "peer-1",
            "expected_revision": 0,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(winner["result"]["decision"]["decision_owner"], "peer-1", "{winner}");
    let loser = conn.call(
        14,
        "decision.claim",
        json!({
            "decision_id": posted_storage,
            "claimant_agent_uuid": "child-1",
            "expected_revision": 1,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(loser["error"]["data"]["kind"], "decision_claim_conflict", "{loser}");

    let opened2 = conn.call(
        15,
        "decision.open",
        json!({
            "owner_agent_uuid": "child-1",
            "node_uuid": "node-1",
            "options": [{"option_id": "keep_working", "meaning": "keep going"}],
            "coordinator_token": COORDINATOR,
        }),
    );
    let dec2 = opened2["result"]["short_id"].as_str().unwrap().to_string();
    let suspended = conn.call(
        16,
        "decision.submit",
        json!({
            "decision_id": dec2,
            "actor_agent_uuid": "child-1",
            "choice": "not_a_real_choice",
            "reason": "misread menu",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(suspended["result"]["outcome"], "suspended_needs_authority", "{suspended}");
    assert_eq!(suspended["result"]["node_state"], "waiting", "{suspended}");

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
