#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, TOKEN, digest, session_stopped, start, torcho_bin, write_runs};
use common::{Conn, Session, pid_alive, wait_until};
use herdr_core::orchestration::authority::{
    ACTION_CODE_WRITE, AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
};
use herdr_core::orchestration::core_sm::{AgentState, AgentWindowMode, NodeRow, NodeState};
use herdr_core::orchestration::core_store::{CORE_STATE_FILE, CoreStore};
use herdr_core::orchestration::persistence::AuthorityPersistence;
use herdr_core::orchestration::sandbox::EnforcementState;
use herdr_core::orchestration::types::AuthorityFile;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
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
    store.insert_agent(mk_agent("outsider", AgentState::Ready, None)).unwrap();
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
    store
        .insert_node(NodeRow {
            node_uuid: "node-dep".into(),
            handle: "node-dep".into(),
            node_kind: herdr_core::orchestration::core_sm::NodeKind::Task,
            title: "completed dependency".into(),
            summary: "completed dependency".into(),
            revision: 0,
            state: NodeState::Completed,
            attempt: 1,
            queue_reservation: None,
            wait: None,
            park_cause: None,
            code_writers: ["peer-1", "child-1"].into_iter().map(str::to_string).collect(),
            deterministic_receipt: None,
            decision_cursor: None,
        })
        .unwrap();
    store
        .insert_node(NodeRow {
            node_uuid: "node-unrelated".into(),
            handle: "node-unrelated".into(),
            node_kind: herdr_core::orchestration::core_sm::NodeKind::Task,
            title: "unrelated ready node".into(),
            summary: "unrelated ready node".into(),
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
        .append_typed_edge(
            herdr_core::orchestration::core_sm::RuntimeEdgeKind::DependsOn,
            "node-ready",
            "node-dep",
            "test:depends",
        )
        .unwrap();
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

fn core_state(s: &Session) -> serde_json::Value {
    serde_json::from_slice(
        &std::fs::read(s.root.join("state/herdr-core/test/orchestration/core-state.json")).expect("core-state"),
    )
    .expect("core-state json")
}

fn assert_startup_reconciled(s: &Session) {
    assert_eq!(
        s.json(&["server", "status"])["torcho_startup_reconciled"],
        true,
        "startup reconciliation must finish before the core serves requests"
    );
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

    let spoofed_unrelated = conn.call(
        6,
        "group.claim",
        json!({
            "group_uuid": "g-1",
            "node_uuid": "node-unrelated",
            "expected_node_revision": 0,
            "claimant_agent_uuid": "peer-1",
            "expected_agent_revision": 0,
            "admission_id": "adm-no-aff",
            "has_dependency_link": true,
            "shared_module_or_file_affinity": true,
            "permission_matches": true,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(spoofed_unrelated["error"]["data"]["kind"], "affinity_mismatch", "{spoofed_unrelated}");

    let spoofed_permission = conn.call(
        61,
        "group.claim",
        json!({
            "group_uuid": "g-1",
            "node_uuid": "node-ready",
            "expected_node_revision": 0,
            "claimant_agent_uuid": "child-1",
            "expected_agent_revision": 0,
            "admission_id": "adm-no-permission",
            "has_dependency_link": true,
            "shared_module_or_file_affinity": true,
            "permission_matches": true,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(spoofed_permission["error"]["data"]["kind"], "affinity_mismatch", "{spoofed_permission}");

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
            "has_dependency_link": false,
            "shared_module_or_file_affinity": false,
            "permission_matches": false,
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
fn core_sm_rpcs_claim_group_decisions_once_through_the_api() {
    let s = session_stopped();
    seed_core_state(&s);
    start(&s);
    let mut conn = long_conn(&s);

    let created = conn.call(
        30,
        "group.create",
        json!({
            "group_uuid": "g-post",
            "mode": "hierarchical",
            "owner_agent_uuid": "parent-1",
            "initial_members": ["child-1", "peer-1"],
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(created["result"]["group"]["group_uuid"], "g-post", "{created}");

    let put = conn.call(31, "decision.tree_put", json!({ "tree": triage_tree(), "coordinator_token": COORDINATOR }));
    assert_eq!(put["result"]["tree_id"], "triage", "{put}");

    let started = conn.call(
        32,
        "decision.start",
        json!({
            "node_uuid": "node-1",
            "tree_id": "triage",
            "wait_owner": "agent:child-1",
            "ttl_seconds": 3600,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(started["result"]["node_state"], "waiting", "{started}");

    let routing = conn.call(
        33,
        "decision.answer",
        json!({ "node_uuid": "node-1", "slug": "unknown", "coordinator_token": COORDINATOR }),
    );
    assert!(
        routing["result"]["pending_hint"]
            .as_str()
            .is_some_and(|hint| hint.contains("options: forward_parent, post_group, needs_authority")),
        "{routing}"
    );
    let posted = conn.call(
        34,
        "decision.answer",
        json!({ "node_uuid": "node-1", "slug": "post_group", "coordinator_token": COORDINATOR }),
    );
    assert_eq!(posted["result"]["node_state"], "waiting", "{posted}");

    let unclaimed = conn.call(
        35,
        "decision.answer",
        json!({ "node_uuid": "node-1", "slug": "keep-shape", "coordinator_token": COORDINATOR }),
    );
    assert_eq!(unclaimed["error"]["data"]["kind"], "decision_claim_conflict", "{unclaimed}");

    let expected_revision = core_state(&s)["nodes"]["node-1"]["revision"].as_u64().expect("node revision");
    let outsider = conn.call(
        36,
        "decision.claim_group",
        json!({
            "node_uuid": "node-1",
            "claimant_agent_uuid": "outsider",
            "expected_node_revision": expected_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(outsider["error"]["data"]["kind"], "invalid_transition", "{outsider}");

    let claimed = conn.call(
        37,
        "decision.claim_group",
        json!({
            "node_uuid": "node-1",
            "claimant_agent_uuid": "peer-1",
            "expected_node_revision": expected_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(claimed["result"]["group_uuid"], "g-post", "{claimed}");
    assert_eq!(claimed["result"]["winner_agent_uuid"], "peer-1", "{claimed}");
    assert_eq!(claimed["result"]["node_revision"], expected_revision + 1, "{claimed}");

    let duplicate = conn.call(
        38,
        "decision.claim_group",
        json!({
            "node_uuid": "node-1",
            "claimant_agent_uuid": "child-1",
            "expected_node_revision": expected_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(duplicate["error"]["data"]["kind"], "revision_conflict", "{duplicate}");

    let claimed_again = conn.call(
        39,
        "decision.claim_group",
        json!({
            "node_uuid": "node-1",
            "claimant_agent_uuid": "child-1",
            "expected_node_revision": expected_revision + 1,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(claimed_again["error"]["data"]["kind"], "decision_claim_conflict", "{claimed_again}");

    let answered = conn.call(
        40,
        "decision.answer",
        json!({ "node_uuid": "node-1", "slug": "keep-shape", "coordinator_token": COORDINATOR }),
    );
    assert_eq!(answered["result"]["leaf_action"], "continue", "{answered}");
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
fn core_sm_rpcs_refuse_legacy_leases_json_closed() {
    let s = session_stopped();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("leases.json"), b"{}").unwrap();
    start(&s);
    let mut conn = long_conn(&s);
    let reply = conn.call(1, "decision.status", json!({"node_uuid": "node-1", "coordinator_token": COORDINATOR}));
    assert_eq!(reply["error"]["data"]["kind"], "legacy_format_refused", "{reply}");
}

#[test]
fn core_sm_rpcs_reconcile_a_crashed_active_run_once_across_sigkill_restart() {
    let s = session_stopped();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    let run_uuid = "crashed-run-1";
    let run = json!({
        "run_uuid": run_uuid,
        "attempt": 1,
        "state": "active",
        "reclaim_policy": "when_done",
        "survival": "independent",
        "role": "coordinator",
        "work_role": "coordinator",
        "claim": {"scope": "unscoped", "files": [], "resources": []},
        "task": {"change": "demo", "leaf": "leaf", "source": "openspec"},
        "acceptance": [],
        "terminal": "crashed-terminal",
        "workspace_id": null,
        "capability_digest": digest(TOKEN),
        "capability_generation": 1,
        "evidence": {"recorded": false},
        "report": {"status": "unknown", "attempt": 1},
        "last_exit": {"code": 0, "observed_ms": 1},
        "created_ms": 1,
        "updated_ms": 1,
        "history": [],
    });
    write_runs(&dir.join("runs.json"), &[run]).unwrap();

    start(&s);
    assert_startup_reconciled(&s);
    let first = core_state(&s)["runs"].clone();
    assert_eq!(first[run_uuid]["outcome"], "missing", "{first}");

    let pid = s.json(&["server", "status"])["pid"].as_i64().expect("core pid");
    assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGKILL) }, 0);
    wait_until("crashed core exits", || !pid_alive(pid));
    wait_until("crashed core socket closes", || !s.connect_ok());

    start(&s);
    assert_startup_reconciled(&s);
    let second = core_state(&s)["runs"].clone();
    assert_eq!(second, first, "the restarted reconcile must not rewrite an already classified run");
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
