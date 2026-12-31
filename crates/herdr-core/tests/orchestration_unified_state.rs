#![cfg(unix)]
mod common;

use common::orchestration::{COORDINATOR, session_stopped, start, torcho_bin, workspace_create};
use serde_json::{Value, json};
use std::time::Duration;

fn torcho(s: &common::Session, args: &[&str]) -> std::process::Output {
    s.program(torcho_bin()).args(args).output().expect("torcho runs")
}

fn torcho_json(s: &common::Session, args: &[&str]) -> Value {
    let out = torcho(s, args);
    assert!(out.status.success(), "torcho {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    serde_json::from_slice(&out.stdout).expect("json")
}

fn scratch_workspace(s: &common::Session) -> String {
    let repo = common::orchestration::scratch_repo_with_tspec(&s.root);
    let created = workspace_create(s, &repo.display().to_string(), "w1", "branch/w1", "HEAD");
    created["workspace_id"].as_str().expect("workspace id").to_string()
}

#[test]
fn cmd_dispatch_creates_node_without_agent_or_run_and_applies_acceptance() {
    let s = session_stopped();
    start(&s);
    let workspace_id = scratch_workspace(&s);
    let items = json!([{
        "cmd": "true",
        "overrides": {"worktree_uuid": workspace_id, "accept": "true", "title": "Unified cmd"}
    }]);
    let dispatched = torcho_json(
        &s,
        &[
            "--json",
            "dispatch",
            &s.root.join("repo").display().to_string(),
            "req-unified",
            "--input",
            &items.to_string(),
        ],
    );
    let item = &dispatched["items"][0];
    let node_uuid = item["node_uuid"].as_str().expect("node_uuid").to_string();
    assert!(item["run_uuid"].is_null(), "cmd has no Run: {dispatched}");
    assert!(item["agent_uuid"].is_null(), "cmd has no Agent: {dispatched}");
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let view = torcho_json(&s, &["--json", "get", &node_uuid]);
        if view["state"] == "completed" {
            assert_eq!(view["node_uuid"], node_uuid.as_str());
            assert_eq!(view["outcome"], "succeeded");
            assert_eq!(view["exit_code"], 0);
            break;
        }
        assert!(std::time::Instant::now() < deadline, "cmd did not complete: {view}");
        std::thread::sleep(Duration::from_millis(150));
    }
    let core = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let doc: Value = serde_json::from_slice(&std::fs::read(core).expect("core-state")).expect("core json");
    assert_eq!(doc["format_version"], 6);
    assert!(
        doc["runs"].as_object().is_none_or(|runs| runs.is_empty()),
        "cmd creates no Run: {doc}"
    );
    assert!(
        doc["agents"].as_object().is_none_or(|agents| agents.is_empty()),
        "cmd creates no Agent: {doc}"
    );
    assert!(doc.get("executions").is_none(), "executions mirror is gone: {doc}");
    assert_eq!(doc["nodes"][&node_uuid]["state"], "completed", "{doc}");
    assert!(
        doc["nodes"][&node_uuid]["deterministic_receipt"]
            .as_str()
            .is_some_and(|receipt| receipt.starts_with("exit_code=0 duration_ms=")),
        "{doc}"
    );
    assert_eq!(doc["deterministic_results"][&node_uuid]["outcome"], "succeeded", "{doc}");
    assert!(
        doc["nodes"][&node_uuid].get("acceptance_gate").is_none(),
        "acceptance stays on the batch item"
    );
}

#[test]
fn get_and_wait_project_pending_decisions_and_reject_identity_aliases() {
    let s = session_stopped();
    start(&s);
    let workspace_id = scratch_workspace(&s);
    let items = json!([{
        "task": {"source": "direct", "task_key": "decide"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"worktree_uuid": workspace_id, "program": "sh -c 'sleep 60'"}
    }]);
    let dispatched = torcho_json(
        &s,
        &[
            "--json",
            "dispatch",
            &s.root.join("repo").display().to_string(),
            "req-decide",
            "--input",
            &items.to_string(),
        ],
    );
    let item = &dispatched["items"][0];
    let run_id = item["run_uuid"].as_str().expect("run_uuid").to_string();
    let node_uuid = item["node_uuid"].as_str().expect("node_uuid").to_string();
    let agent_uuid = item["agent_uuid"].as_str().expect("agent_uuid").to_string();
    let terminal = item["terminal"].as_str().expect("terminal").to_string();
    let tree = json!({
        "tree_id": "triage",
        "root_id": "q1",
        "max_depth": 2,
        "timeout_action": "escalate",
        "questions": {
            "q1": {
                "id": "q1",
                "prompt": "Proceed?",
                "options": {
                    "go-on": {"kind": "leaf", "action": "continue"},
                    "stop-now": {"kind": "leaf", "action": "escalate"}
                }
            }
        }
    });
    let mut conn = s.connect();
    conn.call(1, "decision.tree_put", json!({"tree": tree, "coordinator_token": COORDINATOR}));
    let started = conn.call(
        2,
        "decision.start",
        json!({"node_uuid": &node_uuid, "tree_id": "triage", "wait_owner": "human:owner", "coordinator_token": COORDINATOR}),
    );
    assert!(started.get("result").is_some(), "{started}");
    let got = conn.call(3, "run.get", json!({"run_id": &run_id, "attempt": 1}));
    let result = got.get("result").unwrap_or_else(|| panic!("run.get failed: {got}"));
    assert_eq!(result["state"], "waiting", "{result}");
    assert_eq!(result["node_uuid"], node_uuid);
    assert_eq!(result["decision_pending"]["node_uuid"], node_uuid);
    assert_eq!(result["decision_pending"]["tree_id"], "triage");
    assert_eq!(result["decision_pending"]["question_id"], "q1");
    assert_eq!(result["decision_pending"]["needs_you_id"], "needs-you-1", "{result}");
    assert_eq!(result["park_reason"]["needs_you_id"], "needs-you-1", "{result}");
    assert!(result["decision_pending"]["pending_hint"].as_str().unwrap().contains("decision pending: triage/q1"));
    let waited = conn.call(4, "run.wait", json!({"run_id": &run_id, "attempt": 1, "timeout": 0.2}));
    let wait = waited.get("result").unwrap_or_else(|| panic!("run.wait failed: {waited}"));
    assert_eq!(wait["ended"], true, "{wait}");
    assert_eq!(wait["run"]["park_reason"]["wait_cause"], "decision_pending", "{wait}");
    assert!(wait["wait_reason"].as_str().unwrap().contains("decision_pending"), "{wait}");
    assert_eq!(wait["decision_pending"]["question_id"], "q1", "{wait}");
    assert_eq!(wait["decision_pending"]["needs_you_id"], "needs-you-1", "{wait}");
    let alias_node = conn.call(5, "run.get", json!({"run_id": &node_uuid, "attempt": 1}));
    assert_eq!(alias_node["error"]["data"]["kind"], "not_found", "{alias_node}");
    let alias_agent =
        conn.call(6, "run.kill", json!({"run_id": &agent_uuid, "attempt": 1, "coordinator_token": COORDINATOR}));
    assert_eq!(alias_agent["error"]["data"]["kind"], "not_found", "{alias_agent}");
    let _ = conn.call(7, "terminal.kill", json!({"terminal": &terminal, "force": true}));
}

#[test]
fn cmd_dispatch_failed_acceptance_marks_deterministic_result_failed() {
    let s = session_stopped();
    start(&s);
    let workspace_id = scratch_workspace(&s);
    let items = json!([{
        "cmd": "true",
        "overrides": {"worktree_uuid": workspace_id, "accept": "false", "title": "Failing accept cmd"}
    }]);
    let dispatched = torcho_json(
        &s,
        &[
            "--json",
            "dispatch",
            &s.root.join("repo").display().to_string(),
            "req-unified-fail",
            "--input",
            &items.to_string(),
        ],
    );
    let item = &dispatched["items"][0];
    let node_uuid = item["node_uuid"].as_str().expect("node_uuid").to_string();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let view = torcho_json(&s, &["--json", "get", &node_uuid]);
        if view["state"] == "failed" {
            assert_eq!(view["failure_reason"], "acceptance_failed", "{view}");
            break;
        }
        assert!(std::time::Instant::now() < deadline, "cmd did not fail acceptance: {view}");
        std::thread::sleep(Duration::from_millis(150));
    }
    let core = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let doc: Value = serde_json::from_slice(&std::fs::read(core).expect("core-state")).expect("core json");
    assert_eq!(doc["nodes"][&node_uuid]["state"], "failed", "{doc}");
    assert!(
        doc["runs"].as_object().is_none_or(|runs| runs.is_empty()),
        "cmd creates no Run: {doc}"
    );
    let result = &doc["deterministic_results"][&node_uuid];
    assert_eq!(result["outcome"], "failed", "{result}");
    assert_eq!(result["failure_reason"], "acceptance_failed", "{result}");
}

#[test]
fn removed_group_wake_rpc_and_cli_are_rejected() {
    let s = session_stopped();
    start(&s);
    let mut conn = s.connect();
    let reply = conn.call(
        1,
        "group.wake",
        json!({"group_id": "g1", "coordinator_token": COORDINATOR}),
    );
    assert_eq!(reply["error"]["code"], -32601, "removed group.wake RPC must be unknown method: {reply}");
    assert!(
        reply["error"]["message"].as_str().is_some_and(|m| m.contains("group.wake") || m.to_lowercase().contains("unknown")),
        "{reply}"
    );

    let out = torcho(&s, &["--json", "group", "wake", "g1"]);
    assert!(!out.status.success(), "removed group wake CLI must fail: {:?}", out.status);
    assert!(out.stdout.is_empty(), "CLI error stdout must be empty: {}", String::from_utf8_lossy(&out.stdout));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!stderr.trim().is_empty(), "CLI error stderr must report refusal");
}
