use crate::common::Session;
use crate::common::orchestration::{start, torcho_bin};
use serde_json::{Value, json};
use std::process::Output;

pub fn torcho(s: &Session, args: &[&str]) -> Output {
    s.program(torcho_bin()).args(args).output().expect("torcho runs")
}

pub fn torcho_ok(s: &Session, args: &[&str]) -> Value {
    let out = torcho(s, args);
    assert!(
        out.status.success(),
        "torcho {args:?} failed ({:?}): stdout={} stderr={}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap_or_else(|error| {
        panic!(
            "torcho {args:?} bad JSON: {error}: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    })
}

pub fn core_state(s: &Session) -> Value {
    let path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    std::fs::read(path).ok().and_then(|bytes| serde_json::from_slice(&bytes).ok()).unwrap_or(Value::Null)
}

pub fn seed_fork_source(s: &Session, workspace_id: &str, agent: &str) {
    assert!(s.hc(&["server", "stop"]).status.success());
    let path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let mut doc: Value = std::fs::read(&path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or(json!({"format_version": 6, "edges": []}));
    doc["agents"]["source-agent-0000000000000000000"] = json!({
        "agent_uuid": "source-agent-0000000000000000000",
        "handle": "executor-source",
        "display_name": "executor (source)",
        "revision": 0,
        "state": "idle",
        "parent_agent_uuid": null,
        "worktree_uuid": workspace_id,
        "node_queue": [],
        "inbox": [],
        "revocation_epoch": 0,
        "sandbox_state": {"state": "disabled"},
        "window_mode": "visible",
        "terminal_address": null,
        "session": {
            "agent": agent,
            "native_session_id": "session-123",
            "provider": "anthropic",
            "model": "claude",
            "account_home": "/tmp"
        }
    });
    doc["worktree_bindings"][workspace_id] = json!("source-agent-0000000000000000000");
    std::fs::write(&path, serde_json::to_vec_pretty(&doc).expect("encode")).expect("write state");
    start(&s);
}
