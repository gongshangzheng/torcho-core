#![cfg(unix)]

mod common;

use common::orchestration::{
    COORDINATOR, LEAF_ID, attach_openspec_bin, delegate_call, scratch_repo_with_openspec, session_stopped, start,
};
use common::{Conn, Session};
use serde_json::{Value, json};
use std::time::Duration;

fn window_session() -> Session {
    let mut s = session_stopped();
    assert!(attach_openspec_bin(&mut s).is_some(), "openspec and working node must be available on PATH");
    start(&s);
    s
}

fn long_conn(s: &Session) -> Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(Duration::from_secs(60))).expect("read timeout");
    Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

fn start_caller(conn: &mut Conn, labels: Value) -> String {
    let reply = conn.call(
        1,
        "terminal.run",
        json!({
            "argv": ["sleep", "60"],
            "name": "caller-window",
            "labels": labels,
        }),
    );
    assert!(reply.get("result").is_some(), "caller terminal starts: {reply}");
    let address = reply["result"]["address"].as_str().expect("caller address").to_string();
    let got = conn.call(2, "terminal.get", json!({"terminal": address}));
    for (key, value) in labels.as_object().expect("labels object") {
        assert_eq!(got["result"]["labels"][key.as_str()].as_str(), value.as_str(), "caller label {key}: {got}");
    }
    address
}

fn delegate_params(repo: &std::path::Path, role: &str, caller: Option<&str>, program: Value) -> Value {
    let mut params = json!({
        "checkout": repo.display().to_string(),
        "change": "demo",
        "leaf_id": LEAF_ID,
        "role": role,
        "coordinator_token": COORDINATOR,
        "program": program,
    });
    if let Some(caller) = caller {
        params["caller"] = json!(caller);
    }
    params
}

fn kill_terminal(conn: &mut Conn, terminal: &Value) {
    let _ = conn.call(900, "terminal.kill", json!({"terminal": terminal, "force": true}));
}

#[test]
fn role_defaults_and_window_overrides_control_the_desktop_space_label() {
    struct Case {
        role: &'static str,
        window: Option<&'static str>,
        parent_space: Option<&'static str>,
        expected: Option<&'static str>,
    }
    let cases = [
        Case { role: "planner", window: None, parent_space: Some("sp-parent"), expected: Some("sp-parent") },
        Case { role: "worker", window: None, parent_space: Some("sp-parent"), expected: Some("sp-parent") },
        Case { role: "worker", window: Some("tab"), parent_space: Some("sp-parent"), expected: Some("sp-parent") },
        Case { role: "planner", window: Some("none"), parent_space: Some("sp-parent"), expected: None },
        Case { role: "planner", window: None, parent_space: None, expected: None },
    ];
    for Case { role, window, parent_space, expected } in cases {
        let s = window_session();
        let mut conn = long_conn(&s);
        let mut caller_labels = json!({"herdr.tab": "tab-parent", "team": "red"});
        if let Some(space) = parent_space {
            caller_labels["herdr.space"] = json!(space);
        }
        let parent = start_caller(&mut conn, caller_labels);
        let repo = scratch_repo_with_openspec(&s.root);
        let mut params = delegate_params(&repo, role, Some(&parent), json!(["sleep", "30"]));
        if let Some(window) = window {
            params["window"] = json!(window);
        }
        let reply = delegate_call(&mut conn, 10, params);
        let result = reply
            .get("result")
            .unwrap_or_else(|| panic!("{role} window={window:?} parent_space={parent_space:?} failed: {reply}"));
        assert!(result["run"].get("panel").is_none(), "legacy panel field leaked: {result}");
        let terminal = conn.call(20, "terminal.get", json!({"terminal": result["terminal"]}));
        let labels = terminal["result"]["labels"].as_object().expect("run terminal labels");
        assert_eq!(labels.get("torcho.role").and_then(Value::as_str), Some(role), "{terminal}");
        match expected {
            Some(space) => assert_eq!(
                labels.get("herdr.space").and_then(Value::as_str),
                Some(space),
                "{role} window={window:?}: {terminal}"
            ),
            None => {
                assert!(!labels.contains_key("herdr.space"), "{role} window={window:?} has no Desktop pane: {terminal}")
            }
        }
        assert!(!labels.contains_key("herdr.tab"), "caller tab must never be copied: {terminal}");
        assert!(!labels.contains_key("team"), "unrelated caller labels must not be copied: {terminal}");
        let run_id = result["run"]["run_id"].as_str().expect("run id");
        let got = conn.call(30, "run.get", json!({"run_id": run_id, "attempt": 1}));
        assert!(got["result"].get("panel").is_none(), "run.get exposes no panel: {got}");
        kill_terminal(&mut conn, &result["terminal"]);
        kill_terminal(&mut conn, &json!(parent));
    }
}

#[test]
fn explicit_tab_without_calling_space_refuses_before_writes_and_auto_stays_headless() {
    let s = window_session();
    let mut conn = long_conn(&s);
    let parent = start_caller(&mut conn, json!({"herdr.tab": "tab-parent"}));
    let repo = scratch_repo_with_openspec(&s.root);
    let runs_before = conn.call(10, "run.list", json!({}))["result"].clone();
    let workspaces_before = conn.call(11, "workspace.list", json!({}))["result"].clone();
    let leases_before = conn.call(12, "lease.list", json!({}))["result"].clone();
    let terminals_before = conn.call(13, "terminal.list", json!({"all": true}))["result"]["terminals"]
        .as_array()
        .expect("terminals")
        .len();

    for (id, caller) in [(20_u64, Some(parent.as_str())), (30_u64, None)] {
        let mut params = delegate_params(&repo, "worker", caller, json!(["true"]));
        params["window"] = json!("tab");
        let reply = delegate_call(&mut conn, id, params);
        let err = reply.get("error").unwrap_or_else(|| panic!("caller={caller:?} must refuse: {reply}"));
        assert_eq!(err["data"]["kind"], "desktop_space_unavailable", "{reply}");
        let message = err["message"].as_str().unwrap_or_default();
        assert!(message.contains("herdr.space"), "refusal names the missing label: {reply}");
        assert!(message.contains("--window tab"), "refusal names the option: {reply}");
    }

    let runs_after = conn.call(40, "run.list", json!({}))["result"].clone();
    assert_eq!(runs_after, runs_before, "a refused tab writes no run record");
    let workspaces_after = conn.call(41, "workspace.list", json!({}))["result"].clone();
    assert_eq!(workspaces_after, workspaces_before, "a refused tab writes no workspace");
    let leases_after = conn.call(42, "lease.list", json!({}))["result"].clone();
    assert_eq!(leases_after, leases_before, "a refused tab writes no lease");
    let terminals_after = conn.call(43, "terminal.list", json!({"all": true}))["result"]["terminals"]
        .as_array()
        .expect("terminals")
        .len();
    assert_eq!(terminals_after, terminals_before, "a refused tab starts no terminal");
    assert!(
        std::fs::read_dir(s.root.join("worktrees")).expect("worktrees dir").next().is_none(),
        "a refused tab creates no worktree"
    );

    let reply = delegate_call(&mut conn, 50, delegate_params(&repo, "planner", Some(&parent), json!(["sleep", "30"])));
    let result = reply.get("result").unwrap_or_else(|| panic!("planner auto without a space starts headless: {reply}"));
    assert!(result["run"].get("panel").is_none(), "{result}");
    let terminal = conn.call(51, "terminal.get", json!({"terminal": result["terminal"]}));
    let labels = terminal["result"]["labels"].as_object().expect("labels");
    assert!(!labels.contains_key("herdr.space"), "auto without caller space starts headless: {terminal}");
    assert!(!labels.contains_key("herdr.tab"), "auto never copies the caller tab: {terminal}");
    kill_terminal(&mut conn, &result["terminal"]);
    kill_terminal(&mut conn, &json!(parent));
}
