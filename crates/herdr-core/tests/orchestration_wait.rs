#![cfg(unix)]

mod common;

use common::orchestration::{
    COORDINATOR, LEAF_ID, attach_openspec_bin, delegate_call, scratch_repo_with_openspec, session_stopped, start,
};
use common::{Conn, Session};
use serde_json::{Value, json};
use std::io::{BufRead, ErrorKind, Write};
use std::time::{Duration, Instant};

fn delegate(s: &Session, acceptance: &str) -> Value {
    let repo = scratch_repo_with_openspec(&s.root);
    let mut conn = s.connect();
    conn.writer.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
    let reply = delegate_call(
        &mut conn,
        1,
        json!({
            "checkout": repo,
            "change": "demo",
            "leaf_id": LEAF_ID,
            "coordinator_token": COORDINATOR,
            "accept": [acceptance],
            "program": ["sh", "-c", "read -r line; echo worker-report"],
        }),
    );
    assert_eq!(reply["result"]["run"]["state"], "executing", "{reply}");
    reply["result"].clone()
}

fn session() -> Session {
    let mut s = session_stopped();
    assert!(attach_openspec_bin(&mut s).is_some(), "openspec and working node must be available on PATH");
    start(&s);
    s
}

fn start_wait(s: &Session, run_id: &str) -> Conn {
    let mut conn = s.connect();
    let req = json!({"jsonrpc": "2.0", "id": 1, "method": "run.wait", "params": {"run_id": run_id, "timeout": 30}});
    writeln!(conn.writer, "{req}").unwrap();
    conn
}

fn assert_pending(conn: &mut Conn) {
    conn.writer.set_read_timeout(Some(Duration::from_millis(100))).unwrap();
    let mut reply = String::new();
    let err = conn.reader.read_line(&mut reply).expect_err("wait returned before acceptance completed");
    assert!(matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut), "{err}");
    assert!(reply.is_empty(), "{reply}");
    conn.writer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
}

#[test]
fn wait_returns_after_verification_and_on_already_completed_states() {
    let s = session();
    let proceed = s.root.join("finish-acceptance");
    let delegated = delegate(&s, &format!("while [ ! -f '{}' ]; do sleep 0.1; done; test -f f.txt", proceed.display()));
    let run_id = delegated["run"]["run_id"].as_str().unwrap();
    let mut waiting = start_wait(&s, run_id);
    s.json(&["keys", delegated["terminal"].as_str().unwrap(), "enter"]);
    common::wait_until("settled run with a preserved report", || {
        let reply = s.connect().call(1, "run.get", json!({"run_id": run_id}));
        reply["result"]["state"] == "settled" && reply["result"]["report_status"] == "preserved"
    });
    assert_pending(&mut waiting);
    std::fs::write(proceed, "").unwrap();
    let reply = common::next_event(&mut waiting, |msg| msg["id"] == 1);
    assert_eq!(reply["result"]["run"]["state"], "verified", "{reply}");
    assert_eq!(reply["result"]["ended"], true, "{reply}");

    let mut conn = s.connect();
    conn.writer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let params = json!({"run_id": run_id, "coordinator_token": COORDINATOR});
    for (transition, state) in [("run.get", "verified"), ("run.reap", "reaped"), ("run.close", "terminated")] {
        let observed = conn.call(2, transition, params.clone());
        assert_eq!(observed["result"]["state"], state, "{observed}");
        let reply = conn.call(3, "run.wait", json!({"run_id": run_id, "timeout": 30}));
        assert_eq!(reply["result"]["run"]["state"], state, "{reply}");
        assert_eq!(reply["result"]["ended"], true, "{reply}");
    }
}

#[test]
fn wait_returns_when_acceptance_failure_parks_the_run() {
    let s = session();
    let delegated = delegate(&s, "exit 7");
    let run_id = delegated["run"]["run_id"].as_str().unwrap();
    let mut waiting = start_wait(&s, run_id);
    assert_pending(&mut waiting);
    s.json(&["keys", delegated["terminal"].as_str().unwrap(), "enter"]);
    let reply = common::next_event(&mut waiting, |msg| msg["id"] == 1);
    let run = &reply["result"]["run"];
    assert_eq!(run["state"], "needs_authority", "{reply}");
    assert_eq!(reply["result"]["ended"], true, "{reply}");
    assert!(run["park_reason"]["detail"].as_str().is_some_and(|detail| detail.contains("exit code 7")), "{reply}");
}

#[test]
fn wait_times_out_while_the_run_is_executing() {
    let s = session();
    let delegated = delegate(&s, "true");
    let mut conn = s.connect();
    let started = Instant::now();
    let reply = conn.call(1, "run.wait", json!({"run_id": delegated["run"]["run_id"], "timeout": 0.5}));
    assert!(started.elapsed() >= Duration::from_millis(500), "{reply}");
    assert_eq!(reply["result"]["run"]["state"], "executing", "{reply}");
    assert_eq!(reply["result"]["ended"], false, "{reply}");
    s.json(&["keys", delegated["terminal"].as_str().unwrap(), "enter"]);
    let finished = conn.call(2, "run.wait", json!({"run_id": delegated["run"]["run_id"], "timeout": 5}));
    assert_eq!(finished["result"]["run"]["state"], "verified", "{finished}");
}

#[test]
fn wait_on_a_missing_run_returns_not_found() {
    let s = session_stopped();
    start(&s);
    let reply = s.connect().call(1, "run.wait", json!({"run_id": "missing-run", "timeout": 5}));
    assert_eq!(reply["error"]["data"]["kind"], "not_found", "{reply}");
}
