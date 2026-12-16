#![cfg(unix)]
//! Ordered direct-task chains over a real core, PTY, and Git worktree:
//! per-step acceptance and evidence, failure parking with current-step retry,
//! explicit kill before verification, completion progress, and incomplete
//! workspace takeover refusal.

mod common;

use common::orchestration::{COORDINATOR, session_stopped, start};
use common::{Conn, Session, wait_until_for};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static RPC_ID: AtomicU64 = AtomicU64::new(1);

fn rpc(conn: &mut Conn, method: &str, params: Value) -> Value {
    conn.call(RPC_ID.fetch_add(1, Ordering::Relaxed), method, params)
}

fn long_conn(s: &Session) -> Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(Duration::from_secs(90))).expect("read timeout");
    Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git").args(args).current_dir(dir).status().expect("git runs");
    assert!(status.success(), "git {args:?}");
}

fn repo(s: &Session) -> PathBuf {
    let repo = s.root.join("repo");
    std::fs::create_dir_all(&repo).expect("repo");
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["config", "user.email", "t@t.t"]);
    git(&repo, &["config", "user.name", "t"]);
    std::fs::write(repo.join("README.md"), "readme\n").expect("readme");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "init"]);
    let mut conn = s.connect();
    let reply = rpc(
        &mut conn,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "seed",
            "branch": "seed/register",
            "base": "HEAD",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(reply.get("result").is_some(), "workspace.create failed: {reply}");
    repo
}

const CHILD: &str = r#"r() { printf '\033]7501;%s\033\\' "$1"; }; stty -echo; r state=idle; n=0; while read -r line; do n=$((n+1)); r state=working; printf 'step%s\n' "$n" > "step$n.txt"; git add "step$n.txt"; git -c user.name=test -c user.email=test@test commit -qm "step $n"; echo "FINAL-$n"; r state=done; r state=idle; done"#;

fn delegate_ok(s: &Session, params: Value) -> Value {
    let deadline = Instant::now() + Duration::from_secs(180);
    loop {
        let mut conn = long_conn(s);
        let reply = rpc(&mut conn, "run.delegate", params.clone());
        if let Some(result) = reply.get("result").cloned() {
            return result;
        }
        let message = reply["error"]["message"].as_str().unwrap_or_default();
        let pressure = reply["error"]["data"]["kind"] == "leaf_held"
            && (message.contains("resource_pressure") || message.contains("window") || message.contains("floor"));
        if !pressure || Instant::now() >= deadline {
            panic!("chain delegate failed: {reply}");
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

fn run_view(s: &Session, run_id: &str) -> Value {
    let mut conn = s.connect();
    let reply = rpc(&mut conn, "run.get", json!({"run_id": run_id}));
    reply.get("result").cloned().unwrap_or_else(|| panic!("run.get failed: {reply}"))
}

fn wait_complete(s: &Session, run_id: &str) -> Value {
    let mut conn = long_conn(s);
    let reply = rpc(&mut conn, "run.wait", json!({"run_id": run_id, "timeout": 45.0}));
    let result = reply.get("result").cloned().unwrap_or_else(|| panic!("run.wait failed: {reply}"));
    assert_eq!(result["ended"], true, "chain completion ends the wait: {result}");
    assert_eq!(result["chain_progress"]["complete"], true, "{result}");
    result
}

fn wait_state(s: &Session, run_id: &str, want: &str) -> Value {
    let mut last = Value::Null;
    wait_until_for(&format!("run {run_id} reaches {want}"), Duration::from_secs(45), || {
        last = run_view(s, run_id);
        last["state"] == want
    });
    last
}

fn chain_params(repo: &Path, accept: Vec<String>) -> Value {
    json!({
        "checkout": repo.display().to_string(),
        "direct": true,
        "coordinator_token": COORDINATOR,
        "steps": [
            {
                "task_id": "step-one",
                "title": "Step One",
                "files": ["step1.txt"],
                "accept": [accept[0]],
                "prompt": "first step",
            },
            {
                "task_id": "step-two",
                "title": "Step Two",
                "files": ["step2.txt"],
                "accept": [accept[1]],
                "prompt": "second step",
            },
        ],
        "program": ["sh", "-c", CHILD],
    })
}

#[test]
fn complete_chain_keeps_terminal_until_kill_then_verifies_reaps_and_closes() {
    let s = session_stopped();
    start(&s);
    let repo = repo(&s);
    let delegated = delegate_ok(
        &s,
        chain_params(&repo, vec!["test -f step1.txt".into(), "test -f step2.txt".into()]),
    );
    let run_id = delegated["run"]["run_id"].as_str().expect("run id").to_string();
    let terminal = delegated["terminal"].as_str().expect("terminal").to_string();
    assert_eq!(delegated["run"]["chain"]["step_count"], 2, "{delegated}");

    let waited = wait_complete(&s, &run_id);
    let view = &waited["run"];
    assert_eq!(view["state"], "executing", "the completed chain is not verified before exit: {view}");
    assert_eq!(view["chain"]["complete"], true, "{view}");
    assert_eq!(view["chain"]["verified_count"], 2, "{view}");
    assert!(view["chain"].get("current").is_none(), "completed chain has no current step: {view}");
    let steps = view["chain"]["steps"].as_array().expect("steps");
    assert_eq!(steps[0]["state"], "verified", "{steps:?}");
    assert_eq!(steps[1]["state"], "verified", "{steps:?}");
    let first_commit = steps[0]["evidence"]["commit"].as_str().expect("step one commit").to_string();
    let second_commit = steps[1]["evidence"]["commit"].as_str().expect("step two commit").to_string();
    assert_ne!(first_commit, second_commit, "each verified step keeps its own commit");
    assert!(steps[0]["final_text"].as_str().unwrap_or_default().contains("FINAL-1"), "{steps:?}");
    assert!(steps[1]["final_text"].as_str().unwrap_or_default().contains("FINAL-2"), "{steps:?}");
    assert_eq!(steps[0]["outcomes"][0]["exit_code"], 0, "{steps:?}");
    assert_eq!(steps[1]["outcomes"][0]["exit_code"], 0, "{steps:?}");
    let mut conn = s.connect();
    assert_eq!(rpc(&mut conn, "run.get", json!({"run_id": run_id})).is_null(), false);
    let term = rpc(&mut conn, "terminal.get", json!({"terminal": terminal}));
    assert!(term["result"]["state"].is_string(), "completed chain terminal remains live: {term}");

    let mut conn = long_conn(&s);
    let reap = rpc(
        &mut conn,
        "run.reap",
        json!({"run_id": run_id, "coordinator_token": COORDINATOR}),
    );
    assert_eq!(reap["error"]["data"]["kind"], "precondition_unmet", "{reap}");
    let close = rpc(
        &mut conn,
        "run.close",
        json!({"run_id": run_id, "coordinator_token": COORDINATOR}),
    );
    assert_eq!(close["error"]["data"]["kind"], "precondition_unmet", "{close}");

    let kill = rpc(
        &mut conn,
        "run.kill",
        json!({"run_id": run_id, "coordinator_token": COORDINATOR}),
    );
    assert!(kill.get("result").is_some(), "{kill}");
    let verified = wait_state(&s, &run_id, "verified");
    assert_eq!(verified["chain"]["verified_count"], 2, "{verified}");
    let reaped = rpc(
        &mut conn,
        "run.reap",
        json!({"run_id": run_id, "coordinator_token": COORDINATOR}),
    );
    assert_eq!(reaped["result"]["state"], "reaped", "{reaped}");
    let closed = rpc(
        &mut conn,
        "run.close",
        json!({"run_id": run_id, "coordinator_token": COORDINATOR}),
    );
    assert_eq!(closed["result"]["state"], "terminated", "{closed}");
}

#[test]
fn failed_step_parks_retries_only_current_step_and_refuses_incomplete_takeover() {
    let s = session_stopped();
    start(&s);
    let repo = repo(&s);
    let count_one = s.root.join("step1-count");
    let count_two = s.root.join("step2-count");
    let allow_two = s.root.join("allow-step2");
    let accept_one = format!("test -f step1.txt && printf x >> '{}'", count_one.display());
    let accept_two = format!(
        "test -f step2.txt && test -f '{}' && printf x >> '{}'",
        allow_two.display(),
        count_two.display()
    );
    let delegated = delegate_ok(&s, chain_params(&repo, vec![accept_one, accept_two]));
    let run_id = delegated["run"]["run_id"].as_str().expect("run id").to_string();
    let workspace_id = delegated["workspace_id"].as_str().expect("workspace id").to_string();

    let parked = wait_state(&s, &run_id, "needs_human");
    assert_eq!(parked["chain"]["verified_count"], 1, "{parked}");
    assert_eq!(parked["chain"]["current"], 1, "{parked}");
    assert_eq!(parked["chain"]["complete"], false, "{parked}");
    let steps = parked["chain"]["steps"].as_array().expect("steps");
    assert_eq!(steps[0]["state"], "verified", "{steps:?}");
    assert_eq!(steps[1]["state"], "failed", "{steps:?}");
    assert_eq!(steps[1]["evidence"]["recorded"], false, "{steps:?}");
    assert_ne!(steps[1]["outcomes"][0]["exit_code"], 0, "{steps:?}");
    assert_eq!(std::fs::read_to_string(&count_one).expect("step one ran once"), "x");
    assert_eq!(std::fs::read_to_string(&count_two).expect("step two ran once"), "x");
    let step_one_commit = steps[0]["evidence"]["commit"].clone();

    let mut conn = long_conn(&s);
    let accept = rpc(
        &mut conn,
        "run.decide",
        json!({"run_id": run_id, "decision": "accept", "reason": "looks done", "coordinator_token": COORDINATOR}),
    );
    assert!(accept["error"].is_object(), "a failed chain step refuses accept: {accept}");
    let takeover_deadline = Instant::now() + Duration::from_secs(180);
    let takeover = loop {
        let reply = rpc(
            &mut conn,
            "run.delegate",
            json!({
                "checkout": repo.display().to_string(),
                "direct": true,
                "task_id": "takeover",
                "files": ["README.md"],
                "accept": ["true"],
                "workspace_id": workspace_id,
                "coordinator_token": COORDINATOR,
                "program": ["sh", "-c", "true"],
            }),
        );
        if reply["error"]["data"]["kind"] == "workspace_busy" {
            break reply;
        }
        let message = reply["error"]["message"].as_str().unwrap_or_default();
        let pressure = reply["error"]["data"]["kind"] == "leaf_held"
            && (message.contains("resource_pressure") || message.contains("window") || message.contains("floor"));
        assert!(pressure && Instant::now() < takeover_deadline, "{reply}");
        std::thread::sleep(Duration::from_secs(2));
    };
    assert!(
        takeover["error"]["message"].as_str().unwrap_or_default().contains("incomplete chain"),
        "{takeover}"
    );

    std::fs::write(&allow_two, "ok\n").expect("fix precondition");
    let retry = rpc(
        &mut conn,
        "run.decide",
        json!({"run_id": run_id, "decision": "retry", "reason": "condition fixed", "coordinator_token": COORDINATOR}),
    );
    assert_eq!(retry["result"]["state"], "executing", "{retry}");
    wait_complete(&s, &run_id);
    let view = run_view(&s, &run_id);
    let steps = view["chain"]["steps"].as_array().expect("steps");
    assert_eq!(steps[0]["state"], "verified", "{steps:?}");
    assert_eq!(steps[1]["state"], "verified", "{steps:?}");
    assert_eq!(steps[0]["evidence"]["commit"], step_one_commit, "step one evidence is unchanged");
    assert_eq!(std::fs::read_to_string(&count_one).expect("step one not re-run"), "x");
    assert_eq!(std::fs::read_to_string(&count_two).expect("step two re-ran"), "xx");

    let kill = rpc(&mut conn, "run.kill", json!({"run_id": run_id, "coordinator_token": COORDINATOR}));
    assert!(kill.get("result").is_some(), "{kill}");
    wait_state(&s, &run_id, "verified");
    let reap = rpc(&mut conn, "run.reap", json!({"run_id": run_id, "coordinator_token": COORDINATOR}));
    assert_eq!(reap["result"]["state"], "reaped", "{reap}");
    let close = rpc(&mut conn, "run.close", json!({"run_id": run_id, "coordinator_token": COORDINATOR}));
    assert_eq!(close["result"]["state"], "terminated", "{close}");
}

#[test]
fn invalid_chain_steps_are_refused_before_records_are_written() {
    let s = session_stopped();
    start(&s);
    let repo = repo(&s);
    let before = {
        let mut conn = s.connect();
        rpc(&mut conn, "run.list", json!({}))["result"]["runs"].as_array().map(Vec::len).unwrap_or(0)
    };
    let mut params = chain_params(&repo, vec!["true".into(), "true".into()]);
    params["steps"][0]["accept"] = json!([]);
    let mut conn = long_conn(&s);
    let reply = rpc(&mut conn, "run.delegate", params);
    assert_eq!(reply["error"]["data"]["kind"], "invalid_params", "{reply}");
    let mut duplicate = chain_params(&repo, vec!["true".into(), "true".into()]);
    duplicate["steps"][1]["task_id"] = json!("step-one");
    let reply = rpc(&mut conn, "run.delegate", duplicate);
    assert_eq!(reply["error"]["data"]["kind"], "invalid_params", "{reply}");
    let after = rpc(&mut conn, "run.list", json!({}))["result"]["runs"].as_array().map(Vec::len).unwrap_or(0);
    assert_eq!(before, after, "refused chains write no run record");
}
