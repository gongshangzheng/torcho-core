#![cfg(unix)]
//! A run whose terminal dies before the run leaves Admitted must still have a
//! legal termination path: decide abort ends it, releases its lease and role
//! file, keeps its history, and frees its task key for a new admission.

mod common;

use common::orchestration::{COORDINATOR, delegate_call, session_stopped, start};
use common::{Conn, Session, wait_until};
use serde_json::{Value, json};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static RPC_ID: AtomicU64 = AtomicU64::new(10);

fn rpc(conn: &mut Conn, method: &str, params: Value) -> Value {
    conn.call(RPC_ID.fetch_add(1, Ordering::Relaxed), method, params)
}

fn run_json(s: &Session, run_id: &str) -> Value {
    let mut conn = s.connect();
    let reply = rpc(&mut conn, "run.get", json!({"run_id": run_id}));
    reply.get("result").cloned().unwrap_or_else(|| panic!("run.get failed: {reply}"))
}

fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git").args(args).current_dir(dir).status().expect("git runs");
    assert!(status.success(), "git {args:?}");
}

fn stored_row(s: &Session, run_id: &str) -> Value {
    let path = s.root.join("state/herdr-core/test/orchestration/runs.json");
    let doc: Value = serde_json::from_slice(&std::fs::read(&path).expect("runs.json")).expect("runs json");
    doc["runs"]
        .as_array()
        .expect("runs")
        .iter()
        .find(|row| row["run_id"] == run_id)
        .unwrap_or_else(|| panic!("no stored row for {run_id}"))
        .clone()
}

#[test]
fn admitted_run_with_dead_terminal_aborts_and_frees_its_task_key() {
    stuck_terminal_aborts("admitted");
}

#[test]
fn blocked_run_with_dead_terminal_aborts_and_frees_its_task_key() {
    stuck_terminal_aborts("blocked");
}

fn stuck_terminal_aborts(shape: &str) {
    let mut s = session_stopped();
    s.env.push(("PATH".into(), "/usr/bin:/bin:/usr/sbin:/sbin".into()));
    let profile = s.root.join("config/torcho/roles/executor.md");
    std::fs::create_dir_all(profile.parent().expect("role dir")).expect("role dir");
    std::fs::write(&profile, "---\n---\nExecutor role body.\n").expect("role profile");

    let repo = s.root.join("repo");
    std::fs::create_dir_all(repo.join("src")).expect("repo dirs");
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["config", "user.email", "t@t.t"]);
    git(&repo, &["config", "user.name", "t"]);
    std::fs::write(repo.join("src/stuck.txt"), "stuck\n").expect("source file");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "init"]);

    start(&s);
    {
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
        assert!(reply.get("result").is_some(), "register repo failed: {reply}");
    }
    let admitted = {
        let mut conn = s.connect();
        let reply = delegate_call(
            &mut conn,
            1,
            json!({
                "checkout": repo.display().to_string(),
                "direct": true,
                "task_id": "stuck-smoke",
                "files": ["src/stuck.txt"],
                "role": "executor",
                "survival": "independent",
                "accept": ["true"],
                "coordinator_token": COORDINATOR,
                "program": ["sh", "-c", "sleep 60"],
            }),
        );
        reply.get("result").cloned().unwrap_or_else(|| panic!("delegate failed: {reply}"))
    };
    let run_id = admitted["run"]["run_id"].as_str().expect("run id").to_string();
    let terminal = admitted["terminal"].as_str().expect("terminal").to_string();
    let lease_id = admitted["lease_id"].as_str().expect("lease id").to_string();
    assert_eq!(run_json(&s, &run_id)["state"], "executing");
    let role_file = s.root.join("state/herdr-core/test/orchestration/roles").join(format!("{run_id}.md"));
    assert!(role_file.is_file(), "role file exists during the run");

    // The terminal dies while the run is still admitted: kill it, then put the
    // persisted record back at the admitted edge it never legally left (the
    // production shape: the program exited before provision completed).
    {
        let mut conn = s.connect();
        let killed = rpc(&mut conn, "run.kill", json!({"run_id": run_id, "coordinator_token": COORDINATOR}));
        assert!(killed.get("result").is_some(), "kill failed: {killed}");
    }
    wait_until("terminal finishes", || s.json(&["get", &terminal])["state"] == "finished");
    s.json(&["server", "stop"]);
    let runs_path = s.root.join("state/herdr-core/test/orchestration/runs.json");
    let mut doc: Value = serde_json::from_slice(&std::fs::read(&runs_path).expect("runs.json")).expect("runs json");
    for row in doc["runs"].as_array_mut().expect("runs") {
        if row["run_id"] == run_id {
            row["outcome"] = Value::Null;
            if shape == "blocked" {
                // The instant-exit shape: lease acquisition refused before any
                // lease existed, so the run parked Blocked from Admitted.
                row["state"] = json!("blocked");
                row["parked_from"] = json!("admitted");
                row["park_reason"] = json!({
                    "kind": "blocked",
                    "cause": "unspecified",
                    "detail": format!("lease acquisition: terminal {terminal} is not live with a pid"),
                    "release_condition": "lease acquisition succeeds",
                });
                row["lease_id"] = Value::Null;
            } else {
                row["state"] = json!("admitted");
                row["parked_from"] = Value::Null;
                row["park_reason"] = Value::Null;
            }
        }
    }
    let rows = doc["runs"].as_array().expect("runs");
    common::orchestration::write_runs(&runs_path, rows).expect("rewrite runs");
    if shape == "blocked" {
        let leases_path = s.root.join("state/herdr-core/test/orchestration/leases.json");
        let mut leases: Value =
            serde_json::from_slice(&std::fs::read(&leases_path).expect("leases.json")).expect("leases json");
        if let Some(map) = leases["leases"].as_object_mut() {
            map.remove(&lease_id);
        }
        std::fs::write(&leases_path, serde_json::to_vec(&leases).expect("leases serialize")).expect("rewrite leases");
    }
    start(&s);
    assert_eq!(run_json(&s, &run_id)["state"], shape, "the stuck run stays {shape} after restart");

    let before = stored_row(&s, &run_id);
    let history_before = before["history"].as_array().expect("history").len();
    assert!(history_before > 0, "the run carries its admission history: {before}");

    let aborted = {
        let mut conn = s.connect();
        rpc(
            &mut conn,
            "run.decide",
            json!({
                "run_id": run_id,
                "decision": "abort",
                "reason": "terminal died before the run executed",
                "basis": format!("terminal {terminal} is finished and no longer live"),
                "coordinator_token": COORDINATOR,
            }),
        )
    };
    assert_eq!(aborted["result"]["state"], "terminated", "decide abort from admitted: {aborted}");
    wait_until("termination persisted", || stored_row(&s, &run_id)["state"] == "terminated");
    let stored = stored_row(&s, &run_id);
    assert_eq!(stored["outcome"], "aborted", "{stored}");
    let history = stored["history"].as_array().expect("history");
    assert!(history.len() > history_before, "history retained and extended: {stored}");
    assert_eq!(history.last().expect("abort edge")["event"], "decide_abort", "{stored}");
    assert!(!role_file.exists(), "abort removes the role file");
    let leases: Value = serde_json::from_slice(
        &std::fs::read(s.root.join("state/herdr-core/test/orchestration/leases.json")).expect("leases.json"),
    )
    .expect("leases json");
    assert!(
        leases["leases"].as_object().is_some_and(|leases| !leases.contains_key(&lease_id)),
        "abort releases the write lease: {leases}"
    );
    assert_eq!(s.json(&["get", &terminal])["state"], "finished", "no live process remains bound");

    // The task key is free: the same direct task admits a fresh run.
    let re_admitted = {
        let mut conn = s.connect();
        let reply = delegate_call(
            &mut conn,
            1,
            json!({
                "checkout": repo.display().to_string(),
                "direct": true,
                "task_id": "stuck-smoke",
                "files": ["src/stuck.txt"],
                "role": "executor",
                "survival": "independent",
                "accept": ["true"],
                "coordinator_token": COORDINATOR,
                "program": ["sh", "-c", "sleep 60"],
            }),
        );
        reply.get("result").cloned().unwrap_or_else(|| panic!("re-delegate after abort failed: {reply}"))
    };
    let second_id = re_admitted["run"]["run_id"].as_str().expect("second run id").to_string();
    assert_ne!(second_id, run_id);
    common::wait_until_for("second run executes", Duration::from_secs(30), || {
        run_json(&s, &second_id)["state"] == "executing"
    });

    // Clean up the second run through the ordinary kill-and-abort path.
    {
        let mut conn = s.connect();
        let killed = rpc(&mut conn, "run.kill", json!({"run_id": second_id, "coordinator_token": COORDINATOR}));
        assert!(killed.get("result").is_some(), "kill second failed: {killed}");
    }
    common::wait_until_for("second run parks or ends", Duration::from_secs(30), || {
        matches!(run_json(&s, &second_id)["state"].as_str(), Some("needs_authority" | "terminated"))
    });
    if run_json(&s, &second_id)["state"] == "needs_authority" {
        let mut conn = s.connect();
        let done = rpc(
            &mut conn,
            "run.decide",
            json!({
                "run_id": second_id,
                "decision": "abort",
                "reason": "test cleanup",
                "basis": "the test is finished",
                "coordinator_token": COORDINATOR,
            }),
        );
        assert_eq!(done["result"]["state"], "terminated", "{done}");
    }
}
