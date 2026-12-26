#![cfg(unix)]
//! Long-lived (planner) versus one-shot delegated runs over a real core:
//! a never-reclaim run keeps its terminal and workspace across turns, each
//! turn end is captured on the record and typed into the parent terminal,
//! and kill is the exit path. One-shot roles and an explicit
//! ephemeral override keep the completed chain.

mod common;

use common::orchestration::{COORDINATOR, session_stopped, start, torcho_bin};
use common::{Conn, Session, get, text, wait_until, wait_until_for};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

fn rpc(conn: &mut Conn, id: u64, method: &str, params: Value) -> Value {
    conn.call(id, method, params)
}

fn long_conn(s: &Session) -> Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(Duration::from_secs(60))).expect("read timeout");
    Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

/// Delegate, retrying while admission reports resource pressure or a full
/// window (the host-resource holds this suite and direct-delegate wait out).
fn delegate_ok(s: &Session, params: Value) -> Value {
    let deadline = Instant::now() + Duration::from_secs(240);
    loop {
        let mut conn = long_conn(s);
        let reply = rpc(&mut conn, 1, "run.delegate", params.clone());
        if let Some(result) = reply.get("result").cloned() {
            return result;
        }
        let message = reply["error"]["message"].as_str().unwrap_or_default();
        let resource_held =
            message.contains("resource_pressure") || message.contains("window") || message.contains("floor");
        if !resource_held || Instant::now() >= deadline {
            panic!("delegate failed: {reply}");
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git").args(args).current_dir(dir).status().expect("git runs");
    assert!(status.success(), "git {args:?}");
}

fn init_repo(root: &Path) -> PathBuf {
    let repo = root.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["config", "user.email", "t@t.t"]);
    git(&repo, &["config", "user.name", "t"]);
    std::fs::write(repo.join("README.md"), "readme\n").expect("readme");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "init"]);
    repo
}

fn register_repo(s: &Session, repo: &Path) {
    let mut conn = s.connect();
    let reply = rpc(
        &mut conn,
        1,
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
}

fn workspace_id(s: &Session, name: &str) -> String {
    let mut conn = s.connect();
    let reply = rpc(&mut conn, 1, "workspace.list", json!({}));
    reply["result"]["workspaces"]
        .as_array()
        .expect("workspaces")
        .iter()
        .find(|workspace| workspace["name"] == name)
        .expect("registered workspace")["workspace_id"]
        .as_str()
        .expect("workspace id")
        .to_string()
}

fn batch_ok(s: &Session, params: Value) -> Value {
    let deadline = Instant::now() + Duration::from_secs(240);
    loop {
        let mut conn = long_conn(s);
        let reply = rpc(&mut conn, 1, "batch.dispatch", params.clone());
        if let Some(result) = reply.get("result").cloned() {
            return result;
        }
        let message = reply["error"]["message"].as_str().unwrap_or_default();
        let resource_held =
            message.contains("resource_pressure") || message.contains("window") || message.contains("floor");
        if !resource_held || Instant::now() >= deadline {
            panic!("batch dispatch failed: {reply}");
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

fn run_json(s: &Session, run_id: &str) -> Value {
    let mut conn = s.connect();
    let reply = rpc(&mut conn, 1, "run.get", json!({"run_id": run_id}));
    reply["result"].clone()
}

fn stored_row(s: &Session, run_id: &str) -> Value {
    let file = std::fs::read(s.root.join("state/herdr-core/test/orchestration/core-state.json")).expect("core-state");
    let doc = serde_json::from_slice::<Value>(&file).expect("core-state json");
    let mut row = doc["runs"]
        .as_object()
        .expect("runs")
        .values()
        .find(|row| row["run_uuid"] == run_id)
        .unwrap_or_else(|| panic!("no stored row for {run_id}"))
        .clone();
    if let Some(node_uuid) = row["node_uuid"].as_str() {
        row["state"] = doc["nodes"][node_uuid]["state"].clone();
    }
    row
}

const CHILD: &str = r#"r() { printf '\033]7501;%s\033\\' "$1"; }; stty -echo; r state=idle; while read -r line; do r state=working; echo "FINAL-$line"; r state=done; r state=idle; done"#;
const STATE_CHILD: &str = r#"r() { printf '\033]7501;%s\033\\' "$1"; }; stty -echo; r state=idle; while read -r line; do case "$line" in blocked) r state=working; echo WAITING; r state=blocked; r state=idle;; interrupted) r state=working; echo INTERRUPTED; r state=idle;; done) r state=working; echo FINAL-done; r state=done; r state=idle;; esac; done"#;

#[test]
fn planner_rounds_stay_live_backpropagate_and_exit_by_kill() {
    let mut s = session_stopped();
    s.env.push(("HC_QUIET_MS".into(), "300".into()));
    start(&s);
    let repo = init_repo(&s.root.join("repo"));
    register_repo(&s, &repo);
    // The planner's role file exists to delete at exit.
    std::fs::create_dir_all(repo.join(".torcho/roles")).unwrap();
    std::fs::write(repo.join(".torcho/roles/planner.md"), "---\n---\nPlan carefully.\n").unwrap();

    let parent = s.json(&[
        "run",
        "--bg",
        "sh",
        "-c",
        &common::script(&s, "stty -echo; r state=idle; while read -r l; do echo \"parent-got:$l\"; done"),
    ])["address"]
        .as_str()
        .unwrap()
        .to_string();
    wait_until("parent ready", || get(&s, &parent)["reported"] == true);

    let delegated = delegate_ok(
        &s,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "long-plan",
            "files": ["README.md"],
            "role": "planner",
            "caller": parent,
            "coordinator_token": COORDINATOR,
            "program": ["sh", "-c", CHILD],
        }),
    );
    let run_id = delegated["run"]["run_id"].as_str().unwrap().to_string();
    let child = delegated["terminal"].as_str().unwrap().to_string();
    let workspace_id = delegated["workspace_id"].as_str().unwrap().to_string();
    assert_eq!(delegated["run"]["work_role"], "planner", "{delegated}");
    assert_eq!(delegated["run"]["survival"], "independent", "{delegated}");
    assert_eq!(delegated["run"]["reclaim_policy"], "never", "{delegated}");
    assert_eq!(delegated["run"]["parent_terminal"], parent, "{delegated}");
    let role_file = s.root.join(format!("state/herdr-core/test/orchestration/roles/{run_id}.md"));
    assert!(role_file.exists(), "role file exists while the run lives");

    // Round one ends: record captured, parent typed, run still executing.
    s.json(&["send", &child, "one"]);
    common::wait_until_for("round one recorded", Duration::from_secs(30), || {
        let view = run_json(&s, &run_id);
        view["rounds"].as_array().is_some_and(|rs| {
            !rs.is_empty()
                && rs.last().is_some_and(|r| r["final_text"].as_str().is_some_and(|t| t.contains("FINAL-one")))
        })
    });
    let view = run_json(&s, &run_id);
    assert_eq!(view["state"], "active", "a round end is not a settle: {view}");
    assert_eq!(view["rounds"][0]["state"], "done", "{view}");
    assert!(view["rounds"][0]["final_text"].as_str().unwrap().contains("FINAL-one"), "{view}");
    assert_eq!(stored_row(&s, &run_id)["evidence"]["recorded"], false, "no acceptance ran, no green");
    assert_eq!(get(&s, &child)["state"], "live", "the terminal stays live after round one");
    common::wait_until_for("round one reaches the parent", Duration::from_secs(30), || {
        text(&s, &parent).contains("FINAL-one")
    });
    let parent_text = text(&s, &parent);
    assert!(parent_text.contains("<hc>"), "the backprop is a marked note: {parent_text}");
    assert!(parent_text.contains(&format!("{child} planner-")), "the note names the child: {parent_text}");
    let ws_path = {
        let mut conn = s.connect();
        let reply = rpc(&mut conn, 1, "workspace.list", json!({}));
        reply["result"]["workspaces"]
            .as_array()
            .unwrap()
            .iter()
            .find(|w| w["workspace_id"] == workspace_id)
            .expect("workspace")["path"]
            .as_str()
            .unwrap()
            .to_string()
    };
    assert!(Path::new(&ws_path).exists(), "the workspace is retained after round one");

    // `torcho wait` started before round two returns at the round end. The
    // waiter is a child process held running for two seconds before the
    // send, so its start-of-wait round count precedes round two even under
    // load; `--timeout 60` bounds the join if that race is ever lost.
    let mut waiter = Command::new(torcho_bin())
        .args(["wait", &run_id, "--timeout", "60"])
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", &s.root)
        .env("SHELL", "/bin/sh")
        .env("HC_SESSION", "test")
        .env("XDG_RUNTIME_DIR", s.root.join("run"))
        .env("XDG_STATE_HOME", s.root.join("state"))
        .env("XDG_CONFIG_HOME", s.root.join("config"))
        .env("TORCHO_COORDINATOR_TOKEN", COORDINATOR)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("torcho wait spawns");
    let wait_started = Instant::now();
    while wait_started.elapsed() < Duration::from_secs(2) {
        assert!(waiter.try_wait().expect("waiter status").is_none(), "torcho wait exited before round two");
        std::thread::sleep(Duration::from_millis(50));
    }
    s.json(&["send", &child, "two"]);
    let wait_out = waiter.wait_with_output().expect("torcho wait output");
    assert!(wait_out.status.success(), "wait failed: {}", String::from_utf8_lossy(&wait_out.stderr));
    let waited: Value = serde_json::from_slice(&wait_out.stdout).expect("wait json");
    assert_eq!(waited["ended"], true, "wait observed the round end: {waited}");
    assert_eq!(waited["run"]["rounds"].as_array().map(Vec::len), Some(2), "{waited}");
    common::wait_until_for("round two reaches the parent", Duration::from_secs(30), || {
        text(&s, &parent).contains("FINAL-two")
    });
    assert_eq!(get(&s, &child)["state"], "live", "the terminal stays live after round two");
    common::wait_until_for("both rounds marked delivered", Duration::from_secs(30), || {
        stored_row(&s, &run_id)["rounds"]
            .as_array()
            .is_some_and(|rs| rs.len() == 2 && rs.iter().all(|r| r["delivered_ms"].is_number()))
    });

    // Exit: kill the terminal; the run ends cancelled.
    let mut conn = s.connect();
    let killed = rpc(&mut conn, 1, "run.kill", json!({"run_id": run_id, "coordinator_token": COORDINATOR}));
    assert_eq!(killed["result"]["state"], "cancelled", "{killed}");
    common::wait_until_for("killed run cancelled", Duration::from_secs(30), || {
        run_json(&s, &run_id)["state"] == "cancelled"
    });
    assert_ne!(get(&s, &child)["state"], "live", "the terminal is dead after exit");
    assert!(role_file.is_file(), "the role file is retained for diagnosis");
    let stored = stored_row(&s, &run_id);
    assert_eq!(stored["state"], "cancelled", "{stored}");
    let rounds = stored["rounds"].as_array().expect("stored rounds");
    assert_eq!(rounds.len(), 2, "history keeps both rounds: {stored}");
    assert!(rounds[0]["final_text"].as_str().unwrap().contains("FINAL-one"), "{rounds:?}");
    assert!(rounds[1]["final_text"].as_str().unwrap().contains("FINAL-two"), "{rounds:?}");
    assert!(rounds.iter().all(|r| r["delivered_ms"].is_number()), "both rounds were delivered: {rounds:?}");
    assert!(Path::new(&ws_path).exists(), "never reclaim keeps the workspace");
}

#[test]
fn when_done_worker_round_end_backpropagates_final_text_to_parent() {
    let mut s = session_stopped();
    s.env.push(("HC_QUIET_MS".into(), "300".into()));
    start(&s);
    let repo = init_repo(&s.root.join("repo"));
    register_repo(&s, &repo);

    let parent = s.json(&[
        "run",
        "--bg",
        "sh",
        "-c",
        &common::script(&s, "stty -echo; r state=idle; while read -r l; do echo \"parent-got:$l\"; done"),
    ])["address"]
        .as_str()
        .unwrap()
        .to_string();
    wait_until("parent ready", || get(&s, &parent)["reported"] == true);

    let delegated = delegate_ok(
        &s,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "worker-round",
            "files": ["README.md"],
            "role": "executor",
            "caller": parent,
            "coordinator_token": COORDINATOR,
            "program": ["sh", "-c", CHILD],
        }),
    );
    let run_id = delegated["run"]["run_id"].as_str().unwrap().to_string();
    let child = delegated["terminal"].as_str().unwrap().to_string();
    assert_eq!(delegated["run"]["reclaim_policy"], "when_done", "{delegated}");
    assert_eq!(delegated["run"]["parent_terminal"], parent, "{delegated}");

    s.json(&["send", &child, "one"]);
    common::wait_until_for("when_done round recorded", Duration::from_secs(30), || {
        run_json(&s, &run_id)["rounds"].as_array().is_some_and(|rounds| {
            rounds
                .last()
                .is_some_and(|round| round["final_text"].as_str().is_some_and(|text| text.contains("FINAL-one")))
        })
    });
    let view = run_json(&s, &run_id);
    assert_eq!(view["rounds"][0]["state"], "done", "{view}");
    assert!(view["rounds"][0]["final_text"].as_str().unwrap().contains("FINAL-one"), "{view}");
    common::wait_until_for("when_done round reaches the parent", Duration::from_secs(30), || {
        text(&s, &parent).contains("FINAL-one")
    });
    let parent_text = text(&s, &parent);
    assert!(parent_text.contains("<hc>"), "the backprop is a marked note: {parent_text}");
    assert!(parent_text.contains("round 1 ended (done)"), "the note names the round: {parent_text}");
    common::wait_until_for("when_done round marked delivered", Duration::from_secs(30), || {
        stored_row(&s, &run_id)["rounds"][0]["delivered_ms"].is_number()
    });
}

#[test]
fn batch_dispatch_child_done_reaches_parent_and_untrusted_turns_do_not() {
    let mut s = session_stopped();
    s.env.push(("HC_QUIET_MS".into(), "300".into()));
    start(&s);
    let repo = init_repo(&s.root.join("repo"));
    register_repo(&s, &repo);
    let workspace = workspace_id(&s, "seed");

    let make_parent = || {
        s.json(&[
            "run",
            "--bg",
            "sh",
            "-c",
            &common::script(&s, "stty -echo; r state=idle; while read -r l; do echo \"parent-got:$l\"; done"),
        ])["address"]
            .as_str()
            .unwrap()
            .to_string()
    };
    let parent = make_parent();
    let unrelated = make_parent();
    wait_until("parent ready", || get(&s, &parent)["reported"] == true);
    wait_until("unrelated parent ready", || get(&s, &unrelated)["reported"] == true);

    let batch = batch_ok(
        &s,
        json!({
            "checkout": repo.display().to_string(),
            "request_id": "batch-child-result",
            "batch_id": "child-result-batch",
            "items": [{
                "prompt": "wait for the child round",
                "overrides": {
                    "program": format!("sh -c {}", shell_quote(&STATE_CHILD)),
                    "worktree_uuid": workspace,
                }
            }],
            "caller": parent,
            "coordinator_token": COORDINATOR,
        }),
    );
    let item = batch["items"][0].clone();
    let run_id = item["run_uuid"].as_str().expect("batch run id").to_string();
    let child = item["terminal"].as_str().expect("batch terminal").to_string();
    assert_eq!(item["state"], "started", "{item}");
    let view = run_json(&s, &run_id);
    assert_eq!(view["terminal"], child, "{view}");
    assert_eq!(view["parent_terminal"], parent, "{view}");

    s.json(&["send", &child, "blocked"]);
    wait_until_for("waiting turn is not recorded", Duration::from_secs(2), || {
        get(&s, &child)["status"]["state"] == "idle"
            && run_json(&s, &run_id)["rounds"].as_array().is_none_or(|rounds| rounds.is_empty())
    });
    s.json(&["send", &child, "interrupted"]);
    wait_until_for("interrupted turn is not recorded", Duration::from_secs(2), || {
        get(&s, &child)["status"]["state"] == "idle"
            && run_json(&s, &run_id)["rounds"].as_array().is_none_or(|rounds| rounds.is_empty())
    });

    s.json(&["send", &child, "done"]);
    wait_until_for("trusted batch round recorded", Duration::from_secs(30), || {
        run_json(&s, &run_id)["rounds"].as_array().is_some_and(|rounds| {
            rounds.len() == 1
                && rounds[0]["state"] == "done"
                && rounds[0]["final_text"].as_str().is_some_and(|value| value.contains("FINAL-done"))
        })
    });
    wait_until_for("trusted batch round reaches assigned parent", Duration::from_secs(30), || {
        text(&s, &parent).contains("FINAL-done")
    });
    wait_until_for("trusted batch round marked delivered", Duration::from_secs(30), || {
        stored_row(&s, &run_id)["rounds"][0]["delivered_ms"].is_number()
    });
    let parent_text = text(&s, &parent);
    assert_eq!(parent_text.matches("parent-got:FINAL-done").count(), 1, "{parent_text:?}");
    assert!(!text(&s, &unrelated).contains("FINAL-done"), "an unrelated parent received the child result");
}

fn shell_quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
}

#[test]
fn one_shot_roles_and_explicit_ephemeral_planner_settle_completed() {
    let s = session_stopped();
    start(&s);
    let repo = init_repo(&s.root.join("repo"));
    register_repo(&s, &repo);

    let cases = [("executor-default", json!({"role": "executor"})), ("reviewer-default", json!({"role": "reviewer"}))];
    for (task_id, extra) in cases {
        std::fs::create_dir_all(repo.join("src")).unwrap();
        std::fs::write(repo.join(format!("src/{task_id}.txt")), format!("{task_id}\n")).unwrap();
        let mut params = json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": task_id,
            "files": [format!("src/{task_id}.txt")],
            "accept": ["true"],
            "coordinator_token": COORDINATOR,
            "program": ["sh", "-c", "sleep 2"],
        });
        params.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
        let delegated = delegate_ok(&s, params);
        assert_eq!(delegated["run"]["survival"], "ephemeral_parent", "{task_id}: {delegated}");
        assert_eq!(delegated["run"]["reclaim_policy"], "when_done", "{task_id}: {delegated}");
        let run_id = delegated["run"]["run_id"].as_str().unwrap().to_string();
        let started = Instant::now();
        let view = loop {
            let view = run_json(&s, &run_id);
            if view["state"] == "completed" || started.elapsed() > Duration::from_secs(60) {
                break view;
            }
            std::thread::sleep(Duration::from_millis(200));
        };
        assert_eq!(view["state"], "completed", "{task_id} settles and verifies one-shot: {view}");
        assert_eq!(get(&s, delegated["terminal"].as_str().unwrap())["state"], "finished", "{task_id} terminal exits");
        assert!(view.get("rounds").is_none(), "{task_id} records no rounds: {view}");
    }
}
