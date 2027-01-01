#![cfg(unix)]
//! Delegate end to end over a real core and holder (child 5 leaf 2): the
//! handler's terminal start needs a real holder, which only the shipped
//! binary can spawn; lib tests run from the test binary. This file is the
//! one scope deviation leaf 2 reports: a new integration test file instead
//! of a lib test module, for exactly that reason.

mod common;

use common::Session;
use common::orchestration::{COORDINATOR, attach_tspec_bin, scratch_repo_with_tspec, session, session_stopped, start};
use serde_json::{Value, json};
use std::path::Path;

fn delegate_session() -> Session {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and working node must be available on PATH");
    start(&s);
    s
}

/// A connection whose reads wait as long as a delegate may take on a loaded
/// host (workspace git, tspec graph reads, terminal start).
fn long_conn(s: &Session) -> common::Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(std::time::Duration::from_secs(60))).expect("read timeout");
    common::Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

fn delegate_params(repo: &Path, program: Value) -> Value {
    json!({
        "checkout": repo.display().to_string(),
        "change": "demo",
        "leaf_id": common::orchestration::LEAF_ID,
        "coordinator_token": COORDINATOR,
        "program": program,
    })
}

fn core_state(s: &Session) -> Value {
    let bytes =
        std::fs::read(s.root.join("state/herdr-core/test/orchestration/core-state.json")).expect("core-state.json");
    serde_json::from_slice(&bytes).expect("core-state json")
}

fn git_head(repo: &Path) -> String {
    let output = std::process::Command::new("git")
        .args(["-C", &repo.display().to_string(), "rev-parse", "HEAD"])
        .output()
        .expect("git rev-parse runs");
    assert!(output.status.success(), "git rev-parse HEAD failed");
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn seed_source_agent(s: &Session, state: &str, session: Option<Value>) {
    let dir = s.root.join("state/herdr-core/test/orchestration");
    let mut core_doc: Value = serde_json::from_slice(&std::fs::read(dir.join("core-state.json")).unwrap()).unwrap();
    let mut agent = json!({
        "agent_uuid": "source-agent",
        "handle": "source-1",
        "display_name": "source",
        "revision": 0,
        "state": state,
        "window_mode": "visible",
    });
    if let Some(session) = session {
        agent["session"] = session;
    }
    core_doc["agents"]["source-agent"] = agent;
    std::fs::write(dir.join("core-state.json"), serde_json::to_vec_pretty(&core_doc).unwrap()).unwrap();
}

fn scratch_repo_with_two_leaves_sharing_a_prefix(root: &Path) -> std::path::PathBuf {
    let repo = scratch_repo_with_tspec(root);
    let tasks = repo.join(".torcho/tspec/changes/demo/tasks.org");
    std::fs::write(
        &tasks,
        format!(
            "#+TITLE: Tasks\n#+STARTUP: num\n#+TSPEC_TASK_MODEL: workflow-v1\n#+TODO: TODO DOING WAITING | DONE CANCELLED ABORTED\n\n* TODO Demo parent\n:PROPERTIES:\n:ID: 11111111-1111-4111-8111-111111111111\n:END:\nParent.\n** TODO Demo leaf\n:PROPERTIES:\n:ID: {}\n:END:\nDo the thing.\n** TODO Other leaf\n:PROPERTIES:\n:ID: 22222222-3333-4222-8222-222222222222\n:END:\nDo the other thing.\n",
            common::orchestration::LEAF_ID
        ),
    )
    .expect("two-leaf tasks");
    for args in [vec!["add", ".torcho/tspec/changes/demo/tasks.org"], vec!["commit", "-qm", "second leaf"]] {
        let status = std::process::Command::new("git").args(&args).current_dir(&repo).status().expect("git runs");
        assert!(status.success(), "git {args:?}");
    }
    repo
}

fn seed_finished_run(s: &Session, repo: &Path, state: &str, task: Value) -> String {
    let state_dir = s.root.join("state/herdr-core/test");
    let orch_dir = state_dir.join("orchestration");
    std::fs::create_dir_all(&orch_dir).unwrap();
    let mut registry = herdr_core::terminals::Registry::default();
    let now = herdr_core::runtime::now_ms();
    let id = registry
        .create(
            herdr_core::terminals::NewTerminal {
                argv: vec!["true".into()],
                cwd: repo.display().to_string(),
                ..Default::default()
            },
            now,
        )
        .unwrap();
    registry.terminals.get_mut(&id).unwrap().address = "t1".into();
    registry.finish(id, Some(0), None, "exited", now);
    std::fs::write(state_dir.join("terminals.json"), serde_json::to_vec(&registry).unwrap()).unwrap();
    let run_id = format!("finished-{state}");
    let run = json!({
        "run_id": run_id,
        "attempt": 1,
        "state": state,
        "reclaim_policy": "never",
        "survival": "independent",
        "role": "worker",
        "work_role": "executor",
        "task": task,
        "terminal": "t1",
        "repo_id": "repo1",
        "claim": {"scope": "proven", "files": ["frontend/src/**"], "resources": [], "position": "1.1"},
        "evidence": {"recorded": false},
        "report": {"status": "unknown", "attempt": 1},
        "last_exit": {"code": 0, "observed_ms": 100},
        "acceptance": [],
        "created_ms": 1,
        "updated_ms": 1,
        "history": [],
    });
    common::orchestration::write_runs(&orch_dir.join("runs.json"), &[run]).unwrap();
    let core_path = orch_dir.join("core-state.json");
    let mut core_doc: Value = serde_json::from_slice(&std::fs::read(&core_path).unwrap()).unwrap();
    core_doc["repos"] = json!({
        "repo1": {"repo_id": "repo1", "name": "repo", "common_dir": repo.join(".git").display().to_string(), "registered_ms": 1}
    });
    std::fs::write(&core_path, serde_json::to_vec_pretty(&core_doc).unwrap()).unwrap();
    run_id
}

#[test]
fn delegate_admits_finished_run_keys_after_verified_and_reaped() {
    for (mode, state) in
        [("openspec", "completed"), ("openspec", "failed"), ("direct", "completed"), ("direct", "cancelled")]
    {
        let mut s = session_stopped();
        assert!(attach_tspec_bin(&mut s).is_some(), "tspec and working node must be available on PATH");
        let repo = scratch_repo_with_tspec(&s.root);
        let tasks = repo.join(".torcho/tspec/changes/demo/tasks.org");
        std::fs::write(
            &tasks,
            format!(
                "#+TITLE: Tasks\n#+STARTUP: num\n#+TSPEC_TASK_MODEL: workflow-v1\n#+TODO: TODO DOING WAITING | DONE CANCELLED ABORTED\n\n* TODO Demo parent\n:PROPERTIES:\n:ID: 11111111-1111-4111-8111-111111111111\n:END:\nParent.\n** TODO Demo leaf\n:PROPERTIES:\n:ID: {}\n:FILES: frontend/src/a.ts\n:END:\nDo the thing.\n",
                common::orchestration::LEAF_ID
            ),
        )
        .unwrap();
        for args in [vec!["add", ".torcho/tspec/changes/demo/tasks.org"], vec!["commit", "-qm", "declare files"]] {
            let status = std::process::Command::new("git").args(&args).current_dir(&repo).status().expect("git runs");
            assert!(status.success(), "git {args:?}");
        }
        let task = if mode == "openspec" {
            json!({"change": "demo", "leaf": common::orchestration::LEAF_ID, "source": "openspec"})
        } else {
            json!({"change": "", "leaf": "check-x", "source": "direct"})
        };
        let finished = seed_finished_run(&s, &repo, state, task);
        start(&s);
        let mut conn = long_conn(&s);
        let params = if mode == "openspec" {
            delegate_params(&repo, json!(["sh", "-c", "sleep 30"]))
        } else {
            json!({
                "checkout": repo.display().to_string(),
                "direct": true,
                "task_id": "check-x",
                "files": ["frontend/src/a.ts"],
                "coordinator_token": COORDINATOR,
                "program": ["sh", "-c", "sleep 30"],
            })
        };
        let reply = common::orchestration::delegate_call(&mut conn, 1, params);
        let result = reply
            .get("result")
            .unwrap_or_else(|| panic!("{mode}/{state}: delegate refused the key of a finished run: {reply}"));
        assert_eq!(result["run"]["state"], "active", "{mode}/{state}: {result}");
        let run_id = result["run"]["run_id"].as_str().expect("run id");
        let old = conn.call(3, "run.get", json!({"run_id": finished}));
        assert_eq!(old["result"]["state"], state, "{mode}/{state}: the finished record keeps its state: {old}");
        let killed =
            conn.call(2, "run.kill", json!({"run_id": run_id, "attempt": 1, "coordinator_token": COORDINATOR}));
        assert!(killed.get("result").is_some(), "{mode}/{state}: kill: {killed}");
        drop(conn);
        drop(s);
    }
}

#[test]
fn delegate_resolves_full_id_position_and_unique_prefix_to_the_same_leaf() {
    for selector in [common::orchestration::LEAF_ID, "2222"] {
        let s = delegate_session();
        let _ = s.json(&["server", "status"]);
        let repo = scratch_repo_with_tspec(&s.root);
        let mut conn = long_conn(&s);
        let mut params = delegate_params(&repo, json!(["sh", "-c", "sleep 30"]));
        params["leaf_id"] = json!(selector);
        let reply = common::orchestration::delegate_call(&mut conn, 1, params);
        let result = reply.get("result").unwrap_or_else(|| panic!("selector {selector} delegate reply: {reply}"));
        assert_eq!(result["run"]["leaf"], common::orchestration::LEAF_ID, "selector {selector}: {result}");
        assert_eq!(result["run"]["state"], "active", "selector {selector}: {result}");
        let run_id = result["run"]["run_id"].as_str().expect("run id").to_string();
        let killed =
            conn.call(2, "run.kill", json!({"run_id": run_id, "attempt": 1, "coordinator_token": COORDINATOR}));
        assert!(killed.get("result").is_some(), "kill selector {selector}: {killed}");
        drop(conn);
        drop(s);
    }
}

#[test]
fn delegate_refuses_an_ambiguous_prefix_and_an_unknown_selector_without_a_run() {
    let s = delegate_session();
    let _ = s.json(&["server", "status"]);
    let repo = scratch_repo_with_two_leaves_sharing_a_prefix(&s.root);
    let mut conn = long_conn(&s);
    let mut params = delegate_params(&repo, json!(["sh", "-c", "sleep 30"]));
    params["leaf_id"] = json!("2222");
    let reply = common::orchestration::delegate_call(&mut conn, 1, params.clone());
    let err = reply.get("error").unwrap_or_else(|| panic!("ambiguous prefix should fail: {reply}"));
    assert_eq!(err["data"]["kind"], "invalid_params", "{err}");
    let message = err["message"].as_str().expect("error message");
    assert!(message.contains(common::orchestration::LEAF_ID), "{message}");
    assert!(message.contains("22222222-3333-4222-8222-222222222222"), "{message}");

    for selector in ["deadbeef", "222"] {
        params["leaf_id"] = json!(selector);
        let reply = common::orchestration::delegate_call(&mut conn, 2, params.clone());
        let err = reply.get("error").unwrap_or_else(|| panic!("selector {selector} should fail: {reply}"));
        assert_eq!(err["data"]["kind"], "not_found", "{err}");
        let hint = err["data"]["hint"].as_str().expect("error hint");
        assert!(hint.contains("full id"), "{hint}");
        assert!(hint.contains("position"), "{hint}");
        assert!(hint.contains("unique id prefix"), "{hint}");
        assert!(!hint.contains("torcho graph"), "{hint}");
        assert!(hint.contains("leaf list"), "{hint}");
    }
    let listed = conn.call(3, "run.list", json!({}));
    let runs = listed["result"]["runs"].as_array().expect("runs list");
    assert!(runs.is_empty(), "refused selectors create no run: {runs:?}");
    drop(conn);
}

#[test]
fn delegate_creates_an_executing_run_with_a_bound_write_lease() {
    let s = delegate_session();
    let status = s.json(&["server", "status"]);
    assert_eq!(status["torcho_active_runs"], 0, "counters present but zero: {status}");
    for old in [
        "orch_active_runs",
        "orch_parked_runs",
        "orch_held_leases",
        "orch_startup_reconciled",
        "orch_startup_error",
        "orch_unreadable_tables",
        "orch_pending_handover",
    ] {
        assert!(status.get(old).is_none(), "old status field {old} must be absent: {status}");
    }
    let repo = scratch_repo_with_tspec(&s.root);
    let mut conn = long_conn(&s);
    let lease_env = s.root.join("lease-environment");
    let lease_env_path = lease_env.display();
    let program = format!(
        "printf '%s|%s|%s|%s' \"${{TORCHO_LEASE_TOKEN-unset}}\" \"${{TORCHO_LEASE_GENERATION-unset}}\" \"${{HC_ORCH_LEASE_TOKEN-unset}}\" \"${{HC_ORCH_LEASE_GENERATION-unset}}\" > '{lease_env_path}.tmp' && mv -f '{lease_env_path}.tmp' '{lease_env_path}'; sleep 30"
    );
    let reply =
        common::orchestration::delegate_call(&mut conn, 1, delegate_params(&repo, json!(["sh", "-c", program])));
    let result = reply.get("result").unwrap_or_else(|| panic!("delegate reply: {reply}"));
    assert_eq!(result["run"]["state"], "active", "{result}");
    assert_eq!(result["run"]["leaf"], common::orchestration::LEAF_ID);
    let run_id = result["run"]["run_id"].as_str().expect("run id").to_string();
    assert!(result["terminal"].as_str().is_some_and(|t| !t.is_empty()));
    assert!(result["workspace_id"].as_str().is_some_and(|w| !w.is_empty()));
    assert!(result.get("lease_id").is_none());

    let got = conn.call(2, "run.get", json!({"run_id": run_id, "attempt": 1}));
    assert_eq!(got["result"]["state"], "active", "{got}");
    common::wait_until("worker terminal writes lease environment", || lease_env.exists());
    let captured = std::fs::read_to_string(&lease_env).unwrap();
    let fields: Vec<&str> = captured.split('|').collect();
    assert_eq!(fields.len(), 4, "{captured}");
    assert_eq!(fields[0].len(), 64, "{captured}");
    assert!(fields[0].bytes().all(|b| b.is_ascii_hexdigit()), "{}", fields[0]);
    assert_eq!(fields[1], "1", "{captured}");
    assert_eq!(fields[2], "unset", "{captured}");
    assert_eq!(fields[3], "unset", "{captured}");

    let killed = conn.call(4, "run.kill", json!({"run_id": run_id, "attempt": 1, "coordinator_token": COORDINATOR}));
    assert!(killed.get("result").is_some(), "kill reply: {killed}");
    drop(conn);
}

#[test]
fn delegate_fork_launches_from_source_head_with_fork_args_and_copied_session() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and working node must be available on PATH");
    let repo = scratch_repo_with_tspec(&s.root);
    let fork_bin = s.root.join("fork-bin");
    std::fs::create_dir_all(&fork_bin).unwrap();
    let args_file = s.root.join("fork-args");
    let script = fork_bin.join("claude");
    std::fs::write(&script, format!("#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nsleep 30\n", args_file.display()))
        .unwrap();
    std::fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    if let Some((_, value)) = s.env.iter_mut().rev().find(|(key, _)| key.as_str() == "PATH") {
        *value = format!("{}:{value}", fork_bin.display());
    }
    start(&s);
    s.json(&["server", "stop"]);
    let session = json!({
        "agent": "claude",
        "native_session_id": "sess-1",
        "provider": "anthropic",
        "model": "claude-opus-4-1",
        "account_home": "/home/pi",
    });
    seed_source_agent(&s, "active", Some(session.clone()));
    start(&s);
    {
        let mut setup = s.connect();
        let registered = setup.call(
            1,
            "workspace.create",
            json!({
                "checkout": repo.display().to_string(),
                "name": "fork-seed",
                "branch": "fork/seed",
                "base": "HEAD",
                "coordinator_token": COORDINATOR,
            }),
        );
        assert!(registered.get("result").is_some(), "workspace.create failed: {registered}");
    }
    let source_head = git_head(&repo);
    let mut conn = long_conn(&s);
    let mut params = delegate_params(&repo, json!(["claude"]));
    params["fork"] = json!("source-agent");
    let reply = common::orchestration::delegate_call(&mut conn, 1, params);
    let result = reply.get("result").unwrap_or_else(|| panic!("fork delegate reply: {reply}"));
    assert_eq!(result["run"]["state"], "active", "{result}");
    let workspace_id = result["workspace_id"].as_str().expect("workspace id").to_string();

    let listed = conn.call(2, "workspace.list", json!({}));
    let workspace = listed["result"]["workspaces"]
        .as_array()
        .expect("workspaces")
        .iter()
        .find(|workspace| workspace["workspace_id"] == workspace_id)
        .unwrap_or_else(|| panic!("delegate workspace {workspace_id} is listed: {listed}"));
    let path = Path::new(workspace["path"].as_str().expect("workspace path"));
    assert_ne!(path, repo.as_path(), "a fork delegate gets its own worktree");
    assert_eq!(git_head(path), source_head, "the new worktree starts from the source HEAD");

    common::wait_until("forked terminal records its arguments", || args_file.exists());
    let args: Vec<String> = std::fs::read_to_string(&args_file).unwrap().lines().map(str::to_string).collect();
    assert_eq!(args, vec!["--resume", "sess-1", "--fork-session"], "fork arguments reach the adapter");

    let state = core_state(&s);
    let child = state["agents"]
        .as_object()
        .expect("agents")
        .values()
        .find(|agent| agent["parent_agent_uuid"] == "source-agent")
        .unwrap_or_else(|| panic!("forked agent carries the source parent: {state}"));
    assert_eq!(child["session"], session, "forked agent copies the source session");
    assert_eq!(state["agents"]["source-agent"]["state"], "active", "the source agent is untouched");

    let run_id = result["run"]["run_id"].as_str().expect("run id").to_string();
    let killed = conn.call(3, "run.kill", json!({"run_id": run_id, "attempt": 1, "coordinator_token": COORDINATOR}));
    assert!(killed.get("result").is_some(), "kill forked run: {killed}");
    drop(conn);
}

#[test]
fn delegate_fork_refuses_sources_without_a_session_or_live_state() {
    for (state, session) in [
        (
            "ready",
            Some(json!({
                "agent": "claude",
                "native_session_id": "sess-1",
                "provider": "anthropic",
                "model": "claude-opus-4-1",
                "account_home": "/home/pi",
            })),
        ),
        ("active", None),
        ("retired", None),
    ] {
        let mut s = session_stopped();
        assert!(attach_tspec_bin(&mut s).is_some(), "tspec and working node must be available on PATH");
        let repo = scratch_repo_with_tspec(&s.root);
        start(&s);
        s.json(&["server", "stop"]);
        seed_source_agent(&s, state, session);
        start(&s);
        let mut conn = long_conn(&s);
        let mut params = delegate_params(&repo, json!(["sh", "-c", "sleep 30"]));
        params["fork"] = json!("source-agent");
        let reply = common::orchestration::delegate_call(&mut conn, 1, params);
        let err = reply.get("error").unwrap_or_else(|| panic!("{state}: fork should be refused: {reply}"));
        assert_eq!(err["data"]["kind"], "fork_unsupported", "{state}: {err}");
        let listed = conn.call(2, "run.list", json!({}));
        assert!(listed["result"]["runs"].as_array().is_some_and(|runs| runs.is_empty()), "{state}: {listed}");
        let workspaces = conn.call(3, "workspace.list", json!({}));
        assert!(
            workspaces["result"]["workspaces"].as_array().is_some_and(|workspaces| workspaces.is_empty()),
            "{state}: refusal creates no worktree: {workspaces}"
        );
        let state_doc = core_state(&s);
        assert!(state_doc["agents"]["source-agent"].is_object(), "{state}: source remains: {state_doc}");
        drop(conn);
    }
}

#[test]
fn a_failed_terminal_start_parks_naming_the_step() {
    let s = delegate_session();
    let _ = s.json(&["server", "status"]);
    let repo = scratch_repo_with_tspec(&s.root);
    let mut conn = long_conn(&s);
    let reply =
        common::orchestration::delegate_call(&mut conn, 1, delegate_params(&repo, json!(["/nonexistent-program-xyz"])));
    let err = reply.get("error").unwrap_or_else(|| panic!("delegate should fail: {reply}"));
    assert_eq!(err["data"]["kind"], "spawn_failed", "{err}");
    let listed = conn.call(2, "run.list", json!({}));
    let runs = listed["result"]["runs"].as_array().expect("runs list");
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0]["state"], "cancelled", "{runs:?}");
    drop(conn);
}

#[test]
fn the_kill_guard_refuses_an_active_run_and_force_parks_it() {
    let s = delegate_session();
    let _ = s.json(&["server", "status"]);
    let repo = scratch_repo_with_tspec(&s.root);
    let mut conn = long_conn(&s);
    let reply =
        common::orchestration::delegate_call(&mut conn, 1, delegate_params(&repo, json!(["sh", "-c", "sleep 60"])));
    let result = reply.get("result").unwrap_or_else(|| panic!("delegate reply: {reply}"));
    let run_id = result["run"]["run_id"].as_str().expect("run id").to_string();
    let terminal = result["terminal"].as_str().expect("terminal").to_string();

    let refused = conn.call(100, "terminal.kill", json!({"terminal": terminal}));
    assert_eq!(refused["error"]["data"]["kind"], "run_bound", "{refused}");
    assert!(refused["error"]["message"].as_str().is_some_and(|m| m.contains(&run_id)), "{refused}");
    assert!(
        refused["error"]["data"]["hint"].as_str().is_some_and(|h| h.contains("torcho run cancel")),
        "names the next command: {refused}"
    );
    let still = conn.call(101, "terminal.get", json!({"terminal": terminal}));
    assert!(still["result"]["state"].is_string(), "the terminal keeps running: {still}");

    let forced = conn.call(102, "terminal.kill", json!({"terminal": terminal, "force": true}));
    assert!(forced.get("result").is_some(), "forced kill proceeds: {forced}");

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let got = conn.call(103, "run.get", json!({"run_id": run_id, "attempt": 1}));
        let state = got["result"]["state"].as_str().unwrap_or_default().to_string();
        if state == "waiting" {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "run did not park after the forced kill: {got}");
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    let got = conn.call(104, "run.get", json!({"run_id": run_id, "attempt": 1}));
    let detail = got["result"]["park_reason"]["wait_reason"].as_str().unwrap_or_default();
    assert!(
        detail.contains("holder_lost") || detail.contains("exit") || detail.contains("unknown"),
        "the park names the unknown exit fact: {detail}"
    );
    drop(conn);
}

#[test]
fn a_document_subscriber_sees_the_board_without_terminal_events() {
    let s = session();
    let _ = s.json(&["server", "status"]);
    let repo = scratch_repo_with_tspec(&s.root);
    let mut sub = s.connect();
    let snapshot = sub.call(1, "events.subscribe", json!({"docs": ["torcho.*"]}));
    assert_eq!(
        snapshot["result"]["terminals"],
        json!([]),
        "a document filter carries no terminal snapshot: {snapshot}"
    );
    let mut conn = long_conn(&s);
    let reply = conn.call(
        2,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "board-demo",
            "branch": "board/demo",
            "base": "HEAD",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(reply.get("result").is_some(), "workspace create publishes the board: {reply}");
    // The first event this subscriber receives is the board document, and it
    // carries no terminal fact.
    let mut line = String::new();
    use std::io::BufRead;
    sub.reader.read_line(&mut line).expect("a document event");
    let event: Value = serde_json::from_str(&line).expect("json event line");
    assert_eq!(event["params"]["type"], "doc", "document event: {event}");
    assert_eq!(event["params"]["data"]["name"], "torcho.board", "{event}");
    let board = conn.call(3, "doc.get", json!({"name": "torcho.board"}));
    assert_eq!(board["result"]["value"]["active"], 0, "{board}");
    assert!(board["result"]["value"]["runs"].as_array().is_some(), "{board}");
    drop(conn);
    drop(sub);
}
