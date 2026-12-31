#![cfg(unix)]
//! Direct delegation over a real core, git checkout, and holder: identity,
//! frozen claims, CLI and RPC validation, lifecycle, handover audit, and mixed
//! arbitration with OpenSpec tasks.

mod common;

use common::orchestration::{COORDINATOR, attach_tspec_bin, delegate_call, session_stopped, start, torcho_bin};
use common::{Conn, Session};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

static RPC_ID: AtomicU64 = AtomicU64::new(10);

fn rpc(conn: &mut Conn, method: &str, params: Value) -> Value {
    conn.call(RPC_ID.fetch_add(1, Ordering::Relaxed), method, params)
}

fn long_conn(s: &Session) -> Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(Duration::from_secs(60))).expect("read timeout");
    Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

fn direct_session_stopped() -> Session {
    let mut s = session_stopped();
    // Real system git and shell only: no OpenSpec executable on PATH.
    s.env.push(("PATH".into(), "/usr/bin:/bin:/usr/sbin:/sbin".into()));
    s
}

fn torcho_json(s: &Session, args: &[&str]) -> Value {
    let out = s.program(torcho_bin()).args(args).output().expect("torcho runs");
    assert!(out.status.success(), "torcho {args:?} failed: {}\n{}", out.status, String::from_utf8_lossy(&out.stderr));
    serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|e| panic!("torcho {args:?}: bad json ({e}): {}", String::from_utf8_lossy(&out.stdout)))
}

fn graph_report(s: &Session, repo: &str) -> Value {
    let reply = s.connect().call(
        901,
        "graph.list",
        json!({"checkout": repo, "change": "demo", "full": true}),
    );
    assert!(reply.get("result").is_some(), "graph.list failed: {reply}");
    reply["result"].clone()
}

fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git").args(args).current_dir(dir).status().expect("git runs");
    assert!(status.success(), "git {args:?}");
}

fn init_repo(repo: &Path) -> PathBuf {
    std::fs::create_dir_all(repo.join("src")).expect("repo dirs");
    git(repo, &["init", "-q", "-b", "main", "."]);
    git(repo, &["config", "user.email", "t@t.t"]);
    git(repo, &["config", "user.name", "t"]);
    std::fs::write(repo.join("README.md"), "readme\n").expect("readme");
    for file in ["a", "b", "graph", "direct", "shared", "reuse", "dup", "whole", "other", "changed"] {
        std::fs::write(repo.join("src").join(format!("{file}.txt")), format!("{file}\n")).expect("source file");
    }
    git(repo, &["add", "."]);
    git(repo, &["commit", "-qm", "init"]);
    repo.to_path_buf()
}

fn write_tasks_org(repo: &Path, files: &str, resources: &str) {
    let tspec_root = repo.join(".torcho/tspec");
    let change = tspec_root.join("changes/demo");
    std::fs::create_dir_all(change.join("specs/demo")).expect("change dirs");
    std::fs::write(tspec_root.join("config.yaml"), "schema: spec-driven-org\n").expect("config");
    std::fs::write(
        change.join(".tspec.yaml"),
        "schema: spec-driven-org\nid: 7a4d2c91-6b8f-4e3a-8c5d-1f9b3e7a2c22\nslug: demo\nstate: active\ncreated: 2026-12-12\n",
    )
    .expect("yaml");
    std::fs::write(change.join("proposal.org"), "#+TITLE: Proposal\n\n* Why\n\nBecause tests need it.\n")
        .expect("proposal");
    std::fs::write(
        change.join("design.org"),
        "#+TITLE: Design\n\n* Context\nTests need a valid design artifact.\n\n* Architecture & Module Breakdown\nA single test change owns the repository fixture.\n\n* Approach\nCreate the change files and commit them in the scratch repository.\n\n* Risks & Boundaries\nOnly test fixtures are affected; no production behavior changes.\n",
    )
    .expect("design");
    std::fs::write(
        change.join("specs/demo/spec.org"),
        "#+TITLE: Spec Delta\n\n* Purpose\n\nDemo capability for tests.\n\n* ADDED Requirements\n\n** Requirement: Demo works\nThe system SHALL work.\n\n*** Scenario: It works\n- *WHEN* asked\n- *THEN* it works\n",
    )
    .expect("spec");
    std::fs::write(
        change.join("tasks.org"),
        format!(
            "#+TITLE: Tasks\n#+STARTUP: num\n#+TSPEC_TASK_MODEL: workflow-v1\n#+TODO: TODO DOING WAITING | DONE CANCELLED ABORTED\n\n* TODO Demo parent\n:PROPERTIES:\n:ID: 11111111-1111-4111-8111-111111111111\n:END:\nParent.\n** TODO Demo leaf\n:PROPERTIES:\n:ID: check-readme\n:FILES: {files}\n:RESOURCES: {resources}\n:END:\nDo the thing.\n"
        ),
    )
    .expect("tasks");
}

fn init_graph_repo(root: &Path) -> PathBuf {
    let repo = init_repo(&root.join("repo"));
    write_tasks_org(&repo, "src/graph.txt", "res-graph");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "openspec fixtures"]);
    repo
}

fn register_repo(s: &Session, repo: &Path) -> Value {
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
    reply.get("result").cloned().unwrap_or_else(|| panic!("workspace.create failed: {reply}"))
}

fn direct_params(repo: &Path, extra: Value, program: Value) -> Value {
    let mut params = json!({
        "checkout": repo.display().to_string(),
        "direct": true,
        "coordinator_token": COORDINATOR,
        "program": program,
    });
    params.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
    params
}

fn direct_ok(s: &Session, repo: &Path, extra: Value, program: Value) -> Value {
    let params = direct_params(repo, extra, program);
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    loop {
        let mut conn = long_conn(s);
        let reply = delegate_call(&mut conn, 1, params.clone());
        if let Some(result) = reply.get("result").cloned() {
            return result;
        }
        let message = reply["error"]["message"].as_str().unwrap_or_default();
        let resource_held = reply["error"]["data"]["kind"] == "leaf_held"
            && (message.contains("resource_pressure") || message.contains("window") || message.contains("floor"));
        if !resource_held || std::time::Instant::now() >= deadline {
            panic!("direct delegate failed: {reply}");
        }
        std::thread::sleep(Duration::from_secs(2));
    }
}

fn run_json(s: &Session, run_id: &str) -> Value {
    let mut conn = s.connect();
    let reply = rpc(&mut conn, "run.get", json!({"run_id": run_id}));
    reply.get("result").cloned().unwrap_or_else(|| panic!("run.get failed: {reply}"))
}

fn run_state(s: &Session, run_id: &str) -> String {
    run_json(s, run_id)["state"].as_str().unwrap_or_default().to_string()
}

fn wait_state(s: &Session, run_id: &str, want: &[&str], timeout: Duration) -> Value {
    let mut last = Value::Null;
    common::wait_until_for(&format!("run {run_id} reaches {want:?}"), timeout, || {
        last = run_json(s, run_id);
        let state = last["state"].as_str().unwrap_or_default();
        want.contains(&state)
    });
    last
}

fn stored_rows(s: &Session) -> Vec<Value> {
    let file = std::fs::read(s.root.join("state/herdr-core/test/orchestration/core-state.json")).expect("core-state.json");
    serde_json::from_slice::<Value>(&file).expect("core-state json")["runs"]
        .as_object()
        .map(|m| m.values().cloned().collect())
        .unwrap_or_default()
}

fn stored_row(s: &Session, run_id: &str) -> Value {
    stored_rows(s)
        .into_iter()
        .find(|row| row["run_uuid"] == run_id)
        .unwrap_or_else(|| panic!("no stored row for {run_id}"))
}

fn terminate_run(s: &Session, run_id: &str) {
    let mut conn = s.connect();
    let killed = rpc(&mut conn, "run.kill", json!({"run_id": run_id, "coordinator_token": COORDINATOR}));
    assert!(killed.get("result").is_some(), "kill {run_id}: {killed}");
    wait_state(s, run_id, &["waiting", "failed", "cancelled"], Duration::from_secs(30));
}

fn record(run_id: &str, task: Value, extra: Value) -> Value {
    let mut row = json!({
        "run_id": run_id, "attempt": 1, "state": "active", "reclaim_policy": "when_done",
        "survival": "independent", "role": "worker", "work_role": "executor",
        "claim": {"scope": "unscoped", "files": [], "resources": []},
        "task": task,
        "evidence": {"recorded": false},
        "report": {"status": "unknown", "attempt": 1},
        "last_exit": {}, "acceptance": [], "created_ms": 1, "updated_ms": 1, "history": [],
    });
    row.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
    row
}

#[test]
fn current_snapshot_starts_clean_and_preserves_every_record() {
    let s = session_stopped();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    let graph = record(
        "graphrun00000000000000001",
        json!({"change": "demo", "leaf": "leaf-1", "source": "openspec"}),
        json!({
            "repo_id": "repo1",
            "claim": {"scope": "proven", "files": ["crates/a/**"], "resources": ["gpu"], "position": "1.1"},
            "handover_claim_change": {
                "workspace_id": "ws1", "predecessor_run_id": "legacyrun000000000000001",
                "predecessor_attempt": 1, "recorded_ms": 5000,
                "claim": {"scope": "whole_repository", "files": [], "resources": []},
            },
        }),
    );
    let direct = record(
        "directrun0000000000000001",
        json!({"change": "", "leaf": "check-readme", "source": "direct", "title": "Check README"}),
        json!({
            "repo_id": "repo1",
            "claim": {"scope": "proven", "files": ["README.md"], "resources": []},
        }),
    );
    common::orchestration::write_runs(&dir.join("runs.json"), &[graph, direct]).unwrap();
    start(&s);

    let status = s.json(&["server", "status"]);
    let unreadable = status["torcho_unreadable_tables"].as_array().cloned().unwrap_or_default();
    assert!(unreadable.is_empty(), "a current snapshot reads clean: {status}");

    let mut conn = s.connect();
    let graph_view = conn.call(1, "run.get", json!({"run_id": "graphrun00000000000000001"}));
    let graph_view = &graph_view["result"];
    assert_eq!(graph_view["work_role"], "executor");
    assert_eq!(graph_view["claim"]["scope"], "proven");
    assert_eq!(graph_view["claim"]["files"], json!(["crates/a/**"]));
    assert_eq!(graph_view["claim"]["resources"], json!(["gpu"]));
    assert_eq!(graph_view["claim"]["position"], "1.1");
    assert!(graph_view.get("source").is_none(), "graph runs carry no direct source: {graph_view}");

    let direct_view = conn.call(2, "run.get", json!({"run_id": "directrun0000000000000001"}));
    let direct = &direct_view["result"];
    assert_eq!(direct["source"], "direct", "{direct}");
    assert_eq!(direct["task_id"], "check-readme");
    assert_eq!(direct["title"], "Check README");
    assert_eq!(direct["change"], "");
    assert_eq!(direct["leaf"], "check-readme");
    assert_eq!(direct["claim"]["scope"], "proven");
    assert_eq!(direct["claim"]["files"], json!(["README.md"]));
    assert_eq!(direct["claim"]["resources"], json!([]));
    assert!(direct["claim"].get("position").is_none(), "an absent position stays absent: {direct}");

    let stored: Value = serde_json::from_slice(&std::fs::read(dir.join("core-state.json")).unwrap()).unwrap();
    let rows: Vec<Value> = stored["runs"].as_object().expect("runs").values().cloned().collect();
    let graph_row = rows.iter().find(|row| row["run_uuid"] == "graphrun00000000000000001").expect("graph row");
    assert_eq!(graph_row["task"]["source"], "openspec");
    let audit = &graph_row["handover_claim_change"];
    assert_eq!(audit["workspace_id"], "ws1");
    assert_eq!(audit["predecessor_run_id"], "legacyrun000000000000001");
    assert_eq!(audit["predecessor_attempt"], 1);
    assert_eq!(audit["claim"]["scope"], "whole_repository");
    assert!(rows.iter().all(|row| row.get("work_role").is_some() && row["task"].get("source").is_some()));
}

#[test]
fn old_snapshot_missing_work_role_claim_or_task_source_is_unreadable() {
    for missing in ["work_role", "claim", "source"] {
        let s = session_stopped();
        let dir = s.root.join("state/herdr-core/test/orchestration");
        std::fs::create_dir_all(&dir).unwrap();
        let row = record(
            "oldrun000000000000000001",
            json!({"change": "demo", "leaf": "leaf-1", "source": "openspec"}),
            json!({}),
        );
        let mut row = row;
        if missing == "source" {
            row["task"].as_object_mut().unwrap().remove("source");
        } else {
            row.as_object_mut().unwrap().remove(missing);
        }
        common::orchestration::write_runs(&dir.join("runs.json"), &[row]).unwrap();
        start(&s);
        let status = s.json(&["server", "status"]);
        let unreadable = status["torcho_unreadable_tables"].as_array().cloned().unwrap_or_default();
        assert!(
            unreadable.iter().any(|why| why.as_str().is_some_and(|why| why.contains("core-state.json"))),
            "missing {missing} must leave the run table unreadable: {status}"
        );
    }
}

#[test]
fn direct_rpc_validation_refuses_invalid_modes_identifiers_and_scopes_without_side_effects() {
    let s = direct_session_stopped();
    start(&s);
    let repo = init_repo(&s.root.join("repo"));
    let unregistered = init_repo(&s.root.join("unregistered"));
    let bare = s.root.join("bare.git");
    git(&s.root, &["init", "--bare", "-q", bare.to_str().unwrap()]);
    register_repo(&s, &repo);
    let workspaces_before = {
        let mut conn = s.connect();
        rpc(&mut conn, "workspace.list", json!({}))
    };

    let valid_program = json!(["true"]);
    let cases: Vec<(&str, Value, &str)> = vec![
        (
            "direct with change",
            direct_params(
                &repo,
                json!({"task_id": "ok-id", "files": ["README.md"], "change": "demo"}),
                valid_program.clone(),
            ),
            "change",
        ),
        (
            "direct with leaf_id",
            direct_params(
                &repo,
                json!({"task_id": "ok-id", "files": ["README.md"], "leaf_id": "leaf-1"}),
                valid_program.clone(),
            ),
            "leaf_id",
        ),
        ("missing task_id", direct_params(&repo, json!({"files": ["README.md"]}), valid_program.clone()), "task_id"),
        (
            "invalid task_id leading dash",
            direct_params(&repo, json!({"task_id": "-bad", "files": ["README.md"]}), valid_program.clone()),
            "task_id",
        ),
        (
            "invalid task_id slash",
            direct_params(&repo, json!({"task_id": "bad/id", "files": ["README.md"]}), valid_program.clone()),
            "task_id",
        ),
        (
            "invalid task_id too long",
            direct_params(&repo, json!({"task_id": "x".repeat(129), "files": ["README.md"]}), valid_program.clone()),
            "task_id",
        ),
        (
            "invalid task_id non-ascii",
            direct_params(&repo, json!({"task_id": "é", "files": ["README.md"]}), valid_program.clone()),
            "task_id",
        ),
        ("missing write scope", direct_params(&repo, json!({"task_id": "ok-id"}), valid_program.clone()), "whole_repo"),
        (
            "empty files list",
            direct_params(&repo, json!({"task_id": "ok-id", "files": []}), valid_program.clone()),
            "files",
        ),
        (
            "files and whole_repo together",
            direct_params(
                &repo,
                json!({"task_id": "ok-id", "files": ["README.md"], "whole_repo": true, "explicitly_approved": true}),
                valid_program.clone(),
            ),
            "mutually exclusive",
        ),
        (
            "empty files with whole_repo",
            direct_params(
                &repo,
                json!({"task_id": "ok-id", "files": [], "whole_repo": true, "explicitly_approved": true}),
                valid_program.clone(),
            ),
            "mutually exclusive",
        ),
        (
            "absolute files pattern",
            direct_params(&repo, json!({"task_id": "ok-id", "files": ["/abs.txt"]}), valid_program.clone()),
            "files",
        ),
        (
            "escaping files pattern",
            direct_params(&repo, json!({"task_id": "ok-id", "files": ["../escape.txt"]}), valid_program.clone()),
            "files",
        ),
        (
            "excluded files pattern",
            direct_params(&repo, json!({"task_id": "ok-id", "files": ["!secret.txt"]}), valid_program.clone()),
            "files",
        ),
        (
            "blank resource token",
            direct_params(
                &repo,
                json!({"task_id": "ok-id", "files": ["README.md"], "resources": ["  "]}),
                valid_program.clone(),
            ),
            "resources",
        ),
        (
            "nul resource token",
            direct_params(
                &repo,
                json!({"task_id": "ok-id", "files": ["README.md"], "resources": ["a\0b"]}),
                valid_program,
            ),
            "resources",
        ),
        (
            "empty program",
            direct_params(&repo, json!({"task_id": "ok-id", "files": ["README.md"]}), json!([])),
            "program",
        ),
        (
            "graph with direct fields",
            json!({
                "checkout": repo.display().to_string(), "change": "demo", "leaf_id": "leaf-1",
                "files": ["README.md"], "task_id": "ok-id", "title": "T",
                "resources": ["r"], "coordinator_token": COORDINATOR, "program": ["true"],
            }),
            "direct fields",
        ),
        (
            "graph missing leaf_id",
            json!({
                "checkout": repo.display().to_string(), "change": "demo",
                "coordinator_token": COORDINATOR, "program": ["true"],
            }),
            "change scope",
        ),
        (
            "graph missing change",
            json!({
                "checkout": repo.display().to_string(), "leaf_id": "leaf-1",
                "coordinator_token": COORDINATOR, "program": ["true"],
            }),
            "change",
        ),
    ];
    for (label, params, needle) in cases {
        let mut conn = s.connect();
        let reply = rpc(&mut conn, "run.delegate", params);
        let err = reply.get("error").unwrap_or_else(|| panic!("{label} must be refused: {reply}"));
        assert_eq!(err["data"]["kind"], "invalid_params", "{label}: {reply}");
        let message = err["message"].as_str().unwrap_or_default();
        assert!(message.contains(needle), "{label}: message names {needle:?}: {message}");
        assert!(
            !message.contains("window") && !message.contains("role"),
            "{label} reached mode validation before provisioning: {message}"
        );
    }

    let mut conn = s.connect();
    let unregistered_reply = rpc(
        &mut conn,
        "run.delegate",
        direct_params(&unregistered, json!({"task_id": "ok-id", "files": ["README.md"]}), json!(["true"])),
    );
    assert_eq!(unregistered_reply["error"]["data"]["kind"], "repo_not_registered", "{unregistered_reply}");
    let bare_reply = rpc(
        &mut conn,
        "run.delegate",
        direct_params(&bare, json!({"task_id": "ok-id", "files": ["README.md"]}), json!(["true"])),
    );
    assert_eq!(bare_reply["error"]["data"]["kind"], "bare_repository", "{bare_reply}");

    let runs = rpc(&mut conn, "run.list", json!({}));
    assert!(runs["result"]["runs"].as_array().unwrap().is_empty(), "no run was created: {runs}");
    let workspaces_after = rpc(&mut conn, "workspace.list", json!({}));
    assert_eq!(workspaces_before["result"], workspaces_after["result"], "no workspace was provisioned");
}

#[test]
fn direct_delegate_runs_without_openspec_and_covers_lifecycle_handover_and_audit() {
    let s = direct_session_stopped();
    start(&s);
    let repo = init_repo(&s.root.join("repo"));
    register_repo(&s, &repo);
    let worktree_root = s.root.join("worktrees");

    // 1. CLI direct dispatch without OpenSpec: argv, worktree, lease, ls/get,
    //    non-empty acceptance verification, reap, and close.
    let probe_script = "printf '%s|%s' \"$1\" \"$2\" > probe.txt; git add probe.txt && git -c user.name=test -c user.email=test@test commit -qm probe; sleep 5";
    let accept = "test \"$(cat probe.txt)\" = \"alpha|beta\" && test -f README.md";
    let repo_text = repo.display().to_string();
    let cli_args = [
        "--json",
        "dispatch",
        &repo_text,
        "check-readme",
        "--direct",
        "--task-id",
        "check-readme",
        "--title",
        "Check README",
        "--files",
        "README.md",
        "--resource",
        "docs",
        "--accept",
        accept,
        "--",
        "sh",
        "-c",
        probe_script,
        "sh",
        "alpha",
        "beta",
    ];
    let deadline = std::time::Instant::now() + Duration::from_secs(90);
    let created = loop {
        let out = s.program(torcho_bin()).args(cli_args).output().expect("torcho runs");
        if out.status.success() {
            break serde_json::from_slice::<Value>(&out.stdout).expect("direct delegate json");
        }
        let stderr = String::from_utf8_lossy(&out.stderr);
        let resource_held = stderr.contains("leaf_held")
            && (stderr.contains("resource_pressure") || stderr.contains("window") || stderr.contains("floor"));
        if !resource_held || std::time::Instant::now() >= deadline {
            panic!("torcho {cli_args:?} failed: {}\n{stderr}", out.status);
        }
        std::thread::sleep(Duration::from_secs(2));
    };
    let item = &created["items"][0];
    let run1_id = item["run_uuid"].as_str().expect("run uuid").to_string();
    let workspace_id = item["worktree_uuid"].as_str().expect("worktree uuid").to_string();
    assert_eq!(created["outcome"], "committed", "{created}");
    assert_eq!(item["state"], "started", "{created}");

    let mut conn = s.connect();
    let workspaces = rpc(&mut conn, "workspace.list", json!({}));
    let ws = workspaces["result"]["workspaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["workspace_id"] == workspace_id)
        .cloned()
        .expect("run workspace is recorded");
    let ws_path = PathBuf::from(ws["path"].as_str().expect("workspace path"));
    assert!(ws_path.is_dir(), "worktree exists: {}", ws_path.display());
    assert_ne!(ws_path, repo, "run uses a separate worktree");
    let ws_name = ws["name"].as_str().expect("workspace name");
    assert!(ws_name.starts_with("new-"), "workspace keeps the short id name: {ws}");
    assert_eq!(
        ws_path.canonicalize().unwrap(),
        worktree_root.canonicalize().unwrap().join("repo").join(ws_name),
        "workspace path uses one repository slot: {}",
        ws_path.display()
    );
    assert!(ws["branch"].as_str().is_some_and(|b| b.starts_with("torcho/")), "{ws}");
    assert_eq!(run_state(&s, &run1_id), "active", "first run executes");

    let got = torcho_json(&s, &["--json", "get", &run1_id, "--full"]);
    let got = &got["full"];
    assert_eq!(got["source"], "direct", "{got}");
    assert_eq!(got["task_id"], "check-readme");
    assert_eq!(got["title"], "Check README");
    assert_eq!(got["claim"]["files"], json!(["README.md"]));
    let listed = torcho_json(&s, &["--json", "run", "list"]);
    let listed_run = listed["runs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["run_id"] == run1_id)
        .cloned()
        .unwrap_or_else(|| panic!("run is listed: {listed}"));
    assert_eq!(listed_run["type"], "executor", "{listed_run}");
    assert_eq!(listed_run["state"], "active", "{listed_run}");
    assert_eq!(listed_run["title"], "Check README", "{listed_run}");
    assert!(worktree_root.is_dir(), "worktree root holds the created worktree");

    wait_state(&s, &run1_id, &["verifying", "completed"], Duration::from_secs(30));
    let verified = wait_state(&s, &run1_id, &["completed"], Duration::from_secs(30));
    assert_eq!(verified["state"], "completed", "{verified}");
    assert_eq!(std::fs::read_to_string(ws_path.join("probe.txt")).expect("probe"), "alpha|beta");

    // 2. Empty acceptance auto-fails after verifying; a failed identity can be reused.
    let empty = direct_ok(
        &s,
        &repo,
        json!({"task_id": "reuse-me", "files": ["src/reuse.txt"]}),
        json!(["sh", "-c", "sleep 2"]),
    );
    let empty_id = empty["run"]["run_id"].as_str().unwrap().to_string();
    let failed = wait_state(&s, &empty_id, &["failed"], Duration::from_secs(30));
    assert_eq!(failed["state"], "failed", "{failed}");
    let reused = direct_ok(
        &s,
        &repo,
        json!({"task_id": "reuse-me", "files": ["src/reuse.txt"]}),
        json!(["sh", "-c", "sleep 60"]),
    );
    let reused_id = reused["run"]["run_id"].as_str().unwrap().to_string();
    let reused_ws = reused["workspace_id"].as_str().unwrap().to_string();
    assert_ne!(reused_id, empty_id, "a failed identity creates a new run id");
    assert_eq!(run_state(&s, &empty_id), "failed", "the old record is preserved");
    assert_eq!(run_state(&s, &reused_id), "active");
    let mut conn = s.connect();
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let lease_busy = loop {
        let reply = rpc(
            &mut conn,
            "run.delegate",
            direct_params(
                &repo,
                json!({"task_id": "lease-waiter", "workspace_id": reused_ws, "files": ["src/other.txt"]}),
                json!(["sh", "-c", "sleep 60"]),
            ),
        );
        let message = reply["error"]["message"].as_str().unwrap_or_default();
        let resource_held = reply["error"]["data"]["kind"] == "leaf_held"
            && (message.contains("resource_pressure") || message.contains("window") || message.contains("floor"));
        if !resource_held || std::time::Instant::now() >= deadline {
            break reply;
        }
        std::thread::sleep(Duration::from_secs(2));
    };
    assert_eq!(lease_busy["error"]["data"]["kind"], "workspace_busy", "{lease_busy}");
    assert!(lease_busy["error"]["message"].as_str().unwrap_or_default().contains(&reused_ws), "{lease_busy}");
    terminate_run(&s, &reused_id);

    // 3. Concurrent duplicate direct ids admit at most one active run.
    let dup_extra = json!({"task_id": "dup-task", "files": ["src/dup.txt"]});
    let dup_params = direct_params(&repo, dup_extra, json!(["sh", "-c", "sleep 60"]));
    let mut winner = None;
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let socket = s.socket();
    while winner.is_none() {
        let barrier = Arc::new(Barrier::new(2));
        let outcomes: Vec<Value> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..2)
                .map(|_| {
                    let params = dup_params.clone();
                    let barrier = Arc::clone(&barrier);
                    let socket = socket.clone();
                    scope.spawn(move || {
                        let stream = std::os::unix::net::UnixStream::connect(&socket).expect("core socket");
                        stream.set_read_timeout(Some(Duration::from_secs(60))).expect("read timeout");
                        let mut conn = Conn {
                            reader: std::io::BufReader::new(stream.try_clone().expect("clone")),
                            writer: stream,
                        };
                        barrier.wait();
                        delegate_call(&mut conn, 1, params)
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().expect("thread")).collect()
        });
        let succeeded: Vec<&Value> = outcomes.iter().filter(|r| r.get("result").is_some()).collect();
        if succeeded.len() == 1 {
            let loser = outcomes.iter().find(|r| r.get("result").is_none()).expect("loser");
            assert_eq!(loser["error"]["data"]["kind"], "leaf_held", "{loser}");
            let message = loser["error"]["message"].as_str().unwrap_or_default();
            assert!(message.contains("already has an active run"), "{message}");
            winner = Some(succeeded[0]["result"]["run"]["run_id"].as_str().unwrap().to_string());
        } else if succeeded.is_empty()
            && outcomes.iter().all(|r| {
                r["error"]["message"]
                    .as_str()
                    .is_some_and(|m| m.contains("resource_pressure") || m.contains("window") || m.contains("floor"))
            })
        {
            assert!(std::time::Instant::now() < deadline, "host stayed under resource pressure");
            std::thread::sleep(Duration::from_secs(2));
        } else {
            panic!("concurrent duplicate direct delegates must admit exactly one: {outcomes:?}");
        }
    }
    let dup_winner = winner.expect("one winner");
    terminate_run(&s, &dup_winner);

    // 4. Resource mutual exclusion between direct tasks and short-id workspace naming.
    let res_holder = direct_ok(
        &s,
        &repo,
        json!({"task_id": "res-holder", "files": ["src/a.txt"], "resources": ["worktree/docs"]}),
        json!(["sh", "-c", "sleep 60"]),
    );
    let res_holder_id = res_holder["run"]["run_id"].as_str().unwrap().to_string();
    let mut conn = s.connect();
    let workspaces = rpc(&mut conn, "workspace.list", json!({}));
    let holder_ws = workspaces["result"]["workspaces"]
        .as_array()
        .unwrap()
        .iter()
        .find(|w| w["workspace_id"] == res_holder["workspace_id"])
        .cloned()
        .expect("holder workspace");
    assert!(holder_ws["name"].as_str().is_some_and(|n| n.starts_with("run-")), "{holder_ws}");
    assert_ne!(holder_ws["name"], "worktree/docs");
    let res_refused = delegate_call(
        &mut conn,
        1,
        direct_params(
            &repo,
            json!({"task_id": "res-waiter", "files": ["src/b.txt"], "resources": ["worktree/docs"]}),
            json!(["sh", "-c", "sleep 60"]),
        ),
    );
    let res_err = res_refused.get("error").expect("resource conflict refuses the second direct task");
    assert_eq!(res_err["data"]["kind"], "leaf_held", "{res_refused}");
    let res_msg = res_err["message"].as_str().unwrap_or_default();
    assert!(
        res_msg.contains("worktree/docs") && res_msg.contains(&res_holder_id) && res_msg.contains("resource"),
        "the refusal names the token and the holding run: {res_msg}"
    );
    assert!(!stored_rows(&s).iter().any(|r| r["task"]["leaf"] == "res-waiter"));
    terminate_run(&s, &res_holder_id);

    // 5. Explicit whole-repository claim is recorded and conflicts with any files scope.
    let whole = direct_ok(
        &s,
        &repo,
        json!({"task_id": "whole-holder", "whole_repo": true, "explicitly_approved": true, "resources": ["whole-token"]}),
        json!(["sh", "-c", "sleep 60"]),
    );
    let whole_id = whole["run"]["run_id"].as_str().unwrap().to_string();
    assert_eq!(whole["run"]["claim"]["scope"], "whole_repository", "{whole}");
    assert_eq!(whole["run"]["claim"]["files"], json!([]));
    assert_eq!(whole["run"]["claim"]["resources"], json!(["whole-token"]));
    let whole_refused = delegate_call(
        &mut s.connect(),
        1,
        direct_params(&repo, json!({"task_id": "repo-waiter", "files": ["src/whole.txt"]}), json!(["true"])),
    );
    let whole_err = whole_refused.get("error").expect("whole-repository holder refuses a files task");
    assert_eq!(whole_err["data"]["kind"], "leaf_held", "{whole_refused}");
    let whole_msg = whole_err["message"].as_str().unwrap_or_default();
    assert!(
        whole_msg.contains(&whole_id) && whole_msg.contains("whole") && whole_msg.contains("write domain"),
        "the refusal names the holder and the whole-repository scope: {whole_msg}"
    );
    terminate_run(&s, &whole_id);

    // 6. Handover: refused claim changes leave the predecessor unchanged; an
    //    accepted claim change persists audit across a core restart.
    let parent_flag = s.root.join("exit-parent");
    let child_ready = s.root.join("child-ready");
    let parent_addr = s.json(&[
        "run",
        "--bg",
        "sh",
        "-c",
        &format!("while [ ! -e '{}' ]; do sleep 0.05; done", parent_flag.display()),
    ])["address"]
        .as_str()
        .unwrap()
        .to_string();
    let pred_params = json!({
        "checkout": repo.display().to_string(),
        "direct": true,
        "task_id": "hand-over",
        "files": ["src/a.txt"],
        "resources": ["res-old"],
        "caller": parent_addr,
        "coordinator_token": COORDINATOR,
        "program": ["sh", "-c", format!("echo ready > '{}'; trap 'exit 0' TERM INT; sleep 60", child_ready.display())],
    });
    let mut conn = long_conn(&s);
    let pred_reply = delegate_call(&mut conn, 1, pred_params);
    let pred = pred_reply.get("result").unwrap_or_else(|| panic!("predecessor delegate: {pred_reply}"));
    let pred_id = pred["run"]["run_id"].as_str().unwrap().to_string();
    let pred_ws = pred["workspace_id"].as_str().unwrap().to_string();
    assert_eq!(pred["run"]["task_id"], "hand-over");
    common::wait_until("orphan predecessor child started", || child_ready.exists());
    std::fs::write(&parent_flag, "go").unwrap();
    let pred_done = wait_state(&s, &pred_id, &["cancelled"], Duration::from_secs(40));
    assert_eq!(pred_done["outcome"], "orphaned", "{pred_done}");
    let handover_ls = torcho_json(&s, &["--json", "run", "list", "--handover"]);
    assert!(
        handover_ls["pending_handover"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|r| r["run_id"] == pred_id && r["source"] == "direct")),
        "direct orphan appears in pending handover: {handover_ls}"
    );

    let runs_before_refusals = stored_rows(&s).len();
    let mut conn = s.connect();
    let bad_claim = rpc(
        &mut conn,
        "run.delegate",
        direct_params(
            &repo,
            json!({"task_id": "hand-over", "workspace_id": pred_ws, "files": ["/abs.txt"]}),
            json!(["true"]),
        ),
    );
    assert_eq!(bad_claim["error"]["data"]["kind"], "invalid_params", "{bad_claim}");
    assert!(bad_claim["error"]["message"].as_str().unwrap_or_default().contains("files"), "{bad_claim}");
    let wrong_task = rpc(
        &mut conn,
        "run.delegate",
        direct_params(
            &repo,
            json!({"task_id": "other-task", "workspace_id": pred_ws, "files": ["src/b.txt"]}),
            json!(["true"]),
        ),
    );
    assert_eq!(wrong_task["error"]["data"]["kind"], "workspace_mismatch", "{wrong_task}");
    let wrong_msg = wrong_task["error"]["message"].as_str().unwrap_or_default();
    assert!(wrong_msg.contains(&pred_ws) && wrong_msg.contains("other-task"), "{wrong_msg}");
    assert_eq!(stored_rows(&s).len(), runs_before_refusals, "refused handovers create no run");
    let pred_stored = stored_row(&s, &pred_id);
    assert_eq!(pred_stored["claim"]["files"], json!(["src/a.txt"]), "predecessor keeps its claim");
    assert!(pred_stored["handover"].get("superseded_by_run_id").is_none(), "{pred_stored}");
    assert!(stored_rows(&s).iter().all(|row| row.get("handover_claim_change").is_none()));

    let occupier = direct_ok(
        &s,
        &repo,
        json!({"task_id": "occupier", "files": ["src/shared.txt"], "resources": ["res-conflict"]}),
        json!(["sh", "-c", "sleep 60"]),
    );
    let occupier_id = occupier["run"]["run_id"].as_str().unwrap().to_string();
    let mut conn = s.connect();
    let conflict_refusal = delegate_call(
        &mut conn,
        1,
        direct_params(
            &repo,
            json!({
                "task_id": "hand-over", "workspace_id": pred_ws, "files": ["src/shared.txt"],
                "resources": ["res-conflict"],
            }),
            json!(["true"]),
        ),
    );
    let conflict_err = conflict_refusal.get("error").expect("conflicting handover is refused");
    assert_eq!(conflict_err["data"]["kind"], "leaf_held", "{conflict_refusal}");
    let conflict_msg = conflict_err["message"].as_str().unwrap_or_default();
    assert!(conflict_msg.contains(&occupier_id) && conflict_msg.contains("write domain"), "{conflict_msg}");
    assert_eq!(stored_rows(&s).len(), runs_before_refusals + 1, "only the occupier was added");
    assert!(stored_rows(&s).iter().all(|row| row.get("handover_claim_change").is_none()));
    assert_eq!(stored_row(&s, &pred_id), pred_stored, "refused handover leaves the predecessor untouched");
    terminate_run(&s, &occupier_id);

    let gen_file = s.root.join("successor-generation");
    let successor_params = direct_params(
        &repo,
        json!({
            "task_id": "hand-over", "workspace_id": pred_ws, "files": ["src/b.txt"],
            "resources": ["res-new"], "title": "Hand Over",
        }),
        json!(["sh", "-c", format!("printf '%s' \"$TORCHO_LEASE_GENERATION\" > '{}'; sleep 60", gen_file.display())]),
    );
    let mut conn = long_conn(&s);
    let successor_reply = delegate_call(&mut conn, 1, successor_params);
    let successor = successor_reply.get("result").unwrap_or_else(|| panic!("handover delegate: {successor_reply}"));
    let successor_id = successor["run"]["run_id"].as_str().unwrap().to_string();
    assert_ne!(successor_id, pred_id);
    assert_eq!(successor["workspace_id"], pred_ws, "successor reuses the retained workspace");
    assert_eq!(successor["run"]["claim"]["files"], json!(["src/b.txt"]));
    assert_eq!(successor["run"]["claim"]["resources"], json!(["res-new"]));
    common::wait_until("successor wrote lease generation", || gen_file.exists());
    assert_eq!(std::fs::read_to_string(&gen_file).unwrap(), "2", "lease generation increments");
    let stored_pred = stored_row(&s, &pred_id);
    assert_eq!(stored_pred["claim"]["files"], json!(["src/a.txt"]), "old record keeps its own claim");
    assert_eq!(stored_pred["claim"]["resources"], json!(["res-old"]));
    assert_eq!(stored_pred["handover"]["superseded_by_run_id"], successor_id);
    let stored_successor = stored_row(&s, &successor_id);
    let audit = &stored_successor["handover_claim_change"];
    assert_eq!(audit["workspace_id"], pred_ws, "{stored_successor}");
    assert_eq!(audit["predecessor_run_id"], pred_id);
    assert_eq!(audit["predecessor_attempt"], 1);
    assert!(audit["recorded_ms"].is_number(), "{audit}");
    assert_eq!(audit["claim"]["scope"], "proven");
    assert_eq!(audit["claim"]["files"], json!(["src/a.txt"]));
    assert_eq!(audit["claim"]["resources"], json!(["res-old"]));

    s.json(&["server", "stop"]);
    start(&s);
    let restarted_pred = stored_row(&s, &pred_id);
    assert_eq!(restarted_pred["claim"], stored_pred["claim"]);
    assert_eq!(restarted_pred["handover"]["superseded_by_run_id"], successor_id);
    let restarted_successor = stored_row(&s, &successor_id);
    assert_eq!(restarted_successor["handover_claim_change"], stored_successor["handover_claim_change"]);
    assert_eq!(restarted_successor["claim"]["files"], json!(["src/b.txt"]));
    let successor_view = run_json(&s, &successor_id);
    assert_eq!(successor_view["source"], "direct");
    assert_eq!(successor_view["task_id"], "hand-over");
    assert_eq!(successor_view["title"], "Hand Over");
    assert_eq!(successor_view["claim"]["resources"], json!(["res-new"]));
    terminate_run(&s, &successor_id);
}

#[test]
fn direct_and_openspec_runs_share_admission_conflicts_and_graph_projection() {
    let mut s = direct_session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and working node must be available on PATH");
    start(&s);
    let repo = init_graph_repo(&s.root);
    register_repo(&s, &repo);

    // A direct holder blocks a graph candidate; the graph report names the run.
    let holder1 = direct_ok(
        &s,
        &repo,
        json!({"task_id": "holder-write", "files": ["src/graph.txt"]}),
        json!(["sh", "-c", "sleep 60"]),
    );
    let holder1_id = holder1["run"]["run_id"].as_str().unwrap().to_string();
    let repo_text = repo.display().to_string();
    let report = graph_report(&s, &repo_text);
    assert_eq!(report["leaves"].as_array().unwrap().len(), 1, "graph stays OpenSpec-only: {report}");
    let leaf = &report["leaves"][0];
    assert_eq!(leaf["id"], "check-readme", "{leaf}");
    assert_eq!(leaf["files"], json!(["src/graph.txt"]), "{leaf}");
    assert_eq!(leaf["conflict_holders"], json!([holder1_id]), "{leaf}");
    assert!(leaf.get("source").is_none(), "graph rows carry no direct candidate fields: {leaf}");
    let mut conn = s.connect();
    let refused = delegate_call(
        &mut conn,
        1,
        json!({
            "checkout": repo_text, "change": "demo", "leaf_id": "check-readme",
            "coordinator_token": COORDINATOR, "program": ["sh", "-c", "sleep 60"],
        }),
    );
    let refused_err = refused.get("error").expect("graph delegate is refused by the direct holder");
    assert_eq!(refused_err["data"]["kind"], "leaf_held", "{refused}");
    let refused_msg = refused_err["message"].as_str().unwrap_or_default();
    assert!(refused_msg.contains(&holder1_id) && refused_msg.contains("write domain"), "{refused_msg}");
    terminate_run(&s, &holder1_id);

    // A direct resource holder is named in the graph report's resource conflict.
    let holder2 = direct_ok(
        &s,
        &repo,
        json!({"task_id": "holder-res", "files": ["src/other.txt"], "resources": ["res-graph"]}),
        json!(["sh", "-c", "sleep 60"]),
    );
    let holder2_id = holder2["run"]["run_id"].as_str().unwrap().to_string();
    let report = graph_report(&s, &repo_text);
    let leaf = &report["leaves"][0];
    assert_eq!(leaf["resources"], json!(["res-graph"]), "{leaf}");
    assert_eq!(leaf["conflict_holders"], json!([holder2_id]), "{leaf}");
    terminate_run(&s, &holder2_id);

    // Admit the graph leaf, then change its tasks.org declaration: the frozen
    // claim keeps blocking direct candidates and the new document only affects
    // graph candidates.
    let mut conn = long_conn(&s);
    let graph_reply = delegate_call(
        &mut conn,
        1,
        json!({
            "checkout": repo_text, "change": "demo", "leaf_id": "check-readme",
            "coordinator_token": COORDINATOR, "program": ["sh", "-c", "sleep 60"],
        }),
    );
    let graph_result = graph_reply.get("result").unwrap_or_else(|| panic!("graph delegate failed: {graph_reply}"));
    let graph_run = graph_result["run"]["run_id"].as_str().unwrap().to_string();
    assert_eq!(graph_result["run"]["change"], "demo");
    assert_eq!(graph_result["run"]["leaf"], "check-readme");
    assert!(graph_result["run"].get("source").is_none(), "graph run has no direct source: {graph_result}");
    assert!(graph_result["run"].get("task_id").is_none(), "graph run has no task_id: {graph_result}");
    assert_eq!(graph_result["run"]["claim"]["files"], json!(["src/graph.txt"]));
    assert_eq!(graph_result["run"]["claim"]["resources"], json!(["res-graph"]));
    let report = graph_report(&s, &repo_text);
    let graph_row = &report["leaves"][0];
    assert_eq!(graph_row["conflict_holders"], json!([]), "the graph-sourced run holds its own leaf: {report}");
    assert!(graph_row.get("run").is_none(), "graph rows carry no run projection: {report}");
    assert_eq!(run_state(&s, &graph_run), "active");

    write_tasks_org(&repo, "src/changed.txt", "res-changed");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "change leaf declaration"]);
    let frozen_refusal = delegate_call(
        &mut s.connect(),
        1,
        direct_params(&repo, json!({"task_id": "frozen-conflict", "files": ["src/graph.txt"]}), json!(["true"])),
    );
    let frozen_err = frozen_refusal.get("error").expect("the frozen graph claim still refuses a direct candidate");
    assert_eq!(frozen_err["data"]["kind"], "leaf_held", "{frozen_refusal}");
    let frozen_msg = frozen_err["message"].as_str().unwrap_or_default();
    assert!(frozen_msg.contains(&graph_run) && frozen_msg.contains("src/graph.txt"), "{frozen_msg}");

    terminate_run(&s, &graph_run);
    let changed = direct_ok(
        &s,
        &repo,
        json!({"task_id": "changed-file", "files": ["src/changed.txt"], "resources": ["res-changed"]}),
        json!(["sh", "-c", "sleep 60"]),
    );
    let changed_id = changed["run"]["run_id"].as_str().unwrap().to_string();
    let report = graph_report(&s, &repo_text);
    let leaves = report["leaves"].as_array().unwrap();
    assert_eq!(leaves.len(), 1, "no direct candidate row enters the graph report: {report}");
    assert!(leaves[0].get("run").is_none(), "a direct run never projects onto a graph leaf: {report}");
    assert_eq!(
        leaves[0]["conflict_holders"],
        json!([changed_id]),
        "the changed declaration competes with the direct holder: {report}"
    );
    terminate_run(&s, &changed_id);
    // Equal leaf text in the direct namespace does not collide with the OpenSpec leaf.
    let same_text = direct_ok(
        &s,
        &repo,
        json!({"task_id": "check-readme", "files": ["src/direct.txt"], "resources": ["res-direct"]}),
        json!(["sh", "-c", "sleep 60"]),
    );
    let same_text_id = same_text["run"]["run_id"].as_str().unwrap().to_string();
    assert_ne!(same_text_id, graph_run);
    let report = graph_report(&s, &repo_text);
    let leaves = report["leaves"].as_array().unwrap();
    assert_eq!(leaves.len(), 1, "no direct candidate row enters the graph report: {report}");
    assert_eq!(leaves[0]["id"], "check-readme");
    assert!(leaves[0].get("run").is_none(), "the direct run with the same text is a different task key: {report}");
    assert_eq!(
        leaves[0]["conflict_holders"],
        json!([]),
        "the direct run with the same text is a different task key: {report}"
    );
    assert!(
        leaves[0].get("task_id").is_none() && leaves[0].get("source").is_none(),
        "direct metadata stays outside the graph row: {report}"
    );
    terminate_run(&s, &same_text_id);
}

#[test]
fn direct_delegate_prompt_reaches_non_template_program_and_exposes_semantic_handles() {
    let s = direct_session_stopped();
    start(&s);
    let repo = init_repo(&s.root.join("repo"));
    register_repo(&s, &repo);
    let program = json!([
        "sh",
        "-c",
        common::script(&s, "stty -echo; r state=idle; while read -r line; do echo \"GOT-$line\"; done")
    ]);
    let delegated = direct_ok(
        &s,
        &repo,
        json!({"task_id": "prompt-direct", "files": ["src/a.txt"], "prompt": "PROMPT-MARKER"}),
        program,
    );
    let run_id = delegated["run"]["run_id"].as_str().unwrap().to_string();
    let terminal = delegated["terminal"].as_str().unwrap().to_string();
    let agent_handle = delegated["agent_handle"].as_str().expect("agent_handle");
    let node_handle = delegated["node_handle"].as_str().expect("node_handle");
    assert!(herdr_core::orchestration::handles::is_semantic_word_pair(agent_handle), "{delegated}");
    assert!(node_handle.starts_with("node-"), "{delegated}");
    assert_ne!(agent_handle, run_id, "the semantic handle replaces the raw UUID in default display");
    common::wait_until_for("prompt reaches the terminal", Duration::from_secs(30), || {
        common::text(&s, &terminal).contains("GOT-PROMPT-MARKER")
    });
    terminate_run(&s, &run_id);
}

#[test]
fn direct_delegate_reports_an_unsent_prompt_instead_of_starting_an_empty_terminal() {
    let mut s = direct_session_stopped();
    s.env.push(("HC_READY_MS".into(), "500".into()));
    start(&s);
    let repo = init_repo(&s.root.join("repo"));
    register_repo(&s, &repo);
    let params = direct_params(
        &repo,
        json!({"task_id": "prompt-stuck", "files": ["src/b.txt"], "prompt": "never arrives"}),
        json!(["sh", "-c", "sleep 30"]),
    );
    let mut conn = long_conn(&s);
    let reply = delegate_call(&mut conn, 1, params);
    let error = reply.get("error").unwrap_or_else(|| panic!("delegate must refuse an unsent prompt: {reply}"));
    assert_eq!(error["data"]["kind"], "precondition_unmet", "{reply}");
    let message = error["message"].as_str().unwrap_or_default();
    assert!(message.contains("first message") && message.contains("never reported"), "{message}");
}
