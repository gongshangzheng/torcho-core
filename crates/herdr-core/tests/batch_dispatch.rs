#![cfg(unix)]
//! Wave 4 batch read and dispatch end-to-end tests over a real isolated core,
//! holder, PTYs, git worktrees, and the tspec CLI.

mod common;

use common::orchestration::{COORDINATOR, attach_tspec_bin, session_stopped, start, torcho_bin, workspace_create};
use common::{Conn, Session, wait_until_for};
use serde_json::{Value, json};
use std::io::BufReader;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Mutex;
use std::time::{Duration, Instant};

static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|poison| poison.into_inner())
}

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git").args(args).current_dir(dir).output().expect("git runs");
    assert!(out.status.success(), "git {args:?} in {}: {}", dir.display(), String::from_utf8_lossy(&out.stderr));
}

fn batch_repo(root: &Path) -> PathBuf {
    let repo = common::orchestration::scratch_repo_with_tspec(root);
    std::fs::write(
        repo.join(".torcho/tspec/changes/demo/tasks.org"),
        "#+TITLE: Tasks\n#+STARTUP: num\n#+TSPEC_TASK_MODEL: workflow-v1\n#+TODO: TODO DOING WAITING | DONE CANCELLED ABORTED\n\n* TODO Demo parent\n:PROPERTIES:\n:ID: 11111111-1111-4111-8111-111111111111\n:END:\nParent.\n** TODO Demo leaf A\n:PROPERTIES:\n:ID: leaf-a\n:END:\nDo A.\n** TODO Demo leaf B\n:PROPERTIES:\n:ID: leaf-b\n:END:\nDo B.\n** TODO Demo leaf C\n:PROPERTIES:\n:ID: leaf-c\n:END:\nDo C.\n",
    )
    .expect("write two-leaf tasks");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "two batch leaves"]);
    repo
}

fn torcho_run(s: &Session, args: &[&str]) -> Output {
    s.program(torcho_bin()).args(args).output().expect("torcho runs")
}

fn torcho_ok(s: &Session, args: &[&str]) -> Value {
    let out = torcho_run(s, args);
    assert!(
        out.status.success(),
        "torcho {args:?} failed ({:?}): stdout={} stderr={}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|error| panic!("torcho {args:?} bad JSON: {error}: {}", String::from_utf8_lossy(&out.stdout)))
}

fn setup(workspace_count: usize) -> (Session, PathBuf, Vec<Value>) {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required for batch graph reads");
    let repo = batch_repo(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    let mut workspaces = Vec::new();
    for index in 0..workspace_count {
        let name = format!("batchw{}", index + 1);
        let branch = format!("batch/{name}");
        let ws = workspace_create(&s, &repo_s, &name, &branch, "HEAD");
        workspaces.push(ws);
    }
    (s, repo, workspaces)
}

fn workspace_id(ws: &Value) -> String {
    ws["workspace_id"].as_str().expect("workspace_id").to_string()
}

fn items_file(s: &Session, name: &str, leaves: &[&str], worktrees: &[String]) -> PathBuf {
    assert_eq!(leaves.len(), worktrees.len());
    let items: Vec<Value> = leaves
        .iter()
        .zip(worktrees)
        .map(|(leaf, worktree)| {
            json!({
                "task": {"source": "openspec", "change": "demo", "org_id": leaf},
                "overrides": {"worktree_uuid": worktree},
            })
        })
        .collect();
    let path = s.root.join(format!("{name}.json"));
    std::fs::write(&path, serde_json::to_vec_pretty(&items).unwrap()).unwrap();
    path
}

fn dispatch_raw(s: &Session, repo: &Path, request_id: &str, items: &Path, program: &str) -> Output {
    torcho_run(
        s,
        &[
            "--json",
            "dispatch",
            &repo.display().to_string(),
            request_id,
            "--input-file",
            &items.display().to_string(),
            "--default-program",
            program,
        ],
    )
}

fn parse_output(out: &Output) -> Value {
    let stream = if out.stdout.is_empty() { &out.stderr } else { &out.stdout };
    serde_json::from_slice(stream).unwrap_or_else(|error| {
        panic!(
            "bad JSON ({error}): stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    })
}

fn core_state(s: &Session) -> Value {
    let path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    std::fs::read(path).ok().and_then(|bytes| serde_json::from_slice(&bytes).ok()).unwrap_or(Value::Null)
}

fn state_json(s: &Session, name: &str) -> Value {
    let path = s.root.join("state/herdr-core/test/orchestration").join(name);
    std::fs::read(path).ok().and_then(|bytes| serde_json::from_slice(&bytes).ok()).unwrap_or(Value::Null)
}

fn terminals_value(s: &Session) -> Value {
    let path = s.root.join("state/herdr-core/test/terminals.json");
    std::fs::read(path).ok().and_then(|bytes| serde_json::from_slice(&bytes).ok()).unwrap_or(Value::Null)
}

fn live_terminals(s: &Session) -> usize {
    s.json(&["ls"])["terminals"].as_array().map_or(0, Vec::len)
}

fn long_conn(s: &Session) -> Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(Duration::from_secs(60))).expect("read timeout");
    Conn { reader: BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

fn direct_run(s: &Session, repo: &Path) -> (String, String) {
    let params = json!({
        "checkout": repo.display().to_string(),
        "direct": true,
        "task_id": "batch-read-task",
        "title": "Batch read task",
        "files": ["f.txt"],
        "program": ["sh", "-c", "printf 'batch-read-marker\\n'; sleep 60"],
        "coordinator_token": COORDINATOR,
    });
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let mut conn = long_conn(s);
        let reply = conn.call(1, "run.delegate", params.clone());
        if let Some(result) = reply.get("result") {
            let run_id = result["run"]["run_id"].as_str().expect("run id").to_string();
            let terminal = result["terminal"].as_str().expect("terminal").to_string();
            return (run_id, terminal);
        }
        let kind = reply["error"]["data"]["kind"].as_str().unwrap_or("");
        let message = reply["error"]["message"].as_str().unwrap_or("");
        if kind == "leaf_held"
            && (message.contains("resource_pressure") || message.contains("window") || message.contains("floor"))
            && Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_secs(2));
            continue;
        }
        panic!("run.delegate failed: {reply}");
    }
}

#[test]
fn batch_refusal_has_zero_new_record_side_effects() {
    let _serial = serial();
    let (s, repo, workspaces) = setup(1);
    let w1 = workspace_id(&workspaces[0]);
    let missing = items_file(&s, "refuse-items", &["missing-leaf"], &[w1.clone()]);
    let state_before = (core_state(&s), terminals_value(&s), live_terminals(&s));
    let out = dispatch_raw(&s, &repo, "req-refuse", &missing, "sleep 60");
    assert_eq!(
        out.status.code(),
        Some(12),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.stdout.is_empty(), "refusal writes JSON to stderr: {}", String::from_utf8_lossy(&out.stdout));
    let error = parse_output(&out);
    assert_eq!(error["status"], "refused", "{error}");
    assert_eq!(error["request_id"], "req-refuse", "{error}");
    assert!(error["error"]["kind"].is_string(), "{error}");
    let state_after = (core_state(&s), terminals_value(&s), live_terminals(&s));
    assert_eq!(
        state_after, state_before,
        "refused batch must not create nodes, agents, batches, bindings, or terminals"
    );
    assert!(state_json(&s, "workspaces.json").is_null(), "legacy workspaces.json must not be created");
    let not_found = torcho_run(&s, &["--json", "get", "--batch", "req-refuse"]);
    assert_eq!(not_found.status.code(), Some(3), "refusal leaves no batch record");
    let not_found_json = parse_output(&not_found);
    assert_eq!(not_found_json["error"]["kind"], "not_found", "{not_found_json}");
}

#[test]
fn missing_program_and_harness_conflicts_refuse_with_hint_and_zero_side_effects() {
    let _serial = serial();
    let (s, repo, workspaces) = setup(1);
    let w1 = workspace_id(&workspaces[0]);
    let missing_program = items_file(&s, "missing-program", &["leaf-a"], &[w1.clone()]);
    let repo_s = repo.display().to_string();
    let items_s = missing_program.display().to_string();
    let state_before = (core_state(&s), terminals_value(&s), live_terminals(&s));

    let out = torcho_run(&s, &["--json", "dispatch", &repo_s, "req-no-program", "--input-file", &items_s]);
    assert_eq!(out.status.code(), Some(12), "stderr={}", String::from_utf8_lossy(&out.stderr));
    assert!(out.stdout.is_empty(), "refusal writes JSON to stderr");
    let error = parse_output(&out);
    assert_eq!(error["status"], "refused", "{error}");
    assert_eq!(error["error"]["kind"], "invalid_params", "{error}");
    let hint = error["error"]["hint"].as_str().expect("hint is a string");
    assert!(!hint.is_empty() && !hint.contains('\n'), "one-line actionable hint: {hint:?}");
    assert!(hint.contains("--harness") && hint.contains("overrides.program"), "{hint}");

    let conflict = torcho_run(
        &s,
        &[
            "--json",
            "dispatch",
            &repo_s,
            "req-harness-conflict",
            "--task",
            "direct:x",
            "--harness",
            "codex",
            "--cmd",
            "true",
        ],
    );
    assert_eq!(conflict.status.code(), Some(12), "stderr={}", String::from_utf8_lossy(&conflict.stderr));
    assert!(conflict.stdout.is_empty());
    let conflict_json = parse_output(&conflict);
    assert_eq!(conflict_json["status"], "refused", "{conflict_json}");
    assert_eq!(conflict_json["error"]["kind"], "invalid_params", "{conflict_json}");
    assert!(conflict_json["error"]["hint"].as_str().is_some_and(|h| !h.is_empty()));

    let state_after = (core_state(&s), terminals_value(&s), live_terminals(&s));
    assert_eq!(state_after, state_before, "refusals create no nodes, agents, batches, bindings, or terminals");
    assert!(state_json(&s, "workspaces.json").is_null(), "legacy workspaces.json must not be created");
    for request_id in ["req-no-program", "req-harness-conflict"] {
        let not_found = torcho_run(&s, &["--json", "get", "--batch", request_id]);
        assert_eq!(not_found.status.code(), Some(3), "refusal leaves no batch record for {request_id}");
    }
}

#[test]
fn batch_replay_is_idempotent_and_restart_does_not_redispatch() {
    let _serial = serial();
    let (s, repo, workspaces) = setup(2);
    let w1 = workspace_id(&workspaces[0]);
    let w2 = workspace_id(&workspaces[1]);
    let items = items_file(&s, "replay-items", &["leaf-a", "leaf-b"], &[w1, w2]);
    let first = dispatch_raw(&s, &repo, "req-replay", &items, "sleep 60");
    assert_eq!(
        first.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&first.stdout),
        String::from_utf8_lossy(&first.stderr)
    );
    let first_json = parse_output(&first);
    assert_eq!(first_json["outcome"], "committed", "{first_json}");
    assert_eq!(first_json["status"], "started", "{first_json}");
    let batch_id = first_json["batch_id"].as_str().expect("batch id").to_string();
    let items_first = first_json["items"].as_array().expect("items").clone();
    assert_eq!(items_first.len(), 2);
    assert!(items_first.iter().all(|item| item["state"] == "started"), "{first_json}");
    let live_first = live_terminals(&s);
    assert_eq!(live_first, 2, "two started batch terminals");
    let core_before_replay = core_state(&s);
    let first_ids: Vec<(Value, Value)> =
        items_first.iter().map(|item| (item["node_uuid"].clone(), item["agent_uuid"].clone())).collect();
    let nodes = core_state(&s)["nodes"].clone();
    for item in &items_first {
        let node_uuid = item["node_uuid"].as_str().expect("node uuid");
        let writers = nodes[node_uuid]["code_writers"].clone();
        assert_eq!(writers, json!([item["agent_uuid"].clone()]), "node {node_uuid} records its code writer: {nodes}");
    }

    let second = dispatch_raw(&s, &repo, "req-replay", &items, "sleep 60");
    assert_eq!(
        second.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&second.stdout),
        String::from_utf8_lossy(&second.stderr)
    );
    let second_json = parse_output(&second);
    assert_eq!(second_json["outcome"], "replayed", "{second_json}");
    assert_eq!(second_json["status"], "started", "{second_json}");
    assert_eq!(second_json["batch_id"], batch_id, "replay keeps identical batch id");
    let second_ids: Vec<(Value, Value)> = second_json["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| (item["node_uuid"].clone(), item["agent_uuid"].clone()))
        .collect();
    assert_eq!(second_ids, first_ids, "replay keeps identical entity identities");
    assert_eq!(live_terminals(&s), live_first, "replay starts no new terminal");
    assert_eq!(core_state(&s), core_before_replay, "replay commits no new core-state changes");

    let strored =
        std::fs::read_to_string(s.root.join("state/herdr-core/test/orchestration/core-state.json")).unwrap_or_default();
    assert!(!strored.contains(COORDINATOR), "batch record must not persist the coordinator token");
    let batch = torcho_ok(&s, &["--json", "get", "--batch", "req-replay"]);
    assert_eq!(batch["request_id"], "req-replay", "{batch}");
    assert_eq!(batch["batch_id"], batch_id, "{batch}");
    assert_eq!(batch["status"], "started", "{batch}");
    assert!(batch["fingerprint"].as_str().is_some_and(|value| value.len() == 64), "{batch}");
    assert!(batch["source_sha256"]["demo"].as_str().is_some_and(|value| !value.is_empty()), "{batch}");

    let conflict = dispatch_raw(&s, &repo, "req-replay", &items, "sleep 120");
    assert_eq!(
        conflict.status.code(),
        Some(12),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&conflict.stdout),
        String::from_utf8_lossy(&conflict.stderr)
    );
    let conflict_json = parse_output(&conflict);
    assert_eq!(conflict_json["status"], "refused", "{conflict_json}");
    assert_eq!(conflict_json["error"]["kind"], "idempotency_conflict", "{conflict_json}");
    assert_eq!(live_terminals(&s), live_first, "conflict starts no new terminal");
    assert_eq!(core_state(&s), core_before_replay, "conflict mutates no core state");

    let stop = s.hc(&["server", "stop"]);
    assert!(stop.status.success(), "server stop failed: {}", String::from_utf8_lossy(&stop.stderr));
    start(&s);
    wait_until_for("kept terminals recover after restart", Duration::from_secs(20), || {
        live_terminals(&s) == live_first
    });
    let live_before_restart_replay = live_terminals(&s);
    let core_before_restart_replay = core_state(&s);
    let after_restart = dispatch_raw(&s, &repo, "req-replay", &items, "sleep 60");
    assert_eq!(
        after_restart.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&after_restart.stdout),
        String::from_utf8_lossy(&after_restart.stderr)
    );
    let after_restart_json = parse_output(&after_restart);
    assert_eq!(after_restart_json["outcome"], "replayed", "{after_restart_json}");
    assert_eq!(after_restart_json["batch_id"], batch_id, "{after_restart_json}");
    let after_ids: Vec<(Value, Value)> = after_restart_json["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| (item["node_uuid"].clone(), item["agent_uuid"].clone()))
        .collect();
    assert_eq!(after_ids, first_ids, "restart replay keeps original entities");
    assert_eq!(live_terminals(&s), live_before_restart_replay, "restart replay starts no new terminal");
    assert_eq!(core_state(&s), core_before_restart_replay, "restart replay dispatches nothing new");
}

#[test]
fn in_progress_batch_hit_exits_14_without_new_side_effects() {
    let _serial = serial();
    let (s, repo, workspaces) = setup(1);
    let w1 = workspace_id(&workspaces[0]);
    let missing_path = workspaces[0]["path"].as_str().expect("workspace path").to_string();
    std::fs::remove_dir_all(&missing_path).expect("remove worktree directory");
    let items = items_file(&s, "progress-items", &["leaf-a"], &[w1]);
    let first = dispatch_raw(&s, &repo, "req-progress", &items, "sleep 60");
    assert_eq!(
        first.status.code(),
        Some(13),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&first.stdout),
        String::from_utf8_lossy(&first.stderr)
    );
    let first_json = parse_output(&first);
    let batch_id = first_json["batch_id"].as_str().expect("batch id").to_string();
    assert_eq!(first_json["status"], "failed", "{first_json}");
    assert_eq!(live_terminals(&s), 0, "failed dispatch leaves no live terminal");

    let stop = s.hc(&["server", "stop"]);
    assert!(stop.status.success());
    let path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let mut state: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let record = state["batches"]["records"]
        .as_object_mut()
        .expect("batch records")
        .values_mut()
        .find(|record| record["scope"]["request_id"] == "req-progress")
        .expect("stored batch record");
    record["status"] = json!("in_progress");
    for item in record["items"].as_array_mut().expect("record items") {
        item["state"] = json!("pending");
    }
    std::fs::write(&path, serde_json::to_vec_pretty(&state).unwrap()).unwrap();
    start(&s);
    let before_hit = (core_state(&s), terminals_value(&s), live_terminals(&s));
    let hit = dispatch_raw(&s, &repo, "req-progress", &items, "sleep 60");
    assert_eq!(
        hit.status.code(),
        Some(14),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&hit.stdout),
        String::from_utf8_lossy(&hit.stderr)
    );
    let hit_json = parse_output(&hit);
    assert_eq!(hit_json["outcome"], "in_progress", "{hit_json}");
    assert_eq!(hit_json["status"], "in_progress", "{hit_json}");
    assert_eq!(hit_json["batch_id"], batch_id, "{hit_json}");
    assert_eq!(
        (core_state(&s), terminals_value(&s), live_terminals(&s)),
        before_hit,
        "in-progress hit must not create new entities or terminals"
    );
}

#[test]
fn post_commit_partial_failure_exits_13_and_preserves_started_sibling() {
    let _serial = serial();
    let (s, repo, workspaces) = setup(3);
    let w1 = workspace_id(&workspaces[0]);
    let w2 = workspace_id(&workspaces[1]);
    let w3 = workspace_id(&workspaces[2]);
    let holder_items = items_file(&s, "holder-items", &["leaf-c"], &[w3]);
    let holder = dispatch_raw(&s, &repo, "req-reserve-holder", &holder_items, "sleep 60");
    assert_eq!(
        holder.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&holder.stdout),
        String::from_utf8_lossy(&holder.stderr)
    );
    assert_eq!(parse_output(&holder)["items"][0]["state"], "started");

    let stop = s.hc(&["server", "stop"]);
    assert!(stop.status.success());
    let terminals_path = s.root.join("state/herdr-core/test/terminals.json");
    let mut registry: Value = serde_json::from_slice(&std::fs::read(&terminals_path).unwrap()).unwrap();
    registry["next_id"] = json!(1);
    std::fs::write(&terminals_path, serde_json::to_vec_pretty(&registry).unwrap()).unwrap();
    start(&s);
    wait_until_for("held terminal recovers after restart", Duration::from_secs(20), || live_terminals(&s) == 1);
    let live_before_partial = live_terminals(&s);

    let items = items_file(&s, "partial-items", &["leaf-a", "leaf-b"], &[w1.clone(), w2.clone()]);
    let out = dispatch_raw(&s, &repo, "req-partial", &items, "sleep 60");
    assert_eq!(
        out.status.code(),
        Some(13),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let result = parse_output(&out);
    assert_eq!(result["outcome"], "committed", "{result}");
    assert_eq!(result["status"], "partial", "{result}");
    let items = result["items"].as_array().expect("items");
    assert_eq!(items.len(), 2);
    let started =
        items.iter().find(|item| item["state"] == "started").unwrap_or_else(|| panic!("started sibling: {result}"));
    let failed = items.iter().find(|item| item["state"] == "failed").unwrap_or_else(|| panic!("failed item: {result}"));
    assert_eq!(failed["worktree_uuid"], w1, "{result}");
    assert_eq!(started["worktree_uuid"], w2, "{result}");
    assert_eq!(failed["stage"], "external_start", "{result}");
    assert!(failed["reason"].as_str().is_some_and(|reason| reason.contains("reserved terminal")), "{result}");
    assert_eq!(live_terminals(&s), live_before_partial + 1, "started sibling keeps its live terminal");

    let preflight = torcho_ok(&s, &["--json", "worktree", "preflight", &w1, &w2]);
    let snapshots = preflight.as_array().expect("two worktree snapshots");
    assert_eq!(snapshots.len(), 2, "{preflight}");
    let failed_wt = &snapshots[0];
    let started_wt = &snapshots[1];
    assert!(failed_wt.get("worktree_uuid").is_none() && started_wt.get("worktree_uuid").is_none(), "{preflight}");
    assert!(failed_wt["handle"].as_str().is_some_and(|h| !h.is_empty()), "{preflight}");
    assert!(started_wt["handle"].as_str().is_some_and(|h| !h.is_empty()), "{preflight}");
    assert_eq!(failed_wt["state"], "retained", "failed item releases its binding: {preflight}");
    assert!(
        failed_wt["active_agents"].as_array().is_none_or(Vec::is_empty),
        "failed item has no active agent: {preflight}"
    );
    assert_eq!(started_wt["state"], "leased", "{preflight}");
    let started_agent = started["agent_uuid"].as_str().expect("started agent");
    assert!(!started_wt["active_agents"].as_array().unwrap().is_empty(), "{preflight}");
    assert!(
        started_wt["preflight"].as_array().unwrap().iter().any(|gate| {
            gate["name"] == "occupancy"
                && gate["fact"].as_str().is_some_and(|f| f.contains(&w2) && f.contains(started_agent))
        }),
        "{preflight}"
    );
    let batch = torcho_ok(&s, &["--json", "get", "--batch", "req-partial"]);
    assert_eq!(batch["status"], "partial", "{batch}");
    assert_eq!(batch["items"].as_array().unwrap().len(), 2, "{batch}");
}

#[test]
fn batch_reads_are_ordered_isolated_and_do_not_leak_tokens() {
    let _serial = serial();
    let (s, repo, workspaces) = setup(1);
    let w1 = workspace_id(&workspaces[0]);
    let items = items_file(&s, "read-items", &["leaf-a"], &[w1.clone()]);
    let dispatched = dispatch_raw(&s, &repo, "req-read", &items, "sleep 60");
    assert_eq!(
        dispatched.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&dispatched.stdout),
        String::from_utf8_lossy(&dispatched.stderr)
    );
    let dispatch_json = parse_output(&dispatched);
    let batch_agent = dispatch_json["items"][0]["agent_uuid"].as_str().expect("batch agent").to_string();
    let batch_id = dispatch_json["batch_id"].as_str().expect("batch id").to_string();
    let (run_id, _terminal) = direct_run(&s, &repo);
    wait_until_for("direct run terminal output", Duration::from_secs(20), || {
        let out = torcho_run(&s, &["--json", "read", &run_id, "--tail", "4096"]);
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout)
                .ok()
                .and_then(|value| value["text"].as_str().map(|text| text.contains("batch-read-marker")))
                .unwrap_or(false)
    });

    let state_before = (core_state(&s), terminals_value(&s));
    let mut outputs =
        vec![String::from_utf8_lossy(&dispatched.stdout).into_owned(), serde_json::to_string(&dispatch_json).unwrap()];

    let get_one = torcho_ok(&s, &["--json", "get", &run_id]);
    assert!(get_one.is_object(), "{get_one}");
    assert!(get_one.get("full").is_none(), "default get stays minimal: {get_one}");
    assert_eq!(get_one["run_uuid"], run_id, "{get_one}");
    assert!(get_one["node_uuid"].as_str().is_some_and(|node| node != run_id), "{get_one}");
    assert!(get_one["agent_uuid"].as_str().is_some_and(|agent| agent != run_id && Some(agent) != get_one["node_uuid"].as_str()), "{get_one}");
    outputs.push(get_one.to_string());
    let get_full = torcho_ok(&s, &["--json", "get", &run_id, "--full"]);
    assert!(get_full["full"]["run_id"] == run_id.as_str(), "{get_full}");
    outputs.push(get_full.to_string());
    let get_many = torcho_ok(&s, &["--json", "get", &run_id, &run_id]);
    assert_eq!(get_many.as_array().unwrap().len(), 2, "{get_many}");
    assert_eq!(get_many[0], get_many[1], "{get_many}");
    outputs.push(get_many.to_string());
    let get_missing = torcho_run(&s, &["--json", "get", &run_id, "missing-run-a", "missing-run-b"]);
    assert_eq!(
        get_missing.status.code(),
        Some(3),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&get_missing.stdout),
        String::from_utf8_lossy(&get_missing.stderr)
    );
    let get_missing_err = parse_output(&get_missing);
    assert_eq!(get_missing_err["error"]["kind"], "not_found", "{get_missing_err}");
    let get_missing_text = get_missing_err.to_string();
    assert!(
        get_missing_text.contains("missing-run-a") && get_missing_text.contains("missing-run-b"),
        "{get_missing_err}"
    );

    let read_one = torcho_ok(&s, &["--json", "read", &run_id, "--tail", "4096"]);
    assert!(read_one["text"].as_str().unwrap_or("").contains("batch-read-marker"), "{read_one}");
    assert_eq!(read_one["truncated"], false, "{read_one}");
    outputs.push(read_one.to_string());
    let read_tail = torcho_ok(&s, &["--json", "read", &run_id, "--tail", "8"]);
    assert_eq!(read_tail["truncated"], true, "{read_tail}");
    assert!(read_tail["text"].as_str().unwrap_or("").len() <= 8, "{read_tail}");
    assert_eq!(read_tail["complete"], false, "{read_tail}");
    outputs.push(read_tail.to_string());
    let read_many = torcho_ok(&s, &["--json", "read", &run_id, &run_id, "--tail", "4096"]);
    assert_eq!(read_many.as_array().unwrap().len(), 2, "{read_many}");
    assert!(read_many[0]["text"].as_str().unwrap_or("").contains("batch-read-marker"), "{read_many}");
    outputs.push(read_many.to_string());
    let read_missing = torcho_run(&s, &["--json", "read", &run_id, "missing-read-a", "missing-read-b"]);
    assert_eq!(
        read_missing.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&read_missing.stdout),
        String::from_utf8_lossy(&read_missing.stderr)
    );
    let read_items = parse_output(&read_missing);
    let read_items = read_items.as_array().expect("batch read array");
    assert_eq!(read_items.len(), 3, "{read_items:?}");
    assert_eq!(read_items[0]["id"], run_id);
    assert_eq!(read_items[0]["ok"], true);
    for (item, expected_id) in [(&read_items[1], "missing-read-a"), (&read_items[2], "missing-read-b")] {
        assert_eq!(item["id"], expected_id, "{item}");
        assert_eq!(item["ok"], false, "{item}");
        assert!(item.get("text").is_none(), "{item}");
        assert_eq!(item["error"]["kind"], "not_found", "{item}");
    }

    let batch_one = torcho_ok(&s, &["--json", "get", "--batch", "req-read"]);
    assert_eq!(batch_one["request_id"], "req-read", "{batch_one}");
    assert_eq!(batch_one["batch_id"], batch_id, "{batch_one}");
    assert_eq!(batch_one["items"][0]["agent_uuid"], batch_agent, "{batch_one}");
    outputs.push(batch_one.to_string());
    let batch_repeat = torcho_ok(&s, &["--json", "get", "--batch", "req-read"]);
    assert_eq!(batch_repeat, batch_one, "repeated get --batch reads are stable");
    outputs.push(batch_repeat.to_string());
    let batch_mixed = torcho_run(&s, &["--json", "get", "--batch", "req-read", &run_id]);
    assert!(!batch_mixed.status.success(), "mixed --batch and run ids are refused");
    let batch_missing = torcho_run(&s, &["--json", "get", "--batch", "missing-batch-a"]);
    assert_eq!(
        batch_missing.status.code(),
        Some(3),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&batch_missing.stdout),
        String::from_utf8_lossy(&batch_missing.stderr)
    );
    let batch_missing_err = parse_output(&batch_missing);
    assert_eq!(batch_missing_err["error"]["kind"], "not_found", "{batch_missing_err}");

    let mut conn = s.connect();
    let graph_min_reply = conn.call(
        101,
        "graph.list",
        json!({"checkout": repo.display().to_string(), "change": "demo"}),
    );
    let graph_min = graph_min_reply["result"].clone();
    assert_eq!(graph_min["change"], "demo", "{graph_min_reply}");
    assert!(graph_min["ready"].is_number(), "{graph_min_reply}");
    assert!(graph_min["waves"].is_array(), "{graph_min_reply}");
    assert_eq!(graph_min["counts"]["ready"], graph_min["ready"], "{graph_min_reply}");
    assert!(graph_min["counts"]["out_of_scope"].is_number(), "{graph_min_reply}");
    assert!(graph_min.get("leaves").is_none(), "default graph stays minimal: {graph_min_reply}");
    outputs.push(graph_min.to_string());
    let graph_full_reply = conn.call(
        102,
        "graph.list",
        json!({"checkout": repo.display().to_string(), "changes": ["demo", "demo"], "full": true}),
    );
    let graph_full = graph_full_reply["result"].clone();
    let graph_items = graph_full.as_array().expect("multi-change graph array");
    assert_eq!(graph_items.len(), 2, "{graph_full}");
    assert_eq!(graph_items[0]["counts"]["ready"], graph_items[0]["ready"], "{graph_full}");
    assert!(graph_items[0]["counts"]["out_of_scope"].is_number(), "{graph_full}");
    assert_eq!(graph_items[0]["leaves"].as_array().unwrap().len(), 3, "{graph_full}");
    assert!(graph_items[0]["leaves"][0]["files"].is_array(), "{graph_full}");
    assert!(graph_items[0]["leaves"][0]["resources"].is_array(), "{graph_full}");
    assert!(graph_items[0]["leaves"][0]["conflict_holders"].is_array(), "{graph_full}");
    assert!(graph_items[0]["leaves"][0]["claimable_by"].is_array(), "{graph_full}");
    assert!(graph_items[0]["leaves"][0].get("out_of_scope").is_none_or(Value::is_string), "{graph_full}");
    outputs.push(graph_full.to_string());

    let preflight_one = torcho_ok(&s, &["--json", "worktree", "preflight", &w1]);
    assert!(preflight_one.get("worktree_uuid").is_none(), "{preflight_one}");
    assert!(preflight_one["handle"].as_str().is_some_and(|h| !h.is_empty()), "{preflight_one}");
    assert_eq!(preflight_one["state"], "leased", "{preflight_one}");
    assert!(!preflight_one["active_agents"].as_array().unwrap().is_empty(), "{preflight_one}");
    assert!(
        preflight_one["preflight"].as_array().unwrap().iter().any(|gate| {
            gate["name"] == "occupancy"
                && gate["fact"].as_str().is_some_and(|f| f.contains(&w1) && f.contains(batch_agent.as_str()))
        }),
        "{preflight_one}"
    );
    outputs.push(preflight_one.to_string());
    let preflight_many = torcho_ok(&s, &["--json", "worktree", "preflight", &w1, &w1]);
    assert_eq!(preflight_many.as_array().unwrap().len(), 2, "{preflight_many}");
    assert_eq!(preflight_many[0], preflight_many[1], "{preflight_many}");
    outputs.push(preflight_many.to_string());
    let preflight_missing =
        torcho_run(&s, &["--json", "worktree", "preflight", &w1, "missing-worktree-a", "missing-worktree-b"]);
    assert_eq!(
        preflight_missing.status.code(),
        Some(3),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&preflight_missing.stdout),
        String::from_utf8_lossy(&preflight_missing.stderr)
    );
    let preflight_missing_err = parse_output(&preflight_missing);
    let preflight_missing_text = preflight_missing_err.to_string();
    assert!(
        preflight_missing_text.contains("missing-worktree-a") && preflight_missing_text.contains("missing-worktree-b"),
        "{preflight_missing_err}"
    );

    assert_eq!(
        (core_state(&s), terminals_value(&s)),
        state_before,
        "batch reads must not mutate core state or terminals"
    );
    assert!(state_json(&s, "workspaces.json").is_null(), "legacy workspaces.json must not be created");
    for output in &outputs {
        assert!(!output.contains(COORDINATOR), "read output leaked coordinator token: {output}");
        for secret_key in [
            "coordinator_token",
            "TORCHO_COORDINATOR_TOKEN",
            "TORCHO_LEASE_TOKEN",
            "capability_token",
            "capability_digest",
        ] {
            assert!(!output.contains(secret_key), "read output leaked {secret_key}: {output}");
        }
    }
    let state_text =
        std::fs::read_to_string(s.root.join("state/herdr-core/test/orchestration/core-state.json")).unwrap_or_default();
    assert!(!state_text.contains(COORDINATOR), "core-state must not contain coordinator token");

    let other = session_stopped();
    start(&other);
    for args in [
        vec!["--json", "get", "--batch", "req-read"],
        vec!["--json", "worktree", "preflight", &w1],
        vec!["--json", "get", &run_id],
    ] {
        let out = torcho_run(&other, &args);
        assert_eq!(
            out.status.code(),
            Some(3),
            "isolated session must not read {args:?}: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        let error = parse_output(&out);
        assert_eq!(error["error"]["kind"], "not_found", "{args:?}: {error}");
        let text = error.to_string();
        assert!(
            !text.contains(&batch_id) && !text.contains(&batch_agent),
            "isolated error leaked foreign state: {text}"
        );
    }
    let read_out = torcho_run(&other, &["--json", "read", &run_id, "--tail", "64"]);
    assert_eq!(
        read_out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&read_out.stdout),
        String::from_utf8_lossy(&read_out.stderr)
    );
    let read_item = parse_output(&read_out);
    assert_eq!(read_item["id"], run_id, "{read_item}");
    assert_eq!(read_item["ok"], false, "{read_item}");
    assert!(read_item.get("text").is_none(), "{read_item}");
    assert_eq!(read_item["error"]["kind"], "not_found", "{read_item}");
    let read_text = read_item.to_string();
    assert!(
        !read_text.contains(&batch_id) && !read_text.contains(&batch_agent),
        "isolated error leaked foreign state: {read_text}"
    );
}

#[test]
fn batch_nodes_record_code_writers_only_for_writing_roles() {
    let _serial = serial();
    let (s, repo, workspaces) = setup(2);
    let w1 = workspace_id(&workspaces[0]);
    let w2 = workspace_id(&workspaces[1]);
    let items = s.root.join("writers-items.json");
    let rows = vec![
        json!({
            "task": {"source": "openspec", "change": "demo", "org_id": "leaf-a"},
            "overrides": {"worktree_uuid": w1, "role": "reviewer"},
        }),
        json!({
            "task": {"source": "openspec", "change": "demo", "org_id": "leaf-b"},
            "overrides": {"worktree_uuid": w2, "role": "executor"},
        }),
    ];
    std::fs::write(&items, serde_json::to_vec_pretty(&rows).unwrap()).unwrap();
    let out = dispatch_raw(&s, &repo, "req-writers", &items, "sleep 60");
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let json = parse_output(&out);
    assert_eq!(json["outcome"], "committed", "{json}");
    assert_eq!(json["status"], "started", "{json}");
    let state = core_state(&s);
    let nodes = state["nodes"].clone();
    for item in json["items"].as_array().expect("items") {
        let leaf = item["task"]["org_id"].as_str().expect("leaf id");
        let node = &nodes[item["node_uuid"].as_str().expect("node uuid")];
        let writers: Vec<&str> = node["code_writers"]
            .as_array()
            .map(|set| set.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let expected: Vec<&str> =
            if leaf == "leaf-b" { vec![item["agent_uuid"].as_str().expect("agent uuid")] } else { Vec::new() };
        assert_eq!(writers, expected, "leaf {leaf} code writers: {node}");
    }
}

#[test]
fn pre_commit_refusals_cover_duplicate_shared_worktree_scope_cross_repo_and_allow_retry() {
    let _serial = serial();
    let (s, repo, workspaces) = setup(2);
    let w1 = workspace_id(&workspaces[0]);
    let w2 = workspace_id(&workspaces[1]);
    let other_repo = batch_repo(&s.root.join("other"));
    let other_ws = workspace_create(&s, &other_repo.display().to_string(), "otherw1", "batch/otherw1", "HEAD");
    let w_other = workspace_id(&other_ws);
    let repo_s = repo.display().to_string();

    let dup_items = items_file(&s, "dup-items", &["leaf-a", "leaf-a"], &[w1.clone(), w2.clone()]);
    let shared_wt_items = items_file(&s, "shared-wt-items", &["leaf-a", "leaf-b"], &[w1.clone(), w1.clone()]);
    let valid_items = items_file(&s, "valid-retry-items", &["leaf-a", "leaf-b"], &[w1.clone(), w2.clone()]);
    let cross_repo_items = items_file(&s, "cross-repo-items", &["leaf-a", "leaf-b"], &[w1, w_other]);
    let narrow_scope = json!({"change": "demo", "leaf_id": "leaf-a"}).to_string();

    let state_before = (core_state(&s), terminals_value(&s), live_terminals(&s));
    let refusals = [
        ("duplicate", dispatch_raw(&s, &repo, "req-retryable", &dup_items, "sleep 60")),
        ("shared_worktree", dispatch_raw(&s, &repo, "req-retryable", &shared_wt_items, "sleep 60")),
        (
            "out_of_scope",
            torcho_run(
                &s,
                &[
                    "--json",
                    "dispatch",
                    &repo_s,
                    "req-retryable",
                    "--input-file",
                    &valid_items.display().to_string(),
                    "--scope",
                    &narrow_scope,
                    "--default-program",
                    "sleep 60",
                ],
            ),
        ),
        ("cross_repo", dispatch_raw(&s, &repo, "req-retryable", &cross_repo_items, "sleep 60")),
    ];
    for (label, out) in refusals {
        assert_eq!(
            out.status.code(),
            Some(12),
            "{label}: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(out.stdout.is_empty(), "{label} refusal writes JSON to stderr");
        let error = parse_output(&out);
        assert_eq!(error["status"], "refused", "{label}: {error}");
        assert_eq!(error["request_id"], "req-retryable", "{label}: {error}");
    }
    assert_eq!(
        (core_state(&s), terminals_value(&s), live_terminals(&s)),
        state_before,
        "all pre-commit refusals must leave zero entities, records, or terminals"
    );
    let not_found = torcho_run(&s, &["--json", "get", "--batch", "req-retryable"]);
    assert_eq!(not_found.status.code(), Some(3), "refusals leave no batch record");

    let retried = dispatch_raw(&s, &repo, "req-retryable", &valid_items, "sleep 60");
    assert_eq!(
        retried.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&retried.stdout),
        String::from_utf8_lossy(&retried.stderr)
    );
    let retried_json = parse_output(&retried);
    assert_eq!(retried_json["outcome"], "committed", "{retried_json}");
    assert_eq!(retried_json["status"], "started", "{retried_json}");
    assert_eq!(retried_json["items"].as_array().unwrap().len(), 2, "{retried_json}");
    assert_eq!(live_terminals(&s), state_before.2 + 2, "retry starts both items");
}
