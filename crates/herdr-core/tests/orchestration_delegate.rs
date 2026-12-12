//! Delegate end to end over a real core and holder (child 5 leaf 2): the
//! handler's terminal start needs a real holder, which only the shipped
//! binary can spawn; lib tests run from the test binary. This file is the
//! one scope deviation leaf 2 reports: a new integration test file instead
//! of a lib test module, for exactly that reason.

mod common;

use common::Session;
use common::orchestration::{COORDINATOR, session};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Command;

fn find_openspec() -> PathBuf {
    if let Ok(path) = std::env::var("OPENSPEC") {
        return PathBuf::from(path);
    }
    for dir in std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()) {
        let candidate = dir.join("openspec");
        if candidate.exists() {
            return candidate;
        }
    }
    panic!("openspec CLI not found on PATH; the delegate graph read needs it");
}

/// The node the test shell finds first, or the `HC_TEST_NODE` override.
/// Nothing outside the repository is ever modified to make a node work:
/// a broken node on this host is reported and the tests skip loudly.
fn node_candidate() -> Option<PathBuf> {
    if let Ok(path) = std::env::var("HC_TEST_NODE") {
        let candidate = PathBuf::from(path);
        return candidate.exists().then_some(candidate);
    }
    for dir in std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()) {
        let node = dir.join("node");
        if node.exists() {
            return Some(node);
        }
    }
    None
}

fn node_works(node: &Path) -> bool {
    Command::new(node)
        .arg("--version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
}

/// Symlink openspec and a working node into a scratch prefix on the test
/// process PATH, so the daemon (started with the isolated PATH, which drops
/// HOME dirs containing hc) finds the same pair. Returns None when no
/// working node exists; callers skip loudly rather than patch the host.
fn openspec_prefix() -> Option<PathBuf> {
    static PREFIX: std::sync::OnceLock<Option<PathBuf>> = std::sync::OnceLock::new();
    PREFIX
        .get_or_init(|| {
            let node = node_candidate().filter(|n| node_works(n))?;
            let bin = PathBuf::from(format!("/var/tmp/hc-delegate-bin-{}", std::process::id()));
            std::fs::create_dir_all(&bin).ok()?;
            let link = |name: &str, target: &Path| {
                let link = bin.join(name);
                let _ = std::fs::remove_file(&link);
                #[cfg(unix)]
                std::os::unix::fs::symlink(target, &link).ok()?;
                Some(())
            };
            link("openspec", &find_openspec())?;
            link("node", &node)?;
            // This host's launchd cannot hand a holder its detach connection
            // (the same failure m0's run test hits here). With an SSH mark
            // the core and holder start directly, as a remote launch does.
            unsafe { std::env::set_var("SSH_CONNECTION", "127.0.0.1 40000 127.0.0.1 22") };
            let original = std::env::var("PATH").unwrap_or_default();
            // SAFETY: set once, before any Session in this binary starts a
            // daemon; the value only prepends the shared prefix above.
            unsafe { std::env::set_var("PATH", format!("{}:{original}", bin.display())) };
            Some(bin)
        })
        .clone()
}

fn skip_reason(reason: &str) {
    eprintln!(
        "SKIP orchestration_delegate: {reason}\n         run these tests on a quiet host with a working holder, with a working node          (set HC_TEST_NODE=<node> if PATH's node is broken):\n         cargo test --locked -p herdr-core --test orchestration_delegate -- --ignored"
    );
}

/// The two host conditions every test in this file needs, checked up front
/// so an unmet condition names itself instead of failing as a timeout.
fn host_ready(s: &Session) -> Result<(), String> {
    let load = Command::new("sysctl").args(["-n", "vm.loadavg"]).output().map_err(|e| e.to_string())?;
    let cpus = Command::new("sysctl").args(["-n", "hw.ncpu"]).output().map_err(|e| e.to_string())?;
    let load1: f64 = String::from_utf8_lossy(&load.stdout)
        .trim()
        .trim_matches(|c| c == '{' || c == '}')
        .split_whitespace()
        .next()
        .and_then(|v| v.parse().ok())
        .ok_or_else(|| "cannot read load average".to_string())?;
    let cpus: f64 =
        String::from_utf8_lossy(&cpus.stdout).trim().parse().map_err(|_| "cannot read CPU count".to_string())?;
    if cpus > 0.0 && load1 / cpus >= 1.0 {
        return Err(format!("host load {load1} on {cpus} CPUs is at the admission ceiling (1.0 per CPU)"));
    }
    let probe = s.cmd().args(["run", "--bg", "--name", "hc-probe", "sh", "-c", "true"]).output();
    match probe {
        Ok(out) if out.status.success() => {
            let _ = s.cmd().args(["kill", "hc-probe"]).output();
            Ok(())
        }
        Ok(out) => Err(format!(
            "a holder cannot start a terminal here (probe exit {}): {}",
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        )),
        Err(e) => Err(format!("holder probe did not run: {e}")),
    }
}

/// A connection whose reads wait as long as a delegate may take on a loaded
/// host (workspace git, openspec graph reads, terminal start).
fn long_conn(s: &Session) -> common::Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(std::time::Duration::from_secs(300))).expect("read timeout");
    common::Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

fn scratch_repo(root: &Path) -> PathBuf {
    let repo = root.join("repo");
    std::fs::create_dir_all(&repo).expect("repo dir");
    let run = |args: &[&str]| {
        let status = Command::new("git").args(args).current_dir(&repo).status().expect("git runs");
        assert!(status.success(), "git {args:?}");
    };
    run(&["init", "-q", "-b", "main", "."]);
    run(&["config", "user.email", "t@t.t"]);
    run(&["config", "user.name", "t"]);
    std::fs::write(repo.join("f.txt"), "hi\n").expect("file");
    run(&["add", "."]);
    run(&["commit", "-qm", "init"]);
    let change = repo.join("openspec/changes/demo");
    std::fs::create_dir_all(change.join("specs/demo")).expect("change dirs");
    std::fs::write(change.join(".openspec.yaml"), "schema: spec-driven-org\ncreated: 2026-12-12\n").expect("yaml");
    std::fs::write(change.join("proposal.org"), "#+TITLE: Proposal\n\n* Why\n\nBecause tests need it.\n")
        .expect("proposal");
    std::fs::write(change.join("design.org"), "#+TITLE: Design\n\nIt works.\n").expect("design");
    std::fs::write(
        change.join("specs/demo/spec.org"),
        "#+TITLE: Spec Delta\n\n* Purpose\n\nDemo capability for tests.\n\n* ADDED Requirements\n\n** Requirement: Demo works\nThe system SHALL work.\n\n*** Scenario: It works\n- *WHEN* asked\n- *THEN* it works\n",
    )
    .expect("spec");
    std::fs::write(
        change.join("tasks.org"),
        "#+TITLE: Tasks\n#+STARTUP: num\n#+OPENSPEC_TASK_MODEL: leaf-v1\n#+TODO: TODO DOING WAITING | DONE CANCELLED ABORTED\n\n* TODO Demo parent\n:PROPERTIES:\n:ID: 11111111-1111-4111-8111-111111111111\n:END:\nParent.\n** TODO Demo leaf\n:PROPERTIES:\n:ID: 22222222-2222-4222-8222-222222222222\n:END:\nDo the thing.\n",
    )
    .expect("tasks");
    repo
}

/// Admission refuses while host load is at the ceiling; the plan held the
/// leaf before any record existed, so retrying the same call is safe.
fn delegate_call(conn: &mut common::Conn, id: &mut u64, params: Value) -> Value {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(600);
    loop {
        *id += 1;
        let reply = conn.call(*id, "run.delegate", params.clone());
        let held = reply["error"]["data"]["kind"].as_str() == Some("leaf_held");
        if !held {
            return reply;
        }
        assert!(std::time::Instant::now() < deadline, "admission still held at load ceiling after 600s: {reply}");
        std::thread::sleep(std::time::Duration::from_secs(2));
    }
}

fn delegate_params(repo: &Path, program: Value) -> Value {
    json!({
        "checkout": repo.display().to_string(),
        "change": "demo",
        "leaf_id": "22222222-2222-4222-8222-222222222222",
        "coordinator_token": COORDINATOR,
        "program": program,
    })
}

#[test]
#[ignore = "needs a quiet host and a working holder: admission refuses above load 1.0 per CPU and this host launches holders through launchd, which fails here (same failure m0 run hits)"]
fn delegate_creates_an_executing_run_with_a_bound_write_lease() {
    let Some(bin) = openspec_prefix() else {
        skip_reason(
            "no working node found (set HC_TEST_NODE to a working node; this host's homebrew node is broken, and tests never patch it)",
        );
        return;
    };
    let s = session();
    if let Err(reason) = host_ready(&s) {
        skip_reason(&reason);
        return;
    }
    let status = s.json(&["server", "status"]);
    assert_eq!(status["orch_active_runs"], 0, "counters present but zero: {status}");
    let repo = scratch_repo(&s.root);
    let mut conn = long_conn(&s);
    let mut next_id = 0;
    let reply = delegate_call(&mut conn, &mut next_id, delegate_params(&repo, json!(["sh", "-c", "sleep 30"])));
    let result = reply.get("result").unwrap_or_else(|| panic!("delegate reply: {reply}"));
    assert_eq!(result["run"]["state"], "executing", "{result}");
    assert_eq!(result["run"]["leaf"], "22222222-2222-4222-8222-222222222222");
    let run_id = result["run"]["run_id"].as_str().expect("run id").to_string();
    assert!(result["terminal"].as_str().is_some_and(|t| !t.is_empty()));
    assert!(result["workspace_id"].as_str().is_some_and(|w| !w.is_empty()));
    assert!(result["lease_id"].as_str().is_some_and(|l| !l.is_empty()));

    let got = conn.call(2, "run.get", json!({"run_id": run_id, "attempt": 1}));
    assert_eq!(got["result"]["state"], "executing", "{got}");
    let leases = conn.call(3, "lease.list", json!({}));
    let leases = leases["result"]["leases"].as_array().expect("leases list");
    assert_eq!(leases.len(), 1, "{leases:?}");
    assert_eq!(leases[0]["lease_id"], result["lease_id"]);
    assert_eq!(leases[0]["capability_digest"].as_str().map(str::len), Some(64), "digest stored, token never returned");
    assert!(leases[0].get("token").is_none());

    let killed = conn.call(4, "run.kill", json!({"run_id": run_id, "attempt": 1, "coordinator_token": COORDINATOR}));
    assert!(killed.get("result").is_some(), "kill reply: {killed}");
    drop(conn);
    let _ = std::fs::remove_dir_all(&bin);
}

#[test]
#[ignore = "needs a quiet host and a working holder: admission refuses above load 1.0 per CPU and this host launches holders through launchd, which fails here (same failure m0 run hits)"]
fn a_failed_terminal_start_parks_naming_the_step() {
    let Some(bin) = openspec_prefix() else {
        skip_reason(
            "no working node found (set HC_TEST_NODE to a working node; this host's homebrew node is broken, and tests never patch it)",
        );
        return;
    };
    let s = session();
    if let Err(reason) = host_ready(&s) {
        skip_reason(&reason);
        return;
    }
    let _ = s.json(&["server", "status"]);
    let repo = scratch_repo(&s.root);
    let mut conn = long_conn(&s);
    let mut next_id = 0;
    let reply = delegate_call(&mut conn, &mut next_id, delegate_params(&repo, json!(["/nonexistent-program-xyz"])));
    let err = reply.get("error").unwrap_or_else(|| panic!("delegate should fail: {reply}"));
    assert_eq!(err["kind"], "spawn_failed", "{err}");
    let listed = conn.call(2, "run.list", json!({}));
    let runs = listed["result"]["runs"].as_array().expect("runs list");
    assert_eq!(runs.len(), 1, "{runs:?}");
    assert_eq!(runs[0]["state"], "blocked", "{runs:?}");
    let park = &runs[0]["park_reason"];
    assert!(park["detail"].as_str().is_some_and(|d| d.contains("terminal start")), "park names the step: {park}");
    drop(conn);
    let _ = std::fs::remove_dir_all(&bin);
}

#[test]
#[ignore = "needs a quiet host and a working holder: admission refuses above load 1.0 per CPU and this host launches holders through launchd, which fails here (same failure m0 run hits)"]
fn the_kill_guard_refuses_an_active_run_and_force_parks_it() {
    let Some(bin) = openspec_prefix() else {
        skip_reason(
            "no working node found (set HC_TEST_NODE to a working node; this host's homebrew node is broken, and tests never patch it)",
        );
        return;
    };
    let s = session();
    if let Err(reason) = host_ready(&s) {
        skip_reason(&reason);
        return;
    }
    let _ = s.json(&["server", "status"]);
    let repo = scratch_repo(&s.root);
    let mut conn = long_conn(&s);
    let mut next_id = 0;
    let reply = delegate_call(&mut conn, &mut next_id, delegate_params(&repo, json!(["sh", "-c", "sleep 60"])));
    let result = reply.get("result").unwrap_or_else(|| panic!("delegate reply: {reply}"));
    let run_id = result["run"]["run_id"].as_str().expect("run id").to_string();
    let terminal = result["terminal"].as_str().expect("terminal").to_string();

    let refused = conn.call(100, "terminal.kill", json!({"terminal": terminal}));
    assert_eq!(refused["error"]["data"]["kind"], "run_bound", "{refused}");
    assert!(refused["error"]["message"].as_str().is_some_and(|m| m.contains(&run_id)), "{refused}");
    assert!(
        refused["error"]["data"]["hint"].as_str().is_some_and(|h| h.contains("torcho kill")),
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
        if state == "blocked" || state == "needs_human" {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "run did not park after the forced kill: {got}");
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
    let got = conn.call(104, "run.get", json!({"run_id": run_id, "attempt": 1}));
    let detail = got["result"]["park_reason"]["detail"].as_str().unwrap_or_default();
    assert!(
        detail.contains("holder_lost") || detail.contains("exit") || detail.contains("unknown"),
        "the park names the unknown exit fact: {detail}"
    );
    drop(conn);
    let _ = std::fs::remove_dir_all(&bin);
}

#[test]
fn a_document_subscriber_sees_the_board_without_terminal_events() {
    let s = session();
    let _ = s.json(&["server", "status"]);
    let repo = scratch_repo(&s.root);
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
