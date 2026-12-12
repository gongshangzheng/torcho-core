//! Delegate end to end over a real core and holder (child 5 leaf 2): the
//! handler's terminal start needs a real holder, which only the shipped
//! binary can spawn; lib tests run from the test binary. This file is the
//! one scope deviation leaf 2 reports: a new integration test file instead
//! of a lib test module, for exactly that reason.

mod common;

use common::Session;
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

/// Put `openspec` and the node it runs on symlinks on a non-HOME prefix of
/// the test process PATH before the Session is created, so the daemon
/// (started with the isolated PATH, which drops HOME dirs containing hc)
/// finds the same working pair the test shell finds. Created once for the
/// binary; both tests share it.
fn openspec_prefix() -> PathBuf {
    static PREFIX: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    swap_homebrew_node(&find_node());
    PREFIX
        .get_or_init(|| {
            let bin = PathBuf::from(format!("/var/tmp/hc-delegate-bin-{}", std::process::id()));
            std::fs::create_dir_all(&bin).expect("bin dir");
            let link = |name: &str, target: &Path| {
                let link = bin.join(name);
                let _ = std::fs::remove_file(&link);
                #[cfg(unix)]
                std::os::unix::fs::symlink(target, &link).expect("tool symlink");
            };
            link("openspec", &find_openspec());
            for dir in std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()) {
                let node = dir.join("node");
                if node.exists() {
                    link("node", &node);
                    break;
                }
            }
            let original = std::env::var("PATH").unwrap_or_default();
            // SAFETY: set once, before any Session in this binary starts a
            // daemon; the value only prepends the shared prefix above.
            unsafe { std::env::set_var("PATH", format!("{}:{original}", bin.display())) };
            bin
        })
        .clone()
}

/// The daemon's PATH reaches /opt/homebrew/bin before the test prefix on
/// this host, and that host's homebrew node is broken (a missing simdjson
/// dylib). Point its node symlink at the working node for the test binary's
/// lifetime, refcounted across the parallel tests, restored on last release.
fn node_guard() -> &'static std::sync::Mutex<(Option<PathBuf>, usize)> {
    static GUARD: std::sync::OnceLock<std::sync::Mutex<(Option<PathBuf>, usize)>> = std::sync::OnceLock::new();
    GUARD.get_or_init(|| std::sync::Mutex::new((None, 0)))
}

fn find_node() -> PathBuf {
    for dir in std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default()) {
        let node = dir.join("node");
        if node.exists() {
            return node;
        }
    }
    panic!("node not found on PATH");
}

fn swap_homebrew_node(working: &Path) {
    let link = PathBuf::from("/opt/homebrew/bin/node");
    let Ok(mut guard) = node_guard().lock() else { return };
    if guard.1 == 0 {
        guard.0 = std::fs::read_link(&link).ok();
        let _ = std::fs::remove_file(&link);
        #[cfg(unix)]
        {
            let _ = std::os::unix::fs::symlink(working, &link);
        }
    }
    guard.1 += 1;
}

fn release_homebrew_node() {
    let Ok(mut guard) = node_guard().lock() else { return };
    guard.1 = guard.1.saturating_sub(1);
    if guard.1 == 0 {
        let link = PathBuf::from("/opt/homebrew/bin/node");
        let _ = std::fs::remove_file(&link);
        if let Some(original) = guard.0.take() {
            #[cfg(unix)]
            {
                let _ = std::os::unix::fs::symlink(original, &link);
            }
        }
    }
}

struct NodeGuard;

impl Drop for NodeGuard {
    fn drop(&mut self) {}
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
        "role": "coordinator",
        "program": program,
    })
}

#[test]
fn delegate_creates_an_executing_run_with_a_bound_write_lease() {
    let bin = openspec_prefix();
    let _node_guard = NodeGuard;
    let s = Session::new();
    let status = s.json(&["server", "status"]);
    assert_eq!(status["orch_active_runs"], 0, "counters present but zero: {status}");
    let repo = scratch_repo(&s.root);
    let mut conn = s.connect();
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

    let killed = conn.call(4, "run.kill", json!({"run_id": run_id, "attempt": 1, "role": "coordinator"}));
    assert!(killed.get("result").is_some(), "kill reply: {killed}");
    drop(conn);
    let _ = std::fs::remove_dir_all(&bin);
}

#[test]
fn a_failed_terminal_start_parks_naming_the_step() {
    let bin = openspec_prefix();
    let _node_guard = NodeGuard;
    let s = Session::new();
    let _ = s.json(&["server", "status"]);
    let repo = scratch_repo(&s.root);
    let mut conn = s.connect();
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
    release_homebrew_node();
    let _ = std::fs::remove_dir_all(&bin);
}
