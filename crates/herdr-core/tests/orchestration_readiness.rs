#![cfg(unix)]

mod common;

use common::orchestration::{
    COORDINATOR, LEAF_ID, attach_tspec_bin, prepend_path, scratch_repo_with_tspec, session,
    session_stopped, session_without_worktree_root, start, torcho_bin,
};
use serde_json::{Value, json};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::time::{Duration, Instant};

fn find_exe(name: &str) -> PathBuf {
    std::env::split_paths(&std::env::var_os("PATH").unwrap_or_default())
        .map(|d| d.join(name))
        .find(|p| p.exists())
        .unwrap_or_else(|| panic!("{name} not found on PATH"))
}

fn write_script(path: &std::path::Path, body: &str) {
    std::fs::write(path, body).unwrap();
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
}

#[test]
fn slow_orchestration_subprocess_does_not_block_plain_queries() {
    let mut s = session_stopped();
    let slow_bin = s.root.join("slow-bin");
    std::fs::create_dir_all(&slow_bin).unwrap();
    let real_tspec = std::env::var_os("TSPEC").map(PathBuf::from).unwrap_or_else(|| find_exe("tspec"));
    let real_node = std::env::var_os("HC_TEST_NODE").map(PathBuf::from).unwrap_or_else(|| find_exe("node"));
    std::os::unix::fs::symlink(&real_node, slow_bin.join("node")).unwrap();
    write_script(
        &slow_bin.join("tspec"),
        &format!("#!/bin/sh\nsleep 2\nexec '{}' \"$@\"\n", real_tspec.display()),
    );
    prepend_path(&mut s, &slow_bin);
    start(&s);

    let repo = scratch_repo_with_tspec(&s.root);
    let socket = s.socket();
    let repo_str = repo.display().to_string();
    let slow_call = std::thread::spawn(move || {
        let stream = std::os::unix::net::UnixStream::connect(&socket).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        let mut conn = common::Conn { reader: std::io::BufReader::new(stream.try_clone().unwrap()), writer: stream };
        let t0 = Instant::now();
        let reply = conn.call(1, "graph.list", json!({"checkout": repo_str, "change": "demo"}));
        (reply, t0.elapsed())
    });

    std::thread::sleep(Duration::from_millis(250));
    let t_fast = Instant::now();
    let status = s.connect().call(2, "server.status", json!({}));
    let list = s.connect().call(3, "terminal.list", json!({}));
    let fast_elapsed = t_fast.elapsed();

    assert!(status.get("result").is_some(), "server.status failed: {status}");
    assert!(list.get("result").is_some(), "terminal.list failed: {list}");
    assert!(
        fast_elapsed < Duration::from_millis(1200),
        "plain RPCs stalled behind slow tspec subprocess: {fast_elapsed:?}"
    );

    let (graph_reply, graph_elapsed) = slow_call.join().unwrap();
    assert!(graph_reply.get("result").is_some(), "graph.list failed: {graph_reply}");
    assert!(
        graph_elapsed >= Duration::from_millis(1800),
        "expected slow tspec wrapper to run >=1.8s, got {graph_elapsed:?}"
    );
}

#[test]
fn plain_terminal_finish_writes_no_orchestration_files_or_board() {
    let s = session();
    let orch_dir = s.root.join("state/herdr-core/test/orchestration");
    let runs_file = orch_dir.join("runs.json");
    let reports_dir = orch_dir.join("reports");
    let before_board = s.connect().call(1, "doc.get", json!({"name": "torcho.board"}));

    let reply =
        s.connect().call(2, "terminal.run", json!({"argv": ["sh", "-c", "echo plain-terminal-output"], "wait": true}));
    assert!(reply.get("result").is_some(), "plain terminal.run failed: {reply}");
    std::thread::sleep(Duration::from_millis(150));

    assert!(!runs_file.exists(), "plain terminal finish must not create runs.json");
    assert!(!reports_dir.exists(), "plain terminal finish must not create reports dir");
    let after_board = s.connect().call(3, "doc.get", json!({"name": "torcho.board"}));
    assert_eq!(after_board["result"], before_board["result"], "plain terminal finish must not publish torcho.board");
}

#[test]
fn unconfigured_worktree_root_and_out_of_root_paths_refuse_fail_closed() {
    let s = session_without_worktree_root();
    let repo = scratch_repo_with_tspec(&s.root);

    let ws_err = s.connect().call(
        1,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "w1",
            "branch": "topic/w1",
            "base": "HEAD",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(ws_err["error"]["data"]["kind"], "worktree_root_unconfigured", "{ws_err}");

    let del_err = s.connect().call(
        2,
        "run.delegate",
        json!({
            "checkout": repo.display().to_string(),
            "change": "demo",
            "leaf_id": LEAF_ID,
            "coordinator_token": COORDINATOR,
            "program": ["true"],
        }),
    );
    assert_eq!(del_err["error"]["data"]["kind"], "worktree_root_unconfigured", "{del_err}");

    assert!(s.connect().call(3, "server.status", json!({})).get("result").is_some());
    assert!(s.connect().call(4, "terminal.list", json!({})).get("result").is_some());
    assert!(s.connect().call(5, "workspace.list", json!({})).get("result").is_some());

    let s2 = session();
    let repo2 = scratch_repo_with_tspec(&s2.root);
    let outside = s2.root.join("outside-root");
    let out_err = s2.connect().call(
        7,
        "workspace.create",
        json!({
            "checkout": repo2.display().to_string(),
            "name": "escape",
            "branch": "topic/escape",
            "base": "HEAD",
            "root": outside.display().to_string(),
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(out_err.get("error").is_some(), "out-of-root path must be refused: {out_err}");
    assert!(!outside.exists(), "out-of-root directory must not be created");
}

#[test]
fn corrupted_workspaces_json_fails_closed_without_bad_rename_and_surfaces_in_doctor() {
    let s = session_stopped();
    let orch_dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&orch_dir).unwrap();
    let ws_file = orch_dir.join("workspaces.json");
    let bad_bytes = b"{corrupt-workspaces-json";
    std::fs::write(&ws_file, bad_bytes).unwrap();
    start(&s);

    assert_eq!(std::fs::read(&ws_file).unwrap(), bad_bytes, "corrupt workspaces.json must stay intact");
    assert!(!orch_dir.join("workspaces.json.bad").exists(), "must not rename corrupt workspaces.json to .bad");

    let status = s.json(&["server", "status"]);
    assert_eq!(status["torcho_startup_reconciled"], false, "{status}");
    for old in ["orch_startup_reconciled", "orch_unreadable_tables"] {
        assert!(status.get(old).is_none(), "old status field {old} must be absent: {status}");
    }
    let unreadable = status["torcho_unreadable_tables"].as_array().expect("unreadable tables");
    assert!(
        unreadable.iter().any(|v| v.as_str().is_some_and(|s| s.contains("workspaces.json"))),
        "status must name workspaces.json: {status}"
    );

    let repo = scratch_repo_with_tspec(&s.root);
    let ws_err = s.connect().call(
        1,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "w1",
            "branch": "topic/w1",
            "base": "HEAD",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(ws_err["error"]["data"]["kind"], "unavailable", "{ws_err}");

    let graph_err =
        s.connect().call(2, "graph.list", json!({"checkout": repo.display().to_string(), "change": "demo"}));
    assert_eq!(graph_err["error"]["data"]["kind"], "startup_reconcile_pending", "{graph_err}");

    let del_err = s.connect().call(
        3,
        "run.delegate",
        json!({
            "checkout": repo.display().to_string(),
            "change": "demo",
            "leaf_id": LEAF_ID,
            "coordinator_token": COORDINATOR,
            "program": ["true"],
        }),
    );
    assert_eq!(del_err["error"]["data"]["kind"], "startup_reconcile_pending", "{del_err}");

    let doctor_out = s.program(torcho_bin()).args(["doctor", "--json"]).output().unwrap();
    assert!(doctor_out.status.success(), "torcho doctor failed: {}", String::from_utf8_lossy(&doctor_out.stderr));
    let doctor: Value = serde_json::from_slice(&doctor_out.stdout).unwrap();
    assert_eq!(doctor["startup_reconciled"], false, "{doctor}");
    assert!(doctor["startup_error"].as_str().is_some_and(|e| !e.is_empty()), "{doctor}");
    assert!(
        doctor["unreadable_tables"]
            .as_array()
            .is_some_and(|a| a.iter().any(|v| v.as_str().is_some_and(|s| s.contains("workspaces.json")))),
        "{doctor}"
    );
    assert_eq!(std::fs::read(&ws_file).unwrap(), bad_bytes, "corrupt workspaces.json must never be overwritten");
}

#[test]
fn torn_tail_in_recovery_audit_raises_startup_barrier() {
    let s = session_stopped();
    let orch_dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&orch_dir).unwrap();
    let audit_file = herdr_core::orchestration::audit::FILE;
    std::fs::write(orch_dir.join(audit_file), r#"{"event":"barrier_cleared","operation_id":"op-torn""#).unwrap();
    start(&s);

    let barrier_file = orch_dir.join(".recovery-barrier.json");
    assert!(barrier_file.exists(), "startup must raise .recovery-barrier.json");
    let barrier_text = std::fs::read_to_string(&barrier_file).unwrap();
    assert!(barrier_text.contains(audit_file), "barrier must name {audit_file}: {barrier_text}");

    let doctor_out = s.program(torcho_bin()).args(["doctor", "--json"]).output().unwrap();
    assert!(doctor_out.status.success(), "{}", String::from_utf8_lossy(&doctor_out.stderr));
    let doctor: Value = serde_json::from_slice(&doctor_out.stdout).unwrap();
    assert_eq!(doctor["barrier"]["present"], true, "{doctor}");
    assert_eq!(doctor["startup_reconciled"], false, "{doctor}");

    let repo = scratch_repo_with_tspec(&s.root);
    let graph_err =
        s.connect().call(1, "graph.list", json!({"checkout": repo.display().to_string(), "change": "demo"}));
    assert_eq!(graph_err["error"]["data"]["kind"], "startup_reconcile_pending", "{graph_err}");
}

#[test]
fn admitted_run_flushes_durably_before_worktree_creation_and_concurrent_delegates_serialize() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and working node required");
    let probe_bin = s.root.join("probe-bin");
    std::fs::create_dir_all(&probe_bin).unwrap();
    let real_git = find_exe("git");
    let state_file = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let marker = s.root.join("admitted-seen-before-worktree");
    write_script(
        &probe_bin.join("git"),
        &format!(
            "#!/bin/sh\ncase \"$*\" in\n  *\"worktree add\"*)\n    if [ -f '{}' ] && grep -q '{}' '{}'; then\n      echo seen > '{}'\n    fi\n    ;;\nesac\nexec '{}' \"$@\"\n",
            state_file.display(),
            LEAF_ID,
            state_file.display(),
            marker.display(),
            real_git.display(),
        ),
    );
    prepend_path(&mut s, &probe_bin);
    start(&s);

    let repo = scratch_repo_with_tspec(&s.root);
    let params = json!({
        "checkout": repo.display().to_string(),
        "change": "demo",
        "leaf_id": LEAF_ID,
        "coordinator_token": COORDINATOR,
        "program": ["sh", "-c", "sleep 30"],
    });

    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let mut handles = Vec::new();
    for idx in 0..2_u64 {
        let socket = s.socket();
        let params = params.clone();
        let barrier = barrier.clone();
        handles.push(std::thread::spawn(move || {
            let stream = std::os::unix::net::UnixStream::connect(&socket).unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(60))).unwrap();
            let mut conn =
                common::Conn { reader: std::io::BufReader::new(stream.try_clone().unwrap()), writer: stream };
            barrier.wait();
            conn.call(10 + idx, "run.delegate", params)
        }));
    }
    let replies: Vec<Value> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let ok_count = replies.iter().filter(|r| r.get("result").is_some()).count();
    let err_count = replies.iter().filter(|r| r.get("error").is_some()).count();
    assert_eq!(ok_count, 1, "exactly one concurrent delegate must admit: {replies:?}");
    assert_eq!(err_count, 1, "second concurrent delegate must refuse: {replies:?}");
    assert!(marker.exists(), "Admitted record must be flushed to core-state.json before git worktree add");

    let run_id = replies.iter().find_map(|r| r["result"]["run"]["run_id"].as_str()).unwrap().to_string();
    let _ = s.connect().call(30, "run.kill", json!({"run_id": run_id, "coordinator_token": COORDINATOR}));
}
