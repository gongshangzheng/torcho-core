#![cfg(unix)]

mod common;

use common::orchestration::{
    COORDINATOR, attach_tspec_bin, delegate_call, scratch_repo_with_tspec, session_stopped, torcho_bin,
};
use common::{Conn, Session, get, text, wait_until, wait_until_for};
use serde_json::{Value, json};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

fn long_conn(s: &Session) -> Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(Duration::from_secs(60))).expect("read timeout");
    Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

fn start_with_separate_streams(s: &Session) {
    let stdout = std::fs::File::create(s.root.join("core-stdout.log")).expect("stdout log");
    let stderr = std::fs::File::create(s.root.join("core-stderr.log")).expect("stderr log");
    let mut server =
        s.cmd().arg("serve").stdin(Stdio::null()).stdout(stdout).stderr(stderr).spawn().expect("core starts");
    std::thread::spawn(move || {
        let _ = server.wait();
    });
    wait_until("isolated core starts", || s.connect_ok());
}

fn hint_session() -> Session {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node must be available on PATH");
    s.env.push(("HC_QUIET_MS".into(), "300".into()));
    start_with_separate_streams(&s);
    s
}

fn spawn_parent(s: &Session) -> String {
    let parent = s.json(&[
        "run",
        "--bg",
        "sh",
        "-c",
        &common::script(s, "stty -echo; r state=idle; while read -r line; do echo \"parent-got:$line\"; done"),
    ])["address"]
        .as_str()
        .expect("parent address")
        .to_string();
    wait_until("parent ready", || get(s, &parent)["reported"] == true);
    parent
}

fn delegate_openspec(s: &Session, repo: &Path, parent: &str, release: &str, body: &str) -> Value {
    let program = common::script(s, &format!("stty -echo; r state=idle; r state=working; w {release}; {body}"));
    let mut conn = long_conn(s);
    let reply = delegate_call(
        &mut conn,
        1,
        json!({
            "checkout": repo.display().to_string(),
            "change": "demo",
            "leaf_id": common::orchestration::LEAF_ID,
            "caller": parent,
            "accept": ["true"],
            "program": ["sh", "-c", program],
            "coordinator_token": COORDINATOR,
        }),
    );
    let result = reply.get("result").cloned().unwrap_or_else(|| panic!("delegate failed: {reply}"));
    let terminal = result["terminal"].as_str().expect("child terminal").to_string();
    wait_until("child ready", || get(s, &terminal)["reported"] == true);
    result
}

fn workspace_path(s: &Session, workspace_id: &str) -> PathBuf {
    let reply = s.connect().call(10, "workspace.list", json!({}));
    let path = reply["result"]["workspaces"]
        .as_array()
        .expect("workspaces")
        .iter()
        .find(|workspace| workspace["workspace_id"] == workspace_id)
        .and_then(|workspace| workspace["path"].as_str())
        .unwrap_or_else(|| panic!("workspace {workspace_id} missing: {reply}"));
    PathBuf::from(path)
}

fn read_core_state(s: &Session) -> String {
    std::fs::read_to_string(s.root.join("state/herdr-core/test/orchestration/core-state.json")).expect("core-state")
}

fn hint_follows_close_tag(parent_text: &str, close_tag: &str) -> bool {
    let lines: Vec<&str> = parent_text.lines().collect();
    let Some(hint_index) = lines.iter().position(|line| line.contains("startable task")) else {
        return false;
    };
    let Some(close_index) = lines[..hint_index].iter().rposition(|line| line.contains(close_tag)) else {
        return false;
    };
    lines[close_index + 1..hint_index].iter().all(|line| line.trim().is_empty()) && lines[hint_index].contains("demo: ")
}

#[test]
fn unlocked_task_hint_is_typed_outside_the_return_envelope_and_not_persisted() {
    let s = hint_session();
    let repo = scratch_repo_with_tspec(&s.root);
    let parent = spawn_parent(&s);
    let delegated = delegate_openspec(&s, &repo, &parent, "release-hint", "echo CHILD-FINAL; exit 0");
    common::touch(&s, "release-hint");

    wait_until_for("unlocked hint reaches the parent", Duration::from_secs(30), || {
        text(&s, &parent).contains("startable task")
    });
    let parent_text = text(&s, &parent);
    assert!(parent_text.contains("demo: "), "{parent_text}");
    assert!(hint_follows_close_tag(&parent_text, "</hc>"), "{parent_text}");
    assert!(parent_text.contains("exited (exit 0)"), "{parent_text}");

    let core_state = read_core_state(&s);
    assert!(!core_state.contains("startable task"), "the hint is not a persistent fact: {core_state}");
    assert!(!core_state.contains("unlocked"), "the hint adds no core-state schema: {core_state}");

    let swarm = s.root.join("state/herdr-core/test/orchestration/swarm.json");
    let swarm_text = std::fs::read_to_string(swarm).unwrap_or_default();
    assert!(!swarm_text.contains("\"steer\""), "the hint never becomes a steer message: {swarm_text}");
}

#[test]
fn unlocked_task_hint_is_typed_outside_run_send_parent_envelope() {
    let s = hint_session();
    let repo = scratch_repo_with_tspec(&s.root);
    let parent = spawn_parent(&s);
    let body = format!("'{}' --json send --parent 'RETURN-VIA-SEND' > /dev/null; exit 0", torcho_bin().display());
    delegate_openspec(&s, &repo, &parent, "release-send", &body);
    common::touch(&s, "release-send");

    wait_until_for("run.send parent return reaches the parent", Duration::from_secs(30), || {
        let text = text(&s, &parent);
        text.contains("RETURN-VIA-SEND") && text.contains("startable task")
    });
    let parent_text = text(&s, &parent);
    assert!(parent_text.contains("<torcho from=\""), "{parent_text}");
    assert!(parent_text.contains("RETURN-VIA-SEND"), "{parent_text}");
    assert!(hint_follows_close_tag(&parent_text, "</torcho>"), "{parent_text}");
}

#[test]
fn unlocked_task_hint_query_failure_is_reported_on_stderr_without_dropping_the_return() {
    let s = hint_session();
    let repo = scratch_repo_with_tspec(&s.root);
    let parent = spawn_parent(&s);
    let delegated = delegate_openspec(&s, &repo, &parent, "release-failure", "echo CHILD-FAILED; exit 0");
    let workspace = workspace_path(&s, delegated["workspace_id"].as_str().expect("workspace id"));
    let tspec = s.root.join("tspec-bin/tspec");
    std::fs::remove_file(&tspec).expect("replace real tspec after graph read");
    std::fs::write(&tspec, "#!/bin/sh\necho 'hint query refused' >&2\nexit 9\n").expect("failing tspec");
    std::fs::set_permissions(&tspec, std::fs::Permissions::from_mode(0o755)).expect("failing tspec mode");
    common::touch(&s, "release-failure");

    wait_until_for("failed hint query reaches stderr", Duration::from_secs(20), || {
        std::fs::read_to_string(s.root.join("core-stderr.log"))
            .unwrap_or_default()
            .contains("cannot query unlocked tspec tasks")
    });
    wait_until_for("child return survives the failed hint query", Duration::from_secs(20), || {
        let child = delegated["terminal"].as_str().expect("child terminal");
        let parent_text = text(&s, &parent);
        parent_text.contains(child) && parent_text.contains("exited (exit 0)")
    });
    let stderr = std::fs::read_to_string(s.root.join("core-stderr.log")).expect("stderr log");
    let parent_text = text(&s, &parent);
    assert!(stderr.contains(&workspace.display().to_string()), "{stderr}");
    assert!(stderr.contains("change demo"), "{stderr}");
    assert!(stderr.contains("hint query refused"), "{stderr}");
    assert!(!parent_text.contains("startable task"), "{parent_text}");
    assert!(!read_core_state(&s).contains("startable task"), "the failed hint is never persisted");
}

#[test]
fn live_blocked_child_note_omits_the_unlocked_task_hint_end_to_end() {
    let s = hint_session();
    let repo = scratch_repo_with_tspec(&s.root);
    let parent = spawn_parent(&s);
    let delegated = delegate_openspec(
        &s,
        &repo,
        &parent,
        "release-blocked",
        "echo CHILD-BLOCKED; r state=blocked; while :; do sleep 1; done",
    );
    common::touch(&s, "release-blocked");
    wait_until_for("blocked child reaches the parent", Duration::from_secs(30), || {
        text(&s, &parent).contains("is blocked")
    });
    let parent_text = text(&s, &parent);
    assert!(!parent_text.contains("startable task"), "{parent_text}");
    let child = delegated["terminal"].as_str().expect("child terminal");
    let _ = s.json(&["kill", "--force", child]);
}
