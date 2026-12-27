#![cfg(unix)]

mod common;

use common::orchestration::{
    COORDINATOR, attach_tspec_bin, delegate_call, session_stopped, start, torcho_bin, write_token_file,
};
use common::{Conn, Session, wait_until, wait_until_for};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

fn delegate_session() -> Session {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and working node must be available on PATH");
    start(&s);
    s
}

fn leaf_id(n: u32) -> String {
    format!("22222222-2222-4222-8222-{n:012x}")
}

fn git(repo: &Path, args: &[&str]) {
    let status = Command::new("git").args(args).current_dir(repo).status().expect("git runs");
    assert!(status.success(), "git {args:?}");
}

fn repo_with_leaf(s: &Session, name: &str, n: u32, hint: Option<&str>) -> (PathBuf, String) {
    let repo = s.root.join(name);
    std::fs::create_dir_all(&repo).expect("repo dir");
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["config", "user.email", "t@t.t"]);
    git(&repo, &["config", "user.name", "t"]);
    std::fs::write(repo.join("f.txt"), "hi\n").expect("file");
    let tspec_root = repo.join(".torcho/tspec");
    let change = tspec_root.join("changes/demo");
    std::fs::create_dir_all(change.join("specs/demo")).expect("change dirs");
    std::fs::write(tspec_root.join("config.yaml"), "schema: spec-driven-org\n").expect("config");
    std::fs::write(
        change.join(".tspec.yaml"),
        "schema: spec-driven-org\nid: 9c6e1a32-4d2b-4f8c-a17e-3b5d9f2c6a33\nslug: demo\nstate: active\ncreated: 2026-12-15\n",
    )
    .expect("yaml");
    std::fs::write(change.join("proposal.org"), "#+TITLE: Proposal\n\n* Why\n\nBecause tests need it.\n")
        .expect("proposal");
    std::fs::write(change.join("design.org"), "#+TITLE: Design\n\nIt works.\n").expect("design");
    std::fs::write(
        change.join("specs/demo/spec.org"),
        "#+TITLE: Spec Delta\n\n* Purpose\n\nDemo capability for tests.\n\n* ADDED Requirements\n\n** Requirement: Demo works\nThe system SHALL work.\n\n*** Scenario: It works\n- *WHEN* asked\n- *THEN* it works\n",
    )
    .expect("spec");
    let id = leaf_id(n);
    let role_line = hint.map(|value| format!(":ROLE: {value}\n")).unwrap_or_default();
    std::fs::write(
        change.join("tasks.org"),
        format!(
            "#+TITLE: Tasks\n#+STARTUP: num\n#+TSPEC_TASK_MODEL: workflow-v1\n#+TODO: TODO DOING WAITING | DONE CANCELLED ABORTED\n\n* TODO Parent\n:PROPERTIES:\n:ID: 11111111-1111-4111-8111-111111111111\n:END:\nParent.\n** TODO Leaf {n}\n:PROPERTIES:\n:ID: {id}\n{role_line}:END:\nDo leaf {n}.\n"
        ),
    )
    .expect("tasks");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "init"]);
    (repo, id)
}

fn long_conn(s: &Session) -> Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(Duration::from_secs(60))).expect("read timeout");
    Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

fn delegate_leaf(conn: &mut Conn, id: u64, repo: &Path, leaf: &str, role: Option<&str>, program: Value) -> Value {
    let mut params = json!({
        "checkout": repo.display().to_string(),
        "change": "demo",
        "leaf_id": leaf,
        "coordinator_token": COORDINATOR,
        "program": program,
    });
    if let Some(role) = role {
        params["role"] = json!(role);
    }
    let reply = delegate_call(conn, id, params);
    reply.get("result").unwrap_or_else(|| panic!("delegate failed: {reply}")).clone()
}

fn wait_capability(path: &Path) -> (String, u64) {
    wait_until("run writes its capability", || std::fs::read_to_string(path).is_ok_and(|text| text.contains('|')));
    let text = std::fs::read_to_string(path).expect("capability file");
    let (token, generation) = text.split_once('|').expect("token|generation");
    assert_eq!(token.len(), 64, "{text}");
    assert!(token.bytes().all(|b| b.is_ascii_hexdigit()), "{text}");
    (token.to_string(), generation.parse().expect("generation"))
}

fn counts(conn: &mut Conn, id: u64) -> (usize, usize) {
    let runs = conn.call(id, "run.list", json!({}));
    let workspaces = conn.call(id + 1, "workspace.list", json!({}));
    (
        runs["result"]["runs"].as_array().expect("runs").len(),
        workspaces["result"]["workspaces"].as_array().expect("workspaces").len(),
    )
}

fn kill_as_coordinator(conn: &mut Conn, id: u64, run_id: &str) {
    let reply = conn.call(id, "run.kill", json!({"run_id": run_id, "attempt": 1, "coordinator_token": COORDINATOR}));
    assert!(reply.get("result").is_some(), "coordinator kill failed: {reply}");
}

fn write_profile(s: &Session, role: &str, text: &str) {
    let path = s.root.join("config/torcho-core/roles").join(format!("{role}.md"));
    std::fs::create_dir_all(path.parent().expect("role dir")).expect("role dir");
    std::fs::write(path, text).expect("role profile");
}

#[test]
fn planner_run_capability_delegates_subordinates_and_refuses_escalation_and_workspace_reuse() {
    let s = delegate_session();
    let (repo, leaf) = repo_with_leaf(&s, "repo-planner-raw", 1, None);
    let mut conn = long_conn(&s);
    let cap_file = s.root.join("planner-cap.txt");
    let program = format!(
        "printf '%s|%s' \"$TORCHO_LEASE_TOKEN\" \"$TORCHO_LEASE_GENERATION\" > '{}'; sleep 60",
        cap_file.display()
    );
    let planner = delegate_leaf(&mut conn, 10, &repo, &leaf, Some("planner"), json!(["sh", "-c", program]));
    let planner_id = planner["run"]["run_id"].as_str().expect("planner id").to_string();
    let planner_terminal = planner["terminal"].as_str().expect("planner terminal").to_string();
    let planner_workspace = planner["workspace_id"].as_str().expect("planner workspace").to_string();
    assert_eq!(planner["run"]["state"], "active", "{planner}");
    assert_eq!(planner["run"]["work_role"], "planner", "{planner}");
    assert_eq!(planner["run"]["role"], "planner", "{planner}");
    let (planner_token, planner_generation) = wait_capability(&cap_file);
    assert_eq!(counts(&mut conn, 100), (1, 1));

    let removed_coordinator = delegate_call(
        &mut conn,
        19,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "forbidden-coordinator",
            "files": ["blocked.txt"],
            "role": "coordinator",
            "program": ["sleep", "60"],
            "run_capability": &planner_token,
            "run_generation": planner_generation,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(removed_coordinator["error"]["data"]["kind"], "invalid_params", "{removed_coordinator}");
    for (index, forbidden) in ["architect", "planner"].into_iter().enumerate() {
        let reply = delegate_call(
            &mut conn,
            20 + index as u64,
            json!({
                "checkout": repo.display().to_string(),
                "direct": true,
                "task_id": format!("forbidden-{forbidden}"),
                "files": ["blocked.txt"],
                "role": forbidden,
                "program": ["sleep", "60"],
                "run_capability": &planner_token,
                "run_generation": planner_generation,
                "coordinator_token": COORDINATOR,
            }),
        );
        assert_eq!(reply["error"]["data"]["kind"], "permission_denied", "{reply}");
        let message = reply["error"]["message"].as_str().expect("message");
        assert!(message.contains(forbidden), "{message}");
        assert!(message.contains("explicit --role"), "{message}");
        assert!(message.contains("can_grant_delegation"), "{message}");
    }
    assert_eq!(counts(&mut conn, 110), (1, 1), "forbidden explicit roles create no state");

    let (hint_repo, hint_leaf) = repo_with_leaf(&s, "repo-planner-hint", 2, Some("architect"));
    let reply = delegate_call(
        &mut conn,
        30,
        json!({
            "checkout": hint_repo.display().to_string(),
            "change": "demo",
            "leaf_id": &hint_leaf,
            "program": ["sleep", "60"],
            "run_capability": &planner_token,
            "run_generation": planner_generation,
        }),
    );
    assert_eq!(reply["error"]["data"]["kind"], "permission_denied", "{reply}");
    let message = reply["error"]["message"].as_str().expect("message");
    assert!(message.contains("architect"), "{message}");
    assert!(message.contains(":ROLE: hint"), "{message}");
    assert!(message.contains("can_grant_delegation"), "{message}");
    assert_eq!(counts(&mut conn, 120), (1, 1), "forbidden leaf hint creates no state");

    let reply = delegate_call(
        &mut conn,
        40,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "workspace-reuse",
            "files": ["reuse.txt"],
            "role": "executor",
            "workspace_id": &planner_workspace,
            "program": ["sleep", "60"],
            "run_capability": &planner_token,
            "run_generation": planner_generation,
        }),
    );
    assert_eq!(reply["error"]["data"]["kind"], "role_denied", "{reply}");
    let message = reply["error"]["message"].as_str().expect("message");
    assert!(
        message.contains("planner") && message.contains("--workspace") && message.contains("coordinator"),
        "{message}"
    );
    assert_eq!(counts(&mut conn, 130), (1, 1), "workspace reuse refusal creates no state");

    let merge = conn.call(
        45,
        "workspace.merge",
        json!({
            "workspace_id": &planner_workspace,
            "main_checkout": repo.display().to_string(),
            "run_capability": &planner_token,
            "run_generation": planner_generation,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(merge["error"]["data"]["kind"], "role_denied", "run capability precedes coordinator token: {merge}");
    let cleared = conn.call(
        46,
        "run.recover",
        json!({
            "apply": false,
            "run_capability": &planner_token,
            "run_generation": planner_generation,
        }),
    );
    assert_eq!(cleared["error"]["data"]["kind"], "role_denied", "{cleared}");
    let killed = conn.call(
        47,
        "run.kill",
        json!({
            "run_id": &planner_id,
            "attempt": 1,
            "run_capability": &planner_token,
            "run_generation": planner_generation,
        }),
    );
    assert_eq!(killed["error"]["data"]["kind"], "role_denied", "{killed}");
    let still = conn.call(48, "run.get", json!({"run_id": &planner_id, "attempt": 1}));
    assert_eq!(still["result"]["state"], "active", "{still}");
    let swarm_state = conn.call(
        50,
        "swarm.state",
        json!({
            "board_id": "team",
            "name": "writer-a",
            "state": "working",
            "run_capability": &planner_token,
            "run_generation": planner_generation,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(swarm_state["error"]["data"]["kind"], "role_denied", "{swarm_state}");
    let swarm_join = conn.call(
        51,
        "swarm.join",
        json!({
            "board_id": "team",
            "name": "writer-a",
            "caller": &planner_terminal,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(swarm_join["error"]["data"]["kind"], "role_denied", "{swarm_join}");

    let sent = conn.call(
        52,
        "run.send",
        json!({
            "run_id": &planner_id,
            "text": "planner cannot send",
            "run_capability": &planner_token,
            "run_generation": planner_generation,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(sent["error"]["data"]["kind"], "role_denied", "{sent}");

    let suppressed = conn.call(
        49,
        "run.delegate",
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "bound-caller",
            "files": ["bound.txt"],
            "role": "executor",
            "program": ["sleep", "60"],
            "caller": &planner_terminal,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(suppressed["error"]["data"]["kind"], "role_denied", "{suppressed}");
    assert_eq!(counts(&mut conn, 140), (1, 1), "bound caller ignores coordinator token without state change");

    let child_cap_file = s.root.join("planner-child-cap.txt");
    let child_program = format!(
        "printf '%s|%s' \"$TORCHO_LEASE_TOKEN\" \"$TORCHO_LEASE_GENERATION\" > '{}'; sleep 60",
        child_cap_file.display()
    );
    let reply = delegate_call(
        &mut conn,
        60,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "planner-child",
            "title": "Planner child",
            "files": ["child.txt"],
            "role": "executor",
            "program": ["sh", "-c", child_program],
            "caller": &planner_terminal,
            "run_capability": &planner_token,
            "run_generation": planner_generation,
        }),
    );
    let child = reply.get("result").unwrap_or_else(|| panic!("planner delegate failed: {reply}"));
    let child_id = child["run"]["run_id"].as_str().expect("child id").to_string();
    assert_eq!(child["run"]["state"], "active", "{child}");
    assert_eq!(child["run"]["work_role"], "executor", "{child}");
    assert_eq!(child["run"]["role"], "worker", "{child}");
    assert_eq!(child["run"]["parent_terminal"].as_str(), Some(planner_terminal.as_str()), "{child}");
    assert_ne!(child["workspace_id"].as_str(), Some(planner_workspace.as_str()), "{child}");
    assert_eq!(counts(&mut conn, 150), (2, 2));
    let (child_token, child_generation) = wait_capability(&child_cap_file);

    let nested = delegate_call(
        &mut conn,
        61,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "child-tries-delegate",
            "files": ["nested.txt"],
            "role": "executor",
            "program": ["sleep", "60"],
            "run_capability": &child_token,
            "run_generation": child_generation,
        }),
    );
    assert_eq!(nested["error"]["data"]["kind"], "role_denied", "{nested}");
    let message = nested["error"]["message"].as_str().expect("message");
    assert!(message.contains("worker") && message.contains("delegate") && message.contains("planner"), "{message}");
    assert_eq!(counts(&mut conn, 160), (2, 2), "child delegation refusal creates no state");

    let killed_child = conn.call(
        62,
        "run.kill",
        json!({
            "run_id": &child_id,
            "attempt": 1,
            "run_capability": &planner_token,
            "run_generation": planner_generation,
        }),
    );
    assert_eq!(killed_child["error"]["data"]["kind"], "role_denied", "{killed_child}");
    let still_child = conn.call(63, "run.get", json!({"run_id": &child_id, "attempt": 1}));
    assert_eq!(still_child["result"]["state"], "active", "{still_child}");

    kill_as_coordinator(&mut conn, 70, &child_id);
    kill_as_coordinator(&mut conn, 71, &planner_id);
}

#[test]
fn architect_delegates_planner_researcher_and_worker_and_researcher_stays_read_only() {
    let s = delegate_session();
    let (repo, leaf) = repo_with_leaf(&s, "repo-architect-raw", 1, None);
    let mut conn = long_conn(&s);
    let cap_file = s.root.join("architect-cap.txt");
    let program = format!(
        "printf '%s|%s' \"$TORCHO_LEASE_TOKEN\" \"$TORCHO_LEASE_GENERATION\" > '{}'; sleep 60",
        cap_file.display()
    );
    let architect = delegate_leaf(&mut conn, 10, &repo, &leaf, Some("architect"), json!(["sh", "-c", program]));
    let architect_id = architect["run"]["run_id"].as_str().expect("architect id").to_string();
    let architect_terminal = architect["terminal"].as_str().expect("architect terminal").to_string();
    let architect_workspace = architect["workspace_id"].as_str().expect("architect workspace").to_string();
    assert_eq!(architect["run"]["state"], "active", "{architect}");
    assert_eq!(architect["run"]["work_role"], "architect", "{architect}");
    assert_eq!(architect["run"]["role"], "planner", "{architect}");
    assert_eq!(architect["run"]["reclaim_policy"], "never", "{architect}");
    assert_eq!(architect["run"]["survival"], "independent", "{architect}");
    let (architect_token, architect_generation) = wait_capability(&cap_file);
    assert_eq!(counts(&mut conn, 100), (1, 1));

    let planner_reply = delegate_call(
        &mut conn,
        20,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "architect-planner",
            "files": ["plan.txt"],
            "role": "planner",
            "program": ["sleep", "60"],
            "caller": &architect_terminal,
            "run_capability": &architect_token,
            "run_generation": architect_generation,
        }),
    );
    let planner =
        planner_reply.get("result").unwrap_or_else(|| panic!("architect planner delegate failed: {planner_reply}"));
    let planner_id = planner["run"]["run_id"].as_str().expect("planner id").to_string();
    assert_eq!(planner["run"]["state"], "active", "{planner}");
    assert_eq!(planner["run"]["work_role"], "planner", "{planner}");
    assert_eq!(planner["run"]["role"], "planner", "{planner}");
    assert_eq!(planner["run"]["reclaim_policy"], "never", "{planner}");
    assert_eq!(planner["run"]["survival"], "independent", "{planner}");
    assert_eq!(planner["run"]["parent_terminal"].as_str(), Some(architect_terminal.as_str()), "{planner}");

    let researcher_cap_file = s.root.join("researcher-cap.txt");
    let researcher_program = format!(
        "printf '%s|%s' \"$TORCHO_LEASE_TOKEN\" \"$TORCHO_LEASE_GENERATION\" > '{}'; sleep 60",
        researcher_cap_file.display()
    );
    let researcher_reply = delegate_call(
        &mut conn,
        21,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "architect-researcher",
            "files": ["research-notes.md"],
            "role": "researcher",
            "program": ["sh", "-c", researcher_program],
            "caller": &architect_terminal,
            "run_capability": &architect_token,
            "run_generation": architect_generation,
        }),
    );
    let researcher = researcher_reply
        .get("result")
        .unwrap_or_else(|| panic!("architect researcher delegate failed: {researcher_reply}"));
    let researcher_id = researcher["run"]["run_id"].as_str().expect("researcher id").to_string();
    assert_eq!(researcher["run"]["state"], "active", "{researcher}");
    assert_eq!(researcher["run"]["work_role"], "researcher", "{researcher}");
    assert_eq!(researcher["run"]["role"], "reviewer", "{researcher}");
    assert_eq!(researcher["run"]["reclaim_policy"], "when_done", "{researcher}");
    assert_eq!(researcher["run"]["survival"], "ephemeral_parent", "{researcher}");
    assert_eq!(researcher["run"]["parent_terminal"].as_str(), Some(architect_terminal.as_str()), "{researcher}");
    assert_ne!(researcher["workspace_id"].as_str(), Some(architect_workspace.as_str()), "{researcher}");
    let role_file = s.root.join(format!("state/herdr-core/test/orchestration/roles/{researcher_id}.md"));
    let role_text = std::fs::read_to_string(&role_file).expect("researcher role file");
    for needle in [
        "## Role contract: researcher",
        "read-only",
        "Write no files",
        "Do not request or exercise write-lease authority",
        "## Report contract",
        "Conclusion:",
        "Evidence:",
        "Uncovered:",
    ] {
        assert!(role_text.contains(needle), "researcher role file misses {needle:?}: {role_text}");
    }
    assert!(!role_text.contains("docs/research/**"), "researcher role file claims a write path: {role_text}");
    let (researcher_token, researcher_generation) = wait_capability(&researcher_cap_file);

    let worker_reply = delegate_call(
        &mut conn,
        22,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "architect-worker",
            "files": ["direct-work.txt"],
            "role": "executor",
            "program": ["sleep", "60"],
            "caller": &architect_terminal,
            "run_capability": &architect_token,
            "run_generation": architect_generation,
        }),
    );
    let worker =
        worker_reply.get("result").unwrap_or_else(|| panic!("architect direct delegate failed: {worker_reply}"));
    let worker_id = worker["run"]["run_id"].as_str().expect("worker id").to_string();
    assert_eq!(worker["run"]["work_role"], "executor", "{worker}");
    assert_eq!(worker["run"]["role"], "worker", "{worker}");
    assert_eq!(worker["run"]["parent_terminal"].as_str(), Some(architect_terminal.as_str()), "{worker}");
    assert_eq!(counts(&mut conn, 120), (4, 4));

    let coordinator_reply = delegate_call(
        &mut conn,
        23,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "architect-coordinator",
            "files": ["coord.txt"],
            "role": "coordinator",
            "program": ["sleep", "60"],
            "caller": &architect_terminal,
            "run_capability": &architect_token,
            "run_generation": architect_generation,
        }),
    );
    assert_eq!(coordinator_reply["error"]["data"]["kind"], "invalid_params", "{coordinator_reply}");
    let message = coordinator_reply["error"]["message"].as_str().expect("message");
    assert!(message.contains("coordinator"), "{message}");
    assert_eq!(counts(&mut conn, 130), (4, 4), "removed-role refusal creates no state");

    let researcher_created = conn.call(
        24,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "researcher-ws",
            "branch": "researcher/branch",
            "base": "HEAD",
            "run_capability": &researcher_token,
            "run_generation": researcher_generation,
        }),
    );
    assert_eq!(researcher_created["error"]["data"]["kind"], "role_denied", "{researcher_created}");
    let researcher_delegated = delegate_call(
        &mut conn,
        25,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "researcher-child",
            "files": ["nested.txt"],
            "role": "executor",
            "program": ["sleep", "60"],
            "run_capability": &researcher_token,
            "run_generation": researcher_generation,
        }),
    );
    assert_eq!(researcher_delegated["error"]["data"]["kind"], "role_denied", "{researcher_delegated}");
    let message = researcher_delegated["error"]["message"].as_str().expect("message");
    assert!(message.contains("reviewer") && message.contains("delegate") && message.contains("planner"), "{message}");
    assert_eq!(counts(&mut conn, 140), (4, 4), "researcher refusals create no state");

    kill_as_coordinator(&mut conn, 90, &worker_id);
    kill_as_coordinator(&mut conn, 91, &researcher_id);
    kill_as_coordinator(&mut conn, 92, &planner_id);
    kill_as_coordinator(&mut conn, 93, &architect_id);
}

#[test]
fn run_context_cli_ignores_coordinator_token_file_and_submits_its_run_capability() {
    let s = delegate_session();
    write_token_file(&s, format!("{COORDINATOR}\n").as_bytes(), 0o600);
    let (repo, leaf) = repo_with_leaf(&s, "repo-planner-cli", 1, None);
    let mut conn = long_conn(&s);
    let wrong_token = "f".repeat(64);
    let torcho = torcho_bin().display().to_string();
    let repo_arg = repo.display().to_string();
    let paths = [
        s.root.join("tampered-out.json"),
        s.root.join("tampered-err.json"),
        s.root.join("tampered-code"),
        s.root.join("role-out.json"),
        s.root.join("role-err.json"),
        s.root.join("role-code"),
        s.root.join("allowed-out.json"),
        s.root.join("allowed-err.json"),
        s.root.join("allowed-code"),
    ];
    let [
        tampered_out,
        tampered_err,
        tampered_code,
        role_out,
        role_err,
        role_code,
        allowed_out,
        allowed_err,
        allowed_code,
    ] = paths;
    let cap_file = s.root.join("cli-planner-cap.txt");
    let done = s.root.join("cli-planner-done");
    let script = format!(
        "( unset HC_TERMINAL_ID; TORCHO_LEASE_TOKEN='{wrong_token}' TORCHO_LEASE_GENERATION=1 '{torcho}' --json dispatch '{repo_arg}' tampered-child --direct --task-id tampered-child --files a.txt --role executor -- sleep 60 ) > '{to}' 2> '{te}'; printf '%s' $? > '{tc}';\n\
         '{torcho}' --json dispatch '{repo_arg}' role-child --direct --task-id role-child --files b.txt --role architect -- sleep 60 > '{ro}' 2> '{re}'; printf '%s' $? > '{rc}';\n\
         '{torcho}' --json dispatch '{repo_arg}' allowed-child --direct --task-id allowed-child --files c.txt --role executor -- sleep 60 > '{ao}' 2> '{ae}'; printf '%s' $? > '{ac}';\n\
         printf '%s|%s' $TORCHO_LEASE_TOKEN $TORCHO_LEASE_GENERATION > '{cap}'; printf done > '{done}'; sleep 60",
        to = tampered_out.display(),
        te = tampered_err.display(),
        tc = tampered_code.display(),
        ro = role_out.display(),
        re = role_err.display(),
        rc = role_code.display(),
        ao = allowed_out.display(),
        ae = allowed_err.display(),
        ac = allowed_code.display(),
        cap = cap_file.display(),
        done = done.display(),
    );
    let planner = delegate_leaf(&mut conn, 10, &repo, &leaf, Some("planner"), json!(["sh", "-c", script]));
    let planner_id = planner["run"]["run_id"].as_str().expect("planner id").to_string();
    let planner_terminal = planner["terminal"].as_str().expect("planner terminal").to_string();
    wait_until_for("planner CLI script finished", Duration::from_secs(45), || done.exists());
    let (planner_token, _) = wait_capability(&cap_file);

    assert_ne!(std::fs::read_to_string(&tampered_code).expect("tampered code"), "0");
    let tampered: Value = serde_json::from_str(&std::fs::read_to_string(&tampered_err).expect("tampered error"))
        .expect("tampered JSON error");
    assert_eq!(tampered["error"]["kind"], "role_denied", "{tampered}");
    assert_ne!(std::fs::read_to_string(&role_code).expect("role code"), "0");
    let role_error: Value =
        serde_json::from_str(&std::fs::read_to_string(&role_err).expect("role error")).expect("role JSON error");
    assert_eq!(role_error["error"]["kind"], "permission_denied", "{role_error}");
    assert_eq!(std::fs::read_to_string(&allowed_code).expect("allowed code"), "0");
    let allowed_text = std::fs::read_to_string(&allowed_out).expect("allowed output");
    let allowed: Value = serde_json::from_str(&allowed_text).expect("allowed JSON");
    let child_id = allowed["items"][0]["run_uuid"].as_str().expect("child id").to_string();
    let child_reply = conn.call(105, "run.get", json!({"run_id": &child_id}));
    let child = child_reply.get("result").unwrap_or_else(|| panic!("child run.get failed: {child_reply}"));
    assert_eq!(child["state"], "active", "{allowed}");
    assert_eq!(child["work_role"], "executor", "{allowed}");
    assert_eq!(child["role"], "worker", "{allowed}");
    assert_eq!(child["parent_terminal"].as_str(), Some(planner_terminal.as_str()), "{allowed}");
    assert_eq!(counts(&mut conn, 106), (2, 2));
    assert!(!allowed_text.contains(&planner_token), "CLI output leaked the run capability");
    assert!(!tampered.to_string().contains(&planner_token), "CLI error leaked the run capability");
    assert!(s.root.join("config/torcho/coordinator.token").exists());

    kill_as_coordinator(&mut conn, 110, &child_id);
    kill_as_coordinator(&mut conn, 111, &planner_id);
}

#[test]
fn lowered_planner_profile_loses_delegate_and_workspace_create_but_keeps_lifecycle() {
    let s = delegate_session();
    write_profile(&s, "planner", "---\npermission: reviewer\n---\nlowered planner\n");
    let (repo, leaf) = repo_with_leaf(&s, "repo-planner-lowered", 1, None);
    let mut conn = long_conn(&s);
    let cap_file = s.root.join("lowered-planner-cap.txt");
    let program = format!(
        "printf '%s|%s' \"$TORCHO_LEASE_TOKEN\" \"$TORCHO_LEASE_GENERATION\" > '{}'; sleep 60",
        cap_file.display()
    );
    let planner = delegate_leaf(&mut conn, 10, &repo, &leaf, Some("planner"), json!(["sh", "-c", program]));
    let planner_id = planner["run"]["run_id"].as_str().expect("planner id").to_string();
    assert_eq!(planner["run"]["work_role"], "planner", "{planner}");
    assert_eq!(planner["run"]["role"], "reviewer", "{planner}");
    assert_eq!(planner["run"]["reclaim_policy"], "never", "{planner}");
    assert_eq!(planner["run"]["survival"], "independent", "{planner}");
    assert_eq!(counts(&mut conn, 100), (1, 1));
    let (token, generation) = wait_capability(&cap_file);

    let delegated = delegate_call(
        &mut conn,
        20,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "lowered-child",
            "files": ["lowered.txt"],
            "role": "executor",
            "program": ["sleep", "60"],
            "run_capability": &token,
            "run_generation": generation,
        }),
    );
    assert_eq!(delegated["error"]["data"]["kind"], "role_denied", "{delegated}");
    let message = delegated["error"]["message"].as_str().expect("message");
    assert!(message.contains("reviewer") && message.contains("delegate") && message.contains("planner"), "{message}");

    let created = conn.call(
        21,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "lowered-ws",
            "branch": "lowered/branch",
            "base": "HEAD",
            "run_capability": &token,
            "run_generation": generation,
        }),
    );
    assert_eq!(created["error"]["data"]["kind"], "role_denied", "{created}");
    assert_eq!(counts(&mut conn, 120), (1, 1), "lowered planner creates no run, workspace, or lease");

    kill_as_coordinator(&mut conn, 130, &planner_id);
}

#[test]
fn planner_materializes_default_config_mounts_verification_rules_and_coexists_with_skill_check() {
    let s = delegate_session();
    let (repo, leaf) = repo_with_leaf(&s, "repo-planner-materialize", 1, None);
    let install = s.program(torcho_bin()).args(["config", "skill", "install", "--global"]).output().expect("install");
    assert!(
        install.status.success(),
        "skill install failed: stdout={} stderr={}",
        String::from_utf8_lossy(&install.stdout),
        String::from_utf8_lossy(&install.stderr)
    );
    let check_before = s.program(torcho_bin()).args(["config", "skill", "check", "--global"]).output().expect("check");
    assert!(
        check_before.status.success(),
        "skill check before failed: {}",
        String::from_utf8_lossy(&check_before.stderr)
    );

    let planner_env = s.root.join("planner-env.txt");
    let child_env = s.root.join("child-env.txt");
    let child_done = s.root.join("child-done");
    let planner_done = s.root.join("planner-done");
    let torcho = torcho_bin().display().to_string();
    let repo_arg = repo.display().to_string();
    let child_script_path = s.root.join("child-exec.sh");
    std::fs::write(
        &child_script_path,
        format!(
            "#!/bin/sh\nprintf 'PERM=%s\\nSKILLS=%s\\nROLE_FILE=%s\\n' \"$TORCHO_PERM\" \"$TORCHO_SKILLS\" \"$TORCHO_ROLE_FILE\" > '{}'\nprintf ok > '{}'\nsleep 60\n",
            child_env.display(),
            child_done.display()
        ),
    )
    .expect("child script");
    let planner_script = format!(
        "printf 'PERM=%s\\nSKILLS=%s\\nROLE_FILE=%s\\n' \"$TORCHO_PERM\" \"$TORCHO_SKILLS\" \"$TORCHO_ROLE_FILE\" > '{pe}'; \
         '{torcho}' --json dispatch '{repo_arg}' child-exec --direct --task-id child-exec --files child.txt --role executor -- sh '{cs}' > '{out}' 2> '{err}'; \
         printf '%s' $? > '{pd}'; sleep 60",
        pe = planner_env.display(),
        cs = child_script_path.display(),
        out = s.root.join("child-dispatch-out.json").display(),
        err = s.root.join("child-dispatch-err.json").display(),
        pd = planner_done.display()
    );

    let mut conn = long_conn(&s);
    let planner = delegate_leaf(&mut conn, 10, &repo, &leaf, Some("planner"), json!(["sh", "-c", planner_script]));
    let planner_id = planner["run"]["run_id"].as_str().expect("planner id").to_string();
    wait_until_for("planner finishes dispatch", Duration::from_secs(45), || planner_done.exists());
    assert_eq!(std::fs::read_to_string(&planner_done).unwrap(), "0", "child dispatch stderr: {:?}", std::fs::read_to_string(s.root.join("child-dispatch-err.json")));
    wait_until_for("child executor records env", Duration::from_secs(30), || child_done.exists());

    let core_root = s.root.join("config/torcho-core");
    let planner_profile = core_root.join("roles/planner.md");
    assert!(core_root.join("templates").is_dir(), "templates dir materialized");
    assert!(planner_profile.is_file(), "planner.md materialized");
    assert_eq!(
        std::fs::read_to_string(&planner_profile).unwrap(),
        herdr_core::orchestration::role_config::BUILTIN_PLANNER_PROFILE
    );
    let skill_root = s.root.join(".agents/skills/verification-rules");
    for rel in [
        "SKILL.md",
        "references/verification-design.md",
        "references/runtime-probes.md",
        "references/spec-and-review.md",
    ] {
        assert!(skill_root.join(rel).is_file(), "missing materialized skill file {rel}");
    }

    let p_env = std::fs::read_to_string(&planner_env).expect("planner env");
    assert!(p_env.contains("PERM=planner\n"), "{p_env}");
    assert!(p_env.contains("SKILLS=verification-rules\n"), "{p_env}");
    let p_role_file = p_env
        .lines()
        .find_map(|line| line.strip_prefix("ROLE_FILE="))
        .expect("ROLE_FILE line");
    assert!(
        std::fs::read_to_string(p_role_file).expect("role file").contains("verification-rules"),
        "planner role file mounts verification-rules"
    );

    let c_env = std::fs::read_to_string(&child_env).expect("child env");
    assert!(c_env.contains("PERM=worker\n"), "{c_env}");
    assert!(c_env.contains("SKILLS=\n"), "executor child keeps independent skill set: {c_env}");

    let check_after = s.program(torcho_bin()).args(["config", "skill", "check", "--global"]).output().expect("check");
    assert!(
        check_after.status.success(),
        "skill check after materialization failed: stdout={} stderr={}",
        String::from_utf8_lossy(&check_after.stdout),
        String::from_utf8_lossy(&check_after.stderr)
    );

    let custom = "---\npermission: planner\nskills: verification-rules\n---\ncustom planner note\n";
    std::fs::write(&planner_profile, custom).expect("customize planner profile");
    let planner2 = delegate_call(
        &mut conn,
        20,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "planner-custom",
            "files": ["p2.txt"],
            "role": "planner",
            "program": ["sleep", "60"],
            "coordinator_token": COORDINATOR,
        }),
    );
    let planner2_id = planner2["result"]["run"]["run_id"].as_str().expect("planner2 id").to_string();
    assert_eq!(
        std::fs::read_to_string(&planner_profile).unwrap(),
        custom,
        "materialization must not overwrite existing user planner.md"
    );

    let child_dispatch: Value =
        serde_json::from_str(&std::fs::read_to_string(s.root.join("child-dispatch-out.json")).unwrap()).unwrap();
    let child_id = child_dispatch["items"][0]["run_uuid"].as_str().expect("child id").to_string();
    kill_as_coordinator(&mut conn, 140, &planner2_id);
    kill_as_coordinator(&mut conn, 141, &child_id);
    kill_as_coordinator(&mut conn, 142, &planner_id);
}
