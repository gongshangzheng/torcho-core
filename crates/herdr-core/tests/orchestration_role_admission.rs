#![cfg(unix)]

mod common;

use common::orchestration::{
    COORDINATOR, attach_tspec_bin, delegate_call, seed, session, session_stopped, start, torcho_bin,
};
use common::{Conn, Session, wait_until};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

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
        "schema: spec-driven-org\nid: d41a7e64-8c3f-4a2e-b54c-7d9f2e1a8b55\nslug: demo\nstate: active\ncreated: 2026-12-15\n",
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
    stream.set_read_timeout(Some(std::time::Duration::from_secs(60))).expect("read timeout");
    Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

fn delegate(conn: &mut Conn, id: u64, repo: &Path, leaf: &str, role: Option<&str>, program: Value) -> Value {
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
    delegate_call(conn, id, params)
}

fn delegate_ok(conn: &mut Conn, id: u64, repo: &Path, leaf: &str, role: Option<&str>) -> Value {
    let reply = delegate(conn, id, repo, leaf, role, json!(["sh", "-c", "sleep 30"]));
    reply.get("result").unwrap_or_else(|| panic!("delegate failed: {reply}")).clone()
}

fn kill_and_settle(conn: &mut Conn, run_id: &str) {
    let killed = conn.call(900, "run.kill", json!({"run_id": run_id, "attempt": 1, "coordinator_token": COORDINATOR}));
    assert!(killed.get("result").is_some(), "kill failed: {killed}");
    wait_until("run settles after kill", || {
        let got = conn.call(901, "run.get", json!({"run_id": run_id, "attempt": 1}));
        let state = got["result"]["state"].as_str().unwrap_or_default();
        !matches!(state, "admitted" | "provisioned" | "executing")
    });
}

fn stored_run(s: &Session, run_id: &str) -> Value {
    let file =
        std::fs::read(s.root.join("state/herdr-core/test/orchestration/core-state.json")).expect("core-state file");
    let doc: Value = serde_json::from_slice(&file).expect("runs json");
    doc["runs"]
        .as_object()
        .expect("runs object")
        .values()
        .find(|run| run["run_uuid"] == run_id)
        .unwrap_or_else(|| panic!("run {run_id} missing from {doc}"))
        .clone()
}

fn write_profile(root: &Path, role_word: &str, text: &str) -> PathBuf {
    let path = root.join("config/torcho-core/roles").join(format!("{role_word}.md"));
    std::fs::create_dir_all(path.parent().expect("parent")).expect("role dir");
    std::fs::write(&path, text).expect("role profile");
    path
}

fn write_project_profile(repo: &Path, role_word: &str, text: &str) -> PathBuf {
    let path = repo.join(".torcho/roles").join(format!("{role_word}.md"));
    std::fs::create_dir_all(path.parent().expect("parent")).expect("role dir");
    std::fs::write(&path, text).expect("project profile");
    path
}

fn torcho(s: &Session, args: &[&str]) -> Output {
    s.program(torcho_bin()).args(args).output().expect("torcho runs")
}

fn assert_no_side_effects(s: &Session, conn: &mut Conn) {
    let runs = conn.call(500, "run.list", json!({}));
    assert_eq!(runs["result"]["runs"].as_array().map(Vec::len), Some(0), "runs created: {runs}");
    let workspaces = conn.call(501, "workspace.list", json!({}));
    assert_eq!(
        workspaces["result"]["workspaces"].as_array().map(Vec::len),
        Some(0),
        "workspaces created: {workspaces}"
    );
    let terminals = conn.call(503, "terminal.list", json!({"all": true}));
    assert_eq!(terminals["result"]["terminals"].as_array().map(Vec::len), Some(0), "terminals created: {terminals}");
    let worktrees: Vec<_> = std::fs::read_dir(s.root.join("worktrees")).expect("worktrees dir").collect();
    assert!(worktrees.is_empty(), "workspace directories created: {worktrees:?}");
}

#[test]
fn eight_legal_roles_admit_with_work_role_and_permission() {
    let s = delegate_session();
    let mut conn = long_conn(&s);
    let cases = [
        ("architect", "planner"),
        ("planner", "planner"),
        ("executor", "worker"),
        ("reviewer", "reviewer"),
        ("explorer", "reviewer"),
        ("verifier", "worker"),
        ("writer", "worker"),
        ("researcher", "reviewer"),
    ];
    for (index, (role_word, permission)) in cases.into_iter().enumerate() {
        let (repo, leaf) = repo_with_leaf(&s, &format!("repo-role-{index}"), index as u32 + 1, None);
        let result = delegate_ok(&mut conn, 10 + index as u64, &repo, &leaf, Some(role_word));
        assert_eq!(result["run"]["work_role"], role_word, "role response: {result}");
        assert_eq!(result["run"]["role"], permission, "permission response: {result}");
        let run_id = result["run"]["run_id"].as_str().expect("run id");
        let stored = stored_run(&s, run_id);
        assert_eq!(stored["work_role"], role_word, "stored record: {stored}");
        assert_eq!(stored["role"], permission, "stored record: {stored}");
        if index == 0 {
            let ls = torcho(&s, &["--json", "run", "list"]);
            assert!(ls.status.success(), "torcho run list failed: {}", String::from_utf8_lossy(&ls.stderr));
            let listed: Value = serde_json::from_slice(&ls.stdout).expect("ls json");
            let row = listed["runs"].as_array().unwrap().iter().find(|run| run["run_id"] == run_id).unwrap();
            assert_eq!(row["type"], role_word, "{listed}");
            let get = torcho(&s, &["--json", "get", run_id, "--full"]);
            assert!(get.status.success(), "torcho get failed: {}", String::from_utf8_lossy(&get.stderr));
            let got: Value = serde_json::from_slice(&get.stdout).expect("get json");
            assert_eq!(got["full"]["work_role"], role_word, "{got}");
            assert_eq!(got["full"]["role"], permission, "{got}");
        }
        kill_and_settle(&mut conn, run_id);
    }
}

#[test]
fn omni_and_unknown_roles_are_refused_listing_legal_set_without_side_effects() {
    let s = delegate_session();
    let (repo, leaf) = repo_with_leaf(&s, "repo-refuse", 1, None);
    let mut conn = long_conn(&s);

    let repo_path = repo.display().to_string();
    let cli = torcho(
        &s,
        &[
            "--json",
            "dispatch",
            &repo_path,
            "req-omni",
            "--task",
            &format!("openspec:demo:{leaf}"),
            "--role",
            "omni",
            "--",
            "sh",
            "-c",
            "sleep 30",
        ],
    );
    assert_eq!(cli.status.code(), Some(12), "cli omni stderr: {}", String::from_utf8_lossy(&cli.stderr));
    let err: Value = serde_json::from_slice(&cli.stderr).expect("cli error json");
    assert_eq!(err["error"]["kind"], "invalid_params", "{err}");
    for word in herdr_core::orchestration::roles::LEGAL_ROLES {
        assert!(err["error"]["message"].as_str().unwrap().contains(word), "message misses {word}: {err}");
        assert!(err["error"]["hint"].as_str().unwrap().contains(word), "hint misses {word}: {err}");
    }

    for role_word in ["omni", "architect2"] {
        let reply = delegate(&mut conn, 20, &repo, &leaf, Some(role_word), json!(["sh", "-c", "sleep 30"]));
        let err = reply.get("error").unwrap_or_else(|| panic!("role {role_word} must fail: {reply}"));
        assert_eq!(err["data"]["kind"], "invalid_params", "{err}");
        for word in herdr_core::orchestration::roles::LEGAL_ROLES {
            assert!(err["message"].as_str().unwrap().contains(word), "message misses {word}: {err}");
        }
    }
    assert_no_side_effects(&s, &mut conn);
}

#[test]
fn role_hints_suggest_eight_work_roles_ignore_unknown_and_yield_to_explicit_role() {
    let s = delegate_session();
    let mut conn = long_conn(&s);
    let hints = [
        ("architect", "planner"),
        ("planner", "planner"),
        ("executor", "worker"),
        ("reviewer", "reviewer"),
        ("explorer", "reviewer"),
        ("verifier", "worker"),
        ("writer", "worker"),
        ("researcher", "reviewer"),
    ];
    let mut seq = 1u32;
    for (role_word, permission) in hints {
        let (repo, leaf) = repo_with_leaf(&s, &format!("repo-hint-{seq}"), seq, Some(role_word));
        let result = delegate_ok(&mut conn, 100 + seq as u64, &repo, &leaf, None);
        assert_eq!(result["run"]["work_role"], role_word, "hint {role_word}: {result}");
        assert_eq!(result["run"]["role"], permission, "hint {role_word}: {result}");
        kill_and_settle(&mut conn, result["run"]["run_id"].as_str().unwrap());
        seq += 1;
    }
    for unknown in ["wizard", "omni"] {
        let (repo, leaf) = repo_with_leaf(&s, &format!("repo-hint-{seq}"), seq, Some(unknown));
        let result = delegate_ok(&mut conn, 100 + seq as u64, &repo, &leaf, None);
        assert_eq!(result["run"]["work_role"], "executor", "unknown hint {unknown}: {result}");
        assert_eq!(result["run"]["role"], "worker", "unknown hint {unknown}: {result}");
        kill_and_settle(&mut conn, result["run"]["run_id"].as_str().unwrap());
        seq += 1;
    }
    let (repo, leaf) = repo_with_leaf(&s, &format!("repo-hint-{seq}"), seq, Some("architect"));
    let result = delegate_ok(&mut conn, 100 + seq as u64, &repo, &leaf, Some("reviewer"));
    assert_eq!(result["run"]["work_role"], "reviewer", "explicit role wins: {result}");
    assert_eq!(result["run"]["role"], "reviewer", "explicit role wins: {result}");
}

#[test]
fn profiles_apply_project_override_user_lowering_and_missing_defaults() {
    let s = delegate_session();
    let mut conn = long_conn(&s);

    write_profile(&s.root, "architect", "---\npermission: reviewer\n---\nuser body\n");
    let (repo_override, leaf_override) = repo_with_leaf(&s, "repo-override", 1, None);
    let skill = repo_override.join(".agents/skills/project-skill");
    std::fs::create_dir_all(&skill).expect("skill dir");
    std::fs::write(skill.join("SKILL.md"), "---\nname: project-skill\n---\n").expect("skill");
    write_project_profile(
        &repo_override,
        "architect",
        "---\npermission: worker\nskills: project-skill\n---\nproject body\n",
    );
    let overridden = delegate_ok(&mut conn, 200, &repo_override, &leaf_override, Some("architect"));
    assert_eq!(overridden["run"]["work_role"], "architect", "{overridden}");
    assert_eq!(overridden["run"]["role"], "worker", "project profile overrides user: {overridden}");
    kill_and_settle(&mut conn, overridden["run"]["run_id"].as_str().unwrap());

    write_profile(&s.root, "planner", "---\npermission: reviewer\n---\nlowered body\n");
    let (repo_lowered, leaf_lowered) = repo_with_leaf(&s, "repo-lowered", 2, None);
    let lowered = delegate_ok(&mut conn, 201, &repo_lowered, &leaf_lowered, Some("planner"));
    assert_eq!(lowered["run"]["work_role"], "planner", "{lowered}");
    assert_eq!(lowered["run"]["role"], "reviewer", "user profile lowers permission: {lowered}");
    kill_and_settle(&mut conn, lowered["run"]["run_id"].as_str().unwrap());

    let (repo_default, leaf_default) = repo_with_leaf(&s, "repo-default", 3, None);
    let defaulted = delegate_ok(&mut conn, 202, &repo_default, &leaf_default, Some("executor"));
    assert_eq!(defaulted["run"]["work_role"], "executor", "{defaulted}");
    assert_eq!(defaulted["run"]["role"], "worker", "missing profiles use default: {defaulted}");
    kill_and_settle(&mut conn, defaulted["run"]["run_id"].as_str().unwrap());
}

#[test]
fn invalid_profiles_fail_closed_without_run_workspace_terminal_or_lease() {
    let s = delegate_session();
    let (repo, leaf) = repo_with_leaf(&s, "repo-invalid", 1, None);
    let mut conn = long_conn(&s);
    let cases = [
        ("architect", "no frontmatter here\n", "invalid_role_profile", "frontmatter"),
        ("reviewer", "---\npermission: planner\n---\nbody\n", "invalid_role_profile", "ceiling"),
        ("executor", "---\nskills: ../escape\n---\nbody\n", "invalid_role_profile", "../escape"),
        ("writer", "---\nskills: missing-skill\n---\nbody\n", "role_skill_not_found", "missing-skill"),
    ];
    for (index, (role_word, text, kind, needle)) in cases.into_iter().enumerate() {
        write_profile(&s.root, role_word, text);
        let reply =
            delegate(&mut conn, 300 + index as u64, &repo, &leaf, Some(role_word), json!(["sh", "-c", "sleep 30"]));
        let err = reply.get("error").unwrap_or_else(|| panic!("profile for {role_word} must fail: {reply}"));
        assert_eq!(err["data"]["kind"], kind, "case {role_word}: {err}");
        let message = err["message"].as_str().unwrap_or_default();
        assert!(message.contains(needle), "case {role_word} message misses {needle:?}: {err}");
        assert_no_side_effects(&s, &mut conn);
    }
}

#[test]
fn current_runs_json_reports_work_role_and_cli_exposes_fields() {
    let s = session();
    seed(&s, "executing", &[]);
    let state_file = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let before: Value = serde_json::from_slice(&std::fs::read(&state_file).expect("core-state file")).expect("json");
    let before_row = before["runs"].as_object().expect("runs object").values().next().expect("run");
    assert_eq!(before_row["work_role"], "coordinator", "stored work_role: {before_row}");
    let mut conn = long_conn(&s);
    let got = conn.call(400, "run.get", json!({"run_id": "run1", "attempt": 1}));
    assert_eq!(got["result"]["work_role"], "coordinator", "{got}");
    assert_eq!(got["result"]["role"], "coordinator", "recorded permission: {got}");
    assert_eq!(got["result"]["leaf"], "leaf", "{got}");

    let ls = torcho(&s, &["--json", "run", "list"]);
    assert!(ls.status.success(), "torcho run list failed: {}", String::from_utf8_lossy(&ls.stderr));
    let listed: Value = serde_json::from_slice(&ls.stdout).expect("ls json");
    let row = listed["runs"].as_array().unwrap().iter().find(|run| run["run_id"] == "run1").unwrap();
    assert_eq!(row["type"], "coordinator", "{listed}");
    let get = torcho(&s, &["--json", "get", "run1", "--full"]);
    assert!(get.status.success(), "torcho get failed: {}", String::from_utf8_lossy(&get.stderr));
    let view: Value = serde_json::from_slice(&get.stdout).expect("get json");
    assert_eq!(view["full"]["work_role"], "coordinator", "{view}");
    assert_eq!(view["full"]["role"], "coordinator", "{view}");
}

#[test]
fn runs_json_without_work_role_is_unreadable() {
    let s = session_stopped();
    seed(&s, "executing", &[]);
    let _ = s.json(&["server", "stop"]);
    let state_file = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let mut doc: Value = serde_json::from_slice(&std::fs::read(&state_file).expect("core-state file")).expect("json");
    doc["runs"]
        .as_object_mut()
        .expect("runs object")
        .values_mut()
        .next()
        .expect("run")
        .as_object_mut()
        .expect("run row")
        .remove("work_role");
    std::fs::write(&state_file, serde_json::to_vec_pretty(&doc).expect("serialize core-state")).expect("write core-state");
    start(&s);
    let status = s.json(&["server", "status"]);
    let unreadable = status["torcho_unreadable_tables"].as_array().cloned().unwrap_or_default();
    assert!(
        unreadable.iter().any(|why| why.as_str().is_some_and(|why| why.contains("missing required work_role"))),
        "missing work_role must reject the file: {status}"
    );
}

fn core_node(s: &Session, node_uuid: &str) -> Value {
    let bytes =
        std::fs::read(s.root.join("state/herdr-core/test/orchestration/core-state.json")).expect("core-state.json");
    let doc: Value = serde_json::from_slice(&bytes).expect("core-state json");
    let run = doc["runs"]
        .as_object()
        .expect("runs object")
        .values()
        .find(|run| run["run_uuid"] == node_uuid)
        .unwrap_or_else(|| panic!("run {node_uuid} missing from {doc}"));
    doc["nodes"][run["node_uuid"].as_str().expect("node uuid")].clone()
}

#[test]
fn delegated_nodes_record_code_writers_and_refuse_self_signoff() {
    use herdr_core::orchestration::authority::KIND_SELF_VERIFICATION_DENIED;
    use herdr_core::orchestration::core_sm::{NodeEvent, NodeRow, NodeState, NodeTransitionContext, apply_node_event};
    let s = delegate_session();
    let mut conn = long_conn(&s);
    let cases = [
        ("architect", false),
        ("planner", false),
        ("executor", true),
        ("reviewer", false),
        ("explorer", false),
        ("verifier", false),
        ("writer", true),
        ("researcher", false),
    ];
    for (index, (role_word, writes_code)) in cases.into_iter().enumerate() {
        let (repo, leaf) = repo_with_leaf(&s, &format!("repo-writers-{index}"), index as u32 + 1, None);
        let result = delegate_ok(&mut conn, 700 + index as u64, &repo, &leaf, Some(role_word));
        let run_id = result["run"]["run_id"].as_str().expect("run id");
        let node = core_node(&s, run_id);
        let agent_uuid = stored_run(&s, run_id)["agent_uuid"].as_str().expect("agent uuid").to_string();
        let writers: Vec<&str> = node["code_writers"]
            .as_array()
            .map(|set| set.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        let expected: Vec<&str> = if writes_code { vec![agent_uuid.as_str()] } else { Vec::new() };
        assert_eq!(writers, expected, "role {role_word} code writers: {node}");

        let mut row: NodeRow = serde_json::from_value(node).expect("node row");
        row.state = NodeState::Verifying;
        let signed = apply_node_event(
            &mut row,
            NodeEvent::VerificationPassed,
            &NodeTransitionContext { actor_agent_uuid: Some(agent_uuid), ..Default::default() },
        );
        if writes_code {
            let denied = signed.expect_err("the recorded code writer cannot sign its own node");
            assert_eq!(denied.kind, KIND_SELF_VERIFICATION_DENIED, "role {role_word} self signoff");
            apply_node_event(
                &mut row,
                NodeEvent::VerificationPassed,
                &NodeTransitionContext { actor_agent_uuid: Some("independent-verifier".into()), ..Default::default() },
            )
            .expect("an independent verifier signs the node");
        } else {
            signed.expect("a read-only role wrote no code and may sign");
        }
        assert_eq!(row.state, NodeState::Completed, "role {role_word}");
        kill_and_settle(&mut conn, run_id);
    }
}
