#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, attach_tspec_bin, delegate_call, session_stopped, start};
use common::{Conn, Session, get, wait_until, wait_until_for};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

const LEAF_ID: &str = "22222222-2222-4222-8222-222222222222";

fn rpc(conn: &mut Conn, id: u64, method: &str, params: Value) -> Value {
    conn.call(id, method, params)
}

fn long_conn(s: &Session) -> Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(Duration::from_secs(60))).expect("read timeout");
    Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git").args(args).current_dir(dir).output().expect("git runs");
    assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn init_repo(root: &Path, name: &str) -> PathBuf {
    let repo = root.join(name);
    std::fs::create_dir_all(repo.join("crates/a/src")).expect("repo dirs");
    std::fs::create_dir_all(repo.join("docs")).expect("docs dir");
    std::fs::create_dir_all(repo.join(".torcho/tspec/changes/reuse/specs/demo")).expect("change");
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["config", "user.email", "t@t.t"]);
    git(&repo, &["config", "user.name", "t"]);
    std::fs::write(repo.join("crates/a/src/lib.rs"), "one\n").expect("seed");
    std::fs::write(repo.join("docs/guide.md"), "docs\n").expect("docs");
    std::fs::write(repo.join(".torcho/tspec/config.yaml"), "schema: spec-driven-org\n").expect("config");
    std::fs::write(
        repo.join(".torcho/tspec/changes/reuse/.tspec.yaml"),
        "schema: spec-driven-org\nid: b28f4d53-1e7a-4c9b-932d-5a6e1b8d4f44\nslug: reuse\nstate: active\ncreated: 2026-12-12\n",
    )
    .expect("change marker");
    std::fs::write(
        repo.join(".torcho/tspec/changes/reuse/proposal.org"),
        "#+TITLE: Proposal\n\n* Why\n\nBecause tests need it.\n",
    )
    .expect("proposal");
    std::fs::write(
        repo.join(".torcho/tspec/changes/reuse/design.org"),
        "#+TITLE: Design\n\n* Context\nTests need a valid design artifact.\n\n* Architecture & Module Breakdown\nA single test change owns the repository fixture.\n\n* Approach\nCreate the change files and commit them in the scratch repository.\n\n* Risks & Boundaries\nOnly test fixtures are affected; no production behavior changes.\n",
    )
    .expect("design");
    std::fs::write(
        repo.join(".torcho/tspec/changes/reuse/specs/demo/spec.org"),
        "#+TITLE: Spec Delta\n\n* Purpose\n\nDemo capability for tests.\n\n* ADDED Requirements\n\n** Requirement: Demo works\nThe system SHALL work.\n\n*** Scenario: It works\n- *WHEN* asked\n- *THEN* it works\n",
    )
    .expect("spec");
    std::fs::write(
        repo.join(".torcho/tspec/changes/reuse/tasks.org"),
        format!(
            "#+TITLE: Tasks\n#+STARTUP: num\n#+TSPEC_TASK_MODEL: workflow-v1\n#+TODO: TODO DOING WAITING | DONE CANCELLED ABORTED\n\n* TODO Demo parent\n:PROPERTIES:\n:ID: 11111111-1111-4111-8111-111111111111\n:END:\nParent.\n** TODO Demo leaf\n:PROPERTIES:\n:ID: {LEAF_ID}\n:FILES: crates/a\n:END:\nDo the thing.\n"
        ),
    )
    .expect("tasks");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "seed"]);
    repo
}

fn started_session() -> Session {
    let mut s = session_stopped();
    s.env.push(("HC_QUIET_MS".into(), "300".into()));
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node must be available on PATH");
    start(&s);
    s
}

fn delegate_live(s: &Session, repo: &Path, accept: Value, program: Value) -> Value {
    let mut conn = long_conn(s);
    let reply = delegate_call(
        &mut conn,
        1,
        json!({
            "checkout": repo.display().to_string(),
            "change": "reuse",
            "leaf_id": LEAF_ID,
            "coordinator_token": COORDINATOR,
            "accept": accept,
            "program": program,
        }),
    );
    reply.get("result").cloned().unwrap_or_else(|| panic!("run.delegate failed: {reply}"))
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

fn delegate_direct_live(s: &Session, repo: &Path, task_id: &str, accept: Value, program: Value) -> Value {
    register_repo(s, repo);
    let mut conn = long_conn(s);
    let reply = delegate_call(
        &mut conn,
        1,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": task_id,
            "files": ["crates/a"],
            "coordinator_token": COORDINATOR,
            "accept": accept,
            "program": program,
        }),
    );
    reply.get("result").cloned().unwrap_or_else(|| panic!("run.delegate failed: {reply}"))
}

fn delegate_direct_verifier_live(s: &Session, repo: &Path, task_id: &str, accept: Value, program: Value) -> Value {
    register_repo(s, repo);
    let mut conn = long_conn(s);
    let reply = delegate_call(
        &mut conn,
        1,
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": task_id,
            "files": ["crates/a"],
            "role": "verifier",
            "coordinator_token": COORDINATOR,
            "accept": accept,
            "program": program,
        }),
    );
    reply.get("result").cloned().unwrap_or_else(|| panic!("run.delegate failed: {reply}"))
}

fn core_state(s: &Session) -> Value {
    let path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    serde_json::from_slice(&std::fs::read(path).expect("core-state")).expect("core-state json")
}

fn stored_run(s: &Session, run_id: &str) -> Value {
    core_state(s)["runs"][run_id].clone()
}

fn wait_stored_run(s: &Session, run_id: &str) -> Value {
    wait_until_for("delegated run reaches core-state.json", Duration::from_secs(30), || {
        let run = stored_run(s, run_id);
        run.is_object() && run["terminal"].is_string() && run["workspace_id"].is_string()
    });
    stored_run(s, run_id)
}

fn terminals_state(s: &Session) -> Value {
    let path = s.root.join("state/herdr-core/test/terminals.json");
    serde_json::from_slice(&std::fs::read(path).expect("terminals")).expect("terminals json")
}

fn terminal_record(s: &Session, address: &str) -> Value {
    terminals_state(s)["terminals"]
        .as_object()
        .expect("terminals map")
        .values()
        .find(|row| row["address"] == address)
        .cloned()
        .unwrap_or_else(|| panic!("terminal {address} missing"))
}

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).expect("clock").as_millis() as u64
}

fn capability_program(path: &Path) -> Value {
    json!([
        "sh",
        "-c",
        format!("printf '%s|%s' \"$TORCHO_LEASE_TOKEN\" \"$TORCHO_LEASE_GENERATION\" > '{}'; sleep 60", path.display()),
    ])
}

fn wait_capability(path: &Path) -> (String, u64) {
    wait_until("run writes its capability", || {
        std::fs::read_to_string(path).is_ok_and(|text| {
            text.split_once('|')
                .is_some_and(|(token, generation)| token.len() == 64 && generation.parse::<u64>().is_ok())
        })
    });
    let text = std::fs::read_to_string(path).expect("capability file");
    let (token, generation) = text.split_once('|').expect("token|generation");
    (token.to_string(), generation.parse().expect("generation"))
}

fn issue_grant(conn: &mut Conn, id: u64, grant_id: &str, grantee: Value, action: &str, scope: &str) -> Value {
    issue_grant_actions(conn, id, grant_id, grantee, &[(action, scope)])
}

fn issue_grant_actions(
    conn: &mut Conn,
    id: u64,
    grant_id: &str,
    grantee: Value,
    actions: &[(&str, &str)],
) -> Value {
    let rules: Vec<Value> =
        actions.iter().map(|(action, scope)| json!({"action": action, "scope": scope, "tier": "allow"})).collect();
    let reply = rpc(
        conn,
        id,
        "authority.issue",
        json!({
            "child": {
                "grant_id": grant_id,
                "parent_grant_id": null,
                "issuer": {"kind": "human", "id": "owner"},
                "grantee": grantee,
                "domain": "project_authority",
                "rules": rules,
                "expires_at_ms": now_ms() + 3_600_000,
                "budget_limit": null,
                "revocation_epoch": 0,
                "one_time": false,
                "consumed": false,
                "status": "active",
                "bound_params_digest": null,
                "preset": null,
                "source": null,
                "content_digest": null,
            },
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(reply.get("result").is_some(), "issue {grant_id}: {reply}");
    reply["result"].clone()
}

fn settle_audit(s: &Session) -> Vec<Value> {
    let path = s.root.join("state/herdr-core/test/orchestration/settle-audit.jsonl");
    match std::fs::read_to_string(&path) {
        Ok(text) => text.lines().map(|line| serde_json::from_str(line).expect("settle audit json")).collect(),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(err) => panic!("settle audit read: {err}"),
    }
}

fn revisions(s: &Session, run_id: &str, node_uuid: &str, agent_uuid: &str) -> (u64, u64, u64) {
    let doc = core_state(s);
    (
        doc["runs"][run_id]["revision"].as_u64().expect("run revision"),
        doc["nodes"][node_uuid]["revision"].as_u64().expect("node revision"),
        doc["agents"][agent_uuid]["revision"].as_u64().expect("agent revision"),
    )
}

fn run_list(conn: &mut Conn, id: u64, repo: &Path, extra: Value) -> Value {
    let mut params = json!({
        "checkout": repo.display().to_string(),
        "change": "reuse",
        "leaf_id": LEAF_ID,
        "coordinator_token": COORDINATOR,
    });
    if let (Some(object), Some(extra)) = (params.as_object_mut(), extra.as_object()) {
        for (key, value) in extra {
            object.insert(key.clone(), value.clone());
        }
    }
    rpc(conn, id, "run.list", params)
}

fn retarget_direct(conn: &mut Conn, id: u64, repo: &Path, to: &str, extra: Value) -> Value {
    let mut params = json!({
        "checkout": repo.display().to_string(),
        "direct": true,
        "task_id": "retarget-task",
        "to": to,
        "prompt": "next task",
        "files": ["crates/a"],
        "program": [],
        "accept": ["true"],
        "coordinator_token": COORDINATOR,
    });
    if let (Some(object), Some(extra)) = (params.as_object_mut(), extra.as_object()) {
        for (key, value) in extra {
            object.insert(key.clone(), value.clone());
        }
    }
    rpc(conn, id, "run.delegate", params)
}

fn workspace_view(s: &Session, workspace_id: &str) -> Value {
    let mut conn = long_conn(s);
    let reply = rpc(&mut conn, 90, "workspace.list", json!({}));
    reply["result"]["workspaces"]
        .as_array()
        .expect("workspaces")
        .iter()
        .find(|workspace| workspace["workspace_id"] == workspace_id)
        .cloned()
        .unwrap_or_else(|| panic!("workspace {workspace_id} missing: {reply}"))
}

fn workspace_path(s: &Session, workspace_id: &str) -> String {
    workspace_view(s, workspace_id)["path"].as_str().expect("path").to_string()
}

#[test]
fn live_accept_and_settle_preserves_terminal_and_exposes_reuse_candidate() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let delegated = delegate_live(&s, &repo, json!(["true"]), json!(["sh", "-c", "sleep 60"]));
    let run_id = delegated["run"]["run_id"].as_str().expect("run id").to_string();
    let terminal = delegated["terminal"].as_str().expect("terminal").to_string();
    let workspace_id = delegated["workspace_id"].as_str().expect("workspace id").to_string();
    let run = wait_stored_run(&s, &run_id);
    let node_uuid = run["node_uuid"].as_str().expect("node uuid").to_string();
    let agent_uuid = run["agent_uuid"].as_str().expect("agent uuid").to_string();
    let workspace = PathBuf::from(workspace_path(&s, &workspace_id));
    wait_until("live terminal has a pid", || get(&s, &terminal)["pid"].is_number());
    wait_until("run is active", || {
        let state = core_state(&s);
        state["nodes"][&node_uuid]["state"] == "active" && state["agents"][&agent_uuid]["state"] == "active"
    });

    std::fs::write(workspace.join("crates/a/src/lib.rs"), "branch delta\n").expect("branch delta");
    git(&workspace, &["add", "crates/a/src/lib.rs"]);
    git(&workspace, &["commit", "-qm", "branch delta"]);

    let mut conn = long_conn(&s);
    issue_grant_actions(
        &mut conn,
        2,
        "coordinator-verify",
        json!({"kind": "human", "id": "coordinator"}),
        &[("VerificationPassed", "*"), ("operation:authority_issue", "*"), ("operation:delegate", "*")],
    );
    issue_grant(&mut conn, 3, "agent-write", json!({"kind": "agent", "id": agent_uuid}), "code:write", "crates/a");

    let before = core_state(&s);
    let run_revision = before["runs"][&run_id]["revision"].as_u64().expect("run revision");
    let node_revision = before["nodes"][&node_uuid]["revision"].as_u64().expect("node revision");
    let agent_revision = before["agents"][&agent_uuid]["revision"].as_u64().expect("agent revision");
    let terminal_before = terminal_record(&s, &terminal);

    let accepted = rpc(
        &mut conn,
        4,
        "run.accept",
        json!({
            "run_uuid": run_id,
            "attempt": 1,
            "run_revision": run_revision,
            "node_revision": node_revision,
            "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    let accepted = accepted.get("result").unwrap_or_else(|| panic!("run.accept failed: {accepted}")).clone();
    let acceptance = accepted["acceptance"].clone();
    assert_eq!(acceptance["phase"], "passed", "{accepted}");
    assert_eq!(accepted["run_revision"], run_revision + 2, "{accepted}");
    assert_eq!(accepted["node"]["revision"], node_revision, "{accepted}");
    assert_eq!(accepted["agent"]["revision"], agent_revision, "{accepted}");
    let acceptance_id = acceptance["acceptance_id"].as_str().expect("acceptance id").to_string();

    let settled = rpc(
        &mut conn,
        5,
        "run.settle",
        json!({
            "run_uuid": run_id,
            "attempt": 1,
            "run_revision": accepted["run_revision"],
            "node_revision": accepted["node"]["revision"],
            "agent_revision": accepted["agent"]["revision"],
            "acceptance_id": acceptance_id,
            "coordinator_token": COORDINATOR,
        }),
    );
    let settled = settled.get("result").unwrap_or_else(|| panic!("run.settle failed: {settled}")).clone();
    assert_eq!(settled["node"]["state"], "completed", "{settled}");
    assert_eq!(settled["agent"]["state"], "idle", "{settled}");
    assert_eq!(settled["run"]["state"], "completed", "{settled}");
    assert_eq!(settled["run_revision"], run_revision + 3, "{settled}");
    assert_eq!(settled["node"]["revision"], node_revision + 1, "{settled}");
    assert_eq!(settled["agent"]["revision"], agent_revision + 1, "{settled}");

    let after = core_state(&s);
    let settled_run = &after["runs"][&run_id];
    assert_eq!(settled_run["outcome"], "completed", "{settled_run}");
    assert!(settled_run["last_exit"].get("code").is_none(), "no synthesized exit: {settled_run}");
    assert!(settled_run["last_exit"].get("signal").is_none(), "no synthesized exit: {settled_run}");
    assert_eq!(settled_run["terminal"], terminal, "{settled_run}");
    assert_eq!(settled_run["workspace_id"], workspace_id, "{settled_run}");
    assert_eq!(after["nodes"][&node_uuid]["state"], "completed", "{after}");
    assert_eq!(after["agents"][&agent_uuid]["state"], "idle", "{after}");
    assert_eq!(after["worktree_bindings"][&workspace_id], agent_uuid, "{after}");

    let tm_get = get(&s, &terminal);
    assert_eq!(tm_get["state"], "live", "terminal stays live: {tm_get}");
    assert_eq!(tm_get["pid"], terminal_before["pid"], "{tm_get}");
    let terminal_after = terminal_record(&s, &terminal);
    assert_eq!(terminal_after["created_ms"], terminal_before["created_ms"], "{terminal_after}");
    assert_eq!(terminal_after["program_started_ms"], terminal_before["program_started_ms"], "{terminal_after}");

    let listed = rpc(
        &mut conn,
        6,
        "run.list",
        json!({
            "checkout": repo.display().to_string(),
            "change": "reuse",
            "leaf_id": LEAF_ID,
            "coordinator_token": COORDINATOR,
        }),
    );
    let rows = listed["result"]["reuse_candidates"].as_array().expect("reuse candidates");
    let candidate = rows
        .iter()
        .find(|row| row["agent_uuid"] == agent_uuid)
        .unwrap_or_else(|| panic!("settled live agent missing from reuse candidates: {listed}"));
    assert_eq!(candidate["run_id"], run_id, "{candidate}");
    assert_eq!(candidate["attempt"], 1, "{candidate}");
    assert_eq!(candidate["source"], "git", "{candidate}");
    assert_eq!(candidate["git"]["changed_files"], 1, "{candidate}");
    assert_eq!(candidate["git"]["dispatcher_branch"], "main", "{candidate}");
    assert!(candidate["git"]["candidate_branch"].as_str().is_some_and(|branch| branch != "main"), "{candidate}");
    assert_eq!(candidate["read_status"], "missing", "{candidate}");
    assert!(candidate["score"].as_u64().is_some_and(|score| score > 0), "{candidate}");
    assert_eq!(after["agents"][&agent_uuid]["node_queue"], json!([]), "{after}");
    assert_eq!(core_state(&s)["runs"].as_object().map(|runs| runs.len()), Some(1));
    assert_eq!(core_state(&s)["nodes"].as_object().map(|nodes| nodes.len()), Some(1));
    assert_eq!(core_state(&s)["agents"].as_object().map(|agents| agents.len()), Some(1));
    let audit = settle_audit(&s);
    assert_eq!(
        audit.iter().filter(|event| event["operation"] == "run.accept" && event["outcome"] == "committed").count(),
        2,
        "accepting and passed events: {audit:?}"
    );
    let settled_event = audit
        .iter()
        .find(|event| event["operation"] == "run.settle" && event["outcome"] == "committed")
        .expect("settle committed audit");
    assert_eq!(settled_event["principal"], "human:coordinator", "{settled_event}");
    assert_eq!(settled_event["run_before_revision"], run_revision + 2, "{settled_event}");
    assert_eq!(settled_event["run_after_revision"], run_revision + 3, "{settled_event}");
    let audit_text = std::fs::read_to_string(s.root.join("state/herdr-core/test/orchestration/settle-audit.jsonl"))
        .expect("audit text");
    assert!(!audit_text.contains(COORDINATOR), "coordinator token must not reach audit");
    assert!(!audit_text.contains("GOT-"), "terminal text must not reach audit");

    drop(conn);
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn live_accept_commits_accepting_before_commands_and_stores_no_output() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let started = s.root.join("acceptance-started");
    let run_log = s.root.join("acceptance-runs.log");
    let stdout_secret = s.root.join("acceptance-stdout-secret");
    let stderr_secret = s.root.join("acceptance-stderr-secret");
    std::fs::write(&stdout_secret, "ACCEPTANCE-OUTPUT-SECRET").expect("stdout secret");
    std::fs::write(&stderr_secret, "ACCEPTANCE-ERR-SECRET").expect("stderr secret");
    let command = format!(
        "cat '{}'; cat '{}' >&2; echo run >> '{}'; touch '{}'; sleep 2; true",
        stdout_secret.display(),
        stderr_secret.display(),
        run_log.display(),
        started.display()
    );
    let delegated =
        delegate_direct_live(&s, &repo, "accepting-phase", json!([command]), json!(["sh", "-c", "sleep 60"]));
    let run_id = delegated["run"]["run_id"].as_str().expect("run id").to_string();
    let run = wait_stored_run(&s, &run_id);
    let node_uuid = run["node_uuid"].as_str().expect("node uuid").to_string();
    let agent_uuid = run["agent_uuid"].as_str().expect("agent uuid").to_string();
    let mut conn = long_conn(&s);
    issue_grant(
        &mut conn,
        2,
        "coordinator-verify",
        json!({"kind": "human", "id": "coordinator"}),
        "VerificationPassed",
        "*",
    );
    let (run_revision, node_revision, agent_revision) = revisions(&s, &run_id, &node_uuid, &agent_uuid);
    let params = json!({
        "run_uuid": run_id,
        "attempt": 1,
        "run_revision": run_revision,
        "node_revision": node_revision,
        "agent_revision": agent_revision,
        "coordinator_token": COORDINATOR,
    });
    let accepted = std::thread::scope(|scope| {
        let handle = scope.spawn(|| {
            let mut conn = long_conn(&s);
            rpc(&mut conn, 3, "run.accept", params)
        });
        wait_until_for("acceptance command starts", Duration::from_secs(15), || started.exists());
        let during = core_state(&s);
        assert_eq!(during["runs"][&run_id]["acceptance_record"]["phase"], "accepting", "{during}");
        assert_eq!(during["runs"][&run_id]["revision"], run_revision + 1, "{during}");
        assert_eq!(during["nodes"][&node_uuid]["state"], "active", "{during}");
        assert_eq!(during["agents"][&agent_uuid]["state"], "active", "{during}");
        let during_terminal = terminal_record(&s, delegated["terminal"].as_str().expect("terminal"));
        assert_eq!(during_terminal["state"], "live", "{during_terminal}");
        let mut list_conn = long_conn(&s);
        let listed = run_list(&mut list_conn, 20, &repo, json!({}));
        assert!(
            listed["result"]["reuse_candidates"]
                .as_array()
                .is_none_or(|rows| rows.iter().all(|row| row["agent_uuid"] != agent_uuid)),
            "live terminal with active Agent is not reusable: {listed}"
        );
        handle.join().expect("accept thread")
    });
    let accepted = accepted.get("result").unwrap_or_else(|| panic!("run.accept failed: {accepted}")).clone();
    assert_eq!(accepted["acceptance"]["phase"], "passed", "{accepted}");
    assert_eq!(accepted["run_revision"], run_revision + 2, "{accepted}");
    assert_eq!(accepted["node"]["revision"], node_revision, "{accepted}");
    assert_eq!(accepted["agent"]["revision"], agent_revision, "{accepted}");
    assert_eq!(accepted["acceptance"]["outcomes"][0]["exit_code"], 0, "{accepted}");
    let acceptance_text = serde_json::to_string(&accepted["acceptance"]).expect("acceptance json");
    assert!(!acceptance_text.contains("ACCEPTANCE-OUTPUT-SECRET"), "{acceptance_text}");
    assert!(!acceptance_text.contains("ACCEPTANCE-ERR-SECRET"), "{acceptance_text}");
    let state_text = std::fs::read_to_string(s.root.join("state/herdr-core/test/orchestration/core-state.json"))
        .expect("core-state text");
    assert!(!state_text.contains("ACCEPTANCE-OUTPUT-SECRET"), "command stdout persisted");
    assert!(!state_text.contains("ACCEPTANCE-ERR-SECRET"), "command stderr persisted");
    assert!(!state_text.contains(COORDINATOR), "coordinator token persisted");
    assert_eq!(std::fs::read_to_string(&run_log).expect("run log").lines().count(), 1);

    let repeated = rpc(
        &mut conn,
        4,
        "run.accept",
        json!({
            "run_uuid": run_id,
            "attempt": 1,
            "run_revision": run_revision,
            "node_revision": node_revision,
            "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(repeated["error"]["data"]["kind"], "acceptance_already_recorded", "{repeated}");
    assert_eq!(std::fs::read_to_string(&run_log).expect("run log").lines().count(), 1, "commands ran once");
    let repeat_again = rpc(
        &mut conn,
        5,
        "run.accept",
        json!({
            "run_uuid": run_id,
            "attempt": 1,
            "run_revision": run_revision,
            "node_revision": node_revision,
            "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(repeat_again["error"]["data"]["kind"], "acceptance_already_recorded", "{repeat_again}");
    assert_eq!(revisions(&s, &run_id, &node_uuid, &agent_uuid).0, run_revision + 2, "revisions unchanged");
    let audit_text = std::fs::read_to_string(s.root.join("state/herdr-core/test/orchestration/settle-audit.jsonl"))
        .expect("audit text");
    assert!(!audit_text.contains("ACCEPTANCE-OUTPUT-SECRET"), "command stdout leaked into audit");
    assert!(!audit_text.contains("ACCEPTANCE-ERR-SECRET"), "command stderr leaked into audit");
    let audit = settle_audit(&s);
    assert_eq!(
        audit.iter().filter(|event| event["operation"] == "run.accept" && event["outcome"] == "refused").count(),
        1,
        "repeated refusal deduplicates: {audit:?}"
    );
    drop(conn);
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn live_accept_refuses_bad_credentials_missing_grant_and_self_verification() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let cap_file = s.root.join("target-cap.txt");
    let delegated = delegate_direct_live(&s, &repo, "accept-refusals", json!(["true"]), capability_program(&cap_file));
    let run_id = delegated["run"]["run_id"].as_str().expect("run id").to_string();
    let run = wait_stored_run(&s, &run_id);
    let node_uuid = run["node_uuid"].as_str().expect("node uuid").to_string();
    let agent_uuid = run["agent_uuid"].as_str().expect("agent uuid").to_string();
    assert!(run["bound_pid"].is_number(), "live binding established: {run}");
    let (run_revision, node_revision, agent_revision) = revisions(&s, &run_id, &node_uuid, &agent_uuid);
    let (capability, generation) = wait_capability(&cap_file);
    let mut conn = long_conn(&s);

    let both = rpc(
        &mut conn,
        2,
        "run.accept",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": run_revision, "node_revision": node_revision, "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR, "run_capability": capability, "run_generation": generation,
        }),
    );
    assert_eq!(both["error"]["data"]["kind"], "invalid_params", "{both}");
    let neither = rpc(
        &mut conn,
        3,
        "run.accept",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": run_revision, "node_revision": node_revision, "agent_revision": agent_revision,
        }),
    );
    assert_eq!(neither["error"]["data"]["kind"], "invalid_params", "{neither}");
    let no_generation = rpc(
        &mut conn,
        4,
        "run.accept",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": run_revision, "node_revision": node_revision, "agent_revision": agent_revision,
            "run_capability": capability,
        }),
    );
    assert_eq!(no_generation["error"]["data"]["kind"], "invalid_params", "{no_generation}");

    let missing_grant = rpc(
        &mut conn,
        5,
        "run.accept",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": run_revision, "node_revision": node_revision, "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(
        matches!(missing_grant["error"]["data"]["kind"].as_str(), Some("permission_denied" | "needs_authority")),
        "{missing_grant}"
    );
    let self_verify = rpc(
        &mut conn,
        6,
        "run.accept",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": run_revision, "node_revision": node_revision, "agent_revision": agent_revision,
            "run_capability": capability, "run_generation": generation,
        }),
    );
    assert_eq!(self_verify["error"]["data"]["kind"], "self_verification_denied", "{self_verify}");
    let after_refusals = stored_run(&s, &run_id);
    assert!(after_refusals["acceptance_record"].is_null(), "no acceptance recorded: {after_refusals}");
    assert_eq!(revisions(&s, &run_id, &node_uuid, &agent_uuid), (run_revision, node_revision, agent_revision));

    issue_grant(
        &mut conn,
        7,
        "coordinator-verify",
        json!({"kind": "human", "id": "coordinator"}),
        "VerificationPassed",
        "*",
    );
    let accepted = rpc(
        &mut conn,
        8,
        "run.accept",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": run_revision, "node_revision": node_revision, "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    let accepted = accepted.get("result").unwrap_or_else(|| panic!("run.accept failed: {accepted}")).clone();
    assert_eq!(accepted["acceptance"]["phase"], "passed", "{accepted}");
    assert_eq!(accepted["acceptance"]["verifier"]["principal"], json!({"kind": "human", "id": "coordinator"}));
    assert_eq!(accepted["acceptance"]["verifier"]["credential_kind"], "coordinator_token");
    assert_eq!(accepted["run_revision"], run_revision + 2, "{accepted}");
    drop(conn);
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn live_independent_verifier_acceptance_enables_settlement() {
    let s = started_session();
    let target_repo = init_repo(&s.root, "target");
    let verifier_repo = init_repo(&s.root, "verifier");
    let target_cap = s.root.join("target-cap.txt");
    let verifier_cap = s.root.join("verifier-cap.txt");
    let target = delegate_direct_live(&s, &target_repo, "target-run", json!(["true"]), capability_program(&target_cap));
    let verifier = delegate_direct_verifier_live(
        &s,
        &verifier_repo,
        "verifier-run",
        json!(["true"]),
        capability_program(&verifier_cap),
    );
    let target_id = target["run"]["run_id"].as_str().expect("target run id").to_string();
    let target_run = wait_stored_run(&s, &target_id);
    let node_uuid = target_run["node_uuid"].as_str().expect("node uuid").to_string();
    let agent_uuid = target_run["agent_uuid"].as_str().expect("agent uuid").to_string();
    let verifier_id = verifier["run"]["run_id"].as_str().expect("verifier run id").to_string();
    let verifier_run = wait_stored_run(&s, &verifier_id);
    let verifier_agent = verifier_run["agent_uuid"].as_str().expect("verifier agent").to_string();
    let (verifier_token, verifier_generation) = wait_capability(&verifier_cap);
    let (_target_token, _target_generation) = wait_capability(&target_cap);
    let (run_revision, node_revision, agent_revision) = revisions(&s, &target_id, &node_uuid, &agent_uuid);
    let mut conn = long_conn(&s);
    issue_grant(
        &mut conn,
        2,
        "verifier-verify",
        json!({"kind": "agent", "id": verifier_agent}),
        "VerificationPassed",
        "*",
    );
    let accepted = rpc(
        &mut conn,
        3,
        "run.accept",
        json!({
            "run_uuid": target_id, "attempt": 1,
            "run_revision": run_revision, "node_revision": node_revision, "agent_revision": agent_revision,
            "run_capability": verifier_token, "run_generation": verifier_generation,
        }),
    );
    let accepted = accepted.get("result").unwrap_or_else(|| panic!("run.accept failed: {accepted}")).clone();
    assert_eq!(accepted["acceptance"]["phase"], "passed", "{accepted}");
    assert_eq!(
        accepted["acceptance"]["verifier"]["principal"],
        json!({"kind": "agent", "id": verifier_agent}),
        "{accepted}"
    );
    assert_eq!(accepted["acceptance"]["verifier"]["credential_kind"], "run_capability");
    let acceptance_id = accepted["acceptance"]["acceptance_id"].as_str().expect("acceptance id");
    let settled = rpc(
        &mut conn,
        4,
        "run.settle",
        json!({
            "run_uuid": target_id, "attempt": 1,
            "run_revision": accepted["run_revision"], "node_revision": accepted["node"]["revision"],
            "agent_revision": accepted["agent"]["revision"], "acceptance_id": acceptance_id,
            "coordinator_token": COORDINATOR,
        }),
    );
    let settled = settled.get("result").unwrap_or_else(|| panic!("run.settle failed: {settled}")).clone();
    assert_eq!(settled["node"]["state"], "completed", "{settled}");
    assert_eq!(settled["agent"]["state"], "idle", "{settled}");
    let verifier_after = stored_run(&s, &verifier_id);
    assert_eq!(verifier_after["settlement"], Value::Null, "verifier run is untouched: {verifier_after}");
    assert!(verifier_after["acceptance_record"].is_null(), "{verifier_after}");
    drop(conn);
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn live_settle_refuses_reported_or_rejected_acceptance() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let delegated = delegate_direct_live(
        &s,
        &repo,
        "no-acceptance",
        json!(["echo failure-output; exit 7"]),
        json!([
            "sh",
            "-c",
            "printf '\\033]7501;state=working\\033\\\\'; sleep 0.2; printf '\\033]7501;state=done\\033\\\\'; printf '\\033]7501;state=idle\\033\\\\'; sleep 60"
        ]),
    );
    let run_id = delegated["run"]["run_id"].as_str().expect("run id").to_string();
    let terminal = delegated["terminal"].as_str().expect("terminal").to_string();
    let run = wait_stored_run(&s, &run_id);
    let node_uuid = run["node_uuid"].as_str().expect("node uuid").to_string();
    let agent_uuid = run["agent_uuid"].as_str().expect("agent uuid").to_string();
    wait_until_for("live terminal reports a completed turn", Duration::from_secs(20), || {
        get(&s, &terminal)["status"]["state"] == "idle"
    });
    let after_turn = core_state(&s);
    assert_eq!(after_turn["runs"][&run_id]["settlement"], Value::Null, "{after_turn}");
    assert_eq!(after_turn["nodes"][&node_uuid]["state"], "active", "{after_turn}");
    assert_eq!(after_turn["agents"][&agent_uuid]["state"], "active", "{after_turn}");
    let mut conn = long_conn(&s);
    issue_grant(
        &mut conn,
        2,
        "coordinator-verify",
        json!({"kind": "human", "id": "coordinator"}),
        "VerificationPassed",
        "*",
    );
    let reported = rpc(
        &mut conn,
        3,
        "run.report",
        json!({
            "run_id": run_id,
            "attempt": 1,
            "status": "preserved",
            "location": "reports/probe.txt",
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(reported.get("result").is_some(), "run.report failed: {reported}");
    wait_until_for("report persisted", Duration::from_secs(15), || {
        stored_run(&s, &run_id)["report"]["status"] == "preserved"
    });
    let (run_revision, node_revision, agent_revision) = revisions(&s, &run_id, &node_uuid, &agent_uuid);
    let missing = rpc(
        &mut conn,
        4,
        "run.settle",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": run_revision, "node_revision": node_revision, "agent_revision": agent_revision,
            "acceptance_id": "missing", "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(missing["error"]["data"]["kind"], "acceptance_not_recorded", "{missing}");
    let rejected = rpc(
        &mut conn,
        5,
        "run.accept",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": run_revision, "node_revision": node_revision, "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    let rejected = rejected.get("result").unwrap_or_else(|| panic!("run.accept failed: {rejected}")).clone();
    assert_eq!(rejected["acceptance"]["phase"], "rejected", "{rejected}");
    assert_eq!(rejected["acceptance"]["failure_code"], "command_failed", "{rejected}");
    assert_eq!(rejected["acceptance"]["outcomes"][0]["exit_code"], 7, "{rejected}");
    assert_eq!(rejected["node"]["state"], "active", "{rejected}");
    assert_eq!(rejected["agent"]["state"], "active", "{rejected}");
    let refused = rpc(
        &mut conn,
        6,
        "run.settle",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": rejected["run_revision"], "node_revision": rejected["node"]["revision"],
            "agent_revision": rejected["agent"]["revision"],
            "acceptance_id": rejected["acceptance"]["acceptance_id"].as_str().expect("acceptance id"),
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(refused["error"]["data"]["kind"], "acceptance_rejected", "{refused}");
    let after = stored_run(&s, &run_id);
    assert_eq!(after["settlement"], Value::Null, "{after}");
    assert_eq!(after["revision"], rejected["run_revision"], "{after}");
    assert_eq!(core_state(&s)["nodes"][&node_uuid]["state"], "active");
    assert_eq!(core_state(&s)["agents"][&agent_uuid]["state"], "active");
    assert_eq!(get(&s, &terminal)["state"], "live");
    drop(conn);
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn live_settle_refuses_bad_tokens_stale_revisions_dirty_worktrees_and_head_changes() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let delegated =
        delegate_direct_live(&s, &repo, "settle-refusals", json!(["true"]), json!(["sh", "-c", "sleep 60"]));
    let run_id = delegated["run"]["run_id"].as_str().expect("run id").to_string();
    let terminal = delegated["terminal"].as_str().expect("terminal").to_string();
    let workspace_id = delegated["workspace_id"].as_str().expect("workspace id").to_string();
    let workspace = PathBuf::from(workspace_path(&s, &workspace_id));
    let run = wait_stored_run(&s, &run_id);
    let node_uuid = run["node_uuid"].as_str().expect("node uuid").to_string();
    let agent_uuid = run["agent_uuid"].as_str().expect("agent uuid").to_string();
    let mut conn = long_conn(&s);
    issue_grant(
        &mut conn,
        2,
        "coordinator-verify",
        json!({"kind": "human", "id": "coordinator"}),
        "VerificationPassed",
        "*",
    );
    let (run_revision, node_revision, agent_revision) = revisions(&s, &run_id, &node_uuid, &agent_uuid);
    let accepted = rpc(
        &mut conn,
        3,
        "run.accept",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": run_revision, "node_revision": node_revision, "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    let accepted = accepted.get("result").unwrap_or_else(|| panic!("run.accept failed: {accepted}")).clone();
    assert_eq!(accepted["acceptance"]["phase"], "passed", "{accepted}");
    let acceptance_id = accepted["acceptance"]["acceptance_id"].as_str().expect("acceptance id").to_string();
    let settle = |conn: &mut Conn, id: u64, run_rev: u64, token: Value, extra: Value| {
        let mut params = json!({
            "run_uuid": run_id.clone(), "attempt": 1,
            "run_revision": run_rev,
            "node_revision": accepted["node"]["revision"],
            "agent_revision": accepted["agent"]["revision"],
            "acceptance_id": acceptance_id.clone(),
            "coordinator_token": token,
        });
        if let (Some(object), Some(extra)) = (params.as_object_mut(), extra.as_object()) {
            for (key, value) in extra {
                object.insert(key.clone(), value.clone());
            }
        }
        rpc(conn, id, "run.settle", params)
    };

    let no_token = settle(&mut conn, 4, accepted["run_revision"].as_u64().unwrap(), Value::Null, json!({}));
    assert_eq!(no_token["error"]["data"]["kind"], "role_denied", "{no_token}");
    let wrong_token =
        settle(&mut conn, 5, accepted["run_revision"].as_u64().unwrap(), json!("cd".repeat(32)), json!({}));
    assert_eq!(wrong_token["error"]["data"]["kind"], "role_denied", "{wrong_token}");
    let worker_capability = settle(
        &mut conn,
        6,
        accepted["run_revision"].as_u64().unwrap(),
        Value::Null,
        json!({"run_capability": "ef".repeat(32), "run_generation": 1}),
    );
    assert!(
        matches!(worker_capability["error"]["data"]["kind"].as_str(), Some("invalid_params" | "role_denied")),
        "{worker_capability}"
    );
    let stale = settle(&mut conn, 7, accepted["run_revision"].as_u64().unwrap() - 1, json!(COORDINATOR), json!({}));
    assert_eq!(stale["error"]["data"]["kind"], "revision_conflict", "{stale}");
    let settled_rev = accepted["run_revision"].as_u64().unwrap();
    assert!(
        matches!(stale["error"]["data"]["kind"].as_str(), Some(kind) if kind != "exit_not_proven" && kind != "exit_nonzero")
    );

    std::fs::write(workspace.join("dirty.txt"), "dirty\n").expect("dirty file");
    let dirty = settle(&mut conn, 8, settled_rev, json!(COORDINATOR), json!({}));
    assert_eq!(dirty["error"]["data"]["kind"], "workspace_dirty", "{dirty}");
    assert!(dirty["error"]["data"]["kind"] != "exit_not_proven" && dirty["error"]["data"]["kind"] != "exit_nonzero");
    std::fs::remove_file(workspace.join("dirty.txt")).expect("clean dirty file");

    std::fs::write(workspace.join("crates/a/src/lib.rs"), "moved head\n").expect("head change");
    git(&workspace, &["add", "crates/a/src/lib.rs"]);
    git(&workspace, &["commit", "-qm", "move head"]);
    let head_changed = settle(&mut conn, 9, settled_rev, json!(COORDINATOR), json!({}));
    assert_eq!(head_changed["error"]["data"]["kind"], "head_changed", "{head_changed}");
    assert!(
        head_changed["error"]["data"]["kind"] != "exit_not_proven"
            && head_changed["error"]["data"]["kind"] != "exit_nonzero"
    );
    let after = stored_run(&s, &run_id);
    assert_eq!(after["settlement"], Value::Null, "no settlement on refused requests: {after}");
    assert_eq!(after["revision"], settled_rev, "{after}");
    assert_eq!(core_state(&s)["nodes"][&node_uuid]["state"], "active");
    assert_eq!(core_state(&s)["agents"][&agent_uuid]["state"], "active");
    assert_eq!(get(&s, &terminal)["state"], "live");
    drop(conn);
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn live_terminal_exit_wins_the_race_and_keeps_the_finish_path() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let release = s.root.join("release-terminal");
    let script = format!("while [ ! -e '{}' ]; do sleep 0.1; done; exit 3", release.display());
    let delegated = delegate_direct_live(&s, &repo, "terminal-exit", json!(["true"]), json!(["sh", "-c", script]));
    let run_id = delegated["run"]["run_id"].as_str().expect("run id").to_string();
    let terminal = delegated["terminal"].as_str().expect("terminal").to_string();
    let run = wait_stored_run(&s, &run_id);
    let node_uuid = run["node_uuid"].as_str().expect("node uuid").to_string();
    let agent_uuid = run["agent_uuid"].as_str().expect("agent uuid").to_string();
    let mut conn = long_conn(&s);
    issue_grant(
        &mut conn,
        2,
        "coordinator-verify",
        json!({"kind": "human", "id": "coordinator"}),
        "VerificationPassed",
        "*",
    );
    let (run_revision, node_revision, agent_revision) = revisions(&s, &run_id, &node_uuid, &agent_uuid);
    let accepted = rpc(
        &mut conn,
        3,
        "run.accept",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": run_revision, "node_revision": node_revision, "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    let accepted = accepted.get("result").unwrap_or_else(|| panic!("run.accept failed: {accepted}")).clone();
    assert_eq!(accepted["acceptance"]["phase"], "passed", "{accepted}");
    std::fs::write(&release, b"release\n").expect("release terminal");
    wait_until_for("terminal exit observed by finish path", Duration::from_secs(20), || {
        let doc = core_state(&s);
        doc["runs"][&run_id]["last_exit"]["code"] == 3 && doc["nodes"][&node_uuid]["state"] != "active"
    });
    let (exit_run_revision, exit_node_revision, exit_agent_revision) = revisions(&s, &run_id, &node_uuid, &agent_uuid);
    let refused = rpc(
        &mut conn,
        4,
        "run.settle",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": exit_run_revision, "node_revision": exit_node_revision,
            "agent_revision": exit_agent_revision,
            "acceptance_id": accepted["acceptance"]["acceptance_id"],
            "coordinator_token": COORDINATOR,
        }),
    );
    let kind = refused["error"]["data"]["kind"].as_str().expect("typed refusal");
    assert!(
        matches!(kind, "node_not_active" | "agent_not_active" | "terminal_not_live" | "revision_conflict"),
        "terminal exit wins the race: {refused}"
    );
    assert_ne!(kind, "exit_not_proven", "live guard did not reuse exit blockers");
    assert_ne!(kind, "exit_nonzero", "live guard did not reuse exit blockers");
    let after = stored_run(&s, &run_id);
    assert_eq!(after["settlement"], Value::Null, "{after}");
    assert_eq!(after["last_exit"]["code"], 3, "finish path recorded the real exit: {after}");
    assert_ne!(get(&s, &terminal)["state"], "live");
    drop(conn);
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn live_duplicate_settlement_repairs_only_the_missing_audit() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let delegated =
        delegate_direct_live(&s, &repo, "duplicate-settle", json!(["true"]), json!(["sh", "-c", "sleep 60"]));
    let run_id = delegated["run"]["run_id"].as_str().expect("run id").to_string();
    let run = wait_stored_run(&s, &run_id);
    let node_uuid = run["node_uuid"].as_str().expect("node uuid").to_string();
    let agent_uuid = run["agent_uuid"].as_str().expect("agent uuid").to_string();
    let mut conn = long_conn(&s);
    issue_grant(
        &mut conn,
        2,
        "coordinator-verify",
        json!({"kind": "human", "id": "coordinator"}),
        "VerificationPassed",
        "*",
    );
    let (run_revision, node_revision, agent_revision) = revisions(&s, &run_id, &node_uuid, &agent_uuid);
    let accepted = rpc(
        &mut conn,
        3,
        "run.accept",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": run_revision, "node_revision": node_revision, "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    let accepted = accepted.get("result").unwrap_or_else(|| panic!("run.accept failed: {accepted}")).clone();
    let acceptance_id = accepted["acceptance"]["acceptance_id"].as_str().expect("acceptance id").to_string();
    let settle_params = json!({
        "run_uuid": run_id, "attempt": 1,
        "run_revision": accepted["run_revision"], "node_revision": accepted["node"]["revision"],
        "agent_revision": accepted["agent"]["revision"], "acceptance_id": acceptance_id,
        "coordinator_token": COORDINATOR,
    });
    let settled = rpc(&mut conn, 4, "run.settle", settle_params.clone());
    let settled = settled.get("result").unwrap_or_else(|| panic!("run.settle failed: {settled}")).clone();
    assert_eq!(settled["node"]["state"], "completed", "{settled}");
    let revisions_after = revisions(&s, &run_id, &node_uuid, &agent_uuid);
    let audit_before = settle_audit(&s);
    assert_eq!(audit_before.len(), 3, "{audit_before:?}");
    let duplicate = rpc(&mut conn, 5, "run.settle", settle_params.clone());
    assert_eq!(duplicate["error"]["data"]["kind"], "already_settled", "{duplicate}");
    assert_eq!(settle_audit(&s).len(), audit_before.len(), "no duplicate audit");
    assert_eq!(revisions(&s, &run_id, &node_uuid, &agent_uuid), revisions_after, "no revision change");

    std::fs::remove_file(s.root.join("state/herdr-core/test/orchestration/settle-audit.jsonl")).expect("remove audit");
    let repaired = rpc(&mut conn, 6, "run.settle", settle_params.clone());
    assert_eq!(repaired["error"]["data"]["kind"], "already_settled", "{repaired}");
    let repaired_audit = settle_audit(&s);
    assert_eq!(repaired_audit.len(), 1, "one committed event repaired: {repaired_audit:?}");
    assert_eq!(repaired_audit[0]["operation"], "run.settle");
    assert_eq!(repaired_audit[0]["outcome"], "committed");
    let repeat = rpc(&mut conn, 7, "run.settle", settle_params);
    assert_eq!(repeat["error"]["data"]["kind"], "already_settled", "{repeat}");
    assert_eq!(settle_audit(&s).len(), 1, "repair is idempotent");
    assert_eq!(revisions(&s, &run_id, &node_uuid, &agent_uuid), revisions_after);
    drop(conn);
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn live_settled_candidate_respects_reuse_gates_without_auto_dispatch() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let delegated = delegate_direct_live(&s, &repo, "reuse-gates", json!(["true"]), json!(["sh", "-c", "sleep 60"]));
    let run_id = delegated["run"]["run_id"].as_str().expect("run id").to_string();
    let terminal = delegated["terminal"].as_str().expect("terminal").to_string();
    let workspace_id = delegated["workspace_id"].as_str().expect("workspace id").to_string();
    let workspace = PathBuf::from(workspace_path(&s, &workspace_id));
    let run = wait_stored_run(&s, &run_id);
    let node_uuid = run["node_uuid"].as_str().expect("node uuid").to_string();
    let agent_uuid = run["agent_uuid"].as_str().expect("agent uuid").to_string();
    let agent_handle = delegated["agent_handle"].as_str().expect("delegated agent handle");
    assert!(!agent_handle.is_empty(), "no terminal-bound handle: {delegated}");
    let mut conn = long_conn(&s);
    issue_grant_actions(
        &mut conn,
        2,
        "coordinator-verify",
        json!({"kind": "human", "id": "coordinator"}),
        &[("VerificationPassed", "*"), ("operation:delegate", "*")],
    );
    let (run_revision, node_revision, agent_revision) = revisions(&s, &run_id, &node_uuid, &agent_uuid);
    let accepted = rpc(
        &mut conn,
        3,
        "run.accept",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": run_revision, "node_revision": node_revision, "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    let accepted = accepted.get("result").unwrap_or_else(|| panic!("run.accept failed: {accepted}")).clone();
    let settled = rpc(
        &mut conn,
        4,
        "run.settle",
        json!({
            "run_uuid": run_id, "attempt": 1,
            "run_revision": accepted["run_revision"], "node_revision": accepted["node"]["revision"],
            "agent_revision": accepted["agent"]["revision"],
            "acceptance_id": accepted["acceptance"]["acceptance_id"],
            "coordinator_token": COORDINATOR,
        }),
    );
    let settled = settled.get("result").unwrap_or_else(|| panic!("run.settle failed: {settled}")).clone();
    assert_eq!(settled["node"]["state"], "completed", "{settled}");

    let listed = run_list(&mut conn, 5, &repo, json!({}));
    let candidate = listed["result"]["reuse_candidates"]
        .as_array()
        .expect("reuse candidates")
        .iter()
        .find(|row| row["agent_uuid"] == agent_uuid)
        .unwrap_or_else(|| panic!("settled candidate missing: {listed}"))
        .clone();
    assert_eq!(candidate["run_id"], run_id, "{candidate}");
    assert_eq!(candidate["agent_uuid"], agent_uuid, "{candidate}");
    assert_eq!(candidate["agent_handle"], agent_handle, "{candidate}");
    assert_eq!(core_state(&s)["runs"][&run_id]["node_uuid"], node_uuid);
    assert_eq!(core_state(&s)["runs"][&run_id]["workspace_id"], workspace_id);
    assert_eq!(core_state(&s)["runs"][&run_id]["terminal"], terminal);

    let before_dirty = core_state(&s);
    std::fs::write(workspace.join("dirty.txt"), "dirty\n").expect("dirty file");
    let dirty_list = run_list(&mut conn, 6, &repo, json!({}));
    assert!(
        dirty_list["result"]["reuse_candidates"]
            .as_array()
            .is_none_or(|rows| rows.iter().all(|row| row["agent_uuid"] != agent_uuid)),
        "dirty candidate must be excluded: {dirty_list}"
    );
    let refused = retarget_direct(&mut conn, 7, &repo, agent_handle, json!({}));
    assert_eq!(refused["error"]["data"]["kind"], "worktree_dirty", "{refused}");
    let after = core_state(&s);
    assert_eq!(
        after["runs"].as_object().map(|rows| rows.len()),
        before_dirty["runs"].as_object().map(|rows| rows.len()),
        "no automatic dispatch after settlement"
    );
    assert_eq!(
        after["nodes"].as_object().map(|rows| rows.len()),
        before_dirty["nodes"].as_object().map(|rows| rows.len())
    );
    assert_eq!(
        after["agents"].as_object().map(|rows| rows.len()),
        before_dirty["agents"].as_object().map(|rows| rows.len())
    );
    assert_eq!(after["agents"][&agent_uuid]["state"], "idle", "{after}");
    assert_eq!(after["agents"][&agent_uuid]["node_queue"], json!([]), "{after}");
    assert_eq!(get(&s, &terminal)["state"], "live");
    drop(conn);
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn live_accept_refuses_empty_acceptance_without_recording() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let delegated = delegate_direct_live(&s, &repo, "empty-acceptance", json!([]), json!(["sh", "-c", "sleep 60"]));
    let run_id = delegated["run"]["run_id"].as_str().expect("run id").to_string();
    let terminal = delegated["terminal"].as_str().expect("terminal").to_string();
    let run = wait_stored_run(&s, &run_id);
    assert_eq!(run["acceptance"], json!([]), "{run}");
    let node_uuid = run["node_uuid"].as_str().expect("node uuid").to_string();
    let agent_uuid = run["agent_uuid"].as_str().expect("agent uuid").to_string();
    wait_until("empty-acceptance run is active", || {
        let state = core_state(&s);
        state["nodes"][&node_uuid]["state"] == "active" && state["agents"][&agent_uuid]["state"] == "active"
    });
    let mut conn = long_conn(&s);
    issue_grant(
        &mut conn,
        2,
        "coordinator-verify",
        json!({"kind": "human", "id": "coordinator"}),
        "VerificationPassed",
        "*",
    );
    let (run_revision, node_revision, agent_revision) = revisions(&s, &run_id, &node_uuid, &agent_uuid);
    let before_audit = settle_audit(&s);
    let refused = rpc(
        &mut conn,
        3,
        "run.accept",
        json!({
            "run_uuid": run_id,
            "attempt": 1,
            "run_revision": run_revision,
            "node_revision": node_revision,
            "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(refused["error"]["data"]["kind"], "acceptance_not_recorded", "{refused}");
    assert!(
        refused["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("no declared acceptance commands")),
        "{refused}"
    );
    let after = core_state(&s);
    assert_eq!(after["runs"][&run_id]["revision"], run_revision, "{after}");
    assert!(after["runs"][&run_id]["acceptance_record"].is_null(), "{after}");
    assert_eq!(after["nodes"][&node_uuid]["state"], "active", "{after}");
    assert_eq!(after["agents"][&agent_uuid]["state"], "active", "{after}");
    assert_eq!(get(&s, &terminal)["state"], "live");
    let audit = settle_audit(&s);
    assert_eq!(audit.len(), before_audit.len() + 1, "one refusal recorded: {audit:?}");
    let refusal = audit.last().expect("refusal audit");
    assert_eq!(refusal["operation"], "run.accept", "{refusal}");
    assert_eq!(refusal["outcome"], "refused", "{refusal}");
    assert_eq!(refusal["refusal_code"], "acceptance_not_recorded", "{refusal}");
    assert_eq!(refusal["run_before_revision"], run_revision, "{refusal}");
    assert_eq!(refusal["run_after_revision"], run_revision, "{refusal}");
    let repeated = rpc(
        &mut conn,
        4,
        "run.accept",
        json!({
            "run_uuid": run_id,
            "attempt": 1,
            "run_revision": run_revision,
            "node_revision": node_revision,
            "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(repeated["error"]["data"]["kind"], "acceptance_not_recorded", "{repeated}");
    assert_eq!(settle_audit(&s).len(), audit.len(), "repeated empty-command refusal is deduplicated");
    drop(conn);
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn live_settled_candidate_with_residual_queue_is_not_reusable() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let requester_repo = init_repo(&s.root, "requester-repo");
    let delegated = delegate_direct_live(&s, &repo, "residual-queue", json!(["true"]), json!(["sh", "-c", "sleep 60"]));
    let run_id = delegated["run"]["run_id"].as_str().expect("run id").to_string();
    let terminal = delegated["terminal"].as_str().expect("terminal").to_string();
    let run = wait_stored_run(&s, &run_id);
    let node_uuid = run["node_uuid"].as_str().expect("node uuid").to_string();
    let agent_uuid = run["agent_uuid"].as_str().expect("agent uuid").to_string();
    let agent_handle = delegated["agent_handle"].as_str().expect("delegated agent handle");
    assert!(!agent_handle.is_empty(), "no terminal-bound handle: {delegated}");
    wait_until("candidate run is active", || {
        let state = core_state(&s);
        state["nodes"][&node_uuid]["state"] == "active" && state["agents"][&agent_uuid]["state"] == "active"
    });
    let mut conn = long_conn(&s);
    issue_grant_actions(
        &mut conn,
        2,
        "coordinator-verify",
        json!({"kind": "human", "id": "coordinator"}),
        &[
            ("VerificationPassed", "*"),
            ("operation:delegate", "*"),
            ("operation:workspace_create", "*"),
            ("operation:authority_write_scope_request", "*"),
        ],
    );
    let (run_revision, node_revision, agent_revision) = revisions(&s, &run_id, &node_uuid, &agent_uuid);
    let accepted = rpc(
        &mut conn,
        3,
        "run.accept",
        json!({
            "run_uuid": run_id,
            "attempt": 1,
            "run_revision": run_revision,
            "node_revision": node_revision,
            "agent_revision": agent_revision,
            "coordinator_token": COORDINATOR,
        }),
    );
    let accepted = accepted.get("result").unwrap_or_else(|| panic!("run.accept failed: {accepted}")).clone();
    let settled = rpc(
        &mut conn,
        4,
        "run.settle",
        json!({
            "run_uuid": run_id,
            "attempt": 1,
            "run_revision": accepted["run_revision"],
            "node_revision": accepted["node"]["revision"],
            "agent_revision": accepted["agent"]["revision"],
            "acceptance_id": accepted["acceptance"]["acceptance_id"],
            "coordinator_token": COORDINATOR,
        }),
    );
    let settled = settled.get("result").unwrap_or_else(|| panic!("run.settle failed: {settled}")).clone();
    assert_eq!(settled["node"]["state"], "completed", "{settled}");
    assert_eq!(settled["agent"]["state"], "idle", "{settled}");

    let listed = run_list(&mut conn, 5, &repo, json!({}));
    assert!(
        listed["result"]["reuse_candidates"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|row| row["agent_uuid"] == agent_uuid)),
        "settled live candidate must be reusable before the residual queue: {listed}"
    );

    let requester = delegate_direct_live(
        &s,
        &requester_repo,
        "residual-queue-requester",
        json!(["true"]),
        json!(["sh", "-c", "sleep 60"]),
    );
    let requester_run_id = requester["run"]["run_id"].as_str().expect("requester run id").to_string();
    let requester_workspace_id = requester["workspace_id"].as_str().expect("requester workspace").to_string();
    let requester_run = wait_stored_run(&s, &requester_run_id);
    let requester_node_uuid = requester_run["node_uuid"].as_str().expect("requester node").to_string();
    let requester_agent_uuid = requester_run["agent_uuid"].as_str().expect("requester agent").to_string();
    wait_until("requester run is active", || {
        let state = core_state(&s);
        state["nodes"][&requester_node_uuid]["state"] == "active"
            && state["agents"][&requester_agent_uuid]["state"] == "active"
    });
    let requester_generation =
        workspace_view(&s, &requester_workspace_id)["generation"].as_u64().expect("requester generation");
    let submitted = rpc(
        &mut conn,
        6,
        "authority.write_scope_request",
        json!({
            "request_id": "live-residual-queue",
            "requester_agent_uuid": requester_agent_uuid,
            "node_uuid": requester_node_uuid,
            "worktree_uuid": requester_workspace_id,
            "worktree_generation": requester_generation,
            "scope_version": 1,
            "permission_epoch": 0,
            "delta_digest": "live-residual-queue-delta",
            "requested_scopes": [{"kind": "file", "value": "crates/a/src/lib.rs"}],
            "approver_agent_uuid": agent_uuid,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(submitted.get("result").is_some(), "write_scope_request failed: {submitted}");
    let decision_uuid = submitted["result"]["queued_decision_node"].as_str().expect("queued decision node").to_string();

    let residual = core_state(&s);
    assert_eq!(residual["agents"][&agent_uuid]["state"], "idle", "{residual}");
    let queued = residual["agents"][&agent_uuid]["node_queue"].as_array().expect("node queue");
    assert_eq!(queued.len(), 1, "settled agent must hold one residual queue entry: {residual}");
    assert_eq!(queued[0]["node_uuid"], decision_uuid, "{residual}");
    assert_eq!(residual["nodes"][&decision_uuid]["state"], "ready", "{residual}");
    assert_eq!(residual["nodes"][&decision_uuid]["node_kind"], "decision", "{residual}");
    assert_eq!(get(&s, &terminal)["state"], "live", "the reuse blocker is the queue, not the terminal");

    let listed = run_list(&mut conn, 7, &repo, json!({}));
    assert!(
        listed["result"]["reuse_candidates"]
            .as_array()
            .is_none_or(|rows| rows.iter().all(|row| row["agent_uuid"] != agent_uuid)),
        "settled candidate with a residual queue must be excluded: {listed}"
    );
    let before_retarget = core_state(&s);
    let refused = retarget_direct(&mut conn, 8, &repo, agent_handle, json!({}));
    assert_eq!(refused["error"]["data"]["kind"], "precondition_unmet", "{refused}");
    assert!(
        refused["error"]["message"].as_str().is_some_and(|message| message.contains("still has queued nodes")),
        "{refused}"
    );
    let after = core_state(&s);
    assert_eq!(
        after["runs"].as_object().map(|rows| rows.len()),
        before_retarget["runs"].as_object().map(|rows| rows.len()),
        "refused retarget creates no run: {after}"
    );
    assert_eq!(
        after["nodes"].as_object().map(|rows| rows.len()),
        before_retarget["nodes"].as_object().map(|rows| rows.len()),
        "refused retarget creates no node: {after}"
    );
    assert_eq!(
        after["agents"].as_object().map(|rows| rows.len()),
        before_retarget["agents"].as_object().map(|rows| rows.len()),
        "refused retarget creates no agent: {after}"
    );
    let remaining = after["agents"][&agent_uuid]["node_queue"].as_array().expect("node queue");
    assert_eq!(remaining.len(), 1, "residual queue entry remains: {after}");
    assert_eq!(remaining[0]["node_uuid"], decision_uuid, "{after}");
    assert_eq!(after["nodes"][&decision_uuid]["state"], "ready", "residual decision stays queued: {after}");
    drop(conn);
    let _ = s.hc(&["server", "stop"]);
}
