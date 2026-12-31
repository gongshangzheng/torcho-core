#![cfg(unix)]

mod common;

use common::orchestration::{
    COORDINATOR, attach_tspec_bin, session_stopped, start, torcho_bin, workspace_create as rpc_workspace_create,
};
use common::{Conn, Session};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

const AGENT_ID: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const AGENT_HANDLE: &str = "executor-1";
const SEED_NODE: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const SEED_RUN: &str = "seed-run-agent";
const DISPATCHER_NODE: &str = "dddddddddddddddddddddddddddddddd";
const DISPATCHER_RUN: &str = "seed-run-dispatcher";
const SECOND_AGENT_ID: &str = "abababababababababababababababab";
const SECOND_AGENT_HANDLE: &str = "executor-2";
const SECOND_NODE: &str = "cccccccccccccccccccccccccccccccc";
const SECOND_RUN: &str = "seed-run-agent-2";
const ACTIVE_AGENT_ID: &str = "adadadadadadadadadadadadadadadad";
const ACTIVE_AGENT_HANDLE: &str = "executor-3";
const ACTIVE_NODE: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
const ACTIVE_RUN: &str = "seed-run-agent-3";
const LEAF_ID: &str = "22222222-2222-4222-8222-222222222222";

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

fn git_ok(dir: &Path, args: &[&str]) -> bool {
    Command::new("git").args(args).current_dir(dir).status().expect("git runs").success()
}

fn torcho(s: &Session, args: &[&str]) -> Output {
    s.program(torcho_bin()).args(args).output().expect("torcho runs")
}

fn torcho_tty(s: &Session, args: &[&str]) -> Output {
    let script = r#"import os, pty, sys
binary, *args = sys.argv[1:]
pid, fd = pty.fork()
if pid == 0:
    os.execv(binary, [binary, *args])
out = b""
while True:
    try:
        chunk = os.read(fd, 4096)
    except OSError:
        break
    if not chunk:
        break
    out += chunk
_, status = os.waitpid(pid, 0)
os.write(1, out)
if os.WIFEXITED(status):
    raise SystemExit(os.WEXITSTATUS(status))
raise SystemExit(128 + os.WTERMSIG(status))
"#;
    let mut cmd = s.program("python3");
    cmd.arg("-c").arg(script).arg(torcho_bin()).args(args);
    cmd.output().expect("torcho TTY run")
}

fn rpc(conn: &mut Conn, id: u64, method: &str, params: Value) -> Value {
    conn.call(id, method, params)
}

fn core_state(s: &Session) -> Value {
    let path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    serde_json::from_slice(&std::fs::read(path).expect("core-state")).expect("core-state json")
}

fn edit_core_state(s: &Session, edit: impl FnOnce(&mut Value)) {
    let path = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let mut doc: Value = std::fs::read(&path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_else(|| json!({"format_version": 6, "edges": []}));
    edit(&mut doc);
    std::fs::create_dir_all(path.parent().expect("state dir")).expect("state dir");
    std::fs::write(&path, serde_json::to_vec_pretty(&doc).expect("encode")).expect("write core-state");
}

fn init_repo(root: &Path, name: &str) -> PathBuf {
    let repo = root.join(name);
    std::fs::create_dir_all(repo.join("crates/a/src")).expect("repo dirs");
    std::fs::create_dir_all(repo.join("crates/a/tests")).expect("test dirs");
    std::fs::create_dir_all(repo.join("docs")).expect("docs dir");
    std::fs::create_dir_all(repo.join(".torcho/tspec/changes/reuse/specs/demo")).expect("change");
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["config", "user.email", "t@t.t"]);
    git(&repo, &["config", "user.name", "t"]);
    std::fs::write(repo.join("crates/a/src/lib.rs"), "one\n").expect("seed");
    std::fs::write(repo.join("crates/a/src/other.rs"), "two\n").expect("seed");
    std::fs::write(repo.join("crates/a/tests/one.rs"), "tests\n").expect("seed");
    std::fs::write(repo.join("docs/guide.md"), "docs\n").expect("docs");
    std::fs::write(repo.join(".torcho/tspec/config.yaml"), "schema: spec-driven-org\n").expect("config");
    std::fs::write(
        repo.join(".torcho/tspec/changes/reuse/.tspec.yaml"),
        "schema: spec-driven-org\nid: b28f4d53-1e7a-4c9b-932d-5a6e1b8d4f44\nslug: reuse\nstate: active\ncreated: 2026-12-12\n",
    )
    .expect("change marker");
    std::fs::write(repo.join(".torcho/tspec/changes/reuse/proposal.org"), "#+TITLE: Proposal\n").expect("proposal");
    std::fs::write(repo.join(".torcho/tspec/changes/reuse/design.org"), "#+TITLE: Design\n").expect("design");
    std::fs::write(repo.join(".torcho/tspec/changes/reuse/specs/demo/spec.org"), "#+TITLE: Spec\n").expect("spec");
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

fn write_tspec_change(repo: &Path, files: Option<&str>) {
    let files_line = files.map(|files| format!(":FILES: {files}\n")).unwrap_or_default();
    std::fs::write(
        repo.join(".torcho/tspec/changes/reuse/tasks.org"),
        format!(
            "#+TITLE: Tasks\n#+STARTUP: num\n#+TSPEC_TASK_MODEL: workflow-v1\n#+TODO: TODO DOING WAITING | DONE CANCELLED ABORTED\n\n* TODO Demo parent\n:PROPERTIES:\n:ID: 11111111-1111-4111-8111-111111111111\n:END:\nParent.\n** TODO Demo leaf\n:PROPERTIES:\n:ID: {LEAF_ID}\n{files_line}:END:\nDo the thing.\n"
        ),
    )
    .expect("tasks");
    git(repo, &["add", ".torcho/tspec/changes/reuse/tasks.org"]);
    git(repo, &["commit", "-qm", "update leaf files"]);
}

fn workspace_create(s: &Session, repo: &Path, name: &str, branch: &str) -> Value {
    rpc_workspace_create(s, &repo.display().to_string(), name, branch, "HEAD")
}

fn create_idle_agent(workspace: &Value) -> Value {
    json!({
        "agent_uuid": AGENT_ID,
        "handle": AGENT_HANDLE,
        "display_name": "executor seed",
        "revision": 0,
        "state": "idle",
        "worktree_uuid": workspace["workspace_id"],
        "node_queue": [],
        "inbox": [],
        "revocation_epoch": 0,
        "sandbox_state": {"state": "disabled"},
        "window_mode": "visible",
        "terminal_address": "t1",
    })
}

fn seed_node(node_uuid: &str, handle: &str, state: &str, code_writers: Value) -> Value {
    json!({
        "node_uuid": node_uuid,
        "handle": handle,
        "node_kind": "task",
        "title": handle,
        "summary": handle,
        "revision": 1,
        "state": state,
        "attempt": 1,
        "code_writers": code_writers,
    })
}

fn seed_run(run_id: &str, node_uuid: &str, agent_uuid: &str, state: &str, workspace: &Value) -> Value {
    json!({
        "run_id": run_id,
        "node_uuid": node_uuid,
        "agent_uuid": agent_uuid,
        "attempt": 1,
        "state": state,
        "reclaim_policy": "when_done",
        "survival": "ephemeral_parent",
        "role": "worker",
        "work_role": "executor",
        "task": {"change": "", "leaf": "seed-task", "source": "direct"},
        "acceptance": ["true"],
        "claim": {"scope": "proven", "files": ["crates/a/**"], "resources": [], "position": null},
        "terminal": "t1",
        "workspace_id": workspace["workspace_id"],
        "repo_id": workspace["repo_id"],
        "evidence": {"recorded": false},
        "report": {"status": "unknown", "attempt": 0},
        "last_exit": {},
        "created_ms": 1,
        "updated_ms": 1,
        "history": [],
    })
}

fn seed_idle(s: &Session, workspace: &Value) {
    seed_idle_with(s, workspace, |_| {});
}

fn seed_idle_with(s: &Session, workspace: &Value, edit: impl FnOnce(&mut Value)) {
    let stop = s.hc(&["server", "stop"]);
    assert!(stop.status.success(), "server stop: {}", String::from_utf8_lossy(&stop.stderr));
    edit_core_state(s, |doc| {
        doc["agents"][AGENT_ID] = create_idle_agent(workspace);
        doc["nodes"][SEED_NODE] = seed_node(SEED_NODE, "node-1", "completed", json!([AGENT_ID]));
        doc["runs"][SEED_RUN] = seed_run(SEED_RUN, SEED_NODE, AGENT_ID, "completed", workspace);
        doc["worktree_bindings"][workspace["workspace_id"].as_str().expect("workspace id")] = json!(AGENT_ID);
        doc["handle_seq"]["node"] = json!(1);
        edit(doc);
    });
    start(s);
}

fn start_live_terminal(conn: &mut Conn, workspace: &Value) -> Value {
    start_live_terminal_with_label(conn, 1, workspace, "t1", AGENT_HANDLE, AGENT_ID)
}

fn start_live_terminal_at(conn: &mut Conn, request_id: u64, workspace: &Value, address: &str) -> Value {
    let (label, owner) = match address {
        "t1" => (AGENT_HANDLE, AGENT_ID),
        "t2" => (SECOND_AGENT_HANDLE, SECOND_AGENT_ID),
        "t3" => (ACTIVE_AGENT_HANDLE, ACTIVE_AGENT_ID),
        other => panic!("unexpected terminal address {other}"),
    };
    start_live_terminal_with_label(conn, request_id, workspace, address, label, owner)
}

fn start_live_terminal_with_label(
    conn: &mut Conn,
    request_id: u64,
    workspace: &Value,
    address: &str,
    label: &str,
    owner: &str,
) -> Value {
    let launched = rpc(
        conn,
        request_id,
        "terminal.run",
        json!({
            "argv": ["sh", "-c", "read line; echo \"GOT-$line\"; exit 0"],
            "cwd": workspace["path"],
            "name": format!("retarget-session-{address}"),
            "keep": true,
        }),
    );
    let launched = launched.get("result").unwrap_or_else(|| panic!("terminal.run failed: {launched}")).clone();
    assert_eq!(launched["address"], address, "{launched}");
    let assigned = rpc(
        conn,
        request_id + 1000,
        "terminal.label_assign",
        json!({
            "terminal": address,
            "space": herdr_core::terminals::CHILD_LABEL_SPACE,
            "label": label,
            "source": "dispatch",
            "owner": owner,
        }),
    );
    assert!(assigned.get("result").is_some(), "terminal.label_assign failed: {assigned}");
    std::thread::sleep(Duration::from_millis(600));
    launched
}

fn list_target(conn: &mut Conn, request_id: u64, checkout: &Path, extra: Value) -> Value {
    let mut params = json!({
        "checkout": checkout.display().to_string(),
        "change": "reuse",
        "leaf_id": LEAF_ID,
        "coordinator_token": COORDINATOR,
    });
    if let (Some(object), Some(extra)) = (params.as_object_mut(), extra.as_object()) {
        for (key, value) in extra {
            object.insert(key.clone(), value.clone());
        }
    }
    rpc(conn, request_id, "run.list", params)
}

fn candidate<'a>(reply: &'a Value) -> &'a Value {
    reply["result"]["reuse_candidates"]
        .as_array()
        .unwrap_or_else(|| panic!("reuse candidates missing: {reply}"))
        .iter()
        .find(|row| row["agent_uuid"] == AGENT_ID)
        .unwrap_or_else(|| panic!("candidate missing: {reply}"))
}

fn has_candidate(reply: &Value, agent_uuid: &str) -> bool {
    reply["result"]["reuse_candidates"]
        .as_array()
        .is_some_and(|rows| rows.iter().any(|row| row["agent_uuid"] == agent_uuid))
}

fn retarget_direct(conn: &mut Conn, request_id: u64, checkout: &Path, to: &str, prompt: &str) -> Value {
    rpc(
        conn,
        request_id,
        "run.delegate",
        json!({
            "checkout": checkout.display().to_string(),
            "direct": true,
            "task_id": "retarget-task",
            "to": to,
            "prompt": prompt,
            "files": ["crates/a"],
            "program": [],
            "accept": ["true"],
            "coordinator_token": COORDINATOR,
        }),
    )
}

fn retarget_openspec_with_accept(
    conn: &mut Conn,
    request_id: u64,
    checkout: &Path,
    to: &str,
    prompt: &str,
    accept: Value,
) -> Value {
    rpc(
        conn,
        request_id,
        "run.delegate",
        json!({
            "checkout": checkout.display().to_string(),
            "change": "reuse",
            "leaf_id": LEAF_ID,
            "to": to,
            "prompt": prompt,
            "program": [],
            "accept": accept,
            "coordinator_token": COORDINATOR,
        }),
    )
}

fn retarget_openspec(conn: &mut Conn, request_id: u64, checkout: &Path, to: &str, prompt: &str) -> Value {
    retarget_openspec_with_accept(conn, request_id, checkout, to, prompt, json!(["true"]))
}

fn write_agent_session(s: &Session, agent_uuid: &str, lines: &[Value]) {
    let path = s.root.join(format!("state/herdr-core/test/read-sessions/{agent_uuid}.jsonl"));
    std::fs::create_dir_all(path.parent().expect("session dir")).expect("session dir");
    let mut file = std::fs::File::create(&path).expect("session file");
    for line in lines {
        use std::io::Write;
        writeln!(file, "{}", serde_json::to_string(line).expect("encode")).expect("write");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("mode");
    }
}

fn session_ref(s: &Session, agent: &str, path: &Path) -> Value {
    json!({
        "agent": agent,
        "native_session_id": path.display().to_string(),
        "provider": "",
        "model": "",
        "account_home": s.root.display().to_string(),
    })
}

#[test]
fn git_evidence_uses_net_branch_diff_and_matches_structured_files() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let workspace = workspace_create(&s, &repo, "git-net", "feature/git-net");
    let dispatcher_workspace = workspace_create(&s, &repo, "dispatcher", "feature/dispatcher");
    let path = PathBuf::from(workspace["path"].as_str().expect("path"));
    std::fs::write(path.join("crates/a/src/lib.rs"), "changed\n").expect("change");
    git(&path, &["add", "crates/a/src/lib.rs"]);
    git(&path, &["commit", "-qm", "change crates/a"]);
    std::fs::write(path.join("crates/a/src/other.rs"), "reverted\n").expect("change");
    git(&path, &["add", "crates/a/src/other.rs"]);
    git(&path, &["commit", "-qm", "temporary sibling change"]);
    std::fs::write(path.join("crates/a/src/other.rs"), "two\n").expect("restore sibling");
    git(&path, &["add", "crates/a/src/other.rs"]);
    git(&path, &["commit", "-qm", "restore sibling"]);
    std::fs::write(path.join("crates/a/src/lib.rs"), "temporary\n").expect("change");
    git(&path, &["add", "crates/a/src/lib.rs"]);
    git(&path, &["commit", "-qm", "temporary change"]);
    std::fs::write(path.join("crates/a/src/lib.rs"), "changed\n").expect("restore");
    git(&path, &["add", "crates/a/src/lib.rs"]);
    git(&path, &["commit", "-qm", "restore path"]);
    git(&repo, &["checkout", "-q", "main"]);
    std::fs::write(repo.join("docs/guide.md"), "base advance\n").expect("base advance");
    git(&repo, &["add", "docs/guide.md"]);
    git(&repo, &["commit", "-qm", "advance main"]);

    seed_idle_with(&s, &workspace, |doc| {
        doc["runs"][SEED_RUN]["work_role"] = json!("architect");
        let mut dispatcher = seed_run(DISPATCHER_RUN, DISPATCHER_NODE, "dispatcher", "pending", &dispatcher_workspace);
        dispatcher["role"] = json!("planner");
        dispatcher["work_role"] = json!("planner");
        dispatcher["claim"]["files"] = json!(["docs/**"]);
        dispatcher["terminal"] = json!("t2");
        dispatcher["capability_digest"] = json!(common::orchestration::digest(common::orchestration::TOKEN));
        dispatcher["capability_generation"] = json!(1);
        let mut dispatcher_agent = create_idle_agent(&dispatcher_workspace);
        dispatcher_agent["agent_uuid"] = json!("dispatcher");
        dispatcher_agent["handle"] = json!("planner-1");
        dispatcher_agent["terminal_address"] = json!("t2");
        doc["agents"]["dispatcher"] = dispatcher_agent;
        doc["nodes"][DISPATCHER_NODE] = seed_node(DISPATCHER_NODE, "node-dispatcher", "pending", json!([]));
        doc["worktree_bindings"][dispatcher_workspace["workspace_id"].as_str().unwrap()] = json!("dispatcher");
        doc["runs"][DISPATCHER_RUN] = dispatcher;
    });
    let mut conn = long_conn(&s);
    let grant = rpc(
        &mut conn,
        2,
        "authority.issue",
        json!({
            "child": {
                "grant_id": "dispatcher-delegate",
                "parent_grant_id": null,
                "issuer": {"kind": "human", "id": "owner"},
                "grantee": {"kind": "agent", "id": "dispatcher"},
                "domain": "scoped_grant",
                "rules": [
                    {"action": "operation:delegate", "scope": "*", "tier": "allow"},
                    {"action": "code:write", "scope": "crates/a", "tier": "allow"},
                ],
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
    assert!(grant.get("result").is_some(), "issue dispatcher grant: {grant}");
    start_live_terminal(&mut conn, &workspace);
    let reply = list_target(&mut conn, 10, &repo, json!({}));
    assert_eq!(reply["result"]["reuse_target"]["files_declared"], true, "{reply}");
    let first = candidate(&reply);
    assert_eq!(first["source"], "git", "{first}");
    assert_eq!(first["git"]["status"], "observed", "{first}");
    assert_eq!(first["score"], 1, "{first}");
    assert_eq!(first["representative_paths"], json!(["crates/a/src/lib.rs"]), "{first}");
    assert_eq!(first["git"]["dispatcher_branch"], "main", "{first}");
    assert_eq!(first["git"]["candidate_branch"], "feature/git-net", "{first}");
    assert_eq!(first["git"]["changed_files"], 1, "base advance and revert are absent: {first}");
    assert_eq!(first["read_status"], "missing", "{first}");

    let planner = list_target(
        &mut conn,
        13,
        &repo,
        json!({
            "coordinator_token": null, "run_capability": common::orchestration::TOKEN, "run_generation": 1
        }),
    );
    assert_eq!(candidate(&planner)["git"]["dispatcher_branch"], "feature/dispatcher", "{planner}");
    let unauthorized = list_target(&mut conn, 14, &repo, json!({"coordinator_token": null}));
    assert_eq!(unauthorized["error"]["data"]["kind"], "role_denied", "{unauthorized}");

    for file in ["b.rs", "c.rs", "z-detail-only.rs"] {
        std::fs::write(path.join("crates/a/src").join(file), "new\n").expect("candidate file");
    }
    git(&path, &["add", "crates/a/src"]);
    git(&path, &["commit", "-qm", "additional matching paths"]);
    let checkout = repo.to_str().unwrap();
    let args = ["run", "list", "--checkout", checkout, "--change", "reuse", "--leaf-id", LEAF_ID];
    let compact = torcho(&s, &[&["--json"][..], &args].concat());
    assert!(compact.status.success(), "{}", String::from_utf8_lossy(&compact.stderr));
    let compact: Value = serde_json::from_slice(&compact.stdout).expect("recommendation JSON");
    let row = &compact["reuse_candidates"][0];
    assert_eq!(row["agent_handle"], AGENT_HANDLE, "{compact}");
    assert_eq!(row["source"], "git", "{compact}");
    assert_eq!(row["score"], 1);
    assert_eq!(row["git"]["changed_files"], 4);
    assert_eq!(row["representative_paths"], json!(["crates/a/src/b.rs", "crates/a/src/c.rs", "crates/a/src/lib.rs"]));
    assert!(row.get("matched_paths").is_none(), "{row}");
    assert!(compact.get("runs").is_none(), "{compact}");
    let detail = list_target(&mut conn, 15, &repo, json!({"full": true}));
    let paths = candidate(&detail)["matched_paths"].as_array().expect("details");
    assert_eq!(paths.len(), 4);
    assert_eq!(paths[3], "crates/a/src/z-detail-only.rs");

    git(&repo, &["merge", "--no-ff", "--no-edit", "feature/git-net"]);
    let merged = list_target(&mut conn, 12, &repo, json!({}));
    assert_eq!(candidate(&merged)["git"]["changed_files"], 0, "{merged}");

    write_tspec_change(&repo, None);
    let no_files = list_target(&mut conn, 11, &repo, json!({"paths": ["crates/a"], "prompt": "crates/a"}));
    assert_eq!(no_files["result"]["reuse_target"]["files_declared"], false, "{no_files}");
    let candidate = candidate(&no_files);
    assert_eq!(candidate["git"]["status"], "not_requested", "{candidate}");
    assert_eq!(candidate["read_status"], "not_requested", "{candidate}");
    assert_eq!(candidate["score"], 0, "{candidate}");

    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn missing_dispatcher_branch_is_explicit_and_dirty_files_block_reuse() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let workspace = workspace_create(&s, &repo, "legacy-base", "feature/legacy-base");
    let path = PathBuf::from(workspace["path"].as_str().expect("path"));
    seed_idle(&s, &workspace);
    git(&repo, &["checkout", "--detach", "HEAD"]);
    let mut conn = long_conn(&s);
    start_live_terminal(&mut conn, &workspace);

    let legacy = list_target(&mut conn, 20, &repo, json!({}));
    let candidate = candidate(&legacy);
    assert_eq!(candidate["git"]["status"], "missing_base", "{candidate}");
    assert_eq!(candidate["score"], 0, "{candidate}");

    std::fs::write(path.join("crates/a/src/lib.rs"), "dirty\n").expect("dirty");
    std::fs::write(path.join("crates/a/src/other.rs"), "dirty two\n").expect("dirty two");
    let dirty = list_target(&mut conn, 21, &repo, json!({}));
    assert!(
        dirty["result"]["reuse_candidates"].as_array().is_none_or(Vec::is_empty),
        "dirty worktree must be excluded by the safety gate: {dirty}"
    );
    let denied = retarget_direct(&mut conn, 22, &repo, AGENT_HANDLE, "next");
    assert_eq!(denied["error"]["data"]["kind"], "worktree_dirty", "{denied}");
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn recommendations_filter_permissions_occupancy_acceptance_and_keep_explicit_retarget() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let other = init_repo(&s.root, "other");
    let workspace = workspace_create(&s, &repo, "explicit", "feature/explicit");
    let head = git(&repo, &["rev-parse", "HEAD"]).trim().to_string();
    let path = PathBuf::from(workspace["path"].as_str().expect("path"));
    std::fs::write(path.join("crates/a/src/lib.rs"), "branch delta\n").expect("change");
    git(&path, &["add", "crates/a/src/lib.rs"]);
    git(&path, &["commit", "-qm", "branch delta"]);
    seed_idle(&s, &workspace);
    let mut conn = long_conn(&s);
    start_live_terminal(&mut conn, &workspace);

    let cross = list_target(&mut conn, 30, &other, json!({}));
    assert!(cross["result"]["reuse_candidates"].as_array().is_none_or(Vec::is_empty), "{cross}");
    let independent = list_target(&mut conn, 31, &repo, json!({"independent_acceptance": true}));
    assert!(independent["result"]["reuse_candidates"].as_array().is_none_or(Vec::is_empty), "{independent}");
    let ls_independent = torcho(
        &s,
        &[
            "--json",
            "run",
            "list",
            "--checkout",
            repo.to_str().unwrap(),
            "--change",
            "reuse",
            "--leaf-id",
            LEAF_ID,
            "--independent-acceptance",
        ],
    );
    assert!(ls_independent.status.success(), "{}", String::from_utf8_lossy(&ls_independent.stderr));
    let ls_independent_json: Value = serde_json::from_slice(&ls_independent.stdout).expect("ls JSON");
    assert_eq!(ls_independent_json["reuse_candidates"], json!([]), "{ls_independent_json}");
    assert_eq!(ls_independent_json["reuse_target"]["independent_acceptance"], json!(true), "{ls_independent_json}");
    let ls_independent_human = torcho_tty(
        &s,
        &[
            "run",
            "list",
            "--checkout",
            repo.to_str().unwrap(),
            "--change",
            "reuse",
            "--leaf-id",
            LEAF_ID,
            "--independent-acceptance",
        ],
    );
    assert!(ls_independent_human.status.success(), "{}", String::from_utf8_lossy(&ls_independent_human.stdout));
    let human = String::from_utf8_lossy(&ls_independent_human.stdout);
    assert!(
        human.contains("must open new (independent acceptance or blind review)"),
        "human ls must project independent acceptance refusal: {human}"
    );
    let independent_retarget = rpc(
        &mut conn,
        33,
        "run.delegate",
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "retarget-task",
            "to": AGENT_HANDLE,
            "prompt": "fresh context required",
            "files": ["crates/a"],
            "program": [],
            "accept": ["true"],
            "independent_acceptance": true,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(independent_retarget["error"]["data"]["kind"], "precondition_unmet", "{independent_retarget}");
    let cli_independent = torcho(
        &s,
        &[
            "dispatch",
            repo.to_str().unwrap(),
            "independent",
            "--task-id",
            "independent",
            "--to",
            AGENT_HANDLE,
            "--independent-acceptance",
        ],
    );
    assert!(!cli_independent.status.success());
    let cli_error = format!(
        "{}{}",
        String::from_utf8_lossy(&cli_independent.stdout),
        String::from_utf8_lossy(&cli_independent.stderr)
    );
    assert!(cli_error.contains("independent acceptance requires fresh context"), "{cli_error}");

    let answer = rpc(
        &mut conn,
        34,
        "authority.issue",
        json!({
            "child": {
                "grant_id": "agent-write",
                "parent_grant_id": null,
                "issuer": {"kind": "human", "id": "owner"},
                "grantee": {"kind": "agent", "id": AGENT_ID},
                "domain": "scoped_grant",
                "rules": [{"action": "code:write", "scope": "docs", "tier": "allow"}],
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
    assert!(answer.get("result").is_some(), "issue write grant: {answer}");
    let scope_denied = list_target(&mut conn, 35, &repo, json!({}));
    assert!(scope_denied["result"]["reuse_candidates"].as_array().is_none_or(Vec::is_empty), "{scope_denied}");
    let explicit_denied = retarget_direct(&mut conn, 36, &repo, AGENT_HANDLE, "outside scope");
    assert_eq!(explicit_denied["error"]["data"]["kind"], "write_scope_out_of_scope", "{explicit_denied}");

    let fork_combo = rpc(
        &mut conn,
        37,
        "run.delegate",
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "retarget-task",
            "to": AGENT_HANDLE,
            "fork": AGENT_ID,
            "prompt": "combo",
            "program": [],
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(fork_combo["error"]["data"]["kind"], "invalid_params", "{fork_combo}");

    let nodes_before = core_state(&s)["nodes"].as_object().map(|nodes| nodes.len());
    let recomputed = list_target(&mut conn, 38, &repo, json!({}));
    assert_eq!(core_state(&s)["nodes"].as_object().map(|nodes| nodes.len()), nodes_before);
    assert!(recomputed["result"]["reuse_target"].is_object(), "target is read-only: {recomputed}");

    assert_eq!(git(&repo, &["rev-parse", "--abbrev-ref", "HEAD"]).trim(), "main");
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]).trim(), head, "dispatch must not move main");
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn reuse_candidates_rank_two_idle_agents_stably_and_exclude_non_idle() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let workspace_a = workspace_create(&s, &repo, "rank-a", "feature/rank-a");
    let workspace_b = workspace_create(&s, &repo, "rank-b", "feature/rank-b");
    let workspace_c = workspace_create(&s, &repo, "rank-c", "feature/rank-c");
    let path_a = PathBuf::from(workspace_a["path"].as_str().expect("rank-a path"));
    let path_b = PathBuf::from(workspace_b["path"].as_str().expect("rank-b path"));
    std::fs::write(path_a.join("crates/a/src/lib.rs"), "rank a source\n").expect("rank-a source");
    std::fs::write(path_a.join("docs/guide.md"), "rank a docs\n").expect("rank-a docs");
    git(&path_a, &["add", "crates/a/src/lib.rs", "docs/guide.md"]);
    git(&path_a, &["commit", "-qm", "rank-a changes"]);
    std::fs::write(path_b.join("docs/guide.md"), "rank b docs\n").expect("rank-b docs");
    git(&path_b, &["add", "docs/guide.md"]);
    git(&path_b, &["commit", "-qm", "rank-b change"]);
    write_tspec_change(&repo, Some("crates/a,docs"));

    seed_idle_with(&s, &workspace_a, |doc| {
        let mut second = create_idle_agent(&workspace_b);
        second["agent_uuid"] = json!(SECOND_AGENT_ID);
        second["handle"] = json!(SECOND_AGENT_HANDLE);
        second["terminal_address"] = json!("t2");
        doc["agents"][SECOND_AGENT_ID] = second;
        doc["nodes"][SECOND_NODE] = seed_node(SECOND_NODE, "node-2", "completed", json!([SECOND_AGENT_ID]));
        let mut second_run = seed_run(SECOND_RUN, SECOND_NODE, SECOND_AGENT_ID, "completed", &workspace_b);
        second_run["terminal"] = json!("t2");
        doc["runs"][SECOND_RUN] = second_run;
        doc["worktree_bindings"][workspace_b["workspace_id"].as_str().expect("rank-b workspace id")] =
            json!(SECOND_AGENT_ID);

        let mut active = create_idle_agent(&workspace_c);
        active["agent_uuid"] = json!(ACTIVE_AGENT_ID);
        active["handle"] = json!(ACTIVE_AGENT_HANDLE);
        active["state"] = json!("active");
        active["terminal_address"] = json!("t3");
        doc["agents"][ACTIVE_AGENT_ID] = active;
        doc["nodes"][ACTIVE_NODE] = seed_node(ACTIVE_NODE, "node-3", "completed", json!([ACTIVE_AGENT_ID]));
        let mut active_run = seed_run(ACTIVE_RUN, ACTIVE_NODE, ACTIVE_AGENT_ID, "completed", &workspace_c);
        active_run["terminal"] = json!("t3");
        doc["runs"][ACTIVE_RUN] = active_run;
        doc["worktree_bindings"][workspace_c["workspace_id"].as_str().expect("rank-c workspace id")] =
            json!(ACTIVE_AGENT_ID);
        doc["handle_seq"]["node"] = json!(3);
    });
    let mut conn = long_conn(&s);
    start_live_terminal_at(&mut conn, 100, &workspace_a, "t1");
    start_live_terminal_at(&mut conn, 101, &workspace_b, "t2");
    start_live_terminal_at(&mut conn, 102, &workspace_c, "t3");

    let first = list_target(&mut conn, 103, &repo, json!({"full": true}));
    let rows = first["result"]["reuse_candidates"].as_array().expect("reuse candidates");
    assert_eq!(rows.len(), 2, "only idle candidates are returned: {first}");
    assert_eq!(rows[0]["agent_uuid"], json!(AGENT_ID), "{first}");
    assert_eq!(rows[0]["score"], json!(2), "{first}");
    assert_eq!(rows[0]["matched_paths"], json!(["crates/a/src/lib.rs", "docs/guide.md"]), "{first}");
    assert_eq!(rows[1]["agent_uuid"], json!(SECOND_AGENT_ID), "{first}");
    assert_eq!(rows[1]["score"], json!(1), "{first}");
    assert_eq!(rows[1]["matched_paths"], json!(["docs/guide.md"]), "{first}");
    assert!(!has_candidate(&first, ACTIVE_AGENT_ID), "non-idle candidate excluded: {first}");

    let repeat = list_target(&mut conn, 104, &repo, json!({"full": true}));
    assert_eq!(
        repeat["result"]["reuse_candidates"], first["result"]["reuse_candidates"],
        "repeat order is stable: {repeat}"
    );
    let _ = s.hc(&["server", "stop"]);
}

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).expect("clock").as_millis() as u64
}

fn started_session() -> Session {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node must be available on PATH");
    start(&s);
    s
}

#[test]
fn explicit_retarget_preserves_old_attempt_and_uses_leaf_files_for_openspec() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let workspace = workspace_create(&s, &repo, "retarget", "feature/retarget");
    let path = PathBuf::from(workspace["path"].as_str().expect("path"));
    std::fs::write(path.join("crates/a/src/lib.rs"), "branch delta\n").expect("change");
    git(&path, &["add", "crates/a/src/lib.rs"]);
    git(&path, &["commit", "-qm", "branch delta"]);
    seed_idle(&s, &workspace);
    let mut conn = long_conn(&s);
    start_live_terminal(&mut conn, &workspace);
    let agents_before = core_state(&s)["agents"].as_object().map(|agents| agents.len());
    let nodes_before = core_state(&s)["nodes"].as_object().map(|nodes| nodes.len()).unwrap_or(0);
    let workspaces_before =
        rpc(&mut conn, 40, "workspace.list", json!({}))["result"]["workspaces"].as_array().unwrap().len();
    let terminals_before =
        rpc(&mut conn, 41, "terminal.list", json!({"all": true}))["result"]["terminals"].as_array().unwrap().len();
    let branches_before = git(&repo, &["branch", "--list"]);

    let reply = retarget_openspec(&mut conn, 42, &repo, AGENT_HANDLE, "next leaf task");
    let accepted = reply.get("result").unwrap_or_else(|| panic!("retarget failed: {reply}")).clone();
    assert_ne!(accepted["run"]["run_id"], AGENT_ID, "{accepted}");
    assert_eq!(accepted["run"]["agent_uuid"], AGENT_ID, "{accepted}");
    assert_eq!(accepted["run"]["attempt"], 2, "{accepted}");
    assert_eq!(accepted["run"]["workspace_id"], workspace["workspace_id"], "{accepted}");
    assert_eq!(accepted["run"]["claim"]["files"], json!(["crates/a"]), "{accepted}");
    assert_eq!(accepted["terminal"], "t1", "{accepted}");
    assert_eq!(
        rpc(&mut conn, 43, "workspace.list", json!({}))["result"]["workspaces"].as_array().unwrap().len(),
        workspaces_before
    );
    assert_eq!(
        rpc(&mut conn, 44, "terminal.list", json!({"all": true}))["result"]["terminals"].as_array().unwrap().len(),
        terminals_before
    );
    assert_eq!(git(&repo, &["branch", "--list"]), branches_before);
    assert_eq!(core_state(&s)["agents"].as_object().map(|agents| agents.len()), agents_before);
    assert_eq!(core_state(&s)["nodes"].as_object().map(|nodes| nodes.len()), Some(nodes_before + 1));
    assert!(git_ok(&path, &["rev-parse", "HEAD"]));
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn explicit_retarget_refuses_bad_selectors_before_mutation() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let other = init_repo(&s.root, "other");
    let workspace = workspace_create(&s, &repo, "refusal", "feature/refusal");
    seed_idle(&s, &workspace);
    let mut conn = long_conn(&s);
    start_live_terminal(&mut conn, &workspace);
    let nodes_before = core_state(&s)["nodes"].as_object().map(|nodes| nodes.len());

    let fork_combo = rpc(
        &mut conn,
        50,
        "run.delegate",
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "combo",
            "to": AGENT_HANDLE,
            "fork": AGENT_ID,
            "prompt": "combo",
            "program": [],
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(fork_combo["error"]["data"]["kind"], "invalid_params", "{fork_combo}");

    let missing_prompt = rpc(
        &mut conn,
        51,
        "run.delegate",
        json!({
            "checkout": repo.display().to_string(),
            "direct": true,
            "task_id": "promptless",
            "to": AGENT_HANDLE,
            "program": [],
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(missing_prompt["error"]["data"]["kind"], "invalid_params", "{missing_prompt}");
    assert!(missing_prompt["error"]["message"].as_str().unwrap().contains("--prompt"), "{missing_prompt}");

    let unknown = retarget_direct(&mut conn, 52, &repo, "no-such-handle", "next");
    assert_eq!(unknown["error"]["data"]["kind"], "not_found", "{unknown}");

    let cross = retarget_direct(&mut conn, 53, &other, AGENT_HANDLE, "next");
    assert_eq!(cross["error"]["data"]["kind"], "workspace_mismatch", "{cross}");
    assert_eq!(core_state(&s)["nodes"].as_object().map(|nodes| nodes.len()), nodes_before);
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn recommendations_and_explicit_retarget_reject_each_workspace_blocker() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let workspace = workspace_create(&s, &repo, "blocked", "feature/blocked");
    seed_idle_with(&s, &workspace, |doc| {
        doc["agents"][AGENT_ID]["worktree_retention_intent_key"] = json!([AGENT_ID, workspace["workspace_id"]]);
    });
    let mut conn = long_conn(&s);
    start_live_terminal(&mut conn, &workspace);
    let denied = list_target(&mut conn, 60, &repo, json!({}));
    assert!(!has_candidate(&denied, AGENT_ID), "pending retention excluded: {denied}");
    let explicit = retarget_direct(&mut conn, 61, &repo, AGENT_HANDLE, "next");
    assert_eq!(explicit["error"]["data"]["kind"], "workspace_occupied", "{explicit}");
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn recommendation_is_read_only_and_explicit_retarget_returns_a_private_new_generation() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let workspace = workspace_create(&s, &repo, "loop", "feature/loop");
    seed_idle(&s, &workspace);
    let mut conn = long_conn(&s);
    start_live_terminal(&mut conn, &workspace);
    let before = core_state(&s);
    let agents_before = before["agents"].as_object().map(|rows| rows.len());
    let nodes_before = before["nodes"].as_object().map(|rows| rows.len());
    let workspaces_before =
        rpc(&mut conn, 70, "workspace.list", json!({}))["result"]["workspaces"].as_array().unwrap().len();
    let terminals_before =
        rpc(&mut conn, 71, "terminal.list", json!({"all": true}))["result"]["terminals"].as_array().unwrap().len();
    let branches_before = git(&repo, &["branch", "--list"]);

    let listed = list_target(&mut conn, 72, &repo, json!({}));
    assert!(listed["result"]["reuse_target"].is_object(), "{listed}");
    assert!(has_candidate(&listed, AGENT_ID), "{listed}");
    assert_eq!(core_state(&s)["nodes"].as_object().map(|rows| rows.len()), nodes_before);
    assert_eq!(core_state(&s)["agents"].as_object().map(|rows| rows.len()), agents_before);
    assert_eq!(
        rpc(&mut conn, 73, "workspace.list", json!({}))["result"]["workspaces"].as_array().unwrap().len(),
        workspaces_before
    );
    assert_eq!(
        rpc(&mut conn, 74, "terminal.list", json!({"all": true}))["result"]["terminals"].as_array().unwrap().len(),
        terminals_before
    );
    assert_eq!(git(&repo, &["branch", "--list"]), branches_before);

    let accepted = retarget_openspec(&mut conn, 75, &repo, AGENT_HANDLE, "next task")
        .get("result")
        .cloned()
        .unwrap_or_else(|| panic!("retarget failed"));
    let accepted_run_id = accepted["run"]["run_id"].as_str().expect("run id").to_string();
    assert_eq!(accepted["run"]["attempt"], 2, "{accepted}");
    let lease = s.root.join(format!("state/herdr-core/test/orchestration/leases/{AGENT_ID}.json"));
    let credential: Value = serde_json::from_slice(&std::fs::read(&lease).expect("lease file")).expect("lease json");
    let state = core_state(&s);
    let attempt = &state["runs"][&accepted_run_id];
    assert_eq!(credential["attempt"], 2, "{credential}");
    assert_eq!(credential["token"].as_str().map(str::len), Some(64), "{credential}");
    assert_eq!(credential["capability_digest"], attempt["capability_digest"], "{attempt}");
    assert!(credential["generation"].as_u64().unwrap() >= 1, "{credential}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(std::fs::metadata(&lease).unwrap().permissions().mode() & 0o777, 0o600);
    }
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let got = rpc(&mut conn, 76, "run.get", json!({"run_id": accepted_run_id, "attempt": 2}));
        if got["result"]["state"] == "completed" {
            break;
        }
        assert!(Instant::now() < deadline, "attempt 2 did not settle: {got}");
        std::thread::sleep(Duration::from_millis(200));
    }
    let settled = core_state(&s);
    assert_eq!(settled["runs"][SEED_RUN], before["runs"][SEED_RUN]);
    let evidence = &settled["runs"][&accepted_run_id]["evidence"];
    assert_eq!(evidence["recorded"], true);
    assert_eq!(evidence["commit"], git(Path::new(workspace["path"].as_str().unwrap()), &["rev-parse", "HEAD"]).trim());
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn explicit_retarget_verifying_evidence_stays_on_the_new_node_and_attempt() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let workspace = workspace_create(&s, &repo, "verifying", "feature/verifying");
    seed_idle(&s, &workspace);
    let mut conn = long_conn(&s);
    start_live_terminal(&mut conn, &workspace);
    let before = core_state(&s);
    let acceptance_release = s.root.join("verify-release");

    let accepted = retarget_openspec_with_accept(
        &mut conn,
        80,
        &repo,
        AGENT_HANDLE,
        "verify attribution",
        json!([format!("while [ ! -e '{}' ]; do sleep 1; done", acceptance_release.display())]),
    )
    .get("result")
    .cloned()
    .unwrap_or_else(|| panic!("retarget failed"));
    let run_id = accepted["run"]["run_id"].as_str().expect("run id").to_string();
    let node_uuid = accepted["run"]["node_uuid"].as_str().expect("node uuid").to_string();
    assert_eq!(accepted["run"]["attempt"], 2, "{accepted}");
    assert_ne!(node_uuid, SEED_NODE, "{accepted}");

    let deadline = Instant::now() + Duration::from_secs(20);
    let verifying = loop {
        let got = rpc(&mut conn, 81, "run.get", json!({"run_id": run_id, "attempt": 2}));
        if got["result"]["state"] == "verifying" {
            break got;
        }
        assert!(Instant::now() < deadline, "retargeted run did not enter verifying: {got}");
        std::thread::sleep(Duration::from_millis(50));
    };
    let during = core_state(&s);
    assert_eq!(verifying["result"]["node_uuid"], node_uuid.as_str(), "{verifying}");
    assert_eq!(during["nodes"][&node_uuid]["state"], "verifying", "{during}");
    assert_eq!(during["nodes"][&node_uuid]["attempt"], 2, "{during}");
    assert_eq!(during["runs"][&run_id]["node_uuid"], node_uuid.as_str(), "{during}");
    assert_eq!(during["runs"][&run_id]["attempt"], 2, "{during}");
    assert_eq!(during["runs"][&run_id]["evidence"]["recorded"], false, "{during}");
    assert_eq!(during["nodes"][SEED_NODE], before["nodes"][SEED_NODE], "the old node is untouched");
    assert_eq!(during["runs"][SEED_RUN], before["runs"][SEED_RUN], "the old run is untouched");
    std::fs::write(&acceptance_release, b"release\n").expect("release acceptance");

    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let got = rpc(&mut conn, 82, "run.get", json!({"run_id": run_id, "attempt": 2}));
        if got["result"]["state"] == "completed" {
            break;
        }
        assert!(Instant::now() < deadline, "retargeted run did not complete: {got}");
        std::thread::sleep(Duration::from_millis(100));
    }
    let settled = core_state(&s);
    assert_eq!(settled["nodes"][&node_uuid]["state"], "completed", "{settled}");
    assert_eq!(settled["nodes"][&node_uuid]["attempt"], 2, "{settled}");
    assert_eq!(settled["runs"][&run_id]["node_uuid"], node_uuid.as_str(), "{settled}");
    assert_eq!(settled["runs"][&run_id]["attempt"], 2, "{settled}");
    assert_eq!(settled["runs"][&run_id]["evidence"]["recorded"], true, "{settled}");
    assert_eq!(
        settled["runs"][&run_id]["evidence"]["commit"],
        git(Path::new(workspace["path"].as_str().unwrap()), &["rev-parse", "HEAD"]).trim(),
        "{settled}"
    );
    let last_edge = settled["runs"][&run_id]["history"].as_array().and_then(|history| history.last());
    assert_eq!(last_edge.map(|edge| &edge["event"]), Some(&json!("verification_passed")), "{settled}");
    assert_eq!(last_edge.map(|edge| &edge["from"]), Some(&json!("verifying")), "{settled}");
    assert_eq!(last_edge.map(|edge| &edge["to"]), Some(&json!("completed")), "{settled}");
    assert_eq!(settled["nodes"][SEED_NODE], before["nodes"][SEED_NODE], "the old node keeps its evidence");
    assert_eq!(settled["runs"][SEED_RUN], before["runs"][SEED_RUN], "the old run keeps its evidence");
    let _ = s.hc(&["server", "stop"]);
}

#[test]
fn pi_read_evidence_requires_a_successful_paired_owned_read() {
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let workspace = workspace_create(&s, &repo, "read-evidence", "feature/read");
    let workspace_path = PathBuf::from(workspace["path"].as_str().unwrap());
    std::fs::write(workspace_path.join("crates/a/src/other.rs"), "git-only path\n").expect("change");
    git(&workspace_path, &["commit", "-qam", "different Git evidence"]);
    seed_idle(&s, &workspace);
    let log = s.root.join(format!("state/herdr-core/test/read-sessions/{AGENT_ID}.jsonl"));
    std::fs::write(s.root.join("outside.txt"), "outside").expect("outside file");
    write_agent_session(
        &s,
        AGENT_ID,
        &[
            json!({"type":"session","version":3,"id":AGENT_ID,"cwd":workspace_path}),
            json!({"type":"message","message":{"role":"assistant","content":[
                {"type":"toolCall","name":"read","id":"ok","arguments":{"path":"crates/a/src/lib.rs"}},
                {"type":"toolCall","name":"read","id":"bad","arguments":{"path":"crates/a/src/other.rs"}},
                {"type":"toolCall","name":"read","id":"outside","arguments":{"path":s.root.join("outside.txt")}},
                {"type":"toolCall","name":"read","id":"unpaired","arguments":{"path":"docs/guide.md"}}
            ]}}),
            json!({"type":"message","message":{"role":"toolResult","toolCallId":"ok","toolName":"read","isError":false,"content":[]}}),
            json!({"type":"message","message":{"role":"toolResult","toolCallId":"bad","toolName":"read","isError":true,"content":[]}}),
            json!({"type":"message","message":{"role":"toolResult","toolCallId":"outside","toolName":"read","isError":false,"content":[]}}),
        ],
    );
    let stop = s.hc(&["server", "stop"]);
    assert!(stop.status.success(), "server stop: {}", String::from_utf8_lossy(&stop.stderr));
    edit_core_state(&s, |doc| {
        doc["agents"][AGENT_ID]["session"] = session_ref(&s, "pi", &log);
    });
    start(&s);
    let mut conn = long_conn(&s);
    start_live_terminal(&mut conn, &workspace);
    let reply = list_target(&mut conn, 80, &repo, json!({}));
    let row = candidate(&reply);
    assert_eq!(row["read_status"], "observed", "{row}");
    assert_eq!(row["source"], "read", "{row}");
    assert_eq!(row["score"], 1, "{row}");
    assert_eq!(row["git"]["status"], "read_available", "{row}");
    assert_eq!(row["representative_paths"], json!(["crates/a/src/lib.rs"]), "{row}");
    write_tspec_change(&repo, Some("crates/a/src/other.rs"));
    let no_read_match = list_target(&mut conn, 81, &repo, json!({}));
    assert_eq!(candidate(&no_read_match)["source"], "read", "{no_read_match}");
    assert_eq!(candidate(&no_read_match)["score"], 0, "failed Read and Git fallback must not count: {no_read_match}");
    std::fs::remove_file(log).expect("remove isolated read log");
    let fallback = list_target(&mut conn, 82, &repo, json!({}));
    assert_eq!(candidate(&fallback)["read_status"], "missing", "{fallback}");
    assert_eq!(candidate(&fallback)["source"], "git", "{fallback}");
    assert_eq!(candidate(&fallback)["score"], 1, "{fallback}");
    let _ = s.hc(&["server", "stop"]);
}

#[test]
#[ignore = "requires a private session captured from real Pi against the isolated test model"]
fn captured_pi_read_round_trips_through_recommendations() {
    let captured = std::env::var_os("ITEM215_PI_SESSION").expect("path to isolated synthetic Pi session");
    let mut lines: Vec<Value> = std::fs::read_to_string(captured)
        .expect("captured Pi session")
        .lines()
        .map(|line| serde_json::from_str(line).expect("valid Pi JSONL"))
        .collect();
    assert_eq!(lines[0]["type"], "session");
    let s = started_session();
    let repo = init_repo(&s.root, "repo");
    let workspace = workspace_create(&s, &repo, "real-pi", "feature/real-pi");
    let path = Path::new(workspace["path"].as_str().unwrap());
    lines[0]["id"] = json!(AGENT_ID);
    lines[0]["cwd"] = json!(path.canonicalize().unwrap());
    let owned_path = s.root.join(format!("state/herdr-core/test/read-sessions/{AGENT_ID}.jsonl"));
    write_agent_session(&s, AGENT_ID, &lines);
    seed_idle_with(&s, &workspace, |doc| {
        doc["agents"][AGENT_ID]["session"] = session_ref(&s, "pi", &owned_path);
    });
    let mut conn = long_conn(&s);
    start_live_terminal(&mut conn, &workspace);
    let reply = list_target(&mut conn, 90, &repo, json!({}));
    let row = candidate(&reply);
    assert_eq!(row["source"], "read");
    assert_eq!(row["score"], 1);
    assert_eq!(row["representative_paths"], json!(["crates/a/src/lib.rs"]));
    let _ = s.hc(&["server", "stop"]);
}
