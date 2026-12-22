#![cfg(unix)]

mod common;

use common::Session;
use common::orchestration::{
    COORDINATOR, TOKEN, digest, scratch_repo_with_tspec, session_stopped, session_stopped_without_coordinator, start,
    torcho_bin,
};
use herdr_core::terminals::{NewTerminal, Registry};
use serde_json::{Value, json};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

const P_UUID: &str = "11111111-aaaa-4aaa-8aaa-111111111111";
const A_UUID: &str = "22222222-bbbb-4bbb-8bbb-222222222222";
const B_UUID: &str = "33333333-cccc-4ccc-8ccc-333333333333";
const R_UUID: &str = "44444444-dddd-4ddd-8ddd-444444444444";
const U_UUID: &str = "55555555-eeee-4eee-8eee-555555555555";
const N_UUID: &str = "66666666-ffff-4fff-8fff-666666666666";
const E_UUID: &str = "77777777-1111-4111-8111-777777777777";
const G_UUID: &str = "88888888-2222-4222-8222-888888888888";
const Q_UUID: &str = "99999999-3333-4333-8333-999999999999";
const QC_UUID: &str = "abababab-4444-4444-8444-abababababab";
const EMPTY_UUID: &str = "cdcdcdcd-5555-4555-8555-cdcdcdcdcdcd";
const PB_UUID: &str = "b1b1b1b1-6666-4666-8666-b1b1b1b1b1b1";
const BATCH_CHILD_UUID: &str = "efefefef-8888-4888-8888-efefefefefef";
const BATCH_RUN_ID: &str = "run-batch-node-0001";
const RUN_P_ID: &str = "run-p-exec-0001";
const TOKEN_ORPHAN: &str = "abababababababababababababababababababababababababababababababab";
const TOKEN_EMPTY: &str = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd";
const TOKEN_DONE: &str = "efefefefefefefefefefefefefefefefefefefefefefefefefefefefefefefef";
const TOKEN_BATCH: &str = "1212121212121212121212121212121212121212121212121212121212121212";

struct Rich {
    s: Session,
    ws_alpha: String,
    path_alpha: PathBuf,
    path_beta: PathBuf,
    head_alpha: String,
    subject_alpha: String,
    head_beta: String,
    subject_beta: String,
    head_ret: String,
    subject_ret: String,
    ws_name_alpha: String,
}

fn torcho_raw(s: &Session, envs: &[(&str, &str)], args: &[&str]) -> Output {
    let mut cmd = s.program(torcho_bin());
    clear_identity_env(&mut cmd);
    cmd.envs(envs.iter().copied()).args(args).output().expect("torcho runs")
}

fn clear_identity_env(cmd: &mut Command) {
    for key in [
        "TORCHO_COORDINATOR_TOKEN",
        "TORCHO_LEASE_TOKEN",
        "TORCHO_RUN_ID",
        "TORCHO_LEASE_GENERATION",
        "HC_TERMINAL_ID",
        "HC_TERMINAL_SOCKET",
    ] {
        cmd.env_remove(key);
    }
}

fn torcho_json_env(s: &Session, envs: &[(&str, &str)], args: &[&str]) -> Value {
    let mut full = Vec::new();
    if !args.contains(&"--json") {
        full.push("--json");
    }
    full.extend_from_slice(args);
    let out = torcho_raw(s, envs, &full);
    assert!(
        out.status.success(),
        "torcho {full:?} failed ({:?}): stdout={} stderr={}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|e| panic!("torcho {full:?} bad json ({e}): {}", String::from_utf8_lossy(&out.stdout)))
}

fn rpc(s: &Session, method: &str, params: Value) -> Value {
    s.connect().call(1, method, params)
}

fn rpc_ok(s: &Session, method: &str, params: Value) -> Value {
    let response = rpc(s, method, params);
    assert!(response.get("error").is_none(), "rpc {method} failed: {response}");
    response["result"].clone()
}

fn rpc_err_kind(s: &Session, params: Value) -> String {
    let response = rpc(s, "agent.list", params);
    response["error"]["data"]["kind"]
        .as_str()
        .unwrap_or_else(|| panic!("expected role_denied rpc error, got {response}"))
        .to_string()
}

fn agent_row(
    uuid: &str,
    handle: &str,
    state: &str,
    parent: Option<&str>,
    worktree: Option<&str>,
    terminal: Option<&str>,
    queue_node: Option<&str>,
) -> Value {
    json!({
        "agent_uuid": uuid,
        "handle": handle,
        "display_name": handle,
        "revision": 0,
        "state": state,
        "parent_agent_uuid": parent,
        "worktree_uuid": worktree,
        "node_queue": queue_node.map(|node| json!([{
            "node_uuid": node, "admission_id": format!("adm-{handle}"), "expected_attempt": 1
        }])).unwrap_or_else(|| json!([])),
        "inbox": [],
        "revocation_epoch": 0,
        "sandbox_state": {"state": "disabled"},
        "window_mode": "visible",
        "terminal_address": terminal,
    })
}

fn node_row(uuid: &str, handle: &str, state: &str) -> Value {
    json!({
        "node_uuid": uuid,
        "handle": handle,
        "revision": 0,
        "state": state,
        "attempt": 1,
    })
}

#[allow(clippy::too_many_arguments)]
fn run_row(
    run_id: &str,
    attempt: u32,
    state: &str,
    work_role: &str,
    terminal: Option<&str>,
    workspace_id: Option<&str>,
    capability_token: Option<&str>,
    generation: Option<u64>,
    updated_ms: u64,
) -> Value {
    json!({
        "run_id": run_id,
        "attempt": attempt,
        "state": state,
        "reclaim_policy": "when_done",
        "survival": "independent",
        "role": "worker",
        "work_role": work_role,
        "claim": {"scope": "unscoped", "files": [], "resources": []},
        "task": {"change": "demo", "leaf": "leaf", "source": "openspec"},
        "terminal": terminal,
        "workspace_id": workspace_id,
        "capability_digest": capability_token.map(digest),
        "capability_generation": generation,
        "evidence": {"recorded": false},
        "report": {"status": "preserved", "location": format!("reports/{run_id}-{attempt}.txt"), "attempt": attempt},
        "last_exit": {},
        "acceptance": [],
        "created_ms": updated_ms,
        "updated_ms": updated_ms,
        "history": [],
    })
}

fn state_file(s: &Session, relative: &str) -> PathBuf {
    s.root.join("state/herdr-core/test").join(relative)
}

fn git(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new("git").arg("-C").arg(cwd).args(args).output().expect("git runs");
    assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout).unwrap().trim().to_string()
}

fn git_commit(cwd: &Path, subject: &str) -> (String, String) {
    let out = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", subject])
        .output()
        .expect("git commit runs");
    assert!(out.status.success(), "git commit: {}", String::from_utf8_lossy(&out.stderr));
    (git(cwd, &["rev-parse", "--short", "HEAD"]), subject.to_string())
}

fn rich_session() -> Rich {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    let mut ws = Vec::new();
    for (name, branch) in [
        ("ws-alpha", "branch/ws-alpha"),
        ("ws-beta", "branch/ws-beta"),
        ("ws-ret", "branch/ws-ret"),
        ("ws-q", "branch/ws-q"),
    ] {
        let created = torcho_json_env(&s, &[("TORCHO_COORDINATOR_TOKEN", COORDINATOR)], &["workspace", "create", &repo_s, name, branch, "HEAD"]);
        ws.push((
            created["workspace_id"].as_str().unwrap().to_string(),
            PathBuf::from(created["path"].as_str().unwrap()),
        ));
    }
    let (ws_alpha, path_alpha) = ws[0].clone();
    let (ws_beta, path_beta) = ws[1].clone();
    let (ws_ret, path_ret) = ws[2].clone();
    let (head_alpha, subject_alpha) = git_commit(&path_alpha, "alpha commit subject");
    let (head_beta, subject_beta) = git_commit(&path_beta, "beta commit subject");
    let (head_ret, subject_ret) = git_commit(&path_ret, "retired commit subject");

    let nongit_dir = s.root.join("plain-not-git-dir");
    std::fs::create_dir_all(&nongit_dir).unwrap();
    let unborn_dir = s.root.join("unborn-git-dir");
    std::fs::create_dir_all(&unborn_dir).unwrap();
    assert!(
        Command::new("git").args(["init", "-q", "-b", "main"]).current_dir(&unborn_dir).status().unwrap().success()
    );
    let missing_dir = s.root.join("missing-worktree-path");

    assert!(s.hc(&["server", "stop"]).status.success());

    let mut registry = Registry::default();
    let labels: [&[(&str, &str)]; 11] =
        [&[], &[("torcho.role", "planner")], &[], &[("torcho.role", "reviewer")], &[], &[], &[], &[], &[], &[], &[]];
    for index in 1..=10u32 {
        let role_labels: std::collections::BTreeMap<String, String> =
            labels[index as usize].iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        let id = registry
            .create(
                NewTerminal { argv: vec!["sh".into()], cwd: repo_s.clone(), labels: role_labels, ..Default::default() },
                1000,
            )
            .unwrap();
        let terminal = registry.terminals.get_mut(&id).unwrap();
        terminal.pid = Some(std::process::id());
        terminal.program_started_ms = Some(1000);
        assert_eq!(terminal.address, format!("t{index}"));
    }
    std::fs::write(state_file(&s, "terminals.json"), serde_json::to_vec(&registry).unwrap()).unwrap();

    let ws_path = state_file(&s, "orchestration/workspaces.json");
    let mut ws_doc: Value = serde_json::from_slice(&std::fs::read(&ws_path).unwrap()).unwrap();
    let ws_name_alpha = ws_doc["workspaces"][&ws_alpha]["name"].as_str().unwrap().to_string();
    let repo_id = ws_doc["workspaces"][&ws_alpha]["repo_id"].clone();
    let common_dir = ws_doc["workspaces"][&ws_alpha]["common_dir"].clone();
    for (id, name, path) in [
        ("ws-synthetic-nongit", "ws-nongit-name", &nongit_dir),
        ("ws-synthetic-unborn", "ws-unborn-name", &unborn_dir),
        ("ws-synthetic-missing", "ws-missing-name", &missing_dir),
    ] {
        ws_doc["workspaces"][id] = json!({
            "workspace_id": id,
            "generation": 1,
            "repo_id": repo_id,
            "path": path.display().to_string(),
            "branch": "main",
            "created_ms": 1,
            "common_dir": common_dir,
            "name": name,
        });
    }
    std::fs::write(&ws_path, serde_json::to_vec_pretty(&ws_doc).unwrap()).unwrap();

    let core_path = state_file(&s, "orchestration/core-state.json");
    let mut core_doc: Value = std::fs::read(&core_path)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_else(|| json!({"format_version": 3}));
    let agents = [
        agent_row(P_UUID, "planner-p", "active", None, None, Some("t1"), Some("node-p-uuid")),
        agent_row(A_UUID, "executor-alpha", "active", Some(P_UUID), Some(&ws_alpha), Some("t2"), Some("node-a-uuid")),
        agent_row(B_UUID, "executor-beta", "idle", Some(P_UUID), Some(&ws_beta), Some("t3"), None),
        agent_row(R_UUID, "executor-retired", "retired", Some(P_UUID), Some(&ws_ret), Some("t4"), None),
        agent_row(U_UUID, "executor-unbound", "idle", Some(P_UUID), None, Some("t5"), None),
        agent_row(N_UUID, "executor-nongit", "idle", Some(P_UUID), Some("ws-synthetic-nongit"), Some("t6"), None),
        agent_row(
            E_UUID,
            "executor-unborn",
            "ready",
            Some(P_UUID),
            Some("ws-synthetic-unborn"),
            Some("t7"),
            Some("node-e-uuid"),
        ),
        agent_row(G_UUID, "executor-grand", "active", Some(A_UUID), Some(&ws_alpha), None, None),
        agent_row(Q_UUID, "planner-q", "active", None, None, Some("t8"), None),
        agent_row(QC_UUID, "executor-qchild", "retired", Some(Q_UUID), None, None, None),
        agent_row(EMPTY_UUID, "planner-empty", "active", None, None, Some("t9"), None),
        agent_row("dfdfdfdf-7777-4777-8777-dfdfdfdfdfdf", "planner-noterminal", "idle", None, None, None, None),
        agent_row(PB_UUID, "planner-batch", "active", None, None, None, None),
        agent_row(BATCH_CHILD_UUID, "executor-batchchild", "idle", Some(PB_UUID), None, None, None),
        agent_row("decoy-under-runid", "executor-runid-decoy", "active", Some(RUN_P_ID), None, None, None),
        agent_row(
            "ffffffff-9999-4999-8999-ffffffffffff",
            "executor-missing",
            "idle",
            Some(P_UUID),
            Some("ws-synthetic-missing"),
            None,
            None,
        ),
    ];
    for agent in &agents {
        core_doc["agents"][agent["agent_uuid"].as_str().unwrap()] = agent.clone();
    }
    let nodes = [
        node_row("node-p-uuid", "node-planner-p", "active"),
        node_row("node-a-uuid", "node-alpha-handle", "active"),
        node_row("node-e-uuid", "node-unborn-handle", "pending"),
    ];
    for node in &nodes {
        core_doc["nodes"][node["node_uuid"].as_str().unwrap()] = node.clone();
    }
    let runs = [
        run_row(RUN_P_ID, 1, "active", "planner", Some("t1"), Some(&ws_alpha), Some(TOKEN), Some(1), 100),
        run_row("run-a-exec-0001", 1, "active", "executor", Some("t2"), Some(&ws_alpha), None, None, 120),
        run_row("run-r-exec-0001", 1, "completed", "executor", Some("t4"), Some(&ws_ret), None, None, 80),
        run_row(
            "run-orphan-no-agent",
            1,
            "active",
            "executor",
            Some("t10"),
            Some(&ws_alpha),
            Some(TOKEN_ORPHAN),
            Some(1),
            130,
        ),
        run_row(
            "run-empty-exec-0001",
            1,
            "active",
            "planner",
            Some("t9"),
            Some(&ws_alpha),
            Some(TOKEN_EMPTY),
            Some(1),
            140,
        ),
        run_row(
            "run-finished-cap",
            1,
            "completed",
            "executor",
            Some("t10"),
            Some(&ws_alpha),
            Some(TOKEN_DONE),
            Some(1),
            90,
        ),
        run_row(BATCH_RUN_ID, 1, "active", "planner", Some("t11"), Some(&ws_alpha), Some(TOKEN_BATCH), Some(3), 150),
    ];
    for run in &runs {
        let key = format!("{}:{}", run["run_id"].as_str().unwrap(), run["attempt"].as_u64().unwrap());
        core_doc["executions"][key] = run.clone();
    }
    core_doc["batches"] = json!({
        "format_version": 1,
        "idempotency": {"4:core:5:store:req-batch-1": "batch-1"},
        "records": {
            "batch-1": {
                "batch_id": "batch-1",
                "scope": {"core_id": "core", "store_id": "store", "request_id": "req-batch-1"},
                "repo_id": repo_id,
                "changes": ["demo"],
                "content_fingerprint": "00",
                "status": "started",
                "items": [{
                    "target": {"kind": "new"},
                    "effective": {"role": "planner"},
                    "node_uuid": BATCH_RUN_ID,
                    "agent_uuid": PB_UUID,
                    "attempt": 1,
                    "state": "started"
                }, {
                    "target": {"kind": "new"},
                    "effective": {"role": "reviewer"},
                    "node_uuid": "run-batch-child-0001",
                    "agent_uuid": BATCH_CHILD_UUID,
                    "attempt": 1,
                    "state": "started"
                }],
                "created_ms": 1000,
                "updated_ms": 1000
            }
        }
    });
    core_doc["worktree_bindings"][&ws_beta] = json!(G_UUID);
    std::fs::write(&core_path, serde_json::to_vec_pretty(&core_doc).unwrap()).unwrap();
    start(&s);

    Rich {
        s,
        ws_alpha,
        path_alpha,
        path_beta,
        head_alpha,
        subject_alpha,
        head_beta,
        subject_beta,
        head_ret,
        subject_ret,
        ws_name_alpha,
    }
}

fn handles(rows: &[Value]) -> Vec<String> {
    let mut out: Vec<String> = rows.iter().map(|r| r["handle"].as_str().unwrap().to_string()).collect();
    out.sort();
    out
}

fn agent_handles(value: &Value) -> Vec<String> {
    handles(value["agents"].as_array().unwrap())
}

fn cap_env() -> [(&'static str, &'static str); 3] {
    [("HC_TERMINAL_ID", "t1"), ("TORCHO_LEASE_TOKEN", TOKEN), ("TORCHO_LEASE_GENERATION", "1")]
}

fn agent_list_children(s: &Session, envs: &[(&str, &str)], extra: &[&str]) -> Value {
    let mut args = vec!["agent", "ls", "--children"];
    args.extend_from_slice(extra);
    torcho_json_env(s, envs, &args)
}

fn keys_of(value: &Value) -> Vec<&str> {
    let mut keys: Vec<&str> = value.as_object().unwrap().keys().map(String::as_str).collect();
    keys.sort();
    keys
}

#[test]
fn direct_children_filter_all_boundary_and_caller_authorization() {
    let f = rich_session();
    let s = &f.s;
    let child_env = cap_env();

    for forged in [
        json!({"caller": null, "coordinator_token": null, "run_capability": null, "children": true}),
        json!({"caller": "t1", "coordinator_token": null, "run_capability": null, "children": true}),
        json!({"caller": "t-does-not-exist", "coordinator_token": null, "children": true}),
        json!({"caller": "t1", "coordinator_token": "bad-coordinator-token", "children": true}),
        json!({"caller": null, "coordinator_token": COORDINATOR, "run_capability": "ffff", "children": true}),
        json!({"caller": null, "coordinator_token": COORDINATOR, "run_capability": TOKEN, "children": true}),
        json!({
            "caller": null, "coordinator_token": COORDINATOR,
            "run_capability": TOKEN, "run_generation": null, "children": true
        }),
        json!({
            "caller": null, "coordinator_token": COORDINATOR,
            "run_capability": "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff00",
            "run_generation": 1, "children": true
        }),
        json!({
            "caller": null, "coordinator_token": null,
            "run_capability": TOKEN_DONE, "run_generation": 1, "children": true
        }),
        json!({
            "caller": null, "coordinator_token": COORDINATOR,
            "run_capability": TOKEN_ORPHAN, "run_generation": 1, "children": true
        }),
    ] {
        assert_eq!(rpc_err_kind(s, forged.clone()), "role_denied", "{forged}");
        let mut with_all = forged.clone();
        with_all["all"] = json!(true);
        assert_eq!(rpc_err_kind(s, with_all), "role_denied", "--all must not bypass auth: {forged}");
    }

    for envs in [&[][..], &[("HC_TERMINAL_ID", "t1")][..]] {
        for extra in [&[][..], &["--all"][..]] {
            let mut args = vec!["agent", "ls", "--json"];
            args.extend_from_slice(extra);
            let out = torcho_raw(s, envs, &args);
            assert!(!out.status.success(), "no-credential CLI must fail: envs={envs:?} out={out:?}");
            assert!(out.stdout.is_empty(), "no rows on stdout for refusal");
            assert!(
                String::from_utf8_lossy(&out.stderr).contains("role_denied"),
                "stderr={}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
    }
    for extra in [&[][..], &["--all"][..]] {
        let mut args = vec!["agent", "ls", "--children", "--json"];
        args.extend_from_slice(extra);
        let out =
            torcho_raw(s, &[("TORCHO_LEASE_TOKEN", TOKEN), ("TORCHO_COORDINATOR_TOKEN", COORDINATOR)], &args);
        assert!(
            !out.status.success() && out.stdout.is_empty(),
            "capability without generation must fail closed even beside a coordinator token: {out:?}"
        );
        assert!(String::from_utf8_lossy(&out.stderr).contains("role_denied"));
    }

    let default = agent_list_children(s, &child_env, &["--json"]);
    let explicit_children = agent_list_children(s, &child_env, &[]);
    assert_eq!(default, explicit_children, "--children equals the default view");
    let mut expected_default = vec![
        "executor-alpha".to_string(),
        "executor-beta".to_string(),
        "executor-missing".to_string(),
        "executor-nongit".to_string(),
        "executor-unbound".to_string(),
        "executor-unborn".to_string(),
    ];
    expected_default.sort();
    assert_eq!(agent_handles(&default), expected_default, "default lists exactly active direct children");
    assert_eq!(default["hidden"], json!(1), "one retired direct child hidden");
    let serialized = serde_json::to_string(&default).unwrap();
    for forbidden in [P_UUID, A_UUID, G_UUID, Q_UUID, QC_UUID, RUN_P_ID, "executor-grand", "executor-qchild"] {
        assert!(!serialized.contains(forbidden), "default leaked {forbidden}: {serialized}");
    }

    let all = agent_list_children(s, &child_env, &["--all", "--json"]);
    let all_handles = agent_handles(&all);
    assert!(all_handles.contains(&"executor-retired".to_string()));
    assert_eq!(all_handles.len(), 7, "--all adds only direct retired child: {all_handles:?}");
    assert!(!all_handles.contains(&"executor-grand".to_string()));
    assert!(!all_handles.contains(&"executor-qchild".to_string()));
    assert!(all.get("hidden").is_none(), "--all omits hidden");

    let all_with_parent_flag = agent_list_children(s, &child_env, &["--all", "--parent", "--json"]);
    for row in all_with_parent_flag["agents"].as_array().unwrap() {
        assert_eq!(row["parent"], json!("planner-p"), "--parent only displays parent handle");
    }
    let bad_parent_value = torcho_raw(s, &child_env, &["agent", "ls", "--children", "--parent", Q_UUID]);
    assert_eq!(bad_parent_value.status.code(), Some(2));

    let root_resp =
        rpc_ok(s, "agent.list", json!({"caller": null, "coordinator_token": COORDINATOR, "children": true}));
    assert_eq!(
        agent_handles(&root_resp),
        vec!["planner-batch", "planner-empty", "planner-noterminal", "planner-p", "planner-q"],
        "coordinator scope is every root agent, including agents without a terminal address"
    );
    assert!(root_resp.get("hidden").is_none(), "hidden 0 omitted in RPC result");
    let root_with_parent =
        rpc_ok(s, "agent.list", json!({"coordinator_token": COORDINATOR, "children": true, "parent": true}));
    for row in root_with_parent["agents"].as_array().unwrap() {
        assert_eq!(row["parent"], Value::Null, "root agents have no parent handle and never leak a UUID");
    }

    let coord_cli =
        agent_list_children(s, &[("TORCHO_COORDINATOR_TOKEN", COORDINATOR), ("HC_TERMINAL_ID", "t1")], &["--json"]);
    assert_eq!(coord_cli, root_resp, "caller hint never overrides coordinator scope");

    let forged_extra_keys = rpc_ok(
        s,
        "agent.list",
        json!({
            "caller": "t8", "coordinator_token": null,
            "run_capability": TOKEN, "run_generation": 1,
            "parent_agent_uuid": Q_UUID, "agent_uuid": Q_UUID, "run_id": "someone-else", "all": true
        }),
    );
    assert_eq!(agent_handles(&forged_extra_keys), agent_handles(&all));

    let empty_agent_children =
        agent_list_children(s, &[("TORCHO_LEASE_TOKEN", TOKEN_EMPTY), ("TORCHO_LEASE_GENERATION", "1")], &["--json"]);
    assert_eq!(empty_agent_children, json!({"agents": []}));
}

#[test]
fn run_capability_resolves_owning_agent_without_using_run_id_as_agent_id() {
    let f = rich_session();
    let s = &f.s;
    let result = rpc_ok(
        s,
        "agent.list",
        json!({
            "run_capability": TOKEN,
            "run_generation": 1,
            "caller": "t8",
            "coordinator_token": COORDINATOR,
            "children": true,
            "all": true,
        }),
    );
    let got = agent_handles(&result);
    let mut expected = vec![
        "executor-alpha".to_string(),
        "executor-beta".to_string(),
        "executor-missing".to_string(),
        "executor-nongit".to_string(),
        "executor-retired".to_string(),
        "executor-unbound".to_string(),
        "executor-unborn".to_string(),
    ];
    expected.sort();
    assert_eq!(got, expected, "scope uses resolved agent_uuid, never run_id or caller");

    let wrong_gen =
        rpc(s, "agent.list", json!({"run_capability": TOKEN, "run_generation": 2, "coordinator_token": COORDINATOR}));
    assert_eq!(wrong_gen["error"]["data"]["kind"], json!("role_denied"), "{wrong_gen}");
}

#[test]
fn batch_binding_resolves_run_capability_to_agent_and_lists_child_roles() {
    let f = rich_session();
    let s = &f.s;
    let result = rpc_ok(
        s,
        "agent.list",
        json!({
            "run_capability": TOKEN_BATCH,
            "run_generation": 3,
            "caller": "t8",
            "coordinator_token": COORDINATOR,
            "children": true,
        }),
    );
    assert_eq!(
        agent_handles(&result),
        vec!["executor-batchchild"],
        "the batch item maps run_id to its agent_uuid; the run id is never treated as the parent agent"
    );
    let row = &result["agents"][0];
    assert_eq!(row["role"], json!("reviewer"), "child role comes from its own batch item");
    assert_eq!(row["commit"], Value::Null);
    assert_eq!(row["title"], Value::Null);

    let scoped_outside = rpc_ok(
        s,
        "agent.list",
        json!({"run_capability": TOKEN_BATCH, "run_generation": 3, "children": true, "parent": true}),
    );
    assert_eq!(scoped_outside["agents"][0]["parent"], json!("planner-batch"));
    assert!(
        !serde_json::to_string(&scoped_outside).unwrap().contains(BATCH_RUN_ID),
        "run ids stay out of the compact rows"
    );
}

#[test]
fn tty_headers_compact_json_and_composable_display_options() {
    let f = rich_session();
    let s = &f.s;
    let child_env = cap_env();

    let tty = run_tty(s, &child_env, &["agent", "ls", "--children"]);
    let lines: Vec<&str> = tty.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(!lines.is_empty(), "tty output: {tty}");
    let header: Vec<&str> = lines[0].split_whitespace().collect();
    assert_eq!(header, vec!["HANDLE", "ROLE", "STATE", "COMMIT", "TITLE"], "header: {tty}");
    let tty_text = lines.join("\n");
    for needle in [
        "executor-alpha",
        "executor-beta",
        "active",
        "idle",
        &f.head_alpha,
        &f.subject_alpha,
        &f.head_beta,
        &f.subject_beta,
        "1 hidden (--all)",
    ] {
        assert!(tty_text.contains(needle), "tty table missing {needle:?}: {tty_text}");
    }
    for forbidden in [A_UUID, RUN_P_ID, "executor-retired"] {
        assert!(!tty_text.contains(forbidden), "tty leaked {forbidden}: {tty_text}");
    }

    let json_default = agent_list_children(s, &child_env, &["--json"]);
    for row in json_default["agents"].as_array().unwrap() {
        assert_eq!(keys_of(row), vec!["commit", "handle", "role", "state", "title"]);
        assert_ne!(row["handle"], row["agent_uuid"]);
    }
    let alpha = json_default["agents"].as_array().unwrap().iter().find(|r| r["handle"] == "executor-alpha").unwrap();
    assert_eq!(alpha["role"], json!("executor"));
    assert_eq!(alpha["state"], json!("active"));
    assert_eq!(alpha["commit"], json!(f.head_alpha));
    assert_eq!(alpha["title"], json!(f.subject_alpha));
    let beta = json_default["agents"].as_array().unwrap().iter().find(|r| r["handle"] == "executor-beta").unwrap();
    assert_eq!(beta["role"], json!("reviewer"), "terminal torcho.role label fallback");

    let composed_json = agent_list_children(s, &child_env, &["--run", "--parent", "--workspace", "--json"]);
    assert_eq!(agent_handles(&composed_json), agent_handles(&json_default));
    for row in composed_json["agents"].as_array().unwrap() {
        assert_eq!(keys_of(row), vec!["commit", "handle", "parent", "role", "run", "state", "title", "workspace"]);
        assert_eq!(row["parent"], json!("planner-p"));
    }
    let ca = composed_json["agents"].as_array().unwrap().iter().find(|r| r["handle"] == "executor-alpha").unwrap();
    assert_eq!(ca["workspace"], json!(f.ws_name_alpha));
    assert_eq!(ca["run"], json!("node-alpha-handle"));
    let cb = composed_json["agents"].as_array().unwrap().iter().find(|r| r["handle"] == "executor-beta").unwrap();
    assert_eq!(cb["run"], Value::Null, "no node handle means null run, never a UUID prefix");

    let subset_tty = run_tty(s, &child_env, &["agent", "ls", "--children", "--run", "--workspace"]);
    let first = subset_tty.lines().next().unwrap_or("");
    assert_eq!(
        first.split_whitespace().collect::<Vec<_>>(),
        vec!["HANDLE", "ROLE", "STATE", "COMMIT", "TITLE", "WORKSPACE", "RUN"]
    );
    assert!(subset_tty.contains("node-alpha-handle"), "{subset_tty}");

    let empty_tty =
        run_tty(s, &[("TORCHO_LEASE_TOKEN", TOKEN_EMPTY), ("TORCHO_LEASE_GENERATION", "1")], &["agent", "ls"]);
    let empty_lines: Vec<&str> = empty_tty.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(empty_lines.len(), 1, "empty TTY list still has header only: {empty_tty}");
    assert_eq!(empty_lines[0].split_whitespace().next(), Some("HANDLE"));
    let empty_json = agent_list_children(s, &[("TORCHO_LEASE_TOKEN", TOKEN_EMPTY), ("TORCHO_LEASE_GENERATION", "1")], &["--json"]);
    assert_eq!(empty_json, json!({"agents": []}));
}

fn python3() -> PathBuf {
    std::env::var_os("PATH")
        .into_iter()
        .flat_map(|paths| std::env::split_paths(&paths).collect::<Vec<_>>())
        .map(|dir| dir.join("python3"))
        .find(|p| p.is_file())
        .expect("python3 on PATH")
}

fn run_tty(s: &Session, envs: &[(&str, &str)], args: &[&str]) -> String {
    static N: AtomicU64 = AtomicU64::new(0);
    let script_path =
        s.root.join(format!("pty-run-{}-{}.py", s.root.metadata().unwrap().dev(), N.fetch_add(1, Ordering::Relaxed)));
    std::fs::write(
        &script_path,
        r#"import os, pty, select, struct, fcntl, termios, sys
binary = sys.argv[1]
argv = sys.argv[1:]
pid, fd = pty.fork()
if pid == 0:
    os.execve(binary, argv, os.environ)
fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", 40, 240, 0, 0))
out = bytearray()
while True:
    ready, _, _ = select.select([fd], [], [], 15)
    if not ready:
        break
    try:
        chunk = os.read(fd, 65536)
    except OSError:
        break
    if not chunk:
        break
    out.extend(chunk)
_, status = os.waitpid(pid, 0)
sys.stdout.buffer.write(bytes(out))
sys.stdout.buffer.flush()
sys.exit(os.waitstatus_to_exitcode(status))
"#,
    )
    .unwrap();
    let mut cmd = s.program(python3());
    clear_identity_env(&mut cmd);
    let out = cmd
        .envs(envs.iter().copied())
        .arg(&script_path)
        .arg(torcho_bin())
        .args(args)
        .output()
        .expect("pty python runs");
    assert!(out.status.success(), "pty run failed: {}", String::from_utf8_lossy(&out.stderr));
    String::from_utf8(out.stdout).unwrap().replace("\r\n", "\n")
}

#[test]
fn commit_observation_covers_active_idle_retired_and_missing_worktrees() {
    let f = rich_session();
    let s = &f.s;
    let child_env = cap_env();

    assert_eq!(git(&f.path_alpha, &["rev-parse", "--short", "HEAD"]), f.head_alpha);
    assert_eq!(git(&f.path_beta, &["log", "-1", "--format=%s"]), f.subject_beta);

    let default = agent_list_children(s, &child_env, &["--json"]);
    let rows = default["agents"].as_array().unwrap();
    for (handle, head, subject) in
        [("executor-alpha", &f.head_alpha, &f.subject_alpha), ("executor-beta", &f.head_beta, &f.subject_beta)]
    {
        let row = rows.iter().find(|r| r["handle"] == handle).unwrap();
        assert_eq!(row["commit"], json!(head), "{handle} HEAD short hash");
        assert_eq!(row["title"], json!(subject), "{handle} commit subject");
    }
    for missing in ["executor-unbound", "executor-nongit", "executor-unborn", "executor-missing"] {
        let row = rows.iter().find(|r| r["handle"] == missing).unwrap();
        assert_eq!(row["commit"], Value::Null, "{missing} commit must be null");
        assert_eq!(row["title"], Value::Null, "{missing} title must be null");
    }
    assert!(rows.iter().all(|r| r["handle"] != "executor-retired"));

    let all = agent_list_children(s, &child_env, &["--all", "--json"]);
    let retired = all["agents"].as_array().unwrap().iter().find(|r| r["handle"] == "executor-retired").unwrap();
    assert_eq!(retired["commit"], json!(f.head_ret), "retired agent shows real HEAD commit");
    assert_eq!(retired["title"], json!(f.subject_ret));

    let (new_head, new_subject) = git_commit(&f.path_alpha, "alpha follow-up commit");
    assert_ne!(new_head, f.head_alpha);
    let after = agent_list_children(s, &child_env, &["--json"]);
    let a_after = after["agents"].as_array().unwrap().iter().find(|r| r["handle"] == "executor-alpha").unwrap();
    assert_eq!(a_after["commit"], json!(new_head));
    assert_eq!(a_after["title"], json!(new_subject));

    let tty = run_tty(s, &child_env, &["agent", "ls", "--children"]);
    for forbidden in ["fatal", "git_failed", "not a git repository"] {
        assert!(!tty.contains(forbidden), "human output hides git errors: {tty}");
    }
}

#[test]
fn full_flag_removed_and_aliases_rejected_without_starting_core() {
    let s = session_stopped_without_coordinator();
    for args in [
        &["agent", "ls", "--full"][..],
        &["agent", "ls", "--children", "--full"][..],
        &["agent", "list"][..],
        &["agent", "ls", "--parent", "11111111-aaaa-4aaa-8aaa-111111111111"][..],
    ] {
        let out = torcho_raw(&s, &[], args);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!stderr.to_lowercase().contains("connection refused"), "clap rejects before connect: {stderr}");
    }
    assert!(!s.connect_ok(), "core was never started");

    let full_err = torcho_raw(&s, &[], &["agent", "ls", "--full"]);
    assert!(String::from_utf8_lossy(&full_err.stderr).contains("--full"));
    let hc_out = s.hc(&["agent", "ls"]);
    assert!(!hc_out.status.success(), "hc must not mount agent ls");

    let top_help = torcho_raw(&s, &[], &["--help"]);
    assert!(top_help.status.success() && String::from_utf8_lossy(&top_help.stdout).contains("agent"));
    let ls_help = torcho_raw(&s, &[], &["agent", "ls", "--help"]);
    assert!(ls_help.status.success());
    let ls_help_text = String::from_utf8_lossy(&ls_help.stdout);
    for flag in ["--children", "--all", "--workspace", "--parent", "--run"] {
        assert!(ls_help_text.contains(flag), "ls --help misses {flag}: {ls_help_text}");
    }
    assert!(!ls_help_text.contains("--full"), "agent ls help has no --full: {ls_help_text}");
    let run_ls_help = torcho_raw(&s, &[], &["ls", "--help"]);
    assert!(String::from_utf8_lossy(&run_ls_help.stdout).contains("--full"), "top-level Run ls keeps --full");
    assert!(!s.connect_ok());
}

#[test]
fn listing_has_zero_write_side_effects_and_preserves_run_list() {
    let f = rich_session();
    let s = &f.s;
    let core_path = state_file(s, "orchestration/core-state.json");
    let ws_path = state_file(s, "orchestration/workspaces.json");
    let core_before = std::fs::read(&core_path).unwrap();
    let ws_before = std::fs::read(&ws_path).unwrap();
    let run_list_params = json!({
        "coordinator_token": COORDINATOR, "caller": null,
        "paths": ["src/lib.rs"], "prompt": "src/lib.rs edit"
    });
    let run_list_before = rpc_ok(s, "run.list", run_list_params.clone());

    for extra in [
        &["--json"][..],
        &["--all", "--json"][..],
        &["--workspace", "--parent", "--run", "--json"][..],
    ] {
        let out = agent_list_children(s, &[("TORCHO_COORDINATOR_TOKEN", COORDINATOR)], extra);
        assert!(out["agents"].is_array());
    }
    let _ = rpc_ok(s, "agent.list", json!({"caller": "t1", "coordinator_token": COORDINATOR, "all": true}));
    let _ = rpc(s, "agent.list", json!({"caller": null, "coordinator_token": null}));

    assert_eq!(std::fs::read(&core_path).unwrap(), core_before, "core-state.json unchanged");
    assert_eq!(std::fs::read(&ws_path).unwrap(), ws_before, "workspaces.json unchanged");
    let run_list_after = rpc_ok(s, "run.list", run_list_params);
    assert_eq!(run_list_after, run_list_before, "run.list / reuse candidates response unchanged");
    assert_eq!(git(&f.path_alpha, &["status", "--porcelain"]), "", "HEAD observation does not touch index/worktree");
    assert!(f.ws_alpha.starts_with("ws-") || !f.ws_alpha.is_empty());
}
