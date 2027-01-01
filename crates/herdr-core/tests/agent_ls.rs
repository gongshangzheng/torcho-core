#![cfg(unix)]

mod common;
#[path = "common/agent_ls.rs"]
mod agent_ls_common;

use agent_ls_common::*;
use common::Session;
use common::orchestration::{
    COORDINATOR, TOKEN, scratch_repo_with_tspec, session_stopped, session_stopped_without_coordinator, start,
    workspace_create,
};
use herdr_core::terminals::{CHILD_LABEL_SPACE, LabelSource, NewTerminal, Registry, parse_id};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Command;

const A_UUID: &str = "22222222-bbbb-4bbb-8bbb-222222222222";
const B_UUID: &str = "33333333-cccc-4ccc-8ccc-333333333333";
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
    ws_handle_alpha: String,
}

fn rpc_err_kind(s: &Session, params: Value) -> String {
    let response = rpc(s, "agent.list", params);
    response["error"]["data"]["kind"]
        .as_str()
        .unwrap_or_else(|| panic!("expected role_denied rpc error, got {response}"))
        .to_string()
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
        let created = workspace_create(&s, &repo_s, name, branch, "HEAD");
        ws.push((
            created["workspace_id"].as_str().unwrap().to_string(),
            PathBuf::from(created["path"].as_str().unwrap()),
            created["handle"].as_str().unwrap().to_string(),
        ));
    }
    let (ws_alpha, path_alpha, ws_handle_alpha) = ws[0].clone();
    let (ws_beta, path_beta, _) = ws[1].clone();
    let (ws_ret, path_ret, _) = ws[2].clone();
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
    for index in 1..=16u32 {
        let labels = match index {
            1 => [("torcho.role".into(), "planner".into())].into(),
            3 => [("torcho.role".into(), "reviewer".into())].into(),
            _ => Default::default(),
        };
        let id = registry
            .create(NewTerminal { argv: vec!["sh".into()], cwd: repo_s.clone(), labels, ..Default::default() }, 1000)
            .unwrap();
        let terminal = registry.terminals.get_mut(&id).unwrap();
        terminal.pid = Some(std::process::id());
        terminal.program_started_ms = Some(1000);
        assert_eq!(terminal.address, format!("t{index}"));
    }
    let core_path = state_file(&s, "orchestration/core-state.json");
    let mut core_doc: Value = std::fs::read(&core_path)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_else(|| json!({"format_version": 6, "edges": []}));
    let repo_id = core_doc["worktrees"][&ws_alpha]["repo_id"].clone();
    let common_dir = core_doc["worktrees"][&ws_alpha]["common_dir"].clone();
    let machine_id = core_doc["worktrees"][&ws_alpha]["machine_id"].clone();
    for (id, name, path) in [
        ("ws-synthetic-nongit", "ws-nongit-name", &nongit_dir),
        ("ws-synthetic-unborn", "ws-unborn-name", &unborn_dir),
        ("ws-synthetic-missing", "ws-missing-name", &missing_dir),
    ] {
        core_doc["worktrees"][id] = json!({
            "worktree_uuid": id,
            "generation": 1,
            "repo_id": repo_id,
            "path": path.display().to_string(),
            "branch": "main",
            "created_ms": 1,
            "common_dir": common_dir,
            "name": name,
            "machine_id": machine_id,
            "protected": false,
        });
    }
    core_doc.as_object_mut().unwrap().remove("executions");
    core_doc["format_version"] = json!(6);
    if core_doc.get("edges").is_none() {
        core_doc["edges"] = json!([]);
    }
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
        agent_row(G_UUID, "executor-grand", "active", Some(A_UUID), Some(&ws_alpha), Some("t13"), None),
        agent_row(Q_UUID, "planner-q", "active", None, None, Some("t8"), None),
        agent_row(QC_UUID, "executor-qchild", "retired", Some(Q_UUID), None, Some("t14"), None),
        agent_row(EMPTY_UUID, "planner-empty", "active", None, None, Some("t9"), None),
        agent_row("dfdfdfdf-7777-4777-8777-dfdfdfdfdfdf", "planner-noterminal", "idle", None, None, None, None),
        agent_row(PB_UUID, "planner-batch", "active", None, None, None, None),
        agent_row(BATCH_CHILD_UUID, "executor-batchchild", "idle", Some(PB_UUID), None, Some("t16"), None),
        agent_row("decoy-under-runid", "executor-runid-decoy", "active", Some(RUN_P_ID), None, Some("t15"), None),
        agent_row(
            "ffffffff-9999-4999-8999-ffffffffffff",
            "executor-missing",
            "idle",
            Some(P_UUID),
            Some("ws-synthetic-missing"),
            Some("t12"),
            None,
        ),
    ];
    for agent in &agents {
        let owner = agent["agent_uuid"].as_str().unwrap();
        if let Some(address) = agent["terminal_address"].as_str() {
            registry
                .assign_terminal_label(
                    parse_id(address).unwrap(),
                    CHILD_LABEL_SPACE,
                    agent["display_name"].as_str(),
                    LabelSource::Dispatch,
                    Some(owner),
                )
                .unwrap();
        }
        core_doc["agents"][owner] = agent.clone();
    }
    std::fs::write(state_file(&s, "terminals.json"), serde_json::to_vec(&registry).unwrap()).unwrap();
    let nodes = [
        node_row("node-p-uuid", "node-planner-p", "active"),
        node_row("node-a-uuid", "node-alpha-handle", "active"),
        node_row("node-e-uuid", "node-unborn-handle", "pending"),
        node_row("node-batch-pb", "node-batch-planner", "active"),
        node_row("node-batch-child", "node-batch-child-handle", "active"),
    ];
    for node in &nodes {
        core_doc["nodes"][node["node_uuid"].as_str().unwrap()] = node.clone();
    }
    let runs = [
        (run_row(RUN_P_ID, 1, "active", "planner", Some("t1"), Some(&ws_alpha), Some(TOKEN), Some(1), 100), P_UUID, "node-p-uuid"),
        (run_row("run-a-exec-0001", 1, "active", "executor", Some("t2"), Some(&ws_alpha), None, None, 120), A_UUID, "node-a-uuid"),
        (run_row("run-r-exec-0001", 1, "completed", "executor", Some("t4"), Some(&ws_ret), None, None, 80), R_UUID, "node-r-uuid"),
        (
            run_row("run-empty-exec-0001", 1, "active", "planner", Some("t9"), Some(&ws_alpha), Some(TOKEN_EMPTY), Some(1), 140),
            EMPTY_UUID,
            "node-empty-uuid",
        ),
        (
            run_row("run-finished-cap", 1, "completed", "executor", Some("t10"), Some(&ws_alpha), Some(TOKEN_DONE), Some(1), 90),
            U_UUID,
            "node-finished-uuid",
        ),
        (
            run_row(BATCH_RUN_ID, 1, "active", "planner", Some("t11"), Some(&ws_alpha), Some(TOKEN_BATCH), Some(3), 150),
            PB_UUID,
            "node-batch-pb",
        ),
    ];
    for (run, agent_uuid, node_uuid) in &runs {
        seed_run(&mut core_doc, run.clone(), agent_uuid, node_uuid);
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
                    "node_uuid": "node-batch-pb",
                    "agent_uuid": PB_UUID,
                    "attempt": 1,
                    "state": "started"
                }, {
                    "target": {"kind": "new"},
                    "effective": {"role": "reviewer"},
                    "node_uuid": "node-batch-child",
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
        ws_handle_alpha,
    }
}

fn cap_env() -> [(&'static str, &'static str); 3] {
    [("HC_TERMINAL_ID", "t1"), ("TORCHO_LEASE_TOKEN", TOKEN), ("TORCHO_LEASE_GENERATION", "1")]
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
    ] {
        assert_eq!(rpc_err_kind(s, forged.clone()), "role_denied", "{forged}");
        let mut with_all = forged.clone();
        with_all["all"] = json!(true);
        assert_eq!(rpc_err_kind(s, with_all), "role_denied", "--all must not bypass auth: {forged}");
    }

    for envs in [&[][..], &[("HC_TERMINAL_ID", "t1")][..]] {
        for extra in [&[][..], &["--all"][..]] {
            let mut args = vec!["child", "list", "--json"];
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
        let mut args = vec!["child", "list", "--json"];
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
    assert_eq!(default, explicit_children, "child list default view is stable");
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
    let bad_parent_value = torcho_raw(s, &child_env, &["child", "list", "--parent", Q_UUID]);
    assert_eq!(bad_parent_value.status.code(), Some(2));

    let root_resp =
        rpc_ok(s, "agent.list", json!({"caller": null, "coordinator_token": COORDINATOR, "children": true}));
    assert_eq!(
        agent_handles(&root_resp),
        vec!["", "", "planner-empty", "planner-p", "planner-q"],
        "root agents without a terminal address remain visible without a child handle"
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
    assert_eq!(scoped_outside["agents"][0]["parent"], Value::Null, "no terminal label for the batch parent");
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

    let tty = run_tty(s, &child_env, &["child", "list"]);
    let lines: Vec<&str> = tty.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(!lines.is_empty(), "tty output: {tty}");
    let header: Vec<&str> = lines[0].split_whitespace().collect();
    assert_eq!(header, vec!["CHILD", "TYPE", "ROLE", "STATE", "LATEST"], "header: {tty}");
    let tty_text = lines.join("\n");
    for needle in [
        "executor-alpha",
        "executor-beta",
        "agent",
        "active",
        "idle",
        &f.subject_alpha,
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
        assert_eq!(keys_of(row), vec!["commit", "handle", "kind", "role", "state", "title"]);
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
        assert_eq!(
            keys_of(row),
            vec!["commit", "handle", "kind", "parent", "role", "run", "state", "title", "workspace"]
        );
        assert_eq!(row["parent"], json!("planner-p"));
    }
    let ca = composed_json["agents"].as_array().unwrap().iter().find(|r| r["handle"] == "executor-alpha").unwrap();
    assert_eq!(ca["workspace"], json!(f.ws_handle_alpha));
    assert_eq!(ca["run"], json!("node-alpha-handle"));
    let cb = composed_json["agents"].as_array().unwrap().iter().find(|r| r["handle"] == "executor-beta").unwrap();
    assert_eq!(cb["run"], Value::Null, "no node handle means null run, never a UUID prefix");

    let subset_tty = run_tty(s, &child_env, &["child", "list", "--run", "--workspace"]);
    let first = subset_tty.lines().next().unwrap_or("");
    assert_eq!(
        first.split_whitespace().collect::<Vec<_>>(),
        vec!["CHILD", "TYPE", "ROLE", "STATE", "LATEST", "WORKSPACE", "RUN"]
    );
    assert!(subset_tty.contains("node-alpha-handle"), "{subset_tty}");

    let empty_tty =
        run_tty(s, &[("TORCHO_LEASE_TOKEN", TOKEN_EMPTY), ("TORCHO_LEASE_GENERATION", "1")], &["child", "list"]);
    let empty_lines: Vec<&str> = empty_tty.lines().filter(|l| !l.trim().is_empty()).collect();
    assert_eq!(empty_lines.len(), 1, "empty TTY list still has header only: {empty_tty}");
    assert_eq!(empty_lines[0].split_whitespace().next(), Some("CHILD"));
    let empty_json = agent_list_children(s, &[("TORCHO_LEASE_TOKEN", TOKEN_EMPTY), ("TORCHO_LEASE_GENERATION", "1")], &["--json"]);
    assert_eq!(empty_json, json!({"agents": []}));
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

    let tty = run_tty(s, &child_env, &["child", "list"]);
    for forbidden in ["fatal", "git_failed", "not a git repository"] {
        assert!(!tty.contains(forbidden), "human output hides git errors: {tty}");
    }
}

#[test]
fn removed_entity_spellings_and_child_flags_fail_before_core_start() {
    let s = session_stopped_without_coordinator();
    for args in [
        &["child", "list", "--full"][..],
        &["child", "list", "--children"][..],
        &["ls"][..],
        &["kill", "run-1"][..],
        &["send", "run-1", "hello"][..],
        &["accept", "run-1"][..],
        &["settle", "run-1"][..],
        &["barrier", "clear", "--reason", "old"][..],
        &["agent", "ls"][..],
        &["agent", "list"][..],
        &["conversation", "search", "group", "team"][..],
        &["run", "ls"][..],
        &["run", "kill", "run-1"][..],
        &["workspace", "ls"][..],
        &["workspace", "list"][..],
        &["workspace", "create"][..],
        &["worktree", "create"][..],
        &["worktree", "ls"][..],
        &["worktree", "merge", "w1", "--remove"][..],
        &["handoff", "ls"][..],
        &["run", "log", "run-1", "--full"][..],
        &["run", "log", "run-1", "--tail", "0"][..],
        &["run", "log", "run-1", "--lines", "5:2"][..],
        &["child", "file", "read"][..],
        &["child", "send", "run-1", "hello", "--attempt", "1"][..],
        &["child", "list", "--parent", "11111111-aaaa-4aaa-8aaa-111111111111"][..],
    ] {
        let out = torcho_raw(&s, &[], args);
        assert_eq!(out.status.code(), Some(2), "{args:?}: {out:?}");
        assert!(out.stdout.is_empty(), "{args:?}: usage rejection wrote stdout: {out:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!stderr.to_lowercase().contains("connection refused"), "clap rejects before connect: {stderr}");
        assert!(!stderr.contains("hc "), "{args:?}: usage rejection recommends a bare hc command: {stderr}");
    }
    assert!(!s.connect_ok(), "core was never started");

    let full_err = torcho_raw(&s, &[], &["child", "list", "--full"]);
    assert!(String::from_utf8_lossy(&full_err.stderr).contains("--full"));
    let hc_out = s.hc(&["agent", "ls"]);
    assert!(!hc_out.status.success(), "hc must not mount agent ls");

    let top_help = torcho_raw(&s, &[], &["--help"]);
    assert!(top_help.status.success() && String::from_utf8_lossy(&top_help.stdout).contains("child"));
    let ls_help = torcho_raw(&s, &[], &["child", "list", "--help"]);
    assert!(ls_help.status.success());
    let ls_help_text = String::from_utf8_lossy(&ls_help.stdout);
    for flag in ["--all", "--workspace", "--parent", "--run"] {
        assert!(ls_help_text.contains(flag), "ls --help misses {flag}: {ls_help_text}");
    }
    assert!(!ls_help_text.contains("--full"), "child list help has no --full: {ls_help_text}");
    assert!(!ls_help_text.contains("--children"), "child list help has no redundant --children: {ls_help_text}");
    let run_ls_help = torcho_raw(&s, &[], &["run", "list", "--help"]);
    assert!(String::from_utf8_lossy(&run_ls_help.stdout).contains("--full"), "run list keeps --full");
    assert!(!s.connect_ok());
}

#[test]
fn listing_has_zero_write_side_effects_and_preserves_run_list() {
    let f = rich_session();
    let s = &f.s;
    let core_path = state_file(s, "orchestration/core-state.json");
    let ws_path = state_file(s, "orchestration/workspaces.json");
    let core_before = std::fs::read(&core_path).unwrap();
    assert!(!ws_path.exists(), "legacy workspaces.json must not be created");
    let run_list_params = json!({
        "coordinator_token": COORDINATOR, "caller": null,
        "paths": ["src/lib.rs"], "prompt": "src/lib.rs edit"
    });
    let run_list_before = rpc_ok(s, "run.list", run_list_params.clone());
    let coordinator = [("TORCHO_COORDINATOR_TOKEN", COORDINATOR)];
    let run_filter = ["run", "list", "--run-id", RUN_P_ID];
    let compact_run = torcho_json_env(s, &coordinator, &run_filter);
    assert_eq!(compact_run["runs"].as_array().unwrap().len(), 1);
    assert_eq!(compact_run["runs"][0]["run_id"], RUN_P_ID);
    let matching_run =
        run_list_before["runs"].as_array().unwrap().iter().find(|run| run["run_id"] == RUN_P_ID).unwrap();
    assert_eq!(compact_run["runs"][0]["state"], matching_run["state"]);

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
    assert!(!ws_path.exists(), "legacy workspaces.json must not be created");
    let run_list_after = rpc_ok(s, "run.list", run_list_params);
    assert_eq!(run_list_after, run_list_before, "run.list / reuse candidates response unchanged");
    assert_eq!(torcho_json_env(s, &coordinator, &run_filter), compact_run);
    assert_eq!(git(&f.path_alpha, &["status", "--porcelain"]), "", "HEAD observation does not touch index/worktree");
    assert!(f.ws_alpha.starts_with("ws-") || !f.ws_alpha.is_empty());
}
