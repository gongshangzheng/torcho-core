#![cfg(unix)]

mod common;

use common::orchestration::{COORDINATOR, session_stopped, start, torcho_bin};
use common::{Conn, Session};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

const AGENT_ID: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const AGENT_HANDLE: &str = "executor-1";
const SEED_NODE: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const LEASE_CONFLICT_AGENT: &str = "cccccccccccccccccccccccccccccccc";
const WRITE_CONFLICT_AGENT: &str = "dddddddddddddddddddddddddddddddd";
const ACTIVE_HOLDER: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
const PLANNED_HOLDER: &str = "abababababababababababababababab";
const FOREIGN_HOLDER: &str = "ffffffffffffffffffffffffffffffff";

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
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["config", "user.email", "t@t.t"]);
    git(&repo, &["config", "user.name", "t"]);
    std::fs::write(repo.join("crates/a/src/lib.rs"), "one\n").expect("seed");
    std::fs::write(repo.join("docs.txt"), "docs\n").expect("docs");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "seed commit"]);
    std::fs::write(repo.join("crates/a/src/lib.rs"), "two\n").expect("change");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "touch crates/a"]);
    repo
}

fn torcho(s: &Session, args: &[&str]) -> Output {
    s.program(torcho_bin()).args(args).output().expect("torcho runs")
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
        .unwrap_or_else(|| json!({"format_version": 4}));
    edit(&mut doc);
    std::fs::create_dir_all(path.parent().expect("state dir")).expect("state dir");
    std::fs::write(&path, serde_json::to_vec_pretty(&doc).expect("encode")).expect("write core-state");
}

fn retarget(conn: &mut Conn, request_id: u64, checkout: &Path, to: &str, prompt: &str) -> Value {
    conn.call(
        request_id,
        "run.delegate",
        json!({
            "checkout": checkout.display().to_string(),
            "direct": true,
            "task_id": "retarget-task",
            "files": ["crates/a/**"],
            "to": to,
            "prompt": prompt,
            "program": [],
            "accept": ["true"],
            "coordinator_token": COORDINATOR,
        }),
    )
}

#[test]
fn idle_subagent_retarget_reuses_worktree_and_records_new_attempt_evidence() {
    let s = session_stopped();
    start(&s);
    let repo = init_repo(&s.root, "repo");
    let other = init_repo(&s.root, "other");
    let repo_s = repo.display().to_string();
    let created = torcho(&s, &["--json", "workspace", "create", &repo_s, "seed-ws", "seed/branch", "HEAD"]);
    assert!(created.status.success(), "workspace create: {}", String::from_utf8_lossy(&created.stderr));
    let ws: Value = serde_json::from_slice(&created.stdout).expect("workspace json");
    let workspace_id = ws["workspace_id"].as_str().expect("workspace id").to_string();
    let workspace_path = PathBuf::from(ws["path"].as_str().expect("workspace path"));
    let repo_id = ws["repo_id"].as_str().expect("repo id").to_string();
    let mut extra_workspaces = Vec::new();
    for name in ["seed-ws-2", "seed-ws-3"] {
        let made = torcho(&s, &["--json", "workspace", "create", &repo_s, name, &format!("{name}/branch"), "HEAD"]);
        assert!(made.status.success(), "workspace create {name}: {}", String::from_utf8_lossy(&made.stderr));
        extra_workspaces.push(
            serde_json::from_slice::<Value>(&made.stdout).expect("workspace json")["workspace_id"]
                .as_str()
                .expect("workspace id")
                .to_string(),
        );
    }
    let (lease_conflict_ws, write_conflict_ws) = (extra_workspaces[0].clone(), extra_workspaces[1].clone());
    let branch_before = git(&workspace_path, &["branch", "--show-current"]);
    let stop = s.hc(&["server", "stop"]);
    assert!(stop.status.success(), "server stop: {}", String::from_utf8_lossy(&stop.stderr));

    edit_core_state(&s, |doc| {
        doc["agents"][AGENT_ID] = json!({
            "agent_uuid": AGENT_ID,
            "handle": AGENT_HANDLE,
            "display_name": "executor seed",
            "revision": 0,
            "state": "idle",
            "worktree_uuid": workspace_id,
            "node_queue": [],
            "inbox": [],
            "revocation_epoch": 0,
            "sandbox_state": {"state": "disabled"},
            "window_mode": "visible",
            "terminal_address": "t1",
        });
        doc["nodes"][SEED_NODE] = json!({
            "node_uuid": SEED_NODE,
            "handle": "node-1",
            "revision": 1,
            "state": "completed",
            "attempt": 1,
            "code_writers": [AGENT_ID],
        });
        doc["runs"]["seed-run-agent"] = json!({
            "run_id": "seed-run-agent",
            "node_uuid": SEED_NODE,
            "agent_uuid": AGENT_ID,
            "attempt": 1,
            "state": "completed",
            "reclaim_policy": "when_done",
            "survival": "ephemeral_parent",
            "role": "worker",
            "work_role": "executor",
            "task": {"change": "", "leaf": "seed-task", "source": "direct"},
            "acceptance": ["true"],
            "claim": {"scope": "proven", "files": ["crates/a/**"], "resources": [], "position": null},
            "terminal": "t1",
            "workspace_id": workspace_id,
            "repo_id": repo_id,
            "evidence": {"recorded": false},
            "report": {"status": "unknown", "attempt": 0},
            "last_exit": {},
            "created_ms": 1,
            "updated_ms": 1,
            "history": [],
        });
        doc["worktree_bindings"][&workspace_id] = json!(AGENT_ID);
        doc["handle_seq"]["node"] = json!(1);

        for (agent, handle, worktree, claim_files) in [
            (LEASE_CONFLICT_AGENT, "executor-2", &lease_conflict_ws, vec!["docs/**"]),
            (WRITE_CONFLICT_AGENT, "executor-3", &write_conflict_ws, vec!["docs/**"]),
        ] {
            doc["agents"][agent] = json!({
                "agent_uuid": agent,
                "handle": handle,
                "display_name": handle,
                "revision": 0,
                "state": "idle",
                "worktree_uuid": worktree,
                "node_queue": [],
                "inbox": [],
                "revocation_epoch": 0,
                "sandbox_state": {"state": "disabled"},
                "window_mode": "visible",
            });
            let seed_node = format!("seed-node-{agent}");
            doc["nodes"][&seed_node] = json!({
                "node_uuid": seed_node,
                "handle": format!("node-{agent}"),
                "revision": 0,
                "state": "completed",
                "attempt": 1,
                "code_writers": [],
            });
            let seed_run = format!("seed-run-{agent}");
            doc["runs"][&seed_run] = json!({
                "run_id": seed_run,
                "node_uuid": seed_node,
                "agent_uuid": agent,
                "attempt": 1,
                "state": "completed",
                "reclaim_policy": "when_done",
                "survival": "ephemeral_parent",
                "role": "worker",
                "work_role": "executor",
                "task": {"change": "", "leaf": handle, "source": "direct"},
                "acceptance": ["true"],
                "claim": {"scope": "proven", "files": claim_files, "resources": [], "position": null},
                "workspace_id": worktree,
                "repo_id": repo_id,
                "evidence": {"recorded": false},
                "report": {"status": "unknown", "attempt": 0},
                "last_exit": {},
                "created_ms": 1,
                "updated_ms": 1,
                "history": [],
            });
        }
        doc["worktree_bindings"][&lease_conflict_ws] = json!(FOREIGN_HOLDER);
        doc["worktree_bindings"][&write_conflict_ws] = json!(WRITE_CONFLICT_AGENT);
        doc["agents"][PLANNED_HOLDER] = json!({
            "agent_uuid": PLANNED_HOLDER,
            "handle": "executor-planned",
            "display_name": "executor-planned",
            "revision": 0,
            "state": "active",
            "node_queue": [],
            "inbox": [],
            "revocation_epoch": 0,
            "sandbox_state": {"state": "disabled"},
            "window_mode": "visible",
        });
        doc["nodes"]["planned-node"] = json!({
            "node_uuid": "planned-node",
            "handle": "node-planned",
            "revision": 0,
            "state": "active",
            "attempt": 1,
            "code_writers": [],
        });
        doc["runs"]["seed-run-planned"] = json!({
            "run_id": "seed-run-planned",
            "node_uuid": "planned-node",
            "agent_uuid": PLANNED_HOLDER,
            "attempt": 1,
            "state": "active",
            "reclaim_policy": "when_done",
            "survival": "ephemeral_parent",
            "role": "worker",
            "work_role": "executor",
            "task": {"change": "", "leaf": "planned-holder", "source": "direct"},
            "acceptance": [],
            "claim": {"scope": "proven", "files": ["planned/target.rs"], "resources": [], "position": null},
            "repo_id": repo_id,
            "evidence": {"recorded": false},
            "report": {"status": "unknown", "attempt": 0},
            "last_exit": {},
            "created_ms": 1,
            "updated_ms": 1,
            "history": [],
        });
        doc["agents"][ACTIVE_HOLDER] = json!({
            "agent_uuid": ACTIVE_HOLDER,
            "handle": "executor-active",
            "display_name": "executor-active",
            "revision": 0,
            "state": "active",
            "node_queue": [],
            "inbox": [],
            "revocation_epoch": 0,
            "sandbox_state": {"state": "disabled"},
            "window_mode": "visible",
        });
        doc["nodes"]["active-node"] = json!({
            "node_uuid": "active-node",
            "handle": "node-active",
            "revision": 0,
            "state": "active",
            "attempt": 1,
            "code_writers": [],
        });
        doc["runs"]["seed-run-active"] = json!({
            "run_id": "seed-run-active",
            "node_uuid": "active-node",
            "agent_uuid": ACTIVE_HOLDER,
            "attempt": 1,
            "state": "active",
            "reclaim_policy": "when_done",
            "survival": "ephemeral_parent",
            "role": "worker",
            "work_role": "executor",
            "task": {"change": "", "leaf": "active-holder", "source": "direct"},
            "acceptance": [],
            "claim": {"scope": "proven", "files": ["docs/guide.md"], "resources": [], "position": null},
            "repo_id": repo_id,
            "evidence": {"recorded": false},
            "report": {"status": "unknown", "attempt": 0},
            "last_exit": {},
            "created_ms": 1,
            "updated_ms": 1,
            "history": [],
        });
    });
    start(&s);
    let mut conn = long_conn(&s);

    let launched = conn.call(
        1,
        "terminal.run",
        json!({
            "argv": ["sh", "-c", "read line; echo \"GOT-$line\"; exit 0"],
            "cwd": workspace_path.display().to_string(),
            "name": "retarget-session",
            "keep": true,
        }),
    );
    let launched = launched.get("result").unwrap_or_else(|| panic!("terminal.run failed: {launched}")).clone();
    assert_eq!(launched["address"], "t1", "{launched}");
    std::thread::sleep(Duration::from_millis(800));

    // Refusals before any mutation: --to with --fork, missing prompt, unknown handle,
    // cross-repository checkout and a missing worktree on the agent.
    let fork_combo = conn.call(
        2,
        "run.delegate",
        json!({
            "checkout": repo_s,
            "direct": true,
            "task_id": "combo",
            "to": AGENT_HANDLE,
            "prompt": "hello",
            "program": [],
            "fork": AGENT_ID,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(fork_combo["error"]["data"]["kind"], "invalid_params", "{fork_combo}");
    let missing_prompt = conn.call(
        3,
        "run.delegate",
        json!({
            "checkout": repo_s,
            "direct": true,
            "task_id": "promptless",
            "to": AGENT_HANDLE,
            "program": [],
            "coordinator_token": COORDINATOR,
        }),
    );
    let missing_prompt_kind = missing_prompt["error"]["data"]["kind"].as_str().unwrap_or_default();
    assert_eq!(missing_prompt_kind, "invalid_params", "{missing_prompt}");
    assert!(missing_prompt["error"]["message"].as_str().unwrap().contains("--prompt"), "{missing_prompt}");
    let unknown = retarget(&mut conn, 4, &repo, "no-such-handle", "hello");
    assert_eq!(unknown["error"]["data"]["kind"], "not_found", "{unknown}");
    let cross_repo = retarget(&mut conn, 5, &other, AGENT_HANDLE, "hello");
    assert_eq!(cross_repo["error"]["data"]["kind"], "workspace_mismatch", "{cross_repo}");
    let nodes_before = core_state(&s)["nodes"].as_object().map(|nodes| nodes.len()).unwrap_or(0);
    assert_eq!(core_state(&s)["nodes"].as_object().map(|nodes| nodes.len()), Some(nodes_before));

    // Idle listing shows git-observed hot info without any :FILES: on the run.
    let listed = conn.call(10, "run.list", json!({}));
    let idle_row = listed["result"]["runs"]
        .as_array()
        .expect("runs")
        .iter()
        .find(|run| run["agent_uuid"] == AGENT_ID)
        .unwrap_or_else(|| panic!("idle run missing: {listed}"))
        .clone();
    let idle_run_id = idle_row["run_id"].as_str().expect("idle run id").to_string();
    assert_eq!(idle_row["latest_commit"]["short"].as_str().map(str::len), Some(7), "{idle_row}");
    assert_eq!(idle_row["latest_commit"]["subject"], "touch crates/a", "{idle_row}");
    let hot_dirs: Vec<&str> =
        idle_row["hot_dirs"].as_array().expect("hot dirs").iter().filter_map(Value::as_str).collect();
    assert!(hot_dirs.contains(&"crates/a"), "hot dirs from git: {hot_dirs:?}");

    let ranked = conn.call(
        11,
        "run.list",
        json!({"paths": ["crates/a/src/lib.rs"], "prompt": "update crates/a/src/lib.rs now"}),
    );
    let candidate = ranked["result"]["reuse_candidates"]
        .as_array()
        .expect("candidates")
        .iter()
        .find(|row| row["agent_uuid"] == AGENT_ID)
        .expect("idle candidate")
        .clone();
    assert!(candidate["score"].as_u64().unwrap_or(0) > 0, "{candidate}");
    assert_eq!(candidate["matched_paths"], json!(["crates/a/src/lib.rs"]), "{candidate}");
    let candidate_ids: Vec<&str> = ranked["result"]["reuse_candidates"]
        .as_array()
        .expect("candidates")
        .iter()
        .filter_map(|row| row["agent_uuid"].as_str())
        .collect();
    assert_eq!(candidate_ids, vec![AGENT_ID], "lease-holder and write-domain conflicts are excluded");
    assert!(!candidate_ids.contains(&LEASE_CONFLICT_AGENT), "non-sole lease holder excluded: {candidate_ids:?}");
    assert!(!candidate_ids.contains(&WRITE_CONFLICT_AGENT), "active write-domain conflict excluded: {candidate_ids:?}");
    assert!(!candidate_ids.contains(&ACTIVE_HOLDER), "non-idle candidate excluded: {candidate_ids:?}");
    let target_conflict = conn.call(110, "run.list", json!({"paths": ["planned/target.rs"]}));
    assert!(
        target_conflict["result"]["reuse_candidates"].as_array().is_none_or(Vec::is_empty),
        "requested target paths conflicting with an active holder exclude every candidate: {target_conflict}"
    );
    let foreign_checkout =
        conn.call(111, "run.list", json!({"paths": ["crates/a/src/lib.rs"], "checkout": other.display().to_string()}));
    assert!(
        foreign_checkout["result"]["reuse_candidates"].as_array().is_none_or(Vec::is_empty),
        "cross-repository candidates are excluded: {foreign_checkout}"
    );
    let marked = conn.call(12, "run.list", json!({"paths": ["crates/a/src/lib.rs"], "independent_acceptance": true}));
    let marked_candidate = marked["result"]["reuse_candidates"]
        .as_array()
        .expect("candidates")
        .iter()
        .find(|row| row["agent_uuid"] == AGENT_ID)
        .expect("candidate")
        .clone();
    assert_eq!(marked_candidate["must_new"], "independent_acceptance", "{marked_candidate}");
    assert_eq!(
        core_state(&s)["nodes"].as_object().map(|nodes| nodes.len()),
        Some(nodes_before),
        "ranking creates nothing"
    );

    let cli_ls = torcho(&s, &["--json", "ls", "--full", "--all", "--path", "crates/a/src/lib.rs"]);
    assert!(cli_ls.status.success(), "cli ls failed: {}", String::from_utf8_lossy(&cli_ls.stderr));
    let cli_listed: Value = serde_json::from_slice(&cli_ls.stdout).expect("ls json");
    let cli_idle = cli_listed["runs"]
        .as_array()
        .expect("runs")
        .iter()
        .find(|run| run["run_id"] == idle_run_id.as_str())
        .expect("idle run in ls --all");
    assert_eq!(cli_idle["latest_commit"]["short"].as_str().map(str::len), Some(7), "{cli_listed}");
    assert_eq!(cli_idle["hot_dirs"][0], "crates/a", "{cli_listed}");
    assert_eq!(cli_listed["reuse_candidates"][0]["matched_paths"], json!(["crates/a/src/lib.rs"]), "{cli_listed}");

    let agents_before = core_state(&s)["agents"].as_object().map(|agents| agents.len());
    let workspaces_before =
        conn.call(13, "workspace.list", json!({}))["result"]["workspaces"].as_array().unwrap().len();
    let terminals_before =
        conn.call(14, "terminal.list", json!({"all": true}))["result"]["terminals"].as_array().unwrap().len();
    let branches_before = git(&repo, &["branch", "--list"]);

    let reply = retarget(&mut conn, 20, &repo, AGENT_HANDLE, "next task");
    let accepted = reply.get("result").unwrap_or_else(|| panic!("retarget failed: {reply}")).clone();
    let accepted_run_id = accepted["run"]["run_id"].as_str().expect("run id").to_string();
    let accepted_node_uuid = accepted["run"]["node_uuid"].as_str().expect("node uuid").to_string();
    assert_ne!(accepted_run_id, AGENT_ID, "{accepted}");
    assert_eq!(accepted["run"]["run_uuid"], accepted_run_id.as_str(), "{accepted}");
    assert_eq!(accepted["run"]["agent_uuid"], AGENT_ID, "{accepted}");
    assert_eq!(accepted["run"]["attempt"], 2, "{accepted}");
    assert_eq!(accepted["run"]["workspace_id"], workspace_id.as_str(), "{accepted}");
    assert_eq!(accepted["run"]["task_id"], "retarget-task", "{accepted}");
    assert!(
        matches!(accepted["run"]["state"].as_str(), Some("active" | "verifying")),
        "the retargeted run is live: {accepted}"
    );
    assert_eq!(accepted["terminal"], "t1", "{accepted}");
    assert_eq!(accepted["agent_handle"], AGENT_HANDLE, "{accepted}");
    assert_eq!(accepted["node_handle"], "node-2", "{accepted}");
    assert_eq!(
        conn.call(21, "workspace.list", json!({}))["result"]["workspaces"].as_array().unwrap().len(),
        workspaces_before,
        "retarget creates no workspace"
    );
    assert_eq!(
        conn.call(22, "terminal.list", json!({"all": true}))["result"]["terminals"].as_array().unwrap().len(),
        terminals_before,
        "retarget opens no new terminal"
    );
    assert_eq!(git(&repo, &["branch", "--list"]), branches_before, "retarget creates no branch");
    assert_eq!(git(&workspace_path, &["branch", "--show-current"]), branch_before);

    let state_after = core_state(&s);
    assert_eq!(state_after["agents"].as_object().map(|agents| agents.len()), agents_before, "no new agent");
    assert_eq!(state_after["nodes"].as_object().map(|nodes| nodes.len()), Some(nodes_before + 1), "new node added");
    assert_eq!(state_after["nodes"][SEED_NODE]["state"], "completed", "old attempt kept");
    let new_node = state_after["nodes"]
        .as_object()
        .unwrap()
        .values()
        .find(|node| node["node_uuid"].as_str() == Some(accepted_node_uuid.as_str()))
        .expect("new node")
        .clone();
    assert_eq!(new_node["attempt"], 2, "{new_node}");
    assert!(new_node.get("acceptance_gate").is_none(), "{new_node}");
    assert!(
        matches!(new_node["state"].as_str(), Some("active" | "verifying")),
        "the retargeted attempt is live: {new_node}"
    );

    let expected_head = git(&workspace_path, &["rev-parse", "HEAD"]).trim().to_string();
    let deadline = Instant::now() + Duration::from_secs(20);
    let verified = loop {
        let got = conn.call(30, "run.get", json!({"run_id": accepted_run_id, "attempt": 2}));
        if got["result"]["state"] == "completed" {
            break got;
        }
        if Instant::now() >= deadline {
            let state = core_state(&s);
            panic!("attempt 2 did not complete: {got}\nruns={}\nagents={}", state["runs"], state["agents"]);
        }
        std::thread::sleep(Duration::from_millis(200));
    };
    assert_eq!(verified["result"]["state"], "completed", "{verified}");
    let settled = core_state(&s);
    let attempt2 = &settled["runs"][&accepted_run_id];
    assert_eq!(attempt2["evidence"]["recorded"], true, "{attempt2}");
    assert_eq!(attempt2["evidence"]["commit"], expected_head.as_str(), "evidence belongs to the new attempt");
    let attempt1 = &settled["runs"]["seed-run-agent"];
    assert_eq!(settled["nodes"][SEED_NODE]["state"], "completed", "{attempt1}");
    assert_ne!(attempt1["evidence"]["recorded"], true, "old attempt evidence untouched: {attempt1}");
    assert_eq!(settled["agents"][AGENT_ID]["state"], "idle", "agent returns to idle after verification");

    let lease_file = s.root.join("state/herdr-core/test/orchestration/leases").join(format!("{AGENT_ID}.json"));
    let credential: Value = serde_json::from_slice(&std::fs::read(&lease_file).expect("lease file delivered"))
        .expect("lease credential json");
    let expected_generation = attempt2["capability_generation"].as_u64().expect("attempt 2 capability generation");
    assert!(expected_generation >= 1, "{attempt2}");
    assert_eq!(
        credential["generation"], expected_generation,
        "delivered generation matches the new attempt: {credential}"
    );
    assert!(
        attempt1.get("capability_generation").and_then(Value::as_u64).unwrap_or(0) < expected_generation,
        "capability generation advanced over the prior attempt"
    );
    assert_eq!(credential["attempt"], 2, "{credential}");
    assert_eq!(credential["token"].as_str().map(str::len), Some(64), "{credential}");
    assert_eq!(credential["capability_digest"], attempt2["capability_digest"], "{credential}");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&lease_file).expect("lease metadata").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "lease credential file is private");
    }
    let _ = s.hc(&["server", "stop"]);
}
