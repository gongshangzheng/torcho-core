use super::Session;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::process::Command;

pub const COORDINATOR: &str = "112233445566778899aabbccddeeff00112233445566778899aabbccddeeff00";
pub const TOKEN: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";
pub const LEAF_ID: &str = "22222222-2222-4222-8222-222222222222";

pub fn encode_core_state(rows: &[Value]) -> Vec<u8> {
    let mut runs = serde_json::Map::new();
    let mut nodes = serde_json::Map::new();
    let mut agents = serde_json::Map::new();
    for row in rows {
        let id = row["run_id"].as_str().or_else(|| row["run_uuid"].as_str()).unwrap_or_default().to_string();
        let attempt = row["attempt"].as_u64().unwrap_or(1);
        let node_uuid = row["node_uuid"].as_str().map(str::to_string).unwrap_or_else(|| format!("node-{id}"));
        let agent_uuid = row["agent_uuid"].as_str().map(str::to_string).unwrap_or_else(|| format!("agent-{id}"));
        let state = row["state"].as_str().unwrap_or("active");
        let node_state = match state {
            "pending" | "ready" | "active" | "waiting" | "verifying" | "completed" | "failed" | "cancelled" => state,
            "verified" => "completed",
            _ => "active",
        };
        let mut normalized = row.clone();
        if let Some(object) = normalized.as_object_mut() {
            object.remove("run_id");
            object.insert("run_uuid".into(), json!(id));
            object.insert("node_uuid".into(), json!(node_uuid));
            object.insert("agent_uuid".into(), json!(agent_uuid));
        }
        runs.insert(id.clone(), normalized);
        let title = row["task"]["title"]
            .as_str()
            .filter(|t| !t.trim().is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("node-{}", &id[..id.len().min(8)]));
        nodes.insert(
            node_uuid.clone(),
            json!({
                "node_uuid": node_uuid,
                "handle": format!("node-{}", &id[..id.len().min(8)]),
                "node_kind": "task",
                "title": title,
                "summary": format!("node-{}", &id[..id.len().min(8)]),
                "revision": 0,
                "state": node_state,
                "attempt": attempt,
                "code_writers": [],
            }),
        );
        agents.insert(
            agent_uuid.clone(),
            json!({
                "agent_uuid": agent_uuid,
                "handle": format!("worker-{}", &id[..id.len().min(8)]),
                "display_name": "worker",
                "revision": 0,
                "state": "ready",
                "window_mode": "visible",
            }),
        );
    }
    serde_json::to_vec_pretty(&json!({
        "format_version": 6,
        "edges": [],
        "runs": runs,
        "nodes": nodes,
        "agents": agents,
    }))
    .expect("encode core-state.json")
}

pub fn write_runs(path: &Path, rows: &[Value]) -> std::io::Result<()> {
    let target = path.parent().map(|d| d.join("core-state.json")).unwrap_or_else(|| path.to_path_buf());
    std::fs::write(target, encode_core_state(rows))
}

pub fn digest(token: &str) -> String {
    let bytes: Vec<u8> =
        (0..token.len()).step_by(2).map(|i| u8::from_str_radix(&token[i..i + 2], 16).unwrap()).collect();
    Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
}

pub fn torcho_bin() -> &'static Path {
    super::binary::torcho_test_bin()
}

pub fn session_stopped() -> Session {
    let mut s = Session::new();
    let worktrees = s.root.join("worktrees");
    std::fs::create_dir_all(&worktrees).unwrap();
    s.env.push(("SSH_CONNECTION".into(), "test-direct".into()));
    s.env.push(("TORCHO_COORDINATOR_TOKEN".into(), COORDINATOR.into()));
    s.env.push(("TORCHO_WORKTREE_ROOT".into(), worktrees.display().to_string()));
    s
}

pub fn session_stopped_without_coordinator() -> Session {
    let mut s = Session::new();
    let worktrees = s.root.join("worktrees");
    std::fs::create_dir_all(&worktrees).unwrap();
    s.env.push(("SSH_CONNECTION".into(), "test-direct".into()));
    s.env.push(("TORCHO_WORKTREE_ROOT".into(), worktrees.display().to_string()));
    s
}

pub fn write_token_file(s: &Session, contents: &[u8], mode: u32) {
    let file = s.root.join("config/torcho/coordinator.token");
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    std::fs::write(&file, contents).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode)).unwrap();
    }
    #[cfg(not(unix))]
    let _ = mode;
}

pub fn session_with_token_file(contents: &[u8], mode: u32) -> Session {
    let s = session_stopped_without_coordinator();
    write_token_file(&s, contents, mode);
    start(&s);
    s
}

pub fn session_without_worktree_root() -> Session {
    let mut s = Session::new();
    s.env.push(("SSH_CONNECTION".into(), "test-direct".into()));
    s.env.push(("TORCHO_COORDINATOR_TOKEN".into(), COORDINATOR.into()));
    start(&s);
    s
}

pub fn session() -> Session {
    let s = session_stopped();
    start(&s);
    s
}

pub fn prepend_path(s: &mut Session, dir: &Path) {
    let real_home = std::env::var_os("HOME").map(PathBuf::from);
    let base: Vec<PathBuf> = std::env::var_os("PATH")
        .map(|p| {
            std::env::split_paths(&p)
                .filter(|d| {
                    let under_home = real_home.as_ref().is_some_and(|h| d.starts_with(h));
                    !(under_home && (d.join("hc").exists() || d.join("herdr-core").exists()))
                })
                .collect()
        })
        .unwrap_or_default();
    let mut paths = vec![dir.to_path_buf()];
    paths.extend(base);
    let joined = std::env::join_paths(paths).unwrap().to_string_lossy().into_owned();
    s.env.push(("PATH".into(), joined));
}

pub fn attach_tspec_bin(s: &mut Session) -> Option<PathBuf> {
    let tspec = std::env::var_os("TSPEC")
        .map(PathBuf::from)
        .or_else(|| std::env::split_paths(&std::env::var_os("PATH")?).map(|d| d.join("tspec")).find(|p| p.exists()))?;
    let node = std::env::var_os("HC_TEST_NODE")
        .map(PathBuf::from)
        .filter(|p| p.exists())
        .or_else(|| std::env::split_paths(&std::env::var_os("PATH")?).map(|d| d.join("node")).find(|p| p.exists()))?;
    let ok = Command::new(&node)
        .arg("--version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .is_ok_and(|st| st.success());
    if !ok {
        return None;
    }
    let bin = s.root.join("tspec-bin");
    std::fs::create_dir_all(&bin).ok()?;
    for (name, target) in [("tspec", tspec.as_path()), ("node", node.as_path())] {
        let link = bin.join(name);
        let _ = std::fs::remove_file(&link);
        #[cfg(unix)]
        std::os::unix::fs::symlink(target, &link).ok()?;
    }
    prepend_path(s, &bin);
    Some(bin)
}

pub fn scratch_repo_with_tspec(root: &Path) -> PathBuf {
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
    let tspec_root = repo.join(".torcho/tspec");
    let change = tspec_root.join("changes/demo");
    std::fs::create_dir_all(change.join("specs/demo")).expect("change dirs");
    std::fs::write(tspec_root.join("config.yaml"), "schema: spec-driven-org\n").expect("config");
    std::fs::write(
        change.join(".tspec.yaml"),
        "schema: spec-driven-org\nid: 5f2c8b10-3a4e-4d7c-9b1f-2e6a8c0d4e11\nslug: demo\nstate: active\ncreated: 2026-12-12\n",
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
    std::fs::write(
        change.join("tasks.org"),
        format!(
            "#+TITLE: Tasks\n#+STARTUP: num\n#+TSPEC_TASK_MODEL: workflow-v1\n#+TODO: TODO DOING WAITING | DONE CANCELLED ABORTED\n\n* TODO Demo parent\n:PROPERTIES:\n:ID: 11111111-1111-4111-8111-111111111111\n:HANDLE: demo-parent\n:END:\nParent.\n** TODO Demo leaf\n:PROPERTIES:\n:ID: {LEAF_ID}\n:HANDLE: demo-leaf\n:END:\nDo the thing.\n"
        ),
    )
    .expect("tasks");
    run(&["add", "."]);
    run(&["commit", "-qm", "init"]);
    repo
}

pub fn start(s: &Session) {
    let log = std::fs::File::create(s.root.join("direct-core.log")).unwrap();
    let mut server = s
        .cmd()
        .arg("serve")
        .stdin(std::process::Stdio::null())
        .stdout(log.try_clone().unwrap())
        .stderr(log)
        .spawn()
        .unwrap();
    std::thread::spawn(move || server.wait());
    super::wait_until("isolated direct core starts", || s.connect_ok());
}

pub fn workspace_create(s: &Session, checkout: &str, name: &str, branch: &str, base: &str) -> Value {
    workspace_create_with(
        s,
        json!({
            "checkout": checkout,
            "name": name,
            "branch": branch,
            "base": base,
        }),
    )
}

pub fn workspace_create_with(s: &Session, mut params: Value) -> Value {
    if let Some(map) = params.as_object_mut() {
        map.entry("coordinator_token").or_insert(json!(COORDINATOR));
    }
    let mut conn = s.connect();
    let reply = conn.call(1, "workspace.create", params);
    reply
        .get("result")
        .cloned()
        .unwrap_or_else(|| panic!("workspace.create failed: {reply}"))
}

pub fn seed(s: &Session, state: &str, acceptance: &[String]) -> Value {
    s.json(&["server", "stop"]);
    let repo = s.root.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    for args in [
        vec!["init", "-q", "-b", "main"],
        vec!["-c", "user.name=test", "-c", "user.email=test@test", "commit", "--allow-empty", "-qm", "initial"],
    ] {
        assert!(std::process::Command::new("git").args(args).current_dir(&repo).status().unwrap().success());
    }
    let state_dir = s.root.join("state/herdr-core/test");
    std::fs::create_dir_all(&state_dir).unwrap();
    let mut registry = herdr_core::terminals::Registry::default();
    for address in ["t1", "t2"] {
        let now = herdr_core::runtime::now_ms();
        let id = registry
            .create(
                herdr_core::terminals::NewTerminal {
                    argv: vec!["true".into()],
                    cwd: repo.display().to_string(),
                    ..Default::default()
                },
                now,
            )
            .unwrap();
        registry.terminals.get_mut(&id).unwrap().address = address.to_string();
        registry.finish(id, Some(0), None, "exited", now);
    }
    std::fs::write(state_dir.join("terminals.json"), serde_json::to_vec(&registry).unwrap()).unwrap();
    let dir = state_dir.join("orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    let run = json!({
        "run_id":"run1", "attempt":1, "state":state, "reclaim_policy":"when_done", "survival":"independent",
        "role":"coordinator", "work_role":"coordinator",
        "claim":{"scope":"unscoped", "files":[], "resources":[]},
        "task":{"change":"demo", "leaf":"leaf", "source":"openspec"},
        "terminal":"t1", "workspace_id":"ws1", "capability_digest":digest(TOKEN), "capability_generation":1,
        "evidence":{"recorded":false},
        "report":{"status":"preserved", "location":"reports/run1-1.txt", "attempt":1},
        "last_exit":{"code":0,"observed_ms":1}, "acceptance":acceptance, "created_ms":1, "updated_ms":1, "history":[],
    });
    let mut other = run.clone();
    other["run_id"] = json!("run2");
    other["terminal"] = json!("t2");
    other["capability_digest"] = json!(digest("bb".repeat(32).as_str()));
    other["state"] = json!("verified");
    write_runs(&dir.join("runs.json"), &[run.clone(), other]).unwrap();
    let core_path = dir.join("core-state.json");
    let mut core_doc: Value = serde_json::from_slice(&std::fs::read(&core_path).unwrap()).unwrap();
    core_doc["repos"] = json!({
        "repo1": {
            "repo_id": "repo1", "name": "repo", "common_dir": repo.join(".git").display().to_string(),
            "registered_ms": 1,
        }
    });
    core_doc["worktrees"] = json!({
        "ws1": {
            "worktree_uuid": "ws1", "generation": 1, "repo_id": "repo1", "path": repo.display().to_string(),
            "branch": "main", "created_ms": 1, "common_dir": repo.join(".git").display().to_string(), "name": "repo",
            "machine_id": "test", "protected": false,
        }
    });
    std::fs::write(&core_path, serde_json::to_vec_pretty(&core_doc).unwrap()).unwrap();
    start(s);
    run
}

pub fn stored(s: &Session) -> Value {
    let file = std::fs::read(s.root.join("state/herdr-core/test/orchestration/core-state.json")).unwrap();
    let parsed: Value = serde_json::from_slice(&file).unwrap();
    parsed["runs"].as_object().and_then(|m| m.values().next().cloned()).unwrap_or(Value::Null)
}

pub fn delegate_call(conn: &mut super::Conn, id: u64, params: Value) -> Value {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(45);
    let mut req_id = id;
    loop {
        let reply = conn.call(req_id, "run.delegate", params.clone());
        let resource_held = reply["error"]["data"]["kind"].as_str() == Some("leaf_held")
            && reply["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains("resource_pressure") || m.contains("window") || m.contains("floor"));
        if !resource_held || std::time::Instant::now() >= deadline {
            return reply;
        }
        req_id += 1;
        std::thread::sleep(std::time::Duration::from_secs(2));
    }
}
