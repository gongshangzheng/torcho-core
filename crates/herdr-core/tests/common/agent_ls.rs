use crate::common::Session;
use crate::common::orchestration::{digest, torcho_bin};
use serde_json::{Value, json};
use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

pub const P_UUID: &str = "11111111-aaaa-4aaa-8aaa-111111111111";
pub const R_UUID: &str = "44444444-dddd-4ddd-8ddd-444444444444";

pub fn torcho_raw(s: &Session, envs: &[(&str, &str)], args: &[&str]) -> Output {
    let mut cmd = s.program(torcho_bin());
    clear_identity_env(&mut cmd);
    cmd.envs(envs.iter().copied()).args(args).output().expect("torcho runs")
}

pub fn clear_identity_env(cmd: &mut Command) {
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

pub fn torcho_json_env(s: &Session, envs: &[(&str, &str)], args: &[&str]) -> Value {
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

pub fn rpc(s: &Session, method: &str, params: Value) -> Value {
    s.connect().call(1, method, params)
}

pub fn rpc_ok(s: &Session, method: &str, params: Value) -> Value {
    let response = rpc(s, method, params);
    assert!(response.get("error").is_none(), "rpc {method} failed: {response}");
    response["result"].clone()
}

pub fn agent_row(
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

pub fn node_row(uuid: &str, handle: &str, state: &str) -> Value {
    json!({
        "node_uuid": uuid,
        "handle": handle,
        "node_kind": "task",
        "title": handle,
        "summary": handle,
        "revision": 0,
        "state": state,
        "attempt": 1,
    })
}

#[allow(clippy::too_many_arguments)]
pub fn run_row(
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

pub fn state_file(s: &Session, relative: &str) -> PathBuf {
    s.root.join("state/herdr-core/test").join(relative)
}

pub fn seed_run(core_doc: &mut Value, mut run: Value, agent_uuid: &str, node_uuid: &str) {
    let run_id = run["run_id"].as_str().expect("run_id").to_string();
    let attempt = run["attempt"].as_u64().unwrap_or(1);
    let node_state = match run["state"].as_str().unwrap_or("active") {
        "completed" | "verified" => "completed",
        "failed" => "failed",
        "cancelled" => "cancelled",
        other => other,
    }
    .to_string();
    {
        let obj = run.as_object_mut().unwrap();
        obj.remove("run_id");
        obj.remove("state");
        obj.insert("run_uuid".into(), json!(run_id));
        obj.insert("node_uuid".into(), json!(node_uuid));
        obj.insert("agent_uuid".into(), json!(agent_uuid));
    }
    if core_doc.get("runs").is_none() {
        core_doc["runs"] = json!({});
    }
    core_doc["runs"][&run_id] = run;
    if core_doc["nodes"].get(node_uuid).is_none() {
        core_doc["nodes"][node_uuid] = node_row(node_uuid, &format!("n-{node_uuid}"), &node_state);
    } else {
        core_doc["nodes"][node_uuid]["state"] = json!(node_state);
    }
    core_doc["nodes"][node_uuid]["attempt"] = json!(attempt);
}

pub fn handles(rows: &[Value]) -> Vec<String> {
    let mut out: Vec<String> = rows.iter().map(|r| r["handle"].as_str().unwrap().to_string()).collect();
    out.sort();
    out
}

pub fn agent_handles(value: &Value) -> Vec<String> {
    handles(value["agents"].as_array().unwrap())
}

pub fn agent_list_children(s: &Session, envs: &[(&str, &str)], extra: &[&str]) -> Value {
    let mut args = vec!["agent", "ls", "--children"];
    args.extend_from_slice(extra);
    torcho_json_env(s, envs, &args)
}

pub fn python3() -> PathBuf {
    std::env::var_os("PATH")
        .into_iter()
        .flat_map(|paths| std::env::split_paths(&paths).collect::<Vec<_>>())
        .map(|dir| dir.join("python3"))
        .find(|p| p.is_file())
        .expect("python3 on PATH")
}

pub fn run_tty(s: &Session, envs: &[(&str, &str)], args: &[&str]) -> String {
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
