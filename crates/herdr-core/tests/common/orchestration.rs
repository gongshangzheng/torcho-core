use super::Session;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub const COORDINATOR: &str = "112233445566778899aabbccddeeff00112233445566778899aabbccddeeff00";
pub const TOKEN: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";

pub fn digest(token: &str) -> String {
    let bytes: Vec<u8> =
        (0..token.len()).step_by(2).map(|i| u8::from_str_radix(&token[i..i + 2], 16).unwrap()).collect();
    Sha256::digest(bytes).iter().map(|b| format!("{b:02x}")).collect()
}

pub fn session() -> Session {
    let mut s = Session::new();
    s.env.push(("SSH_CONNECTION".into(), "test-direct".into()));
    s.env.push(("HC_ORCH_COORDINATOR_TOKEN".into(), COORDINATOR.into()));
    start(&s);
    s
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
        "panel":"none", "role":"coordinator", "task":{"change":"demo", "leaf":"leaf"},
        "terminal":"t1", "workspace_id":"ws1", "lease_id":"lease1", "evidence":{"recorded":false},
        "report":{"status":"preserved", "location":"reports/run1-1.txt", "attempt":1},
        "last_exit":{"code":0,"observed_ms":1}, "acceptance":acceptance, "created_ms":1, "updated_ms":1, "history":[],
    });
    let mut other = run.clone();
    other["run_id"] = json!("run2");
    other["terminal"] = json!("t2");
    other["lease_id"] = json!("lease2");
    other["state"] = json!("verified");
    std::fs::write(dir.join("runs.json"), json!({"runs":[run, other]}).to_string()).unwrap();
    std::fs::write(
        dir.join("workspaces.json"),
        json!({"workspaces":{"ws1":{
            "workspace_id":"ws1", "generation":1, "repo_id":"repo1", "path":repo.display().to_string(),
            "branch":"main", "created_ms":1, "common_dir":repo.join(".git").display().to_string(), "name":"repo",
        }}})
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        dir.join("leases.json"),
        json!({"leases":{"lease1":{
            "lease_id":"lease1", "generation":1, "capability_digest":digest(TOKEN), "workspace_id":"ws1",
            "path":repo.display().to_string(), "terminal":"t1", "pid":1, "started_ms":1,
            "mode":"write", "created_ms":1, "expires_ms":9999999999999_u64, "verification":"stale",
        }}})
        .to_string(),
    )
    .unwrap();
    start(s);
    run
}

pub fn stored(s: &Session) -> Value {
    let file = std::fs::read(s.root.join("state/herdr-core/test/orchestration/runs.json")).unwrap();
    serde_json::from_slice::<Value>(&file).unwrap()["runs"][0].clone()
}
