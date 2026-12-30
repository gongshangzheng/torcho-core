#![cfg(unix)]

mod common;

use common::Session;
use serde_json::{Value, json};

const COORDINATOR: &str = "112233445566778899aabbccddeeff00112233445566778899aabbccddeeff00";

fn session() -> Session {
    let s = common::orchestration::session();
    std::fs::write(s.root.join("state/herdr-core/test/orchestration/.recovery-barrier.json"), "{}").unwrap();
    s
}

#[test]
fn self_reported_identity_cannot_run_coordinator_operations() {
    let s = session();
    for credentials in [
        json!({"role": "coordinator"}),
        json!({"caller": "t1", "role": "coordinator"}),
        json!({"coordinator_token": "ff".repeat(32)}),
    ] {
        let mut p = credentials;
        p["apply"] = json!(false);
        let reply = s.connect().call(1, "run.recover", p);
        assert_eq!(reply["error"]["data"]["kind"], "role_denied", "{reply}");
    }
    let reply = s.connect().call(2, "run.recover", json!({"apply": false, "coordinator_token": COORDINATOR}));
    assert!(reply.get("result").is_some(), "{reply}");
}

#[test]
fn terminal_and_exec_filter_inherited_and_explicit_coordinator_credentials() {
    let s = session();
    for extra in [
        json!({}),
        json!({"TORCHO_COORDINATOR_TOKEN": "explicit-secret"}),
        json!({"HC_ORCH_COORDINATOR_TOKEN": "explicit-secret"}),
    ] {
        let reply = s.connect().call(
            1,
            "machine.exec",
            json!({
                "line": "printf '%s|%s' \"${TORCHO_COORDINATOR_TOKEN-unset}\" \"${HC_ORCH_COORDINATOR_TOKEN-unset}\"", "env": extra,
            }),
        );
        assert_eq!(reply["result"]["stdout"], "dW5zZXR8dW5zZXQ=", "{reply}");
        let file = s.root.join("terminal-environment");
        let reply = s.connect().call(2, "terminal.run", json!({
            "argv": ["sh", "-c", format!("printf '%s|%s' \"${{TORCHO_COORDINATOR_TOKEN-unset}}\" \"${{HC_ORCH_COORDINATOR_TOKEN-unset}}\" > '{}'", file.display())],
            "env": extra, "wait": true,
        }));
        assert!(reply.get("result").is_some(), "{reply}");
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "unset|unset");
    }
    let torcho = common::orchestration::torcho_bin();
    let legacy = s.program(torcho).args(["doctor", "--clear-barrier", "CLI credential regression"]).output().unwrap();
    assert!(!legacy.status.success(), "doctor --clear-barrier must be rejected");
    let out = s
        .program(torcho)
        .args(["recover", "barrier", "clear", "--reason", "CLI credential regression"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn barrier_cleared_audit_event_round_trips() {
    use herdr_core::orchestration::audit::AuditEvent;
    let line = json!({"event":"barrier_cleared", "operation_id":"op", "reason":"checked", "ms":1});
    let event: AuditEvent = serde_json::from_value(line).unwrap();
    let value: Value = serde_json::to_value(event).unwrap();
    assert_eq!(value["event"], "barrier_cleared");
    assert_eq!(value["reason"], "checked");
}

#[test]
fn wrong_coordinator_token_refuses_merge_and_remove_without_state_change() {
    let s = session();
    let repo = s.root.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let git = |dir: &std::path::Path, args: &[&str]| {
        let out = std::process::Command::new("git").args(args).current_dir(dir).output().unwrap();
        assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).trim().to_string()
    };
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["config", "user.email", "t@t.t"]);
    git(&repo, &["config", "user.name", "t"]);
    std::fs::write(repo.join("f.txt"), "hi\n").unwrap();
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "init"]);

    let ws = s.connect().call(
        1,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "ws-p3",
            "branch": "topic/p3",
            "base": "HEAD",
            "coordinator_token": COORDINATOR,
        }),
    );
    let workspace_id = ws["result"]["workspace_id"].as_str().unwrap_or_else(|| panic!("{ws}")).to_string();
    let worktree = std::path::PathBuf::from(ws["result"]["path"].as_str().unwrap());
    git(&worktree, &["config", "user.email", "t@t.t"]);
    git(&worktree, &["config", "user.name", "t"]);
    std::fs::write(worktree.join("change.txt"), "work\n").unwrap();
    git(&worktree, &["add", "change.txt"]);
    git(&worktree, &["commit", "-qm", "branch work"]);

    let head_before = git(&repo, &["rev-parse", "HEAD"]);
    let core_file = s.root.join("state/herdr-core/test/orchestration/core-state.json");
    let core_before = std::fs::read(&core_file).unwrap();
    let wrong = "ff".repeat(32);

    let merge_reply = s.connect().call(
        2,
        "workspace.merge",
        json!({
            "workspace_id": workspace_id,
            "main_checkout": repo.display().to_string(),
            "coordinator_token": wrong,
        }),
    );
    assert_eq!(merge_reply["error"]["data"]["kind"], "role_denied", "{merge_reply}");
    assert_eq!(git(&repo, &["rev-parse", "HEAD"]), head_before);
    assert_eq!(std::fs::read(&core_file).unwrap(), core_before);

    let remove_reply = s.connect().call(
        3,
        "workspace.remove",
        json!({
            "workspace_id": workspace_id,
            "target": "main",
            "coordinator_token": wrong,
        }),
    );
    assert_eq!(remove_reply["error"]["data"]["kind"], "role_denied", "{remove_reply}");
    assert!(worktree.exists(), "worktree remains intact");
    assert_eq!(std::fs::read(&core_file).unwrap(), core_before);
}

fn write_barrier(s: &Session) {
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(".recovery-barrier.json"), "{}").unwrap();
}

fn clear_barrier(s: &Session, token: &str) -> Value {
    s.connect().call(1, "run.recover", json!({"apply": false, "coordinator_token": token}))
}

fn panel_starts(s: &Session) {
    let reply = s.connect().call(1, "terminal.run", json!({"argv": ["true"], "wait": true}));
    assert!(reply.get("result").is_some(), "{reply}");
}

fn daemon_log(s: &Session) -> String {
    std::fs::read_to_string(s.root.join("direct-core.log")).unwrap_or_default()
}

#[test]
fn persistent_token_file_loads_at_startup() {
    let s = common::orchestration::session_with_token_file(format!("{COORDINATOR}\n").as_bytes(), 0o600);
    assert!(!daemon_log(&s).contains("coordinator_token_rejected"), "{}", daemon_log(&s));
    write_barrier(&s);
    let reply = clear_barrier(&s, COORDINATOR);
    assert!(reply.get("result").is_some(), "{reply}");
    assert_eq!(
        std::fs::read_to_string(s.root.join("config/torcho/coordinator.token")).unwrap(),
        format!("{COORDINATOR}\n")
    );
}

#[test]
fn environment_override_replaces_persistent_token_file() {
    let env_token = "ff".repeat(32);
    let mut s = common::orchestration::session_stopped_without_coordinator();
    s.env.push(("TORCHO_COORDINATOR_TOKEN".into(), env_token.clone()));
    common::orchestration::write_token_file(&s, format!("{COORDINATOR}\n").as_bytes(), 0o600);
    common::orchestration::start(&s);
    write_barrier(&s);
    let refused = clear_barrier(&s, COORDINATOR);
    assert_eq!(refused["error"]["data"]["kind"], "role_denied", "{refused}");
    let reply = clear_barrier(&s, &env_token);
    assert!(reply.get("result").is_some(), "{reply}");
}

#[test]
fn missing_token_file_starts_unauthenticated_without_rejection() {
    let s = common::orchestration::session_stopped_without_coordinator();
    common::orchestration::start(&s);
    assert!(!daemon_log(&s).contains("coordinator_token_rejected"), "{}", daemon_log(&s));
    assert!(!s.root.join("config/torcho/coordinator.token").exists());
    let refused = clear_barrier(&s, COORDINATOR);
    assert_eq!(refused["error"]["data"]["kind"], "role_denied", "{refused}");
    panel_starts(&s);
}

#[test]
fn loose_token_file_rejected_but_panels_start() {
    let s = common::orchestration::session_with_token_file(format!("{COORDINATOR}\n").as_bytes(), 0o644);
    assert!(daemon_log(&s).contains("coordinator_token_rejected source=file reason=permission"), "{}", daemon_log(&s));
    let refused = clear_barrier(&s, COORDINATOR);
    assert_eq!(refused["error"]["data"]["kind"], "role_denied", "{refused}");
    panel_starts(&s);
}

#[test]
fn invalid_token_file_rejected_but_panels_start() {
    for contents in [
        Vec::new(),
        format!("{}\n", "z".repeat(64)).into_bytes(),
        format!("{}abcd\n{}ef\n", "a".repeat(32), "b".repeat(32)).into_bytes(),
        format!("{COORDINATOR}\nextra\n").into_bytes(),
    ] {
        let s = common::orchestration::session_with_token_file(&contents, 0o600);
        assert!(
            daemon_log(&s).contains("coordinator_token_rejected source=file reason=format"),
            "contents {contents:?} log: {}",
            daemon_log(&s)
        );
        let refused = clear_barrier(&s, COORDINATOR);
        assert_eq!(refused["error"]["data"]["kind"], "role_denied", "{refused}");
        panel_starts(&s);
    }
}

#[test]
fn oversized_token_file_rejected_but_panels_start() {
    let contents = vec![b'a'; 200];
    let s = common::orchestration::session_with_token_file(&contents, 0o600);
    assert!(daemon_log(&s).contains("coordinator_token_rejected source=file reason=size"), "{}", daemon_log(&s));
    let refused = clear_barrier(&s, COORDINATOR);
    assert_eq!(refused["error"]["data"]["kind"], "role_denied", "{refused}");
    panel_starts(&s);
}

#[test]
fn symlinked_token_file_rejected_but_panels_start() {
    let s = common::orchestration::session_stopped_without_coordinator();
    let target = s.root.join("outside-token");
    std::fs::write(&target, format!("{COORDINATOR}\n")).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let link = s.root.join("config/torcho/coordinator.token");
    std::fs::create_dir_all(link.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(&target, &link).unwrap();
    common::orchestration::start(&s);
    assert!(daemon_log(&s).contains("coordinator_token_rejected source=file reason=permission"), "{}", daemon_log(&s));
    let refused = clear_barrier(&s, COORDINATOR);
    assert_eq!(refused["error"]["data"]["kind"], "role_denied", "{refused}");
    panel_starts(&s);
}

#[test]
fn crlf_terminated_token_file_loads_at_startup() {
    let s = common::orchestration::session_with_token_file(format!("{COORDINATOR}\r\n").as_bytes(), 0o600);
    assert!(!daemon_log(&s).contains("coordinator_token_rejected"), "{}", daemon_log(&s));
    write_barrier(&s);
    let reply = clear_barrier(&s, COORDINATOR);
    assert!(reply.get("result").is_some(), "{reply}");
}

#[test]
fn token_file_size_boundary_separates_format_from_size() {
    let at_limit = vec![b'a'; 128];
    let s = common::orchestration::session_with_token_file(&at_limit, 0o600);
    assert!(daemon_log(&s).contains("coordinator_token_rejected source=file reason=format"), "{}", daemon_log(&s));
    panel_starts(&s);
    let over_limit = vec![b'a'; 129];
    let s = common::orchestration::session_with_token_file(&over_limit, 0o600);
    assert!(daemon_log(&s).contains("coordinator_token_rejected source=file reason=size"), "{}", daemon_log(&s));
    panel_starts(&s);
}

#[test]
fn empty_or_whitespace_override_never_falls_back_to_file() {
    for value in ["", "   "] {
        let s = common::orchestration::session_stopped_without_coordinator();
        common::orchestration::write_token_file(&s, format!("{COORDINATOR}\n").as_bytes(), 0o600);
        let out = s.cmd().arg("serve").env("TORCHO_COORDINATOR_TOKEN", value).output().unwrap();
        assert!(!out.status.success(), "empty override must refuse daemon startup");
        let shown = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(shown.contains("64 hexadecimal"), "{shown}");
    }
    let s = common::orchestration::session_with_token_file(format!("{COORDINATOR}\n").as_bytes(), 0o600);
    write_barrier(&s);
    for value in ["", "   "] {
        let out = s
            .program(common::orchestration::torcho_bin())
            .env("TORCHO_COORDINATOR_TOKEN", value)
            .args(["--json", "recover", "barrier", "clear", "--reason", "empty override regression"])
            .output()
            .unwrap();
        assert!(!out.status.success(), "empty override must not clear the barrier");
        let shown = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(shown.contains("role_denied"), "{shown}");
        assert!(s.root.join("state/herdr-core/test/orchestration/.recovery-barrier.json").exists());
    }
    let out = s
        .program(common::orchestration::torcho_bin())
        .args(["recover", "barrier", "clear", "--reason", "file fallback regression"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn torcho_cli_reads_persistent_token_file_without_environment() {
    let torcho = |s: &Session| {
        s.program(common::orchestration::torcho_bin())
            .args(["recover", "barrier", "clear", "--reason", "cli token file regression"])
            .output()
            .unwrap()
    };
    let s = common::orchestration::session_with_token_file(format!("{COORDINATOR}\n").as_bytes(), 0o600);
    write_barrier(&s);
    let out = torcho(&s);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));

    let loose = common::orchestration::session_with_token_file(format!("{COORDINATOR}\n").as_bytes(), 0o644);
    write_barrier(&loose);
    let out = torcho(&loose);
    assert!(!out.status.success(), "{}", String::from_utf8_lossy(&out.stdout));
    let shown = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    assert!(shown.contains("reason=permission"), "{shown}");

    let env_token = "ff".repeat(32);
    let mut env_session = common::orchestration::session_stopped_without_coordinator();
    env_session.env.push(("TORCHO_COORDINATOR_TOKEN".into(), env_token));
    common::orchestration::write_token_file(&env_session, format!("{COORDINATOR}\n").as_bytes(), 0o600);
    common::orchestration::start(&env_session);
    write_barrier(&env_session);
    let out = torcho(&env_session);
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn doctor_is_read_only_and_barrier_clear_enforces_all_rpc_guards() {
    let s = session();
    let torcho = common::orchestration::torcho_bin();
    let orch_dir = s.root.join("state/herdr-core/test/orchestration");
    let barrier_path = orch_dir.join(".recovery-barrier.json");
    let audit_path = orch_dir.join("recovery-audit.jsonl");

    // Present barrier degrades doctor without writing anything, preserves all legacy keys,
    // and legacy --clear-barrier fails.
    let before_bytes = std::fs::read(&barrier_path).unwrap();
    let degraded_out = s.program(torcho).args(["--json", "doctor", "--full"]).output().unwrap();
    assert!(degraded_out.status.success(), "{}", String::from_utf8_lossy(&degraded_out.stderr));
    let degraded: Value = serde_json::from_slice(&degraded_out.stdout).expect("degraded doctor json");
    for key in [
        "host",
        "session",
        "socket",
        "core_id",
        "version",
        "holder",
        "barrier",
        "startup_reconciled",
        "startup_error",
        "unreadable_tables",
        "git_locks",
    ] {
        assert!(degraded.get(key).is_some(), "missing legacy doctor key {key}: {degraded}");
    }
    assert_eq!(degraded["health"], "degraded", "{degraded}");
    assert_eq!(degraded["barrier"]["present"], true, "{degraded}");
    let barrier_check = degraded["checks"].as_array().unwrap().iter().find(|c| c["name"] == "barrier").unwrap();
    assert_eq!(barrier_check["status"], "fail", "{barrier_check}");
    assert!(
        barrier_check["recommendation"]
            .as_str()
            .is_some_and(|r| r.contains("torcho recover barrier clear --reason")),
        "{barrier_check}"
    );
    assert_eq!(std::fs::read(&barrier_path).unwrap(), before_bytes, "doctor must be read-only");

    let legacy = s.program(torcho).args(["doctor", "--clear-barrier", "legacy"]).output().unwrap();
    assert!(!legacy.status.success(), "doctor --clear-barrier must be rejected");
    assert!(barrier_path.exists());

    // barrier.clear RPC rejects wrong machine, run context, missing/wrong token, and blank reason.
    let mut conn = s.connect();
    let status = conn.call(1, "server.status", json!({}));
    let core_name = status["result"]["core"]["name"].as_str().unwrap().to_string();

    let bad_machine = conn.call(
        2,
        "barrier.clear",
        json!({ "reason": "checked", "machine": "wrong-machine", "coordinator_token": COORDINATOR }),
    );
    assert_eq!(bad_machine["error"]["data"]["kind"], "machine_unknown", "{bad_machine}");

    let in_run_caller = conn.call(
        3,
        "barrier.clear",
        json!({ "reason": "checked", "caller": "t1", "coordinator_token": COORDINATOR }),
    );
    assert_eq!(in_run_caller["error"]["data"]["kind"], "role_denied", "{in_run_caller}");

    let in_run_cap = conn.call(
        4,
        "barrier.clear",
        json!({ "reason": "checked", "run_capability": "aa".repeat(32), "coordinator_token": COORDINATOR }),
    );
    assert_eq!(in_run_cap["error"]["data"]["kind"], "role_denied", "{in_run_cap}");

    let missing_tok = conn.call(5, "barrier.clear", json!({ "reason": "checked" }));
    assert_eq!(missing_tok["error"]["data"]["kind"], "role_denied", "{missing_tok}");

    let wrong_tok = conn.call(
        6,
        "barrier.clear",
        json!({ "reason": "checked", "coordinator_token": "bb".repeat(32) }),
    );
    assert_eq!(wrong_tok["error"]["data"]["kind"], "role_denied", "{wrong_tok}");

    let blank_reason = conn.call(
        7,
        "barrier.clear",
        json!({ "reason": "   ", "coordinator_token": COORDINATOR }),
    );
    assert_eq!(blank_reason["error"]["data"]["kind"], "invalid_params", "{blank_reason}");

    assert!(barrier_path.exists(), "all rejected barrier.clear calls leave barrier intact");
    assert!(!audit_path.exists(), "rejected barrier.clear calls append no audit event");

    // Authorized coordinator outside any run clears the targeted barrier and writes the audit event.
    let cleared = conn.call(
        8,
        "barrier.clear",
        json!({ "reason": "inspected recovery log", "machine": core_name, "coordinator_token": COORDINATOR }),
    );
    assert_eq!(cleared["result"]["cleared"], true, "{cleared}");
    assert_eq!(cleared["result"]["reason"], "inspected recovery log", "{cleared}");
    let op_id = cleared["result"]["operation_id"].as_str().expect("operation_id");
    assert!(!barrier_path.exists(), "barrier cleared");
    let audit_text = std::fs::read_to_string(&audit_path).expect("recovery-audit.jsonl");
    assert!(audit_text.contains(op_id) && audit_text.contains("inspected recovery log"), "{audit_text}");

    // Now that the barrier is cleared, doctor --full reports healthy with all checks passing.
    let healthy_out = s.program(torcho).args(["--json", "doctor", "--full"]).output().unwrap();
    assert!(healthy_out.status.success(), "{}", String::from_utf8_lossy(&healthy_out.stderr));
    let healthy: Value = serde_json::from_slice(&healthy_out.stdout).expect("healthy doctor json");
    assert_eq!(healthy["health"], "healthy", "{healthy}");
    assert!(healthy["checks"].as_array().unwrap().iter().all(|c| c["status"] == "pass"), "{healthy}");

    // Restart with unreadable workspaces.json: doctor reports unknown workspace/lock checks
    // plus failed startup reconciliation and unreadable tables without modifying the file.
    assert!(s.hc(&["server", "stop"]).status.success());
    let ws_path = orch_dir.join("workspaces.json");
    std::fs::create_dir_all(&orch_dir).unwrap();
    let corrupt = b"{not valid json\n";
    std::fs::write(&ws_path, corrupt).unwrap();
    common::orchestration::start(&s);
    let unknown_out = s.program(torcho).args(["--json", "doctor", "--full"]).output().unwrap();
    assert!(unknown_out.status.success(), "{}", String::from_utf8_lossy(&unknown_out.stderr));
    let unknown: Value = serde_json::from_slice(&unknown_out.stdout).expect("unknown doctor json");
    assert_eq!(unknown["health"], "degraded", "{unknown}");
    assert_eq!(unknown["startup_reconciled"], false, "{unknown}");
    assert!(unknown["startup_error"].as_str().is_some_and(|e| !e.is_empty()), "{unknown}");
    let checks = unknown["checks"].as_array().unwrap();
    assert_eq!(checks.iter().find(|c| c["name"] == "startup_reconciled").unwrap()["status"], "fail", "{unknown}");
    assert_eq!(checks.iter().find(|c| c["name"] == "unreadable_tables").unwrap()["status"], "fail", "{unknown}");
    assert_eq!(checks.iter().find(|c| c["name"] == "workspaces").unwrap()["status"], "unknown", "{unknown}");
    assert_eq!(checks.iter().find(|c| c["name"] == "git_locks").unwrap()["status"], "unknown", "{unknown}");
    assert_eq!(std::fs::read(&ws_path).unwrap(), corrupt, "doctor must not repair or rewrite corrupt state");
}
