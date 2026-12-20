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
fn self_reported_identity_cannot_clear_the_barrier() {
    let s = session();
    for credentials in [
        json!({"role": "coordinator"}),
        json!({"caller": "t1", "role": "coordinator"}),
        json!({"coordinator_token": "ff".repeat(32)}),
    ] {
        let mut p = credentials;
        p["reason"] = json!("authorization regression");
        let reply = s.connect().call(1, "lease.clear_barrier", p);
        assert_eq!(reply["error"]["data"]["kind"], "role_denied", "{reply}");
    }
    let reply = s.connect().call(
        2,
        "lease.clear_barrier",
        json!({
            "reason": "authorized regression", "coordinator_token": COORDINATOR,
        }),
    );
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
    let out = s.program(torcho).args(["doctor", "--clear-barrier", "CLI credential regression"]).output().unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn report_capabilities_are_target_bound_and_survive_exit_and_verification() {
    use common::orchestration::{TOKEN, seed, stored};
    for (state, acceptance, settled_state) in [
        ("settled", &[][..], Some("needs_authority")),
        ("settled", &["true"][..], Some("verified")),
        ("reaped", &[][..], None),
        ("terminated", &[][..], None),
    ] {
        let s = common::orchestration::session();
        seed(&s, state, &acceptance.iter().copied().map(str::to_string).collect::<Vec<_>>());
        if let Some(target) = settled_state {
            common::wait_until(&format!("run reaches {target}"), || stored(&s)["state"] == target);
        }
        let before = stored(&s);
        let foreign = s.connect().call(10, "run.report", json!({"run_id":"other", "status":"preserved", "location":"foreign", "capability_token":TOKEN, "generation":1}));
        assert!(foreign.get("error").is_some(), "{foreign}");
        assert_eq!(stored(&s), before);
        for credentials in [
            json!({"caller":"t1", "role":"coordinator"}),
            json!({"capability_token":"ff".repeat(32), "generation":1, "caller":"t1"}),
            json!({"capability_token":TOKEN, "generation":2}),
        ] {
            let mut p = credentials;
            p["run_id"] = json!("run1");
            p["status"] = json!("preserved");
            p["location"] = json!("unauthorized");
            let reply = s.connect().call(1, "run.report", p);
            assert!(reply.get("error").is_some(), "{reply}");
            assert_eq!(stored(&s), before);
        }
        let report = json!({"run_id":"run1", "status":"preserved", "location":"captured",
            "capability_token":TOKEN, "generation":1});
        let reply = s.connect().call(2, "run.report", report.clone());
        if state == "reaped" || state == "terminated" {
            assert_eq!(reply["error"]["data"]["kind"], "report_not_disposed", "{reply}");
            assert_eq!(stored(&s), before);
            continue;
        }
        assert_eq!(reply["result"]["report_location"], "captured", "{reply}");
        let refused = s.connect().call(
            3,
            "lease.clear_barrier",
            json!({
                "reason":"run token cannot coordinate", "capability_token":TOKEN, "generation":1, "caller":"t1",
            }),
        );
        assert_eq!(refused["error"]["data"]["kind"], "role_denied", "{refused}");
        let released = s.connect().call(
            4,
            "lease.release",
            json!({"lease_id":"lease1", "capability_token":TOKEN, "generation":1}),
        );
        assert!(released.get("result").is_some(), "{released}");
        let before = stored(&s);
        let refused = s.connect().call(5, "run.report", report);
        assert_eq!(refused["error"]["data"]["kind"], "role_denied", "{refused}");
        assert_eq!(stored(&s), before);
        let coordinator = s.connect().call(
            6,
            "run.report",
            json!({"run_id":"run1", "status":"preserved",
            "location":"coordinator capture", "coordinator_token":COORDINATOR}),
        );
        assert_eq!(coordinator["result"]["report_location"], "coordinator capture", "{coordinator}");
    }
}

#[test]
fn old_audit_lines_remain_readable() {
    use herdr_core::orchestration::audit::AuditEvent;
    for line in [
        json!({"event":"attempt", "operation_id":"op", "lease_id":"l", "workspace_id":"w", "action":"release", "ms":1}),
        json!({"event":"result", "operation_id":"op", "lease_id":"l", "ms":2, "ok":true}),
    ] {
        let event: AuditEvent = serde_json::from_value(line).unwrap();
        let value: Value = serde_json::to_value(event).unwrap();
        assert_eq!(value["discretionary"], false);
        assert!(value["reason"].is_null());
    }
}

#[test]
fn wrong_coordinator_token_refuses_merge_remove_and_decide_without_state_change() {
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
    let ws_file = s.root.join("state/herdr-core/test/orchestration/workspaces.json");
    let ws_before = std::fs::read(&ws_file).unwrap();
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
    assert_eq!(std::fs::read(&ws_file).unwrap(), ws_before);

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
    assert_eq!(std::fs::read(&ws_file).unwrap(), ws_before);

    let s2 = common::orchestration::session();
    common::orchestration::seed(&s2, "settled", &[]);
    common::wait_until("run reaches needs_authority", || common::orchestration::stored(&s2)["state"] == "needs_authority");
    let before = common::orchestration::stored(&s2);
    for decision in ["accept", "retry", "abort"] {
        let reply = s2.connect().call(
            4,
            "run.decide",
            json!({
                "run_id": "run1",
                "decision": decision,
                "reason": "unauthorized",
                "basis": "forged",
                "coordinator_token": wrong,
            }),
        );
        assert_eq!(reply["error"]["data"]["kind"], "role_denied", "{decision}: {reply}");
        assert_eq!(common::orchestration::stored(&s2), before, "{decision} must not mutate state");
    }
}

fn write_barrier(s: &Session) {
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(".recovery-barrier.json"), "{}").unwrap();
}

fn clear_barrier(s: &Session, token: &str) -> Value {
    s.connect().call(1, "lease.clear_barrier", json!({"reason": "token file regression", "coordinator_token": token}))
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
            .args(["doctor", "--clear-barrier", "empty override regression"])
            .output()
            .unwrap();
        assert!(!out.status.success(), "empty override must not clear the barrier");
        let shown = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
        assert!(shown.contains("role_denied"), "{shown}");
        assert!(s.root.join("state/herdr-core/test/orchestration/.recovery-barrier.json").exists());
    }
    let out = s
        .program(common::orchestration::torcho_bin())
        .args(["doctor", "--clear-barrier", "file fallback regression"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
}

#[test]
fn torcho_cli_reads_persistent_token_file_without_environment() {
    let torcho = |s: &Session| {
        s.program(common::orchestration::torcho_bin())
            .args(["doctor", "--clear-barrier", "cli token file regression"])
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
