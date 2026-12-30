#![cfg(unix)]

mod common;

use common::Session;
use common::orchestration::{COORDINATOR, session_stopped, start, torcho_bin};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const NODE_ID: &str = "node-1";

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

fn rpc(s: &Session, method: &str, params: Value) -> Value {
    s.connect().call(1, method, params)
}

fn isolated_session() -> Session {
    let mut s = session_stopped();
    let bin = s.root.join("bin");
    std::fs::create_dir_all(&bin).expect("handoff bin dir");
    s.env.push(("PATH".into(), format!("{}:/usr/bin:/bin:/usr/sbin:/sbin", bin.display())));
    s
}

fn git(dir: &Path, args: &[&str]) {
    let status = Command::new("git").args(args).current_dir(dir).status().expect("git runs");
    assert!(status.success(), "git {args:?}");
}

fn init_repo(root: &Path) -> PathBuf {
    let repo = root.join("repo");
    std::fs::create_dir_all(repo.join("src")).expect("repo dirs");
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["config", "user.email", "t@t.t"]);
    git(&repo, &["config", "user.name", "t"]);
    std::fs::write(repo.join("src/main.txt"), "base\n").expect("source file");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "init"]);
    repo
}

fn core_state(s: &Session) -> Value {
    let bytes =
        std::fs::read(s.root.join("state/herdr-core/test/orchestration/core-state.json")).expect("core-state.json");
    serde_json::from_slice(&bytes).expect("core-state json")
}

fn handoff_record(s: &Session, id: &str) -> Value {
    rpc(s, "handoff.get", json!({"handoff_id": id}))["result"].clone()
}

fn wait_phase(s: &Session, id: &str, phase: &str) {
    common::wait_until_for(&format!("handoff {id} reaches {phase}"), Duration::from_secs(20), || {
        handoff_record(s, id)["record"]["phase"] == phase
    });
}

struct Source {
    run_id: String,
    workspace_id: String,
    workspace_path: PathBuf,
    node_revision: u64,
    node_attempt: u64,
}

fn write_core_state_fixture(s: &Session, workspace_id: &str) {
    use herdr_core::orchestration::core_sm::{
        AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState, QueueEntry, QueueReservation,
    };
    use herdr_core::orchestration::core_store::CoreStore;
    use herdr_core::orchestration::sandbox::EnforcementState;
    let mut store = CoreStore::empty();
    store
        .insert_node(NodeRow {
            node_uuid: NODE_ID.into(),
            handle: "node-1".into(),
            node_kind: herdr_core::orchestration::core_sm::NodeKind::Task,
            title: "test node".into(),
            summary: "test node summary".into(),
            revision: 0,
            state: NodeState::Active,
            attempt: 3,
            queue_reservation: Some(QueueReservation {
                agent_uuid: "source-agent".into(),
                admission_id: "adm-source".into(),
            }),
            wait: None,
            park_cause: None,
            code_writers: ["source-agent".to_string()].into_iter().collect(),
            deterministic_receipt: None,
            decision_cursor: None,
        })
        .unwrap();
    store
        .insert_agent(AgentRow {
            agent_uuid: "source-agent".into(),
            handle: "source-1".into(),
            display_name: "source".into(),
            revision: 0,
            state: AgentState::Active,
            parent_agent_uuid: None,
            worktree_uuid: Some(workspace_id.to_string()),
            node_queue: vec![QueueEntry {
                node_uuid: NODE_ID.into(),
                admission_id: "adm-source".into(),
                expected_attempt: 3,
            }],
            inbox: vec![],
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: Some("t1".into()),
            session: None,
        })
        .unwrap();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    let mut value: Value = serde_json::from_slice(&std::fs::read(dir.join("core-state.json")).unwrap()).unwrap();
    let store_value = serde_json::to_value(store.state()).unwrap();
    value["nodes"] = store_value["nodes"].clone();
    value["agents"] = store_value["agents"].clone();
    value["worktree_bindings"] = json!({workspace_id: "source-agent"});
    std::fs::write(dir.join("core-state.json"), serde_json::to_vec_pretty(&value).unwrap()).unwrap();
}

fn prepare_source(s: &Session) -> Source {
    start(s);
    let repo = init_repo(&s.root);
    let created = rpc(
        s,
        "workspace.create",
        json!({
            "checkout": repo.display().to_string(),
            "name": "handoff",
            "branch": "torcho/handoff",
            "base": "HEAD",
            "coordinator_token": COORDINATOR,
        }),
    );
    let created = created.get("result").cloned().unwrap_or_else(|| panic!("workspace.create failed: {created}"));
    let workspace_id = created["workspace_id"].as_str().unwrap().to_string();
    let workspace_path = PathBuf::from(created["path"].as_str().unwrap());
    s.json(&["server", "stop"]);
    write_core_state_fixture(s, &workspace_id);
    start(s);
    let marker = s.root.join("source-ready");
    let script = format!(
        "echo source-uncommitted > preserved.txt; echo ready > '{}'; trap 'exit 0' TERM INT; sleep 120",
        marker.display()
    );
    let started = s.json(&["run", "--bg", "--cwd", workspace_path.to_str().unwrap(), "sh", "-c", &script]);
    assert_eq!(started["address"], "t1", "first source terminal: {started}");
    common::wait_until("source writes its ready marker", || marker.exists());
    common::wait_until("source writes uncommitted workspace content", || {
        workspace_path.join("preserved.txt").is_file()
    });
    Source { run_id: "source-agent".into(), workspace_id, workspace_path, node_revision: 0, node_attempt: 3 }
}

fn grant(
    id: &str,
    parent: Option<&str>,
    issuer_kind: &str,
    issuer_id: &str,
    grantee_id: &str,
    scope: &str,
    expires_at_ms: u64,
) -> Value {
    json!({
        "grant_id": id,
        "parent_grant_id": parent,
        "issuer": {"kind": issuer_kind, "id": issuer_id},
        "grantee": {"kind": "agent", "id": grantee_id},
        "domain": "scoped_grant",
        "rules": [{"action": "code:write", "scope": scope, "tier": "allow"}],
        "expires_at_ms": expires_at_ms,
        "budget_limit": null,
        "revocation_epoch": 0,
        "one_time": false,
        "consumed": false,
        "status": "active",
        "bound_params_digest": null,
        "preset": null,
        "source": null,
        "content_digest": null,
    })
}

fn issue_grants(s: &Session, source: &str, target: &str, scope: &str) {
    let now = now_ms();
    let source_reply = rpc(
        s,
        "authority.issue",
        json!({
            "child": grant("source-grant", None, "human", "owner", source, scope, now + 3_600_000),
            "now_ms": now,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(source_reply.get("result").is_some(), "source grant: {source_reply}");
    let target_reply = rpc(
        s,
        "authority.issue",
        json!({
            "child": grant("target-grant", Some("source-grant"), "agent", source, target, scope, now + 1_800_000),
            "now_ms": now,
            "coordinator_token": COORDINATOR,
        }),
    );
    assert!(target_reply.get("result").is_some(), "target grant: {target_reply}");
}

fn request_params(source: &Source, id: &str, target: &str, reason: &str, target_spec: Value) -> Value {
    let model = target_spec.get("model").and_then(Value::as_str).unwrap_or("gpt-5");
    let session = json!({
        "agent": "claude",
        "native_session_id": "sess-1",
        "provider": "anthropic",
        "model": model,
        "account_home": "/home/pi",
    });
    json!({
        "handoff_id": id,
        "source_agent_uuid": source.run_id,
        "target_agent_uuid": target,
        "node_uuid": NODE_ID,
        "worktree_uuid": source.workspace_id,
        "expected_revision": source.node_revision,
        "summary": format!("handoff summary for {reason}"),
        "next_steps": "continue in the same workspace",
        "reason": reason,
        "source_grant_id": "source-grant",
        "target_grant_id": "target-grant",
        "target_spec": target_spec,
        "target_init": {"role_token": "worker", "state": "ready", "window_mode": "visible"},
        "mode": "full_session",
        "source_session": session,
        "coordinator_token": COORDINATOR,
    })
}

fn launch_handoff(s: &Session, id: &str, target_spec: Option<Value>) -> Value {
    let mut params = json!({"handoff_id": id, "coordinator_token": COORDINATOR});
    if let Some(spec) = target_spec {
        params["target_spec"] = spec;
    }
    rpc(s, "handoff.launch", params)
}

fn target_script(s: &Session, marker: &Path) -> String {
    let bin = s.root.join("bin");
    std::fs::create_dir_all(&bin).expect("handoff bin dir");
    let body = format!(
        "#!/bin/sh\nprintf '%s|%s|%s|%s|%s|%s|%s' \"$PWD\" \"$TORCHO_HANDOFF_MODEL\" \"$TORCHO_HANDOFF_ID\" \"$(cat preserved.txt)\" \"$TORCHO_HANDOFF_MODE\" \"${{TORCHO_HANDOFF_SESSION-unset}}\" \"$*\" > '{}'\nsleep 120",
        marker.display()
    );
    let path = bin.join("claude");
    std::fs::write(&path, body).expect("handoff claude script");
    std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o755))
        .expect("handoff claude script permissions");
    "claude".into()
}

fn assert_completed_success(s: &Session, source: &Source, handoff_id: &str, target: &str, marker: &Path, model: &str) {
    common::wait_until_for("successor writes its marker", Duration::from_secs(20), || marker.exists());
    let fields: Vec<String> =
        std::fs::read_to_string(marker).expect("successor marker").split('|').map(str::to_string).collect();
    assert_eq!(fields.len(), 7, "successor marker fields: {fields:?}");
    assert_eq!(Path::new(&fields[0]), source.workspace_path.as_path(), "successor cwd preserved");
    assert_eq!(fields[1], model, "successor model choice carried");
    assert_eq!(fields[2], handoff_id, "successor handoff identity carried");
    assert_eq!(fields[3], "source-uncommitted", "uncommitted worktree content preserved");
    assert_eq!(fields[4], "full_session", "successor carries the handoff mode");
    assert_eq!(fields[5], "sess-1", "successor carries the native source session");
    assert!(
        fields[6].contains("--resume sess-1 --fork-session"),
        "successor receives the native fork arguments: {}",
        fields[6]
    );
    let state = core_state(s);
    assert_eq!(state["handoffs"][handoff_id]["record"]["phase"], "completed");
    assert_eq!(state["worktree_bindings"][source.workspace_id.as_str()], target);
    assert_eq!(state["nodes"][NODE_ID]["attempt"].as_u64(), Some(source.node_attempt));
    assert_eq!(state["nodes"][NODE_ID]["state"], "active");
    assert_eq!(state["agents"][source.run_id.as_str()]["state"], "retired");
    assert_eq!(state["agents"][target]["state"], "active");
    assert!(state["agents"][target]["terminal_address"].is_string(), "successor terminal bound: {state}");
    assert!(source.workspace_path.join("preserved.txt").is_file(), "workspace remains on disk");
}

fn run_success_case(reason: &str, model: &str, use_cli: bool) {
    let s = isolated_session();
    let source = prepare_source(&s);
    let target = format!("target-{reason}");
    issue_grants(&s, &source.run_id, &target, &source.workspace_id);
    let marker = s.root.join(format!("successor-{reason}"));
    let script = target_script(&s, &marker);
    let handoff_id = format!("handoff-{reason}");
    let spec =
        json!({"agent": script, "model": model, "provider": "anthropic", "account_home": "/home/pi", "args": []});
    let requested = if use_cli {
        let revision = source.node_revision.to_string();
        let session = json!({
            "agent": "claude",
            "native_session_id": "sess-1",
            "provider": "anthropic",
            "model": model,
            "account_home": "/home/pi",
        })
        .to_string();
        let out = s
            .program(torcho_bin())
            .args([
                "--json",
                "handoff",
                "request",
                &handoff_id,
                &source.run_id,
                &target,
                NODE_ID,
                &source.workspace_id,
                "--expected-revision",
                &revision,
                "--summary",
                "rate limited source",
                "--next-steps",
                "continue after limit",
                "--reason",
                reason,
                "--mode",
                "full_session",
                "--source-session",
                &session,
                "--source-grant",
                "source-grant",
                "--target-grant",
                "target-grant",
                "--target-agent",
                &script,
                "--target-model",
                model,
                "--target-provider",
                "anthropic",
                "--target-account-home",
                "/home/pi",
                "--target-role",
                "worker",
            ])
            .output()
            .expect("torcho handoff request runs");
        assert!(out.status.success(), "torcho handoff request failed: {}", String::from_utf8_lossy(&out.stderr));
        serde_json::from_slice(&out.stdout).expect("torcho handoff request json")
    } else {
        request_handoff(&s, request_params(&source, &handoff_id, &target, reason, spec))
    };
    assert_eq!(requested["record"]["phase"], "released", "source exit observed and released: {requested}");
    assert!(!marker.exists(), "successor must not start before launch");
    let state = core_state(&s);
    assert!(state["worktree_bindings"].get(source.workspace_id.as_str()).is_none());
    assert_eq!(state["agents"][source.run_id.as_str()]["state"], "retired");
    assert_eq!(state["agents"][target.as_str()]["state"], "ready");
    assert!(state["agents"][target.as_str()]["terminal_address"].is_null());
    assert_eq!(state["nodes"][NODE_ID]["attempt"].as_u64(), Some(source.node_attempt));
    if use_cli {
        let out = s
            .program(torcho_bin())
            .args(["--json", "handoff", "launch", &handoff_id])
            .output()
            .expect("torcho handoff launch runs");
        assert!(out.status.success(), "torcho handoff launch failed: {}", String::from_utf8_lossy(&out.stderr));
        let launched: Value = serde_json::from_slice(&out.stdout).expect("torcho launch json");
        assert_eq!(launched["record"]["phase"], "completed", "{launched}");
    } else {
        let launched = launch_handoff(&s, &handoff_id, None);
        assert_eq!(launched["result"]["record"]["phase"], "completed", "{launched}");
    }
    assert_completed_success(&s, &source, &handoff_id, &target, &marker, model);
}

fn request_handoff(s: &Session, params: Value) -> Value {
    let reply = rpc(s, "handoff.request", params);
    let result = reply.get("result").cloned().unwrap_or_else(|| panic!("handoff.request failed: {reply}"));
    result
}

#[test]
fn rate_limited_source_exits_before_successor_starts_on_the_preserved_workspace() {
    run_success_case("rate_limit_429", "claude-sonnet-next", true);
}

#[test]
fn model_switch_handoff_launches_successor_with_the_caller_model_choice() {
    run_success_case("model_switch", "gpt-5-next", false);
}

#[test]
fn concurrent_targets_conflict_and_only_one_successor_can_hold_the_worktree() {
    let s = isolated_session();
    let source = prepare_source(&s);
    let first = "target-first";
    let second = "target-conflict";
    issue_grants(&s, &source.run_id, first, &source.workspace_id);
    let marker = s.root.join("successor-conflict");
    let script = target_script(&s, &marker);
    let spec =
        json!({"agent": script, "model": "model-a", "provider": "anthropic", "account_home": "/home/pi", "args": []});
    let accepted =
        rpc(&s, "handoff.request", request_params(&source, "handoff-first", first, "rate_limit_429", spec.clone()));
    assert!(accepted.get("result").is_some(), "first request: {accepted}");
    wait_phase(&s, "handoff-first", "released");
    let rejected = rpc(&s, "handoff.request", request_params(&source, "handoff-second", second, "model_switch", spec));
    assert_eq!(rejected["error"]["data"]["kind"], "reservation_conflict", "second request must conflict: {rejected}");
    let state = core_state(&s);
    assert!(state["handoffs"].get("handoff-second").is_none(), "conflict leaves no second handoff");
    assert!(state["agents"].get(second).is_none(), "conflict creates no second target agent");
    let launched = launch_handoff(&s, "handoff-first", None);
    assert_eq!(launched["result"]["record"]["phase"], "completed", "{launched}");
    common::wait_until("conflict successor marker", || marker.exists());
    let state = core_state(&s);
    assert_eq!(state["worktree_bindings"][source.workspace_id.as_str()], first);
    assert_eq!(state["handoffs"].as_object().unwrap().len(), 1);
    assert_eq!(state["agents"][first]["state"], "active");
    assert_eq!(state["agents"][source.run_id.as_str()]["state"], "retired");
}

#[test]
fn failed_successor_spawn_leaves_no_writer_and_retry_completes() {
    let s = isolated_session();
    let source = prepare_source(&s);
    let target = "target-failed-spawn";
    issue_grants(&s, &source.run_id, target, &source.workspace_id);
    let bad_spec = json!({
        "agent": "claude",
        "model": "recovered-model",
        "provider": "anthropic",
        "account_home": "/home/pi",
        "args": []
    });
    rpc(&s, "handoff.request", request_params(&source, "handoff-retry", target, "rate_limit_429", bad_spec));
    wait_phase(&s, "handoff-retry", "released");
    let failed = launch_handoff(&s, "handoff-retry", None);
    assert_eq!(failed["error"]["data"]["kind"], "spawn_failed", "spawn failure: {failed}");
    let state = core_state(&s);
    assert_eq!(state["handoffs"]["handoff-retry"]["record"]["phase"], "released");
    assert_eq!(state["handoffs"]["handoff-retry"]["launch_state"], "failed");
    assert!(state["worktree_bindings"].get(source.workspace_id.as_str()).is_none(), "no writer after failed launch");
    assert_eq!(state["agents"][target]["state"], "idle");
    assert!(state["agents"][target]["terminal_address"].is_null());
    let marker = s.root.join("successor-recovered");
    let script = target_script(&s, &marker);
    let retry_spec = json!({
        "agent": script,
        "model": "recovered-model",
        "provider": "anthropic",
        "account_home": "/home/pi",
        "args": []
    });
    let retried = launch_handoff(&s, "handoff-retry", Some(retry_spec));
    assert_eq!(retried["result"]["record"]["phase"], "completed", "retry launch: {retried}");
    assert_completed_success(&s, &source, "handoff-retry", target, &marker, "recovered-model");
}

#[test]
fn mode_a_refuses_inexact_specs_and_mismatched_retry_without_launching() {
    let s = isolated_session();
    let source = prepare_source(&s);
    let target = "target-mode-a";
    issue_grants(&s, &source.run_id, target, &source.workspace_id);

    let inexact = json!({"agent": "claude", "model": "model-a", "args": []});
    let refused =
        rpc(&s, "handoff.request", request_params(&source, "handoff-inexact", target, "model_switch", inexact));
    assert_eq!(refused["error"]["data"]["kind"], "handoff_mode_unsupported", "{refused}");
    let state = core_state(&s);
    assert!(state["handoffs"].get("handoff-inexact").is_none(), "refusal leaves no handoff: {state}");
    assert!(state["agents"].get(target).is_none(), "refusal leaves no target agent: {state}");

    let exact = json!({
        "agent": "claude",
        "model": "retry-model",
        "provider": "anthropic",
        "account_home": "/home/pi",
        "args": []
    });
    let requested =
        rpc(&s, "handoff.request", request_params(&source, "handoff-retry-refused", target, "model_switch", exact));
    assert!(requested.get("result").is_some(), "exact Mode A request: {requested}");
    wait_phase(&s, "handoff-retry-refused", "released");
    let failed = launch_handoff(&s, "handoff-retry-refused", None);
    assert_eq!(failed["error"]["data"]["kind"], "spawn_failed", "first launch misses the program: {failed}");

    let mismatched = json!({
        "agent": "claude",
        "model": "other-model",
        "provider": "anthropic",
        "account_home": "/home/pi",
        "args": []
    });
    let refused_retry = launch_handoff(&s, "handoff-retry-refused", Some(mismatched));
    assert_eq!(refused_retry["error"]["data"]["kind"], "handoff_mode_unsupported", "mismatched retry: {refused_retry}");
    let state = core_state(&s);
    assert_eq!(state["handoffs"]["handoff-retry-refused"]["record"]["phase"], "released");
    assert_eq!(state["handoffs"]["handoff-retry-refused"]["launch_state"], "failed");
    assert!(state["worktree_bindings"].get(source.workspace_id.as_str()).is_none(), "no writer after refusal");
    assert!(state["agents"][target]["terminal_address"].is_null(), "no terminal after refusal");
}

#[test]
fn revoked_target_grant_is_refused_before_admission_without_a_writer() {
    let s = isolated_session();
    let source = prepare_source(&s);
    let target = "target-revoked";
    issue_grants(&s, &source.run_id, target, &source.workspace_id);
    let marker = s.root.join("successor-after-revoke");
    let script = target_script(&s, &marker);
    let spec = json!({"agent": script, "model": "after-revoke", "provider": "anthropic", "account_home": "/home/pi", "args": []});
    rpc(&s, "handoff.request", request_params(&source, "handoff-revoke", target, "rate_limit_429", spec));
    wait_phase(&s, "handoff-revoke", "released");
    let revoked = rpc(&s, "authority.revoke", json!({"grant_id": "target-grant", "coordinator_token": COORDINATOR}));
    assert!(revoked.get("result").is_some(), "revoke: {revoked}");
    let refused = launch_handoff(&s, "handoff-revoke", None);
    assert_eq!(refused["error"]["data"]["kind"], "permission_denied", "revoked target grant: {refused}");
    let state = core_state(&s);
    assert_eq!(state["handoffs"]["handoff-revoke"]["record"]["phase"], "released");
    assert!(state["worktree_bindings"].get(source.workspace_id.as_str()).is_none(), "no writer after refusal");
    assert_eq!(state["agents"][target]["state"], "ready");
    assert!(!marker.exists());
}

#[test]
fn restart_after_release_keeps_the_worktree_writerless_and_retry_succeeds() {
    let s = isolated_session();
    let source = prepare_source(&s);
    let target = "target-restart";
    issue_grants(&s, &source.run_id, target, &source.workspace_id);
    let marker = s.root.join("successor-after-restart");
    let script = target_script(&s, &marker);
    let spec = json!({"agent": script, "model": "restart-model", "provider": "anthropic", "account_home": "/home/pi", "args": []});
    rpc(&s, "handoff.request", request_params(&source, "handoff-restart", target, "rate_limit_429", spec));
    wait_phase(&s, "handoff-restart", "released");
    s.json(&["server", "stop"]);
    start(&s);
    let reloaded = handoff_record(&s, "handoff-restart");
    assert_eq!(reloaded["record"]["phase"], "released", "released state persists across restart: {reloaded}");
    let state = core_state(&s);
    assert!(state["worktree_bindings"].get(source.workspace_id.as_str()).is_none(), "no writer after restart");
    assert_eq!(state["agents"][source.run_id.as_str()]["state"], "retired");
    assert!(!marker.exists());
    assert!(source.workspace_path.join("preserved.txt").is_file(), "workspace survives restart");
    let launched = launch_handoff(&s, "handoff-restart", None);
    assert_eq!(launched["result"]["record"]["phase"], "completed", "launch after restart: {launched}");
    assert_completed_success(&s, &source, "handoff-restart", target, &marker, "restart-model");
}
