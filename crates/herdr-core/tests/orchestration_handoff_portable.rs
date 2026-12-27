#![cfg(unix)]

mod common;

use common::Session;
use common::orchestration::{COORDINATOR, session_stopped, start, torcho_bin};
use herdr_core::orchestration::handoff_portable::{
    PORTABLE_MAX_BYTES, PORTABLE_MAX_TOKENS, estimate_tokens, sha256_hex,
};
use serde_json::{Value, json};
use std::os::unix::fs::PermissionsExt;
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

fn write_agy_transcript(s: &Session, conversation_id: &str, lines: &[Value]) -> PathBuf {
    let dir = s.root.join(".gemini/antigravity-cli/brain").join(conversation_id).join(".system_generated/logs");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("transcript_full.jsonl");
    let body = lines.iter().map(|line| line.to_string()).collect::<Vec<_>>().join("\n");
    std::fs::write(&path, body).unwrap();
    path
}

struct FakePi {
    args_log: PathBuf,
    received: PathBuf,
    cwd_log: PathBuf,
    env_log: PathBuf,
}

fn setup_fake_pi(s: &mut Session) -> FakePi {
    let bin = s.root.join("bin");
    std::fs::create_dir_all(&bin).unwrap();
    let args_log = s.root.join("fake-pi-args.txt");
    let received = s.root.join("fake-pi-received.txt");
    let cwd_log = s.root.join("fake-pi-cwd.txt");
    let env_log = s.root.join("fake-pi-env.txt");
    let script = format!(
        r#"#!/bin/sh
r() {{ printf '\033]7501;%s\033\\' "$1"; }}
stty -echo 2>/dev/null || true
ALL_ARGS="$*"
printf 'SUMMARY=%s\nNEXT_STEPS=%s\nSOURCE=%s\n' "$TORCHO_HANDOFF_SUMMARY" "$TORCHO_HANDOFF_NEXT_STEPS" "$TORCHO_HANDOFF_SOURCE" > '{envlog}'
MODE=ok
while [ $# -gt 0 ]; do
  case "$1" in
    --session-id) SESSION_ID="$2"; shift 2;;
    --fake-exit-before-ready) MODE=exit; shift;;
    --fake-no-start) MODE=nostart; shift;;
    *) shift;;
  esac
done
pwd > '{cwd}'
if [ "$MODE" = exit ]; then exit 0; fi
r state=idle
IFS= read -r l1
printf '%s\n' "$ALL_ARGS" > '{args}'
printf '%s\n' "$l1" > '{received}'
if [ "$MODE" = nostart ]; then exit 0; fi
IFS= read -r l2
printf '%s\n%s\n' "$l1" "$l2" > '{received}'
r state=working
r state=done
r state=idle
sleep 120
"#,
        cwd = cwd_log.display(),
        args = args_log.display(),
        received = received.display(),
        envlog = env_log.display()
    );
    let path = bin.join("pi");
    std::fs::write(&path, script).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    s.env.push(("PATH".into(), format!("{}:/usr/bin:/bin:/usr/sbin:/sbin", bin.display())));
    FakePi { args_log, received, cwd_log, env_log }
}

fn cli(s: &Session, args: &[&str]) -> std::process::Output {
    s.program(torcho_bin()).arg("--json").args(args).output().expect("torcho runs")
}

fn assert_ok_json(out: &std::process::Output, what: &str) -> Value {
    assert!(
        out.status.success(),
        "{what} failed: {}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|e| panic!("{what}: bad json ({e}): {}", String::from_utf8_lossy(&out.stdout)))
}

fn assert_err_json(out: &std::process::Output, what: &str) -> Value {
    assert!(!out.status.success(), "{what} unexpectedly succeeded: {}", String::from_utf8_lossy(&out.stdout));
    serde_json::from_slice(&out.stderr)
        .unwrap_or_else(|e| panic!("{what}: bad error json ({e}): {}", String::from_utf8_lossy(&out.stderr)))
}

#[test]
fn offline_conversation_imports_filtered_redacted_bounded_context_into_new_pi_session() {
    let mut s = session_stopped();
    let fake = setup_fake_pi(&mut s);
    start(&s);
    let lines = vec![
        json!({
            "step_index": 0,
            "source": "USER_EXPLICIT",
            "type": "USER_INPUT",
            "content": "<USER_REQUEST>original task marker: build feature API_KEY=sk-live-1234567890abcdef</USER_REQUEST>",
            "attachments": [{"path": "/home/private/attachment.bin"}]
        }),
        json!({
            "step_index": 1,
            "source": "MODEL",
            "type": "PLANNER_RESPONSE",
            "content": "x".repeat(70_000),
            "thinking": "hidden reasoning marker",
            "tool_calls": [{"name": "run_command", "args": "cat raw-tool-file.txt"}]
        }),
        json!({"step_index": 2, "source": "SYSTEM", "type": "SYSTEM_MESSAGE", "content": "system noise marker"}),
        json!({"step_index": 3, "source": "MODEL", "type": "GENERIC", "content": "generic noise marker"}),
        json!({
            "step_index": 4,
            "source": "MODEL",
            "type": "PLANNER_RESPONSE",
            "content": "latest progress marker: scaffolded. Authorization: Bearer bearer-secret-1234567890"
        }),
    ];
    write_agy_transcript(&s, "conv-offline-1", &lines);
    let target_cwd = s.root.join("target-cwd");
    std::fs::create_dir_all(&target_cwd).unwrap();

    let out = cli(
        &s,
        &[
            "handoff",
            "conversation",
            "h-offline",
            "--source-conversation",
            "conv-offline-1",
            "--target-cwd",
            target_cwd.to_str().unwrap(),
            "--target-role",
            "worker",
            "--summary",
            "summary marker password=summarysecret123",
            "--next-steps",
            "next steps marker token=nextsecret123",
            "--reason",
            "offline import",
        ],
    );
    let requested = assert_ok_json(&out, "offline handoff request");
    assert_eq!(requested["record"]["phase"], "requested");
    assert_eq!(requested["record"]["request"]["source_kind"], "offline_conversation");
    assert_eq!(requested["record"]["request"]["source_session"]["agent"], "agy");
    assert_eq!(requested["record"]["request"]["source_session"]["native_session_id"], "conv-offline-1");
    assert!(requested["record"]["request"].get("source_agent_uuid").is_none());
    assert!(requested["record"]["request"].get("node_uuid").is_none());
    assert!(requested["record"]["request"].get("worktree_uuid").is_none());
    let target_uuid = requested["record"]["request"]["target_agent_uuid"].as_str().unwrap().to_string();
    let snapshot_path = requested["portable"]["snapshot"]["path"].as_str().unwrap().to_string();
    let snapshot_text = std::fs::read_to_string(&snapshot_path).expect("snapshot readable");
    let snapshot_meta = std::fs::metadata(&snapshot_path).unwrap();
    assert_eq!(snapshot_meta.permissions().mode() & 0o777, 0o600, "snapshot must be private");
    assert_eq!(snapshot_text.len() as u64, requested["portable"]["snapshot"]["bytes"].as_u64().unwrap());
    assert!(snapshot_text.len() <= PORTABLE_MAX_BYTES);
    assert!(estimate_tokens(snapshot_text.len()) <= PORTABLE_MAX_TOKENS);
    assert_eq!(sha256_hex(snapshot_text.as_bytes()), requested["portable"]["snapshot"]["sha256"]);
    assert!(requested["portable"]["snapshot"]["truncated"].as_bool().unwrap());
    assert!(snapshot_text.contains("Source: agent=agy; conversation=conv-offline-1; kind=offline_conversation"));
    assert!(snapshot_text.contains("original task marker"));
    assert!(snapshot_text.contains("Latest progress (assistant step 4):\nlatest progress marker"));
    assert!(snapshot_text.contains("Next steps:\nnext steps marker"));
    assert!(snapshot_text.contains("[context truncated]"));
    assert!(snapshot_text.contains("[REDACTED:api_key]"));
    assert!(snapshot_text.contains("[REDACTED:bearer]"));
    assert!(snapshot_text.contains("[REDACTED:secret]"));
    for forbidden in [
        "sk-live-1234567890abcdef",
        "bearer-secret-1234567890",
        "summarysecret123",
        "nextsecret123",
        "hidden reasoning marker",
        "raw-tool-file.txt",
        "system noise marker",
        "generic noise marker",
        "attachment.bin",
    ] {
        assert!(!snapshot_text.contains(forbidden), "forbidden content leaked: {forbidden}");
        assert!(!requested.to_string().contains(forbidden), "record leaked: {forbidden}");
    }
    let before = core_state(&s);
    assert!(before["worktree_bindings"].as_object().is_none_or(|map| map.is_empty()));
    assert!(before["nodes"].as_object().is_none_or(|map| map.is_empty()));

    let out = cli(&s, &["handoff", "launch", "h-offline"]);
    let launched = assert_ok_json(&out, "offline handoff launch");
    assert_eq!(launched["record"]["phase"], "completed");
    assert_eq!(launched["portable"]["delivery"]["outcome"], "delivered");
    assert_eq!(launched["portable"]["delivery"]["sent"], true);
    assert_eq!(launched["portable"]["delivery"]["started"], true);
    let target_session = &launched["portable"]["target_session"];
    assert_eq!(target_session["agent"], "pi");
    let target_session_id = target_session["native_session_id"].as_str().unwrap();
    assert_ne!(target_session_id, "conv-offline-1");
    assert_eq!(target_session_id.len(), 36, "fresh uuid session id: {target_session_id}");

    let state = core_state(&s);
    let target = &state["agents"][target_uuid.as_str()];
    assert_eq!(target["session"], launched["portable"]["target_session"]);
    assert!(target.get("worktree_uuid").is_none_or(|value| value.is_null()));
    assert!(state["worktree_bindings"].as_object().is_none_or(|map| map.is_empty()));
    assert!(state["nodes"].as_object().is_none_or(|map| map.is_empty()));

    let args_text = std::fs::read_to_string(&fake.args_log).expect("fake pi args");
    let tokens: Vec<&str> = args_text.split_whitespace().collect();
    assert!(tokens.contains(&"--session-id"));
    assert!(tokens.contains(&target_session_id));
    assert_eq!(tokens.iter().filter(|token| **token == "--session-id").count(), 1);
    for forbidden_flag in ["--session", "--resume", "--fork", "--continue", "-c", "-r"] {
        assert!(!tokens.contains(&forbidden_flag), "continuation flag passed: {forbidden_flag} in {tokens:?}");
    }
    let received = std::fs::read_to_string(&fake.received).expect("fake pi received first message");
    assert!(received.contains("Portable handoff context"));
    assert!(received.contains("Source: agent=agy; conversation=conv-offline-1; kind=offline_conversation"));
    assert_eq!(std::fs::read_to_string(&fake.cwd_log).unwrap().trim(), target_cwd.to_str().unwrap());
    let authority_path = s.root.join("state/herdr-core/test/orchestration/authorities.json");
    if authority_path.is_file() {
        let text = std::fs::read_to_string(&authority_path).unwrap();
        assert!(!text.contains(&target_uuid), "offline import must not create grants for target");
    }
}

#[test]
fn credential_leak_samples_never_reach_snapshot_record_environment_or_first_message() {
    let mut s = session_stopped();
    let fake = setup_fake_pi(&mut s);
    start(&s);
    let lines = vec![
        json!({
            "step_index": 0,
            "source": "USER_EXPLICIT",
            "type": "USER_INPUT",
            "content": concat!(
                "<USER_REQUEST>fixed leak sample",
                " DB_PASSWORD=db-prefix-4f5b2c8d",
                " MY_API_KEY=api-prefix-9a7d2c",
                " CUSTOM_TOKEN: token-suffix-2e6c",
                " APP_SECRET=secret-suffix-7c1a",
                " {\"password\": \"json-pass-3b8e4a\"}</USER_REQUEST>"
            )
        }),
        json!({
            "step_index": 1,
            "source": "MODEL",
            "type": "PLANNER_RESPONSE",
            "content": concat!(
                "fixture assistant text \"MY_API_KEY\":\"json-api-7f2b\"",
                " 密码=中文密码-5c9a 摘要秘密：摘要秘密-2f4d 秘密值=秘密值-9b7e",
                " tokenizer stays readable"
            )
        }),
    ];
    write_agy_transcript(&s, "conv-leaks", &lines);
    let target_cwd = s.root.join("target-cwd");
    std::fs::create_dir_all(&target_cwd).unwrap();
    let out = cli(
        &s,
        &[
            "handoff",
            "conversation",
            "h-leaks",
            "--source-conversation",
            "conv-leaks",
            "--target-cwd",
            target_cwd.to_str().unwrap(),
            "--target-role",
            "worker",
            "--summary",
            "{\"api_key\":\"summary-json-9f3d\",\"note\":\"摘要秘密：摘要秘密-2f4d\"}",
            "--next-steps",
            "APP_SECRET=next-secret-7c1a",
            "--reason",
            "DB_PASSWORD=reason-secret-4e8c",
        ],
    );
    let requested = assert_ok_json(&out, "portable leak request");
    let snapshot_path = requested["portable"]["snapshot"]["path"].as_str().unwrap();
    let snapshot_text = std::fs::read_to_string(snapshot_path).unwrap();
    let secrets = [
        "db-prefix-4f5b2c8d",
        "api-prefix-9a7d2c",
        "token-suffix-2e6c",
        "secret-suffix-7c1a",
        "json-pass-3b8e4a",
        "json-api-7f2b",
        "中文密码-5c9a",
        "摘要秘密-2f4d",
        "秘密值-9b7e",
        "summary-json-9f3d",
        "next-secret-7c1a",
        "reason-secret-4e8c",
    ];
    for artifact in [&snapshot_text, &requested.to_string()] {
        for secret in secrets {
            assert!(!artifact.contains(secret), "secret {secret} leaked into {artifact}");
        }
    }
    let out = cli(&s, &["handoff", "launch", "h-leaks"]);
    let launched = assert_ok_json(&out, "portable leak launch");
    assert_eq!(launched["record"]["phase"], "completed");
    let received = std::fs::read_to_string(&fake.received).unwrap();
    let env_text = std::fs::read_to_string(&fake.env_log).unwrap();
    let record_text = handoff_record(&s, "h-leaks").to_string();
    for artifact in [&received, &env_text, &record_text, &launched.to_string()] {
        for secret in secrets {
            assert!(!artifact.contains(secret), "secret {secret} leaked into {artifact}");
        }
    }
    let core_text =
        std::fs::read_to_string(s.root.join("state/herdr-core/test/orchestration/core-state.json")).unwrap();
    for secret in secrets {
        assert!(!core_text.contains(secret), "secret {secret} leaked into core state");
    }
}

struct ManagedSource {
    workspace_id: String,
    workspace_path: PathBuf,
}

fn write_core_state_fixture(s: &Session, workspace_id: &str, conversation_id: &str) {
    use herdr_core::orchestration::core_sm::{
        AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState, QueueEntry, QueueReservation,
    };
    use herdr_core::orchestration::core_store::CoreStore;
    use herdr_core::orchestration::role_adapters::SessionRef;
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
            session: Some(SessionRef {
                agent: "agy".into(),
                native_session_id: conversation_id.into(),
                provider: String::new(),
                model: String::new(),
                account_home: String::new(),
            }),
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

fn prepare_managed_source(s: &mut Session, conversation_id: &str) -> ManagedSource {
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
    write_core_state_fixture(s, &workspace_id, conversation_id);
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
    ManagedSource { workspace_id, workspace_path }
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

fn simple_transcript(s: &Session, conversation_id: &str) {
    let lines = vec![
        json!({
            "step_index": 0,
            "source": "USER_EXPLICIT",
            "type": "USER_INPUT",
            "content": "<USER_REQUEST>managed original task</USER_REQUEST>"
        }),
        json!({
            "step_index": 1,
            "source": "MODEL",
            "type": "PLANNER_RESPONSE",
            "content": "managed latest progress"
        }),
    ];
    write_agy_transcript(s, conversation_id, &lines);
}

#[test]
fn managed_portable_handoff_preserves_single_writer_and_transfers_permissions() {
    let mut s = session_stopped();
    let fake = setup_fake_pi(&mut s);
    let source = prepare_managed_source(&mut s, "conv-managed-1");
    simple_transcript(&s, "conv-managed-1");
    let target = "target-portable";
    issue_grants(&s, "source-agent", target, &source.workspace_id);

    let out = cli(
        &s,
        &[
            "handoff",
            "request",
            "h-managed",
            "source-agent",
            target,
            NODE_ID,
            &source.workspace_id,
            "--expected-revision",
            "0",
            "--summary",
            "managed summary",
            "--next-steps",
            "managed next steps",
            "--reason",
            "model_switch",
            "--source-grant",
            "source-grant",
            "--target-grant",
            "target-grant",
            "--mode",
            "portable",
            "--target-agent",
            "pi",
            "--target-role",
            "worker",
        ],
    );
    let requested = assert_ok_json(&out, "managed portable request");
    assert_eq!(requested["record"]["phase"], "released", "managed request releases after source exit: {requested}");
    let snapshot_text = std::fs::read_to_string(requested["portable"]["snapshot"]["path"].as_str().unwrap()).unwrap();
    assert!(snapshot_text.contains("Source: agent=agy; conversation=conv-managed-1; kind=managed"));
    assert!(snapshot_text.contains("managed original task"));
    assert!(snapshot_text.contains("managed latest progress"));
    assert_eq!(requested["portable"]["snapshot"]["truncated"], false);

    let out = cli(&s, &["handoff", "launch", "h-managed"]);
    let launched = assert_ok_json(&out, "managed portable launch");
    assert_eq!(launched["record"]["phase"], "completed");
    assert_eq!(launched["portable"]["delivery"]["outcome"], "delivered");
    let target_session = launched["portable"]["target_session"].clone();
    let target_session_id = target_session["native_session_id"].as_str().unwrap().to_string();
    let state = core_state(&s);
    assert_eq!(state["worktree_bindings"][source.workspace_id.as_str()], target);
    assert_eq!(state["agents"]["source-agent"]["state"], "retired");
    assert_eq!(state["agents"][target]["worktree_uuid"], source.workspace_id.as_str());
    assert_eq!(state["agents"][target]["session"], target_session);
    assert_eq!(state["nodes"][NODE_ID]["attempt"], 3);
    assert_eq!(std::fs::read_to_string(&fake.cwd_log).unwrap().trim(), source.workspace_path.to_str().unwrap());
    let args_text = std::fs::read_to_string(&fake.args_log).unwrap();
    let tokens: Vec<&str> = args_text.split_whitespace().collect();
    assert!(tokens.contains(&"--session-id"));
    assert!(tokens.contains(&target_session_id.as_str()));
    let received = std::fs::read_to_string(&fake.received).unwrap();
    assert!(received.contains("Source: agent=agy; conversation=conv-managed-1; kind=managed"));
    assert!(!state["worktree_bindings"].as_object().unwrap().is_empty());
}

#[test]
fn managed_portable_revoked_grant_is_refused_without_starting_target() {
    let mut s = session_stopped();
    let _fake = setup_fake_pi(&mut s);
    let source = prepare_managed_source(&mut s, "conv-revoked-1");
    simple_transcript(&s, "conv-revoked-1");
    let target = "target-portable-revoked";
    issue_grants(&s, "source-agent", target, &source.workspace_id);
    let params = json!({
        "handoff_id": "h-revoked",
        "source_agent_uuid": "source-agent",
        "target_agent_uuid": target,
        "node_uuid": NODE_ID,
        "worktree_uuid": source.workspace_id,
        "expected_revision": 0,
        "summary": "managed summary",
        "next_steps": "managed next steps",
        "reason": "model_switch",
        "source_grant_id": "source-grant",
        "target_grant_id": "target-grant",
        "target_spec": {"agent": "pi", "args": []},
        "target_init": {"role_token": "worker", "state": "ready", "window_mode": "visible"},
        "mode": "portable",
        "source_kind": "managed",
        "coordinator_token": COORDINATOR,
    });
    let requested = rpc(&s, "handoff.request", params);
    assert!(requested.get("result").is_some(), "request: {requested}");
    wait_phase(&s, "h-revoked", "released");
    let revoked = rpc(&s, "authority.revoke", json!({"grant_id": "target-grant", "coordinator_token": COORDINATOR}));
    assert!(revoked.get("result").is_some(), "revoke: {revoked}");
    let refused = rpc(&s, "handoff.launch", json!({"handoff_id": "h-revoked", "coordinator_token": COORDINATOR}));
    assert_eq!(refused["error"]["data"]["kind"], "permission_denied", "revoked portable grant: {refused}");
    let state = core_state(&s);
    assert_eq!(state["handoffs"]["h-revoked"]["record"]["phase"], "released");
    assert!(state["worktree_bindings"].get(source.workspace_id.as_str()).is_none(), "no writer after refusal");
    assert_eq!(state["agents"][target]["state"], "ready");
    assert!(state["agents"][target].get("session").is_none_or(Value::is_null));
}

fn offline_request_cli(s: &Session, id: &str, cwd: &Path, extra_target_args: &[&str]) -> std::process::Output {
    let mut args = vec![
        "handoff".to_string(),
        "conversation".to_string(),
        id.to_string(),
        "--source-conversation".into(),
        "conv-fail".into(),
        "--target-cwd".into(),
        cwd.display().to_string(),
        "--target-role".into(),
        "worker".into(),
        "--summary".into(),
        "summary".into(),
        "--next-steps".into(),
        "next steps".into(),
        "--reason".into(),
        "offline import".into(),
    ];
    for arg in extra_target_args {
        args.push(format!("--target-arg={arg}"));
    }
    let refs: Vec<&str> = args.iter().map(String::as_str).collect();
    cli(s, &refs)
}

#[test]
fn delivery_failure_and_unconfirmed_delivery_are_recorded_as_failed() {
    for (mode_arg, expected_outcome, expected_sent, expected_started) in
        [("--fake-exit-before-ready", "failed", false, None), ("--fake-no-start", "unconfirmed", true, Some(false))]
    {
        let mut s = session_stopped();
        let _fake = setup_fake_pi(&mut s);
        start(&s);
        simple_transcript(&s, "conv-fail");
        let target_cwd = s.root.join("target-cwd");
        std::fs::create_dir_all(&target_cwd).unwrap();
        let requested = assert_ok_json(&offline_request_cli(&s, "h-fail", &target_cwd, &[mode_arg]), "request");
        let target_uuid = requested["record"]["request"]["target_agent_uuid"].as_str().unwrap().to_string();
        let out = cli(&s, &["handoff", "launch", "h-fail"]);
        let error = assert_err_json(&out, "delivery failure launch");
        let expected_kind =
            if expected_outcome == "failed" { "handoff_delivery_failed" } else { "handoff_delivery_unconfirmed" };
        let error_kind = error["error"]["data"]["kind"].as_str().or(error["error"]["kind"].as_str());
        assert_eq!(error_kind, Some(expected_kind), "delivery failure: {error}");
        let record = handoff_record(&s, "h-fail");
        assert_eq!(record["record"]["phase"], "failed");
        assert_eq!(record["portable"]["delivery"]["outcome"], expected_outcome);
        assert_eq!(record["portable"]["delivery"]["sent"], expected_sent);
        assert_eq!(
            record["portable"]["delivery"].get("started").cloned().unwrap_or(Value::Null),
            expected_started.map_or(Value::Null, Value::Bool)
        );
        let state = core_state(&s);
        assert!(state["agents"][target_uuid.as_str()].get("session").is_none_or(|value| value.is_null()));
        assert!(state["agents"][target_uuid.as_str()].get("terminal_address").is_none_or(|value| value.is_null()));
    }
}

#[test]
fn portable_validation_refuses_other_agents_forbidden_flags_and_empty_context() {
    let mut s = session_stopped();
    let _fake = setup_fake_pi(&mut s);
    start(&s);
    simple_transcript(&s, "conv-valid");
    let target_cwd = s.root.join("target-cwd");
    std::fs::create_dir_all(&target_cwd).unwrap();

    let base_params = json!({
        "handoff_id": "h-invalid",
        "target_spec": {"agent": "codex", "args": []},
        "target_init": {"role_token": "worker", "state": "ready", "window_mode": "visible"},
        "summary": "summary",
        "next_steps": "next",
        "reason": "offline",
        "mode": "portable",
        "source_kind": "offline_conversation",
        "target_cwd": target_cwd.display().to_string(),
        "source_session": {
            "agent": "agy",
            "native_session_id": "conv-valid",
            "provider": "",
            "model": "",
            "account_home": ""
        },
        "coordinator_token": COORDINATOR,
    });
    let other_agent = rpc(&s, "handoff.request", base_params.clone());
    assert_eq!(other_agent["error"]["data"]["kind"], "invalid_params", "other agent: {other_agent}");

    let mut forbidden = base_params.clone();
    forbidden["target_spec"] = json!({"agent": "pi", "args": ["--fork", "existing"]});
    let refused = rpc(&s, "handoff.request", forbidden);
    assert_eq!(refused["error"]["data"]["kind"], "invalid_params", "forbidden flag: {refused}");

    let mut combined = base_params.clone();
    combined["target_spec"] = json!({"agent": "pi", "args": ["-rc"]});
    let refused = rpc(&s, "handoff.request", combined);
    assert_eq!(refused["error"]["data"]["kind"], "invalid_params", "combined resume flags: {refused}");

    let mut resume_value = base_params.clone();
    resume_value["target_spec"] = json!({"agent": "pi", "args": ["--resume=resume-secret-e2e-4b7d"]});
    let refused = rpc(&s, "handoff.request", resume_value);
    assert_eq!(refused["error"]["data"]["kind"], "invalid_params", "resume value: {refused}");
    assert!(!refused.to_string().contains("resume-secret-e2e-4b7d"), "error leaked resume value: {refused}");

    let mut managed_fields = base_params.clone();
    managed_fields["target_spec"] = json!({"agent": "pi", "args": []});
    managed_fields["source_agent_uuid"] = json!("source-agent");
    managed_fields["source_grant_id"] = json!("source-grant");
    let refused = rpc(&s, "handoff.request", managed_fields);
    assert_eq!(refused["error"]["data"]["kind"], "invalid_params", "offline managed fields: {refused}");

    let missing = rpc(
        &s,
        "handoff.request",
        json!({
            "handoff_id": "h-missing-conv",
            "target_spec": {"agent": "pi", "args": []},
            "target_init": {"role_token": "worker", "state": "ready", "window_mode": "visible"},
            "summary": "summary",
            "next_steps": "next",
            "reason": "offline",
            "mode": "portable",
            "source_kind": "offline_conversation",
            "target_cwd": target_cwd.display().to_string(),
            "source_session": {
                "agent": "agy",
                "native_session_id": "conv-missing",
                "provider": "",
                "model": "",
                "account_home": ""
            },
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(missing["error"]["data"]["kind"], "handoff_context_unavailable", "missing conversation: {missing}");

    let only_system =
        s.root.join(".gemini/antigravity-cli/brain/conv-empty/.system_generated/logs/transcript_full.jsonl");
    std::fs::create_dir_all(only_system.parent().unwrap()).unwrap();
    std::fs::write(
        &only_system,
        json!({"step_index": 0, "source": "SYSTEM", "type": "SYSTEM_MESSAGE", "content": "noise"}).to_string(),
    )
    .unwrap();
    let empty = rpc(
        &s,
        "handoff.request",
        json!({
            "handoff_id": "h-empty-conv",
            "target_spec": {"agent": "pi", "args": []},
            "target_init": {"role_token": "worker", "state": "ready", "window_mode": "visible"},
            "summary": "summary",
            "next_steps": "next",
            "reason": "offline",
            "mode": "portable",
            "source_kind": "offline_conversation",
            "target_cwd": target_cwd.display().to_string(),
            "source_session": {
                "agent": "agy",
                "native_session_id": "conv-empty",
                "provider": "",
                "model": "",
                "account_home": ""
            },
            "coordinator_token": COORDINATOR,
        }),
    );
    assert_eq!(empty["error"]["data"]["kind"], "handoff_context_empty", "empty conversation: {empty}");
    let list = rpc(&s, "handoff.list", json!({}));
    assert!(
        list["result"]["handoffs"].as_array().is_some_and(|handoffs| handoffs.is_empty()),
        "invalid requests create no handoff: {list}"
    );
}
