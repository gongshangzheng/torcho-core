#![cfg(unix)]

mod common;
#[path = "common/cli_convergence.rs"]
mod cli_convergence;

use cli_convergence::*;
use common::Session;
use common::orchestration::{scratch_repo_with_tspec, session_stopped, start, torcho_bin, workspace_create};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};

fn setup(workspaces: usize) -> (Session, PathBuf, Vec<String>) {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    let mut ids = Vec::new();
    for index in 0..workspaces {
        let name = format!("w{}", index + 1);
        let ws = workspace_create(&s, &repo_s, &name, &format!("branch/{name}"), "HEAD");
        ids.push(ws["workspace_id"].as_str().expect("workspace id").to_string());
    }
    (s, repo, ids)
}

fn wait_until(what: &str, seconds: u64, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(seconds);
    loop {
        if check() {
            return;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(120));
    }
}

#[test]
fn dispatch_cmd_results_and_failures_are_durable_in_get_and_get_batch() {
    let (s, repo, workspaces) = setup(2);
    let ws = workspaces[0].clone();
    let ws_other = workspaces[1].clone();
    let repo_s = repo.display().to_string();
    let secret = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let items = json!([{
        "cmd": format!("printf 'cmd-summary-ok {} '; head -c 2000 /dev/zero | tr '\\0' 'x'; exit 0", secret),
        "overrides": {"worktree_uuid": ws, "accept": "true", "title": "cmd ok"}
    }]);
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-cmd-ok", "--input", &items.to_string()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let result: Value = serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|_| panic!("dispatch json: stderr={}", String::from_utf8_lossy(&out.stderr)));
    let node_uuid = result["items"][0]["node_uuid"].as_str().expect("node uuid").to_string();
    assert!(result["items"][0]["run_uuid"].is_null(), "cmd has no Run: {result}");
    assert!(result["items"][0]["agent_uuid"].is_null(), "cmd has no Agent: {result}");
    wait_until("cmd success settles", 20, || {
        let out = torcho(&s, &["--json", "get", &node_uuid]);
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout)
                .ok()
                .is_some_and(|value| value["state"] == "completed" && value["outcome"] == "succeeded")
    });
    let detail = torcho_ok(&s, &["--json", "get", &node_uuid]);
    assert_eq!(detail["node_uuid"], node_uuid.as_str(), "{detail}");
    assert_eq!(detail["ended"], true, "{detail}");
    assert_eq!(detail["outcome"], "succeeded", "{detail}");
    assert_eq!(detail["exit_code"], 0, "{detail}");
    assert!(detail["duration_ms"].is_number(), "{detail}");
    assert!(detail["output_summary"].as_str().is_some_and(|text| text.contains("cmd-summary-ok")), "{detail}");
    let ok_state = core_state(&s);
    assert!(
        ok_state["nodes"][&node_uuid]["deterministic_receipt"].as_str().is_some_and(|r| r.contains("exit_code=0")),
        "cmd exit 0 records non-empty deterministic_receipt: {}",
        ok_state["nodes"][&node_uuid]
    );
    let batch = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-ok"]);
    let item = &batch["items"][0];
    assert_eq!(item["ended"], true, "{batch}");
    assert_eq!(item["outcome"], "succeeded", "{batch}");
    assert_eq!(item["exit_code"], 0, "{batch}");
    assert!(item["duration_ms"].is_number(), "{batch}");
    let summary = item["output_summary"].as_str().unwrap_or_default();
    assert!(summary.contains("cmd-summary-ok"), "{batch}");
    assert!(summary.len() <= 1024, "output summary is bounded: {}", summary.len());
    assert!(!summary.contains(secret), "output summary redacts long secrets: {summary}");
    assert!(summary.contains("[redacted]"), "output summary marks redacted tokens: {summary}");
    let state = core_state(&s);
    assert!(
        state["agents"].as_object().is_none_or(|agents| agents.is_empty()),
        "cmd must not create an Agent: {state}"
    );
    assert!(
        state["runs"].as_object().is_none_or(|runs| runs.is_empty()),
        "cmd must not create a Run: {state}"
    );

    let verify_gate = s.root.join("cmd-verify.gate");
    let verify_accept = format!("while [ ! -f \"{}\" ]; do sleep 0.05; done", verify_gate.display());
    let verify_items = json!([{
        "cmd": "true",
        "overrides": {"worktree_uuid": ws, "accept": verify_accept}
    }]);
    let verify_out =
        torcho(&s, &["--json", "dispatch", &repo_s, "req-cmd-verify", "--input", &verify_items.to_string()]);
    assert_eq!(
        verify_out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&verify_out.stdout),
        String::from_utf8_lossy(&verify_out.stderr)
    );
    let verify_node = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-verify"])["items"][0]["node_uuid"]
        .as_str()
        .expect("verify node")
        .to_string();
    wait_until("cmd exit 0 enters verifying", 20, || {
        let out = torcho(&s, &["--json", "get", &verify_node]);
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout).ok().is_some_and(|value| value["state"] == "verifying")
    });
    let verifying_detail = torcho_ok(&s, &["--json", "get", &verify_node]);
    assert_eq!(verifying_detail["state"], "verifying", "{verifying_detail}");
    assert_eq!(verifying_detail["ended"], true, "{verifying_detail}");
    assert_eq!(verifying_detail["outcome"], "succeeded", "{verifying_detail}");
    assert_eq!(verifying_detail["exit_code"], 0, "{verifying_detail}");
    assert!(verifying_detail["duration_ms"].is_number(), "{verifying_detail}");
    let verifying_state = core_state(&s);
    assert_eq!(verifying_state["nodes"][&verify_node]["state"], "verifying", "{verifying_state}");
    assert!(
        verifying_state["nodes"][&verify_node]["deterministic_receipt"]
            .as_str()
            .is_some_and(|r| r.contains("exit_code=0")),
        "verifying cmd node holds non-empty deterministic_receipt: {}",
        verifying_state["nodes"][&verify_node]
    );
    let verifying_batch = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-verify"]);
    assert_eq!(verifying_batch["items"][0]["ended"], true, "{verifying_batch}");
    assert_eq!(verifying_batch["items"][0]["outcome"], "succeeded", "{verifying_batch}");
    assert_eq!(verifying_batch["items"][0]["exit_code"], 0, "{verifying_batch}");
    std::fs::write(&verify_gate, b"go\n").expect("release cmd verify gate");
    wait_until("cmd verify completes", 20, || {
        let out = torcho(&s, &["--json", "get", &verify_node]);
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout).ok().is_some_and(|value| value["state"] == "completed")
    });

    let resource_conflict = json!([
        {
            "prompt": "a",
            "claim": {"scope": "whole_repository", "files": [], "resources": ["res-shared"]},
            "overrides": {"worktree_uuid": ws, "program": "sh -c 'sleep 30'"}
        },
        {
            "prompt": "b",
            "claim": {"scope": "whole_repository", "files": [], "resources": ["res-shared"]},
            "overrides": {"worktree_uuid": ws_other, "program": "sh -c 'sleep 30'"}
        }
    ]);
    let conflict = torcho(
        &s,
        &["--json", "dispatch", &repo_s, "req-resource-conflict", "--input", &resource_conflict.to_string()],
    );
    assert_eq!(
        conflict.status.code(),
        Some(12),
        "intra-batch resource conflict refuses: {}",
        String::from_utf8_lossy(&conflict.stderr)
    );
    assert!(
        String::from_utf8_lossy(&conflict.stderr).contains("res-shared"),
        "{}",
        String::from_utf8_lossy(&conflict.stderr)
    );
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-resource-conflict"]).status.code(), Some(3));

    let bad = json!([{
        "cmd": "echo bad-output; exit 3",
        "overrides": {"worktree_uuid": ws, "accept": "true"}
    }]);
    assert_eq!(
        torcho(&s, &["--json", "dispatch", &repo_s, "req-cmd-bad", "--input", &bad.to_string()]).status.code(),
        Some(0)
    );
    let bad_batch = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-bad"]);
    let bad_node = bad_batch["items"][0]["node_uuid"].as_str().expect("bad node").to_string();
    wait_until("cmd failure settles", 20, || {
        let out = torcho(&s, &["--json", "get", &bad_node]);
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout).ok().is_some_and(|value| value["state"] == "failed")
    });
    let bad_detail = torcho_ok(&s, &["--json", "get", &bad_node]);
    assert_eq!(bad_detail["ended"], true, "{bad_detail}");
    assert_eq!(bad_detail["outcome"], "failed", "{bad_detail}");
    assert_eq!(bad_detail["exit_code"], 3, "{bad_detail}");
    assert_eq!(bad_detail["failure_reason"], "nonzero_exit", "{bad_detail}");
    assert!(bad_detail["duration_ms"].is_number(), "{bad_detail}");
    assert!(bad_detail["output_summary"].as_str().is_some_and(|text| text.contains("bad-output")), "{bad_detail}");
    let bad_batch_after = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-bad"]);
    let bad_item = &bad_batch_after["items"][0];
    assert_eq!(bad_item["ended"], true, "{bad_batch_after}");
    assert_eq!(bad_item["outcome"], "failed", "{bad_batch_after}");
    assert_eq!(bad_item["exit_code"], 3, "{bad_batch_after}");
    assert_eq!(bad_item["failure_reason"], "nonzero_exit", "{bad_batch_after}");
    assert!(bad_item["duration_ms"].is_number(), "{bad_batch_after}");
    assert!(bad_item["output_summary"].as_str().is_some_and(|text| text.contains("bad-output")), "{bad_batch_after}");
    let state = core_state(&s);
    assert!(
        state["nodes"][&bad_node]["deterministic_receipt"].is_null(),
        "nonzero exit must not fabricate a deterministic receipt: {}",
        state["nodes"][&bad_node]
    );

    let timeout_items = json!([{
        "cmd": "printf slow; sleep 5",
        "overrides": {"worktree_uuid": ws, "accept": "true", "timeout_ms": 300}
    }]);
    assert_eq!(
        torcho(&s, &["--json", "dispatch", &repo_s, "req-cmd-timeout", "--input", &timeout_items.to_string()])
            .status
            .code(),
        Some(0)
    );
    let timeout_batch = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-timeout"]);
    let timeout_node = timeout_batch["items"][0]["node_uuid"].as_str().expect("timeout node").to_string();
    wait_until("cmd timeout settles", 20, || {
        let out = torcho(&s, &["--json", "get", &timeout_node]);
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout)
                .ok()
                .is_some_and(|value| value["state"] == "failed" && value["failure_reason"] == "timeout")
    });
    let timeout_detail = torcho_ok(&s, &["--json", "get", &timeout_node]);
    assert_eq!(timeout_detail["node_uuid"], timeout_node.as_str(), "{timeout_detail}");
    assert_eq!(timeout_detail["outcome"], "failed", "{timeout_detail}");
    assert_eq!(timeout_detail["ended"], true, "{timeout_detail}");
    assert!(timeout_detail["duration_ms"].is_number(), "{timeout_detail}");
    let timeout_batch_after = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-timeout"]);
    let timeout_item = &timeout_batch_after["items"][0];
    assert_eq!(timeout_item["ended"], true, "{timeout_batch_after}");
    assert_eq!(timeout_item["outcome"], "failed", "{timeout_batch_after}");
    assert_eq!(timeout_item["failure_reason"], "timeout", "{timeout_batch_after}");
    assert!(timeout_item["duration_ms"].is_number(), "{timeout_batch_after}");
    let timeout_state = core_state(&s);
    assert!(
        timeout_state["nodes"][&timeout_node]["deterministic_receipt"].is_null(),
        "timeout must not fabricate a deterministic receipt: {}",
        timeout_state["nodes"][&timeout_node]
    );

    let shared_cmds = json!([
        {"cmd": "true", "overrides": {"worktree_uuid": ws, "accept": "true"}},
        {"cmd": "true", "overrides": {"worktree_uuid": ws, "accept": "true"}}
    ]);
    let shared = torcho(&s, &["--json", "dispatch", &repo_s, "req-cmd-shared", "--input", &shared_cmds.to_string()]);
    assert_eq!(shared.status.code(), Some(12), "two cmd items on one worktree are refused before commit");
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-cmd-shared"]).status.code(), Some(3));

    let cancel_items = json!([{
        "cmd": "sleep 30",
        "overrides": {"worktree_uuid": ws, "accept": "true"}
    }]);
    let cancel_out =
        torcho(&s, &["--json", "dispatch", &repo_s, "req-cmd-cancel", "--input", &cancel_items.to_string()]);
    assert_eq!(
        cancel_out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&cancel_out.stdout),
        String::from_utf8_lossy(&cancel_out.stderr)
    );
    let cancel_batch = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-cancel"]);
    let cancel_node = cancel_batch["items"][0]["node_uuid"].as_str().expect("cancel node").to_string();
    let terminal = cancel_batch["items"][0]["terminal"]
        .as_str()
        .unwrap_or_else(|| panic!("cancel terminal missing: {cancel_batch}"))
        .to_string();
    wait_until("cmd running", 10, || {
        let state = core_state(&s);
        state["nodes"][&cancel_node]["state"] == "active"
    });
    let runtime_no_claim = json!([{
        "prompt": "inspect",
        "overrides": {"worktree_uuid": ws, "program": "sh -c 'sleep 30'"}
    }]);
    let blocked =
        torcho(&s, &["--json", "dispatch", &repo_s, "req-runtime-blocked", "--input", &runtime_no_claim.to_string()]);
    assert_eq!(blocked.status.code(), Some(12), "runtime New without claim cannot overlap an active cmd item");
    assert!(
        String::from_utf8_lossy(&blocked.stderr).contains("active batch item"),
        "{}",
        String::from_utf8_lossy(&blocked.stderr)
    );
    s.json(&["kill", "--force", &terminal]);
    wait_until("cmd cancel settles", 20, || {
        let out = torcho(&s, &["--json", "get", &cancel_node]);
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout).ok().is_some_and(|value| value["state"] == "cancelled")
    });
    let cancel_detail = torcho_ok(&s, &["--json", "get", &cancel_node]);
    assert_eq!(cancel_detail["ended"], true, "{cancel_detail}");
    assert_eq!(cancel_detail["outcome"], "cancelled", "{cancel_detail}");
    assert_eq!(cancel_detail["failure_reason"], "cancelled", "{cancel_detail}");
    assert!(cancel_detail["duration_ms"].is_number(), "{cancel_detail}");
    let cancel_batch_after = torcho_ok(&s, &["--json", "get", "--batch", "req-cmd-cancel"]);
    let cancel_item = &cancel_batch_after["items"][0];
    assert_eq!(cancel_item["ended"], true, "{cancel_batch_after}");
    assert_eq!(cancel_item["outcome"], "cancelled", "{cancel_batch_after}");
    assert_eq!(cancel_item["failure_reason"], "cancelled", "{cancel_batch_after}");
    assert!(cancel_item["duration_ms"].is_number(), "{cancel_batch_after}");
    let cancel_state = core_state(&s);
    assert!(
        cancel_state["nodes"][&cancel_node]["deterministic_receipt"].is_null(),
        "cancelled cmd must not fabricate a deterministic receipt: {}",
        cancel_state["nodes"][&cancel_node]
    );
}

#[test]
fn dispatch_input_forms_stdin_runtime_nodes_and_legacy_verbs() {
    let (s, repo, workspaces) = setup(1);
    let ws = workspaces[0].clone();
    let repo_s = repo.display().to_string();
    let help = torcho(&s, &["--help"]);
    let help_text = String::from_utf8_lossy(&help.stdout);
    assert!(!help_text.contains("delegate"), "help must not list delegate: {help_text}");
    assert!(
        !help_text.lines().any(|line| line.trim_start().starts_with("batch")),
        "help must not list batch: {help_text}"
    );
    assert!(!torcho(&s, &["delegate", &repo_s, "demo", "leaf-a"]).status.success());
    assert!(!torcho(&s, &["batch", "req"]).status.success());

    let before = core_state(&s);
    let mixed = torcho(
        &s,
        &["--json", "dispatch", &repo_s, "req-mixed", "--input", r#"[{"cmd":"true"}]"#, "--task", "direct:also"],
    );
    assert_eq!(mixed.status.code(), Some(12), "mixed forms refused with 12");
    let conflict = torcho(
        &s,
        &["--json", "dispatch", &repo_s, "req-conflict", "--input", r#"[{"cmd":"true","to":"executor-1"}]"#],
    );
    assert_eq!(conflict.status.code(), Some(12));
    let missing = torcho(&s, &["--json", "dispatch", &repo_s, "req-missing", "--input", "[]"]);
    assert_eq!(missing.status.code(), Some(12));
    assert_eq!(core_state(&s), before, "refused input forms leave zero side effects");
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-mixed"]).status.code(), Some(3));

    let ready_program = r#"sh -c 'stty -echo; printf "\033]7501;state=idle\033\\"; sleep 30'"#;
    let stdin_items = json!([{
        "prompt": "inspect",
        "overrides": {"worktree_uuid": ws, "program": ready_program}
    }])
    .to_string();
    let mut child = s
        .program(torcho_bin())
        .args(["--json", "dispatch", &repo_s, "req-stdin", "--input-file", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn torcho");
    use std::io::Write;
    child.stdin.as_mut().expect("stdin").write_all(stdin_items.as_bytes()).expect("write items");
    let out = child.wait_with_output().expect("wait torcho");
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={} state={} terminals={:?}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
        core_state(&s),
        std::fs::read_to_string(s.root.join("state/herdr-core/test/terminals.json")).unwrap_or_default()
    );
    let result: Value = serde_json::from_slice(&out.stdout).expect("stdin dispatch json");
    assert_eq!(result["outcome"], "committed", "{result}");
    let node_uuid = result["items"][0]["node_uuid"].as_str().expect("runtime node").to_string();
    let batch = torcho_ok(&s, &["--json", "get", "--batch", "req-stdin"]);
    assert!(batch["items"][0].get("task").is_none(), "runtime node has no task identity: {batch}");
    let state = core_state(&s);
    assert!(state["nodes"].get(&node_uuid).is_some(), "runtime node exists: {node_uuid}");
    assert!(
        state["batches"]["records"]
            .as_object()
            .is_some_and(|records| records.values().any(|record| record["items"][0].get("task").is_none())),
        "batch audit keeps runtime node without task: {state}"
    );
    let terminal = result["items"][0]["terminal"].as_str().unwrap_or("").to_string();
    if !terminal.is_empty() {
        s.json(&["kill", "--force", &terminal]);
    }
    let replay = torcho(&s, &["--json", "dispatch", &repo_s, "req-stdin", "--input", &stdin_items]);
    assert!(
        replay.status.success(),
        "same request id and content replays: stdout={} stderr={}",
        String::from_utf8_lossy(&replay.stdout),
        String::from_utf8_lossy(&replay.stderr)
    );
    let replay_json: Value = serde_json::from_slice(&replay.stdout).expect("replay json");
    assert_eq!(replay_json["outcome"], "replayed", "{replay_json}");
    // Same request id with changed content is an idempotency conflict refusal.
    let changed = json!([{
        "prompt": "changed",
        "overrides": {"worktree_uuid": ws, "program": "sh -c 'sleep 30'"}
    }]);
    let conflict = torcho(&s, &["--json", "dispatch", &repo_s, "req-stdin", "--input", &changed.to_string()]);
    assert_eq!(conflict.status.code(), Some(12), "changed content conflicts on request_id");
    let mixed_get = torcho(&s, &["--json", "get", "--batch", "req-stdin", &node_uuid]);
    assert!(!mixed_get.status.success(), "get --batch and run ids are mutually exclusive");
}

fn write_source_fork_grant(s: &Session, scope: &str) {
    assert!(s.hc(&["server", "stop"]).status.success());
    let path = s.root.join("state/herdr-core/test/orchestration/authorities.json");
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("create orchestration dir");
    }
    let mut doc: Value = std::fs::read(&path)
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_else(|| json!({"grants": {}, "pending_requests": {}}));
    doc["grants"]["source-fork-grant"] = json!({
        "grant_id": "source-fork-grant",
        "parent_grant_id": null,
        "issuer": {"kind": "human", "id": "test-owner"},
        "grantee": {"kind": "agent", "id": "source-agent-0000000000000000000"},
        "domain": "project_authority",
        "rules": [
            {"action": "code:write", "scope": scope, "tier": "allow"},
            {"action": "can_delegate", "scope": "*", "tier": "allow"},
            {"action": "can_grant_delegation", "scope": "*", "tier": "allow"}
        ],
        "expires_at_ms": null,
        "budget_limit": null,
        "revocation_epoch": 0,
        "one_time": false,
        "consumed": false,
        "status": "active",
        "bound_params_digest": null,
        "preset": null,
        "source": null,
        "content_digest": null
    });
    std::fs::write(&path, serde_json::to_vec_pretty(&doc).expect("encode authorities")).expect("write authorities");
    start(s);
}

#[test]
fn dispatch_to_reuses_agent_and_serializes_and_fork_creates_child_worktree() {
    let (s, repo, workspaces) = setup(2);
    let w1 = workspaces[0].clone();
    let w2 = workspaces[1].clone();
    let repo_s = repo.display().to_string();
    let seed_out = torcho(
        &s,
        &[
            "--json",
            "dispatch",
            &repo_s,
            "req-seed",
            "--direct",
            "--task-id",
            "seed-task",
            "--whole-repo",
            "--default-worktree",
            &w1,
            "--accept",
            "true",
            "--",
            "sh",
            "-c",
            "exit 0",
        ],
    );
    assert_eq!(
        seed_out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&seed_out.stdout),
        String::from_utf8_lossy(&seed_out.stderr)
    );
    let seeded = torcho_ok(&s, &["--json", "get", "--batch", "req-seed"]);
    let agent_uuid = seeded["items"][0]["agent_uuid"].as_str().expect("seed agent").to_string();
    wait_until("seed node completes", 20, || {
        let state = core_state(&s);
        state["agents"][&agent_uuid]["state"] == "idle"
            && seeded["items"][0]["node_uuid"].as_str().is_some_and(|node| state["nodes"][node]["state"] == "completed")
    });
    let state_before = core_state(&s);
    let agents_before = state_before["agents"].as_object().map(|map| map.len()).unwrap_or(0);
    let workspaces_before =
        torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"].as_array().map(|list| list.len()).unwrap_or(0);
    let to_gate = s.root.join("to-1.gate");
    let to_log = s.root.join("to-order.log");
    let to1_program = format!(
        "sh -c 'echo to-1-start >> \"{}\"; while [ ! -f \"{}\" ]; do sleep 0.05; done; echo to-1-end >> \"{}\"; exit 0'",
        to_log.display(),
        to_gate.display(),
        to_log.display()
    );
    let to2_program = format!(
        "sh -c 'echo to-2-start >> \"{}\"; echo to-2-end >> \"{}\"; exit 0'",
        to_log.display(),
        to_log.display()
    );
    let queued = json!([
        {
            "task": {"source": "direct", "task_key": "to-1"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "to": agent_uuid,
            "overrides": {"program": to1_program, "accept": "true"}
        },
        {
            "task": {"source": "direct", "task_key": "to-2"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "to": agent_uuid,
            "overrides": {"program": to2_program, "accept": "true"}
        }
    ]);
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-to", "--input", &queued.to_string()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let to_result: Value = serde_json::from_slice(&out.stdout).expect("to dispatch json");
    assert_eq!(to_result["items"].as_array().map(Vec::len), Some(2), "{to_result}");
    let to_batch = torcho_ok(&s, &["--json", "get", "--batch", "req-to"]);
    let node1 = to_batch["items"][0]["node_uuid"].as_str().expect("node1").to_string();
    let node2 = to_batch["items"][1]["node_uuid"].as_str().expect("node2").to_string();
    assert_eq!(to_batch["items"][0]["agent_uuid"], agent_uuid.as_str(), "to reuses the existing agent");
    assert_eq!(to_batch["items"][1]["agent_uuid"], agent_uuid.as_str(), "to reuses the existing agent");
    assert_eq!(
        core_state(&s)["agents"].as_object().map(|map| map.len()).unwrap_or(0),
        agents_before,
        "to creates no agent"
    );
    assert_eq!(
        torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"].as_array().map(|list| list.len()).unwrap_or(0),
        workspaces_before,
        "to creates no worktree"
    );
    wait_until("to-1 runs while to-2 stays queued", 20, || {
        let state = core_state(&s);
        let log = std::fs::read_to_string(&to_log).unwrap_or_default();
        state["nodes"][&node1]["state"] == "active" && log.contains("to-1-start")
    });
    let mid_state = core_state(&s);
    assert_ne!(mid_state["nodes"][&node2]["state"], "active", "to-2 must wait behind to-1: {mid_state}");
    assert_ne!(mid_state["nodes"][&node2]["state"], "completed", "to-2 must wait behind to-1: {mid_state}");
    assert!(
        mid_state["agents"][&agent_uuid]["node_queue"]
            .as_array()
            .is_some_and(|queue| queue.iter().any(|entry| entry["node_uuid"] == node2.as_str())),
        "to-2 remains queued on reused agent: {}",
        mid_state["agents"][&agent_uuid]["node_queue"]
    );
    let mid_log = std::fs::read_to_string(&to_log).unwrap_or_default();
    assert!(!mid_log.contains("to-2-start"), "to-2 must not start concurrently with to-1: {mid_log:?}");
    std::fs::write(&to_gate, b"go\n").expect("release to-1 gate");
    wait_until("to queue serializes and both complete", 30, || {
        let state = core_state(&s);
        state["nodes"][&node1]["state"] == "completed" && state["nodes"][&node2]["state"] == "completed"
    });
    let final_log: Vec<String> =
        std::fs::read_to_string(&to_log).unwrap_or_default().lines().map(str::to_string).collect();
    assert_eq!(
        final_log,
        vec!["to-1-start", "to-1-end", "to-2-start", "to-2-end"],
        "to items execute strictly in input order without overlap"
    );
    let queue = &core_state(&s)["agents"][&agent_uuid]["node_queue"];
    assert!(queue.as_array().is_none_or(Vec::is_empty), "queue drained: {queue}");

    seed_fork_source(&s, &w2, "claude");
    write_source_fork_grant(&s, "*");
    assert_eq!(
        torcho(
            &s,
            &["--json", "dispatch", &repo_s, "req-fork-unknown", "--fork", "no-such-agent", "--default-worktree", &w2]
        )
        .status
        .code(),
        Some(12),
        "unknown fork source fails closed"
    );
    let folder_before =
        torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"].as_array().map(|list| list.len()).unwrap_or(0);
    let fork_items = json!([{
        "task": {"source": "direct", "task_key": "fork-task"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "fork": "source-agent-0000000000000000000",
        "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
    }]);
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-fork", "--input", &fork_items.to_string()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let fork_result: Value = serde_json::from_slice(&out.stdout).expect("fork dispatch json");
    let child_agent = fork_result["items"][0]["agent_uuid"].as_str().expect("child agent").to_string();
    let child_worktree = fork_result["items"][0]["worktree_uuid"].as_str().expect("child worktree").to_string();
    assert_ne!(child_agent, "source-agent-0000000000000000000", "fork creates a new agent");
    assert_ne!(child_worktree, w2, "fork creates a new worktree");
    assert_eq!(
        torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"].as_array().map(|list| list.len()).unwrap_or(0),
        folder_before + 1,
        "fork allocates exactly one new worktree"
    );
    let state = core_state(&s);
    assert_eq!(state["agents"][&child_agent]["parent_agent_uuid"], "source-agent-0000000000000000000", "{state}");
    assert_eq!(state["agents"][&child_agent]["session"]["native_session_id"], "session-123", "{state}");
    let source = state["agents"]["source-agent-0000000000000000000"].clone();
    assert_eq!(source["worktree_uuid"], w2.as_str(), "fork leaves the source agent worktree unchanged");

    let mut conn = s.connect();
    let workspace_list = conn.call(1, "workspace.list", json!({}));
    let child_wt_path = workspace_list["result"]["workspaces"]
        .as_array()
        .and_then(|list| list.iter().find(|ws| ws["workspace_id"] == child_worktree.as_str()))
        .and_then(|ws| ws["path"].as_str())
        .expect("child worktree path")
        .trim_end_matches('/')
        .to_string();
    let authorities: Value = serde_json::from_slice(
        &std::fs::read(s.root.join("state/herdr-core/test/orchestration/authorities.json")).expect("authorities.json"),
    )
    .expect("parse authorities.json");
    let child_grant = authorities["grants"]
        .as_object()
        .and_then(|grants| {
            grants.values().find(|grant| {
                grant["grantee"]["kind"] == "agent"
                    && grant["grantee"]["id"] == child_agent.as_str()
                    && grant["parent_grant_id"] == "source-fork-grant"
            })
        })
        .unwrap_or_else(|| panic!("fork child grant missing: {authorities}"));
    assert_eq!(child_grant["issuer"]["id"], "source-agent-0000000000000000000", "{child_grant}");
    let child_rules = child_grant["rules"].as_array().expect("child grant rules");
    let write_rule = child_rules
        .iter()
        .find(|rule| rule["action"] == "code:write" && rule["tier"] == "allow")
        .unwrap_or_else(|| panic!("narrowed code:write rule missing: {child_grant}"));
    assert_eq!(write_rule["scope"], child_wt_path.as_str(), "fork narrows code:write to child worktree: {child_grant}");
    let grant_deleg = child_rules
        .iter()
        .find(|rule| rule["action"] == "can_grant_delegation")
        .unwrap_or_else(|| panic!("can_grant_delegation rule missing: {child_grant}"));
    assert_eq!(grant_deleg["tier"], "deny", "fork denies recursive grant delegation: {child_grant}");

    let workspaces_before_failure =
        torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"].as_array().map(|list| list.len()).unwrap_or(0);
    let failing_fork = json!([
        {
            "task": {"source": "direct", "task_key": "fork-cleanup"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "fork": "source-agent-0000000000000000000",
            "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
        },
        {
            "task": {"source": "direct", "task_key": "bad-new"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "overrides": {"worktree_uuid": w1}
        }
    ]);
    let failed = torcho(&s, &["--json", "dispatch", &repo_s, "req-fork-cleanup", "--input", &failing_fork.to_string()]);
    assert_eq!(
        failed.status.code(),
        Some(12),
        "later invalid item refuses the batch: {}",
        String::from_utf8_lossy(&failed.stderr)
    );
    wait_until("fork worktree cleanup", 10, || {
        torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"].as_array().map(|list| list.len()).unwrap_or(0)
            == workspaces_before_failure
    });
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-fork-cleanup"]).status.code(), Some(3));

    write_source_fork_grant(&s, "/unrelated/outside/scope");
    let workspaces_before_attenuation =
        torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"].as_array().map(|list| list.len()).unwrap_or(0);
    let expanded_fork = json!([{
        "task": {"source": "direct", "task_key": "fork-attenuation-denied"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "fork": "source-agent-0000000000000000000",
        "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
    }]);
    let denied_out = torcho(
        &s,
        &["--json", "dispatch", &repo_s, "req-fork-attenuation-denied", "--input", &expanded_fork.to_string()],
    );
    assert_eq!(
        denied_out.status.code(),
        Some(12),
        "fork beyond parent code:write scope must refuse: stdout={} stderr={}",
        String::from_utf8_lossy(&denied_out.stdout),
        String::from_utf8_lossy(&denied_out.stderr)
    );
    let denied_err: Value = serde_json::from_slice(&denied_out.stderr).expect("attenuation refusal json");
    assert_eq!(denied_err["error"]["kind"], "attenuation_violation", "{denied_err}");
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-fork-attenuation-denied"]).status.code(), Some(3));
    wait_until("attenuation-denied fork worktree cleanup", 10, || {
        torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"].as_array().map(|list| list.len()).unwrap_or(0)
            == workspaces_before_attenuation
    });
}

#[test]
fn dispatch_new_without_worktree_uuid_auto_creates_and_cleans_up_on_failure() {
    let (s, repo, workspaces) = setup(1);
    let repo_s = repo.display().to_string();
    let existing = workspaces[0].clone();
    let worktree_root = s.root.join("worktrees").canonicalize().unwrap();
    let repos_before = torcho_ok(&s, &["--json", "worktree", "list"])["repos"]
        .as_array()
        .map(|list| list.len())
        .unwrap_or(0);
    let workspaces_before = torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"]
        .as_array()
        .map(|list| list.len())
        .unwrap_or(0);
    let items = json!([{
        "task": {"source": "direct", "task_key": "auto-new"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
    }]);
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-auto-new", "--input", &items.to_string()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let result: Value = serde_json::from_slice(&out.stdout).expect("auto new dispatch json");
    let created_worktree = result["items"][0]["worktree_uuid"].as_str().expect("auto worktree").to_string();
    assert_ne!(created_worktree, existing, "omitted worktree_uuid creates a fresh worktree");
    assert_eq!(
        torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"].as_array().map(|list| list.len()).unwrap_or(0),
        workspaces_before + 1,
        "auto New allocates exactly one new worktree"
    );
    let state = core_state(&s);
    assert!(
        state["worktrees"].get(&created_worktree).is_some()
            || state["agents"].as_object().is_some_and(|agents| agents
                .values()
                .any(|agent| { agent["worktree_uuid"] == created_worktree.as_str() })),
        "auto-created worktree is recorded: {state}"
    );
    let replay = torcho(&s, &["--json", "dispatch", &repo_s, "req-auto-new", "--input", &items.to_string()]);
    assert_eq!(
        replay.status.code(),
        Some(0),
        "auto New replay: stdout={} stderr={}",
        String::from_utf8_lossy(&replay.stdout),
        String::from_utf8_lossy(&replay.stderr)
    );
    let replay_json: Value = serde_json::from_slice(&replay.stdout).expect("auto new replay json");
    assert_eq!(replay_json["outcome"], "replayed", "{replay_json}");
    assert_eq!(
        replay_json["items"][0]["worktree_uuid"].as_str(),
        Some(created_worktree.as_str()),
        "replay reuses the original auto-created worktree: {replay_json}"
    );
    assert_eq!(
        replay_json["items"][0]["node_uuid"].as_str(),
        result["items"][0]["node_uuid"].as_str(),
        "replay reuses the original node: {replay_json}"
    );
    assert_eq!(
        torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"].as_array().map(|list| list.len()).unwrap_or(0),
        workspaces_before + 1,
        "auto New replay must not create a second worktree"
    );
    let terminal = result["items"][0]["terminal"].as_str().unwrap_or("").to_string();
    if !terminal.is_empty() {
        s.json(&["kill", "--force", &terminal]);
    }

    let count_before_failure =
        torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"].as_array().map(|list| list.len()).unwrap_or(0);
    let failing = json!([
        {
            "task": {"source": "direct", "task_key": "auto-clean-1"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
        },
        {
            "task": {"source": "direct", "task_key": "auto-clean-2"},
            "claim": {"scope": "whole_repository", "files": [], "resources": []},
            "overrides": {"accept": "true"}
        }
    ]);
    let failed = torcho(&s, &["--json", "dispatch", &repo_s, "req-auto-clean", "--input", &failing.to_string()]);
    assert_eq!(failed.status.code(), Some(12), "{}", String::from_utf8_lossy(&failed.stderr));
    wait_until("auto-created worktrees cleaned up", 10, || {
        torcho_ok(&s, &["--json", "worktree", "list"])["worktrees"].as_array().map(|list| list.len()).unwrap_or(0)
            == count_before_failure
    });
    assert_eq!(torcho(&s, &["--json", "get", "--batch", "req-auto-clean"]).status.code(), Some(3));
    let after_failure = torcho_ok(&s, &["--json", "worktree", "list"]);
    assert_eq!(
        after_failure["repos"].as_array().map(Vec::len),
        Some(repos_before),
        "failed batch keeps the repository registration: {after_failure}"
    );
    let retry = json!([{
        "task": {"source": "direct", "task_key": "auto-retry"},
        "claim": {"scope": "whole_repository", "files": [], "resources": []},
        "overrides": {"program": "sh -c 'exit 0'", "accept": "true"}
    }]);
    let out = torcho(&s, &["--json", "dispatch", &repo_s, "req-auto-retry", "--input", &retry.to_string()]);
    assert_eq!(
        out.status.code(),
        Some(0),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let result: Value = serde_json::from_slice(&out.stdout).expect("retry dispatch json");
    let retried = result["items"][0]["worktree_uuid"].as_str().expect("retried worktree");
    let after_retry = torcho_ok(&s, &["--json", "worktree", "list"]);
    assert_eq!(
        after_retry["repos"].as_array().map(Vec::len),
        Some(repos_before),
        "retry reuses the registration: {after_retry}"
    );
    let retried_path = after_retry["worktrees"]
        .as_array()
        .and_then(|list| list.iter().find(|ws| ws["name"] == format!("new-{}", &retried[..12])))
        .or_else(|| after_retry["worktrees"].as_array().and_then(|list| list.last()))
        .and_then(|ws| ws["path"].as_str())
        .expect("retried workspace path");
    assert_eq!(
        Path::new(retried_path).strip_prefix(&worktree_root).unwrap().components().count(),
        2,
        "retry path has one repository segment: {retried_path}"
    );
    let terminal = result["items"][0]["terminal"].as_str().unwrap_or("").to_string();
    if !terminal.is_empty() {
        s.json(&["kill", "--force", &terminal]);
    }
}

#[test]
fn parse_errors_under_json_are_usage_envelopes_and_plain_errors_keep_clap_text() {
    let s = Session::new();
    for words in
        [&["--json", "group", "send"][..], &["group", "roster", "--json"][..], &["--json", "group", "roster"][..]]
    {
        let out = torcho(&s, words);
        assert_eq!(out.status.code(), Some(2), "{words:?}: {}", String::from_utf8_lossy(&out.stderr));
        assert!(out.stdout.is_empty(), "{words:?}: {}", String::from_utf8_lossy(&out.stdout));
        let err: Value = serde_json::from_slice(&out.stderr).unwrap_or_else(|error| {
            panic!("{words:?} wrote no usage envelope ({error}): {}", String::from_utf8_lossy(&out.stderr))
        });
        assert_eq!(err["error"]["kind"], "usage", "{words:?}: {err}");
        assert_eq!(err["error"]["hint"], "see `torcho --help`", "{words:?}: {err}");
        let message = err["error"]["message"].as_str().expect("usage message");
        assert!(message.contains("required arguments"), "{words:?}: {err}");
        assert!(!message.contains("--json"), "usage text is not an option to repeat: {words:?}: {err}");
    }
    let missing_author = torcho(&s, &["--json", "group", "send"]);
    let err: Value = serde_json::from_slice(&missing_author.stderr).expect("usage envelope");
    let message = err["error"]["message"].as_str().expect("usage message");
    assert!(message.contains("--author") && message.contains("BOARD_ID"), "{err}");

    for words in [&["group", "send"][..], &["group", "send", "--", "--json"][..]] {
        let plain = torcho(&s, words);
        assert_eq!(plain.status.code(), Some(2), "{words:?}");
        assert!(plain.stdout.is_empty(), "{words:?}");
        let text = String::from_utf8_lossy(&plain.stderr).into_owned();
        assert!(text.contains("Usage: torcho group send --author <AUTHOR> <BOARD_ID>"), "{words:?}: {text}");
    }

    for words in [&["--version"][..], &["group", "send", "--help"][..], &["--json", "group", "send", "--help"][..]] {
        let shown = torcho(&s, words);
        assert_eq!(shown.status.code(), Some(0), "{words:?}: {}", String::from_utf8_lossy(&shown.stderr));
        assert!(!shown.stdout.is_empty() && shown.stderr.is_empty(), "{words:?}");
    }
}

#[test]
fn an_argv_json_after_the_separator_stays_the_programs_and_dispatch_refusals_name_their_forms() {
    let s = Session::new();
    let program_owns_it = torcho(&s, &["dispatch", "/repo", "req", "--bad-option", "--", "prog", "--json"]);
    assert_eq!(program_owns_it.status.code(), Some(2), "{}", String::from_utf8_lossy(&program_owns_it.stderr));
    let text = String::from_utf8_lossy(&program_owns_it.stderr).into_owned();
    assert!(
        text.starts_with("error: unexpected argument") && !text.contains('{'),
        "a program's --json does not select torcho JSON: {text}"
    );
    let asked = torcho(&s, &["--json", "dispatch", "/repo", "req", "--bad-option", "--", "prog", "--json"]);
    assert_eq!(asked.status.code(), Some(2));
    let err: Value = serde_json::from_slice(&asked.stderr).expect("usage envelope");
    assert_eq!(err["error"]["kind"], "usage", "{err}");

    for words in [
        &["--json", "dispatch"][..],
        &["--json", "dispatch", "/repo", "req"][..],
        &["--json", "dispatch", "/repo", "--", "--json"][..],
    ] {
        let out = torcho(&s, words);
        assert_eq!(out.status.code(), Some(12), "pre-commit refusal keeps exit 12: {words:?}");
        assert!(out.stdout.is_empty(), "{words:?}");
        let err: Value = serde_json::from_slice(&out.stderr).unwrap_or_else(|error| {
            panic!("{words:?} wrote no refusal envelope ({error}): {}", String::from_utf8_lossy(&out.stderr))
        });
        assert_eq!(err["status"], "refused", "{words:?}: {err}");
        assert_eq!(err["error"]["kind"], "invalid_params", "{words:?}: {err}");
        assert_eq!(err["error"]["hint"], "see `torcho dispatch --help`", "{words:?}: {err}");
    }
}
