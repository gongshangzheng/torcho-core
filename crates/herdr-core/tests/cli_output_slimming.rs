#![cfg(unix)]

mod common;

use common::orchestration::{scratch_repo_with_tspec, session, session_stopped, start, torcho_bin};
use common::Session;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::process::Output;
use std::time::{Duration, Instant};

fn torcho(s: &Session, args: &[&str]) -> Output {
    s.program(torcho_bin()).args(args).output().expect("torcho runs")
}

fn torcho_json(s: &Session, args: &[&str]) -> Value {
    let out = torcho(s, args);
    assert!(
        out.status.success(),
        "torcho {args:?} failed ({:?}): stdout={} stderr={}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap_or_else(|error| {
        panic!(
            "torcho {args:?} bad JSON: {error}: stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        )
    })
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

fn setup(workspaces: usize) -> (Session, PathBuf, Vec<String>) {
    let s = session_stopped();
    let repo = scratch_repo_with_tspec(&s.root);
    start(&s);
    let repo_s = repo.display().to_string();
    let mut ids = Vec::new();
    for index in 0..workspaces {
        let name = format!("w{}", index + 1);
        let ws = torcho_json(
            &s,
            &["--json", "workspace", "create", &repo_s, &name, &format!("branch/{name}"), "HEAD"],
        );
        ids.push(ws["workspace_id"].as_str().expect("workspace id").to_string());
    }
    (s, repo, ids)
}

#[test]
fn torcho_graph_is_not_a_cli_verb_and_graph_list_rpc_stays() {
    let s = session();
    let repo = scratch_repo_with_tspec(&s.root);
    let reply = s.connect().call(
        1,
        "graph.list",
        json!({"checkout": repo.display().to_string(), "change": "demo"}),
    );
    let result = reply.get("result").unwrap_or_else(|| panic!("graph.list RPC stays usable: {reply}"));
    assert_eq!(result["change"], "demo", "graph.list keeps its fields: {reply}");
    assert!(result["ready"].is_number() && result["waves"].is_array(), "{reply}");

    for args in [vec!["graph", "demo"], vec!["graph", "--help"]] {
        let out = torcho(&s, &args);
        assert!(!out.status.success(), "torcho {args:?} is unknown");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("unrecognized subcommand") || stderr.contains("unexpected argument"),
            "{stderr}"
        );
    }
    let help = torcho(&s, &["--help"]);
    assert!(help.status.success());
    let text = String::from_utf8_lossy(&help.stdout);
    assert!(!text.contains("\n  graph ") && !text.contains("\n  graph\n"), "{text}");
    for legacy in ["delegate", "OpenSpec", "tspec"] {
        assert!(!text.contains(legacy), "help leaks {legacy}: {text}");
    }
}

#[test]
fn ls_default_filters_to_attention_and_all_and_filters_work() {
    let (s, repo, workspaces) = setup(2);
    let ws = workspaces[0].clone();
    let ws_other = workspaces[1].clone();
    let repo_s = repo.display().to_string();
    let sleep_cmd = json!([{
        "cmd": "echo active-line; sleep 20",
        "overrides": {"worktree_uuid": ws, "accept": "true", "title": "Active title"}
    }]);
    let active = torcho(&s, &["--json", "dispatch", &repo_s, "req-ls-active", "--items", &sleep_cmd.to_string()]);
    assert_eq!(
        active.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&active.stderr)
    );
    let active: Value = serde_json::from_slice(&active.stdout).expect("active dispatch JSON");
    let active_run = active["items"][0]["node_uuid"].as_str().expect("active node").to_string();
    let active_terminal = active["items"][0]["terminal"]
        .as_str()
        .unwrap_or_else(|| panic!("active terminal missing: {active}"))
        .to_string();

    let done_cmd = json!([{
        "cmd": "true",
        "overrides": {"worktree_uuid": ws_other, "accept": "true", "title": "Done title"}
    }]);
    let done = torcho(&s, &["--json", "dispatch", &repo_s, "req-ls-done", "--items", &done_cmd.to_string()]);
    assert_eq!(done.status.code(), Some(0));
    let done: Value = serde_json::from_slice(&done.stdout).expect("done dispatch JSON");
    let done_run = done["items"][0]["node_uuid"].as_str().expect("done node").to_string();
    wait_until("done cmd settles", 20, || {
        let out = torcho(&s, &["--json", "get", &done_run]);
        out.status.success()
            && serde_json::from_slice::<Value>(&out.stdout)
                .ok()
                .is_some_and(|value| value["state"] == "completed")
    });

    let default = torcho_json(&s, &["--json", "run", "list"]);
    let runs = default["runs"].as_array().expect("runs");
    assert_eq!(runs.len(), 1, "{default}");
    assert_eq!(runs[0]["run_id"], active_run, "{default}");
    assert_eq!(runs[0]["state"], "active", "{default}");
    let fields = runs[0].as_object().unwrap();
    assert_eq!(fields.len(), 5, "{default}");
    for key in ["handle", "run_id", "state", "type", "title"] {
        assert!(fields.contains_key(key), "compact ls field {key}: {default}");
    }
    for key in ["claim", "rounds", "terminal", "handover"] {
        assert!(!fields.contains_key(key), "full field {key} stays hidden: {default}");
    }
    assert!(runs[0]["handle"].as_str().is_some_and(|h| h.starts_with("node-")), "{default}");
    assert_eq!(runs[0]["title"], "Active title", "{default}");
    assert_eq!(default["hidden"], 1, "hidden completed run count: {default}");

    let all = torcho_json(&s, &["--json", "run", "list", "--all"]);
    let all_runs = all["runs"].as_array().expect("all runs");
    assert_eq!(all_runs.len(), 2, "all lists every state: {all}");
    assert!(all.get("hidden").is_none(), "all has no hidden count: {all}");
    assert!(all_runs.iter().any(|row| row["run_id"] == done_run && row["state"] == "completed"));

    let explicit = torcho_json(&s, &["--json", "run", "list", "--state", "completed"]);
    let explicit_runs = explicit["runs"].as_array().expect("explicit runs");
    assert_eq!(explicit_runs.len(), 1, "explicit filter is not narrowed: {explicit}");
    assert_eq!(explicit_runs[0]["run_id"], done_run, "{explicit}");

    let by_id = torcho_json(&s, &["--json", "run", "list", "--run-id", &done_run]);
    assert_eq!(by_id["runs"].as_array().unwrap().len(), 1, "{by_id}");

    let mixed = torcho(&s, &["--json", "run", "list", "--all", "--state", "completed"]);
    assert!(!mixed.status.success(), "mixing --all with a filter fails");
    let error: Value = serde_json::from_slice(&mixed.stderr).expect("mixed filter JSON error");
    assert_eq!(error["error"]["kind"], "invalid_params", "{error}");
    let _ = s.json(&["kill", "--force", &active_terminal]);
}

#[test]
fn read_defaults_bound_lines_and_width_and_overrides_lift_them() {
    let (s, repo, _) = setup(1);
    let repo_s = repo.display().to_string();
    let script = s.root.join("long-output.sh");
    std::fs::write(
        &script,
        "i=1\nwhile [ $i -le 100 ]; do echo line-$i; i=$((i+1)); done\ni=0\nwhile [ $i -lt 260 ]; do printf x; i=$((i+1)); done\necho\nsleep 15\n",
    )
    .unwrap();
    let mut conn = s.connect();
    let delegate = common::orchestration::delegate_call(
        &mut conn,
        1,
        json!({
            "checkout": repo_s,
            "direct": true,
            "task_id": "long-output",
            "title": "long output",
            "files": ["f.txt"],
            "coordinator_token": common::orchestration::COORDINATOR,
            "program": ["sh", "-c", format!("sh {}", script.display())],
        }),
    );
    let run_id = delegate["result"]["run"]["run_id"]
        .as_str()
        .unwrap_or_else(|| panic!("delegate failed: {delegate}"))
        .to_string();
    let terminal = delegate["result"]["terminal"]
        .as_str()
        .unwrap_or_else(|| panic!("delegate terminal missing: {delegate}"))
        .to_string();

    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        let read = torcho(&s, &["--json", "read", &run_id]);
        let text = serde_json::from_slice::<Value>(&read.stdout)
            .ok()
            .and_then(|value| value["text"].as_str().map(str::to_string))
            .unwrap_or_default();
        if read.status.success() && text.contains("line-100") && text.contains("xxxxxxxxxx") {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for history; run={run_id} status={:?} stdout={} stderr={}",
            read.status.code(),
            String::from_utf8_lossy(&read.stdout),
            String::from_utf8_lossy(&read.stderr)
        );
        std::thread::sleep(Duration::from_millis(120));
    }

    let default = torcho_json(&s, &["--json", "read", &run_id]);
    let text = default["text"].as_str().expect("text");
    assert!(text.contains("line-62"), "last 40 lines kept: {text}");
    assert!(text.contains("line-100"), "{text}");
    assert!(!text.contains("line-61\n"), "earlier history clipped: {text}");
    assert!(!text.contains("line-1\n"), "earlier history clipped: {text}");
    assert!(text.contains("--lines all"), "line clipping names expansion: {text}");
    assert!(text.lines().any(|line| line.chars().count() == 200 && line.ends_with('…')), "long line clipped at 200: {text}");
    assert!(text.contains("--max-width 0"), "width clipping names expansion: {text}");

    let lifted = torcho_json(&s, &["--json", "read", &run_id, "--lines", "all", "--max-width", "0"]);
    let full = lifted["text"].as_str().expect("text");
    assert!(full.contains("line-1\n"), "all lines shown: {full}");
    assert!(full.contains(&"x".repeat(260)), "full long line shown");
    assert!(!full.contains("lines clipped"), "no line clipping notice: {full}");
    assert!(!full.contains("lines clipped at"), "no width clipping notice: {full}");
    let _ = s.json(&["kill", "--force", &terminal]);
}

#[test]
fn doctor_authority_and_config_default_to_anomalies_or_one_summary() {
    let s = session();
    let doctor = torcho_json(&s, &["--json", "doctor"]);
    assert_eq!(doctor["ok"], true, "{doctor}");
    assert!(doctor["summary"].as_str().is_some_and(|line| line.starts_with("ok:") && !line.contains('\n')));
    assert!(doctor.get("barrier").is_none() && doctor.get("socket").is_none(), "compact doctor: {doctor}");
    let full = torcho_json(&s, &["--json", "doctor", "--full"]);
    assert!(full["host"].is_string() && full["barrier"]["present"] == false, "{full}");

    let barrier = full["socket"]
        .as_str()
        .map(|_| s.root.join("state/herdr-core/test/orchestration/.recovery-barrier.json"))
        .unwrap();
    std::fs::write(&barrier, b"{}\n").unwrap();
    let abnormal = torcho_json(&s, &["--json", "doctor"]);
    assert_eq!(abnormal["ok"], false, "{abnormal}");
    assert_eq!(abnormal["barrier"]["present"], true, "{abnormal}");
    std::fs::remove_file(&barrier).unwrap();

    let list = torcho_json(&s, &["--json", "authority", "list"]);
    assert_eq!(list["ok"], true, "{list}");
    assert!(list["summary"].is_string() && list.get("grants").is_none(), "compact authority list: {list}");
    let list_full = torcho_json(&s, &["--json", "authority", "list", "--full"]);
    assert!(list_full["grants"].is_array() && list_full["snapshot"].is_null(), "{list_full}");

    let snapshot = torcho_json(&s, &["--json", "authority", "snapshot", "agent:plan-1"]);
    assert_eq!(snapshot["ok"], true, "{snapshot}");
    assert!(snapshot["summary"].is_string() && snapshot.get("effective_rules").is_none(), "{snapshot}");
    let snapshot_full = torcho_json(&s, &["--json", "authority", "snapshot", "agent:plan-1", "--full"]);
    assert!(snapshot_full["snapshot"]["effective_rules"].is_array(), "{snapshot_full}");

    let mut offline = Session::new();
    offline.env.push(("PATH".into(), "/usr/bin:/bin".into()));
    let config = torcho_json(&offline, &["--json", "config", "list"]);
    assert_eq!(config["ok"], false, "missing recommended tspec is an anomaly: {config}");
    assert!(config["summary"].is_string(), "{config}");
    let anomalies = config["components"].as_array().expect("anomalous components");
    assert!(
        anomalies.iter().any(|row| row["id"] == "tspec" && row["recommended"] == true),
        "missing recommended component listed: {config}"
    );
    let config_full = torcho_json(&offline, &["--json", "config", "list", "--full"]);
    assert_eq!(config_full["components"].as_array().unwrap().len(), 4, "{config_full}");
    assert!(config_full["policy_digest"].is_string(), "{config_full}");
    let digest = torcho_json(&offline, &["--json", "config", "digest"]);
    assert!(digest["summary"].as_str().is_some_and(|line| line.contains("policy_digest:")), "{digest}");
    assert!(digest.get("slot_digests").is_none(), "compact digest: {digest}");
    let digest_full = torcho_json(&offline, &["--json", "config", "digest", "--full"]);
    assert!(digest_full["slot_digests"].is_object(), "{digest_full}");
}

fn assert_plain_error(out: &Output, code: i32, needle: &str) {
    assert_eq!(out.status.code(), Some(code), "stderr={}", String::from_utf8_lossy(&out.stderr));
    assert!(out.stdout.is_empty(), "errors never write stdout: {:?}", out.stdout);
    let stderr = std::str::from_utf8(&out.stderr).expect("utf8 stderr");
    assert!(stderr.starts_with("error: ") && stderr.contains(needle), "expected short text error, got {stderr:?}");
    assert!(stderr.lines().count() <= 2, "plain error stays within error + hint lines: {stderr:?}");
    assert!(serde_json::from_str::<Value>(stderr).is_err(), "plain error is not raw JSON: {stderr:?}");
}

fn assert_json_error(out: &Output, code: i32, kind: &str, needle: &str) {
    assert_eq!(out.status.code(), Some(code), "stderr={}", String::from_utf8_lossy(&out.stderr));
    assert!(out.stdout.is_empty(), "errors never write stdout");
    let text = std::str::from_utf8(&out.stderr).expect("utf8 stderr");
    assert_eq!(text.lines().count(), 1, "JSON error is exactly one stderr line: {text:?}");
    let value: Value = serde_json::from_str(text).expect("single JSON error object");
    assert_eq!(value["error"]["kind"], kind, "{value}");
    assert!(value["error"]["message"].as_str().is_some_and(|m| m.contains(needle)), "{value}");
}

#[test]
fn report_cli_is_absent_and_plain_errors_differ_from_json_errors() {
    let s = session_stopped();
    for args in [
        vec!["report", "r1", "preserved", "--location", "reports/r.txt"],
        vec!["report", "r1", "absent-confirmed", "--reason", "silence"],
        vec!["report", "--help"],
    ] {
        let out = torcho(&s, &args);
        assert_eq!(out.status.code(), Some(2), "report must not parse as a torcho verb: {args:?}");
        assert!(out.stdout.is_empty());
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(stderr.contains("unrecognized subcommand") || stderr.contains("unexpected argument"), "{stderr}");
    }

    assert_plain_error(&torcho(&s, &["dispatch", "--items", "[]"]), 12, "non-empty");
    let dispatch_json = torcho(&s, &["--json", "dispatch", "--items", "[]"]);
    assert_eq!(dispatch_json.status.code(), Some(12));
    let dispatch_value: Value = serde_json::from_slice(&dispatch_json.stderr).expect("dispatch --json single envelope");
    assert_eq!(dispatch_value["status"], "refused");
    assert_eq!(dispatch_value["error"]["kind"], "invalid_params");

    let harness_args = ["dispatch", "/repo", "req-bad-harness", "--task", "direct:x", "--harness", "claude"];
    assert_plain_error(&torcho(&s, &harness_args), 2, "unsupported harness");
    let mut harness_json_args = vec!["--json"];
    harness_json_args.extend_from_slice(&harness_args);
    let harness_json = torcho(&s, &harness_json_args);
    assert_eq!(harness_json.status.code(), Some(2), "stderr={}", String::from_utf8_lossy(&harness_json.stderr));
    assert!(harness_json.stdout.is_empty(), "errors never write stdout");
    let harness_text = std::str::from_utf8(&harness_json.stderr).expect("utf8 stderr");
    assert_eq!(harness_text.lines().count(), 1, "single JSON stderr line: {harness_text:?}");
    let harness_value: Value = serde_json::from_str(harness_text).expect("harness refusal JSON");
    assert_eq!(harness_value["status"], "refused", "{harness_value}");
    assert_eq!(harness_value["error"]["kind"], "unknown_harness", "{harness_value}");
    assert_eq!(harness_value["error"]["field"], "harness", "{harness_value}");
    assert!(harness_value["error"]["hint"].as_str().is_some_and(|h| h.contains("--harness codex")));

    let usage_json = torcho(&s, &["--json", "group", "create"]);
    assert_json_error(&usage_json, 2, "usage", "required");

    let group_args = ["group", "create", "--group", "g1", "--mode", "bogus", "--owner", "me"];
    assert_plain_error(&torcho(&s, &group_args), 6, "unknown group mode");
    let mut group_json_args = vec!["--json"];
    group_json_args.extend_from_slice(&group_args);
    assert_json_error(&torcho(&s, &group_json_args), 6, "invalid_params", "unknown group mode");

    let state_dir = s.root.join("state/herdr-core");
    std::fs::create_dir_all(&state_dir).expect("state parent");
    std::fs::write(state_dir.join("test"), b"not a directory").expect("block state dir");
    assert_plain_error(&torcho(&s, &["run", "list"]), 5, "cannot start core");
    let unavailable = torcho(&s, &["--json", "run", "list"]);
    assert_json_error(&unavailable, 5, "unavailable", "cannot start core");
    let unavailable_stderr = String::from_utf8_lossy(&unavailable.stderr);
    assert!(!unavailable_stderr.contains("Usage:") && !unavailable_stderr.contains("stack backtrace"));
    std::fs::remove_file(state_dir.join("test")).expect("clean block file");
}

#[test]
fn isolated_diagnostics_cover_settled_registry_and_keep_hc_and_config_list() {
    let s = session();

    let missing_batch = ["get", "--batch", "missing-cjd00002-batch"];
    assert_plain_error(&torcho(&s, &missing_batch), 3, "unknown IDs");
    let mut missing_batch_json = vec!["--json"];
    missing_batch_json.extend_from_slice(&missing_batch);
    let nf = torcho(&s, &missing_batch_json);
    assert_json_error(&nf, 3, "not_found", "unknown IDs");
    let nf_stderr = String::from_utf8_lossy(&nf.stderr);
    assert!(!nf_stderr.contains("Usage:") && !nf_stderr.contains("stack backtrace"));

    let barrier_denied = s
        .program(torcho_bin())
        .env("TORCHO_RUN_ID", "run-cjd00002")
        .args(["recover", "barrier", "clear", "--reason", "check"])
        .output()
        .expect("torcho recover barrier clear plain");
    assert_plain_error(&barrier_denied, 1, "coordinator credentials");
    let barrier_denied_json = s
        .program(torcho_bin())
        .env("TORCHO_RUN_ID", "run-cjd00002")
        .args(["--json", "recover", "barrier", "clear", "--reason", "check"])
        .output()
        .expect("torcho recover barrier clear json");
    assert_json_error(&barrier_denied_json, 1, "role_denied", "coordinator credentials");

    let hc_usage = s.cmd().args(["get", "t1", "--no-such-flag"]).output().expect("hc piped usage");
    assert_eq!(hc_usage.status.code(), Some(2));
    assert!(hc_usage.stdout.is_empty());
    let hc_err: Value = serde_json::from_slice(&hc_usage.stderr).expect("hc keeps piped JSON errors");
    assert_eq!(hc_err["error"]["kind"], "usage", "{hc_err}");

    let mut offline = Session::new();
    offline.env.push(("PATH".into(), "/usr/bin:/bin".into()));
    let piped_plain = torcho(&offline, &["config", "list"]);
    let explicit_json = torcho(&offline, &["--json", "config", "list"]);
    let expanded = torcho(&offline, &["--json", "config", "list", "--full"]);
    assert!(piped_plain.status.success() && explicit_json.status.success() && expanded.status.success());
    assert!(piped_plain.stderr.is_empty() && explicit_json.stderr.is_empty());
    let plain_val: Value = serde_json::from_slice(&piped_plain.stdout).expect("piped config list JSON");
    let json_val: Value = serde_json::from_slice(&explicit_json.stdout).expect("explicit --json config list");
    let full_val: Value = serde_json::from_slice(&expanded.stdout).expect("full config list JSON");
    assert_eq!(plain_val, json_val, "piped config list stays identical to --json");
    assert!(plain_val["summary"].is_string() && plain_val.get("policy_digest").is_none());
    assert!(full_val["policy_digest"].is_string() && expanded.stdout.len() > explicit_json.stdout.len());
}
