#![cfg(unix)]
//! automation-v1 end to end over the real tspec module bridge and the torcho CLI.

mod common;

use common::orchestration::{
    attach_tspec_bin, session_stopped, session_stopped_without_coordinator, start, torcho_bin, write_token_file,
};
use serde_json::Value;

fn torcho(s: &common::Session, args: &[&str]) -> std::process::Output {
    s.program(torcho_bin()).args(args).output().expect("torcho runs")
}

fn torcho_json(s: &common::Session, args: &[&str]) -> Value {
    let out = torcho(s, args);
    assert!(out.status.success(), "torcho {args:?}: {}", String::from_utf8_lossy(&out.stderr));
    serde_json::from_slice(&out.stdout).expect("json")
}

fn write(path: &std::path::Path, body: &str) {
    std::fs::create_dir_all(path.parent().expect("parent")).expect("parent dir");
    std::fs::write(path, body).expect("write file");
}

fn auto_org(trigger: &str, enabled: bool, nodes: &str) -> String {
    format!(
        "#+TITLE: Nightly check\n\n* Nightly check\n:PROPERTIES:\n:ID: nightly-check\n:TRIGGER: {trigger}\n:ENABLED: {enabled}\n:END:\n{nodes}\n"
    )
}

fn repo_with_automations(s: &common::Session, root: &str, automations: &[(&str, &str, &str)]) -> std::path::PathBuf {
    let _ = s;
    let repo = s.root.join(root);
    std::fs::create_dir_all(repo.join("tspec/automations")).expect("automations dir");
    for (dir, trigger, nodes) in automations {
        let dir_path = repo.join("tspec/automations").join(dir);
        std::fs::create_dir_all(dir_path.join("scripts")).expect("automation dir");
        write(&dir_path.join("auto.org"), &auto_org(trigger, true, nodes));
    }
    repo
}

fn git(dir: &std::path::Path, args: &[&str]) {
    let status = std::process::Command::new("git").args(args).current_dir(dir).status().expect("git");
    assert!(status.success(), "git {args:?}");
}

#[test]
fn list_and_show_read_automations_through_the_tspec_module() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    start(&s);
    let repo = repo_with_automations(
        &s,
        "repo-list",
        &[(
            "nightly-check",
            "cron 0 2 * * *",
            "** Check\n:PROPERTIES:\n:ID: check\n:KIND: command\n:CMD: true\n:END:\n",
        )],
    );
    let repo_s = std::fs::canonicalize(&repo).expect("canonical repo").display().to_string();
    let listed = torcho_json(&s, &["--json", "automation", "list", "--checkout", &repo_s]);
    assert_eq!(listed["checkout"], repo_s, "{listed}");
    let ids: Vec<&str> =
        listed["automations"].as_array().expect("automations").iter().map(|a| a["id"].as_str().unwrap_or("")).collect();
    assert_eq!(ids, ["nightly-check"]);
    let auto = &listed["automations"][0];
    assert_eq!(auto["trigger"], "cron 0 2 * * *");
    assert_eq!(auto["enabled"], true);
    assert_eq!(auto["nodes"][0]["kind"], "command");

    let shown = torcho_json(&s, &["--json", "automation", "show", "--checkout", &repo_s, "nightly-check"]);
    assert_eq!(shown["trigger"], "cron 0 2 * * *");
    assert!(shown["file"].as_str().is_some_and(|file| file.ends_with("auto.org")), "{shown}");
}

#[test]
fn emit_runs_command_nodes_and_dedupes_by_payload() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    start(&s);
    let repo = repo_with_automations(
        &s,
        "repo-emit",
        &[(
            "on-archive",
            "event change.archived",
            "** Log\n:PROPERTIES:\n:ID: archive-log\n:KIND: command\n:CMD: printf archived > archived.txt\n:END:\n",
        )],
    );
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);

    let first = torcho_json(
        &s,
        &[
            "--json",
            "automation",
            "emit",
            "--checkout",
            &repo.display().to_string(),
            "change.archived",
            "--payload",
            "demo-1",
        ],
    );
    assert_eq!(first["duplicate"], false, "{first}");
    assert_eq!(first["matched"], true, "{first}");
    let runs = first["runs"].as_array().expect("runs");
    assert_eq!(runs.len(), 1, "{first}");
    assert_eq!(runs[0]["status"], "succeeded", "{first}");
    assert_eq!(runs[0]["exit_code"], 0, "{first}");
    assert_eq!(runs[0]["node_id"], "archive-log", "{first}");
    assert!(runs[0]["output_summary"].as_str().is_some_and(|text| text.len() <= 64 * 1024), "{first}");
    assert!(
        std::fs::read_to_string(repo.join("tspec/automations/on-archive/archived.txt")).is_ok(),
        "the command ran inside the automation directory"
    );

    let again = torcho_json(
        &s,
        &[
            "--json",
            "automation",
            "emit",
            "--checkout",
            &repo.display().to_string(),
            "change.archived",
            "--payload",
            "demo-1",
        ],
    );
    assert_eq!(again["duplicate"], true, "{again}");
    assert!(again["runs"].as_array().is_none_or(Vec::is_empty), "{again}");

    let shown =
        torcho_json(&s, &["--json", "automation", "show", "--checkout", &repo.display().to_string(), "on-archive"]);
    assert_eq!(shown["runs"].as_array().map(Vec::len), Some(1), "{shown}");
    let state = s.root.join("state/herdr-core/test/orchestration/automation.json");
    let doc: Value = serde_json::from_slice(&std::fs::read(&state).expect("automation.json")).expect("json");
    assert_eq!(doc["format_version"], 1, "{doc}");
    assert_eq!(doc["runs"].as_object().map(|runs| runs.len()), Some(1), "{doc}");
}

#[test]
fn disabled_automations_record_a_skip_reason() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    start(&s);
    let repo = repo_with_automations(
        &s,
        "repo-disabled",
        &[(
            "off",
            "event change.archived",
            "** Log\n:PROPERTIES:\n:ID: disabled-log\n:KIND: command\n:CMD: touch should-not-exist\n:END:\n",
        )],
    );
    let path = repo.join("tspec/automations/off/auto.org");
    let body = std::fs::read_to_string(&path).expect("auto.org").replace(":ENABLED: true", ":ENABLED: false");
    write(&path, &body);
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);

    let emitted = torcho_json(
        &s,
        &["--json", "automation", "emit", "--checkout", &repo.display().to_string(), "change.archived"],
    );
    assert_eq!(emitted["duplicate"], false, "{emitted}");
    let shown = torcho_json(&s, &["--json", "automation", "show", "--checkout", &repo.display().to_string(), "off"]);
    let runs = shown["runs"].as_array().expect("runs");
    assert_eq!(runs.len(), 1, "{shown}");
    assert_eq!(runs[0]["status"], "skipped", "{shown}");
    assert_eq!(runs[0]["skip_reason"], "disabled", "{shown}");
    assert!(!repo.join("tspec/automations/off/should-not-exist").exists());
}

#[test]
fn command_nodes_reject_paths_outside_scripts() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    start(&s);
    let repo = repo_with_automations(
        &s,
        "repo-escape",
        &[(
            "escape",
            "event change.archived",
            "** Escape\n:PROPERTIES:\n:ID: escape-command\n:KIND: command\n:CMD: sh ../escape.sh\n:END:\n",
        )],
    );
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);
    let out =
        torcho(&s, &["--json", "automation", "emit", "--checkout", &repo.display().to_string(), "change.archived"]);
    assert_eq!(
        out.status.code(),
        Some(15),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("automation_script_path"), "{stderr}");
}

#[test]
fn emit_reports_matched_false_when_no_automation_matches() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    start(&s);
    let repo = repo_with_automations(
        &s,
        "repo-unmatched",
        &[(
            "only-other",
            "event change.other",
            "** Check\n:PROPERTIES:\n:ID: other-command\n:KIND: command\n:CMD: true\n:END:\n",
        )],
    );
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);
    let emitted = torcho_json(
        &s,
        &["--json", "automation", "emit", "--checkout", &repo.display().to_string(), "change.archived"],
    );
    assert_eq!(emitted["duplicate"], false, "{emitted}");
    assert_eq!(emitted["matched"], false, "{emitted}");
    assert!(emitted["runs"].as_array().is_none_or(Vec::is_empty), "{emitted}");
}

#[test]
fn command_nodes_reject_cd_env_assignment_and_symlink_escapes() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    start(&s);
    let outside = s.root.join("outside.sh");
    write(&outside, "echo escaped\n");
    let repo = repo_with_automations(
        &s,
        "repo-bypass",
        &[
            (
                "cd-escape",
                "event test.cd",
                "** Escape\n:PROPERTIES:\n:ID: cd-cmd\n:KIND: command\n:CMD: cd .. && ls\n:END:\n",
            ),
            (
                "env-escape",
                "event test.env",
                "** Escape\n:PROPERTIES:\n:ID: env-cmd\n:KIND: command\n:CMD: VAR=/etc/passwd true\n:END:\n",
            ),
            (
                "symlink-escape",
                "event test.symlink",
                "** Escape\n:PROPERTIES:\n:ID: sym-cmd\n:KIND: command\n:CMD: sh scripts/link.sh\n:END:\n",
            ),
        ],
    );
    std::os::unix::fs::symlink(&outside, repo.join("tspec/automations/symlink-escape/scripts/link.sh"))
        .expect("symlink");
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);
    for event in ["test.cd", "test.env", "test.symlink"] {
        let out = torcho(&s, &["--json", "automation", "emit", "--checkout", &repo.display().to_string(), event]);
        assert_eq!(
            out.status.code(),
            Some(15),
            "event={event} stdout={} stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}

#[test]
fn tick_registers_a_checkout_and_visits_it_on_later_ticks() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    start(&s);
    let repo = repo_with_automations(
        &s,
        "repo-tick",
        &[(
            "quiet",
            "event change.never",
            "** Quiet\n:PROPERTIES:\n:ID: quiet-command\n:KIND: command\n:CMD: true\n:END:\n",
        )],
    );
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);
    let registered = torcho_json(&s, &["--json", "automation", "register", "--checkout", &repo.display().to_string()]);
    assert_eq!(registered["registered"], true, "{registered}");
    let ticked = torcho_json(&s, &["--json", "automation", "tick"]);
    assert!(ticked["checkouts"].as_array().is_some_and(|c| c.len() == 1), "{ticked}");
    assert!(ticked["issues"].as_array().is_none_or(Vec::is_empty), "{ticked}");
}

#[test]
fn an_invalid_definition_reports_path_and_line() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    start(&s);
    let repo = repo_with_automations(&s, "repo-invalid", &[]);
    let dir = repo.join("tspec/automations/broken");
    std::fs::create_dir_all(&dir).expect("dir");
    write(&dir.join("auto.org"), "* Broken\n:PROPERTIES:\n:TRIGGER: every day\n:ENABLED: true\n:END:\n");
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);
    let out = torcho(&s, &["--json", "automation", "list", "--checkout", &repo.display().to_string()]);
    let listed: Value = serde_json::from_slice(&out.stdout).expect("json");
    assert!(listed["issues"].as_array().is_some_and(|issues| !issues.is_empty()), "{listed}");
    let shown = torcho(&s, &["--json", "automation", "show", "--checkout", &repo.display().to_string(), "broken"]);
    assert_eq!(shown.status.code(), Some(1), "{}", String::from_utf8_lossy(&shown.stderr));
    let stderr = String::from_utf8_lossy(&shown.stderr);
    assert!(stderr.contains("auto.org") && stderr.contains(':'), "names path and line: {stderr}");
}

#[test]
fn cron_trigger_fires_and_records_last_cron_dedup() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    start(&s);
    let repo = repo_with_automations(
        &s,
        "repo-cron",
        &[(
            "every-minute",
            "cron * * * * *",
            "** Tick\n:PROPERTIES:\n:ID: tick-cmd\n:KIND: command\n:CMD: printf fired > fired.txt\n:END:\n",
        )],
    );
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);
    let repo_s = std::fs::canonicalize(&repo).expect("canonical repo").display().to_string();

    let minute_before = chrono_minute();
    let first = torcho_json(&s, &["--json", "automation", "tick", "--checkout", &repo_s]);
    let minute_after = chrono_minute();
    let runs = first["runs"].as_array().expect("runs");
    assert_eq!(runs.len(), 1, "{first}");
    assert_eq!(runs[0]["status"], "succeeded", "{first}");
    assert_eq!(runs[0]["trigger"], "cron * * * * *", "{first}");
    assert_eq!(
        std::fs::read_to_string(repo.join("tspec/automations/every-minute/fired.txt")).expect("fired.txt"),
        "fired"
    );

    let state = s.root.join("state/herdr-core/test/orchestration/automation.json");
    let doc: Value = serde_json::from_slice(&std::fs::read(&state).expect("automation.json")).expect("json");
    let key = format!("{repo_s}|every-minute");
    assert!(doc["last_cron"].get(&key).is_some(), "expected last_cron entry for {key}: {doc}");

    if minute_before == minute_after && chrono_minute() == minute_before {
        let second = torcho_json(&s, &["--json", "automation", "tick", "--checkout", &repo_s]);
        assert!(second["runs"].as_array().is_none_or(Vec::is_empty), "duplicate cron tick ran twice: {second}");
    }
}

fn chrono_minute() -> String {
    let out = std::process::Command::new("date").args(["-u", "+%Y-%m-%dT%H:%MZ"]).output().expect("date");
    assert!(out.status.success());
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[test]
fn unauthorized_event_trigger_fails_without_side_effects_and_preserves_dedup() {
    let mut s = session_stopped_without_coordinator();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    let repo = repo_with_automations(
        &s,
        "repo-unauth-event",
        &[(
            "guarded",
            "event change.archived",
            "** Write\n:PROPERTIES:\n:ID: guarded-cmd\n:KIND: command\n:CMD: printf bad > side-effect.txt\n:END:\n",
        )],
    );
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);
    let repo_s = std::fs::canonicalize(&repo).expect("canonical repo").display().to_string();

    let out =
        torcho(&s, &["--json", "automation", "emit", "--checkout", &repo_s, "change.archived", "--payload", "p1"]);
    assert!(
        !out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("permission_denied"), "{stderr}");
    assert!(
        !repo.join("tspec/automations/guarded/side-effect.txt").exists(),
        "unauthorized command created side effect"
    );

    let shown = torcho_json(&s, &["--json", "automation", "show", "--checkout", &repo_s, "guarded"]);
    let runs = shown["runs"].as_array().expect("runs");
    assert_eq!(runs.len(), 1, "{shown}");
    assert_eq!(runs[0]["status"], "failed", "{shown}");
    assert_eq!(runs[0]["skip_reason"], "unauthorized", "{shown}");

    let again =
        torcho_json(&s, &["--json", "automation", "emit", "--checkout", &repo_s, "change.archived", "--payload", "p1"]);
    assert_eq!(again["duplicate"], true, "{again}");
}

#[test]
fn unauthorized_cron_trigger_records_failed_run_without_side_effects() {
    let mut s = session_stopped_without_coordinator();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    let expected = "aa".repeat(32);
    write_token_file(&s, format!("{expected}\n").as_bytes(), 0o600);
    s.env.push(("TORCHO_COORDINATOR_TOKEN".into(), "bb".repeat(32)));
    let repo = repo_with_automations(
        &s,
        "repo-unauth-cron",
        &[(
            "guarded-cron",
            "cron * * * * *",
            "** Write\n:PROPERTIES:\n:ID: guarded-cron-cmd\n:KIND: command\n:CMD: printf bad > side-effect.txt\n:END:\n",
        )],
    );
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);
    let repo_s = std::fs::canonicalize(&repo).expect("canonical repo").display().to_string();

    let ticked = torcho_json(&s, &["--json", "automation", "tick", "--checkout", &repo_s]);
    assert!(ticked["runs"].as_array().is_none_or(Vec::is_empty), "{ticked}");
    let issues = ticked["issues"].as_array().expect("issues");
    assert!(issues.iter().any(|issue| issue["kind"] == "permission_denied"), "{ticked}");
    assert!(
        !repo.join("tspec/automations/guarded-cron/side-effect.txt").exists(),
        "unauthorized cron created side effect"
    );

    let shown = torcho_json(&s, &["--json", "automation", "show", "--checkout", &repo_s, "guarded-cron"]);
    let runs = shown["runs"].as_array().expect("runs");
    assert_eq!(runs.len(), 1, "{shown}");
    assert_eq!(runs[0]["status"], "failed", "{shown}");
    assert_eq!(runs[0]["skip_reason"], "unauthorized", "{shown}");
}

#[test]
fn unauthorized_agent_trigger_records_failed_run_and_preserves_dedup() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    start(&s);
    let repo = repo_with_automations(
        &s,
        "repo-unauth-agent",
        &[(
            "agent-job",
            "event change.archived",
            "** Agent\n:PROPERTIES:\n:ID: agent-node\n:KIND: agent\n:PROGRAM: true\n:ROLE: executor\n:END:\n",
        )],
    );
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);
    let repo_s = std::fs::canonicalize(&repo).expect("canonical repo").display().to_string();

    let wrong = "ff".repeat(32);
    let out = s
        .program(torcho_bin())
        .env("TORCHO_COORDINATOR_TOKEN", &wrong)
        .args(["--json", "automation", "emit", "--checkout", &repo_s, "change.archived", "--payload", "agent-p1"])
        .output()
        .expect("torcho runs");
    assert!(
        !out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("permission_denied"), "{stderr}");

    let shown = torcho_json(&s, &["--json", "automation", "show", "--checkout", &repo_s, "agent-job"]);
    let runs = shown["runs"].as_array().expect("runs");
    assert_eq!(runs.len(), 1, "{shown}");
    assert_eq!(runs[0]["status"], "failed", "{shown}");
    assert_eq!(runs[0]["skip_reason"], "unauthorized", "{shown}");

    let again = torcho_json(
        &s,
        &["--json", "automation", "emit", "--checkout", &repo_s, "change.archived", "--payload", "agent-p1"],
    );
    assert_eq!(again["duplicate"], true, "dedup key must survive agent auth failure: {again}");
}

#[test]
fn orphan_trigger_recovers_as_failed_without_replaying() {
    use sha2::{Digest, Sha256};

    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    let repo = repo_with_automations(
        &s,
        "repo-orphan",
        &[(
            "recover-me",
            "event change.archived",
            "** Run\n:PROPERTIES:\n:ID: run-cmd\n:KIND: command\n:CMD: printf replayed > replayed.txt\n:END:\n",
        )],
    );
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);
    let repo_s = std::fs::canonicalize(&repo).expect("canonical repo").display().to_string();

    let payload_digest: String = Sha256::digest(b"orphan-1").iter().map(|b| format!("{b:02x}")).collect();
    let event_key = format!("{repo_s}|change.archived|{payload_digest}");
    let run_key = format!("{repo_s}|recover-me|*");
    let state_path = s.root.join("state/herdr-core/test/orchestration/automation.json");
    write(
        &state_path,
        &serde_json::to_string_pretty(&serde_json::json!({
            "format_version": 1,
            "checkouts": [repo_s],
            "last_cron": {},
            "events": { event_key: 1 },
            "runs": {
                run_key: {
                    "automation_id": "recover-me",
                    "node_id": "*",
                    "checkout": repo_s,
                    "trigger": "event change.archived",
                    "status": "running",
                    "started_ms": 1,
                    "timed_out": false
                }
            }
        }))
        .expect("encode"),
    );

    let reemitted = torcho_json(
        &s,
        &["--json", "automation", "emit", "--checkout", &repo_s, "change.archived", "--payload", "orphan-1"],
    );
    assert_eq!(reemitted["duplicate"], true, "{reemitted}");
    assert!(!repo.join("tspec/automations/recover-me/replayed.txt").exists(), "orphan trigger must not replay");

    let shown = torcho_json(&s, &["--json", "automation", "show", "--checkout", &repo_s, "recover-me"]);
    let runs = shown["runs"].as_array().expect("runs");
    assert_eq!(runs.len(), 1, "{shown}");
    assert_eq!(runs[0]["status"], "failed", "{shown}");
    assert!(runs[0]["ended_ms"].is_number(), "{shown}");
    assert!(runs[0]["stderr_summary"].as_str().is_some_and(|text| text.contains("orphan trigger")), "{shown}");
}

#[test]
fn unsupported_manual_and_file_triggers_cannot_fire() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    start(&s);
    let repo = repo_with_automations(
        &s,
        "repo-unsupported-triggers",
        &[
            (
                "manual-job",
                "manual",
                "** Run\n:PROPERTIES:\n:ID: manual-cmd\n:KIND: command\n:CMD: printf bad > manual.txt\n:END:\n",
            ),
            (
                "file-job",
                "file watch src/",
                "** Run\n:PROPERTIES:\n:ID: file-cmd\n:KIND: command\n:CMD: printf bad > file.txt\n:END:\n",
            ),
        ],
    );
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);
    let repo_s = std::fs::canonicalize(&repo).expect("canonical repo").display().to_string();

    let listed = torcho_json(&s, &["--json", "automation", "list", "--checkout", &repo_s]);
    assert!(listed["automations"].as_array().is_none_or(Vec::is_empty), "{listed}");
    assert_eq!(listed["issues"].as_array().map(Vec::len), Some(2), "{listed}");

    let ticked = torcho_json(&s, &["--json", "automation", "tick", "--checkout", &repo_s]);
    assert!(ticked["runs"].as_array().is_none_or(Vec::is_empty), "{ticked}");
    let emitted = torcho_json(&s, &["--json", "automation", "emit", "--checkout", &repo_s, "manual"]);
    assert_eq!(emitted["matched"], false, "{emitted}");
    assert!(emitted["runs"].as_array().is_none_or(Vec::is_empty), "{emitted}");
    assert!(!repo.join("tspec/automations/manual-job/manual.txt").exists());
    assert!(!repo.join("tspec/automations/file-job/file.txt").exists());
}

#[test]
fn restart_does_not_duplicate_event_firing() {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and node are required");
    start(&s);
    let repo = repo_with_automations(
        &s,
        "repo-restart-dedup",
        &[(
            "once-job",
            "event change.archived",
            "** Count\n:PROPERTIES:\n:ID: count-cmd\n:KIND: command\n:CMD: printf x >> count.txt\n:END:\n",
        )],
    );
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["-c", "user.name=t", "-c", "user.email=t@t.t", "commit", "--allow-empty", "-qm", "init"]);
    let repo_s = std::fs::canonicalize(&repo).expect("canonical repo").display().to_string();

    let first = torcho_json(
        &s,
        &["--json", "automation", "emit", "--checkout", &repo_s, "change.archived", "--payload", "restart-p1"],
    );
    assert_eq!(first["duplicate"], false, "{first}");
    assert_eq!(first["runs"].as_array().map(Vec::len), Some(1), "{first}");

    s.json(&["server", "stop"]);
    start(&s);

    let after = torcho_json(
        &s,
        &["--json", "automation", "emit", "--checkout", &repo_s, "change.archived", "--payload", "restart-p1"],
    );
    assert_eq!(after["duplicate"], true, "{after}");
    assert!(after["runs"].as_array().is_none_or(Vec::is_empty), "{after}");
    assert_eq!(
        std::fs::read_to_string(repo.join("tspec/automations/once-job/count.txt")).expect("count.txt"),
        "x",
        "restart must not run the event automation a second time"
    );
}
