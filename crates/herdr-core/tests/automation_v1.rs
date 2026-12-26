#![cfg(unix)]
//! automation-v1 end to end over the real tspec module bridge and the torcho CLI.

mod common;

use common::orchestration::{attach_tspec_bin, session_stopped, start, torcho_bin};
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
