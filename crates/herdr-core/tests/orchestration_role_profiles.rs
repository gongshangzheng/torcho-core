#![cfg(unix)]

mod common;

use common::orchestration::{
    COORDINATOR, attach_tspec_bin, delegate_call, session_stopped, start, torcho_bin, workspace_create,
};
use common::{Conn, Session, wait_until, wait_until_for};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

fn delegate_session() -> Session {
    let mut s = session_stopped();
    assert!(attach_tspec_bin(&mut s).is_some(), "tspec and working node must be available on PATH");
    start(&s);
    s
}

fn leaf_id(n: u32) -> String {
    format!("22222222-2222-4222-8222-{n:012x}")
}

fn git(repo: &Path, args: &[&str]) -> String {
    let output = Command::new("git").args(args).current_dir(repo).output().expect("git runs");
    assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn repo_with_leaf_title(s: &Session, name: &str, n: u32, title: &str) -> (PathBuf, String) {
    let repo = s.root.join(name);
    std::fs::create_dir_all(&repo).expect("repo dir");
    git(&repo, &["init", "-q", "-b", "main", "."]);
    git(&repo, &["config", "user.email", "t@t.t"]);
    git(&repo, &["config", "user.name", "t"]);
    std::fs::write(repo.join("f.txt"), "hi\n").expect("file");
    let tspec_root = repo.join(".torcho/tspec");
    let change = tspec_root.join("changes/demo");
    std::fs::create_dir_all(change.join("specs/demo")).expect("change dirs");
    std::fs::write(tspec_root.join("config.yaml"), "schema: spec-driven-org\n").expect("config");
    std::fs::write(
        change.join(".tspec.yaml"),
        "schema: spec-driven-org\nid: f63b9c75-2a5d-4e1f-876a-9b2c4d6e3f66\nslug: demo\nstate: active\ncreated: 2026-12-15\n",
    )
    .expect("yaml");
    std::fs::write(change.join("proposal.org"), "#+TITLE: Proposal\n\n* Why\n\nBecause tests need it.\n")
        .expect("proposal");
    std::fs::write(
        change.join("design.org"),
        "#+TITLE: Design\n\n* Context\nTests need a valid design artifact.\n\n* Architecture & Module Breakdown\nA single test change owns the repository fixture.\n\n* Approach\nCreate the change files and commit them in the scratch repository.\n\n* Risks & Boundaries\nOnly test fixtures are affected; no production behavior changes.\n",
    )
    .expect("design");
    std::fs::write(
        change.join("specs/demo/spec.org"),
        "#+TITLE: Spec Delta\n\n* Purpose\n\nDemo capability for tests.\n\n* ADDED Requirements\n\n** Requirement: Demo works\nThe system SHALL work.\n\n*** Scenario: It works\n- *WHEN* asked\n- *THEN* it works\n",
    )
    .expect("spec");
    let id = leaf_id(n);
    let heading = if title.is_empty() { "** TODO".to_string() } else { format!("** TODO {title}") };
    std::fs::write(
        change.join("tasks.org"),
        format!(
            "#+TITLE: Tasks\n#+STARTUP: num\n#+TSPEC_TASK_MODEL: workflow-v1\n#+TODO: TODO DOING WAITING | DONE CANCELLED ABORTED\n\n* TODO Parent\n:PROPERTIES:\n:ID: 11111111-1111-4111-8111-111111111111\n:END:\nParent.\n{heading}\n:PROPERTIES:\n:ID: {id}\n:END:\nDo leaf {n}.\n"
        ),
    )
    .expect("tasks");
    git(&repo, &["add", "."]);
    git(&repo, &["commit", "-qm", "init"]);
    (repo, id)
}

fn long_conn(s: &Session) -> Conn {
    let stream = std::os::unix::net::UnixStream::connect(s.socket()).expect("core socket");
    stream.set_read_timeout(Some(Duration::from_secs(60))).expect("read timeout");
    Conn { reader: std::io::BufReader::new(stream.try_clone().expect("clone")), writer: stream }
}

fn delegate(conn: &mut Conn, id: u64, repo: &Path, leaf: &str, role: &str, program: Value, accept: &[&str]) -> Value {
    let params = json!({
        "checkout": repo.display().to_string(),
        "change": "demo",
        "leaf_id": leaf,
        "role": role,
        "coordinator_token": COORDINATOR,
        "accept": accept,
        "program": program,
    });
    let reply = delegate_call(conn, id, params);
    reply.get("result").unwrap_or_else(|| panic!("delegate failed: {reply}")).clone()
}

fn stored_run(s: &Session, run_id: &str) -> Value {
    let file = std::fs::read(s.root.join("state/herdr-core/test/orchestration/core-state.json"))
        .expect("core-state file");
    let doc: Value = serde_json::from_slice(&file).expect("core-state json");
    doc["runs"]
        .as_object()
        .expect("runs object")
        .values()
        .find(|run| run["run_uuid"] == run_id)
        .unwrap_or_else(|| panic!("run {run_id} missing from {doc}"))
        .clone()
}

fn workspace_path(s: &Session, workspace_id: &str) -> PathBuf {
    let file = std::fs::read(s.root.join("state/herdr-core/test/orchestration/core-state.json")).expect("core-state file");
    let doc: Value = serde_json::from_slice(&file).expect("core-state json");
    PathBuf::from(doc["worktrees"][workspace_id]["path"].as_str().expect("worktree path"))
}

fn kill_and_settle(conn: &mut Conn, run_id: &str) {
    let killed = conn.call(900, "run.kill", json!({"run_id": run_id, "attempt": 1, "coordinator_token": COORDINATOR}));
    assert!(killed.get("result").is_some(), "kill failed: {killed}");
    wait_until("run leaves active after kill", || {
        let got = conn.call(901, "run.get", json!({"run_id": run_id, "attempt": 1}));
        let state = got["result"]["state"].as_str().unwrap_or_default();
        !matches!(state, "pending" | "ready" | "active" | "verifying")
    });
}

fn write_profile(s: &Session, role_word: &str, text: &str) {
    let path = s.root.join("config/torcho-core/roles").join(format!("{role_word}.md"));
    std::fs::create_dir_all(path.parent().expect("parent")).expect("role dir");
    std::fs::write(path, text).expect("role profile");
}

fn write_skill(s: &Session, name: &str) -> PathBuf {
    let dir = s.root.join(".agents/skills").join(name);
    std::fs::create_dir_all(&dir).expect("skill dir");
    std::fs::write(dir.join("SKILL.md"), format!("---\nname: {name}\n---\n")).expect("skill");
    dir
}

fn write_script(path: &Path, text: &str) {
    std::fs::create_dir_all(path.parent().expect("script parent")).expect("script dir");
    std::fs::write(path, text).expect("script");
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).expect("script executable");
}

fn env_lines() -> String {
    ["TORCHO_ROLE", "TORCHO_PERM", "TORCHO_TITLE", "TORCHO_RUN_ID", "TORCHO_SKILLS", "TORCHO_ROLE_FILE"]
        .into_iter()
        .map(|name| format!("  printf '{name}=%s\\n' \"${{{name}-__UNSET__}}\"\n"))
        .collect()
}

fn observer_script(obs: &Path, stdin_probe: bool) -> String {
    let mut text = format!(
        "#!/bin/sh\n{{\n  printf 'ARG0=%s\\n' \"$0\"\n  for a in \"$@\"; do printf 'ARG=%s\\n' \"$a\"; done\n{} }} > '{}'\n",
        env_lines(),
        obs.display()
    );
    if stdin_probe {
        let probe = obs.with_extension("stdin");
        text.push_str(&format!(
            "dd bs=1 of='{}' 2>/dev/null &\nreader=$!\nsleep 1\nkill \"$reader\" 2>/dev/null\nwait \"$reader\" 2>/dev/null\nprintf 'STDIN_HEX=%s\\n' \"$(od -An -tx1 '{}' 2>/dev/null | tr -d ' \\n')\" >> '{}'\n",
            probe.display(),
            probe.display(),
            obs.display()
        ));
    }
    text.push_str("sleep 30\n");
    text
}

fn template_script(obs: &Path, capture: &Path) -> String {
    format!(
        "#!/bin/sh\nprintf 'READY\\n'\n{{\n  printf 'ARG0=%s\\n' \"$0\"\n  for a in \"$@\"; do printf 'ARG=%s\\n' \"$a\"; done\n{} }} > '{}'\ndd bs=1 of='{}' 2>/dev/null\n",
        env_lines(),
        obs.display(),
        capture.display()
    )
}

fn write_template(s: &Session, name: &str, command: &str, body: &str) {
    let dir = s.root.join("config/herdr-core/templates");
    std::fs::create_dir_all(&dir).expect("template dir");
    std::fs::write(
        dir.join(format!("{name}.md")),
        format!("---\nname: {name}\ndescription: probe\ncommand: {command}\nready: quiet\n---\n{body}\n"),
    )
    .expect("template");
}

struct Observed {
    arg0: String,
    args: Vec<String>,
    env: BTreeMap<String, String>,
    stdin: Option<String>,
}

fn read_observed(path: &Path) -> Observed {
    let text = std::fs::read_to_string(path).expect("observed file");
    let mut observed = Observed { arg0: String::new(), args: Vec::new(), env: BTreeMap::new(), stdin: None };
    for line in text.lines() {
        if let Some(value) = line.strip_prefix("ARG0=") {
            observed.arg0 = value.to_string();
        } else if let Some(value) = line.strip_prefix("ARG=") {
            observed.args.push(value.to_string());
        } else if let Some(value) = line.strip_prefix("STDIN_HEX=") {
            observed.stdin = Some(value.to_string());
        } else if let Some((key, value)) = line.split_once('=') {
            observed.env.insert(key.to_string(), value.to_string());
        }
    }
    observed
}

fn wait_observed(path: &Path, expected_line: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match std::fs::read_to_string(path) {
            Ok(text) if text.lines().any(|line| line == expected_line) => return,
            Ok(text) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "observed file {} never carried {expected_line:?}; content:\n{text}",
                    path.display()
                );
            }
            Err(error) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "observed file {} never carried {expected_line:?}; last read error: {error}",
                    path.display()
                );
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn role_file(s: &Session, run_id: &str) -> PathBuf {
    s.root.join("state/herdr-core/test/orchestration/roles").join(format!("{run_id}.md"))
}

#[test]
fn delegate_mounts_labels_name_environment_and_role_file_outside_the_worktree() {
    let s = delegate_session();
    let mut conn = long_conn(&s);
    let (repo, leaf) = repo_with_leaf_title(&s, "repo-mount", 1, "Mount   probe leaf");
    write_skill(&s, "probe-skill");
    write_profile(&s, "architect", "---\npermission: worker\nskills: probe-skill\n---\nArchitect role body.\n");
    let obs = s.root.join("obs-mount.txt");
    let script = s.root.join("bin/probe");
    write_script(&script, &observer_script(&obs, true));
    let result = delegate(&mut conn, 10, &repo, &leaf, "architect", json!([script, "arg-one"]), &[]);
    let run_id = result["run"]["run_id"].as_str().expect("run id").to_string();
    assert_eq!(result["run"]["state"], "active", "{result}");
    wait_until("stdin probe recorded", || {
        std::fs::read_to_string(&obs).is_ok_and(|text| text.lines().any(|line| line.starts_with("STDIN_HEX=")))
    });
    let observed = read_observed(&obs);
    assert_eq!(observed.args, vec!["arg-one"]);
    assert_eq!(observed.env["TORCHO_ROLE"], "architect");
    assert_eq!(observed.env["TORCHO_PERM"], "worker");
    assert_eq!(observed.env["TORCHO_TITLE"], "Mount probe leaf");
    assert_eq!(observed.env["TORCHO_RUN_ID"], run_id);
    assert_eq!(observed.env["TORCHO_SKILLS"], "probe-skill");
    assert_eq!(
        observed.stdin.as_deref(),
        Some(""),
        "non-template programs receive no extra input; captured stdin hex: {:?}",
        observed.stdin
    );

    let terminal = conn.call(20, "terminal.get", json!({"terminal": result["terminal"]}));
    let record = &terminal["result"];
    assert_eq!(record["name"], format!("architect-{}", &run_id[..12]), "{record}");
    let labels = record["labels"].as_object().expect("labels");
    assert_eq!(labels.get("torcho.role").and_then(Value::as_str), Some("architect"), "{record}");
    assert_eq!(labels.get("torcho.perm").and_then(Value::as_str), Some("worker"), "{record}");
    assert_eq!(labels.get("torcho.title").and_then(Value::as_str), Some("Mount probe leaf"), "{record}");
    assert_eq!(labels.get("torcho.run").and_then(Value::as_str), Some(run_id.as_str()), "{record}");
    assert!(!labels.contains_key("orch.role"), "retired label present: {record}");
    assert!(!labels.contains_key("run"), "bare run label present: {record}");

    let file = role_file(&s, &run_id);
    assert_eq!(observed.env["TORCHO_ROLE_FILE"], file.display().to_string());
    let content = std::fs::read_to_string(&file).expect("role file");
    let run_line = format!("run: {run_id}");
    for needle in [
        "role: architect",
        "permission: worker",
        "title: Mount probe leaf",
        run_line.as_str(),
        "skills: probe-skill",
        "## Role contract: architect",
        "AGENTS.md is the only repository file you may write",
        "## Profile supplement",
        "Architect role body.",
        "## Report contract",
        "Conclusion:",
        "Evidence:",
        "Uncovered:",
    ] {
        assert!(content.contains(needle), "role file misses {needle:?}: {content}");
    }
    let file_mode = std::fs::metadata(&file).expect("file metadata").permissions().mode() & 0o777;
    assert_eq!(file_mode, 0o600, "role file mode");
    let dir_mode =
        std::fs::metadata(file.parent().expect("role dir")).expect("dir metadata").permissions().mode() & 0o777;
    assert_eq!(dir_mode, 0o700, "role directory mode");

    let ws = workspace_path(&s, result["workspace_id"].as_str().expect("workspace id"));
    assert!(!file.starts_with(&ws), "role file must stay outside the workspace");
    assert_eq!(git(&ws, &["status", "--short"]), "", "workspace status after mount");
    let stored = stored_run(&s, &run_id);
    assert_eq!(stored["work_role"], "architect", "{stored}");
    assert_eq!(stored["role"], "worker", "{stored}");
    kill_and_settle(&mut conn, &run_id);
    assert!(file.is_file(), "role file survives a parked run for takeover and diagnosis");
}

#[test]
fn empty_environment_values_titles_and_cleanup_are_observable() {
    let s = delegate_session();
    let mut conn = long_conn(&s);
    let obs = s.root.join("obs-title.txt");
    let script = s.root.join("bin/probe-title");
    write_script(&script, &observer_script(&obs, false));
    let raw_title = format!("  Alpha   Beta\t\x07Gamma  {}", "x".repeat(90));
    let (repo_long, leaf_long) = repo_with_leaf_title(&s, "repo-long-title", 1, &raw_title);
    let long = delegate(&mut conn, 30, &repo_long, &leaf_long, "writer", json!([script, "long"]), &[]);
    let long_id = long["run"]["run_id"].as_str().expect("run id").to_string();
    wait_observed(&obs, "ARG=long");
    let observed = read_observed(&obs);
    let expected_long = format!("Alpha Beta Gamma {}", "x".repeat(63));
    assert_eq!(observed.env["TORCHO_TITLE"], expected_long, "cleaned and truncated title");
    assert_eq!(observed.env["TORCHO_ROLE"], "writer");
    assert_eq!(observed.env["TORCHO_PERM"], "worker");
    assert_eq!(observed.env["TORCHO_SKILLS"], "", "no skills is an empty string, not unset");
    let long_role_file = role_file(&s, &long_id);
    assert_eq!(
        observed.env["TORCHO_ROLE_FILE"],
        long_role_file.display().to_string(),
        "built-in contract writes a role file even without a profile"
    );
    assert_eq!(observed.env["TORCHO_RUN_ID"], long_id);
    let long_content = std::fs::read_to_string(&long_role_file).expect("built-in role file");
    assert!(long_content.contains("## Role contract: writer"), "{long_content}");
    assert!(long_content.contains("## Report contract"), "{long_content}");
    assert!(long_content.contains("Conclusion:") && long_content.contains("Uncovered:"), "{long_content}");
    kill_and_settle(&mut conn, &long_id);

    std::fs::remove_file(&obs).expect("reset obs");
    let (repo_empty, leaf_empty) = repo_with_leaf_title(&s, "repo-empty-title", 2, "");
    let empty = delegate(&mut conn, 31, &repo_empty, &leaf_empty, "writer", json!([script, "empty"]), &[]);
    let empty_id = empty["run"]["run_id"].as_str().expect("run id").to_string();
    wait_observed(&obs, "ARG=empty");
    let observed = read_observed(&obs);
    assert_eq!(observed.env["TORCHO_TITLE"], leaf_empty, "empty leaf title falls back to leaf id");
    assert_eq!(observed.env["TORCHO_ROLE_FILE"], role_file(&s, &empty_id).display().to_string());
    let empty_content = std::fs::read_to_string(role_file(&s, &empty_id)).expect("empty-title role file");
    assert!(empty_content.contains("## Role contract: writer"), "{empty_content}");
    let terminal = conn.call(32, "terminal.get", json!({"terminal": empty["terminal"]}));
    assert_eq!(terminal["result"]["labels"]["torcho.title"], leaf_empty, "{terminal}");
    kill_and_settle(&mut conn, &empty_id);
}

#[test]
fn template_order_and_pi_adaptation_are_real() {
    let s = delegate_session();
    let mut conn = long_conn(&s);
    let skill = write_skill(&s, "probe-skill");
    let (repo, leaf) = repo_with_leaf_title(&s, "repo-template-real", 1, "Template leaf");
    write_profile(&s, "reviewer", "---\nskills: probe-skill\n---\nReviewer role body.\n");
    let obs = s.root.join("obs-template-real.txt");
    let capture = s.root.join("capture-template-real.txt");
    let pi = s.root.join("bin/pi");
    write_script(&pi, &template_script(&obs, &capture));
    write_template(&s, "role-probe-real", &format!("{} --model test", pi.display()), "Template body line.");
    let result = delegate(&mut conn, 40, &repo, &leaf, "reviewer", json!(["role-probe-real", "task text"]), &[]);
    let run_id = result["run"]["run_id"].as_str().expect("run id").to_string();
    wait_until("template capture contains the task", || {
        std::fs::read_to_string(&capture).is_ok_and(|text| text.contains("task text"))
    });
    let observed = read_observed(&obs);
    let file = role_file(&s, &run_id);
    let skill_arg = skill.display().to_string();
    let file_arg = file.display().to_string();
    assert_eq!(observed.arg0, pi.display().to_string());
    assert_eq!(
        observed.args,
        vec![
            "--skill".to_string(),
            skill_arg,
            "--append-system-prompt".to_string(),
            file_arg.clone(),
            "--model".to_string(),
            "test".to_string(),
        ]
    );
    assert_eq!(observed.env["TORCHO_ROLE"], "reviewer");
    assert_eq!(observed.env["TORCHO_PERM"], "reviewer");
    assert_eq!(observed.env["TORCHO_SKILLS"], "probe-skill");
    assert_eq!(observed.env["TORCHO_ROLE_FILE"].as_str(), file_arg.as_str());
    let captured = std::fs::read_to_string(&capture).expect("capture");
    let normalized = captured.replace("\r\n", "\n").replace('\r', "\n");
    let pointer = format!("Read {file_arg} for the role contract and expanded guidance.");
    let trimmed = normalized.trim_end();
    assert!(trimmed.starts_with("Template body line.\n\n"), "{trimmed}");
    assert!(trimmed.contains(&pointer), "{trimmed}");
    assert!(trimmed.ends_with("\n\ntask text"), "{trimmed}");
    let role_text = std::fs::read_to_string(&file_arg).expect("mounted role file");
    let expected_role = format!(
        "{}\n\n## Profile supplement\n\nReviewer role body.",
        herdr_core::orchestration::role_defaults::built_in_body(herdr_core::orchestration::roles::WorkRole::Reviewer)
    );
    assert!(role_text.trim_end().ends_with(&expected_role), "mounted role file keeps contract + supplement: {role_text}");
    assert_eq!(role_text.matches("Conclusion:").count(), 1, "one shared report contract: {role_text}");
    kill_and_settle(&mut conn, &run_id);
}

#[test]
fn pi_no_skills_deduplicates_skills_and_leaves_unknown_agents_unchanged() {
    let s = delegate_session();
    let mut conn = long_conn(&s);
    let skill = write_skill(&s, "probe-skill");
    let pi = s.root.join("bin/pi");
    let unknown = s.root.join("bin/unknown-agent");
    let obs = s.root.join("obs-adapter.txt");
    write_script(&pi, &observer_script(&obs, false));
    write_script(&unknown, &observer_script(&obs, false));
    write_profile(&s, "executor", "---\nskills: probe-skill\n---\nExecutor role body.\n");

    let (repo_one, leaf_one) = repo_with_leaf_title(&s, "repo-adapter-one", 1, "Adapter one");
    let one = delegate(&mut conn, 50, &repo_one, &leaf_one, "executor", json!([pi, "--no-skills", "x"]), &[]);
    let one_id = one["run"]["run_id"].as_str().expect("run id").to_string();
    wait_observed(&obs, "ARG=x");
    let observed = read_observed(&obs);
    let file_one = role_file(&s, &one_id);
    let agent_one = stored_run(&s, &one_id)["agent_uuid"].as_str().expect("agent uuid").to_string();
    let session_one = s.root.join("state/herdr-core/test/read-sessions").join(format!("{agent_one}.jsonl"));
    assert_eq!(
        observed.args,
        vec![
            "--append-system-prompt".to_string(),
            file_one.display().to_string(),
            "--session".to_string(),
            session_one.display().to_string(),
            "--no-skills".to_string(),
            "x".to_string(),
        ]
    );
    kill_and_settle(&mut conn, &one_id);

    std::fs::remove_file(&obs).expect("reset obs");
    let (repo_ns, leaf_ns) = repo_with_leaf_title(&s, "repo-adapter-ns", 4, "Adapter ns");
    let ns = delegate(&mut conn, 53, &repo_ns, &leaf_ns, "executor", json!([pi, "-ns", "y"]), &[]);
    let ns_id = ns["run"]["run_id"].as_str().expect("run id").to_string();
    wait_observed(&obs, "ARG=y");
    let observed = read_observed(&obs);
    assert!(!observed.args.iter().any(|arg| arg == "--skill"), "-ns skips automatic skills: {:?}", observed.args);
    assert!(observed.args.iter().any(|arg| arg == "--append-system-prompt"));
    kill_and_settle(&mut conn, &ns_id);

    std::fs::remove_file(&obs).expect("reset obs");
    let (repo_two, leaf_two) = repo_with_leaf_title(&s, "repo-adapter-two", 2, "Adapter two");
    let two = delegate(
        &mut conn,
        51,
        &repo_two,
        &leaf_two,
        "executor",
        json!([pi, "--skill", skill.display().to_string(), "--", "positional"]),
        &[],
    );
    let two_id = two["run"]["run_id"].as_str().expect("run id").to_string();
    wait_observed(&obs, "ARG=positional");
    let observed = read_observed(&obs);
    let skill_count = observed.args.iter().filter(|arg| arg.as_str() == "--skill").count();
    assert_eq!(skill_count, 1, "duplicate skill path is not injected again: {:?}", observed.args);
    assert_eq!(observed.args.last().map(String::as_str), Some("positional"));
    kill_and_settle(&mut conn, &two_id);

    std::fs::remove_file(&obs).expect("reset obs");
    let (repo_three, leaf_three) = repo_with_leaf_title(&s, "repo-adapter-three", 3, "Adapter three");
    let three =
        delegate(&mut conn, 52, &repo_three, &leaf_three, "executor", json!([unknown, "--model", "x"]), &[]);
    let three_id = three["run"]["run_id"].as_str().expect("run id").to_string();
    wait_observed(&obs, "ARG=x");
    let observed = read_observed(&obs);
    assert_eq!(observed.args, vec!["--model".to_string(), "x".to_string()], "unknown agent args stay unchanged");
    let role_file_three = role_file(&s, &three_id);
    assert_eq!(observed.env["TORCHO_ROLE_FILE"].as_str(), role_file_three.display().to_string().as_str());
    kill_and_settle(&mut conn, &three_id);
}

#[test]
fn failed_start_cleans_role_file_and_verified_run_retains_it() {
    let s = delegate_session();
    let mut conn = long_conn(&s);
    write_profile(&s, "verifier", "---\n---\nVerifier role body.\n");
    let (failed_repo, failed_leaf) = repo_with_leaf_title(&s, "repo-start-fail", 1, "Start failure");
    let failed = delegate_call(
        &mut conn,
        60,
        json!({
            "checkout": failed_repo.display().to_string(),
            "change": "demo",
            "leaf_id": failed_leaf,
            "role": "verifier",
            "coordinator_token": COORDINATOR,
            "program": ["/nonexistent-program-xyz"],
        }),
    );
    assert_eq!(failed["error"]["data"]["kind"], "spawn_failed", "{failed}");
    let listed = conn.call(61, "run.list", json!({}));
    let run = listed["result"]["runs"].as_array().expect("runs").first().expect("failed run").clone();
    assert_eq!(run["state"], "cancelled", "{run}");
    let failed_id = run["run_id"].as_str().expect("run id").to_string();
    assert!(!role_file(&s, &failed_id).exists(), "failed startup must remove the role file immediately");

    write_profile(&s, "executor", "---\n---\nExecutor role body.\n");
    let (repo, leaf) = repo_with_leaf_title(&s, "repo-close", 2, "Close lifecycle");
    let result =
        delegate(&mut conn, 62, &repo, &leaf, "executor", json!(["sh", "-c", "echo done; sleep 1"]), &["true"]);
    let run_id = result["run"]["run_id"].as_str().expect("run id").to_string();
    let file = role_file(&s, &run_id);
    assert!(file.is_file(), "role file exists during the run");
    wait_until_for("run completes", Duration::from_secs(30), || {
        let got = conn.call(63, "run.get", json!({"run_id": run_id, "attempt": 1}));
        got["result"]["state"] == "completed"
    });
    assert!(file.is_file(), "role file retained after verification");
}

#[test]
fn caller_terminal_environment_inherits_parent_without_a_parent_flag() {
    let s = delegate_session();
    let mut conn = long_conn(&s);
    let parent = conn.call(70, "terminal.run", json!({"argv": ["sh", "-c", "sleep 30"], "name": "parent-probe"}));
    let parent_address = parent["result"]["address"].as_str().expect("parent address").to_string();
    let (repo, leaf) = repo_with_leaf_title(&s, "repo-parent", 1, "Parent leaf");

    let help = s.program(torcho_bin()).args(["dispatch", "--help"]).output().expect("torcho help");
    assert!(help.status.success(), "help failed: {}", String::from_utf8_lossy(&help.stderr));
    assert!(!String::from_utf8_lossy(&help.stdout).contains("--parent"), "dispatch must not expose --parent");
    let workspace = workspace_create(&s, &repo.display().to_string(), "ws-parent", "branch/ws-parent", "HEAD");
    let workspace_id = workspace["workspace_id"].as_str().expect("workspace id").to_string();

    let out = s
        .program(torcho_bin())
        .env("HC_TERMINAL_ID", &parent_address)
        .env("HC_TERMINAL_SOCKET", s.socket())
        .args([
            "--json",
            "dispatch",
            &repo.display().to_string(),
            "req-parent",
            "--task",
            &format!("openspec:demo:{leaf}"),
            "--role",
            "executor",
            "--default-worktree",
            &workspace_id,
            "--",
            "sh",
            "-c",
            "sleep 30",
        ])
        .output()
        .expect("torcho dispatch");
    assert!(out.status.success(), "dispatch failed: {}", String::from_utf8_lossy(&out.stderr));
    let result: Value = serde_json::from_slice(&out.stdout).expect("dispatch json");
    let dispatch_terminal = result["items"][0]["terminal"].as_str().expect("dispatch terminal");
    let terminal = conn.call(71, "terminal.get", json!({"terminal": dispatch_terminal}));
    assert_eq!(terminal["result"]["parent"].as_str(), Some(parent_address.as_str()), "{terminal}");
    let _ = conn.call(72, "terminal.kill", json!({"terminal": dispatch_terminal, "force": true}));
    let _ = conn.call(73, "terminal.kill", json!({"terminal": parent_address, "force": true}));
}
