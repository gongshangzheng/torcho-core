use super::*;
use std::io::Write as _;

fn test_paths(root: &Path) -> Paths {
    Paths {
        socket: root.join("core.sock"),
        holder_socket: root.join("holder.sock"),
        state: root.join("state"),
        config: root.join("config.toml"),
        coordinator_token_path: root.join("token"),
    }
}

#[test]
fn cron_matches_wildcards_ranges_and_steps() {
    assert!(cron_matches("* * * * *", 31, 23, 30, 12, 4));
    assert!(cron_matches("*/5 0-2 * * *", 25, 2, 1, 1, 1));
    assert!(cron_matches("0,30 1 1,15 * 1-5", 0, 1, 15, 7, 3));
    assert!(!cron_matches("*/5 3 * * *", 25, 2, 1, 1, 1));
    assert!(!cron_matches("bad", 1, 1, 1, 1, 1));
}

#[test]
fn command_paths_reject_confinement_bypasses() {
    assert!(validate_command_paths("scripts/check.sh").is_ok());
    assert!(validate_command_paths("node scripts/check.mjs --all").is_ok());
    assert!(validate_command_paths("printf 'ok-output'; printf 'err-output' >&2").is_ok());
    for bad in [
        "/bin/sh",
        "scripts/../escape.sh",
        "other/check.sh",
        "cd .. && ls",
        "cd",
        "cd -",
        "VAR=/etc/passwd sh scripts/check.sh",
        "node scripts/check.mjs --out=/etc/passwd",
        "PATH=/evil:/bin true",
        "ls ..",
        "cat ~/secret",
        "sh -c \"cat /etc/passwd\"",
        "grep -f/etc/passwd foo",
        "cat</etc/passwd",
    ] {
        let err = validate_command_paths(bad).unwrap_err();
        assert_eq!(err.kind, KIND_SCRIPT_PATH, "expected confinement error for {bad:?}, got {err:?}");
    }
}

#[cfg(unix)]
#[test]
fn symlink_escapes_are_rejected_inside_scripts_and_auto_dir() {
    let root = crate::test_tmp().join(format!("hc-automation-symlink-{}", crate::platform::random_hex()));
    let outside = root.join("outside");
    let checkout = root.join("repo");
    let auto_dir = checkout.join("tspec/automations/demo");
    let scripts = auto_dir.join("scripts");
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::create_dir_all(&scripts).unwrap();
    let secret = outside.join("secret.sh");
    std::fs::write(&secret, "echo escaped\n").unwrap();
    std::fs::write(auto_dir.join("auto.org"), "* Demo\n").unwrap();

    let bad_script = scripts.join("escape.sh");
    std::os::unix::fs::symlink(&secret, &bad_script).unwrap();
    assert_eq!(validate_command_paths_in(&auto_dir, "sh scripts/escape.sh").unwrap_err().kind, KIND_SCRIPT_PATH);

    let bad_out = auto_dir.join("out.txt");
    std::os::unix::fs::symlink(outside.join("target.txt"), &bad_out).unwrap();
    assert_eq!(validate_command_paths_in(&auto_dir, "printf x > out.txt").unwrap_err().kind, KIND_SCRIPT_PATH);

    let bad_scripts_dir = checkout.join("tspec/automations/link-scripts");
    std::fs::create_dir_all(&bad_scripts_dir).unwrap();
    std::os::unix::fs::symlink(&outside, bad_scripts_dir.join("scripts")).unwrap();
    assert_eq!(validate_command_paths_in(&bad_scripts_dir, "sh scripts/secret.sh").unwrap_err().kind, KIND_SCRIPT_PATH);

    let symlink_auto_dir = checkout.join("tspec/automations/linked");
    std::os::unix::fs::symlink(&outside, &symlink_auto_dir).unwrap();
    let auto = LoadedAutomation {
        id: "linked".into(),
        dir: symlink_auto_dir.to_string_lossy().into_owned(),
        file_path: symlink_auto_dir.join("auto.org").to_string_lossy().into_owned(),
        relative_path: "tspec/automations/linked/auto.org".into(),
        definition: AutomationDefinition {
            definition_id: "linked".into(),
            title: "Linked".into(),
            trigger: None,
            enabled: true,
            properties: BTreeMap::new(),
            nodes: Vec::new(),
        },
    };
    assert_eq!(validate_automation_dir(&checkout, &auto).unwrap_err().kind, KIND_SCRIPT_PATH);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn command_timeout_rejects_invalid_values() {
    let node = |value: &str| AutomationNode {
        id: "n1".into(),
        title: "N".into(),
        properties: BTreeMap::from([("TIMEOUT".into(), value.into())]),
    };
    assert_eq!(command_timeout(&node("10")).unwrap(), Duration::from_secs(10));
    assert_eq!(command_timeout(&node("0")).unwrap_err().kind, KIND_INVALID);
    assert_eq!(command_timeout(&node("abc")).unwrap_err().kind, KIND_INVALID);
    assert_eq!(command_timeout(&node("999")).unwrap_err().kind, KIND_INVALID);
}

#[test]
fn bridge_enforces_timeout_and_structured_export_errors() {
    let root = crate::test_tmp().join(format!("hc-automation-bridge-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&root).unwrap();

    let slow_module = root.join("slow.mjs");
    std::fs::write(
        &slow_module,
        "export async function listAutomations() { await new Promise((r) => setTimeout(r, 5000)); return {}; }\nexport async function loadAutomation() { return {}; }\n",
    )
    .unwrap();
    let timeout_err = bridge::bridge_with_timeout(
        &slow_module.to_string_lossy(),
        "0.1.0",
        &root,
        "list",
        None,
        Duration::from_millis(150),
    )
    .unwrap_err();
    assert_eq!(timeout_err.kind, KIND_UNAVAILABLE);
    assert!(timeout_err.message.contains("timed out"), "{timeout_err:?}");

    let incomplete_module = root.join("incomplete.mjs");
    std::fs::write(&incomplete_module, "export async function listAutomations() { return {}; }\n").unwrap();
    let export_err = bridge::bridge_with_timeout(
        &incomplete_module.to_string_lossy(),
        "0.1.0",
        &root,
        "list",
        None,
        Duration::from_secs(5),
    )
    .unwrap_err();
    assert_eq!(export_err.kind, KIND_UNAVAILABLE);
    assert!(export_err.message.contains("loadAutomation"), "{export_err:?}");
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn reconciliation_releases_is_running_on_terminal_or_missing_runs() {
    let mut file = AutomationFile { format_version: 1, ..Default::default() };
    record_run(
        &mut file,
        AutomationRun {
            automation_id: "demo".into(),
            node_id: "agent".into(),
            checkout: "/repo".into(),
            trigger: "event x".into(),
            status: "running".into(),
            started_ms: 1,
            ended_ms: None,
            exit_code: None,
            timed_out: false,
            output_summary: None,
            stderr_summary: None,
            skip_reason: None,
            run_uuid: Some("run-1".into()),
            attempt: Some(1),
        },
    );
    assert!(is_running(&file, "/repo", "demo"));
    assert!(!reconcile_running_with(&mut file, |_| ObservedRunStatus::Unreachable));
    assert!(is_running(&file, "/repo", "demo"));
    assert!(reconcile_running_with(&mut file, |_| ObservedRunStatus::Terminal { status: "succeeded", detail: None }));
    assert!(!is_running(&file, "/repo", "demo"));
    assert_eq!(file.runs.values().next().unwrap().status, "succeeded");
    assert!(file.runs.values().next().unwrap().ended_ms.is_some());
}

#[test]
fn idle_tick_does_not_write_state_file() {
    let root = crate::test_tmp().join(format!("hc-automation-idle-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&root).unwrap();
    let paths = test_paths(&root);
    let result = tick(&paths, None).unwrap();
    assert_eq!(result["runs"].as_array().map(Vec::len), Some(0));
    assert!(!automation_path(&paths).exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn automation_file_round_trips_and_refuses_other_formats() {
    let root = crate::test_tmp().join(format!("hc-automation-file-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&root).unwrap();
    let paths = test_paths(&root);
    let mut file = AutomationFile { format_version: 1, ..Default::default() };
    file.checkouts.insert("/repo".into());
    save(&paths, &file).unwrap();
    assert_eq!(load(&paths).unwrap().checkouts, BTreeSet::from(["/repo".to_string()]));
    let bad = AutomationFile { format_version: 2, ..Default::default() };
    save(&paths, &bad).unwrap();
    assert_eq!(load(&paths).unwrap_err().kind, KIND_UNREADABLE);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn a_command_node_records_exit_and_bounded_output() {
    let root = crate::test_tmp().join(format!("hc-automation-command-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(root.join("scripts")).unwrap();
    let mut script = std::fs::File::create(root.join("scripts/check.sh")).unwrap();
    writeln!(script, "printf 'ok-output'; printf 'err-output' >&2").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(root.join("scripts/check.sh"), std::fs::Permissions::from_mode(0o755)).unwrap();
    }
    let auto = LoadedAutomation {
        id: "demo".into(),
        dir: root.to_string_lossy().into_owned(),
        file_path: root.join("auto.org").to_string_lossy().into_owned(),
        relative_path: "auto.org".into(),
        definition: AutomationDefinition {
            definition_id: "demo".into(),
            title: "Demo".into(),
            trigger: Some(AutomationTrigger::Event { event: "change.archived".into() }),
            enabled: true,
            properties: BTreeMap::new(),
            nodes: vec![AutomationNode {
                id: "check".into(),
                title: "Check".into(),
                properties: BTreeMap::from([
                    ("KIND".into(), "command".into()),
                    ("CMD".into(), "sh scripts/check.sh".into()),
                ]),
            }],
        },
    };
    let mut file = AutomationFile { format_version: 1, ..Default::default() };
    let token = "ab".repeat(32);
    let run = execute_command(
        &root,
        &auto.definition.nodes[0],
        &root.to_string_lossy(),
        &auto,
        "event change.archived",
        &token,
    )
    .unwrap();
    record_run(&mut file, run.clone());
    assert_eq!(run.status, "succeeded");
    assert_eq!(run.exit_code, Some(0));
    assert!(run.output_summary.as_deref().is_some_and(|text| text.contains("ok-output")));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn command_node_rejects_invalid_coordinator_token_without_executing() {
    let root = crate::test_tmp().join(format!("hc-automation-auth-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&root).unwrap();
    let marker = root.join("ran.txt");
    let auto = LoadedAutomation {
        id: "demo".into(),
        dir: root.to_string_lossy().into_owned(),
        file_path: root.join("auto.org").to_string_lossy().into_owned(),
        relative_path: "auto.org".into(),
        definition: AutomationDefinition {
            definition_id: "demo".into(),
            title: "Demo".into(),
            trigger: Some(AutomationTrigger::Event { event: "change.archived".into() }),
            enabled: true,
            properties: BTreeMap::new(),
            nodes: vec![AutomationNode {
                id: "check".into(),
                title: "Check".into(),
                properties: BTreeMap::from([
                    ("KIND".into(), "command".into()),
                    ("CMD".into(), "printf bad > ran.txt".into()),
                ]),
            }],
        },
    };
    let error = execute_command(
        &root,
        &auto.definition.nodes[0],
        &root.to_string_lossy(),
        &auto,
        "event change.archived",
        "not-a-valid-token",
    )
    .unwrap_err();
    assert_eq!(error.kind, KIND_PERMISSION_DENIED);
    assert!(!marker.exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn orphan_placeholder_transitions_to_failed_without_run_uuid() {
    let root = crate::test_tmp().join(format!("hc-automation-orphan-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&root).unwrap();
    let paths = test_paths(&root);
    let auto = LoadedAutomation {
        id: "demo".into(),
        dir: root.to_string_lossy().into_owned(),
        file_path: root.join("auto.org").to_string_lossy().into_owned(),
        relative_path: "auto.org".into(),
        definition: AutomationDefinition {
            definition_id: "demo".into(),
            title: "Demo".into(),
            trigger: Some(AutomationTrigger::Event { event: "change.archived".into() }),
            enabled: true,
            properties: BTreeMap::new(),
            nodes: Vec::new(),
        },
    };
    let mut file = AutomationFile { format_version: 1, ..Default::default() };
    record_placeholder(&mut file, "/repo", &auto, "event change.archived");
    assert!(is_running(&file, "/repo", "demo"));
    save(&paths, &file).unwrap();

    reconcile_running_state(&paths).unwrap();
    let loaded = load(&paths).unwrap();
    let run = loaded.runs.values().next().unwrap();
    assert_eq!(run.status, "failed");
    assert!(run.ended_ms.is_some());
    assert!(run.stderr_summary.as_deref().is_some_and(|text| text.contains("orphan trigger")));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn record_failed_marks_authorization_denials_as_unauthorized() {
    let mut file = AutomationFile { format_version: 1, ..Default::default() };
    let auto = LoadedAutomation {
        id: "demo".into(),
        dir: "/repo".into(),
        file_path: "/repo/auto.org".into(),
        relative_path: "auto.org".into(),
        definition: AutomationDefinition {
            definition_id: "demo".into(),
            title: "Demo".into(),
            trigger: Some(AutomationTrigger::Cron { expression: "* * * * *".into() }),
            enabled: true,
            properties: BTreeMap::new(),
            nodes: Vec::new(),
        },
    };
    let auth_err = err(KIND_PERMISSION_DENIED, "denied".into(), "supply token");
    record_failed(&mut file, "/repo", &auto, "cron * * * * *", &auth_err);
    let run = file.runs.values().next().unwrap();
    assert_eq!(run.status, "failed");
    assert_eq!(run.skip_reason.as_deref(), Some("unauthorized"));
    assert_eq!(run.stderr_summary.as_deref(), Some("denied"));
}

#[test]
fn build_batch_dispatch_params_matches_wire_contract() {
    let auto = LoadedAutomation {
        id: "nightly".into(),
        dir: "/repo/tspec/automations/nightly".into(),
        file_path: "/repo/tspec/automations/nightly/auto.org".into(),
        relative_path: "tspec/automations/nightly/auto.org".into(),
        definition: AutomationDefinition {
            definition_id: "nightly".into(),
            title: "Nightly".into(),
            trigger: Some(AutomationTrigger::Event { event: "change.archived".into() }),
            enabled: true,
            properties: BTreeMap::new(),
            nodes: Vec::new(),
        },
    };
    let node = AutomationNode {
        id: "review".into(),
        title: "Review change".into(),
        properties: BTreeMap::from([
            ("KIND".into(), "agent".into()),
            ("PROGRAM".into(), "pi --no-session".into()),
            ("ROLE".into(), "executor".into()),
        ]),
    };
    let token = "aa".repeat(32);
    let raw = build_batch_dispatch_params(
        Path::new("/repo"),
        &auto,
        &node,
        crate::orchestration::roles::WorkRole::Executor,
        "pi --no-session",
        "automation-nightly-review-req1",
        &token,
    );
    let parsed: crate::api::types::BatchDispatchParams =
        serde_json::from_value(raw.clone()).expect("must satisfy BatchDispatchParams deny_unknown_fields");
    assert_eq!(parsed.checkout, "/repo");
    assert_eq!(parsed.request_id, "automation-nightly-review-req1");
    assert_eq!(parsed.coordinator_token.as_deref(), Some(token.as_str()));
    assert_eq!(parsed.items.len(), 1);
    assert_eq!(parsed.items[0].prompt.as_deref(), Some("Review change"));
    assert_eq!(parsed.items[0].overrides.role.as_deref(), Some("executor"));
    assert_eq!(parsed.items[0].overrides.program.as_deref(), Some("pi --no-session"));
    assert_eq!(parsed.items[0].overrides.title.as_deref(), Some("Review change"));
    assert_eq!(
        parsed.items[0].task,
        Some(crate::orchestration::batch::BatchTaskIdentity::Direct {
            task_key: "automation-nightly-review".into(),
        })
    );
    assert_eq!(
        parsed.items[0].claim.as_ref().map(|c| c.scope),
        Some(crate::orchestration::run::ClaimScope::WholeRepository)
    );
}

#[test]
fn parse_batch_dispatch_run_extracts_run_uuid_and_attempt_and_rejects_failures() {
    let ok = serde_json::json!({
        "outcome": "committed",
        "items": [{
            "run_uuid": "run-abc",
            "attempt": 1,
            "state": "started",
        }]
    });
    assert_eq!(parse_batch_dispatch_run("review", &ok).unwrap(), ("run-abc".into(), 1));

    let failed = serde_json::json!({
        "outcome": "committed",
        "items": [{
            "run_uuid": "run-abc",
            "attempt": 1,
            "state": "failed",
            "reason": "spawn failed",
        }]
    });
    let err = parse_batch_dispatch_run("review", &failed).unwrap_err();
    assert_eq!(err.kind, KIND_AGENT);
    assert!(err.message.contains("spawn failed"), "{}", err.message);

    let missing_items = serde_json::json!({"outcome": "committed", "items": []});
    assert_eq!(parse_batch_dispatch_run("review", &missing_items).unwrap_err().kind, KIND_AGENT);

    let missing_run = serde_json::json!({"outcome": "committed", "items": [{"attempt": 1, "state": "started"}]});
    assert_eq!(parse_batch_dispatch_run("review", &missing_run).unwrap_err().kind, KIND_AGENT);

    let missing_attempt = serde_json::json!({"outcome": "committed", "items": [{"run_uuid": "run-abc", "state": "started"}]});
    assert_eq!(parse_batch_dispatch_run("review", &missing_attempt).unwrap_err().kind, KIND_AGENT);
}
