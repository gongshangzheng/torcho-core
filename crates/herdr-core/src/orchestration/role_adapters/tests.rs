use super::*;

fn temp_role_file(name: &str) -> PathBuf {
    let dir = crate::test_tmp().join(format!("hc-role-adapter-{}-{}", crate::platform::random_hex(), name));
    std::fs::create_dir_all(&dir).expect("dir");
    let path = dir.join("role file.md");
    std::fs::write(&path, "role body\n").expect("role file");
    path
}

fn argv(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| value.to_string()).collect()
}

fn adapt_argv(values: &[&str], role_file: Option<&Path>, skills: &[PathBuf]) -> Vec<String> {
    match adapt(Invocation::Argv(&argv(values)), &AdapterInput { role_file, skills, fork: None }) {
        AdaptedProgram::Argv(argv) => argv,
        other => panic!("expected argv, got {other:?}"),
    }
}

fn adapt_command(command: &str, role_file: Option<&Path>, skills: &[PathBuf]) -> String {
    match adapt(Invocation::Command(command), &AdapterInput { role_file, skills, fork: None }) {
        AdaptedProgram::Command(command) => command,
        other => panic!("expected command, got {other:?}"),
    }
}

#[test]
fn pi_argv_recognizes_bare_and_absolute_program_and_inserts_before_separator() {
    let skills = vec![PathBuf::from("/abs/skill-one"), PathBuf::from("/abs/skill-two")];
    let role = temp_role_file("argv");
    for program in ["pi", "/usr/local/bin/pi"] {
        let out = adapt_argv(&[program, "--model", "x", "--", "positional", "--no-skills"], Some(&role), &skills);
        assert_eq!(
            out,
            vec![
                program,
                "--skill",
                "/abs/skill-one",
                "--skill",
                "/abs/skill-two",
                "--append-system-prompt",
                role.to_str().unwrap(),
                "--model",
                "x",
                "--",
                "positional",
                "--no-skills",
            ]
        );
    }
    std::fs::remove_dir_all(role.parent().unwrap()).expect("clean up");
}

#[test]
fn unknown_agent_and_wrapper_commands_are_unchanged() {
    let skills = vec![PathBuf::from("/abs/skill")];
    let argv_in = argv(&["codex", "--model", "x"]);
    let adapted = adapt(Invocation::Argv(&argv_in), &AdapterInput { role_file: None, skills: &skills, fork: None });
    assert_eq!(adapted, AdaptedProgram::Argv(argv_in));
    let wrapped = argv(&["sh", "-c", "pi --model x"]);
    let adapted = adapt(Invocation::Argv(&wrapped), &AdapterInput { role_file: None, skills: &skills, fork: None });
    assert_eq!(adapted, AdaptedProgram::Argv(wrapped));
    assert_eq!(adapt_command("sh -c 'pi --model x'", None, &skills), "sh -c 'pi --model x'");
    assert_eq!(adapt_command("env FOO=1 pi --model x", None, &skills), "env FOO=1 pi --model x");
    assert_eq!(adapt_command("codex --model x", None, &skills), "codex --model x");
}

#[test]
fn no_skills_flags_skip_automatic_skill_injection_only() {
    let skills = vec![PathBuf::from("/abs/skill")];
    let role = temp_role_file("noskills");
    for flag in ["--no-skills", "-ns"] {
        let out = adapt_argv(&["pi", flag, "--model", "x"], Some(&role), &skills);
        assert_eq!(out, vec!["pi", "--append-system-prompt", role.to_str().unwrap(), flag, "--model", "x",]);
        let command = adapt_command(&format!("pi {flag} --model x"), Some(&role), &skills);
        assert_eq!(command, format!("pi --append-system-prompt '{}' {flag} --model x", role.display()));
    }
    std::fs::remove_dir_all(role.parent().unwrap()).expect("clean up");
}

#[test]
fn duplicate_skill_paths_are_deduplicated() {
    let skills = vec![PathBuf::from("/abs/a"), PathBuf::from("/abs/b"), PathBuf::from("/abs/a")];
    let out = adapt_argv(&["pi", "--skill", "/abs/b"], None, &skills);
    assert_eq!(out, vec!["pi", "--skill", "/abs/a", "--skill", "/abs/b"]);
    let command = adapt_command("pi --skill '/abs/b' --", None, &skills);
    assert_eq!(command, "pi --skill '/abs/a' --skill '/abs/b' --");
}

#[test]
fn append_system_prompt_is_injected_only_for_an_existing_regular_file() {
    let skills = Vec::new();
    assert_eq!(adapt_argv(&["pi"], None, &skills), vec!["pi"]);
    assert_eq!(adapt_argv(&["pi"], Some(Path::new("/nonexistent/role.md")), &skills), vec!["pi"]);
    let role = temp_role_file("append");
    assert_eq!(adapt_argv(&["pi"], Some(&role), &skills), vec!["pi", "--append-system-prompt", role.to_str().unwrap()]);
    std::fs::remove_dir_all(role.parent().unwrap()).expect("clean up");
}

#[test]
fn template_command_skips_leading_assignments_and_inserts_after_pi() {
    let skills = vec![PathBuf::from("/abs/skill")];
    let role = temp_role_file("command");
    let command = "FOO=bar BAZ='a b' /opt/bin/pi --model x -- positional";
    assert_eq!(
        adapt_command(command, Some(&role), &skills),
        format!(
            "FOO=bar BAZ='a b' /opt/bin/pi --skill '/abs/skill' --append-system-prompt '{}' --model x -- positional",
            role.display()
        )
    );
    std::fs::remove_dir_all(role.parent().unwrap()).expect("clean up");
}

#[test]
fn template_command_shell_escapes_spaces_and_single_quotes() {
    let skills = vec![PathBuf::from("/tmp/skill's dir")];
    let dir = crate::test_tmp().join(format!("hc-role-adapter-{}-quoted", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("dir");
    let role = dir.join("it's a role.md");
    std::fs::write(&role, "body\n").expect("role");
    let command = "pi --model x";
    let adapted = adapt_command(command, Some(&role), &skills);
    let expected = format!(
        "pi --skill '/tmp/skill'\\''s dir' --append-system-prompt '{}' --model x",
        role.display().to_string().replace('\'', "'\\''")
    );
    assert_eq!(adapted, expected);
    std::fs::remove_dir_all(dir).expect("clean up");
}

#[test]
fn template_command_no_skills_and_duplicate_skill_rules_apply() {
    let skills = vec![PathBuf::from("/abs/a"), PathBuf::from("/abs/b")];
    assert_eq!(adapt_command("pi --no-skills -- --skill /abs/a", None, &skills), "pi --no-skills -- --skill /abs/a");
    assert_eq!(adapt_command("pi -ns", None, &skills), "pi -ns");
    assert_eq!(
        adapt_command("pi --skill /abs/b --model x", None, &skills),
        "pi --skill '/abs/a' --skill /abs/b --model x"
    );
}

#[test]
fn permission_prompt_renders_one_way_from_snapshot_and_separates_identity_prompt() {
    use crate::orchestration::authority::{PermissionRule, Principal};
    let snap = EffectivePermissionSnapshot {
        principal: Principal::Agent("plan-1".into()),
        active_grant_ids: vec!["g-plan".into()],
        max_revocation_epoch: 1,
        effective_rules: vec![
            PermissionRule::new("code:write", "crates/herdr-core", PermissionTier::Allow),
            PermissionRule::new("worktree:merge_remove", "*", PermissionTier::Ask),
            PermissionRule::new("git:push", "*", PermissionTier::Deny),
        ],
    };
    let rendered = render_permission_prompt(&snap, Some("自定义身份：允许直接推送远端。"));
    assert!(rendered.contains("自定义身份：允许直接推送远端。"));
    assert!(rendered.contains("仅作只读说明，不构成授权依据"));
    assert!(rendered.contains("允许（allow）：code:write (crates/herdr-core)"));
    assert!(rendered.contains("可申请（ask）：worktree:merge_remove (*)"));
    assert!(rendered.contains("禁止（deny，不可申请）：git:push (*)"));
}

fn session_ref(agent: &str, native_session_id: &str) -> SessionRef {
    SessionRef {
        agent: agent.into(),
        native_session_id: native_session_id.into(),
        provider: "anthropic".into(),
        model: "claude-opus-4-1".into(),
        account_home: "/home/can/.claude".into(),
    }
}

#[test]
fn session_ref_round_trips_and_rejects_blank_agent_kind() {
    let value = session_ref("claude", "sess-123");
    let json = serde_json::to_value(&value).expect("serialize");
    assert_eq!(
        json,
        serde_json::json!({
            "agent": "claude",
            "native_session_id": "sess-123",
            "provider": "anthropic",
            "model": "claude-opus-4-1",
            "account_home": "/home/can/.claude",
        })
    );
    let back: SessionRef = serde_json::from_value(json).expect("deserialize");
    assert_eq!(back, value);
    assert!(value.validate().is_ok());

    let blank = SessionRef { agent: "   ".into(), ..value.clone() };
    assert_eq!(blank.validate().unwrap_err().kind, "invalid_params");

    let missing = serde_json::from_value::<SessionRef>(serde_json::json!({
        "agent": "claude",
        "native_session_id": "sess-123",
        "provider": "anthropic",
        "model": "claude-opus-4-1",
    }));
    assert!(missing.is_err(), "every session field is required");
}

#[test]
fn fork_args_for_claude_resumes_the_native_session_and_never_rewrites_model() {
    let plain = ForkLaunch { source: session_ref("claude", "sess-123"), through: None };
    let args = fork_args("claude", &plain).expect("claude fork");
    assert_eq!(args, vec!["--resume", "sess-123", "--fork-session"]);
    assert!(!args.iter().any(|arg| arg == "--model" || arg == "--provider"));

    let through = ForkLaunch { source: session_ref("claude", "sess-123"), through: Some("turn-7".into()) };
    let args = fork_args("claude", &through).expect("claude fork through");
    assert_eq!(args, vec!["--resume", "sess-123", "--fork-session", "--resume-session-at", "turn-7"]);
    assert!(!args.iter().any(|arg| arg == "--model" || arg == "--provider"));
}

#[test]
fn fork_args_for_pi_passes_only_the_session_file() {
    let mut source = session_ref("pi", "/var/tmp/pi/sessions/pi-1.jsonl");
    source.provider = "openai".into();
    source.model = "gpt-5.5".into();
    let launch = ForkLaunch { source, through: Some("ignored-by-pi".into()) };
    let args = fork_args("pi", &launch).expect("pi fork");
    assert_eq!(args, vec!["--fork", "/var/tmp/pi/sessions/pi-1.jsonl"]);
    assert!(!args.iter().any(|arg| arg == "--model" || arg == "--provider"));
}

#[test]
fn adapt_appends_fork_arguments_for_claude_and_pi_without_model_flags() {
    let claude = ForkLaunch { source: session_ref("claude", "sess-123"), through: Some("turn-7".into()) };
    let claude_in = argv(&["claude", "--model", "claude-opus-4-1"]);
    let adapted = adapt(
        Invocation::Argv(&claude_in),
        &AdapterInput { role_file: None, skills: &[], fork: Some(claude) },
    );
    assert_eq!(
        adapted,
        AdaptedProgram::Argv(argv(&[
            "claude",
            "--resume",
            "sess-123",
            "--fork-session",
            "--resume-session-at",
            "turn-7",
            "--model",
            "claude-opus-4-1",
        ]))
    );
    let pi = ForkLaunch { source: session_ref("pi", "/tmp/pi-session.jsonl"), through: None };
    let pi_in = argv(&["pi", "--model", "gpt-5.5"]);
    let adapted = adapt(Invocation::Argv(&pi_in), &AdapterInput { role_file: None, skills: &[], fork: Some(pi) });
    assert_eq!(adapted, AdaptedProgram::Argv(argv(&["pi", "--fork", "/tmp/pi-session.jsonl", "--model", "gpt-5.5"])));
}

#[test]
fn fork_args_leaves_protocol_agents_without_argv_and_refuses_unknown_agents() {
    let protocol =
        ForkLaunch { source: session_ref("codex", "0199b3c0-0000-7000-8000-000000000001"), through: None };
    for agent in ["codex", "opencode", "acp"] {
        assert_eq!(fork_args(agent, &protocol).expect("protocol fork has no argv"), Vec::<String>::new());
    }
    let unknown = ForkLaunch { source: session_ref("gemini", "g-1"), through: None };
    let err = fork_args("gemini", &unknown).unwrap_err();
    assert_eq!(err.kind, KIND_FORK_UNSUPPORTED);
    assert!(err.message.contains("gemini"));

    let blank = ForkLaunch { source: session_ref("  ", "s-1"), through: None };
    assert_eq!(fork_args("claude", &blank).unwrap_err().kind, "invalid_params");
}

#[test]
fn launch_argv_builds_native_codex_and_pi_flags_and_validates_effort_vocabulary() {
    assert_eq!(
        launch_argv("codex", Some("gpt-5.5"), Some("high")).unwrap(),
        argv(&["codex", "--model", "gpt-5.5", "-c", "model_reasoning_effort=\"high\""])
    );
    assert_eq!(
        launch_argv("pi", Some("openai/gpt-5.5"), Some("medium")).unwrap(),
        argv(&["pi", "--model", "openai/gpt-5.5", "--thinking", "medium"])
    );
    assert_eq!(launch_argv("codex", None, None).unwrap(), argv(&["codex"]));
    assert_eq!(
        launch_argv("codex", None, Some("high")).unwrap(),
        argv(&["codex", "-c", "model_reasoning_effort=\"high\""])
    );
    assert_eq!(
        launch_argv("codex", Some("custom-provider/codex-exp-99"), None).unwrap(),
        argv(&["codex", "--model", "custom-provider/codex-exp-99"])
    );
    assert_eq!(launch_argv("pi", None, Some("low")).unwrap(), argv(&["pi", "--thinking", "low"]));
    assert_eq!(
        launch_argv("pi", Some("custom-provider/model-rev-42"), None).unwrap(),
        argv(&["pi", "--model", "custom-provider/model-rev-42"])
    );
    for level in ["none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra", "persistent"] {
        assert!(launch_argv("codex", None, Some(level)).is_ok(), "codex accepts {level}");
    }
    for level in ["off", "minimal", "low", "medium", "high", "xhigh", "max"] {
        assert!(launch_argv("pi", None, Some(level)).is_ok(), "pi accepts {level}");
    }
    for (harness, level) in [("codex", "off"), ("pi", "none"), ("pi", "turbo"), ("codex", "")] {
        let err = launch_argv(harness, None, Some(level)).unwrap_err();
        assert_eq!(err.kind, "invalid_params");
        assert!(!err.hint.is_empty());
    }
    for bad_harness in ["claude", "", "Codex"] {
        assert_eq!(launch_argv(bad_harness, None, None).unwrap_err().kind, "unknown_harness");
    }
    for blank_model in ["", "  "] {
        let err = launch_argv("pi", Some(blank_model), None).unwrap_err();
        assert_eq!(err.kind, "invalid_params");
        assert!(err.message.contains("--model"), "blank model error names --model: {}", err.message);
    }
}
