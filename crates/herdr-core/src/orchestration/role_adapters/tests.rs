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
    match adapt(Invocation::Argv(&argv(values)), &AdapterInput { role_file, skills }) {
        AdaptedProgram::Argv(argv) => argv,
        other => panic!("expected argv, got {other:?}"),
    }
}

fn adapt_command(command: &str, role_file: Option<&Path>, skills: &[PathBuf]) -> String {
    match adapt(Invocation::Command(command), &AdapterInput { role_file, skills }) {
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
    let adapted = adapt(Invocation::Argv(&argv_in), &AdapterInput { role_file: None, skills: &skills });
    assert_eq!(adapted, AdaptedProgram::Argv(argv_in));
    let wrapped = argv(&["sh", "-c", "pi --model x"]);
    let adapted = adapt(Invocation::Argv(&wrapped), &AdapterInput { role_file: None, skills: &skills });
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
