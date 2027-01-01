use super::*;
use crate::orchestration::role_defaults;

fn scratch() -> PathBuf {
    let root = crate::test_tmp().join(format!("hc-role-config-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&root).expect("scratch");
    root
}

fn roots(root: &Path, home: Option<&str>, xdg: Option<&str>) -> Roots {
    Roots {
        home: home.map(|name| root.join(name)),
        xdg_config_home: xdg.map(|name| root.join(name)),
        checkout: root.join("checkout"),
    }
}

fn write_role(root: &Path, base: &str, role: WorkRole, text: &str) -> PathBuf {
    let path = root.join(base).join("torcho-core/roles").join(format!("{}.md", role.name()));
    std::fs::create_dir_all(path.parent().expect("parent")).expect("role dir");
    std::fs::write(&path, text).expect("role file");
    path
}

fn skill_dir(root: &Path, base: &str, name: &str) -> PathBuf {
    let dir = root.join(base).join(name);
    std::fs::create_dir_all(&dir).expect("skill dir");
    std::fs::write(dir.join("SKILL.md"), "---\nname: skill\n---\n").expect("skill file");
    dir
}

#[test]
fn defaults_when_both_levels_are_absent() {
    let root = scratch();
    std::fs::create_dir_all(root.join("checkout")).expect("checkout");
    let profile = resolve(WorkRole::Architect, &roots(&root, Some("home"), Some("xdg"))).expect("defaults");
    assert_eq!(profile.permission, Role::Planner);
    assert_eq!(profile.work_role, WorkRole::Architect);
    assert!(profile.skills.is_empty());
    assert!(profile.skill_entries.is_empty());
    assert_eq!(profile.body, role_defaults::built_in_body(WorkRole::Architect));
    assert!(profile.body.contains("AGENTS.md is the only repository file you may write"));
    assert!(profile.body.contains("## Report contract"));
    assert!(profile.source.is_none());
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn user_profile_parses_permission_body_as_supplement_over_builtin_contract() {
    let root = scratch();
    std::fs::create_dir_all(root.join("checkout")).expect("checkout");
    let skill = skill_dir(&root, "checkout/.agents/skills", "review-skill");
    let path = write_role(
        &root,
        "xdg",
        WorkRole::Architect,
        "---\npermission: reviewer\nskills: review-skill\n\n---\n\n  Role body line  \n\n",
    );
    let profile = resolve(WorkRole::Architect, &roots(&root, Some("home"), Some("xdg"))).expect("profile");
    assert_eq!(profile.permission, Role::Reviewer);
    assert_eq!(profile.skills, vec![skill]);
    assert_eq!(profile.skill_entries, vec!["review-skill".to_string()]);
    let baseline = role_defaults::built_in_body(WorkRole::Architect);
    assert_eq!(profile.body, format!("{baseline}\n\n## Profile supplement\n\nRole body line"));
    assert!(profile.body.contains("AGENTS.md is the only repository file you may write"));
    assert_eq!(profile.body.matches("Conclusion:").count(), 1);
    assert_eq!(profile.source.as_deref(), Some(path.as_path()));
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn unknown_frontmatter_key_is_refused_with_an_explicit_diagnostic() {
    let root = scratch();
    std::fs::create_dir_all(root.join("checkout")).expect("checkout");
    let roots = roots(&root, Some("home"), Some("xdg"));
    for (role, key) in [(WorkRole::Architect, "permissionn"), (WorkRole::Executor, "lifecycle")] {
        write_role(&root, "xdg", role, &format!("---\n{key}: value\n---\nbody\n"));
        let err = resolve(role, &roots).expect_err("unknown key refused");
        assert_eq!(err.kind, KIND_INVALID_ROLE_PROFILE);
        assert!(err.message.contains(key), "names the key: {}", err.message);
        assert!(err.message.contains("unknown frontmatter key"), "{}", err.message);
        assert!(err.hint.contains("permission") && err.hint.contains("skills"), "{}", err.hint);
    }
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn project_profile_overrides_user_profile() {
    let root = scratch();
    let user =
        write_role(&root, "xdg", WorkRole::Executor, "---\npermission: reviewer\nskills: user-skill\n---\nuser body\n");
    let project_dir = root.join("checkout/.torcho/roles");
    std::fs::create_dir_all(&project_dir).expect("project roles");
    let project = project_dir.join("executor.md");
    std::fs::write(&project, "---\npermission: worker\n---\nproject body\n").expect("project profile");
    let profile = resolve(WorkRole::Executor, &roots(&root, Some("home"), Some("xdg"))).expect("profile");
    assert_eq!(profile.permission, Role::Worker);
    assert!(profile.body.contains("## Role contract: executor"));
    assert!(profile.body.ends_with("## Profile supplement\n\nproject body"), "{}", profile.body);
    assert!(profile.skills.is_empty());
    assert_eq!(profile.source.as_deref(), Some(project.as_path()));
    assert_ne!(profile.source.as_deref(), Some(user.as_path()));
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn xdg_unset_falls_back_to_home_config() {
    let root = scratch();
    std::fs::create_dir_all(root.join("checkout")).expect("checkout");
    write_role(&root, "home/.config", WorkRole::Writer, "---\n---\nwriter body\n");
    let profile = resolve(WorkRole::Writer, &roots(&root, Some("home"), None)).expect("profile");
    assert!(profile.body.contains("## Role contract: writer"));
    assert!(profile.body.ends_with("## Profile supplement\n\nwriter body"), "{}", profile.body);
    assert_eq!(profile.permission, Role::Worker);
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn lowering_permission_is_accepted_and_raising_is_refused() {
    let root = scratch();
    std::fs::create_dir_all(root.join("checkout")).expect("checkout");
    let roots = roots(&root, Some("home"), Some("xdg"));
    write_role(&root, "xdg", WorkRole::Reviewer, "---\npermission: worker\n---\n");
    assert_eq!(resolve(WorkRole::Reviewer, &roots).expect("lowered").permission, Role::Worker);
    for (role, permission) in [
        (WorkRole::Reviewer, "planner"),
        (WorkRole::Explorer, "planner"),
        (WorkRole::Researcher, "planner"),
        (WorkRole::Verifier, "reviewer"),
    ] {
        write_role(&root, "xdg", role, &format!("---\npermission: {permission}\n---\n"));
        let err = resolve(role, &roots).expect_err("raising is refused");
        assert_eq!(err.kind, KIND_INVALID_ROLE_PROFILE);
        assert!(err.message.contains("ceiling"), "{}", err.message);
        assert!(err.message.contains(role.name()), "names the role: {}", err.message);
    }
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn invalid_frontmatter_and_permission_are_typed_refusals() {
    let root = scratch();
    std::fs::create_dir_all(root.join("checkout")).expect("checkout");
    let roots = roots(&root, Some("home"), Some("xdg"));
    for text in [
        "no frontmatter at all\n",
        "---\npermission: planner\n",
        "---\nnot a key value line\n---\n",
        "---\npermission: boss\n---\n",
        "---\nunknown: value\n---\n",
    ] {
        write_role(&root, "xdg", WorkRole::Architect, text);
        let err = resolve(WorkRole::Architect, &roots).expect_err("invalid frontmatter refused");
        assert_eq!(err.kind, KIND_INVALID_ROLE_PROFILE, "{text:?}");
        assert!(err.message.contains("architect.md"), "names the file: {}", err.message);
    }
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn invalid_skill_entries_and_traversal_are_refused() {
    let root = scratch();
    std::fs::create_dir_all(root.join("checkout")).expect("checkout");
    let roots = roots(&root, Some("home"), Some("xdg"));
    for entry in ["bad name", "a..b", "../escape", "/tmp/../escape", "bad\u{0}name", "bad\u{7}name"] {
        write_role(&root, "xdg", WorkRole::Architect, &format!("---\nskills: {entry}\n---\n"));
        let err = resolve(WorkRole::Architect, &roots).expect_err("invalid skill entry refused");
        assert_eq!(err.kind, KIND_INVALID_ROLE_PROFILE, "{entry:?}");
        assert!(err.message.contains(entry) || err.message.contains("skill"), "{}", err.message);
    }
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn bare_skill_name_follows_the_fixed_search_order() {
    let root = scratch();
    std::fs::create_dir_all(root.join("checkout")).expect("checkout");
    let roots = roots(&root, Some("home"), Some("xdg"));
    write_role(&root, "xdg", WorkRole::Architect, "---\nskills: shared\n---\n");
    let candidates = [
        skill_dir(&root, "checkout/.agents/skills", "shared"),
        skill_dir(&root, "checkout/.pi/skills", "shared"),
        skill_dir(&root, "home/.pi/agent/skills", "shared"),
        skill_dir(&root, "home/.agents/skills", "shared"),
    ];
    for expected in &candidates {
        let profile = resolve(WorkRole::Architect, &roots).expect("skill present");
        assert_eq!(profile.skills, vec![expected.clone()]);
        std::fs::remove_dir_all(expected).expect("remove candidate");
    }
    let err = resolve(WorkRole::Architect, &roots).expect_err("missing skill refused");
    assert_eq!(err.kind, KIND_ROLE_SKILL_NOT_FOUND);
    assert!(err.message.contains("shared"), "names the entry: {}", err.message);
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn skill_directory_without_skill_md_is_skipped_for_the_next_root() {
    let root = scratch();
    std::fs::create_dir_all(root.join("checkout/.agents/skills/fallback")).expect("empty dir");
    let found = skill_dir(&root, "checkout/.pi/skills", "fallback");
    write_role(&root, "xdg", WorkRole::Architect, "---\nskills: fallback\n---\n");
    let profile = resolve(WorkRole::Architect, &roots(&root, Some("home"), Some("xdg"))).expect("profile");
    assert_eq!(profile.skills, vec![found]);
    std::fs::remove_dir_all(root).expect("clean up");
}

#[cfg(unix)]
#[test]
fn explicit_absolute_relative_and_symlink_skill_paths_resolve() {
    let root = scratch();
    let checkout = root.join("checkout");
    std::fs::create_dir_all(&checkout).expect("checkout");
    let roots = roots(&root, Some("home"), Some("xdg"));
    let abs_dir = skill_dir(&root, "abs", "abs-skill");
    let rel_dir = skill_dir(&root, "checkout/skills", "relative");
    let file_target = rel_dir.join("SKILL.md");
    let symlink_dir = skill_dir(&root, "home/.agents/skills", "linked");
    std::fs::create_dir_all(root.join("home/.pi/agent/skills")).expect("pi skills");
    std::os::unix::fs::symlink(&symlink_dir, root.join("home/.pi/agent/skills/linked")).expect("symlink");
    write_role(
        &root,
        "xdg",
        WorkRole::Architect,
        &format!("---\nskills: {}, skills/relative, skills/relative/SKILL.md, linked\n---\nbody\n", abs_dir.display()),
    );
    let profile = resolve(WorkRole::Architect, &roots).expect("explicit paths");
    assert_eq!(profile.skills, vec![abs_dir, rel_dir, file_target, root.join("home/.pi/agent/skills/linked")]);
    assert_eq!(profile.permission, Role::Planner);
    assert!(profile.body.ends_with("## Profile supplement\n\nbody"), "{}", profile.body);
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn missing_skill_md_or_wrong_file_name_is_refused() {
    let root = scratch();
    let checkout = root.join("checkout");
    std::fs::create_dir_all(checkout.join("no-md")).expect("dir");
    std::fs::create_dir_all(checkout.join("other")).expect("dir");
    std::fs::write(checkout.join("other/OTHER.md"), "x").expect("file");
    let roots = roots(&root, Some("home"), Some("xdg"));
    for (entry, needle) in [("no-md", "no-md"), ("other", "other")] {
        write_role(&root, "xdg", WorkRole::Architect, &format!("---\nskills: {entry}\n---\n"));
        let err = resolve(WorkRole::Architect, &roots).expect_err("missing SKILL.md refused");
        assert_eq!(err.kind, KIND_ROLE_SKILL_NOT_FOUND, "{entry}");
        assert!(err.message.contains(needle), "names entry: {}", err.message);
    }
    write_role(&root, "xdg", WorkRole::Architect, "---\nskills: other/OTHER.md\n---\n");
    let err = resolve(WorkRole::Architect, &roots).expect_err("wrong file name refused");
    assert_eq!(err.kind, KIND_ROLE_SKILL_NOT_FOUND);
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn role_description_rendering_includes_header_skills_and_body() {
    let profile = RoleProfile {
        work_role: WorkRole::Architect,
        permission: Role::Reviewer,
        skills: vec![PathBuf::from("/skills/a"), PathBuf::from("/skills/b")],
        skill_entries: vec!["a".into(), "b".into()],
        body: "  plan carefully  ".into(),
        source: Some(PathBuf::from("/profiles/architect.md")),
    };
    let text = render_description(&profile, "Title Here", "0123456789abcdef01234567");
    assert_eq!(
        text,
        "role: architect\npermission: reviewer\ntitle: Title Here\nrun: 0123456789abcdef01234567\nskills: a,b\n\nplan carefully\n"
    );
    let empty = RoleProfile {
        work_role: WorkRole::Verifier,
        permission: Role::Worker,
        skills: Vec::new(),
        skill_entries: Vec::new(),
        body: String::new(),
        source: None,
    };
    let rendered = render_description(&empty, "T", "r");
    assert!(rendered.contains("skills: \n\n"), "{rendered:?}");
}

#[test]
fn role_artifact_adds_on_demand_pointers_without_copying_skill_body() {
    let root = scratch();
    let skill = skill_dir(&root, "checkout/.agents/skills", "verify-skill");
    std::fs::write(skill.join("SKILL.md"), "---\nname: verify-skill\n---\nSKILL_BODY_SENTINEL\n").expect("skill");
    let source = root.join("xdg/torcho-core/roles/executor.md");
    let profile = RoleProfile {
        work_role: WorkRole::Executor,
        permission: Role::Worker,
        skills: vec![skill.clone()],
        skill_entries: vec!["verify-skill".into()],
        body: "Duty and boundary.".into(),
        source: Some(source.clone()),
    };
    let artifact = render_artifact(&profile, "Task", "run-1");
    assert!(artifact.contains("Duty and boundary."), "{artifact}");
    assert!(artifact.contains("Expand on demand:"), "{artifact}");
    assert!(artifact.contains(&format!("- role_profile: {}", source.display())), "{artifact}");
    assert!(artifact.contains(&format!("- skill: {}", skill.join("SKILL.md").display())), "{artifact}");
    assert!(!artifact.contains("SKILL_BODY_SENTINEL"), "{artifact}");
    std::fs::remove_dir_all(root).expect("clean up");
}

#[test]
fn materialize_default_config_creates_torcho_core_dirs_planner_profile_and_preserves_user_edits() {
    let root = scratch();
    std::fs::create_dir_all(root.join("checkout")).expect("checkout");
    let r = roots(&root, Some("home"), Some("xdg"));
    let profile = resolve(WorkRole::Planner, &r).expect("planner resolves");
    assert_eq!(profile.permission, Role::Planner);
    assert_eq!(profile.skill_entries, vec!["verification-rules".to_string()]);
    assert_eq!(profile.skills, vec![root.join("home/.agents/skills/verification-rules")]);
    assert!(root.join("xdg/torcho-core/templates").is_dir());
    assert!(root.join("xdg/torcho-core/roles/planner.md").is_file());
    assert_eq!(
        std::fs::read_to_string(root.join("xdg/torcho-core/roles/planner.md")).unwrap(),
        BUILTIN_PLANNER_PROFILE
    );
    assert_eq!(
        profile.source.as_deref(),
        Some(root.join("xdg/torcho-core/roles/planner.md").as_path())
    );

    let custom = "---\npermission: reviewer\n---\ncustom user planner\n";
    let planner_file = root.join("xdg/torcho-core/roles/planner.md");
    std::fs::write(&planner_file, custom).expect("custom user profile");
    let custom_skill = root.join("home/.agents/skills/verification-rules/SKILL.md");
    std::fs::write(&custom_skill, "---\nname: verification-rules\n---\ncustom skill\n").expect("custom skill");
    let reloaded = resolve(WorkRole::Planner, &r).expect("custom planner resolves");
    assert_eq!(reloaded.permission, Role::Reviewer);
    assert_eq!(std::fs::read_to_string(&planner_file).unwrap(), custom);
    assert!(std::fs::read_to_string(&custom_skill).unwrap().contains("custom skill"));

    std::fs::write(&planner_file, "---\nunknown: 1\n---\n").expect("bad frontmatter");
    let err = resolve(WorkRole::Planner, &r).expect_err("invalid frontmatter fails closed");
    assert_eq!(err.kind, KIND_INVALID_ROLE_PROFILE);

    let no_home_root = scratch();
    std::fs::create_dir_all(no_home_root.join("checkout")).expect("checkout");
    let err = resolve(WorkRole::Planner, &roots(&no_home_root, None, Some("xdg")))
        .expect_err("missing verification-rules skill fails closed without HOME");
    assert_eq!(err.kind, KIND_ROLE_SKILL_NOT_FOUND);
    std::fs::remove_dir_all(root).expect("clean up");
    std::fs::remove_dir_all(no_home_root).expect("clean up");
}
