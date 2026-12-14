// The installable skill is the repo's stub; it points agents to `hc --skill`.
#[test]
fn the_installable_stub_is_a_valid_skill() {
    let stub = include_str!("../../../skills/herdr-core/SKILL.md");
    let mut lines = stub.lines();
    assert_eq!(lines.next(), Some("---"));
    assert_eq!(lines.next(), Some("name: herdr-core"));
    let description = lines.next().unwrap().strip_prefix("description: ").unwrap();
    let description: String = serde_json::from_str(description).expect("quoted YAML description");
    assert!(!description.is_empty() && description.chars().count() < 1024);
    assert_eq!(lines.next(), Some("---"));
    assert!(stub.contains("hc --skill"), "the stub points to the manual");
}

#[test]
fn the_torcho_stub_is_a_valid_skill_pointing_to_torcho_skill() {
    let stub = include_str!("../../../skills/torcho/SKILL.md");
    let mut lines = stub.lines();
    assert_eq!(lines.next(), Some("---"));
    assert_eq!(lines.next(), Some("name: torcho"));
    let description = lines.next().unwrap().strip_prefix("description: ").unwrap();
    let description: String = serde_json::from_str(description).expect("quoted YAML description");
    assert!(!description.is_empty() && description.chars().count() < 1024);
    assert_eq!(lines.next(), Some("---"));
    assert!(stub.contains("torcho --skill"), "the stub points to its own manual");
    assert!(stub.contains("hc --skill"), "the stub points terminal work to hc");
    assert!(!stub.contains("torcho --help"), "the stub must not duplicate the manual");
}

#[test]
fn the_two_manuals_split_with_one_cross_reference_line_each() {
    let terminal = include_str!("../src/skill/terminal.md");
    let supervision = include_str!("../src/skill/supervision.md");

    let terminal_pointers: Vec<&str> = terminal.lines().filter(|l| l.contains("torcho --skill")).collect();
    assert_eq!(terminal_pointers.len(), 1, "terminal manual has one torcho pointer: {terminal_pointers:?}");
    assert!(!terminal.contains("## Orchestrate supervised runs"), "supervised-run chapter is gone from terminal");
    for supervised in [
        "HC_ORCH_LEASE_TOKEN",
        "HC_ORCH_LEASE_GENERATION",
        "torcho delegate",
        "torcho workspace",
        "torcho lease",
        "torcho decide",
        "torcho reap",
    ] {
        assert!(!terminal.contains(supervised), "terminal manual must not carry supervised text: {supervised}");
    }
    assert!(terminal.contains("## Wait well"), "terminal manual keeps its terminal chapters");
    assert!(terminal.contains("--force"), "terminal manual keeps the kill/rm refusal and --force");

    let supervision_pointers: Vec<&str> = supervision.lines().filter(|l| l.contains("hc --skill")).collect();
    assert_eq!(supervision_pointers.len(), 1, "supervision manual has one hc pointer: {supervision_pointers:?}");
    for terminal_chapter in [
        "## Wait well",
        "## Run slow things without blocking yourself",
        "## Steer or unstick an agent",
        "## Work on another machine",
        "## Clean up and stay safe",
        "hc run",
        "hc send",
        "hc read",
        "hc wait",
        "hc kill",
        "hc rm",
        "hc attach",
        "hc keys",
        "hc exec",
        "hc file",
        "hc machine",
    ] {
        assert!(
            !supervision.contains(terminal_chapter),
            "supervision manual must not copy terminal text: {terminal_chapter}"
        );
    }
    assert!(supervision.contains("name: torcho"), "supervision manual opens with torcho frontmatter");
    assert!(supervision.contains("For terminal operations,\nrun `hc --skill`."), "supervision points to hc --skill");
}

#[test]
fn the_migrated_boundaries_reference_names_torcho_and_openspec_as_authority() {
    let boundaries = include_str!("../src/skill/boundaries.org");
    assert!(boundaries.starts_with("#+TITLE:"), "org title keyword stays on the first line");
    assert!(boundaries.contains("torcho --skill"));
    assert!(boundaries.contains("openspec"));
    for retired in [
        "orch run",
        "orch workspace",
        "orch init",
        "orch wave",
        "orch integrate",
        "orch handoff",
        "orch doctor",
        "orch lease",
        "orch board",
        "orch steer",
        "orch runs",
        "orch attach",
        "orch resume",
        "orch gc",
        "orch config",
        "orch_dispatch",
        "orch_status",
        "orch.ts",
    ] {
        assert!(!boundaries.contains(retired), "retired command surface must not stay authoritative: {retired}");
    }
}
