use super::*;
use crate::orchestration::roles::{LEGAL_ROLES, WorkRole};

fn all_roles() -> Vec<WorkRole> {
    LEGAL_ROLES.iter().map(|word| WorkRole::parse(word).expect("legal role")).collect()
}

#[test]
fn every_legal_role_has_duty_boundary_prohibitions_and_one_report_contract() {
    for work_role in all_roles() {
        let body = built_in_body(work_role);
        for needle in [
            format!("## Role contract: {}", work_role.name()),
            "**Duty.**".to_string(),
            "**Read/write boundary.**".to_string(),
            "**Prohibitions.**".to_string(),
            "## Report contract".to_string(),
        ] {
            assert!(body.contains(&needle), "{} misses {needle:?}: {body}", work_role.name());
        }
        assert_eq!(body.matches("Conclusion:").count(), 1, "{}", work_role.name());
        assert_eq!(body.matches("Evidence:").count(), 1, "{}", work_role.name());
        assert_eq!(body.matches("Uncovered:").count(), 1, "{}", work_role.name());
        assert!(body.ends_with(REPORT_CONTRACT), "{} misses the shared suffix", work_role.name());
        assert_eq!(body.matches("## Report contract").count(), 1, "{}", work_role.name());
    }
}

#[test]
fn architect_and_planner_contracts_keep_distinct_boundaries() {
    let architect = built_in_body(WorkRole::Architect);
    let planner = built_in_body(WorkRole::Planner);
    assert!(architect.contains("AGENTS.md is the only repository file you may write"));
    assert!(architect.contains("architecture decisions"));
    assert!(!architect.contains("openspec/changes/** and openspec/specs/**"));
    assert!(planner.contains("openspec/changes/** and openspec/specs/**"));
    assert!(planner.contains("Orchestrate supervised work"));
    assert!(planner.contains("Do not implement business changes yourself"));
    assert!(!planner.contains("AGENTS.md is the only repository file"));
}

#[test]
fn writer_contract_keeps_one_shot_writing_scope() {
    let writer = built_in_body(WorkRole::Writer);
    assert!(writer.contains("one-shot writing task"));
    assert!(writer.contains("Do not change runtime behavior"));
    assert!(!writer.contains("Install dependencies"));
}

#[test]
fn researcher_is_read_only_and_architect_guidance_prefers_a_planner() {
    let researcher = built_in_body(WorkRole::Researcher);
    assert!(researcher.contains("read-only"), "{researcher}");
    assert!(researcher.contains("Write no files"), "{researcher}");
    assert!(researcher.contains("Do not edit or generate any repository file"), "{researcher}");
    assert!(researcher.contains("Do not request or exercise write-lease authority"), "{researcher}");
    assert!(!researcher.contains("docs/research/**"), "researcher must not claim a write path: {researcher}");
    assert!(
        researcher.contains("Conclusion:")
            && researcher.contains("Evidence:")
            && researcher.contains("Uncovered:")
    );
    assert!(researcher.contains("citations, access dates, and confidence"), "{researcher}");

    let architect = built_in_body(WorkRole::Architect);
    assert!(architect.contains("You may delegate any work role within your effective permission tier"), "{architect}");
    assert!(architect.contains("prefer delegating a planner"), "{architect}");
    assert!(architect.contains("guidance, not a permission restriction"), "{architect}");
    assert!(!architect.contains("You may not delegate"), "{architect}");
}

#[test]
fn built_in_contracts_do_not_claim_retired_paths_or_old_environment_names() {
    for work_role in all_roles() {
        let body = built_in_body(work_role);
        for retired in [".orch/report", "ORCH_ROLE", "orch.role", "sticky", "omni"] {
            assert!(!body.contains(retired), "{} mentions {retired:?}: {body}", work_role.name());
        }
        assert!(!body.contains("--parent"), "{} mentions --parent: {body}", work_role.name());
    }
}
