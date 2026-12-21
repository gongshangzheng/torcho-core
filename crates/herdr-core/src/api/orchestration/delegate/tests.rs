use super::modes::RawChainStep;
use super::*;
use crate::orchestration::authority::{
    AuthorityDomain, AuthorityStore, PermissionGrant, PermissionTier, Principal, WriteScope, validate_attenuation,
    write_scope,
};
use crate::orchestration::graph::Leaf;

fn leaf(id: &str, position: &str) -> Leaf {
    Leaf {
        id: id.into(),
        position: position.into(),
        title: format!("leaf {position}"),
        state: "TODO".into(),
        ..Default::default()
    }
}

#[test]
fn leaf_selectors_resolve_full_id_position_and_unique_prefix() {
    let leaves = vec![leaf("aaaa1111", "1"), leaf("aaaabbbb", "2"), leaf("cccc2222", "3")];
    for one in &leaves {
        assert_eq!(resolve_leaf(&leaves, &one.id, "demo").expect("full id"), *one);
        assert_eq!(resolve_leaf(&leaves, &one.position, "demo").expect("position"), *one);
    }
    assert_eq!(resolve_leaf(&leaves, "cccc", "demo").expect("unique prefix"), leaves[2]);
    let ambiguous = resolve_leaf(&leaves, "aaaa", "demo").expect_err("two leaves share aaaa");
    assert_eq!(ambiguous.kind, "invalid_params");
    assert!(ambiguous.message.contains("ambiguous"), "{}", ambiguous.message);
    let short = resolve_leaf(&leaves, "cc", "demo").expect_err("short prefix is not consulted");
    assert_eq!(short.kind, "not_found");
    let missing = resolve_leaf(&leaves, "dddd", "demo").expect_err("unknown id");
    assert_eq!(missing.kind, "not_found");
    let dupe = vec![leaf("same", "1"), leaf("same", "2")];
    let err = resolve_leaf(&dupe, "same", "demo").expect_err("duplicate id");
    assert!(err.message.contains("duplicate id"), "{}", err.message);
}

#[test]
fn full_id_wins_over_another_leaves_position() {
    let leaves = vec![leaf("1234", "10"), leaf("abcd9999", "1234")];
    assert_eq!(resolve_leaf(&leaves, "1234", "demo").expect("id first"), leaves[0]);
}

#[test]
fn prefix_resolution_agrees_with_the_matching_set_for_generated_ids() {
    let mut state = 0x2545F4914F6CDD1Du64;
    let mut next = || {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        state.wrapping_mul(0x2545F4914F6CDD1D)
    };
    let mut ids = std::collections::BTreeSet::new();
    while ids.len() < 24 {
        let hex = format!("{:012x}", next() & 0xffff_ffff_ffff);
        ids.insert(hex);
    }
    let leaves: Vec<Leaf> = ids.iter().enumerate().map(|(i, id)| leaf(id, &format!("{}", i + 1))).collect();
    for one in &leaves {
        assert_eq!(resolve_leaf(&leaves, &one.id, "demo").expect("id"), *one);
        let position: Vec<&Leaf> = leaves.iter().filter(|l| l.position == one.position).collect();
        assert_eq!(position.len(), 1);
        assert_eq!(resolve_leaf(&leaves, &one.position, "demo").expect("position"), *one);
        for len in 4..=one.id.len() {
            let selector = &one.id[..len];
            let matches = leaves.iter().filter(|l| l.id.starts_with(selector)).count();
            let result = resolve_leaf(&leaves, selector, "demo");
            if matches == 1 {
                assert_eq!(result.expect("unique prefix"), *one, "selector {selector}");
            } else {
                let err = result.expect_err("ambiguous prefix");
                assert_eq!(err.kind, "invalid_params", "selector {selector} matches {matches}");
            }
        }
        for short in 1..4usize {
            let selector = &one.id[..short];
            let named = leaves.iter().find(|l| l.position == selector || l.id == selector).cloned();
            match named {
                Some(other) => {
                    assert_eq!(
                        resolve_leaf(&leaves, selector, "demo").expect("exact id or position"),
                        other,
                        "{selector}"
                    )
                }
                None => assert_eq!(
                    resolve_leaf(&leaves, selector, "demo").expect_err("short").kind,
                    "not_found",
                    "a selector shorter than 4 is not a prefix: {selector}"
                ),
            }
        }
    }
}

fn params(steps: serde_json::Value, direct: bool) -> DelegateParams {
    serde_json::from_value(serde_json::json!({
        "checkout": "/tmp/repo",
        "direct": direct,
        "steps": steps,
        "program": ["true"],
    }))
    .expect("delegate params")
}

fn raw_step(leaf_id: &str) -> RawChainStep {
    RawChainStep {
        leaf_id: Some(leaf_id.into()),
        task_id: None,
        title: None,
        claim: None,
        acceptance: vec!["true".into()],
        prompt: None,
    }
}

#[test]
fn direct_chain_rejects_duplicate_ids_empty_acceptance_and_top_level_fields() {
    let duplicate = params(
        serde_json::json!([
            {"task_id": "one", "whole_repo": true, "accept": ["true"]},
            {"task_id": "one", "whole_repo": true, "accept": ["true"]},
        ]),
        true,
    );
    let err = parse_mode(&duplicate).expect_err("duplicate task id");
    assert_eq!(err.kind, "invalid_params");
    assert!(err.message.contains("repeats task_id"), "{}", err.message);

    let empty = params(
        serde_json::json!([
            {"task_id": "one", "whole_repo": true, "accept": []},
            {"task_id": "two", "whole_repo": true, "accept": ["true"]},
        ]),
        true,
    );
    let err = parse_mode(&empty).expect_err("empty acceptance");
    assert_eq!(err.kind, "invalid_params");
    assert!(err.message.contains("acceptance"), "{}", err.message);

    let top = params(
        serde_json::json!([
            {"task_id": "one", "whole_repo": true, "accept": ["true"]},
            {"task_id": "two", "whole_repo": true, "accept": ["true"]},
        ]),
        true,
    );
    let mut top = top;
    top.accept = vec!["true".into()];
    let err = parse_mode(&top).expect_err("top-level accept refused in chain mode");
    assert_eq!(err.kind, "invalid_params");
    assert!(err.message.contains("top-level fields accept"), "{}", err.message);
}

#[test]
fn openspec_chain_requires_dependency_order_and_unifies_role_hints() {
    let mut first = leaf("aaaa1111", "1");
    first.entry.ready = true;
    first.task_role = Some("executor".into());
    let mut second = leaf("bbbb2222", "2");
    second.entry.ready = false;
    second.dependencies = vec!["aaaa1111".into()];
    second.entry.blocked_by =
        vec![crate::orchestration::graph::Blocker { dependency: "aaaa1111".into(), reason: "not_delivered".into() }];
    second.task_role = Some("reviewer".into());
    let leaves = vec![first, second];
    let raw = vec![raw_step("aaaa1111"), raw_step("bbbb2222")];

    let err = resolve_openspec_chain(&leaves, "demo", raw.clone(), false).expect_err("mixed role hints");
    assert_eq!(err.kind, "invalid_params");
    assert!(err.message.contains("different role hints"), "{}", err.message);

    let (steps, suggestion) = resolve_openspec_chain(&leaves, "demo", raw, true).expect("explicit role unifies");
    assert_eq!(steps.len(), 2);
    assert!(suggestion.is_none(), "explicit role is applied once at admission");
    assert_eq!(steps[0].task.leaf, "aaaa1111");
    assert_eq!(steps[1].task.leaf, "bbbb2222");
    assert_eq!(steps[0].acceptance, vec!["true".to_string()]);
    assert!(steps[0].prompt.contains("OpenSpec change demo"), "{}", steps[0].prompt);

    let reversed = resolve_openspec_chain(&leaves, "demo", vec![raw_step("bbbb2222"), raw_step("aaaa1111")], true)
        .expect_err("dependent step before its dependency");
    assert_eq!(reversed.kind, "invalid_params");
    assert!(reversed.message.contains("depends on later chain step"), "{}", reversed.message);

    let duplicate = resolve_openspec_chain(&leaves, "demo", vec![raw_step("aaaa1111"), raw_step("aaaa1111")], true)
        .expect_err("duplicate chain leaf");
    assert_eq!(duplicate.kind, "invalid_params");
    assert!(duplicate.message.contains("repeats leaf"), "{}", duplicate.message);
}

fn fork_parent_grant(scope: &str, can_delegate: PermissionTier, can_grant: PermissionTier) -> PermissionGrant {
    use crate::orchestration::authority::{ACTION_CODE_WRITE, GrantStatus, PermissionRule};
    use crate::orchestration::role_config::templates::{ACTION_CAN_DELEGATE, ACTION_CAN_GRANT_DELEGATION};
    PermissionGrant {
        grant_id: "g-source".into(),
        parent_grant_id: None,
        issuer: Principal::Human("owner".into()),
        grantee: Principal::Agent("source-agent".into()),
        domain: AuthorityDomain::ProjectAuthority,
        rules: vec![
            PermissionRule::new("repo:read", "*", PermissionTier::Allow),
            PermissionRule::new(ACTION_CODE_WRITE, scope, PermissionTier::Allow),
            PermissionRule::new(ACTION_CAN_DELEGATE, "*", can_delegate),
            PermissionRule::new(ACTION_CAN_GRANT_DELEGATION, "*", can_grant),
        ],
        expires_at_ms: Some(10_000),
        budget_limit: Some(50),
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: None,
        source: None,
        content_digest: None,
    }
}

#[test]
fn fork_grant_narrows_code_write_to_the_worktree_prefix_and_never_grants_recursively() {
    use crate::orchestration::authority::ACTION_CODE_WRITE;
    use crate::orchestration::role_config::templates::{ACTION_CAN_DELEGATE, ACTION_CAN_GRANT_DELEGATION};
    let mut store = AuthorityStore::new();
    let parent = fork_parent_grant("/worktrees", PermissionTier::Allow, PermissionTier::Deny);
    store.insert_root_grant(parent.clone()).unwrap();
    let worktree = Path::new("/worktrees/repo/run-abc123");
    let child = derive_fork_grant(&store, "source-agent", "child-agent", worktree, 100)
        .expect("narrowing derivation")
        .expect("child grant");
    assert_eq!(child.parent_grant_id.as_deref(), Some("g-source"));
    assert_eq!(child.issuer, Principal::Agent("source-agent".into()));
    assert_eq!(child.grantee, Principal::Agent("child-agent".into()));
    assert_eq!(child.domain, AuthorityDomain::ProjectAuthority);
    assert_eq!(child.revocation_epoch, parent.revocation_epoch);
    assert_eq!(child.expires_at_ms, parent.expires_at_ms);
    assert_eq!(child.budget_limit, parent.budget_limit);
    let writes: Vec<_> = child.rules.iter().filter(|rule| rule.action == ACTION_CODE_WRITE).collect();
    assert_eq!(writes.len(), 1, "{:?}", child.rules);
    assert_eq!(writes[0].scope, "/worktrees/repo/run-abc123");
    assert_eq!(writes[0].tier, PermissionTier::Allow);
    assert!(!child.rules.iter().any(|rule| rule.scope == "/worktrees"), "full source write scope is not inherited");
    let tier_of = |action: &str| {
        child.rules.iter().find(|rule| rule.action == action).map(|rule| rule.tier)
    };
    assert_eq!(tier_of(ACTION_CAN_DELEGATE), Some(PermissionTier::Deny));
    assert_eq!(tier_of(ACTION_CAN_GRANT_DELEGATION), Some(PermissionTier::Deny));
    validate_attenuation(&parent, &child, 100).expect("valid strict narrowing");
    store.issue_derived_grant(child.clone(), 100).expect("derived child issues");
    let snapshot = store.snapshot_for(&Principal::Agent("child-agent".into()), 100);
    assert_eq!(write_scope(&snapshot), WriteScope::Patterns(vec!["/worktrees/repo/run-abc123".into()]));
}

#[test]
fn fork_grant_wider_or_uncovered_than_parent_fails_with_attenuation_violation_and_no_side_effects() {
    let mut store = AuthorityStore::new();
    let parent = fork_parent_grant("/worktrees/repo/other", PermissionTier::Allow, PermissionTier::Deny);
    store.insert_root_grant(parent.clone()).unwrap();
    let worktree = Path::new("/worktrees/repo/run-abc123");
    let source_snapshot = store.snapshot_for(&Principal::Agent("source-agent".into()), 100);
    let err = derive_fork_grant(&store, "source-agent", "child-agent", worktree, 100)
        .expect_err("parent scope does not cover the worktree prefix");
    assert_eq!(err.kind, "attenuation_violation", "{}", err.message);
    assert_eq!(store.snapshot_for(&Principal::Agent("source-agent".into()), 100), source_snapshot);
    assert!(
        store.snapshot_for(&Principal::Agent("child-agent".into()), 100).active_grant_ids.is_empty(),
        "refused derivation must not issue a child grant"
    );

    let mut exact = AuthorityStore::new();
    let exact_parent = fork_parent_grant("/worktrees/repo/run-abc123", PermissionTier::Deny, PermissionTier::Deny);
    exact.insert_root_grant(exact_parent).unwrap();
    let err = derive_fork_grant(&exact, "source-agent", "child-agent", worktree, 100)
        .expect_err("an identical scope with no tighter delegation is not a proper subset");
    assert_eq!(err.kind, "attenuation_violation", "{}", err.message);
    assert!(exact.snapshot_for(&Principal::Agent("child-agent".into()), 100).active_grant_ids.is_empty());
}

#[test]
fn fork_grant_from_a_parent_holding_can_grant_keeps_delegation_but_never_recursion() {
    use crate::orchestration::role_config::templates::{ACTION_CAN_DELEGATE, ACTION_CAN_GRANT_DELEGATION};
    let mut store = AuthorityStore::new();
    let parent = fork_parent_grant("/worktrees", PermissionTier::Allow, PermissionTier::Allow);
    store.insert_root_grant(parent).unwrap();
    let child = derive_fork_grant(&store, "source-agent", "child-agent", Path::new("/worktrees/repo/run-def456"), 100)
        .expect("derivation")
        .expect("child grant");
    let tier_of = |action: &str| child.rules.iter().find(|rule| rule.action == action).map(|rule| rule.tier);
    assert_eq!(tier_of(ACTION_CAN_DELEGATE), Some(PermissionTier::Allow));
    assert_eq!(tier_of(ACTION_CAN_GRANT_DELEGATION), Some(PermissionTier::Deny));
}

#[test]
fn reuse_idle_switch_passes_from_torcho_config_to_admission_facts() {
    let dir = std::env::temp_dir().join(format!("hc-reuse-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).unwrap();
    let config = dir.join("config.toml");
    let mut facts = crate::orchestration::admission::Facts::default();
    apply_reuse_idle_switch(
        &mut facts,
        reuse_idle_switch_from_config(Some(&config)).expect("missing config defaults off"),
    );
    assert!(!facts.reuse_idle_agent_by_write_scope, "default is false");
    std::fs::write(&config, "[experimental]\nreuse_idle_agent_by_write_scope = true\n").unwrap();
    let mut facts = crate::orchestration::admission::Facts::default();
    apply_reuse_idle_switch(&mut facts, reuse_idle_switch_from_config(Some(&config)).expect("enabled"));
    assert!(facts.reuse_idle_agent_by_write_scope, "true passes through");
    std::fs::write(&config, "[experimental]\nreuse_idle_agent_by_write_scope = false\n").unwrap();
    let mut facts = crate::orchestration::admission::Facts::default();
    apply_reuse_idle_switch(&mut facts, reuse_idle_switch_from_config(Some(&config)).expect("disabled"));
    assert!(!facts.reuse_idle_agent_by_write_scope, "false passes through");
    assert!(!reuse_idle_switch_from_config(None).expect("no config path defaults off"));
    std::fs::remove_dir_all(dir).unwrap();
}
