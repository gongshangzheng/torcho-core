use super::*;

fn human(id: &str) -> Principal {
    Principal::Human(id.into())
}

fn agent(id: &str) -> Principal {
    Principal::Agent(id.into())
}

fn architect_root(id: &str, grantee: Principal) -> PermissionGrant {
    PermissionGrant {
        grant_id: id.into(),
        parent_grant_id: None,
        issuer: human("owner"),
        grantee,
        domain: AuthorityDomain::ProjectAuthority,
        rules: vec![
            PermissionRule::new("repo:read", "*", PermissionTier::Allow),
            PermissionRule::new(ACTION_CODE_WRITE, "crates", PermissionTier::Allow),
            PermissionRule::new(ACTION_VERIFICATION_PASSED, "crates", PermissionTier::Allow),
            PermissionRule::new("worktree:merge_remove", "*", PermissionTier::Allow),
            PermissionRule::new("git:push", "*", PermissionTier::Allow),
            PermissionRule::new("grant:issue_wider", "*", PermissionTier::Ask),
            PermissionRule::new("secrets:read coordinator.token", "*", PermissionTier::Deny),
        ],
        expires_at_ms: Some(10_000),
        budget_limit: Some(100),
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: Some("Architect".into()),
        source: Some("builtin".into()),
        content_digest: None,
    }
}

fn planner_child(parent_id: &str, id: &str, issuer: Principal, grantee: Principal) -> PermissionGrant {
    PermissionGrant {
        grant_id: id.into(),
        parent_grant_id: Some(parent_id.into()),
        issuer,
        grantee,
        domain: AuthorityDomain::ProjectAuthority,
        rules: vec![
            PermissionRule::new("repo:read", "*", PermissionTier::Allow),
            PermissionRule::new(ACTION_CODE_WRITE, "crates/herdr-core", PermissionTier::Allow),
            PermissionRule::new(ACTION_VERIFICATION_PASSED, "crates/herdr-core", PermissionTier::Allow),
            PermissionRule::new("worktree:merge_remove", "*", PermissionTier::Ask),
            PermissionRule::new("git:push", "*", PermissionTier::Deny),
            PermissionRule::new("grant:issue_wider", "*", PermissionTier::Ask),
            PermissionRule::new("secrets:read coordinator.token", "*", PermissionTier::Deny),
        ],
        expires_at_ms: Some(8_000),
        budget_limit: Some(60),
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: Some("Planner".into()),
        source: Some("builtin".into()),
        content_digest: None,
    }
}

#[test]
fn tier_ordering_is_deny_gt_ask_gt_allow() {
    assert!(PermissionTier::Deny > PermissionTier::Ask);
    assert!(PermissionTier::Ask > PermissionTier::Allow);
    assert_eq!(PermissionTier::Allow.fold_strictest(PermissionTier::Ask), PermissionTier::Ask);
    assert_eq!(PermissionTier::Ask.fold_strictest(PermissionTier::Deny), PermissionTier::Deny);
    assert_eq!(PermissionTier::Deny.fold_strictest(PermissionTier::Allow), PermissionTier::Deny);
}

#[test]
fn restored_child_requires_an_effective_valid_parent_chain() {
    let parent = architect_root("parent", agent("parent"));
    let child = planner_child("parent", "child", agent("parent"), agent("child"));
    let mut store = AuthorityStore::new();
    store.restore_grant(child.clone()).unwrap();
    assert!(store.snapshot_for(&agent("child"), 1).active_grant_ids.is_empty());
    assert!(matches!(
        store.evaluate(
            &agent("child"),
            ACTION_CODE_WRITE,
            "crates/herdr-core",
            AuthorityDomain::ProjectAuthority,
            None,
            1
        ),
        GateDecision::Deny { .. }
    ));
    let mut invalid_parent = parent.clone();
    invalid_parent.status = GrantStatus::Revoked;
    store.restore_grant(invalid_parent).unwrap();
    assert!(store.snapshot_for(&agent("child"), 1).active_grant_ids.is_empty());
    store.restore_grant(parent).unwrap();
    assert_eq!(store.snapshot_for(&agent("child"), 1).active_grant_ids, vec!["child"]);
    assert!(matches!(
        store.evaluate(
            &agent("child"),
            ACTION_CODE_WRITE,
            "crates/herdr-core",
            AuthorityDomain::ProjectAuthority,
            None,
            1
        ),
        GateDecision::Allow { .. }
    ));
    let mut cyclic_parent = child;
    cyclic_parent.parent_grant_id = Some("child".into());
    cyclic_parent.issuer = cyclic_parent.grantee.clone();
    store.restore_grant(cyclic_parent).unwrap();
    assert!(store.snapshot_for(&agent("child"), 1).active_grant_ids.is_empty());
}

#[test]
fn attenuation_allows_strict_proper_subset_and_rejects_equal_or_wider() {
    let mut store = AuthorityStore::new();
    let arch = architect_root("g-arch", agent("arch-1"));
    store.insert_root_grant(arch.clone()).unwrap();

    let planner = planner_child("g-arch", "g-plan", agent("arch-1"), agent("plan-1"));
    store.issue_derived_grant(planner, 1_000).unwrap();

    let mut equal = arch.clone();
    equal.grant_id = "g-equal".into();
    equal.parent_grant_id = Some("g-arch".into());
    equal.issuer = agent("arch-1");
    equal.grantee = agent("clone-1");
    let err = store.issue_derived_grant(equal, 1_000).unwrap_err();
    assert_eq!(err.kind, KIND_ATTENUATION_VIOLATION);

    let mut wider_tier = planner_child("g-plan", "g-wider-tier", agent("plan-1"), agent("exec-1"));
    wider_tier.rules.push(PermissionRule::new("git:push", "*", PermissionTier::Allow));
    let err = store.issue_derived_grant(wider_tier, 1_000).unwrap_err();
    assert_eq!(err.kind, KIND_ATTENUATION_VIOLATION);

    let mut wider_scope = planner_child("g-plan", "g-wider-scope", agent("plan-1"), agent("exec-2"));
    wider_scope.rules[1] = PermissionRule::new(ACTION_CODE_WRITE, "crates", PermissionTier::Allow);
    let err = store.issue_derived_grant(wider_scope, 1_000).unwrap_err();
    assert_eq!(err.kind, KIND_ATTENUATION_VIOLATION);

    let mut redline = planner_child("g-plan", "g-redline", agent("plan-1"), agent("exec-3"));
    redline.rules.push(PermissionRule::new("secrets:read coordinator.token", "*", PermissionTier::Ask));
    let err = store.issue_derived_grant(redline, 1_000).unwrap_err();
    assert_eq!(err.kind, KIND_PERMISSION_DENIED);
}

#[test]
fn three_tier_evaluation_and_agent_adjudicator() {
    let mut store = AuthorityStore::new();
    store.insert_root_grant(architect_root("g-arch", agent("arch-1"))).unwrap();
    store.issue_derived_grant(planner_child("g-arch", "g-plan", agent("arch-1"), agent("plan-1")), 1_000).unwrap();

    assert_eq!(
        store.evaluate(
            &agent("plan-1"),
            ACTION_CODE_WRITE,
            "crates/herdr-core/src",
            AuthorityDomain::ProjectAuthority,
            None,
            1_000
        ),
        GateDecision::Allow { grant_id: "g-plan".into(), one_time: false }
    );

    match store.evaluate(
        &agent("plan-1"),
        "worktree:merge_remove",
        "wt-1",
        AuthorityDomain::ProjectAuthority,
        None,
        1_000,
    ) {
        GateDecision::Ask { wait_reason, wait_owner, .. } => {
            assert_eq!(wait_reason, KIND_NEEDS_AUTHORITY);
            assert_eq!(wait_owner, Some(agent("arch-1")));
        }
        other => panic!("expected Ask, got {other:?}"),
    }

    match store.evaluate(&agent("plan-1"), "git:push", "origin/main", AuthorityDomain::ProjectAuthority, None, 1_000) {
        GateDecision::Deny { error_kind, requestable, .. } => {
            assert_eq!(error_kind, KIND_PERMISSION_DENIED);
            assert!(!requestable);
        }
        other => panic!("expected Deny, got {other:?}"),
    }

    match store.evaluate(
        &agent("arch-1"),
        "secrets:read coordinator.token",
        "*",
        AuthorityDomain::DeploymentAdmin,
        None,
        1_000,
    ) {
        GateDecision::Deny { error_kind, requestable, .. } => {
            assert_eq!(error_kind, KIND_PERMISSION_DENIED);
            assert!(!requestable);
        }
        other => panic!("expected global redline Deny, got {other:?}"),
    }

    let mut ask_only = AuthorityStore::new();
    ask_only
        .insert_root_grant(PermissionGrant {
            grant_id: "g-ask-only".into(),
            parent_grant_id: None,
            issuer: Principal::Human("owner".into()),
            grantee: agent("worker-1"),
            domain: AuthorityDomain::ProjectAuthority,
            rules: vec![PermissionRule::new("repo:write", "*", PermissionTier::Ask)],
            expires_at_ms: Some(10_000),
            budget_limit: Some(10),
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: None,
            preset: None,
            source: None,
            content_digest: None,
        })
        .unwrap();
    match ask_only.evaluate(&agent("worker-1"), "repo:write", "*", AuthorityDomain::ProjectAuthority, None, 1_000) {
        GateDecision::Deny { error_kind, requestable, .. } => {
            assert_eq!(error_kind, KIND_PERMISSION_DENIED);
            assert!(!requestable);
        }
        other => panic!("expected Deny without adjudicator, got {other:?}"),
    }
}

#[test]
fn one_time_grant_binds_digest_consumes_once_and_blocks_self_approval() {
    let mut store = AuthorityStore::new();
    store.insert_root_grant(architect_root("g-arch", agent("arch-1"))).unwrap();
    store.issue_derived_grant(planner_child("g-arch", "g-plan", agent("arch-1"), agent("plan-1")), 1_000).unwrap();

    let req = OneTimeGrantRequest::new(
        "req-1",
        agent("plan-1"),
        "worktree:merge_remove",
        "wt-1",
        AuthorityDomain::ProjectAuthority,
        "sha256-params-a",
        1,
        5_000,
        Some(agent("arch-1")),
        Some("g-plan".into()),
    )
    .unwrap();
    let digest = req.request_digest.clone();
    store.submit_request(req).unwrap();

    let self_err = store.approve_request("req-1", &agent("plan-1"), "g-plan", &digest, "g-tmp-bad", 1_100).unwrap_err();
    assert_eq!(self_err.kind, KIND_PERMISSION_DENIED);

    let mismatch_err =
        store.approve_request("req-1", &agent("arch-1"), "g-arch", "wrong-digest", "g-tmp-bad", 1_100).unwrap_err();
    assert_eq!(mismatch_err.kind, KIND_NEEDS_AUTHORITY);

    let tmp = store.approve_request("req-1", &agent("arch-1"), "g-arch", &digest, "g-tmp-1", 1_100).unwrap();
    assert!(tmp.one_time);
    assert!(!tmp.consumed);

    assert_eq!(
        store.evaluate(
            &agent("plan-1"),
            "worktree:merge_remove",
            "wt-1",
            AuthorityDomain::ProjectAuthority,
            Some("sha256-params-a"),
            1_200,
        ),
        GateDecision::Allow { grant_id: "g-tmp-1".into(), one_time: true }
    );
    assert!(matches!(
        store.evaluate(
            &agent("plan-1"),
            "worktree:merge_remove",
            "wt-1",
            AuthorityDomain::ProjectAuthority,
            Some("sha256-params-other"),
            1_200,
        ),
        GateDecision::Ask { .. }
    ));

    store.consume_one_time_grant("g-tmp-1", "worktree:merge_remove", "wt-1", "sha256-params-a", 1_250).unwrap();
    let replay =
        store.consume_one_time_grant("g-tmp-1", "worktree:merge_remove", "wt-1", "sha256-params-a", 1_260).unwrap_err();
    assert_eq!(replay.kind, KIND_PERMISSION_DENIED);
}

#[test]
fn cascade_revocation_invalidates_derived_one_time_grants_and_pending_requests() {
    let mut store = AuthorityStore::new();
    store.insert_root_grant(architect_root("g-arch", agent("arch-1"))).unwrap();
    store.issue_derived_grant(planner_child("g-arch", "g-plan", agent("arch-1"), agent("plan-1")), 1_000).unwrap();

    let req_to_approve = OneTimeGrantRequest::new(
        "req-approved",
        agent("plan-1"),
        "worktree:merge_remove",
        "wt-1",
        AuthorityDomain::ProjectAuthority,
        "params-1",
        1,
        5_000,
        Some(agent("arch-1")),
        Some("g-plan".into()),
    )
    .unwrap();
    let d1 = req_to_approve.request_digest.clone();
    store.submit_request(req_to_approve).unwrap();
    store.approve_request("req-approved", &agent("arch-1"), "g-arch", &d1, "g-tmp-1", 1_100).unwrap();

    let req_pending = OneTimeGrantRequest::new(
        "req-pending",
        agent("plan-1"),
        "worktree:merge_remove",
        "wt-2",
        AuthorityDomain::ProjectAuthority,
        "params-2",
        1,
        5_000,
        Some(agent("arch-1")),
        Some("g-plan".into()),
    )
    .unwrap();
    store.submit_request(req_pending).unwrap();

    let outcome = store.revoke_grant("g-arch").unwrap();
    assert!(outcome.revoked_grants.contains(&"g-arch".into()));
    assert!(outcome.revoked_grants.contains(&"g-plan".into()));
    assert!(outcome.revoked_grants.contains(&"g-tmp-1".into()));
    assert_eq!(outcome.revoked_one_time_grants, vec!["g-tmp-1"]);
    assert_eq!(outcome.revoked_requests, vec!["req-pending"]);
    assert_eq!(store.grant("g-plan").unwrap().status, GrantStatus::Revoked);
    assert_eq!(store.grant("g-tmp-1").unwrap().status, GrantStatus::Revoked);
    assert_eq!(store.request("req-pending").unwrap().status, RequestStatus::Revoked);
}

#[test]
fn approve_rejects_inactive_parent_grant_and_repeat_revoke_sweeps_pending_requests() {
    let mut store = AuthorityStore::new();
    store.insert_root_grant(architect_root("g-arch", agent("arch-1"))).unwrap();
    store.issue_derived_grant(planner_child("g-arch", "g-plan", agent("arch-1"), agent("plan-1")), 1_000).unwrap();
    store.revoke_grant("g-plan").unwrap();

    let stale = OneTimeGrantRequest::new(
        "req-stale",
        agent("plan-1"),
        "worktree:merge_remove",
        "wt-3",
        AuthorityDomain::ProjectAuthority,
        "params-stale",
        1,
        5_000,
        Some(agent("arch-1")),
        Some("g-plan".into()),
    )
    .unwrap();
    let digest = stale.request_digest.clone();
    store.submit_request(stale).unwrap();

    let err = store.approve_request("req-stale", &agent("arch-1"), "g-arch", &digest, "g-tmp-stale", 1_100).unwrap_err();
    assert_eq!(err.kind, KIND_PERMISSION_DENIED);
    assert!(store.grant("g-tmp-stale").is_none());

    let sweep = store.revoke_grant("g-plan").unwrap();
    assert!(sweep.revoked_grants.is_empty());
    assert_eq!(sweep.revoked_requests, vec!["req-stale"]);
    assert_eq!(store.request("req-stale").unwrap().status, RequestStatus::Revoked);
}

#[test]
fn no_self_verification_and_read_only_snapshot() {
    let mut store = AuthorityStore::new();
    store.insert_root_grant(architect_root("g-arch", agent("arch-1"))).unwrap();
    store.issue_derived_grant(planner_child("g-arch", "g-plan", agent("arch-1"), agent("plan-1")), 1_000).unwrap();

    store.record_code_write("node-42", &agent("plan-1"));
    let err = store
        .check_verification_passed(
            "node-42",
            &agent("plan-1"),
            "crates/herdr-core",
            AuthorityDomain::ProjectAuthority,
            1_000,
        )
        .unwrap_err();
    assert_eq!(err.kind, KIND_SELF_VERIFICATION_DENIED);

    store
        .check_verification_passed(
            "node-42",
            &agent("arch-1"),
            "crates/herdr-core",
            AuthorityDomain::ProjectAuthority,
            1_000,
        )
        .unwrap();

    let snap = store.snapshot_for(&agent("plan-1"), 1_000);
    assert_eq!(snap.active_grant_ids, vec!["g-plan"]);
    assert!(
        snap.effective_rules
            .iter()
            .any(|r| { r.action == "secrets:read coordinator.token" && r.tier == PermissionTier::Deny })
    );
}

#[test]
fn path_scope_covers_respects_segment_boundaries() {
    assert!(scope_covers("crates/herdr-core", "crates/herdr-core"));
    assert!(scope_covers("crates/herdr-core", "crates/herdr-core/src/lib.rs"));
    assert!(!scope_covers("crates/herdr", "crates/herdr-core"));
    assert!(scope_strictly_narrower("crates/herdr-core/src", "crates/herdr-core"));
    assert!(!scope_strictly_narrower("crates/herdr-core", "crates/herdr-core"));
    assert!(normalize_scope("crates/../etc").is_err());
}

fn snapshot_with(rules: Vec<PermissionRule>) -> EffectivePermissionSnapshot {
    EffectivePermissionSnapshot {
        principal: agent("worker-1"),
        active_grant_ids: vec!["g-1".into()],
        max_revocation_epoch: 0,
        effective_rules: rules,
    }
}

#[test]
fn write_scope_merges_code_write_allow_rules() {
    assert_eq!(
        write_scope(&snapshot_with(vec![
            PermissionRule::new(ACTION_CODE_WRITE, "docs/", PermissionTier::Allow),
            PermissionRule::new(ACTION_CODE_WRITE, "crates", PermissionTier::Allow),
            PermissionRule::new(ACTION_CODE_WRITE, "web", PermissionTier::Deny),
            PermissionRule::new("repo:read", "*", PermissionTier::Allow),
        ])),
        WriteScope::Patterns(vec!["crates".into(), "docs".into()])
    );
    assert_eq!(
        write_scope(&snapshot_with(vec![
            PermissionRule::new(ACTION_CODE_WRITE, "crates", PermissionTier::Allow),
            PermissionRule::new(ACTION_CODE_WRITE, "whole_repo", PermissionTier::Allow),
        ])),
        WriteScope::WholeRepository
    );
    assert_eq!(
        write_scope(&snapshot_with(vec![
            PermissionRule::new(ACTION_CODE_WRITE, "crates", PermissionTier::Ask),
            PermissionRule::new("repo:read", "*", PermissionTier::Allow),
        ])),
        WriteScope::Empty
    );

    let mut store = AuthorityStore::new();
    store.insert_root_grant(architect_root("g-arch", agent("arch-1"))).unwrap();
    store.issue_derived_grant(planner_child("g-arch", "g-plan", agent("arch-1"), agent("plan-1")), 1_000).unwrap();
    assert_eq!(write_scope(&store.snapshot_for(&agent("arch-1"), 1_000)), WriteScope::Patterns(vec!["crates".into()]));
    assert_eq!(
        write_scope(&store.snapshot_for(&agent("plan-1"), 1_000)),
        WriteScope::Patterns(vec!["crates/herdr-core".into()])
    );
}

fn command_rule(name: &str, prefixes: &[&str], effect: PolicyEffect, reason: &str) -> PolicyRule {
    PolicyRule {
        name: name.into(),
        when: PolicySelector {
            command_prefix: prefixes.iter().map(|s| (*s).into()).collect(),
            ..Default::default()
        },
        effect,
        reason: reason.into(),
    }
}

fn file_write_rule(name: &str, globs: &[&str], effect: PolicyEffect, reason: &str) -> PolicyRule {
    PolicyRule {
        name: name.into(),
        when: PolicySelector {
            action: Some(POLICY_ACTION_FILE_WRITE.into()),
            path_glob: globs.iter().map(|s| (*s).into()).collect(),
            ..Default::default()
        },
        effect,
        reason: reason.into(),
    }
}

#[test]
fn command_prefix_matches_whole_leading_tokens_for_shell_line_and_tokens() {
    let rule = command_rule("pr-requires-owner", &["gh pr create", "gh pr merge"], PolicyEffect::AskHuman, "owner ok");
    let matched =
        evaluate_policy_rules(std::slice::from_ref(&rule), &[], &CommandInput::ShellLine("gh pr create --draft"))
            .unwrap()
            .unwrap();
    assert_eq!(matched.name, "pr-requires-owner");
    assert_eq!(matched.layer, PolicyLayer::Global);
    assert_eq!(matched.effect, PolicyEffect::AskHuman);
    assert_eq!(matched.reason, "owner ok");

    assert!(
        evaluate_policy_rules(std::slice::from_ref(&rule), &[], &CommandInput::ShellLine("gh  pr   merge  42"))
            .unwrap()
            .is_some()
    );
    assert!(
        evaluate_policy_rules(
            std::slice::from_ref(&rule),
            &[],
            &CommandInput::Tokens(&["gh", "pr", "create", "--draft"]),
        )
        .unwrap()
        .is_some()
    );
    for non_match in [
        CommandInput::ShellLine("gh pr create-preview"),
        CommandInput::ShellLine("gh pr view"),
        CommandInput::ShellLine("   "),
        CommandInput::Tokens(&["gh pr create"]),
        CommandInput::Tokens(&[]),
    ] {
        assert!(evaluate_policy_rules(std::slice::from_ref(&rule), &[], &non_match).unwrap().is_none());
    }
}

#[test]
fn policy_rule_validation_rejects_invalid_rules_before_matching() {
    let valid_global_deny = command_rule("block-all", &["gh"], PolicyEffect::Deny, "global deny");
    for bad in [
        command_rule("  ", &["gh"], PolicyEffect::Deny, "reason"),
        command_rule("ok", &["gh"], PolicyEffect::Deny, "   "),
        command_rule("ok", &[], PolicyEffect::Deny, "reason"),
        command_rule("ok", &["gh", "  "], PolicyEffect::Deny, "reason"),
    ] {
        let err = evaluate_policy_rules(
            std::slice::from_ref(&valid_global_deny),
            std::slice::from_ref(&bad),
            &CommandInput::ShellLine("gh pr view"),
        )
        .unwrap_err();
        assert_eq!(err.kind, crate::orchestration::config::KIND_INVALID_CONFIG);
        assert!(err.message.contains("project"));
    }

    assert!(serde_json::from_str::<PolicyFile>(r#"{"rules":[],"extra":1}"#).is_err());
    assert!(
        serde_json::from_str::<PolicyFile>(
            r#"{"rules":[{"name":"r","when":{"command_prefix":["gh"],"other":true},"effect":"deny","reason":"x"}]}"#
        )
        .is_err()
    );
    assert!(
        serde_json::from_str::<PolicyFile>(
            r#"{"rules":[{"name":"r","when":{"action":"file.write"},"effect":"deny","reason":"x"}]}"#
        )
        .unwrap()
        .validate(PolicyLayer::Project)
        .is_err()
    );
    assert!(
        serde_json::from_str::<PolicyFile>(
            r#"{"rules":[{"name":"r","when":{"command_prefix":["gh"]},"effect":"allow","reason":"x"}]}"#
        )
        .is_err()
    );
    assert!(
        serde_json::from_str::<PolicyFile>(
            r#"{"rules":[{"name":"r","when":{"command_prefix":["gh"]},"effect":"deny","reason":"x","extra":1}]}"#
        )
        .is_err()
    );
}

#[test]
fn policy_layering_strictest_wins_and_project_cannot_weaken_global() {
    let cmd = CommandInput::ShellLine("gh pr merge 42");
    assert!(evaluate_policy_rules(&[], &[], &cmd).unwrap().is_none());

    let cases = [
        (
            vec![command_rule("shared", &["gh pr"], PolicyEffect::AskHuman, "global ask")],
            vec![command_rule("shared", &["gh pr merge"], PolicyEffect::EscalateParent, "project escalate")],
            PolicyLayer::Global,
            PolicyEffect::AskHuman,
            "global ask",
        ),
        (
            vec![command_rule("shared", &["gh pr"], PolicyEffect::Deny, "global deny")],
            vec![command_rule("shared", &["gh pr merge"], PolicyEffect::AskHuman, "project ask")],
            PolicyLayer::Global,
            PolicyEffect::Deny,
            "global deny",
        ),
        (
            vec![command_rule("shared", &["gh pr"], PolicyEffect::AskHuman, "global ask")],
            vec![command_rule("shared", &["gh pr merge"], PolicyEffect::Deny, "project deny")],
            PolicyLayer::Project,
            PolicyEffect::Deny,
            "project deny",
        ),
        (
            vec![command_rule("g1", &["gh pr"], PolicyEffect::EscalateParent, "global escalate")],
            vec![command_rule("p1", &["gh pr merge"], PolicyEffect::AskHuman, "project ask")],
            PolicyLayer::Project,
            PolicyEffect::AskHuman,
            "project ask",
        ),
        (
            vec![command_rule("g1", &["gh pr"], PolicyEffect::AskHuman, "global reason")],
            vec![command_rule("p1", &["gh pr merge"], PolicyEffect::AskHuman, "project reason")],
            PolicyLayer::Global,
            PolicyEffect::AskHuman,
            "global reason",
        ),
        (
            vec![
                command_rule("first", &["gh"], PolicyEffect::EscalateParent, "first reason"),
                command_rule("second", &["gh pr"], PolicyEffect::EscalateParent, "second reason"),
            ],
            vec![],
            PolicyLayer::Global,
            PolicyEffect::EscalateParent,
            "first reason",
        ),
    ];

    for (global, project, layer, effect, reason) in cases {
        let matched = evaluate_policy_rules(&global, &project, &cmd).unwrap().unwrap();
        assert_eq!((matched.layer, matched.effect, matched.reason.as_str()), (layer, effect, reason));
    }
}

#[test]
fn policy_effect_ordering_and_bound_digest_isolation() {
    assert!(PolicyEffect::Deny > PolicyEffect::AskHuman);
    assert!(PolicyEffect::AskHuman > PolicyEffect::EscalateParent);

    let r1 = command_rule("r1", &["gh pr create"], PolicyEffect::AskHuman, "reason");
    let r2 = command_rule("r1", &["gh pr merge"], PolicyEffect::AskHuman, "reason");
    let d1 = policy_rules_digest(std::slice::from_ref(&r1), &[]).unwrap();
    let d2 = policy_rules_digest(std::slice::from_ref(&r2), &[]).unwrap();
    assert_ne!(d1, d2);

    let ask_digest = policy_bound_params_digest("params-1", 1, &d1, PolicyEffect::AskHuman);
    assert!(ask_digest.starts_with(POLICY_ASK_HUMAN_DIGEST_PREFIX));
    assert_ne!(ask_digest, policy_bound_params_digest("params-2", 1, &d1, PolicyEffect::AskHuman));
    assert_ne!(ask_digest, policy_bound_params_digest("params-1", 2, &d1, PolicyEffect::AskHuman));
    assert_ne!(ask_digest, policy_bound_params_digest("params-1", 1, &d2, PolicyEffect::AskHuman));
    let esc_digest = policy_bound_params_digest("params-1", 1, &d1, PolicyEffect::EscalateParent);
    assert!(esc_digest.starts_with(POLICY_ESCALATE_PARENT_DIGEST_PREFIX));
    assert_ne!(ask_digest, esc_digest);
}

#[test]
fn file_write_path_glob_matches_segments_and_rejects_invalid_selectors() {
    let critical = file_write_rule(
        "critical-path-escalate",
        &["infra/**", "migrations/**"],
        PolicyEffect::EscalateParent,
        "escalate critical write",
    );
    for path in ["infra/prod/settings.toml", "migrations/001.sql", "infra"] {
        let matched = evaluate_policy_input(
            std::slice::from_ref(&critical),
            &[],
            &PolicyInput::FileWrite { action: POLICY_ACTION_FILE_WRITE, path },
        )
        .unwrap()
        .unwrap();
        assert_eq!(matched.name, "critical-path-escalate");
        assert_eq!(matched.effect, PolicyEffect::EscalateParent);
    }
    for (action, path) in [
        (POLICY_ACTION_FILE_WRITE, "docs/infra/guide.org"),
        ("file.read", "infra/prod/settings.toml"),
        (POLICY_ACTION_FILE_WRITE, "../infra/prod/settings.toml"),
        (POLICY_ACTION_FILE_WRITE, "/infra/prod/settings.toml"),
        (POLICY_ACTION_FILE_WRITE, "infra\\prod\\settings.toml"),
    ] {
        assert!(
            evaluate_policy_input(std::slice::from_ref(&critical), &[], &PolicyInput::FileWrite { action, path })
                .unwrap()
                .is_none(),
            "unexpected match for ({action}, {path})"
        );
    }

    assert!(path_glob_matches("migrations/*.sql", "migrations/001.sql"));
    assert!(!path_glob_matches("migrations/*.sql", "migrations/sub/001.sql"));
    assert!(path_glob_matches("**/settings.toml", "settings.toml"));
    assert!(path_glob_matches("**/settings.toml", "infra/prod/settings.toml"));

    let global_ask = file_write_rule("g", &["infra/**"], PolicyEffect::AskHuman, "global ask");
    let project_esc = file_write_rule("g", &["infra/prod/**"], PolicyEffect::EscalateParent, "project esc");
    let winner = evaluate_policy_input(
        std::slice::from_ref(&global_ask),
        std::slice::from_ref(&project_esc),
        &PolicyInput::FileWrite { action: POLICY_ACTION_FILE_WRITE, path: "infra/prod/settings.toml" },
    )
    .unwrap()
    .unwrap();
    assert_eq!(
        (winner.layer, winner.effect, winner.reason.as_str()),
        (PolicyLayer::Global, PolicyEffect::AskHuman, "global ask")
    );

    let project_deny = file_write_rule("p", &["infra/prod/**"], PolicyEffect::Deny, "project deny");
    let tightened = evaluate_policy_input(
        std::slice::from_ref(&global_ask),
        std::slice::from_ref(&project_deny),
        &PolicyInput::FileWrite { action: POLICY_ACTION_FILE_WRITE, path: "infra/prod/settings.toml" },
    )
    .unwrap()
    .unwrap();
    assert_eq!((tightened.layer, tightened.effect), (PolicyLayer::Project, PolicyEffect::Deny));

    let d1 = policy_rules_digest(std::slice::from_ref(&critical), &[]).unwrap();
    let other_glob = file_write_rule(
        "critical-path-escalate",
        &["infra/**"],
        PolicyEffect::EscalateParent,
        "escalate critical write",
    );
    let d2 = policy_rules_digest(std::slice::from_ref(&other_glob), &[]).unwrap();
    assert_ne!(d1, d2);

    for bad_selector in [
        PolicySelector { action: Some(POLICY_ACTION_FILE_WRITE.into()), ..Default::default() },
        PolicySelector { path_glob: vec!["infra/**".into()], ..Default::default() },
        PolicySelector {
            action: Some("file.read".into()),
            path_glob: vec!["infra/**".into()],
            ..Default::default()
        },
        PolicySelector {
            command_prefix: vec!["gh".into()],
            action: Some(POLICY_ACTION_FILE_WRITE.into()),
            path_glob: vec!["infra/**".into()],
        },
        PolicySelector {
            action: Some(POLICY_ACTION_FILE_WRITE.into()),
            path_glob: vec!["../infra/**".into()],
            ..Default::default()
        },
        PolicySelector {
            action: Some(POLICY_ACTION_FILE_WRITE.into()),
            path_glob: vec!["/infra/**".into()],
            ..Default::default()
        },
        PolicySelector {
            action: Some(POLICY_ACTION_FILE_WRITE.into()),
            path_glob: vec!["infra/a**b".into()],
            ..Default::default()
        },
    ] {
        let bad = PolicyRule { name: "bad".into(), when: bad_selector, effect: PolicyEffect::Deny, reason: "x".into() };
        let err = validate_policy_rules(PolicyLayer::Project, &[bad]).unwrap_err();
        assert_eq!(err.kind, crate::orchestration::config::KIND_INVALID_CONFIG);
    }
}

#[test]
fn reject_request_transitions_pending_to_denied_and_refuses_terminal_or_expired() {
    let mut store = AuthorityStore::new();
    let req = OneTimeGrantRequest::new(
        "req-reject",
        agent("plan-1"),
        "worktree:merge_remove",
        "wt-1",
        AuthorityDomain::ProjectAuthority,
        "sha256-params-r",
        1,
        5_000,
        Some(agent("arch-1")),
        Some("g-plan".into()),
    )
    .unwrap();
    store.submit_request(req).unwrap();

    let missing = store.reject_request("req-missing", 1_000).unwrap_err();
    assert_eq!(missing.kind, "not_found");

    let rejected = store.reject_request("req-reject", 1_100).unwrap();
    assert_eq!(rejected.status, RequestStatus::Denied);
    assert_eq!(store.request("req-reject").unwrap().status, RequestStatus::Denied);

    let repeat = store.reject_request("req-reject", 1_200).unwrap_err();
    assert_eq!(repeat.kind, KIND_NEEDS_AUTHORITY);

    let expiring = OneTimeGrantRequest::new(
        "req-expire",
        agent("plan-1"),
        "worktree:merge_remove",
        "wt-1",
        AuthorityDomain::ProjectAuthority,
        "sha256-params-e",
        1,
        2_000,
        Some(agent("arch-1")),
        Some("g-plan".into()),
    )
    .unwrap();
    store.submit_request(expiring).unwrap();
    let expired_err = store.reject_request("req-expire", 2_000).unwrap_err();
    assert_eq!(expired_err.kind, KIND_NEEDS_AUTHORITY);
    assert_eq!(store.request("req-expire").unwrap().status, RequestStatus::Expired);
}

#[test]
fn independent_task_verification_blocks_driver_principal_and_human_self_signoff() {
    let mut store = AuthorityStore::new();
    store.insert_root_grant(architect_root("g-arch", agent("arch-1"))).unwrap();
    store.issue_derived_grant(planner_child("g-arch", "g-plan", agent("arch-1"), agent("plan-1")), 1_000).unwrap();
    store.insert_root_grant(architect_root("g-human", human("alice"))).unwrap();

    let agent_self = store
        .check_independent_task_verification(
            "node-99",
            &agent("plan-1"),
            &agent("plan-1"),
            "crates/herdr-core",
            AuthorityDomain::ProjectAuthority,
            1_000,
        )
        .unwrap_err();
    assert_eq!(agent_self.kind, KIND_SELF_VERIFICATION_DENIED);

    let human_self = store
        .check_independent_task_verification(
            "node-99",
            &human("alice"),
            &human("alice"),
            "crates/herdr-core",
            AuthorityDomain::ProjectAuthority,
            1_000,
        )
        .unwrap_err();
    assert_eq!(human_self.kind, KIND_SELF_VERIFICATION_DENIED);

    store
        .check_independent_task_verification(
            "node-99",
            &agent("plan-1"),
            &agent("arch-1"),
            "crates/herdr-core",
            AuthorityDomain::ProjectAuthority,
            1_000,
        )
        .expect("distinct principal with VerificationPassed=allow passes");

    store.record_code_write("node-99", &agent("arch-1"));
    let writer_denied = store
        .check_independent_task_verification(
            "node-99",
            &agent("plan-1"),
            &agent("arch-1"),
            "crates/herdr-core",
            AuthorityDomain::ProjectAuthority,
            1_000,
        )
        .unwrap_err();
    assert_eq!(writer_denied.kind, KIND_SELF_VERIFICATION_DENIED);

    assert_ne!(human("alice").label(), agent("alice").label());
    store
        .check_independent_task_verification(
            "node-100",
            &agent("alice"),
            &human("alice"),
            "crates/herdr-core",
            AuthorityDomain::ProjectAuthority,
            1_000,
        )
        .expect("distinct identity domains human:alice and agent:alice do not collide");
}
