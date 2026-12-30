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
