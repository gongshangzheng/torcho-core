use super::*;

pub(super) fn sample_run(change: &str, leaf: &str) -> crate::orchestration::run::Run {
    use crate::orchestration::run::{ClaimScope, ClaimSnapshot, ReclaimPolicy, Run, Survival, TaskRef};
    Run {
        run_id: "0123456789abcdef01234567".into(),
        node_uuid: "node-0123456789abcdef01234567".into(),
        agent_uuid: "agent-0123456789abcdef01234567".into(),
        attempt: 1,
        revision: 0,
        reclaim_policy: ReclaimPolicy::WhenDone,
        survival: Survival::EphemeralParent,
        role: "worker".into(),
        work_role: Some("executor".into()),
        task: TaskRef::openspec(change, leaf),
        acceptance: Vec::new(),
        acceptance_record: None,
        retained_attempts: Vec::new(),
        settlement: None,
        machine: None,
        terminal: Some("t1".into()),
        workspace_id: None,
        repo_id: Some("repo1".into()),
        claim: Some(ClaimSnapshot {
            scope: ClaimScope::Proven,
            files: vec!["z.rs".into()],
            resources: Vec::new(),
            position: Some("1.9".into()),
        }),
        handover_claim_change: None,
        capability_digest: None,
        capability_generation: None,
        bound_pid: None,
        bound_started_ms: None,
        parent_terminal: None,
        parent_exited_ms: None,
        handover: None,
        evidence: Default::default(),
        verify: None,
        report: Default::default(),
        last_exit: Default::default(),
        stop_evidence: None,
        rounds: Vec::new(),
        chain: None,
        outcome: None,
        created_ms: 1_000,
        updated_ms: 1_000,
        history: Vec::new(),
    }
}

pub(super) fn admitted_keys(plan: &Plan) -> Vec<(TaskKey, u32)> {
    let mut rows: Vec<(TaskKey, u32)> = plan
        .targets
        .iter()
        .flat_map(|target| target.ready.iter().map(|a| (a.key.clone(), a.slot)))
        .chain(plan.direct_ready.iter().map(|a| (a.key.clone(), a.slot)))
        .collect();
    rows.sort_by_key(|(_, slot)| *slot);
    rows
}

#[test]
fn mixed_sources_obey_source_order_and_window_full() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.2", &["b.rs"], &[]), leaf("1.1", &["a.rs"], &[]), leaf("1.3", &["d.rs"], &[])]),
    )]);
    let direct = vec![
        direct_candidate("zeta", &["z.rs"], &[], 1_000),
        direct_candidate("alpha", &["y.rs"], &[], 1_000),
        direct_candidate("mid", &["w.rs"], &[], 1_000),
    ];
    let sampled = Ok(sample(8_192, 0.1, 0.1, 4, Some(0)));
    let plan = derive_direct(&targets, &facts_of(Vec::new()), &graphs, &direct, &sampled);
    assert_eq!(plan.targets[0].capacity.as_ref().expect("capacity").window, 3);
    assert_eq!(
        admitted_keys(&plan),
        vec![
            (TaskKey::OpenSpec("c".into(), "id-1.1".into()), 0),
            (TaskKey::OpenSpec("c".into(), "id-1.2".into()), 1),
            (TaskKey::OpenSpec("c".into(), "id-1.3".into()), 2),
        ],
        "at the same instant graph leaves go first, by leaf id, and fill the whole window"
    );
    assert_eq!(plan.direct_not_admitted.len(), 3, "the three direct tasks exceed the window");
    assert!(
        plan.direct_not_admitted.iter().all(|held| held.reason == HeldReason::WindowFull),
        "candidates past the estimated window report window_full"
    );
    let json = serde_json::to_string(&plan).expect("serializes");
    assert!(!json.contains("capped"), "{json}");

    let earlier = vec![direct_candidate("zeta", &["z.rs"], &[], 500)];
    let plan = derive_direct(&targets, &facts_of(Vec::new()), &graphs, &earlier, &sampled);
    assert_eq!(
        admitted_keys(&plan)[0],
        (TaskKey::Direct("zeta".into()), 0),
        "the earliest ready task goes first whatever its source"
    );
}

#[test]
fn equal_identity_text_in_different_sources_both_admit() {
    let mut graph_leaf = leaf("1.1", &["a.rs"], &[]);
    graph_leaf.id = "check-readme".into();
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([("c".to_string(), source(vec![graph_leaf]))]);
    let direct = vec![direct_candidate("check-readme", &["b.rs"], &[], 1_000)];
    let plan =
        derive_direct(&targets, &facts_of(Vec::new()), &graphs, &direct, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
    assert_eq!(plan.admitted(), 2, "the same text in two sources is two tasks: {plan:?}");
    assert_eq!(plan.direct_ready[0].change, "");
    assert_eq!(plan.direct_ready[0].leaf, "check-readme");
    assert_eq!(
        plan.direct_ready[0].claim.files,
        vec!["b.rs".to_string()],
        "the direct claim is frozen on the admission"
    );
    assert_eq!(
        plan.targets[0].ready[0].claim.files,
        vec!["a.rs".to_string()],
        "the graph claim is frozen on the admission"
    );
}

#[test]
fn holders_from_both_sources_arbitrate_against_both_candidate_sources() {
    let targets = vec![target("c")];
    let sample_ok = Ok(sample(8_192, 0.1, 0.1, 4, Some(1)));

    // A direct holder blocks a graph candidate in its scope, and on a shared resource.
    let mut direct_holder = run_fact("directrun1", NodeState::Active, "", "check-x");
    direct_holder.key = TaskKey::Direct("check-x".into());
    direct_holder.repo_id = Some("repo1".into());
    direct_holder.claim = frozen(&["crates/x/**"], &["worktree/docs"], "check-x");
    direct_holder.terminal = Some("t1".into());
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![
            leaf("1.1", &["crates/x/a.rs"], &[]),
            leaf("1.2", &["other.rs"], &["worktree/docs"]),
            leaf("1.3", &["free.rs"], &[]),
        ]),
    )]);
    let facts = facts_of(vec![direct_holder]);
    let plan = derive(&targets, &facts, &graphs, &sample_ok);
    assert_eq!(plan.admitted(), 1, "only the disjoint leaf admits: {plan:?}");
    let held = &plan.targets[0].not_admitted;
    assert_eq!(held.len(), 2);
    assert_eq!(held[0].reason, HeldReason::WriteDomainConflict);
    assert!(held[0].detail.contains("directrun1"), "{}", held[0].detail);
    assert_eq!(held[1].reason, HeldReason::ResourceConflict);
    assert!(held[1].detail.contains("worktree/docs"), "{}", held[1].detail);

    // A graph holder blocks a direct candidate.
    let mut graph_holder = run_fact("graphrun1", NodeState::Active, "c", "id-1.1");
    graph_holder.repo_id = Some("repo1".into());
    graph_holder.claim = frozen(&["crates/x/**"], &[], "1.1");
    let facts = facts_of(vec![graph_holder]);
    let direct = vec![direct_candidate("check-x", &["crates/x/a.rs"], &[], 1_000)];
    let plan = derive_direct(&targets, &facts, &graphs, &direct, &sample_ok);
    assert_eq!(plan.direct_not_admitted.len(), 1);
    assert_eq!(plan.direct_not_admitted[0].reason, HeldReason::WriteDomainConflict);
    assert!(plan.direct_not_admitted[0].detail.contains("graphrun1"), "{}", plan.direct_not_admitted[0].detail);

    // The same holder in another repository blocks nobody.
    let mut foreign = run_fact("directrun2", NodeState::Active, "", "check-x");
    foreign.key = TaskKey::Direct("check-x".into());
    foreign.repo_id = Some("repo2".into());
    foreign.claim = frozen(&["crates/x/**"], &[], "check-x");
    let plan = derive_direct(&targets, &facts_of(vec![foreign]), &graphs, &direct, &sample_ok);
    assert_eq!(plan.admitted(), 3, "cross-repository claims never meet: {plan:?}");
}

#[test]
fn a_holder_keeps_its_frozen_claim_after_its_document_changes() {
    let targets = vec![target("c")];
    // The holder was admitted for crates/x/**; the document now says crates/y/**.
    let mut holder = run_fact("graphrun1", NodeState::Active, "c", "id-1.1");
    holder.repo_id = Some("repo1".into());
    holder.claim = frozen(&["crates/x/**"], &[], "1.1");
    let facts = facts_of(vec![holder]);
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![
            leaf("1.1", &["crates/y/**"], &[]),
            leaf("1.2", &["crates/x/a.rs"], &[]),
            leaf("1.3", &["crates/y/a.rs"], &[]),
        ]),
    )]);
    let plan = derive(&targets, &facts, &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(1))));
    let held: Vec<&Held> = plan.targets[0].not_admitted.iter().collect();
    assert_eq!(held.len(), 1, "only the leaf inside the frozen scope is held: {held:?}");
    assert_eq!(held[0].leaf, "id-1.2");
    assert!(held[0].detail.contains("graphrun1"), "{}", held[0].detail);
    assert_eq!(
        plan.targets[0].ready[0].leaf, "id-1.3",
        "the changed document does not extend the holder into crates/y"
    );
    for admission in &plan.targets[0].ready {
        assert_eq!(admission.repo_id, "repo1");
        assert!(!admission.claim.files.is_empty(), "graph admissions carry their frozen claim");
    }
}

#[test]
fn startup_and_sample_gates_hold_direct_candidates_too() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &["a.rs"], &[])]))]);
    let direct = vec![direct_candidate("check-x", &["b.rs"], &[], 1_000)];

    let unreconciled = Facts { startup_reconciled: false, ..facts_of(Vec::new()) };
    let plan = derive_direct(&targets, &unreconciled, &graphs, &direct, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
    assert_eq!(plan.admitted(), 0);
    assert_eq!(plan.direct_not_admitted[0].reason, HeldReason::StartupReconcilePending);

    let failure = Err(sample::unavailable("the probe failed"));
    let plan = derive_direct(&targets, &facts_of(Vec::new()), &graphs, &direct, &failure);
    assert_eq!(plan.admitted(), 0);
    assert_eq!(plan.direct_not_admitted[0].reason, HeldReason::SampleUnavailable);
    assert!(plan.direct_not_admitted[0].detail.contains("probe"), "{}", plan.direct_not_admitted[0].detail);
}

#[test]
fn chain_conflict_checks_the_whole_claim_union_and_names_the_step() {
    let first = frozen(&["src/a.rs"], &[], "one");
    let second = frozen(&["README.md"], &["shared-res"], "two");
    let fact = RunFact {
        run_id: "holderchain".into(),
        agent_uuid: "holderchain-agent".into(),
        attempt: 1,
        state: NodeState::Active,
        change: String::new(),
        leaf: "other".into(),
        key: TaskKey::Direct("other".into()),
        repo_id: Some("repo1".into()),
        claim: first.clone(),
        claims: vec![
            RunClaimFact {
                key: TaskKey::Direct("other".into()),
                leaf: "other".into(),
                position: "other".into(),
                claim: first,
            },
            RunClaimFact {
                key: TaskKey::Direct("holder-two".into()),
                leaf: "holder-two".into(),
                position: "holder-two".into(),
                claim: second,
            },
        ],
        terminal: Some("t1".into()),
        machine: None,
        workspace: Some("w1".into()),
        cause: None,
    };
    let facts = facts_of(vec![fact]);
    let steps = vec![
        ChainClaim {
            key: TaskKey::Direct("chain-one".into()),
            leaf: "chain-one".into(),
            position: "chain-one".into(),
            claim: frozen(&["src/b.rs"], &[], "chain-one"),
        },
        ChainClaim {
            key: TaskKey::Direct("chain-two".into()),
            leaf: "chain-two".into(),
            position: "chain-two".into(),
            claim: frozen(&["README.md"], &["shared-res"], "chain-two"),
        },
    ];
    let (index, conflict) = chain_conflict("repo1", &steps, &facts).expect("union conflict");
    assert_eq!(index, 1, "the second step intersects the holder's later claim");
    assert!(matches!(conflict.crash, graph::Crash::Resource { .. }), "{conflict:?}");
    assert_eq!(chain_active_key(&steps, &facts), None, "the chain's own keys are distinct from the holder's task keys");
    let mut colliding = steps;
    colliding[1].key = TaskKey::Direct("holder-two".into());
    assert_eq!(
        chain_active_key(&colliding, &facts),
        Some((1, "holderchain".into(), 1)),
        "a later step key already held by an active run is reported by index"
    );
    let overlapping = vec![
        ChainClaim {
            key: TaskKey::Direct("chain-one".into()),
            leaf: "chain-one".into(),
            position: "chain-one".into(),
            claim: frozen(&["shared.rs"], &[], "chain-one"),
        },
        ChainClaim {
            key: TaskKey::Direct("chain-two".into()),
            leaf: "chain-two".into(),
            position: "chain-two".into(),
            claim: frozen(&["shared.rs"], &[], "chain-two"),
        },
    ];
    assert!(
        chain_conflict("repo1", &overlapping, &facts_of(Vec::new())).is_none(),
        "claims overlapping inside one chain are allowed"
    );
}

#[test]
fn worktree_exclusivity_enforces_one_to_one_binding_and_read_only_escape() {
    let bind = check_worktree_exclusivity(&WorktreeExclusivityInput {
        worktree_uuid: "wt-1",
        generation: 1,
        state: WorktreeBindingState::Ready,
        current_holder_agent_uuid: None,
        candidate_agent_uuid: "agent-a",
        shared_write_domain: false,
        read_only: false,
    })
    .unwrap();
    assert_eq!(bind, ExclusivityDecision::BindAgentRequired);

    let same_holder = check_worktree_exclusivity(&WorktreeExclusivityInput {
        worktree_uuid: "wt-1",
        generation: 1,
        state: WorktreeBindingState::Leased,
        current_holder_agent_uuid: Some("agent-a"),
        candidate_agent_uuid: "agent-a",
        shared_write_domain: false,
        read_only: false,
    })
    .unwrap();
    assert_eq!(same_holder, ExclusivityDecision::SoleHolderMatched);

    let shared_conflict = check_worktree_exclusivity(&WorktreeExclusivityInput {
        worktree_uuid: "wt-1",
        generation: 2,
        state: WorktreeBindingState::Leased,
        current_holder_agent_uuid: Some("agent-a"),
        candidate_agent_uuid: "agent-b",
        shared_write_domain: true,
        read_only: false,
    })
    .unwrap_err();
    assert_eq!(shared_conflict.kind, KIND_HOLDER_CONFLICT);
    assert!(shared_conflict.message.contains("agent-a"));
    assert!(shared_conflict.message.contains("shared write domains"));

    let read_only = check_worktree_exclusivity(&WorktreeExclusivityInput {
        worktree_uuid: "wt-1",
        generation: 2,
        state: WorktreeBindingState::Leased,
        current_holder_agent_uuid: Some("agent-a"),
        candidate_agent_uuid: "agent-observer",
        shared_write_domain: false,
        read_only: true,
    })
    .unwrap();
    assert_eq!(read_only, ExclusivityDecision::ReadOnlyNoBinding);
}

#[test]
fn plan_scope_members_separates_parallel_worktrees_and_isolates_needs_authority() {
    use crate::orchestration::dispatch_scope::{DispatchScope, DispatchTopology, ResolvedMember};
    use crate::orchestration::run::authority::KIND_NEEDS_AUTHORITY;

    let m_local = ResolvedMember {
        key: TaskKey::Direct("local-edit".into()),
        title: None,
        claim: Some(frozen(&["docs/a.md"], &[], "1")),
        topology: DispatchTopology::ParallelDisjointWorktrees,
    };
    let m_whole = ResolvedMember {
        key: TaskKey::Direct("whole-edit".into()),
        title: None,
        claim: Some(ClaimSnapshot::whole_repository(Vec::new(), Vec::new())),
        topology: DispatchTopology::ParallelDisjointWorktrees,
    };
    let scope = DispatchScope::TaskSet {
        topology: DispatchTopology::ParallelDisjointWorktrees,
        members: vec![m_local.clone(), m_whole.clone()],
        edges: Vec::new(),
    };

    let plan = plan_scope_members(
        &scope,
        &[
            ScopeMemberPlanInput {
                member: m_local.clone(),
                agent_uuid: "agent-1".into(),
                worktree_uuid: "wt-1".into(),
                worktree_generation: 1,
                worktree_state: WorktreeBindingState::Ready,
                current_holder_agent_uuid: None,
                shared_write_domain: false,
                read_only: false,
                requires_authority_domain: None,
                explicitly_approved: false,
            },
            ScopeMemberPlanInput {
                member: m_whole,
                agent_uuid: "agent-2".into(),
                worktree_uuid: "wt-2".into(),
                worktree_generation: 1,
                worktree_state: WorktreeBindingState::Ready,
                current_holder_agent_uuid: None,
                shared_write_domain: false,
                read_only: false,
                requires_authority_domain: None,
                explicitly_approved: false,
            },
        ],
    )
    .unwrap();

    assert_eq!(plan.admitted.len(), 1);
    assert_eq!(plan.admitted[0].key, TaskKey::Direct("local-edit".into()));
    assert_eq!(plan.admitted[0].claim, Some(frozen(&["docs/a.md"], &[], "1")));
    assert_eq!(plan.admitted[0].exclusivity, ExclusivityDecision::BindAgentRequired);
    assert_eq!(plan.escalations.len(), 1);
    assert_eq!(plan.escalations[0].key, TaskKey::Direct("whole-edit".into()));
    assert_eq!(plan.escalations[0].hold.kind, KIND_NEEDS_AUTHORITY);

    let same_wt_err = plan_scope_members(
        &scope,
        &[
            ScopeMemberPlanInput {
                member: m_local.clone(),
                agent_uuid: "agent-1".into(),
                worktree_uuid: "wt-shared".into(),
                worktree_generation: 1,
                worktree_state: WorktreeBindingState::Ready,
                current_holder_agent_uuid: None,
                shared_write_domain: false,
                read_only: false,
                requires_authority_domain: None,
                explicitly_approved: false,
            },
            ScopeMemberPlanInput {
                member: m_local,
                agent_uuid: "agent-2".into(),
                worktree_uuid: "wt-shared".into(),
                worktree_generation: 1,
                worktree_state: WorktreeBindingState::Ready,
                current_holder_agent_uuid: None,
                shared_write_domain: false,
                read_only: false,
                requires_authority_domain: None,
                explicitly_approved: false,
            },
        ],
    )
    .unwrap_err();
    assert_eq!(same_wt_err.kind, KIND_HOLDER_CONFLICT);
}

#[test]
fn partial_scope_authority_isolates_allow_ask_and_deny_and_switches_roles_atomically() {
    use crate::orchestration::authority::{
        AuthorityDomain, AuthorityStore, GrantStatus, KIND_ATTENUATION_VIOLATION, KIND_NEEDS_AUTHORITY,
        KIND_PERMISSION_DENIED, PermissionGrant, PermissionRule, Principal,
    };
    use crate::orchestration::role_config::templates::builtin_templates;

    let arch = Principal::Agent("arch-1".into());
    let plan = Principal::Agent("plan-1".into());
    let exec = Principal::Agent("exec-1".into());
    let builtins = builtin_templates();

    let mut store = AuthorityStore::new();
    let arch_grant = PermissionGrant {
        grant_id: "g-arch".into(),
        parent_grant_id: None,
        issuer: Principal::Human("owner".into()),
        grantee: arch.clone(),
        domain: AuthorityDomain::ProjectAuthority,
        rules: builtins["Architect"].rules.iter().map(|(a, t)| PermissionRule::new(a.clone(), "*", *t)).collect(),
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
    };
    store.insert_root_grant(arch_grant).unwrap();

    let plan_grant = crate::orchestration::role_config::templates::expand_against_parent(
        &builtins["Planner"],
        store.grant("g-arch").unwrap(),
        "g-plan",
        plan.clone(),
        "crates",
        Some(8_000),
        Some(60),
        1_000,
    )
    .unwrap();
    store.issue_derived_grant(plan_grant, 1_000).unwrap();

    let exec_grant = crate::orchestration::role_config::templates::expand_against_parent(
        &builtins["Executor"],
        store.grant("g-plan").unwrap(),
        "g-exec",
        exec.clone(),
        "crates/herdr-core",
        Some(6_000),
        Some(20),
        1_000,
    )
    .unwrap();
    validate_admission_attenuation(&store, "g-plan", &exec_grant, 1_000).unwrap();
    store.issue_derived_grant(exec_grant, 1_000).unwrap();

    let outcomes = evaluate_partial_scope_authority(
        &store,
        &[
            PartialScopeMember {
                member_id: "m-allow",
                grantee: &plan,
                action: "code:write",
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
            },
            PartialScopeMember {
                member_id: "m-ask",
                grantee: &plan,
                action: "worktree:merge_remove",
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
            },
            PartialScopeMember {
                member_id: "m-deny",
                grantee: &plan,
                action: "git:push",
                scope: "crates/herdr-core",
                domain: AuthorityDomain::ProjectAuthority,
            },
        ],
        1_000,
    );
    assert!(matches!(&outcomes[0], MemberAuthorityOutcome::Admitted { member_id, .. } if member_id == "m-allow"));
    assert!(matches!(
        &outcomes[1],
        MemberAuthorityOutcome::AskHold { member_id, wait_reason, wait_owner, .. }
            if member_id == "m-ask" && wait_reason == KIND_NEEDS_AUTHORITY && *wait_owner == Some(arch.clone())
    ));
    assert!(matches!(
        &outcomes[2],
        MemberAuthorityOutcome::Denied { member_id, error_kind, .. }
            if member_id == "m-deny" && error_kind == KIND_PERMISSION_DENIED
    ));

    let bad_switch = switch_agent_role_atomic(
        &mut store,
        &RoleSwitchRequest {
            actor: &arch,
            target_agent: &plan,
            parent_grant_id: "g-arch",
            new_grant_id: "g-plan-bad",
            template: &builtins["Architect"],
            scope: "*",
            expires_at_ms: Some(10_000),
            budget_limit: Some(100),
            identity_prompt_override: None,
            worktree_uuid: Some("wt-1"),
            node_attempt: Some(2),
            now_ms: 1_100,
        },
    )
    .unwrap_err();
    assert_eq!(bad_switch.kind, KIND_ATTENUATION_VIOLATION);
    assert_eq!(store.grant("g-plan").unwrap().status, GrantStatus::Active);

    let pending_req = crate::orchestration::authority::OneTimeGrantRequest::new(
        "req-plan-pending",
        plan.clone(),
        "worktree:merge_remove",
        "crates/herdr-core",
        crate::orchestration::authority::AuthorityDomain::ProjectAuthority,
        "params-pending",
        1,
        5_000,
        Some(arch.clone()),
        Some("g-plan".into()),
    )
    .unwrap();
    store.submit_request(pending_req).unwrap();

    let receipt = switch_agent_role_atomic(
        &mut store,
        &RoleSwitchRequest {
            actor: &arch,
            target_agent: &plan,
            parent_grant_id: "g-arch",
            new_grant_id: "g-plan-verifier",
            template: &builtins["Verifier"],
            scope: "crates/herdr-core",
            expires_at_ms: Some(7_000),
            budget_limit: Some(30),
            identity_prompt_override: Some("切换到验收角色"),
            worktree_uuid: Some("wt-1"),
            node_attempt: Some(2),
            now_ms: 1_200,
        },
    )
    .unwrap();
    assert!(receipt.revoked_grants.contains(&"g-plan".into()));
    assert!(receipt.revoked_grants.contains(&"g-exec".into()));
    assert_eq!(receipt.revoked_requests, vec!["req-plan-pending"]);
    assert_eq!(
        store.request("req-plan-pending").unwrap().status,
        crate::orchestration::authority::RequestStatus::Revoked
    );
    assert_eq!(store.grant("g-plan").unwrap().status, GrantStatus::Revoked);
    assert_eq!(store.grant("g-exec").unwrap().status, GrantStatus::Revoked);
    assert_eq!(store.grant("g-plan-verifier").unwrap().status, GrantStatus::Active);
    assert_eq!(receipt.worktree_uuid_preserved.as_deref(), Some("wt-1"));
    assert_eq!(receipt.node_attempt_preserved, Some(2));
    assert!(receipt.derived_prompt.contains("切换到验收角色"));
    assert!(receipt.derived_prompt.contains("VerificationPassed (crates/herdr-core)"));
}

#[test]
fn self_switch_reparents_to_active_ancestor_and_failure_preserves_old_grant() {
    use crate::orchestration::authority::{AuthorityDomain, AuthorityStore, GrantStatus, PermissionGrant, PermissionRule, Principal};
    use crate::orchestration::role_config::templates::{builtin_templates, expand_against_parent};

    let templates = builtin_templates();
    let owner = Principal::Human("owner".into());
    let agent = Principal::Agent("agent".into());
    let mut store = AuthorityStore::new();
    let root = PermissionGrant {
        grant_id: "root".into(), parent_grant_id: None, issuer: owner.clone(), grantee: owner,
        domain: AuthorityDomain::ProjectAuthority,
        rules: templates["Architect"].rules.iter().map(|(action, tier)| PermissionRule::new(action.clone(), "*", *tier)).collect(),
        expires_at_ms: Some(10_000), budget_limit: Some(100), revocation_epoch: 0,
        one_time: false, consumed: false, status: GrantStatus::Active, bound_params_digest: None,
        preset: Some("Architect".into()), source: Some("builtin".into()), content_digest: None,
    };
    store.insert_root_grant(root).unwrap();
    let current = expand_against_parent(&templates["Architect"], store.grant("root").unwrap(), "current", agent.clone(), "crates", Some(8_000), Some(80), 100).unwrap();
    store.issue_derived_grant(current, 100).unwrap();
    let request = RoleSwitchRequest {
        actor: &agent, target_agent: &agent, parent_grant_id: "current", new_grant_id: "current",
        template: &templates["Verifier"], scope: "crates/core", expires_at_ms: Some(7_000), budget_limit: Some(50),
        identity_prompt_override: None, worktree_uuid: None, node_attempt: None, now_ms: 200,
    };
    assert!(switch_agent_role_atomic(&mut store, &request).is_err());
    assert_eq!(store.grant("current").unwrap().status, GrantStatus::Active);
    let receipt = switch_agent_role_atomic(&mut store, &RoleSwitchRequest { new_grant_id: "next", ..request }).unwrap();
    assert_eq!(receipt.revoked_grants, vec!["current"]);
    assert_eq!(store.grant("next").unwrap().parent_grant_id.as_deref(), Some("root"));
    assert_eq!(store.grant("next").unwrap().status, GrantStatus::Active);
    store.revoke_grant("root").unwrap();
    assert_eq!(store.grant("next").unwrap().status, GrantStatus::Revoked);
}
