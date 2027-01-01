use super::*;

// ---- batch admission (item 126, b1260103) ----

fn item(change: &str, leaf: &str, agent: &str, worktree: &str) -> BatchItem {
    BatchItem {
        key: TaskKey::OpenSpec(change.into(), leaf.into()),
        agent_uuid: agent.into(),
        worktree_uuid: worktree.into(),
        read_only: false,
        planner: false,
        claim: None,
    }
}

fn direct_item(task_id: &str, agent: &str, worktree: &str) -> BatchItem {
    BatchItem {
        key: TaskKey::Direct(task_id.into()),
        agent_uuid: agent.into(),
        worktree_uuid: worktree.into(),
        read_only: false,
        planner: false,
        claim: Some(frozen(&[&format!("{task_id}.rs")], &[], task_id)),
    }
}

fn holding(worktree: &str, state: WorktreeBindingState, holder: &str) -> WorktreeHolding {
    WorktreeHolding { worktree_uuid: worktree.into(), generation: 1, state, holder_agent_uuid: holder.into() }
}

fn derive_batch(
    items: &[BatchItem],
    graphs: &Graphs,
    facts: &Facts,
    holdings: &[WorktreeHolding],
    sampled: &Result<Sample, RpcError>,
) -> BatchPlan {
    with_lock(|| plan_batch(items, &[target("c")], facts, graphs, holdings, None, sampled))
}

fn batch_homes() -> Graphs {
    BTreeMap::from([(
        "c".to_string(),
        source(vec![
            leaf("1.1", &["a.rs"], &[]),
            leaf("1.2", &["b.rs"], &[]),
            leaf("1.3", &["c.rs"], &[]),
            leaf("1.4", &["d.rs"], &[]),
        ]),
    )])
}

fn roomy() -> Result<Sample, RpcError> {
    Ok(sample(8_192, 0.1, 0.1, 4, Some(0)))
}

#[test]
fn a_whole_batch_admits_with_slots_and_unselected_leaves_take_none() {
    let graphs = batch_homes();
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.3", "agent-c", "wt-c")];
    let plan = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(plan.admitted(), "{plan:?}");
    assert_eq!(plan.admitted.len(), 2);
    assert_eq!(plan.admitted[0].admission.key, TaskKey::OpenSpec("c".into(), "id-1.1".into()));
    assert_eq!(plan.admitted[0].admission.slot, 0);
    assert_eq!(plan.admitted[1].admission.key, TaskKey::OpenSpec("c".into(), "id-1.3".into()));
    assert_eq!(plan.admitted[1].admission.slot, 1);
    for admitted in &plan.admitted {
        assert_eq!(admitted.exclusivity, ExclusivityDecision::BindAgentRequired);
    }
    // 1.2 and 1.4 are startable in the graph but unselected: no slot, no admission.
    assert!(
        plan.admitted.iter().all(|admitted| admitted.admission.leaf != "id-1.2" && admitted.admission.leaf != "id-1.4")
    );
}

#[test]
fn a_blocked_or_closed_or_missing_leaf_refuses_the_whole_batch_with_its_own_reason() {
    let mut graphs = batch_homes();
    let GraphFacts { leaves, .. } = graphs.get_mut("c").unwrap().as_mut().unwrap();
    leaves[1].entry.ready = false;
    leaves[1].entry.blocked_by =
        vec![crate::orchestration::graph::Blocker { dependency: "id-1.1".into(), reason: "must finish first".into() }];
    leaves[2].delivery.closed = true;

    let items = vec![
        item("c", "id-1.1", "agent-a", "wt-a"),
        item("c", "id-1.2", "agent-b", "wt-b"),
        item("c", "id-1.3", "agent-c", "wt-c"),
        item("c", "id-9.9", "agent-z", "wt-z"),
    ];
    let plan = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted(), "{plan:?}");
    assert!(plan.admitted.is_empty(), "a refused batch reserves nothing: {plan:?}");
    let reason_of =
        |key: &TaskKey| plan.held.iter().find(|held| held.key == *key).map(|held| (held.reason, held.detail.clone()));
    assert_eq!(reason_of(&TaskKey::OpenSpec("c".into(), "id-1.1".into())), None, "the ready leaf itself is not blamed");
    let blocked = reason_of(&TaskKey::OpenSpec("c".into(), "id-1.2".into())).expect("blocked leaf reported");
    assert_eq!(blocked.0, HeldReason::DependencyNotReady);
    assert!(blocked.1.contains("id-1.1"), "{}", blocked.1);
    let closed = reason_of(&TaskKey::OpenSpec("c".into(), "id-1.3".into())).expect("closed leaf reported");
    assert_eq!(closed.0, HeldReason::DependencyNotReady);
    assert!(closed.1.contains("closed"), "{}", closed.1);
    let missing = reason_of(&TaskKey::OpenSpec("c".into(), "id-9.9".into())).expect("missing leaf reported");
    assert_eq!(missing.0, HeldReason::DependencyNotReady);
    assert!(missing.1.contains("not in the graph"), "{}", missing.1);
}

#[test]
fn batch_write_domain_conflicts_name_the_sibling_holder_and_reserve_nothing() {
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["crates/x/**"], &[]), leaf("1.2", &["crates/x/a.rs"], &[])]),
    )]);
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.2", "agent-b", "wt-b")];
    let plan = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    assert_eq!(plan.held.len(), 1);
    assert_eq!(plan.held[0].key, TaskKey::OpenSpec("c".into(), "id-1.2".into()));
    assert_eq!(plan.held[0].reason, HeldReason::WriteDomainConflict);
    let conflict = plan.held[0].conflict.as_ref().expect("conflict carried");
    assert_eq!(
        conflict.holder,
        crate::orchestration::graph::HeldBy::Leaf { leaf: "id-1.1".into(), position: "1.1".into() }
    );
    assert_eq!(plan.held[0].detail, conflict.detail());

    let holdings = vec![holding("wt-leased", WorktreeBindingState::Leased, "agent-owner")];
    let both = vec![item("c", "id-1.1", "agent-new", "wt-leased"), item("c", "id-1.2", "agent-b", "wt-free")];
    let plan = derive_batch(&both, &graphs, &facts_of(Vec::new()), &holdings, &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    let by_key: BTreeMap<TaskKey, HeldReason> = plan.held.iter().map(|held| (held.key.clone(), held.reason)).collect();
    assert_eq!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.1".into())], HeldReason::WorktreeExclusivity);
    assert_eq!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.2".into())], HeldReason::WriteDomainConflict);
}

#[test]
fn batch_arbitrates_against_active_runs_for_write_domain_and_resource() {
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["a.rs"], &["shared-cargo"]), leaf("1.2", &["crates/y/**"], &[])]),
    )]);
    let mut writer = run_fact("run-writer", NodeState::Active, "c", "id-old");
    writer.repo_id = Some("repo1".into());
    writer.claim = frozen(&["crates/y/**"], &[], "old");
    let mut cargo_holder = run_fact("run-cargo", NodeState::Pending, "c", "id-cargo");
    cargo_holder.repo_id = Some("repo1".into());
    cargo_holder.claim = frozen(&["zz.rs"], &["shared-cargo"], "cargo");
    let facts = facts_of(vec![writer, cargo_holder]);
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.2", "agent-b", "wt-b")];
    let plan = derive_batch(&items, &graphs, &facts, &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    let by_key: BTreeMap<TaskKey, &Held> = plan.held.iter().map(|held| (held.key.clone(), held)).collect();
    assert_eq!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.1".into())].reason, HeldReason::ResourceConflict);
    assert!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.1".into())].detail.contains("shared-cargo"));
    assert_eq!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.2".into())].reason, HeldReason::WriteDomainConflict);
    assert!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.2".into())].detail.contains("run-writer"));
}

#[test]
fn a_task_key_already_held_by_an_active_run_is_refused() {
    let graphs = batch_homes();
    let mut holder = run_fact("run-holder", NodeState::Pending, "c", "id-1.1");
    holder.repo_id = Some("repo1".into());
    holder.claim = frozen(&["a.rs"], &[], "1.1");
    let facts = facts_of(vec![holder]);
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a")];
    let plan = derive_batch(&items, &graphs, &facts, &[], &roomy());
    assert!(!plan.admitted());
    assert_eq!(plan.held[0].reason, HeldReason::TaskKeyHeld);
    assert!(plan.held[0].detail.contains("run-holder"));
}

#[test]
fn a_task_selected_twice_is_refused_as_held_by_its_sibling() {
    let graphs = batch_homes();
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.1", "agent-b", "wt-b")];
    let plan = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    assert_eq!(plan.held.len(), 1);
    assert_eq!(plan.held[0].reason, HeldReason::TaskKeyHeld);
    assert!(plan.held[0].detail.contains("selected twice"), "{}", plan.held[0].detail);
}

#[test]
fn the_whole_batch_must_fit_the_window_or_nothing_starts() {
    let graphs = batch_homes();
    let items = vec![
        item("c", "id-1.1", "agent-a", "wt-a"),
        item("c", "id-1.2", "agent-b", "wt-b"),
        item("c", "id-1.3", "agent-c", "wt-c"),
    ];
    let window_of_two = Ok(sample(4_096, 0.1, 0.1, 4, Some(0)));
    let plan = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &window_of_two);
    assert_eq!(plan.capacity.as_ref().unwrap().window, 2);
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty(), "no subset of two starts: {plan:?}");
    assert_eq!(plan.held.len(), 3, "every item is reported");
    for held in &plan.held {
        assert_eq!(held.reason, HeldReason::WindowFull);
        assert!(held.detail.contains("needs 3 slots"), "{}", held.detail);
        assert!(held.detail.contains("holds 2"), "{}", held.detail);
    }
    let shrunk = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &Ok(sample(512, 0.1, 0.1, 4, Some(0))));
    assert!(!shrunk.admitted());
    assert!(shrunk.admitted.is_empty(), "resource pressure must leave zero reservations: {shrunk:?}");
    assert_eq!(shrunk.held.len(), 3);
    assert!(shrunk.held.iter().all(|held| held.reason == HeldReason::ResourcePressure));

    let cpu_floor = derive_batch(
        &items,
        &graphs,
        &facts_of(Vec::new()),
        &[],
        &Ok(sample_with_cpu(8_192, 0.1, 0.1, 4, 10, Some(0))),
    );
    assert!(!cpu_floor.admitted());
    assert!(cpu_floor.admitted.is_empty(), "CPU pressure must leave zero reservations: {cpu_floor:?}");
    assert_eq!(cpu_floor.held.len(), 3);
    assert!(cpu_floor.held.iter().all(|held| held.reason == HeldReason::ResourcePressure));
}

#[test]
fn worktree_exclusivity_is_bidirectional_across_siblings_and_active_agents() {
    let graphs = batch_homes();

    // Two siblings, different agents, one worktree.
    let dup = vec![item("c", "id-1.1", "agent-a", "wt-same"), item("c", "id-1.2", "agent-b", "wt-same")];
    let plan = derive_batch(&dup, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted());
    let held = &plan.held[0];
    assert_eq!(held.reason, HeldReason::WorktreeExclusivity);
    assert!(held.detail.contains("agent-a") && held.detail.contains("agent-b"), "{}", held.detail);

    // One agent, two worktrees.
    let split = vec![item("c", "id-1.1", "agent-a", "wt-1"), item("c", "id-1.2", "agent-a", "wt-2")];
    let plan = derive_batch(&split, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    assert!(
        plan.held
            .iter()
            .any(|held| held.reason == HeldReason::WorktreeExclusivity && held.detail.contains("two worktrees"))
    );

    // Same agent, same worktree across two batch items refuses with an explicit message.
    let same_pair = vec![item("c", "id-1.1", "agent-a", "wt-1"), item("c", "id-1.2", "agent-a", "wt-1")];
    let plan = derive_batch(&same_pair, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    assert!(
        plan.held
            .iter()
            .any(|held| held.reason == HeldReason::WorktreeExclusivity && held.detail.contains("same agent"))
    );

    // An active agent already holding a Leased worktree cannot bind a second worktree.
    let leased_owner = vec![holding("wt-leased", WorktreeBindingState::Leased, "agent-owner")];
    let rebind = vec![item("c", "id-1.1", "agent-owner", "wt-other")];
    let plan = derive_batch(&rebind, &graphs, &facts_of(Vec::new()), &leased_owner, &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    assert_eq!(plan.held[0].reason, HeldReason::WorktreeExclusivity);
    assert!(plan.held[0].detail.contains("wt-leased"), "{}", plan.held[0].detail);

    // A Leased worktree held by a different active agent refuses; the same agent passes as sole holder.
    let holdings = vec![holding("wt-leased", WorktreeBindingState::Leased, "agent-owner")];
    let against = vec![item("c", "id-1.1", "agent-new", "wt-leased"), item("c", "id-1.2", "agent-a", "wt-free")];
    let plan = derive_batch(&against, &graphs, &facts_of(Vec::new()), &holdings, &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty(), "the sibling on the free worktree is not started alone");
    let refused = plan.held.iter().find(|held| held.key == TaskKey::OpenSpec("c".into(), "id-1.1".into())).unwrap();
    assert_eq!(refused.reason, HeldReason::WorktreeExclusivity);
    assert!(refused.detail.contains("agent-owner"), "{}", refused.detail);

    let sole = vec![item("c", "id-1.1", "agent-owner", "wt-leased")];
    let plan = derive_batch(&sole, &graphs, &facts_of(Vec::new()), &holdings, &roomy());
    assert!(plan.admitted(), "{plan:?}");
    assert_eq!(plan.admitted[0].exclusivity, ExclusivityDecision::SoleHolderMatched);

    // A Retained worktree still recording a holder requires BindAgent after release.
    let stale_holdings = vec![holding("wt-retained", WorktreeBindingState::Retained, "agent-stale")];
    let stale = vec![item("c", "id-1.2", "agent-b", "wt-retained")];
    let plan = derive_batch(&stale, &graphs, &facts_of(Vec::new()), &stale_holdings, &roomy());
    assert!(!plan.admitted());
    assert!(plan.held[0].detail.contains("agent-stale"), "{}", plan.held[0].detail);
    let released = vec![holding("wt-retained", WorktreeBindingState::Retained, "")];
    let plan = derive_batch(&stale, &graphs, &facts_of(Vec::new()), &released, &roomy());
    assert!(plan.admitted(), "an empty holder on Retained means released: {plan:?}");
    assert_eq!(plan.admitted[0].exclusivity, ExclusivityDecision::BindAgentRequired);

    // Read-only items do not bind and never trip the sibling check.
    let mut observer = item("c", "id-1.2", "agent-observer", "wt-1");
    observer.read_only = true;
    let ro = vec![item("c", "id-1.1", "agent-a", "wt-1"), observer];
    let plan = derive_batch(&ro, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(plan.admitted(), "{plan:?}");
    assert_eq!(plan.admitted[1].exclusivity, ExclusivityDecision::ReadOnlyNoBinding);
}

#[test]
fn a_frozen_scope_refuses_every_item_outside_it() {
    use crate::orchestration::dispatch_scope::{DispatchScope, DispatchTopology, ResolvedMember};
    let graphs = batch_homes();
    let inside = TaskKey::OpenSpec("c".into(), "id-1.1".into());
    let scope = DispatchScope::TaskSet {
        topology: DispatchTopology::ParallelDisjointWorktrees,
        members: vec![ResolvedMember {
            key: inside.clone(),
            title: None,
            claim: None,
            topology: DispatchTopology::ParallelDisjointWorktrees,
        }],
        edges: Vec::new(),
    };
    let batch_scope = BatchScope { scope: &scope, change_members: BTreeSet::new() };
    let items = vec![
        item("c", "id-1.1", "agent-a", "wt-a"),
        item("c", "id-1.2", "agent-b", "wt-b"),
        direct_item("adhoc", "agent-d", "wt-d"),
    ];
    let plan = with_lock(|| {
        plan_batch(&items, &[target("c")], &facts_of(Vec::new()), &graphs, &[], Some(&batch_scope), &roomy())
    });
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    let by_key: BTreeMap<TaskKey, &Held> = plan.held.iter().map(|held| (held.key.clone(), held)).collect();
    assert!(!by_key.contains_key(&inside));
    assert_eq!(by_key[&TaskKey::OpenSpec("c".into(), "id-1.2".into())].reason, HeldReason::ScopeViolation);
    assert_eq!(by_key[&TaskKey::Direct("adhoc".into())].reason, HeldReason::ScopeViolation);
    assert_eq!(by_key[&TaskKey::Direct("adhoc".into())].leaf, "adhoc");

    let change_scope =
        DispatchScope::Change { change: "c".into(), topology: DispatchTopology::ParallelDisjointWorktrees };
    let wrong_change = TaskKey::OpenSpec("other".into(), "id-1.1".into());
    let direct_key = TaskKey::Direct("adhoc".into());
    let batch_scope = BatchScope {
        scope: &change_scope,
        change_members: BTreeSet::from([inside.clone(), wrong_change.clone(), direct_key.clone()]),
    };
    let mut mixed_graphs = graphs;
    mixed_graphs.insert("other".into(), source(vec![leaf("1.1", &["o.rs"], &[])]));
    let mixed_items = vec![
        item("c", "id-1.1", "agent-a", "wt-a"),
        item("other", "id-1.1", "agent-o", "wt-o"),
        direct_item("adhoc", "agent-d", "wt-d"),
    ];
    let plan = with_lock(|| {
        plan_batch(
            &mixed_items,
            &[target("c"), target("other")],
            &facts_of(Vec::new()),
            &mixed_graphs,
            &[],
            Some(&batch_scope),
            &roomy(),
        )
    });
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    let by_key: BTreeMap<TaskKey, &Held> = plan.held.iter().map(|held| (held.key.clone(), held)).collect();
    assert!(!by_key.contains_key(&inside));
    assert_eq!(by_key[&wrong_change].reason, HeldReason::ScopeViolation);
    assert_eq!(by_key[&direct_key].reason, HeldReason::ScopeViolation);
}

#[test]
fn a_frozen_member_claim_refuses_wider_batch_item_claims() {
    use crate::orchestration::dispatch_scope::{DispatchScope, DispatchTopology, ResolvedMember};
    let key = TaskKey::Direct("scoped-direct".into());
    let scope = DispatchScope::TaskSet {
        topology: DispatchTopology::ParallelDisjointWorktrees,
        members: vec![ResolvedMember {
            key: key.clone(),
            title: None,
            claim: Some(frozen(&["crates/a/**"], &[], "scoped-direct")),
            topology: DispatchTopology::ParallelDisjointWorktrees,
        }],
        edges: Vec::new(),
    };
    let batch_scope = BatchScope { scope: &scope, change_members: BTreeSet::new() };
    let empty_graphs = BTreeMap::new();

    let mut narrow = direct_item("scoped-direct", "agent-a", "wt-a");
    narrow.claim = Some(frozen(&["crates/a/lib.rs"], &[], "scoped-direct"));
    let plan = with_lock(|| {
        plan_batch(&[narrow], &[target("c")], &facts_of(Vec::new()), &empty_graphs, &[], Some(&batch_scope), &roomy())
    });
    assert!(plan.admitted(), "{plan:?}");

    let mut wider = direct_item("scoped-direct", "agent-a", "wt-a");
    wider.claim = Some(frozen(&["crates/b/lib.rs"], &[], "scoped-direct"));
    let plan = with_lock(|| {
        plan_batch(&[wider], &[target("c")], &facts_of(Vec::new()), &empty_graphs, &[], Some(&batch_scope), &roomy())
    });
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    assert_eq!(plan.held[0].reason, HeldReason::ScopeViolation);
    assert!(plan.held[0].detail.contains("crates/b/lib.rs"), "{}", plan.held[0].detail);

    let mut whole = direct_item("scoped-direct", "agent-a", "wt-a");
    whole.claim = Some(ClaimSnapshot::whole_repository(Vec::new(), Vec::new()));
    let plan = with_lock(|| {
        plan_batch(&[whole], &[target("c")], &facts_of(Vec::new()), &empty_graphs, &[], Some(&batch_scope), &roomy())
    });
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    assert_eq!(plan.held[0].reason, HeldReason::ScopeViolation);

    let unscoped_scope = DispatchScope::Task(ResolvedMember {
        key,
        title: None,
        claim: Some(ClaimSnapshot { scope: ClaimScope::Unscoped, files: Vec::new(), resources: Vec::new(), position: None }),
        topology: DispatchTopology::ParallelDisjointWorktrees,
    });
    let unscoped_batch_scope = BatchScope { scope: &unscoped_scope, change_members: BTreeSet::new() };
    let mut proven = direct_item("scoped-direct", "agent-a", "wt-a");
    proven.claim = Some(frozen(&["crates/a/lib.rs"], &[], "scoped-direct"));
    let plan = with_lock(|| {
        plan_batch(
            &[proven],
            &[target("c")],
            &facts_of(Vec::new()),
            &empty_graphs,
            &[],
            Some(&unscoped_batch_scope),
            &roomy(),
        )
    });
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty());
    assert_eq!(plan.held[0].reason, HeldReason::ScopeViolation);
}

#[test]
fn a_planner_takes_no_slot_but_its_write_domain_still_arbitrates() {
    let graphs = batch_homes();
    let mut planner = direct_item("plan-docs", "agent-planner", "wt-plan");
    planner.planner = true;
    let workers = vec![planner, item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.2", "agent-b", "wt-b")];
    let window_of_two = Ok(sample(4_096, 0.1, 0.1, 4, Some(0)));
    let plan = derive_batch(&workers, &graphs, &facts_of(Vec::new()), &[], &window_of_two);
    assert_eq!(plan.capacity.as_ref().unwrap().window, 2);
    assert!(plan.admitted(), "{plan:?}");
    assert_eq!(plan.admitted.len(), 3);
    let planner_admission =
        plan.admitted.iter().find(|admitted| admitted.admission.key == TaskKey::Direct("plan-docs".into())).unwrap();
    assert_eq!(planner_admission.admission.slot, 0, "a planner occupies no execution slot");
    let slots: Vec<u32> = plan
        .admitted
        .iter()
        .filter(|admitted| admitted.admission.key != TaskKey::Direct("plan-docs".into()))
        .map(|admitted| admitted.admission.slot)
        .collect();
    assert_eq!(slots, vec![0, 1], "only the two workers consume the window of two");

    // A planner whose planning output intersects a worker's write domain is a conflict.
    let mut overlapping = direct_item("plan-docs", "agent-planner", "wt-plan");
    overlapping.planner = true;
    overlapping.claim = Some(frozen(&["a.rs"], &[], "plan-docs"));
    let conflict = vec![overlapping, item("c", "id-1.1", "agent-a", "wt-a")];
    let plan = derive_batch(&conflict, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.held.iter().any(|held| held.reason == HeldReason::WriteDomainConflict));
}

#[test]
fn a_planner_key_held_by_an_active_run_does_not_block_the_batch() {
    let graphs = batch_homes();
    let mut holder = run_fact("run-planner", NodeState::Active, "c", "id-1.1");
    holder.repo_id = Some("repo1".into());
    holder.claim = frozen(&["plan/**"], &[], "1.1");
    let facts = facts_of(vec![holder]);
    let mut planner = item("c", "id-1.1", "agent-planner", "wt-plan");
    planner.planner = true;
    let plan = derive_batch(&[planner], &graphs, &facts, &[], &roomy());
    assert!(plan.admitted(), "{plan:?}");
}

#[test]
fn startup_sample_and_unaccepted_change_gates_apply_to_the_whole_batch() {
    let graphs = batch_homes();
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.2", "agent-b", "wt-b")];

    let unreconciled = Facts { startup_reconciled: false, ..facts_of(Vec::new()) };
    let plan = derive_batch(&items, &graphs, &unreconciled, &[], &roomy());
    assert!(plan.held.len() == 2 && plan.held.iter().all(|held| held.reason == HeldReason::StartupReconcilePending));

    let plan = derive_batch(
        &items,
        &graphs,
        &facts_of(Vec::new()),
        &[],
        &Err(RpcError::new(KIND_SAMPLE, "no sample", "retry")),
    );
    assert!(plan.held.len() == 2 && plan.held.iter().all(|held| held.reason == HeldReason::SampleUnavailable));

    let unaccepted = BTreeMap::from([(
        "c".to_string(),
        Ok(GraphFacts {
            leaves: graphs["c"].as_ref().unwrap().leaves.clone(),
            accepted: Err(RpcError::new(graph::KIND_UNACCEPTED, "artifacts not accepted", "accept first")),
        }),
    )]);
    let plan = derive_batch(&items, &unaccepted, &facts_of(Vec::new()), &[], &roomy());
    assert!(plan.held.len() == 2 && plan.held.iter().all(|held| held.reason == HeldReason::ArtifactsNotAccepted));
}

#[test]
fn mixed_openspec_and_direct_items_admit_together_in_input_order() {
    let graphs = batch_homes();
    let items = vec![direct_item("alpha", "agent-x", "wt-x"), item("c", "id-1.1", "agent-a", "wt-a")];
    let plan = derive_batch(&items, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(plan.admitted(), "{plan:?}");
    assert_eq!(plan.admitted[0].admission.key, TaskKey::Direct("alpha".into()));
    assert_eq!(plan.admitted[0].admission.slot, 0);
    assert_eq!(plan.admitted[1].admission.key, TaskKey::OpenSpec("c".into(), "id-1.1".into()));
    assert_eq!(plan.admitted[1].admission.slot, 1);
    assert_eq!(plan.admitted[0].admission.claim, frozen(&["alpha.rs"], &[], "alpha"));
}

fn scoped_facts(scopes: &[(&str, WriteScope)]) -> Facts {
    let mut facts = facts_of(Vec::new());
    facts.agent_scopes = scopes.iter().map(|(agent, scope)| (agent.to_string(), scope.clone())).collect();
    facts
}

#[test]
fn write_scope_holds_out_of_scope_candidates_before_conflict_and_window() {
    let facts = scoped_facts(&[("agent-1", WriteScope::Patterns(vec!["crates/**".into()]))]);
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["docs/readme.md"], &[]), leaf("1.2", &["crates/x/a.rs"], &[])]),
    )]);
    let roomy = derive(&targets, &facts, &graphs, &Ok(sample(8_192, 0.1, 0.1, 4, Some(0))));
    let result = &roomy.targets[0];
    assert_eq!(result.ready.len(), 1, "{result:?}");
    assert_eq!(result.ready[0].leaf, "id-1.2");
    assert_eq!(result.not_admitted.len(), 1, "{result:?}");
    let held = &result.not_admitted[0];
    assert_eq!(held.leaf, "id-1.1");
    assert_eq!(held.reason, HeldReason::WriteScopeOutOfScope);
    assert_eq!(held.reason.name(), "write_scope_out_of_scope");
    assert!(held.detail.contains("docs/readme.md"), "{}", held.detail);
    assert!(held.conflict.is_none(), "an out-of-scope candidate never enters conflict arbitration");

    let tight = derive(&targets, &facts, &graphs, &Ok(sample(1_024, 0.1, 0.1, 4, Some(0))));
    let result = &tight.targets[0];
    let reason_of = |leaf: &str| result.not_admitted.iter().find(|held| held.leaf == leaf).map(|held| held.reason);
    assert_eq!(reason_of("id-1.1"), Some(HeldReason::WriteScopeOutOfScope), "write scope runs before capacity");
    assert_eq!(reason_of("id-1.2"), Some(HeldReason::ResourcePressure));
}

#[test]
fn write_scope_out_of_scope_candidate_skips_conflict_arbitration() {
    let mut facts = facts_of(vec![run_fact("run-holder", NodeState::Active, "c", "id-holder")]);
    facts.agent_scopes =
        BTreeMap::from([("agent-1".to_string(), WriteScope::Patterns(vec!["crates/**".into()]))]);
    let targets = vec![target("c")];
    let graphs =
        BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &["docs/readme.md"], &[])]))]);

    let plan = derive(&targets, &facts, &graphs, &roomy());
    let held = &plan.targets[0].not_admitted[0];
    assert_eq!(held.reason, HeldReason::WriteScopeOutOfScope);
    assert!(held.conflict.is_none(), "an out-of-scope candidate never reaches first_conflict");
}

#[test]
fn write_scope_unscoped_tasks_need_whole_repository_and_read_only_agents_do_not_check() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &[], &[])]))]);
    let sampled = Ok(sample(8_192, 0.1, 0.1, 4, Some(0)));

    let patterns = scoped_facts(&[("agent-1", WriteScope::Patterns(vec!["crates/**".into()]))]);
    let plan = derive(&targets, &patterns, &graphs, &sampled);
    let held = &plan.targets[0].not_admitted[0];
    assert_eq!(held.reason, HeldReason::WriteScopeOutOfScope);
    assert!(held.detail.contains("whole_repository"), "{}", held.detail);
    assert!(plan.targets[0].ready.is_empty());

    let whole = scoped_facts(&[("agent-1", WriteScope::WholeRepository)]);
    let plan = derive(&targets, &whole, &graphs, &sampled);
    assert_eq!(plan.targets[0].ready.len(), 1, "a whole_repository scope claims an unscoped leaf");

    let read_only = scoped_facts(&[("agent-ro", WriteScope::Empty)]);
    let plan = derive(&targets, &read_only, &graphs, &sampled);
    assert_eq!(plan.targets[0].ready.len(), 1, "read-only agents do not take part in the write check");

    let direct = vec![direct_candidate("alpha", &["docs/a.md"], &[], 10)];
    let empty_graphs = BTreeMap::new();
    let plan = derive_direct(&[], &patterns, &empty_graphs, &direct, &sampled);
    let held = &plan.direct_not_admitted[0];
    assert_eq!(held.reason, HeldReason::WriteScopeOutOfScope);
    assert!(held.detail.contains("docs/a.md"), "{}", held.detail);
    let unrestricted = derive_direct(&[], &facts_of(Vec::new()), &empty_graphs, &direct, &sampled);
    assert_eq!(unrestricted.direct_ready.len(), 1, "no agent scopes means no scope constraint");
}

#[test]
fn batch_items_out_of_write_scope_are_held_before_conflict_and_window() {
    let graphs = BTreeMap::from([(
        "c".to_string(),
        source(vec![leaf("1.1", &["docs/a.md"], &[]), leaf("1.2", &["crates/a/x.rs"], &[])]),
    )]);
    let facts = scoped_facts(&[("agent-a", WriteScope::Patterns(vec!["crates/a/**".into()]))]);
    let items = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.2", "agent-a", "wt-a2")];
    let plan = derive_batch(&items, &graphs, &facts, &[], &roomy());
    assert!(!plan.admitted());
    assert!(plan.admitted.is_empty(), "an out-of-scope item refuses the whole batch");
    let held = plan.held.iter().find(|held| held.key == TaskKey::OpenSpec("c".into(), "id-1.1".into())).expect("held");
    assert_eq!(held.reason, HeldReason::WriteScopeOutOfScope);
    assert!(held.detail.contains("docs/a.md"), "{}", held.detail);
    assert!(held.conflict.is_none(), "no conflict arbitration for an out-of-scope item");

    let tight = derive_batch(&items, &graphs, &facts, &[], &Ok(sample(1_024, 0.1, 0.1, 4, Some(0))));
    let held = tight.held.iter().find(|held| held.key == TaskKey::OpenSpec("c".into(), "id-1.1".into())).unwrap();
    assert_eq!(held.reason, HeldReason::WriteScopeOutOfScope, "write scope runs before capacity");

    let separate = vec![item("c", "id-1.1", "agent-a", "wt-a"), item("c", "id-1.2", "agent-b", "wt-b")];
    let uncovered = derive_batch(&separate, &graphs, &facts_of(Vec::new()), &[], &roomy());
    assert!(uncovered.admitted(), "no agent scopes means no scope constraint: {uncovered:?}");
}

#[test]
fn agent_scopes_gather_effective_snapshots_of_non_terminal_runs_and_skip_read_only() {
    use crate::orchestration::authority::{
        AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, PermissionTier,
    };

    let grant = |id: &str, agent: &str, rules: Vec<PermissionRule>| PermissionGrant {
        grant_id: id.into(),
        parent_grant_id: None,
        issuer: crate::orchestration::authority::Principal::Human("owner".into()),
        grantee: crate::orchestration::authority::Principal::Agent(agent.into()),
        domain: AuthorityDomain::ProjectAuthority,
        rules,
        expires_at_ms: None,
        budget_limit: None,
        revocation_epoch: 0,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: None,
        source: None,
        content_digest: None,
    };
    let mut authority = AuthorityStore::new();
    authority
        .insert_root_grant(grant(
            "g-writer",
            "run-planner",
            vec![PermissionRule::new("code:write", "crates/**", PermissionTier::Allow)],
        ))
        .unwrap();
    authority
        .insert_root_grant(grant(
            "g-reader",
            "run-reader",
            vec![PermissionRule::new("repo:read", "*", PermissionTier::Allow)],
        ))
        .unwrap();
    authority
        .insert_root_grant(grant(
            "g-finished",
            "run-finished",
            vec![PermissionRule::new("code:write", "crates/**", PermissionTier::Allow)],
        ))
        .unwrap();
    let runs = vec![
        run_fact("run-planner", NodeState::Active, "c", "id-1.1"),
        run_fact("run-reader", NodeState::Active, "c", "id-1.2"),
        run_fact("run-finished", NodeState::Completed, "c", "id-1.3"),
    ];
    let scopes = gather_agent_scopes(&authority, &runs, 1_000);
    assert_eq!(scopes.len(), 1, "{scopes:?}");
    assert_eq!(scopes["run-planner"], WriteScope::Patterns(vec!["crates/**".into()]));
    assert!(!scopes.contains_key("run-reader"), "a read-only agent stays out of write checks");
    assert!(!scopes.contains_key("run-finished"), "terminal runs carry no live write scope");
}

fn idle_agent_fact(agent: &str, worktree: &str, holder: Option<&str>, write_scope: WriteScope) -> IdleAgentFact {
    IdleAgentFact {
        agent_uuid: agent.into(),
        worktree_uuid: worktree.into(),
        holder_agent_uuid: holder.map(str::to_string),
        write_scope,
    }
}

fn reuse_facts(runs: Vec<RunFact>, idle_agents: Vec<IdleAgentFact>, reuse_idle_agent_by_write_scope: bool) -> Facts {
    Facts { reuse_idle_agent_by_write_scope, idle_agents, ..facts_of(runs) }
}

#[test]
fn idle_agent_reuse_switch_off_keeps_new_agent_path_and_on_records_reused_agent() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &["crates/a.rs"], &[])]))]);
    let idle = vec![idle_agent_fact(
        "agent-idle",
        "wt-idle",
        Some("agent-idle"),
        WriteScope::Patterns(vec!["crates/**".into()]),
    )];
    let sampled = Ok(sample(8_192, 0.1, 0.1, 4, Some(0)));

    let off = derive(&targets, &reuse_facts(Vec::new(), idle.clone(), false), &graphs, &sampled);
    assert_eq!(off.admitted(), 1);
    let admission = &off.targets[0].ready[0];
    assert_eq!(admission.reused_agent_uuid, None, "switch off keeps the new-agent path");
    assert_eq!(admission.reuse_refused, None, "switch off records no refusal");
    let json = serde_json::to_value(admission).expect("serializes");
    assert!(json.get("reused_agent_uuid").is_none(), "{json}");
    assert!(json.get("reuse_refused").is_none(), "{json}");

    let on = derive(&targets, &reuse_facts(Vec::new(), idle.clone(), true), &graphs, &sampled);
    assert_eq!(on.admitted(), 1);
    let admission = &on.targets[0].ready[0];
    assert_eq!(admission.reused_agent_uuid.as_deref(), Some("agent-idle"));
    assert_eq!(admission.reuse_refused, None);

    let direct = vec![direct_candidate("alpha", &["crates/a.rs"], &[], 1_000)];
    let on_direct = derive_direct(&[], &reuse_facts(Vec::new(), idle, true), &BTreeMap::new(), &direct, &sampled);
    assert_eq!(on_direct.direct_ready.len(), 1);
    assert_eq!(on_direct.direct_ready[0].reused_agent_uuid.as_deref(), Some("agent-idle"));
    assert_eq!(on_direct.direct_ready[0].reuse_refused, None);
}

#[test]
fn idle_agent_reuse_refusals_fall_back_to_a_new_agent_with_the_reason() {
    let targets = vec![target("c")];
    let graphs = BTreeMap::from([("c".to_string(), source(vec![leaf("1.1", &["docs/a.md"], &[])]))]);
    let sampled = Ok(sample(8_192, 0.1, 0.1, 4, Some(0)));

    let narrow = reuse_facts(
        Vec::new(),
        vec![idle_agent_fact(
            "agent-idle",
            "wt-idle",
            Some("agent-idle"),
            WriteScope::Patterns(vec!["crates/**".into()]),
        )],
        true,
    );
    let plan = derive(&targets, &narrow, &graphs, &sampled);
    let admission = &plan.targets[0].ready[0];
    assert_eq!(admission.reused_agent_uuid, None);
    assert_eq!(admission.reuse_refused.as_deref(), Some("write_scope_out_of_scope"));

    let shared = reuse_facts(
        Vec::new(),
        vec![idle_agent_fact("agent-idle", "wt-idle", Some("other-agent"), WriteScope::WholeRepository)],
        true,
    );
    let plan = derive(&targets, &shared, &graphs, &sampled);
    let admission = &plan.targets[0].ready[0];
    assert_eq!(admission.reused_agent_uuid, None);
    assert_eq!(admission.reuse_refused.as_deref(), Some("not_sole_holder"));

    let none = reuse_facts(Vec::new(), Vec::new(), true);
    let plan = derive(&targets, &none, &graphs, &sampled);
    let admission = &plan.targets[0].ready[0];
    assert_eq!(admission.reused_agent_uuid, None);
    assert_eq!(admission.reuse_refused.as_deref(), Some("no_idle_agent"));

    let mut holder = run_fact("run-holder", NodeState::Active, "c", "id-other");
    holder.repo_id = Some("repo1".into());
    holder.claim = frozen(&["crates/other.rs"], &[], "other");
    let conflict = reuse_facts(
        vec![holder],
        vec![idle_agent_fact(
            "agent-idle",
            "wt-idle",
            Some("agent-idle"),
            WriteScope::Patterns(vec!["crates/**".into(), "docs/**".into()]),
        )],
        true,
    );
    let plan = derive(&targets, &conflict, &graphs, &sampled);
    let admission = &plan.targets[0].ready[0];
    assert_eq!(admission.reused_agent_uuid, None);
    assert_eq!(admission.reuse_refused.as_deref(), Some("write_domain_conflict"));
}

#[test]
fn idle_agent_reuse_also_marks_batch_admissions() {
    let graphs = batch_homes();
    let idle = vec![idle_agent_fact("agent-idle", "wt-idle", Some("agent-idle"), WriteScope::WholeRepository)];
    let items = vec![item("c", "id-1.1", "agent-new", "wt-new")];
    let off = derive_batch(&items, &graphs, &reuse_facts(Vec::new(), idle.clone(), false), &[], &roomy());
    assert!(off.admitted(), "{off:?}");
    assert_eq!(off.admitted[0].admission.reused_agent_uuid, None);
    assert_eq!(off.admitted[0].admission.reuse_refused, None);

    let on = derive_batch(&items, &graphs, &reuse_facts(Vec::new(), idle, true), &[], &roomy());
    assert!(on.admitted(), "{on:?}");
    assert_eq!(on.admitted[0].admission.reused_agent_uuid.as_deref(), Some("agent-idle"));
    assert_eq!(on.admitted[0].admission.reuse_refused, None);
}
