use super::*;

#[test]
fn write_scope_request_fsm_preserves_pending_on_plain_conflict_and_rejects_terminal_events() {
    let ctx = WriteScopeRequestContext::default();
    assert_eq!(
        transition_write_scope_request(
            WriteScopeRequestState::Pending,
            WriteScopeRequestEvent::Approve,
            WriteScopeRequestContext { valid: true, disjoint: false, forced_with_all_pairs_authorized: false, ..ctx },
        )
        .unwrap_err()
        .kind,
        KIND_WRITE_CONFLICT
    );
    assert_eq!(
        transition_write_scope_request(
            WriteScopeRequestState::Pending,
            WriteScopeRequestEvent::Approve,
            WriteScopeRequestContext { valid: true, forced_with_all_pairs_authorized: true, ..ctx },
        )
        .unwrap(),
        WriteScopeRequestState::Applying
    );
    assert_eq!(
        transition_write_scope_request(
            WriteScopeRequestState::Applying,
            WriteScopeRequestEvent::Confirm,
            WriteScopeRequestContext { sandbox_confirmed_and_current: true, ..ctx },
        )
        .unwrap(),
        WriteScopeRequestState::Applied
    );
    assert!(
        transition_write_scope_request(
            WriteScopeRequestState::Applied,
            WriteScopeRequestEvent::Approve,
            WriteScopeRequestContext { valid: true, disjoint: true, ..ctx },
        )
        .is_err()
    );
    assert_eq!(
        transition_write_scope_request(
            WriteScopeRequestState::Applying,
            WriteScopeRequestEvent::Interrupt,
            WriteScopeRequestContext { unconfirmed_or_invalidated: true, ..ctx },
        )
        .unwrap(),
        WriteScopeRequestState::Recovering
    );
    assert_eq!(
        transition_write_scope_request(
            WriteScopeRequestState::Recovering,
            WriteScopeRequestEvent::Reconcile,
            WriteScopeRequestContext { old_policy_restored_or_writer_stopped: true, ..ctx },
        )
        .unwrap(),
        WriteScopeRequestState::Closed
    );
    assert_eq!(
        transition_write_scope_request(
            WriteScopeRequestState::Pending,
            WriteScopeRequestEvent::Refuse,
            WriteScopeRequestContext { rejected_or_revoked_or_expired_or_stale: true, ..ctx },
        )
        .unwrap(),
        WriteScopeRequestState::Closed
    );
}

#[test]
fn path_normalization_and_intersection_handle_prefixes_dirs_whole_tree_and_globs() {
    assert_eq!(normalize_scope_path("./src//audio.rs").unwrap(), "src/audio.rs");
    assert!(normalize_scope_path("/etc/passwd").is_err());
    assert!(normalize_scope_path("src/../secret").is_err());
    assert!(normalize_scope_path(".").is_err());

    let src_a = ScopeEntry::from_raw("src/a", false).unwrap();
    let src_ab = ScopeEntry::from_raw("src/ab", false).unwrap();
    assert_eq!(scope_intersection(&src_a, &src_ab), ScopeIntersection::None);

    let src_dir = ScopeEntry::from_raw("src/", true).unwrap();
    let audio = ScopeEntry::from_raw("src/audio.rs", false).unwrap();
    let sub_dir = ScopeEntry::from_raw("src/sub/", true).unwrap();
    assert_eq!(scope_intersection(&src_dir, &audio), ScopeIntersection::Exact("src/audio.rs".into()));
    assert_eq!(scope_intersection(&src_dir, &sub_dir), ScopeIntersection::Exact("src/sub".into()));
    assert_eq!(scope_intersection(&ScopeEntry::WholeTree, &audio), ScopeIntersection::Exact("src/audio.rs".into()));
    assert!(matches!(
        scope_intersection(&ScopeEntry::from_raw("src/*.rs", false).unwrap(), &audio),
        ScopeIntersection::Uncertain(_)
    ));
}

#[test]
fn placement_engine_separates_scoped_shared_readonly_prompt_exclusive_exec_and_to_binding() {
    let base = PlacementRequest {
        is_execution: true,
        has_declared_write_scope: true,
        is_fork: false,
        target_agent: None,
        explicit_worktree_uuid: None,
        parent_worktree_uuid: "wt-parent".into(),
        target_agent_worktree_uuid: None,
    };
    assert_eq!(
        decide_worktree_placement(&base).unwrap(),
        PlacementDecision::ShareParentCheckout { worktree_uuid: "wt-parent".into() }
    );
    assert_eq!(
        decide_worktree_placement(&PlacementRequest { has_declared_write_scope: false, ..base.clone() }).unwrap(),
        PlacementDecision::ExclusiveNewWorktree
    );
    assert_eq!(
        decide_worktree_placement(&PlacementRequest {
            has_declared_write_scope: false,
            explicit_worktree_uuid: Some("wt-dedicated".into()),
            ..base.clone()
        })
        .unwrap(),
        PlacementDecision::ExclusiveExplicitWorktree { worktree_uuid: "wt-dedicated".into() }
    );
    assert_eq!(
        decide_worktree_placement(&PlacementRequest {
            is_execution: false,
            has_declared_write_scope: false,
            ..base.clone()
        })
        .unwrap(),
        PlacementDecision::ReadOnlySharedCheckout { worktree_uuid: "wt-parent".into() }
    );
    assert!(
        decide_worktree_placement(&PlacementRequest {
            target_agent: Some("amber-owl".into()),
            target_agent_worktree_uuid: Some("wt-other".into()),
            explicit_worktree_uuid: Some("wt-parent".into()),
            ..base
        })
        .is_err()
    );
}

#[test]
fn conflict_evaluator_enforces_pair_authority_both_force_in_batch_and_once_only_notifications() {
    let ex = ClaimParticipant {
        task_id: "t-old".into(),
        visible_handle: "amber-owl".into(),
        worktree_uuid: "wt-1".into(),
        generation: 2,
        scopes: vec![ScopeEntry::Dir("src".into())],
        existing: true,
        force: false,
        upstream_can_manage: true,
        scope_state_unknown: false,
    };
    let inc_no_force = ClaimParticipant {
        task_id: "t-new".into(),
        visible_handle: "blue-fox".into(),
        worktree_uuid: "wt-1".into(),
        generation: 2,
        scopes: vec![ScopeEntry::File("src/audio.rs".into())],
        existing: false,
        force: false,
        upstream_can_manage: true,
        scope_state_unknown: false,
    };
    assert!(matches!(evaluate_write_conflicts(&[ex.clone()], &[inc_no_force.clone()]), ConflictVerdict::Rejected { .. }));

    let inc_force = ClaimParticipant { force: true, ..inc_no_force.clone() };
    match evaluate_write_conflicts(&[ex.clone()], &[inc_force.clone()]) {
        ConflictVerdict::Admitted { approved_overlaps, notifications } => {
            assert_eq!(approved_overlaps.len(), 1);
            assert_eq!(approved_overlaps[0].intersection, "src/audio.rs");
            assert_eq!(notifications.len(), 2);
            let old_note = notifications.iter().find(|n| n.recipient_task == "t-old").unwrap();
            let new_note = notifications.iter().find(|n| n.recipient_task == "t-new").unwrap();
            assert_eq!(old_note.channel, NotificationChannel::Steer);
            assert_eq!(new_note.channel, NotificationChannel::FirstTaskMessage);
        }
        other => panic!("expected admitted forced overlap, got {other:?}"),
    }

    let unauth_ex = ClaimParticipant { upstream_can_manage: false, ..ex };
    assert!(matches!(evaluate_write_conflicts(&[unauth_ex], &[inc_force.clone()]), ConflictVerdict::Rejected { .. }));

    // In-batch conflict requires BOTH incoming items to declare force.
    assert!(matches!(evaluate_write_conflicts(&[], &[inc_force.clone(), inc_no_force]), ConflictVerdict::Rejected { .. }));

    let release = build_release_notification("t-old", "blue-fox", "wt-1", "src/audio.rs");
    assert_eq!(release.channel, NotificationChannel::Steer);
    assert!(release.body.contains("released src/audio.rs"));

    // Strict subset and sandbox inheritance refuse widening or missing policy.
    let parent: BTreeSet<String> = ["read", "write"].into_iter().map(String::from).collect();
    let child_same = parent.clone();
    let child_sub: BTreeSet<String> = ["read"].into_iter().map(String::from).collect();
    assert!(ensure_strict_subset(&parent, &child_same).is_err());
    assert_eq!(ensure_strict_subset(&parent, &child_sub), Ok(()));
    assert!(require_sandbox_policy(true, None, true, true).is_err());
    assert!(require_sandbox_policy(true, Some("profile"), false, true).is_err());
    assert!(require_sandbox_policy(true, Some("profile"), true, false).is_err());
    assert_eq!(require_sandbox_policy(true, Some("profile"), true, true), Ok(()));
}
