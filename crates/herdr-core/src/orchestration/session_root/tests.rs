use super::*;

fn graph_with_edges(root: &str, nodes: &[&str], edges: Vec<(&str, &str, SessionEdgeKind, &str)>) -> SessionGraph {
    SessionGraph {
        root_node: root.into(),
        nodes: nodes.iter().map(|n| (*n).into()).collect(),
        edges: edges
            .into_iter()
            .map(|(from_node, to_node, kind, reason)| SessionEdge {
                from_node: from_node.into(),
                to_node: to_node.into(),
                kind,
                reason: reason.into(),
            })
            .collect(),
    }
}

#[test]
fn session_fsm_follows_closed_transition_table() {
    let ctx = SessionTransitionContext::default();
    assert!(transition_session(SessionState::Active, SessionEvent::Restart, ctx).is_err());
    assert_eq!(
        transition_session(
            SessionState::Active,
            SessionEvent::Restart,
            SessionTransitionContext { unresolved_child_or_edge: true, ..ctx },
        )
        .unwrap(),
        SessionState::Recovering
    );
    assert_eq!(
        transition_session(
            SessionState::Recovering,
            SessionEvent::EdgesResolved,
            SessionTransitionContext { no_orphan_and_leases_readable: true, ..ctx },
        )
        .unwrap(),
        SessionState::Active
    );
    assert_eq!(
        transition_session(
            SessionState::Active,
            SessionEvent::CloseRequested,
            SessionTransitionContext { children_observed_terminal_or_released: true, ..ctx },
        )
        .unwrap(),
        SessionState::Draining
    );
    assert_eq!(
        transition_session(
            SessionState::Draining,
            SessionEvent::NewAuthorizedChild,
            SessionTransitionContext { close_not_committed: true, ..ctx },
        )
        .unwrap(),
        SessionState::Active
    );
    assert_eq!(
        transition_session(
            SessionState::Draining,
            SessionEvent::LastChildSettled,
            SessionTransitionContext { no_orphan_or_unknown_lease: true, ..ctx },
        )
        .unwrap(),
        SessionState::Closed
    );
    assert_eq!(
        transition_session(
            SessionState::Recovering,
            SessionEvent::Unrecoverable,
            SessionTransitionContext { owner_approval_and_evidence_retained: true, ..ctx },
        )
        .unwrap(),
        SessionState::Closed
    );
    assert!(
        transition_session(
            SessionState::Closed,
            SessionEvent::NewAuthorizedChild,
            SessionTransitionContext { close_not_committed: true, ..ctx },
        )
        .is_err()
    );
}

#[test]
fn session_tree_rejects_orphans_duplicates_dangling_and_cycles_while_keeping_associations_separate() {
    let valid = graph_with_edges(
        "root",
        &["root", "a", "b", "c"],
        vec![
            ("root", "a", SessionEdgeKind::MainParent, "dispatch"),
            ("a", "b", SessionEdgeKind::MainParent, "dispatch"),
            ("root", "c", SessionEdgeKind::MainParent, "dispatch"),
            ("c", "b", SessionEdgeKind::Association, "verify"),
        ],
    );
    assert_eq!(validate_session_tree(&valid), Ok(()));

    let orphan_assoc_only = graph_with_edges(
        "root",
        &["root", "a"],
        vec![("root", "a", SessionEdgeKind::Association, "handoff")],
    );
    assert_eq!(validate_session_tree(&orphan_assoc_only), Err(SessionTreeError::OrphanNode("a".into())));

    let duplicate = graph_with_edges(
        "root",
        &["root", "a", "b"],
        vec![
            ("root", "a", SessionEdgeKind::MainParent, "dispatch"),
            ("root", "b", SessionEdgeKind::MainParent, "dispatch"),
            ("a", "b", SessionEdgeKind::MainParent, "duplicate"),
        ],
    );
    assert!(matches!(validate_session_tree(&duplicate), Err(SessionTreeError::DuplicateMainParent { .. })));

    let cycle = graph_with_edges(
        "root",
        &["root", "a", "b"],
        vec![
            ("a", "b", SessionEdgeKind::MainParent, "loop"),
            ("b", "a", SessionEdgeKind::MainParent, "loop"),
        ],
    );
    assert!(matches!(validate_session_tree(&cycle), Err(SessionTreeError::MainParentCycle { .. })));

    let dangling = graph_with_edges(
        "root",
        &["root"],
        vec![("root", "missing", SessionEdgeKind::Association, "retry")],
    );
    assert!(matches!(validate_session_tree(&dangling), Err(SessionTreeError::DanglingEdge { .. })));
}

#[test]
fn worktree_no_cache_identity_protection_and_personal_dir_isolation_fail_closed() {
    let main = WorktreeIdentity {
        worktree_uuid: "wt-main".into(),
        generation: 1,
        repo_id: "repo-1".into(),
        top_level: "/repo".into(),
        remote_identity: "git@example.com:org/repo.git".into(),
        git_common_dir: "/repo/.git".into(),
        machine_id: "m1".into(),
        protected: true,
    };
    assert_eq!(main.registration_key(), ("repo-1", "/repo", "git@example.com:org/repo.git"));
    assert!(main.verify_live(RemoteGitIdentityPolicy::NoCache, None).is_err());
    assert_eq!(
        main.verify_live(RemoteGitIdentityPolicy::NoCache, Some(("m1", "/repo", "git@example.com:org/repo.git", "/repo/.git"))),
        Ok(())
    );
    assert_eq!(
        main.verify_live(RemoteGitIdentityPolicy::NoCache, Some(("m1", "/repo", "git@example.com:org/repo.git", "/other/.git")))
            .unwrap_err()
            .kind,
        "workspace_mismatch"
    );
    assert_eq!(require_unprotected_checkout(&main, "remove").unwrap_err().kind, KIND_PROTECTED_CHECKOUT);

    assert!(personal_work_dir(None, "amber-owl").is_err());
    assert_eq!(
        validate_personal_access(Some("chg-1"), "amber-owl", "chg-1/workspace/amber-owl/notes.md").unwrap(),
        "chg-1/workspace/amber-owl/notes.md"
    );
    assert!(validate_personal_access(Some("chg-1"), "amber-owl", "chg-1/workspace/other-agent/notes.md").is_err());
    assert!(validate_personal_access(Some("chg-1"), "amber-owl", "chg-1/workspace/amber-owl/../other/notes.md").is_err());
    assert!(validate_personal_access(Some("chg-1"), "amber-owl", "chg-1/tasks.org").is_err());
}
