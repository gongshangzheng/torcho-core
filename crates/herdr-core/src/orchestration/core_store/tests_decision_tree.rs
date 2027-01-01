use super::tests::{agent, node, scratch};
use super::*;
use crate::orchestration::authority::Principal;
use crate::orchestration::core_sm::{
    GroupMode, GroupRow, GroupState, KIND_DECISION_PENDING, NodeEvent, NodeTransitionContext, NodeWaitInfo, ResumeState,
    apply_node_event,
};
use crate::orchestration::core_store::decision_tree::{DecisionStatus, DecisionTickOutcome};
use crate::orchestration::decision_tree::{
    DecisionCursor, DecisionTree, KIND_DECISION_CLAIM_CONFLICT, KIND_DECISION_TREE_CYCLE,
    KIND_UNKNOWN_DECISION_OPTION, LeafAction, NextTarget, OPTION_FORWARD_PARENT, OPTION_NEEDS_AUTHORITY,
    OPTION_POST_GROUP, OPTION_UNKNOWN, QuestionNode,
};
use crate::orchestration::swarm::BoardId;
use crate::orchestration::types::{WaitOwner, WaitReason};

fn decision_tree_fixture() -> DecisionTree {
    let question = |id: &str, prompt: &str, pairs: Vec<(&str, NextTarget)>| QuestionNode {
        id: id.to_string(),
        prompt: prompt.to_string(),
        options: pairs.into_iter().map(|(slug, target)| (slug.to_string(), target)).collect(),
    };
    let questions = [
        question(
            "q1",
            "  Pick   a\n path ",
            vec![
                ("go_deeper", NextTarget::Question { id: "q2".into() }),
                ("finish_here", NextTarget::Leaf { action: LeafAction::Continue }),
            ],
        ),
        question(
            "q2",
            "Confirm the leaf",
            vec![
                ("ask_owner", NextTarget::Leaf { action: LeafAction::Escalate }),
                ("cancel_now", NextTarget::Leaf { action: LeafAction::Cancel }),
                ("keep_going", NextTarget::Leaf { action: LeafAction::Continue }),
                ("replan_now", NextTarget::Leaf { action: LeafAction::Replan }),
            ],
        ),
    ];
    DecisionTree {
        tree_id: "triage".into(),
        root_id: "q1".into(),
        max_depth: 3,
        timeout_action: LeafAction::Escalate,
        questions: questions.into_iter().map(|n| (n.id.clone(), n)).collect(),
    }
}

fn store_with_started_decision() -> (CoreStore, Principal) {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();
    let owner = Principal::Human("owner-1".into());
    store.start_decision("n1", "triage", &owner, 1_000, 30_000).unwrap();
    (store, owner)
}

fn active_group(group_uuid: &str, owner_agent_uuid: &str, members: &[&str]) -> GroupRow {
    GroupRow {
        group_uuid: group_uuid.into(),
        board_id: Some(BoardId::parse(&format!("board-{group_uuid}")).unwrap()),
        revision: 0,
        state: GroupState::Active,
        mode: GroupMode::ClaimBoard,
        owner_agent_uuid: owner_agent_uuid.into(),
        member_agent_uuids: members.iter().copied().map(str::to_string).collect(),
        joined_seq: BTreeMap::new(),
        acceptance_gate: Some("cargo test".into()),
        history_ref: None,
    }
}

#[test]
fn decision_trees_are_validated_and_persisted_in_the_single_snapshot() {
    let dir = scratch("decision-trees");
    let mut store = CoreStore::empty();
    store.put_decision_tree(decision_tree_fixture()).unwrap();

    let before = store.state().clone();
    let mut cyclic = decision_tree_fixture();
    cyclic
        .questions
        .get_mut("q2")
        .unwrap()
        .options
        .insert("back_to_root".into(), NextTarget::Question { id: "q1".into() });
    assert_eq!(store.put_decision_tree(cyclic).unwrap_err().kind, KIND_DECISION_TREE_CYCLE);
    assert_eq!(store.state(), &before);

    store.save(&dir).unwrap();
    let loaded = CoreStore::load(&dir).unwrap();
    assert_eq!(loaded.state().decision_trees["triage"], decision_tree_fixture());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn decision_start_suspends_the_active_node_and_rejects_bad_starts() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.insert_node(node("n2", NodeState::Ready)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();
    let owner = Principal::Human("owner-1".into());

    let cursor = store.start_decision("n1", "triage", &owner, 1_000, 30_000).unwrap();
    assert_eq!(
        cursor,
        DecisionCursor {
            tree_id: "triage".into(),
            current_question_id: "q1".into(),
            chosen_path: Vec::new(),
            expires_at: 31_000,
        }
    );
    let row = store.state().nodes["n1"].clone();
    assert_eq!(row.state, NodeState::Waiting);
    assert_eq!(row.revision, 1);
    assert_eq!(row.decision_cursor, Some(cursor));
    let wait = row.wait.as_ref().unwrap();
    assert_eq!(wait.wait_cause, WaitReason::DecisionPending);
    assert_eq!(wait.wait_detail, "triage/q1");
    assert_eq!(wait.wait_owner, WaitOwner::Human("owner-1".into()));
    assert_eq!(wait.release_event, "signal_ready");
    assert_eq!(wait.return_point, "decision_tree");
    assert_eq!(wait.resume_state, ResumeState::Active);

    assert_eq!(store.start_decision("n1", "triage", &owner, 1_000, 30_000).unwrap_err().kind, KIND_INVALID_TRANSITION);
    assert_eq!(store.start_decision("n2", "triage", &owner, 1_000, 30_000).unwrap_err().kind, KIND_INVALID_TRANSITION);
    assert_eq!(store.start_decision("missing", "triage", &owner, 1_000, 30_000).unwrap_err().kind, KIND_NOT_FOUND);
    assert_eq!(store.start_decision("n2", "missing_tree", &owner, 1_000, 30_000).unwrap_err().kind, KIND_NOT_FOUND);
    assert_eq!(
        store.start_decision("n2", "triage", &Principal::Agent("  ".into()), 1_000, 30_000).unwrap_err().kind,
        "invalid_params"
    );
}

#[test]
fn decision_start_with_complete_path_executes_the_leaf_action_immediately() {
    let make = || {
        let mut store = CoreStore::empty();
        store.insert_node(node("n1", NodeState::Active)).unwrap();
        store.put_decision_tree(decision_tree_fixture()).unwrap();
        store
    };
    let owner = Principal::Human("owner-1".into());

    for (path, action, chosen_path, state, revision) in [
        ("q1=finish_here", LeafAction::Continue, vec!["finish_here"], NodeState::Active, 2),
        ("q1=go_deeper,q2=keep_going", LeafAction::Continue, vec!["go_deeper", "keep_going"], NodeState::Active, 3),
        ("q1=go_deeper,q2=replan_now", LeafAction::Replan, vec!["go_deeper", "replan_now"], NodeState::Ready, 4),
        ("q1=go_deeper,q2=cancel_now", LeafAction::Cancel, vec!["go_deeper", "cancel_now"], NodeState::Cancelled, 3),
    ] {
        let mut store = make();
        let receipt = store.start_decision_with_path("n1", "triage", &owner, Some(path), 1_000, 30_000).unwrap();
        assert_eq!(receipt.leaf_action, Some(action), "{path}");
        assert_eq!(receipt.chosen_path, chosen_path);
        assert_eq!(receipt.cursor, None, "{path}");
        assert_eq!(receipt.pending_hint, None, "{path}");
        let row = &store.state().nodes["n1"];
        assert_eq!(row.state, state, "{path}");
        assert!(row.wait.is_none(), "{path}");
        assert!(row.decision_cursor.is_none(), "{path}");
        assert_eq!(row.revision, revision, "{path}");
    }

    let mut store = make();
    let receipt = store
        .start_decision_with_path("n1", "triage", &owner, Some("q1=go_deeper,q2=ask_owner"), 1_000, 30_000)
        .unwrap();
    assert_eq!(receipt.leaf_action, Some(LeafAction::Escalate));
    assert_eq!(receipt.chosen_path, vec!["go_deeper".to_string(), "ask_owner".to_string()]);
    assert_eq!(receipt.cursor, None);
    assert_eq!(receipt.pending_hint, None);
    let row = &store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Waiting);
    assert!(row.decision_cursor.is_none());
    let wait = row.wait.as_ref().unwrap();
    assert_eq!(wait.wait_cause, WaitReason::NeedsAuthority);
    assert_eq!(wait.wait_detail, "escalate");
    assert_eq!(wait.wait_owner, WaitOwner::Human("owner-1".into()));
    assert_eq!(wait.return_point, "decision_tree:triage:go_deeper/ask_owner");
}

#[test]
fn decision_start_with_invalid_or_partial_path_parks_at_the_first_unresolved_node() {
    let make = || {
        let mut store = CoreStore::empty();
        store.insert_node(node("n1", NodeState::Active)).unwrap();
        store.put_decision_tree(decision_tree_fixture()).unwrap();
        store
    };
    let owner = Principal::Human("owner-1".into());

    for (path, question_id, chosen_path) in [
        ("q2=finish_here", "q1", vec![]),
        ("q1=missing_slug", "q1", vec![]),
        ("q1=Keep_going", "q1", vec![]),
        ("q1=go_deeper", "q2", vec!["go_deeper"]),
        ("q1=go_deeper,q2=missing_slug", "q2", vec!["go_deeper"]),
        ("q1=go_deeper,q2=keep_going,extra", "q2", vec!["go_deeper"]),
    ] {
        let mut store = make();
        let receipt = store.start_decision_with_path("n1", "triage", &owner, Some(path), 1_000, 30_000).unwrap();
        assert_eq!(receipt.leaf_action, None, "{path}");
        assert_eq!(receipt.chosen_path, chosen_path, "{path}");
        let cursor = receipt.cursor.expect("pending cursor");
        assert_eq!(cursor.current_question_id, question_id, "{path}");
        assert_eq!(cursor.chosen_path, chosen_path, "{path}");
        let hint = receipt.pending_hint.expect("pending hint");
        assert_eq!(hint.lines().count(), 1, "{path}: {hint}");
        assert!(hint.starts_with(&format!("decision pending: triage/{question_id}")), "{path}: {hint}");
        let row = &store.state().nodes["n1"];
        assert_eq!(row.state, NodeState::Waiting, "{path}");
        assert_eq!(row.revision, 1 + chosen_path.len() as u64, "{path}");
        assert_eq!(row.decision_cursor, Some(cursor), "{path}");
        let wait = row.wait.as_ref().unwrap();
        assert_eq!(wait.wait_cause, WaitReason::DecisionPending, "{path}");
        assert_eq!(wait.wait_detail, format!("triage/{question_id}"), "{path}");
        assert_eq!(wait.wait_owner, WaitOwner::Human("owner-1".into()), "{path}");
        assert_eq!(wait.return_point, "decision_tree", "{path}");
    }

    let mut store = make();
    store.start_decision_with_path("n1", "triage", &owner, Some("q1=go_deeper"), 1_000, 30_000).unwrap();
    let answered = store.answer_decision("n1", "keep_going", None, 2_000).unwrap();
    assert_eq!(answered.leaf_action, Some(LeafAction::Continue));
    assert_eq!(store.state().nodes["n1"].state, NodeState::Active);
}

#[test]
fn decision_answer_advances_the_question_and_keeps_the_node_waiting() {
    let (mut store, _) = store_with_started_decision();

    let receipt = store.answer_decision("n1", "go_deeper", None, 2_000).unwrap();
    assert_eq!(receipt.leaf_action, None);
    assert_eq!(receipt.chosen_path, vec!["go_deeper".to_string()]);
    assert_eq!(
        receipt.pending_hint.as_deref(),
        Some(
            "decision pending: triage/q2 (2/3) | Confirm the leaf | options: ask_owner, cancel_now, keep_going, replan_now, unknown | expires_at=31000"
        )
    );
    let row = store.state().nodes["n1"].clone();
    assert_eq!(row.state, NodeState::Waiting);
    assert_eq!(row.wait.as_ref().unwrap().wait_detail, "triage/q2");
    assert_eq!(row.decision_cursor.as_ref().unwrap().current_question_id, "q2");
    assert_eq!(row.decision_cursor.as_ref().unwrap().chosen_path, vec!["go_deeper".to_string()]);

    let mut probe = row.clone();
    let err = apply_node_event(
        &mut probe,
        NodeEvent::SignalReady,
        &NodeTransitionContext { release_condition_revalidated: true, ..Default::default() },
    )
    .unwrap_err();
    assert_eq!(err.kind, KIND_DECISION_PENDING);
    assert_eq!(probe.state, NodeState::Waiting);
}

#[test]
fn decision_answer_rejections_leave_node_and_cursor_untouched() {
    let (mut store, _) = store_with_started_decision();
    let before = store.state().nodes["n1"].clone();

    let err = store.answer_decision("n1", "missing_slug", None, 2_000).unwrap_err();
    assert_eq!(err.kind, "unknown_decision_option");
    assert_eq!(store.state().nodes["n1"], before);

    let err = store.answer_decision("n1", "go_deeper", None, 31_000).unwrap_err();
    assert_eq!(err.kind, "decision_cursor_expired");
    assert_eq!(store.state().nodes["n1"], before);

    assert_eq!(store.answer_decision("missing", "go_deeper", None, 2_000).unwrap_err().kind, KIND_NOT_FOUND);
    let mut plain = CoreStore::empty();
    plain.insert_node(node("n1", NodeState::Active)).unwrap();
    assert_eq!(plain.answer_decision("n1", "go_deeper", None, 2_000).unwrap_err().kind, KIND_NOT_FOUND);
}

#[test]
fn decision_leaf_actions_map_to_continue_replan_cancel_and_escalate() {
    let leaf = |slug: &str, reason: Option<&str>| {
        let (mut store, _) = store_with_started_decision();
        store.answer_decision("n1", "go_deeper", None, 2_000).unwrap();
        let receipt = store.answer_decision("n1", slug, reason, 3_000).unwrap();
        (store, receipt)
    };

    let (store, receipt) = leaf("keep_going", None);
    assert_eq!(receipt.leaf_action, Some(LeafAction::Continue));
    assert_eq!(receipt.chosen_path, vec!["go_deeper".to_string(), "keep_going".to_string()]);
    assert_eq!(receipt.cursor, None);
    assert_eq!(receipt.pending_hint, None);
    let row = &store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Active);
    assert!(row.wait.is_none());
    assert!(row.decision_cursor.is_none());

    let (store, _) = leaf("replan_now", None);
    let row = &store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Ready);
    assert!(row.wait.is_none());
    assert!(row.decision_cursor.is_none());

    let (store, _) = leaf("cancel_now", None);
    let row = &store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Cancelled);
    assert!(row.wait.is_none());
    assert!(row.decision_cursor.is_none());

    let (store, receipt) = leaf("ask_owner", Some("owner must decide"));
    assert_eq!(receipt.leaf_action, Some(LeafAction::Escalate));
    let row = &store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Waiting);
    assert!(row.decision_cursor.is_none());
    let wait = row.wait.as_ref().unwrap();
    assert_eq!(wait.wait_cause, WaitReason::NeedsAuthority);
    assert_eq!(wait.wait_detail, "owner must decide");
    assert_eq!(wait.wait_owner, WaitOwner::Human("owner-1".into()));
    assert_eq!(wait.return_point, "decision_tree:triage:go_deeper/ask_owner");

    let (store, _) = leaf("ask_owner", None);
    assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().wait_detail, "escalate");

    let (store, _) = leaf("ask_owner", Some("   "));
    assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().wait_detail, "escalate");
}

#[test]
fn decision_unknown_routing_parentless_and_human_only_offer_needs_authority() {
    for (owner, expected_owner) in [
        (Principal::Human("owner-1".into()), WaitOwner::Human("owner-1".into())),
        (Principal::Agent("solo".into()), WaitOwner::Agent("solo".into())),
    ] {
        let mut store = CoreStore::empty();
        store.insert_node(node("n1", NodeState::Active)).unwrap();
        if matches!(owner, Principal::Agent(_)) {
            store.insert_agent(agent("solo", AgentState::Active, None, None)).unwrap();
        }
        store.put_decision_tree(decision_tree_fixture()).unwrap();
        store.start_decision("n1", "triage", &owner, 1_000, 30_000).unwrap();

        let routing = store.answer_decision("n1", OPTION_UNKNOWN, None, 2_000).unwrap();
        assert_eq!(routing.leaf_action, None);
        assert_eq!(routing.chosen_path, vec![OPTION_UNKNOWN.to_string()]);
        assert!(routing.cursor.as_ref().unwrap().in_routing_stage());
        let expected_hint =
            "decision routing: triage/q1 (1/3) | Pick a path | options: needs_authority | expires_at=31000";
        assert_eq!(routing.pending_hint.as_deref(), Some(expected_hint));
        assert_eq!(store.decision_status("n1").unwrap().pending_hint.as_deref(), Some(expected_hint));
        assert_eq!(store.state().nodes["n1"].revision, 2);
        assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().wait_cause, WaitReason::DecisionPending);
        assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().needs_you_id.as_deref(), Some("needs-you-1"));

        let before = store.state().nodes["n1"].clone();
        for rejected in [OPTION_FORWARD_PARENT, OPTION_POST_GROUP] {
            let err = store.answer_decision("n1", rejected, None, 2_500).unwrap_err();
            assert_eq!(err.kind, KIND_UNKNOWN_DECISION_OPTION, "{rejected}");
            assert_eq!(store.state().nodes["n1"], before);
        }

        let escalated = store.answer_decision("n1", OPTION_NEEDS_AUTHORITY, Some("  needs approval  "), 3_000).unwrap();
        assert_eq!(escalated.leaf_action, Some(LeafAction::Escalate));
        assert_eq!(escalated.cursor, None);
        assert_eq!(escalated.pending_hint, None);
        assert_eq!(escalated.chosen_path, vec![OPTION_UNKNOWN.to_string(), OPTION_NEEDS_AUTHORITY.to_string()]);
        let row = &store.state().nodes["n1"];
        assert_eq!(row.state, NodeState::Waiting);
        assert!(row.decision_cursor.is_none());
        let wait = row.wait.as_ref().unwrap();
        assert_eq!(wait.wait_cause, WaitReason::NeedsAuthority);
        assert_eq!(wait.wait_owner, expected_owner);
        assert_eq!(wait.wait_detail, "needs approval");
    }

    for blank_reason in [None, Some("   ")] {
        let (mut store, _) = store_with_started_decision();
        store.answer_decision("n1", OPTION_UNKNOWN, None, 2_000).unwrap();
        store.answer_decision("n1", OPTION_NEEDS_AUTHORITY, blank_reason, 3_000).unwrap();
        assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().wait_detail, OPTION_NEEDS_AUTHORITY);
    }
}

#[test]
fn decision_unknown_routing_forwards_to_parent_and_persists_routing_stage() {
    let dir = scratch("decision-routing-forward");
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.insert_agent(agent("parent", AgentState::Active, None, None)).unwrap();
    store.insert_agent(agent("child", AgentState::Active, Some("parent"), None)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();
    store.start_decision("n1", "triage", &Principal::Agent("child".into()), 1_000, 30_000).unwrap();
    store.answer_decision("n1", "go_deeper", None, 1_500).unwrap();

    let routing = store.answer_decision("n1", OPTION_UNKNOWN, None, 2_000).unwrap();
    let expected_routing_hint =
        "decision routing: triage/q2 (2/3) | Confirm the leaf | options: forward_parent, needs_authority | expires_at=31000";
    assert_eq!(routing.pending_hint.as_deref(), Some(expected_routing_hint));

    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.decision_status("n1").unwrap().pending_hint.as_deref(), Some(expected_routing_hint));
    assert!(reloaded.state().nodes["n1"].decision_cursor.as_ref().unwrap().in_routing_stage());

    let before = reloaded.state().nodes["n1"].clone();
    let err = reloaded.answer_decision("n1", OPTION_POST_GROUP, None, 2_100).unwrap_err();
    assert_eq!(err.kind, KIND_UNKNOWN_DECISION_OPTION);
    assert_eq!(reloaded.state().nodes["n1"], before);

    let forwarded = reloaded.answer_decision("n1", OPTION_FORWARD_PARENT, None, 2_500).unwrap();
    assert_eq!(forwarded.leaf_action, None);
    assert_eq!(
        forwarded.chosen_path,
        vec!["go_deeper".to_string(), OPTION_UNKNOWN.to_string(), OPTION_FORWARD_PARENT.to_string()]
    );
    assert_eq!(
        forwarded.pending_hint.as_deref(),
        Some("decision pending: triage/q1 (1/3) | Pick a path | options: finish_here, go_deeper, unknown | expires_at=31000")
    );
    let next_cursor = forwarded.cursor.unwrap();
    assert_eq!(next_cursor.current_question_id, "q1");
    assert!(next_cursor.chosen_path.is_empty());
    assert!(!next_cursor.in_routing_stage());
    let wait = reloaded.state().nodes["n1"].wait.as_ref().unwrap();
    assert_eq!(wait.wait_cause, WaitReason::DecisionPending);
    assert_eq!(wait.wait_owner, WaitOwner::Agent("parent".into()));
    assert_eq!(wait.wait_detail, "triage/q1");
    assert_eq!(wait.needs_you_id.as_deref(), Some("needs-you-2"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn forward_parent_reason_persists_across_reload_and_clears_on_decision_exit() {
    let dir = scratch("decision-routing-forward-reason");
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.insert_agent(agent("parent", AgentState::Active, None, None)).unwrap();
    store.insert_agent(agent("child", AgentState::Active, Some("parent"), None)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();
    store.start_decision("n1", "triage", &Principal::Agent("child".into()), 1_000, 30_000).unwrap();
    store.answer_decision("n1", OPTION_UNKNOWN, None, 2_000).unwrap();

    store.answer_decision("n1", OPTION_FORWARD_PARENT, Some("  child needs parent review  "), 3_000).unwrap();
    let record = &store.state().decision_routing["n1"];
    assert_eq!(record.tree_id, "triage");
    assert_eq!(record.reason.as_deref(), Some("child needs parent review"));
    assert_eq!(record.group_uuid, None);
    assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().wait_owner, WaitOwner::Agent("parent".into()));

    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(
        reloaded.state().decision_routing["n1"].reason.as_deref(),
        Some("child needs parent review")
    );
    let receipt = reloaded.answer_decision("n1", "finish_here", None, 4_000).unwrap();
    assert_eq!(receipt.leaf_action, Some(LeafAction::Continue));
    assert!(!reloaded.state().decision_routing.contains_key("n1"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn post_group_routes_to_active_group_and_claims_once_by_node_revision_cas() {
    let dir = scratch("decision-routing-post-group");
    let mut store = CoreStore::empty();
    store.insert_agent(agent("lead", AgentState::Active, None, None)).unwrap();
    store.insert_agent(agent("child", AgentState::Active, Some("lead"), None)).unwrap();
    store.insert_agent(agent("peer", AgentState::Ready, Some("lead"), None)).unwrap();
    store.insert_agent(agent("outsider", AgentState::Ready, None, None)).unwrap();
    store.insert_group(active_group("g1", "lead", &["child", "peer"])).unwrap();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();
    store.start_decision("n1", "triage", &Principal::Agent("child".into()), 1_000, 30_000).unwrap();

    let routing = store.answer_decision("n1", OPTION_UNKNOWN, None, 2_000).unwrap();
    assert_eq!(
        routing.pending_hint.as_deref(),
        Some(
            "decision routing: triage/q1 (1/3) | Pick a path | options: forward_parent, post_group, needs_authority | expires_at=31000"
        )
    );
    let posted = store.answer_decision("n1", OPTION_POST_GROUP, Some("  needs group input  "), 3_000).unwrap();
    assert_eq!(
        posted.chosen_path,
        vec![OPTION_UNKNOWN.to_string(), OPTION_POST_GROUP.to_string()]
    );
    assert_eq!(posted.cursor.as_ref().unwrap().current_question_id, "q1");
    assert!(posted.cursor.as_ref().unwrap().chosen_path.is_empty());
    store.save(&dir).unwrap();
    let mut store = CoreStore::load(&dir).unwrap();
    let expected_revision = store.state().nodes["n1"].revision;
    assert_eq!(expected_revision, 3);
    let record = &store.state().decision_routing["n1"];
    assert_eq!(record.group_uuid.as_deref(), Some("g1"));
    assert_eq!(record.winner_agent_uuid, None);
    assert_eq!(record.reason.as_deref(), Some("needs group input"));
    assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().wait_owner, WaitOwner::Agent("lead".into()));

    let before = store.state().nodes["n1"].clone();
    let err = store.answer_decision("n1", "finish_here", None, 3_100).unwrap_err();
    assert_eq!(err.kind, KIND_DECISION_CLAIM_CONFLICT);
    assert_eq!(store.state().nodes["n1"], before);

    let err = store.claim_group_decision("n1", "outsider", expected_revision).unwrap_err();
    assert_eq!(err.kind, crate::orchestration::core_sm::KIND_INVALID_TRANSITION);
    assert_eq!(store.state().nodes["n1"], before);

    let claimed = store.claim_group_decision("n1", "peer", expected_revision).unwrap();
    assert_eq!(claimed.group_uuid, "g1");
    assert_eq!(claimed.winner_agent_uuid, "peer");
    assert_eq!(claimed.node_revision, expected_revision + 1);
    assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().wait_owner, WaitOwner::Agent("peer".into()));

    let after_claim = store.state().nodes["n1"].clone();
    let err = store.claim_group_decision("n1", "child", expected_revision).unwrap_err();
    assert_eq!(err.kind, crate::orchestration::core_sm::KIND_REVISION_CONFLICT);
    assert_eq!(store.state().nodes["n1"], after_claim);

    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.state().decision_routing["n1"].winner_agent_uuid.as_deref(), Some("peer"));
    let receipt = reloaded.answer_decision("n1", "finish_here", None, 4_000).unwrap();
    assert_eq!(receipt.leaf_action, Some(LeafAction::Continue));
    assert!(!reloaded.state().decision_routing.contains_key("n1"));
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn decision_unknown_routing_needs_authority_upgrades_child_owner_to_parent() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.insert_agent(agent("parent", AgentState::Active, None, None)).unwrap();
    store.insert_agent(agent("child", AgentState::Active, Some("parent"), None)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();
    store.start_decision("n1", "triage", &Principal::Agent("child".into()), 1_000, 30_000).unwrap();
    store.answer_decision("n1", OPTION_UNKNOWN, None, 2_000).unwrap();

    let escalated = store.answer_decision("n1", OPTION_NEEDS_AUTHORITY, Some("escalated by child"), 3_000).unwrap();
    assert_eq!(escalated.leaf_action, Some(LeafAction::Escalate));
    let row = &store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Waiting);
    assert!(row.decision_cursor.is_none());
    let wait = row.wait.as_ref().unwrap();
    assert_eq!(wait.wait_cause, WaitReason::NeedsAuthority);
    assert_eq!(wait.wait_owner, WaitOwner::Agent("parent".into()));
    assert_eq!(wait.wait_detail, "escalated by child");
}

#[test]
fn decision_routing_rejects_corrupted_non_pending_wait() {
    let (mut store, _) = store_with_started_decision();
    store.answer_decision("n1", OPTION_UNKNOWN, None, 2_000).unwrap();
    store.state_mut().nodes.get_mut("n1").unwrap().wait.as_mut().unwrap().wait_cause = WaitReason::NeedsAuthority;
    let before = store.state().nodes["n1"].clone();

    let err = store.answer_decision("n1", OPTION_NEEDS_AUTHORITY, None, 3_000).unwrap_err();
    assert_eq!(err.kind, KIND_RECOVERY_REQUIRED);
    assert_eq!(store.state().nodes["n1"], before);
}

#[test]
fn escalate_decision_rewrites_wait_and_returns_the_recovery_payload() {
    let (mut store, _) = store_with_started_decision();
    store.answer_decision("n1", "go_deeper", None, 2_000).unwrap();

    let escalation = store.escalate_decision("n1", &Principal::Human("boss".into()), "  needs approval  ").unwrap();
    assert_eq!(escalation.tree_id, "triage");
    assert_eq!(escalation.question_id, "q2");
    assert_eq!(escalation.chosen_path, vec!["go_deeper".to_string()]);
    assert_eq!(escalation.return_point, "decision_tree:triage:go_deeper");
    assert_eq!(escalation.needs_you_id, "needs-you-1");
    let row = &store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Waiting);
    assert!(row.decision_cursor.is_none());
    let wait = row.wait.as_ref().unwrap();
    assert_eq!(wait.wait_cause, WaitReason::NeedsAuthority);
    assert_eq!(wait.wait_detail, "needs approval");
    assert_eq!(wait.wait_owner, WaitOwner::Human("boss".into()));
    assert_eq!(wait.return_point, "decision_tree:triage:go_deeper");
    assert_eq!(wait.needs_you_id.as_deref(), Some("needs-you-1"));
    assert_eq!(store.node_uuid_by_needs_you_id("needs-you-1").unwrap().as_deref(), Some("n1"));
    assert_eq!(store.node_uuid_by_needs_you_id("needs-you-99").unwrap(), None);
    assert_eq!(store.node_uuid_by_needs_you_id("bad").unwrap_err().kind, "invalid_params");
    assert_eq!(
        store.escalate_decision("n1", &Principal::Human("boss".into()), "again").unwrap_err().kind,
        KIND_NOT_FOUND
    );

    let (mut store, _) = store_with_started_decision();
    assert_eq!(
        store.escalate_decision("n1", &Principal::Human("boss".into()), "   ").unwrap_err().kind,
        "invalid_params"
    );
    assert_eq!(store.escalate_decision("n1", &Principal::Agent(" ".into()), "why").unwrap_err().kind, "invalid_params");
    store.escalate_decision("n1", &Principal::Human("boss".into()), "why").unwrap();
    assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().wait_detail, "why");
}

#[test]
fn tick_decision_converges_expired_cursors_in_node_order_and_is_idempotent() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.insert_node(node("n2", NodeState::Active)).unwrap();
    store.insert_node(node("n3", NodeState::Active)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();
    let owner = Principal::Human("owner-1".into());
    store.start_decision("n1", "triage", &owner, 1_000, 1_000).unwrap();
    store.start_decision("n2", "triage", &owner, 1_000, 1_000).unwrap();
    store.start_decision("n3", "triage", &owner, 1_000, 9_000).unwrap();

    assert!(store.tick_decision(1_999).unwrap().is_empty());

    let outcomes = store.tick_decision(2_000).unwrap();
    assert_eq!(
        outcomes,
        vec![
            DecisionTickOutcome { node_uuid: "n1".into(), action: LeafAction::Escalate, chosen_path: Vec::new() },
            DecisionTickOutcome { node_uuid: "n2".into(), action: LeafAction::Escalate, chosen_path: Vec::new() },
        ]
    );
    let row = store.state().nodes["n1"].clone();
    assert_eq!(row.state, NodeState::Waiting);
    assert!(row.decision_cursor.is_none());
    let wait = row.wait.as_ref().unwrap();
    assert_eq!(wait.wait_cause, WaitReason::NeedsAuthority);
    assert_eq!(wait.wait_detail, "timeout");
    assert_eq!(wait.wait_owner, WaitOwner::Human("owner-1".into()));
    assert_eq!(wait.return_point, "decision_tree:triage:");
    assert_eq!(wait.needs_you_id.as_deref(), Some("needs-you-1"));
    assert_eq!(store.state().nodes["n2"].wait.as_ref().unwrap().needs_you_id.as_deref(), Some("needs-you-2"));
    assert_eq!(store.state().nodes["n3"].wait.as_ref().unwrap().needs_you_id.as_deref(), Some("needs-you-3"));
    assert!(store.tick_decision(2_000).unwrap().is_empty());

    let outcomes = store.tick_decision(10_000).unwrap();
    assert_eq!(
        outcomes,
        vec![DecisionTickOutcome { node_uuid: "n3".into(), action: LeafAction::Escalate, chosen_path: Vec::new() }]
    );

    let mut replan_store = CoreStore::empty();
    replan_store.insert_node(node("n1", NodeState::Active)).unwrap();
    let mut replan_tree = decision_tree_fixture();
    replan_tree.timeout_action = LeafAction::Replan;
    replan_store.put_decision_tree(replan_tree).unwrap();
    replan_store.start_decision("n1", "triage", &owner, 0, 10).unwrap();
    let outcomes = replan_store.tick_decision(10).unwrap();
    assert_eq!(outcomes[0].action, LeafAction::Replan);
    let row = &replan_store.state().nodes["n1"];
    assert_eq!(row.state, NodeState::Ready);
    assert!(row.wait.is_none());
    assert!(row.decision_cursor.is_none());
}

#[test]
fn decision_status_projects_the_cursor_and_pending_hint() {
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();
    let idle = store.decision_status("n1").unwrap();
    assert_eq!(idle, DecisionStatus { cursor: None, pending_hint: None });
    assert_eq!(store.decision_status("missing").unwrap_err().kind, KIND_NOT_FOUND);

    store.start_decision("n1", "triage", &Principal::Human("owner-1".into()), 1_000, 30_000).unwrap();
    let status = store.decision_status("n1").unwrap();
    assert_eq!(
        status.pending_hint.as_deref(),
        Some("decision pending: triage/q1 (1/3) | Pick a path | options: finish_here, go_deeper, unknown | expires_at=31000")
    );
    assert_eq!(status.cursor.unwrap().current_question_id, "q1");

    store.answer_decision("n1", "finish_here", None, 2_000).unwrap();
    assert_eq!(store.decision_status("n1").unwrap(), DecisionStatus { cursor: None, pending_hint: None });
}

#[test]
fn load_and_transactions_reject_invalid_persisted_trees_and_broken_cursors() {
    let dir = scratch("decision-load");

    let mut cyclic = decision_tree_fixture();
    cyclic
        .questions
        .get_mut("q1")
        .unwrap()
        .options
        .insert("loop_home".into(), NextTarget::Question { id: "q1".into() });
    let state = CoreStateFile {
        format_version: FORMAT_VERSION,
        decision_trees: BTreeMap::from([("triage".into(), cyclic)]),
        ..Default::default()
    };
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&state).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_DECISION_TREE_CYCLE);

    let cursor = DecisionCursor {
        tree_id: "triage".into(),
        current_question_id: "q1".into(),
        chosen_path: Vec::new(),
        expires_at: 10,
    };
    let mut broken_cases = Vec::new();
    let mut active_cursor = node("n1", NodeState::Active);
    active_cursor.decision_cursor = Some(cursor.clone());
    broken_cases.push((BTreeMap::from([("triage".into(), decision_tree_fixture())]), active_cursor));

    let mut unknown_tree = node("n1", NodeState::Waiting);
    unknown_tree.wait = Some(NodeWaitInfo {
        wait_cause: WaitReason::DecisionPending,
        wait_detail: "triage/q1".into(),
        wait_owner: WaitOwner::Human("owner".into()),
        release_event: "signal_ready".into(),
        return_point: "decision_tree".into(),
        resume_state: ResumeState::Active,
        needs_you_id: None,
    });
    unknown_tree.decision_cursor = Some(cursor.clone());
    broken_cases.push((BTreeMap::new(), unknown_tree));

    let mut unknown_question = node("n1", NodeState::Waiting);
    unknown_question.wait = Some(NodeWaitInfo {
        wait_cause: WaitReason::DecisionPending,
        wait_detail: "triage/q9".into(),
        wait_owner: WaitOwner::Human("owner".into()),
        release_event: "signal_ready".into(),
        return_point: "decision_tree".into(),
        resume_state: ResumeState::Active,
        needs_you_id: None,
    });
    unknown_question.decision_cursor = Some(DecisionCursor { current_question_id: "q9".into(), ..cursor.clone() });
    broken_cases.push((BTreeMap::from([("triage".into(), decision_tree_fixture())]), unknown_question));

    for (decision_trees, row) in broken_cases {
        let state = CoreStateFile {
            format_version: FORMAT_VERSION,
            decision_trees,
            nodes: BTreeMap::from([(row.node_uuid.clone(), row)]),
            ..Default::default()
        };
        std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&state).unwrap()).unwrap();
        assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);
    }
    std::fs::remove_dir_all(dir).unwrap();

    let (mut store, _) = store_with_started_decision();
    store.state_mut().nodes.get_mut("n1").unwrap().state = NodeState::Active;
    let err = store
        .tx_admission(AdmissionTx {
            node_uuid: "n1".into(),
            expected_node_revision: 0,
            agent_uuid: "a1".into(),
            expected_agent_revision: 0,
            admission_id: "adm-1".into(),
            worktree_uuid: None,
        })
        .unwrap_err();
    assert_eq!(err.kind, KIND_RECOVERY_REQUIRED);
}

#[test]
fn needs_you_id_persists_monotonically_and_load_rejects_invalid_or_duplicate_links() {
    let dir = scratch("needs-you-links");
    let (mut store, _) = store_with_started_decision();
    assert_eq!(store.state().nodes["n1"].wait.as_ref().unwrap().needs_you_id.as_deref(), Some("needs-you-1"));
    store.answer_decision("n1", "go_deeper", None, 2_000).unwrap();
    assert_eq!(
        store.state().nodes["n1"].wait.as_ref().unwrap().needs_you_id.as_deref(),
        Some("needs-you-1"),
        "advancing questions preserves the same needs_you_id"
    );
    store.save(&dir).unwrap();
    let mut reloaded = CoreStore::load(&dir).unwrap();
    assert_eq!(reloaded.node_uuid_by_needs_you_id("needs-you-1").unwrap().as_deref(), Some("n1"));
    assert_eq!(reloaded.allocate_needs_you_id(), "needs-you-2");

    let mut invalid_row = node("n1", NodeState::Waiting);
    invalid_row.wait = Some(NodeWaitInfo {
        wait_cause: WaitReason::NeedsAuthority,
        wait_detail: "broken".into(),
        wait_owner: WaitOwner::Human("owner".into()),
        release_event: "signal_ready".into(),
        return_point: "test".into(),
        resume_state: ResumeState::Active,
        needs_you_id: Some("ny-1".into()),
    });
    let invalid_state = CoreStateFile {
        format_version: FORMAT_VERSION,
        nodes: BTreeMap::from([("n1".into(), invalid_row)]),
        ..Default::default()
    };
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&invalid_state).unwrap()).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);

    let make_waiting = |uuid: &str| {
        let mut row = node(uuid, NodeState::Waiting);
        row.wait = Some(NodeWaitInfo {
            wait_cause: WaitReason::NeedsAuthority,
            wait_detail: "dup".into(),
            wait_owner: WaitOwner::Human("owner".into()),
            release_event: "signal_ready".into(),
            return_point: "test".into(),
            resume_state: ResumeState::Active,
            needs_you_id: Some("needs-you-7".into()),
        });
        row
    };
    let dup_state = CoreStateFile {
        format_version: FORMAT_VERSION,
        nodes: BTreeMap::from([("n1".into(), make_waiting("n1")), ("n2".into(), make_waiting("n2"))]),
        handle_seq: BTreeMap::from([("needs_you".into(), 7)]),
        ..Default::default()
    };
    std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&dup_state).unwrap()).unwrap();
    let dup_err = CoreStore::load(&dir).unwrap_err();
    assert_eq!(dup_err.kind, KIND_RECOVERY_REQUIRED);
    assert!(dup_err.message.contains("duplicate needs_you_id"), "{}", dup_err.message);

    for lagging_seq in [BTreeMap::new(), BTreeMap::from([("needs_you".into(), 6)])] {
        let lagging_state = CoreStateFile {
            format_version: FORMAT_VERSION,
            nodes: BTreeMap::from([("n1".into(), make_waiting("n1"))]),
            handle_seq: lagging_seq,
            ..Default::default()
        };
        std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&lagging_state).unwrap()).unwrap();
        let err = CoreStore::load(&dir).unwrap_err();
        assert_eq!(err.kind, KIND_RECOVERY_REQUIRED);
        assert!(err.message.contains("above handle_seq[needs_you]"), "{}", err.message);
    }

    std::fs::remove_dir_all(dir).unwrap();
}

fn launch_store() -> (CoreStore, BatchScopeKey, BatchTaskIdentity) {
    use crate::orchestration::batch::{
        BatchCommitInput, BatchCommitItem, BatchDefaults, BatchItemOverride, BatchTaskIdentity,
    };
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();
    store.insert_agent(agent("a1", AgentState::Ready, None, None)).unwrap();
    let mut run = crate::orchestration::run::sample_record(NodeState::Ready);
    run.node_uuid = "n1".into();
    run.agent_uuid = "a1".into();
    run.attempt = 0;
    run.terminal = None;
    run.workspace_id = Some("wt-1".into());
    run.repo_id = Some("repo-1".into());
    store.put_run(run).unwrap();
    let scope = BatchScopeKey::new("core", "store", "req");
    let task = BatchTaskIdentity::Direct { task_key: "direct_1".into() };
    store
        .state_mut()
        .batches
        .commit(&BatchCommitInput {
            batch_id: "batch-1".into(),
            scope: scope.clone(),
            repo_id: "repo-1".into(),
            changes: vec![],
            defaults: BatchDefaults::default(),
            items: vec![BatchCommitItem {
                task: Some(task.clone()),
                overrides: BatchItemOverride { worktree_uuid: Some("wt-1".into()), ..Default::default() },
                claim: None,
                target: Default::default(),
                node_uuid: Some("n1".into()),
                agent_uuid: Some("a1".into()),
                worktree_uuid: None,
                attempt: Some(1),
            }],
            source_sha256: Default::default(),
            scope_digest: None,
            now_ms: 1000,
        })
        .unwrap();
    let admission = store
        .tx_admission(AdmissionTx {
            node_uuid: "n1".into(),
            expected_node_revision: 0,
            agent_uuid: "a1".into(),
            expected_agent_revision: 0,
            admission_id: "adm-1".into(),
            worktree_uuid: Some("wt-1".into()),
        })
        .unwrap();
    store
        .tx_dispatch_start(DispatchStartTx {
            node_uuid: "n1".into(),
            expected_node_revision: admission.node_revision,
            agent_uuid: "a1".into(),
            expected_agent_revision: admission.agent_revision,
            admission_id: "adm-1".into(),
        })
        .unwrap();
    (store, scope, task)
}

#[test]
fn batch_launch_transactions_persist_intent_and_apply_outcomes() {
    let (mut store, scope, _task) = launch_store();
    let intent = store.tx_batch_launch_intent(&scope, "n1", Some("a1"), 1, "t7", 1001).unwrap();
    assert_eq!(intent.items[0].state, BatchItemState::Unknown);
    assert_eq!(intent.items[0].reserved_terminal_id.as_deref(), Some("t7"));
    assert_eq!(intent.items[0].attempt, Some(1));
    assert_eq!(intent.status, BatchStatus::InProgress);
    assert_eq!(
        store.tx_batch_launch_intent(&scope, "n1", Some("a1"), 1, "t8", 1002).unwrap_err().kind,
        KIND_RESERVATION_CONFLICT
    );
    store.tx_batch_launch_started(&scope, "n1", 1, "t7", Some("t1"), 1002).unwrap();
    let run = store
        .state()
        .runs
        .values()
        .find(|run| run.node_uuid == "n1" && run.attempt == 1)
        .expect("dispatch attempt created a run");
    assert_eq!(run.terminal.as_deref(), Some("t7"));
    assert_eq!(run.parent_terminal.as_deref(), Some("t1"));
    let started = store.tx_batch_launch_finish(&scope, "n1", BatchItemState::Started, Some(1), None, 1003).unwrap();
    assert_eq!(started.items[0].state, BatchItemState::Started);
    assert_eq!(started.items[0].reserved_terminal_id.as_deref(), Some("t7"));
    assert_eq!(started.status, BatchStatus::Started);
    assert_eq!(store.state().agents["a1"].terminal_address.as_deref(), Some("t7"));
    assert_eq!(store.state().worktree_bindings.get("wt-1").map(String::as_str), Some("a1"));
    assert_eq!(
        store
            .tx_batch_launch_finish(&scope, "n1", BatchItemState::Failed, Some(1), Some("late".into()), 1004)
            .unwrap_err()
            .kind,
        KIND_INVALID_TRANSITION
    );

    let (mut store, scope, _task) = launch_store();
    store.tx_batch_launch_intent(&scope, "n1", Some("a1"), 1, "t8", 1001).unwrap();
    let unknown = store
        .tx_batch_launch_finish(&scope, "n1", BatchItemState::Unknown, Some(1), Some("ambiguous".into()), 1002)
        .unwrap();
    assert_eq!(unknown.items[0].state, BatchItemState::Unknown);
    assert_eq!(unknown.items[0].reason.as_deref(), Some("ambiguous"));
    assert_eq!(unknown.status, BatchStatus::Failed);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Active);
    assert!(store.state().nodes["n1"].queue_reservation.is_some());
    assert_eq!(store.state().agents["a1"].state, AgentState::Active);
    assert_eq!(store.state().worktree_bindings.get("wt-1").map(String::as_str), Some("a1"));

    let (mut store, scope, _task) = launch_store();
    store.tx_batch_launch_intent(&scope, "n1", Some("a1"), 1, "t9", 1001).unwrap();
    let failed = store
        .tx_batch_launch_finish(&scope, "n1", BatchItemState::Failed, Some(1), Some("spawn failed".into()), 1002)
        .unwrap();
    assert_eq!(failed.items[0].state, BatchItemState::Failed);
    assert_eq!(failed.items[0].reserved_terminal_id.as_deref(), Some("t9"));
    assert_eq!(failed.status, BatchStatus::Failed);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Ready);
    assert!(store.state().nodes["n1"].queue_reservation.is_none());
    assert_eq!(store.state().agents["a1"].state, AgentState::Idle);
    assert!(store.state().agents["a1"].node_queue.is_empty());
    assert!(store.state().agents["a1"].worktree_uuid.is_none());
    assert!(store.state().agents["a1"].terminal_address.is_none());
    assert!(!store.state().worktree_bindings.contains_key("wt-1"));
}

#[test]
fn failed_cmd_launch_records_failed_deterministic_result() {
    use crate::orchestration::batch::{
        BatchCommitInput, BatchCommitItem, BatchDefaults, BatchExecutionTarget, BatchItemOverride, BatchScopeKey,
    };
    let mut store = CoreStore::empty();
    store.insert_node(node("n1", NodeState::Ready)).unwrap();
    let scope = BatchScopeKey::new("core", "store", "req-cmd");
    store
        .state_mut()
        .batches
        .commit(&BatchCommitInput {
            batch_id: "batch-cmd".into(),
            scope: scope.clone(),
            repo_id: "repo-1".into(),
            changes: vec![],
            defaults: BatchDefaults::default(),
            items: vec![BatchCommitItem {
                task: None,
                overrides: BatchItemOverride { worktree_uuid: Some("wt-1".into()), ..Default::default() },
                claim: None,
                target: BatchExecutionTarget::Cmd { shell: "false".into() },
                node_uuid: Some("n1".into()),
                agent_uuid: None,
                worktree_uuid: Some("wt-1".into()),
                attempt: Some(0),
            }],
            source_sha256: Default::default(),
            scope_digest: None,
            now_ms: 1000,
        })
        .unwrap();
    store.tx_batch_launch_intent(&scope, "n1", None, 0, "t4", 1001).unwrap();
    let failed = store
        .tx_batch_launch_finish(&scope, "n1", BatchItemState::Failed, Some(0), Some("spawn failed".into()), 1002)
        .unwrap();
    assert_eq!(failed.items[0].state, BatchItemState::Failed);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Failed);
    let result = &store.state().deterministic_results["n1"];
    assert!(result.ended);
    assert_eq!(result.outcome, "failed");
    assert_eq!(result.failure_reason.as_deref(), Some("spawn failed"));
    assert!(result.exit_code.is_none());
    assert_eq!(result.duration_ms, None);
}

#[test]
fn started_cmd_launch_settles_after_observed_finish_without_invalid_transition() {
    let (mut store, scope, _task) = launch_store();
    use crate::orchestration::batch::BatchExecutionTarget;
    let batch = store.state_mut().batches.get_mut(&scope).unwrap();
    batch.items[0].target = BatchExecutionTarget::Cmd { shell: "true".into() };

    store.tx_batch_launch_intent(&scope, "n1", Some("a1"), 1, "t7", 1001).unwrap();
    store.tx_batch_launch_started(&scope, "n1", 1, "t7", Some("t1"), 1002).unwrap();

    store
        .tx_node_event(
            "n1",
            NodeEvent::DeterministicCompleted,
            &NodeTransitionContext {
                deterministic_receipt: Some("exit_code=0 duration_ms=1".into()),
                ..Default::default()
            },
        )
        .unwrap();
    store.state_mut().deterministic_results.insert(
        "n1".into(),
        crate::orchestration::run::DeterministicResult {
            ended: true,
            outcome: "succeeded".into(),
            termination_reason: Some("succeeded".into()),
            exit_code: Some(0),
            duration_ms: Some(1),
            output_summary: None,
            failure_reason: None,
            stdout_path: None,
            stderr_path: None,
            stdout_summary: None,
            stderr_summary: None,
            stdout_truncated: None,
            stderr_truncated: None,
            cwd: None,
            env_keys: Vec::new(),
        },
    );

    let record = store
        .tx_batch_launch_finish(&scope, "n1", BatchItemState::Started, Some(1), None, 1003)
        .expect("an observed finish owns the Node, so late launch settlement succeeds");

    assert_eq!(record.items[0].state, BatchItemState::Started);
    assert_eq!(store.state().nodes["n1"].state, NodeState::Verifying);
    assert_eq!(store.state().nodes["n1"].deterministic_receipt.as_deref(), Some("exit_code=0 duration_ms=1"));
    let result = &store.state().deterministic_results["n1"];
    assert_eq!(result.outcome, "succeeded");
    assert_eq!(result.exit_code, Some(0));
}

#[test]
fn failed_cmd_launch_preserves_observed_cancel_and_verifying_results() {
    use crate::orchestration::batch::{
        BatchCommitInput, BatchCommitItem, BatchDefaults, BatchExecutionTarget, BatchItemOverride, BatchScopeKey,
    };
    let make_store = |req_id: &str, state: NodeState, attempt: u32| {
        let mut store = CoreStore::empty();
        let mut row = node("n1", state);
        row.node_kind = crate::orchestration::core_sm::NodeKind::Command;
        row.attempt = attempt;
        store.insert_node(row).unwrap();
        let scope = BatchScopeKey::new("core", "store", req_id);
        store
            .state_mut()
            .batches
            .commit(&BatchCommitInput {
                batch_id: format!("batch-{req_id}"),
                scope: scope.clone(),
                repo_id: "repo-1".into(),
                changes: vec![],
                defaults: BatchDefaults::default(),
                items: vec![BatchCommitItem {
                    task: None,
                    overrides: BatchItemOverride { worktree_uuid: Some("wt-1".into()), ..Default::default() },
                    claim: None,
                    target: BatchExecutionTarget::Cmd { shell: "sleep 5".into() },
                    node_uuid: Some("n1".into()),
                    agent_uuid: None,
                    worktree_uuid: Some("wt-1".into()),
                    attempt: Some(0),
                }],
                source_sha256: Default::default(),
                scope_digest: None,
                now_ms: 1000,
            })
            .unwrap();
        store.tx_batch_launch_intent(&scope, "n1", None, 0, "t4", 1001).unwrap();
        (store, scope)
    };

    let (mut store, scope) = make_store("req-cmd-pre-cancel", NodeState::Cancelled, 0);
    let cancel_result = crate::orchestration::run::DeterministicResult {
        ended: true,
        outcome: "cancelled".into(),
        termination_reason: Some("canceled".into()),
        exit_code: None,
        duration_ms: Some(0),
        output_summary: None,
        failure_reason: Some("cancelled".into()),
        stdout_path: None,
        stderr_path: None,
        stdout_summary: None,
        stderr_summary: None,
        stdout_truncated: None,
        stderr_truncated: None,
        cwd: None,
        env_keys: Vec::new(),
    };
    store.state_mut().deterministic_results.insert("n1".into(), cancel_result.clone());
    let rev_before = store.state().nodes["n1"].revision;
    let settled = store
        .tx_batch_launch_finish(&scope, "n1", BatchItemState::Failed, Some(0), Some("spawn_ambiguous".into()), 1002)
        .expect("pre-spawn cancel owns the command Node");
    assert_eq!(settled.items[0].state, BatchItemState::Failed);
    assert_eq!(settled.items[0].attempt, Some(0));
    assert_eq!(store.state().nodes["n1"].state, NodeState::Cancelled);
    assert_eq!(store.state().nodes["n1"].attempt, 0);
    assert_eq!(store.state().nodes["n1"].revision, rev_before);
    assert_eq!(store.state().deterministic_results["n1"], cancel_result);

    let (mut store, scope) = make_store("req-cmd-fast-verify", NodeState::Verifying, 1);
    let ok_result = crate::orchestration::run::DeterministicResult {
        ended: true,
        outcome: "succeeded".into(),
        termination_reason: Some("succeeded".into()),
        exit_code: Some(0),
        duration_ms: Some(1),
        output_summary: None,
        failure_reason: None,
        stdout_path: None,
        stderr_path: None,
        stdout_summary: None,
        stderr_summary: None,
        stdout_truncated: None,
        stderr_truncated: None,
        cwd: None,
        env_keys: Vec::new(),
    };
    store.state_mut().deterministic_results.insert("n1".into(), ok_result.clone());
    let rev_before = store.state().nodes["n1"].revision;
    let settled = store
        .tx_batch_launch_finish(&scope, "n1", BatchItemState::Failed, Some(0), Some("spawn_ambiguous".into()), 1002)
        .expect("observed exit owns the command Node");
    assert_eq!(settled.items[0].state, BatchItemState::Failed);
    assert_eq!(settled.items[0].attempt, Some(1));
    assert_eq!(store.state().nodes["n1"].state, NodeState::Verifying);
    assert_eq!(store.state().nodes["n1"].attempt, 1);
    assert_eq!(store.state().nodes["n1"].revision, rev_before);
    assert_eq!(store.state().deterministic_results["n1"], ok_result);
}

#[test]
fn tx_batch_launch_finish_rejects_identity_collision_or_terminal_mismatch() {
    // Mismatched agent reference on Run fails closed.
    let (mut store, scope, _task) = launch_store();
    store.tx_batch_launch_intent(&scope, "n1", Some("a1"), 1, "t7", 1001).unwrap();
    store.tx_batch_launch_started(&scope, "n1", 1, "t7", None, 1002).unwrap();
    let run_key = store
        .state()
        .runs
        .iter()
        .find(|(_, run)| run.node_uuid == "n1" && run.attempt == 1)
        .map(|(k, _)| k.clone())
        .unwrap();
    store.state_mut().runs.get_mut(&run_key).unwrap().agent_uuid = "wrong-agent".into();
    let err = store
        .tx_batch_launch_finish(&scope, "n1", BatchItemState::Started, Some(1), None, 1003)
        .unwrap_err();
    assert_eq!(err.kind, KIND_RESERVATION_CONFLICT);

    // Colliding run_id == node_uuid fails closed.
    let (mut store, scope, _task) = launch_store();
    store.tx_batch_launch_intent(&scope, "n1", Some("a1"), 1, "t7", 1001).unwrap();
    store.tx_batch_launch_started(&scope, "n1", 1, "t7", None, 1002).unwrap();
    let run_key = store
        .state()
        .runs
        .iter()
        .find(|(_, run)| run.node_uuid == "n1" && run.attempt == 1)
        .map(|(k, _)| k.clone())
        .unwrap();
    store.state_mut().runs.get_mut(&run_key).unwrap().run_id = "n1".into();
    let err = store
        .tx_batch_launch_finish(&scope, "n1", BatchItemState::Started, Some(1), None, 1003)
        .unwrap_err();
    assert_eq!(err.kind, KIND_RESERVATION_CONFLICT);

    // Terminal mismatch between Run and reserved address fails closed.
    let (mut store, scope, _task) = launch_store();
    store.tx_batch_launch_intent(&scope, "n1", Some("a1"), 1, "t7", 1001).unwrap();
    store.tx_batch_launch_started(&scope, "n1", 1, "t7", None, 1002).unwrap();
    let run_key = store
        .state()
        .runs
        .iter()
        .find(|(_, run)| run.node_uuid == "n1" && run.attempt == 1)
        .map(|(k, _)| k.clone())
        .unwrap();
    store.state_mut().runs.get_mut(&run_key).unwrap().terminal = Some("t99".into());
    let err = store
        .tx_batch_launch_finish(&scope, "n1", BatchItemState::Started, Some(1), None, 1003)
        .unwrap_err();
    assert_eq!(err.kind, KIND_RESERVATION_CONFLICT);
}

#[test]
fn run_table_references_acceptance_immutability_and_retry_identity() {
    let dir = scratch("runs-v4");
    let mut store = CoreStore::empty();
    let mut run = crate::orchestration::run::sample_record(NodeState::Active);
    run.node_uuid = "node-run-ref".into();
    run.agent_uuid = "agent-run-ref".into();
    run.attempt = 1;
    run.acceptance = vec!["true".into()];
    store.insert_agent(agent("agent-run-ref", AgentState::Active, None, None)).unwrap();
    store
        .insert_node(NodeRow {
            node_uuid: "node-run-ref".into(),
            handle: "node-run-ref".into(),
            node_kind: crate::orchestration::core_sm::NodeKind::Task,
            title: "test node".into(),
            summary: "test node summary".into(),
            revision: 0,
            state: NodeState::Active,
            attempt: 1,
            queue_reservation: None,
            wait: None,
            park_cause: None,
            code_writers: Default::default(),
            deterministic_receipt: None,
            decision_cursor: None,
        })
        .unwrap();
    store.put_run(run.clone()).unwrap();
    let mut changed = run.clone();
    changed.acceptance = vec!["false".into()];
    assert_eq!(store.put_run(changed).unwrap_err().kind, crate::orchestration::core_sm::KIND_INVALID_TRANSITION);

    let old_id = run.run_id.clone();
    let retired = store
        .tx_node_event(
            "node-run-ref",
            NodeEvent::ExecutorLost,
            &NodeTransitionContext { queue_entry_token_matches: true, ..Default::default() },
        )
        .unwrap();
    assert_eq!(retired.attempt, 2);
    assert_eq!(store.state().runs.len(), 2, "retry creates a second attempt record");
    let old = &store.state().runs[&old_id];
    assert_eq!(old, &run, "the earlier attempt record is immutable");
    let new_run = store.state().runs.values().find(|run| run.run_id != old_id).expect("new attempt run");
    assert_ne!(new_run.run_id, old_id);
    assert_eq!(new_run.attempt, 2);
    assert_eq!(new_run.node_uuid, "node-run-ref");
    assert_eq!(new_run.agent_uuid, "agent-run-ref");

    store.save(&dir).unwrap();
    assert!(CoreStore::load(&dir).unwrap().state().runs.len() == 2);
    let broken = CoreStore {
        state: CoreStateFile {
            format_version: FORMAT_VERSION,
            nodes: store.state().nodes.clone(),
            agents: BTreeMap::new(),
            runs: store.state().runs.clone(),
            ..Default::default()
        },
    };
    broken.save(&dir).unwrap();
    assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn to_reuse_allows_started_same_agent_terminal_and_preserves_address_on_failure() {
    use crate::orchestration::batch::{BatchCommitInput, BatchCommitItem, BatchDefaults, BatchItemOverride};
    let (mut store, scope, _task) = launch_store();
    store.tx_batch_launch_intent(&scope, "n1", Some("a1"), 1, "t7", 1001).unwrap();
    store.tx_batch_launch_started(&scope, "n1", 1, "t7", None, 1002).unwrap();
    store.tx_batch_launch_finish(&scope, "n1", BatchItemState::Started, Some(1), None, 1003).unwrap();
    assert_eq!(store.state().agents["a1"].terminal_address.as_deref(), Some("t7"));

    store.insert_node(node("n2", NodeState::Ready)).unwrap();
    store.insert_node(node("n3", NodeState::Ready)).unwrap();
    store.insert_agent(agent("a2", AgentState::Idle, None, Some("wt-2"))).unwrap();

    let scope2 = BatchScopeKey::new("core-1", "default", "req-to-reuse");
    store
        .state_mut()
        .batches
        .commit(&BatchCommitInput {
            batch_id: "batch-2".into(),
            scope: scope2.clone(),
            repo_id: "repo-1".into(),
            changes: vec![],
            defaults: BatchDefaults::default(),
            items: vec![BatchCommitItem {
                task: None,
                overrides: BatchItemOverride {
                    prompt: Some("follow up".into()),
                    worktree_uuid: Some("wt-1".into()),
                    ..Default::default()
                },
                claim: None,
                target: crate::orchestration::batch::BatchExecutionTarget::To { handle: "a1".into() },
                node_uuid: Some("n2".into()),
                agent_uuid: Some("a1".into()),
                worktree_uuid: Some("wt-1".into()),
                attempt: Some(0),
            }],
            source_sha256: Default::default(),
            scope_digest: None,
            now_ms: 2000,
        })
        .unwrap();
    let reused = store.tx_batch_launch_intent(&scope2, "n2", Some("a1"), 0, "t7", 2001).unwrap();
    assert_eq!(reused.items[0].state, BatchItemState::Unknown);
    assert_eq!(reused.items[0].reserved_terminal_id.as_deref(), Some("t7"));

    // While n2 holds an in-flight Unknown launch on t7, another To item cannot share t7.
    let scope3 = BatchScopeKey::new("core-1", "default", "req-to-concurrent");
    store
        .state_mut()
        .batches
        .commit(&BatchCommitInput {
            batch_id: "batch-3".into(),
            scope: scope3.clone(),
            repo_id: "repo-1".into(),
            changes: vec![],
            defaults: BatchDefaults::default(),
            items: vec![BatchCommitItem {
                task: None,
                overrides: BatchItemOverride {
                    prompt: Some("overlap".into()),
                    worktree_uuid: Some("wt-1".into()),
                    ..Default::default()
                },
                claim: None,
                target: crate::orchestration::batch::BatchExecutionTarget::To { handle: "a1".into() },
                node_uuid: Some("n3".into()),
                agent_uuid: Some("a1".into()),
                worktree_uuid: Some("wt-1".into()),
                attempt: Some(0),
            }],
            source_sha256: Default::default(),
            scope_digest: None,
            now_ms: 2002,
        })
        .unwrap();
    assert_eq!(
        store.tx_batch_launch_intent(&scope3, "n3", Some("a1"), 0, "t7", 2003).unwrap_err().kind,
        KIND_RESERVATION_CONFLICT
    );

    // Failed follow-up delivery on a To item keeps the agent's bound terminal and worktree.
    store
        .tx_batch_launch_finish(&scope2, "n2", BatchItemState::Failed, Some(0), Some("send failed".into()), 2004)
        .unwrap();
    assert_eq!(store.state().agents["a1"].terminal_address.as_deref(), Some("t7"));
    assert_eq!(store.state().agents["a1"].worktree_uuid.as_deref(), Some("wt-1"));

    // A different agent cannot reuse a1's terminal address.
    store.insert_node(node("n4", NodeState::Ready)).unwrap();
    let scope4 = BatchScopeKey::new("core-1", "default", "req-to-other-agent");
    store
        .state_mut()
        .batches
        .commit(&BatchCommitInput {
            batch_id: "batch-4".into(),
            scope: scope4.clone(),
            repo_id: "repo-1".into(),
            changes: vec![],
            defaults: BatchDefaults::default(),
            items: vec![BatchCommitItem {
                task: None,
                overrides: BatchItemOverride {
                    prompt: Some("wrong agent".into()),
                    worktree_uuid: Some("wt-2".into()),
                    ..Default::default()
                },
                claim: None,
                target: crate::orchestration::batch::BatchExecutionTarget::To { handle: "a2".into() },
                node_uuid: Some("n4".into()),
                agent_uuid: Some("a2".into()),
                worktree_uuid: Some("wt-2".into()),
                attempt: Some(0),
            }],
            source_sha256: Default::default(),
            scope_digest: None,
            now_ms: 2005,
        })
        .unwrap();
    assert_eq!(
        store.tx_batch_launch_intent(&scope4, "n4", Some("a2"), 0, "t7", 2006).unwrap_err().kind,
        KIND_RESERVATION_CONFLICT
    );
}

#[test]
fn decision_owner_seq_tracks_per_owner_dec_handles_across_forward_claim_and_reload() {
    let dir = scratch("decision-owner-seq");
    let mut store = CoreStore::empty();
    store.insert_agent(agent("lead", AgentState::Active, None, None)).unwrap();
    store.insert_agent(agent("child", AgentState::Active, Some("lead"), None)).unwrap();
    store.insert_agent(agent("peer", AgentState::Ready, Some("lead"), None)).unwrap();
    store.insert_group(active_group("g1", "lead", &["child", "peer"])).unwrap();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.insert_node(node("n2", NodeState::Active)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();

    store.start_decision("n1", "triage", &Principal::Agent("child".into()), 1_000, 30_000).unwrap();
    store.start_decision("n2", "triage", &Principal::Agent("child".into()), 1_000, 30_000).unwrap();
    assert_eq!(store.decision_handle_for("n1").as_deref(), Some("dec-1"));
    assert_eq!(store.decision_qualified_handle_for("n1").as_deref(), Some("worker-child/dec-1"));
    assert_eq!(store.decision_handle_for("n2").as_deref(), Some("dec-2"));
    assert_eq!(store.node_uuid_by_decision_handle("agent:child", "dec-2").unwrap().as_deref(), Some("n2"));
    assert_eq!(store.node_uuid_by_decision_handle("agent:lead", "dec-1").unwrap(), None);

    store.answer_decision("n1", OPTION_UNKNOWN, None, 2_000).unwrap();
    store.answer_decision("n1", OPTION_POST_GROUP, None, 3_000).unwrap();
    assert_eq!(store.decision_handle_for("n1").as_deref(), Some("dec-1"));
    assert_eq!(store.decision_qualified_handle_for("n1").as_deref(), Some("worker-lead/dec-1"));

    let rev = store.state().nodes["n1"].revision;
    store.claim_group_decision("n1", "peer", rev).unwrap();
    assert_eq!(store.decision_qualified_handle_for("n1").as_deref(), Some("worker-peer/dec-1"));

    store.save(&dir).unwrap();
    let mut loaded = CoreStore::load(&dir).unwrap();
    assert_eq!(loaded.decision_qualified_handle_for("n1").as_deref(), Some("worker-peer/dec-1"));
    assert_eq!(loaded.decision_qualified_handle_for("n2").as_deref(), Some("worker-child/dec-2"));
    assert_eq!(loaded.node_uuid_by_decision_handle("agent:peer", "dec-1").unwrap().as_deref(), Some("n1"));
    loaded.answer_decision("n1", "finish_here", None, 4_000).unwrap();
    assert!(loaded.decision_handle_for("n1").is_none());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn persisted_decision_owner_seq_fails_closed_when_inconsistent() {
    let dir = scratch("decision-owner-seq-invalid");
    let mut store = CoreStore::empty();
    store.insert_agent(agent("child", AgentState::Active, None, None)).unwrap();
    store.insert_node(node("n1", NodeState::Active)).unwrap();
    store.insert_node(node("n2", NodeState::Active)).unwrap();
    store.put_decision_tree(decision_tree_fixture()).unwrap();
    store.start_decision("n1", "triage", &Principal::Agent("child".into()), 1_000, 30_000).unwrap();
    store.start_decision("n2", "triage", &Principal::Agent("child".into()), 1_000, 30_000).unwrap();
    store.save(&dir).unwrap();

    for mutated in [
        {
            let mut raw = serde_json::to_value(store.state()).unwrap();
            raw["decision_routing"]["n1"].as_object_mut().unwrap().remove("owner_seq");
            raw
        },
        {
            let mut raw = serde_json::to_value(store.state()).unwrap();
            raw["decision_routing"]["n1"]["owner_seq"] = serde_json::json!(99);
            raw
        },
        {
            let mut raw = serde_json::to_value(store.state()).unwrap();
            raw["decision_routing"]["n2"]["owner_seq"] = serde_json::json!(1);
            raw
        },
        {
            let mut raw = serde_json::to_value(store.state()).unwrap();
            raw["decision_routing"]["n1"]["owner_key"] = serde_json::json!("agent:other");
            raw
        },
    ] {
        std::fs::write(dir.join(CORE_STATE_FILE), serde_json::to_vec(&mutated).unwrap()).unwrap();
        assert_eq!(CoreStore::load(&dir).unwrap_err().kind, KIND_RECOVERY_REQUIRED);
    }
    std::fs::remove_dir_all(dir).unwrap();
}
