use super::*;
use serde_json::json;

fn question(id: &str) -> NextTarget {
    NextTarget::Question { id: id.to_string() }
}

fn leaf(action: LeafAction) -> NextTarget {
    NextTarget::Leaf { action }
}

fn node(id: &str, prompt: &str, options: &[(&str, NextTarget)]) -> QuestionNode {
    QuestionNode {
        id: id.to_string(),
        prompt: prompt.to_string(),
        options: options.iter().map(|(slug, target)| (slug.to_string(), target.clone())).collect(),
    }
}

fn tree(max_depth: u8, questions: Vec<QuestionNode>) -> DecisionTree {
    DecisionTree {
        tree_id: "triage".to_string(),
        root_id: "q1".to_string(),
        max_depth,
        timeout_action: LeafAction::Escalate,
        questions: questions.into_iter().map(|n| (n.id.clone(), n)).collect(),
    }
}

fn depth_three_tree(max_depth: u8) -> DecisionTree {
    tree(
        max_depth,
        vec![
            node("q1", "first", &[("go_deeper", question("q2"))]),
            node("q2", "second", &[("go_deepest", question("q3"))]),
            node("q3", "third", &[("finish_now", leaf(LeafAction::Continue))]),
        ],
    )
}

#[test]
fn serde_defaults_fill_max_depth_and_timeout_action() {
    let parsed: DecisionTree = serde_json::from_value(json!({
        "tree_id": "triage",
        "root_id": "q1",
        "questions": {
            "q1": {
                "id": "q1",
                "prompt": "Pick one",
                "options": {"go_on": {"kind": "leaf", "action": "continue"}}
            }
        }
    }))
    .unwrap();
    assert_eq!(parsed.max_depth, DEFAULT_MAX_DEPTH);
    assert_eq!(parsed.timeout_action, LeafAction::Escalate);
    assert_eq!(LeafAction::default(), LeafAction::Escalate);
    assert!(parsed.validate().is_ok());

    let cursor: DecisionCursor = serde_json::from_value(json!({
        "tree_id": "triage",
        "current_question_id": "q1",
        "chosen_path": ["go_on"],
        "expires_at": 42
    }))
    .unwrap();
    assert_eq!(serde_json::to_value(&cursor).unwrap()["chosen_path"], json!(["go_on"]));
}

#[test]
fn serde_rejects_unknown_fields_and_unknown_actions() {
    let unknown_field = serde_json::from_value::<DecisionTree>(json!({
        "tree_id": "triage",
        "root_id": "q1",
        "questions": {},
        "extra": true
    }));
    assert!(unknown_field.is_err());

    let unknown_action = serde_json::from_value::<NextTarget>(json!({"kind": "leaf", "action": "pause"}));
    assert!(unknown_action.is_err());

    let unknown_kind = serde_json::from_value::<NextTarget>(json!({"kind": "group", "id": "q2"}));
    assert!(unknown_kind.is_err());

    let question_target: NextTarget = serde_json::from_value(json!({"kind": "question", "id": "q2"})).unwrap();
    assert_eq!(question_target, question("q2"));
}

#[test]
fn leaf_action_whitelist_is_closed_and_defaults_to_escalate() {
    assert_eq!(
        LeafAction::ALL,
        [LeafAction::Continue, LeafAction::Replan, LeafAction::Cancel, LeafAction::Escalate]
    );
    for action in LeafAction::ALL {
        let wire = serde_json::to_value(action).unwrap();
        assert_eq!(serde_json::from_value::<LeafAction>(wire).unwrap(), action);
    }
    assert_eq!(serde_json::to_value(LeafAction::Replan).unwrap(), json!("replan"));
    assert_eq!(LeafAction::default(), LeafAction::Escalate);
}

#[test]
fn validate_enforces_max_depth_hard_cap_of_three() {
    assert_eq!(MAX_DEPTH_HARD_CAP, 3);
    assert!(depth_three_tree(3).validate().is_ok());
    assert_eq!(depth_three_tree(1).validate().unwrap_err().kind, KIND_DECISION_TREE_DEPTH_EXCEEDED);
    assert_eq!(depth_three_tree(2).validate().unwrap_err().kind, KIND_DECISION_TREE_DEPTH_EXCEEDED);
    assert_eq!(depth_three_tree(0).validate().unwrap_err().kind, KIND_DECISION_TREE_DEPTH_EXCEEDED);
    assert_eq!(depth_three_tree(4).validate().unwrap_err().kind, KIND_DECISION_TREE_DEPTH_EXCEEDED);
}

#[test]
fn validate_rejects_self_loop_and_mutual_cycle() {
    let self_loop = tree(3, vec![node("q1", "loop", &[("loop_back", question("q1"))])]);
    assert_eq!(self_loop.validate().unwrap_err().kind, KIND_DECISION_TREE_CYCLE);

    let mutual = tree(
        3,
        vec![
            node("q1", "first", &[("go_deeper", question("q2"))]),
            node("q2", "second", &[("return_back", question("q1"))]),
        ],
    );
    assert_eq!(mutual.validate().unwrap_err().kind, KIND_DECISION_TREE_CYCLE);
}

#[test]
fn validate_rejects_dangling_question_references() {
    let mut missing_root = depth_three_tree(3);
    missing_root.root_id = "q9".to_string();
    assert_eq!(missing_root.validate().unwrap_err().kind, KIND_DECISION_TREE_DANGLING_REF);

    let missing_target = tree(3, vec![node("q1", "first", &[("go_deeper", question("q7"))])]);
    assert_eq!(missing_target.validate().unwrap_err().kind, KIND_DECISION_TREE_DANGLING_REF);
}

#[test]
fn validate_rejects_malformed_definitions() {
    let mut mismatched_key = depth_three_tree(3);
    mismatched_key.questions.get_mut("q1").unwrap().id = "q9".to_string();
    assert_eq!(mismatched_key.validate().unwrap_err().kind, KIND_DECISION_TREE_INVALID_DEFINITION);

    let blank_prompt = tree(3, vec![node("q1", "   \n ", &[("go_on", leaf(LeafAction::Continue))])]);
    assert_eq!(blank_prompt.validate().unwrap_err().kind, KIND_DECISION_TREE_INVALID_DEFINITION);

    let no_options = node("q1", "first", &[]);
    let mut no_options_tree = DecisionTree {
        tree_id: "triage".to_string(),
        root_id: "q1".to_string(),
        max_depth: 3,
        timeout_action: LeafAction::Escalate,
        questions: BTreeMap::new(),
    };
    no_options_tree.questions.insert("q1".to_string(), no_options);
    assert_eq!(no_options_tree.validate().unwrap_err().kind, KIND_DECISION_TREE_INVALID_DEFINITION);

    let bad_slug = tree(3, vec![node("q1", "first", &[("Use-Cache", leaf(LeafAction::Continue))])]);
    assert_eq!(bad_slug.validate().unwrap_err().kind, KIND_DECISION_TREE_INVALID_DEFINITION);

    let mut blank_tree_id = depth_three_tree(3);
    blank_tree_id.tree_id = "  ".to_string();
    assert_eq!(blank_tree_id.validate().unwrap_err().kind, KIND_DECISION_TREE_INVALID_DEFINITION);
}

#[test]
fn validate_reserves_agent_selector_slugs() {
    for reserved in [OPTION_UNKNOWN, OPTION_FORWARD_PARENT, OPTION_POST_GROUP, OPTION_NEEDS_AUTHORITY] {
        let plan = tree(3, vec![node("q1", "first", &[(reserved, leaf(LeafAction::Continue))])]);
        assert_eq!(
            plan.validate().unwrap_err().kind,
            KIND_DECISION_TREE_INVALID_DEFINITION,
            "{reserved}"
        );
    }
}

#[test]
fn validate_option_slug_accepts_semantic_snake_case_and_kebab_case() {
    for slug in ["use_cache", "retry_3_times", "keep-shape", "break-shape", "ab"] {
        assert!(validate_option_slug(slug).is_ok(), "{slug}");
    }
    for slug in [
        "a",
        "",
        "UseCache",
        "Use-Cache",
        "q1",
        "12_34",
        "x_1",
        "use cache",
        "123e4567e89b12d3a456426614174000",
    ] {
        assert_eq!(
            validate_option_slug(slug).unwrap_err().kind,
            KIND_DECISION_TREE_INVALID_DEFINITION,
            "{slug:?}"
        );
    }
}

#[test]
fn start_cursor_points_at_root_and_saturates_expiry() {
    let plan = depth_three_tree(3);
    let cursor = plan.start_cursor(1_000, 30_000);
    assert_eq!(
        cursor,
        DecisionCursor {
            tree_id: "triage".to_string(),
            current_question_id: "q1".to_string(),
            chosen_path: Vec::new(),
            expires_at: 31_000,
        }
    );
    assert_eq!(plan.start_cursor(u64::MAX - 5, 100).expires_at, u64::MAX);
}

#[test]
fn timeout_action_at_fires_only_once_expired() {
    let plan = depth_three_tree(3);
    let cursor = plan.start_cursor(1_000, 30_000);
    assert_eq!(plan.timeout_action_at(&cursor, 30_999), None);
    assert_eq!(plan.timeout_action_at(&cursor, 31_000), Some(LeafAction::Escalate));

    let mut replan_plan = depth_three_tree(3);
    replan_plan.timeout_action = LeafAction::Replan;
    assert_eq!(replan_plan.timeout_action_at(&cursor, 31_000), Some(LeafAction::Replan));
}

#[test]
fn advance_walks_questions_and_stops_at_leaf() {
    let plan = tree(
        3,
        vec![
            node("q1", "first", &[("go_deeper", question("q2")), ("skip_it", leaf(LeafAction::Cancel))]),
            node("q2", "second", &[("finish_here", leaf(LeafAction::Replan))]),
        ],
    );
    let mut cursor = plan.start_cursor(0, 1_000);

    assert_eq!(plan.advance(&mut cursor, "go_deeper", 10), Ok(AdvanceOutcome::Question));
    assert_eq!(cursor.current_question_id, "q2");
    assert_eq!(cursor.chosen_path, vec!["go_deeper".to_string()]);

    assert_eq!(plan.advance(&mut cursor, "finish_here", 20), Ok(AdvanceOutcome::Leaf(LeafAction::Replan)));
    assert_eq!(cursor.chosen_path, vec!["go_deeper".to_string(), "finish_here".to_string()]);

    let mut direct = plan.start_cursor(0, 1_000);
    assert_eq!(plan.advance(&mut direct, "skip_it", 20), Ok(AdvanceOutcome::Leaf(LeafAction::Cancel)));
    assert_eq!(direct.chosen_path, vec!["skip_it".to_string()]);
    assert_eq!(direct.current_question_id, "q1");
}

#[test]
fn advance_rejections_leave_cursor_untouched() {
    let plan = depth_three_tree(3);
    let fresh = plan.start_cursor(1_000, 30_000);

    let mut expired = fresh.clone();
    assert_eq!(plan.advance(&mut expired, "go_deeper", 31_000).unwrap_err().kind, KIND_DECISION_CURSOR_EXPIRED);
    assert_eq!(expired, fresh);

    let mut unknown = fresh.clone();
    let err = plan.advance(&mut unknown, "missing_slug", 1_000).unwrap_err();
    assert_eq!(err.kind, KIND_UNKNOWN_DECISION_OPTION);
    assert!(err.message.contains("go_deeper"));
    assert!(err.message.contains(OPTION_UNKNOWN));
    assert_eq!(unknown, fresh);

    let mut foreign = fresh.clone();
    foreign.tree_id = "other".to_string();
    assert_eq!(plan.advance(&mut foreign, "go_deeper", 1_000).unwrap_err().kind, KIND_DECISION_TREE_DANGLING_REF);
    assert_eq!(foreign.current_question_id, "q1");
    assert!(foreign.chosen_path.is_empty());
}

#[test]
fn pending_hint_is_single_line_with_collapsed_prompt_and_sorted_options() {
    let plan = tree(
        3,
        vec![
            node("q1", "  Choose   a\n path  ", &[("skip_it", leaf(LeafAction::Cancel)), ("check_logs", question("q2"))]),
            node("q2", "Confirm the retry", &[("finish_here", leaf(LeafAction::Continue))]),
        ],
    );
    let mut cursor = plan.start_cursor(1_000, 30_000);
    let hint = plan.pending_hint(&cursor);
    assert_eq!(
        hint,
        "decision pending: triage/q1 (1/3) | Choose a path | options: check_logs, skip_it, unknown | expires_at=31000"
    );
    assert!(!hint.contains('\n'));

    plan.advance(&mut cursor, "check_logs", 1_000).unwrap();
    assert_eq!(
        plan.pending_hint(&cursor),
        "decision pending: triage/q2 (2/3) | Confirm the retry | options: finish_here, unknown | expires_at=31000"
    );
}

#[test]
fn unknown_opens_routing_with_only_available_exits() {
    let plan = tree(3, vec![node("q1", "first", &[("go_on", leaf(LeafAction::Continue))])]);
    let mut cursor = plan.start_cursor(1_000, 30_000);

    assert_eq!(plan.advance(&mut cursor, OPTION_UNKNOWN, 1_000), Ok(AdvanceOutcome::Routing));
    assert!(cursor.in_routing_stage());
    assert_eq!(cursor.chosen_path, vec![OPTION_UNKNOWN.to_string()]);

    let parentless = RoutingAvailability { has_parent: false, has_group: false };
    assert_eq!(parentless.options(), vec![OPTION_NEEDS_AUTHORITY]);
    let with_parent = RoutingAvailability { has_parent: true, has_group: false };
    assert_eq!(with_parent.options(), vec![OPTION_FORWARD_PARENT, OPTION_NEEDS_AUTHORITY]);
    let with_group = RoutingAvailability { has_parent: false, has_group: true };
    assert_eq!(with_group.options(), vec![OPTION_POST_GROUP, OPTION_NEEDS_AUTHORITY]);

    let before = cursor.clone();
    let err = plan.choose_routing(&mut cursor, parentless, OPTION_FORWARD_PARENT, 1_000).unwrap_err();
    assert_eq!(err.kind, KIND_UNKNOWN_DECISION_OPTION);
    assert!(err.message.contains(OPTION_NEEDS_AUTHORITY));
    assert_eq!(cursor, before);

    let err = plan.choose_routing(&mut cursor, with_parent, OPTION_POST_GROUP, 1_000).unwrap_err();
    assert_eq!(err.kind, KIND_UNKNOWN_DECISION_OPTION);
    assert_eq!(cursor, before);

    let expired = plan.choose_routing(&mut cursor, with_parent, OPTION_NEEDS_AUTHORITY, 31_000).unwrap_err();
    assert_eq!(expired.kind, KIND_DECISION_CURSOR_EXPIRED);
    assert_eq!(cursor, before);

    let choice = plan.choose_routing(&mut cursor, with_parent, OPTION_FORWARD_PARENT, 1_000).unwrap();
    assert_eq!(choice, RoutingChoice::ForwardParent);
    assert_eq!(cursor.chosen_path, vec![OPTION_UNKNOWN.to_string(), OPTION_FORWARD_PARENT.to_string()]);

    let mut group_cursor = before.clone();
    let choice = plan.choose_routing(&mut group_cursor, with_group, OPTION_POST_GROUP, 1_000).unwrap();
    assert_eq!(choice, RoutingChoice::PostGroup);
    assert_eq!(group_cursor.chosen_path, vec![OPTION_UNKNOWN.to_string(), OPTION_POST_GROUP.to_string()]);
}

#[test]
fn unknown_is_available_at_nested_questions_too() {
    let plan = tree(
        3,
        vec![
            node("q1", "first", &[("go_deeper", question("q2"))]),
            node("q2", "second", &[("finish_here", leaf(LeafAction::Continue))]),
        ],
    );
    let mut cursor = plan.start_cursor(1_000, 30_000);
    plan.advance(&mut cursor, "go_deeper", 1_000).unwrap();
    assert_eq!(plan.advance(&mut cursor, OPTION_UNKNOWN, 1_000), Ok(AdvanceOutcome::Routing));
    assert_eq!(cursor.current_question_id, "q2");
    assert_eq!(cursor.chosen_path, vec!["go_deeper".to_string(), OPTION_UNKNOWN.to_string()]);
}

#[test]
fn routing_hint_lists_only_offered_exits_and_stays_single_line() {
    let plan = tree(3, vec![node("q1", "  Pick  a\n path ", &[("go_on", leaf(LeafAction::Continue))])]);
    let mut cursor = plan.start_cursor(1_000, 30_000);
    plan.advance(&mut cursor, OPTION_UNKNOWN, 1_000).unwrap();

    let parentless = plan.routing_hint(&cursor, RoutingAvailability { has_parent: false, has_group: false });
    assert_eq!(
        parentless,
        "decision routing: triage/q1 (1/3) | Pick a path | options: needs_authority | expires_at=31000"
    );
    assert!(!parentless.contains('\n'));

    let with_parent = plan.routing_hint(&cursor, RoutingAvailability { has_parent: true, has_group: false });
    assert_eq!(
        with_parent,
        "decision routing: triage/q1 (1/3) | Pick a path | options: forward_parent, needs_authority | expires_at=31000"
    );
    assert!(!with_parent.contains(OPTION_POST_GROUP));

    let with_group = plan.routing_hint(&cursor, RoutingAvailability { has_parent: true, has_group: true });
    assert_eq!(
        with_group,
        "decision routing: triage/q1 (1/3) | Pick a path | options: forward_parent, post_group, needs_authority | expires_at=31000"
    );
}

#[test]
fn follow_decision_path_accepts_complete_kebab_case_leaf_paths() {
    let plan = tree(
        3,
        vec![
            node("q1", "first", &[("go-deeper", question("q2")), ("stop-now", leaf(LeafAction::Cancel))]),
            node("q2", "second", &[("finish-now", leaf(LeafAction::Replan)), ("ask-owner", leaf(LeafAction::Escalate))]),
        ],
    );
    let leaf_cursor = DecisionCursor {
        tree_id: "triage".into(),
        current_question_id: "q2".into(),
        chosen_path: vec!["go-deeper".into(), "finish-now".into()],
        expires_at: 31_000,
    };
    assert_eq!(
        plan.follow_decision_path(1_000, 30_000, Some("q1=go-deeper,q2=finish-now")),
        DecisionPathOutcome::Leaf { cursor: leaf_cursor, action: LeafAction::Replan }
    );
    assert_eq!(
        plan.follow_decision_path(1_000, 30_000, Some("q1=stop-now")),
        DecisionPathOutcome::Leaf {
            cursor: DecisionCursor {
                tree_id: "triage".into(),
                current_question_id: "q1".into(),
                chosen_path: vec!["stop-now".into()],
                expires_at: 31_000,
            },
            action: LeafAction::Cancel,
        }
    );
}

#[test]
fn follow_decision_path_stops_at_the_first_invalid_or_unresolved_question() {
    let plan = tree(
        3,
        vec![
            node("q1", "first", &[("go_deeper", question("q2"))]),
            node("q2", "second", &[("finish_here", leaf(LeafAction::Continue))]),
        ],
    );
    let root = plan.start_cursor(1_000, 30_000);
    let at_q2 = DecisionCursor {
        tree_id: "triage".into(),
        current_question_id: "q2".into(),
        chosen_path: vec!["go_deeper".into()],
        expires_at: 31_000,
    };

    for missing in [None, Some("")] {
        assert_eq!(
            plan.follow_decision_path(1_000, 30_000, missing),
            DecisionPathOutcome::Pending { cursor: root.clone() },
            "missing path starts at the root"
        );
    }
    for invalid_root in [
        "q2=finish_here",
        "q1=missing_slug",
        "q1=Go_deeper",
        "q1",
        "q1=",
        "=go_deeper",
        "q1=go_deeper=extra",
    ] {
        assert_eq!(
            plan.follow_decision_path(1_000, 30_000, Some(invalid_root)),
            DecisionPathOutcome::Pending { cursor: root.clone() },
            "{invalid_root:?} stops at root"
        );
    }
    for stopped_at_q2 in ["q1=go_deeper", "q1=go_deeper,", "q1=go_deeper,q2=missing", "q1=go_deeper,q3=finish_here"] {
        assert_eq!(
            plan.follow_decision_path(1_000, 30_000, Some(stopped_at_q2)),
            DecisionPathOutcome::Pending { cursor: at_q2.clone() },
            "{stopped_at_q2:?} stops at q2"
        );
    }
    let extra_after_leaf = "q1=go_deeper,q2=finish_here,q3=finish_here";
    assert_eq!(
        plan.follow_decision_path(1_000, 30_000, Some(extra_after_leaf)),
        DecisionPathOutcome::Pending { cursor: at_q2.clone() },
        "a path continuing past a leaf stops at the question before that leaf"
    );
    let DecisionPathOutcome::Pending { cursor } = plan.follow_decision_path(1_000, 30_000, Some("q1=go_deeper")) else {
        panic!("partial path stays pending");
    };
    let hint = plan.pending_hint(&cursor);
    assert_eq!(hint.lines().count(), 1);
    assert!(hint.starts_with("decision pending: triage/q2 (2/3) | second |"), "{hint}");
}
