use super::*;
use crate::orchestration::core_sm::{AgentWindowMode, QueueEntry, QueueReservation};
use crate::orchestration::sandbox::EnforcementState;

fn sample_node(id: &str, state: NodeState, reserved: bool) -> NodeRow {
    NodeRow {
        node_uuid: id.into(),
        handle: "node-1".into(),
        node_kind: crate::orchestration::core_sm::NodeKind::Task,
        title: "test node".into(),
        summary: "test node summary".into(),
        revision: 0,
        state,
        attempt: 0,
        queue_reservation: reserved.then(|| QueueReservation { agent_uuid: "a1".into(), admission_id: "adm-1".into() }),
        wait: None,
        park_cause: None,
        code_writers: BTreeSet::new(),
        deterministic_receipt: None,
        decision_cursor: None,
    }
}

fn sample_agent(id: &str, state: AgentState) -> AgentRow {
    AgentRow {
        agent_uuid: id.into(),
        handle: "worker-1".into(),
        display_name: id.into(),
        revision: 0,
        state,
        parent_agent_uuid: None,
        worktree_uuid: None,
        node_queue: Vec::new(),
        inbox: Vec::new(),
        worktree_retention_intent_key: None,
        revocation_epoch: 0,
        sandbox_state: EnforcementState::Disabled,
        window_mode: AgentWindowMode::Visible,
        terminal_address: None,
        session: None,
    }
}

#[test]
fn group_creation_requires_acceptance_gate_for_claim_board_and_best_of_n() {
    assert_eq!(
        create_group(CreateGroupSpec {
            group_uuid: "g1".into(),
            board_id: crate::orchestration::swarm::BoardId::parse("board-g1").unwrap(),
            mode: GroupMode::ClaimBoard,
            owner_agent_uuid: "owner".into(),
            initial_members: BTreeSet::new(),
            acceptance_gate: None,
            history_ref: None,
        })
        .unwrap_err()
        .kind,
        KIND_ACCEPTANCE_REQUIRED
    );
    assert_eq!(
        create_group(CreateGroupSpec {
            group_uuid: "g2".into(),
            board_id: crate::orchestration::swarm::BoardId::parse("board-g2").unwrap(),
            mode: GroupMode::BestOfN,
            owner_agent_uuid: "owner".into(),
            initial_members: BTreeSet::new(),
            acceptance_gate: Some("   ".into()),
            history_ref: None,
        })
        .unwrap_err()
        .kind,
        KIND_ACCEPTANCE_REQUIRED
    );
    let hier = create_group(CreateGroupSpec {
        group_uuid: "g3".into(),
        board_id: crate::orchestration::swarm::BoardId::parse("board-g3").unwrap(),
        mode: GroupMode::Hierarchical,
        owner_agent_uuid: "owner".into(),
        initial_members: BTreeSet::new(),
        acceptance_gate: None,
        history_ref: None,
    })
    .unwrap();
    assert!(hier.member_agent_uuids.contains("owner"));
    assert_eq!(hier.joined_seq.get("owner"), Some(&0));
}

#[test]
fn claim_affinity_is_derived_from_authoritative_nodes_edges_and_queue() {
    let mut nodes = BTreeMap::new();
    nodes.insert("ready".into(), sample_node("ready", NodeState::Ready, false));
    let mut dependency = sample_node("dep", NodeState::Completed, false);
    dependency.code_writers.insert("a1".into());
    nodes.insert("dep".into(), dependency);
    let edge = RuntimeEdge {
        edge_uuid: "e1".into(),
        kind: RuntimeEdgeKind::DependsOn,
        from_node_uuid: "ready".into(),
        to_node_uuid: "dep".into(),
        created_ms: 1,
        origin: "test".into(),
    };
    let agent = sample_agent("a1", AgentState::Active);
    let shared = claim_affinity_from_state(&nodes, &[edge.clone()], &agent, "ready", true);
    assert!(!shared.has_dependency_link);
    assert!(shared.shared_module_or_file_affinity);
    check_claim_board_affinity(&shared).unwrap();

    let unrelated = claim_affinity_from_state(&nodes, &[], &agent, "ready", true);
    assert_eq!(check_claim_board_affinity(&unrelated).unwrap_err().kind, KIND_AFFINITY_MISMATCH);

    let mut queued = sample_agent("a2", AgentState::Active);
    queued.node_queue.push(QueueEntry { node_uuid: "dep".into(), admission_id: "adm".into(), expected_attempt: 0 });
    let dependent = claim_affinity_from_state(&nodes, &[edge.clone()], &queued, "ready", true);
    assert!(dependent.has_dependency_link);
    check_claim_board_affinity(&dependent).unwrap();

    let unauthorized = claim_affinity_from_state(&nodes, &[edge], &agent, "ready", false);
    assert_eq!(check_claim_board_affinity(&unauthorized).unwrap_err().kind, KIND_AFFINITY_MISMATCH);
}

#[test]
fn active_delivery_respects_joined_seq_and_sender() {
    let mut group = create_group(CreateGroupSpec {
        group_uuid: "g1".into(),
        board_id: crate::orchestration::swarm::BoardId::parse("board-g1").unwrap(),
        mode: GroupMode::ClaimBoard,
        owner_agent_uuid: "owner".into(),
        initial_members: ["w1".to_string()].into_iter().collect(),
        acceptance_gate: Some("cargo test".into()),
        history_ref: None,
    })
    .unwrap();
    join_member(&mut group, "late", 5).unwrap();

    let active_plan = plan_group_message(
        &group,
        &GroupMessage { message_id: "m1".into(), sender_agent_uuid: "owner".into(), seq: 5, pointer: "log://1".into() },
    )
    .unwrap();
    assert_eq!(active_plan.deliveries.len(), 1);
    assert_eq!(active_plan.deliveries[0].recipient_agent_uuid, "w1");

    let later_plan = plan_group_message(
        &group,
        &GroupMessage { message_id: "m2".into(), sender_agent_uuid: "owner".into(), seq: 6, pointer: "log://2".into() },
    )
    .unwrap();
    assert_eq!(later_plan.deliveries.len(), 2);
}

#[test]
fn claim_board_and_best_of_n_mode_guards_reject_conflicts_and_invalid_candidates() {
    let cb = create_group(CreateGroupSpec {
        group_uuid: "g-cb".into(),
        board_id: crate::orchestration::swarm::BoardId::parse("board-g-cb").unwrap(),
        mode: GroupMode::ClaimBoard,
        owner_agent_uuid: "owner".into(),
        initial_members: ["w1".to_string()].into_iter().collect(),
        acceptance_gate: Some("cargo test".into()),
        history_ref: None,
    })
    .unwrap();
    validate_claim_board_claim(&cb, &sample_node("n1", NodeState::Ready, false), "w1").unwrap();
    assert_eq!(
        validate_claim_board_claim(&cb, &sample_node("n2", NodeState::Ready, true), "w1").unwrap_err().kind,
        KIND_RESERVATION_CONFLICT
    );
    assert_eq!(
        validate_claim_board_claim(&cb, &sample_node("n1", NodeState::Ready, false), "outsider").unwrap_err().kind,
        KIND_INVALID_TRANSITION
    );

    let bon = create_group(CreateGroupSpec {
        group_uuid: "g-bon".into(),
        board_id: crate::orchestration::swarm::BoardId::parse("board-g-bon").unwrap(),
        mode: GroupMode::BestOfN,
        owner_agent_uuid: "owner".into(),
        initial_members: BTreeSet::new(),
        acceptance_gate: Some("just check".into()),
        history_ref: None,
    })
    .unwrap();
    validate_best_of_n_launch(&bon, &["wt-1".into(), "wt-2".into()]).unwrap();
    assert_eq!(validate_best_of_n_launch(&bon, &["wt-1".into()]).unwrap_err().kind, KIND_INVALID_TRANSITION);
    assert_eq!(
        validate_best_of_n_launch(&bon, &["wt-1".into(), "wt-1".into()]).unwrap_err().kind,
        KIND_INVALID_TRANSITION
    );
}

#[test]
fn compact_projections_and_selection_hints_stay_single_line_and_bounded() {
    let long = format!("line1\n{}", "x".repeat(200));
    let mut agent = sample_agent("a1", AgentState::Active);
    agent.terminal_address = Some("t1".into());
    let bound_label = crate::terminals::TerminalLabel {
        label: "amber-fox".into(),
        space: crate::terminals::CHILD_LABEL_SPACE.into(),
        source: crate::terminals::LabelSource::Dispatch,
        owner: Some("a1".into()),
        terminal_id: "t1".into(),
    };
    let child = project_compact_child(&agent, Some(&bound_label), "worker", &long);
    assert!(!child.summary.contains('\n'));
    assert!(child.summary.chars().count() <= MAX_COMPACT_SUMMARY_CHARS);
    assert_eq!(child.id, "a1");
    assert_eq!(child.handle.as_deref(), Some("amber-fox"));
    assert_eq!(child.role, "worker");
    assert_eq!(child.state, AgentState::Active);
    assert_eq!(project_compact_child(&agent, None, "worker", &long).handle, None);
    let mut wrong_space = bound_label.clone();
    wrong_space.space = "ws-1".into();
    assert_eq!(project_compact_child(&agent, Some(&wrong_space), "worker", &long).handle, None);
    let mut wrong_terminal = bound_label.clone();
    wrong_terminal.terminal_id = "t2".into();
    assert_eq!(project_compact_child(&agent, Some(&wrong_terminal), "worker", &long).handle, None);
    let mut cmd_label = bound_label;
    cmd_label.owner = None;
    assert_eq!(project_compact_child(&agent, Some(&cmd_label), "worker", &long).handle, None);

    let report = project_compact_report("n1", NodeState::Verifying, &long, Some("log://w1"));
    assert!(!report.summary.contains('\n'));
    assert!(report.summary.chars().count() <= MAX_COMPACT_SUMMARY_CHARS);

    assert_eq!(format_selection_hint(&CollaborationSignals::default()), None);
    let cases = [
        CollaborationSignals { strongly_dependent: true, shared_cross_subagent_contract: true, ..Default::default() },
        CollaborationSignals { shared_cross_subagent_contract: true, ..Default::default() },
        CollaborationSignals { parallel_ready_leaves: 3, has_objective_acceptance_gate: true, ..Default::default() },
        CollaborationSignals {
            uncertain_approach_or_retries: true,
            has_objective_acceptance_gate: true,
            ..Default::default()
        },
    ];
    for signals in cases {
        let hint = format_selection_hint(&signals).expect("expected hint");
        assert!(!hint.contains('\n') && !hint.contains('\r'));
        assert!(hint.chars().count() <= MAX_SELECTION_HINT_CHARS, "hint too long: {hint}");
    }
    assert!(!ROLE_COLLAB_ENTRY_HINT.contains('\n'));
    assert!(ROLE_COLLAB_ENTRY_HINT.chars().count() <= MAX_SELECTION_HINT_CHARS);

    let ready_signals =
        CollaborationSignals { parallel_ready_leaves: 3, has_objective_acceptance_gate: true, ..Default::default() };
    assert_eq!(format_contextual_cli_hint(HintSurface::Decide, false, &ready_signals), None);
    assert!(format_contextual_cli_hint(HintSurface::Decide, true, &ready_signals).is_some());
    assert!(format_contextual_cli_hint(HintSurface::Report, false, &ready_signals).is_some());

    assert_eq!(
        check_claim_board_affinity(&ClaimAffinityInput {
            has_dependency_link: false,
            shared_module_or_file_affinity: false,
            permission_matches: true,
        })
        .unwrap_err()
        .kind,
        KIND_AFFINITY_MISMATCH
    );
    assert_eq!(
        check_claim_board_affinity(&ClaimAffinityInput {
            has_dependency_link: true,
            shared_module_or_file_affinity: false,
            permission_matches: false,
        })
        .unwrap_err()
        .kind,
        KIND_AFFINITY_MISMATCH
    );
    check_claim_board_affinity(&ClaimAffinityInput {
        has_dependency_link: true,
        shared_module_or_file_affinity: false,
        permission_matches: true,
    })
    .unwrap();
}
