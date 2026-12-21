use super::*;

#[test]
fn node_matrix_covers_all_pairs_verifying_gate_and_no_self_verification() {
    assert_eq!(NodeState::ALL.len(), 8);
    assert_eq!(NodeEvent::ALL.len(), 11);
    let default_ctx = NodeTransitionContext::default();
    let mut allowed = 0;
    for state in NodeState::ALL {
        for event in NodeEvent::ALL {
            let ctx = match (state, event) {
                (NodeState::Ready, NodeEvent::Activate) => NodeTransitionContext {
                    queue_head_matches: true,
                    queue_entry_token_matches: true,
                    agent_ready_or_idle: true,
                    queue_membership_count: 1,
                    ..default_ctx.clone()
                },
                (NodeState::Active, NodeEvent::Block) => NodeTransitionContext {
                    wait_info: Some(NodeWaitInfo {
                        wait_reason: "needs_authority".into(),
                        wait_owner: "agent:owner".into(),
                        release_event: "signal_ready".into(),
                        return_point: "merge".into(),
                    }),
                    ..default_ctx.clone()
                },
                (NodeState::Active, NodeEvent::DeterministicCompleted) => {
                    NodeTransitionContext { deterministic_receipt: Some("sha256:ok".into()), ..default_ctx.clone() }
                }
                (NodeState::Active, NodeEvent::ExecutorLost) => {
                    NodeTransitionContext { queue_entry_token_matches: true, ..default_ctx.clone() }
                }
                (NodeState::Waiting, NodeEvent::SignalReady) => {
                    NodeTransitionContext { release_condition_revalidated: true, ..default_ctx.clone() }
                }
                (NodeState::Verifying, NodeEvent::VerificationPassed) => {
                    NodeTransitionContext { actor_agent_uuid: Some("verifier-1".into()), ..default_ctx.clone() }
                }
                _ => default_ctx.clone(),
            };
            match transition_node(state, event, &ctx) {
                Ok(_) => allowed += 1,
                Err(err) => assert_eq!(err.kind, KIND_INVALID_TRANSITION, "{state:?} x {event:?}"),
            }
        }
    }
    assert_eq!(allowed, 17);

    // Waiting rejects DeterministicCompleted; Active rejects VerificationPassed directly.
    assert_eq!(
        transition_node(
            NodeState::Waiting,
            NodeEvent::DeterministicCompleted,
            &NodeTransitionContext { deterministic_receipt: Some("r".into()), ..default_ctx.clone() }
        )
        .unwrap_err()
        .kind,
        KIND_INVALID_TRANSITION
    );
    assert_eq!(
        transition_node(
            NodeState::Active,
            NodeEvent::VerificationPassed,
            &NodeTransitionContext { actor_agent_uuid: Some("v".into()), ..default_ctx.clone() }
        )
        .unwrap_err()
        .kind,
        KIND_INVALID_TRANSITION
    );
    // Stale ExecutorLost returns stale_intent without mutating state.
    assert_eq!(
        transition_node(NodeState::Active, NodeEvent::ExecutorLost, &default_ctx).unwrap_err().kind,
        KIND_STALE_INTENT
    );

    // DeterministicCompleted moves Active -> Verifying; self-verification is denied.
    let mut row = NodeRow {
        node_uuid: "n-1".into(),
        handle: "node-1".into(),
        revision: 1,
        state: NodeState::Active,
        attempt: 1,
        queue_reservation: None,
        wait: None,
        acceptance_gate: Some("cargo test".into()),
        code_writers: ["writer-1".to_string()].into_iter().collect(),
        deterministic_receipt: None,
        decision_cursor: None,
    };
    let tr = apply_node_event(
        &mut row,
        NodeEvent::DeterministicCompleted,
        &NodeTransitionContext { deterministic_receipt: Some("rc=0".into()), ..default_ctx.clone() },
    )
    .unwrap();
    assert_eq!(tr.next_state, NodeState::Verifying);
    assert_eq!(row.state, NodeState::Verifying);
    assert_eq!(row.revision, 2);
    assert_eq!(
        apply_node_event(
            &mut row,
            NodeEvent::VerificationPassed,
            &NodeTransitionContext { actor_agent_uuid: Some("writer-1".into()), ..default_ctx.clone() }
        )
        .unwrap_err()
        .kind,
        KIND_SELF_VERIFICATION_DENIED
    );
    assert_eq!(row.state, NodeState::Verifying);
    apply_node_event(
        &mut row,
        NodeEvent::VerificationPassed,
        &NodeTransitionContext { actor_agent_uuid: Some("verifier-1".into()), ..default_ctx },
    )
    .unwrap();
    assert_eq!(row.state, NodeState::Completed);
}

#[test]
fn handoff_continues_same_attempt_and_rejects_stale_intents() {
    let mut row = NodeRow {
        node_uuid: "node-1".into(),
        handle: "n1".into(),
        revision: 4,
        state: NodeState::Active,
        attempt: 3,
        queue_reservation: Some(QueueReservation { agent_uuid: "source".into(), admission_id: "old".into() }),
        wait: None,
        acceptance_gate: Some("test".into()),
        code_writers: ["source".to_string()].into_iter().collect(),
        deterministic_receipt: None,
        decision_cursor: None,
    };
    for (node, attempt, token) in [("other", 3, "handoff-1"), ("node-1", 2, "handoff-1"), ("node-1", 3, "old")] {
        assert_eq!(
            validate_handoff_intent(&row, node, attempt, token, "handoff-1").unwrap_err().kind,
            KIND_STALE_INTENT
        );
    }
    validate_handoff_intent(&row, "node-1", 3, "handoff-1", "handoff-1").unwrap();
    let released = transition_handoff_release(row.state).unwrap();
    assert_eq!(released.next_state, NodeState::Ready);
    assert!(!released.increment_attempt && !released.emit_head_ended && !released.emit_remove_queued_node);
    row.state = released.next_state;
    row.queue_reservation = Some(QueueReservation { agent_uuid: "target".into(), admission_id: "new".into() });
    let ctx = NodeTransitionContext {
        queue_head_matches: true,
        queue_entry_token_matches: true,
        agent_ready_or_idle: true,
        queue_membership_count: 1,
        ..Default::default()
    };
    let resumed = transition_handoff_resume(row.state, &ctx).unwrap();
    assert_eq!(resumed.next_state, NodeState::Active);
    assert!(!resumed.increment_attempt);
    row.state = resumed.next_state;
    assert_eq!(row.attempt, 3);
    assert!(row.code_writers.contains("source"));
    assert_eq!(row.acceptance_gate.as_deref(), Some("test"));
    apply_node_event(&mut row, NodeEvent::NormalTurnEnd, &ctx).unwrap();
    assert_eq!(
        apply_node_event(
            &mut row,
            NodeEvent::VerificationPassed,
            &NodeTransitionContext { actor_agent_uuid: Some("source".into()), ..Default::default() },
        )
        .unwrap_err()
        .kind,
        KIND_SELF_VERIFICATION_DENIED
    );
    assert!(transition_handoff_resume(NodeState::Ready, &NodeTransitionContext::default()).is_err());
    assert!(transition_handoff_release(NodeState::Cancelled).is_err());
    let lost = transition_node(NodeState::Active, NodeEvent::ExecutorLost, &ctx).unwrap();
    assert_eq!(lost.next_state, NodeState::Ready);
    assert!(lost.increment_attempt);
}

#[test]
fn agent_matrix_keeps_retired_sole_terminal_and_defaults_visible() {
    assert_eq!(AgentState::ALL.len(), 8);
    assert_eq!(AgentEvent::ALL.len(), 12);
    assert_eq!(AgentWindowMode::default(), AgentWindowMode::Visible);
    assert!(AgentState::Retired.is_terminal());
    assert!(!AgentState::Failed.is_terminal());
    assert!(!AgentState::Quarantined.is_terminal());

    let ctx = AgentTransitionContext {
        queue_empty: true,
        queue_entry_token_matches: true,
        removing_head: true,
        worktree_exclusive_holder_matches: true,
    };
    for event in AgentEvent::ALL {
        assert_eq!(
            transition_agent(AgentState::Retired, event, &ctx).unwrap_err().kind,
            KIND_INVALID_TRANSITION,
            "Retired must reject {event:?}"
        );
    }
    let exit = transition_agent(AgentState::Active, AgentEvent::Retire, &ctx).unwrap();
    assert_eq!(exit.next_state, AgentState::Retiring);
    assert!(exit.clear_queue && exit.ensure_retention_intent && exit.emit_executor_lost_for_head);
    assert_eq!(
        transition_agent(AgentState::Retiring, AgentEvent::RetireDrained, &ctx).unwrap().next_state,
        AgentState::Retired
    );
    assert_eq!(
        transition_agent(AgentState::Quarantined, AgentEvent::ResolveQuarantine, &ctx).unwrap().next_state,
        AgentState::Idle
    );
    assert_eq!(
        transition_agent(AgentState::Active, AgentEvent::HeadEnded, &AgentTransitionContext::default())
            .unwrap_err()
            .kind,
        KIND_STALE_INTENT
    );
}

#[test]
fn group_matrix_enforces_owner_wake_and_acceptance_gate() {
    assert_eq!(GroupState::ALL.len(), 3);
    assert_eq!(GroupEvent::ALL.len(), 4);
    assert_eq!(
        validate_group_creation(GroupMode::ClaimBoard, "owner-1", None).unwrap_err().kind,
        KIND_ACCEPTANCE_REQUIRED
    );
    assert_eq!(
        validate_group_creation(GroupMode::BestOfN, "owner-1", Some("  ")).unwrap_err().kind,
        KIND_ACCEPTANCE_REQUIRED
    );
    validate_group_creation(GroupMode::ClaimBoard, "owner-1", Some("cargo test")).unwrap();
    validate_group_creation(GroupMode::Hierarchical, "owner-1", None).unwrap();
    assert_eq!(validate_group_creation(GroupMode::Hierarchical, "", None).unwrap_err().kind, KIND_OWNER_REQUIRED);

    assert_eq!(
        transition_group(GroupState::Waiting, GroupEvent::Wake, "worker-1", "owner-1").unwrap_err().kind,
        KIND_OWNER_REQUIRED
    );
    assert_eq!(
        transition_group(GroupState::Waiting, GroupEvent::Wake, "owner-1", "owner-1").unwrap(),
        GroupState::Active
    );
    assert_eq!(
        transition_group(GroupState::Archived, GroupEvent::Wake, "owner-1", "owner-1").unwrap_err().kind,
        KIND_INVALID_TRANSITION
    );
}

fn sample_agent(id: &str, parent: Option<&str>) -> AgentRow {
    AgentRow {
        agent_uuid: id.into(),
        handle: id.into(),
        display_name: id.into(),
        revision: 0,
        state: AgentState::Created,
        parent_agent_uuid: parent.map(str::to_string),
        worktree_uuid: None,
        node_queue: Vec::new(),
        inbox: Vec::new(),
        worktree_retention_intent_key: None,
        revocation_epoch: 0,
        sandbox_state: EnforcementState::Disabled,
        window_mode: AgentWindowMode::default(),
        terminal_address: None,
        session: None,
    }
}

#[test]
fn parent_tree_validation_rejects_dangling_and_cyclic_pointers() {
    validate_parent_tree(&[sample_agent("root", None), sample_agent("child", Some("root"))]).unwrap();
    assert_eq!(
        validate_parent_tree(&[sample_agent("orphan", Some("missing"))]).unwrap_err().kind,
        KIND_PARENT_INTEGRITY
    );
    assert_eq!(
        validate_parent_tree(&[sample_agent("a", Some("b")), sample_agent("b", Some("a"))]).unwrap_err().kind,
        KIND_PARENT_INTEGRITY
    );
}

#[test]
fn collaboration_selection_evaluator_follows_observed_signals() {
    assert_eq!(
        evaluate_collaboration_selection(&CollaborationSignals {
            strongly_dependent: true,
            parallel_ready_leaves: 4,
            has_objective_acceptance_gate: true,
            ..Default::default()
        }),
        SelectionRecommendation::SingleAgent
    );
    assert_eq!(
        evaluate_collaboration_selection(&CollaborationSignals {
            uncertain_approach_or_retries: true,
            has_objective_acceptance_gate: true,
            ..Default::default()
        }),
        SelectionRecommendation::BestOfN
    );
    assert_eq!(
        evaluate_collaboration_selection(&CollaborationSignals {
            parallel_ready_leaves: 3,
            has_objective_acceptance_gate: true,
            ..Default::default()
        }),
        SelectionRecommendation::ClaimBoard
    );
    assert_eq!(
        evaluate_collaboration_selection(&CollaborationSignals {
            parallel_ready_leaves: 3,
            has_objective_acceptance_gate: false,
            shared_cross_subagent_contract: true,
            ..Default::default()
        }),
        SelectionRecommendation::Hierarchical
    );
    assert_eq!(
        evaluate_collaboration_selection(&CollaborationSignals::default()),
        SelectionRecommendation::SingleAgent
    );
}

fn waiting_decision_row() -> NodeRow {
    NodeRow {
        node_uuid: "node-1".into(),
        handle: "n1".into(),
        revision: 1,
        state: NodeState::Waiting,
        attempt: 1,
        queue_reservation: None,
        wait: Some(NodeWaitInfo {
            wait_reason: "decision_pending: triage/q1".into(),
            wait_owner: "human:owner-1".into(),
            release_event: "signal_ready".into(),
            return_point: "decision_tree".into(),
        }),
        acceptance_gate: None,
        code_writers: BTreeSet::new(),
        deterministic_receipt: None,
        decision_cursor: Some(DecisionCursor {
            tree_id: "triage".into(),
            current_question_id: "q1".into(),
            chosen_path: vec!["go_deeper".into()],
            expires_at: 10_000,
        }),
    }
}

#[test]
fn decision_cursor_blocks_execution_events_and_terminal_abort_clears_it() {
    let ctx = NodeTransitionContext {
        actor_agent_uuid: Some("verifier".into()),
        release_condition_revalidated: true,
        deterministic_receipt: Some("sha256:ok".into()),
        ..Default::default()
    };
    for event in NodeEvent::ALL {
        if matches!(event, NodeEvent::Cancel | NodeEvent::Fail) {
            continue;
        }
        let mut row = waiting_decision_row();
        assert_eq!(apply_node_event(&mut row, event, &ctx).unwrap_err().kind, KIND_DECISION_PENDING, "{event:?}");
        assert_eq!(row.state, NodeState::Waiting);
        assert_eq!(row.revision, 1);
        assert!(row.decision_cursor.is_some());
    }
    for event in [NodeEvent::Cancel, NodeEvent::Fail] {
        let mut row = waiting_decision_row();
        apply_node_event(&mut row, event, &ctx).unwrap();
        assert!(row.state.is_terminal());
        assert!(row.wait.is_none());
        assert!(row.decision_cursor.is_none());
    }
}

#[test]
fn agent_row_session_is_optional_round_trips_and_rejects_blank_agent() {
    let mut row = sample_agent("session-agent", None);
    let value = serde_json::to_value(&row).expect("serialize");
    assert!(value.get("session").is_none(), "session is skipped when None: {value}");
    let back: AgentRow = serde_json::from_value(value).expect("deserialize");
    assert_eq!(back.session, None);
    assert!(row.validate_session().is_ok());

    let mut legacy = serde_json::to_value(&row).expect("serialize");
    legacy.as_object_mut().expect("object").remove("session");
    let parsed: AgentRow = serde_json::from_value(legacy).expect("legacy agents default to None");
    assert_eq!(parsed.session, None);

    let session = SessionRef {
        agent: "claude".into(),
        native_session_id: "sess-123".into(),
        provider: "anthropic".into(),
        model: "claude-opus-4-1".into(),
        account_home: "/home/can/.claude".into(),
    };
    row.session = Some(session.clone());
    let value = serde_json::to_value(&row).expect("serialize");
    assert_eq!(value["session"]["native_session_id"], "sess-123");
    let back: AgentRow = serde_json::from_value(value).expect("deserialize");
    assert_eq!(back.session, Some(session));
    assert!(back.validate_session().is_ok());

    let mut blank = row.clone();
    blank.session.as_mut().unwrap().agent = "  ".into();
    assert_eq!(blank.validate_session().unwrap_err().kind, "invalid_params");
}
