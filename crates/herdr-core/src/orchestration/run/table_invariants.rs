use crate::orchestration::core_sm::NodeState;
use crate::orchestration::core_store::CoreStore;
use crate::orchestration::run::{ROUNDS_LIMIT, Round, sample_record};

#[test]
fn run_record_carries_no_node_lifecycle_fields() {
    let value = serde_json::to_value(sample_record(NodeState::Active)).expect("serializes");
    for field in ["state", "wait", "park_cause"] {
        assert!(value.get(field).is_none(), "Run must not persist {field}: {value}");
    }
}

#[test]
fn load_rejects_two_live_executions_bound_to_one_terminal() {
    let mut first = sample_record(NodeState::Active);
    first.run_id = "0123456789abcdef01234561".into();
    first.node_uuid = "node-first".into();
    first.agent_uuid = "agent-first".into();
    first.terminal = Some("t1".into());
    let mut second = sample_record(NodeState::Active);
    second.run_id = "0123456789abcdef01234562".into();
    second.node_uuid = "node-second".into();
    second.agent_uuid = "agent-second".into();
    second.terminal = Some("t1".into());

    let mut store = CoreStore::empty();
    crate::orchestration::run::test_add_run(&mut store, first.clone(), NodeState::Active);
    crate::orchestration::run::test_seed_run_unchecked(&mut store, second.clone(), NodeState::Active);
    assert!(store.validate_runs().is_err(), "two live runs on one terminal are refused");

    if let Some(node) = store.state_mut().nodes.get_mut(&second.node_uuid) {
        node.state = NodeState::Completed;
    }
    assert!(store.validate_runs().is_ok(), "a completed run releases the terminal");
}

#[test]
fn rounds_are_bounded_and_keep_newest() {
    let mut record = sample_record(NodeState::Active);
    for round in 1..=40u64 {
        assert!(record.record_round(Round {
            round,
            state: "done".into(),
            ended_ms: 1000 + round,
            final_text: format!("turn {round}"),
            delivered_ms: None,
        }));
    }
    assert_eq!(record.rounds.len(), ROUNDS_LIMIT);
    assert_eq!(record.rounds.first().unwrap().round, 40 - ROUNDS_LIMIT as u64 + 1);
    assert_eq!(record.rounds.last().unwrap().round, 40);

    let mut store = CoreStore::empty();
    let stored = store.put_run(record).unwrap();
    assert_eq!(stored.rounds.len(), ROUNDS_LIMIT);
}
