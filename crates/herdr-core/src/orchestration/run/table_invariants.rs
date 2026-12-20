use crate::orchestration::core_sm::{NodeState, NodeWaitInfo};
use crate::orchestration::run::{ParkCause, ROUNDS_LIMIT, Round, Run, Table, sample_record};
use std::collections::BTreeMap;

#[test]
fn load_rejects_wait_fields_that_disagree_with_state() {
    let validate = |record: Run| {
        let mut map = BTreeMap::new();
        map.insert((record.run_id.clone(), record.attempt), record);
        Table::from_executions(map)
    };
    for state in NodeState::ALL {
        if state == NodeState::Waiting {
            let valid = sample_record(state);
            assert!(validate(valid.clone()).is_ok(), "valid Waiting accepted");

            let mut missing_wait = valid.clone();
            missing_wait.wait = None;
            assert!(validate(missing_wait).is_err(), "Waiting without wait rejected");

            let mut unspecified = valid;
            unspecified.park_cause = Some(ParkCause::Unspecified);
            assert!(validate(unspecified).is_err(), "Waiting with unspecified park_cause rejected");
        } else {
            let bare = sample_record(state);
            assert!(validate(bare.clone()).is_ok(), "{state:?} without wait accepted");
            let mut with_wait = bare;
            with_wait.wait = Some(NodeWaitInfo {
                wait_reason: "needs_authority".into(),
                wait_owner: "owner".into(),
                release_event: "signal_ready".into(),
                return_point: "decide".into(),
            });
            assert!(validate(with_wait).is_err(), "{state:?} with wait rejected");
        }
    }
}

#[test]
fn load_rejects_two_live_executions_bound_to_one_terminal() {
    let mut first = sample_record(NodeState::Active);
    first.run_id = "0123456789abcdef01234561".into();
    first.terminal = Some("t1".into());
    let mut second = sample_record(NodeState::Active);
    second.run_id = "0123456789abcdef01234562".into();
    second.terminal = Some("t1".into());

    let mut both = BTreeMap::new();
    both.insert((first.run_id.clone(), first.attempt), first.clone());
    both.insert((second.run_id.clone(), second.attempt), second.clone());
    assert!(Table::from_executions(both).is_err());

    let mut completed = second;
    completed.state = NodeState::Completed;
    let mut allowed = BTreeMap::new();
    allowed.insert((first.run_id.clone(), first.attempt), first);
    allowed.insert((completed.run_id.clone(), completed.attempt), completed);
    assert!(Table::from_executions(allowed).is_ok());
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

    let mut table = Table::default();
    let stored = table.put(record).unwrap();
    assert_eq!(stored.rounds.len(), ROUNDS_LIMIT);
}
