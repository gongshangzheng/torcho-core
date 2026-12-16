use super::*;
use crate::orchestration::run::{
    FILE, ParkCause, ParkKind, ParkReason, ROUNDS_LIMIT, Round, Run, RunFile, State, Table, sample_record,
};
use serde_json::json;

fn scratch_dir() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("hc-run-table-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    dir
}

#[test]
fn load_rejects_park_fields_that_disagree_with_the_state() {
    let parked_reason = |kind: ParkKind, cause: ParkCause| ParkReason {
        kind,
        cause,
        detail: "observed".into(),
        release_condition: "the condition".into(),
    };
    let write_and_load = |record: &Run| {
        let dir = scratch_dir();
        let path = dir.join(FILE);
        std::fs::write(&path, serde_json::to_vec(&json!({"runs": [record]})).expect("bytes")).expect("write");
        let loaded = Table::load(&path);
        std::fs::remove_dir_all(&dir).expect("clean up");
        loaded
    };
    for state in [
        State::Admitted,
        State::Provisioned,
        State::Executing,
        State::Settled,
        State::Verified,
        State::Reaped,
        State::Terminated,
        State::Blocked,
        State::NeedsHuman,
    ] {
        if state.is_parked() {
            let kind = if state == State::Blocked { ParkKind::Blocked } else { ParkKind::NeedsHuman };
            let mut valid = sample_record(state);
            valid.parked_from = Some(State::Admitted);
            valid.park_reason = Some(parked_reason(kind, ParkCause::HolderLost));
            assert!(write_and_load(&valid).unreadable.is_none(), "{state:?} valid park reads clean");

            let mut missing_from = valid.clone();
            missing_from.parked_from = None;
            assert!(write_and_load(&missing_from).unreadable.is_some(), "{state:?} without parked_from rejected");

            let mut missing_reason = valid.clone();
            missing_reason.park_reason = None;
            assert!(write_and_load(&missing_reason).unreadable.is_some(), "{state:?} without park_reason rejected");

            let mut wrong_kind = valid.clone();
            wrong_kind.park_reason = Some(parked_reason(
                if kind == ParkKind::Blocked { ParkKind::NeedsHuman } else { ParkKind::Blocked },
                ParkCause::HolderLost,
            ));
            assert!(write_and_load(&wrong_kind).unreadable.is_some(), "{state:?} wrong park kind rejected");

            let mut terminal_from = valid.clone();
            terminal_from.parked_from = Some(State::Terminated);
            assert!(write_and_load(&terminal_from).unreadable.is_some(), "{state:?} terminal parked_from rejected");

            if kind == ParkKind::NeedsHuman {
                let mut unspecified = valid.clone();
                unspecified.park_reason = Some(parked_reason(kind, ParkCause::Unspecified));
                assert!(write_and_load(&unspecified).unreadable.is_some(), "NeedsHuman needs a typed cause");
            }
        } else {
            let bare = sample_record(state);
            assert!(write_and_load(&bare).unreadable.is_none(), "{state:?} without parks reads clean");
            let mut with_from = bare.clone();
            with_from.parked_from = Some(State::Executing);
            assert!(write_and_load(&with_from).unreadable.is_some(), "{state:?} parked_from rejected");
            let mut with_reason = bare.clone();
            with_reason.park_reason = Some(parked_reason(ParkKind::Blocked, ParkCause::HolderLost));
            assert!(write_and_load(&with_reason).unreadable.is_some(), "{state:?} park_reason rejected");
            let mut both = with_reason;
            both.parked_from = Some(State::Executing);
            assert!(write_and_load(&both).unreadable.is_some(), "{state:?} both park fields rejected");
        }
    }
}

#[test]
fn load_rejects_two_live_runs_bound_to_one_terminal_and_duplicate_keys() {
    let write_and_load = |records: Vec<Run>| {
        let dir = scratch_dir();
        let path = dir.join(FILE);
        std::fs::write(&path, serde_json::to_vec(&json!({"runs": records})).expect("bytes")).expect("write");
        let loaded = Table::load(&path);
        std::fs::remove_dir_all(&dir).expect("clean up");
        loaded
    };
    let mut first = sample_record(State::Executing);
    first.run_id = "0123456789abcdef01234561".into();
    first.terminal = Some("t1".into());
    let mut second = sample_record(State::Executing);
    second.run_id = "0123456789abcdef01234562".into();
    second.terminal = Some("t1".into());
    let bound = write_and_load(vec![first.clone(), second.clone()]);
    assert!(bound.unreadable.as_deref().is_some_and(|why| why.contains("terminal t1")), "{:?}", bound.unreadable);
    assert!(bound.runs.is_empty(), "a conflicting file is read as nothing, not half a table");

    let mut terminated = second.clone();
    terminated.state = State::Terminated;
    assert!(write_and_load(vec![first.clone(), terminated]).unreadable.is_none(), "terminated bindings do not bind");

    let mut remote = second.clone();
    remote.run_id = "0123456789abcdef01234563".into();
    remote.machine = Some("m2".into());
    assert!(write_and_load(vec![first.clone(), remote]).unreadable.is_none(), "distinct machines do not conflict");

    assert!(
        write_and_load(vec![first.clone(), first.clone()]).unreadable.is_some(),
        "the same run key twice is rejected rather than silently overwritten"
    );
}

#[test]
fn rounds_are_bounded_like_history_and_keep_the_newest() {
    let mut record = sample_record(State::Executing);
    for round in 1..=40u64 {
        let added = record.record_round(Round {
            round,
            state: "done".into(),
            ended_ms: 1000 + round,
            final_text: format!("turn {round}"),
            delivered_ms: None,
        });
        assert!(added, "round {round} is new");
    }
    assert_eq!(record.rounds.len(), ROUNDS_LIMIT);
    assert_eq!(record.rounds.first().expect("kept").round, 40 - ROUNDS_LIMIT as u64 + 1);
    assert_eq!(record.rounds.last().expect("kept").round, 40);
    assert!(!record.record_round(Round {
        round: 40,
        state: "done".into(),
        ended_ms: 1100,
        final_text: String::new(),
        delivered_ms: None,
    }));

    let dir = scratch_dir();
    let path = dir.join(FILE);
    let mut over = record.clone();
    for round in 41..=60u64 {
        over.rounds.push(Round {
            round,
            state: "done".into(),
            ended_ms: 1000 + round,
            final_text: String::new(),
            delivered_ms: None,
        });
    }
    let snapshot = RunFile { runs: vec![over] };
    std::fs::write(&path, serde_json::to_vec(&snapshot).expect("bytes")).expect("write");
    let loaded = Table::load(&path);
    assert!(loaded.unreadable.is_none(), "{:?}", loaded.unreadable);
    let got = loaded.get(&record.run_id, 1).expect("loaded");
    assert_eq!(got.rounds.len(), ROUNDS_LIMIT);
    assert_eq!(got.rounds.last().expect("kept").round, 60);
    assert_eq!(loaded.snapshot().runs[0].rounds.len(), ROUNDS_LIMIT);

    let mut table = Table::default();
    let mut huge = record;
    for round in 41..=60u64 {
        huge.rounds.push(Round {
            round,
            state: "done".into(),
            ended_ms: 1000 + round,
            final_text: String::new(),
            delivered_ms: None,
        });
    }
    let stored = table.put(huge).expect("put trims rounds");
    assert_eq!(stored.rounds.len(), ROUNDS_LIMIT);
    std::fs::remove_dir_all(dir).expect("clean up");
}
