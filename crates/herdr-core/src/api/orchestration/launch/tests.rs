use super::*;

#[test]
fn launch_outcome_classifies_preallocated_spawn_checks() {
    let error = RpcError::new("spawn_ambiguous", "holder did not confirm spawn", "inspect runtime");
    let reason = Some("holder did not confirm spawn".to_string());
    assert_eq!(launch_outcome(PreallocatedSpawnCheck::AlreadyPresent, &error), (BatchItemState::Started, None));
    assert_eq!(
        launch_outcome(PreallocatedSpawnCheck::ConfirmedAbsent, &error),
        (BatchItemState::Failed, reason.clone())
    );
    assert_eq!(launch_outcome(PreallocatedSpawnCheck::ReadyToSpawn, &error), (BatchItemState::Unknown, reason.clone()));
    assert_eq!(launch_outcome(PreallocatedSpawnCheck::Ambiguous, &error), (BatchItemState::Unknown, reason));
}

#[test]
fn observed_exit_takes_precedence_over_an_unsent_first_message() {
    let failed =
        crate::templates::FirstMessage { sent: false, started: None, reason: Some("exited".into()), turn: None };
    assert_eq!(
        first_message_outcome(&failed, false),
        (BatchItemState::Failed, Some("first message was not sent: exited".to_string()))
    );
    assert_eq!(first_message_outcome(&failed, true), (BatchItemState::Started, None));
}

#[test]
fn parent_address_resolves_checks_known_machines_and_peers_only() {
    let mut st = crate::runtime::State::default();
    assert!(!parent_address_resolves(&st, "ghost/t1"));
    assert!(!parent_address_resolves(&st, "a/b/c"));
    assert!(!parent_address_resolves(&st, "ghost/"));
    assert!(!parent_address_resolves(&st, "t99"));

    st.machines.push(crate::machines::Machine {
        name: "rohan".into(),
        target: "rohan.invalid".into(),
        via: false,
        temporary: false,
        session: None,
        id: "m-rohan".into(),
        host: "rohan".into(),
        version: "test".into(),
        keeps_running_after_logout: None,
        logout_linger_user: None,
    });
    assert!(parent_address_resolves(&st, "rohan/t1"));
    assert!(parent_address_resolves(&st, "m-rohan/t1"));
    assert!(!parent_address_resolves(&st, "other/t1"));

    let mut peer = crate::remote::Peer::default();
    peer.name = "peer-box".into();
    st.peers.insert("peer-id".into(), peer);
    assert!(parent_address_resolves(&st, "peer-id/t2"));
    assert!(parent_address_resolves(&st, "peer-box/t2"));
}

#[test]
fn capability_digest_well_formed_accepts_none_or_64_hex() {
    assert!(capability_digest_well_formed(None));
    assert!(capability_digest_well_formed(Some(&"ab".repeat(32))));
    assert!(!capability_digest_well_formed(Some("")));
    assert!(!capability_digest_well_formed(Some("not-a-digest")));
    assert!(!capability_digest_well_formed(Some(&"z".repeat(64))));
}

#[test]
fn observe_launch_placement_requires_matching_facts_and_leaves_unproven_unsettled() {
    let labels = [("space".to_string(), "ws-1".to_string()), ("label".to_string(), "l-1".to_string())]
        .into_iter()
        .collect::<std::collections::BTreeMap<_, _>>();
    let target = crate::terminals::LaunchTarget {
        request_id: "req-1".into(),
        address: "t7".into(),
        labels: labels.clone(),
        parent: Some("t1".into()),
        holder: "h-1".into(),
    };
    let good = crate::terminals::LaunchObservation {
        observation_id: "obs-1".into(),
        address: "t7".into(),
        labels: labels.clone(),
        parent: Some("t1".into()),
        snapshot: true,
        holder: "h-1".into(),
        pid: Some(1234),
    };
    let launched = observe_launch_placement(target.clone(), good.clone());
    assert_eq!(launched.outcome, Some(crate::terminals::LaunchOutcome::Launched));

    let mut wrong_label = good;
    wrong_label.labels.insert("label".into(), "other".into());
    let unproven = observe_launch_placement(target, wrong_label);
    assert_eq!(unproven.outcome, None);
    assert_eq!(unproven.observations.len(), 1);
}

#[test]
fn validate_reuse_followup_requires_non_blank_prompt() {
    assert_eq!(validate_reuse_followup(Some("continue task")).unwrap(), "continue task");
    assert_eq!(validate_reuse_followup(None).unwrap_err().kind, "invalid_params");
    assert_eq!(validate_reuse_followup(Some("   ")).unwrap_err().kind, "invalid_params");
}
