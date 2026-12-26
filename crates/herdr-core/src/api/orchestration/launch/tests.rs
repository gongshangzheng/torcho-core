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
