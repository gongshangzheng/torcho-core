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
