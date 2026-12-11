//! The two lifecycle policy fields: written once at admission, refused
//! afterwards. Roles are stated by the caller and interpreted by child 4; this
//! module carries only the defaults the master states.

use crate::orchestration::run::{ReclaimPolicy, Run, State, Survival};
use crate::rpc::RpcError;

pub const KIND_POLICY_IMMUTABLE: &str = "policy_immutable";

/// The master's admission defaults. A coordinator-class run is admitted
/// ~never~ with ~independent~; a delegated sub-agent is ~when_done~ with
/// ~ephemeral_parent~. Any other stated role takes the sub-agent pair, which is
/// the safe direction: it dies with its parent and may be reclaimed when done.
pub fn defaults_for_role(role: &str) -> (ReclaimPolicy, Survival) {
    match role {
        "coordinator" | "planner" | "reviewer" => (ReclaimPolicy::Never, Survival::Independent),
        _ => (ReclaimPolicy::WhenDone, Survival::EphemeralParent),
    }
}

/// Write both policy fields on a record that has only just been admitted: in
/// ~Admitted~ with no history yet. Anything later is a change, and changes are
/// refused by the two functions below.
pub fn apply_admission_policy(
    record: &mut Run,
    reclaim_policy: Option<ReclaimPolicy>,
    survival: Option<Survival>,
) -> Result<(), RpcError> {
    if record.state != State::Admitted || !record.history.is_empty() {
        return Err(RpcError::new(
            KIND_POLICY_IMMUTABLE,
            format!("policy for run {} attempt {} is already admitted and immutable", record.run_id, record.attempt),
            "reclaim_policy and survival are set at admission and never change",
        ));
    }
    let (default_reclaim, default_survival) = defaults_for_role(&record.role);
    record.reclaim_policy = reclaim_policy.unwrap_or(default_reclaim);
    record.survival = survival.unwrap_or(default_survival);
    Ok(())
}

pub fn change_reclaim_policy(record: &Run, _value: ReclaimPolicy) -> Result<(), RpcError> {
    Err(RpcError::new(
        KIND_POLICY_IMMUTABLE,
        format!(
            "reclaim_policy of run {} is {:?} and cannot change to {:?}",
            record.run_id, record.reclaim_policy, _value
        ),
        "reclaim_policy is set at admission and immutable afterwards",
    ))
}

pub fn change_survival(record: &Run, _value: Survival) -> Result<(), RpcError> {
    Err(RpcError::new(
        KIND_POLICY_IMMUTABLE,
        format!("survival of run {} is {:?} and cannot change to {:?}", record.run_id, record.survival, _value),
        "survival is set at admission and immutable afterwards",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::{State, sample_record};

    #[test]
    fn policy_defaults_by_role_and_refuses_every_change() {
        let mut worker = sample_record(State::Admitted);
        worker.role = "worker".into();
        apply_admission_policy(&mut worker, None, None).expect("admission writes policy");
        assert_eq!(worker.reclaim_policy, ReclaimPolicy::WhenDone);
        assert_eq!(worker.survival, Survival::EphemeralParent);

        let mut coordinator = sample_record(State::Admitted);
        coordinator.role = "coordinator".into();
        apply_admission_policy(&mut coordinator, None, None).expect("admission writes policy");
        assert_eq!(coordinator.reclaim_policy, ReclaimPolicy::Never);
        assert_eq!(coordinator.survival, Survival::Independent);

        let mut explicit = sample_record(State::Admitted);
        apply_admission_policy(&mut explicit, Some(ReclaimPolicy::Never), Some(Survival::Independent))
            .expect("stated policy stands");
        assert_eq!(explicit.reclaim_policy, ReclaimPolicy::Never);
        assert_eq!(explicit.survival, Survival::Independent);

        let err = change_reclaim_policy(&worker, ReclaimPolicy::Never).expect_err("immutable");
        assert_eq!(err.kind, KIND_POLICY_IMMUTABLE);
        assert!(err.message.contains("reclaim_policy"), "names the field: {}", err.message);
        let err = change_survival(&worker, Survival::Independent).expect_err("immutable");
        assert!(err.message.contains("survival"), "names the field: {}", err.message);
        assert_eq!(worker.reclaim_policy, ReclaimPolicy::WhenDone, "stored values unchanged");
        assert_eq!(worker.survival, Survival::EphemeralParent);

        let mut underway = sample_record(State::Executing);
        let err =
            apply_admission_policy(&mut underway, Some(ReclaimPolicy::Never), None).expect_err("admission is over");
        assert_eq!(err.kind, KIND_POLICY_IMMUTABLE);
        assert_eq!(underway.reclaim_policy, ReclaimPolicy::WhenDone, "the default it was admitted with stands");
    }
}
