//! The two lifecycle policy fields: written once at admission, refused
//! afterwards. Roles are stated by the caller and interpreted by child 4; this
//! module carries only the defaults the master states.

use crate::orchestration::run::{ReclaimPolicy, Run, State, Survival};
use crate::rpc::RpcError;

pub const KIND_POLICY_IMMUTABLE: &str = "policy_immutable";

/// The admission defaults by permission tier, for records with no work role
/// (legacy shapes in tests). Only the coordinator and planner tiers are
/// long-lived; reviewer and worker runs are one-shot.
pub fn defaults_for_role(role: &str) -> (ReclaimPolicy, Survival) {
    match role {
        "coordinator" | "planner" => (ReclaimPolicy::Never, Survival::Independent),
        _ => (ReclaimPolicy::WhenDone, Survival::EphemeralParent),
    }
}

/// The admission defaults by work role when one is stated. The work role,
/// not the permission tier, decides lifecycle: a profile may lower a
/// planner's permission, and the run stays long-lived. `architect` shares
/// the planner tier (same default permission ceiling) and is long-lived
/// with it; every other work role is one-shot.
pub fn defaults_for(work_role: Option<&str>, role: &str) -> (ReclaimPolicy, Survival) {
    // The work role decides where stated; the permission tier alone decides
    // for legacy records, and stands when it names a long-lived tier the
    // work role's ceiling allows (a planner-tier record is never a worker).
    let long_lived =
        matches!(work_role, Some("coordinator" | "planner" | "architect")) || matches!(role, "coordinator" | "planner");
    if long_lived
        && !matches!(work_role, Some("reviewer" | "executor" | "explorer" | "tester" | "writer" | "researcher"))
    {
        (ReclaimPolicy::Never, Survival::Independent)
    } else {
        (ReclaimPolicy::WhenDone, Survival::EphemeralParent)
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
    let (default_reclaim, default_survival) = defaults_for(record.work_role.as_deref(), &record.role);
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

        // Long-lived work roles keep ~never~/~independent~ even when a
        // profile lowered the permission tier recorded in `role`.
        for (work_role, role) in [("planner", "worker"), ("architect", "reviewer"), ("coordinator", "worker")] {
            let mut record = sample_record(State::Admitted);
            record.work_role = Some(work_role.into());
            record.role = role.into();
            apply_admission_policy(&mut record, None, None).expect("admission writes policy");
            assert_eq!(record.reclaim_policy, ReclaimPolicy::Never, "{work_role}/{role}");
            assert_eq!(record.survival, Survival::Independent, "{work_role}/{role}");
        }
        // Reviewer and every other one-shot work role take the sub-agent pair.
        for work_role in ["reviewer", "executor", "explorer", "tester", "writer", "researcher", "worker"] {
            let mut record = sample_record(State::Admitted);
            record.work_role = Some(work_role.into());
            record.role = "reviewer".into();
            apply_admission_policy(&mut record, None, None).expect("admission writes policy");
            assert_eq!(record.reclaim_policy, ReclaimPolicy::WhenDone, "{work_role}");
            assert_eq!(record.survival, Survival::EphemeralParent, "{work_role}");
        }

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
