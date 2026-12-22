//! Lifecycle policy fields set once at admission and refused afterwards.

use crate::orchestration::core_sm::NodeState;
use crate::orchestration::run::{ReclaimPolicy, Run, Survival};
use crate::rpc::RpcError;

pub const KIND_POLICY_IMMUTABLE: &str = "policy_immutable";

pub fn defaults_for(work_role: Option<&str>, _role: &str) -> (ReclaimPolicy, Survival) {
    if is_long_lived(work_role) {
        (ReclaimPolicy::Never, Survival::Independent)
    } else {
        (ReclaimPolicy::WhenDone, Survival::EphemeralParent)
    }
}

pub fn is_long_lived(work_role: Option<&str>) -> bool {
    matches!(work_role, Some("coordinator" | "planner" | "architect"))
}

pub fn apply_admission_policy(
    record: &mut Run,
    state: NodeState,
    reclaim_policy: Option<ReclaimPolicy>,
    survival: Option<Survival>,
) -> Result<(), RpcError> {
    if state != NodeState::Pending || !record.history.is_empty() {
        return Err(RpcError::new(
            KIND_POLICY_IMMUTABLE,
            format!(
                "policy for execution {} attempt {} is already admitted and immutable",
                record.run_id, record.attempt
            ),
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
            "reclaim_policy of execution {} is {:?} and cannot change to {:?}",
            record.run_id, record.reclaim_policy, _value
        ),
        "reclaim_policy is set at admission and immutable afterwards",
    ))
}

pub fn change_survival(record: &Run, _value: Survival) -> Result<(), RpcError> {
    Err(RpcError::new(
        KIND_POLICY_IMMUTABLE,
        format!("survival of execution {} is {:?} and cannot change to {:?}", record.run_id, record.survival, _value),
        "survival is set at admission and immutable afterwards",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::sample_record;

    #[test]
    fn policy_defaults_by_role_and_refuses_every_change() {
        let mut worker = sample_record(NodeState::Pending);
        worker.role = "worker".into();
        apply_admission_policy(&mut worker, NodeState::Pending, None, None).expect("admission writes policy");
        assert_eq!(worker.reclaim_policy, ReclaimPolicy::WhenDone);
        assert_eq!(worker.survival, Survival::EphemeralParent);

        for (work_role, role) in [("planner", "worker"), ("architect", "reviewer"), ("coordinator", "worker")] {
            let mut record = sample_record(NodeState::Pending);
            record.work_role = Some(work_role.into());
            record.role = role.into();
            apply_admission_policy(&mut record, NodeState::Pending, None, None).expect("admission writes policy");
            assert_eq!(record.reclaim_policy, ReclaimPolicy::Never, "{work_role}/{role}");
            assert_eq!(record.survival, Survival::Independent, "{work_role}/{role}");
        }

        let err = change_reclaim_policy(&worker, ReclaimPolicy::Never).expect_err("immutable");
        assert_eq!(err.kind, KIND_POLICY_IMMUTABLE);
        let mut active = sample_record(NodeState::Active);
        assert_eq!(
            apply_admission_policy(&mut active, NodeState::Active, Some(ReclaimPolicy::Never), None).unwrap_err().kind,
            KIND_POLICY_IMMUTABLE
        );
    }
}
