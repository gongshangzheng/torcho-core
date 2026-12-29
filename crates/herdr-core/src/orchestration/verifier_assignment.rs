//! Core-owned verifier assignment records.
//!
//! The record binds one authenticated submit snapshot and execution Run to the
//! active verify Run and its pending Criterion IDs. Criterion and Evidence
//! material stays owned by the trusted task service; this module stores only
//! the runtime binding that Core must validate before launch or signoff.

use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const KIND_SNAPSHOT_MISMATCH: &str = "snapshot_mismatch";
pub const KIND_STALE_RUN: &str = "stale_run";

fn non_empty(field: &str, value: &str) -> Result<String, RpcError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(RpcError::invalid_params(format!("{field} must not be empty")));
    }
    if trimmed.chars().any(char::is_control) {
        return Err(RpcError::invalid_params(format!("{field} must not contain control characters")));
    }
    Ok(trimmed.to_string())
}

pub fn bound_change(task_key: &str) -> Option<&str> {
    let rest = task_key.strip_prefix("openspec:")?;
    let (change, _) = rest.split_once(":id:")?;
    (!change.is_empty() && !change.contains('/')).then_some(change)
}

/// Input supplied only by the trusted tspec submit service above the RPC
/// boundary. Every field is validated against the staged execution and verify
/// Runs before the assignment is committed with admission.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VerifierDispatchBinding {
    pub assignment_key: String,
    pub snapshot_sha256: String,
    pub task_key: String,
    pub execution_run_id: String,
    pub criterion_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_verify_run_id: Option<String>,
}

impl VerifierDispatchBinding {
    pub fn validate(&self) -> Result<(), RpcError> {
        non_empty("assignment_key", &self.assignment_key)?;
        non_empty("snapshot_sha256", &self.snapshot_sha256)?;
        non_empty("task_key", &self.task_key)?;
        non_empty("execution_run_id", &self.execution_run_id)?;
        sorted_unique("criterion_id", self.criterion_ids.clone())?;
        if self.criterion_ids.is_empty() {
            return Err(RpcError::invalid_params("verifier assignment requires at least one pending criterion id"));
        }
        if self.replace_verify_run_id.as_deref().is_some_and(|id| id.trim().is_empty()) {
            return Err(RpcError::invalid_params("replace_verify_run_id must not be empty"));
        }
        Ok(())
    }
}

/// A staged verify assignment ready to commit in the same snapshot as the
/// execution/verify Runs and queue reservation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedVerifierAssignment {
    pub binding: VerifierDispatchBinding,
    pub verify_run_id: String,
    pub verify_node_uuid: String,
    pub execution_node_uuid: String,
    pub verifier_agent_uuid: String,
    pub verifier_agent_handle: String,
}

impl StagedVerifierAssignment {
    pub fn into_assignment(self, created_ms: u64) -> Result<VerifierAssignment, RpcError> {
        VerifierAssignment::new(
            &self.binding.assignment_key,
            &self.binding.snapshot_sha256,
            &self.binding.task_key,
            &self.binding.execution_run_id,
            &self.verify_run_id,
            &self.verifier_agent_uuid,
            &self.verify_node_uuid,
            self.binding.criterion_ids,
            created_ms,
        )
    }
}

pub fn stage_for_runs(
    core: &crate::orchestration::core_store::CoreStore,
    binding: &VerifierDispatchBinding,
    verify_run_id: &str,
    verify_node_uuid: &str,
    verifier_agent_uuid: &str,
    verifier_agent_handle: &str,
) -> Result<StagedVerifierAssignment, RpcError> {
    binding.validate()?;
    let execution = core.run_by_uuid(&binding.execution_run_id).ok_or_else(|| {
        RpcError::new(
            "not_found",
            format!("verifier binding execution Run {} does not exist", binding.execution_run_id),
            "submit the current execution Run before dispatching verification",
        )
    })?;
    let verify = core.run_by_uuid(verify_run_id).ok_or_else(|| {
        RpcError::new(
            "not_found",
            format!("verify Run {verify_run_id} was not staged for the assignment"),
            "stage the verify Node and Run before binding the assignment",
        )
    })?;
    if execution.run_id == verify_run_id
        || execution.node_uuid == verify_node_uuid
        || execution.agent_uuid == verifier_agent_uuid
    {
        return Err(RpcError::new(
            "snapshot_mismatch",
            "verifier binding must name distinct execution and verify Runs, Nodes, and Agents",
            "bind verification to an independent verify Run",
        ));
    }
    let task_key = |run: &crate::orchestration::run::Run| match run.task.key() {
        crate::orchestration::run::TaskKey::OpenSpec(change, org_id) => {
            format!("openspec:{change}:id:{org_id}")
        }
        crate::orchestration::run::TaskKey::Direct(task_key) => format!("direct:{task_key}"),
    };
    if task_key(execution) != binding.task_key || task_key(verify) != binding.task_key {
        return Err(RpcError::new(
            "snapshot_mismatch",
            "verifier binding task key does not match the execution and verify Runs",
            "bind the assignment to the current execution Run for the same task",
        ));
    }
    if verify.agent_uuid != verifier_agent_uuid || verify.node_uuid != verify_node_uuid {
        return Err(RpcError::invalid_params("verify Run identity does not match the verifier binding"));
    }
    let execution_node = core.state().nodes.get(&execution.node_uuid).ok_or_else(|| {
        RpcError::new(
            "not_found",
            format!("verifier binding execution Node {} does not exist", execution.node_uuid),
            "submit the current execution Run before dispatching verification",
        )
    })?;
    let verify_node = core.state().nodes.get(verify_node_uuid).ok_or_else(|| {
        RpcError::new(
            "not_found",
            format!("verify Node {verify_node_uuid} does not exist"),
            "stage the verify Node and Run before binding the assignment",
        )
    })?;
    if execution_node.node_kind == crate::orchestration::core_sm::NodeKind::Verify
        || verify_node.node_kind != crate::orchestration::core_sm::NodeKind::Verify
        || execution_node.attempt != execution.attempt
        || verify_node.attempt != verify.attempt
        || !matches!(
            execution_node.state,
            crate::orchestration::core_sm::NodeState::Active
                | crate::orchestration::core_sm::NodeState::Verifying
                | crate::orchestration::core_sm::NodeState::Completed
        )
        || !matches!(
            verify_node.state,
            crate::orchestration::core_sm::NodeState::Ready
                | crate::orchestration::core_sm::NodeState::Active
        )
    {
        return Err(RpcError::new(
            "snapshot_mismatch",
            "verifier binding must name a live execution Node and a current verify Node",
            "bind the assignment to the current verify Run before it settles and its independent execution Run",
        ));
    }
    let role = |run: &crate::orchestration::run::Run| {
        run.work_role.as_deref().and_then(|role| crate::orchestration::roles::WorkRole::parse(role).ok())
    };
    if role(verify) != Some(crate::orchestration::roles::WorkRole::Verifier)
        || role(execution) == Some(crate::orchestration::roles::WorkRole::Verifier)
    {
        return Err(RpcError::new(
            "snapshot_mismatch",
            "verifier binding must bind a verifier Run to a non-verifier execution Run",
            "create or choose an independent verifier Run for this execution",
        ));
    }
    if core.verifier_assignments().values().any(|existing| existing.verify_run_id == verify_run_id) {
        return Err(RpcError::new(
            KIND_STALE_RUN,
            format!("verify Run {verify_run_id} already belongs to a verifier assignment"),
            "create a new verify Run UUID for every verifier assignment or replacement",
        ));
    }
    Ok(StagedVerifierAssignment {
        binding: binding.clone(),
        verify_run_id: verify_run_id.to_string(),
        verify_node_uuid: verify_node_uuid.to_string(),
        execution_node_uuid: execution.node_uuid.clone(),
        verifier_agent_uuid: verifier_agent_uuid.to_string(),
        verifier_agent_handle: verifier_agent_handle.to_string(),
    })
}

fn sorted_unique(field: &str, values: Vec<String>) -> Result<Vec<String>, RpcError> {
    let mut out = values.into_iter().map(|value| non_empty(field, &value)).collect::<Result<Vec<_>, _>>()?;
    out.sort();
    out.dedup();
    Ok(out)
}

fn immutable_record_digest(
    assignment_key: &str,
    snapshot_sha256: &str,
    task_key: &str,
    execution_run_id: &str,
    verify_run_id: &str,
    verifier_agent_uuid: &str,
    verifier_node_uuid: &str,
    criterion_ids: &[String],
    created_ms: u64,
) -> String {
    use sha2::{Digest, Sha256};
    let created_ms = created_ms.to_string();
    let mut hasher = Sha256::new();
    hasher.update((criterion_ids.len() as u64).to_be_bytes());
    for part in [
        assignment_key,
        snapshot_sha256,
        task_key,
        execution_run_id,
        verify_run_id,
        verifier_agent_uuid,
        verifier_node_uuid,
        created_ms.as_str(),
    ] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    for criterion_id in criterion_ids {
        hasher.update((criterion_id.len() as u64).to_be_bytes());
        hasher.update(criterion_id.as_bytes());
    }
    hasher.finalize().iter().map(|byte| format!("{byte:02x}")).collect()
}

/// One Core-owned binding for a pending verifier assignment.
///
/// `key` is the authenticated snapshot identity, selected by the trusted
/// submit service as a collision-resistant value. `execution_run_id` and
/// `verify_run_id` are immutable Run UUIDs; a reassignment creates a distinct
/// verify Run rather than incrementing an attempt or reusing this row.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct VerifierAssignment {
    pub assignment_key: String,
    pub snapshot_sha256: String,
    pub task_key: String,
    pub execution_run_id: String,
    pub verify_run_id: String,
    pub verifier_agent_uuid: String,
    pub verifier_node_uuid: String,
    pub criterion_ids: Vec<String>,
    pub created_ms: u64,
    #[serde(default)]
    pub record_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replaced_by_verify_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub closed_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub close_reason: Option<String>,
}

impl VerifierAssignment {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        assignment_key: &str,
        snapshot_sha256: &str,
        task_key: &str,
        execution_run_id: &str,
        verify_run_id: &str,
        verifier_agent_uuid: &str,
        verifier_node_uuid: &str,
        criterion_ids: Vec<String>,
        created_ms: u64,
    ) -> Result<Self, RpcError> {
        let criterion_ids = sorted_unique("criterion_id", criterion_ids)?;
        if criterion_ids.is_empty() {
            return Err(RpcError::invalid_params("verified assignment requires at least one pending criterion id"));
        }
        let assignment_key = non_empty("assignment_key", assignment_key)?;
        let snapshot_sha256 = non_empty("snapshot_sha256", snapshot_sha256)?;
        let task_key = non_empty("task_key", task_key)?;
        let execution_run_id = non_empty("execution_run_id", execution_run_id)?;
        let verify_run_id = non_empty("verify_run_id", verify_run_id)?;
        let verifier_agent_uuid = non_empty("verifier_agent_uuid", verifier_agent_uuid)?;
        let verifier_node_uuid = non_empty("verifier_node_uuid", verifier_node_uuid)?;
        let record_digest = immutable_record_digest(
            &assignment_key,
            &snapshot_sha256,
            &task_key,
            &execution_run_id,
            &verify_run_id,
            &verifier_agent_uuid,
            &verifier_node_uuid,
            &criterion_ids,
            created_ms,
        );
        Ok(Self {
            assignment_key,
            snapshot_sha256,
            task_key,
            execution_run_id,
            verify_run_id,
            verifier_agent_uuid,
            verifier_node_uuid,
            criterion_ids,
            created_ms,
            record_digest,
            replaced_by_verify_run_id: None,
            closed_ms: None,
            close_reason: None,
        })
    }

    pub fn is_active(&self) -> bool {
        self.closed_ms.is_none() && self.replaced_by_verify_run_id.is_none()
    }

    pub fn validate(&self) -> Result<(), RpcError> {
        let rebuilt = Self::new(
            &self.assignment_key,
            &self.snapshot_sha256,
            &self.task_key,
            &self.execution_run_id,
            &self.verify_run_id,
            &self.verifier_agent_uuid,
            &self.verifier_node_uuid,
            self.criterion_ids.clone(),
            self.created_ms,
        )?;
        let mut expected = rebuilt;
        expected.replaced_by_verify_run_id = self.replaced_by_verify_run_id.clone();
        expected.closed_ms = self.closed_ms;
        expected.close_reason = self.close_reason.clone();
        if expected != *self {
            return Err(RpcError::new(
                "recovery_required",
                format!("verifier assignment {} carries invalid fields", self.assignment_key),
                "stop startup in recovery barrier and inspect core-state.json",
            ));
        }
        if self.replaced_by_verify_run_id.as_deref().is_some_and(|next| next.trim().is_empty()) {
            return Err(RpcError::new(
                "recovery_required",
                format!("replaced verifier assignment {} has an empty replacement Run", self.assignment_key),
                "stop startup in recovery barrier and inspect core-state.json",
            ));
        }
        if self.replaced_by_verify_run_id.as_deref() == Some(self.verify_run_id.as_str()) {
            return Err(RpcError::new(
                "recovery_required",
                format!("verifier assignment {} replaces itself", self.assignment_key),
                "stop startup in recovery barrier and inspect core-state.json",
            ));
        }
        if self.replaced_by_verify_run_id.is_some() && self.closed_ms.is_none() {
            return Err(RpcError::new(
                "recovery_required",
                format!("replaced verifier assignment {} has no close time", self.assignment_key),
                "stop startup in recovery barrier and inspect core-state.json",
            ));
        }
        if self.closed_ms.is_none() && (self.replaced_by_verify_run_id.is_some() || self.close_reason.is_some()) {
            return Err(RpcError::new(
                "recovery_required",
                format!("active verifier assignment {} carries closure fields", self.assignment_key),
                "stop startup in recovery barrier and inspect core-state.json",
            ));
        }
        if self.closed_ms.is_some() && self.close_reason.as_deref().is_none_or(|reason| reason.trim().is_empty()) {
            return Err(RpcError::new(
                "recovery_required",
                format!("closed verifier assignment {} has no close reason", self.assignment_key),
                "stop startup in recovery barrier and inspect core-state.json",
            ));
        }
        Ok(())
    }

    pub fn require_current_run(&self, verify_run_id: &str) -> Result<(), RpcError> {
        if !self.is_active() || self.verify_run_id != verify_run_id {
            return Err(RpcError::new(
                KIND_STALE_RUN,
                format!(
                    "verifier run {verify_run_id} is not the active assignment run (active: {})",
                    self.verify_run_id
                ),
                "use the current verifier assignment run or reassign through the authenticated submit service",
            ));
        }
        Ok(())
    }

    pub fn ensure_snapshot(&self, snapshot_sha256: &str) -> Result<(), RpcError> {
        if self.snapshot_sha256 != snapshot_sha256 {
            return Err(RpcError::new(
                KIND_SNAPSHOT_MISMATCH,
                format!("verify run {} is bound to a different submission snapshot", self.verify_run_id),
                "reload the current submission and verifier assignment before continuing",
            ));
        }
        Ok(())
    }
}

/// Core-owned lookup table keyed by the authenticated assignment identity.
pub type VerifierAssignments = BTreeMap<String, VerifierAssignment>;

pub fn validate_assignments(assignments: &VerifierAssignments) -> Result<(), RpcError> {
    let mut verify_runs = BTreeMap::new();
    let mut execution_runs = BTreeSet::new();
    let mut verify_nodes = BTreeSet::new();
    for (key, assignment) in assignments {
        assignment.validate()?;
        if key != &assignment.assignment_key {
            return Err(RpcError::new(
                "recovery_required",
                format!("verifier assignment key {key:?} differs from stored key {:?}", assignment.assignment_key),
                "stop startup in recovery barrier and inspect core-state.json",
            ));
        }
        if verify_runs.insert(&assignment.verify_run_id, key).is_some() {
            return Err(RpcError::new(
                "recovery_required",
                format!("verify Run {} is bound to multiple assignments", assignment.verify_run_id),
                "stop startup in recovery barrier and inspect core-state.json",
            ));
        }
        if assignment.is_active() && !execution_runs.insert(assignment.execution_run_id.as_str()) {
            return Err(RpcError::new(
                "recovery_required",
                format!(
                    "execution Run {} is bound to multiple active verifier assignments",
                    assignment.execution_run_id
                ),
                "stop startup in recovery barrier and inspect core-state.json",
            ));
        }
        if assignment.is_active() && !verify_nodes.insert(assignment.verifier_node_uuid.as_str()) {
            return Err(RpcError::new(
                "recovery_required",
                format!(
                    "verify Node {} is bound to multiple active verifier assignments",
                    assignment.verifier_node_uuid
                ),
                "stop startup in recovery barrier and inspect core-state.json",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assignment() -> VerifierAssignment {
        VerifierAssignment::new(
            "snap:change:task",
            "a".repeat(64).as_str(),
            "openspec:change:task",
            "exec-run",
            "verify-run",
            "verify-agent",
            "verify-node",
            vec!["criterion-b".into(), "criterion-a".into(), "criterion-a".into()],
            10,
        )
        .unwrap()
    }

    #[test]
    fn assignment_is_immutable_and_sorted_by_criterion_id() {
        let row = assignment();
        assert_eq!(row.criterion_ids, vec!["criterion-a", "criterion-b"]);
        row.validate().unwrap();
        row.ensure_snapshot(&"a".repeat(64)).unwrap();
        assert_eq!(row.ensure_snapshot(&"b".repeat(64)).unwrap_err().kind, KIND_SNAPSHOT_MISMATCH);
    }

    #[test]
    fn stale_or_replaced_verify_run_cannot_sign() {
        let mut row = assignment();
        row.require_current_run("verify-run").unwrap();
        assert_eq!(row.require_current_run("old-run").unwrap_err().kind, KIND_STALE_RUN);
        row.replaced_by_verify_run_id = Some("new-run".into());
        assert_eq!(row.require_current_run("verify-run").unwrap_err().kind, KIND_STALE_RUN);
    }

    #[test]
    fn empty_criteria_are_refused() {
        let error = VerifierAssignment::new(
            "snap:change:task",
            &"a".repeat(64),
            "openspec:change:task",
            "exec-run",
            "verify-run",
            "verify-agent",
            "verify-node",
            Vec::new(),
            10,
        )
        .unwrap_err();
        assert_eq!(error.kind, "invalid_params");
    }

    #[test]
    fn assignment_validation_rejects_duplicate_active_verify_runs() {
        let row = assignment();
        let second = VerifierAssignment::new(
            "snap:change:other",
            &"a".repeat(64),
            "openspec:change:task",
            "exec-run",
            "verify-run",
            "verify-agent",
            "verify-node",
            vec!["criterion-a".into(), "criterion-b".into()],
            10,
        )
        .unwrap();
        let mut map = VerifierAssignments::new();
        map.insert(row.assignment_key.clone(), row);
        map.insert(second.assignment_key.clone(), second);
        assert_eq!(validate_assignments(&map).unwrap_err().kind, "recovery_required");
    }

    #[test]
    fn assignment_validation_rejects_reusing_closed_verify_runs_but_allows_replacement_identities() {
        let mut closed = assignment();
        closed.closed_ms = Some(20);
        closed.close_reason = Some("reassigned".into());
        let reuse_verify = VerifierAssignment::new(
            "snap:change:verify",
            &"a".repeat(64),
            "openspec:change:task",
            "exec-run-2",
            "verify-run",
            "verify-agent-2",
            "verify-node-2",
            vec!["criterion-a".into(), "criterion-b".into()],
            11,
        )
        .unwrap();
        let mut map = VerifierAssignments::from([(closed.assignment_key.clone(), closed.clone())]);
        map.insert(reuse_verify.assignment_key.clone(), reuse_verify);
        assert_eq!(validate_assignments(&map).unwrap_err().kind, "recovery_required");

        let replacement = VerifierAssignment::new(
            "snap:change:replacement",
            &"a".repeat(64),
            "openspec:change:task",
            "exec-run",
            "verify-run-2",
            "verify-agent-2",
            "verify-node",
            vec!["criterion-a".into(), "criterion-b".into()],
            11,
        )
        .unwrap();
        let mut map = VerifierAssignments::from([(closed.assignment_key.clone(), closed)]);
        map.insert(replacement.assignment_key.clone(), replacement);
        validate_assignments(&map).expect("a replacement may reuse the execution Run and verify Node");
    }

    #[test]
    fn active_rows_reject_mutated_immutable_fields_and_closure_without_reason() {
        let mut row = assignment();
        row.created_ms = 11;
        assert_eq!(row.validate().unwrap_err().kind, "recovery_required");

        let mut closed = assignment();
        closed.closed_ms = Some(20);
        assert_eq!(closed.validate().unwrap_err().kind, "recovery_required");

        let mut replaced = assignment();
        replaced.replaced_by_verify_run_id = Some("next-run".into());
        assert_eq!(
            replaced.validate().unwrap_err().kind,
            "recovery_required",
            "a replacement without a close time is malformed"
        );

        let mut valid = assignment();
        valid.closed_ms = Some(20);
        valid.close_reason = Some("reassigned".into());
        valid.replaced_by_verify_run_id = Some("next-run".into());
        valid.validate().unwrap();
        assert!(!valid.is_active());
    }

    #[test]
    fn bound_change_is_parsed_only_for_openspec_task_keys() {
        assert_eq!(bound_change("openspec:change-a:id:1.1"), Some("change-a"));
        assert_eq!(bound_change("direct:plain-task"), None);
        assert_eq!(bound_change("openspec:bad/change:id:1"), None);
    }

    #[test]
    fn staged_binding_refuses_terminal_verify_nodes_and_replayed_verify_runs() {
        use crate::orchestration::core_sm::{NodeKind, NodeState};
        use crate::orchestration::core_store::CoreStore;
        use crate::orchestration::run::{TaskRef, sample_record, test_add_run};

        let execution = || {
            let mut run = sample_record(NodeState::Active);
            run.run_id = "exec-run".into();
            run.node_uuid = "exec-node".into();
            run.agent_uuid = "driver".into();
            run.task = TaskRef::openspec("chg", "1.1");
            run.work_role = Some("executor".into());
            run
        };
        let verify = || {
            let mut run = sample_record(NodeState::Active);
            run.run_id = "verify-run".into();
            run.node_uuid = "verify-node".into();
            run.agent_uuid = "verifier".into();
            run.terminal = Some("t8".into());
            run.task = TaskRef::openspec("chg", "1.1");
            run.work_role = Some("verifier".into());
            run
        };
        let binding = VerifierDispatchBinding {
            assignment_key: "snap:chg:1.1".into(),
            snapshot_sha256: "a".repeat(64),
            task_key: "openspec:chg:id:1.1".into(),
            execution_run_id: "exec-run".into(),
            criterion_ids: vec!["c1".into()],
            replace_verify_run_id: None,
        };

        let mut store = CoreStore::empty();
        test_add_run(&mut store, execution(), NodeState::Active);
        test_add_run(&mut store, verify(), NodeState::Active);
        store.state_mut().nodes.get_mut("verify-node").unwrap().node_kind = NodeKind::Verify;
        store.state_mut().nodes.get_mut("verify-node").unwrap().attempt = 1;
        stage_for_runs(&store, &binding, "verify-run", "verify-node", "verifier", "verifier").unwrap();

        let mut settled = store.clone();
        settled.state_mut().nodes.get_mut("verify-node").unwrap().state = NodeState::Completed;
        assert_eq!(
            stage_for_runs(&settled, &binding, "verify-run", "verify-node", "verifier", "verifier")
                .unwrap_err()
                .kind,
            KIND_SNAPSHOT_MISMATCH
        );

        let row = VerifierAssignment::new(
            &binding.assignment_key,
            &binding.snapshot_sha256,
            &binding.task_key,
            &binding.execution_run_id,
            "verify-run",
            "verifier",
            "verify-node",
            binding.criterion_ids.clone(),
            10,
        )
        .unwrap();
        store.bind_verifier_assignment(row).unwrap();
        assert_eq!(
            stage_for_runs(&store, &binding, "verify-run", "verify-node", "verifier", "verifier")
                .unwrap_err()
                .kind,
            KIND_STALE_RUN
        );
    }
}
