use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::orchestration::admission::{self, BatchScope, Facts, Graphs, Sample, Target, WorktreeHolding};
use crate::orchestration::batch::{
    self, BatchCommitInput, BatchItemState, BatchRecord, BatchScopeKey, BatchTaskIdentity, CommitOutcome,
    IdempotencyLookup,
};
use crate::orchestration::core_store::{AdmissionTx, CoreStore, DispatchStartTx};
use crate::orchestration::graph::{self, GraphFacts, Snapshot};
use crate::orchestration::role_config::{self, Roots};
use crate::orchestration::roles::{self, Role, WorkRole};
use crate::orchestration::run::TaskKey;
use crate::rpc::RpcError;

#[derive(Clone, Debug, Default)]
pub(super) struct DispatchSnapshot {
    pub core: CoreStore,
}

pub(super) struct PreparedBatch {
    pub input: BatchCommitInput,
    pub graphs: Graphs,
}

pub(super) fn prepare(
    mut input: BatchCommitInput,
    checkout: &Path,
    snapshots: BTreeMap<String, (Snapshot, Result<(), RpcError>)>,
    scope: Option<&BatchScope<'_>>,
    caller: Role,
    caller_work_role: Option<WorkRole>,
) -> Result<PreparedBatch, RpcError> {
    let normalized = batch::compute_content_fingerprint(&input.fingerprint_input())?;
    let mut graphs = BTreeMap::new();
    input.source_sha256.clear();
    input.scope_digest = scope
        .map(|scope| serde_json::to_vec(scope.scope).map(|bytes| crate::orchestration::identity::hex_digest(&bytes)))
        .transpose()
        .map_err(|error| RpcError::internal(format!("cannot serialize dispatch scope: {error}")))?;
    for change in &normalized.changes {
        let (snapshot, accepted) = snapshots
            .get(change)
            .ok_or_else(|| RpcError::invalid_params(format!("missing graph snapshot for {change}")))?;
        accepted.as_ref().map_err(Clone::clone)?;
        if snapshot.source_sha256.trim().is_empty() {
            return Err(RpcError::invalid_params(format!("empty sourceSha256 for {change}")));
        }
        input.source_sha256.insert(change.clone(), snapshot.source_sha256.clone());
        graphs.insert(change.clone(), Ok(GraphFacts { leaves: snapshot.leaves.clone(), accepted: Ok(()) }));
    }
    let roots = Roots::from_env(checkout);
    for (_, _, config) in &normalized.items {
        let role = WorkRole::parse(&config.role)?;
        if !roles::may_delegate_work_role(caller, caller_work_role, role) {
            return Err(roles::delegation_refusal(caller, role, "batch.dispatch"));
        }
        let profile = role_config::resolve(role, &roots)?;
        if !role.permits(profile.permission) || profile.permission.rank() > caller.rank() {
            return Err(roles::delegation_permission_refusal(
                caller,
                caller_work_role,
                role,
                profile.permission,
                "batch.dispatch",
            ));
        }
    }
    batch::compute_content_fingerprint(&input.fingerprint_input())?;
    Ok(PreparedBatch { input, graphs })
}

pub(super) async fn prepare_from_checkout(
    input: BatchCommitInput,
    checkout: &Path,
    scope: Option<&BatchScope<'_>>,
    caller: Role,
    caller_work_role: Option<WorkRole>,
) -> Result<PreparedBatch, RpcError> {
    let normalized = batch::compute_content_fingerprint(&input.fingerprint_input())?;
    let mut snapshots = BTreeMap::new();
    for change in &normalized.changes {
        let target = graph::Target { checkout, change };
        let snapshot = graph::read_snapshot_async(&target).await?;
        let accepted = graph::accepted_async(&target).await;
        snapshots.insert(change.clone(), (snapshot, accepted));
    }
    prepare(input, checkout, snapshots, scope, caller, caller_work_role)
}

pub(super) struct AdmissionContext<'a> {
    pub targets: &'a [Target],
    pub facts: &'a Facts,
    pub holdings: &'a [WorktreeHolding],
    pub scope: Option<&'a BatchScope<'a>>,
    pub sample: &'a Result<Sample, RpcError>,
    pub items: &'a [admission::BatchItem],
    pub transactions: &'a [AdmissionTx],
}

pub(super) fn admit(
    snapshot: &mut DispatchSnapshot,
    prepared: &PreparedBatch,
    context: &AdmissionContext<'_>,
    persist: impl FnOnce(&DispatchSnapshot) -> Result<(), RpcError>,
) -> Result<CommitOutcome, RpcError> {
    let normalized = batch::compute_content_fingerprint(&prepared.input.fingerprint_input())?;
    match snapshot.core.state().batches.lookup(&normalized.scope, normalized.content_fingerprint())? {
        IdempotencyLookup::Hit(record) => return Ok(CommitOutcome::Replayed(record.clone())),
        IdempotencyLookup::InProgress(record) => return Ok(CommitOutcome::InProgress(record.clone())),
        IdempotencyLookup::Conflict { .. } => {
            return Err(RpcError::new(
                batch::KIND_IDEMPOTENCY_CONFLICT,
                "request_id already belongs to different batch content",
                "use a new request_id",
            ));
        }
        IdempotencyLookup::Miss => {}
    }
    let scope_digest = context
        .scope
        .map(|scope| serde_json::to_vec(scope.scope).map(|bytes| crate::orchestration::identity::hex_digest(&bytes)))
        .transpose()
        .map_err(|error| RpcError::internal(format!("cannot serialize dispatch scope: {error}")))?;
    if scope_digest != normalized.scope_digest {
        return Err(RpcError::invalid_params("prepared scope differs from admission scope"));
    }
    if context.targets.iter().any(|target| target.repo_id != normalized.repo_id) {
        return Err(RpcError::invalid_params("batch targets must belong to one repository"));
    }
    if context.items.len() != normalized.items.len() || context.transactions.len() != normalized.items.len() {
        return Err(RpcError::invalid_params("every batch item requires one admission and transaction"));
    }
    let mut seen = BTreeSet::new();
    for (task, _, config) in &normalized.items {
        let key = match task {
            BatchTaskIdentity::OpenSpec { change, org_id } => TaskKey::OpenSpec(change.clone(), org_id.clone()),
            BatchTaskIdentity::Direct { task_key } => TaskKey::Direct(task_key.clone()),
        };
        let item = context
            .items
            .iter()
            .find(|item| item.key == key)
            .ok_or_else(|| RpcError::invalid_params("admission item does not match selected task"))?;
        let role = WorkRole::parse(&config.role)?;
        if item.planner != (role == WorkRole::Planner) {
            return Err(RpcError::invalid_params("admission role flags do not match effective role"));
        }
        if !seen.insert(item.key.clone()) || config.worktree_uuid.as_deref() != Some(item.worktree_uuid.as_str()) {
            return Err(RpcError::invalid_params("admission task or worktree mismatch"));
        }
        let binding = prepared
            .input
            .items
            .iter()
            .find(|binding| binding.task.normalize().ok().as_ref() == Some(task))
            .ok_or_else(|| RpcError::invalid_params("missing task binding"))?;
        let tx = context
            .transactions
            .iter()
            .find(|tx| Some(tx.node_uuid.as_str()) == binding.node_uuid.as_deref())
            .ok_or_else(|| RpcError::invalid_params("missing admission transaction"))?;
        if snapshot.core.state().agents.values().any(|agent| {
            agent.agent_uuid != item.agent_uuid
                && !agent.state.is_terminal()
                && agent.worktree_uuid.as_deref() == Some(item.worktree_uuid.as_str())
        }) {
            return Err(RpcError::invalid_params("worktree is held by another active agent"));
        }
        if binding.agent_uuid.as_deref() != Some(item.agent_uuid.as_str())
            || tx.agent_uuid != item.agent_uuid
            || tx.worktree_uuid.as_deref() != Some(item.worktree_uuid.as_str())
        {
            return Err(RpcError::invalid_params("admission binding mismatch"));
        }
    }
    if let Ok(sample) = context.sample {
        admission::fresh(sample, context.facts.now_ms)?;
    }
    let plan = admission::plan_batch(
        context.items,
        context.targets,
        context.facts,
        &prepared.graphs,
        context.holdings,
        context.scope,
        context.sample,
    );
    if !plan.admitted() {
        return Err(RpcError::new(
            "batch_refused",
            format!("batch admission refused: {:?}", plan.held),
            "resolve all admission holds and retry",
        ));
    }
    let mut next = snapshot.clone();
    for tx in context.transactions {
        let receipt = next.core.tx_admission(tx.clone())?;
        let binding = prepared
            .input
            .items
            .iter()
            .find(|item| item.node_uuid.as_deref() == Some(tx.node_uuid.as_str()))
            .ok_or_else(|| RpcError::invalid_params("missing transaction binding"))?;
        if binding.attempt != Some(receipt.expected_attempt) {
            return Err(RpcError::invalid_params("admission attempt does not match node"));
        }
    }
    let outcome = next.core.state_mut().batches.commit(&prepared.input)?;
    persist(&next)?;
    *snapshot = next;
    Ok(outcome)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum StartFailure {
    Failed(String),
    Unknown(String),
}

pub(super) fn start_item(
    snapshot: &mut DispatchSnapshot,
    scope: &BatchScopeKey,
    task: &BatchTaskIdentity,
    tx: DispatchStartTx,
    now_ms: u64,
    persist: impl Fn(&DispatchSnapshot) -> Result<(), RpcError>,
    start: impl FnOnce(u32) -> Result<(), StartFailure>,
) -> Result<BatchRecord, RpcError> {
    let record = snapshot.core.state().batches.get(scope)?;
    let item = record
        .items
        .iter()
        .find(|item| &item.task == task)
        .ok_or_else(|| RpcError::invalid_params("unknown batch item"))?;
    if item.state != BatchItemState::Pending {
        return Ok(record.clone());
    }
    if item.node_uuid.as_deref() != Some(tx.node_uuid.as_str())
        || item.agent_uuid.as_deref() != Some(tx.agent_uuid.as_str())
    {
        return Err(RpcError::invalid_params("dispatch transaction does not match batch binding"));
    }
    let mut next = snapshot.clone();
    let receipt = match next.core.tx_dispatch_start(tx) {
        Ok(receipt) => receipt,
        Err(error) => {
            next.core.state_mut().batches.get_mut(scope)?.record_item_outcome(
                task,
                BatchItemState::Failed,
                None,
                Some("dispatch_start".into()),
                Some(error.message),
                now_ms,
            )?;
            persist(&next)?;
            *snapshot = next;
            return Ok(snapshot.core.state().batches.get(scope)?.clone());
        }
    };
    next.core.state_mut().batches.get_mut(scope)?.record_item_outcome(
        task,
        BatchItemState::Unknown,
        Some(receipt.attempt),
        Some("external_start".into()),
        Some("external start outcome pending reconciliation".into()),
        now_ms,
    )?;
    next.core.state_mut().batches.get_mut(scope)?.status = batch::BatchStatus::InProgress;
    persist(&next)?;
    *snapshot = next;
    let (state, reason) = match start(receipt.attempt) {
        Ok(()) => (BatchItemState::Started, None),
        Err(StartFailure::Failed(reason)) => (BatchItemState::Failed, Some(reason)),
        Err(StartFailure::Unknown(reason)) => (BatchItemState::Unknown, Some(reason)),
    };
    let mut next = snapshot.clone();
    next.core.state_mut().batches.get_mut(scope)?.record_item_outcome(
        task,
        state,
        Some(receipt.attempt),
        Some("external_start".into()),
        reason,
        now_ms,
    )?;
    persist(&next)?;
    *snapshot = next;
    Ok(snapshot.core.state().batches.get(scope)?.clone())
}

#[cfg(test)]
mod tests;
