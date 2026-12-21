use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use super::launch::{BatchLaunchItem, launch_batch_item};
use crate::api::Ctx;
use crate::api::run::RoleCarrier;
use crate::api::types::RunParams;
use crate::orchestration::admission::{
    self, BatchScope, Facts, Graphs, Sample, Target, WorktreeBindingState, WorktreeHolding,
};
use crate::orchestration::batch::{
    self, BatchCommitInput, BatchItem, BatchItemState, BatchRecord, BatchScopeKey, BatchTaskIdentity, CommitOutcome,
    EffectiveItemConfig, IdempotencyLookup,
};
use crate::orchestration::core_sm::{AgentRow, AgentState, AgentWindowMode, NodeRow, NodeState};
use crate::orchestration::core_store::{AdmissionTx, CoreStore, DispatchStartTx};
use crate::orchestration::graph::{self, GraphFacts, Snapshot};
use crate::orchestration::role_config::{self, Roots};
use crate::orchestration::roles::{self, Role, WorkRole};
use crate::orchestration::run::{ClaimSnapshot, TaskKey};
use crate::orchestration::sandbox::EnforcementState;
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
        if let roles::DelegationVerdict::Denied { key } = roles::delegation_verdict(caller, caller_work_role, role) {
            return Err(roles::delegation_denied_refusal(key, role, "batch.dispatch"));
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
    for item in context.items {
        let Some(scope) = context.facts.agent_scopes.get(&item.agent_uuid) else { continue };
        if matches!(scope, crate::orchestration::authority::WriteScope::Empty) {
            continue;
        }
        let Some(claim) = batch_item_claim(item, &prepared.graphs) else { continue };
        if let Err(violation) = crate::orchestration::dispatch_scope::write_scope_covers(scope, &claim) {
            return Err(RpcError::new(
                violation.kind(),
                violation.to_string(),
                "widen the agent write scope or pick a task inside it",
            ));
        }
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

#[allow(dead_code)]
pub(in crate::api) struct BatchDispatchRequest {
    pub input: BatchCommitInput,
    pub checkout: PathBuf,
    pub caller: Role,
    pub caller_work_role: Option<WorkRole>,
    pub caller_terminal: Option<String>,
    pub claims: BTreeMap<TaskKey, ClaimSnapshot>,
}

fn batch_item_claim(item: &admission::BatchItem, graphs: &Graphs) -> Option<ClaimSnapshot> {
    if let Some(claim) = &item.claim {
        return Some(claim.clone());
    }
    let TaskKey::OpenSpec(change, leaf_id) = &item.key else { return None };
    let leaf = graphs.get(change)?.as_ref().ok()?.leaves.iter().find(|leaf| leaf.id == *leaf_id)?;
    Some(ClaimSnapshot::from_graph(&graph::Claim::of(leaf)))
}

fn validate_batch_configs(st: &crate::runtime::State, prepared: &PreparedBatch) -> Result<(), RpcError> {
    let normalized = batch::compute_content_fingerprint(&prepared.input.fingerprint_input())?;
    for (task, _, config) in &normalized.items {
        let worktree = config.worktree_uuid.as_deref().ok_or_else(|| {
            RpcError::invalid_params(format!("batch item {} requires an existing worktree_uuid", task.display_key()))
        })?;
        let record = st.orchestration.workspaces.workspaces.get(worktree).ok_or_else(|| {
            RpcError::invalid_params(format!(
                "batch item {} references unknown worktree {worktree}; create the worktree before dispatch",
                task.display_key()
            ))
        })?;
        if record.repo_id != prepared.input.repo_id {
            return Err(RpcError::invalid_params(format!(
                "batch item {} worktree {worktree} belongs to repository {}, not {}",
                task.display_key(),
                record.repo_id,
                prepared.input.repo_id
            )));
        }
        if config.program.as_deref().is_none_or(|program| program.trim().is_empty()) {
            return Err(RpcError::invalid_params(format!(
                "batch item {} requires a non-blank program",
                task.display_key()
            )));
        }
    }
    Ok(())
}

fn worktree_holdings(st: &crate::runtime::State) -> Vec<WorktreeHolding> {
    let bindings = &st.orchestration.core.state().worktree_bindings;
    st.orchestration
        .workspaces
        .workspaces
        .values()
        .map(|workspace| {
            let holder_agent_uuid = bindings.get(&workspace.workspace_id).cloned().unwrap_or_default();
            WorktreeHolding {
                worktree_uuid: workspace.workspace_id.clone(),
                generation: workspace.generation,
                state: if holder_agent_uuid.is_empty() {
                    WorktreeBindingState::Retained
                } else {
                    WorktreeBindingState::Leased
                },
                holder_agent_uuid,
            }
        })
        .collect()
}

fn stage_entities(
    snapshot: &mut DispatchSnapshot,
    prepared: &mut PreparedBatch,
    claims: &BTreeMap<TaskKey, ClaimSnapshot>,
) -> Result<(Vec<admission::BatchItem>, Vec<AdmissionTx>), RpcError> {
    let normalized = batch::compute_content_fingerprint(&prepared.input.fingerprint_input())?;
    let mut configs: BTreeMap<BatchTaskIdentity, EffectiveItemConfig> =
        normalized.items.iter().map(|(task, _, config)| (task.clone(), config.clone())).collect();
    let mut items = Vec::with_capacity(prepared.input.items.len());
    let mut transactions = Vec::with_capacity(prepared.input.items.len());
    for (index, binding) in prepared.input.items.iter_mut().enumerate() {
        let task = binding.task.normalize()?;
        let config = configs
            .remove(&task)
            .ok_or_else(|| RpcError::invalid_params("batch item has no effective configuration"))?;
        let worktree_uuid = config
            .worktree_uuid
            .clone()
            .ok_or_else(|| RpcError::invalid_params("batch item requires an existing worktree_uuid"))?;
        let work_role = WorkRole::parse(&config.role)?;
        let role_token = crate::orchestration::handles::role_token(work_role.name())?;
        let agent_uuid = crate::platform::random_hex();
        let node_uuid = crate::platform::random_hex();
        let node_handle = snapshot.core.allocate_node_handle();
        let agent_handle = snapshot.core.allocate_agent_handle(&role_token)?;
        snapshot.core.insert_node(NodeRow {
            node_uuid: node_uuid.clone(),
            handle: node_handle,
            revision: 0,
            state: NodeState::Ready,
            attempt: 0,
            queue_reservation: None,
            wait: None,
            acceptance_gate: config.accept.clone(),
            code_writers: if work_role.writes_code() { BTreeSet::from([agent_uuid.clone()]) } else { BTreeSet::new() },
            deterministic_receipt: None,
            decision_cursor: None,
        })?;
        snapshot.core.insert_agent(AgentRow {
            agent_uuid: agent_uuid.clone(),
            handle: agent_handle,
            display_name: format!("{} ({})", work_role.name(), &agent_uuid[..agent_uuid.len().min(8)]),
            revision: 0,
            state: AgentState::Ready,
            parent_agent_uuid: None,
            worktree_uuid: None,
            node_queue: Vec::new(),
            inbox: Vec::new(),
            worktree_retention_intent_key: None,
            revocation_epoch: 0,
            sandbox_state: EnforcementState::Disabled,
            window_mode: AgentWindowMode::Visible,
            terminal_address: None,
            session: None,
        })?;
        binding.node_uuid = Some(node_uuid.clone());
        binding.agent_uuid = Some(agent_uuid.clone());
        binding.attempt = Some(0);
        let task_key = match &task {
            BatchTaskIdentity::OpenSpec { change, org_id } => TaskKey::OpenSpec(change.clone(), org_id.clone()),
            BatchTaskIdentity::Direct { task_key } => TaskKey::Direct(task_key.clone()),
        };
        let claim = match &task {
            BatchTaskIdentity::Direct { .. } => claims.get(&task_key).cloned(),
            BatchTaskIdentity::OpenSpec { .. } => None,
        };
        items.push(admission::BatchItem {
            key: task_key,
            agent_uuid: agent_uuid.clone(),
            worktree_uuid: worktree_uuid.clone(),
            read_only: false,
            planner: work_role == WorkRole::Planner,
            claim,
        });
        transactions.push(AdmissionTx {
            node_uuid,
            expected_node_revision: 0,
            agent_uuid,
            expected_agent_revision: 0,
            admission_id: format!("batch:{}:{index}", prepared.input.batch_id),
            worktree_uuid: Some(worktree_uuid),
        });
    }
    Ok((items, transactions))
}

fn launch_for_item(
    core: Ctx<'_>,
    prepared: &PreparedBatch,
    item: &BatchItem,
    request: &BatchDispatchRequest,
) -> Result<(RunParams, RoleCarrier, super::role_mount::RoleFileGuard), RpcError> {
    let effective = &item.effective;
    let work_role = WorkRole::parse(&effective.role)?;
    let worktree_uuid = effective
        .worktree_uuid
        .as_deref()
        .ok_or_else(|| RpcError::invalid_params("batch item requires an existing worktree_uuid"))?;
    let workspace_path = {
        let st = core.lock();
        st.orchestration
            .workspaces
            .workspaces
            .get(worktree_uuid)
            .map(|workspace| workspace.path.clone())
            .ok_or_else(|| RpcError::invalid_params(format!("unknown worktree {worktree_uuid}")))?
    };
    let roots = Roots::from_env(&request.checkout);
    let profile = role_config::resolve(work_role, &roots)?;
    let (title, leaf_id) = match &item.task {
        BatchTaskIdentity::OpenSpec { change, org_id } => {
            let title = prepared
                .graphs
                .get(change)
                .and_then(|result| result.as_ref().ok())
                .and_then(|facts| facts.leaves.iter().find(|leaf| leaf.id == *org_id))
                .map(|leaf| leaf.title.clone())
                .filter(|title| !title.trim().is_empty())
                .unwrap_or_else(|| org_id.clone());
            (title, org_id.clone())
        }
        BatchTaskIdentity::Direct { task_key } => (task_key.clone(), task_key.clone()),
    };
    let agent_uuid = item.agent_uuid.clone().ok_or_else(|| RpcError::internal("batch item has no agent binding"))?;
    let mount = super::role_mount::RoleMount::prepare(&core.paths.state, &agent_uuid, &profile, &title, &leaf_id)?;
    let guard = super::role_mount::RoleFileGuard::new(mount.role_file.as_deref());
    let mut env = BTreeMap::new();
    mount.insert_env(&mut env, work_role, profile.permission, &agent_uuid, &profile);
    let labels = mount.labels(work_role, profile.permission, &agent_uuid);
    let parent = request.caller_terminal.clone();
    let run_params = RunParams {
        argv: Vec::new(),
        line: effective.program.clone(),
        prompt: effective.prompt.clone(),
        size: None,
        display: None,
        name: Some(super::role_mount::terminal_name(work_role, &agent_uuid)),
        cwd: Some(workspace_path),
        on: None,
        env,
        labels,
        parent: parent.clone(),
        no_parent: parent.is_none(),
        no_notify: false,
        outlive_parent: true,
        rm: false,
        keep: true,
        wait: false,
        bg: true,
        timeout: None,
        caller: parent,
    };
    let role = RoleCarrier {
        body: profile.body.clone(),
        skills: profile.skills.clone(),
        role_file: mount.role_file.clone(),
        sandbox_plan: None,
        fork: None,
    };
    Ok((run_params, role, guard))
}

pub(super) async fn start_item(
    core: Ctx<'_>,
    scope: &BatchScopeKey,
    task: &BatchTaskIdentity,
    tx: DispatchStartTx,
    run_params: RunParams,
    role: RoleCarrier,
    now_ms: u64,
) -> Result<BatchRecord, RpcError> {
    let attempt = {
        let mut st = core.lock();
        let record = st.orchestration.core.state().batches.get(scope)?.clone();
        let item = record
            .items
            .iter()
            .find(|item| &item.task == task)
            .ok_or_else(|| RpcError::invalid_params("unknown batch item"))?;
        if item.state != BatchItemState::Pending {
            return Ok(record);
        }
        if item.node_uuid.as_deref() != Some(tx.node_uuid.as_str())
            || item.agent_uuid.as_deref() != Some(tx.agent_uuid.as_str())
        {
            return Err(RpcError::invalid_params("dispatch transaction does not match batch binding"));
        }
        match st.orchestration.core.tx_dispatch_start(tx.clone()) {
            Ok(receipt) => receipt.attempt,
            Err(error) => {
                let record = st.orchestration.core.tx_batch_launch_finish(
                    scope,
                    task,
                    BatchItemState::Failed,
                    None,
                    Some(error.message),
                    now_ms,
                )?;
                st.orchestration.save_core_state()?;
                return Ok(record);
            }
        }
    };
    match launch_batch_item(
        core,
        BatchLaunchItem {
            scope: scope.clone(),
            task: task.clone(),
            agent_uuid: tx.agent_uuid.clone(),
            attempt,
            run_params,
            role,
            now_ms,
        },
    )
    .await
    {
        Ok(record) => Ok(record),
        Err(error) => {
            let mut st = core.lock();
            let current = st.orchestration.core.state().batches.get(scope)?.clone();
            let state = current.items.iter().find(|item| &item.task == task).map(|item| item.state);
            if matches!(state, Some(BatchItemState::Pending | BatchItemState::Unknown)) {
                let record = st.orchestration.core.tx_batch_launch_finish(
                    scope,
                    task,
                    BatchItemState::Failed,
                    Some(attempt),
                    Some(error.message),
                    now_ms,
                )?;
                st.orchestration.save_core_state()?;
                Ok(record)
            } else {
                Err(error)
            }
        }
    }
}

#[allow(dead_code)]
pub(in crate::api) async fn dispatch_batch(
    core: Ctx<'_>,
    request: BatchDispatchRequest,
    scope: Option<&BatchScope<'_>>,
) -> Result<CommitOutcome, RpcError> {
    if !core.startup_reconciled() {
        let detail = core.lock().orchestration.startup_error().map(|error| format!(": {error}")).unwrap_or_default();
        return Err(RpcError::new(
            admission::KIND_STARTUP,
            format!("the startup reconcile has not completed, so batch dispatch is unavailable{detail}"),
            "run `torcho doctor` to inspect startup errors or clear the recovery barrier",
        ));
    }
    let mut prepared = prepare_from_checkout(
        request.input.clone(),
        &request.checkout,
        scope,
        request.caller,
        request.caller_work_role,
    )
    .await?;
    {
        let st = core.lock();
        validate_batch_configs(&st, &prepared)?;
    }
    dispatch_prepared(core, &mut prepared, &request, scope).await
}

#[allow(dead_code)]
async fn dispatch_prepared(
    core: Ctx<'_>,
    prepared: &mut PreparedBatch,
    request: &BatchDispatchRequest,
    scope: Option<&BatchScope<'_>>,
) -> Result<CommitOutcome, RpcError> {
    let now = crate::runtime::now_ms();
    let authority = super::load_authority_store(&super::orch_dir(core))?;
    let reuse_switch = super::delegate::load_reuse_idle_switch(core)?;
    let live = {
        let st = core.lock();
        let mut facts = Facts::gather(&st, core.startup_reconciled(), now, BTreeMap::new(), &authority);
        super::delegate::apply_reuse_idle_switch(&mut facts, reuse_switch);
        facts.live_run_terminals()
    };
    let sample = admission::sample::local_async(live, now).await;
    dispatch_prepared_with_sample(core, prepared, request, scope, now, sample).await
}

async fn dispatch_prepared_with_sample(
    core: Ctx<'_>,
    prepared: &mut PreparedBatch,
    request: &BatchDispatchRequest,
    scope: Option<&BatchScope<'_>>,
    now: u64,
    sample: Result<Sample, RpcError>,
) -> Result<CommitOutcome, RpcError> {
    let normalized = batch::compute_content_fingerprint(&prepared.input.fingerprint_input())?;
    let targets: Vec<Target> = normalized
        .changes
        .iter()
        .map(|change| Target {
            repo_id: prepared.input.repo_id.clone(),
            checkout: request.checkout.clone(),
            change: change.clone(),
        })
        .collect();
    let authority = super::load_authority_store(&super::orch_dir(core))?;
    let reuse_switch = super::delegate::load_reuse_idle_switch(core)?;
    let (facts, holdings) = {
        let st = core.lock();
        validate_batch_configs(&st, prepared)?;
        let mut facts = Facts::gather(&st, core.startup_reconciled(), now, BTreeMap::new(), &authority);
        super::delegate::apply_reuse_idle_switch(&mut facts, reuse_switch);
        let holdings = worktree_holdings(&st);
        (facts, holdings)
    };
    let (outcome, committed) = {
        let mut st = core.lock();
        let previous = st.orchestration.core.clone();
        let mut snapshot = DispatchSnapshot { core: st.orchestration.core.clone() };
        let (items, transactions) = stage_entities(&mut snapshot, prepared, &request.claims)?;
        let context = AdmissionContext {
            targets: &targets,
            facts: &facts,
            holdings: &holdings,
            scope,
            sample: &sample,
            items: &items,
            transactions: &transactions,
        };
        let outcome = admit(&mut snapshot, prepared, &context, |next| {
            st.orchestration.core = next.core.clone();
            if let Err(error) = st.orchestration.save_core_state() {
                st.orchestration.core = previous.clone();
                return Err(error);
            }
            Ok(())
        })?;
        let committed = matches!(&outcome, CommitOutcome::Committed(_)).then_some((snapshot, transactions));
        (outcome, committed)
    };
    let Some((snapshot, transactions)) = committed else {
        return Ok(outcome);
    };
    let record = match outcome {
        CommitOutcome::Committed(record) => record,
        _ => unreachable!("committed outcome checked above"),
    };
    let mut current = record.clone();
    for item in &record.items {
        let node_uuid =
            item.node_uuid.clone().ok_or_else(|| RpcError::internal("committed batch item has no node binding"))?;
        let agent_uuid =
            item.agent_uuid.clone().ok_or_else(|| RpcError::internal("committed batch item has no agent binding"))?;
        let admission = transactions
            .iter()
            .find(|transaction| transaction.node_uuid == node_uuid)
            .ok_or_else(|| RpcError::internal("committed batch item has no admission transaction"))?;
        let node_revision = snapshot
            .core
            .state()
            .nodes
            .get(&node_uuid)
            .map(|node| node.revision)
            .ok_or_else(|| RpcError::internal(format!("node {node_uuid} missing after admission commit")))?;
        let agent_revision = snapshot
            .core
            .state()
            .agents
            .get(&agent_uuid)
            .map(|agent| agent.revision)
            .ok_or_else(|| RpcError::internal(format!("agent {agent_uuid} missing after admission commit")))?;
        let tx = DispatchStartTx {
            node_uuid,
            expected_node_revision: node_revision,
            agent_uuid,
            expected_agent_revision: agent_revision,
            admission_id: admission.admission_id.clone(),
        };
        let (run_params, role, mut guard) = launch_for_item(core, prepared, item, request)?;
        let latest = start_item(core, &prepared.input.scope, &item.task, tx, run_params, role, now).await?;
        let state = latest.items.iter().find(|row| row.task == item.task).map(|row| row.state);
        if state != Some(BatchItemState::Failed) {
            guard.disarm();
        }
        current = latest;
    }
    Ok(CommitOutcome::Committed(current))
}

#[cfg(test)]
mod tests;
