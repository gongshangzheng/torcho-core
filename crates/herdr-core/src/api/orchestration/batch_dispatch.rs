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
    IdempotencyLookup,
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
    validate_static(checkout, &normalized, caller, caller_work_role)?;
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

pub(super) fn check_static_for_gate(
    input: &BatchCommitInput,
    checkout: &Path,
    caller: Role,
    caller_work_role: Option<WorkRole>,
) -> Result<(), RpcError> {
    let normalized = normalized_for_gate(input)?;
    validate_static(checkout, &normalized, caller, caller_work_role)
}

fn normalized_for_gate(input: &BatchCommitInput) -> Result<batch::NormalizedBatch, RpcError> {
    let mut provisional = input.fingerprint_input();
    if provisional.repo_id.trim().is_empty() {
        provisional.repo_id = "pending_repository".to_string();
    }
    batch::compute_content_fingerprint(&provisional)
}

fn live_bound_terminal(st: &crate::runtime::State, agent_uuid: &str) -> Option<String> {
    let addr = st.orchestration.core.state().agents.get(agent_uuid)?.terminal_address.as_deref()?;
    let id = crate::terminals::parse_id(addr)?;
    st.reg.terminals.get(&id).is_some_and(|terminal| terminal.is_live()).then(|| addr.to_string())
}

fn validate_static(
    checkout: &Path,
    normalized: &batch::NormalizedBatch,
    caller: Role,
    caller_work_role: Option<WorkRole>,
) -> Result<(), RpcError> {
    validate_roles(checkout, normalized, caller, caller_work_role)?;
    for (index, item) in normalized.items.iter().enumerate() {
        let label = item.display_key(index);
        if matches!(item.target, batch::BatchExecutionTarget::Cmd { .. }) {
            if item.effective.cwd.as_deref().is_none_or(|cwd| cwd.trim().is_empty()) {
                return Err(RpcError::invalid_params(format!(
                    "batch item {label} cmd target requires a non-blank cwd"
                ))
                .with_hint("pass overrides.cwd or --cwd for the command working directory"));
            }
        } else if !matches!(item.target, batch::BatchExecutionTarget::To { .. })
            && item.effective.program.as_deref().is_none_or(|program| program.trim().is_empty())
        {
            return Err(missing_program_error(&label));
        }
    }
    Ok(())
}

fn missing_program_error(label: &str) -> RpcError {
    RpcError::invalid_params(format!("batch item {label} requires a non-blank program")).with_hint(
        "single task: pass --harness codex or --harness pi, or -- <command...>; batch: pass --default-program or set overrides.program per item",
    )
}

fn validate_roles(
    checkout: &Path,
    normalized: &batch::NormalizedBatch,
    caller: Role,
    caller_work_role: Option<WorkRole>,
) -> Result<(), RpcError> {
    let roots = Roots::from_env(checkout);
    for item in &normalized.items {
        if matches!(item.target, batch::BatchExecutionTarget::Cmd { .. }) {
            continue;
        }
        let role = WorkRole::parse(&item.effective.role)?;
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
    Ok(())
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
    if prepared.input.items.len() != normalized.items.len() {
        return Err(RpcError::invalid_params("batch bindings must match normalized items one to one"));
    }
    let mut seen = BTreeSet::new();
    for item in context.items {
        let normalized_item = normalized
            .items
            .iter()
            .find(|candidate| {
                candidate.task.as_ref().map(|task| match task {
                    BatchTaskIdentity::OpenSpec { change, org_id } => TaskKey::OpenSpec(change.clone(), org_id.clone()),
                    BatchTaskIdentity::Direct { task_key } => TaskKey::Direct(task_key.clone()),
                }) == Some(item.key.clone())
            })
            .ok_or_else(|| RpcError::invalid_params("admission item does not match selected task"))?;
        let role = WorkRole::parse(&normalized_item.effective.role)?;
        if item.planner != (role == WorkRole::Planner) {
            return Err(RpcError::invalid_params("admission role flags do not match effective role"));
        }
        let worktree_matches = normalized_item.effective.worktree_uuid.as_deref() == Some(item.worktree_uuid.as_str())
            || prepared
                .input
                .items
                .iter()
                .any(|binding| binding.worktree_uuid.as_deref() == Some(item.worktree_uuid.as_str()));
        if !seen.insert(item.key.clone()) || !worktree_matches {
            return Err(RpcError::invalid_params("admission task or worktree mismatch"));
        }
        let binding = prepared
            .input
            .items
            .iter()
            .find(|binding| {
                binding.task.as_ref().map(BatchTaskIdentity::normalize).transpose().ok().flatten()
                    == normalized_item.task
                    || binding.agent_uuid.as_deref() == Some(item.agent_uuid.as_str())
            })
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
    for tx in context.transactions {
        let Some(binding) =
            prepared.input.items.iter().find(|binding| binding.node_uuid.as_deref() == Some(tx.node_uuid.as_str()))
        else {
            return Err(RpcError::invalid_params("missing transaction binding"));
        };
        if binding.agent_uuid.as_deref() != Some(tx.agent_uuid.as_str()) {
            return Err(RpcError::invalid_params("admission binding mismatch"));
        }
    }
    if let Ok(sample) = context.sample {
        admission::fresh(sample, context.facts.now_ms)?;
    }
    let check_scope = |agent_uuid: &str, claim: Option<ClaimSnapshot>| -> Result<(), RpcError> {
        let Some(scope) = context.facts.agent_scopes.get(agent_uuid).or_else(|| {
            context
                .facts
                .idle_agents
                .iter()
                .find(|agent| agent.agent_uuid.as_str() == agent_uuid)
                .map(|agent| &agent.write_scope)
        }) else {
            return Ok(());
        };
        if matches!(scope, crate::orchestration::authority::WriteScope::Empty) {
            return Ok(());
        }
        let Some(claim) = claim else { return Ok(()) };
        crate::orchestration::dispatch_scope::write_scope_covers(scope, &claim).map_err(|violation| {
            RpcError::new(
                violation.kind(),
                violation.to_string(),
                "widen the agent write scope or pick a task inside it",
            )
        })
    };
    for item in context.items {
        check_scope(&item.agent_uuid, claim_for_item(item.claim.as_ref(), Some(&item.key), &prepared.graphs))?;
    }
    for (binding, normalized_item) in prepared.input.items.iter().zip(normalized.items.iter()) {
        if !matches!(normalized_item.target, batch::BatchExecutionTarget::To { .. }) {
            continue;
        }
        let Some(agent_uuid) = binding.agent_uuid.as_deref() else { continue };
        let task_key = normalized_item.task.as_ref().map(|task| match task {
            BatchTaskIdentity::OpenSpec { change, org_id } => TaskKey::OpenSpec(change.clone(), org_id.clone()),
            BatchTaskIdentity::Direct { task_key } => TaskKey::Direct(task_key.clone()),
        });
        check_scope(
            agent_uuid,
            claim_for_item(normalized_item.claim.as_ref(), task_key.as_ref(), &prepared.graphs),
        )?;
    }
    if !context.items.is_empty() {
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
    }
    let mut next = snapshot.clone();
    for tx in context.transactions {
        let mut tx = tx.clone();
        tx.expected_node_revision = next
            .core
            .state()
            .nodes
            .get(&tx.node_uuid)
            .map(|node| node.revision)
            .ok_or_else(|| RpcError::invalid_params("missing staged node for admission transaction"))?;
        tx.expected_agent_revision = next
            .core
            .state()
            .agents
            .get(&tx.agent_uuid)
            .map(|agent| agent.revision)
            .ok_or_else(|| RpcError::invalid_params("missing staged agent for admission transaction"))?;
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

mod fork;
mod stage;

pub(in crate::api) use fork::BatchDispatchRequest;
use fork::*;
pub(in crate::api) use stage::dispatch_batch;
use stage::*;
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

#[derive(Debug, PartialEq)]
pub(super) struct CmdPolicyGateParams<'a> {
    pub node_uuid: &'a str,
    pub command: &'a str,
    pub worktree_uuid: Option<&'a str>,
    pub repo_id: &'a str,
    pub requester: &'a crate::orchestration::authority::Principal,
    pub verified_parent: Option<&'a crate::orchestration::authority::Principal>,
    pub now_ms: u64,
    pub global_rules: &'a [crate::orchestration::authority::PolicyRule],
    pub project_rules: &'a [crate::orchestration::authority::PolicyRule],
}

// Match the literal user command before launcher wrapping adds shell redirection.
pub(super) fn evaluate_cmd_policy_gate(
    store: &mut crate::orchestration::authority::AuthorityStore,
    params: &CmdPolicyGateParams<'_>,
) -> Result<crate::orchestration::run::authority_gate::PolicyGateResult, RpcError> {
    use crate::orchestration::authority::{AuthorityDomain, CommandInput};
    use crate::orchestration::identity::hex_digest;
    use crate::orchestration::run::authority_gate::{
        GateCheckInput, PolicyGateInput, evaluate_with_policy_and_park,
    };

    let scope = params.worktree_uuid.filter(|s| !s.trim().is_empty()).unwrap_or(params.repo_id);
    let scope = if scope.trim().is_empty() { "*" } else { scope };
    let params_digest = hex_digest(params.command.as_bytes());
    let request_id = format!("policy-cmd-{}-{}", params.node_uuid, &params_digest[..params_digest.len().min(12)]);
    evaluate_with_policy_and_park(
        store,
        &PolicyGateInput {
            gate: GateCheckInput {
                node_id: params.node_uuid,
                return_point: "cmd_launch",
                requester: params.requester,
                action: "cmd:exec",
                scope,
                domain: AuthorityDomain::ProjectAuthority,
                params_digest: &params_digest,
                policy_revision: 1,
                request_id: &request_id,
                request_expires_at_ms: params.now_ms.saturating_add(3_600_000),
                parent_grant_id: None,
                now_ms: params.now_ms,
            },
            command: CommandInput::ShellLine(params.command),
            global_rules: params.global_rules,
            project_rules: params.project_rules,
            verified_parent: params.verified_parent,
        },
    )
}

fn resolve_cmd_principals(
    st: &crate::runtime::State,
    caller_terminal: Option<&str>,
) -> Result<
    (crate::orchestration::authority::Principal, Option<crate::orchestration::authority::Principal>),
    RpcError,
> {
    use crate::orchestration::authority::Principal;
    let Some(caller_node_uuid) = st.orchestration.core.resolve_caller_node(caller_terminal)? else {
        return Ok((Principal::Human("coordinator".into()), None));
    };
    let agent_uuid = st
        .orchestration
        .core
        .runs()
        .values()
        .find(|run| run.node_uuid == caller_node_uuid && !st.orchestration.core.run_state(run).is_terminal())
        .map(|run| run.agent_uuid.clone());
    let Some(agent_uuid) = agent_uuid else {
        return Ok((Principal::Human("coordinator".into()), None));
    };
    let parent = st
        .orchestration
        .core
        .state()
        .agents
        .get(&agent_uuid)
        .and_then(|agent| agent.parent_agent_uuid.clone())
        .filter(|parent| !parent.trim().is_empty())
        .map(Principal::Agent);
    Ok((Principal::Agent(agent_uuid), parent))
}

fn verify_replay_verifier_bindings(
    core: &CoreStore,
    record: &BatchRecord,
    verifier_bindings: &BTreeMap<String, crate::orchestration::verifier_assignment::VerifierDispatchBinding>,
) -> Result<(), RpcError> {
    if verifier_bindings.is_empty() {
        return Ok(());
    }
    for (task_key, binding) in verifier_bindings {
        binding.validate()?;
        let assignment_key = binding.assignment_key.trim();
        let binding_task_key = binding.task_key.trim();
        let snapshot_sha256 = binding.snapshot_sha256.trim();
        let execution_run_id = binding.execution_run_id.trim();
        let mut criterion_ids: Vec<String> =
            binding.criterion_ids.iter().map(|id| id.trim().to_string()).collect();
        criterion_ids.sort();
        criterion_ids.dedup();
        let Some(existing) = core.verifier_assignments().get(assignment_key) else {
            return Err(RpcError::new(
                batch::KIND_IDEMPOTENCY_CONFLICT,
                format!("request_id replay does not match committed verifier assignment {assignment_key}"),
                "use a new request_id for a different verifier binding",
            ));
        };
        let node_in_batch = record.items.iter().any(|item| {
            item.node_uuid.as_deref() == Some(existing.verifier_node_uuid.as_str())
                && item.task.as_ref().map(BatchTaskIdentity::display_key).as_deref() == Some(task_key.as_str())
        });
        let replacement_matches = match binding.replace_verify_run_id.as_deref().map(str::trim) {
            Some(prior) => core.verifier_assignments().values().any(|row| {
                row.verify_run_id == prior
                    && row.replaced_by_verify_run_id.as_deref() == Some(existing.verify_run_id.as_str())
            }),
            None => !core
                .verifier_assignments()
                .values()
                .any(|row| row.replaced_by_verify_run_id.as_deref() == Some(existing.verify_run_id.as_str())),
        };
        if !node_in_batch
            || existing.task_key != binding_task_key
            || existing.snapshot_sha256 != snapshot_sha256
            || existing.execution_run_id != execution_run_id
            || existing.criterion_ids != criterion_ids
            || !replacement_matches
        {
            return Err(RpcError::new(
                batch::KIND_IDEMPOTENCY_CONFLICT,
                format!("request_id already belongs to different verifier binding for {task_key}"),
                "use a new request_id for a different verifier binding",
            ));
        }
    }
    Ok(())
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
    let policy_rules =
        if normalized.items.iter().any(|item| matches!(item.target, batch::BatchExecutionTarget::Cmd { .. })) {
            Some(crate::orchestration::config::load_policy_rules(
                core.paths.coordinator_token_path.parent(),
                Some(&request.checkout),
            )?)
        } else {
            None
        };
    let authority = super::load_authority_store(&super::orch_dir(core))?;
    let reuse_switch = super::delegate::load_reuse_idle_switch(core)?;
    let (facts, holdings) = {
        let st = core.lock();
        match st.orchestration.core.state().batches.lookup(&normalized.scope, normalized.content_fingerprint())? {
            IdempotencyLookup::Hit(record) => {
                verify_replay_verifier_bindings(&st.orchestration.core, record, &request.verifier_bindings)?;
                return Ok(CommitOutcome::Replayed(record.clone()));
            }
            IdempotencyLookup::InProgress(record) => {
                verify_replay_verifier_bindings(&st.orchestration.core, record, &request.verifier_bindings)?;
                return Ok(CommitOutcome::InProgress(record.clone()));
            }
            IdempotencyLookup::Conflict { .. } => {
                return Err(RpcError::new(
                    batch::KIND_IDEMPOTENCY_CONFLICT,
                    "request_id already belongs to different batch content",
                    "use a new request_id",
                ));
            }
            IdempotencyLookup::Miss => {}
        }
        validate_batch_configs(&st, prepared)?;
        validate_target_write_domains(&st, &normalized, &prepared.input)?;
        let mut facts = Facts::gather(&st, core.startup_reconciled(), now, BTreeMap::new(), &authority);
        super::delegate::apply_reuse_idle_switch(&mut facts, reuse_switch);
        let holdings = worktree_holdings(&st);
        (facts, holdings)
    };
    let (outcome, committed) = {
        let mut st = core.lock();
        let previous = st.orchestration.core.clone();
        let mut snapshot = DispatchSnapshot { core: st.orchestration.core.clone() };
        let (items, transactions) = stage_entities(
            &mut snapshot,
            &st.reg,
            prepared,
            &request.claims,
            &request.forks,
            request.caller_terminal.as_deref(),
            &request.verifier_bindings,
        )?;
        if super::window::Window::parse(request.window.as_deref())? == super::window::Window::Hidden {
            for tx in &transactions {
                if !previous.state().agents.contains_key(&tx.agent_uuid)
                    && let Some(agent) = snapshot.core.state_mut().agents.get_mut(&tx.agent_uuid)
                {
                    agent.window_mode = AgentWindowMode::Headless;
                }
            }
        }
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
            for fork in request.forks.values() {
                if let Some(grant) = &fork.grant {
                    super::delegate::persist_fork_grant(&super::orch_dir(core), &fork.source_agent_uuid, grant, now)?;
                }
            }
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
    for (index, item) in record.items.iter().enumerate() {
        let node_uuid =
            item.node_uuid.clone().ok_or_else(|| RpcError::internal("committed batch item has no node binding"))?;
        if let batch::BatchExecutionTarget::Cmd { shell } = &item.target {
            if let Some(rules) = policy_rules.as_ref()
                && crate::orchestration::authority::evaluate_policy_rules(
                    &rules.global,
                    &rules.project,
                    &crate::orchestration::authority::CommandInput::ShellLine(shell),
                )?
                .is_some()
            {
                let (requester, verified_parent) = {
                    let st = core.lock();
                    resolve_cmd_principals(&st, request.caller_terminal.as_deref())?
                };
                let orch_dir = super::orch_dir(core);
                let mut file = crate::orchestration::persistence::load_authority(&orch_dir)?;
                let mut store = super::load_authority_store(&orch_dir)?;
                let result = evaluate_cmd_policy_gate(
                    &mut store,
                    &CmdPolicyGateParams {
                        node_uuid: &node_uuid,
                        command: shell,
                        worktree_uuid: item.effective.worktree_uuid.as_deref(),
                        repo_id: &prepared.input.repo_id,
                        requester: &requester,
                        verified_parent: verified_parent.as_ref(),
                        now_ms: now,
                        global_rules: &rules.global,
                        project_rules: &rules.project,
                    },
                )?;
                match result.outcome {
                    crate::orchestration::run::authority_gate::GateActionOutcome::Allowed {
                        grant_id,
                        one_time_consumed,
                    } => {
                        if one_time_consumed {
                            if let Some(updated) = store.grant(&grant_id).cloned() {
                                file.grants.insert(grant_id.clone(), updated);
                            }
                            super::save_authority_file(&orch_dir, file)?;
                            super::append_authority_audit(
                                &orch_dir,
                                &crate::orchestration::audit::AuthorityAuditEvent::OneTimeGrantConsumed {
                                    grant_id,
                                    grantee: requester,
                                    action: "cmd:exec".into(),
                                    scope: item
                                        .effective
                                        .worktree_uuid
                                        .clone()
                                        .unwrap_or_else(|| prepared.input.repo_id.clone()),
                                    params_digest: crate::orchestration::identity::hex_digest(shell.as_bytes()),
                                    ms: now,
                                },
                            )?;
                        }
                    }
                    crate::orchestration::run::authority_gate::GateActionOutcome::WaitingAuthority(wait) => {
                        if let Some(req) = store.request(&wait.request_id).cloned() {
                            file.pending_requests.insert(wait.request_id.clone(), req);
                        }
                        return Err(super::bridge_authority_wait(
                            core,
                            &orch_dir,
                            file,
                            &wait,
                            &requester,
                            result.matched_rule.as_ref(),
                            now,
                        )
                        .await?);
                    }
                    crate::orchestration::run::authority_gate::GateActionOutcome::Denied { error } => {
                        super::append_authority_audit(
                            &orch_dir,
                            &crate::orchestration::audit::AuthorityAuditEvent::PermissionDenied {
                                principal: requester,
                                action: "cmd:exec".into(),
                                scope: item
                                    .effective
                                    .worktree_uuid
                                    .clone()
                                    .unwrap_or_else(|| prepared.input.repo_id.clone()),
                                domain: crate::orchestration::authority::AuthorityDomain::ProjectAuthority,
                                reason: error.message.clone(),
                                requestable: false,
                                ms: now,
                            },
                        )?;
                        return Err(error);
                    }
                }
            }
            let command_cwd = item
                .effective
                .cwd
                .clone()
                .ok_or_else(|| RpcError::invalid_params("cmd batch item requires a resolved cwd"))?;
            let mut command_env = prepared.input.defaults.env.clone();
            if let Some(overrides) = prepared.input.items.get(index) {
                command_env.extend(overrides.overrides.env.clone());
            }
            let log_dir = core.paths.state.join(crate::orchestration::DIR).join("cmd-logs").join(&node_uuid);
            std::fs::create_dir_all(&log_dir)
                .map_err(|err| RpcError::internal(format!("cannot create cmd log dir {}: {err}", log_dir.display())))?;
            let stdout_path = log_dir.join("stdout.log");
            let stderr_path = log_dir.join("stderr.log");
            let stdout_str = stdout_path.display().to_string();
            let stderr_str = stderr_path.display().to_string();
            {
                let mut st = core.lock();
                st.orchestration.core.set_deterministic_result(
                    &node_uuid,
                    crate::orchestration::run::DeterministicResult {
                        ended: false,
                        outcome: "running".into(),
                        termination_reason: None,
                        exit_code: None,
                        duration_ms: None,
                        output_summary: None,
                        failure_reason: None,
                        stdout_path: Some(stdout_str.clone()),
                        stderr_path: Some(stderr_str.clone()),
                        stdout_summary: None,
                        stderr_summary: None,
                        stdout_truncated: None,
                        stderr_truncated: None,
                        cwd: Some(command_cwd.clone()),
                        env_keys: item.effective.env_keys.clone(),
                    },
                );
            }
            let quote = |raw: &str| format!("'{}'", raw.replace('\'', "'\\''"));
            let wrapped_line = format!("( {shell}\n ) >{} 2>{}", quote(&stdout_str), quote(&stderr_str));
            let parent = request.caller_terminal.clone();
            let run_params = RunParams {
                argv: Vec::new(),
                line: Some(wrapped_line),
                prompt: None,
                size: None,
                display: None,
                name: Some(format!("cmd-{}", &node_uuid[..node_uuid.len().min(8)])),
                cwd: Some(command_cwd),
                on: None,
                env: BTreeMap::new(),
                labels: vec![crate::api::types::Label("torcho".into(), "cmd".into())],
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
            let latest = match launch_batch_item(
                core,
                BatchLaunchItem {
                    scope: prepared.input.scope.clone(),
                    node_uuid: node_uuid.clone(),
                    agent_uuid: item.agent_uuid.clone(),
                    attempt: 0,
                    run_params,
                    role: RoleCarrier::default(),
                    now_ms: now,
                    ephemeral_env: command_env,
                    codex_session: None,
                    reuse_terminal: None,
                },
            )
            .await
            {
                Ok(latest) => latest,
                Err(error) => {
                    if let Ok(latest) = record_failed_launch(
                        core,
                        &prepared.input.scope,
                        &node_uuid,
                        "external_start",
                        error.message.clone(),
                        now,
                    ) {
                        current = latest;
                        continue;
                    }
                    return Err(error);
                }
            };
            current = latest;
            if let Some(timeout_ms) = item.effective.timeout_ms {
                let core_handle = core.core.clone();
                let scope = prepared.input.scope.clone();
                let timeout_node = node_uuid.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(timeout_ms)).await;
                    timeout_batch_cmd(&core_handle, &scope, &timeout_node).await;
                });
            }
            continue;
        }
        let Some(agent_uuid) = item.agent_uuid.clone() else {
            return Err(RpcError::internal("committed batch item has no agent binding"));
        };
        let head = {
            let st = core.lock();
            st.orchestration
                .core
                .state()
                .agents
                .get(&agent_uuid)
                .is_some_and(|agent| agent.node_queue.first().is_some_and(|entry| entry.node_uuid == node_uuid))
        };
        if !head {
            continue;
        }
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
            node_uuid: node_uuid.clone(),
            expected_node_revision: node_revision,
            agent_uuid,
            expected_agent_revision: agent_revision,
            admission_id: admission.admission_id.clone(),
        };
        let (run_params, role, codex_session, mut guard) = match launch_for_item(core, prepared, item, request).await {
            Ok(launched) => launched,
            Err(error) => {
                close_verifier_assignments_for_node(core, &node_uuid, "verifier_launch_failed");
                if let Ok(latest) = record_failed_launch(
                    core,
                    &prepared.input.scope,
                    &node_uuid,
                    "launch_prepare",
                    error.message.clone(),
                    now,
                ) {
                    current = latest;
                    continue;
                }
                return Err(error);
            }
        };
        let latest = match start_item(
            core,
            &prepared.input.scope,
            &node_uuid,
            tx,
            run_params,
            role,
            codex_session,
            now,
        )
        .await
        {
            Ok(latest) => latest,
            Err(error) => {
                close_verifier_assignments_for_node(core, &node_uuid, "verifier_start_failed");
                if let Ok(latest) = record_failed_launch(
                    core,
                    &prepared.input.scope,
                    &node_uuid,
                    "dispatch_start",
                    error.message.clone(),
                    now,
                ) {
                    current = latest;
                    continue;
                }
                return Err(error);
            }
        };
        let state =
            latest.items.iter().find(|row| row.node_uuid.as_deref() == Some(node_uuid.as_str())).map(|row| row.state);
        if state == Some(BatchItemState::Failed) {
            close_verifier_assignments_for_node(core, &node_uuid, "verifier_start_failed");
        } else {
            guard.disarm();
        }
        current = latest;
    }
    Ok(CommitOutcome::Committed(current))
}

fn record_failed_launch(
    core: Ctx<'_>,
    scope: &BatchScopeKey,
    node_uuid: &str,
    stage: &str,
    reason: String,
    now_ms: u64,
) -> Result<BatchRecord, RpcError> {
    let mut st = core.lock();
    let state = st
        .orchestration
        .core
        .state()
        .batches
        .get(scope)?
        .items
        .iter()
        .find(|item| item.node_uuid.as_deref() == Some(node_uuid))
        .map(|item| item.state);
    if state != Some(BatchItemState::Pending) {
        return Err(RpcError::internal(format!("batch item {node_uuid} is not pending")));
    }
    let _ = st.orchestration.core.tx_batch_launch_finish(
        scope,
        node_uuid,
        BatchItemState::Failed,
        None,
        Some(reason),
        now_ms,
    )?;
    let stored = st.orchestration.core.state_mut().batches.get_mut(scope)?;
    if let Some(target) = stored.items.iter_mut().find(|item| item.node_uuid.as_deref() == Some(node_uuid)) {
        target.stage = Some(stage.to_string());
    }
    let record = stored.clone();
    st.orchestration.save_core_state()?;
    Ok(record)
}

fn close_verifier_assignments_for_node(core: Ctx<'_>, node_uuid: &str, reason: &str) -> usize {
    let mut st = core.lock();
    let now = crate::runtime::now_ms();
    let verify_runs: Vec<String> = st
        .orchestration
        .core
        .state()
        .verifier_assignments
        .values()
        .filter(|assignment| assignment.is_active() && assignment.verifier_node_uuid == node_uuid)
        .map(|assignment| assignment.verify_run_id.clone())
        .collect();
    let count = verify_runs.len();
    for verify_run_id in verify_runs {
        let _ = st.orchestration.core.close_verifier_assignment_for_run(&verify_run_id, now, reason);
    }
    let _ = st.orchestration.save_core_state();
    count
}

fn close_verifier_assignment_for_run(core: Ctx<'_>, verify_run_id: &str, reason: &str) {
    let mut st = core.lock();
    let now = crate::runtime::now_ms();
    let _ = st.orchestration.core.close_verifier_assignment_for_run(verify_run_id, now, reason);
    let _ = st.orchestration.save_core_state();
}

#[allow(clippy::too_many_arguments)]
fn reject_queued_verifier_head(
    call: Ctx<'_>,
    scope: &BatchScopeKey,
    agent_uuid: &str,
    node_uuid: &str,
    admission_id: &str,
    expected_attempt: u32,
    stage: &str,
    reason: String,
) -> Result<bool, RpcError> {
    let mut st = call.lock();
    let Some(agent) = st.orchestration.core.state().agents.get(agent_uuid).cloned() else {
        return Ok(false);
    };
    let matches_head = agent.node_queue.first().is_some_and(|entry| {
        entry.node_uuid == node_uuid
            && entry.admission_id == admission_id
            && entry.expected_attempt == expected_attempt
    });
    if !matches_head {
        return Ok(false);
    }
    let node_revision = st
        .orchestration
        .core
        .state()
        .nodes
        .get(node_uuid)
        .map(|node| node.revision)
        .ok_or_else(|| RpcError::internal("queued node is missing"))?;
    st.orchestration
        .core
        .tx_queue_removal_or_head_ended(crate::orchestration::core_store::QueueRemovalTx {
            node_uuid: node_uuid.to_string(),
            expected_node_revision: node_revision,
            agent_uuid: agent_uuid.to_string(),
            expected_agent_revision: agent.revision,
            admission_id: admission_id.to_string(),
            expected_attempt,
            head_ended: false,
        })?;
    let now = crate::runtime::now_ms();
    if let Ok(record) = st.orchestration.core.state_mut().batches.get_mut(scope) {
        if let Some(target) = record.items.iter_mut().find(|item| item.node_uuid.as_deref() == Some(node_uuid)) {
            target.state = BatchItemState::Failed;
            target.stage = Some(stage.to_string());
            target.reason = Some(reason);
        }
        record.recompute_status(now);
    }
    st.orchestration.save_core_state()?;
    let has_next = st
        .orchestration
        .core
        .state()
        .agents
        .get(agent_uuid)
        .is_some_and(|agent| !agent.node_queue.is_empty());
    Ok(has_next)
}

pub(crate) async fn promote_queued_node(
    core: std::sync::Arc<crate::runtime::Core>,
    scope: BatchScopeKey,
    agent_uuid: String,
) {
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: false };
    loop {
        match promote_queued_node_in(&call, &scope, &agent_uuid).await {
            Ok(true) => {}
            Ok(false) => break,
            Err(error) => {
                eprintln!("core: cannot promote queued batch node: {}", error.message);
                break;
            }
        }
    }
}

fn queued_parent_terminal(
    runs: &BTreeMap<String, crate::orchestration::run::Run>,
    node_uuid: &str,
) -> Option<String> {
    runs.values()
        .filter(|run| run.node_uuid == node_uuid)
        .max_by_key(|run| run.attempt)
        .and_then(|run| run.parent_terminal.clone())
        .filter(|parent| !parent.trim().is_empty())
}

async fn promote_queued_node_in(
    call: Ctx<'_>,
    scope: &BatchScopeKey,
    agent_uuid: &str,
) -> Result<bool, RpcError> {
    let (
        node_uuid,
        item,
        node_revision,
        node_ready,
        agent_revision,
        admission_id,
        expected_attempt,
        head_run_id,
        workspace_path,
        common_dir,
        active_verifier,
        assigned_verifier,
        parent_terminal,
        agent_window_mode,
        reuses_live_terminal,
    ) = {
        let st = call.lock();
        let agent = st
            .orchestration
            .core
            .state()
            .agents
            .get(agent_uuid)
            .cloned()
            .ok_or_else(|| RpcError::internal("queued agent is missing"))?;
        let Some(head) = agent.node_queue.first().cloned() else { return Ok(false) };
        let record = st.orchestration.core.state().batches.get(scope)?.clone();
        let Some(item) =
            record.items.iter().find(|item| item.node_uuid.as_deref() == Some(head.node_uuid.as_str())).cloned()
        else {
            return Ok(false);
        };
        if item.state != BatchItemState::Pending {
            return Ok(false);
        }
        let node = st
            .orchestration
            .core
            .state()
            .nodes
            .get(&head.node_uuid)
            .ok_or_else(|| RpcError::internal("queued node is missing"))?;
        let node_revision = node.revision;
        let node_ready = node.state == NodeState::Ready;
        let worktree_uuid = item
            .worktree_uuid
            .clone()
            .or_else(|| agent.worktree_uuid.clone())
            .ok_or_else(|| RpcError::invalid_params("queued batch item has no worktree_uuid"))?;
        let workspace_path = st
            .orchestration
            .workspaces
            .workspaces
            .get(&worktree_uuid)
            .map(|workspace| workspace.path.clone())
            .ok_or_else(|| RpcError::invalid_params(format!("unknown worktree {worktree_uuid}")))?;
        let common_dir = st
            .orchestration
            .workspaces
            .workspaces
            .get(&worktree_uuid)
            .map(|workspace| workspace.common_dir.clone())
            .unwrap_or_default();
        let head_run_id = st
            .orchestration
            .core
            .runs()
            .values()
            .filter(|run| run.node_uuid == head.node_uuid && run.attempt == head.expected_attempt)
            .max_by_key(|run| run.attempt)
            .map(|run| run.run_id.clone());
        let node_assignments: Vec<_> = st
            .orchestration
            .core
            .state()
            .verifier_assignments
            .values()
            .filter(|assignment| {
                assignment.verifier_node_uuid == head.node_uuid
                    || head_run_id.as_deref().is_some_and(|run_id| assignment.verify_run_id == run_id)
            })
            .collect();
        let assigned_verifier = !node_assignments.is_empty();
        let active_verifier = node_assignments.iter().any(|assignment| {
            assignment.is_active()
                && assignment.verifier_agent_uuid == agent_uuid
                && head_run_id.as_deref() == Some(assignment.verify_run_id.as_str())
        });
        let parent_terminal = queued_parent_terminal(st.orchestration.core.runs(), &head.node_uuid);
        let reuses_live_terminal = matches!(item.target, batch::BatchExecutionTarget::To { .. })
            && live_bound_terminal(&st, agent_uuid).is_some();
        (
            head.node_uuid,
            item,
            node_revision,
            node_ready,
            agent.revision,
            head.admission_id,
            head.expected_attempt,
            head_run_id,
            workspace_path,
            common_dir,
            active_verifier,
            assigned_verifier,
            parent_terminal,
            agent.window_mode,
            reuses_live_terminal,
        )
    };
    let work_role = WorkRole::parse(&item.effective.role)?;
    if work_role != WorkRole::Verifier && assigned_verifier {
        let reason = format!("verifier Node {node_uuid} is queued with non-verifier role {}", work_role.name());
        return reject_queued_verifier_head(
            call,
            scope,
            agent_uuid,
            &node_uuid,
            &admission_id,
            expected_attempt,
            "dequeue_recheck",
            reason,
        );
    }
    if work_role == WorkRole::Verifier && assigned_verifier && (!active_verifier || !node_ready) {
        let reason = format!("verifier Node {node_uuid} has no active assignment for Agent {agent_uuid}");
        return reject_queued_verifier_head(
            call,
            scope,
            agent_uuid,
            &node_uuid,
            &admission_id,
            expected_attempt,
            "dequeue_recheck",
            reason,
        );
    }
    let roots = Roots::from_env(Path::new(&workspace_path));
    let profile = role_config::resolve(work_role, &roots)?;
    let (title, leaf_id) = match &item.task {
        Some(BatchTaskIdentity::OpenSpec { org_id, .. }) => (org_id.clone(), org_id.clone()),
        Some(BatchTaskIdentity::Direct { task_key }) => (task_key.clone(), task_key.clone()),
        None => (item.effective.title.clone().unwrap_or_else(|| "runtime node".into()), String::new()),
    };
    let mount = super::role_mount::RoleMount::prepare(&call.paths.state, agent_uuid, &profile, &title, &leaf_id)?;
    let mut guard = super::role_mount::RoleFileGuard::new(mount.role_file.as_deref());
    let mut env = BTreeMap::new();
    let run_id = head_run_id.as_deref().unwrap_or(agent_uuid);
    mount.insert_env(&mut env, work_role, profile.permission, run_id, agent_uuid, &profile);
    let mut labels = mount.labels(work_role, profile.permission, super::permission_role_name(work_role), agent_uuid);
    if agent_window_mode == AgentWindowMode::Visible
        && let Some(space) = super::window::caller_space(call.core, parent_terminal.as_deref())
    {
        labels.push(crate::api::types::Label(super::window::SPACE_LABEL.into(), space));
    }
    let _ = super::seed_admission_grant(
        &call.paths.state.join(crate::orchestration::DIR),
        agent_uuid,
        work_role,
        profile.permission,
        &profile.body,
        None,
        crate::runtime::now_ms(),
    )?;
    let (mut argv, mut line, prompt) =
        result_launch(item.effective.program.as_deref(), item.effective.prompt.as_deref(), false);
    let codex_session = if !active_verifier && !reuses_live_terminal {
        let program_argv: Vec<String> = item
            .effective
            .program
            .as_deref()
            .map(|program| program.split_whitespace().map(str::to_string).collect())
            .unwrap_or_default();
        let runtime_dir = call
            .paths
            .socket
            .parent()
            .filter(|path| !path.as_os_str().is_empty())
            .map(Path::to_path_buf)
            .unwrap_or_else(|| call.paths.state.clone());
        match crate::orchestration::conversation::codex::bind_dispatch_argv(
            &program_argv,
            Path::new(&workspace_path),
            &runtime_dir,
        )? {
            Some((wrapped, session)) => {
                argv = wrapped;
                line = None;
                Some(session)
            }
            None => None,
        }
    } else {
        None
    };
    let mut run_params = RunParams {
        argv,
        line,
        prompt,
        size: None,
        display: None,
        name: Some(super::role_mount::terminal_name(work_role, agent_uuid)),
        cwd: Some(workspace_path.clone()),
        on: None,
        env,
        labels,
        parent: parent_terminal.clone(),
        no_parent: parent_terminal.is_none(),
        no_notify: false,
        outlive_parent: true,
        rm: false,
        keep: true,
        wait: false,
        bg: true,
        timeout: None,
        caller: parent_terminal,
    };
    let role = if active_verifier && !reuses_live_terminal {
        let change = match &item.task {
            Some(BatchTaskIdentity::OpenSpec { change, .. }) => Some(change.as_str()),
            _ => None,
        };
        let agent_handle = {
            let st = call.lock();
            match st
                .orchestration
                .core
                .state()
                .agents
                .get(agent_uuid)
                .and_then(|agent| super::handles::bound_agent_label(&st.reg.terminals, agent))
            {
                Some(label) => Some(label),
                None => Some(st.reg.next_semantic_terminal_label(crate::terminals::CHILD_LABEL_SPACE, agent_uuid)?),
            }
        };
        let personal = match change.zip(agent_handle.as_deref()) {
            Some((change, handle)) => Some(
                PathBuf::from(&workspace_path)
                    .join(crate::orchestration::session_root::personal_work_dir(Some(change), handle)?),
            ),
            None => None,
        };
        let (plan, tmpdir) = match super::delegate::prepare_verifier_sandbox_plan(
            call.core,
            agent_uuid,
            agent_uuid,
            personal.as_deref(),
            &workspace_path,
            &common_dir,
            mount.role_file.as_deref(),
        )
        .await
        {
            Ok(plan) => plan,
            Err(error) => {
                if let Some(run_id) = head_run_id.as_deref() {
                    close_verifier_assignment_for_run(call, run_id, "verifier_launch_failed");
                }
                return reject_queued_verifier_head(
                    call,
                    scope,
                    agent_uuid,
                    &node_uuid,
                    &admission_id,
                    expected_attempt,
                    "sandbox_prepare",
                    error.message,
                );
            }
        };
        run_params.env.insert("TMPDIR".into(), tmpdir.display().to_string());
        RoleCarrier {
            body: profile.body.clone(),
            skills: profile.skills.clone(),
            role_file: mount.role_file.clone(),
            sandbox_plan: Some(plan),
            fork: None,
        }
    } else {
        RoleCarrier {
            body: profile.body.clone(),
            skills: profile.skills.clone(),
            role_file: mount.role_file.clone(),
            sandbox_plan: None,
            fork: None,
        }
    };
    let tx = DispatchStartTx {
        node_uuid: node_uuid.clone(),
        expected_node_revision: node_revision,
        agent_uuid: agent_uuid.to_string(),
        expected_agent_revision: agent_revision,
        admission_id,
    };
    let latest = match start_item(
        call,
        scope,
        &node_uuid,
        tx,
        run_params,
        role,
        codex_session,
        crate::runtime::now_ms(),
    )
    .await
    {
        Ok(latest) => latest,
        Err(error) => {
            if active_verifier
                && let Some(run_id) = head_run_id.as_deref()
            {
                close_verifier_assignment_for_run(call, run_id, "verifier_start_failed");
            }
            return Err(error);
        }
    };
    let state =
        latest.items.iter().find(|row| row.node_uuid.as_deref() == Some(node_uuid.as_str())).map(|row| row.state);
    if state == Some(BatchItemState::Failed) {
        if active_verifier
            && let Some(run_id) = head_run_id.as_deref()
        {
            close_verifier_assignment_for_run(call, run_id, "verifier_start_failed");
        }
        let has_next = call
            .lock()
            .orchestration
            .core
            .state()
            .agents
            .get(agent_uuid)
            .is_some_and(|agent| !agent.node_queue.is_empty());
        return Ok(has_next);
    }
    guard.disarm();
    Ok(false)
}

pub(super) async fn timeout_batch_cmd(
    core: &std::sync::Arc<crate::runtime::Core>,
    scope: &BatchScopeKey,
    node_uuid: &str,
) {
    let reserved = {
        let mut st = core.lock();
        let record = match st.orchestration.core.state().batches.get(scope) {
            Ok(record) => record.clone(),
            Err(_) => return,
        };
        let Some(item) = record.items.iter().find(|item| item.node_uuid.as_deref() == Some(node_uuid)) else {
            return;
        };
        let active =
            st.orchestration.core.state().nodes.get(node_uuid).is_some_and(|node| node.state == NodeState::Active);
        if !active || st.orchestration.core.deterministic_result(node_uuid).is_some_and(|result| result.ended) {
            return;
        }
        let existing = st.orchestration.core.deterministic_result(node_uuid).cloned();
        let terminal_id = item.reserved_terminal_id.as_deref().and_then(crate::terminals::parse_id);
        let command_env = terminal_id
            .and_then(|id| st.command_env_secrets.get(&id).cloned())
            .unwrap_or_default();
        let restart_env: Vec<String> = terminal_id
            .and_then(|id| st.reg.terminals.get(&id))
            .map(|terminal| terminal.restart_env.values().cloned().collect())
            .unwrap_or_default();
        let token_file = crate::orchestration::identity::coordinator_token_from_file(&core.coordinator_token_path);
        let token_env = std::env::var("TORCHO_COORDINATOR_TOKEN").ok().filter(|value| !value.trim().is_empty());
        let secrets: Vec<&str> = [token_file.as_deref(), token_env.as_deref()]
            .into_iter()
            .flatten()
            .chain(restart_env.iter().map(String::as_str))
            .chain(command_env.iter().map(String::as_str))
            .collect();
        let (stdout_path, stderr_path, stdout_summary, stderr_summary, stdout_truncated, stderr_truncated) =
            crate::orchestration::batch_finish::capture_cmd_streams(existing.as_ref(), &secrets);
        let output_summary = stdout_summary
            .clone()
            .map(|s| crate::orchestration::batch_finish::bounded_redacted_summary_with_secrets(&s, &secrets))
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                stderr_summary
                    .clone()
                    .map(|s| crate::orchestration::batch_finish::bounded_redacted_summary_with_secrets(&s, &secrets))
                    .filter(|s| !s.trim().is_empty())
            });
        let observed_exit_code =
            terminal_id.and_then(|id| st.reg.terminals.get(&id)).and_then(|terminal| terminal.exit_code);
        let now = crate::runtime::now_ms();
        let observed_duration_ms = terminal_id
            .and_then(|id| st.reg.terminals.get(&id))
            .map(|terminal| {
                terminal
                    .finished_ms
                    .unwrap_or(now)
                    .saturating_sub(terminal.program_started_ms.unwrap_or(terminal.created_ms))
            });
        if let Some(id) = terminal_id
            && st.reg.terminals.get(&id).is_some_and(|t| t.is_live())
        {
            st.killing.insert(id);
        }
        let result = crate::orchestration::run::DeterministicResult {
            ended: true,
            outcome: "failed".into(),
            termination_reason: Some("timeout".into()),
            exit_code: observed_exit_code,
            duration_ms: observed_duration_ms,
            output_summary,
            failure_reason: Some("timeout".into()),
            stdout_path,
            stderr_path,
            stdout_summary,
            stderr_summary,
            stdout_truncated,
            stderr_truncated,
            cwd: existing.as_ref().and_then(|r| r.cwd.clone()),
            env_keys: existing.as_ref().map(|r| r.env_keys.clone()).unwrap_or_default(),
        };
        st.orchestration.core.set_deterministic_result(node_uuid, result);
        let _ = st.orchestration.core.tx_node_event(
            node_uuid,
            crate::orchestration::core_sm::NodeEvent::Fail,
            &crate::orchestration::core_sm::NodeTransitionContext::default(),
        );
        let _ = st.orchestration.save_core_state();
        item.reserved_terminal_id.clone()
    };
    if let Some(address) = reserved
        && let Some(id) = crate::terminals::parse_id(&address)
    {
        let _ = core.kill(&[id]).await;
    }
}

#[cfg(test)]
mod tests;
