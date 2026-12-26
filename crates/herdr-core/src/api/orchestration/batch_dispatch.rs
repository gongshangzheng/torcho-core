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

fn validate_static(
    checkout: &Path,
    normalized: &batch::NormalizedBatch,
    caller: Role,
    caller_work_role: Option<WorkRole>,
) -> Result<(), RpcError> {
    validate_roles(checkout, normalized, caller, caller_work_role)?;
    for (index, item) in normalized.items.iter().enumerate() {
        if matches!(item.target, batch::BatchExecutionTarget::Cmd { .. }) {
            continue;
        }
        if item.effective.program.as_deref().is_none_or(|program| program.trim().is_empty()) {
            return Err(missing_program_error(&item.display_key(index)));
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

struct ForkCreated {
    worktree_uuid: String,
    checkout: PathBuf,
    target: PathBuf,
}

pub(in crate::api) struct ForkPrepared {
    pub source_agent_uuid: String,
    pub session: crate::orchestration::role_adapters::SessionRef,
    pub agent_uuid: String,
    pub worktree_uuid: String,
    pub grant: Option<crate::orchestration::authority::PermissionGrant>,
}

#[allow(dead_code)]
pub(in crate::api) struct BatchDispatchRequest {
    pub input: BatchCommitInput,
    pub checkout: PathBuf,
    pub auto_register: bool,
    pub caller: Role,
    pub caller_work_role: Option<WorkRole>,
    pub caller_terminal: Option<String>,
    pub claims: BTreeMap<TaskKey, ClaimSnapshot>,
    pub forks: BTreeMap<usize, ForkPrepared>,
}

async fn cleanup_fork_worktrees(core: Ctx<'_>, created: Vec<ForkCreated>) {
    for fork in created.into_iter().rev() {
        crate::orchestration::workspace::rollback_worktree_git(&fork.checkout, &fork.target).await;
        let mut st = core.lock();
        if st.orchestration.workspaces.workspaces.remove(&fork.worktree_uuid).is_some() {
            st.orchestration.workspaces.mark_dirty();
        }
    }
    {
        let st = core.lock();
        st.orchestration.save_dirty();
    }
    let _ = core.flush_saved().await;
}

async fn prepare_fork_targets(core: Ctx<'_>, request: &mut BatchDispatchRequest) -> Result<Vec<ForkCreated>, RpcError> {
    let normalized = batch::compute_content_fingerprint(&request.input.fingerprint_input())?;
    {
        let st = core.lock();
        if !matches!(
            st.orchestration.core.state().batches.lookup(&normalized.scope, normalized.content_fingerprint()),
            Ok(IdempotencyLookup::Miss)
        ) {
            return Ok(Vec::new());
        }
    }
    let fork_items: Vec<(usize, String)> = request
        .input
        .items
        .iter()
        .enumerate()
        .filter_map(|(index, item)| match &item.target {
            batch::BatchExecutionTarget::Fork { handle } => Some((index, handle.clone())),
            _ => None,
        })
        .collect();
    let new_items: Vec<usize> = request
        .input
        .items
        .iter()
        .enumerate()
        .filter_map(|(index, item)| {
            (matches!(item.target, batch::BatchExecutionTarget::New)
                && normalized.items.get(index).is_some_and(|norm| norm.effective.worktree_uuid.is_none()))
            .then_some(index)
        })
        .collect();
    if fork_items.is_empty() && new_items.is_empty() {
        return Ok(Vec::new());
    }
    let configured_root = crate::config::resolve_worktree_root(&core.paths.config)?;
    let root = crate::orchestration::workspace::canonicalize_with_ancestor(&configured_root)?;
    let common = crate::orchestration::git::common_dir(&request.checkout).await?;
    if !new_items.is_empty() && !request.input.repo_id.trim().is_empty() {
        let repo = {
            let st = core.lock();
            st.orchestration.workspaces.repo_by_common_dir(&common)
        };
        let same_repo = repo.as_ref().is_some_and(|repo| request.input.repo_id == repo.repo_id);
        if !same_repo {
            return Err(RpcError::invalid_params("batch items reference worktrees in different repositories"));
        }
    }
    let authority =
        if fork_items.is_empty() { None } else { Some(super::load_authority_store(&super::orch_dir(core))?) };
    let mut created: Vec<(PathBuf, PathBuf, String, String)> = Vec::new();
    let result: Result<(), RpcError> = async {
        for (index, handle) in fork_items {
            let fork = super::delegate::resolve_fork(core, Some(&handle), None, &request.checkout)
                .await?
                .ok_or_else(|| RpcError::invalid_params(format!("fork handle {handle} did not resolve")))?;
            let agent_uuid = crate::platform::random_hex();
            let now = crate::runtime::now_ms();
            let short = &agent_uuid[..12];
            let ws_name = format!("fork-{short}");
            let ws_branch = format!("torcho/fork-{short}");
            let (repo, target, target_text) = {
                let mut st = core.lock();
                let repo = st.orchestration.workspaces.register_repository_with_common_dir(&common, now)?;
                match crate::orchestration::workspace::prepare_create(
                    &st.orchestration.workspaces,
                    &root,
                    &repo,
                    &ws_name,
                    &ws_branch,
                    &fork.head,
                )? {
                    crate::orchestration::workspace::CreatePlan::Reused(_record) => {
                        return Err(RpcError::invalid_params(format!(
                            "fork workspace {ws_name} already exists; retry with a fresh request"
                        )));
                    }
                    crate::orchestration::workspace::CreatePlan::Create { target, target_text } => {
                        (repo, target, target_text)
                    }
                }
            };
            let created_common =
                crate::orchestration::workspace::create_worktree_git(&fork.checkout, &target, &ws_branch, &fork.head)
                    .await?;
            created.push((fork.checkout.clone(), target.clone(), ws_name.clone(), String::new()));
            let workspace = {
                let mut st = core.lock();
                let res = crate::orchestration::workspace::commit_create(
                    &mut st.orchestration.workspaces,
                    &repo,
                    target_text,
                    &ws_name,
                    &ws_branch,
                    &created_common,
                    now,
                );
                let outcome = res?;
                st.orchestration.workspaces.mark_dirty();
                outcome.record
            };
            let grant = super::delegate::derive_fork_grant(
                authority.as_ref().expect("fork authority loaded"),
                &fork.source_agent_uuid,
                &agent_uuid,
                Path::new(&workspace.path),
                now,
            )?;
            if let Some(last) = created.last_mut() {
                last.3 = workspace.workspace_id.clone();
            }
            request.input.items[index].worktree_uuid = Some(workspace.workspace_id.clone());
            request.forks.insert(
                index,
                ForkPrepared {
                    source_agent_uuid: fork.source_agent_uuid,
                    session: fork.session,
                    agent_uuid,
                    worktree_uuid: workspace.workspace_id,
                    grant,
                },
            );
        }
        for index in new_items {
            let now = crate::runtime::now_ms();
            let head = crate::orchestration::git::verify_commit(&request.checkout, "HEAD").await?;
            let seed = crate::platform::random_hex();
            let short = &seed[..12];
            let ws_name = format!("new-{short}");
            let ws_branch = format!("torcho/new-{short}");
            let (repo, target, target_text) = {
                let mut st = core.lock();
                let repo = st.orchestration.workspaces.register_repository_with_common_dir(&common, now)?;
                match crate::orchestration::workspace::prepare_create(
                    &st.orchestration.workspaces,
                    &root,
                    &repo,
                    &ws_name,
                    &ws_branch,
                    &head,
                )? {
                    crate::orchestration::workspace::CreatePlan::Reused(_record) => {
                        return Err(RpcError::invalid_params(format!(
                            "new workspace {ws_name} already exists; retry with a fresh request"
                        )));
                    }
                    crate::orchestration::workspace::CreatePlan::Create { target, target_text } => {
                        (repo, target, target_text)
                    }
                }
            };
            let created_common =
                crate::orchestration::workspace::create_worktree_git(&request.checkout, &target, &ws_branch, &head)
                    .await?;
            created.push((request.checkout.clone(), target.clone(), ws_name.clone(), String::new()));
            let workspace = {
                let mut st = core.lock();
                let res = crate::orchestration::workspace::commit_create(
                    &mut st.orchestration.workspaces,
                    &repo,
                    target_text,
                    &ws_name,
                    &ws_branch,
                    &created_common,
                    now,
                );
                let outcome = res?;
                st.orchestration.workspaces.mark_dirty();
                outcome.record
            };
            if let Some(last) = created.last_mut() {
                last.3 = workspace.workspace_id.clone();
            }
            request.input.items[index].worktree_uuid = Some(workspace.workspace_id);
        }
        Ok(())
    }
    .await;
    if let Err(error) = result {
        for (checkout, target, name, worktree_uuid) in created.into_iter().rev() {
            crate::orchestration::workspace::rollback_worktree_git(&checkout, &target).await;
            let mut st = core.lock();
            let id = if worktree_uuid.is_empty() {
                st.orchestration.workspaces.workspaces.iter().find(|(_, ws)| ws.name == name).map(|(id, _)| id.clone())
            } else {
                Some(worktree_uuid)
            };
            if let Some(id) = id
                && st.orchestration.workspaces.workspaces.remove(&id).is_some()
            {
                st.orchestration.workspaces.mark_dirty();
            }
        }
        {
            let st = core.lock();
            st.orchestration.save_dirty();
        }
        let _ = core.flush_saved().await;
        return Err(error);
    }
    Ok(created
        .into_iter()
        .map(|(checkout, target, _name, worktree_uuid)| ForkCreated { worktree_uuid, checkout, target })
        .collect())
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
    let mut used_worktrees: BTreeMap<String, (String, bool)> = BTreeMap::new();
    for (index, item) in normalized.items.iter().enumerate() {
        let label = item.display_key(index);
        let (worktree, is_cmd) = match &item.target {
            batch::BatchExecutionTarget::Cmd { .. } => (
                item.effective.worktree_uuid.as_deref().ok_or_else(|| {
                    RpcError::invalid_params(format!("cmd batch item {label} requires an existing worktree_uuid"))
                })?,
                true,
            ),
            batch::BatchExecutionTarget::To { handle } => {
                let agent_uuid = super::handles::resolve_agent(&st.orchestration.core, handle)?;
                let agent = st.orchestration.core.state().agents.get(&agent_uuid).ok_or_else(|| {
                    RpcError::new("not_found", format!("agent {handle} not found"), "check the agent handle")
                })?;
                (
                    item.effective.worktree_uuid.as_deref().or(agent.worktree_uuid.as_deref()).ok_or_else(|| {
                        RpcError::new(
                            "precondition_unmet",
                            format!("agent {handle} has no bound worktree to reuse"),
                            "bind a worktree before targeting this agent",
                        )
                    })?,
                    false,
                )
            }
            batch::BatchExecutionTarget::Fork { .. } => {
                (item.effective.worktree_uuid.as_deref().unwrap_or_default(), false)
            }
            batch::BatchExecutionTarget::New => (
                item.effective
                    .worktree_uuid
                    .as_deref()
                    .or_else(|| prepared.input.items.get(index).and_then(|binding| binding.worktree_uuid.as_deref()))
                    .ok_or_else(|| {
                        RpcError::invalid_params(format!("batch item {label} requires an existing worktree_uuid"))
                    })?,
                false,
            ),
        };
        if !worktree.is_empty() {
            let record = st.orchestration.workspaces.workspaces.get(worktree).ok_or_else(|| {
                RpcError::invalid_params(format!(
                    "batch item {label} references unknown worktree {worktree}; create the worktree before dispatch"
                ))
            })?;
            if record.repo_id != prepared.input.repo_id {
                return Err(RpcError::invalid_params(format!(
                    "batch item {label} worktree {worktree} belongs to repository {}, not {}",
                    record.repo_id, prepared.input.repo_id
                )));
            }
            if let Some((other, other_cmd)) = used_worktrees.get(worktree)
                && (is_cmd || *other_cmd)
            {
                return Err(RpcError::new(
                    "precondition_unmet",
                    format!(
                        "batch items {other} and {label} target the same worktree {worktree} and one is a cmd item; \
                         one worktree admits one writer at a time"
                    ),
                    "serialize the commands in separate requests or choose another worktree",
                ));
            }
            used_worktrees.insert(worktree.to_string(), (label.clone(), is_cmd));
            if matches!(item.target, batch::BatchExecutionTarget::New) && item.task.is_none() {
                let state = st.orchestration.core.state();
                if let Some(holder) = state.worktree_bindings.get(worktree).filter(|holder| !holder.is_empty())
                    && !state.agents.get(holder).is_some_and(|agent| agent.state.is_terminal())
                {
                    return Err(RpcError::new(
                        "precondition_unmet",
                        format!("runtime node {label} worktree {worktree} is held by agent {holder}"),
                        "wait until the worktree lease is free or use a to target",
                    ));
                }
                if state.batches.records.values().flat_map(|record| record.items.iter()).any(|row| {
                    row.node_uuid.as_deref().is_some_and(|node| {
                        state.nodes.get(node).is_some_and(|node| !node.state.is_terminal())
                            && row.worktree_uuid.as_deref() == Some(worktree)
                    })
                }) {
                    return Err(RpcError::new(
                        "precondition_unmet",
                        format!("runtime node {label} worktree {worktree} has an active batch item"),
                        "wait until the worktree is free",
                    ));
                }
            }
        }
        if !is_cmd && item.effective.program.as_deref().is_none_or(|program| program.trim().is_empty()) {
            return Err(missing_program_error(&label));
        }
    }
    Ok(())
}

fn claims_conflict(left: &ClaimSnapshot, right: &ClaimSnapshot) -> Option<String> {
    if let Some(resource) = left.resources.iter().find(|token| right.resources.contains(token)) {
        return Some(format!("resource {resource}"));
    }
    match (&left.scope, &right.scope) {
        (crate::orchestration::run::ClaimScope::Unscoped, _) | (_, crate::orchestration::run::ClaimScope::Unscoped) => {
            None
        }
        (
            crate::orchestration::run::ClaimScope::WholeRepository,
            crate::orchestration::run::ClaimScope::WholeRepository,
        ) => Some("whole repository".into()),
        (crate::orchestration::run::ClaimScope::WholeRepository, _)
        | (_, crate::orchestration::run::ClaimScope::WholeRepository) => Some("whole repository".into()),
        _ if crate::orchestration::retarget::claims_overlap(&left.files, &right.files) => Some("files".into()),
        _ => None,
    }
}

fn validate_target_write_domains(
    st: &crate::runtime::State,
    normalized: &batch::NormalizedBatch,
    input: &batch::BatchCommitInput,
) -> Result<(), RpcError> {
    let mut seen_claims: Vec<(String, ClaimSnapshot, Option<String>)> = Vec::new();
    for (index, item) in normalized.items.iter().enumerate() {
        let label = item.display_key(index);
        let serial = match &item.target {
            batch::BatchExecutionTarget::To { handle } => {
                Some(format!("to:{}", super::handles::resolve_agent(&st.orchestration.core, handle)?))
            }
            _ => None,
        };
        let worktree = match &item.target {
            batch::BatchExecutionTarget::To { handle } => {
                let agent_uuid = super::handles::resolve_agent(&st.orchestration.core, handle)?;
                st.orchestration
                    .core
                    .state()
                    .agents
                    .get(&agent_uuid)
                    .and_then(|agent| agent.worktree_uuid.clone())
                    .or_else(|| item.effective.worktree_uuid.clone())
            }
            batch::BatchExecutionTarget::Cmd { .. } => item.effective.worktree_uuid.clone(),
            batch::BatchExecutionTarget::New if item.task.is_none() => {
                if item.claim.as_ref().is_some_and(|claim| claim.files.is_empty() && claim.resources.is_empty()) {
                    return Err(RpcError::invalid_params(format!(
                        "runtime node {label} claim must declare files or resources"
                    )));
                }
                item.effective
                    .worktree_uuid
                    .clone()
                    .or_else(|| input.items.get(index).and_then(|binding| binding.worktree_uuid.clone()))
            }
            _ => item
                .effective
                .worktree_uuid
                .clone()
                .or_else(|| input.items.get(index).and_then(|binding| binding.worktree_uuid.clone())),
        };
        if let Some(claim) = &item.claim {
            if let Some((other_label, other_claim, _)) = seen_claims.iter().find(|(_, other, other_serial)| {
                !(serial.is_some() && serial == *other_serial) && claims_conflict(claim, other).is_some()
            }) {
                let reason = claims_conflict(claim, other_claim).unwrap_or_default();
                return Err(RpcError::new(
                    "precondition_unmet",
                    format!("batch items {other_label} and {label} conflict within the batch: {reason}"),
                    "narrow the write scope or choose disjoint resources",
                ));
            }
            seen_claims.push((label.clone(), claim.clone(), serial));
        }
        for run in
            st.orchestration.core.runs().values().filter(|run| !st.orchestration.core.run_state(run).is_terminal())
        {
            if worktree.is_some() && worktree.as_deref() == run.workspace_id.as_deref() {
                return Err(RpcError::new(
                    "precondition_unmet",
                    format!("{label} target worktree is held by active run {}", run.run_id),
                    "wait until the active run settles or choose another target",
                ));
            }
            if let (Some(claim), Some(active)) = (&item.claim, &run.claim)
                && let Some(reason) = claims_conflict(claim, active)
            {
                return Err(RpcError::new(
                    "precondition_unmet",
                    format!("{label} write domain conflicts with active run {} ({reason})", run.run_id),
                    "narrow the write scope or wait until the conflicting run settles",
                ));
            }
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

fn stage_dispatch_run(
    snapshot: &mut DispatchSnapshot,
    graphs: &Graphs,
    repo_id: &str,
    claims: &BTreeMap<TaskKey, ClaimSnapshot>,
    normalized_item: &batch::NormalizedBatchItem,
    task: &Option<BatchTaskIdentity>,
    node_uuid: &str,
    agent_uuid: &str,
    worktree_uuid: Option<&str>,
    work_role: WorkRole,
    attempt: u32,
    caller_terminal: Option<&str>,
) -> Result<String, RpcError> {
    let run_uuid = crate::platform::random_hex();
    let (task_ref, claim) = match task {
        Some(BatchTaskIdentity::OpenSpec { change, org_id }) => {
            let claim = graphs
                .get(change)
                .and_then(|graph| graph.as_ref().ok())
                .and_then(|facts| facts.leaves.iter().find(|leaf| leaf.id == *org_id))
                .map(|leaf| ClaimSnapshot::from_graph(&graph::Claim::of(leaf)))
                .unwrap_or_else(|| ClaimSnapshot::whole_repository(Vec::new(), Vec::new()));
            (crate::orchestration::run::TaskRef::openspec(change, org_id), claim)
        }
        Some(BatchTaskIdentity::Direct { task_key }) => {
            let key = TaskKey::Direct(task_key.clone());
            let claim = normalized_item
                .claim
                .clone()
                .or_else(|| claims.get(&key).cloned())
                .unwrap_or_else(|| ClaimSnapshot::whole_repository(Vec::new(), Vec::new()));
            (crate::orchestration::run::TaskRef::direct(task_key, normalized_item.effective.title.clone()), claim)
        }
        None => {
            let label = if matches!(normalized_item.target, batch::BatchExecutionTarget::Cmd { .. }) {
                "cmd"
            } else {
                "runtime"
            };
            (
                crate::orchestration::run::TaskRef::direct(label, normalized_item.effective.title.clone()),
                normalized_item
                    .claim
                    .clone()
                    .unwrap_or_else(|| ClaimSnapshot::whole_repository(Vec::new(), Vec::new())),
            )
        }
    };
    let now = crate::runtime::now_ms();
    let record = crate::orchestration::run::Run {
        run_id: run_uuid.clone(),
        node_uuid: node_uuid.to_string(),
        agent_uuid: agent_uuid.to_string(),
        attempt,
        reclaim_policy: crate::orchestration::run::ReclaimPolicy::WhenDone,
        survival: crate::orchestration::run::Survival::EphemeralParent,
        role: if matches!(normalized_item.target, batch::BatchExecutionTarget::Cmd { .. }) {
            "cmd".into()
        } else {
            "worker".into()
        },
        work_role: Some(work_role.name().into()),
        task: task_ref,
        acceptance: normalized_item.effective.accept.clone().map(|command| vec![command]).unwrap_or_default(),
        machine: None,
        terminal: None,
        workspace_id: worktree_uuid.map(str::to_string),
        repo_id: Some(repo_id.to_string()),
        claim: Some(claim),
        handover_claim_change: None,
        capability_digest: None,
        capability_generation: None,
        bound_pid: None,
        bound_started_ms: None,
        parent_terminal: caller_terminal.map(str::to_string),
        parent_exited_ms: None,
        handover: None,
        evidence: Default::default(),
        verify: None,
        report: Default::default(),
        rounds: Vec::new(),
        chain: None,
        last_exit: Default::default(),
        outcome: None,
        created_ms: now,
        updated_ms: now,
        history: Vec::new(),
    };
    snapshot.core.put_run(record)?;
    Ok(run_uuid)
}

fn stage_entities(
    snapshot: &mut DispatchSnapshot,
    prepared: &mut PreparedBatch,
    claims: &BTreeMap<TaskKey, ClaimSnapshot>,
    forks: &BTreeMap<usize, ForkPrepared>,
    caller_terminal: Option<&str>,
) -> Result<(Vec<admission::BatchItem>, Vec<AdmissionTx>), RpcError> {
    let normalized = batch::compute_content_fingerprint(&prepared.input.fingerprint_input())?;
    let graphs = &prepared.graphs;
    let repo_id = prepared.input.repo_id.clone();
    let mut items = Vec::with_capacity(prepared.input.items.len());
    let mut transactions = Vec::with_capacity(prepared.input.items.len());
    for (index, binding) in prepared.input.items.iter_mut().enumerate() {
        let normalized_item = normalized
            .items
            .get(index)
            .ok_or_else(|| RpcError::invalid_params("batch item has no effective configuration"))?;
        let config = &normalized_item.effective;
        let task = normalized_item.task.clone();
        let admission_id = format!("batch:{}:{index}", prepared.input.batch_id);
        match &normalized_item.target {
            batch::BatchExecutionTarget::Cmd { .. } => {
                let worktree_uuid = config
                    .worktree_uuid
                    .clone()
                    .ok_or_else(|| RpcError::invalid_params("cmd batch item requires an existing worktree_uuid"))?;
                validate_cmd_target(&snapshot.core, &worktree_uuid, normalized_item.claim.as_ref(), &admission_id)?;
                let node_uuid = crate::platform::random_hex();
                let node_handle = snapshot.core.allocate_node_handle();
                let agent_uuid = crate::platform::random_hex();
                let agent_handle = snapshot.core.allocate_agent_handle("cmd")?;
                snapshot.core.insert_node(NodeRow {
                    node_uuid: node_uuid.clone(),
                    handle: node_handle,
                    revision: 0,
                    state: NodeState::Ready,
                    attempt: 0,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: BTreeSet::new(),
                    deterministic_receipt: None,
                    decision_cursor: None,
                })?;
                snapshot.core.insert_agent(AgentRow {
                    agent_uuid: agent_uuid.clone(),
                    handle: agent_handle,
                    display_name: format!("cmd ({})", &agent_uuid[..agent_uuid.len().min(8)]),
                    revision: 0,
                    state: AgentState::Ready,
                    parent_agent_uuid: None,
                    worktree_uuid: None,
                    node_queue: Vec::new(),
                    inbox: Vec::new(),
                    worktree_retention_intent_key: None,
                    revocation_epoch: 0,
                    sandbox_state: EnforcementState::Disabled,
                    window_mode: AgentWindowMode::Headless,
                    terminal_address: None,
                    session: None,
                })?;
                stage_dispatch_run(
                    snapshot,
                    graphs,
                    &repo_id,
                    claims,
                    normalized_item,
                    &task,
                    &node_uuid,
                    &agent_uuid,
                    Some(&worktree_uuid),
                    WorkRole::Executor,
                    0,
                    caller_terminal,
                )?;
                binding.node_uuid = Some(node_uuid);
                binding.agent_uuid = Some(agent_uuid);
                binding.attempt = Some(0);
            }
            batch::BatchExecutionTarget::To { handle } => {
                let agent_uuid = super::handles::resolve_agent(&snapshot.core, handle)?;
                let agent = snapshot.core.state().agents.get(&agent_uuid).cloned().ok_or_else(|| {
                    RpcError::new("not_found", format!("agent {handle} not found"), "check the agent handle")
                })?;
                if agent.state.is_terminal() {
                    return Err(RpcError::new(
                        "precondition_unmet",
                        format!("agent {handle} is retried and cannot accept a new node"),
                        "choose an idle or active agent",
                    ));
                }
                let worktree_uuid = config.worktree_uuid.clone().or(agent.worktree_uuid.clone()).ok_or_else(|| {
                    RpcError::new(
                        "precondition_unmet",
                        format!("agent {handle} has no bound worktree to reuse"),
                        "bind a worktree before targeting this agent",
                    )
                })?;
                let work_role = WorkRole::parse(&config.role)?;
                validate_reused_worktree(&snapshot.core, &agent_uuid, &worktree_uuid, &admission_id)?;
                let node_uuid = crate::platform::random_hex();
                let node_handle = snapshot.core.allocate_node_handle();
                snapshot.core.insert_node(NodeRow {
                    node_uuid: node_uuid.clone(),
                    handle: node_handle,
                    revision: 0,
                    state: NodeState::Ready,
                    attempt: 0,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: if work_role.writes_code() {
                        BTreeSet::from([agent_uuid.clone()])
                    } else {
                        BTreeSet::new()
                    },
                    deterministic_receipt: None,
                    decision_cursor: None,
                })?;
                stage_dispatch_run(
                    snapshot,
                    graphs,
                    &repo_id,
                    claims,
                    normalized_item,
                    &task,
                    &node_uuid,
                    &agent_uuid,
                    Some(&worktree_uuid),
                    work_role,
                    0,
                    caller_terminal,
                )?;
                binding.node_uuid = Some(node_uuid.clone());
                binding.agent_uuid = Some(agent_uuid.clone());
                binding.attempt = Some(0);
                transactions.push(AdmissionTx {
                    node_uuid,
                    expected_node_revision: 0,
                    agent_uuid,
                    expected_agent_revision: agent.revision,
                    admission_id,
                    worktree_uuid: Some(worktree_uuid),
                });
            }
            batch::BatchExecutionTarget::Fork { .. } => {
                let fork = forks.get(&index);
                let worktree_uuid =
                    fork.map(|fork| Some(fork.worktree_uuid.clone())).unwrap_or_else(|| config.worktree_uuid.clone());
                let work_role = WorkRole::parse(&config.role)?;
                let role_token = crate::orchestration::handles::role_token(work_role.name())?;
                let agent_uuid = fork.map(|fork| fork.agent_uuid.clone()).unwrap_or_else(crate::platform::random_hex);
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
                    park_cause: None,
                    code_writers: if work_role.writes_code() {
                        BTreeSet::from([agent_uuid.clone()])
                    } else {
                        BTreeSet::new()
                    },
                    deterministic_receipt: None,
                    decision_cursor: None,
                })?;
                snapshot.core.insert_agent(AgentRow {
                    agent_uuid: agent_uuid.clone(),
                    handle: agent_handle,
                    display_name: format!("{} ({})", work_role.name(), &agent_uuid[..agent_uuid.len().min(8)]),
                    revision: 0,
                    state: AgentState::Ready,
                    parent_agent_uuid: fork.map(|fork| fork.source_agent_uuid.clone()),
                    worktree_uuid: None,
                    node_queue: Vec::new(),
                    inbox: Vec::new(),
                    worktree_retention_intent_key: None,
                    revocation_epoch: 0,
                    sandbox_state: EnforcementState::Disabled,
                    window_mode: AgentWindowMode::Visible,
                    terminal_address: None,
                    session: fork.map(|fork| fork.session.clone()),
                })?;
                stage_dispatch_run(
                    snapshot,
                    graphs,
                    &repo_id,
                    claims,
                    normalized_item,
                    &task,
                    &node_uuid,
                    &agent_uuid,
                    worktree_uuid.as_deref(),
                    work_role,
                    0,
                    caller_terminal,
                )?;
                binding.node_uuid = Some(node_uuid.clone());
                binding.agent_uuid = Some(agent_uuid.clone());
                binding.attempt = Some(0);
                transactions.push(AdmissionTx {
                    node_uuid,
                    expected_node_revision: 0,
                    agent_uuid,
                    expected_agent_revision: 0,
                    admission_id,
                    worktree_uuid,
                });
            }
            batch::BatchExecutionTarget::New => {
                let worktree_uuid = config
                    .worktree_uuid
                    .clone()
                    .or_else(|| binding.worktree_uuid.clone())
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
                    park_cause: None,
                    code_writers: if work_role.writes_code() {
                        BTreeSet::from([agent_uuid.clone()])
                    } else {
                        BTreeSet::new()
                    },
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
                stage_dispatch_run(
                    snapshot,
                    graphs,
                    &repo_id,
                    claims,
                    normalized_item,
                    &task,
                    &node_uuid,
                    &agent_uuid,
                    Some(&worktree_uuid),
                    work_role,
                    0,
                    caller_terminal,
                )?;
                binding.node_uuid = Some(node_uuid.clone());
                binding.agent_uuid = Some(agent_uuid.clone());
                binding.worktree_uuid = Some(worktree_uuid.clone());
                binding.attempt = Some(0);
                if let Some(task) = &task {
                    let task_key = match task {
                        BatchTaskIdentity::OpenSpec { change, org_id } => {
                            TaskKey::OpenSpec(change.clone(), org_id.clone())
                        }
                        BatchTaskIdentity::Direct { task_key } => TaskKey::Direct(task_key.clone()),
                    };
                    let claim = match task {
                        BatchTaskIdentity::Direct { .. } => {
                            normalized_item.claim.clone().or_else(|| claims.get(&task_key).cloned())
                        }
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
                }
                transactions.push(AdmissionTx {
                    node_uuid,
                    expected_node_revision: 0,
                    agent_uuid,
                    expected_agent_revision: 0,
                    admission_id,
                    worktree_uuid: Some(worktree_uuid),
                });
            }
        }
    }
    Ok((items, transactions))
}

fn validate_cmd_target(
    core: &CoreStore,
    worktree_uuid: &str,
    claim: Option<&ClaimSnapshot>,
    admission_id: &str,
) -> Result<(), RpcError> {
    let state = core.state();
    if !state.nodes.is_empty() || !state.agents.is_empty() {
        let held = state.worktree_bindings.get(worktree_uuid).filter(|holder| !holder.is_empty());
        if let Some(holder) = held {
            return Err(RpcError::new(
                "precondition_unmet",
                format!("cmd target worktree {worktree_uuid} is held by agent {holder}"),
                "wait until the worktree lease is free",
            ));
        }
    }
    let conflict = state.batches.records.values().flat_map(|record| record.items.iter()).any(|item| {
        item.node_uuid.as_deref().is_some_and(|node| {
            state.nodes.get(node).is_some_and(|node| !node.state.is_terminal())
                && item.worktree_uuid.as_deref() == Some(worktree_uuid)
        })
    });
    if conflict {
        return Err(RpcError::new(
            "precondition_unmet",
            format!(
                "cmd item {admission_id} conflicts with an active batch item in worktree {worktree_uuid}{}",
                claim.map(|claim| format!(" (claim {claim:?})")).unwrap_or_default()
            ),
            "wait until active items in this worktree settle",
        ));
    }
    Ok(())
}

fn validate_reused_worktree(
    core: &CoreStore,
    agent_uuid: &str,
    worktree_uuid: &str,
    admission_id: &str,
) -> Result<(), RpcError> {
    let state = core.state();
    if let Some(holder) = state.worktree_bindings.get(worktree_uuid)
        && !holder.is_empty()
        && holder != agent_uuid
        && !state.agents.get(holder).is_some_and(|agent| agent.state == AgentState::Idle)
    {
        return Err(RpcError::new(
            "precondition_unmet",
            format!("to target worktree {worktree_uuid} is held by {holder}, not {agent_uuid}"),
            "wait until the worktree is free",
        ));
    }
    if let Some(agent) = state.agents.values().find(|agent| {
        agent.worktree_uuid.as_deref() == Some(worktree_uuid)
            && agent.agent_uuid != agent_uuid
            && !agent.state.is_terminal()
    }) {
        return Err(RpcError::new(
            "precondition_unmet",
            format!("to target worktree {worktree_uuid} is bound to another active agent {}", agent.agent_uuid),
            "choose an idle target or wait for it to settle",
        ));
    }
    let _ = admission_id;
    Ok(())
}

fn launch_for_item(
    core: Ctx<'_>,
    prepared: &PreparedBatch,
    item: &BatchItem,
    request: &BatchDispatchRequest,
) -> Result<(RunParams, RoleCarrier, super::role_mount::RoleFileGuard), RpcError> {
    let effective = &item.effective;
    let work_role = WorkRole::parse(&effective.role)?;
    let agent_uuid = item.agent_uuid.clone().ok_or_else(|| RpcError::internal("batch item has no agent binding"))?;
    let (workspace_path, worktree_uuid) = {
        let st = core.lock();
        let worktree_uuid = effective
            .worktree_uuid
            .clone()
            .or_else(|| {
                st.orchestration.core.state().agents.get(&agent_uuid).and_then(|agent| agent.worktree_uuid.clone())
            })
            .ok_or_else(|| RpcError::invalid_params("batch item requires an existing worktree_uuid"))?;
        let workspace_path = st
            .orchestration
            .workspaces
            .workspaces
            .get(&worktree_uuid)
            .map(|workspace| workspace.path.clone())
            .ok_or_else(|| RpcError::invalid_params(format!("unknown worktree {worktree_uuid}")))?;
        (workspace_path, worktree_uuid)
    };
    let _ = &worktree_uuid;
    let roots = Roots::from_env(&request.checkout);
    let profile = role_config::resolve(work_role, &roots)?;
    let (title, leaf_id) = match &item.task {
        Some(BatchTaskIdentity::OpenSpec { change, org_id }) => {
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
        Some(BatchTaskIdentity::Direct { task_key }) => (task_key.clone(), task_key.clone()),
        None => (effective.title.clone().unwrap_or_else(|| "runtime node".into()), String::new()),
    };
    let mount = super::role_mount::RoleMount::prepare(&core.paths.state, &agent_uuid, &profile, &title, &leaf_id)?;
    let guard = super::role_mount::RoleFileGuard::new(mount.role_file.as_deref());
    let mut env = BTreeMap::new();
    mount.insert_env(&mut env, work_role, profile.permission, &agent_uuid, &profile);
    let labels = mount.labels(work_role, profile.permission, &agent_uuid);
    let parent = request.caller_terminal.clone();
    let fork =
        request.forks.values().find(|fork| fork.agent_uuid == agent_uuid).map(|fork| {
            crate::orchestration::role_adapters::ForkLaunch { source: fork.session.clone(), through: None }
        });
    let fork_agent_program = fork.is_some()
        && effective
            .program
            .as_deref()
            .and_then(|program| program.split_whitespace().next())
            .is_some_and(|first| matches!(first, "claude" | "pi" | "codex" | "opencode" | "acp"));
    let (argv, line, prompt, _auto_result) =
        result_launch(effective.program.as_deref(), effective.prompt.as_deref(), fork_agent_program);
    let run_params = RunParams {
        argv,
        line,
        prompt,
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
        fork,
    };
    Ok((run_params, role, guard))
}

fn result_launch(
    program: Option<&str>,
    prompt: Option<&str>,
    fork_agent_program: bool,
) -> (Vec<String>, Option<String>, Option<String>, bool) {
    let result_extension = crate::cli::pi_result_extension_path();
    result_launch_with(program, prompt, fork_agent_program, result_extension.as_deref())
}

fn result_launch_with(
    program: Option<&str>,
    prompt: Option<&str>,
    fork_agent_program: bool,
    result_extension: Option<&Path>,
) -> (Vec<String>, Option<String>, Option<String>, bool) {
    let argv = if fork_agent_program {
        program.map(|program| program.split_whitespace().map(str::to_string).collect()).unwrap_or_default()
    } else {
        Vec::new()
    };
    let line = if fork_agent_program {
        None
    } else {
        result_extension
            .as_ref()
            .and_then(|path| crate::orchestration::role_adapters::pi_result_command(program?, path))
            .or_else(|| program.map(str::to_string))
    };
    let auto_result = !fork_agent_program
        && line.is_some()
        && result_extension.as_ref().is_some_and(|path| {
            crate::orchestration::role_adapters::pi_result_command(program.unwrap_or_default(), path).is_some()
        });
    let hint = "When this dispatched task is successfully finished, send your complete final assistant reply to the direct parent once by running: torcho send --parent '<final assistant message>'.";
    let prompt = if auto_result {
        prompt.map(str::to_string)
    } else {
        Some(prompt.map_or(hint.to_string(), |prompt| format!("{prompt}\n\n{hint}")))
    };
    (argv, line, prompt, auto_result)
}

pub(super) async fn start_item(
    core: Ctx<'_>,
    scope: &BatchScopeKey,
    node_uuid: &str,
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
            .find(|item| item.node_uuid.as_deref() == Some(node_uuid))
            .ok_or_else(|| RpcError::invalid_params("unknown batch item"))?;
        if item.state != BatchItemState::Pending {
            return Ok(record);
        }
        if item.agent_uuid.as_deref() != Some(tx.agent_uuid.as_str()) {
            return Err(RpcError::invalid_params("dispatch transaction does not match batch binding"));
        }
        let head = st
            .orchestration
            .core
            .state()
            .agents
            .get(&tx.agent_uuid)
            .is_some_and(|agent| agent.node_queue.first().is_some_and(|entry| entry.node_uuid == tx.node_uuid));
        if !head {
            return Ok(record);
        }
        match st.orchestration.core.tx_dispatch_start(tx.clone()) {
            Ok(receipt) => receipt.attempt,
            Err(error) => {
                let record = st.orchestration.core.tx_batch_launch_finish(
                    scope,
                    node_uuid,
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
            node_uuid: node_uuid.to_string(),
            agent_uuid: Some(tx.agent_uuid.clone()),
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
            let state =
                current.items.iter().find(|item| item.node_uuid.as_deref() == Some(node_uuid)).map(|item| item.state);
            if matches!(state, Some(BatchItemState::Pending | BatchItemState::Unknown)) {
                let record = st.orchestration.core.tx_batch_launch_finish(
                    scope,
                    node_uuid,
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
    mut request: BatchDispatchRequest,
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
    let mut created_forks = Vec::new();
    let result = async {
        check_static_for_gate(&request.input, &request.checkout, request.caller, request.caller_work_role)?;
        if crate::orchestration::git::is_bare(&request.checkout).await? {
            return Err(RpcError::new(
                crate::orchestration::workspace::KIND_BARE,
                format!("{} is a bare repository; torcho workspaces need a working tree", request.checkout.display()),
                "register a working checkout of the repository instead: merging and editing both need files on disk"
                    .to_string(),
            ));
        }
        if request.auto_register {
            let common = crate::orchestration::git::common_dir(&request.checkout).await?;
            let repo = {
                let mut st = core.lock();
                st.orchestration.workspaces.ensure_readable()?;
                st.orchestration.workspaces.register_repository_with_common_dir(&common, crate::runtime::now_ms())?
            };
            request.input.repo_id = repo.repo_id.clone();
            {
                let st = core.lock();
                st.orchestration.save_dirty();
            }
            core.flush_saved().await?;
        }
        created_forks = prepare_fork_targets(core, &mut request).await?;
        let mut prepared = prepare_from_checkout(
            request.input.clone(),
            &request.checkout,
            scope,
            request.caller,
            request.caller_work_role,
        )
        .await?;
        dispatch_prepared(core, &mut prepared, &request, scope).await
    }
    .await;
    match result {
        Ok(outcome) => Ok(outcome),
        Err(error) => {
            let committed = {
                let st = core.lock();
                st.orchestration
                    .core
                    .state()
                    .batches
                    .records
                    .values()
                    .any(|record| record.scope == request.input.scope && record.batch_id == request.input.batch_id)
            };
            if !committed {
                cleanup_fork_worktrees(core, created_forks).await;
            }
            Err(error)
        }
    }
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
        match st.orchestration.core.state().batches.lookup(&normalized.scope, normalized.content_fingerprint())? {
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
            prepared,
            &request.claims,
            &request.forks,
            request.caller_terminal.as_deref(),
        )?;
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
    for item in &record.items {
        let node_uuid =
            item.node_uuid.clone().ok_or_else(|| RpcError::internal("committed batch item has no node binding"))?;
        if let batch::BatchExecutionTarget::Cmd { shell } = &item.target {
            let worktree_uuid = item
                .effective
                .worktree_uuid
                .clone()
                .ok_or_else(|| RpcError::invalid_params("cmd batch item requires an existing worktree_uuid"))?;
            let workspace_path = {
                let st = core.lock();
                st.orchestration
                    .workspaces
                    .workspaces
                    .get(&worktree_uuid)
                    .map(|workspace| workspace.path.clone())
                    .ok_or_else(|| RpcError::invalid_params(format!("unknown worktree {worktree_uuid}")))?
            };
            let parent = request.caller_terminal.clone();
            let run_params = RunParams {
                argv: Vec::new(),
                line: Some(shell.clone()),
                prompt: None,
                size: None,
                display: None,
                name: Some(format!("cmd-{}", &node_uuid[..node_uuid.len().min(8)])),
                cwd: Some(workspace_path),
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
            let latest = launch_batch_item(
                core,
                BatchLaunchItem {
                    scope: prepared.input.scope.clone(),
                    node_uuid: node_uuid.clone(),
                    agent_uuid: item.agent_uuid.clone(),
                    attempt: 0,
                    run_params,
                    role: RoleCarrier::default(),
                    now_ms: now,
                },
            )
            .await?;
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
        let (run_params, role, mut guard) = launch_for_item(core, prepared, item, request)?;
        let latest = start_item(core, &prepared.input.scope, &node_uuid, tx, run_params, role, now).await?;
        let state =
            latest.items.iter().find(|row| row.node_uuid.as_deref() == Some(node_uuid.as_str())).map(|row| row.state);
        if state != Some(BatchItemState::Failed) {
            guard.disarm();
        }
        current = latest;
    }
    Ok(CommitOutcome::Committed(current))
}

pub(crate) async fn promote_queued_node(
    core: std::sync::Arc<crate::runtime::Core>,
    scope: BatchScopeKey,
    agent_uuid: String,
) {
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: false };
    if let Err(error) = promote_queued_node_in(&call, &scope, &agent_uuid).await {
        eprintln!("core: cannot promote queued batch node: {}", error.message);
    }
}

async fn promote_queued_node_in(call: Ctx<'_>, scope: &BatchScopeKey, agent_uuid: &str) -> Result<(), RpcError> {
    let (node_uuid, item, node_revision, agent_revision, admission_id, workspace_path) = {
        let st = call.lock();
        let agent = st
            .orchestration
            .core
            .state()
            .agents
            .get(agent_uuid)
            .cloned()
            .ok_or_else(|| RpcError::internal("queued agent is missing"))?;
        let Some(head) = agent.node_queue.first().cloned() else { return Ok(()) };
        let record = st.orchestration.core.state().batches.get(scope)?.clone();
        let Some(item) =
            record.items.iter().find(|item| item.node_uuid.as_deref() == Some(head.node_uuid.as_str())).cloned()
        else {
            return Ok(());
        };
        if item.state != BatchItemState::Pending {
            return Ok(());
        }
        let node_revision = st
            .orchestration
            .core
            .state()
            .nodes
            .get(&head.node_uuid)
            .map(|node| node.revision)
            .ok_or_else(|| RpcError::internal("queued node is missing"))?;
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
        (head.node_uuid, item, node_revision, agent.revision, head.admission_id, workspace_path)
    };
    let work_role = WorkRole::parse(&item.effective.role)?;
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
    mount.insert_env(&mut env, work_role, profile.permission, agent_uuid, &profile);
    let labels = mount.labels(work_role, profile.permission, agent_uuid);
    let run_params = RunParams {
        argv: Vec::new(),
        line: item.effective.program.clone(),
        prompt: item.effective.prompt.clone(),
        size: None,
        display: None,
        name: Some(super::role_mount::terminal_name(work_role, agent_uuid)),
        cwd: Some(workspace_path),
        on: None,
        env,
        labels,
        parent: None,
        no_parent: true,
        no_notify: false,
        outlive_parent: true,
        rm: false,
        keep: true,
        wait: false,
        bg: true,
        timeout: None,
        caller: None,
    };
    let role = RoleCarrier {
        body: profile.body.clone(),
        skills: profile.skills.clone(),
        role_file: mount.role_file.clone(),
        sandbox_plan: None,
        fork: None,
    };
    let tx = DispatchStartTx {
        node_uuid: node_uuid.clone(),
        expected_node_revision: node_revision,
        agent_uuid: agent_uuid.to_string(),
        expected_agent_revision: agent_revision,
        admission_id,
    };
    let latest = start_item(call, scope, &node_uuid, tx, run_params, role, crate::runtime::now_ms()).await?;
    let state =
        latest.items.iter().find(|row| row.node_uuid.as_deref() == Some(node_uuid.as_str())).map(|row| row.state);
    if state != Some(BatchItemState::Failed) {
        guard.disarm();
    }
    Ok(())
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
        if !active {
            return;
        }
        let result = crate::orchestration::run::DeterministicResult {
            ended: true,
            outcome: "failed".into(),
            exit_code: None,
            duration_ms: item.effective.timeout_ms,
            output_summary: None,
            failure_reason: Some("timeout".into()),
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
