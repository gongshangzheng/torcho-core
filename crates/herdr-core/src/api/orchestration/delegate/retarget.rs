//! Retarget an existing idle subagent (`delegate --to`): reuse the same Agent,
//! worktree, branch and terminal session, and bind a new Node attempt with its
//! own acceptance commands and verification flow.

use super::*;
use crate::orchestration::core_sm::{AgentRow, NodeEvent, NodeRow, NodeState, NodeTransitionContext, QueueReservation};
use crate::orchestration::retarget as decision;
use crate::orchestration::roles::WorkRole;
use crate::orchestration::run::{ClaimSnapshot, Run};
use crate::orchestration::types::WorkspaceRecord;
use std::collections::BTreeSet;

struct RetargetPlan {
    run_uuid: String,
    agent_uuid: String,
    agent_handle: String,
    node_uuid: String,
    node_handle: String,
    worktree_uuid: String,
    address: String,
    terminal_id: u32,
    attempt: u32,
    state_dir: PathBuf,
    previous_lease: Option<Vec<u8>>,
    previous_agent: Option<AgentRow>,
    previous_verifier_assignments: crate::orchestration::verifier_assignment::VerifierAssignments,
}

fn reusable_verifier_sandbox(
    agent: &AgentRow,
    agent_handle: Option<&str>,
    workspace: &WorkspaceRecord,
    change: Option<&str>,
) -> bool {
    use crate::orchestration::sandbox::{EnforcementState, SandboxMode};
    let EnforcementState::Enforced { plan: Some(plan), .. } = &agent.sandbox_state else {
        return false;
    };
    if plan.effective_mode != SandboxMode::ReadOnly || plan.git_commit_enabled || plan.allow_outbound_network {
        return false;
    }
    let Some(paths) = &plan.paths else {
        return false;
    };
    let Ok(workspace_dir) = crate::orchestration::workspace::canonicalize_with_ancestor(Path::new(&workspace.path))
    else {
        return false;
    };
    if paths.workspace_dir != workspace_dir {
        return false;
    }
    let personal = change
        .zip(agent_handle)
        .and_then(|(change, handle)| crate::orchestration::session_root::personal_work_dir(Some(change), handle).ok())
        .and_then(|relative| {
            crate::orchestration::workspace::canonicalize_with_ancestor(&workspace_dir.join(relative)).ok()
        });
    plan.allow_write.iter().all(|path| {
        path == Path::new("/dev/null") || path == &paths.sandbox_tmpdir || personal.as_deref() == Some(path.as_path())
    })
}

async fn rollback_retarget(core: &Core, plan: &RetargetPlan) -> Result<(), RpcError> {
    {
        let mut st = core.lock();
        st.orchestration.core.state_mut().nodes.remove(&plan.node_uuid);
        st.orchestration.core.state_mut().runs.remove(&plan.run_uuid);
        st.orchestration.core.retire_run_handle(&plan.run_uuid);
        st.orchestration.core.state_mut().verifier_assignments = plan.previous_verifier_assignments.clone();
        match &plan.previous_agent {
            Some(agent) => {
                st.orchestration.core.state_mut().agents.insert(plan.agent_uuid.clone(), agent.clone());
            }
            None => {
                st.orchestration.core.state_mut().agents.remove(&plan.agent_uuid);
            }
        }
        st.orchestration.save_dirty();
    }
    let lease_restore =
        decision::restore_lease_credential(&plan.state_dir, &plan.agent_uuid, plan.previous_lease.as_deref());
    let saved = save(core).await;
    match (lease_restore, saved) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(error)) => Err(error),
        (Err(lease_error), Err(save_error)) => Err(RpcError {
            code: lease_error.code,
            kind: lease_error.kind,
            message: format!("{}; rollback save also failed: {}", lease_error.message, save_error.message),
            hint: lease_error.hint,
        }),
    }
}

fn with_rollback_error(error: RpcError, rollback: Result<(), RpcError>) -> RpcError {
    match rollback {
        Ok(()) => error,
        Err(rollback_error) => RpcError {
            code: error.code,
            kind: error.kind,
            message: format!("{}; rollback also failed: {}", error.message, rollback_error.message),
            hint: error.hint,
        },
    }
}

pub(in crate::api::orchestration) async fn task_leaf(
    checkout: &Path,
    change: &str,
    selector: &str,
) -> Result<graph::Leaf, RpcError> {
    let leaves = graph::read_async_cached(&graph::Target { checkout, change }).await?;
    resolve_leaf(&leaves, selector, change)
}

pub(in crate::api::orchestration) fn check_write_scope(
    authority: &crate::orchestration::authority::AuthorityStore,
    agent_uuid: &str,
    claim: &ClaimSnapshot,
) -> Result<(), RpcError> {
    use crate::orchestration::authority::{Principal, WriteScope, write_scope};
    let snapshot = authority.snapshot_for(&Principal::Agent(agent_uuid.to_string()), now_ms());
    let scope = write_scope(&snapshot);
    if scope != WriteScope::Empty || !snapshot.active_grant_ids.is_empty() {
        crate::orchestration::dispatch_scope::write_scope_covers(&scope, claim).map_err(|violation| {
            RpcError::new(violation.kind(), violation.to_string(), "choose a task within the existing write scope")
        })?;
    }
    Ok(())
}

fn check_role(
    roots: &crate::orchestration::role_config::Roots,
    work_role: WorkRole,
    caller_role: Option<Role>,
    caller_work_role: Option<WorkRole>,
    source: &str,
) -> Result<Role, RpcError> {
    let permission = crate::orchestration::role_config::resolve(work_role, roots)?.permission;
    if let Some(role) = caller_role {
        if let DelegationVerdict::Denied { key } = delegation_verdict(role, caller_work_role, work_role) {
            return Err(delegation_denied_refusal(key, work_role, source));
        }
        if permission.rank() > role.rank() {
            return Err(delegation_permission_refusal(role, caller_work_role, work_role, permission, source));
        }
    }
    Ok(permission)
}

pub(in crate::api::orchestration) fn admit(
    st: &crate::runtime::State,
    agent: &AgentRow,
    workspace: &WorkspaceRecord,
    checkout_common: &Path,
    claim: &ClaimSnapshot,
    dirty: &[String],
    independent_acceptance: bool,
) -> Result<u32, RpcError> {
    use crate::orchestration::occupancy::{AuthoritativeVerdict, evaluate_authoritative_occupancy};
    let table = &st.orchestration.workspaces;
    table.ensure_readable()?;
    table.ensure_receipts_readable()?;
    let workspace_id = &workspace.workspace_id;
    let state = st.orchestration.core.state();
    let mut occupancy =
        crate::api::orchestration::workspace::authoritative_facts(st, workspace_id, workspace.generation);
    occupancy.agent_bindings.retain(|holder| holder.agent_uuid != agent.agent_uuid);
    let receipt = table.receipt_for(workspace_id).filter(|receipt| {
        receipt
            .exclusive_holder
            .as_ref()
            .is_none_or(|holder| holder.agent_uuid != agent.agent_uuid || holder.generation != workspace.generation)
    });
    let mut other_holders: BTreeSet<String> = occupancy
        .agent_bindings
        .iter()
        .map(|holder| holder.agent_uuid.clone())
        .filter(|holder| holder != &agent.agent_uuid)
        .collect();
    other_holders
        .extend(state.worktree_bindings.get(workspace_id).filter(|holder| *holder != &agent.agent_uuid).cloned());
    other_holders.extend(
        receipt
            .and_then(|receipt| receipt.exclusive_holder.as_ref())
            .map(|holder| holder.agent_uuid.clone())
            .filter(|holder| holder != &agent.agent_uuid),
    );
    let other_holders: Vec<String> = other_holders.into_iter().collect();
    let conflicting: Vec<_> = st
        .orchestration
        .core
        .runs()
        .values()
        .filter(|run| {
            !st.orchestration.core.run_state(run).is_terminal()
                && (run.agent_uuid == agent.agent_uuid
                    || run.workspace_id.as_ref() == Some(workspace_id)
                    || (run.repo_id.as_ref() == Some(&workspace.repo_id)
                        && run.claim.as_ref().is_some_and(|active| decision::claims_conflict(active, claim))))
        })
        .map(|run| run.run_id.clone())
        .collect();
    decision::decide_retarget(&decision::RetargetFacts {
        agent_uuid: &agent.agent_uuid,
        agent_state: agent.state,
        worktree_uuid: agent.worktree_uuid.as_deref(),
        lease_holder: state.worktree_bindings.get(workspace_id).map(String::as_str),
        other_holders: &other_holders,
        repo_matches: crate::orchestration::workspace::canonical_or_self(Path::new(&workspace.common_dir))
            == crate::orchestration::workspace::canonical_or_self(checkout_common),
        conflicting_agents: &conflicting,
        worktree_occupied: table.reserving_workspaces.contains(workspace_id)
            || table.removing_workspaces.contains(workspace_id)
            || evaluate_authoritative_occupancy(workspace, receipt, &occupancy) != AuthoritativeVerdict::Clear,
        worktree_dirty: dirty,
        independent_acceptance,
    })?;
    if !agent.node_queue.is_empty() {
        return Err(RpcError::new(
            decision::KIND_PRECONDITION,
            format!("agent {} still has queued nodes", agent.agent_uuid),
            "wait until the agent has no queued nodes before retargeting it",
        ));
    }
    agent
        .terminal_address
        .as_deref()
        .and_then(crate::terminals::parse_id)
        .filter(|id| st.reg.terminals.get(id).is_some_and(|terminal| terminal.is_live()))
        .ok_or_else(|| {
            RpcError::new(
                decision::KIND_PRECONDITION,
                format!("agent {} has no live terminal to reuse", agent.agent_uuid),
                "resume or delegate a new run instead of retargeting a stopped session",
            )
        })
}

pub(in crate::api::orchestration) async fn worktree_dirty(
    workspace: &WorkspaceRecord,
) -> Result<Vec<String>, RpcError> {
    let path = Path::new(&workspace.path);
    let branch = crate::orchestration::git::run_git(path, &["symbolic-ref", "--quiet", "HEAD"]).await?;
    if branch.trim_end() != format!("refs/heads/{}", workspace.branch)
        || crate::orchestration::workspace::canonical_or_self(&crate::orchestration::git::common_dir(path).await?)
            != crate::orchestration::workspace::canonical_or_self(Path::new(&workspace.common_dir))
    {
        return Err(RpcError::new(
            crate::orchestration::workspace::KIND_MISMATCH,
            format!("workspace {} no longer matches its registered repository and branch", workspace.workspace_id),
            "restore the registered checkout before reusing it",
        ));
    }
    crate::orchestration::verify_state::worktree_dirty_async(&workspace.path).await
}

pub(super) async fn run_retarget(
    core: Ctx<'_>,
    p: DelegateParams,
    parsed: ParsedMode,
    requested_role: Option<WorkRole>,
    caller_role: Option<Role>,
    caller_work_role: Option<WorkRole>,
) -> Result<DelegateResult, RpcError> {
    let to = p.to.clone().unwrap_or_default();
    let prompt = p.prompt.clone().unwrap_or_default();
    let checkout = PathBuf::from(&p.checkout);
    let (record_task, claim) = match &parsed {
        ParsedMode::OpenSpec { change, leaf_id } => {
            let leaf = task_leaf(&checkout, change, leaf_id).await?;
            (
                crate::orchestration::run::TaskRef::openspec(change, &leaf.id),
                ClaimSnapshot::from_graph(&graph::Claim::of(&leaf)),
            )
        }
        ParsedMode::Direct { task_id, title, claim } => {
            (crate::orchestration::run::TaskRef::direct(task_id, title.clone()), claim.clone())
        }
        ParsedMode::Chain { .. } => {
            return Err(RpcError::invalid_params("--to retargets one leaf or direct task, not a chain"));
        }
    };
    if !core.startup_reconciled() {
        let detail = core.lock().orchestration.startup_error().map(|e| format!(": {e}")).unwrap_or_default();
        return Err(RpcError::new(
            crate::orchestration::admission::KIND_STARTUP,
            format!("the startup reconcile of run records has not run, so retarget{detail}"),
            "run `torcho doctor` to inspect startup errors, then `torcho recover barrier clear --reason <reason>`",
        ));
    }
    let checkout_common = crate::orchestration::git::common_dir(&checkout).await?;
    let (agent_uuid, workspace, caller_agent) = {
        let st = core.lock();
        let agent_uuid = crate::api::orchestration::handles::resolve_agent(&st.reg, &st.orchestration.core, &to)?;
        let agent = &st.orchestration.core.state().agents[&agent_uuid];
        let workspace =
            agent.worktree_uuid.as_ref().and_then(|id| st.orchestration.workspaces.workspaces.get(id)).ok_or_else(
                || {
                    RpcError::new(
                        decision::KIND_PRECONDITION,
                        format!("agent {agent_uuid} has no bound worktree"),
                        "delegate a new run instead",
                    )
                },
            )?;
        admit(&st, agent, workspace, &checkout_common, &claim, &[], p.independent_acceptance)?;
        let caller_agent =
            invoking_run(&st, p.run_capability.as_deref(), p.run_generation).map(|run| run.agent_uuid.clone());
        (agent_uuid, workspace.clone(), caller_agent)
    };
    let authority = load_authority_store(&orch_dir(core))?;
    if let Some(caller_agent) = caller_agent {
        check_write_scope(&authority, &caller_agent, &claim)?;
    }
    check_write_scope(&authority, &agent_uuid, &claim)?;
    let dirty = worktree_dirty(&workspace).await?;
    let now = now_ms();
    let plan = {
        let mut st = core.lock();
        if let Some(error) = st.orchestration.core_error() {
            return Err(error.clone());
        }
        let agent = st
            .orchestration
            .core
            .state()
            .agents
            .get(&agent_uuid)
            .cloned()
            .ok_or_else(|| not_found("agent", &agent_uuid))?;
        if agent.worktree_uuid.as_ref() != Some(&workspace.workspace_id)
            || st.orchestration.workspaces.workspaces.get(&workspace.workspace_id).map(|record| record.generation)
                != Some(workspace.generation)
        {
            return Err(RpcError::new(
                decision::KIND_PRECONDITION,
                format!("agent {agent_uuid} workspace binding changed during retarget"),
                "retry after the workspace binding settles",
            ));
        }
        let terminal_id = admit(&st, &agent, &workspace, &checkout_common, &claim, &dirty, p.independent_acceptance)?;
        let previous =
            st.orchestration.core.runs().values().filter(|run| run.agent_uuid == agent_uuid).max_by_key(|run| run.attempt);
        let previous_ref = previous.map(|run| (run.node_uuid.clone(), run.task.key()));
        let previous_work_role = previous.and_then(|run| run.work_role.as_deref()).map(WorkRole::parse).transpose()?;
        let other_attempt = previous.map_or(1, |run| run.attempt + 1);
        let work_role = requested_role.or(previous_work_role).unwrap_or(WorkRole::Executor);
        if p.verifier_binding.is_some() && work_role != WorkRole::Verifier {
            return Err(RpcError::invalid_params("verifier_binding requires the verifier work role"));
        }
        if work_role == WorkRole::Verifier && !crate::platform::sandbox::is_supported() {
            return Err(crate::orchestration::sandbox::sandbox_unsupported_platform(format!(
                "{} does not support an enforced verifier sandbox",
                crate::platform::sandbox::backend_name()
            )));
        }
        let roots = crate::orchestration::role_config::Roots::from_env(&checkout);
        let role_source = if requested_role.is_some() { "explicit --role" } else { "the inherited work role" };
        let permission = check_role(&roots, work_role, caller_role, caller_work_role, role_source)?;
        let bound_change = (record_task.source == crate::orchestration::run::TaskSource::OpenSpec)
            .then_some(record_task.change.as_str())
            .filter(|change| !change.is_empty());
        let agent_handle = crate::api::orchestration::handles::bound_agent_label(&st.reg.terminals, &agent);
        if work_role == WorkRole::Verifier
            && !reusable_verifier_sandbox(&agent, agent_handle.as_deref(), &workspace, bound_change)
        {
            return Err(RpcError::new(
                crate::orchestration::sandbox::KIND_SANDBOX_UNAVAILABLE,
                format!("agent {agent_uuid} has no proven enforced read-only sandbox to reuse for verification"),
                "dispatch a fresh verifier Agent instead of retargeting a wider-permission terminal",
            ));
        }
        let terminal = &st.reg.terminals[&terminal_id];
        let (address, bound_pid, bound_started_ms) =
            (terminal.address.clone(), terminal.pid, Some(terminal.created_ms));
        let node_uuid = crate::platform::random_hex();
        let run_uuid = crate::platform::random_hex();
        let node_handle = st.orchestration.core.allocate_node_handle();
        let admission_id = format!("retarget:{node_uuid}");
        let (token, digest) = crate::orchestration::identity::mint_capability();
        let token_hex: String = token.iter().map(|byte| format!("{byte:02x}")).collect();
        let next_generation =
            st.orchestration.core.runs().values().filter_map(|run| run.capability_generation).max().unwrap_or(0) + 1;
        let task = record_task.clone();
        let mut record = Run {
            run_id: run_uuid.clone(),
            node_uuid: node_uuid.clone(),
            agent_uuid: agent_uuid.clone(),
            attempt: other_attempt,
            revision: 0,
            reclaim_policy: crate::orchestration::run::ReclaimPolicy::WhenDone,
            survival: crate::orchestration::run::Survival::EphemeralParent,
            role: "worker".into(),
            work_role: None,
            task,
            acceptance: p.accept.clone(),
            acceptance_record: None,
            retained_attempts: Vec::new(),
            settlement: None,
            machine: None,
            terminal: Some(address.clone()),
            workspace_id: Some(workspace.workspace_id.clone()),
            repo_id: Some(workspace.repo_id.clone()),
            claim: Some(claim),
            handover_claim_change: None,
            capability_digest: Some(digest.clone()),
            capability_generation: Some(next_generation),
            bound_pid,
            bound_started_ms,
            parent_terminal: p.caller.clone(),
            parent_exited_ms: None,
            handover: None,
            evidence: Default::default(),
            verify: None,
            report: Default::default(),
            last_exit: Default::default(),
            stop_evidence: None,
            outcome: None,
            rounds: Vec::new(),
            chain: None,
            created_ms: now,
            updated_ms: now,
            history: Vec::new(),
        };
        crate::orchestration::roles::apply_admission_role(
            &mut record,
            NodeState::Pending,
            work_role,
            permission,
        )?;
        crate::orchestration::run::policy::apply_admission_policy(&mut record, NodeState::Pending, None, None)?;
        // Deliver the new capability generation through the private lease file
        // before any Node or Run state is written; a failure here fails closed
        // with no side effects, and every later failure restores the previous
        // lease atomically.
        let previous_lease = decision::read_lease_credential_bytes(&core.paths.state, &agent_uuid)?;
        let delivered = decision::write_lease_credential(
            &core.paths.state,
            &decision::LeaseCredential {
                agent_uuid: agent_uuid.clone(),
                attempt: other_attempt,
                generation: next_generation,
                token: token_hex,
                capability_digest: digest,
            },
        );
        if let Err(error) = delivered {
            // A failure after the rename (for example the directory fsync) has
            // already replaced the target; restore the prior bytes atomically.
            let rollback =
                decision::restore_lease_credential(&core.paths.state, &agent_uuid, previous_lease.as_deref());
            return Err(with_rollback_error(error, rollback));
        }
        let previous_verifier_assignments = st.orchestration.core.verifier_assignments().clone();
        let inserted = (|| -> Result<(), RpcError> {
            let node_kind = if work_role == WorkRole::Verifier {
                crate::orchestration::core_sm::NodeKind::Verify
            } else {
                crate::orchestration::core_sm::NodeKind::Task
            };
            let fallback = if !record.task.change.is_empty() && !record.task.leaf.is_empty() {
                format!("{}:{}", record.task.change, record.task.leaf)
            } else if !record.task.leaf.is_empty() {
                record.task.leaf.clone()
            } else {
                work_role.name().to_string()
            };
            let (title, summary) = crate::orchestration::core_sm::normalize_node_metadata(
                node_kind,
                record.task.title.as_deref(),
                None,
                &fallback,
                record.task.title.as_deref().unwrap_or(&fallback),
            )?;
            st.orchestration.core.insert_node(NodeRow {
                node_uuid: node_uuid.clone(),
                handle: node_handle.clone(),
                node_kind,
                title,
                summary,
                revision: 0,
                state: NodeState::Pending,
                attempt: other_attempt,
                queue_reservation: Some(QueueReservation {
                    agent_uuid: agent_uuid.clone(),
                    admission_id: admission_id.clone(),
                }),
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
            let record_task_key = record.task.key();
            st.orchestration.core.put_run(record)?;
            if work_role == WorkRole::Verifier
                && let Some(binding) = p.verifier_binding.as_ref()
            {
                let verifier_handle = agent_handle.as_deref().ok_or_else(|| {
                    RpcError::new(
                        decision::KIND_PRECONDITION,
                        format!("agent {agent_uuid} has no bound child terminal label"),
                        "bind a child terminal label before retargeting this verifier",
                    )
                })?;
                let staged = crate::orchestration::verifier_assignment::stage_for_runs(
                    &st.orchestration.core,
                    binding,
                    &run_uuid,
                    &node_uuid,
                    &agent_uuid,
                    verifier_handle,
                )?;
                let assignment = staged.into_assignment(now)?;
                if let Some(prior) = binding.replace_verify_run_id.as_deref() {
                    st.orchestration.core.replace_verifier_assignment(assignment, prior, now)?;
                } else {
                    st.orchestration.core.bind_verifier_assignment(assignment)?;
                }
            }
            st.orchestration.core.append_spawned_for_caller(
                p.caller.as_deref(),
                &node_uuid,
                &format!("retarget:{node_uuid}"),
            )?;
            if let Some((prev_node_uuid, prev_task_key)) = &previous_ref
                && prev_node_uuid != &node_uuid
                && *prev_task_key == record_task_key
                && let Some(prev_state) = st.orchestration.core.state().nodes.get(prev_node_uuid).map(|n| n.state)
            {
                if node_kind == crate::orchestration::core_sm::NodeKind::Verify {
                    st.orchestration.core.append_typed_edge(
                        crate::orchestration::core_sm::RuntimeEdgeKind::Verifies,
                        &node_uuid,
                        prev_node_uuid,
                        &format!("retarget:{node_uuid}:verifies"),
                    )?;
                } else if matches!(prev_state, NodeState::Failed | NodeState::Cancelled) {
                    st.orchestration.core.append_typed_edge(
                        crate::orchestration::core_sm::RuntimeEdgeKind::RetryOf,
                        &node_uuid,
                        prev_node_uuid,
                        &format!("retarget:{node_uuid}:retry"),
                    )?;
                } else if prev_state.is_terminal() {
                    st.orchestration.core.append_typed_edge(
                        crate::orchestration::core_sm::RuntimeEdgeKind::Supersedes,
                        &node_uuid,
                        prev_node_uuid,
                        &format!("retarget:{node_uuid}:supersedes"),
                    )?;
                }
            }
            Ok(())
        })();
        if let Err(error) = inserted {
            st.orchestration.core.state_mut().nodes.remove(&node_uuid);
            st.orchestration.core.state_mut().runs.remove(&run_uuid);
            st.orchestration.core.retire_run_handle(&run_uuid);
            st.orchestration.core.state_mut().verifier_assignments = previous_verifier_assignments.clone();
            st.orchestration
                .core
                .state_mut()
                .edges
                .retain(|edge| edge.from_node_uuid != node_uuid && edge.to_node_uuid != node_uuid);
            st.orchestration.save_dirty();
            let rollback =
                decision::restore_lease_credential(&core.paths.state, &agent_uuid, previous_lease.as_deref());
            return Err(with_rollback_error(error, rollback));
        }
        st.orchestration.save_dirty();
        RetargetPlan {
            run_uuid,
            state_dir: core.paths.state.clone(),
            previous_lease,
            previous_agent: st.orchestration.core.state().agents.get(&agent_uuid).cloned(),
            previous_verifier_assignments,
            agent_uuid,
            agent_handle: agent_handle.unwrap_or_default(),
            node_uuid,
            node_handle,
            worktree_uuid: workspace.workspace_id,
            address,
            terminal_id,
            attempt: other_attempt,
        }
    };
    if let Err(error) = core.flush_saved().await {
        let rollback = rollback_retarget(core, &plan).await;
        return Err(with_rollback_error(error, rollback));
    }

    let sent = crate::api::terminal_io::send(
        core,
        plan.terminal_id,
        crate::api::types::SendParams {
            terminal: crate::terminals::address(plan.terminal_id),
            text: prompt,
            force: false,
            only_if: None,
            wait: false,
            timeout: None,
            caller: p.caller.clone(),
        },
        std::time::Duration::from_secs(30),
        None,
    )
    .await;
    if let Err(error) = sent {
        let rollback = rollback_retarget(core, &plan).await;
        return Err(with_rollback_error(error, rollback));
    }
    let activated = {
        let mut st = core.lock();
        let observed = crate::orchestration::run::transition::Observed { now_ms: now_ms(), ..Default::default() };
        let transitions = (|| -> Result<(), RpcError> {
            crate::orchestration::run::transition::apply(
                &mut st.orchestration.core,
                &plan.run_uuid,
                plan.attempt,
                NodeEvent::DependenciesSatisfied,
                &observed,
            )?;
            crate::orchestration::run::transition::apply(
                &mut st.orchestration.core,
                &plan.run_uuid,
                plan.attempt,
                NodeEvent::Activate,
                &crate::orchestration::run::transition::Observed {
                    now_ms: now_ms(),
                    ctx: NodeTransitionContext {
                        queue_head_matches: true,
                        queue_entry_token_matches: true,
                        agent_ready_or_idle: true,
                        queue_membership_count: 1,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )?;
            Ok(())
        })();
        if let Err(error) = transitions {
            st.orchestration.save_dirty();
            Err(error)
        } else {
            let agent_result = (|| -> Result<(), RpcError> {
                if let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(&plan.agent_uuid) {
                    let transition = crate::orchestration::core_sm::transition_agent(
                        agent.state,
                        crate::orchestration::core_sm::AgentEvent::DispatchStart,
                        &crate::orchestration::core_sm::AgentTransitionContext {
                            queue_entry_token_matches: true,
                            ..Default::default()
                        },
                    )?;
                    agent.state = transition.next_state;
                    agent.revision = agent.revision.saturating_add(1);
                }
                Ok(())
            })();
            st.orchestration.save_dirty();
            agent_result
        }
    };
    if let Err(error) = activated {
        let rollback = rollback_retarget(core, &plan).await;
        return Err(with_rollback_error(error, rollback));
    }
    if let Err(error) = save(core).await {
        let rollback = rollback_retarget(core, &plan).await;
        return Err(with_rollback_error(error, rollback));
    }
    let view = {
        let st = core.lock();
        let record = st
            .orchestration
            .core
            .get(&plan.run_uuid, plan.attempt)
            .cloned()
            .ok_or_else(|| crate::orchestration::run::transition::not_found(&plan.run_uuid, plan.attempt))?;
        run_view_in_state(Some(&st), &record)
    };
    Ok(DelegateResult {
        run: view,
        terminal: plan.address,
        workspace_id: plan.worktree_uuid,
        agent_handle: plan.agent_handle,
        node_handle: plan.node_handle,
    })
}
