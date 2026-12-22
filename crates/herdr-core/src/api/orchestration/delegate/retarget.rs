//! Retarget an existing idle subagent (`delegate --to`): reuse the same Agent,
//! worktree, branch and terminal session, and bind a new Node attempt with its
//! own acceptance commands and verification flow.

use super::*;
use crate::orchestration::core_sm::{
    AgentRow, AgentState, NodeEvent, NodeRow, NodeState, NodeTransitionContext, QueueReservation,
};
use crate::orchestration::retarget as decision;
use crate::orchestration::roles::WorkRole;
use crate::orchestration::run::{ClaimSnapshot, Run};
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
}

async fn rollback_retarget(core: &Core, plan: &RetargetPlan) -> Result<(), RpcError> {
    {
        let mut st = core.lock();
        st.orchestration.core.state_mut().nodes.remove(&plan.node_uuid);
        st.orchestration.core.state_mut().runs.remove(&plan.run_uuid);
        st.orchestration.runs.runs.remove(&(plan.run_uuid.clone(), plan.attempt));
        match &plan.previous_agent {
            Some(agent) => {
                st.orchestration.core.state_mut().agents.insert(plan.agent_uuid.clone(), agent.clone());
            }
            None => {
                st.orchestration.core.state_mut().agents.remove(&plan.agent_uuid);
            }
        }
        st.orchestration.runs.mark_dirty();
        st.orchestration.save_dirty();
    }
    let lease_restore = decision::restore_lease_credential(
        &plan.state_dir,
        &plan.agent_uuid,
        plan.previous_lease.as_deref(),
    );
    let saved = save(core).await;
    match (lease_restore, saved) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) => Err(error),
        (Ok(()), Err(error)) => Err(error),
        (Err(lease_error), Err(save_error)) => Err(RpcError {
            code: lease_error.code,
            kind: lease_error.kind,
            message: format!(
                "{}; rollback save also failed: {}",
                lease_error.message, save_error.message
            ),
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

pub(in crate::api) async fn run_retarget(
    core: Ctx<'_>,
    p: DelegateParams,
    parsed: ParsedMode,
    requested_role: Option<WorkRole>,
    caller_role: Option<Role>,
    caller_work_role: Option<WorkRole>,
) -> Result<DelegateResult, RpcError> {
    let to = p.to.clone().unwrap_or_default();
    let prompt = p.prompt.clone().unwrap_or_default();
    let (record_task, claim) = match &parsed {
        ParsedMode::OpenSpec { change, leaf_id } => {
            let claim = if p.whole_repo {
                Some(ClaimSnapshot::whole_repository(Vec::new(), p.resources.clone()))
            } else {
                p.files.as_ref().map(|files| ClaimSnapshot {
                    scope: crate::orchestration::run::ClaimScope::Proven,
                    files: files.clone(),
                    resources: p.resources.clone(),
                    position: None,
                })
            };
            (crate::orchestration::run::TaskRef::openspec(change, leaf_id), claim)
        }
        ParsedMode::Direct { task_id, title, claim } => {
            (crate::orchestration::run::TaskRef::direct(task_id, title.clone()), Some(claim.clone()))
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
            "run `torcho doctor` to inspect startup errors or clear the recovery barrier",
        ));
    }
    let checkout = PathBuf::from(&p.checkout);
    let common = crate::orchestration::git::common_dir(&checkout).await?;
    let checkout_common = crate::orchestration::workspace::canonical_or_self(&common);
    let now = now_ms();
    let plan = {
        let mut st = core.lock();
        if let Some(error) = st.orchestration.core_error() {
            return Err(error.clone());
        }
        let agent_uuid = crate::api::orchestration::handles::resolve_agent(&st.orchestration.core, &to)?;
        let (
            agent,
            workspace,
            lease_holder,
            other_holders,
            repo_matches,
            conflicting,
            previous_work_role,
            other_attempt,
        ) = {
            let state = st.orchestration.core.state();
            let Some(agent) = state.agents.get(&agent_uuid).cloned() else {
                return Err(not_found("agent", &agent_uuid));
            };
            let agent_worktree = agent.worktree_uuid.clone();
            let workspace = agent_worktree
                .as_deref()
                .and_then(|id| st.orchestration.workspaces.workspaces.get(id).cloned());
            let lease_holder = agent_worktree.as_deref().and_then(|id| state.worktree_bindings.get(id)).cloned();
            let other_holders: Vec<String> = state
                .agents
                .values()
                .filter(|other| {
                    other.agent_uuid != agent_uuid && agent_worktree.is_some() && other.worktree_uuid == agent_worktree
                })
                .map(|other| other.agent_uuid.clone())
                .collect();
            let repo_matches = workspace.as_ref().is_some_and(|ws| {
                crate::orchestration::workspace::canonical_or_self(Path::new(&ws.common_dir)) == checkout_common
            });
            let conflicting: Vec<String> = st
                .orchestration
                .runs
                .runs
                .values()
                .filter(|run| !run.state.is_terminal() && run.agent_uuid != agent_uuid)
                .filter(|run| {
                    (agent_worktree.is_some() && run.workspace_id == agent_worktree)
                        || match (&run.claim, &claim) {
                            (Some(active), Some(task)) => {
                                decision::claims_overlap(&active.files, &task.files)
                                    || active.resources.iter().any(|resource| task.resources.contains(resource))
                            }
                            _ => false,
                        }
                })
                .map(|run| run.run_id.clone())
                .collect();
            let previous = st
                .orchestration
                .runs
                .runs
                .values()
                .filter(|run| run.agent_uuid == agent_uuid)
                .max_by_key(|run| run.attempt);
            let previous_work_role =
                previous.and_then(|run| run.work_role.as_deref()).and_then(|word| WorkRole::parse(word).ok());
            let other_attempt = previous.map(|run| run.attempt).unwrap_or(0) + 1;
            (
                agent,
                workspace,
                lease_holder,
                other_holders,
                repo_matches,
                conflicting,
                previous_work_role,
                other_attempt,
            )
        };
        let facts = decision::RetargetFacts {
            agent_uuid: &agent_uuid,
            agent_state: agent.state,
            worktree_uuid: agent.worktree_uuid.as_deref(),
            lease_holder: lease_holder.as_deref(),
            other_holders: &other_holders,
            repo_matches,
            conflicting_agents: &conflicting,
        };
        let target = decision::decide_retarget(&facts)?;
        let Some(workspace) = workspace else {
            return Err(RpcError::new(
                decision::KIND_PRECONDITION,
                format!("agent {agent_uuid} has no bound worktree"),
                "delegate a new run for this agent instead of retargeting it",
            ));
        };
        if let Some(queued) = agent.node_queue.first() {
            return Err(RpcError::new(
                decision::KIND_PRECONDITION,
                format!("agent {agent_uuid} still has queued node {}", queued.node_uuid),
                "wait until the agent has no queued nodes before retargeting it",
            ));
        }
        let work_role = requested_role.or(previous_work_role).unwrap_or(WorkRole::Executor);
        let roots = crate::orchestration::role_config::Roots::from_env(&checkout);
        let profile = crate::orchestration::role_config::resolve(work_role, &roots)?;
        let role_source = if requested_role.is_some() { "explicit --role" } else { "the inherited work role" };
        if let Some(role) = caller_role {
            if let DelegationVerdict::Denied { key } = delegation_verdict(role, caller_work_role, work_role) {
                return Err(delegation_denied_refusal(key, work_role, role_source));
            }
            if profile.permission.rank() > role.rank() {
                return Err(delegation_permission_refusal(
                    role,
                    caller_work_role,
                    work_role,
                    profile.permission,
                    role_source,
                ));
            }
        }
        let Some(address) = agent.terminal_address.clone() else {
            return Err(RpcError::new(
                decision::KIND_PRECONDITION,
                format!("agent {agent_uuid} has no bound terminal session to reuse"),
                "delegate a new run instead of retargeting an agent without a terminal",
            ));
        };
        let (terminal_id, bound_pid, bound_started_ms) = crate::terminals::parse_id(&address)
            .and_then(|id| {
                st.reg
                    .terminals
                    .get(&id)
                    .filter(|terminal| terminal.is_live())
                    .map(|terminal| (id, terminal.pid, Some(terminal.created_ms)))
            })
            .ok_or_else(|| {
                RpcError::new(
                    decision::KIND_PRECONDITION,
                    format!("agent {agent_uuid} terminal {address} is not live, so its session cannot be reused"),
                    "resume or delegate a new run instead of retargeting a stopped session",
                )
            })?;
        let node_uuid = crate::platform::random_hex();
        let run_uuid = crate::platform::random_hex();
        let node_handle = st.orchestration.core.allocate_node_handle();
        let admission_id = format!("retarget:{node_uuid}");
        let (token, digest) = crate::orchestration::identity::mint_capability();
        let token_hex: String = token.iter().map(|byte| format!("{byte:02x}")).collect();
        let next_generation = st
            .orchestration
            .runs
            .runs
            .values()
            .filter_map(|run| run.capability_generation)
            .max()
            .unwrap_or(0)
            + 1;
        let task = record_task.clone();
        let mut record = Run {
            run_id: run_uuid.clone(),
            node_uuid: node_uuid.clone(),
            agent_uuid: agent_uuid.clone(),
            attempt: other_attempt,
            state: NodeState::Pending,
            wait: None,
            park_cause: None,
            reclaim_policy: crate::orchestration::run::ReclaimPolicy::WhenDone,
            survival: crate::orchestration::run::Survival::EphemeralParent,
            role: "worker".into(),
            work_role: None,
            task,
            acceptance: p.accept.clone(),
            machine: None,
            terminal: Some(address.clone()),
            workspace_id: Some(target.worktree_uuid.clone()),
            repo_id: Some(workspace.repo_id.clone()),
            claim: claim.clone(),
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
            outcome: None,
            rounds: Vec::new(),
            chain: None,
            created_ms: now,
            updated_ms: now,
            history: Vec::new(),
        };
        crate::orchestration::roles::apply_admission_role(&mut record, work_role, profile.permission)?;
        crate::orchestration::run::policy::apply_admission_policy(&mut record, None, None)?;
        // Deliver the new capability generation through the private lease file
        // before any Node or Run state is written; a failure here fails closed
        // with no side effects, and every later failure restores the previous
        // lease atomically.
        let lease_path = decision::lease_path_for(&core.paths.state, &agent_uuid).ok_or_else(|| {
            RpcError::new(
                decision::KIND_PRECONDITION,
                format!("agent {agent_uuid} is not a safe lease credential identifier"),
                "retarget fails closed unless the lease credential can be stored safely",
            )
        })?;
        let previous_lease = std::fs::read(&lease_path).ok();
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
            let rollback = decision::restore_lease_credential(
                &core.paths.state,
                &agent_uuid,
                previous_lease.as_deref(),
            );
            return Err(with_rollback_error(error, rollback));
        }
        let inserted = (|| -> Result<(), RpcError> {
            st.orchestration.core.insert_node(NodeRow {
                node_uuid: node_uuid.clone(),
                handle: node_handle.clone(),
                revision: 0,
                state: NodeState::Pending,
                attempt: other_attempt,
                queue_reservation: Some(QueueReservation {
                    agent_uuid: agent_uuid.clone(),
                    admission_id: admission_id.clone(),
                }),
                wait: None,
                code_writers: if work_role.writes_code() {
                    BTreeSet::from([agent_uuid.clone()])
                } else {
                    BTreeSet::new()
                },
                deterministic_receipt: None,
                decision_cursor: None,
            })?;
            st.orchestration.core.put_run(record.clone())?;
            st.orchestration.runs.put(record)?;
            Ok(())
        })();
        if let Err(error) = inserted {
            st.orchestration.core.state_mut().nodes.remove(&node_uuid);
            st.orchestration.core.state_mut().runs.remove(&run_uuid);
            st.orchestration.runs.runs.remove(&(run_uuid.clone(), other_attempt));
            st.orchestration.runs.mark_dirty();
            st.orchestration.save_dirty();
            let rollback = decision::restore_lease_credential(
                &core.paths.state,
                &agent_uuid,
                previous_lease.as_deref(),
            );
            return Err(with_rollback_error(error, rollback));
        }
        st.orchestration.save_dirty();
        RetargetPlan {
            run_uuid,
            state_dir: core.paths.state.clone(),
            previous_lease,
            previous_agent: st.orchestration.core.state().agents.get(&agent_uuid).cloned(),
            agent_uuid,
            agent_handle: agent.handle,
            node_uuid,
            node_handle,
            worktree_uuid: target.worktree_uuid,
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
                &mut st.orchestration.runs,
                &plan.run_uuid,
                plan.attempt,
                NodeEvent::DependenciesSatisfied,
                &observed,
            )?;
            crate::orchestration::run::transition::apply(
                &mut st.orchestration.runs,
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
            st.orchestration.runs.mark_dirty();
            st.orchestration.save_dirty();
            Err(error)
        } else {
            if let Some(node) = st.orchestration.core.state_mut().nodes.get_mut(&plan.node_uuid) {
                node.state = NodeState::Active;
                node.revision = node.revision.saturating_add(1);
            }
            if let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(&plan.agent_uuid) {
                agent.state = AgentState::Active;
                agent.revision = agent.revision.saturating_add(1);
            }
            st.orchestration.runs.mark_dirty();
            st.orchestration.save_dirty();
            Ok(())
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
            .runs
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
