use super::*;
use crate::api::run::RoleCarrier;
use crate::orchestration::core_sm::{AgentEvent, AgentTransitionContext, transition_agent};
use crate::orchestration::sandbox::{
    EnforcementState, SandboxMode, SandboxPlan, SandboxTransitionAction, decide_sandbox_transition,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SandboxTransitionOutcome {
    KeptRunning,
    DeferredToNextRestart { next_plan: SandboxPlan },
    Restarted { terminal_address: String },
    PausedFailedClosed { reason: String },
}

pub(super) fn persist_agent_sandbox(
    core: &Core,
    agent_uuid: &str,
    next_state: EnforcementState,
    terminal_address: Option<String>,
    mark_failed: bool,
) -> Result<(), RpcError> {
    let mut st = core.lock();
    let Some(expected_rev) = st.orchestration.core.state().agents.get(agent_uuid).map(|a| a.revision) else {
        return Err(not_found("agent", agent_uuid));
    };
    let _rev = st.orchestration.core.update_agent_sandbox_state(agent_uuid, expected_rev, next_state)?;
    if let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(agent_uuid) {
        if let Some(addr) = terminal_address {
            agent.terminal_address = Some(addr);
        }
        if mark_failed && !agent.state.is_terminal() {
            let ctx = AgentTransitionContext {
                queue_empty: agent.node_queue.is_empty(),
                queue_entry_token_matches: false,
                removing_head: false,
                worktree_exclusive_holder_matches: false,
                settle_live_allowed: false,
            };
            if let Ok(applied) = transition_agent(agent.state, AgentEvent::RuntimeFailed, &ctx) {
                agent.state = applied.next_state;
            }
        }
    }
    st.orchestration.save_core_state()
}

/// Applies an OS sandbox plan transition for an agent without widening live OS
/// privileges in place. Tightening stops the live terminal before restarting
/// under `next_plan`; missing or failed restarts persist `FailedClosed` and
/// pause the agent.
pub async fn execute_sandbox_transition(
    core: Ctx<'_>,
    agent_uuid: &str,
    terminal_id: Option<u32>,
    next_plan: &SandboxPlan,
    disabled_explicitly_allowed: bool,
    restart: Option<(RunParams, RoleCarrier)>,
) -> Result<SandboxTransitionOutcome, RpcError> {
    let current = {
        let st = core.lock();
        st.orchestration
            .core
            .state()
            .agents
            .get(agent_uuid)
            .map(|agent| agent.sandbox_state.clone())
            .ok_or_else(|| not_found("agent", agent_uuid))?
    };

    match decide_sandbox_transition(&current, next_plan, disabled_explicitly_allowed) {
        SandboxTransitionAction::KeepRunning => {
            if let EnforcementState::Enforced { backend, .. } = current {
                let refreshed = EnforcementState::Enforced {
                    backend,
                    max_revocation_epoch: next_plan.max_revocation_epoch,
                    active_grant_ids: next_plan.active_grant_ids.clone(),
                    plan: Some(next_plan.clone()),
                };
                persist_agent_sandbox(core, agent_uuid, refreshed, None, false)?;
            } else if next_plan.effective_mode == SandboxMode::Disabled {
                persist_agent_sandbox(core, agent_uuid, EnforcementState::Disabled, None, false)?;
            }
            Ok(SandboxTransitionOutcome::KeptRunning)
        }
        SandboxTransitionAction::DeferWidening { next_plan } => {
            // Keep the current EnforcementState intact so OS expansion is never reported before restart.
            Ok(SandboxTransitionOutcome::DeferredToNextRestart { next_plan })
        }
        SandboxTransitionAction::StopAndRestart { next_plan } => {
            if let Some(id) = terminal_id {
                core.kill(&[id]).await;
            }
            let Some((run_params, mut role)) = restart else {
                let reason = "sandbox tightening stopped the live terminal without a restart plan".to_string();
                persist_agent_sandbox(
                    core,
                    agent_uuid,
                    EnforcementState::FailedClosed { reason: reason.clone() },
                    None,
                    true,
                )?;
                return Ok(SandboxTransitionOutcome::PausedFailedClosed { reason });
            };
            role.sandbox_plan = Some(next_plan.clone());
            match crate::api::run::terminal_run_with_role(core, run_params, role).await {
                Ok(started) => {
                    let address = started.terminal.0.address;
                    let enforced = EnforcementState::Enforced {
                        backend: crate::platform::sandbox::backend_name().into(),
                        max_revocation_epoch: next_plan.max_revocation_epoch,
                        active_grant_ids: next_plan.active_grant_ids.clone(),
                        plan: Some(next_plan),
                    };
                    persist_agent_sandbox(core, agent_uuid, enforced, Some(address.clone()), false)?;
                    Ok(SandboxTransitionOutcome::Restarted { terminal_address: address })
                }
                Err(err) => {
                    let reason = format!("sandbox tightening restart failed: {}", err.message);
                    persist_agent_sandbox(
                        core,
                        agent_uuid,
                        EnforcementState::FailedClosed { reason: reason.clone() },
                        None,
                        true,
                    )?;
                    Ok(SandboxTransitionOutcome::PausedFailedClosed { reason })
                }
            }
        }
    }
}
