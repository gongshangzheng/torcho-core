use super::*;
use crate::orchestration::batch::BatchExecutionTarget;
use crate::orchestration::core_sm::{AgentEvent, NodeKind, NodeState};
use crate::orchestration::core_store::AgentExitTx;

pub(in crate::api) enum ChildKillTarget {
    Agent { agent_uuid: String, revision: u64, terminal_id: u32, address: String },
    Command { node_uuid: String, terminal_id: u32, address: String },
}

pub(in crate::api) struct ChildKillPlan {
    pub child: String,
    pub target: Result<ChildKillTarget, RpcError>,
}

pub(in crate::api) enum ChildIoTarget {
    Run { run_id: String, attempt: u32, terminal_id: u32, address: String },
    Terminal { terminal_id: u32, address: String },
}

pub(in crate::api) fn child_io_target(
    core: &Core,
    child: &str,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
) -> Result<ChildIoTarget, RpcError> {
    let st = core.lock();
    let Some(caller) = invoking_run(&st, run_capability, run_generation) else {
        return Err(RpcError::new(
            "role_denied",
            "child I/O requires the direct parent's bound run capability",
            "run the command from the direct parent agent session",
        ));
    };
    let parent_uuid = caller.agent_uuid.clone();
    let parent_address = st
        .orchestration
        .core
        .state()
        .agents
        .get(&parent_uuid)
        .and_then(|agent| agent.terminal_address.clone());
    let terminal_id = st
        .reg
        .resolve_by_label(crate::terminals::CHILD_LABEL_SPACE, child)
        .map_err(|_| child_not_found())?;
    let terminal = st.reg.terminals.get(&terminal_id).ok_or_else(child_not_found)?;
    let address = terminal.address.clone();
    let label = terminal.terminal_label.as_ref().ok_or_else(child_not_found)?;
    let state = st.orchestration.core.state();
    if let Some(item) = state
        .batches
        .records
        .values()
        .flat_map(|record| record.items.iter())
        .find(|item| {
            item.reserved_terminal_id.as_deref() == Some(address.as_str())
                && matches!(item.target, BatchExecutionTarget::Cmd { .. })
        })
    {
        let direct_parent = terminal.parent.as_deref() == parent_address.as_deref()
            && parent_address.as_deref().is_some_and(|parent| {
                state
                    .agents
                    .values()
                    .any(|agent| agent.terminal_address.as_deref() == Some(parent) && agent.agent_uuid == parent_uuid)
            });
        if item.node_uuid.is_none() || label.owner.is_some() || !direct_parent {
            return Err(RpcError::new("not_found", format!("child {child} not found"), "run `torcho child list`"));
        }
        return Ok(ChildIoTarget::Terminal { terminal_id, address });
    }
    let agent = state
        .agents
        .values()
        .find(|agent| agent.terminal_address.as_deref() == Some(address.as_str()))
        .ok_or_else(child_not_found)?;
    if label.owner.as_deref() != Some(agent.agent_uuid.as_str())
        || agent.parent_agent_uuid.as_deref() != Some(parent_uuid.as_str())
    {
        return Err(child_not_found());
    }
    let run = state
        .runs
        .values()
        .filter(|run| {
            run.agent_uuid == agent.agent_uuid
                && run.terminal.as_deref() == Some(address.as_str())
                && st.orchestration.core.run_state(run) == NodeState::Active
        })
        .max_by_key(|run| (run.attempt, run.updated_ms))
        .ok_or_else(|| {
            RpcError::new(
                "not_found",
                format!("child {child} has no active Run to receive text"),
                "run `torcho child list --run` to inspect its current Run",
            )
        })?;
    Ok(ChildIoTarget::Run {
        run_id: run.run_id.clone(),
        attempt: run.attempt,
        terminal_id,
        address,
    })
}

pub(in crate::api) fn child_kill_plans(
    core: &Core,
    p: &crate::api::TerminalForceParams,
) -> Result<Vec<ChildKillPlan>, RpcError> {
    if !p.terminal.is_empty() || p.force {
        return Err(RpcError::invalid_params(
            "managed child kill accepts child handles only and does not accept --force",
        ));
    }
    if p.coordinator_token.is_some() {
        return Err(RpcError::new(
            "role_denied",
            "managed child kill requires the direct parent's bound run capability",
            "run `torcho child kill <child-handle...>` from the direct parent agent",
        ));
    }
    let st = core.lock();
    let Some(caller) = invoking_run(&st, p.run_capability.as_deref(), p.run_generation) else {
        return Err(RpcError::new(
            "role_denied",
            "managed child kill requires the direct parent's bound run capability",
            "run `torcho child kill <child-handle...>` from the direct parent agent",
        ));
    };
    let parent_uuid = caller.agent_uuid.clone();
    let parent_address = st
        .orchestration
        .core
        .state()
        .agents
        .get(&parent_uuid)
        .and_then(|agent| agent.terminal_address.clone());
    Ok(p
        .children
        .iter()
        .map(|child| {
            let target = resolve_child_kill_target(&st, child, &parent_uuid, parent_address.as_deref());
            ChildKillPlan { child: child.clone(), target }
        })
        .collect())
}

fn resolve_child_kill_target(
    st: &crate::runtime::State,
    child: &str,
    parent_uuid: &str,
    parent_address: Option<&str>,
) -> Result<ChildKillTarget, RpcError> {
    let terminal_id = st
        .reg
        .resolve_by_label(crate::terminals::CHILD_LABEL_SPACE, child)
        .map_err(|_| child_busy(child))?;
    let terminal = st.reg.terminals.get(&terminal_id).ok_or_else(|| child_busy(child))?;
    let address = terminal.address.clone();
    let label = terminal.terminal_label.as_ref().filter(|label| {
        label.space == crate::terminals::CHILD_LABEL_SPACE && label.terminal_id == address
    }).ok_or_else(|| child_busy(child))?;
    let state = st.orchestration.core.state();
    if let Some(item) = state
        .batches
        .records
        .values()
        .flat_map(|record| record.items.iter())
        .find(|item| {
            item.reserved_terminal_id.as_deref() == Some(address.as_str())
                && matches!(item.target, BatchExecutionTarget::Cmd { .. })
        })
    {
        let node_uuid = item.node_uuid.as_deref().ok_or_else(|| child_busy(child))?;
        let node = state.nodes.get(node_uuid).ok_or_else(|| child_busy(child))?;
        if node.node_kind != NodeKind::Command || label.owner.is_some() {
            return Err(child_busy(child));
        }
        let parent = parent_address
            .and_then(|parent| state.agents.values().find(|agent| agent.terminal_address.as_deref() == Some(parent)))
            .filter(|agent| agent.agent_uuid == parent_uuid);
        if parent.is_none() || terminal.parent.as_deref() != parent_address {
            return Err(child_busy(child));
        }
        validate_command_idle(st, node_uuid, terminal_id).map_err(|_| child_busy(child))?;
        return Ok(ChildKillTarget::Command { node_uuid: node_uuid.to_string(), terminal_id, address });
    }
    let agent = state
        .agents
        .values()
        .find(|agent| {
            agent.terminal_address.as_deref() == Some(address.as_str())
                || state.runs.values().any(|run| {
                    run.terminal.as_deref() == Some(address.as_str())
                        && run.agent_uuid == agent.agent_uuid
                })
        })
        .ok_or_else(|| child_busy(child))?;
    if agent.agent_uuid != label.owner.as_deref().unwrap_or_default()
        || agent.parent_agent_uuid.as_deref() != Some(parent_uuid)
    {
        return Err(child_busy(child));
    }
    crate::orchestration::core_sm::retire_proven_idle(agent.state, agent.node_queue.len())
        .map_err(|_| child_busy(child))?;
    if terminal.status.as_ref().is_some_and(|status| status.state == "working") {
        return Err(child_busy(child));
    }
    Ok(ChildKillTarget::Agent {
        agent_uuid: agent.agent_uuid.clone(),
        revision: agent.revision,
        terminal_id,
        address,
    })
}

pub(in crate::api) fn retire_agent(
    core: &Core,
    agent_uuid: &str,
    revision: u64,
) -> Result<(), RpcError> {
    let mut st = core.lock();
    st.orchestration.core.tx_agent_exit(AgentExitTx {
        agent_uuid: agent_uuid.to_string(),
        expected_agent_revision: revision,
        event: AgentEvent::Retire,
    })?;
    st.orchestration.save_core_state()
}

pub(in crate::api) fn validate_command_idle(
    st: &crate::runtime::State,
    node_uuid: &str,
    terminal_id: u32,
) -> Result<(), RpcError> {
    let terminal = st.reg.terminals.get(&terminal_id).ok_or_else(|| child_busy("cmd"))?;
    let ended = st
        .orchestration
        .core
        .state()
        .deterministic_results
        .get(node_uuid)
        .is_some_and(|result| result.ended);
    let working = terminal.status.as_ref().is_none_or(|status| status.state == "working");
    let active_run = crate::orchestration::roles::active_run_for_terminal(
        &st.orchestration.core,
        &terminal.address,
    );
    if ended && !working && active_run.is_none() {
        Ok(())
    } else {
        Err(child_busy("cmd"))
    }
}

fn child_busy(child: &str) -> RpcError {
    RpcError::new(
        "child_busy",
        format!("child {child} is busy, unknown, or not a direct idle child"),
        format!("use `torcho child interrupt {child}` for a busy child or `torcho run cancel <run-handle>` for its Run"),
    )
}

fn child_not_found() -> RpcError {
    RpcError::new("not_found", "child not found in the direct-parent scope", "run `torcho child list`")
}
