use super::*;
use crate::orchestration::batch::BatchExecutionTarget;
use crate::orchestration::core_sm::{AgentEvent, NodeKind, NodeState};
use crate::orchestration::core_store::AgentExitTx;

pub(in crate::api) enum ChildKillTarget {
    Agent { agent_uuid: String, revision: u64, terminal_id: u32 },
    Command { node_uuid: String, terminal_id: u32 },
}

pub(in crate::api) struct ChildKillPlan {
    pub child: String,
    pub target: Result<ChildKillTarget, RpcError>,
}

pub(in crate::api) enum ChildIoTarget {
    Run { run_id: String, attempt: u32, terminal_id: u32 },
    Terminal { terminal_id: u32, address: String, node_uuid: String, parent_uuid: String },
}

fn resolve_live_child<'a>(
    st: &'a crate::runtime::State,
    child: &str,
) -> Result<(u32, &'a crate::terminals::Terminal), RpcError> {
    let terminal_id = st.reg.resolve_by_label(crate::terminals::CHILD_LABEL_SPACE, child)?;
    let terminal = st.reg.terminals.get(&terminal_id).ok_or_else(child_not_found)?;
    let bound = terminal.terminal_label.as_ref().is_some_and(|label| {
        label.space == crate::terminals::CHILD_LABEL_SPACE && label.terminal_id == terminal.address
    });
    if !bound {
        return Err(child_not_found());
    }
    Ok((terminal_id, terminal))
}

fn latest_command_item<'a>(
    st: &'a crate::runtime::State,
    address: &str,
) -> Option<&'a crate::orchestration::batch::BatchItem> {
    st.orchestration
        .core
        .state()
        .batches
        .records
        .values()
        .flat_map(|record| {
            record
                .items
                .iter()
                .filter(|item| {
                    item.reserved_terminal_id.as_deref() == Some(address)
                        && matches!(item.target, BatchExecutionTarget::Cmd { .. })
                })
                .map(move |item| (item, record.created_ms))
        })
        .max_by_key(|(_, created_ms)| *created_ms)
        .map(|(item, _)| item)
}

fn terminal_parents_agent(
    st: &crate::runtime::State,
    parent_uuid: &str,
    terminal: &crate::terminals::Terminal,
) -> bool {
    let parent_address =
        st.orchestration.core.state().agents.get(parent_uuid).and_then(|agent| agent.terminal_address.as_deref());
    parent_address.is_some() && terminal.parent.as_deref() == parent_address
}

pub(in crate::api) fn command_child_still_bound(
    st: &crate::runtime::State,
    child: &str,
    terminal_id: u32,
    address: &str,
    node_uuid: &str,
    parent_uuid: &str,
) -> Result<(), RpcError> {
    let bound = st.reg.resolve_by_label(crate::terminals::CHILD_LABEL_SPACE, child).is_ok_and(|id| id == terminal_id)
        && st.reg.terminals.get(&terminal_id).is_some_and(|terminal| {
            terminal.address == address
                && terminal.terminal_label.as_ref().is_some_and(|label| {
                    label.space == crate::terminals::CHILD_LABEL_SPACE
                        && label.owner.is_none()
                        && label.terminal_id == terminal.address
                })
                && terminal_parents_agent(st, parent_uuid, terminal)
        });
    let latest = latest_command_item(st, address).and_then(|item| item.node_uuid.as_deref()) == Some(node_uuid);
    let command_node =
        st.orchestration.core.state().nodes.get(node_uuid).is_some_and(|node| node.node_kind == NodeKind::Command);
    if bound && latest && command_node {
        Ok(())
    } else {
        Err(RpcError::new(
            "binding_lost",
            format!("child command {child} is no longer bound to its terminal"),
            "run `torcho child list` and retry with a current child handle",
        ))
    }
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
    let (terminal_id, terminal) = resolve_live_child(&st, child).map_err(|_| child_not_found())?;
    let address = terminal.address.clone();
    let state = st.orchestration.core.state();
    let label = terminal.terminal_label.as_ref().ok_or_else(child_not_found)?;
    if let Some(item) = latest_command_item(&st, &address) {
        let node_uuid = item.node_uuid.as_deref().ok_or_else(child_not_found)?;
        let command_node = state.nodes.get(node_uuid).is_some_and(|node| node.node_kind == NodeKind::Command);
        if label.owner.is_some() || !command_node || !terminal_parents_agent(&st, &parent_uuid, terminal) {
            return Err(RpcError::new("not_found", format!("child {child} not found"), "run `torcho child list`"));
        }
        return Ok(ChildIoTarget::Terminal {
            terminal_id,
            address,
            node_uuid: node_uuid.to_string(),
            parent_uuid: parent_uuid.clone(),
        });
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
    Ok(ChildIoTarget::Run { run_id: run.run_id.clone(), attempt: run.attempt, terminal_id })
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
    Ok(p.children
        .iter()
        .map(|child| {
            let target = resolve_child_kill_target(&st, child, &parent_uuid);
            ChildKillPlan { child: child.clone(), target }
        })
        .collect())
}

fn resolve_child_kill_target(
    st: &crate::runtime::State,
    child: &str,
    parent_uuid: &str,
) -> Result<ChildKillTarget, RpcError> {
    let (terminal_id, terminal) = resolve_live_child(st, child).map_err(|_| child_busy(child))?;
    let address = terminal.address.clone();
    let label = terminal
        .terminal_label
        .as_ref()
        .filter(|label| label.space == crate::terminals::CHILD_LABEL_SPACE && label.terminal_id == address)
        .ok_or_else(|| child_busy(child))?;
    let state = st.orchestration.core.state();
    if let Some(item) = latest_command_item(st, &address) {
        let node_uuid = item.node_uuid.as_deref().ok_or_else(|| child_busy(child))?;
        let node = state.nodes.get(node_uuid).ok_or_else(|| child_busy(child))?;
        if node.node_kind != NodeKind::Command || label.owner.is_some() {
            return Err(child_busy(child));
        }
        if !terminal_parents_agent(st, parent_uuid, terminal) {
            return Err(child_busy(child));
        }
        validate_command_idle(st, node_uuid, terminal_id).map_err(|_| child_busy(child))?;
        return Ok(ChildKillTarget::Command { node_uuid: node_uuid.to_string(), terminal_id });
    }
    let agent = state
        .agents
        .values()
        .find(|agent| {
            agent.terminal_address.as_deref() == Some(address.as_str())
                || state
                    .runs
                    .values()
                    .any(|run| run.terminal.as_deref() == Some(address.as_str()) && run.agent_uuid == agent.agent_uuid)
        })
        .ok_or_else(|| child_busy(child))?;
    if agent.agent_uuid != label.owner.as_deref().unwrap_or_default()
        || agent.parent_agent_uuid.as_deref() != Some(parent_uuid)
    {
        return Err(child_busy(child));
    }
    if !agent_is_idle_for_kill(st, agent, terminal) {
        return Err(child_busy(child));
    }
    Ok(ChildKillTarget::Agent { agent_uuid: agent.agent_uuid.clone(), revision: agent.revision, terminal_id })
}

pub(in crate::api) fn retire_agent(core: &Core, agent_uuid: &str, revision: u64) -> Result<(), RpcError> {
    let mut st = core.lock();
    {
        let state = st.orchestration.core.state();
        let agent = state.agents.get(agent_uuid).ok_or_else(retire_not_idle)?;
        if agent.revision != revision {
            return Err(RpcError::new(
                "revision_conflict",
                "child revision changed before retirement",
                "run `torcho child list` and retry with the current handle",
            ));
        }
        let terminal = agent
            .terminal_address
            .as_deref()
            .and_then(crate::terminals::parse_id)
            .and_then(|id| st.reg.terminals.get(&id))
            .ok_or_else(retire_not_idle)?;
        let label_owned = terminal.terminal_label.as_ref().is_some_and(|label| {
            label.space == crate::terminals::CHILD_LABEL_SPACE
                && label.terminal_id == terminal.address
                && label.owner.as_deref() == Some(agent_uuid)
        });
        if !label_owned || !agent_is_idle_for_kill(&st, agent, terminal) {
            return Err(retire_not_idle());
        }
    }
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
    if !terminal.is_live() {
        return Err(child_busy("cmd"));
    }
    let bound = terminal.terminal_label.as_ref().is_some_and(|label| {
        label.space == crate::terminals::CHILD_LABEL_SPACE && label.terminal_id == terminal.address
    });
    let item_matches =
        latest_command_item(st, &terminal.address).and_then(|item| item.node_uuid.as_deref()) == Some(node_uuid);
    let command_node =
        st.orchestration.core.state().nodes.get(node_uuid).is_some_and(|node| node.node_kind == NodeKind::Command);
    if !bound || !item_matches || !command_node {
        return Err(child_busy("cmd"));
    }
    let ended = st.orchestration.core.state().deterministic_results.get(node_uuid).is_some_and(|result| result.ended);
    let working = terminal.status.as_ref().is_none_or(|status| status.state == "working");
    let active_run = crate::orchestration::roles::active_run_for_terminal(&st.orchestration.core, &terminal.address);
    if ended && !working && active_run.is_none() { Ok(()) } else { Err(child_busy("cmd")) }
}

fn agent_is_idle_for_kill(
    st: &crate::runtime::State,
    agent: &crate::orchestration::core_sm::AgentRow,
    terminal: &crate::terminals::Terminal,
) -> bool {
    crate::orchestration::core_sm::retire_proven_idle(agent.state, agent.node_queue.len()).is_ok()
        && !terminal.status.as_ref().is_some_and(|status| status.state == "working")
        && crate::orchestration::roles::active_run_for_terminal(&st.orchestration.core, &terminal.address).is_none()
}

fn retire_not_idle() -> RpcError {
    RpcError::new(
        "child_busy",
        "child is busy, unknown, or no longer bound to its terminal",
        "run `torcho child list` and retry only after the child is idle",
    )
}

fn child_busy(child: &str) -> RpcError {
    RpcError::new(
        "child_busy",
        format!("child {child} is busy, unknown, or not a direct idle child"),
        format!(
            "use `torcho child interrupt {child}` for a busy child or `torcho run cancel <run-handle>` for its Run"
        ),
    )
}

fn child_not_found() -> RpcError {
    RpcError::new("not_found", "child not found in the direct-parent scope", "run `torcho child list`")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::batch::{BatchItem, BatchRecord};
    use crate::orchestration::core_sm::{AgentRow, NodeRow};
    use crate::orchestration::run::DeterministicResult;
    use crate::runtime::State;
    use crate::terminals::{CHILD_LABEL_SPACE, LabelSource, NewTerminal};
    use serde_json::json;

    fn agent_row(uuid: &str, handle: &str, state: &str, parent: Option<&str>, terminal: &str) -> AgentRow {
        serde_json::from_value(json!({
            "agent_uuid": uuid,
            "handle": handle,
            "display_name": handle,
            "revision": 3,
            "state": state,
            "parent_agent_uuid": parent,
            "terminal_address": terminal,
            "sandbox_state": {"state": "disabled"},
            "window_mode": "visible"
        }))
        .unwrap()
    }

    fn child_terminal(st: &mut State, parent: &str, handle: &str, owner: Option<&str>) -> u32 {
        let id = st
            .reg
            .create(
                NewTerminal {
                    argv: vec!["sh".into()],
                    cwd: "/tmp".into(),
                    parent: Some(parent.into()),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        st.reg.assign_terminal_label(id, CHILD_LABEL_SPACE, Some(handle), LabelSource::Dispatch, owner).unwrap();
        id
    }

    fn command_node(node_uuid: &str) -> NodeRow {
        serde_json::from_value(json!({
            "node_uuid": node_uuid,
            "handle": format!("node-{node_uuid}"),
            "node_kind": "command",
            "title": "command",
            "summary": "command",
            "revision": 0,
            "state": "active",
            "attempt": 1
        }))
        .unwrap()
    }

    fn command_item(node_uuid: &str, terminal: &str) -> BatchItem {
        serde_json::from_value(json!({
            "target": {"kind": "cmd", "shell": "printf cmd"},
            "effective": {"role": "cmd"},
            "node_uuid": node_uuid,
            "attempt": 1,
            "reserved_terminal_id": terminal,
            "state": "started"
        }))
        .unwrap()
    }

    fn add_record(st: &mut State, batch_id: &str, item: BatchItem, created_ms: u64) {
        let record: BatchRecord = serde_json::from_value(json!({
            "batch_id": batch_id,
            "scope": {"core_id": "core", "store_id": "store", "request_id": batch_id},
            "repo_id": "repo",
            "changes": [],
            "content_fingerprint": "fingerprint",
            "status": "started",
            "items": [item],
            "created_ms": created_ms,
            "updated_ms": created_ms
        }))
        .unwrap();
        st.orchestration.core.state_mut().batches.records.insert(batch_id.to_string(), record);
    }

    fn result(ended: bool) -> DeterministicResult {
        serde_json::from_value(json!({
            "ended": ended,
            "outcome": "completed",
            "exit_code": 0,
            "output_summary": "done"
        }))
        .unwrap()
    }

    fn status(state: &str) -> crate::status::Status {
        crate::status::Status {
            state: state.into(),
            kind: None,
            progress: None,
            app: String::new(),
            title: String::new(),
            msg: String::new(),
        }
    }

    fn busy_kind(result: Result<ChildKillTarget, RpcError>) -> String {
        match result {
            Ok(_) => panic!("expected a refusal"),
            Err(error) => error.kind,
        }
    }

    fn binding_kind(result: Result<(), RpcError>) -> String {
        match result {
            Ok(()) => panic!("expected a refusal"),
            Err(error) => error.kind,
        }
    }

    #[test]
    fn agent_kill_resolution_requires_the_direct_idle_child_and_a_live_label() {
        let mut st = State::default();
        st.orchestration
            .core
            .state_mut()
            .agents
            .insert("parent".into(), agent_row("parent", "planner-1", "active", None, "t-parent"));
        let terminal = child_terminal(&mut st, "t-parent", "amber-fox", Some("child"));
        let child_address = st.reg.terminals.get(&terminal).unwrap().address.clone();
        st.orchestration
            .core
            .state_mut()
            .agents
            .insert("child".into(), agent_row("child", "executor-1", "idle", Some("parent"), &child_address));
        assert!(matches!(
            resolve_child_kill_target(&st, "amber-fox", "parent").unwrap(),
            ChildKillTarget::Agent { agent_uuid, terminal_id, .. }
                if agent_uuid == "child" && terminal_id == terminal
        ));
        assert_eq!(busy_kind(resolve_child_kill_target(&st, "amber-fox", "sibling")), "child_busy");
        st.reg.terminals.get_mut(&terminal).unwrap().status = Some(status("working"));
        assert_eq!(busy_kind(resolve_child_kill_target(&st, "amber-fox", "parent")), "child_busy");
        st.reg.terminals.get_mut(&terminal).unwrap().status.as_mut().unwrap().state = "idle".into();
        st.reg
            .assign_terminal_label(terminal, "other.children", Some("amber-fox"), LabelSource::Dispatch, Some("child"))
            .unwrap();
        assert_eq!(busy_kind(resolve_child_kill_target(&st, "amber-fox", "parent")), "child_busy");
    }

    #[test]
    fn command_kill_resolution_uses_the_latest_bound_command_and_rejects_other_parents() {
        let mut st = State::default();
        st.orchestration
            .core
            .state_mut()
            .agents
            .insert("parent".into(), agent_row("parent", "planner-1", "active", None, "t-parent"));
        st.orchestration
            .core
            .state_mut()
            .agents
            .insert("sibling".into(), agent_row("sibling", "planner-2", "active", None, "t-sibling"));
        let terminal = child_terminal(&mut st, "t-parent", "amber-fox", None);
        let terminal_address = st.reg.terminals.get(&terminal).unwrap().address.clone();
        st.reg.terminals.get_mut(&terminal).unwrap().status = Some(status("idle"));
        st.orchestration.core.state_mut().nodes.insert("cmd-old".into(), command_node("cmd-old"));
        st.orchestration.core.state_mut().nodes.insert("cmd-new".into(), command_node("cmd-new"));
        add_record(&mut st, "batch-old", command_item("cmd-old", &terminal_address), 1);
        add_record(&mut st, "batch-new", command_item("cmd-new", &terminal_address), 2);
        st.orchestration.core.state_mut().deterministic_results.insert("cmd-old".into(), result(false));
        st.orchestration.core.state_mut().deterministic_results.insert("cmd-new".into(), result(true));

        assert!(matches!(
            resolve_child_kill_target(&st, "amber-fox", "parent").unwrap(),
            ChildKillTarget::Command { node_uuid, terminal_id, .. }
                if node_uuid == "cmd-new" && terminal_id == terminal
        ));
        assert_eq!(busy_kind(resolve_child_kill_target(&st, "amber-fox", "sibling")), "child_busy");

        st.reg.terminals.get_mut(&terminal).unwrap().parent = Some("t-sibling".into());
        assert_eq!(busy_kind(resolve_child_kill_target(&st, "amber-fox", "parent")), "child_busy");
        st.reg.terminals.get_mut(&terminal).unwrap().parent = Some("t-parent".into());
        st.orchestration.core.state_mut().deterministic_results.get_mut("cmd-new").unwrap().ended = false;
        assert_eq!(busy_kind(resolve_child_kill_target(&st, "amber-fox", "parent")), "child_busy");
    }

    #[test]
    fn command_send_binding_rechecks_latest_identity_label_and_direct_parent() {
        let mut st = State::default();
        st.orchestration
            .core
            .state_mut()
            .agents
            .insert("parent".into(), agent_row("parent", "planner-1", "active", None, "t-parent"));
        st.orchestration
            .core
            .state_mut()
            .agents
            .insert("sibling".into(), agent_row("sibling", "planner-2", "active", None, "t-sibling"));
        let terminal = child_terminal(&mut st, "t-parent", "amber-fox", None);
        let address = st.reg.terminals.get(&terminal).unwrap().address.clone();
        st.orchestration.core.state_mut().nodes.insert("cmd-1".into(), command_node("cmd-1"));
        st.orchestration.core.state_mut().nodes.insert("cmd-2".into(), command_node("cmd-2"));
        add_record(&mut st, "batch-1", command_item("cmd-1", &address), 1);

        assert!(command_child_still_bound(&st, "amber-fox", terminal, &address, "cmd-1", "parent").is_ok());
        add_record(&mut st, "batch-2", command_item("cmd-2", &address), 2);
        assert_eq!(
            binding_kind(command_child_still_bound(&st, "amber-fox", terminal, &address, "cmd-1", "parent")),
            "binding_lost"
        );
        assert!(command_child_still_bound(&st, "amber-fox", terminal, &address, "cmd-2", "parent").is_ok());
        st.reg.terminals.get_mut(&terminal).unwrap().parent = Some("t-sibling".into());
        assert_eq!(
            binding_kind(command_child_still_bound(&st, "amber-fox", terminal, &address, "cmd-2", "parent")),
            "binding_lost"
        );
        st.reg.terminals.get_mut(&terminal).unwrap().parent = Some("t-parent".into());
        st.reg
            .assign_terminal_label(terminal, CHILD_LABEL_SPACE, Some("amber-fox"), LabelSource::Dispatch, Some("child"))
            .unwrap();
        assert_eq!(
            binding_kind(command_child_still_bound(&st, "amber-fox", terminal, &address, "cmd-2", "parent")),
            "binding_lost"
        );
    }
}
