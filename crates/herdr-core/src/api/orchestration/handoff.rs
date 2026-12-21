use super::*;
use crate::api::run::{RoleCarrier, reserve_terminal_id, terminal_run_preallocated};
use crate::api::types::{
    HandoffCancelParams, HandoffGetParams, HandoffLaunchParams, HandoffListResult, HandoffRequestParams,
};
use crate::orchestration::authority::AuthorityStore;
use crate::orchestration::core_store::{HandoffLaunchObservation, HandoffLaunchState, HandoffTransaction};
use crate::orchestration::handoff::{HandoffAuditRecord, HandoffPhase, HandoffRequest};
use crate::rpc::RpcError;

fn handoff_not_found(id: &str) -> RpcError {
    RpcError::new("not_found", format!("handoff {id} not found"), "run torcho handoff ls")
}

fn handoff_in_state(st: &crate::runtime::State, id: &str) -> Result<HandoffTransaction, RpcError> {
    st.orchestration.core.state().handoffs.get(id).cloned().ok_or_else(|| handoff_not_found(id))
}

fn group_for_agents(st: &crate::runtime::State, source: &str, target: &str) -> Option<String> {
    let groups = &st.orchestration.core.state().groups;
    let holds = |group: &crate::orchestration::core_sm::GroupRow, agent: &str| {
        group.owner_agent_uuid == agent || group.member_agent_uuids.contains(agent)
    };
    groups
        .values()
        .find(|group| holds(group, source) && holds(group, target))
        .or_else(|| groups.values().find(|group| holds(group, source)))
        .or_else(|| groups.values().find(|group| holds(group, target)))
        .map(|group| group.group_uuid.clone())
}

fn require_coordinator(core: Ctx<'_>, token: Option<&str>) -> Result<(), RpcError> {
    if crate::orchestration::identity::coordinator(core, token) {
        return Ok(());
    }
    Err(RpcError::new(
        "role_denied",
        "this mutating orchestration method requires valid coordinator.token credentials",
        "pass --coordinator-token or run with TORCHO_COORDINATOR_TOKEN matching coordinator.token",
    ))
}

fn admit_handoff(
    st: &mut crate::runtime::State,
    id: &str,
    authority: &AuthorityStore,
    now: u64,
) -> Result<(), RpcError> {
    let transaction = handoff_in_state(st, id)?;
    let request = &transaction.record.request;
    let node =
        st.orchestration.core.state().nodes.get(&request.node_uuid).ok_or_else(|| handoff_not_found(id))?.clone();
    let target = st
        .orchestration
        .core
        .state()
        .agents
        .get(&request.target_agent_uuid)
        .ok_or_else(|| handoff_not_found(id))?
        .clone();
    let admission_id = format!("handoff:{id}:{}", node.revision);
    st.orchestration.core.tx_handoff_admit(id, node.revision, target.revision, &admission_id, authority, now)?;
    st.orchestration.save_core_state()
}

pub(in crate::api) async fn handoff_request(
    core: Ctx<'_>,
    mut p: HandoffRequestParams,
) -> Result<HandoffTransaction, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let authority = load_authority_store(&orch_dir(core))?;
    let now = now_ms();
    let request = HandoffRequest {
        handoff_id: p.handoff_id.clone(),
        source_agent_uuid: p.source_agent_uuid.clone(),
        target_agent_uuid: p.target_agent_uuid.clone(),
        node_uuid: p.node_uuid.clone(),
        worktree_uuid: p.worktree_uuid.clone(),
        expected_revision: p.expected_revision,
        summary: p.summary.clone(),
        next_steps: p.next_steps.clone(),
        reason: p.reason.clone(),
    };
    let record = HandoffAuditRecord {
        request,
        group_uuid: p.group_uuid.take(),
        references: std::mem::take(&mut p.references),
        source_grant_id: p.source_grant_id.clone(),
        target_grant_id: p.target_grant_id.clone(),
        phase: HandoffPhase::Requested,
        actual_revision: None,
        result: None,
    };
    let handoff_id = p.handoff_id.clone();
    let source_agent_uuid = p.source_agent_uuid.clone();
    let kill_id = {
        let mut st = core.lock();
        if let Some(err) = st.orchestration.core_error() {
            return Err(err.clone());
        }
        let group_uuid = record
            .group_uuid
            .clone()
            .or_else(|| group_for_agents(&st, &record.request.source_agent_uuid, &record.request.target_agent_uuid));
        let mut record = record;
        record.group_uuid = group_uuid;
        st.orchestration.core.tx_handoff_request_with_target(
            record,
            p.target_spec.take(),
            p.target_init.take(),
            &authority,
            now,
        )?;
        st.orchestration.save_core_state()?;
        let source_address = st
            .orchestration
            .core
            .state()
            .agents
            .get(&source_agent_uuid)
            .and_then(|agent| agent.terminal_address.clone());
        let terminal_id = source_address.as_deref().and_then(crate::terminals::parse_id);
        let mut kill = None;
        let mut exited = false;
        if let Some(terminal_id) = terminal_id {
            match st.reg.terminals.get(&terminal_id) {
                Some(terminal) if terminal.is_live() => {
                    st.killing.insert(terminal_id);
                    kill = Some(terminal_id);
                }
                Some(_) => exited = true,
                None => {}
            }
        }
        if exited {
            core.advance_handoff_after_source_exit(&mut st, &handoff_id);
        }
        kill
    };
    if let Some(terminal_id) = kill_id {
        core.kill(&[terminal_id]).await;
    }
    let st = core.lock();
    handoff_in_state(&st, &handoff_id)
}

pub(in crate::api) async fn handoff_get(core: Ctx<'_>, p: HandoffGetParams) -> Result<HandoffTransaction, RpcError> {
    let st = core.lock();
    handoff_in_state(&st, &p.handoff_id)
}

pub(in crate::api) async fn handoff_list(core: Ctx<'_>, _: Empty) -> Result<HandoffListResult, RpcError> {
    let st = core.lock();
    Ok(HandoffListResult { handoffs: st.orchestration.core.state().handoffs.values().cloned().collect() })
}

pub(in crate::api) async fn handoff_cancel(
    core: Ctx<'_>,
    p: HandoffCancelParams,
) -> Result<HandoffTransaction, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let mut st = core.lock();
    st.orchestration.core.tx_handoff_cancel(&p.handoff_id)?;
    st.orchestration.save_core_state()?;
    handoff_in_state(&st, &p.handoff_id)
}

pub(in crate::api) async fn handoff_launch(
    core: Ctx<'_>,
    p: HandoffLaunchParams,
) -> Result<HandoffTransaction, RpcError> {
    require_coordinator(core, p.coordinator_token.as_deref())?;
    let authority = load_authority_store(&orch_dir(core))?;
    let now = now_ms();
    let (node_uuid, attempt, spec, request, workspace_path) = {
        let mut st = core.lock();
        if let Some(err) = st.orchestration.core_error() {
            return Err(err.clone());
        }
        let mut transaction = handoff_in_state(&st, &p.handoff_id)?;
        match transaction.record.phase {
            HandoffPhase::Completed => return Ok(transaction),
            HandoffPhase::Failed => {
                return Err(RpcError::new(
                    "invalid_transition",
                    "handoff is failed and cannot launch a successor",
                    "request a new handoff",
                ));
            }
            HandoffPhase::Requested => {
                return Err(RpcError::new(
                    "invalid_transition",
                    "handoff source has not been observed exited",
                    "wait for the source terminal to exit and retry",
                ));
            }
            HandoffPhase::SourceExited => {
                let request = transaction.record.request.clone();
                let node = st
                    .orchestration
                    .core
                    .state()
                    .nodes
                    .get(&request.node_uuid)
                    .ok_or_else(|| handoff_not_found(&p.handoff_id))?
                    .clone();
                let source = st
                    .orchestration
                    .core
                    .state()
                    .agents
                    .get(&request.source_agent_uuid)
                    .ok_or_else(|| handoff_not_found(&p.handoff_id))?
                    .clone();
                st.orchestration.core.tx_handoff_release(&p.handoff_id, node.revision, source.revision)?;
                st.orchestration.save_core_state()?;
                admit_handoff(&mut st, &p.handoff_id, &authority, now)?;
                transaction = handoff_in_state(&st, &p.handoff_id)?;
            }
            HandoffPhase::Released => {
                admit_handoff(&mut st, &p.handoff_id, &authority, now)?;
                transaction = handoff_in_state(&st, &p.handoff_id)?;
            }
            HandoffPhase::Admitted => match transaction.launch_state {
                None => {}
                Some(
                    HandoffLaunchState::PendingStart
                    | HandoffLaunchState::Started
                    | HandoffLaunchState::LaunchAmbiguous,
                ) => {
                    return Err(RpcError::new(
                        "reservation_conflict",
                        "handoff launch is already pending, started, or ambiguous",
                        "inspect runtime and holder registries before retrying",
                    ));
                }
                Some(HandoffLaunchState::Failed) => {
                    return Err(RpcError::new(
                        "reservation_conflict",
                        "handoff launch previously failed; inspect and retry through release",
                        "inspect the handoff record and runtime state",
                    ));
                }
            },
        }
        let spec = p
            .target_spec
            .clone()
            .or_else(|| transaction.target_spec.clone())
            .ok_or_else(|| RpcError::invalid_params("handoff has no target_spec to launch"))?;
        spec.validate()?;
        let request = transaction.record.request.clone();
        let workspace_path =
            st.orchestration.workspaces.workspaces.get(&request.worktree_uuid).map(|workspace| workspace.path.clone());
        (request.node_uuid.clone(), transaction.attempt, spec, request, workspace_path)
    };
    let reserved_id = reserve_terminal_id(core).await?;
    let address = crate::terminals::address(reserved_id);
    {
        let mut st = core.lock();
        st.orchestration.core.tx_handoff_begin_launch(
            &p.handoff_id,
            &node_uuid,
            attempt,
            &address,
            p.target_spec.clone(),
        )?;
        st.orchestration.save_core_state()?;
    }
    let mut argv = vec![spec.agent.clone()];
    argv.extend(spec.args.iter().cloned());
    let mut env = BTreeMap::new();
    env.insert("TORCHO_HANDOFF_ID".into(), p.handoff_id.clone());
    env.insert("TORCHO_HANDOFF_SOURCE".into(), request.source_agent_uuid.clone());
    env.insert("TORCHO_HANDOFF_SUMMARY".into(), request.summary.clone());
    env.insert("TORCHO_HANDOFF_NEXT_STEPS".into(), request.next_steps.clone());
    if let Some(model) = &spec.model {
        env.insert("TORCHO_HANDOFF_MODEL".into(), model.clone());
    }
    let run_params = RunParams {
        argv,
        line: None,
        size: None,
        display: None,
        name: None,
        cwd: workspace_path,
        on: None,
        env,
        labels: Vec::new(),
        parent: None,
        no_parent: true,
        no_notify: true,
        outlive_parent: true,
        rm: false,
        keep: true,
        wait: false,
        bg: true,
        timeout: None,
        caller: None,
    };
    let spawned = terminal_run_preallocated(core, run_params, RoleCarrier::default(), reserved_id).await;
    let mut st = core.lock();
    match spawned {
        Ok(_) => {
            st.orchestration.core.tx_handoff_finish(&p.handoff_id, &node_uuid, attempt, true)?;
            st.orchestration.save_core_state()?;
            handoff_in_state(&st, &p.handoff_id)
        }
        Err(err) => {
            let observation = crate::runtime::handoff_launch_observation(&st, &address);
            match observation {
                HandoffLaunchObservation::Live => {
                    st.orchestration.core.tx_handoff_finish(&p.handoff_id, &node_uuid, attempt, true)?;
                    st.orchestration.save_core_state()?;
                    handoff_in_state(&st, &p.handoff_id)
                }
                HandoffLaunchObservation::Absent => {
                    st.orchestration.core.tx_handoff_finish(&p.handoff_id, &node_uuid, attempt, false)?;
                    st.orchestration.save_core_state()?;
                    Err(err)
                }
                HandoffLaunchObservation::Unknown => {
                    st.orchestration.core.tx_handoff_mark_launch_ambiguous(
                        &p.handoff_id,
                        &node_uuid,
                        attempt,
                        Some(err.message.clone()),
                    )?;
                    st.orchestration.save_core_state()?;
                    Err(err)
                }
            }
        }
    }
}
