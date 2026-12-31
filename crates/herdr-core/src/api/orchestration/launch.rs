use crate::api::Ctx;
use crate::api::run::{
    PreallocatedSpawnCheck, RoleCarrier, classify_preallocated_spawn, reserve_terminal_id, terminal_run_preallocated,
};
use crate::api::types::RunParams;
use crate::orchestration::batch::{BatchItemState, BatchRecord, BatchScopeKey};
use crate::rpc::RpcError;
use crate::templates::FirstMessage;

#[allow(dead_code)]
pub(in crate::api) struct BatchLaunchItem {
    pub scope: BatchScopeKey,
    pub node_uuid: String,
    pub agent_uuid: Option<String>,
    pub attempt: u32,
    pub run_params: RunParams,
    pub role: RoleCarrier,
    pub now_ms: u64,
    pub ephemeral_env: std::collections::BTreeMap<String, String>,
    pub codex_session: Option<crate::orchestration::role_adapters::SessionRef>,
    pub reuse_terminal: Option<String>,
}

fn launch_outcome(check: PreallocatedSpawnCheck, error: &RpcError) -> (BatchItemState, Option<String>) {
    match check {
        PreallocatedSpawnCheck::AlreadyPresent => (BatchItemState::Started, None),
        PreallocatedSpawnCheck::ConfirmedAbsent => (BatchItemState::Failed, Some(error.message.clone())),
        PreallocatedSpawnCheck::ReadyToSpawn | PreallocatedSpawnCheck::Ambiguous => {
            (BatchItemState::Unknown, Some(error.message.clone()))
        }
    }
}

fn first_message_outcome(failed: &FirstMessage, terminal_finished: bool) -> (BatchItemState, Option<String>) {
    if terminal_finished {
        (BatchItemState::Started, None)
    } else {
        (
            BatchItemState::Failed,
            Some(format!("first message was not sent: {}", failed.reason.as_deref().unwrap_or("unknown reason"))),
        )
    }
}

fn parent_address_resolves(st: &crate::runtime::State, addr: &str) -> bool {
    if let Some((prefix, rest)) = addr.split_once('/') {
        if rest.is_empty() || rest.contains('/') {
            return false;
        }
        return st.machines.iter().any(|m| m.id == prefix || m.name == prefix)
            || st.peers.iter().any(|(id, p)| id == prefix || p.name == prefix);
    }
    st.reg.resolve(addr).is_ok()
}

fn capability_digest_well_formed(digest: Option<&str>) -> bool {
    match digest {
        None => true,
        Some(value) => value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit()),
    }
}

#[allow(dead_code)]
pub(in crate::api) fn observe_launch_placement(
    target: crate::terminals::LaunchTarget,
    observation: crate::terminals::LaunchObservation,
) -> crate::terminals::LaunchRecord {
    let mut record = crate::terminals::LaunchRecord::new(target);
    record.observe(observation);
    record
}

fn validate_reuse_followup(prompt: Option<&str>) -> Result<String, RpcError> {
    prompt
        .map(str::to_string)
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| RpcError::invalid_params("reusing a live terminal session with --to requires a non-empty prompt"))
}

fn bind_started_agent_launch(
    core: Ctx<'_>,
    st: &mut crate::runtime::State,
    scope: &BatchScopeKey,
    node_uuid: &str,
    attempt: u32,
    now_ms: u64,
    terminal_id: u32,
    address: &str,
    expected_agent: &str,
) -> Result<(BatchItemState, Option<String>), RpcError> {
    let (initial_snapshot_observed, parent_terminal, terminal_live) = match st.reg.terminals.get(&terminal_id) {
        Some(t) => (t.address == address, t.parent.clone(), t.is_live()),
        None => (false, None, false),
    };
    let parent_resolved = parent_terminal.as_deref().is_none_or(|addr| parent_address_resolves(st, addr));
    let (run_uuid, run_node_uuid, run_agent_uuid, digest) = match st
        .orchestration
        .core
        .state()
        .runs
        .values()
        .find(|run| run.node_uuid == node_uuid && run.attempt == attempt)
    {
        Some(r) => (
            Some(r.run_id.clone()),
            Some(r.node_uuid.clone()),
            Some(r.agent_uuid.clone()),
            r.capability_digest.clone(),
        ),
        None => (None, None, None, None),
    };
    let capability_digest_matched = capability_digest_well_formed(digest.as_deref());
    let facts = crate::orchestration::batch::ObservedBindingFacts {
        run_uuid,
        node_uuid: Some(node_uuid.to_string()),
        agent_uuid: Some(expected_agent.to_string()),
        run_node_uuid,
        run_agent_uuid,
        parent_declared: parent_terminal.is_some(),
        parent_resolved,
        capability_digest: digest,
        capability_digest_matched,
        launch: crate::orchestration::batch::ObservedLaunch::Confirmed {
            terminal_address: address.to_string(),
            initial_snapshot_observed,
        },
    };
    match crate::orchestration::batch::decide_batch_binding(&facts) {
        crate::orchestration::batch::BindingDecision::Bound { .. } => {
            let label_result = terminal_live
                .then(|| {
                    st.reg.assign_semantic_terminal_label(
                        terminal_id,
                        crate::terminals::CHILD_LABEL_SPACE,
                        expected_agent,
                        crate::terminals::LabelSource::Dispatch,
                        Some(expected_agent),
                    )
                })
                .transpose();
            if let Err(err) = label_result {
                Ok((BatchItemState::Failed, Some(err.message)))
            } else {
                if terminal_live {
                    core.save(st);
                }
                st.orchestration.core.tx_batch_launch_started(
                    scope,
                    node_uuid,
                    attempt,
                    address,
                    parent_terminal.as_deref(),
                    now_ms,
                )?;
                Ok((BatchItemState::Started, None))
            }
        }
        crate::orchestration::batch::BindingDecision::Failed { reason } => Ok((BatchItemState::Failed, Some(reason))),
        crate::orchestration::batch::BindingDecision::Unknown { reason } => Ok((BatchItemState::Unknown, Some(reason))),
    }
}

async fn launch_reused_batch_item(
    core: Ctx<'_>,
    item: BatchLaunchItem,
    existing_address: String,
) -> Result<BatchRecord, RpcError> {
    let terminal_id = crate::terminals::parse_id(&existing_address).ok_or_else(|| {
        RpcError::new(
            "precondition_unmet",
            format!("bound terminal address {existing_address} is not a valid local terminal"),
            "choose a target agent with a live local terminal session",
        )
    })?;
    let follow_up = validate_reuse_followup(item.run_params.prompt.as_deref())?;
    {
        let mut st = core.lock();
        if !st.reg.terminals.get(&terminal_id).is_some_and(|terminal| terminal.is_live()) {
            return Err(RpcError::new(
                "precondition_unmet",
                format!("bound terminal {existing_address} is no longer live"),
                "wait for the target to restart or dispatch with a program",
            ));
        }
        st.orchestration.core.tx_batch_launch_intent(
            &item.scope,
            &item.node_uuid,
            item.agent_uuid.as_deref(),
            item.attempt,
            &existing_address,
            item.now_ms,
        )?;
        st.orchestration.save_core_state()?;
    }
    let sent = crate::api::terminal_io::send(
        core,
        terminal_id,
        crate::api::types::SendParams {
            terminal: existing_address.clone(),
            text: follow_up,
            force: false,
            only_if: None,
            wait: false,
            timeout: None,
            caller: item.run_params.caller.clone(),
        },
        std::time::Duration::from_secs(30),
        None,
    )
    .await;
    let mut st = core.lock();
    let (outcome, reason) = match sent {
        Ok(_) => match item.agent_uuid.as_deref() {
            Some(expected_agent) => {
                bind_started_agent_launch(
                    core,
                    &mut st,
                    &item.scope,
                    &item.node_uuid,
                    item.attempt,
                    item.now_ms,
                    terminal_id,
                    &existing_address,
                    expected_agent,
                )?
            }
            None => (BatchItemState::Failed, Some("reused batch item has no agent binding".into())),
        },
        Err(error) => (BatchItemState::Failed, Some(error.message)),
    };
    let record = st.orchestration.core.tx_batch_launch_finish(
        &item.scope,
        &item.node_uuid,
        outcome,
        Some(item.attempt),
        reason,
        item.now_ms,
    )?;
    st.orchestration.save_core_state()?;
    Ok(record)
}

#[allow(dead_code)]
pub(in crate::api) async fn launch_batch_item(core: Ctx<'_>, mut item: BatchLaunchItem) -> Result<BatchRecord, RpcError> {
    if let Some(existing_address) = item.reuse_terminal.take() {
        return launch_reused_batch_item(core, item, existing_address).await;
    }
    let reserved_id = reserve_terminal_id(core).await?;
    let address = crate::terminals::address(reserved_id);
    {
        let mut st = core.lock();
        st.orchestration.core.tx_batch_launch_intent(
            &item.scope,
            &item.node_uuid,
            item.agent_uuid.as_deref(),
            item.attempt,
            &address,
            item.now_ms,
        )?;
        st.orchestration.save_core_state()?;
    }
    if !item.ephemeral_env.is_empty() {
        let mut st = core.lock();
        st.command_env_secrets.insert(
            reserved_id,
            item.ephemeral_env.values().filter(|value| !value.is_empty()).cloned().collect(),
        );
    }
    let sandbox_plan = item.role.sandbox_plan.clone();
    let has_sandbox_plan = sandbox_plan.is_some();
    let run_params = item.run_params;
    let role = item.role;
    let ephemeral_env = item.ephemeral_env;
    let spawned = terminal_run_preallocated(core, run_params, role, reserved_id, ephemeral_env).await;
    let mut st = core.lock();
    let spawn_failed = spawned.is_err();
    if !st.reg.terminals.contains_key(&reserved_id) {
        st.command_env_secrets.remove(&reserved_id);
    }
    let (outcome, reason) = match spawned {
        Ok(result) => {
            let terminal_finished =
                st.reg.terminals.get(&reserved_id).is_some_and(|terminal| terminal.state == "finished");
            let (outcome, reason) = match result.first_message.as_ref().filter(|message| !message.sent) {
                Some(failed) => first_message_outcome(failed, terminal_finished),
                None => (BatchItemState::Started, None),
            };
            if outcome == BatchItemState::Started
                && let Some(expected_agent) = item.agent_uuid.as_deref()
            {
                bind_started_agent_launch(
                    core,
                    &mut st,
                    &item.scope,
                    &item.node_uuid,
                    item.attempt,
                    item.now_ms,
                    reserved_id,
                    &address,
                    expected_agent,
                )?
            } else if outcome == BatchItemState::Started {
                let terminal = st.reg.terminals.get(&reserved_id);
                let initial_snapshot_observed = terminal.is_some_and(|t| t.address == address);
                let parent_terminal = terminal.and_then(|t| t.parent.clone());
                let parent_resolved =
                    parent_terminal.as_deref().is_none_or(|addr| parent_address_resolves(&st, addr));
                if !initial_snapshot_observed {
                    (BatchItemState::Failed, Some("terminal address is missing or initial snapshot was not observed".into()))
                } else if !parent_resolved {
                    (BatchItemState::Failed, Some("declared parent could not be resolved".into()))
                } else {
                    let terminal_live = terminal.is_some_and(|terminal| terminal.is_live());
                    let label_result = terminal_live
                        .then(|| {
                            st.reg.assign_semantic_terminal_label(
                                reserved_id,
                                crate::terminals::CHILD_LABEL_SPACE,
                                &item.node_uuid,
                                crate::terminals::LabelSource::Dispatch,
                                None,
                            )
                        })
                        .transpose();
                    if let Err(err) = label_result {
                        (BatchItemState::Failed, Some(err.message))
                    } else {
                        if terminal_live {
                            core.save(&st);
                        }
                        st.orchestration.core.tx_batch_launch_started(
                            &item.scope,
                            &item.node_uuid,
                            item.attempt,
                            &address,
                            parent_terminal.as_deref(),
                            item.now_ms,
                        )?;
                        (outcome, reason)
                    }
                }
            } else {
                (outcome, reason)
            }
        }
        Err(error) => {
            let terminal = st.reg.terminals.get(&reserved_id);
            let holder_registry_known = terminal.is_none()
                || terminal.and_then(|terminal| terminal.holder.as_deref()).is_some_and(|instance| {
                    !st.disconnected.contains_key(instance) && st.holders.iter().any(|link| link.instance == instance)
                });
            let check = classify_preallocated_spawn(
                terminal,
                holder_registry_known,
                false,
                st.pending.contains_key(&reserved_id),
                false,
            );
            launch_outcome(check, &error)
        }
    };
    if spawn_failed && !st.reg.terminals.get(&reserved_id).is_some_and(|terminal| terminal.is_live()) {
        st.command_env_secrets.remove(&reserved_id);
    }
    if outcome == BatchItemState::Started
        && let (Some(agent_uuid), Some(plan)) = (item.agent_uuid.as_deref(), sandbox_plan)
        && let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(agent_uuid)
    {
        agent.sandbox_state = crate::orchestration::sandbox::EnforcementState::Enforced {
            backend: crate::platform::sandbox::backend_name().into(),
            max_revocation_epoch: plan.max_revocation_epoch,
            active_grant_ids: plan.active_grant_ids.clone(),
            plan: Some(plan),
        };
        agent.revision = agent.revision.saturating_add(1);
    } else if outcome == BatchItemState::Failed
        && has_sandbox_plan
        && let Some(agent_uuid) = item.agent_uuid.as_deref()
        && let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(agent_uuid)
    {
        agent.sandbox_state = crate::orchestration::sandbox::EnforcementState::FailedClosed {
            reason: reason.clone().unwrap_or_else(|| "sandbox launch failed".into()),
        };
        agent.revision = agent.revision.saturating_add(1);
    }
    if outcome == BatchItemState::Started
        && let (Some(agent_uuid), Some(session)) = (item.agent_uuid.as_deref(), item.codex_session)
        && let Some(agent) = st.orchestration.core.state_mut().agents.get_mut(agent_uuid)
    {
        agent.session = Some(session);
        agent.revision = agent.revision.saturating_add(1);
    }
    let record = st.orchestration.core.tx_batch_launch_finish(
        &item.scope,
        &item.node_uuid,
        outcome,
        Some(item.attempt),
        reason,
        item.now_ms,
    )?;
    st.orchestration.save_core_state()?;
    Ok(record)
}

#[cfg(test)]
mod tests;
