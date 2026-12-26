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

#[allow(dead_code)]
pub(in crate::api) async fn launch_batch_item(core: Ctx<'_>, item: BatchLaunchItem) -> Result<BatchRecord, RpcError> {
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
    let spawned = terminal_run_preallocated(core, item.run_params, item.role, reserved_id).await;
    let mut st = core.lock();
    let (outcome, reason) = match spawned {
        Ok(result) => {
            let terminal_finished =
                st.reg.terminals.get(&reserved_id).is_some_and(|terminal| terminal.state == "finished");
            let (outcome, reason) = match result.first_message.as_ref().filter(|message| !message.sent) {
                Some(failed) => first_message_outcome(failed, terminal_finished),
                None => (BatchItemState::Started, None),
            };
            if outcome == BatchItemState::Started {
                let parent_terminal = st.reg.terminals.get(&reserved_id).and_then(|terminal| terminal.parent.clone());
                st.orchestration.core.tx_batch_launch_started(
                    &item.scope,
                    &item.node_uuid,
                    item.attempt,
                    &address,
                    parent_terminal.as_deref(),
                    item.now_ms,
                )?;
            }
            (outcome, reason)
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
