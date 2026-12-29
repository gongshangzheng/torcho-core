//! Durable auto-return delivery FSM, verified `<torcho>` wrapping, atomic wait
//! batch partitioning, upstream approval wait-resume FSM, and fact coalescing.

use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryState {
    Pending,
    LockedAwaiting,
    LockedReady,
    ReleasedAwaiting,
    BatchCommitted,
    IndividualCommitted,
    Acknowledged,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WaitCloseReason {
    AllReady,
    Deadline,
    Cancelled,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeliveryEvent {
    WaitLocked { batch_id: String, ready: bool },
    IndividualCommit,
    ResultReady,
    WaitClosed { batch_id: String, reason: WaitCloseReason },
    RecipientAck { delivery_key: String },
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct TurnDelivery {
    pub turn_key: String,
    pub parent_id: String,
    pub child_handle: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_handle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_terminal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_machine: Option<String>,
    pub delivery_key: String,
    pub state: DeliveryState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_text: Option<String>,
    pub binding_unknown: bool,
    pub recipient_idempotent_verified: bool,
}

/// Closed transition table matching `fsms/subagent-auto-return.mmd`.
pub fn transition_delivery(record: &TurnDelivery, event: DeliveryEvent) -> Result<TurnDelivery, RpcError> {
    let mut next = record.clone();
    match (record.state, event) {
        (DeliveryState::Pending, DeliveryEvent::WaitLocked { batch_id, ready }) => {
            if batch_id.trim().is_empty() {
                return Err(RpcError::invalid_params("batch_id must be non-blank"));
            }
            next.batch_id = Some(batch_id);
            next.state = if ready { DeliveryState::LockedReady } else { DeliveryState::LockedAwaiting };
        }
        (DeliveryState::Pending, DeliveryEvent::IndividualCommit) => {
            next.state = DeliveryState::IndividualCommitted;
        }
        (DeliveryState::LockedAwaiting, DeliveryEvent::ResultReady) => {
            next.state = DeliveryState::LockedReady;
        }
        (DeliveryState::LockedReady, DeliveryEvent::WaitClosed { batch_id, reason }) => {
            if record.batch_id.as_deref() != Some(batch_id.as_str()) {
                return Err(RpcError::new(
                    "invalid_transition",
                    format!("turn {} is not locked by batch {batch_id}", record.turn_key),
                    "close only the batch that owns the lock",
                ));
            }
            next.state = match reason {
                WaitCloseReason::AllReady | WaitCloseReason::Deadline => DeliveryState::BatchCommitted,
                WaitCloseReason::Cancelled => {
                    next.batch_id = None;
                    DeliveryState::IndividualCommitted
                }
            };
        }
        (DeliveryState::LockedAwaiting, DeliveryEvent::WaitClosed { batch_id, reason })
            if matches!(reason, WaitCloseReason::Deadline | WaitCloseReason::Cancelled) =>
        {
            if record.batch_id.as_deref() != Some(batch_id.as_str()) {
                return Err(RpcError::new(
                    "invalid_transition",
                    format!("turn {} is not locked by batch {batch_id}", record.turn_key),
                    "close only the batch that owns the lock",
                ));
            }
            next.state = DeliveryState::ReleasedAwaiting;
        }
        (DeliveryState::ReleasedAwaiting, DeliveryEvent::ResultReady) => {
            next.state = DeliveryState::IndividualCommitted;
        }
        (DeliveryState::BatchCommitted | DeliveryState::IndividualCommitted, DeliveryEvent::RecipientAck { delivery_key }) => {
            if record.delivery_key != delivery_key {
                return Err(RpcError::new(
                    "invalid_transition",
                    format!("acknowledgement key {delivery_key:?} does not match {}", record.delivery_key),
                    "acknowledge using the committed delivery key",
                ));
            }
            next.state = DeliveryState::Acknowledged;
        }
        (state, event) => {
            return Err(RpcError::new(
                "invalid_transition",
                format!("delivery event {event:?} is invalid from state {state:?}"),
                "follow the subagent auto-return lifecycle",
            ));
        }
    }
    Ok(next)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WaitBatchPartition {
    pub batch_id: String,
    pub close_reason: WaitCloseReason,
    pub completed: Vec<TurnDelivery>,
    pub pending: Vec<TurnDelivery>,
}

/// Atomically closes one wait batch: on `AllReady`/`Deadline`, ready members
/// enter `completed` (`BatchCommitted`) and awaiting members are released into
/// `pending` (on `Deadline`); on `Cancelled`, ready members commit individually
/// and awaiting members release with no batch response.
pub fn close_wait_batch(
    turns: &mut [TurnDelivery],
    batch_id: &str,
    reason: WaitCloseReason,
) -> Result<WaitBatchPartition, RpcError> {
    if reason == WaitCloseReason::AllReady
        && turns.iter().any(|turn| turn.batch_id.as_deref() == Some(batch_id) && turn.state != DeliveryState::LockedReady)
    {
        return Err(RpcError::new(
            "invalid_transition",
            format!("batch {batch_id} cannot close as all_ready while awaiting members remain"),
            "close on deadline or cancellation, or wait until every locked member is ready",
        ));
    }
    let mut completed = Vec::new();
    let mut pending = Vec::new();
    for turn in turns.iter_mut() {
        if turn.batch_id.as_deref() != Some(batch_id) {
            continue;
        }
        match turn.state {
            DeliveryState::LockedReady => {
                let next = transition_delivery(
                    turn,
                    DeliveryEvent::WaitClosed { batch_id: batch_id.to_string(), reason },
                )?;
                *turn = next.clone();
                if matches!(reason, WaitCloseReason::AllReady | WaitCloseReason::Deadline) {
                    completed.push(next);
                }
            }
            DeliveryState::LockedAwaiting => {
                let next = transition_delivery(
                    turn,
                    DeliveryEvent::WaitClosed { batch_id: batch_id.to_string(), reason },
                )?;
                *turn = next.clone();
                if reason == WaitCloseReason::Deadline {
                    pending.push(next);
                }
            }
            _ => {}
        }
    }
    Ok(WaitBatchPartition { batch_id: batch_id.to_string(), close_reason: reason, completed, pending })
}

/// Only committed deliveries whose recipient is verified idempotent-by-key may
/// be retried after an ambiguous send or restart.
pub fn can_retry_delivery(record: &TurnDelivery) -> bool {
    matches!(record.state, DeliveryState::BatchCommitted | DeliveryState::IndividualCommitted)
        && record.recipient_idempotent_verified
}

fn escape_xml(value: &str) -> String {
    value.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

/// Wraps a turn result using only the verified terminal address (and optional
/// verified machine). Returns `Ok(None)` when the address is missing so no
/// placeholder `<torcho>` tag or child-handle substitution is ever emitted.
pub fn wrap_turn_result(record: &TurnDelivery, body: &str) -> Option<String> {
    let addr = record.verified_terminal.as_deref().filter(|s| !s.trim().is_empty())?;
    if record.binding_unknown {
        return None;
    }
    let machine_attr = record
        .verified_machine
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .map(|machine| format!(" machine=\"{}\"", escape_xml(machine)))
        .unwrap_or_default();
    Some(format!("<torcho id=\"{}\"{machine_attr}>{}</torcho>", escape_xml(addr), escape_xml(body)))
}

/// Wraps a turn result and appends an optional trusted unlocked-task hint
/// outside the escaped `<torcho>` envelope. Returns `None` when the verified
/// terminal address is missing.
pub fn wrap_turn_result_with_hint(record: &TurnDelivery, body: &str, unlocked_hint: Option<&str>) -> Option<String> {
    wrap_turn_result(record, body)
        .map(|wrapped| crate::orchestration::graph::append_unlocked_task_hint(wrapped, unlocked_hint))
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WaitApprovalState {
    Waiting,
    Handling,
    Rechecking,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitApprovalEvent {
    Claim,
    DecisionObserved,
    Resume,
    Close,
    ObserveClosure,
}

/// Closed transition table matching `fsms/authority-wait-resume.mmd`.
pub fn transition_wait_approval(
    state: WaitApprovalState,
    event: WaitApprovalEvent,
) -> Result<WaitApprovalState, RpcError> {
    match (state, event) {
        (WaitApprovalState::Waiting, WaitApprovalEvent::Claim) => Ok(WaitApprovalState::Handling),
        (WaitApprovalState::Handling, WaitApprovalEvent::DecisionObserved) => Ok(WaitApprovalState::Rechecking),
        (WaitApprovalState::Rechecking, WaitApprovalEvent::Resume) => Ok(WaitApprovalState::Waiting),
        (WaitApprovalState::Waiting | WaitApprovalState::Handling, WaitApprovalEvent::Close) => {
            Ok(WaitApprovalState::Closed)
        }
        (WaitApprovalState::Rechecking, WaitApprovalEvent::ObserveClosure) => Ok(WaitApprovalState::Closed),
        _ => Err(RpcError::new(
            "invalid_transition",
            format!("wait-approval event {event:?} is invalid from state {state:?}"),
            "follow the authority wait-resume lifecycle",
        )),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CountFact {
    pub recipient: String,
    pub kind: String,
    pub old_count: u64,
    pub new_count: u64,
    pub visibility_epoch: u64,
}

/// Coalesces pending count facts per `(recipient, kind)` keeping the first old
/// value and last new value, dropping net-zero updates and any fact from a
/// stale visibility epoch so revoked visibility is never disclosed.
pub fn coalesce_count_facts(facts: &[CountFact], current_epoch: u64) -> Vec<CountFact> {
    let mut merged: BTreeMap<(&str, &str), CountFact> = BTreeMap::new();
    for fact in facts {
        if fact.visibility_epoch != current_epoch {
            continue;
        }
        let key = (fact.recipient.as_str(), fact.kind.as_str());
        merged
            .entry(key)
            .and_modify(|existing| existing.new_count = fact.new_count)
            .or_insert_with(|| fact.clone());
    }
    merged.into_values().filter(|fact| fact.old_count != fact.new_count).collect()
}

#[cfg(test)]
mod tests;
