//! Selective redo planning for partially invalidated nodes and replacement-Node
//! creation for fully invalidated cancelled nodes.

use super::{CoreStore, KIND_RECOVERY_REQUIRED, not_found, recovery_required};
use crate::orchestration::core_sm::{
    KIND_INVALID_TRANSITION, NodeRow, NodeState, RuntimeEdgeKind, validate_node_summary, validate_node_title,
};
use crate::orchestration::types::ConfirmationStatus;
use crate::rpc::RpcError;
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectiveRedoPlan {
    pub node_uuid: String,
    pub confirmation_token: String,
    pub scope_version: String,
    pub invalidated_items: Vec<String>,
    pub preserved_items: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplacementNodeSpec {
    pub cancelled_node_uuid: String,
    pub new_node_uuid: String,
    pub new_title: String,
    pub new_summary: String,
    pub origin: String,
}

impl CoreStore {
    pub fn selective_redo_for(&self, node_uuid: &str) -> Option<SelectiveRedoPlan> {
        let invalidated_items = self.state.pending_selective_redos.get(node_uuid)?.clone();
        let latest = self
            .state
            .scope_confirmations
            .values()
            .filter(|confirmation| {
                confirmation.node_uuid == node_uuid && confirmation.status == ConfirmationStatus::Consumed
            })
            .max_by_key(|confirmation| (confirmation.consumed_ms.unwrap_or(0), confirmation.token.as_str()))?;
        let invalidated_set: BTreeSet<&str> = invalidated_items.iter().map(String::as_str).collect();
        let preserved_items = self
            .current_acceptance_items(node_uuid)
            .into_iter()
            .filter(|item| !invalidated_set.contains(item.as_str()))
            .collect();
        Some(SelectiveRedoPlan {
            node_uuid: node_uuid.to_string(),
            confirmation_token: latest.token.clone(),
            scope_version: latest.scope_version.clone(),
            invalidated_items,
            preserved_items,
        })
    }

    pub fn complete_selective_redo_item(&mut self, node_uuid: &str, item: &str) -> Result<Vec<String>, RpcError> {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            return Err(RpcError::invalid_params("selective redo item must not be blank"));
        }
        let Some(items) = self.state.pending_selective_redos.get_mut(node_uuid) else {
            return Err(RpcError::invalid_params(format!("node {node_uuid} has no pending selective redo items")));
        };
        let Some(pos) = items.iter().position(|candidate| candidate == trimmed) else {
            return Err(RpcError::invalid_params(format!(
                "item {trimmed:?} is not pending selective redo for node {node_uuid}"
            )));
        };
        items.remove(pos);
        let remaining = items.clone();
        if remaining.is_empty() {
            self.state.pending_selective_redos.remove(node_uuid);
        }
        Ok(remaining)
    }

    pub fn replace_cancelled_node(&mut self, spec: ReplacementNodeSpec) -> Result<NodeRow, RpcError> {
        let cancelled = self
            .state
            .nodes
            .get(&spec.cancelled_node_uuid)
            .ok_or_else(|| not_found("node", &spec.cancelled_node_uuid))?
            .clone();
        if cancelled.state != NodeState::Cancelled {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("node {} is {}, not Cancelled", cancelled.node_uuid, cancelled.state.name()),
                "replace only a Cancelled node after full invalidation",
            ));
        }
        if self
            .state
            .edges
            .iter()
            .any(|edge| edge.kind == RuntimeEdgeKind::Supersedes && edge.to_node_uuid == cancelled.node_uuid)
        {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("cancelled node {} already has a replacement node", cancelled.node_uuid),
                "reuse the existing replacement node instead of creating a second supersedes link",
            ));
        }
        if spec.new_node_uuid.trim().is_empty() {
            return Err(RpcError::invalid_params("replacement new_node_uuid must not be blank"));
        }
        if spec.new_node_uuid == cancelled.node_uuid {
            return Err(RpcError::invalid_params("replacement new_node_uuid must differ from cancelled_node_uuid"));
        }
        if self.state.nodes.contains_key(&spec.new_node_uuid) {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("node {} already exists", spec.new_node_uuid),
                "use a fresh UUID for the replacement node",
            ));
        }
        if spec.origin.trim().is_empty() {
            return Err(RpcError::invalid_params("replacement origin must not be blank"));
        }
        validate_node_title(&spec.new_title)?;
        validate_node_summary(&spec.new_summary)?;

        let handle = self.allocate_node_handle();
        let replacement = NodeRow {
            node_uuid: spec.new_node_uuid,
            handle,
            node_kind: cancelled.node_kind,
            title: spec.new_title,
            summary: spec.new_summary,
            revision: 0,
            state: NodeState::Pending,
            attempt: 0,
            queue_reservation: None,
            wait: None,
            park_cause: None,
            code_writers: BTreeSet::new(),
            deterministic_receipt: None,
            decision_cursor: None,
        };
        self.insert_node(replacement.clone())?;
        if let Err(err) = self.append_typed_edge(
            RuntimeEdgeKind::Supersedes,
            &replacement.node_uuid,
            &cancelled.node_uuid,
            &spec.origin,
        ) {
            self.state.nodes.remove(&replacement.node_uuid);
            return Err(err);
        }
        Ok(replacement)
    }

    pub fn replacement_node_for(&self, cancelled_node_uuid: &str) -> Option<&NodeRow> {
        self.state
            .edges
            .iter()
            .find(|edge| edge.kind == RuntimeEdgeKind::Supersedes && edge.to_node_uuid == cancelled_node_uuid)
            .and_then(|edge| self.state.nodes.get(&edge.from_node_uuid))
    }

    pub(crate) fn validate_pending_selective_redos(&self) -> Result<(), RpcError> {
        for (node_uuid, items) in &self.state.pending_selective_redos {
            let Some(node) = self.state.nodes.get(node_uuid) else {
                return Err(recovery_required(format!(
                    "pending selective redo references missing node {node_uuid}"
                )));
            };
            if node.state.is_terminal() {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!(
                        "terminal node {node_uuid} in state {} still carries pending selective redo items",
                        node.state.name()
                    ),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if items.is_empty() {
                return Err(recovery_required(format!(
                    "node {node_uuid} carries an empty pending selective redo entry"
                )));
            }
            let acceptance = self.all_acceptance_items(node_uuid);
            let mut previous: Option<&str> = None;
            for item in items {
                if item.trim().is_empty() {
                    return Err(recovery_required(format!(
                        "node {node_uuid} pending selective redo contains a blank acceptance item"
                    )));
                }
                if previous.is_some_and(|prior| prior >= item.as_str()) {
                    return Err(recovery_required(format!(
                        "node {node_uuid} pending selective redo items are not sorted and unique"
                    )));
                }
                if !acceptance.contains(item) {
                    return Err(recovery_required(format!(
                        "node {node_uuid} pending selective redo references item {item:?} outside its acceptance set"
                    )));
                }
                previous = Some(item.as_str());
            }
        }
        Ok(())
    }
}
