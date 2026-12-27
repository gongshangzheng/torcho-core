//! Persistence, CAS transitions, and fail-closed startup validation for
//! `SessionRecord` (execution roots and closed main-parent vs association
//! edges) and `WriteScopeRequestRecord` inside `core-state.json` v5.

use super::{CoreStore, KIND_RECOVERY_REQUIRED, not_found, revision_conflict};
use crate::orchestration::core_sm::KIND_INVALID_TRANSITION;
use crate::orchestration::session_root::{
    SessionEdge, SessionEdgeKind, SessionEvent, SessionGraph, SessionState, SessionTransitionContext,
    SessionTreeError, transition_session, validate_session_tree,
};
use crate::orchestration::write_scope::{
    ConflictPair, ScopeEntry, WriteScopeRequestContext, WriteScopeRequestEvent, WriteScopeRequestState,
    normalize_scope_path, transition_write_scope_request,
};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SessionRecord {
    pub session_uuid: String,
    pub state: SessionState,
    pub worktree_uuid: String,
    pub graph: SessionGraph,
    pub revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery_reason: Option<String>,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WriteScopeRequestRecord {
    pub request_id: String,
    pub state: WriteScopeRequestState,
    pub revision: u64,
    pub requester_agent_uuid: String,
    pub node_uuid: String,
    pub worktree_uuid: String,
    pub worktree_generation: u64,
    pub scope_version: u64,
    pub permission_epoch: u64,
    pub delta_digest: String,
    pub requested_scopes: Vec<ScopeEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_node_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub approved_overlaps: Vec<ConflictPair>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

fn validate_scope_entry(entry: &ScopeEntry, request_id: &str) -> Result<(), RpcError> {
    let raw = match entry {
        ScopeEntry::WholeTree => return Ok(()),
        ScopeEntry::File(p) | ScopeEntry::Dir(p) | ScopeEntry::Pattern(p) => p,
    };
    let normalized = normalize_scope_path(raw).map_err(|err| {
        RpcError::new(
            KIND_RECOVERY_REQUIRED,
            format!("write-scope request {request_id} has invalid path {raw:?}: {}", err.message),
            "stop startup in recovery barrier and inspect core-state.json",
        )
    })?;
    if normalized != *raw {
        return Err(RpcError::new(
            KIND_RECOVERY_REQUIRED,
            format!("write-scope request {request_id} path {raw:?} is not normalized ({normalized:?})"),
            "store normalized relative paths without redundant segments",
        ));
    }
    Ok(())
}

impl CoreStore {
    pub fn session(&self, session_uuid: &str) -> Option<&SessionRecord> {
        self.state.sessions.get(session_uuid)
    }

    pub fn sessions(&self) -> &std::collections::BTreeMap<String, SessionRecord> {
        &self.state.sessions
    }

    pub fn insert_session(&mut self, session: SessionRecord) -> Result<(), RpcError> {
        if session.session_uuid.trim().is_empty() {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                "session_uuid must not be empty",
                "allocate a session UUID before inserting",
            ));
        }
        if session.worktree_uuid.trim().is_empty() {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("session {} worktree_uuid must not be empty", session.session_uuid),
                "bind the session to an authenticated worktree UUID",
            ));
        }
        if self.state.sessions.contains_key(&session.session_uuid) {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("session {} already exists", session.session_uuid),
                "use a fresh session UUID or transition the existing record",
            ));
        }
        for node_id in &session.graph.nodes {
            if !self.state.nodes.contains_key(node_id) {
                return Err(not_found("node", node_id));
            }
        }
        validate_session_tree(&session.graph).map_err(SessionTreeError::into_rpc)?;
        self.state.sessions.insert(session.session_uuid.clone(), session);
        Ok(())
    }

    pub fn tx_session_event(
        &mut self,
        session_uuid: &str,
        expected_revision: u64,
        event: SessionEvent,
        ctx: SessionTransitionContext,
        recovery_reason: Option<String>,
    ) -> Result<SessionRecord, RpcError> {
        let mut session =
            self.state.sessions.get(session_uuid).ok_or_else(|| not_found("session", session_uuid))?.clone();
        if session.revision != expected_revision {
            return Err(revision_conflict("session", session_uuid, expected_revision, session.revision));
        }
        let next = transition_session(session.state, event, ctx)?;
        session.state = next;
        if let Some(reason) = recovery_reason {
            session.recovery_reason = Some(reason);
        } else if next == SessionState::Active {
            session.recovery_reason = None;
        }
        session.revision = session.revision.saturating_add(1);
        self.state.sessions.insert(session.session_uuid.clone(), session.clone());
        Ok(session)
    }

    pub fn tx_session_add_edge(
        &mut self,
        session_uuid: &str,
        expected_revision: u64,
        edge: SessionEdge,
    ) -> Result<SessionRecord, RpcError> {
        let mut session =
            self.state.sessions.get(session_uuid).ok_or_else(|| not_found("session", session_uuid))?.clone();
        if session.revision != expected_revision {
            return Err(revision_conflict("session", session_uuid, expected_revision, session.revision));
        }
        if session.state == SessionState::Closed {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("session {session_uuid} is closed and cannot accept edges"),
                "do not mutate a terminal session graph",
            ));
        }
        if session.graph.edges.contains(&edge) {
            return Ok(session);
        }
        if !self.state.nodes.contains_key(&edge.from_node) {
            return Err(not_found("node", &edge.from_node));
        }
        if !self.state.nodes.contains_key(&edge.to_node) {
            return Err(not_found("node", &edge.to_node));
        }
        if edge.kind == SessionEdgeKind::MainParent {
            session.graph.nodes.insert(edge.to_node.clone());
        }
        session.graph.edges.push(edge);
        validate_session_tree(&session.graph).map_err(SessionTreeError::into_rpc)?;
        session.revision = session.revision.saturating_add(1);
        self.state.sessions.insert(session.session_uuid.clone(), session.clone());
        Ok(session)
    }

    pub fn write_scope_request(&self, request_id: &str) -> Option<&WriteScopeRequestRecord> {
        self.state.write_scope_requests.get(request_id)
    }

    pub fn write_scope_requests(&self) -> &std::collections::BTreeMap<String, WriteScopeRequestRecord> {
        &self.state.write_scope_requests
    }

    pub fn insert_write_scope_request(&mut self, req: WriteScopeRequestRecord) -> Result<(), RpcError> {
        if req.request_id.trim().is_empty()
            || req.worktree_uuid.trim().is_empty()
            || req.delta_digest.trim().is_empty()
            || req.requested_scopes.is_empty()
        {
            return Err(RpcError::invalid_params(
                "write-scope request requires non-empty request_id, worktree_uuid, delta_digest, and requested_scopes",
            ));
        }
        if req.state != WriteScopeRequestState::Pending {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("write-scope request {} must start pending, found {:?}", req.request_id, req.state),
                "insert new write-scope requests in pending state only",
            ));
        }
        if self.state.write_scope_requests.contains_key(&req.request_id) {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("write-scope request {} already exists", req.request_id),
                "transition the existing request instead of inserting a duplicate",
            ));
        }
        if !self.state.agents.contains_key(&req.requester_agent_uuid) {
            return Err(not_found("agent", &req.requester_agent_uuid));
        }
        if !self.state.nodes.contains_key(&req.node_uuid) {
            return Err(not_found("node", &req.node_uuid));
        }
        if let Some(decision_node) = req.decision_node_uuid.as_deref()
            && !self.state.nodes.contains_key(decision_node)
        {
            return Err(not_found("node", decision_node));
        }
        for entry in &req.requested_scopes {
            validate_scope_entry(entry, &req.request_id)?;
        }
        self.state.write_scope_requests.insert(req.request_id.clone(), req);
        Ok(())
    }

    pub fn tx_write_scope_request_event(
        &mut self,
        request_id: &str,
        expected_revision: u64,
        event: WriteScopeRequestEvent,
        ctx: WriteScopeRequestContext,
        approved_overlaps: Option<Vec<ConflictPair>>,
        reason: Option<String>,
    ) -> Result<WriteScopeRequestRecord, RpcError> {
        let mut req = self
            .state
            .write_scope_requests
            .get(request_id)
            .ok_or_else(|| not_found("write_scope_request", request_id))?
            .clone();
        if req.revision != expected_revision {
            return Err(revision_conflict("write_scope_request", request_id, expected_revision, req.revision));
        }
        req.state = transition_write_scope_request(req.state, event, ctx)?;
        if event == WriteScopeRequestEvent::Approve
            && let Some(overlaps) = approved_overlaps
        {
            req.approved_overlaps = overlaps;
        }
        if let Some(reason) = reason {
            req.reason = Some(reason);
        }
        req.revision = req.revision.saturating_add(1);
        self.state.write_scope_requests.insert(req.request_id.clone(), req.clone());
        Ok(req)
    }

    pub(crate) fn validate_sessions(&self) -> Result<(), RpcError> {
        for (key, session) in &self.state.sessions {
            if key != &session.session_uuid || session.session_uuid.trim().is_empty() {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("session key {key:?} does not match session_uuid {:?}", session.session_uuid),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if session.worktree_uuid.trim().is_empty() {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("session {key} is missing worktree_uuid"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            for node_id in &session.graph.nodes {
                if !self.state.nodes.contains_key(node_id) {
                    return Err(RpcError::new(
                        KIND_RECOVERY_REQUIRED,
                        format!("session {key} references missing node {node_id}"),
                        "stop startup in recovery barrier and inspect core-state.json",
                    ));
                }
            }
            validate_session_tree(&session.graph).map_err(SessionTreeError::into_rpc)?;
        }
        Ok(())
    }

    pub(crate) fn validate_write_scope_requests(&self) -> Result<(), RpcError> {
        for (key, req) in &self.state.write_scope_requests {
            if key != &req.request_id || req.request_id.trim().is_empty() {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("write_scope_request key {key:?} does not match request_id {:?}", req.request_id),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if req.worktree_uuid.trim().is_empty()
                || req.delta_digest.trim().is_empty()
                || req.requested_scopes.is_empty()
            {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("write_scope_request {key} is missing required worktree, digest, or scopes"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if !self.state.agents.contains_key(&req.requester_agent_uuid) {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("write_scope_request {key} references missing agent {}", req.requester_agent_uuid),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if !self.state.nodes.contains_key(&req.node_uuid) {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("write_scope_request {key} references missing node {}", req.node_uuid),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if let Some(decision_node) = req.decision_node_uuid.as_deref()
                && !self.state.nodes.contains_key(decision_node)
            {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("write_scope_request {key} references missing decision node {decision_node}"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            for entry in &req.requested_scopes {
                validate_scope_entry(entry, key)?;
            }
        }
        Ok(())
    }
}
