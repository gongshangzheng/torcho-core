//! Pure IO-free domain model and FSM for Session execution roots, closed
//! main-parent vs association edges, Worktree identity/protection guards,
//! no-cache remote Git identity policy, and per-Change personal work dirs.

use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

pub const KIND_INVALID_TRANSITION: &str = "invalid_transition";
pub const KIND_SESSION_TREE_INVALID: &str = "session_tree_invalid";
pub const KIND_PROTECTED_CHECKOUT: &str = "protected_checkout";
pub const KIND_IDENTITY_UNVERIFIED: &str = "runtime_unavailable";
pub const KIND_PERSONAL_DIR_DENIED: &str = "permission_denied";

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    Active,
    Recovering,
    Draining,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionEvent {
    Restart,
    CloseRequested,
    EdgesResolved,
    Unrecoverable,
    NewAuthorizedChild,
    LastChildSettled,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SessionTransitionContext {
    pub unresolved_child_or_edge: bool,
    pub children_observed_terminal_or_released: bool,
    pub no_orphan_and_leases_readable: bool,
    pub owner_approval_and_evidence_retained: bool,
    pub close_not_committed: bool,
    pub no_orphan_or_unknown_lease: bool,
}

/// Closed transition table matching `fsms/session-root.mmd`.
pub fn transition_session(
    state: SessionState,
    event: SessionEvent,
    ctx: SessionTransitionContext,
) -> Result<SessionState, RpcError> {
    let denied = |reason: &str| {
        Err(RpcError::new(
            KIND_INVALID_TRANSITION,
            format!("session transition {:?} -> {:?} refused: {reason}", state, event),
            "resolve session guards before retrying",
        ))
    };
    match (state, event) {
        (SessionState::Active, SessionEvent::Restart) => {
            if ctx.unresolved_child_or_edge {
                Ok(SessionState::Recovering)
            } else {
                denied("no unresolved child or edge")
            }
        }
        (SessionState::Active, SessionEvent::CloseRequested) => {
            if ctx.children_observed_terminal_or_released {
                Ok(SessionState::Draining)
            } else {
                denied("children are not yet observed terminal or explicitly released")
            }
        }
        (SessionState::Recovering, SessionEvent::EdgesResolved) => {
            if ctx.no_orphan_and_leases_readable {
                Ok(SessionState::Active)
            } else {
                denied("orphan node remains or leases are unreadable")
            }
        }
        (SessionState::Recovering, SessionEvent::Unrecoverable) => {
            if ctx.owner_approval_and_evidence_retained {
                Ok(SessionState::Closed)
            } else {
                denied("owner approval and retained evidence are required")
            }
        }
        (SessionState::Draining, SessionEvent::NewAuthorizedChild) => {
            if ctx.close_not_committed {
                Ok(SessionState::Active)
            } else {
                denied("session close is already committed")
            }
        }
        (SessionState::Draining, SessionEvent::LastChildSettled) => {
            if ctx.no_orphan_or_unknown_lease {
                Ok(SessionState::Closed)
            } else {
                denied("orphan node or unknown lease remains")
            }
        }
        (SessionState::Closed, _) => denied("session is terminal"),
        _ => denied("event is not valid in current session state"),
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum SessionEdgeKind {
    MainParent,
    Association,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields)]
pub struct SessionEdge {
    pub from_node: String,
    pub to_node: String,
    pub kind: SessionEdgeKind,
    pub reason: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SessionGraph {
    pub root_node: String,
    pub nodes: BTreeSet<String>,
    pub edges: Vec<SessionEdge>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionTreeError {
    MissingRoot(String),
    DanglingEdge { from_node: String, to_node: String },
    RootHasMainParent(String),
    OrphanNode(String),
    DuplicateMainParent { node: String, parents: Vec<String> },
    MainParentCycle { node: String },
}

impl SessionTreeError {
    pub fn into_rpc(self) -> RpcError {
        let message = match self {
            Self::MissingRoot(root) => format!("session root node {root:?} is missing"),
            Self::DanglingEdge { from_node, to_node } => {
                format!("session edge {from_node:?} -> {to_node:?} references an unknown node")
            }
            Self::RootHasMainParent(root) => format!("session root node {root:?} cannot have a main parent"),
            Self::OrphanNode(node) => format!("derived node {node:?} has no reachable main parent"),
            Self::DuplicateMainParent { node, parents } => {
                format!("derived node {node:?} has multiple main parents: {}", parents.join(", "))
            }
            Self::MainParentCycle { node } => format!("main-parent cycle detected at node {node:?}"),
        };
        RpcError::new(KIND_SESSION_TREE_INVALID, message, "enter session recovery and retain evidence")
    }
}

/// Validates that every derived node has exactly one main-parent edge reachable
/// from `root_node`, with zero dangling edges, zero duplicates, and zero cycles.
/// Association edges never replace or satisfy main-parent requirements.
pub fn validate_session_tree(graph: &SessionGraph) -> Result<(), SessionTreeError> {
    if !graph.nodes.contains(&graph.root_node) {
        return Err(SessionTreeError::MissingRoot(graph.root_node.clone()));
    }
    let mut main_parents: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for edge in &graph.edges {
        if !graph.nodes.contains(&edge.from_node) || !graph.nodes.contains(&edge.to_node) {
            return Err(SessionTreeError::DanglingEdge {
                from_node: edge.from_node.clone(),
                to_node: edge.to_node.clone(),
            });
        }
        if edge.kind == SessionEdgeKind::MainParent {
            main_parents.entry(edge.to_node.clone()).or_default().push(edge.from_node.clone());
        }
    }
    if main_parents.contains_key(&graph.root_node) {
        return Err(SessionTreeError::RootHasMainParent(graph.root_node.clone()));
    }
    let mut parent_of: BTreeMap<&str, &str> = BTreeMap::new();
    for node in &graph.nodes {
        if node == &graph.root_node {
            continue;
        }
        match main_parents.get(node).map(Vec::as_slice) {
            None | Some([]) => return Err(SessionTreeError::OrphanNode(node.clone())),
            Some([parent]) => {
                parent_of.insert(node.as_str(), parent.as_str());
            }
            Some(parents) => {
                return Err(SessionTreeError::DuplicateMainParent { node: node.clone(), parents: parents.to_vec() });
            }
        }
    }
    for node in &graph.nodes {
        if node == &graph.root_node {
            continue;
        }
        let mut cursor = node.as_str();
        let mut seen = BTreeSet::new();
        while cursor != graph.root_node {
            if !seen.insert(cursor) {
                return Err(SessionTreeError::MainParentCycle { node: cursor.to_string() });
            }
            let Some(&parent) = parent_of.get(cursor) else {
                return Err(SessionTreeError::OrphanNode(cursor.to_string()));
            };
            cursor = parent;
        }
    }
    Ok(())
}

/// Settled policy: remote Git identity is never cached; callers always
/// re-verify machine and Worktree identity and fail closed when unreachable.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RemoteGitIdentityPolicy {
    NoCache,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorktreeIdentity {
    pub worktree_uuid: String,
    pub generation: u64,
    pub repo_id: String,
    pub top_level: String,
    pub remote_identity: String,
    pub git_common_dir: String,
    pub machine_id: String,
    pub protected: bool,
}

impl WorktreeIdentity {
    pub fn registration_key(&self) -> (&str, &str, &str) {
        (&self.repo_id, &self.top_level, &self.remote_identity)
    }

    pub fn verify_live(
        &self,
        policy: RemoteGitIdentityPolicy,
        observed: Option<(&str, &str, &str, &str)>,
    ) -> Result<(), RpcError> {
        let RemoteGitIdentityPolicy::NoCache = policy;
        let Some((machine_id, top_level, remote_identity, git_common_dir)) = observed else {
            return Err(RpcError::new(
                KIND_IDENTITY_UNVERIFIED,
                format!("cannot verify live Git identity for worktree {}", self.worktree_uuid),
                "ensure the target machine and checkout are reachable and retry",
            ));
        };
        if machine_id != self.machine_id
            || top_level != self.top_level
            || remote_identity != self.remote_identity
            || git_common_dir != self.git_common_dir
        {
            return Err(RpcError::new(
                "workspace_mismatch",
                format!("worktree {} identity changed on live checkout", self.worktree_uuid),
                "inspect the checkout before retrying any mutation",
            ));
        }
        Ok(())
    }
}

pub fn require_unprotected_checkout(worktree: &WorktreeIdentity, action: &str) -> Result<(), RpcError> {
    if worktree.protected {
        return Err(RpcError::new(
            KIND_PROTECTED_CHECKOUT,
            format!("cannot {action} protected main checkout {}", worktree.worktree_uuid),
            "target an isolated managed worktree instead of the main checkout",
        ));
    }
    Ok(())
}

/// Validates and constructs the isolated personal directory path for an Agent
/// bound to a Change: `<change>/workspace/<agent-handle>/`.
pub fn personal_work_dir(change: Option<&str>, agent_handle: &str) -> Result<String, RpcError> {
    let Some(change) = change.map(str::trim).filter(|c| !c.is_empty()) else {
        return Err(RpcError::new(
            KIND_PERSONAL_DIR_DENIED,
            "personal work directory requires a bound change",
            "bind the agent to a change before requesting workspace/<agent-handle>/",
        ));
    };
    if !is_safe_segment(change) || !is_safe_segment(agent_handle) {
        return Err(RpcError::new(
            KIND_PERSONAL_DIR_DENIED,
            format!("invalid change {change:?} or agent handle {agent_handle:?} for personal work directory"),
            "use plain single-segment identifiers without slashes or dot segments",
        ));
    }
    Ok(format!("{change}/workspace/{agent_handle}"))
}

/// Ensures a target relative path stays strictly inside `<change>/workspace/<agent-handle>/`.
pub fn validate_personal_access(
    bound_change: Option<&str>,
    owner_handle: &str,
    rel_path: &str,
) -> Result<String, RpcError> {
    let root = personal_work_dir(bound_change, owner_handle)?;
    let normalized = crate::orchestration::write_scope::normalize_scope_path(rel_path)?;
    let prefix = format!("{root}/");
    if !normalized.starts_with(&prefix) {
        return Err(RpcError::new(
            KIND_PERSONAL_DIR_DENIED,
            format!("path {normalized:?} escapes personal work directory {root:?}"),
            "write only under your own change workspace/<agent-handle>/ directory",
        ));
    }
    Ok(normalized)
}

fn is_safe_segment(seg: &str) -> bool {
    !seg.is_empty()
        && seg != "."
        && seg != ".."
        && !seg.contains(['/', '\\', '\0'])
        && seg.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

#[cfg(test)]
mod tests;
