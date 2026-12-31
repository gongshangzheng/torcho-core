//! Persistence, CAS transitions, and protected-checkout/swapped-directory guards.

use super::{CoreStore, KIND_RECOVERY_REQUIRED, not_found};
use crate::orchestration::core_sm::{AgentState, KIND_INVALID_TRANSITION, KIND_RESERVATION_CONFLICT};
use crate::orchestration::session_root::{SessionState, WorktreeIdentity, require_unprotected_checkout};
use crate::orchestration::types::{RepoRecord, WorkspaceRecord};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const KIND_WORKSPACE_MISMATCH: &str = "workspace_mismatch";

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorktreeRecord {
    pub worktree_uuid: String,
    pub generation: u64,
    pub repo_id: String,
    pub path: String,
    pub branch: String,
    pub created_ms: u64,
    pub common_dir: String,
    pub name: String,
    pub machine_id: String,
    pub protected: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_identity: Option<String>,
}

impl WorktreeRecord {
    pub fn as_identity(&self) -> Option<WorktreeIdentity> {
        let remote_identity = self.remote_identity.as_deref()?.to_string();
        Some(WorktreeIdentity {
            worktree_uuid: self.worktree_uuid.clone(),
            generation: self.generation,
            repo_id: self.repo_id.clone(),
            top_level: self.path.clone(),
            remote_identity,
            git_common_dir: self.common_dir.clone(),
            machine_id: self.machine_id.clone(),
            protected: self.protected,
        })
    }

    pub fn from_legacy(legacy: &WorkspaceRecord, machine_id: &str, protected: bool) -> Self {
        Self {
            worktree_uuid: legacy.workspace_id.clone(),
            generation: legacy.generation,
            repo_id: legacy.repo_id.clone(),
            path: legacy.path.clone(),
            branch: legacy.branch.clone(),
            created_ms: legacy.created_ms,
            common_dir: legacy.common_dir.clone(),
            name: legacy.name.clone(),
            machine_id: machine_id.to_string(),
            protected,
            remote_identity: None,
        }
    }

    fn has_blank_required_field(&self) -> bool {
        self.worktree_uuid.trim().is_empty()
            || self.repo_id.trim().is_empty()
            || self.path.trim().is_empty()
            || self.common_dir.trim().is_empty()
            || self.name.trim().is_empty()
            || self.machine_id.trim().is_empty()
    }
}

fn generation_mismatch(worktree_uuid: &str, expected: u64, actual: u64) -> RpcError {
    RpcError::new(
        KIND_WORKSPACE_MISMATCH,
        format!("worktree {worktree_uuid} generation mismatch: expected {expected}, found {actual}"),
        "reload the worktree record and retry against the latest generation",
    )
}

impl CoreStore {
    pub fn worktree(&self, worktree_uuid: &str) -> Option<&WorktreeRecord> {
        self.state.worktrees.get(worktree_uuid)
    }

    pub fn worktrees(&self) -> &BTreeMap<String, WorktreeRecord> {
        &self.state.worktrees
    }

    pub fn repo(&self, repo_id: &str) -> Option<&RepoRecord> {
        self.state.repos.get(repo_id)
    }

    pub fn repos(&self) -> &BTreeMap<String, RepoRecord> {
        &self.state.repos
    }

    pub fn sync_from_legacy_table(
        &mut self,
        repos: &BTreeMap<String, RepoRecord>,
        workspaces: &BTreeMap<String, WorkspaceRecord>,
        default_machine_id: &str,
    ) -> Result<(), RpcError> {
        self.state.repos = repos.clone();
        let mut next = BTreeMap::new();
        for (id, ws) in workspaces {
            let record = match self.state.worktrees.get(id) {
                Some(existing) => WorktreeRecord {
                    worktree_uuid: ws.workspace_id.clone(),
                    generation: ws.generation,
                    repo_id: ws.repo_id.clone(),
                    path: ws.path.clone(),
                    branch: ws.branch.clone(),
                    created_ms: ws.created_ms,
                    common_dir: ws.common_dir.clone(),
                    name: ws.name.clone(),
                    machine_id: existing.machine_id.clone(),
                    protected: existing.protected,
                    remote_identity: existing.remote_identity.clone(),
                },
                None => WorktreeRecord::from_legacy(ws, default_machine_id, false),
            };
            next.insert(id.clone(), record);
        }
        let mut handles = self.state.worktree_handles.clone();
        let mut retired = self.state.retired_worktree_handles.clone();
        for removed in self.state.worktrees.keys().filter(|id| !next.contains_key(*id)) {
            if let Some(handle) = handles.remove(removed) {
                retired.insert(handle);
            }
        }
        for worktree_uuid in next.keys() {
            super::bind_semantic_handle(&mut handles, &retired, "worktree", worktree_uuid)?;
        }
        self.state.worktrees = next;
        self.state.worktree_handles = handles;
        self.state.retired_worktree_handles = retired;
        Ok(())
    }

    pub fn validate_repos(&self) -> Result<(), RpcError> {
        for (key, repo) in &self.state.repos {
            if key != &repo.repo_id
                || repo.repo_id.trim().is_empty()
                || repo.name.trim().is_empty()
                || repo.common_dir.trim().is_empty()
            {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("repo entry {key:?} has mismatched key or blank required field"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
        }
        Ok(())
    }

    pub fn insert_worktree(&mut self, record: WorktreeRecord) -> Result<(), RpcError> {
        if record.has_blank_required_field() {
            return Err(RpcError::invalid_params(
                "worktree record requires non-empty worktree_uuid, repo_id, path, common_dir, name, and machine_id",
            ));
        }
        if self.state.worktrees.contains_key(&record.worktree_uuid) {
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("worktree {} already exists", record.worktree_uuid),
                "use a fresh worktree_uuid or update the existing record",
            ));
        }
        let mut handles = self.state.worktree_handles.clone();
        super::bind_semantic_handle(
            &mut handles,
            &self.state.retired_worktree_handles,
            "worktree",
            &record.worktree_uuid,
        )?;
        self.state.worktrees.insert(record.worktree_uuid.clone(), record);
        self.state.worktree_handles = handles;
        Ok(())
    }

    pub fn tx_worktree_update_branch(
        &mut self,
        worktree_uuid: &str,
        expected_generation: u64,
        next_branch: String,
    ) -> Result<WorktreeRecord, RpcError> {
        let record = self.state.worktrees.get_mut(worktree_uuid).ok_or_else(|| not_found("worktree", worktree_uuid))?;
        if record.generation != expected_generation {
            return Err(generation_mismatch(worktree_uuid, expected_generation, record.generation));
        }
        record.branch = next_branch;
        record.generation = record.generation.saturating_add(1);
        Ok(record.clone())
    }

    pub fn tx_worktree_remove(
        &mut self,
        worktree_uuid: &str,
        expected_generation: u64,
        observed_common_dir: &str,
    ) -> Result<WorktreeRecord, RpcError> {
        let record = self.state.worktrees.get(worktree_uuid).ok_or_else(|| not_found("worktree", worktree_uuid))?;
        if record.generation != expected_generation {
            return Err(generation_mismatch(worktree_uuid, expected_generation, record.generation));
        }
        let guard_identity = WorktreeIdentity {
            worktree_uuid: record.worktree_uuid.clone(),
            generation: record.generation,
            repo_id: record.repo_id.clone(),
            top_level: record.path.clone(),
            remote_identity: record.remote_identity.clone().unwrap_or_default(),
            git_common_dir: record.common_dir.clone(),
            machine_id: record.machine_id.clone(),
            protected: record.protected,
        };
        require_unprotected_checkout(&guard_identity, "remove")?;
        if observed_common_dir != record.common_dir {
            return Err(RpcError::new(
                KIND_WORKSPACE_MISMATCH,
                format!(
                    "worktree {worktree_uuid} path {} resolved to common_dir {observed_common_dir:?}, expected {:?}",
                    record.path, record.common_dir
                ),
                "inspect the checkout before retrying removal",
            ));
        }
        if self.state.worktree_bindings.contains_key(worktree_uuid) {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                format!("worktree {worktree_uuid} still has an active binding"),
                "release active bindings before removing the worktree",
            ));
        }
        if self.state.agents.values().any(|agent| {
            agent.worktree_uuid.as_deref() == Some(worktree_uuid)
                && matches!(agent.state, AgentState::Ready | AgentState::Idle | AgentState::Active)
        }) {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                format!("worktree {worktree_uuid} is still referenced by a live agent"),
                "retire or fail live agents bound to this worktree before removal",
            ));
        }
        if self
            .state
            .sessions
            .values()
            .any(|session| session.worktree_uuid == worktree_uuid && session.state != SessionState::Closed)
        {
            return Err(RpcError::new(
                KIND_RESERVATION_CONFLICT,
                format!("worktree {worktree_uuid} is still referenced by a non-closed session"),
                "close sessions referencing this worktree before removal",
            ));
        }
        let removed = self.state.worktrees.remove(worktree_uuid).expect("worktree checked above");
        self.retire_worktree_handle(worktree_uuid);
        Ok(removed)
    }

    pub fn validate_worktrees(&self) -> Result<(), RpcError> {
        for (key, record) in &self.state.worktrees {
            if key != &record.worktree_uuid || record.has_blank_required_field() {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("worktree entry {key:?} has mismatched key or blank required field"),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
        }
        Ok(())
    }

    pub fn check_worktree_references(&self) -> Result<(), RpcError> {
        check_references_against(&self.state.worktrees, self)
    }

}

fn check_references_against(worktrees: &BTreeMap<String, WorktreeRecord>, store: &CoreStore) -> Result<(), RpcError> {
    for wt in store.state.worktree_bindings.keys() {
        if !worktrees.contains_key(wt) {
            return Err(RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!("worktree_bindings references missing worktree {wt}"),
                "stop startup in recovery barrier and restore or cut over worktree records",
            ));
        }
    }
    for agent in store.state.agents.values() {
        if let Some(wt) = agent.worktree_uuid.as_deref()
            && !worktrees.contains_key(wt)
        {
            return Err(RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!("agent {} references missing worktree {wt}", agent.agent_uuid),
                "stop startup in recovery barrier and restore or cut over worktree records",
            ));
        }
    }
    for session in store.state.sessions.values() {
        if !worktrees.contains_key(&session.worktree_uuid) {
            return Err(RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!("session {} references missing worktree {}", session.session_uuid, session.worktree_uuid),
                "stop startup in recovery barrier and restore or cut over worktree records",
            ));
        }
    }
    for req in store.state.write_scope_requests.values() {
        if !worktrees.contains_key(&req.worktree_uuid) {
            return Err(RpcError::new(
                KIND_RECOVERY_REQUIRED,
                format!("write_scope_request {} references missing worktree {}", req.request_id, req.worktree_uuid),
                "stop startup in recovery barrier and restore or cut over worktree records",
            ));
        }
    }
    Ok(())
}
