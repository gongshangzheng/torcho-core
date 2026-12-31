//! Durable downward Worktree file grants, strict permission-subset and
//! sandbox-confirmation guards, direct-parent derived access, and write-domain
//! conflict checks for Worktree file read/write operations in `CoreStore` v6.

use super::{CoreStore, KIND_RECOVERY_REQUIRED, not_found};
use crate::orchestration::core_sm::{AgentState, KIND_INVALID_TRANSITION};
use crate::orchestration::session_root::{WorktreeIdentity, require_unprotected_checkout};
use crate::orchestration::write_scope::{
    KIND_FORCE_UNAUTHORIZED, KIND_INVALID_SCOPE, KIND_WRITE_CONFLICT, ScopeEntry, ScopeIntersection,
    ensure_strict_subset, normalize_scope_path, require_sandbox_policy, scope_intersection,
};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FileAccessOp {
    Read,
    Write,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WorktreeFileGrant {
    pub grant_id: String,
    pub grantor_agent_uuid: String,
    pub grantee_agent_uuid: String,
    pub machine_id: String,
    pub worktree_uuid: String,
    pub worktree_generation: u64,
    pub path: String,
    pub is_dir: bool,
    pub ops: Vec<FileAccessOp>,
    pub delegable: bool,
    pub active: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrantWorktreeFileTx {
    pub grant_id: String,
    pub grantor_agent_uuid: String,
    pub grantee_agent_uuid: String,
    pub machine_id: String,
    pub worktree_uuid: String,
    pub worktree_generation: u64,
    pub path: String,
    pub is_dir: bool,
    pub ops: Vec<FileAccessOp>,
    pub delegable: bool,
    pub grantor_permissions: BTreeSet<String>,
    pub grantee_permissions: BTreeSet<String>,
    pub parent_sandboxed: bool,
    pub child_sandbox_policy: Option<String>,
    pub sandbox_policy_parse_ok: bool,
    pub sandbox_platform_supported: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorktreeFileAuthResult {
    pub worktree_uuid: String,
    pub worktree_generation: u64,
    pub machine_id: String,
    pub worktree_path: String,
    pub normalized_path: String,
}

fn is_forbidden_worktree_path(norm: &str) -> bool {
    let first = norm.split('/').next().unwrap_or(norm);
    if first == ".git" {
        return true;
    }
    let last = norm.rsplit('/').next().unwrap_or(norm);
    matches!(last, "core-state.json" | "authorities.json" | "coordinator.token" | "credentials" | ".worktree.json")
}

pub fn validate_worktree_rel_path(raw: &str) -> Result<String, RpcError> {
    let norm = normalize_scope_path(raw)?;
    if is_forbidden_worktree_path(&norm) {
        return Err(RpcError::new(
            KIND_FORCE_UNAUTHORIZED,
            format!("path {norm:?} targets protected git metadata, session private state, or credentials"),
            "target only working files inside the worktree",
        ));
    }
    Ok(norm)
}

fn covers_path(grant: &WorktreeFileGrant, target_norm: &str) -> bool {
    if grant.is_dir {
        target_norm == grant.path
            || target_norm.strip_prefix(&grant.path).is_some_and(|rest| rest.starts_with('/'))
    } else {
        target_norm == grant.path
    }
}

impl CoreStore {
    fn worktree_path_for_verify_run(
        &self,
        assignment: &crate::orchestration::verifier_assignment::VerifierAssignment,
    ) -> Option<String> {
        let run = self.state.runs.get(&assignment.verify_run_id)?;
        let worktree_uuid = run.workspace_id.as_deref()?;
        self.state.worktrees.get(worktree_uuid).map(|worktree| worktree.path.clone())
    }

    /// A verifier may write only its own `<change>/workspace/<agent-handle>/`
    /// directory; every delivery, Git, state, evidence, or secret path is
    /// refused even when the caller otherwise holds a worktree write grant.
    pub fn authorize_verifier_file_write(
        &self,
        agent_uuid: &str,
        worktree_uuid: &str,
        raw_path: &str,
        caller_handle: Option<&str>,
    ) -> Result<(), RpcError> {
        let assignments: Vec<_> = self
            .state
            .verifier_assignments
            .values()
            .filter(|assignment| assignment.is_active() && assignment.verifier_agent_uuid == agent_uuid)
            .collect();
        if assignments.is_empty() {
            return Ok(());
        }
        let handle = caller_handle.unwrap_or_default();
        for assignment in assignments {
            let bound_worktree =
                self.state.runs.get(&assignment.verify_run_id).and_then(|run| run.workspace_id.as_deref());
            if bound_worktree != Some(worktree_uuid) {
                continue;
            }
            let change = crate::orchestration::verifier_assignment::bound_change(&assignment.task_key);
            if crate::orchestration::session_root::validate_personal_access(change, handle, raw_path).is_ok() {
                return Ok(());
            }
        }
        Err(RpcError::new(
            KIND_FORCE_UNAUTHORIZED,
            format!(
                "verifier {handle:?} may write only its own change workspace directory, not {raw_path:?}"
            ),
            "keep delivery, test, documentation, evidence, and task-state paths read-only; write notes under <change>/workspace/<agent-handle>/",
        ))
    }

    /// Raw file APIs carry no caller identity, so any absolute path inside a
    /// worktree bound to an active verifier assignment is refused unless it is
    /// inside that verifier's personal directory.
    pub fn guard_raw_write_inside_verifier_worktree(
        &self,
        absolute_path: &Path,
        resolve_handle: impl Fn(&str) -> Option<String>,
    ) -> Result<(), RpcError> {
        let target = crate::orchestration::workspace::canonicalize_with_ancestor(absolute_path).map_err(|error| {
            RpcError::new(
                KIND_FORCE_UNAUTHORIZED,
                format!(
                    "cannot prove raw write {} stays outside an active verifier worktree: {}",
                    absolute_path.display(),
                    error.message
                ),
                "use a normalized absolute path inside the target worktree or the verifier's personal directory",
            )
        })?;
        let mut inside_verifier_worktree = false;
        for assignment in self.state.verifier_assignments.values().filter(|assignment| assignment.is_active()) {
            let Some(worktree_path) = self.worktree_path_for_verify_run(assignment) else {
                continue;
            };
            let root = Path::new(&worktree_path).canonicalize().map_err(|error| {
                RpcError::new(
                    KIND_FORCE_UNAUTHORIZED,
                    format!(
                        "cannot resolve active verifier worktree {worktree_path} before raw write: {error}"
                    ),
                    "run `torcho doctor` and restore the verifier worktree before retrying",
                )
            })?;
            let Ok(relative) = target.strip_prefix(&root) else {
                continue;
            };
            inside_verifier_worktree = true;
            let handle = resolve_handle(&assignment.verifier_agent_uuid).unwrap_or_default();
            let change = crate::orchestration::verifier_assignment::bound_change(&assignment.task_key);
            if crate::orchestration::session_root::validate_personal_access(
                change,
                &handle,
                &relative.to_string_lossy(),
            )
            .is_ok()
            {
                return Ok(());
            }
        }
        if inside_verifier_worktree {
            return Err(RpcError::new(
                KIND_FORCE_UNAUTHORIZED,
                format!(
                    "path {} is inside an active verifier worktree and is not the verifier's personal directory",
                    absolute_path.display()
                ),
                "raw file writes refuse read-only verifier material; use the verifier's <change>/workspace/<agent-handle>/ directory",
            ));
        }
        Ok(())
    }

    pub fn guard_raw_file_inside_worktree(&self, path: &Path, operation: &str) -> Result<(), RpcError> {
        let target = resolve_raw_gate_path(path)?;
        for worktree in self.state.worktrees.values() {
            let root = resolve_raw_gate_path(Path::new(&worktree.path))?;
            if target.starts_with(&root) {
                return Err(RpcError::new(
                    KIND_FORCE_UNAUTHORIZED,
                    format!(
                        "raw file {operation} of {} is inside managed worktree {}",
                        path.display(),
                        worktree.worktree_uuid
                    ),
                    "use worktree.file_read or worktree.file_write with caller authorization",
                ));
            }
        }
        Ok(())
    }

    pub fn worktree_file_grants(&self) -> &[WorktreeFileGrant] {
        &self.state.worktree_file_grants
    }

    pub fn tx_grant_worktree_file(&mut self, tx: GrantWorktreeFileTx) -> Result<WorktreeFileGrant, RpcError> {
        if tx.grant_id.trim().is_empty() || tx.ops.is_empty() {
            return Err(RpcError::new(
                KIND_INVALID_SCOPE,
                "worktree file grant requires non-empty grant_id and at least one operation",
                "specify grant_id and read/write ops",
            ));
        }
        let norm_path = validate_worktree_rel_path(&tx.path)?;
        if let Some(existing) = self.state.worktree_file_grants.iter().find(|g| g.grant_id == tx.grant_id) {
            let matches = existing.grantor_agent_uuid == tx.grantor_agent_uuid
                && existing.grantee_agent_uuid == tx.grantee_agent_uuid
                && existing.machine_id == tx.machine_id
                && existing.worktree_uuid == tx.worktree_uuid
                && existing.worktree_generation == tx.worktree_generation
                && existing.path == norm_path
                && existing.is_dir == tx.is_dir
                && existing.ops == tx.ops
                && existing.delegable == tx.delegable;
            if matches {
                return Ok(existing.clone());
            }
            return Err(RpcError::new(
                KIND_INVALID_TRANSITION,
                format!("worktree file grant {} already exists with different parameters", tx.grant_id),
                "use a fresh grant_id for a distinct grant",
            ));
        }

        if !self.state.agents.contains_key(&tx.grantor_agent_uuid) {
            return Err(not_found("agent", &tx.grantor_agent_uuid));
        }
        let grantee =
            self.state.agents.get(&tx.grantee_agent_uuid).ok_or_else(|| not_found("agent", &tx.grantee_agent_uuid))?;
        if grantee.parent_agent_uuid.as_deref() != Some(tx.grantor_agent_uuid.as_str()) {
            return Err(RpcError::new(
                KIND_FORCE_UNAUTHORIZED,
                format!(
                    "agent {} is not a direct child of grantor {}",
                    tx.grantee_agent_uuid, tx.grantor_agent_uuid
                ),
                "downward worktree file grants target direct children only",
            ));
        }
        let wt = self.state.worktrees.get(&tx.worktree_uuid).ok_or_else(|| not_found("worktree", &tx.worktree_uuid))?;
        if wt.generation != tx.worktree_generation {
            return Err(RpcError::new(
                super::worktree::KIND_WORKSPACE_MISMATCH,
                format!("worktree {} generation mismatch: expected {}, found {}", tx.worktree_uuid, tx.worktree_generation, wt.generation),
                "reload the worktree record before issuing the grant",
            ));
        }
        if wt.machine_id != tx.machine_id {
            return Err(RpcError::new(
                "machine_unknown",
                format!("worktree {} belongs to machine {}, not {}", tx.worktree_uuid, wt.machine_id, tx.machine_id),
                "target the machine that owns this worktree",
            ));
        }
        ensure_strict_subset(&tx.grantor_permissions, &tx.grantee_permissions)?;
        require_sandbox_policy(
            tx.parent_sandboxed,
            tx.child_sandbox_policy.as_deref(),
            tx.sandbox_policy_parse_ok,
            tx.sandbox_platform_supported,
        )?;

        let mut ops = tx.ops;
        ops.dedup();
        let grant = WorktreeFileGrant {
            grant_id: tx.grant_id,
            grantor_agent_uuid: tx.grantor_agent_uuid,
            grantee_agent_uuid: tx.grantee_agent_uuid,
            machine_id: tx.machine_id,
            worktree_uuid: tx.worktree_uuid,
            worktree_generation: tx.worktree_generation,
            path: norm_path,
            is_dir: tx.is_dir,
            ops,
            delegable: tx.delegable,
            active: true,
        };
        self.state.worktree_file_grants.push(grant.clone());
        Ok(grant)
    }

    pub fn tx_revoke_worktree_file_grant(
        &mut self,
        grant_id: &str,
        sandbox_confirmed: bool,
    ) -> Result<WorktreeFileGrant, RpcError> {
        if !sandbox_confirmed {
            return Err(RpcError::new(
                KIND_FORCE_UNAUTHORIZED,
                format!("cannot confirm sandbox update for revoking worktree file grant {grant_id}"),
                "confirm sandbox enforcement update or perform a controlled restart before reporting revocation",
            ));
        }
        let grant = self
            .state
            .worktree_file_grants
            .iter_mut()
            .find(|g| g.grant_id == grant_id)
            .ok_or_else(|| not_found("worktree_file_grant", grant_id))?;
        grant.active = false;
        Ok(grant.clone())
    }

    pub fn authorize_worktree_file_access(
        &self,
        caller_agent_uuid: &str,
        worktree_uuid: &str,
        raw_path: &str,
        op: FileAccessOp,
        caller_node_uuid: Option<&str>,
        local_machine_id: &str,
        caller_handle: Option<&str>,
    ) -> Result<WorktreeFileAuthResult, RpcError> {
        let norm_path = validate_worktree_rel_path(raw_path)?;
        let wt = self.state.worktrees.get(worktree_uuid).ok_or_else(|| not_found("worktree", worktree_uuid))?;
        if wt.machine_id != local_machine_id {
            return Err(RpcError::new(
                "machine_unknown",
                format!(
                    "worktree {worktree_uuid} lives on machine {}, not local machine {local_machine_id}",
                    wt.machine_id
                ),
                "route the worktree file request to the owning machine",
            ));
        }
        let caller =
            self.state.agents.get(caller_agent_uuid).ok_or_else(|| not_found("agent", caller_agent_uuid))?;
        if !matches!(caller.state, AgentState::Ready | AgentState::Idle | AgentState::Active) {
            return Err(RpcError::new(
                KIND_FORCE_UNAUTHORIZED,
                format!("agent {caller_agent_uuid} is not active (state {})", caller.state.name()),
                "only live agents may access worktree files",
            ));
        }

        let is_self_bound = caller.worktree_uuid.as_deref() == Some(worktree_uuid);
        let is_direct_parent = self.state.agents.values().any(|child| {
            child.parent_agent_uuid.as_deref() == Some(caller_agent_uuid)
                && child.worktree_uuid.as_deref() == Some(worktree_uuid)
                && matches!(child.state, AgentState::Ready | AgentState::Idle | AgentState::Active)
        });
        let has_explicit_grant = self.state.worktree_file_grants.iter().any(|grant| {
            grant.active
                && grant.grantee_agent_uuid == caller_agent_uuid
                && grant.worktree_uuid == wt.worktree_uuid
                && grant.worktree_generation == wt.generation
                && grant.machine_id == wt.machine_id
                && grant.ops.contains(&op)
                && covers_path(grant, &norm_path)
        });

        if !is_self_bound && !is_direct_parent && !has_explicit_grant {
            return Err(RpcError::new(
                KIND_FORCE_UNAUTHORIZED,
                format!(
                    "agent {} lacks {op:?} access to {norm_path:?} in worktree {worktree_uuid}",
                    caller_handle.unwrap_or(&caller.agent_uuid)
                ),
                "request a direct downward grant or bind directly to the target worktree",
            ));
        }

        if op == FileAccessOp::Write {
            self.authorize_verifier_file_write(caller_agent_uuid, worktree_uuid, &norm_path, caller_handle)?;
            let guard = WorktreeIdentity {
                worktree_uuid: wt.worktree_uuid.clone(),
                generation: wt.generation,
                repo_id: wt.repo_id.clone(),
                top_level: wt.path.clone(),
                remote_identity: wt.remote_identity.clone().unwrap_or_default(),
                git_common_dir: wt.common_dir.clone(),
                machine_id: wt.machine_id.clone(),
                protected: wt.protected,
            };
            require_unprotected_checkout(&guard, "write")?;

            let target_entry = ScopeEntry::File(norm_path.clone());
            for claim in self.state.task_write_claims.values() {
                if claim.worktree_uuid != wt.worktree_uuid || claim.worktree_generation != wt.generation {
                    continue;
                }
                if caller_node_uuid.is_some_and(|n| n == claim.node_uuid) {
                    continue;
                }
                let intersects = claim
                    .scopes
                    .iter()
                    .any(|s| scope_intersection(s, &target_entry) != ScopeIntersection::None);
                if !intersects {
                    continue;
                }
                let overlap_ok = caller_node_uuid.is_some_and(|caller_node| {
                    self.state.approved_overlaps.iter().any(|rec| {
                        rec.pair.worktree_uuid == wt.worktree_uuid
                            && rec.pair.generation == wt.generation
                            && ((rec.pair.left_task == caller_node && rec.pair.right_task == claim.node_uuid)
                                || (rec.pair.right_task == caller_node && rec.pair.left_task == claim.node_uuid))
                            && !rec.pair.uncertain
                            && matches!(
                                ScopeEntry::from_raw(&rec.pair.intersection, true),
                                Ok(entry @ (ScopeEntry::WholeTree | ScopeEntry::Dir(_)))
                                    if matches!(
                                        scope_intersection(&entry, &target_entry),
                                        ScopeIntersection::Exact(_) | ScopeIntersection::WholeTree
                                    )
                            )
                    })
                });
                if !overlap_ok {
                    return Err(RpcError::new(
                        KIND_WRITE_CONFLICT,
                        format!(
                            "write domain conflict: {} vs {} @ {}[gen={}]: {norm_path}",
                            caller_handle.unwrap_or(&caller.agent_uuid),
                            claim.visible_handle,
                            wt.worktree_uuid,
                            wt.generation
                        ),
                        "wait for release or obtain an explicit overlap approval before writing",
                    ));
                }
            }
        }

        Ok(WorktreeFileAuthResult {
            worktree_uuid: wt.worktree_uuid.clone(),
            worktree_generation: wt.generation,
            machine_id: wt.machine_id.clone(),
            worktree_path: wt.path.clone(),
            normalized_path: norm_path,
        })
    }

    pub(crate) fn validate_worktree_file_grants(&self) -> Result<(), RpcError> {
        let mut seen = BTreeSet::new();
        for grant in &self.state.worktree_file_grants {
            if grant.grant_id.trim().is_empty() || !seen.insert(grant.grant_id.as_str()) {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("duplicate or empty worktree_file_grant id {:?}", grant.grant_id),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            if grant.ops.is_empty() || grant.worktree_uuid.trim().is_empty() || grant.machine_id.trim().is_empty() {
                return Err(RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("worktree_file_grant {} is missing ops, worktree_uuid, or machine_id", grant.grant_id),
                    "stop startup in recovery barrier and inspect core-state.json",
                ));
            }
            validate_worktree_rel_path(&grant.path).map_err(|err| {
                RpcError::new(
                    KIND_RECOVERY_REQUIRED,
                    format!("worktree_file_grant {} has invalid path {:?}: {}", grant.grant_id, grant.path, err.message),
                    "stop startup in recovery barrier and inspect core-state.json",
                )
            })?;
        }
        Ok(())
    }
}

fn resolve_raw_gate_path(path: &Path) -> Result<PathBuf, RpcError> {
    if path.to_string_lossy().contains('\0') {
        return Err(RpcError::invalid_params("file path must not contain NUL"));
    }
    let mut suffix = Vec::new();
    let mut cursor = path;
    loop {
        if cursor.exists() {
            let mut resolved = cursor.canonicalize().map_err(|error| {
                RpcError::new(
                    KIND_FORCE_UNAUTHORIZED,
                    format!("cannot resolve raw file path {}: {error}", path.display()),
                    "retry with an accessible path outside managed worktrees",
                )
            })?;
            for component in suffix.into_iter().rev() {
                resolved.push(component);
            }
            return Ok(resolved);
        }
        let Some(component) = cursor.file_name() else {
            return Err(RpcError::new(
                KIND_FORCE_UNAUTHORIZED,
                format!("raw file path {} has no existing ancestor", path.display()),
                "retry with a path under an existing directory",
            ));
        };
        suffix.push(component.to_os_string());
        cursor = cursor.parent().ok_or_else(|| {
            RpcError::new(
                KIND_FORCE_UNAUTHORIZED,
                format!("raw file path {} has no existing ancestor", path.display()),
                "retry with a path under an existing directory",
            )
        })?;
    }
}
