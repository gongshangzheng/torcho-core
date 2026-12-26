use super::*;

use crate::orchestration::dispatch_scope::{DispatchScope, DispatchScopeRequest};
use crate::orchestration::roles::{WorkRole, reject_legacy_fields};
use crate::orchestration::run::authority::{AuthorityDomain, AuthorityHold};
use crate::orchestration::run::{ClaimScope, ClaimSnapshot, ReclaimPolicy, Survival};

pub(super) struct ValidatedDelegateRequest {
    pub(super) window: window::Window,
    pub(super) survival: Option<Survival>,
    pub(super) reclaim_policy: Option<ReclaimPolicy>,
    pub(super) requested_role: Option<WorkRole>,
    pub(super) explicit_role: bool,
    pub(super) parsed: ParsedMode,
}

pub(super) fn validate_delegate_request(
    p: &DelegateParams,
    caller_role: Option<Role>,
) -> Result<ValidatedDelegateRequest, RpcError> {
    if let (Some(_), Some(role)) = (p.workspace_id.as_ref(), caller_role) {
        return Err(RpcError::new(
            KIND_ROLE_DENIED,
            format!(
                "{} may not delegate with --workspace; reusing an existing workspace requires coordinator.token",
                role.name()
            ),
            "omit --workspace so delegate creates a fresh isolated workspace, or present coordinator.token",
        ));
    }

    let mut legacy_fields = Vec::new();
    if p.panel.is_some() {
        legacy_fields.push("panel");
    }
    if p.survival.is_some() {
        legacy_fields.push("survival");
    }
    if p.reclaim_policy.is_some() {
        legacy_fields.push("reclaim_policy");
    }
    reject_legacy_fields(&legacy_fields)?;

    let authority_domain = p.authority_domain.as_deref().map(|raw| AuthorityDomain::resolve(Some(raw))).transpose()?;
    if p.whole_repo && !p.explicitly_approved {
        return Err(AuthorityHold::new(
            authority_domain.unwrap_or(AuthorityDomain::ProjectAuthority),
            "whole_repository write scope requires explicit approval",
        )
        .to_error());
    }

    if p.task_set.is_some()
        || !p.dependencies.is_empty()
        || (p.change.is_some() && p.leaf_id.is_none() && !p.direct && p.steps.is_empty())
    {
        let claim = if p.whole_repo {
            Some(ClaimSnapshot::whole_repository(Vec::new(), p.resources.clone()))
        } else {
            p.files.as_ref().map(|files| ClaimSnapshot {
                scope: ClaimScope::Proven,
                files: files.clone(),
                resources: p.resources.clone(),
                position: None,
            })
        };
        let scope = crate::orchestration::dispatch_scope::parse(DispatchScopeRequest {
            change: p.change.clone(),
            leaf_id: p.leaf_id.clone(),
            direct: p.direct,
            task_id: p.task_id.clone(),
            title: p.title.clone(),
            claim,
            dependencies: p.dependencies.clone(),
            task_set: p.task_set.clone(),
            edges: Vec::new(),
            topology: p.topology,
        })?;
        match scope {
            DispatchScope::TaskSet { .. } => {
                return Err(RpcError::new(
                    "invalid_params",
                    "task_set scope validated; multi-member runtime provisioning awaits core-wiring",
                    "dispatch individual validated members or wait for core-wiring multi-member execution",
                ));
            }
            DispatchScope::Change { .. } => {
                return Err(RpcError::new(
                    "invalid_params",
                    "change scope validated; whole-change runtime provisioning awaits core-wiring",
                    "pass a concrete leaf_id for single-leaf execution or wait for core-wiring change expansion",
                ));
            }
            DispatchScope::Task(_) => {}
        }
    }
    if p.to.is_some() && p.fork.is_some() {
        return Err(RpcError::invalid_params(
            "--to cannot be combined with --fork: retarget reuses the same agent and worktree, while --fork creates a new one",
        ));
    }
    if p.to.is_some() && p.prompt.as_deref().is_none_or(|prompt| prompt.trim().is_empty()) {
        return Err(RpcError::invalid_params("--to requires --prompt with the new task text"));
    }
    if p.to.is_none() && p.program.is_empty() {
        return Err(RpcError::invalid_params(
            "delegate needs a program to run in the run terminal: run.delegate <spec> -- <program...>",
        ));
    }
    let window = window::Window::parse(p.window.as_deref())?;
    let survival = match p.survival.as_deref() {
        None => None,
        Some("ephemeral_parent") => Some(Survival::EphemeralParent),
        Some("independent") => Some(Survival::Independent),
        Some(other) => {
            return Err(RpcError::invalid_params(format!("survival {other:?} is not ephemeral_parent or independent")));
        }
    };
    let reclaim_policy = match p.reclaim_policy.as_deref() {
        None => None,
        Some("when_done") => Some(ReclaimPolicy::WhenDone),
        Some("never") => Some(ReclaimPolicy::Never),
        Some(other) => {
            return Err(RpcError::invalid_params(format!("reclaim_policy {other:?} is not when_done or never")));
        }
    };
    let requested_role = p.role.as_deref().map(WorkRole::parse).transpose()?;
    let explicit_role = requested_role.is_some();
    if p.prompt.as_deref().is_some_and(|prompt| prompt.trim().is_empty()) {
        return Err(RpcError::invalid_params("delegate prompt must not be blank"));
    }
    let parsed = parse_mode(&p)?;
    Ok(ValidatedDelegateRequest { window, survival, reclaim_policy, requested_role, explicit_role, parsed })
}
