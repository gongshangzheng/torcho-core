use super::*;
use crate::orchestration::authority::{
    AuthorityDomain, GateDecision, GrantStatus, KIND_NEEDS_AUTHORITY, PermissionGrant, PermissionRule, PermissionTier,
    Principal, normalize_scope, permission_denied_error, scope_covers,
};
use crate::orchestration::role_config::templates::{SOURCE_BUILTIN, builtin_templates};
use crate::orchestration::roles::{Operation, Role, WorkRole, holds};
use crate::orchestration::types::RoleGrant;
use std::collections::BTreeMap;
use std::path::Path;

pub(in crate::api) fn permission_role_name(work_role: WorkRole) -> &'static str {
    match work_role {
        WorkRole::Architect => "Architect",
        WorkRole::Planner => "Planner",
        WorkRole::Executor => "Executor",
        WorkRole::Reviewer | WorkRole::Verifier => "Verifier",
        WorkRole::Researcher => "Researcher",
        WorkRole::Explorer => "Explorer",
        WorkRole::Writer => "Writer",
    }
}

fn canonical_builtin_preset(work_role: WorkRole) -> Option<&'static str> {
    match work_role {
        WorkRole::Architect => Some("Architect"),
        WorkRole::Planner => Some("Planner"),
        WorkRole::Executor => Some("Executor"),
        WorkRole::Researcher => Some("Researcher"),
        WorkRole::Reviewer | WorkRole::Verifier | WorkRole::Explorer | WorkRole::Writer => None,
    }
}

pub(in crate::api) fn build_admission_grant(
    agent_uuid: &str,
    work_role: WorkRole,
    permission: Role,
    scope: &str,
    role_contract: &str,
    parent: Option<&PermissionGrant>,
    now_ms: u64,
) -> Result<(PermissionGrant, RoleGrant), RpcError> {
    let role_name = permission_role_name(work_role);
    let norm_scope = normalize_scope(scope)?;
    let builtins = builtin_templates();
    let mut rules_map: BTreeMap<String, PermissionTier> =
        builtins.get(role_name).map(|tpl| tpl.rules.clone()).unwrap_or_default();
    rules_map.entry("repo:read".into()).or_insert(PermissionTier::Allow);
    rules_map.insert(
        crate::orchestration::authority::ACTION_CODE_WRITE.into(),
        if permission == Role::Reviewer || work_role == WorkRole::Verifier {
            PermissionTier::Deny
        } else {
            PermissionTier::Allow
        },
    );
    for operation in Operation::ALL {
        let tier = if holds(permission, operation) { PermissionTier::Allow } else { PermissionTier::Deny };
        rules_map.insert(operation.grant_action().into(), tier);
    }

    let (parent_grant_id, issuer, domain, expires_at_ms, budget_limit, revocation_epoch, rules) = match parent {
        None => {
            let rules = rules_map
                .into_iter()
                .map(|(action, tier)| PermissionRule::new(action, norm_scope.clone(), tier))
                .collect();
            (
                None,
                Principal::Human("coordinator".into()),
                AuthorityDomain::ProjectAuthority,
                None,
                None,
                0,
                rules,
            )
        }
        Some(parent_grant) => {
            let mut rules = Vec::new();
            for (action, child_tier) in rules_map {
                if crate::orchestration::authority::is_global_deny_action(&action) {
                    rules.push(PermissionRule::new(action, "*", PermissionTier::Deny));
                    continue;
                }
                let parent_tier = parent_grant
                    .rules
                    .iter()
                    .filter(|rule| rule.action == action && scope_covers(&rule.scope, &norm_scope))
                    .map(|rule| rule.tier)
                    .reduce(PermissionTier::fold_strictest);
                if let Some(parent_tier) = parent_tier {
                    rules.push(PermissionRule::new(action, norm_scope.clone(), parent_tier.fold_strictest(child_tier)));
                }
            }
            let budget_limit = Some(parent_grant.budget_limit.map(|b| b.saturating_sub(1)).unwrap_or(1_000));
            (
                Some(parent_grant.grant_id.clone()),
                parent_grant.grantee.clone(),
                parent_grant.domain.min(AuthorityDomain::ProjectAuthority),
                parent_grant.expires_at_ms,
                budget_limit,
                parent_grant.revocation_epoch,
                rules,
            )
        }
    };

    let preset = canonical_builtin_preset(work_role);
    let grant = PermissionGrant {
        grant_id: format!("g-admit-{agent_uuid}"),
        parent_grant_id,
        issuer,
        grantee: Principal::Agent(agent_uuid.into()),
        domain,
        rules,
        expires_at_ms,
        budget_limit,
        revocation_epoch,
        one_time: false,
        consumed: false,
        status: GrantStatus::Active,
        bound_params_digest: None,
        preset: preset.map(str::to_string),
        source: Some(if preset.is_some() { SOURCE_BUILTIN.into() } else { "admission".into() }),
        content_digest: None,
    };
    let binding = RoleGrant {
        role_name: role_name.into(),
        work_role: Some(work_role.name().into()),
        permission: Some(permission),
        scope: norm_scope,
        role_contract: role_contract.into(),
    };
    let _ = now_ms;
    Ok((grant, binding))
}

#[allow(clippy::too_many_arguments)]
pub(in crate::api) fn seed_admission_grant(
    dir: &Path,
    agent_uuid: &str,
    work_role: WorkRole,
    permission: Role,
    role_contract: &str,
    parent_agent_uuid: Option<&str>,
    now_ms: u64,
) -> Result<String, RpcError> {
    let mut file = crate::orchestration::persistence::load_authority(dir)?;
    let mut store = authority_store_from_file(&file)?;
    let role_name = permission_role_name(work_role);
    if let Some(existing_id) = file
        .grants
        .values()
        .find(|g| !g.one_time && g.grantee == Principal::Agent(agent_uuid.into()) && store.grant_is_effective(&g.grant_id, now_ms))
        .map(|g| g.grant_id.clone())
    {
        file.role_grants.entry(existing_id.clone()).or_insert_with(|| RoleGrant {
            role_name: role_name.into(),
            work_role: Some(work_role.name().into()),
            permission: Some(permission),
            scope: "*".into(),
            role_contract: role_contract.into(),
        });
        save_authority_file(dir, file)?;
        return Ok(existing_id);
    }

    let parent_grant = match parent_agent_uuid {
        Some(parent_id) => {
            let parent_snap = store.snapshot_for(&Principal::Agent(parent_id.into()), now_ms);
            if parent_snap.active_grant_ids.is_empty() {
                return Err(permission_denied_error(format!(
                    "delegating agent {parent_id} has no active authority grant"
                )));
            }
            if parent_snap.active_grant_ids.len() > 1 {
                return Err(RpcError::new(
                    "ambiguous_target_grant",
                    format!("delegating agent {parent_id} has multiple active authority grants"),
                    "resolve the delegating agent's active grants before delegating",
                ));
            }
            let pid = &parent_snap.active_grant_ids[0];
            store.grant(pid).cloned()
        }
        None => None,
    };

    let scope = parent_grant
        .as_ref()
        .and_then(|parent| file.role_grants.get(&parent.grant_id))
        .map(|binding| binding.scope.as_str())
        .unwrap_or("*");
    let (grant, binding) =
        build_admission_grant(agent_uuid, work_role, permission, scope, role_contract, parent_grant.as_ref(), now_ms)?;
    if grant.parent_grant_id.is_some() {
        store.issue_derived_grant(grant.clone(), now_ms)?;
    } else {
        store.insert_root_grant(grant.clone())?;
    }
    let grant_id = grant.grant_id.clone();
    file.grants.insert(grant_id.clone(), grant.clone());
    file.role_grants.insert(grant_id.clone(), binding);
    save_authority_file(dir, file)?;
    append_authority_audit(
        dir,
        &crate::orchestration::audit::AuthorityAuditEvent::GrantIssued {
            grant_id: grant.grant_id,
            parent_grant_id: grant.parent_grant_id,
            issuer: grant.issuer,
            grantee: grant.grantee,
            domain: grant.domain,
            preset: grant.preset,
            source: grant.source,
            content_digest: grant.content_digest,
            one_time: false,
            ms: now_ms,
        },
    )?;
    Ok(grant_id)
}

pub(in crate::api) fn bound_run_identity(
    st: &crate::runtime::State,
    token: Option<&str>,
    generation: Option<u64>,
) -> Result<Option<(String, Role)>, RpcError> {
    let Some(run) = invoking_run(st, token, generation) else { return Ok(None) };
    let role = crate::orchestration::roles::recorded_role(run)?;
    Ok(Some((run.agent_uuid.clone(), role)))
}

pub(in crate::api) fn check_effective_authority(
    core: &Core,
    bound_run: Option<(String, Role)>,
    coordinator_authorized: bool,
    operation: Operation,
) -> Result<Option<Role>, RpcError> {
    if let Some((agent_uuid, recorded_role)) = bound_run {
        {
            let st = core.lock();
            if st.orchestration.core.has_incomplete_role_switch(&agent_uuid) {
                return Err(RpcError::new(
                    crate::orchestration::core_store::KIND_RECOVERY_REQUIRED,
                    format!("agent {agent_uuid} has an incomplete role-switch intent; operations are paused"),
                    "recover or reconcile the failed role switch before retrying",
                ));
            }
        }
        let dir = orch_dir(core);
        let file = crate::orchestration::persistence::load_authority(&dir)?;
        let store = authority_store_from_file(&file)?;
        let now = now_ms();
        let principal = Principal::Agent(agent_uuid);
        let snapshot = store.snapshot_for(&principal, now);
        if snapshot.active_grant_ids.is_empty() {
            return Err(permission_denied_error(
                "run has no active authority grant; migrate the run's grant or re-dispatch",
            ));
        }
        let action = operation.grant_action();
        let mut ask_error = None;
        let mut deny_reason = None;
        for grant_id in &snapshot.active_grant_ids {
            let scope = file.role_grants.get(grant_id).map(|binding| binding.scope.as_str()).unwrap_or("*");
            match store.evaluate(&principal, action, scope, AuthorityDomain::ScopedGrant, None, now) {
                GateDecision::Allow { .. } => {}
                GateDecision::Ask { wait_owner, .. } => {
                    ask_error.get_or_insert_with(|| {
                        RpcError::new(
                            KIND_NEEDS_AUTHORITY,
                            format!("{action} requires approval (wait_owner={wait_owner:?})"),
                            "obtain approval from a matching principal",
                        )
                    });
                }
                GateDecision::Deny { reason, .. } => {
                    deny_reason.get_or_insert(reason);
                }
            }
        }
        if let Some(reason) = deny_reason {
            if let Err(role_err) = crate::orchestration::roles::decide(recorded_role, operation) {
                return Err(role_err);
            }
            return Err(permission_denied_error(reason));
        }
        if let Some(err) = ask_error {
            return Err(err);
        }
        return Ok(Some(recorded_role));
    }
    if coordinator_authorized {
        // Re-check coordinator grants at every gated RPC so revocation takes effect immediately.
        require_coordinator_at(&orch_dir(core), true, operation.grant_action(), now_ms())?;
        return Ok(None);
    }
    crate::orchestration::roles::decide_with_credential(false, Some(Role::Worker), operation)?;
    Ok(Some(Role::Worker))
}
