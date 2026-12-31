use super::*;

fn fork_unsupported(raw: &str, why: &str) -> RpcError {
    RpcError::new(
        "fork_unsupported",
        format!("cannot fork from {raw}: {why}"),
        "fork from an Active or Idle agent whose kind supports fork and that carries a recorded session",
    )
}

pub(in crate::api) fn prepare_fork_launch(
    source: &crate::orchestration::role_adapters::SessionRef,
    through: Option<&str>,
) -> Result<crate::orchestration::role_adapters::ForkLaunch, RpcError> {
    source.validate()?;
    let launch = crate::orchestration::role_adapters::ForkLaunch {
        source: source.clone(),
        through: through.map(str::to_string),
    };
    crate::orchestration::role_adapters::fork_args(&source.agent, &launch)?;
    Ok(launch)
}

pub(in crate::api) async fn resolve_fork(
    core: &Core,
    raw: Option<&str>,
    through: Option<&str>,
    checkout: &Path,
) -> Result<Option<ForkContext>, RpcError> {
    let Some(raw) = raw else { return Ok(None) };
    let (source_agent_uuid, session, worktree_uuid) = {
        let st = core.lock();
        let source_agent_uuid = super::handles::resolve_agent(&st.reg, &st.orchestration.core, raw)?;
        let source = st.orchestration.core.state().agents.get(&source_agent_uuid).cloned().ok_or_else(|| {
            RpcError::new("not_found", format!("agent {raw} not found"), "check the agent handle or UUID")
        })?;
        if !matches!(
            source.state,
            crate::orchestration::core_sm::AgentState::Active | crate::orchestration::core_sm::AgentState::Idle
        ) {
            return Err(fork_unsupported(raw, "the source agent is not Active or Idle"));
        }
        let Some(session) = source.session.clone() else {
            return Err(fork_unsupported(raw, "the source agent has no recorded session"));
        };
        (source_agent_uuid, session, source.worktree_uuid.clone())
    };
    let launch = prepare_fork_launch(&session, through)?;
    let source_checkout = worktree_uuid
        .as_deref()
        .and_then(|worktree| {
            let st = core.lock();
            st.orchestration.workspaces.workspaces.get(worktree).map(|workspace| PathBuf::from(&workspace.path))
        })
        .unwrap_or_else(|| checkout.to_path_buf());
    let head = tokio::process::Command::new("git")
        .args(["-C", &source_checkout.display().to_string(), "rev-parse", "HEAD"])
        .output()
        .await
        .ok()
        .filter(|out| out.status.success())
        .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_string())
        .filter(|head| !head.is_empty())
        .ok_or_else(|| fork_unsupported(raw, "the source worktree has no readable HEAD"))?;
    Ok(Some(ForkContext { source_agent_uuid, session, launch, checkout: source_checkout, head }))
}

fn fork_worktree_prefix(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/").trim_end_matches('/').to_string()
}

/// Expands a forked child grant from the source agent's active grants: the
/// only `code:write` allow is narrowed to the new worktree path prefix, and
/// delegation keys can only tighten (never inherit recursive grant authority).
/// Returns `Ok(None)` when the source holds no active grants.
pub(in crate::api) fn derive_fork_grant(
    authority: &crate::orchestration::authority::AuthorityStore,
    source_agent_uuid: &str,
    child_agent_uuid: &str,
    worktree_path: &Path,
    now_ms: u64,
) -> Result<Option<crate::orchestration::authority::PermissionGrant>, RpcError> {
    use crate::orchestration::authority::{Principal, scope_covers};
    let principal = Principal::Agent(source_agent_uuid.to_string());
    let snapshot = authority.snapshot_for(&principal, now_ms);
    let grants: Vec<&crate::orchestration::authority::PermissionGrant> =
        snapshot.active_grant_ids.iter().filter_map(|id| authority.grant(id)).collect();
    if grants.is_empty() {
        return Ok(None);
    }
    let prefix = fork_worktree_prefix(worktree_path);
    let parent = grants
        .iter()
        .copied()
        .find(|grant| {
            grant.rules.iter().any(|rule| {
                rule.action == crate::orchestration::authority::ACTION_CODE_WRITE
                    && rule.tier == crate::orchestration::authority::PermissionTier::Allow
                    && scope_covers(&rule.scope, &prefix)
            })
        })
        .unwrap_or(grants[0]);
    let child = crate::orchestration::authority::PermissionGrant {
        grant_id: format!("fork:{}:{}", child_agent_uuid, parent.grant_id),
        parent_grant_id: Some(parent.grant_id.clone()),
        issuer: parent.grantee.clone(),
        grantee: Principal::Agent(child_agent_uuid.to_string()),
        domain: parent.domain,
        rules: fork_child_rules(parent, &prefix),
        expires_at_ms: parent.expires_at_ms,
        budget_limit: parent.budget_limit,
        revocation_epoch: parent.revocation_epoch,
        one_time: false,
        consumed: false,
        status: crate::orchestration::authority::GrantStatus::Active,
        bound_params_digest: None,
        preset: None,
        source: Some(format!("fork:{}", parent.grant_id)),
        content_digest: None,
    };
    crate::orchestration::authority::validate_attenuation(parent, &child, now_ms)?;
    Ok(Some(child))
}

fn fork_child_rules(
    parent: &crate::orchestration::authority::PermissionGrant,
    prefix: &str,
) -> Vec<crate::orchestration::authority::PermissionRule> {
    use crate::orchestration::authority::{ACTION_CODE_WRITE, PermissionRule, PermissionTier};
    use crate::orchestration::role_config::templates::{ACTION_CAN_DELEGATE, ACTION_CAN_GRANT_DELEGATION};
    let parent_can_grant = parent
        .rules
        .iter()
        .any(|rule| rule.action == ACTION_CAN_GRANT_DELEGATION && rule.tier == PermissionTier::Allow);
    let mut narrowed_write = false;
    let mut rules = Vec::new();
    for rule in &parent.rules {
        if rule.action == ACTION_CODE_WRITE {
            if rule.tier == PermissionTier::Allow {
                if !narrowed_write {
                    rules.push(PermissionRule::new(ACTION_CODE_WRITE, prefix, PermissionTier::Allow));
                    narrowed_write = true;
                }
            } else {
                rules.push(rule.clone());
            }
        } else if rule.action == ACTION_CAN_GRANT_DELEGATION {
            rules.push(PermissionRule::new(rule.action.clone(), rule.scope.clone(), PermissionTier::Deny));
        } else if rule.action == ACTION_CAN_DELEGATE {
            let tier = if parent_can_grant { rule.tier } else { PermissionTier::Deny };
            rules.push(PermissionRule::new(rule.action.clone(), rule.scope.clone(), tier));
        } else {
            rules.push(rule.clone());
        }
    }
    rules
}

pub(in crate::api) fn persist_fork_grant(
    dir: &Path,
    source_agent_uuid: &str,
    grant: &crate::orchestration::authority::PermissionGrant,
    now_ms: u64,
) -> Result<(), RpcError> {
    let mut file = crate::orchestration::persistence::load_authority(dir)?;
    if file.grants.contains_key(&grant.grant_id) {
        return Ok(());
    }
    let mut store = load_authority_store(dir)?;
    store.issue_derived_grant(grant.clone(), now_ms)?;
    file.grants.insert(grant.grant_id.clone(), grant.clone());
    save_authority_file(dir, file)?;
    append_authority_audit(
        dir,
        &crate::orchestration::audit::AuthorityAuditEvent::GrantIssued {
            grant_id: grant.grant_id.clone(),
            parent_grant_id: grant.parent_grant_id.clone(),
            issuer: grant.issuer.clone(),
            grantee: grant.grantee.clone(),
            domain: grant.domain,
            preset: grant.preset.clone(),
            source: Some(format!("fork:{source_agent_uuid}")),
            content_digest: grant.content_digest.clone(),
            one_time: false,
            ms: now_ms,
        },
    )
}
