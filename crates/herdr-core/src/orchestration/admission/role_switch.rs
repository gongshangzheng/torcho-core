use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartialScopeMember<'a> {
    pub member_id: &'a str,
    pub grantee: &'a Principal,
    pub action: &'a str,
    pub scope: &'a str,
    pub domain: crate::orchestration::authority::AuthorityDomain,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum MemberAuthorityOutcome {
    Admitted {
        member_id: String,
        grant_id: String,
    },
    AskHold {
        member_id: String,
        wait_reason: String,
        wait_owner: Option<Principal>,
        domain: crate::orchestration::authority::AuthorityDomain,
        action: String,
        scope: String,
    },
    Denied {
        member_id: String,
        error_kind: String,
        reason: String,
    },
}

/// Read-only authority evaluation for `torcho-dispatch-scope` partial-scope holds.
/// Only blocked `Ask` members park with `needs_authority`; `Deny` members fail
/// with `permission_denied`; neither widens any other member's scope.
pub fn evaluate_partial_scope_authority(
    store: &AuthorityStore,
    members: &[PartialScopeMember<'_>],
    now_ms: u64,
) -> Vec<MemberAuthorityOutcome> {
    members
        .iter()
        .map(|member| match store.evaluate(member.grantee, member.action, member.scope, member.domain, None, now_ms) {
            GateDecision::Allow { grant_id, .. } => {
                MemberAuthorityOutcome::Admitted { member_id: member.member_id.into(), grant_id }
            }
            GateDecision::Ask { wait_reason, wait_owner, domain, action, scope } => MemberAuthorityOutcome::AskHold {
                member_id: member.member_id.into(),
                wait_reason,
                wait_owner,
                domain,
                action,
                scope,
            },
            GateDecision::Deny { error_kind, reason, .. } => {
                MemberAuthorityOutcome::Denied { member_id: member.member_id.into(), error_kind, reason }
            }
        })
        .collect()
}

/// Validates strict-proper-subset (`child ⊂ parent`) attenuation at admission.
pub fn validate_admission_attenuation(
    store: &AuthorityStore,
    parent_grant_id: &str,
    child_grant: &PermissionGrant,
    now_ms: u64,
) -> Result<(), RpcError> {
    let Some(parent) = store.grant(parent_grant_id) else {
        return Err(RpcError::new(
            crate::orchestration::authority::KIND_ATTENUATION_VIOLATION,
            format!("parent grant {parent_grant_id:?} not found"),
            "admit child grants only from an active parent grant",
        ));
    };
    validate_attenuation(parent, child_grant, now_ms)
}

#[derive(Clone, Debug)]
pub struct RoleSwitchRequest<'a> {
    pub actor: &'a Principal,
    pub target_agent: &'a Principal,
    pub parent_grant_id: &'a str,
    pub new_grant_id: &'a str,
    pub template: &'a ResolvedRoleTemplate,
    pub scope: &'a str,
    pub expires_at_ms: Option<u64>,
    pub budget_limit: Option<u64>,
    pub identity_prompt_override: Option<&'a str>,
    pub worktree_uuid: Option<&'a str>,
    pub node_attempt: Option<u32>,
    pub now_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoleSwitchReceipt {
    pub revoked_grants: Vec<String>,
    pub revoked_requests: Vec<String>,
    pub new_grant_id: String,
    pub derived_prompt: String,
    pub worktree_uuid_preserved: Option<String>,
    pub node_attempt_preserved: Option<u32>,
}

/// Atomically switches a running agent's role: validates actor authority and
/// strict-proper-subset expansion (`child ⊂ parent`) before mutating state,
/// cascade-revokes previous grants and their derived children, inserts the new
/// grant, refreshes the one-way derived prompt, and preserves `worktreeUUID`
/// and `Node` `attempt`.
pub fn switch_agent_role_atomic(
    store: &mut AuthorityStore,
    req: &RoleSwitchRequest<'_>,
) -> Result<RoleSwitchReceipt, RpcError> {
    let Some(parent) = store.grant(req.parent_grant_id).cloned() else {
        return Err(permission_denied_error(format!("parent grant {:?} not found", req.parent_grant_id)));
    };
    if !store.grant_is_effective(req.parent_grant_id, req.now_ms) {
        return Err(permission_denied_error("the selected parent grant chain is not effective"));
    }
    if parent.grantee != *req.actor || parent.one_time {
        return Err(permission_denied_error("the actor must hold the selected durable parent grant"));
    }
    let target_grants = store.snapshot_for(req.target_agent, req.now_ms).active_grant_ids;
    if target_grants.len() > 1 || (parent.grantee == *req.target_agent && target_grants != [parent.grant_id.clone()]) {
        return Err(RpcError::new(
            "ambiguous_target_grant",
            "the target does not have one unambiguous current role grant",
            "resolve the target grant before switching roles",
        ));
    }
    match store.evaluate(req.actor, "role:switch_child", req.scope, parent.domain, None, req.now_ms) {
        GateDecision::Allow { .. } => {}
        GateDecision::Ask { wait_owner, .. } => {
            return Err(RpcError::new(
                crate::orchestration::authority::KIND_NEEDS_AUTHORITY,
                format!("role:switch_child requires approval (wait_owner={wait_owner:?})"),
                "obtain approval from a principal holding role:switch_child=allow",
            ));
        }
        GateDecision::Deny { reason, .. } => return Err(permission_denied_error(reason)),
    }

    let mut new_grant = expand_against_parent(
        req.template,
        &parent,
        req.new_grant_id,
        req.target_agent.clone(),
        req.scope,
        req.expires_at_ms,
        req.budget_limit,
        req.now_ms,
    )?;

    if parent.grantee == *req.target_agent {
        let ancestor_id = parent
            .parent_grant_id
            .as_deref()
            .ok_or_else(|| permission_denied_error("self-switch requires an active parent above the current grant"))?;
        let ancestor = store
            .grant(ancestor_id)
            .ok_or_else(|| permission_denied_error("self-switch ancestor grant was not found"))?;
        new_grant.parent_grant_id = Some(ancestor.grant_id.clone());
        new_grant.issuer = ancestor.grantee.clone();
        new_grant.revocation_epoch = ancestor.revocation_epoch;
        validate_attenuation(ancestor, &new_grant, req.now_ms)?;
    }

    let mut next_store = store.clone();
    let mut revoked_grants = Vec::new();
    let mut revoked_requests = Vec::new();
    for old_id in target_grants {
        let outcome = next_store.revoke_grant(&old_id)?;
        for id in outcome.revoked_grants {
            if !revoked_grants.contains(&id) {
                revoked_grants.push(id);
            }
        }
        for req_id in outcome.revoked_requests {
            if !revoked_requests.contains(&req_id) {
                revoked_requests.push(req_id);
            }
        }
    }

    next_store.issue_derived_grant(new_grant, req.now_ms)?;
    let snapshot = next_store.snapshot_for(req.target_agent, req.now_ms);
    let prompt_framing = req.identity_prompt_override.or(req.template.identity_prompt.as_deref());
    let derived_prompt = render_permission_prompt(&snapshot, prompt_framing);
    *store = next_store;

    Ok(RoleSwitchReceipt {
        revoked_grants,
        revoked_requests,
        new_grant_id: req.new_grant_id.into(),
        derived_prompt,
        worktree_uuid_preserved: req.worktree_uuid.map(str::to_string),
        node_attempt_preserved: req.node_attempt,
    })
}

pub fn role_switch_notification(
    role_name: &str,
    new_grant_id: &str,
    revoked_count: usize,
    derived_prompt: &str,
    self_check_command: &str,
) -> String {
    format!(
        "[torcho] role switched to {role_name} (new grant {new_grant_id}, revoked {revoked_count} old grant(s)). Keep your existing context and follow the updated role prompt and permissions:\n{derived_prompt}\n\nRun self-check: {self_check_command}\nList roles: torcho role catalog"
    )
}

pub fn role_switch_confirmation(
    target: &str,
    role_name: &str,
    delivered: bool,
    error: Option<&str>,
    self_check_command: &str,
) -> String {
    let mut text = if delivered {
        format!("Role switched to {role_name}; new role prompt and role-switch notification sent to {target}.")
    } else {
        let reason = error.unwrap_or("unknown delivery error");
        format!(
            "Role switched to {role_name}, permissions are active, but role-switch notification was not delivered to {target}: {reason}."
        )
    };
    text.push_str(&format!("\nRun self-check: {self_check_command}"));
    text
}
