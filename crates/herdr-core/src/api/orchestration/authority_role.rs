use super::terminal_io::{NOTICE_UNACKNOWLEDGED, NoticeDelivery, send_notice};
use super::*;
use crate::orchestration::authority::{
    AuthorityDomain, AuthorityStore, GateDecision, Principal, permission_denied_error,
};
use crate::orchestration::core_sm::NodeState;
use crate::orchestration::role_config::templates::{ACTION_CAN_DELEGATE, ACTION_CAN_GRANT_DELEGATION};
use crate::orchestration::role_config::{self, Roots, templates};
use crate::orchestration::roles::{Operation, WorkRole};
use crate::orchestration::run::Run;
use crate::orchestration::types::{AuthorityFile, RoleGrant};
use std::path::{Path, PathBuf};

pub(super) fn principal_label(principal: &Principal) -> String {
    match principal {
        Principal::Agent(id) => format!("agent:{id}"),
        Principal::Human(id) => format!("human:{id}"),
    }
}

pub(super) fn authority_store_from_file(file: &AuthorityFile) -> Result<AuthorityStore, RpcError> {
    let mut store = AuthorityStore::new();
    for grant in file.grants.values() {
        store.restore_grant(grant.clone())?;
    }
    for req in file.pending_requests.values() {
        store.submit_request(req.clone())?;
    }
    for (node_id, writers) in &file.node_writers {
        for writer in writers {
            store.record_code_write(node_id, &Principal::Agent(writer.clone()));
        }
    }
    Ok(store)
}

pub(super) fn authority_role_switch_at(
    dir: &Path,
    p: AuthorityRoleSwitchParams,
) -> Result<AuthorityRoleSwitchResult, RpcError> {
    use templates::{DispatchRoleInput, resolve_role_template};
    if p.role_file.is_some() && p.role_json.is_some() {
        return Err(RpcError::invalid_params("pass either role_file or role_json, not both"));
    }
    let requested_checkout = p.checkout.as_deref().map(PathBuf::from).unwrap_or_else(|| PathBuf::from("."));
    let checkout = role_config::absolute_checkout(&requested_checkout)?;
    let self_check_command = role_config::self_check_command(&checkout);
    let roots = Roots::from_env(&checkout);
    let dispatch = match (p.role_file.as_deref(), p.role_json.as_deref()) {
        (Some(path), None) => Some(DispatchRoleInput::RoleFile(Path::new(path))),
        (None, Some(json)) => Some(DispatchRoleInput::InlineJson(json)),
        _ => None,
    };
    let template = resolve_role_template(&p.role_name, &roots, dispatch)?;
    let (work_role, permission, role_contract) = match template.work_role() {
        Some(work_role) => {
            let profile = role_config::resolve(work_role, &roots)?;
            (Some(work_role), Some(profile.permission), profile.body)
        }
        None => (None, None, String::new()),
    };
    let mut file = crate::orchestration::persistence::load_authority(dir)?;
    let mut store = authority_store_from_file(&file)?;
    let now = p.now_ms.unwrap_or_else(now_ms);
    let receipt = crate::orchestration::admission::switch_agent_role_atomic(
        &mut store,
        &crate::orchestration::admission::RoleSwitchRequest {
            actor: &p.actor,
            target_agent: &p.target_agent,
            parent_grant_id: &p.parent_grant_id,
            new_grant_id: &p.new_grant_id,
            template: &template,
            scope: &p.scope,
            expires_at_ms: p.expires_at_ms,
            budget_limit: p.budget_limit,
            identity_prompt_override: p.identity_prompt.as_deref(),
            worktree_uuid: p.worktree_uuid.as_deref(),
            node_attempt: p.node_attempt,
            now_ms: now,
        },
    )?;
    for id in &receipt.revoked_grants {
        if let Some(updated) = store.grant(id).cloned() {
            file.grants.insert(id.clone(), updated);
        }
    }
    for req_id in &receipt.revoked_requests {
        if let Some(updated) = store.request(req_id).cloned() {
            file.pending_requests.insert(req_id.clone(), updated);
        }
    }
    if let Some(new_grant) = store.grant(&receipt.new_grant_id).cloned() {
        file.grants.insert(receipt.new_grant_id.clone(), new_grant);
    }
    file.role_grants.insert(
        receipt.new_grant_id.clone(),
        RoleGrant {
            role_name: template.name.clone(),
            work_role: work_role.map(|r| r.name().into()),
            permission,
            scope: crate::orchestration::authority::normalize_scope(&p.scope)?,
            role_contract,
        },
    );
    save_authority_file(dir, file)?;
    append_authority_audit(
        dir,
        &crate::orchestration::audit::AuthorityAuditEvent::RoleSwitched {
            agent_uuid: p.target_agent.agent_uuid().unwrap_or_default().into(),
            actor: p.actor,
            from_preset: None,
            to_preset: template.preset.clone(),
            source: template.source.into(),
            content_digest: Some(template.content_digest),
            revoked_grants: receipt.revoked_grants.clone(),
            new_grant_ids: vec![receipt.new_grant_id.clone()],
            ms: now,
        },
    )?;
    let target_label = principal_label(&p.target_agent);
    let message = crate::orchestration::admission::role_switch_confirmation(
        &target_label,
        &template.name,
        false,
        Some("notification pending runtime delivery"),
        &self_check_command,
    );
    Ok(AuthorityRoleSwitchResult {
        role_name: template.name,
        work_role: work_role.map(|r| r.name().into()),
        permission: permission.map(|p| p.name().into()),
        revoked_grants: receipt.revoked_grants,
        new_grant_id: receipt.new_grant_id,
        derived_prompt: receipt.derived_prompt,
        self_check_command,
        worktree_uuid_preserved: receipt.worktree_uuid_preserved,
        node_attempt_preserved: receipt.node_attempt_preserved,
        notification_delivered: false,
        notification_error: None,
        message,
    })
}

async fn deliver_role_switch_notification(
    core: &Core,
    target_agent: &Principal,
    role_name: &str,
    new_grant_id: &str,
    revoked_count: usize,
    derived_prompt: &str,
    self_check_command: &str,
) -> (bool, Option<String>) {
    let Principal::Agent(target_id) = target_agent else {
        return (false, Some("target principal is human, not a running subagent".into()));
    };
    let resolved = {
        let st = core.lock();
        let run_terminal = st
            .orchestration
            .core
            .runs()
            .values()
            .filter(|r| {
                (r.run_id == *target_id || r.agent_uuid == *target_id)
                    && !st.orchestration.core.run_state(r).is_terminal()
            })
            .max_by_key(|r| r.attempt)
            .and_then(|r| r.terminal.as_deref());
        let addr_candidate = run_terminal.unwrap_or(target_id.as_str());
        let id =
            crate::addr::local(addr_candidate, &core.info.id, &core.info.name).and_then(|local| st.reg.resolve(local));
        match id {
            Ok(id) => {
                if st.reg.terminals.get(&id).is_some_and(|t| t.is_live()) {
                    Ok(id)
                } else {
                    Err(format!("target subagent {target_id} terminal is not live"))
                }
            }
            Err(_) => Err(format!("target subagent {target_id} has no live terminal")),
        }
    };
    let id = match resolved {
        Ok(id) => id,
        Err(reason) => return (false, Some(reason)),
    };
    let notice = crate::orchestration::admission::role_switch_notification(
        role_name,
        new_grant_id,
        revoked_count,
        derived_prompt,
        self_check_command,
    );
    match send_notice(core, id, &notice).await {
        NoticeDelivery::Delivered => (true, None),
        NoticeDelivery::Unacknowledged => (false, Some(NOTICE_UNACKNOWLEDGED.into())),
        NoticeDelivery::TerminalFinished(error) | NoticeDelivery::Failed(error) => (false, Some(error.message)),
    }
}

pub(in crate::api) async fn authority_role_switch(
    core: Ctx<'_>,
    p: AuthorityRoleSwitchParams,
) -> Result<AuthorityRoleSwitchResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::AuthorityRoleSwitch,
    )?;
    let target_agent = p.target_agent.clone();
    let role_name = p.role_name.clone();
    let intent_agent = target_agent.agent_uuid().map(str::to_string).unwrap_or_else(|| principal_label(&target_agent));
    let intent_id = format!("switch:{intent_agent}:{}", p.new_grant_id);
    {
        let mut st = core.lock();
        st.orchestration.core.record_role_switch_intent(crate::orchestration::core_store::RoleSwitchIntent {
            intent_id: intent_id.clone(),
            agent_uuid: intent_agent.clone(),
            role_name: role_name.clone(),
            status: crate::orchestration::core_store::RoleSwitchIntentStatus::Pending,
            last_error: None,
            recorded_ms: now_ms(),
        })?;
        st.orchestration.save_core_state()?;
    }
    let mut res = match authority_role_switch_at(&orch_dir(core), p) {
        Ok(res) => res,
        Err(err) => {
            let mut st = core.lock();
            st.orchestration.core.remove_role_switch_intent(&intent_id);
            let _ = st.orchestration.save_core_state();
            return Err(err);
        }
    };
    let (target_term_id, sandbox_plan_to_apply) = {
        let mut st = core.lock();
        let resolved_id = target_agent.agent_uuid().and_then(|target_id| {
            let run_terminal = st
                .orchestration
                .core
                .runs()
                .values()
                .filter(|r| {
                    (r.run_id == target_id || r.agent_uuid == target_id)
                        && !st.orchestration.core.run_state(r).is_terminal()
                })
                .max_by_key(|r| r.attempt)
                .and_then(|r| r.terminal.as_deref());
            let addr_candidate = run_terminal.unwrap_or(target_id);
            let id = crate::addr::local(addr_candidate, &core.info.id, &core.info.name)
                .and_then(|local| st.reg.resolve(local))
                .ok()?;
            st.reg.terminals.get(&id).is_some_and(|t| t.is_live()).then_some(id)
        });
        if let Some(id) = resolved_id {
            let was = st.reg.terminals.get(&id).cloned();
            let updates = std::collections::BTreeMap::from([
                ("torcho.permission_role".into(), res.role_name.clone()),
                ("torcho.role".into(), res.work_role.clone().unwrap_or_default()),
                ("torcho.perm".into(), res.permission.clone().unwrap_or_default()),
            ]);
            let _ = st.reg.label(id, &updates);
            core.save(&st);
            if let Some(term) = st.reg.terminals.get(&id) {
                let labels = serde_json::to_value(&term.labels).unwrap_or_default();
                core.emit_from(&mut st, "labels", id, json!({"labels": labels}), was.as_ref());
            }
        }
        let next_sandbox = target_agent.agent_uuid().and_then(|agent_id| {
            let agent = st.orchestration.core.state().agents.get(agent_id)?;
            let crate::orchestration::sandbox::EnforcementState::Enforced { plan: Some(current_plan), .. } =
                &agent.sandbox_state
            else {
                return None;
            };
            Some((agent_id.to_string(), current_plan.clone()))
        });
        (resolved_id, next_sandbox)
    };
    if let Some((agent_id, current_plan)) = sandbox_plan_to_apply {
        let reprojected = (|| {
            let file = crate::orchestration::persistence::load_authority(&orch_dir(core))?;
            let store = authority_store_from_file(&file)?;
            let ro_snapshot = crate::orchestration::types::ReadOnlyPermissionSnapshot::new(
                store.snapshot_for(&target_agent, now_ms()),
            );
            current_plan.reproject(&ro_snapshot)
        })();
        let outcome = match reprojected {
            Ok(next_plan) => {
                super::sandbox_transition::execute_sandbox_transition(
                    core,
                    &agent_id,
                    target_term_id,
                    &next_plan,
                    false,
                    None,
                )
                .await?
            }
            Err(err) => {
                let reason = format!("sandbox re-projection failed closed: {}", err.message);
                if let Some(id) = target_term_id {
                    core.kill(&[id]).await;
                }
                super::sandbox_transition::persist_agent_sandbox(
                    core,
                    &agent_id,
                    crate::orchestration::sandbox::EnforcementState::FailedClosed { reason: reason.clone() },
                    None,
                    true,
                )?;
                super::sandbox_transition::SandboxTransitionOutcome::PausedFailedClosed { reason }
            }
        };
        if let super::sandbox_transition::SandboxTransitionOutcome::PausedFailedClosed { reason } = outcome {
            {
                let mut st = core.lock();
                st.orchestration.core.fail_role_switch_intent(&intent_id, &reason);
                let _ = st.orchestration.save_core_state();
            }
            res.notification_delivered = false;
            res.notification_error = Some(reason.clone());
            res.message = format!("Role switched to {}, but sandbox transition failed closed: {reason}", res.role_name);
            let _ = core.flush_saved().await;
            return Ok(res);
        }
    }
    let notice = crate::orchestration::admission::role_switch_notification(
        &res.role_name,
        &res.new_grant_id,
        res.revoked_grants.len(),
        &res.derived_prompt,
        &res.self_check_command,
    );
    let (delivered, error) = deliver_role_switch_notification(
        core,
        &target_agent,
        &res.role_name,
        &res.new_grant_id,
        res.revoked_grants.len(),
        &res.derived_prompt,
        &res.self_check_command,
    )
    .await;
    {
        let mut st = core.lock();
        if !delivered {
            st.orchestration.core.enqueue_role_switch_notification(&intent_agent, notice);
        }
        st.orchestration.core.complete_role_switch_intent(&intent_id);
        let _ = st.orchestration.save_core_state();
    }
    if target_term_id.is_some() {
        let _ = core.flush_saved().await;
    }
    let target_label = principal_label(&target_agent);
    res.notification_delivered = delivered;
    res.notification_error = error.clone();
    res.message = crate::orchestration::admission::role_switch_confirmation(
        &target_label,
        &res.role_name,
        delivered,
        error.as_deref(),
        &res.self_check_command,
    );
    Ok(res)
}

pub(super) fn authority_roles_list_at(
    checkout: &Path,
    p: AuthorityRolesListParams,
) -> Result<AuthorityRolesListResult, RpcError> {
    let checkout = match p.checkout {
        Some(path) => role_config::absolute_checkout(Path::new(&path))?,
        None => role_config::absolute_checkout(checkout)?,
    };
    let roots = Roots::from_env(&checkout);
    let catalog = templates::role_catalog(&roots)?;
    let roles = catalog
        .into_values()
        .map(|role| {
            let work_role = role.work_role();
            AuthorityRoleTemplateView {
                role_name: role.name.clone(),
                name: role.name,
                work_role: work_role.map(|r| r.name().into()),
                permission: work_role.map(|r| r.default_permission().name().into()),
                source: role.source.to_string(),
                preset: role.preset,
                content_digest: role.content_digest,
                rules: role.rules,
            }
        })
        .collect();
    Ok(AuthorityRolesListResult {
        checkout: checkout.display().to_string(),
        self_check_command: role_config::self_check_command(&checkout),
        roles,
    })
}

pub(super) fn authority_self_at(
    record: &Run,
    run_state: NodeState,
    dir: &Path,
    checkout: &Path,
    p: AuthoritySelfParams,
) -> Result<AuthoritySelfResult, RpcError> {
    let checkout = match p.checkout {
        Some(path) => role_config::absolute_checkout(Path::new(&path))?,
        None => role_config::absolute_checkout(checkout)?,
    };
    let file = crate::orchestration::persistence::load_authority(dir)?;
    let store = authority_store_from_file(&file)?;
    let now = now_ms();
    let principal = Principal::Agent(record.agent_uuid.clone());
    let snapshot = store.snapshot_for(&principal, now);
    if snapshot.active_grant_ids.len() > 1 {
        return Err(RpcError::new(
            "ambiguous_target_grant",
            "multiple effective role grants for this run",
            "resolve the active role grants",
        ));
    }
    let binding = snapshot
        .active_grant_ids
        .first()
        .and_then(|id| file.role_grants.get(id))
        .ok_or_else(|| permission_denied_error("no effective role grant for this run"))?;
    let work_role = binding.work_role.as_deref().map(WorkRole::parse).transpose()?;
    let permission = binding.permission;
    let derived_prompt = crate::orchestration::role_adapters::render_permission_prompt(&snapshot, None);
    let allows = |action| {
        matches!(
            store.evaluate(&principal, action, &binding.scope, AuthorityDomain::ScopedGrant, None, now),
            GateDecision::Allow { .. }
        )
    };
    let can_delegate = allows(ACTION_CAN_DELEGATE);
    let can_grant_delegation = can_delegate && allows(ACTION_CAN_GRANT_DELEGATION);
    let (targets, delegation_targets) = match (work_role, permission) {
        (Some(wr), Some(perm)) => crate::orchestration::roles::delegation_targets(wr, perm),
        _ => (Vec::new(), Vec::new()),
    };
    Ok(AuthoritySelfResult {
        agent_uuid: record.agent_uuid.clone(),
        run_id: record.run_id.clone(),
        attempt: record.attempt,
        role_name: binding.role_name.clone(),
        work_role: work_role.map(|wr| wr.name().to_string()),
        permission: permission.map(|perm| perm.name().to_string()),
        run_state: wire(&run_state),
        checkout: checkout.display().to_string(),
        self_check_command: role_config::self_check_command(&checkout),
        derived_prompt,
        role_contract: binding.role_contract.clone(),
        delegation: AuthoritySelfDelegationView {
            can_delegate,
            can_grant_delegation,
            targets: targets.into_iter().filter(|_| can_delegate).map(str::to_string).collect(),
            delegation_targets: delegation_targets
                .into_iter()
                .filter(|_| can_grant_delegation)
                .map(str::to_string)
                .collect(),
        },
        snapshot,
    })
}

pub(in crate::api) async fn authority_roles_list(
    _core: Ctx<'_>,
    p: AuthorityRolesListParams,
) -> Result<AuthorityRolesListResult, RpcError> {
    let fallback = std::env::current_dir().map_err(|error| {
        RpcError::new("unavailable", format!("cannot resolve the current directory: {error}"), "pass --checkout <path>")
    })?;
    authority_roles_list_at(&fallback, p)
}

pub(in crate::api) async fn authority_self(
    core: Ctx<'_>,
    p: AuthoritySelfParams,
) -> Result<AuthoritySelfResult, RpcError> {
    let (run, run_state, checkout, authority_dir) = {
        let mut st = core.lock();
        st.orchestration.hydrate_runs()?;
        let run = invoking_run(&st, p.run_capability.as_deref(), p.run_generation).cloned().ok_or_else(|| {
            permission_denied_error(
                "no active run matches this capability; run inside the terminal that was dispatched to you",
            )
        })?;
        let run_state = st.orchestration.core.run_state(&run);
        let checkout = run
            .workspace_id
            .as_deref()
            .and_then(|id| st.orchestration.workspaces.workspaces.get(id))
            .map(|workspace| PathBuf::from(&workspace.path))
            .unwrap_or_else(|| PathBuf::from("."));
        (run, run_state, checkout, orch_dir(core))
    };
    authority_self_at(&run, run_state, &authority_dir, &checkout, p)
}

pub(in crate::api) async fn authority_migrate_legacy(
    core: Ctx<'_>,
    p: AuthorityMigrateLegacyParams,
) -> Result<AuthorityMigrateLegacyResult, RpcError> {
    let caller_role = gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::AuthorityIssue,
    )?;
    if caller_role.is_some() {
        return Err(RpcError::new(
            crate::orchestration::roles::KIND_ROLE_DENIED,
            "authority.migrate_legacy requires coordinator credentials",
            "call authority.migrate_legacy outside a run terminal with coordinator.token",
        ));
    }
    let candidates = {
        let mut st = core.lock();
        st.orchestration.hydrate_runs()?;
        let mut rows = Vec::new();
        for run in st.orchestration.core.runs().values() {
            if st.orchestration.core.run_state(run).is_terminal() {
                continue;
            }
            if let Some(only) = p.agent_uuid.as_deref()
                && run.agent_uuid != only
            {
                continue;
            }
            let work_role = crate::orchestration::roles::recorded_work_role(run)?;
            let permission = crate::orchestration::roles::recorded_role(run)?;
            rows.push((run.run_id.clone(), run.agent_uuid.clone(), work_role, permission));
        }
        rows
    };
    let dir = orch_dir(core);
    let now = now_ms();
    let mut seen = std::collections::BTreeSet::new();
    let mut migrated = Vec::new();
    let mut skipped = 0usize;
    for (run_id, agent_uuid, work_role, permission) in candidates {
        if !seen.insert(agent_uuid.clone()) {
            continue;
        }
        let file = crate::orchestration::persistence::load_authority(&dir)?;
        let principal = Principal::Agent(agent_uuid.clone());
        if file.grants.values().any(|grant| !grant.one_time && grant.grantee == principal) {
            skipped += 1;
            continue;
        }
        let contract = crate::orchestration::role_defaults::built_in_body(work_role);
        let grant_id = seed_admission_grant(&dir, &agent_uuid, work_role, permission, &contract, None, now)?;
        migrated.push(MigratedLegacyGrant {
            run_id,
            agent_uuid,
            grant_id,
            work_role: work_role.name().into(),
            permission: permission.name().into(),
        });
    }
    Ok(AuthorityMigrateLegacyResult { migrated, skipped })
}
