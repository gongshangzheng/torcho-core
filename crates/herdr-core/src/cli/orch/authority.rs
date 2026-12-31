use super::*;
use std::path::Path;

pub(super) fn run_authority(paths: &Paths, action: AuthorityCmd) -> Result<Out, RpcError> {
    let dir = paths.state.join(crate::orchestration::DIR);
    let now = crate::runtime::now_ms();
    match action {
        AuthorityCmd::List(args) => {
            let principal = args.principal.as_deref().map(parse_principal).transpose()?;
            let (file, store) = load_local_authority_store(&dir)?;
            let pending_requests: Vec<_> = file
                .pending_requests
                .values()
                .filter(|req| {
                    req.status == crate::orchestration::authority::RequestStatus::Pending
                        && principal.as_ref().is_none_or(|who| &req.requester == who)
                })
                .cloned()
                .collect();
            let grants: Vec<_> =
                file.grants.into_values().filter(|g| principal.as_ref().is_none_or(|who| &g.grantee == who)).collect();
            if args.full {
                let snapshot = principal.as_ref().map(|who| store.snapshot_for(who, now));
                let value = json!({"grants": grants, "snapshot": snapshot});
                let human = pretty_json(&value);
                return Ok(Out { human, json: value });
            }
            let expired: Vec<_> = grants
                .iter()
                .filter(|grant| {
                    grant.status == crate::orchestration::authority::GrantStatus::Expired
                        || grant.expires_at_ms.is_some_and(|expires| expires <= now)
                })
                .cloned()
                .collect();
            let summary = format!(
                "{} grant(s), {} expired, {} pending request(s); deny actions return permission_denied (not requestable), ask actions suspend with needs_authority",
                grants.len(),
                expired.len(),
                pending_requests.len()
            );
            let mut lines = vec![summary.clone()];
            for grant in &expired {
                lines.push(format!(
                    "expired grant: {} grantee={} expires_at_ms={}",
                    grant.grant_id,
                    serde_json::to_string(&grant.grantee).unwrap_or_default(),
                    grant.expires_at_ms.map(|ms| ms.to_string()).unwrap_or_else(|| "-".into())
                ));
            }
            for request in &pending_requests {
                lines.push(format!(
                    "pending request: {} action={} scope={}",
                    request.request_id, request.action, request.scope
                ));
            }
            let value = json!({
                "ok": expired.is_empty() && pending_requests.is_empty(),
                "summary": summary,
                "expired_grants": expired,
                "pending_requests": pending_requests,
            });
            Ok(Out { human: lines.join("\n"), json: value })
        }
        AuthorityCmd::Revoke(args) => {
            let (mut file, mut store) = load_local_authority_store(&dir)?;
            let refs: Vec<&str> = args.active_effects.iter().map(String::as_str).collect();
            let report = crate::orchestration::run::authority_gate::revoke_and_record_uncertain_effects(
                &mut store,
                &args.grant_id,
                &refs,
            )?;
            for id in &report.revocation.revoked_grants {
                if let Some(updated) = store.grant(id).cloned() {
                    file.grants.insert(id.clone(), updated);
                }
            }
            for req_id in &report.revocation.revoked_requests {
                if let Some(updated) = store.request(req_id).cloned() {
                    file.pending_requests.insert(req_id.clone(), updated);
                }
            }
            let persistence = crate::orchestration::persistence::AuthorityPersistence::new(&dir)
                .map_err(|e| RpcError::internal(format!("cannot open authority writer: {e}")))?;
            persistence.save_deferred(file);
            persistence
                .flush_blocking()
                .map_err(|e| RpcError::internal(format!("cannot flush authority table: {e}")))?;
            let _ = crate::orchestration::audit::AuthorityAudit::new(&dir).append(
                &crate::orchestration::audit::AuthorityAuditEvent::CascadeRevoked {
                    root_grant_id: args.grant_id,
                    revoked_grants: report.revocation.revoked_grants.clone(),
                    revoked_one_time_grants: report.revocation.revoked_one_time_grants.clone(),
                    revoked_requests: report.revocation.revoked_requests.clone(),
                    ms: now,
                },
            );
            let summary = format!(
                "revoked {} grant(s), {} one-time grant(s), {} pending request(s); {} uncertain in-flight effect(s)",
                report.revocation.revoked_grants.len(),
                report.revocation.revoked_one_time_grants.len(),
                report.revocation.revoked_requests.len(),
                report.uncertain_in_flight.len()
            );
            let value = serde_json::to_value(&report).unwrap_or_default();
            if args.full {
                return Ok(Out { human: pretty_json(&value), json: value });
            }
            let mut human = summary.clone();
            for effect in &report.uncertain_in_flight {
                human.push_str(&format!("\nunknown pending reconciliation: {} ({})", effect.effect_id, effect.status));
            }
            let mut compact = json!({"ok": true, "summary": summary});
            if !report.uncertain_in_flight.is_empty() {
                compact["uncertain_in_flight"] = json!(report.uncertain_in_flight);
            }
            Ok(Out { human, json: compact })
        }
        AuthorityCmd::Approve(args) => {
            let approver = parse_principal(&args.approver)?;
            let (mut file, mut store) = load_local_authority_store(&dir)?;
            let grant = store.approve_request(
                &args.request_id,
                &approver,
                &args.approver_grant_id,
                &args.expected_digest,
                args.new_grant_id,
                now,
            )?;
            if let Some(req) = store.request(&args.request_id).cloned() {
                file.pending_requests.insert(args.request_id.clone(), req);
            }
            file.grants.insert(grant.grant_id.clone(), grant.clone());
            let persistence = crate::orchestration::persistence::AuthorityPersistence::new(&dir)
                .map_err(|e| RpcError::internal(format!("cannot open authority writer: {e}")))?;
            persistence.save_deferred(file);
            persistence
                .flush_blocking()
                .map_err(|e| RpcError::internal(format!("cannot flush authority table: {e}")))?;
            let _ = crate::orchestration::audit::AuthorityAudit::new(&dir).append(
                &crate::orchestration::audit::AuthorityAuditEvent::OneTimeGrantIssued {
                    request_id: args.request_id,
                    grant_id: grant.grant_id.clone(),
                    approver,
                    requester: grant.grantee.clone(),
                    action: grant.rules.first().map(|r| r.action.clone()).unwrap_or_default(),
                    scope: grant.rules.first().map(|r| r.scope.clone()).unwrap_or_default(),
                    params_digest: grant.bound_params_digest.clone().unwrap_or_default(),
                    ms: now,
                },
            );
            let human = format!("issued one-time grant {} (single use, long-term unchanged)", grant.grant_id);
            let grant_id = grant.grant_id.clone();
            let value = json!({"grant": grant});
            if args.full {
                return Ok(Out { human: pretty_json(&value), json: value });
            }
            let summary = human.clone();
            let compact = json!({"ok": true, "summary": summary, "grant_id": grant_id});
            Ok(Out { human, json: compact })
        }
        AuthorityCmd::RoleSwitch(args) => {
            use crate::orchestration::role_config::templates::{DispatchRoleInput, resolve_role_template};
            if args.role_file.is_some() && args.role_json.is_some() {
                return Err(RpcError::invalid_params("pass either --role-file or --role-json, not both"));
            }
            let actor = parse_principal(&args.actor)?;
            let target_agent = parse_principal(&args.target_agent)?;
            let requested_checkout = args.checkout.unwrap_or_else(|| PathBuf::from("."));
            let checkout = crate::orchestration::role_config::absolute_checkout(&requested_checkout)?;
            let self_check_command = crate::orchestration::role_config::self_check_command(&checkout);
            if paths.socket.exists() {
                let mut params = json!({
                    "actor": actor,
                    "target_agent": target_agent,
                    "parent_grant_id": args.parent_grant_id,
                    "new_grant_id": args.new_grant_id,
                    "role_name": args.role_name,
                    "role_file": args.role_file,
                    "role_json": args.role_json,
                    "scope": args.scope,
                    "expires_at_ms": args.expires_at_ms,
                    "budget_limit": args.budget_limit,
                    "identity_prompt": args.identity_prompt,
                    "worktree_uuid": args.worktree_uuid,
                    "node_attempt": args.node_attempt,
                    "checkout": checkout.display().to_string(),
                    "caller": super::super::caller(),
                });
                if let Some(token) = coordinator_token(paths) {
                    params["coordinator_token"] = json!(token);
                }
                let value = call(paths, "authority.role_switch", params)?;
                let human = value["message"].as_str().unwrap_or_default().to_string();
                if args.full {
                    return Ok(Out { human: pretty_json(&value), json: value });
                }
                let summary = human.clone();
                return Ok(Out {
                    human,
                    json: json!({
                        "ok": true,
                        "summary": summary,
                        "role_name": value["role_name"],
                        "new_grant_id": value["new_grant_id"],
                        "self_check_command": value["self_check_command"],
                    }),
                });
            }
            let roots = crate::orchestration::role_config::Roots::from_env(&checkout);
            let dispatch = match (args.role_file.as_deref(), args.role_json.as_deref()) {
                (Some(path), None) => Some(DispatchRoleInput::RoleFile(Path::new(path))),
                (None, Some(json)) => Some(DispatchRoleInput::InlineJson(json)),
                _ => None,
            };
            let template = resolve_role_template(&args.role_name, &roots, dispatch)?;
            let (work_role, permission, role_contract) = match template.work_role() {
                Some(work_role) => {
                    let profile = crate::orchestration::role_config::resolve(work_role, &roots)?;
                    (Some(work_role), Some(profile.permission), profile.body)
                }
                None => (None, None, String::new()),
            };
            let (mut file, mut store) = load_local_authority_store(&dir)?;
            let receipt = crate::orchestration::admission::switch_agent_role_atomic(
                &mut store,
                &crate::orchestration::admission::RoleSwitchRequest {
                    actor: &actor,
                    target_agent: &target_agent,
                    parent_grant_id: &args.parent_grant_id,
                    new_grant_id: &args.new_grant_id,
                    template: &template,
                    scope: &args.scope,
                    expires_at_ms: args.expires_at_ms,
                    budget_limit: args.budget_limit,
                    identity_prompt_override: args.identity_prompt.as_deref(),
                    worktree_uuid: args.worktree_uuid.as_deref(),
                    node_attempt: args.node_attempt,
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
                crate::orchestration::types::RoleGrant {
                    role_name: template.name.clone(),
                    work_role: work_role.map(|r| r.name().into()),
                    permission,
                    scope: crate::orchestration::authority::normalize_scope(&args.scope)?,
                    role_contract,
                },
            );
            let persistence = crate::orchestration::persistence::AuthorityPersistence::new(&dir)
                .map_err(|e| RpcError::internal(format!("cannot open authority writer: {e}")))?;
            persistence.save_deferred(file);
            persistence
                .flush_blocking()
                .map_err(|e| RpcError::internal(format!("cannot flush authority table: {e}")))?;
            let _ = crate::orchestration::audit::AuthorityAudit::new(&dir).append(
                &crate::orchestration::audit::AuthorityAuditEvent::RoleSwitched {
                    agent_uuid: target_agent.agent_uuid().unwrap_or_default().into(),
                    actor,
                    from_preset: None,
                    to_preset: template.preset.clone(),
                    source: template.source.into(),
                    content_digest: Some(template.content_digest),
                    revoked_grants: receipt.revoked_grants.clone(),
                    new_grant_ids: vec![receipt.new_grant_id.clone()],
                    ms: now,
                },
            );
            let error = "no running core daemon; cannot deliver role-switch notification";
            let message = crate::orchestration::admission::role_switch_confirmation(
                &args.target_agent,
                &template.name,
                false,
                Some(error),
                &self_check_command,
            );
            let value = json!({
                "role_name": template.name,
                "work_role": work_role.map(|r| r.name()),
                "permission": permission.map(|p| p.name()),
                "revoked_grants": receipt.revoked_grants,
                "new_grant_id": receipt.new_grant_id,
                "derived_prompt": receipt.derived_prompt,
                "self_check_command": self_check_command.clone(),
                "worktree_uuid_preserved": receipt.worktree_uuid_preserved,
                "node_attempt_preserved": receipt.node_attempt_preserved,
                "notification_delivered": false,
                "notification_error": error,
                "message": message,
            });
            if args.full {
                return Ok(Out { human: pretty_json(&value), json: value });
            }
            let summary = message.clone();
            let compact = json!({
                "ok": true,
                "summary": summary,
                "role_name": value["role_name"],
                "self_check_command": self_check_command,
                "new_grant_id": value["new_grant_id"],
                "uncertain_in_flight": value["uncertain_in_flight"],
            });
            Ok(Out { human: message, json: compact })
        }
        AuthorityCmd::Snapshot(args) => {
            let principal = parse_principal(&args.principal)?;
            let (file, store) = load_local_authority_store(&dir)?;
            let snapshot = store.snapshot_for(&principal, now);
            if args.full {
                let human = crate::orchestration::role_adapters::render_permission_prompt(&snapshot, None);
                return Ok(Out { human, json: json!({"snapshot": snapshot}) });
            }
            let expired: Vec<_> = file
                .grants
                .values()
                .filter(|grant| {
                    &grant.grantee == &principal
                        && (grant.status == crate::orchestration::authority::GrantStatus::Expired
                            || grant.expires_at_ms.is_some_and(|expires| expires <= now))
                })
                .cloned()
                .collect();
            let pending: Vec<_> = file
                .pending_requests
                .values()
                .filter(|req| {
                    req.status == crate::orchestration::authority::RequestStatus::Pending && req.requester == principal
                })
                .cloned()
                .collect();
            let summary = format!(
                "snapshot {}: {} active grant(s), {} expired, {} pending request(s)",
                serde_json::to_string(&principal).unwrap_or_default(),
                snapshot.active_grant_ids.len(),
                expired.len(),
                pending.len()
            );
            let mut lines = vec![summary.clone()];
            for grant in &expired {
                lines.push(format!("expired grant: {}", grant.grant_id));
            }
            for request in &pending {
                lines.push(format!(
                    "pending request: {} action={} scope={}",
                    request.request_id, request.action, request.scope
                ));
            }
            let value = json!({
                "ok": expired.is_empty() && pending.is_empty(),
                "summary": summary,
                "principal": snapshot.principal,
                "active_grant_ids": snapshot.active_grant_ids,
                "expired_grants": expired,
                "pending_requests": pending,
            });
            Ok(Out { human: lines.join("\n"), json: value })
        }
        AuthorityCmd::Request(args) => {
            let run_id = std::env::var("TORCHO_RUN_ID").ok().filter(|v| !v.trim().is_empty()).ok_or_else(|| {
                RpcError::new(
                    "permission_denied",
                    "authority request requires an active run binding (TORCHO_RUN_ID)",
                    "run inside a bound agent terminal",
                )
            })?;
            let core_store = crate::orchestration::core_store::CoreStore::load(&dir)?;
            let params = build_write_scope_request_params(&core_store, &run_id, &args.write)?;
            let value = call(paths, "authority.write_scope_request", with_caller(paths, params))?;
            let request_id = value["record"]["request_id"].as_str().unwrap_or("?");
            let state = value["record"]["state"].as_str().unwrap_or("?");
            let reused = value["reused"].as_bool().unwrap_or(false);
            let human = if reused {
                format!("reused write-scope request {request_id} (state={state})")
            } else {
                format!("submitted write-scope request {request_id} (state={state})")
            };
            Ok(Out { human, json: value })
        }
        AuthorityCmd::Reject(args) => {
            if args.reason.trim().is_empty() {
                return Err(RpcError::invalid_params("reject reason must not be empty"));
            }
            let core_store = crate::orchestration::core_store::CoreStore::load(&dir)?;
            if let Some(record) = core_store.write_scope_request(&args.request_id).cloned() {
                let value = call(
                    paths,
                    "authority.write_scope_refuse",
                    with_caller(
                        paths,
                        json!({
                            "request_id": record.request_id,
                            "expected_revision": record.revision,
                            "reason": args.reason,
                        }),
                    ),
                )?;
                let request_id = value["record"]["request_id"].as_str().unwrap_or(&args.request_id);
                let state = value["record"]["state"].as_str().unwrap_or("?");
                let human = format!("rejected write-scope request {request_id} (state={state})");
                return Ok(Out { human, json: value });
            }
            let (mut file, mut store) = load_local_authority_store(&dir)?;
            if file.pending_requests.contains_key(&args.request_id) {
                let updated = store.reject_request(&args.request_id, now)?;
                file.pending_requests.insert(args.request_id.clone(), updated.clone());
                let persistence = crate::orchestration::persistence::AuthorityPersistence::new(&dir)
                    .map_err(|e| RpcError::internal(format!("cannot open authority writer: {e}")))?;
                persistence.save_deferred(file);
                persistence
                    .flush_blocking()
                    .map_err(|e| RpcError::internal(format!("cannot flush authority table: {e}")))?;
                let _ = crate::orchestration::audit::AuthorityAudit::new(&dir).append(
                    &crate::orchestration::audit::AuthorityAuditEvent::PermissionDenied {
                        principal: updated.requester,
                        action: updated.action,
                        scope: updated.scope,
                        domain: updated.domain,
                        reason: args.reason.clone(),
                        requestable: false,
                        ms: now,
                    },
                );
                let human = format!("rejected request {} (status=denied): {}", args.request_id, args.reason);
                let json = json!({
                    "ok": true,
                    "request_id": args.request_id,
                    "status": "denied",
                    "reason": args.reason,
                });
                return Ok(Out { human, json });
            }
            Err(RpcError::new(
                "not_found",
                format!("request {:?} not found", args.request_id),
                "run `torcho authority list`",
            ))
        }
    }
}

pub(super) fn build_write_scope_request_params(
    store: &crate::orchestration::core_store::CoreStore,
    run_id: &str,
    raw_writes: &[String],
) -> Result<Value, RpcError> {
    use sha2::{Digest, Sha256};

    if raw_writes.is_empty() {
        return Err(RpcError::invalid_params("authority request requires at least one --write <path>"));
    }
    let mut requested_scopes = Vec::new();
    for raw in raw_writes {
        let entry = crate::orchestration::write_scope::ScopeEntry::from_raw(raw, false)?;
        if !requested_scopes.contains(&entry) {
            requested_scopes.push(entry);
        }
    }
    let run = store.runs().values().find(|run| run.run_id == run_id).ok_or_else(|| {
        RpcError::new(
            "not_found",
            format!("bound run {run_id:?} not found"),
            "run inside an active dispatched terminal",
        )
    })?;
    let agent = store
        .state()
        .agents
        .get(&run.agent_uuid)
        .ok_or_else(|| RpcError::new("not_found", format!("bound agent {:?} not found", run.agent_uuid), ""))?;
    let worktree_uuid = agent.worktree_uuid.as_deref().ok_or_else(|| {
        RpcError::new(
            crate::orchestration::core_store::worktree::KIND_WORKSPACE_MISMATCH,
            format!("agent {} is not bound to a worktree", run.agent_uuid),
            "dispatch the run in a managed worktree before requesting write scope",
        )
    })?;
    let worktree = store
        .state()
        .worktrees
        .get(worktree_uuid)
        .ok_or_else(|| RpcError::new("not_found", format!("worktree {worktree_uuid:?} not found"), ""))?;
    let scope_version = store.task_write_claim(&run.node_uuid).map_or(0, |claim| claim.scope_version);
    let permission_epoch = agent.revocation_epoch;
    let bytes = serde_json::to_vec(&(
        &run.node_uuid,
        worktree_uuid,
        worktree.generation,
        scope_version,
        permission_epoch,
        &requested_scopes,
    ))
    .unwrap_or_default();
    let delta_digest: String = Sha256::digest(&bytes).iter().map(|b| format!("{b:02x}")).collect();
    let request_id = format!("wsr-{}-{}", run.node_uuid, &delta_digest[..12]);
    Ok(json!({
        "request_id": request_id,
        "requester_agent_uuid": run.agent_uuid,
        "node_uuid": run.node_uuid,
        "worktree_uuid": worktree_uuid,
        "worktree_generation": worktree.generation,
        "scope_version": scope_version,
        "permission_epoch": permission_epoch,
        "delta_digest": delta_digest,
        "requested_scopes": requested_scopes,
        "approver_agent_uuid": agent.parent_agent_uuid,
        "approver_waiting_on_requester": Value::Null,
    }))
}
