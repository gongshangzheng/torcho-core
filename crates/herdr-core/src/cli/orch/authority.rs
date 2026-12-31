use super::*;

pub(super) fn run_authority(paths: &Paths, action: AuthorityCmd) -> Result<Out, RpcError> {
    let dir = paths.state.join(crate::orchestration::DIR);
    let now = crate::runtime::now_ms();
    match action {
        AuthorityCmd::List(args) => {
            let principal = args.principal.as_deref().map(parse_principal).transpose()?;
            let value = call(
                paths,
                "authority.list",
                with_caller(paths, add_auth_keys(json!({"principal": principal}))),
            )?;
            if args.full {
                let human = pretty_json(&value);
                return Ok(Out { human, json: value });
            }
            let grants: Vec<crate::orchestration::authority::PermissionGrant> = value
                .get("grants")
                .cloned()
                .map(serde_json::from_value)
                .transpose()
                .map_err(|error| RpcError::internal(format!("invalid authority.list grants payload: {error}")))?
                .unwrap_or_default();
            let pending_requests: Vec<Value> =
                value.get("pending_requests").and_then(Value::as_array).cloned().unwrap_or_default();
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
                    request["request_id"].as_str().unwrap_or("?"),
                    request["action"].as_str().unwrap_or("?"),
                    request["scope"].as_str().unwrap_or("?")
                ));
            }
            let compact = json!({
                "ok": expired.is_empty() && pending_requests.is_empty(),
                "summary": summary,
                "expired_grants": expired,
                "pending_requests": pending_requests,
            });
            Ok(Out { human: lines.join("\n"), json: compact })
        }
        AuthorityCmd::Revoke(args) => {
            let value = call(
                paths,
                "authority.revoke",
                with_caller(
                    paths,
                    add_auth_keys(json!({
                        "grant_id": args.grant_id,
                        "active_effect_ids": args.active_effects,
                    })),
                ),
            )?;
            let report = value.get("report").cloned().unwrap_or(Value::Null);
            if args.full {
                return Ok(Out { human: pretty_json(&report), json: report });
            }
            let revoked_grants = report["revocation"]["revoked_grants"].as_array().map_or(0, Vec::len);
            let revoked_one_time = report["revocation"]["revoked_one_time_grants"].as_array().map_or(0, Vec::len);
            let revoked_requests = report["revocation"]["revoked_requests"].as_array().map_or(0, Vec::len);
            let uncertain = report["uncertain_in_flight"].as_array().map(Vec::as_slice).unwrap_or_default();
            let summary = format!(
                "revoked {} grant(s), {} one-time grant(s), {} pending request(s); {} uncertain in-flight effect(s)",
                revoked_grants,
                revoked_one_time,
                revoked_requests,
                uncertain.len()
            );
            let mut human = summary.clone();
            for effect in uncertain {
                human.push_str(&format!(
                    "\nunknown pending reconciliation: {} ({})",
                    effect["effect_id"].as_str().unwrap_or("?"),
                    effect["status"].as_str().unwrap_or("?")
                ));
            }
            let mut compact = json!({"ok": true, "summary": summary});
            if !uncertain.is_empty() {
                compact["uncertain_in_flight"] = json!(uncertain);
            }
            Ok(Out { human, json: compact })
        }
        AuthorityCmd::Approve(args) => {
            let approver = parse_principal(&args.approver)?;
            let value = call(
                paths,
                "authority.approve",
                with_caller(
                    paths,
                    add_auth_keys(json!({
                        "request_id": args.request_id,
                        "approver": approver,
                        "approver_grant_id": args.approver_grant_id,
                        "expected_digest": args.expected_digest,
                        "new_grant_id": args.new_grant_id,
                    })),
                ),
            )?;
            if args.full {
                return Ok(Out { human: pretty_json(&value), json: value });
            }
            let grant_id = value["grant"]["grant_id"].as_str().unwrap_or_default().to_string();
            let human = format!("issued one-time grant {grant_id} (single use, long-term unchanged)");
            let compact = json!({"ok": true, "summary": human, "grant_id": grant_id});
            Ok(Out { human, json: compact })
        }
        AuthorityCmd::RoleSwitch(args) => {
            if args.role_file.is_some() && args.role_json.is_some() {
                return Err(RpcError::invalid_params("pass either --role-file or --role-json, not both"));
            }
            let actor = parse_principal(&args.actor)?;
            let target_agent = parse_principal(&args.target_agent)?;
            let requested_checkout = args.checkout.unwrap_or_else(|| PathBuf::from("."));
            let checkout = crate::orchestration::role_config::absolute_checkout(&requested_checkout)?;
            let params = json!({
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
            });
            let value = call(paths, "authority.role_switch", with_caller(paths, add_auth_keys(params)))?;
            let human = value["message"].as_str().unwrap_or_default().to_string();
            if args.full {
                return Ok(Out { human: pretty_json(&value), json: value });
            }
            let summary = human.clone();
            Ok(Out {
                human,
                json: json!({
                    "ok": true,
                    "summary": summary,
                    "role_name": value["role_name"],
                    "new_grant_id": value["new_grant_id"],
                    "self_check_command": value["self_check_command"],
                }),
            })
        }
        AuthorityCmd::Snapshot(args) => {
            let principal = parse_principal(&args.principal)?;
            let value = call(
                paths,
                "authority.snapshot",
                with_caller(paths, add_auth_keys(json!({"principal": principal}))),
            )?;
            let snapshot: crate::orchestration::authority::EffectivePermissionSnapshot =
                serde_json::from_value(value.get("snapshot").cloned().unwrap_or(Value::Null))
                    .map_err(|error| RpcError::internal(format!("invalid authority.snapshot payload: {error}")))?;
            if args.full {
                let human = crate::orchestration::role_adapters::render_permission_prompt(&snapshot, None);
                return Ok(Out { human, json: json!({"snapshot": snapshot}) });
            }
            let summary = format!(
                "snapshot {}: {} active grant(s), 0 expired, 0 pending request(s)",
                serde_json::to_string(&principal).unwrap_or_default(),
                snapshot.active_grant_ids.len(),
            );
            let compact = json!({
                "ok": true,
                "summary": summary,
                "principal": snapshot.principal,
                "active_grant_ids": snapshot.active_grant_ids,
                "expired_grants": [],
                "pending_requests": [],
            });
            Ok(Out { human: summary, json: compact })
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
        AuthorityCmd::MigrateLegacy(args) => {
            let value = call(
                paths,
                "authority.migrate_legacy",
                with_caller(paths, add_auth_keys(json!({"agent_uuid": args.agent}))),
            )?;
            let count = value["migrated"].as_array().map_or(0, Vec::len);
            let skipped = value["skipped"].as_u64().unwrap_or(0);
            let human = format!("migrated {count} legacy run grant(s), skipped {skipped}");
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
            let mut file = crate::orchestration::persistence::load_authority(&dir)?;
            let mut store = crate::orchestration::authority::AuthorityStore::new();
            for grant in file.grants.values().cloned() {
                store.restore_grant(grant)?;
            }
            for req in file.pending_requests.values().cloned() {
                let _ = store.submit_request(req);
            }
            for (node_id, writers) in &file.node_writers {
                for writer in writers {
                    store.record_code_write(node_id, &crate::orchestration::authority::Principal::Agent(writer.clone()));
                }
            }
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
