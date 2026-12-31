use super::*;

pub(super) fn run_authority(paths: &Paths, action: AuthorityCmd) -> Result<Out, RpcError> {
    let now = crate::runtime::now_ms();
    match action {
        AuthorityCmd::Roles(_) => unreachable!("roles returns before resolving paths"),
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
    }
}
