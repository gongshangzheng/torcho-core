//! Run-side wiring for the three-tier authority gate: `Ask` parks a `Node` in
//! `Waiting` (`waitReason = needs_authority`, `waitOwner = Principal`,
//! `releaseEvent = SignalReady`, `returnPoint`, request digest), `Deny` rejects
//! immediately with `permission_denied` without parking or waking any principal
//! unless a named adjudicator still holds an active allow grant for the
//! uncovered action, one-time approvals are consumed once, and cascade
//! revocations preserve uncertain in-flight effects as observable
//! reconciliation items.

use crate::orchestration::authority::{
    AuthorityDomain, AuthorityStore, CommandInput, GateDecision, KIND_NEEDS_AUTHORITY, OneTimeGrantRequest,
    PermissionTier, PolicyApprovalMatch, PolicyEffect, PolicyInput, PolicyRule, PolicyRuleMatch, Principal,
    RevocationOutcome, evaluate_policy_input, is_global_deny_action, normalize_scope, permission_denied_error,
    policy_bound_params_digest, policy_rules_digest, scope_covers,
};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const RELEASE_EVENT_SIGNAL_READY: &str = "SignalReady";

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct AuthorityWaitState {
    pub node_id: String,
    pub wait_reason: String,
    pub wait_owner: Option<Principal>,
    pub release_event: String,
    pub return_point: String,
    pub request_id: String,
    pub request_digest: String,
    pub domain: AuthorityDomain,
    pub action: String,
    pub scope: String,
}

#[derive(Debug, PartialEq)]
pub enum GateActionOutcome {
    Allowed { grant_id: String, one_time_consumed: bool },
    WaitingAuthority(AuthorityWaitState),
    Denied { error: RpcError },
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct InFlightObservation {
    pub effect_id: String,
    pub status: String,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct RevocationEffectReport {
    pub revocation: RevocationOutcome,
    pub uncertain_in_flight: Vec<InFlightObservation>,
}

#[derive(Clone, Copy, Debug)]
pub struct GateCheckInput<'a> {
    pub node_id: &'a str,
    pub return_point: &'a str,
    pub requester: &'a Principal,
    pub action: &'a str,
    pub scope: &'a str,
    pub domain: AuthorityDomain,
    pub params_digest: &'a str,
    pub policy_revision: u64,
    pub request_id: &'a str,
    pub request_expires_at_ms: u64,
    pub parent_grant_id: Option<&'a str>,
    pub now_ms: u64,
}

/// Evaluates an action against active `PermissionGrant` records only.
/// - `Allow`: proceeds immediately; consumes a matched one-time grant atomically.
/// - `Ask`: parks the Node descriptor in `Waiting(needs_authority)` with a
///   digest-bound `OneTimeGrantRequest` and `waitOwner` pointing to any matching
///   `Principal` (human or explicitly authorized agent).
/// - `Deny`: returns `permission_denied` immediately without parking, without
///   creating a request, and without waking any `Principal`. A revoked or
///   otherwise uncovered action parks with a named adjudicator when one still
///   holds an active allow grant; an explicit deny rule remains an immediate
///   refusal.
pub fn evaluate_and_park(
    store: &mut AuthorityStore,
    input: &GateCheckInput<'_>,
) -> Result<GateActionOutcome, RpcError> {
    match store.evaluate(
        input.requester,
        input.action,
        input.scope,
        input.domain,
        Some(input.params_digest),
        input.now_ms,
    ) {
        GateDecision::Allow { grant_id, one_time: true } => {
            store.consume_one_time_grant(&grant_id, input.action, input.scope, input.params_digest, input.now_ms)?;
            Ok(GateActionOutcome::Allowed { grant_id, one_time_consumed: true })
        }
        GateDecision::Allow { grant_id, one_time: false } => {
            Ok(GateActionOutcome::Allowed { grant_id, one_time_consumed: false })
        }
        GateDecision::Ask { wait_owner, domain, action, scope, .. } => {
            let Some(wait_owner) = wait_owner else {
                return Ok(GateActionOutcome::Denied {
                    error: permission_denied_error(format!(
                        "action {action:?} in scope {scope:?} requires a named adjudicator, but no active allow grant names one"
                    )),
                });
            };
            if let Some(parent_id) = input.parent_grant_id
                && !store.grant_is_effective(parent_id, input.now_ms)
            {
                return Ok(GateActionOutcome::Denied {
                    error: permission_denied_error(format!("request parent grant {parent_id:?} is no longer active")),
                });
            }
            park_authority_wait(
                store,
                input,
                wait_owner,
                domain,
                action,
                scope,
                input.parent_grant_id.map(str::to_string),
            )
        }
        GateDecision::Deny { reason, .. } => {
            let Some((wait_owner, scope)) = uncovered_action_adjudicator(store, input) else {
                return Ok(GateActionOutcome::Denied { error: permission_denied_error(reason) });
            };
            let parent_grant_id = input
                .parent_grant_id
                .filter(|id| store.grant_is_effective(id, input.now_ms))
                .map(str::to_string)
                .or_else(|| adjudicator_grant_id(store, &wait_owner, input.domain, input.action, &scope, input.now_ms));
            park_authority_wait(store, input, wait_owner, input.domain, input.action.into(), scope, parent_grant_id)
        }
    }
}

fn park_authority_wait(
    store: &mut AuthorityStore,
    input: &GateCheckInput<'_>,
    wait_owner: Principal,
    domain: AuthorityDomain,
    action: String,
    scope: String,
    parent_grant_id: Option<String>,
) -> Result<GateActionOutcome, RpcError> {
    let req = OneTimeGrantRequest::new(
        input.request_id,
        input.requester.clone(),
        action.clone(),
        scope.clone(),
        domain,
        input.params_digest,
        input.policy_revision,
        input.request_expires_at_ms,
        Some(wait_owner.clone()),
        parent_grant_id,
    )?;
    let request_digest = req.request_digest.clone();
    store.submit_request(req)?;
    Ok(GateActionOutcome::WaitingAuthority(AuthorityWaitState {
        node_id: input.node_id.into(),
        wait_reason: KIND_NEEDS_AUTHORITY.into(),
        wait_owner: Some(wait_owner),
        release_event: RELEASE_EVENT_SIGNAL_READY.into(),
        return_point: input.return_point.into(),
        request_id: input.request_id.into(),
        request_digest,
        domain,
        action,
        scope,
    }))
}

/// A revoked or otherwise uncovered action still parks with a named adjudicator
/// when one holds an active allow grant. An explicit deny rule for the
/// requester remains an immediate refusal.
fn uncovered_action_adjudicator(store: &AuthorityStore, input: &GateCheckInput<'_>) -> Option<(Principal, String)> {
    let scope = normalize_scope(input.scope).ok()?;
    let hard_denied = store.snapshot_for(input.requester, input.now_ms).effective_rules.iter().any(|rule| {
        rule.action == input.action && rule.tier == PermissionTier::Deny && scope_covers(&rule.scope, &scope)
    });
    if hard_denied {
        return None;
    }
    let wait_owner = store.find_adjudicator(input.domain, input.action, &scope, input.now_ms)?;
    Some((wait_owner, scope))
}

fn adjudicator_grant_id(
    store: &AuthorityStore,
    owner: &Principal,
    domain: AuthorityDomain,
    action: &str,
    scope: &str,
    now_ms: u64,
) -> Option<String> {
    store.snapshot_for(owner, now_ms).active_grant_ids.into_iter().find(|grant_id| {
        store.grant(grant_id).is_some_and(|grant| {
            !grant.one_time
                && grant.domain >= domain
                && grant.rules.iter().any(|rule| {
                    rule.action == action && rule.tier == PermissionTier::Allow && scope_covers(&rule.scope, scope)
                })
        })
    })
}

/// Cascade-revokes a grant and keeps any active in-flight effects explicitly
/// observable as unknown pending reconciliation rather than claiming rollback.
pub fn revoke_and_record_uncertain_effects(
    store: &mut AuthorityStore,
    root_grant_id: &str,
    active_effect_ids: &[&str],
) -> Result<RevocationEffectReport, RpcError> {
    let revocation = store.revoke_grant(root_grant_id)?;
    let uncertain_in_flight = active_effect_ids
        .iter()
        .map(|id| InFlightObservation { effect_id: (*id).into(), status: "unknown_pending_reconciliation".into() })
        .collect();
    Ok(RevocationEffectReport { revocation, uncertain_in_flight })
}

#[derive(Clone, Debug)]
pub struct PolicyGateInput<'a> {
    pub gate: GateCheckInput<'a>,
    pub command: CommandInput<'a>,
    pub global_rules: &'a [PolicyRule],
    pub project_rules: &'a [PolicyRule],
    pub verified_parent: Option<&'a Principal>,
}

#[derive(Clone, Debug)]
pub struct FileWritePolicyGateInput<'a> {
    pub gate: GateCheckInput<'a>,
    pub action: &'a str,
    pub normalized_path: &'a str,
    pub global_rules: &'a [PolicyRule],
    pub project_rules: &'a [PolicyRule],
    pub verified_parent: Option<&'a Principal>,
}

#[derive(Debug, PartialEq)]
pub struct PolicyGateResult {
    pub outcome: GateActionOutcome,
    pub matched_rule: Option<PolicyRuleMatch>,
}

fn format_rule_reason(rule: &PolicyRuleMatch) -> String {
    format!("policy rule {:?} ({}): {}", rule.name, rule.layer.name(), rule.reason)
}

/// Evaluates declarative global and project command rules before grant
/// consumption or waiting. When no rule matches, delegates unchanged to
/// [`evaluate_and_park`].
pub fn evaluate_with_policy_and_park(
    store: &mut AuthorityStore,
    input: &PolicyGateInput<'_>,
) -> Result<PolicyGateResult, RpcError> {
    let policy_input = PolicyInput::Command(input.command.clone());
    evaluate_matched_rule_and_park(
        store,
        &input.gate,
        &policy_input,
        input.global_rules,
        input.project_rules,
        input.verified_parent,
    )
}

/// Evaluates declarative global and project `file.write` path rules before
/// grant consumption or waiting. When no rule matches, delegates unchanged to
/// [`evaluate_and_park`].
pub fn evaluate_file_write_with_policy_and_park(
    store: &mut AuthorityStore,
    input: &FileWritePolicyGateInput<'_>,
) -> Result<PolicyGateResult, RpcError> {
    let policy_input = PolicyInput::FileWrite { action: input.action, path: input.normalized_path };
    evaluate_matched_rule_and_park(
        store,
        &input.gate,
        &policy_input,
        input.global_rules,
        input.project_rules,
        input.verified_parent,
    )
}

fn evaluate_matched_rule_and_park(
    store: &mut AuthorityStore,
    gate: &GateCheckInput<'_>,
    policy_input: &PolicyInput<'_>,
    global_rules: &[PolicyRule],
    project_rules: &[PolicyRule],
    verified_parent: Option<&Principal>,
) -> Result<PolicyGateResult, RpcError> {
    let Some(matched_rule) = evaluate_policy_input(global_rules, project_rules, policy_input)? else {
        return Ok(PolicyGateResult { outcome: evaluate_and_park(store, gate)?, matched_rule: None });
    };
    if matched_rule.effect == PolicyEffect::Deny {
        return Ok(PolicyGateResult {
            outcome: GateActionOutcome::Denied { error: permission_denied_error(format_rule_reason(&matched_rule)) },
            matched_rule: Some(matched_rule),
        });
    }

    let Ok(norm_scope) = normalize_scope(gate.scope) else {
        return Ok(PolicyGateResult {
            outcome: GateActionOutcome::Denied {
                error: permission_denied_error(format!("invalid scope {:?}", gate.scope)),
            },
            matched_rule: Some(matched_rule),
        });
    };
    if is_global_deny_action(gate.action) {
        return Ok(PolicyGateResult {
            outcome: GateActionOutcome::Denied {
                error: permission_denied_error(format!("action {:?} is hard-denied by global redline", gate.action)),
            },
            matched_rule: Some(matched_rule),
        });
    }
    if let GateDecision::Deny { reason, .. } =
        store.evaluate(gate.requester, gate.action, &norm_scope, gate.domain, None, gate.now_ms)
    {
        return Ok(PolicyGateResult {
            outcome: GateActionOutcome::Denied { error: permission_denied_error(reason) },
            matched_rule: Some(matched_rule),
        });
    }

    let rules_digest = policy_rules_digest(global_rules, project_rules)?;
    let bound_digest =
        policy_bound_params_digest(gate.params_digest, gate.policy_revision, &rules_digest, matched_rule.effect);
    if let Some(grant_id) = store.find_effective_policy_one_time_grant(&PolicyApprovalMatch {
        grantee: gate.requester,
        action: gate.action,
        scope: &norm_scope,
        domain: gate.domain,
        bound_params_digest: &bound_digest,
        effect: matched_rule.effect,
        verified_parent,
        now_ms: gate.now_ms,
    }) {
        store.consume_one_time_grant(&grant_id, gate.action, &norm_scope, &bound_digest, gate.now_ms)?;
        return Ok(PolicyGateResult {
            outcome: GateActionOutcome::Allowed { grant_id, one_time_consumed: true },
            matched_rule: Some(matched_rule),
        });
    }

    if gate.node_id.trim().is_empty() || gate.return_point.trim().is_empty() {
        return Ok(PolicyGateResult {
            outcome: GateActionOutcome::Denied {
                error: permission_denied_error(format!(
                    "{}: no bound wait context is available",
                    format_rule_reason(&matched_rule)
                )),
            },
            matched_rule: Some(matched_rule),
        });
    }

    let wait_owner = match matched_rule.effect {
        PolicyEffect::AskHuman => {
            store.find_human_adjudicator(gate.domain, gate.action, &norm_scope, Some(gate.requester), gate.now_ms)
        }
        PolicyEffect::EscalateParent => verified_parent
            .filter(|parent| {
                *parent != gate.requester
                    && store.is_eligible_adjudicator(parent, gate.domain, gate.action, &norm_scope, gate.now_ms)
            })
            .cloned(),
        PolicyEffect::Deny => unreachable!("handled above"),
    };
    let Some(wait_owner) = wait_owner else {
        let missing = match matched_rule.effect {
            PolicyEffect::AskHuman => "no eligible human adjudicator is available",
            PolicyEffect::EscalateParent => "no verified eligible direct parent is available",
            PolicyEffect::Deny => unreachable!("handled above"),
        };
        return Ok(PolicyGateResult {
            outcome: GateActionOutcome::Denied {
                error: permission_denied_error(format!("{}: {missing}", format_rule_reason(&matched_rule))),
            },
            matched_rule: Some(matched_rule),
        });
    };
    if let Some(parent_id) = gate.parent_grant_id
        && !store.grant_is_effective(parent_id, gate.now_ms)
    {
        return Ok(PolicyGateResult {
            outcome: GateActionOutcome::Denied {
                error: permission_denied_error(format!("request parent grant {parent_id:?} is no longer active")),
            },
            matched_rule: Some(matched_rule),
        });
    }
    let bound_gate = GateCheckInput { params_digest: &bound_digest, ..*gate };
    let outcome = park_authority_wait(
        store,
        &bound_gate,
        wait_owner,
        gate.domain,
        gate.action.into(),
        norm_scope,
        gate.parent_grant_id.map(str::to_string),
    )?;
    Ok(PolicyGateResult { outcome, matched_rule: Some(matched_rule) })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::authority::{
        GrantStatus, KIND_PERMISSION_DENIED, OneTimeGrantRequest, PermissionGrant, PermissionRule, PermissionTier,
        RequestStatus,
    };

    fn agent(id: &str) -> Principal {
        Principal::Agent(id.into())
    }

    fn root_allow_grant(grant_id: &str, grantee: Principal, action: &str) -> PermissionGrant {
        PermissionGrant {
            grant_id: grant_id.into(),
            parent_grant_id: None,
            issuer: Principal::Human("owner".into()),
            grantee,
            domain: AuthorityDomain::ProjectAuthority,
            rules: vec![PermissionRule::new(action, "*", PermissionTier::Allow)],
            expires_at_ms: Some(10_000),
            budget_limit: Some(10),
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: None,
            preset: None,
            source: None,
            content_digest: None,
        }
    }

    fn ask_gate_input<'a>(plan: &'a Principal, request_id: &'a str) -> GateCheckInput<'a> {
        GateCheckInput {
            node_id: "node-ask",
            return_point: "merge",
            requester: plan,
            action: "worktree:merge_remove",
            scope: "*",
            domain: AuthorityDomain::ProjectAuthority,
            params_digest: "params-merge",
            policy_revision: 1,
            request_id,
            request_expires_at_ms: 5_000,
            parent_grant_id: Some("g-plan-ask"),
            now_ms: 1_000,
        }
    }

    fn setup_store() -> AuthorityStore {
        let mut store = AuthorityStore::new();
        store
            .insert_root_grant(PermissionGrant {
                grant_id: "g-arch".into(),
                parent_grant_id: None,
                issuer: Principal::Human("owner".into()),
                grantee: agent("arch-1"),
                domain: AuthorityDomain::ProjectAuthority,
                rules: vec![
                    PermissionRule::new("repo:read", "*", PermissionTier::Allow),
                    PermissionRule::new("worktree:merge_remove", "*", PermissionTier::Allow),
                    PermissionRule::new("git:push", "*", PermissionTier::Allow),
                    PermissionRule::new("secrets:read coordinator.token", "*", PermissionTier::Deny),
                ],
                expires_at_ms: Some(10_000),
                budget_limit: Some(100),
                revocation_epoch: 0,
                one_time: false,
                consumed: false,
                status: GrantStatus::Active,
                bound_params_digest: None,
                preset: Some("Architect".into()),
                source: Some("builtin".into()),
                content_digest: None,
            })
            .unwrap();
        store
            .issue_derived_grant(
                PermissionGrant {
                    grant_id: "g-plan".into(),
                    parent_grant_id: Some("g-arch".into()),
                    issuer: agent("arch-1"),
                    grantee: agent("plan-1"),
                    domain: AuthorityDomain::ProjectAuthority,
                    rules: vec![
                        PermissionRule::new("repo:read", "*", PermissionTier::Allow),
                        PermissionRule::new("worktree:merge_remove", "*", PermissionTier::Ask),
                        PermissionRule::new("git:push", "*", PermissionTier::Deny),
                        PermissionRule::new("secrets:read coordinator.token", "*", PermissionTier::Deny),
                    ],
                    expires_at_ms: Some(8_000),
                    budget_limit: Some(50),
                    revocation_epoch: 0,
                    one_time: false,
                    consumed: false,
                    status: GrantStatus::Active,
                    bound_params_digest: None,
                    preset: Some("Planner".into()),
                    source: Some("builtin".into()),
                    content_digest: None,
                },
                1_000,
            )
            .unwrap();
        store
    }

    #[test]
    fn ask_parks_with_agent_wait_owner_and_single_use_grant_never_relaxes_long_term() {
        let mut store = setup_store();
        let req_input = GateCheckInput {
            node_id: "node-7",
            return_point: "merge_step",
            requester: &agent("plan-1"),
            action: "worktree:merge_remove",
            scope: "wt-1",
            domain: AuthorityDomain::ProjectAuthority,
            params_digest: "params-merge-1",
            policy_revision: 1,
            request_id: "req-7",
            request_expires_at_ms: 5_000,
            parent_grant_id: Some("g-plan"),
            now_ms: 1_000,
        };

        let wait = match evaluate_and_park(&mut store, &req_input).unwrap() {
            GateActionOutcome::WaitingAuthority(w) => w,
            other => panic!("expected WaitingAuthority, got {other:?}"),
        };
        assert_eq!(wait.wait_reason, KIND_NEEDS_AUTHORITY);
        assert_eq!(wait.wait_owner, Some(agent("arch-1")));
        assert_eq!(wait.wait_owner.as_ref().and_then(Principal::agent_uuid), Some("arch-1"));
        assert_eq!(wait.release_event, RELEASE_EVENT_SIGNAL_READY);
        assert_eq!(wait.return_point, "merge_step");

        store.approve_request("req-7", &agent("arch-1"), "g-arch", &wait.request_digest, "g-tmp-7", 1_100).unwrap();

        assert_eq!(
            evaluate_and_park(&mut store, &GateCheckInput { now_ms: 1_200, request_id: "req-7b", ..req_input })
                .unwrap(),
            GateActionOutcome::Allowed { grant_id: "g-tmp-7".into(), one_time_consumed: true }
        );

        assert!(matches!(
            evaluate_and_park(&mut store, &GateCheckInput { now_ms: 1_300, request_id: "req-7c", ..req_input })
                .unwrap(),
            GateActionOutcome::WaitingAuthority(_)
        ));
    }

    #[test]
    fn deny_returns_permission_denied_immediately_without_parking_or_creating_request() {
        let mut store = setup_store();
        for action in ["git:push", "secrets:read coordinator.token"] {
            let outcome = evaluate_and_park(
                &mut store,
                &GateCheckInput {
                    node_id: "node-8",
                    return_point: "push_step",
                    requester: &agent("plan-1"),
                    action,
                    scope: "origin/main",
                    domain: AuthorityDomain::ProjectAuthority,
                    params_digest: "p",
                    policy_revision: 1,
                    request_id: "req-deny",
                    request_expires_at_ms: 5_000,
                    parent_grant_id: Some("g-plan"),
                    now_ms: 1_000,
                },
            )
            .unwrap();
            match outcome {
                GateActionOutcome::Denied { error } => assert_eq!(error.kind, KIND_PERMISSION_DENIED),
                other => panic!("expected Denied for {action}, got {other:?}"),
            }
            assert!(store.request("req-deny").is_none());
        }
    }

    #[test]
    fn revoke_blocks_new_actions_and_keeps_in_flight_effects_observable() {
        let mut store = setup_store();
        let report = revoke_and_record_uncertain_effects(&mut store, "g-arch", &["eff-1", "eff-2"]).unwrap();
        assert!(report.revocation.revoked_grants.contains(&"g-plan".into()));
        assert_eq!(report.uncertain_in_flight.len(), 2);
        assert_eq!(report.uncertain_in_flight[0].status, "unknown_pending_reconciliation");

        let after = evaluate_and_park(
            &mut store,
            &GateCheckInput {
                node_id: "node-9",
                return_point: "read_step",
                requester: &agent("plan-1"),
                action: "repo:read",
                scope: "crates",
                domain: AuthorityDomain::ProjectAuthority,
                params_digest: "p",
                policy_revision: 1,
                request_id: "req-after",
                request_expires_at_ms: 5_000,
                parent_grant_id: Some("g-plan"),
                now_ms: 1_500,
            },
        )
        .unwrap();
        assert!(matches!(after, GateActionOutcome::Denied { .. }));
    }

    #[test]
    fn ask_without_a_named_adjudicator_is_denied_without_parking_or_creating_a_request() {
        let mut store = AuthorityStore::new();
        store
            .insert_root_grant(PermissionGrant {
                grant_id: "g-ask-only".into(),
                parent_grant_id: None,
                issuer: Principal::Human("owner".into()),
                grantee: agent("plan-1"),
                domain: AuthorityDomain::ProjectAuthority,
                rules: vec![PermissionRule::new("repo:write", "*", PermissionTier::Ask)],
                expires_at_ms: Some(10_000),
                budget_limit: Some(10),
                revocation_epoch: 0,
                one_time: false,
                consumed: false,
                status: GrantStatus::Active,
                bound_params_digest: None,
                preset: None,
                source: None,
                content_digest: None,
            })
            .unwrap();
        let requester = agent("plan-1");
        let input = GateCheckInput {
            node_id: "node-ask",
            return_point: "write_step",
            requester: &requester,
            action: "repo:write",
            scope: "*",
            domain: AuthorityDomain::ProjectAuthority,
            params_digest: "params-write",
            policy_revision: 1,
            request_id: "req-unadjudicated",
            request_expires_at_ms: 5_000,
            parent_grant_id: Some("g-ask-only"),
            now_ms: 1_000,
        };
        assert!(matches!(
            store.evaluate(
                input.requester,
                input.action,
                input.scope,
                input.domain,
                Some(input.params_digest),
                input.now_ms,
            ),
            GateDecision::Deny { error_kind, requestable, .. }
                if error_kind == KIND_PERMISSION_DENIED && !requestable
        ));
        match evaluate_and_park(&mut store, &input).unwrap() {
            GateActionOutcome::Denied { error } => assert_eq!(error.kind, KIND_PERMISSION_DENIED),
            other => panic!("expected Denied, got {other:?}"),
        }
        assert!(store.request("req-unadjudicated").is_none());
    }

    #[test]
    fn revocation_blocks_queued_and_executing_actions_while_unrelated_work_continues() {
        let mut store = setup_store();
        store.insert_root_grant(root_allow_grant("g-other", agent("other-1"), "repo:read")).unwrap();
        store
            .submit_request(
                OneTimeGrantRequest::new(
                    "req-waiting",
                    agent("plan-1"),
                    "worktree:merge_remove",
                    "*",
                    AuthorityDomain::ProjectAuthority,
                    "params-wait",
                    1,
                    5_000,
                    Some(agent("arch-1")),
                    Some("g-plan".into()),
                )
                .unwrap(),
            )
            .unwrap();

        let report = revoke_and_record_uncertain_effects(&mut store, "g-arch", &["fx-queued", "fx-executing"]).unwrap();
        assert!(report.revocation.revoked_grants.contains(&"g-plan".into()));
        assert_eq!(report.revocation.revoked_requests, vec!["req-waiting"]);
        assert_eq!(store.request("req-waiting").unwrap().status, RequestStatus::Revoked);
        assert_eq!(report.uncertain_in_flight.len(), 2);
        assert!(report.uncertain_in_flight.iter().all(|effect| effect.status == "unknown_pending_reconciliation"));

        let plan = agent("plan-1");
        let queued = evaluate_and_park(
            &mut store,
            &GateCheckInput {
                node_id: "node-queued",
                return_point: "execute",
                requester: &plan,
                action: "repo:read",
                scope: "crates",
                domain: AuthorityDomain::ProjectAuthority,
                params_digest: "p",
                policy_revision: 1,
                request_id: "req-queued",
                request_expires_at_ms: 5_000,
                parent_grant_id: Some("g-plan"),
                now_ms: 1_500,
            },
        )
        .unwrap();
        let wait = match queued {
            GateActionOutcome::WaitingAuthority(wait) => wait,
            other => panic!("expected WaitingAuthority for queued action, got {other:?}"),
        };
        assert_eq!(wait.wait_reason, KIND_NEEDS_AUTHORITY);
        assert_eq!(wait.wait_owner, Some(agent("other-1")));
        assert_eq!(wait.release_event, RELEASE_EVENT_SIGNAL_READY);
        let request = store.request("req-queued").expect("queued action parks a request");
        assert_eq!(request.status, RequestStatus::Pending);
        assert_eq!(request.parent_grant_id.as_deref(), Some("g-other"));

        let safe_boundary = evaluate_and_park(
            &mut store,
            &GateCheckInput {
                node_id: "node-executing",
                return_point: "next_action",
                requester: &plan,
                action: "worktree:merge_remove",
                scope: "*",
                domain: AuthorityDomain::ProjectAuthority,
                params_digest: "p",
                policy_revision: 1,
                request_id: "req-boundary",
                request_expires_at_ms: 5_000,
                parent_grant_id: Some("g-plan"),
                now_ms: 1_600,
            },
        )
        .unwrap();
        assert!(matches!(safe_boundary, GateActionOutcome::Denied { .. }));
        assert!(store.request("req-boundary").is_none());

        let other = agent("other-1");
        assert_eq!(
            evaluate_and_park(
                &mut store,
                &GateCheckInput {
                    node_id: "node-unrelated",
                    return_point: "read",
                    requester: &other,
                    action: "repo:read",
                    scope: "crates",
                    domain: AuthorityDomain::ProjectAuthority,
                    params_digest: "p",
                    policy_revision: 1,
                    request_id: "req-unrelated",
                    request_expires_at_ms: 5_000,
                    parent_grant_id: Some("g-other"),
                    now_ms: 1_700,
                },
            )
            .unwrap(),
            GateActionOutcome::Allowed { grant_id: "g-other".into(), one_time_consumed: false }
        );
    }

    #[test]
    fn revoked_grant_parks_for_a_named_adjudicator_and_denies_when_none_remains() {
        let mut store = setup_store();
        store.revoke_grant("g-plan").unwrap();
        let plan = agent("plan-1");

        let wait = match evaluate_and_park(
            &mut store,
            &GateCheckInput {
                node_id: "node-revoked-read",
                return_point: "read_step",
                requester: &plan,
                action: "repo:read",
                scope: "crates",
                domain: AuthorityDomain::ProjectAuthority,
                params_digest: "params-read",
                policy_revision: 1,
                request_id: "req-revoked-read",
                request_expires_at_ms: 5_000,
                parent_grant_id: Some("g-plan"),
                now_ms: 1_500,
            },
        )
        .unwrap()
        {
            GateActionOutcome::WaitingAuthority(wait) => wait,
            other => panic!("expected WaitingAuthority, got {other:?}"),
        };
        assert_eq!(wait.wait_reason, KIND_NEEDS_AUTHORITY);
        assert_eq!(wait.wait_owner, Some(agent("arch-1")));
        assert_eq!(wait.return_point, "read_step");
        let request = store.request("req-revoked-read").expect("request parked for the named adjudicator");
        assert_eq!(request.status, RequestStatus::Pending);
        assert_eq!(request.parent_grant_id.as_deref(), Some("g-arch"));

        store
            .approve_request(
                "req-revoked-read",
                &agent("arch-1"),
                "g-arch",
                &wait.request_digest,
                "g-tmp-revoked",
                1_550,
            )
            .unwrap();
        assert_eq!(
            evaluate_and_park(
                &mut store,
                &GateCheckInput {
                    node_id: "node-revoked-read",
                    return_point: "read_step",
                    requester: &plan,
                    action: "repo:read",
                    scope: "crates",
                    domain: AuthorityDomain::ProjectAuthority,
                    params_digest: "params-read",
                    policy_revision: 1,
                    request_id: "req-revoked-read-retry",
                    request_expires_at_ms: 5_000,
                    parent_grant_id: Some("g-plan"),
                    now_ms: 1_560,
                },
            )
            .unwrap(),
            GateActionOutcome::Allowed { grant_id: "g-tmp-revoked".into(), one_time_consumed: true }
        );

        store.revoke_grant("g-arch").unwrap();
        match evaluate_and_park(
            &mut store,
            &GateCheckInput {
                node_id: "node-revoked-merge",
                return_point: "merge_step",
                requester: &plan,
                action: "worktree:merge_remove",
                scope: "*",
                domain: AuthorityDomain::ProjectAuthority,
                params_digest: "params-merge",
                policy_revision: 1,
                request_id: "req-revoked-merge",
                request_expires_at_ms: 5_000,
                parent_grant_id: Some("g-plan"),
                now_ms: 1_600,
            },
        )
        .unwrap()
        {
            GateActionOutcome::Denied { error } => assert_eq!(error.kind, KIND_PERMISSION_DENIED),
            other => panic!("expected Denied when no adjudicator remains, got {other:?}"),
        }
        assert!(store.request("req-revoked-merge").is_none());
    }

    #[test]
    fn revoked_adjudicator_reroutes_to_another_named_owner_or_denies_when_none_remains() {
        let mut store = AuthorityStore::new();
        store
            .insert_root_grant(PermissionGrant {
                grant_id: "g-plan-ask".into(),
                parent_grant_id: None,
                issuer: Principal::Human("owner".into()),
                grantee: agent("plan-1"),
                domain: AuthorityDomain::ProjectAuthority,
                rules: vec![PermissionRule::new("worktree:merge_remove", "*", PermissionTier::Ask)],
                expires_at_ms: Some(10_000),
                budget_limit: Some(10),
                revocation_epoch: 0,
                one_time: false,
                consumed: false,
                status: GrantStatus::Active,
                bound_params_digest: None,
                preset: None,
                source: None,
                content_digest: None,
            })
            .unwrap();
        store.insert_root_grant(root_allow_grant("g-arch-1", agent("arch-1"), "worktree:merge_remove")).unwrap();
        store.insert_root_grant(root_allow_grant("g-arch-2", agent("arch-2"), "worktree:merge_remove")).unwrap();
        let plan = agent("plan-1");
        let first = match evaluate_and_park(&mut store, &ask_gate_input(&plan, "req-first")).unwrap() {
            GateActionOutcome::WaitingAuthority(wait) => wait,
            other => panic!("expected WaitingAuthority, got {other:?}"),
        };
        assert_eq!(first.wait_owner, Some(agent("arch-1")));
        store.revoke_grant("g-arch-1").unwrap();
        let second = match evaluate_and_park(&mut store, &ask_gate_input(&plan, "req-second")).unwrap() {
            GateActionOutcome::WaitingAuthority(wait) => wait,
            other => panic!("expected WaitingAuthority after first revoke, got {other:?}"),
        };
        assert_eq!(second.wait_owner, Some(agent("arch-2")));
        store.revoke_grant("g-arch-2").unwrap();
        match evaluate_and_park(&mut store, &ask_gate_input(&plan, "req-third")).unwrap() {
            GateActionOutcome::Denied { error } => assert_eq!(error.kind, KIND_PERMISSION_DENIED),
            other => panic!("expected Denied after all adjudicators were revoked, got {other:?}"),
        }
        assert!(store.request("req-third").is_none());
    }

    #[test]
    fn ask_with_revoked_parent_grant_is_denied_without_creating_request() {
        let mut store = AuthorityStore::new();
        for grant_id in ["g-plan-revoked", "g-plan-active"] {
            store
                .insert_root_grant(PermissionGrant {
                    grant_id: grant_id.into(),
                    parent_grant_id: None,
                    issuer: Principal::Human("owner".into()),
                    grantee: agent("plan-1"),
                    domain: AuthorityDomain::ProjectAuthority,
                    rules: vec![PermissionRule::new("worktree:merge_remove", "*", PermissionTier::Ask)],
                    expires_at_ms: Some(10_000),
                    budget_limit: Some(10),
                    revocation_epoch: 0,
                    one_time: false,
                    consumed: false,
                    status: GrantStatus::Active,
                    bound_params_digest: None,
                    preset: None,
                    source: None,
                    content_digest: None,
                })
                .unwrap();
        }
        store.insert_root_grant(root_allow_grant("g-arch", agent("arch-1"), "worktree:merge_remove")).unwrap();
        store.revoke_grant("g-plan-revoked").unwrap();
        let plan = agent("plan-1");
        let outcome = evaluate_and_park(
            &mut store,
            &GateCheckInput {
                parent_grant_id: Some("g-plan-revoked"),
                ..ask_gate_input(&plan, "req-revoked-parent")
            },
        )
        .unwrap();
        match outcome {
            GateActionOutcome::Denied { error } => assert_eq!(error.kind, KIND_PERMISSION_DENIED),
            other => panic!("expected Denied for revoked parent_grant_id, got {other:?}"),
        }
        assert!(store.request("req-revoked-parent").is_none());
    }

    fn policy_rule(name: &str, prefixes: &[&str], effect: PolicyEffect, reason: &str) -> PolicyRule {
        PolicyRule {
            name: name.into(),
            when: crate::orchestration::authority::PolicySelector {
                command_prefix: prefixes.iter().map(|s| (*s).into()).collect(),
                ..Default::default()
            },
            effect,
            reason: reason.into(),
        }
    }

    fn cmd_gate<'a>(requester: &'a Principal, request_id: &'a str, params_digest: &'a str) -> GateCheckInput<'a> {
        GateCheckInput {
            node_id: "node-cmd",
            return_point: "launch_cmd",
            requester,
            action: "cmd:exec",
            scope: "*",
            domain: AuthorityDomain::ProjectAuthority,
            params_digest,
            policy_revision: 1,
            request_id,
            request_expires_at_ms: 5_000,
            parent_grant_id: Some("g-worker"),
            now_ms: 1_000,
        }
    }

    fn setup_policy_store(include_human: bool) -> AuthorityStore {
        let mut store = AuthorityStore::new();
        store.insert_root_grant(root_allow_grant("g-worker", agent("worker-1"), "cmd:exec")).unwrap();
        store.insert_root_grant(root_allow_grant("g-other", agent("arch-a"), "cmd:exec")).unwrap();
        store.insert_root_grant(root_allow_grant("g-parent", agent("parent-z"), "cmd:exec")).unwrap();
        if include_human {
            store.insert_root_grant(root_allow_grant("g-human", Principal::Human("owner".into()), "cmd:exec")).unwrap();
        }
        store
    }

    #[test]
    fn policy_no_match_preserves_existing_allow_and_uncovered_outcomes() {
        let mut store = setup_policy_store(true);
        let worker = agent("worker-1");
        let rules = [policy_rule("pr-create", &["gh pr create"], PolicyEffect::AskHuman, "owner ok")];
        let allowed = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: cmd_gate(&worker, "req-nomatch", "params-1"),
                command: CommandInput::ShellLine("gh pr view"),
                global_rules: &rules,
                project_rules: &[],
                verified_parent: Some(&agent("parent-z")),
            },
        )
        .unwrap();
        assert_eq!(allowed.matched_rule, None);
        assert_eq!(
            allowed.outcome,
            GateActionOutcome::Allowed { grant_id: "g-worker".into(), one_time_consumed: false }
        );

        let mut empty_store = AuthorityStore::new();
        let stranger = agent("stranger");
        let denied = evaluate_with_policy_and_park(
            &mut empty_store,
            &PolicyGateInput {
                gate: GateCheckInput { parent_grant_id: None, ..cmd_gate(&stranger, "req-none", "params-1") },
                command: CommandInput::ShellLine("gh pr view"),
                global_rules: &[],
                project_rules: &[],
                verified_parent: None,
            },
        )
        .unwrap();
        assert_eq!(denied.matched_rule, None);
        assert!(matches!(denied.outcome, GateActionOutcome::Denied { error } if error.kind == KIND_PERMISSION_DENIED));
    }

    #[test]
    fn policy_ask_human_requires_human_approval_and_rejects_agent_stale_or_replayed_approval() {
        let mut store = setup_policy_store(true);
        let worker = agent("worker-1");
        let rules = [policy_rule("pr-owner", &["gh pr create"], PolicyEffect::AskHuman, "confirm PR")];
        let rules_changed =
            [policy_rule("pr-owner", &["gh pr create", "gh pr merge"], PolicyEffect::AskHuman, "confirm PR")];
        let first = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: cmd_gate(&worker, "req-h1", "params-1"),
                command: CommandInput::ShellLine("gh pr create --draft"),
                global_rules: &rules,
                project_rules: &[],
                verified_parent: Some(&agent("parent-z")),
            },
        )
        .unwrap();
        let wait = match first.outcome {
            GateActionOutcome::WaitingAuthority(wait) => wait,
            other => panic!("expected WaitingAuthority, got {other:?}"),
        };
        assert_eq!(wait.wait_owner, Some(Principal::Human("owner".into())));
        assert_eq!(first.matched_rule.as_ref().map(|r| r.reason.as_str()), Some("confirm PR"));

        let agent_err = store
            .approve_request("req-h1", &agent("arch-a"), "g-other", &wait.request_digest, "g-bad-agent", 1_100)
            .unwrap_err();
        assert_eq!(agent_err.kind, KIND_PERMISSION_DENIED);

        store
            .approve_request(
                "req-h1",
                &Principal::Human("owner".into()),
                "g-human",
                &wait.request_digest,
                "g-tmp-h1",
                1_100,
            )
            .unwrap();

        let stale_rev = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: GateCheckInput { policy_revision: 2, ..cmd_gate(&worker, "req-h-stale-rev", "params-1") },
                command: CommandInput::ShellLine("gh pr create --draft"),
                global_rules: &rules,
                project_rules: &[],
                verified_parent: None,
            },
        )
        .unwrap();
        assert!(matches!(stale_rev.outcome, GateActionOutcome::WaitingAuthority(_)));

        let stale_rules = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: cmd_gate(&worker, "req-h-stale-rules", "params-1"),
                command: CommandInput::ShellLine("gh pr create --draft"),
                global_rules: &rules_changed,
                project_rules: &[],
                verified_parent: None,
            },
        )
        .unwrap();
        assert!(matches!(stale_rules.outcome, GateActionOutcome::WaitingAuthority(_)));

        let wrong_params = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: cmd_gate(&worker, "req-h-params", "params-2"),
                command: CommandInput::ShellLine("gh pr create --draft"),
                global_rules: &rules,
                project_rules: &[],
                verified_parent: None,
            },
        )
        .unwrap();
        assert!(matches!(wrong_params.outcome, GateActionOutcome::WaitingAuthority(_)));

        let ok = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: cmd_gate(&worker, "req-h-retry", "params-1"),
                command: CommandInput::ShellLine("gh pr create --draft"),
                global_rules: &rules,
                project_rules: &[],
                verified_parent: None,
            },
        )
        .unwrap();
        assert_eq!(ok.outcome, GateActionOutcome::Allowed { grant_id: "g-tmp-h1".into(), one_time_consumed: true });

        let replay = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: cmd_gate(&worker, "req-h-replay", "params-1"),
                command: CommandInput::ShellLine("gh pr create --draft"),
                global_rules: &rules,
                project_rules: &[],
                verified_parent: None,
            },
        )
        .unwrap();
        assert!(matches!(replay.outcome, GateActionOutcome::WaitingAuthority(_)));
    }

    #[test]
    fn policy_escalate_parent_targets_verified_parent_and_rejects_other_agents() {
        let mut store = setup_policy_store(true);
        let worker = agent("worker-1");
        let parent = agent("parent-z");
        let esc_rules = [policy_rule("esc", &["gh pr merge"], PolicyEffect::EscalateParent, "notify parent")];
        let first = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: cmd_gate(&worker, "req-e1", "params-m"),
                command: CommandInput::Tokens(&["gh", "pr", "merge", "7"]),
                global_rules: &esc_rules,
                project_rules: &[],
                verified_parent: Some(&parent),
            },
        )
        .unwrap();
        let wait = match first.outcome {
            GateActionOutcome::WaitingAuthority(wait) => wait,
            other => panic!("expected WaitingAuthority, got {other:?}"),
        };
        assert_eq!(wait.wait_owner, Some(parent.clone()));

        let wrong_approver = store
            .approve_request("req-e1", &agent("arch-a"), "g-other", &wait.request_digest, "g-bad-other", 1_100)
            .unwrap_err();
        assert_eq!(wrong_approver.kind, KIND_PERMISSION_DENIED);

        store.approve_request("req-e1", &parent, "g-parent", &wait.request_digest, "g-tmp-e1", 1_100).unwrap();

        let tightened = [policy_rule("esc", &["gh pr merge"], PolicyEffect::AskHuman, "now human")];
        let after_tighten = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: cmd_gate(&worker, "req-e-tight", "params-m"),
                command: CommandInput::Tokens(&["gh", "pr", "merge", "7"]),
                global_rules: &tightened,
                project_rules: &[],
                verified_parent: Some(&parent),
            },
        )
        .unwrap();
        assert!(matches!(
            after_tighten.outcome,
            GateActionOutcome::WaitingAuthority(ref w) if w.wait_owner == Some(Principal::Human("owner".into()))
        ));
        assert!(store.grant_is_effective("g-tmp-e1", 1_150));

        let consumed = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: cmd_gate(&worker, "req-e-ok", "params-m"),
                command: CommandInput::Tokens(&["gh", "pr", "merge", "7"]),
                global_rules: &esc_rules,
                project_rules: &[],
                verified_parent: Some(&parent),
            },
        )
        .unwrap();
        assert_eq!(
            consumed.outcome,
            GateActionOutcome::Allowed { grant_id: "g-tmp-e1".into(), one_time_consumed: true }
        );
    }

    #[test]
    fn policy_deny_and_unavailable_routes_reject_without_parking_or_consuming_approval() {
        let mut store = setup_policy_store(false);
        let worker = agent("worker-1");
        let rules_ask = [policy_rule("ask", &["gh pr create"], PolicyEffect::AskHuman, "human required")];
        let no_human = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: cmd_gate(&worker, "req-no-human", "params-1"),
                command: CommandInput::ShellLine("gh pr create"),
                global_rules: &rules_ask,
                project_rules: &[],
                verified_parent: Some(&agent("parent-z")),
            },
        )
        .unwrap();
        assert!(matches!(
            no_human.outcome,
            GateActionOutcome::Denied { error }
                if error.kind == KIND_PERMISSION_DENIED && error.message.contains("human required")
        ));
        assert!(store.request("req-no-human").is_none());

        let rules_esc = [policy_rule("esc", &["gh pr merge"], PolicyEffect::EscalateParent, "parent required")];
        let no_parent = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: cmd_gate(&worker, "req-no-parent", "params-1"),
                command: CommandInput::ShellLine("gh pr merge 1"),
                global_rules: &rules_esc,
                project_rules: &[],
                verified_parent: None,
            },
        )
        .unwrap();
        assert!(matches!(
            no_parent.outcome,
            GateActionOutcome::Denied { error }
                if error.kind == KIND_PERMISSION_DENIED && error.message.contains("parent required")
        ));
        assert!(store.request("req-no-parent").is_none());

        let no_wait_ctx = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: GateCheckInput { node_id: "  ", ..cmd_gate(&worker, "req-no-ctx", "params-1") },
                command: CommandInput::ShellLine("gh pr merge 1"),
                global_rules: &rules_esc,
                project_rules: &[],
                verified_parent: Some(&agent("parent-z")),
            },
        )
        .unwrap();
        assert!(matches!(
            no_wait_ctx.outcome,
            GateActionOutcome::Denied { error }
                if error.kind == KIND_PERMISSION_DENIED && error.message.contains("no bound wait context")
        ));
        assert!(store.request("req-no-ctx").is_none());

        let raw_req = OneTimeGrantRequest::new(
            "req-raw",
            worker.clone(),
            "cmd:exec",
            "*",
            AuthorityDomain::ProjectAuthority,
            "params-deny",
            1,
            5_000,
            Some(agent("parent-z")),
            Some("g-worker".into()),
        )
        .unwrap();
        let raw_digest = raw_req.request_digest.clone();
        store.submit_request(raw_req).unwrap();
        store.approve_request("req-raw", &agent("parent-z"), "g-parent", &raw_digest, "g-tmp-raw", 1_050).unwrap();

        let rules_deny = [policy_rule("deny-all", &["gh pr merge"], PolicyEffect::Deny, "forbidden merge")];
        let denied = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: cmd_gate(&worker, "req-deny-win", "params-deny"),
                command: CommandInput::ShellLine("gh pr merge 9"),
                global_rules: &rules_ask,
                project_rules: &rules_deny,
                verified_parent: Some(&agent("parent-z")),
            },
        )
        .unwrap();
        assert!(matches!(
            denied.outcome,
            GateActionOutcome::Denied { error }
                if error.kind == KIND_PERMISSION_DENIED
                    && error.message.contains("deny-all")
                    && error.message.contains("forbidden merge")
        ));
        assert!(store.request("req-deny-win").is_none());
        assert!(store.grant_is_effective("g-tmp-raw", 1_100));

        let bad_rule = policy_rule("bad", &[], PolicyEffect::Deny, "empty");
        let err = evaluate_with_policy_and_park(
            &mut store,
            &PolicyGateInput {
                gate: cmd_gate(&worker, "req-invalid", "params-1"),
                command: CommandInput::ShellLine("gh pr merge 9"),
                global_rules: &rules_deny,
                project_rules: &[bad_rule],
                verified_parent: Some(&agent("parent-z")),
            },
        )
        .unwrap_err();
        assert_eq!(err.kind, crate::orchestration::config::KIND_INVALID_CONFIG);
        assert!(store.request("req-invalid").is_none());
    }
}
