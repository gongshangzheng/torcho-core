//! Run-side wiring for the three-tier authority gate: `Ask` parks a `Node` in
//! `Waiting` (`waitReason = needs_authority`, `waitOwner = Principal`,
//! `releaseEvent = SignalReady`, `returnPoint`, request digest), `Deny` rejects
//! immediately with `permission_denied` without parking or waking any principal
//! unless a named adjudicator still holds an active allow grant for the
//! uncovered action, one-time approvals are consumed once, and cascade
//! revocations preserve uncertain in-flight effects as observable
//! reconciliation items.

use crate::orchestration::authority::{
    AuthorityDomain, AuthorityStore, GateDecision, KIND_NEEDS_AUTHORITY, OneTimeGrantRequest, PermissionTier,
    Principal, RevocationOutcome, normalize_scope, permission_denied_error, scope_covers,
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
}
