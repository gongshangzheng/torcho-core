//! Run-side wiring for the three-tier authority gate: `Ask` parks a `Node` in
//! `Waiting` (`waitReason = needs_authority`, `waitOwner = Principal`,
//! `releaseEvent = SignalReady`, `returnPoint`, request digest), `Deny` rejects
//! immediately with `permission_denied` without parking or waking any principal,
//! one-time approvals are consumed once, and cascade revocations preserve
//! uncertain in-flight effects as observable reconciliation items.

use crate::orchestration::authority::{
    AuthorityDomain, AuthorityStore, GateDecision, KIND_NEEDS_AUTHORITY, OneTimeGrantRequest, Principal,
    RevocationOutcome, permission_denied_error,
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
///   creating a request, and without waking any `Principal`.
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
                input.parent_grant_id.map(str::to_string),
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
        GateDecision::Deny { reason, .. } => Ok(GateActionOutcome::Denied { error: permission_denied_error(reason) }),
    }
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
        GrantStatus, KIND_PERMISSION_DENIED, PermissionGrant, PermissionRule, PermissionTier,
    };

    fn agent(id: &str) -> Principal {
        Principal::Agent(id.into())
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
}
