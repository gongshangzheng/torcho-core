use crate::orchestration::authority::{
    AuthorityDomain, AuthorityStore, GateDecision, PermissionTier, Principal, scope_covers, validate_attenuation,
};
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HandoffRequest {
    pub handoff_id: String,
    pub source_agent_uuid: String,
    pub target_agent_uuid: String,
    pub node_uuid: String,
    pub worktree_uuid: String,
    pub expected_revision: u64,
    pub summary: String,
    pub next_steps: String,
    pub reason: String,
}

impl HandoffRequest {
    pub fn validate(&self) -> Result<(), RpcError> {
        for value in [
            &self.handoff_id,
            &self.source_agent_uuid,
            &self.target_agent_uuid,
            &self.node_uuid,
            &self.worktree_uuid,
            &self.summary,
            &self.next_steps,
            &self.reason,
        ] {
            if value.trim().is_empty() {
                return Err(RpcError::invalid_params("handoff fields must be non-blank"));
            }
        }
        if self.source_agent_uuid == self.target_agent_uuid {
            return Err(RpcError::invalid_params("handoff agents must have distinct identities"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HandoffReference {
    pub reference: String,
    pub action: String,
    pub scope: String,
    pub domain: AuthorityDomain,
}

impl HandoffReference {
    pub fn authorize(&self, store: &AuthorityStore, target_agent_uuid: &str, now_ms: u64) -> Result<(), RpcError> {
        if self.reference.trim().is_empty() || target_agent_uuid.trim().is_empty() {
            return Err(RpcError::invalid_params("reference and target identity must be non-blank"));
        }
        match store.evaluate(
            &Principal::Agent(target_agent_uuid.into()),
            &self.action,
            &self.scope,
            self.domain,
            None,
            now_ms,
        ) {
            GateDecision::Allow { one_time: false, .. } => Ok(()),
            _ => Err(crate::orchestration::authority::permission_denied_error("reference access is not authorized")),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub fn authorize_handoff(
    request: &HandoffRequest,
    store: &AuthorityStore,
    source_grant_id: &str,
    target_grant_id: &str,
    action: &str,
    scope: &str,
    domain: AuthorityDomain,
    now_ms: u64,
) -> Result<(), RpcError> {
    request.validate()?;
    let denied =
        || crate::orchestration::authority::permission_denied_error("handoff authorization is missing or invalid");
    let source = store.grant(source_grant_id).ok_or_else(denied)?;
    let target = store.grant(target_grant_id).ok_or_else(denied)?;
    if source.grantee != Principal::Agent(request.source_agent_uuid.clone())
        || target.grantee != Principal::Agent(request.target_agent_uuid.clone())
        || !target.is_effective_at(now_ms)
        || source.one_time
        || target.one_time
    {
        return Err(denied());
    }
    validate_attenuation(source, target, now_ms)?;
    for grant in [source, target] {
        if grant.domain < domain
            || !grant.rules.iter().any(|rule| {
                rule.action == action && rule.tier == PermissionTier::Allow && scope_covers(&rule.scope, scope)
            })
        {
            return Err(denied());
        }
    }
    for agent in [&request.source_agent_uuid, &request.target_agent_uuid] {
        if !matches!(
            store.evaluate(&Principal::Agent(agent.clone()), action, scope, domain, None, now_ms),
            GateDecision::Allow { one_time: false, .. }
        ) {
            return Err(denied());
        }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HandoffPhase {
    Requested,
    SourceExited,
    Released,
    Admitted,
    Completed,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HandoffAuditRecord {
    pub request: HandoffRequest,
    pub group_uuid: Option<String>,
    pub references: Vec<HandoffReference>,
    pub source_grant_id: String,
    pub target_grant_id: String,
    pub phase: HandoffPhase,
    pub actual_revision: Option<u64>,
    pub result: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HandoffAuditIntent {
    pub sequence: u64,
    pub record: HandoffAuditRecord,
}

pub fn replay_audit(records: &mut Vec<HandoffAuditIntent>, intent: HandoffAuditIntent) -> Result<(), RpcError> {
    if let Some(existing) = records.iter().find(|item| item.sequence == intent.sequence) {
        return if existing == &intent {
            Ok(())
        } else {
            Err(RpcError::invalid_params("conflicting handoff audit replay"))
        };
    }
    if intent.sequence != records.len() as u64 {
        return Err(RpcError::invalid_params("handoff audit sequence is not contiguous"));
    }
    records.push(intent);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::authority::{GrantStatus, PermissionGrant, PermissionRule};

    fn request() -> HandoffRequest {
        HandoffRequest {
            handoff_id: "handoff-1".into(),
            source_agent_uuid: "source".into(),
            target_agent_uuid: "target".into(),
            node_uuid: "node".into(),
            worktree_uuid: "worktree".into(),
            expected_revision: 4,
            summary: "summary".into(),
            next_steps: "next".into(),
            reason: "429".into(),
        }
    }

    fn grant(id: &str, agent: &str, parent: Option<&str>, scope: &str) -> PermissionGrant {
        PermissionGrant {
            grant_id: id.into(),
            parent_grant_id: parent.map(str::to_owned),
            issuer: if parent.is_some() { Principal::Agent("source".into()) } else { Principal::Human("owner".into()) },
            grantee: Principal::Agent(agent.into()),
            domain: AuthorityDomain::ScopedGrant,
            rules: vec![PermissionRule::new("code:write", scope, PermissionTier::Allow)],
            expires_at_ms: Some(100),
            budget_limit: None,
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

    #[test]
    fn identity_and_authorization_reject_invalid_or_revoked_grants() {
        let mut store = AuthorityStore::new();
        store.insert_root_grant(grant("source-grant", "source", None, "repo")).unwrap();
        store.issue_derived_grant(grant("target-grant", "target", Some("source-grant"), "repo/sub"), 1).unwrap();
        let check = |store: &AuthorityStore, request: &HandoffRequest, now| {
            authorize_handoff(
                request,
                store,
                "source-grant",
                "target-grant",
                "code:write",
                "repo/sub",
                AuthorityDomain::ScopedGrant,
                now,
            )
        };
        assert!(check(&store, &request(), 1).is_ok());
        let mut wrong = request();
        wrong.target_agent_uuid = "source".into();
        assert!(check(&store, &wrong, 1).is_err());
        wrong.target_agent_uuid = "other".into();
        assert!(check(&store, &wrong, 1).is_err());
        assert!(check(&store, &request(), 100).is_err());
        store.revoke_grant("source-grant").unwrap();
        assert!(check(&store, &request(), 1).is_err());
    }

    #[test]
    fn reference_access_requires_target_grant() {
        let mut store = AuthorityStore::new();
        store.insert_root_grant(grant("target-grant", "target", None, "repo/sub")).unwrap();
        let reference = HandoffReference {
            reference: "trace-1".into(),
            action: "code:write".into(),
            scope: "repo/sub/file".into(),
            domain: AuthorityDomain::ScopedGrant,
        };
        assert!(reference.authorize(&store, "target", 1).is_ok());
        assert!(reference.authorize(&store, "other", 1).is_err());
        assert!(reference.authorize(&store, "target", 100).is_err());
    }

    #[test]
    fn audit_intents_round_trip_and_replay_idempotently() {
        let intent = HandoffAuditIntent {
            sequence: 0,
            record: HandoffAuditRecord {
                request: request(),
                group_uuid: Some("group".into()),
                references: vec![],
                source_grant_id: "source-grant".into(),
                target_grant_id: "target-grant".into(),
                phase: HandoffPhase::Released,
                actual_revision: Some(5),
                result: None,
            },
        };
        let serialized = serde_json::to_vec(&intent).unwrap();
        let restored = serde_json::from_slice(&serialized).unwrap();
        let mut records = Vec::new();
        replay_audit(&mut records, intent.clone()).unwrap();
        replay_audit(&mut records, restored).unwrap();
        assert_eq!(records, vec![intent.clone()]);
        let mut conflict = intent.clone();
        conflict.record.phase = HandoffPhase::Completed;
        assert!(replay_audit(&mut records, conflict).is_err());
        let mut gap = intent;
        gap.sequence = 2;
        assert!(replay_audit(&mut records, gap).is_err());
    }
}
