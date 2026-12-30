use crate::orchestration::authority::{
    AuthorityDomain, AuthorityStore, GateDecision, PermissionTier, Principal, scope_covers, validate_attenuation,
};
use crate::orchestration::handoff_portable::{PortableSourceKind, validate_conversation_id};
use crate::orchestration::role_adapters::SessionRef;
use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

fn default_source_kind() -> PortableSourceKind {
    PortableSourceKind::Managed
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HandoffRequest {
    pub handoff_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_agent_uuid: Option<String>,
    pub target_agent_uuid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worktree_uuid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<u64>,
    pub summary: String,
    pub next_steps: String,
    pub reason: String,
    pub mode: HandoffMode,
    #[serde(default = "default_source_kind")]
    pub source_kind: PortableSourceKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_cwd: Option<String>,
    pub source_session: SessionRef,
}

pub const KIND_HANDOFF_MODE_UNSUPPORTED: &str = "handoff_mode_unsupported";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum HandoffMode {
    FullSession,
    Compact,
    Portable,
}

impl HandoffMode {
    pub fn as_str(self) -> &'static str {
        match self {
            HandoffMode::FullSession => "full_session",
            HandoffMode::Compact => "compact",
            HandoffMode::Portable => "portable",
        }
    }
}

/// Full-session (Mode A) handoff resumes the source session at the target, so
/// the target must name the same agent kind, provider, model, and account home
/// as the source session; an omitted target field is a mismatch.
pub fn mode_a_compatible(
    source: &SessionRef,
    target_spec: &crate::orchestration::core_store::HandoffTargetSpec,
) -> Result<(), RpcError> {
    let mismatched = if target_spec.agent != source.agent {
        Some("agent")
    } else if target_spec.model.as_deref() != Some(source.model.as_str()) {
        Some("model")
    } else if target_spec.provider.as_deref() != Some(source.provider.as_str()) {
        Some("provider")
    } else if target_spec.account_home.as_deref() != Some(source.account_home.as_str()) {
        Some("account_home")
    } else {
        None
    };
    match mismatched {
        None => Ok(()),
        Some(field) => Err(RpcError::new(
            KIND_HANDOFF_MODE_UNSUPPORTED,
            format!("full-session handoff requires target_spec.{field} to match the source session"),
            "request the target on the same agent, provider, model, and account home or use --mode compact",
        )),
    }
}

impl HandoffRequest {
    pub fn is_offline_portable(&self) -> bool {
        self.mode == HandoffMode::Portable && self.source_kind == PortableSourceKind::OfflineConversation
    }

    fn require_managed(&self) -> Result<(), RpcError> {
        for (label, value) in [
            ("source_agent_uuid", self.source_agent_uuid.as_deref()),
            ("node_uuid", self.node_uuid.as_deref()),
            ("worktree_uuid", self.worktree_uuid.as_deref()),
        ] {
            if value.is_none_or(|text| text.trim().is_empty()) {
                return Err(RpcError::invalid_params(format!("managed handoff requires a non-blank {label}")));
            }
        }
        if self.expected_revision.is_none() {
            return Err(RpcError::invalid_params("managed handoff requires expected_revision"));
        }
        if self.target_cwd.is_some() {
            return Err(RpcError::invalid_params("target_cwd is only valid for offline conversation handoff"));
        }
        Ok(())
    }

    fn require_offline(&self) -> Result<(), RpcError> {
        for (label, present) in [
            ("source_agent_uuid", self.source_agent_uuid.is_some()),
            ("node_uuid", self.node_uuid.is_some()),
            ("worktree_uuid", self.worktree_uuid.is_some()),
            ("expected_revision", self.expected_revision.is_some()),
        ] {
            if present {
                return Err(RpcError::invalid_params(format!("offline conversation handoff must not carry {label}")));
            }
        }
        let Some(cwd) = self.target_cwd.as_deref().filter(|value| !value.trim().is_empty()) else {
            return Err(RpcError::invalid_params("offline conversation handoff requires a non-blank target_cwd"));
        };
        if !std::path::Path::new(cwd).is_absolute() {
            return Err(RpcError::invalid_params("offline target_cwd must be an absolute directory path"));
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<(), RpcError> {
        for value in [&self.handoff_id, &self.target_agent_uuid, &self.next_steps, &self.reason] {
            if value.trim().is_empty() {
                return Err(RpcError::invalid_params("handoff fields must be non-blank"));
            }
        }
        self.source_session.validate()?;
        match self.mode {
            HandoffMode::FullSession => {
                if self.summary.trim().is_empty() {
                    return Err(RpcError::invalid_params("a full-session handoff summary must be non-blank"));
                }
                self.require_managed()?;
            }
            HandoffMode::Compact => self.require_managed()?,
            HandoffMode::Portable => {
                if self.source_session.agent != "agy" {
                    return Err(RpcError::invalid_params("portable handoff requires an agy source_session"));
                }
                validate_conversation_id(&self.source_session.native_session_id)?;
                match self.source_kind {
                    PortableSourceKind::Managed => self.require_managed()?,
                    PortableSourceKind::OfflineConversation => self.require_offline()?,
                }
                if let Some(source) = self.source_agent_uuid.as_deref()
                    && source == self.target_agent_uuid
                {
                    return Err(RpcError::invalid_params("handoff agents must have distinct identities"));
                }
            }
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
    let Some(source_agent_uuid) = request.source_agent_uuid.clone() else {
        return Err(denied());
    };
    let source = store.grant(source_grant_id).ok_or_else(denied)?;
    let target = store.grant(target_grant_id).ok_or_else(denied)?;
    if source.grantee != Principal::Agent(source_agent_uuid.clone())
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
    for agent in [source_agent_uuid, request.target_agent_uuid.clone()] {
        if !matches!(
            store.evaluate(&Principal::Agent(agent), action, scope, domain, None, now_ms),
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
    Compacting,
    SourceExited,
    Released,
    Admitted,
    Completed,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct HandoffAuditRecord {
    pub request: HandoffRequest,
    pub mode: HandoffMode,
    pub source_session: SessionRef,
    pub group_uuid: Option<String>,
    pub references: Vec<HandoffReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_grant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_grant_id: Option<String>,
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

    fn session() -> SessionRef {
        SessionRef {
            agent: "claude".into(),
            native_session_id: "sess-1".into(),
            provider: "anthropic".into(),
            model: "claude-opus-4-1".into(),
            account_home: "/home/pi".into(),
        }
    }

    fn request() -> HandoffRequest {
        HandoffRequest {
            handoff_id: "handoff-1".into(),
            source_agent_uuid: Some("source".into()),
            target_agent_uuid: "target".into(),
            node_uuid: Some("node".into()),
            worktree_uuid: Some("worktree".into()),
            expected_revision: Some(4),
            summary: "summary".into(),
            next_steps: "next".into(),
            reason: "429".into(),
            mode: HandoffMode::FullSession,
            source_kind: crate::orchestration::handoff_portable::PortableSourceKind::Managed,
            target_cwd: None,
            source_session: session(),
        }
    }

    #[test]
    fn full_session_mode_requires_matching_agent_provider_model_and_account_home() {
        let spec = |model: Option<&str>, provider: Option<&str>, home: Option<&str>| {
            crate::orchestration::core_store::HandoffTargetSpec {
                agent: "claude".into(),
                model: model.map(str::to_string),
                args: Vec::new(),
                provider: provider.map(str::to_string),
                account_home: home.map(str::to_string),
            }
        };
        assert!(
            mode_a_compatible(&session(), &spec(Some("claude-opus-4-1"), Some("anthropic"), Some("/home/pi"))).is_ok()
        );
        assert_eq!(
            mode_a_compatible(&session(), &spec(None, None, None)).unwrap_err().kind,
            KIND_HANDOFF_MODE_UNSUPPORTED
        );
        assert_eq!(
            mode_a_compatible(&session(), &spec(Some("claude-opus-4-1"), None, Some("/home/pi"))).unwrap_err().kind,
            KIND_HANDOFF_MODE_UNSUPPORTED
        );
        assert_eq!(
            mode_a_compatible(&session(), &spec(Some("claude-opus-4-1"), Some("anthropic"), None)).unwrap_err().kind,
            KIND_HANDOFF_MODE_UNSUPPORTED
        );
        let mismatch = mode_a_compatible(&session(), &spec(Some("claude-sonnet-4-5"), None, None)).unwrap_err();
        assert_eq!(mismatch.kind, KIND_HANDOFF_MODE_UNSUPPORTED);
        assert_eq!(
            mode_a_compatible(&session(), &spec(None, Some("openai"), None)).unwrap_err().kind,
            KIND_HANDOFF_MODE_UNSUPPORTED
        );
        assert_eq!(
            mode_a_compatible(&session(), &spec(None, None, Some("/home/other"))).unwrap_err().kind,
            KIND_HANDOFF_MODE_UNSUPPORTED
        );
        let other_agent =
            crate::orchestration::core_store::HandoffTargetSpec { agent: "codex".into(), ..spec(None, None, None) };
        assert_eq!(mode_a_compatible(&session(), &other_agent).unwrap_err().kind, KIND_HANDOFF_MODE_UNSUPPORTED);
    }

    #[test]
    fn compact_mode_allows_an_empty_summary_and_serializes_its_phase() {
        let mut req = request();
        req.mode = HandoffMode::Compact;
        req.summary = String::new();
        assert!(req.validate().is_ok());
        req.mode = HandoffMode::FullSession;
        assert!(req.validate().is_err());
        let phase = serde_json::to_string(&HandoffPhase::Compacting).unwrap();
        assert_eq!(phase, "\"compacting\"");
    }

    #[test]
    fn request_requires_mode_and_source_session() {
        let mut missing_mode = serde_json::to_value(request()).unwrap();
        missing_mode.as_object_mut().unwrap().remove("mode");
        assert!(serde_json::from_value::<HandoffRequest>(missing_mode).is_err());

        let mut missing_session = serde_json::to_value(request()).unwrap();
        missing_session.as_object_mut().unwrap().remove("source_session");
        assert!(serde_json::from_value::<HandoffRequest>(missing_session).is_err());

        let mut blank_session = request();
        blank_session.source_session.agent = " ".into();
        assert_eq!(blank_session.validate().unwrap_err().kind, "invalid_params");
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
                mode: HandoffMode::FullSession,
                source_session: session(),
                group_uuid: Some("group".into()),
                references: vec![],
                source_grant_id: Some("source-grant".into()),
                target_grant_id: Some("target-grant".into()),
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
