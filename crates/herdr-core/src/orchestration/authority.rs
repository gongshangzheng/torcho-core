//! Pure authority model (no IO): unified principals, three-tier permission
//! evaluation, strict-proper-subset monotonic attenuation, cascade revocation,
//! digest-bound one-time approvals, no-self-verification checks, and read-only
//! effective permission snapshots for downstream consumers.

use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub const KIND_NEEDS_AUTHORITY: &str = "needs_authority";
pub const KIND_PERMISSION_DENIED: &str = "permission_denied";
pub const KIND_ATTENUATION_VIOLATION: &str = "attenuation_violation";
pub const KIND_SELF_VERIFICATION_DENIED: &str = "self_verification_denied";

pub const ACTION_CODE_WRITE: &str = "code:write";
pub const ACTION_VERIFICATION_PASSED: &str = "VerificationPassed";
pub const ACTION_SWARM_HISTORICAL_READ: &str = "swarm:historical_read";
pub const GLOBAL_DENY_ACTIONS: [&str; 1] = ["secrets:read coordinator.token"];

pub fn is_global_deny_action(action: &str) -> bool {
    let trimmed = action.trim();
    GLOBAL_DENY_ACTIONS.contains(&trimmed)
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum Principal {
    Human(String),
    Agent(String),
}

impl Principal {
    pub fn validate(&self) -> Result<(), RpcError> {
        let id = match self {
            Principal::Human(id) | Principal::Agent(id) => id,
        };
        if id.trim().is_empty() {
            return Err(RpcError::invalid_params("principal id must be non-blank"));
        }
        Ok(())
    }

    pub fn agent_uuid(&self) -> Option<&str> {
        match self {
            Principal::Agent(id) => Some(id.as_str()),
            Principal::Human(_) => None,
        }
    }

    pub fn label(&self) -> String {
        match self {
            Principal::Human(id) => format!("human:{id}"),
            Principal::Agent(id) => format!("agent:{id}"),
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityDomain {
    ScopedGrant,
    ProjectAuthority,
    DeploymentAdmin,
}

impl AuthorityDomain {
    pub fn name(&self) -> &'static str {
        match self {
            AuthorityDomain::ScopedGrant => "scoped_grant",
            AuthorityDomain::ProjectAuthority => "project_authority",
            AuthorityDomain::DeploymentAdmin => "deployment_admin",
        }
    }
}

/// Strictness ordering: `Deny > Ask > Allow`.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum PermissionTier {
    Allow,
    Ask,
    Deny,
}

impl PermissionTier {
    pub fn fold_strictest(self, other: PermissionTier) -> PermissionTier {
        self.max(other)
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PermissionRule {
    pub action: String,
    pub scope: String,
    pub tier: PermissionTier,
}

impl PermissionRule {
    pub fn new(action: impl Into<String>, scope: impl Into<String>, tier: PermissionTier) -> Self {
        PermissionRule { action: action.into(), scope: scope.into(), tier }
    }

    pub fn validate(&self) -> Result<(), RpcError> {
        if self.action.trim().is_empty() {
            return Err(RpcError::invalid_params("permission rule action must be non-blank"));
        }
        normalize_scope(&self.scope)?;
        Ok(())
    }
}

pub fn normalize_scope(scope: &str) -> Result<String, RpcError> {
    let trimmed = scope.trim();
    if trimmed.is_empty() {
        return Err(RpcError::invalid_params("permission scope must be non-blank"));
    }
    if trimmed == "*" || trimmed == "whole_repo" {
        return Ok("*".into());
    }
    let trimmed = trimmed.trim_end_matches('/');
    if trimmed.is_empty() {
        return Ok("/".into());
    }
    if trimmed.split('/').any(|seg| seg == "..") {
        return Err(RpcError::invalid_params(format!("permission scope {scope:?} must not contain '..'")));
    }
    Ok(trimmed.into())
}

pub fn scope_covers(parent: &str, target: &str) -> bool {
    let (Ok(parent), Ok(target)) = (normalize_scope(parent), normalize_scope(target)) else {
        return false;
    };
    if parent == "*" {
        return true;
    }
    if target == "*" {
        return false;
    }
    if parent == target {
        return true;
    }
    target.strip_prefix(&parent).is_some_and(|rest| rest.starts_with('/'))
}

pub fn scope_strictly_narrower(child: &str, parent: &str) -> bool {
    let (Ok(child), Ok(parent)) = (normalize_scope(child), normalize_scope(parent)) else {
        return false;
    };
    child != parent && scope_covers(&parent, &child)
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GrantStatus {
    Active,
    Revoked,
    Expired,
    Consumed,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct PermissionGrant {
    pub grant_id: String,
    pub parent_grant_id: Option<String>,
    pub issuer: Principal,
    pub grantee: Principal,
    pub domain: AuthorityDomain,
    pub rules: Vec<PermissionRule>,
    pub expires_at_ms: Option<u64>,
    pub budget_limit: Option<u64>,
    pub revocation_epoch: u64,
    pub one_time: bool,
    pub consumed: bool,
    pub status: GrantStatus,
    pub bound_params_digest: Option<String>,
    pub preset: Option<String>,
    pub source: Option<String>,
    pub content_digest: Option<String>,
}

impl PermissionGrant {
    pub fn is_effective_at(&self, now_ms: u64) -> bool {
        self.status == GrantStatus::Active && !self.consumed && self.expires_at_ms.is_none_or(|exp| now_ms < exp)
    }

    pub fn validate_basic(&self) -> Result<(), RpcError> {
        if self.grant_id.trim().is_empty() {
            return Err(RpcError::invalid_params("grant_id must be non-blank"));
        }
        self.issuer.validate()?;
        self.grantee.validate()?;
        for rule in &self.rules {
            rule.validate()?;
            if is_global_deny_action(&rule.action) && rule.tier != PermissionTier::Deny {
                return Err(permission_denied_error(format!(
                    "global deny redline {:?} cannot be set to {:?}",
                    rule.action, rule.tier
                )));
            }
        }
        Ok(())
    }
}

pub fn permission_denied_error(reason: impl Into<String>) -> RpcError {
    RpcError::new(KIND_PERMISSION_DENIED, reason, "action is hard-denied and cannot be requested")
}

/// Validates monotonic attenuation under the strict proper subset axiom (`child ⊂ parent`).
pub fn validate_attenuation(parent: &PermissionGrant, child: &PermissionGrant, now_ms: u64) -> Result<(), RpcError> {
    child.validate_basic()?;
    if !parent.is_effective_at(now_ms) {
        return Err(RpcError::new(
            KIND_ATTENUATION_VIOLATION,
            format!("parent grant {:?} is not active", parent.grant_id),
            "derive grants only from an active, unrevoked, unexpired parent grant",
        ));
    }
    if child.parent_grant_id.as_deref() != Some(parent.grant_id.as_str()) {
        return Err(RpcError::new(
            KIND_ATTENUATION_VIOLATION,
            "child parent_grant_id must match the parent grant_id",
            "link derived grants to the parent grant id",
        ));
    }
    if child.issuer != parent.grantee {
        return Err(RpcError::new(
            KIND_ATTENUATION_VIOLATION,
            "child issuer must match the parent grantee principal",
            "only the holder of the parent grant may delegate from it",
        ));
    }
    if child.revocation_epoch != parent.revocation_epoch {
        return Err(RpcError::new(
            KIND_ATTENUATION_VIOLATION,
            "child revocation_epoch does not match parent revocation_epoch",
            "re-read the active parent grant before delegating",
        ));
    }
    if child.domain > parent.domain {
        return Err(RpcError::new(
            KIND_ATTENUATION_VIOLATION,
            format!("child domain {:?} exceeds parent domain {:?}", child.domain, parent.domain),
            "attenuate authority domain to the parent domain or narrower",
        ));
    }
    let mut strictly_narrower = child.domain < parent.domain;

    match (parent.expires_at_ms, child.expires_at_ms) {
        (Some(p_exp), Some(c_exp)) if c_exp <= p_exp => {
            strictly_narrower |= c_exp < p_exp;
        }
        (Some(_), Some(_)) => {
            return Err(RpcError::new(
                KIND_ATTENUATION_VIOLATION,
                "child expiration exceeds parent expiration",
                "set child expiration strictly no later than parent expiration",
            ));
        }
        (Some(_), None) => {
            return Err(RpcError::new(
                KIND_ATTENUATION_VIOLATION,
                "child grant cannot omit expiration enforced by parent",
                "bound child expiration to at most the parent expiration",
            ));
        }
        (None, Some(_)) => {
            strictly_narrower = true;
        }
        (None, None) => {}
    }

    match (parent.budget_limit, child.budget_limit) {
        (Some(p_bud), Some(c_bud)) if c_bud <= p_bud => {
            strictly_narrower |= c_bud < p_bud;
        }
        (Some(_), Some(_)) => {
            return Err(RpcError::new(
                KIND_ATTENUATION_VIOLATION,
                "child budget limit exceeds parent budget limit",
                "set child budget limit to at most the parent budget limit",
            ));
        }
        (Some(_), None) => {
            return Err(RpcError::new(
                KIND_ATTENUATION_VIOLATION,
                "child grant cannot omit budget limit enforced by parent",
                "bound child budget limit to at most the parent budget limit",
            ));
        }
        (None, Some(_)) => {
            strictly_narrower = true;
        }
        (None, None) => {}
    }

    for c_rule in &child.rules {
        if is_global_deny_action(&c_rule.action) {
            continue;
        }
        let matching_parents: Vec<&PermissionRule> = parent
            .rules
            .iter()
            .filter(|p_rule| p_rule.action == c_rule.action && scope_covers(&p_rule.scope, &c_rule.scope))
            .collect();
        if matching_parents.is_empty() {
            return Err(RpcError::new(
                KIND_ATTENUATION_VIOLATION,
                format!("child rule ({}, {}) is not covered by parent grant", c_rule.action, c_rule.scope),
                "delegate only actions and scopes covered by the parent grant",
            ));
        }
        let parent_effective_tier =
            matching_parents.iter().map(|r| r.tier).fold(PermissionTier::Allow, PermissionTier::fold_strictest);
        if c_rule.tier < parent_effective_tier {
            return Err(RpcError::new(
                KIND_ATTENUATION_VIOLATION,
                format!(
                    "child rule ({}, {}) relaxes tier from {:?} to {:?}",
                    c_rule.action, c_rule.scope, parent_effective_tier, c_rule.tier
                ),
                "child tier must be equal to or stricter than parent tier (Deny > Ask > Allow)",
            ));
        }
        if c_rule.tier > parent_effective_tier
            || matching_parents.iter().any(|p_rule| scope_strictly_narrower(&c_rule.scope, &p_rule.scope))
        {
            strictly_narrower = true;
        }
    }

    for p_rule in &parent.rules {
        if p_rule.tier == PermissionTier::Deny || is_global_deny_action(&p_rule.action) {
            continue;
        }
        let retained_identically = child.rules.iter().any(|c_rule| {
            c_rule.action == p_rule.action
                && normalize_scope(&c_rule.scope).ok() == normalize_scope(&p_rule.scope).ok()
                && c_rule.tier == p_rule.tier
        });
        if !retained_identically {
            strictly_narrower = true;
        }
    }

    if !strictly_narrower {
        return Err(RpcError::new(
            KIND_ATTENUATION_VIOLATION,
            "child grant must be a strict proper subset of parent grant (child ⊂ parent)",
            "narrow at least one dimension (domain, action, scope, tier, expiration, or budget)",
        ));
    }

    Ok(())
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RequestStatus {
    Pending,
    Approved,
    Denied,
    Expired,
    Revoked,
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct OneTimeGrantRequest {
    pub request_id: String,
    pub requester: Principal,
    pub action: String,
    pub scope: String,
    pub domain: AuthorityDomain,
    pub params_digest: String,
    pub policy_revision: u64,
    pub expires_at_ms: u64,
    pub request_digest: String,
    pub wait_owner: Option<Principal>,
    pub parent_grant_id: Option<String>,
    pub status: RequestStatus,
}

impl OneTimeGrantRequest {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        request_id: impl Into<String>,
        requester: Principal,
        action: impl Into<String>,
        scope: impl Into<String>,
        domain: AuthorityDomain,
        params_digest: impl Into<String>,
        policy_revision: u64,
        expires_at_ms: u64,
        wait_owner: Option<Principal>,
        parent_grant_id: Option<String>,
    ) -> Result<Self, RpcError> {
        let action = action.into();
        let scope = normalize_scope(&scope.into())?;
        if is_global_deny_action(&action) {
            return Err(permission_denied_error(format!(
                "action {action:?} is hard-denied and cannot create an approval request"
            )));
        }
        requester.validate()?;
        if let Some(owner) = &wait_owner {
            owner.validate()?;
        }
        let params_digest = params_digest.into();
        let request_id = request_id.into();
        let request_digest =
            compute_request_digest(&requester, &action, &scope, domain, &params_digest, policy_revision, expires_at_ms);
        Ok(OneTimeGrantRequest {
            request_id,
            requester,
            action,
            scope,
            domain,
            params_digest,
            policy_revision,
            expires_at_ms,
            request_digest,
            wait_owner,
            parent_grant_id,
            status: RequestStatus::Pending,
        })
    }
}

pub fn compute_request_digest(
    requester: &Principal,
    action: &str,
    scope: &str,
    domain: AuthorityDomain,
    params_digest: &str,
    policy_revision: u64,
    expires_at_ms: u64,
) -> String {
    let mut hasher = Sha256::new();
    let (kind, id) = match requester {
        Principal::Human(id) => ("human", id.as_str()),
        Principal::Agent(id) => ("agent", id.as_str()),
    };
    for part in [
        kind,
        id,
        action,
        scope,
        domain.name(),
        params_digest,
        &policy_revision.to_string(),
        &expires_at_ms.to_string(),
    ] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part.as_bytes());
    }
    hasher.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum GateDecision {
    Allow { grant_id: String, one_time: bool },
    Ask { wait_reason: String, wait_owner: Option<Principal>, domain: AuthorityDomain, action: String, scope: String },
    Deny { error_kind: String, reason: String, requestable: bool },
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct RevocationOutcome {
    pub revoked_grants: Vec<String>,
    pub revoked_one_time_grants: Vec<String>,
    pub revoked_requests: Vec<String>,
}

/// Read-only projection consumed by prompt rendering and `torcho-os-sandbox` (item 84).
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct EffectivePermissionSnapshot {
    pub principal: Principal,
    pub active_grant_ids: Vec<String>,
    pub max_revocation_epoch: u64,
    pub effective_rules: Vec<PermissionRule>,
}

/// The write domain an agent's effective grants allow: no `code:write` allow rule is
/// [`WriteScope::Empty`], a `*` scope is [`WriteScope::WholeRepository`], and otherwise the
/// normalized scopes merge into [`WriteScope::Patterns`]. Distinct from a task's claim scope.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(tag = "kind", content = "patterns", rename_all = "snake_case")]
pub enum WriteScope {
    Empty,
    Patterns(Vec<String>),
    WholeRepository,
}

pub fn write_scope(snapshot: &EffectivePermissionSnapshot) -> WriteScope {
    let mut patterns = BTreeSet::new();
    for rule in &snapshot.effective_rules {
        if rule.action != ACTION_CODE_WRITE || rule.tier != PermissionTier::Allow {
            continue;
        }
        let Ok(scope) = normalize_scope(&rule.scope) else { continue };
        if scope == "*" {
            return WriteScope::WholeRepository;
        }
        patterns.insert(scope);
    }
    if patterns.is_empty() { WriteScope::Empty } else { WriteScope::Patterns(patterns.into_iter().collect()) }
}

#[derive(Default, Clone, Debug)]
pub struct AuthorityStore {
    grants: BTreeMap<String, PermissionGrant>,
    children_by_parent: BTreeMap<String, BTreeSet<String>>,
    pending_requests: BTreeMap<String, OneTimeGrantRequest>,
    node_writers: BTreeMap<String, BTreeSet<String>>,
}

impl AuthorityStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn grant(&self, grant_id: &str) -> Option<&PermissionGrant> {
        self.grants.get(grant_id)
    }

    pub fn grant_is_effective(&self, grant_id: &str, now_ms: u64) -> bool {
        let mut current = grant_id;
        let mut seen = BTreeSet::new();
        loop {
            if !seen.insert(current) {
                return false;
            }
            let Some(grant) = self.grants.get(current).filter(|grant| grant.is_effective_at(now_ms)) else {
                return false;
            };
            let Some(parent_id) = grant.parent_grant_id.as_deref() else {
                return true;
            };
            let Some(parent) = self.grants.get(parent_id) else {
                return false;
            };
            let valid_child = if grant.one_time {
                grant.issuer == parent.grantee
                    && grant.revocation_epoch == parent.revocation_epoch
                    && grant.domain <= parent.domain
                    && grant
                        .expires_at_ms
                        .is_some_and(|expiry| parent.expires_at_ms.is_none_or(|limit| expiry <= limit))
                    && parent.budget_limit.is_none_or(|limit| grant.budget_limit.is_some_and(|budget| budget <= limit))
                    && grant.bound_params_digest.is_some()
                    && grant.rules.len() == 1
                    && grant.rules.iter().all(|rule| {
                        rule.tier == PermissionTier::Allow
                            && !is_global_deny_action(&rule.action)
                            && parent.rules.iter().any(|parent_rule| {
                                parent_rule.action == rule.action
                                    && parent_rule.tier == PermissionTier::Allow
                                    && scope_covers(&parent_rule.scope, &rule.scope)
                            })
                            && !parent.rules.iter().any(|parent_rule| {
                                parent_rule.action == rule.action
                                    && parent_rule.tier != PermissionTier::Allow
                                    && scope_covers(&parent_rule.scope, &rule.scope)
                            })
                    })
            } else {
                validate_attenuation(parent, grant, now_ms).is_ok()
            };
            if parent.one_time || !valid_child {
                return false;
            }
            current = parent_id;
        }
    }

    pub fn request(&self, request_id: &str) -> Option<&OneTimeGrantRequest> {
        self.pending_requests.get(request_id)
    }

    pub fn insert_root_grant(&mut self, grant: PermissionGrant) -> Result<(), RpcError> {
        grant.validate_basic()?;
        if grant.parent_grant_id.is_some() {
            return Err(RpcError::invalid_params("root grant must not specify parent_grant_id"));
        }
        if self.grants.contains_key(&grant.grant_id) {
            return Err(RpcError::invalid_params(format!("grant {:?} already exists", grant.grant_id)));
        }
        self.grants.insert(grant.grant_id.clone(), grant);
        Ok(())
    }

    /// Rebuilds in-memory store state from durable persistence without re-running
    /// issuance-time attenuation against already revoked/expired/consumed records.
    pub fn restore_grant(&mut self, grant: PermissionGrant) -> Result<(), RpcError> {
        grant.validate_basic()?;
        if let Some(parent_id) = grant.parent_grant_id.clone() {
            self.children_by_parent.entry(parent_id).or_default().insert(grant.grant_id.clone());
        }
        self.grants.insert(grant.grant_id.clone(), grant);
        Ok(())
    }

    pub fn issue_derived_grant(&mut self, child: PermissionGrant, now_ms: u64) -> Result<(), RpcError> {
        if self.grants.contains_key(&child.grant_id) {
            return Err(RpcError::invalid_params(format!("grant {:?} already exists", child.grant_id)));
        }
        let Some(parent_id) = child.parent_grant_id.clone() else {
            return Err(RpcError::invalid_params("derived grant requires parent_grant_id"));
        };
        if !self.grant_is_effective(&parent_id, now_ms) {
            return Err(RpcError::new(
                KIND_ATTENUATION_VIOLATION,
                "parent grant chain is not effective",
                "use a valid active parent grant chain",
            ));
        }
        let Some(parent) = self.grants.get(&parent_id) else {
            return Err(RpcError::new(
                KIND_ATTENUATION_VIOLATION,
                format!("parent grant {parent_id:?} not found"),
                "derive grants only from an existing active parent grant",
            ));
        };
        validate_attenuation(parent, &child, now_ms)?;
        let child_id = child.grant_id.clone();
        self.grants.insert(child_id.clone(), child);
        self.children_by_parent.entry(parent_id).or_default().insert(child_id);
        Ok(())
    }

    pub fn submit_request(&mut self, req: OneTimeGrantRequest) -> Result<(), RpcError> {
        if self.pending_requests.contains_key(&req.request_id) {
            return Err(RpcError::invalid_params(format!("request {:?} already exists", req.request_id)));
        }
        self.pending_requests.insert(req.request_id.clone(), req);
        Ok(())
    }

    /// Cascade-revokes the target grant, all derived grants (including unconsumed
    /// one-time grants), and any pending requests anchored to revoked grants.
    pub fn revoke_grant(&mut self, root_grant_id: &str) -> Result<RevocationOutcome, RpcError> {
        if !self.grants.contains_key(root_grant_id) {
            return Err(RpcError::new("not_found", format!("grant {root_grant_id:?} not found"), ""));
        }
        let mut queue = VecDeque::from([root_grant_id.to_string()]);
        let mut visited = BTreeSet::new();
        let mut revoked_grants = Vec::new();
        let mut revoked_one_time_grants = Vec::new();

        while let Some(grant_id) = queue.pop_front() {
            if !visited.insert(grant_id.clone()) {
                continue;
            }
            if let Some(grant) = self.grants.get_mut(&grant_id) {
                if grant.status != GrantStatus::Revoked {
                    grant.status = GrantStatus::Revoked;
                    grant.revocation_epoch = grant.revocation_epoch.saturating_add(1);
                    if grant.one_time && !grant.consumed {
                        revoked_one_time_grants.push(grant_id.clone());
                    }
                    revoked_grants.push(grant_id.clone());
                }
            }
            if let Some(children) = self.children_by_parent.get(&grant_id) {
                for child_id in children {
                    queue.push_back(child_id.clone());
                }
            }
        }

        let mut revoked_requests = Vec::new();
        for req in self.pending_requests.values_mut() {
            if req.status == RequestStatus::Pending
                && req.parent_grant_id.as_deref().is_some_and(|pid| visited.contains(pid))
            {
                req.status = RequestStatus::Revoked;
                revoked_requests.push(req.request_id.clone());
            }
        }

        Ok(RevocationOutcome { revoked_grants, revoked_one_time_grants, revoked_requests })
    }

    /// Finds any principal (human or explicitly authorized agent) holding an active
    /// `Allow` grant covering the requested domain, action, and scope.
    pub fn find_adjudicator(
        &self,
        domain: AuthorityDomain,
        action: &str,
        scope: &str,
        now_ms: u64,
    ) -> Option<Principal> {
        self.find_adjudicator_matching(domain, action, scope, now_ms, false, None)
    }

    pub fn find_human_adjudicator(
        &self,
        domain: AuthorityDomain,
        action: &str,
        scope: &str,
        exclude: Option<&Principal>,
        now_ms: u64,
    ) -> Option<Principal> {
        self.find_adjudicator_matching(domain, action, scope, now_ms, true, exclude)
    }

    pub fn is_eligible_adjudicator(
        &self,
        principal: &Principal,
        domain: AuthorityDomain,
        action: &str,
        scope: &str,
        now_ms: u64,
    ) -> bool {
        if is_global_deny_action(action) {
            return false;
        }
        self.grants.values().any(|g| {
            &g.grantee == principal
                && self.grant_is_effective(&g.grant_id, now_ms)
                && !g.one_time
                && g.domain >= domain
                && g.rules
                    .iter()
                    .any(|r| r.action == action && scope_covers(&r.scope, scope) && r.tier == PermissionTier::Allow)
        })
    }

    fn find_adjudicator_matching(
        &self,
        domain: AuthorityDomain,
        action: &str,
        scope: &str,
        now_ms: u64,
        human_only: bool,
        exclude: Option<&Principal>,
    ) -> Option<Principal> {
        if is_global_deny_action(action) {
            return None;
        }
        self.grants
            .values()
            .filter(|g| self.grant_is_effective(&g.grant_id, now_ms) && !g.one_time && g.domain >= domain)
            .filter(|g| !human_only || matches!(g.grantee, Principal::Human(_)))
            .filter(|g| exclude.is_none_or(|excluded| &g.grantee != excluded))
            .filter(|g| {
                g.rules
                    .iter()
                    .any(|r| r.action == action && scope_covers(&r.scope, scope) && r.tier == PermissionTier::Allow)
            })
            .map(|g| g.grantee.clone())
            .min()
    }

    pub fn evaluate(
        &self,
        grantee: &Principal,
        action: &str,
        scope: &str,
        domain: AuthorityDomain,
        params_digest: Option<&str>,
        now_ms: u64,
    ) -> GateDecision {
        let Ok(norm_scope) = normalize_scope(scope) else {
            return GateDecision::Deny {
                error_kind: KIND_PERMISSION_DENIED.into(),
                reason: format!("invalid scope {scope:?}"),
                requestable: false,
            };
        };
        if is_global_deny_action(action) {
            return GateDecision::Deny {
                error_kind: KIND_PERMISSION_DENIED.into(),
                reason: format!("action {action:?} is hard-denied by global redline"),
                requestable: false,
            };
        }

        if let Some(digest) = params_digest {
            if let Some(grant) = self.grants.values().find(|g| {
                g.one_time
                    && self.grant_is_effective(&g.grant_id, now_ms)
                    && &g.grantee == grantee
                    && g.domain >= domain
                    && g.bound_params_digest.as_deref() == Some(digest)
                    && g.rules.iter().any(|r| {
                        r.action == action
                            && normalize_scope(&r.scope).ok().as_deref() == Some(norm_scope.as_str())
                            && r.tier == PermissionTier::Allow
                    })
            }) {
                return GateDecision::Allow { grant_id: grant.grant_id.clone(), one_time: true };
            }
        }

        let mut matched: Option<(PermissionTier, String)> = None;
        for grant in self.grants.values() {
            if grant.one_time
                || !self.grant_is_effective(&grant.grant_id, now_ms)
                || &grant.grantee != grantee
                || grant.domain < domain
            {
                continue;
            }
            for rule in &grant.rules {
                if rule.action == action && scope_covers(&rule.scope, &norm_scope) {
                    matched = Some(match matched {
                        Some((existing_tier, existing_id)) => {
                            let folded = existing_tier.fold_strictest(rule.tier);
                            let id = if rule.tier > existing_tier { grant.grant_id.clone() } else { existing_id };
                            (folded, id)
                        }
                        None => (rule.tier, grant.grant_id.clone()),
                    });
                }
            }
        }

        match matched {
            Some((PermissionTier::Allow, grant_id)) => GateDecision::Allow { grant_id, one_time: false },
            Some((PermissionTier::Ask, _)) => match self.find_adjudicator(domain, action, &norm_scope, now_ms) {
                Some(wait_owner) => GateDecision::Ask {
                    wait_reason: KIND_NEEDS_AUTHORITY.into(),
                    wait_owner: Some(wait_owner),
                    domain,
                    action: action.into(),
                    scope: norm_scope,
                },
                None => GateDecision::Deny {
                    error_kind: KIND_PERMISSION_DENIED.into(),
                    reason: format!(
                        "action {action:?} in scope {norm_scope:?} requires an adjudicator, but no active allow grant covers it"
                    ),
                    requestable: false,
                },
            },
            Some((PermissionTier::Deny, _)) => GateDecision::Deny {
                error_kind: KIND_PERMISSION_DENIED.into(),
                reason: format!("action {action:?} in scope {norm_scope:?} is hard-denied"),
                requestable: false,
            },
            None => GateDecision::Deny {
                error_kind: KIND_PERMISSION_DENIED.into(),
                reason: format!("no active grant covers ({action}, {norm_scope}) in domain {}", domain.name()),
                requestable: false,
            },
        }
    }

    pub fn approve_request(
        &mut self,
        request_id: &str,
        approver: &Principal,
        approver_grant_id: &str,
        expected_digest: &str,
        new_grant_id: impl Into<String>,
        now_ms: u64,
    ) -> Result<PermissionGrant, RpcError> {
        let new_grant_id = new_grant_id.into();
        if self.grants.contains_key(&new_grant_id) {
            return Err(RpcError::invalid_params(format!("grant {new_grant_id:?} already exists")));
        }
        let Some(req) = self.pending_requests.get(request_id).cloned() else {
            return Err(RpcError::new("not_found", format!("request {request_id:?} not found"), ""));
        };
        if req.status != RequestStatus::Pending {
            return Err(RpcError::new(
                KIND_NEEDS_AUTHORITY,
                format!("request {request_id:?} is {:?}, not pending", req.status),
                "submit a new approval request",
            ));
        }
        if now_ms >= req.expires_at_ms {
            if let Some(slot) = self.pending_requests.get_mut(request_id) {
                slot.status = RequestStatus::Expired;
            }
            return Err(RpcError::new(KIND_NEEDS_AUTHORITY, "approval request expired", "submit a new request"));
        }
        if req.request_digest != expected_digest {
            return Err(RpcError::new(
                KIND_NEEDS_AUTHORITY,
                "approval request digest mismatch",
                "re-submit approval against the exact current request digest",
            ));
        }
        if approver == &req.requester {
            return Err(permission_denied_error("requester cannot self-approve a one-time grant"));
        }
        if req.params_digest.starts_with(POLICY_ASK_HUMAN_DIGEST_PREFIX)
            && !matches!(approver, Principal::Human(_))
        {
            return Err(permission_denied_error("ask_human policy request requires a human approver"));
        }
        if req.params_digest.starts_with(POLICY_ESCALATE_PARENT_DIGEST_PREFIX)
            && req.wait_owner.as_ref().is_some_and(|owner| owner != approver)
        {
            return Err(permission_denied_error(
                "escalate_parent policy request requires approval from the bound direct parent",
            ));
        }
        if let Some(parent_id) = req.parent_grant_id.as_deref()
            && !self.grant_is_effective(parent_id, now_ms)
        {
            return Err(permission_denied_error(format!("request parent grant {parent_id:?} is no longer active")));
        }
        let Some(approver_grant) = self.grants.get(approver_grant_id) else {
            return Err(permission_denied_error(format!("approver grant {approver_grant_id:?} not found")));
        };
        if !self.grant_is_effective(approver_grant_id, now_ms)
            || &approver_grant.grantee != approver
            || approver_grant.one_time
            || approver_grant.domain < req.domain
            || !approver_grant.rules.iter().any(|r| {
                r.action == req.action && scope_covers(&r.scope, &req.scope) && r.tier == PermissionTier::Allow
            })
        {
            return Err(permission_denied_error("approver grant does not cover the requested action and scope"));
        }
        let grant_expiry = match approver_grant.expires_at_ms {
            Some(parent_exp) => req.expires_at_ms.min(parent_exp),
            None => req.expires_at_ms,
        };
        let temp_grant = PermissionGrant {
            grant_id: new_grant_id.clone(),
            parent_grant_id: Some(approver_grant_id.into()),
            issuer: approver.clone(),
            grantee: req.requester.clone(),
            domain: req.domain,
            rules: vec![PermissionRule::new(req.action, req.scope, PermissionTier::Allow)],
            expires_at_ms: Some(grant_expiry),
            budget_limit: approver_grant.budget_limit,
            revocation_epoch: approver_grant.revocation_epoch,
            one_time: true,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: Some(req.params_digest),
            preset: None,
            source: Some("one_time_approval".into()),
            content_digest: Some(req.request_digest),
        };
        if let Some(slot) = self.pending_requests.get_mut(request_id) {
            slot.status = RequestStatus::Approved;
        }
        self.grants.insert(new_grant_id.clone(), temp_grant.clone());
        self.children_by_parent.entry(approver_grant_id.into()).or_default().insert(new_grant_id);
        Ok(temp_grant)
    }

    pub fn reject_request(&mut self, request_id: &str, now_ms: u64) -> Result<OneTimeGrantRequest, RpcError> {
        let Some(req) = self.pending_requests.get(request_id).cloned() else {
            return Err(RpcError::new("not_found", format!("request {request_id:?} not found"), ""));
        };
        if req.status != RequestStatus::Pending {
            return Err(RpcError::new(
                KIND_NEEDS_AUTHORITY,
                format!("request {request_id:?} is {:?}, not pending", req.status),
                "submit a new approval request",
            ));
        }
        if now_ms >= req.expires_at_ms {
            if let Some(slot) = self.pending_requests.get_mut(request_id) {
                slot.status = RequestStatus::Expired;
            }
            return Err(RpcError::new(KIND_NEEDS_AUTHORITY, "approval request expired", "submit a new request"));
        }
        let slot = self.pending_requests.get_mut(request_id).expect("request present");
        slot.status = RequestStatus::Denied;
        Ok(slot.clone())
    }

    pub fn consume_one_time_grant(
        &mut self,
        grant_id: &str,
        action: &str,
        scope: &str,
        params_digest: &str,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        let norm_scope = normalize_scope(scope)?;
        if !self.grant_is_effective(grant_id, now_ms) {
            return Err(permission_denied_error(format!("one-time grant {grant_id:?} is no longer active")));
        }
        let Some(grant) = self.grants.get_mut(grant_id) else {
            return Err(permission_denied_error(format!("one-time grant {grant_id:?} not found")));
        };
        if !grant.one_time {
            return Err(RpcError::invalid_params(format!("grant {grant_id:?} is not a one-time grant")));
        }
        if !grant.is_effective_at(now_ms) {
            return Err(permission_denied_error(format!("one-time grant {grant_id:?} is no longer active")));
        }
        if grant.bound_params_digest.as_deref() != Some(params_digest) {
            return Err(permission_denied_error("one-time grant params digest does not match"));
        }
        if !grant.rules.iter().any(|r| {
            r.action == action
                && normalize_scope(&r.scope).ok().as_deref() == Some(norm_scope.as_str())
                && r.tier == PermissionTier::Allow
        }) {
            return Err(permission_denied_error("one-time grant action or scope does not match"));
        }
        grant.consumed = true;
        grant.status = GrantStatus::Consumed;
        Ok(())
    }

    pub fn record_code_write(&mut self, node_id: &str, writer: &Principal) {
        if let Some(agent_uuid) = writer.agent_uuid() {
            self.node_writers.entry(node_id.into()).or_default().insert(agent_uuid.into());
        }
    }

    /// Enforces `verifier_principal != driver_principal` across both human and
    /// agent principals before delegating to [`Self::check_verification_passed`].
    pub fn check_independent_task_verification(
        &self,
        node_id: &str,
        driver_principal: &Principal,
        verifier_principal: &Principal,
        scope: &str,
        domain: AuthorityDomain,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        driver_principal.validate()?;
        verifier_principal.validate()?;
        if verifier_principal == driver_principal {
            return Err(RpcError::new(
                KIND_SELF_VERIFICATION_DENIED,
                format!(
                    "principal {} drove node {node_id:?} and cannot verify or complete it",
                    verifier_principal.label()
                ),
                "assign an independent principal holding VerificationPassed=allow to verify this node",
            ));
        }
        self.check_verification_passed(node_id, verifier_principal, scope, domain, now_ms)
    }

    /// Enforces the runtime no-self-verification invariant alongside the grant gate.
    pub fn check_verification_passed(
        &self,
        node_id: &str,
        signer: &Principal,
        scope: &str,
        domain: AuthorityDomain,
        now_ms: u64,
    ) -> Result<(), RpcError> {
        if let Some(agent_uuid) = signer.agent_uuid() {
            if self.node_writers.get(node_id).is_some_and(|writers| writers.contains(agent_uuid)) {
                return Err(RpcError::new(
                    KIND_SELF_VERIFICATION_DENIED,
                    format!("agent {agent_uuid:?} wrote code on node {node_id:?} and cannot sign VerificationPassed"),
                    "assign an independent principal holding VerificationPassed=allow to verify this node",
                ));
            }
        }
        match self.evaluate(signer, ACTION_VERIFICATION_PASSED, scope, domain, None, now_ms) {
            GateDecision::Allow { .. } => Ok(()),
            GateDecision::Ask { wait_owner, .. } => Err(RpcError::new(
                KIND_NEEDS_AUTHORITY,
                format!("VerificationPassed requires approval (wait_owner={wait_owner:?})"),
                "obtain approval from a principal holding VerificationPassed=allow",
            )),
            GateDecision::Deny { reason, .. } => Err(permission_denied_error(reason)),
        }
    }

    pub fn snapshot_for(&self, principal: &Principal, now_ms: u64) -> EffectivePermissionSnapshot {
        let mut active_grant_ids = Vec::new();
        let mut max_revocation_epoch = 0u64;
        let mut folded: BTreeMap<(String, String), PermissionTier> = BTreeMap::new();

        for grant in self.grants.values() {
            if grant.one_time || !self.grant_is_effective(&grant.grant_id, now_ms) || &grant.grantee != principal {
                continue;
            }
            active_grant_ids.push(grant.grant_id.clone());
            max_revocation_epoch = max_revocation_epoch.max(grant.revocation_epoch);
            for rule in &grant.rules {
                let norm_scope = normalize_scope(&rule.scope).unwrap_or_else(|_| rule.scope.clone());
                folded
                    .entry((rule.action.clone(), norm_scope))
                    .and_modify(|tier| *tier = tier.fold_strictest(rule.tier))
                    .or_insert(rule.tier);
            }
        }
        for action in GLOBAL_DENY_ACTIONS {
            folded.insert((action.into(), "*".into()), PermissionTier::Deny);
        }
        let effective_rules =
            folded.into_iter().map(|((action, scope), tier)| PermissionRule { action, scope, tier }).collect();
        EffectivePermissionSnapshot {
            principal: principal.clone(),
            active_grant_ids,
            max_revocation_epoch,
            effective_rules,
        }
    }

    pub fn find_effective_policy_one_time_grant(&self, check: &PolicyApprovalMatch<'_>) -> Option<String> {
        let norm_scope = normalize_scope(check.scope).ok()?;
        if is_global_deny_action(check.action) || check.effect == PolicyEffect::Deny {
            return None;
        }
        self.grants
            .values()
            .find(|g| {
                let issuer_ok = match check.effect {
                    PolicyEffect::AskHuman => matches!(g.issuer, Principal::Human(_)) && &g.issuer != check.grantee,
                    PolicyEffect::EscalateParent => {
                        check.verified_parent.is_some_and(|parent| &g.issuer == parent && parent != check.grantee)
                    }
                    PolicyEffect::Deny => false,
                };
                issuer_ok
                    && g.one_time
                    && self.grant_is_effective(&g.grant_id, check.now_ms)
                    && &g.grantee == check.grantee
                    && g.domain >= check.domain
                    && g.bound_params_digest.as_deref() == Some(check.bound_params_digest)
                    && g.rules.iter().any(|r| {
                        r.action == check.action
                            && normalize_scope(&r.scope).ok().as_deref() == Some(norm_scope.as_str())
                            && r.tier == PermissionTier::Allow
                    })
            })
            .map(|g| g.grant_id.clone())
    }
}

pub const POLICY_ACTION_FILE_WRITE: &str = "file.write";
pub const POLICY_ASK_HUMAN_DIGEST_PREFIX: &str = "policy:ask_human:";
pub const POLICY_ESCALATE_PARENT_DIGEST_PREFIX: &str = "policy:escalate_parent:";

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum PolicyLayer {
    Global,
    Project,
}

impl PolicyLayer {
    pub fn name(self) -> &'static str {
        match self {
            PolicyLayer::Global => "global",
            PolicyLayer::Project => "project",
        }
    }
}

/// Strictness ordering: `Deny > AskHuman > EscalateParent`.
#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "snake_case")]
pub enum PolicyEffect {
    EscalateParent,
    AskHuman,
    Deny,
}

impl PolicyEffect {
    pub fn name(self) -> &'static str {
        match self {
            PolicyEffect::EscalateParent => "escalate_parent",
            PolicyEffect::AskHuman => "ask_human",
            PolicyEffect::Deny => "deny",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CommandInput<'a> {
    Tokens(&'a [&'a str]),
    ShellLine(&'a str),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PolicyInput<'a> {
    Command(CommandInput<'a>),
    FileWrite { action: &'a str, path: &'a str },
}

fn segment_glob_matches(pattern: &str, text: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    let (p, t) = (pattern.as_bytes(), text.as_bytes());
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star, mut matched) = (None, 0usize);
    while ti < t.len() {
        if pi < p.len() && p[pi] == b'*' {
            star = Some(pi);
            matched = ti;
            pi += 1;
        } else if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if let Some(star_idx) = star {
            pi = star_idx + 1;
            matched += 1;
            ti = matched;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

/// Matches a normalized slash-separated relative path against a glob pattern
/// where `*` matches within one segment and `**` matches zero or more segments.
pub fn path_glob_matches(pattern: &str, rel_path: &str) -> bool {
    if pattern.is_empty()
        || rel_path.is_empty()
        || rel_path.starts_with('/')
        || rel_path.contains('\\')
        || rel_path.split('/').any(|seg| seg.is_empty() || seg == "..")
    {
        return false;
    }
    let pat: Vec<&str> = pattern.split('/').collect();
    let path: Vec<&str> = rel_path.split('/').collect();
    let (mut pi, mut si) = (0usize, 0usize);
    let (mut star, mut matched) = (None, 0usize);
    while si < path.len() {
        if pi < pat.len() && pat[pi] == "**" {
            star = Some(pi);
            matched = si;
            pi += 1;
        } else if pi < pat.len() && segment_glob_matches(pat[pi], path[si]) {
            pi += 1;
            si += 1;
        } else if let Some(star_idx) = star {
            pi = star_idx + 1;
            matched += 1;
            si = matched;
        } else {
            return false;
        }
    }
    while pi < pat.len() && pat[pi] == "**" {
        pi += 1;
    }
    pi == pat.len()
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PolicySelector {
    #[serde(default)]
    pub command_prefix: Vec<String>,
    #[serde(default)]
    pub action: Option<String>,
    #[serde(default)]
    pub path_glob: Vec<String>,
}

impl PolicySelector {
    pub fn validate(&self, layer: PolicyLayer, rule_name: &str) -> Result<(), RpcError> {
        let has_cmd = !self.command_prefix.is_empty();
        let has_action = self.action.is_some();
        let has_glob = !self.path_glob.is_empty();
        if has_cmd && (has_action || has_glob) {
            return Err(invalid_policy_error(
                layer,
                format!("rule {rule_name:?} cannot combine command_prefix with action/path_glob"),
            ));
        }
        if has_cmd {
            for prefix in &self.command_prefix {
                if prefix.split_whitespace().next().is_none() {
                    return Err(invalid_policy_error(
                        layer,
                        format!("rule {rule_name:?} contains a blank when.command_prefix alternative"),
                    ));
                }
            }
            return Ok(());
        }
        if has_action || has_glob {
            let Some(action) = self.action.as_deref() else {
                return Err(invalid_policy_error(
                    layer,
                    format!("rule {rule_name:?} must specify when.action alongside when.path_glob"),
                ));
            };
            if action != POLICY_ACTION_FILE_WRITE {
                return Err(invalid_policy_error(
                    layer,
                    format!("rule {rule_name:?} has unsupported when.action {action:?}"),
                ));
            }
            if !has_glob {
                return Err(invalid_policy_error(
                    layer,
                    format!("rule {rule_name:?} must specify a nonempty when.path_glob list"),
                ));
            }
            for pattern in &self.path_glob {
                let invalid = pattern.trim().is_empty()
                    || pattern.starts_with('/')
                    || pattern.contains('\\')
                    || pattern.split('/').any(|seg| {
                        seg.is_empty() || seg == ".." || (seg.contains("**") && seg != "**")
                    });
                if invalid {
                    return Err(invalid_policy_error(
                        layer,
                        format!("rule {rule_name:?} contains invalid when.path_glob pattern {pattern:?}"),
                    ));
                }
            }
            return Ok(());
        }
        Err(invalid_policy_error(
            layer,
            format!(
                "rule {rule_name:?} must specify nonempty when.command_prefix or joint when.action and when.path_glob"
            ),
        ))
    }

    pub fn matches_command(&self, command: &CommandInput<'_>) -> bool {
        self.command_prefix.iter().any(|prefix| {
            let mut expected = prefix.split_whitespace().peekable();
            if expected.peek().is_none() {
                return false;
            }
            match command {
                CommandInput::Tokens(tokens) => {
                    let mut actual = tokens.iter().copied();
                    expected.all(|token| actual.next() == Some(token))
                }
                CommandInput::ShellLine(line) => {
                    let mut actual = line.split_whitespace();
                    expected.all(|token| actual.next() == Some(token))
                }
            }
        })
    }

    pub fn matches_file_write(&self, action: &str, rel_path: &str) -> bool {
        self.action.as_deref() == Some(action)
            && !self.path_glob.is_empty()
            && self.path_glob.iter().any(|pattern| path_glob_matches(pattern, rel_path))
    }

    pub fn matches(&self, input: &PolicyInput<'_>) -> bool {
        match input {
            PolicyInput::Command(command) => self.matches_command(command),
            PolicyInput::FileWrite { action, path } => self.matches_file_write(action, path),
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PolicyRule {
    pub name: String,
    pub when: PolicySelector,
    pub effect: PolicyEffect,
    pub reason: String,
}

impl PolicyRule {
    pub fn validate(&self, layer: PolicyLayer) -> Result<(), RpcError> {
        if self.name.trim().is_empty() {
            return Err(invalid_policy_error(layer, "policy rule name must be non-blank".into()));
        }
        if self.reason.trim().is_empty() {
            return Err(invalid_policy_error(layer, format!("policy rule {:?} reason must be non-blank", self.name)));
        }
        self.when.validate(layer, &self.name)
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, Default, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PolicyFile {
    #[serde(default)]
    pub rules: Vec<PolicyRule>,
}

impl PolicyFile {
    pub fn validate(&self, layer: PolicyLayer) -> Result<(), RpcError> {
        validate_policy_rules(layer, &self.rules)
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct PolicyRuleMatch {
    pub layer: PolicyLayer,
    pub name: String,
    pub effect: PolicyEffect,
    pub reason: String,
}

#[derive(Clone, Copy, Debug)]
pub struct PolicyApprovalMatch<'a> {
    pub grantee: &'a Principal,
    pub action: &'a str,
    pub scope: &'a str,
    pub domain: AuthorityDomain,
    pub bound_params_digest: &'a str,
    pub effect: PolicyEffect,
    pub verified_parent: Option<&'a Principal>,
    pub now_ms: u64,
}

fn invalid_policy_error(layer: PolicyLayer, message: String) -> RpcError {
    RpcError::new(
        crate::orchestration::config::KIND_INVALID_CONFIG,
        format!("{} policy: {message}", layer.name()),
        "fix the declarative authority policy rules (name, reason, when selector, and effect)",
    )
}

fn hash_part(hasher: &mut Sha256, part: &str) {
    hasher.update((part.len() as u64).to_be_bytes());
    hasher.update(part.as_bytes());
}

pub fn validate_policy_rules(layer: PolicyLayer, rules: &[PolicyRule]) -> Result<(), RpcError> {
    for rule in rules {
        rule.validate(layer)?;
    }
    Ok(())
}

/// Validates both layers before evaluating any match, then folds across every
/// match with `Deny > AskHuman > EscalateParent`. On equal effect, global wins
/// over project, and earlier declaration order wins within a layer.
pub fn evaluate_policy_input(
    global_rules: &[PolicyRule],
    project_rules: &[PolicyRule],
    input: &PolicyInput<'_>,
) -> Result<Option<PolicyRuleMatch>, RpcError> {
    validate_policy_rules(PolicyLayer::Global, global_rules)?;
    validate_policy_rules(PolicyLayer::Project, project_rules)?;
    let mut winner: Option<PolicyRuleMatch> = None;
    for (layer, rules) in [(PolicyLayer::Global, global_rules), (PolicyLayer::Project, project_rules)] {
        for rule in rules {
            if !rule.when.matches(input) {
                continue;
            }
            if winner.as_ref().is_none_or(|current| rule.effect > current.effect) {
                winner = Some(PolicyRuleMatch {
                    layer,
                    name: rule.name.clone(),
                    effect: rule.effect,
                    reason: rule.reason.clone(),
                });
            }
        }
    }
    Ok(winner)
}

pub fn evaluate_policy_rules(
    global_rules: &[PolicyRule],
    project_rules: &[PolicyRule],
    command: &CommandInput<'_>,
) -> Result<Option<PolicyRuleMatch>, RpcError> {
    evaluate_policy_input(global_rules, project_rules, &PolicyInput::Command(command.clone()))
}

pub fn policy_rules_digest(global_rules: &[PolicyRule], project_rules: &[PolicyRule]) -> Result<String, RpcError> {
    validate_policy_rules(PolicyLayer::Global, global_rules)?;
    validate_policy_rules(PolicyLayer::Project, project_rules)?;
    let mut hasher = Sha256::new();
    for (layer, rules) in [(PolicyLayer::Global, global_rules), (PolicyLayer::Project, project_rules)] {
        hash_part(&mut hasher, layer.name());
        hash_part(&mut hasher, &rules.len().to_string());
        for rule in rules {
            hash_part(&mut hasher, &rule.name);
            hash_part(&mut hasher, rule.effect.name());
            hash_part(&mut hasher, &rule.reason);
            hash_part(&mut hasher, &rule.when.command_prefix.len().to_string());
            for prefix in &rule.when.command_prefix {
                let tokens: Vec<&str> = prefix.split_whitespace().collect();
                hash_part(&mut hasher, &tokens.len().to_string());
                for token in tokens {
                    hash_part(&mut hasher, token);
                }
            }
            hash_part(&mut hasher, rule.when.action.as_deref().unwrap_or(""));
            hash_part(&mut hasher, &rule.when.path_glob.len().to_string());
            for pattern in &rule.when.path_glob {
                hash_part(&mut hasher, pattern);
            }
        }
    }
    Ok(hasher.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

// Prefix the digest with the winning route so approve_request and gate retries
// enforce ask_human/escalate_parent without changing persisted grant schemas.
pub fn policy_bound_params_digest(
    params_digest: &str,
    policy_revision: u64,
    rules_digest: &str,
    effect: PolicyEffect,
) -> String {
    let mut hasher = Sha256::new();
    for part in [params_digest, &policy_revision.to_string(), rules_digest, effect.name()] {
        hash_part(&mut hasher, part);
    }
    let hex: String = hasher.finalize().iter().map(|b| format!("{b:02x}")).collect();
    match effect {
        PolicyEffect::AskHuman => format!("{POLICY_ASK_HUMAN_DIGEST_PREFIX}{hex}"),
        PolicyEffect::EscalateParent => format!("{POLICY_ESCALATE_PARENT_DIGEST_PREFIX}{hex}"),
        PolicyEffect::Deny => format!("policy:deny:{hex}"),
    }
}

#[cfg(test)]
mod tests;
