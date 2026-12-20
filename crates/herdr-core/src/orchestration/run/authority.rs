//! Super-authority suspension semantics (`needs_authority`) and typed authority
//! domains, replacing legacy `needs_human` at new orchestration boundaries.

use crate::rpc::RpcError;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const KIND_NEEDS_AUTHORITY: &str = "needs_authority";

#[derive(Serialize, Deserialize, JsonSchema, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityDomain {
    DeploymentAdmin,
    ProjectAuthority,
    ScopedGrant,
}

impl AuthorityDomain {
    pub fn name(&self) -> &'static str {
        match self {
            AuthorityDomain::DeploymentAdmin => "deployment_admin",
            AuthorityDomain::ProjectAuthority => "project_authority",
            AuthorityDomain::ScopedGrant => "scoped_grant",
        }
    }

    pub fn parse(value: &str) -> Result<AuthorityDomain, RpcError> {
        match value {
            "deployment_admin" => Ok(AuthorityDomain::DeploymentAdmin),
            "project_authority" => Ok(AuthorityDomain::ProjectAuthority),
            "scoped_grant" => Ok(AuthorityDomain::ScopedGrant),
            other => Err(RpcError::new(
                KIND_NEEDS_AUTHORITY,
                format!("authority domain {other:?} is not one of deployment_admin, project_authority, scoped_grant"),
                "specify a valid authority domain (deployment_admin, project_authority, or scoped_grant)",
            )),
        }
    }

    pub fn resolve(domain: Option<&str>) -> Result<AuthorityDomain, RpcError> {
        match domain {
            Some(value) if !value.trim().is_empty() => AuthorityDomain::parse(value),
            _ => Err(RpcError::new(
                KIND_NEEDS_AUTHORITY,
                "authority suspension is missing a required authority domain",
                "specify one of deployment_admin, project_authority, or scoped_grant; unknown domains fail closed",
            )),
        }
    }
}

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
pub struct AuthorityHold {
    pub kind: String,
    pub domain: AuthorityDomain,
    pub reason: String,
}

impl AuthorityHold {
    pub fn new(domain: AuthorityDomain, reason: impl Into<String>) -> AuthorityHold {
        AuthorityHold { kind: KIND_NEEDS_AUTHORITY.into(), domain, reason: reason.into() }
    }

    pub fn to_error(&self) -> RpcError {
        RpcError::new(
            KIND_NEEDS_AUTHORITY,
            format!("{} ({}): {}", self.kind, self.domain.name(), self.reason),
            format!("obtain {} authorization before retrying", self.domain.name()),
        )
    }
}

pub fn reject_legacy_suspension_field(field: &str) -> Result<(), RpcError> {
    if field.eq_ignore_ascii_case("needs_human") || field == "needsHuman" {
        return Err(RpcError::invalid_params(format!(
            "legacy suspension field {field:?} is refused at this boundary; use {KIND_NEEDS_AUTHORITY}"
        ))
        .with_hint(format!(
            "replace {field} with {KIND_NEEDS_AUTHORITY} and an explicit authority domain (deployment_admin, project_authority, or scoped_grant)"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_authority_domains_and_fails_closed_otherwise() {
        assert_eq!(AuthorityDomain::parse("deployment_admin"), Ok(AuthorityDomain::DeploymentAdmin));
        assert_eq!(AuthorityDomain::parse("project_authority"), Ok(AuthorityDomain::ProjectAuthority));
        assert_eq!(AuthorityDomain::parse("scoped_grant"), Ok(AuthorityDomain::ScopedGrant));
        assert_eq!(AuthorityDomain::resolve(Some("project_authority")), Ok(AuthorityDomain::ProjectAuthority));

        for bad in [None, Some(""), Some("   "), Some("human"), Some("unknown")] {
            let err = AuthorityDomain::resolve(bad).expect_err("missing or unknown domain must fail closed");
            assert_eq!(err.kind, KIND_NEEDS_AUTHORITY);
        }
    }

    #[test]
    fn authority_hold_uses_needs_authority_never_needs_human() {
        let hold = AuthorityHold::new(AuthorityDomain::ScopedGrant, "whole_repo approval required");
        assert_eq!(hold.kind, KIND_NEEDS_AUTHORITY);
        assert_eq!(hold.domain, AuthorityDomain::ScopedGrant);
        let err = hold.to_error();
        assert_eq!(err.kind, KIND_NEEDS_AUTHORITY);
        assert!(err.message.contains("scoped_grant"));
        assert!(!err.message.contains("needs_human"));
    }

    #[test]
    fn rejects_legacy_needs_human_field() {
        for legacy in ["needs_human", "needsHuman"] {
            let err = reject_legacy_suspension_field(legacy).expect_err("legacy field must be refused");
            assert_eq!(err.kind, "invalid_params");
            assert!(err.message.contains(KIND_NEEDS_AUTHORITY));
        }
        assert!(reject_legacy_suspension_field(KIND_NEEDS_AUTHORITY).is_ok());
    }
}
