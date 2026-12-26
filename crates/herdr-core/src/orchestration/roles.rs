//! Role contracts as data: who may ask for which orchestration operation.
//!
//! The trust boundary, stated rather than implied. Role-gated operations are
//! authorized by a verified coordinator capability or a verified active run
//! capability bound to the run's lease, generation, workspace, terminal, and
//! non-terminal record; the recorded role is then parsed without a default.
//! A declared `caller` terminal address supplies attribution and suppresses a
//! coordinator token when bound to a non-coordinator run, but never grants a
//! role by itself. The write capability remains the lease token delivered only
//! into the run terminal's spawn environment, and a caller without the token
//! writes nothing whatever its role. A process inside a run terminal can call
//! the RPC under its run's recorded role and gains exactly what that role
//! grants: the worker program can report, and cannot merge.
//!
//! The role is established only by the delegate request, recorded on the Run at
//! admission, and immutable afterwards (the same immutability child 2's
//! `policy.rs` enforces for the two policy fields). The tasks.org `:ROLE:` hint
//! grants nothing: child 3's plan may carry it as a suggestion, and the role
//! stated at admission wins.

use crate::orchestration::authority::{
    AuthorityStore, GateDecision, PermissionTier, Principal, permission_denied_error,
};
use crate::orchestration::core_sm::NodeState;
use crate::orchestration::core_store::CoreStore;
use crate::orchestration::role_config::templates::{ACTION_CAN_DELEGATE, ACTION_CAN_GRANT_DELEGATION, preset_tier};
use crate::orchestration::run::Run;
use crate::orchestration::run::authority::{AuthorityDomain, AuthorityHold, KIND_NEEDS_AUTHORITY};
use crate::rpc::RpcError;
use serde::{Deserialize, Serialize};

pub const KIND_ROLE_DENIED: &str = "role_denied";
pub const KIND_ROLE_IMMUTABLE: &str = "role_immutable";
pub const LEGAL_ROLES: [&str; 8] =
    ["architect", "planner", "executor", "reviewer", "explorer", "verifier", "writer", "researcher"];
pub const LEGAL_ROLES_TEXT: &str = "architect, planner, executor, reviewer, explorer, verifier, writer, researcher";

/// The three work-role permission tiers; privileged operations require
/// verified `coordinator.token` credentials or an explicit `PermissionGrant`.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Planner,
    Reviewer,
    #[default]
    Worker,
}

impl Role {
    pub fn name(&self) -> &'static str {
        match self {
            Role::Planner => "planner",
            Role::Reviewer => "reviewer",
            Role::Worker => "worker",
        }
    }

    pub fn rank(&self) -> u8 {
        match self {
            Role::Planner => 2,
            Role::Reviewer => 1,
            Role::Worker => 0,
        }
    }

    pub fn parse(value: &str) -> Result<Role, RpcError> {
        match value {
            "planner" => Ok(Role::Planner),
            "reviewer" => Ok(Role::Reviewer),
            "worker" => Ok(Role::Worker),
            other => Err(RpcError::invalid_params(format!("role {other:?} is not one of planner, reviewer, worker"))),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkRole {
    Architect,
    Planner,
    Executor,
    Reviewer,
    Explorer,
    Verifier,
    Writer,
    Researcher,
}

impl WorkRole {
    pub fn name(&self) -> &'static str {
        match self {
            WorkRole::Architect => "architect",
            WorkRole::Planner => "planner",
            WorkRole::Executor => "executor",
            WorkRole::Reviewer => "reviewer",
            WorkRole::Explorer => "explorer",
            WorkRole::Verifier => "verifier",
            WorkRole::Writer => "writer",
            WorkRole::Researcher => "researcher",
        }
    }

    pub fn parse(value: &str) -> Result<WorkRole, RpcError> {
        match value {
            "architect" => Ok(WorkRole::Architect),
            "planner" => Ok(WorkRole::Planner),
            "executor" => Ok(WorkRole::Executor),
            "reviewer" => Ok(WorkRole::Reviewer),
            "explorer" => Ok(WorkRole::Explorer),
            "verifier" => Ok(WorkRole::Verifier),
            "writer" => Ok(WorkRole::Writer),
            "researcher" => Ok(WorkRole::Researcher),
            other => Err(RpcError::invalid_params(format!("role {other:?} is not one of {LEGAL_ROLES_TEXT}"))
                .with_hint(format!("use one of the eight delegate roles: {LEGAL_ROLES_TEXT}"))),
        }
    }

    /// Roles whose contract permits writing repository source, tests, or docs
    /// into the worktree; the remaining roles write nothing there.
    pub fn writes_code(&self) -> bool {
        matches!(self, WorkRole::Executor | WorkRole::Verifier | WorkRole::Writer)
    }

    pub fn default_permission(&self) -> Role {
        match self {
            WorkRole::Architect | WorkRole::Planner => Role::Planner,
            WorkRole::Executor | WorkRole::Verifier | WorkRole::Writer => Role::Worker,
            WorkRole::Reviewer | WorkRole::Explorer | WorkRole::Researcher => Role::Reviewer,
        }
    }

    pub fn ceiling(&self) -> Role {
        self.default_permission()
    }

    pub fn permits(&self, permission: Role) -> bool {
        permission.rank() <= self.ceiling().rank()
    }
}

/// Every orchestration operation a caller can ask for, in the master's table.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Delegate,
    WorkspaceCreate,
    WorkspacePreflight,
    WorkspaceMerge,
    WorkspaceRemove,
    /// A disposition for the run and attempt the caller's own run is on.
    ReportOwnAttempt,
    RunRecover,
    RunKill,
    SwarmJoin,
    SwarmState,
    SwarmPost,
    SwarmWait,
    SwarmMonitorWake,
    RunRead,
    RunSend,
    AuthorityIssue,
    AuthorityRevoke,
    AuthorityEvaluate,
    AuthorityApprove,
    AuthorityRoleSwitch,
}

impl Operation {
    /// Every row of the master's table, in declaration order.
    pub const ALL: [Operation; 20] = [
        Operation::Delegate,
        Operation::WorkspaceCreate,
        Operation::WorkspacePreflight,
        Operation::WorkspaceMerge,
        Operation::WorkspaceRemove,
        Operation::ReportOwnAttempt,
        Operation::RunRecover,
        Operation::RunKill,
        Operation::SwarmJoin,
        Operation::SwarmState,
        Operation::SwarmPost,
        Operation::SwarmWait,
        Operation::SwarmMonitorWake,
        Operation::RunRead,
        Operation::RunSend,
        Operation::AuthorityIssue,
        Operation::AuthorityRevoke,
        Operation::AuthorityEvaluate,
        Operation::AuthorityApprove,
        Operation::AuthorityRoleSwitch,
    ];

    pub fn name(&self) -> &'static str {
        match self {
            Operation::Delegate => "delegate",
            Operation::WorkspaceCreate => "workspace.create",
            Operation::WorkspacePreflight => "workspace.preflight",
            Operation::WorkspaceMerge => "workspace.merge",
            Operation::WorkspaceRemove => "workspace.remove",
            Operation::ReportOwnAttempt => "run.report (own attempt)",
            Operation::RunRecover => "run.recover",
            Operation::RunKill => "run.kill",
            Operation::SwarmJoin => "swarm.join",
            Operation::SwarmState => "swarm.state",
            Operation::SwarmPost => "swarm.post",
            Operation::SwarmWait => "swarm.wait",
            Operation::SwarmMonitorWake => "swarm.monitor --wake",
            Operation::RunRead => "run.read",
            Operation::RunSend => "run.send",
            Operation::AuthorityIssue => "authority.issue",
            Operation::AuthorityRevoke => "authority.revoke",
            Operation::AuthorityEvaluate => "authority.evaluate",
            Operation::AuthorityApprove => "authority.approve",
            Operation::AuthorityRoleSwitch => "authority.role_switch",
        }
    }

    pub const fn grant_action(self) -> &'static str {
        match self {
            Operation::Delegate => "operation:delegate",
            Operation::WorkspaceCreate => "operation:workspace_create",
            Operation::WorkspacePreflight => "operation:workspace_preflight",
            Operation::WorkspaceMerge => "operation:workspace_merge",
            Operation::WorkspaceRemove => "operation:workspace_remove",
            Operation::ReportOwnAttempt => "operation:report_own_attempt",
            Operation::RunRecover => "operation:run_recover",
            Operation::RunKill => "operation:run_kill",
            Operation::SwarmJoin => "operation:swarm_join",
            Operation::SwarmState => "operation:swarm_state",
            Operation::SwarmPost => "operation:swarm_post",
            Operation::SwarmWait => "operation:swarm_wait",
            Operation::SwarmMonitorWake => "operation:swarm_monitor_wake",
            Operation::RunRead => "operation:run_read",
            Operation::RunSend => "operation:run_send",
            Operation::AuthorityIssue => "operation:authority_issue",
            Operation::AuthorityRevoke => "operation:authority_revoke",
            Operation::AuthorityEvaluate => "operation:authority_evaluate",
            Operation::AuthorityApprove => "operation:authority_approve",
            Operation::AuthorityRoleSwitch => "operation:authority_role_switch",
        }
    }

    /// Lowest work role that holds the operation, or `None` when verified
    /// `coordinator.token` credentials (or matching grant) are required.
    fn holding_role(&self) -> Option<Role> {
        match self {
            Operation::Delegate | Operation::WorkspaceCreate => Some(Role::Planner),
            Operation::WorkspacePreflight | Operation::RunRead => Some(Role::Reviewer),
            Operation::ReportOwnAttempt => Some(Role::Worker),
            Operation::SwarmPost | Operation::SwarmWait => Some(Role::Worker),
            _ => None,
        }
    }
}

/// The typed refusal: caller role, operation, and required holder tier
/// (`None` means `coordinator.token` credentials or a matching grant).
#[derive(Clone, Debug, PartialEq)]
pub struct RoleRefusal {
    pub caller_role: Role,
    pub operation: &'static str,
    pub holding_role: Option<Role>,
}

impl RoleRefusal {
    pub fn error(&self) -> RpcError {
        let holder_label = self.holding_role.map(|r| r.name()).unwrap_or("coordinator.token");
        RpcError::new(
            KIND_ROLE_DENIED,
            format!("{} holds {}; {} may ask for it", self.operation, holder_label, self.caller_role.name()),
            match self.holding_role {
                None => "present the locally configured coordinator.token capability or a matching grant".to_string(),
                Some(holder) => format!(
                    "present a {0}-role run capability, or the locally configured coordinator.token capability",
                    holder.name()
                ),
            },
        )
    }
}

/// Whether the caller's work role holds the operation.
pub fn holds(caller: Role, operation: Operation) -> bool {
    operation.holding_role().is_some_and(|req| caller.rank() >= req.rank())
}

/// The outcome of the two-key delegation check.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DelegationVerdict {
    Allowed,
    Denied { key: &'static str },
}

fn caller_delegation_tier(caller_permission: Role, caller_work_role: WorkRole, key: &str) -> PermissionTier {
    if holds(caller_permission, Operation::Delegate) {
        preset_tier(caller_work_role, key)
    } else {
        PermissionTier::Deny
    }
}

/// The caller's effective delegation keys, `(can_delegate, can_grant_delegation)`.
pub fn caller_delegation_keys(caller_work_role: WorkRole, caller_permission: Role) -> (bool, bool) {
    let held = |key| caller_delegation_tier(caller_permission, caller_work_role, key) == PermissionTier::Allow;
    (held(ACTION_CAN_DELEGATE), held(ACTION_CAN_GRANT_DELEGATION))
}

/// Two-key delegation check: the caller must hold `can_delegate`, and when the
/// target's preset carries `can_delegate = Allow` the caller must also hold
/// `can_grant_delegation`. `Deny` and a missing rule deny on the named key;
/// nothing suspends.
pub fn delegation_verdict(
    caller_permission: Role,
    caller_work_role: Option<WorkRole>,
    target: WorkRole,
) -> DelegationVerdict {
    let Some(caller_role) = caller_work_role else {
        return DelegationVerdict::Denied { key: ACTION_CAN_DELEGATE };
    };
    if caller_delegation_tier(caller_permission, caller_role, ACTION_CAN_DELEGATE) != PermissionTier::Allow {
        return DelegationVerdict::Denied { key: ACTION_CAN_DELEGATE };
    }
    if preset_tier(target, ACTION_CAN_DELEGATE) == PermissionTier::Allow
        && caller_delegation_tier(caller_permission, caller_role, ACTION_CAN_GRANT_DELEGATION) != PermissionTier::Allow
    {
        return DelegationVerdict::Denied { key: ACTION_CAN_GRANT_DELEGATION };
    }
    DelegationVerdict::Allowed
}

/// Typed refusal for a denied verdict: `permission_denied` naming the missing
/// key and the target work role, never a suspension.
pub fn delegation_denied_refusal(key: &'static str, target: WorkRole, source: &str) -> RpcError {
    permission_denied_error(format!("{source} may not delegate {}: the caller lacks {key}", target.name()))
}

/// The delegate targets shown by offline `torcho authority roles`, split into
/// `(targets, delegation_targets)`: targets without the delegation keys first,
/// then targets that themselves carry `can_delegate = Allow`.
pub fn delegation_targets(
    caller_work_role: WorkRole,
    caller_permission: Role,
) -> (Vec<&'static str>, Vec<&'static str>) {
    let mut targets = Vec::new();
    let mut delegation_targets = Vec::new();
    for word in LEGAL_ROLES {
        let target = WorkRole::parse(word).expect("LEGAL_ROLES holds work roles");
        if delegation_verdict(caller_permission, Some(caller_work_role), target) != DelegationVerdict::Allowed {
            continue;
        }
        if preset_tier(target, ACTION_CAN_DELEGATE) == PermissionTier::Allow {
            delegation_targets.push(word);
        } else {
            targets.push(word);
        }
    }
    (targets, delegation_targets)
}

/// Default guidance for the architect's broad delegate grant. It is advice,
/// not a permission restriction.
pub fn delegation_guidance(caller_work_role: WorkRole, caller_permission: Role) -> Option<&'static str> {
    (caller_work_role == WorkRole::Architect && holds(caller_permission, Operation::Delegate))
        .then_some("prefer delegating a planner for planned work; direct delegation of any allowed role is permitted")
}

/// Typed refusal for a delegation request outside the caller's permitted set.
pub fn delegation_refusal(caller: Role, target: WorkRole, source: &str) -> RpcError {
    RpcError::new(
        KIND_ROLE_DENIED,
        format!(
            "{} may not delegate {} requested by {}; a planner caller may delegate only executor, reviewer, explorer, verifier, writer, or researcher, while an architect caller may delegate any work role within its planner permission tier",
            caller.name(),
            target.name(),
            source
        ),
        "omit --role or request a subordinate role; planner, architect, and coordinator targets require an architect or coordinator caller",
    )
}

/// Typed refusal when the target's resolved effective permission exceeds the
/// caller's effective permission.
pub fn delegation_permission_refusal(
    caller: Role,
    caller_work_role: Option<WorkRole>,
    target: WorkRole,
    target_permission: Role,
    source: &str,
) -> RpcError {
    let caller_label = caller_work_role.map(|role| role.name()).unwrap_or(caller.name());
    RpcError::new(
        KIND_ROLE_DENIED,
        format!(
            "{caller_label} may not delegate {} requested by {}: the child effective permission {} exceeds the caller's effective permission {}",
            target.name(),
            source,
            target_permission.name(),
            caller.name()
        ),
        format!(
            "lower the {} role profile permission to {} or below, or choose a role within the caller's permission tier",
            target.name(),
            caller.name()
        ),
    )
}

/// Decide `(coordinator_token | work_role, operation)` and return a typed refusal.
pub fn decide_with_credential(
    coordinator_authorized: bool,
    caller: Option<Role>,
    operation: Operation,
) -> Result<(), RpcError> {
    if coordinator_authorized {
        return Ok(());
    }
    decide(caller.unwrap_or(Role::Worker), operation)
}

pub fn decide(caller: Role, operation: Operation) -> Result<(), RpcError> {
    if holds(caller, operation) {
        return Ok(());
    }
    Err(RoleRefusal { caller_role: caller, operation: operation.name(), holding_role: operation.holding_role() }
        .error())
}

/// The active run bound to a terminal address, if any: the read-only query
/// the kill and rm guard uses (I28). "Active" is a non-terminal run state,
/// so a reaped or terminated run's terminal can be removed freely, and a
/// parked run is still active because its lease may be held and its exit
/// unknown. Returns the run id and attempt, never a record.
pub fn active_run_for_terminal(runs: &CoreStore, address: &str) -> Option<(String, u32)> {
    runs.runs()
        .values()
        .find(|record| record.terminal.as_deref() == Some(address) && !runs.run_state(record).is_terminal())
        .map(|record| (record.run_id.clone(), record.attempt))
}

/// The role recorded on a run, read at the boundary where an operation names a
/// run (foreign release, reporting for an attempt). Refused, not defaulted,
/// when the record's spelling is not one of the four.
pub fn recorded_role(record: &Run) -> Result<Role, RpcError> {
    Role::parse(&record.role)
}

/// The work role recorded on a run; legacy records without `work_role` fall
/// back to the recorded permission word. Refused, not defaulted, when the
/// spelling is unknown.
pub fn recorded_work_role(record: &Run) -> Result<WorkRole, RpcError> {
    WorkRole::parse(record.work_role.as_deref().unwrap_or(&record.role))
}

pub fn resolve_work_role(stated: Option<WorkRole>, suggestion: Option<WorkRole>) -> WorkRole {
    stated.or(suggestion).unwrap_or(WorkRole::Executor)
}

/// Write the stated work role and resolved permission tier on a record that
/// has only just been admitted: in `Admitted` with no history yet, the same
/// window child 2's admission policy uses. A `:ROLE:` hint in the change's
/// tasks.org never reaches this function, so it cannot grant anything.
pub fn apply_admission_role(
    record: &mut Run,
    state: NodeState,
    work_role: WorkRole,
    permission: Role,
) -> Result<(), RpcError> {
    if state != NodeState::Pending || !record.history.is_empty() {
        return Err(RpcError::new(
            KIND_ROLE_IMMUTABLE,
            format!("role of run {} attempt {} is already admitted and immutable", record.run_id, record.attempt),
            "the role is stated in the delegate request and never changes afterwards",
        ));
    }
    record.work_role = Some(work_role.name().to_string());
    record.role = permission.name().to_string();
    Ok(())
}

/// Refuse any later change of a run's role. Child 2's policy module refuses
/// its two fields with `policy_immutable`; the role rides the same rule under
/// its own kind, so a caller can tell which field was refused.
pub fn change_role(record: &Run, _work_role: WorkRole) -> Result<(), RpcError> {
    Err(RpcError::new(
        KIND_ROLE_IMMUTABLE,
        format!("role of run {} is {:?} and cannot change", record.run_id, record.role),
        "the role is stated in the delegate request and immutable after admission",
    ))
}

pub fn is_legacy_control_field(field: &str) -> bool {
    matches!(field, "panel" | "survival" | "reclaim_policy" | "lease" | "run.delegate") || field.starts_with("lease.")
}

pub fn reject_legacy_fields(fields: &[&str]) -> Result<(), RpcError> {
    let refused: Vec<&str> = fields.iter().copied().filter(|field| is_legacy_control_field(field)).collect();
    if refused.is_empty() {
        return Ok(());
    }
    Err(RpcError::invalid_params(format!(
        "legacy role/lifecycle/lease fields are refused at this boundary: {}",
        refused.join(", ")
    ))
    .with_hint(format!(
        "use {KIND_NEEDS_AUTHORITY} with an explicit authority domain and canonical Node/Agent/Worktree contracts"
    )))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthorizationInput<'a> {
    pub caller_role: Role,
    pub operation: Operation,
    pub object_scope: &'a str,
    pub caller_domain: AuthorityDomain,
    pub required_domain: Option<&'a str>,
    pub has_active_grant: bool,
    pub high_risk: bool,
    pub explicit_approval: bool,
    pub is_project_content_access: bool,
    pub group_membership_only: bool,
}

pub fn authorize_intersection(input: &AuthorizationInput<'_>) -> Result<(), RpcError> {
    if input.object_scope.trim().is_empty() {
        return Err(RpcError::invalid_params("authorization object_scope must be non-blank"));
    }
    let required_domain = AuthorityDomain::resolve(input.required_domain)?;
    if input.is_project_content_access
        && input.caller_domain == AuthorityDomain::DeploymentAdmin
        && !input.has_active_grant
    {
        return Err(AuthorityHold::new(
            AuthorityDomain::ProjectAuthority,
            "deployment_admin authority does not imply project content access",
        )
        .to_error());
    }
    if input.group_membership_only {
        return Err(AuthorityHold::new(
            required_domain,
            "group membership and group ownership grant no execution or write-domain authority",
        )
        .to_error());
    }
    if !input.has_active_grant {
        return Err(AuthorityHold::new(required_domain, "active permission grant is required").to_error());
    }
    decide(input.caller_role, input.operation)?;
    if input.high_risk && !input.explicit_approval {
        return Err(
            AuthorityHold::new(required_domain, "explicit approval is required for high-risk action").to_error()
        );
    }
    Ok(())
}

/// Grant-only gate check: inspects active `PermissionGrant` records in
/// `AuthorityStore` without reading role names or assuming a human principal.
pub fn decide_with_grants(
    store: &AuthorityStore,
    principal: &Principal,
    action: &str,
    scope: &str,
    domain: crate::orchestration::authority::AuthorityDomain,
    params_digest: Option<&str>,
    now_ms: u64,
) -> GateDecision {
    store.evaluate(principal, action, scope, domain, params_digest, now_ms)
}

/// Grant-only gate check that atomically consumes a matched one-time grant on
/// single use without relaxing long-term grants.
#[allow(clippy::too_many_arguments)]
pub fn authorize_with_one_time_grant(
    store: &mut AuthorityStore,
    principal: &Principal,
    action: &str,
    scope: &str,
    domain: crate::orchestration::authority::AuthorityDomain,
    params_digest: Option<&str>,
    now_ms: u64,
) -> Result<(String, bool), RpcError> {
    match store.evaluate(principal, action, scope, domain, params_digest, now_ms) {
        GateDecision::Allow { grant_id, one_time: true } => {
            let digest = params_digest
                .ok_or_else(|| permission_denied_error("one-time grant execution requires matching params_digest"))?;
            store.consume_one_time_grant(&grant_id, action, scope, digest, now_ms)?;
            Ok((grant_id, true))
        }
        GateDecision::Allow { grant_id, one_time: false } => Ok((grant_id, false)),
        GateDecision::Ask { wait_owner, .. } => Err(RpcError::new(
            crate::orchestration::authority::KIND_NEEDS_AUTHORITY,
            format!("action {action:?} in scope {scope:?} requires approval (wait_owner={wait_owner:?})"),
            "suspend the Node in Waiting(needs_authority) until approved by a matching principal",
        )),
        GateDecision::Deny { reason, .. } => Err(permission_denied_error(reason)),
    }
}

/// Enforces the runtime no-self-verification invariant plus grant lookup for `VerificationPassed`.
pub fn decide_verification_passed(
    store: &AuthorityStore,
    node_id: &str,
    signer: &Principal,
    scope: &str,
    domain: crate::orchestration::authority::AuthorityDomain,
    now_ms: u64,
) -> Result<(), RpcError> {
    store.check_verification_passed(node_id, signer, scope, domain, now_ms)
}

#[cfg(test)]
mod tests;
