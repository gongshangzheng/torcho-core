//! Role contracts as data: who may ask for which orchestration operation.
//!
//! The trust boundary, stated rather than implied. The daemon's socket is
//! reachable by any process that can open it, and it distinguishes callers by
//! exactly two things: the `caller` terminal address a client declares
//! (`HC_TERMINAL_ID` inside a terminal) and, for remote calls, the machine line
//! the call arrived on. Neither is authentication. Role authority therefore
//! decides orchestration operations only; the write capability is and stays the
//! lease token, delivered only into the run terminal's spawn environment, and a
//! caller without the token writes nothing whatever its role. A process inside
//! a run terminal can call the RPC and does so under its terminal's bound run's
//! role — that is necessary for the report path — and gains exactly what its
//! role grants: the worker program can report, and cannot merge.
//!
//! The role is established only by the delegate request, recorded on the Run at
//! admission, and immutable afterwards (the same immutability child 2's
//! `policy.rs` enforces for the two policy fields). The tasks.org `:ROLE:` hint
//! grants nothing: child 3's plan may carry it as a suggestion, and the role
//! stated at admission wins.

use crate::orchestration::run::authority::{AuthorityDomain, AuthorityHold, KIND_NEEDS_AUTHORITY};
use crate::orchestration::run::{Run, State, Table};
use crate::rpc::RpcError;
use serde::{Deserialize, Serialize};

pub const KIND_ROLE_DENIED: &str = "role_denied";
pub const KIND_ROLE_IMMUTABLE: &str = "role_immutable";
pub const LEGAL_ROLES: [&str; 10] = [
    "architect",
    "planner",
    "executor",
    "reviewer",
    "explorer",
    "tester",
    "writer",
    "researcher",
    "coordinator",
    "worker",
];
pub const LEGAL_ROLES_TEXT: &str =
    "architect, planner, executor, reviewer, explorer, tester, writer, researcher, coordinator, worker";

/// The four roles. Serialized lowercase, exactly as the delegate request and
/// the record's `role` field spell them.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Coordinator,
    Planner,
    Reviewer,
    #[default]
    Worker,
}

impl Role {
    pub fn name(&self) -> &'static str {
        match self {
            Role::Coordinator => "coordinator",
            Role::Planner => "planner",
            Role::Reviewer => "reviewer",
            Role::Worker => "worker",
        }
    }

    pub fn rank(&self) -> u8 {
        match self {
            Role::Coordinator => 3,
            Role::Planner => 2,
            Role::Reviewer => 1,
            Role::Worker => 0,
        }
    }

    /// The record's role string, read once at the boundary and refused if it is
    /// not one of the four. An unknown spelling is a refusal, not a default:
    /// silently upgrading to worker would let a typo'd "coordinatr" pass as a
    /// worker where its author meant authority.
    pub fn parse(value: &str) -> Result<Role, RpcError> {
        match value {
            "coordinator" => Ok(Role::Coordinator),
            "planner" => Ok(Role::Planner),
            "reviewer" => Ok(Role::Reviewer),
            "worker" => Ok(Role::Worker),
            other => Err(RpcError::invalid_params(format!(
                "role {other:?} is not one of coordinator, planner, reviewer, worker"
            ))),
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
    Tester,
    Writer,
    Researcher,
    Coordinator,
    Worker,
}

impl WorkRole {
    pub fn name(&self) -> &'static str {
        match self {
            WorkRole::Architect => "architect",
            WorkRole::Planner => "planner",
            WorkRole::Executor => "executor",
            WorkRole::Reviewer => "reviewer",
            WorkRole::Explorer => "explorer",
            WorkRole::Tester => "tester",
            WorkRole::Writer => "writer",
            WorkRole::Researcher => "researcher",
            WorkRole::Coordinator => "coordinator",
            WorkRole::Worker => "worker",
        }
    }

    pub fn parse(value: &str) -> Result<WorkRole, RpcError> {
        match value {
            "architect" => Ok(WorkRole::Architect),
            "planner" => Ok(WorkRole::Planner),
            "executor" => Ok(WorkRole::Executor),
            "reviewer" => Ok(WorkRole::Reviewer),
            "explorer" => Ok(WorkRole::Explorer),
            "tester" => Ok(WorkRole::Tester),
            "writer" => Ok(WorkRole::Writer),
            "researcher" => Ok(WorkRole::Researcher),
            "coordinator" => Ok(WorkRole::Coordinator),
            "worker" => Ok(WorkRole::Worker),
            other => Err(RpcError::invalid_params(format!("role {other:?} is not one of {LEGAL_ROLES_TEXT}"))
                .with_hint(format!("use one of the ten delegate roles: {LEGAL_ROLES_TEXT}"))),
        }
    }

    pub fn default_permission(&self) -> Role {
        match self {
            WorkRole::Architect | WorkRole::Planner => Role::Planner,
            WorkRole::Executor | WorkRole::Tester | WorkRole::Writer => Role::Worker,
            WorkRole::Reviewer | WorkRole::Explorer | WorkRole::Researcher => Role::Reviewer,
            WorkRole::Coordinator => Role::Coordinator,
            WorkRole::Worker => Role::Worker,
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
    LeaseAcquire,
    LeaseReleaseOwn,
    LeaseReleaseForeign,
    BarrierClear,
    RunDecide,
    RunResume,
    RunReapClose,
    /// A disposition for the run and attempt the caller's own run is on.
    ReportOwnAttempt,
    RunRecover,
    RunKill,
    SwarmJoin,
    SwarmState,
    SwarmPost,
    SwarmWait,
    SwarmWake,
    SwarmMonitorWake,
    RunSend,
}

impl Operation {
    /// Every row of the master's table, in declaration order.
    pub const ALL: [Operation; 22] = [
        Operation::Delegate,
        Operation::WorkspaceCreate,
        Operation::WorkspacePreflight,
        Operation::WorkspaceMerge,
        Operation::WorkspaceRemove,
        Operation::LeaseAcquire,
        Operation::LeaseReleaseOwn,
        Operation::LeaseReleaseForeign,
        Operation::BarrierClear,
        Operation::RunDecide,
        Operation::RunResume,
        Operation::RunReapClose,
        Operation::ReportOwnAttempt,
        Operation::RunRecover,
        Operation::RunKill,
        Operation::SwarmJoin,
        Operation::SwarmState,
        Operation::SwarmPost,
        Operation::SwarmWait,
        Operation::SwarmWake,
        Operation::SwarmMonitorWake,
        Operation::RunSend,
    ];

    pub fn name(&self) -> &'static str {
        match self {
            Operation::Delegate => "delegate",
            Operation::WorkspaceCreate => "workspace.create",
            Operation::WorkspacePreflight => "workspace.preflight",
            Operation::WorkspaceMerge => "workspace.merge",
            Operation::WorkspaceRemove => "workspace.remove",
            Operation::LeaseAcquire => "lease.acquire",
            Operation::LeaseReleaseOwn => "lease.release (own lease)",
            Operation::LeaseReleaseForeign => "lease.release (another run's lease)",
            Operation::BarrierClear => "lease.clear_barrier",
            Operation::RunDecide => "run.decide",
            Operation::RunResume => "run.resume",
            Operation::RunReapClose => "run.reap and run.close",
            Operation::ReportOwnAttempt => "run.report (own attempt)",
            Operation::RunRecover => "run.recover",
            Operation::RunKill => "run.kill",
            Operation::SwarmJoin => "swarm.join",
            Operation::SwarmState => "swarm.state",
            Operation::SwarmPost => "swarm.post",
            Operation::SwarmWait => "swarm.wait",
            Operation::SwarmWake => "swarm.wake",
            Operation::SwarmMonitorWake => "swarm.monitor --wake",
            Operation::RunSend => "run.send",
        }
    }

    /// The role the master's table gives the operation. The table is this
    /// match: one function, read in one direction, never re-derived. The two
    /// worker rows — releasing the run's own lease, reporting its own
    /// attempt — hold the worker role exactly, and the rows above them name
    /// the lowest role that holds them: the master marks preflight yes for
    /// reviewer and create yes for planner, and every other row is the
    /// coordinator's.
    fn holding_role(&self) -> Role {
        match self {
            Operation::WorkspaceCreate => Role::Planner,
            Operation::WorkspacePreflight => Role::Reviewer,
            Operation::LeaseReleaseOwn | Operation::ReportOwnAttempt => Role::Worker,
            Operation::SwarmPost | Operation::SwarmWait => Role::Worker,
            _ => Role::Coordinator,
        }
    }
}

/// The typed refusal: caller role, operation, and the role that holds it, as
/// fields the tests assert on — never prose to parse.
#[derive(Clone, Debug, PartialEq)]
pub struct RoleRefusal {
    pub caller_role: Role,
    pub operation: &'static str,
    pub holding_role: Role,
}

impl RoleRefusal {
    pub fn error(&self) -> RpcError {
        RpcError::new(
            KIND_ROLE_DENIED,
            format!(
                "{} holds {}; {} may ask for it",
                self.operation,
                self.holding_role.name(),
                self.caller_role.name()
            ),
            format!("present the locally configured coordinator capability for {} authority", self.holding_role.name()),
        )
    }
}

/// Whether the caller's role holds the operation. The one decision the table
/// answers; everything else here is resolution and refusal shape.
pub fn holds(caller: Role, operation: Operation) -> bool {
    // Above the holding role in the master's table: the rows the master marks
    // yes for planner or reviewer are exactly the rows whose holding role is
    // that role or below, and coordinator holds every row.
    caller.rank() >= operation.holding_role().rank()
}

/// Decide (role, operation) and answer a typed refusal naming all three parts.
/// `target` names the operation in the refusal for readability; it changes no
/// outcome, because the table has no target axis beyond own-versus-foreign
/// release and own-attempt reporting, which are distinct operations.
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
pub fn active_run_for_terminal(runs: &Table, address: &str) -> Option<(String, u32)> {
    runs.runs
        .values()
        .find(|record| record.terminal.as_deref() == Some(address) && !record.state.is_terminal())
        .map(|record| (record.run_id.clone(), record.attempt))
}

/// The role recorded on a run, read at the boundary where an operation names a
/// run (foreign release, reporting for an attempt). Refused, not defaulted,
/// when the record's spelling is not one of the four.
pub fn recorded_role(record: &Run) -> Result<Role, RpcError> {
    Role::parse(&record.role)
}

pub fn resolve_work_role(stated: Option<WorkRole>, suggestion: Option<WorkRole>) -> WorkRole {
    stated.or(suggestion).unwrap_or(WorkRole::Worker)
}

/// Write the stated work role and resolved permission tier on a record that
/// has only just been admitted: in `Admitted` with no history yet, the same
/// window child 2's admission policy uses. A `:ROLE:` hint in the change's
/// tasks.org never reaches this function, so it cannot grant anything.
pub fn apply_admission_role(record: &mut Run, work_role: WorkRole, permission: Role) -> Result<(), RpcError> {
    if record.state != State::Admitted || !record.history.is_empty() {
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
    matches!(field, "needs_human" | "NeedsHuman" | "panel" | "survival" | "reclaim_policy" | "lease" | "run.delegate")
        || field.starts_with("lease.")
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

#[cfg(test)]
mod tests;
