//! Typed CLI diagnostics for `torcho`. Maps RPC and local errors onto a closed
//! registry before rendering either one stderr JSON object (`--json`) or short
//! `error:` / optional `hint:` text lines (plain mode).

use crate::rpc::RpcError;
use serde_json::{Value, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum DiagnosticCode {
    Usage,
    UnknownHarness,
    UnknownInstructionKey,
    NotFound,
    MachineUnknown,
    Unavailable,
    InvalidParams,
    DesktopSpaceUnavailable,
    NeedsTarget,
    NeedsUpdate,
    Config,
    Blocked,
    StatusMismatch,
    Finished,
    AutomationScriptPath,
    Cancelled,
    BareRepository,
    GitFailed,
    BatchRefused,
    StartupReconcilePending,
    ConfigDrift,
    InvalidConfig,
    RoleDenied,
    AttenuationViolation,
    PermissionDenied,
    Denied,
    NeedsAuthority,
    Conflict,
    InvalidTransition,
    IdempotencyConflict,
    ForkUnsupported,
    HandoffModeUnsupported,
    HandoffDeliveryFailed,
    HandoffDeliveryUnconfirmed,
    InvalidRoleProfile,
    RoleSkillNotFound,
    RecoveryRequired,
    InvalidBoard,
    InvalidBinding,
    InvalidMemberName,
    InvalidMember,
    InvalidMessage,
    MemberKilled,
    MemberNotFound,
    HistoricalReadDenied,
    RevisionConflict,
    GroupArchived,
    Unresolved,
    InternalError,
}

impl DiagnosticCode {
    #[cfg(test)]
    pub(super) const ALL: &[Self] = &[
        Self::Usage,
        Self::UnknownHarness,
        Self::UnknownInstructionKey,
        Self::NotFound,
        Self::MachineUnknown,
        Self::Unavailable,
        Self::InvalidParams,
        Self::DesktopSpaceUnavailable,
        Self::NeedsTarget,
        Self::NeedsUpdate,
        Self::Config,
        Self::Blocked,
        Self::StatusMismatch,
        Self::Finished,
        Self::AutomationScriptPath,
        Self::Cancelled,
        Self::BareRepository,
        Self::GitFailed,
        Self::BatchRefused,
        Self::StartupReconcilePending,
        Self::ConfigDrift,
        Self::InvalidConfig,
        Self::RoleDenied,
        Self::AttenuationViolation,
        Self::PermissionDenied,
        Self::Denied,
        Self::NeedsAuthority,
        Self::Conflict,
        Self::InvalidTransition,
        Self::IdempotencyConflict,
        Self::ForkUnsupported,
        Self::HandoffModeUnsupported,
        Self::HandoffDeliveryFailed,
        Self::HandoffDeliveryUnconfirmed,
        Self::InvalidRoleProfile,
        Self::RoleSkillNotFound,
        Self::RecoveryRequired,
        Self::InvalidBoard,
        Self::InvalidBinding,
        Self::InvalidMemberName,
        Self::InvalidMember,
        Self::InvalidMessage,
        Self::MemberKilled,
        Self::MemberNotFound,
        Self::HistoricalReadDenied,
        Self::RevisionConflict,
        Self::GroupArchived,
        Self::Unresolved,
        Self::InternalError,
    ];

    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Usage => "usage",
            Self::UnknownHarness => "unknown_harness",
            Self::UnknownInstructionKey => "unknown_instruction_key",
            Self::NotFound => "not_found",
            Self::MachineUnknown => "machine_unknown",
            Self::Unavailable => "unavailable",
            Self::InvalidParams => "invalid_params",
            Self::DesktopSpaceUnavailable => "desktop_space_unavailable",
            Self::NeedsTarget => "needs_target",
            Self::NeedsUpdate => "needs_update",
            Self::Config => "config",
            Self::Blocked => "blocked",
            Self::StatusMismatch => "status_mismatch",
            Self::Finished => "finished",
            Self::AutomationScriptPath => "automation_script_path",
            Self::Cancelled => "cancelled",
            Self::BareRepository => "bare_repository",
            Self::GitFailed => "git_failed",
            Self::BatchRefused => "batch_refused",
            Self::StartupReconcilePending => "startup_reconcile_pending",
            Self::ConfigDrift => "config_drift",
            Self::InvalidConfig => "invalid_config",
            Self::RoleDenied => "role_denied",
            Self::AttenuationViolation => "attenuation_violation",
            Self::PermissionDenied => "permission_denied",
            Self::Denied => "denied",
            Self::NeedsAuthority => "needs_authority",
            Self::Conflict => "conflict",
            Self::InvalidTransition => "invalid_transition",
            Self::IdempotencyConflict => "idempotency_conflict",
            Self::ForkUnsupported => "fork_unsupported",
            Self::HandoffModeUnsupported => "handoff_mode_unsupported",
            Self::HandoffDeliveryFailed => "handoff_delivery_failed",
            Self::HandoffDeliveryUnconfirmed => "handoff_delivery_unconfirmed",
            Self::InvalidRoleProfile => "invalid_role_profile",
            Self::RoleSkillNotFound => "role_skill_not_found",
            Self::RecoveryRequired => "recovery_required",
            Self::InvalidBoard => "invalid_board",
            Self::InvalidBinding => "invalid_binding",
            Self::InvalidMemberName => "invalid_member_name",
            Self::InvalidMember => "invalid_member",
            Self::InvalidMessage => "invalid_message",
            Self::MemberKilled => "member_killed",
            Self::MemberNotFound => "member_not_found",
            Self::HistoricalReadDenied => "historical_read_denied",
            Self::RevisionConflict => "revision_conflict",
            Self::GroupArchived => "group_archived",
            Self::Unresolved => "unresolved",
            Self::InternalError => "internal_error",
        }
    }

    pub(super) fn from_rpc_kind(kind: &str) -> Self {
        match kind {
            "usage" => Self::Usage,
            "unknown_harness" => Self::UnknownHarness,
            "unknown_instruction_key" => Self::UnknownInstructionKey,
            "not_found" => Self::NotFound,
            "machine_unknown" => Self::MachineUnknown,
            "unavailable" | "runtime_unavailable" => Self::Unavailable,
            "invalid_params" => Self::InvalidParams,
            "desktop_space_unavailable" => Self::DesktopSpaceUnavailable,
            "needs_target" => Self::NeedsTarget,
            "needs_update" => Self::NeedsUpdate,
            "config" => Self::Config,
            "blocked" => Self::Blocked,
            "status_mismatch" => Self::StatusMismatch,
            "finished" => Self::Finished,
            "automation_script_path" => Self::AutomationScriptPath,
            "cancelled" => Self::Cancelled,
            "bare_repository" => Self::BareRepository,
            "git_failed" => Self::GitFailed,
            "batch_refused" => Self::BatchRefused,
            "startup_reconcile_pending" => Self::StartupReconcilePending,
            "config_drift" => Self::ConfigDrift,
            "invalid_config" => Self::InvalidConfig,
            "role_denied" => Self::RoleDenied,
            "attenuation_violation" => Self::AttenuationViolation,
            "permission_denied" => Self::PermissionDenied,
            "denied" => Self::Denied,
            "needs_authority" => Self::NeedsAuthority,
            "conflict" => Self::Conflict,
            "invalid_transition" => Self::InvalidTransition,
            "idempotency_conflict" => Self::IdempotencyConflict,
            "fork_unsupported" => Self::ForkUnsupported,
            "handoff_mode_unsupported" => Self::HandoffModeUnsupported,
            "handoff_delivery_failed" => Self::HandoffDeliveryFailed,
            "handoff_delivery_unconfirmed" => Self::HandoffDeliveryUnconfirmed,
            "invalid_role_profile" => Self::InvalidRoleProfile,
            "role_skill_not_found" => Self::RoleSkillNotFound,
            "recovery_required" => Self::RecoveryRequired,
            "invalid_board" => Self::InvalidBoard,
            "invalid_binding" => Self::InvalidBinding,
            "invalid_member_name" => Self::InvalidMemberName,
            "invalid_member" => Self::InvalidMember,
            "invalid_message" => Self::InvalidMessage,
            "member_killed" => Self::MemberKilled,
            "member_not_found" => Self::MemberNotFound,
            "historical_read_denied" => Self::HistoricalReadDenied,
            "revision_conflict" => Self::RevisionConflict,
            "group_archived" => Self::GroupArchived,
            "unresolved" => Self::Unresolved,
            "internal" | "internal_error" | _ => Self::InternalError,
        }
    }

    pub(super) const fn exit_code(self) -> i32 {
        match self {
            Self::Usage | Self::UnknownHarness => 2,
            Self::NotFound => 3,
            Self::MachineUnknown => 4,
            Self::Unavailable => 5,
            Self::InvalidParams => 6,
            Self::NeedsTarget => 7,
            Self::Config => 8,
            Self::Blocked => 9,
            Self::StatusMismatch => 10,
            Self::Finished => 11,
            Self::AutomationScriptPath => 15,
            Self::Cancelled => 130,
            Self::BareRepository
            | Self::DesktopSpaceUnavailable
            | Self::GitFailed
            | Self::BatchRefused
            | Self::StartupReconcilePending
            | Self::ConfigDrift
            | Self::InvalidConfig
            | Self::RoleDenied
            | Self::AttenuationViolation
            | Self::PermissionDenied
            | Self::Denied
            | Self::NeedsAuthority
            | Self::Conflict
            | Self::InvalidTransition
            | Self::IdempotencyConflict
            | Self::ForkUnsupported
            | Self::HandoffModeUnsupported
            | Self::HandoffDeliveryFailed
            | Self::HandoffDeliveryUnconfirmed
            | Self::InvalidRoleProfile
            | Self::RoleSkillNotFound
            | Self::RecoveryRequired
            | Self::InvalidBoard
            | Self::InvalidBinding
            | Self::InvalidMemberName
            | Self::InvalidMember
            | Self::InvalidMessage
            | Self::MemberKilled
            | Self::MemberNotFound
            | Self::HistoricalReadDenied
            | Self::RevisionConflict
            | Self::GroupArchived
            | Self::NeedsUpdate
            | Self::Unresolved
            | Self::UnknownInstructionKey
            | Self::InternalError => 1,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CliDiagnostic {
    pub(super) code: DiagnosticCode,
    pub(super) message: String,
    pub(super) field: Option<String>,
    pub(super) hint: String,
}

impl CliDiagnostic {
    pub(super) fn from_rpc(err: &RpcError) -> Self {
        let code = DiagnosticCode::from_rpc_kind(&err.kind);
        let field = (code == DiagnosticCode::UnknownHarness).then(|| "harness".to_string());
        Self { code, message: one_line(&err.message), field, hint: one_line(&err.hint) }
    }

    pub(super) fn error_object(&self) -> Value {
        let mut obj = json!({
            "kind": self.code.as_str(),
            "message": self.message,
            "hint": self.hint,
        });
        if let Some(field) = &self.field {
            obj["field"] = json!(field);
        }
        obj
    }

    pub(super) fn render_stderr(&self, json: bool) -> String {
        if json {
            return json!({ "error": self.error_object() }).to_string();
        }
        if self.hint.is_empty() {
            format!("error: {}", self.message)
        } else {
            format!("error: {}\nhint: {}", self.message, self.hint)
        }
    }

    pub(super) fn render_dispatch_refusal(&self, request_id: Option<&str>, json: bool) -> String {
        if !json {
            return self.render_stderr(false);
        }
        let mut body = json!({
            "status": "refused",
            "error": self.error_object(),
        });
        if let Some(request_id) = request_id {
            body["request_id"] = json!(request_id);
        }
        body.to_string()
    }
}

fn one_line(raw: &str) -> String {
    raw.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub(super) fn fail(err: &RpcError, json: bool) -> i32 {
    let diag = CliDiagnostic::from_rpc(err);
    if !(diag.code == DiagnosticCode::Cancelled && diag.message.is_empty()) {
        eprintln!("{}", diag.render_stderr(json));
    }
    diag.code.exit_code()
}

pub(super) fn report_dispatch_refusal(error: &RpcError, request_id: Option<&str>, json: bool) {
    let diag = CliDiagnostic::from_rpc(error);
    eprintln!("{}", diag.render_dispatch_refusal(request_id, json));
}
