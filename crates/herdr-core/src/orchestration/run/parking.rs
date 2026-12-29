//! Fail-closed `NodeState::Waiting` helpers over `core_sm::NodeWaitInfo`.
//! Legacy `ParkKind` is retired; `needs_authority` and unknown-exit waits both
//! enter `NodeState::Waiting` with a typed `wait_cause`, `wait_owner`, and
//! `resume_state`; a wake wait without a named adjudicator is refused.

use crate::orchestration::core_sm::ResumeState;
use crate::orchestration::core_sm::{NodeEvent, NodeState, NodeWaitInfo};
use crate::orchestration::core_store::CoreStore;
use crate::orchestration::provisioning;
pub use crate::orchestration::run::ParkCause;
use crate::orchestration::run::Run;
use crate::orchestration::run::transition::Observed;
use crate::orchestration::run::verdict::TerminalObservation;
use crate::orchestration::types::{RecoveryOwner, WaitOwner, WaitReason};
use crate::orchestration::workspace::PreflightItem;
use crate::rpc::RpcError;
use crate::terminals::Terminal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const RELEASE_CONDITION: &str = "a torcho decision answer --node <node> --slug <slug> decision";
pub const AUTHORITY_RELEASE_CONDITION: &str =
    "a valid authority approval (waitReason = needs_authority) with a non-empty reason and basis";

pub const KIND_AUTHORITY_REQUIRED: &str = "authority_required";
pub const KIND_DISCARD_AUTH_REQUIRED: &str = "discard_authorization_required";
pub const KIND_DISCARD_AUTH_EXPIRED: &str = "discard_authorization_expired";
pub const KIND_DISCARD_AUTH_REVOKED: &str = "discard_authorization_revoked";
pub const KIND_DISCARD_AUTH_INVALID: &str = "discard_authorization_invalid";
pub const KIND_RETENTION_POLICY_REQUIRED: &str = "retention_policy_required";
pub const KIND_EVIDENCE_REFERENCED: &str = "evidence_referenced";
pub const KIND_ARTIFACT_REFERENCED: &str = "artifact_referenced";

const AUTHORITY_WAIT_MARKER: &str = "needs_authority";

#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AuthorityWait {
    #[serde(rename = "waitReason")]
    pub wait_reason: WaitReason,
    pub error_kind: String,
    pub detail: String,
    pub release_condition: String,
}

pub fn authority_wait_reason_for_error(error_kind: &str) -> Option<WaitReason> {
    match error_kind {
        provisioning::KIND_PATH_ESCAPE
        | provisioning::KIND_FORBIDDEN_PRESENT
        | provisioning::KIND_PER_TASK_CONFLICT
        | provisioning::KIND_PER_TASK_UNPROTECTED
        | provisioning::KIND_COPY_CONFLICT
        | provisioning::KIND_SHARED_LINK_CONFLICT
        | provisioning::KIND_LOCKFILE_DRIFT
        | provisioning::KIND_DEPS_WRITEBACK
        | PreflightItem::KIND_UNDECLARED_IGNORED
        | PreflightItem::KIND_MANAGED_LINK_INVALID
        | PreflightItem::KIND_RECOVERY_REQUIRED
        | KIND_AUTHORITY_REQUIRED
        | KIND_DISCARD_AUTH_REQUIRED
        | KIND_DISCARD_AUTH_EXPIRED
        | KIND_DISCARD_AUTH_REVOKED
        | KIND_DISCARD_AUTH_INVALID
        | KIND_RETENTION_POLICY_REQUIRED
        | KIND_EVIDENCE_REFERENCED
        | KIND_ARTIFACT_REFERENCED
        | "link_capability_unsupported" => Some(WaitReason::NeedsAuthority),
        _ => None,
    }
}

pub fn classify_authority_wait(stage: &str, err: &RpcError) -> Option<AuthorityWait> {
    let wait_reason = authority_wait_reason_for_error(&err.kind)?;
    Some(AuthorityWait {
        wait_reason,
        error_kind: err.kind.clone(),
        detail: format!("waitReason={AUTHORITY_WAIT_MARKER}: {stage} refused ({}): {}", err.kind, err.message),
        release_condition: AUTHORITY_RELEASE_CONDITION.into(),
    })
}

pub fn park_for_authority(
    store: &mut CoreStore,
    run_id: &str,
    attempt: u32,
    stage: &str,
    err: &RpcError,
    now_ms: u64,
) -> Result<(Run, AuthorityWait), RpcError> {
    let wait = classify_authority_wait(stage, err).ok_or_else(|| {
        RpcError::new(
            "precondition_unmet",
            format!("error kind {:?} at {stage} does not require needs_authority approval", err.kind),
            "handle ordinary refusals without requesting needs_authority",
        )
    })?;
    let current = store
        .get(run_id, attempt)
        .cloned()
        .ok_or_else(|| crate::orchestration::run::transition::not_found(run_id, attempt))?;
    let wait_info = NodeWaitInfo {
        wait_cause: WaitReason::NeedsAuthority,
        wait_detail: wait.detail.clone(),
        wait_owner: store.wait_owner_for_parent(&current),
        release_event: "signal_ready".into(),
        return_point: stage.into(),
        resume_state: ResumeState::Active,
        needs_you_id: None,
    };
    let observed = Observed::with_wait(now_ms, wait_info, ParkCause::Other);
    let waiting = crate::orchestration::run::transition::apply(store, run_id, attempt, NodeEvent::Block, &observed)?;
    Ok((waiting, wait))
}

pub fn park_wait_reason(store: &CoreStore, record: &Run) -> Option<WaitReason> {
    let wait = store.run_wait(record)?;
    (wait.wait_cause == WaitReason::NeedsAuthority).then_some(WaitReason::NeedsAuthority)
}

pub fn park_cause(record: &Run, terminal: Option<&Terminal>, line_connected: Option<bool>) -> Option<ParkCause> {
    if record.machine.is_some() && line_connected == Some(false) {
        return Some(ParkCause::LineDisconnected);
    }
    let address = record.terminal.as_deref()?;
    let Some(terminal) = terminal.filter(|t| t.address == address) else {
        return Some(ParkCause::NoTerminalToAdopt);
    };
    let observed = TerminalObservation::from_terminal(terminal);
    if observed.exit_code.is_none() && observed.signal.is_none() {
        return match observed.reason.as_deref() {
            Some("holder_lost") => Some(ParkCause::HolderLost),
            Some("stopped_by_restart") => Some(ParkCause::StoppedByRestart),
            _ => None,
        };
    }
    None
}

pub fn diagnostic(record: &Run, cause: ParkCause, observed_address: Option<&str>) -> String {
    let address = observed_address.or(record.terminal.as_deref()).unwrap_or("(no terminal)");
    match cause {
        ParkCause::HolderLost => {
            format!("{}: terminal {address} has reason holder_lost with no exit_code and no signal", cause.name())
        }
        ParkCause::OrphanedObserved => {
            format!("{}: terminal {address} exited after its parent finished", cause.name())
        }
        ParkCause::Other | ParkCause::Unspecified => {
            format!("{}: terminal {address} has no observed exit fact", cause.name())
        }
        ParkCause::StoppedByRestart => {
            format!(
                "{}: terminal {address} has reason stopped_by_restart with no exit_code and no signal",
                cause.name()
            )
        }
        ParkCause::NoTerminalToAdopt => {
            format!("{}: terminal {address} is absent from the registry and nothing can be adopted", cause.name())
        }
        ParkCause::LineDisconnected => {
            format!(
                "{}: machine {} line is not connected, so the mirror for {address} cannot be refreshed",
                cause.name(),
                record.machine.as_deref().unwrap_or_default()
            )
        }
    }
}

pub fn park_run(
    store: &mut CoreStore,
    run_id: &str,
    attempt: u32,
    terminal: Option<&Terminal>,
    line_connected: Option<bool>,
    now_ms: u64,
) -> Result<Run, RpcError> {
    let current = store
        .get(run_id, attempt)
        .cloned()
        .ok_or_else(|| crate::orchestration::run::transition::not_found(run_id, attempt))?;
    let cause = park_cause(&current, terminal, line_connected).ok_or_else(|| {
        RpcError::new(
            "precondition_unmet",
            format!("execution {run_id} has no observable waiting cause"),
            "an exit fact, or one of the fail-closed causes, must be observed before waiting",
        )
    })?;
    let (wait_cause, wait_owner, release_event) = match cause {
        ParkCause::OrphanedObserved => (
            WaitReason::OrphanedObserved,
            WaitOwner::RecoveryOwner(if current.parent_terminal.is_some() {
                RecoveryOwner::Parent
            } else {
                RecoveryOwner::Authority
            }),
            "cancel",
        ),
        _ => (WaitReason::NeedsAuthority, store.wait_owner_for_parent(&current), "signal_ready"),
    };
    let wait_info = NodeWaitInfo {
        wait_cause,
        wait_detail: diagnostic(&current, cause, terminal.map(|t| t.address.as_str())),
        wait_owner,
        release_event: release_event.into(),
        return_point: "execute".into(),
        resume_state: ResumeState::Active,
        needs_you_id: None,
    };
    let observed = Observed::with_wait(now_ms, wait_info, cause);
    crate::orchestration::run::transition::apply(store, run_id, attempt, NodeEvent::Block, &observed)
}

pub fn unknown_exit_cause(store: &CoreStore, record: &Run) -> Result<Option<ParkCause>, RpcError> {
    if store.run_state(record) != NodeState::Waiting {
        return Ok(None);
    }
    let Some(cause) = store.run_park_cause(record) else {
        return Ok(None);
    };
    match cause {
        ParkCause::Unspecified => Err(RpcError::new(
            "precondition_unmet",
            format!("execution {} is waiting without a typed cause", record.run_id),
            "inspect core-state.json; an unspecified cause cannot be interpreted",
        )),
        cause if cause.is_unknown_exit() => Ok(Some(cause)),
        _ => Ok(None),
    }
}

pub fn parked_for_unknown_exit(store: &CoreStore, record: &Run) -> Result<bool, RpcError> {
    Ok(unknown_exit_cause(store, record)?.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::sample_record;
    use crate::terminals::{NewTerminal, Registry};

    fn kept_terminal(reason: &str) -> (Registry, u32) {
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), keep: true, ..Default::default() }, 1000)
            .expect("terminal creates");
        {
            let t = reg.terminals.get_mut(&id).expect("record");
            t.pid = Some(42);
            t.program_started_ms = Some(1500);
        }
        reg.finish(id, None, None, reason, 2000);
        (reg, id)
    }

    fn table_with(record: Run) -> CoreStore {
        let mut table = CoreStore::empty();
        crate::orchestration::run::test_add_run(&mut table, record, NodeState::Active);
        table
    }

    #[test]
    fn holder_lost_waits_with_typed_cause() {
        let (reg, id) = kept_terminal("holder_lost");
        let terminal = &reg.terminals[&id];
        let mut record = sample_record(NodeState::Active);
        record.terminal = Some(terminal.address.clone());
        let mut table = table_with(record);

        let waiting =
            park_run(&mut table, "0123456789abcdef01234567", 1, Some(terminal), None, 3000).expect("holder_lost waits");
        assert_eq!(table.run_state(&waiting), NodeState::Waiting);
        assert_eq!(table.run_park_cause(&waiting), Some(ParkCause::HolderLost));
        let wait = table.run_wait(&waiting).expect("wait");
        assert_eq!(wait.wait_cause, WaitReason::NeedsAuthority);
        assert_eq!(wait.wait_owner, WaitOwner::Human("owner".into()));
        assert_eq!(wait.return_point, "execute");
        assert_eq!(wait.resume_state, ResumeState::Active);
        assert!(wait.wait_detail.contains("holder_lost"), "{}", wait.wait_detail);
        assert_eq!(parked_for_unknown_exit(&table, &waiting), Ok(true));
        assert_eq!(unknown_exit_cause(&table, &waiting), Ok(Some(ParkCause::HolderLost)));

        let err = crate::orchestration::run::transition::apply(
            &mut table,
            "0123456789abcdef01234567",
            1,
            NodeEvent::NormalTurnEnd,
            &Observed { now_ms: 4000, ..Default::default() },
        )
        .expect_err("waiting cannot NormalTurnEnd");
        assert_eq!(err.kind, crate::orchestration::run::transition::KIND_ILLEGAL);
    }

    #[test]
    fn absent_terminal_and_disconnected_line_wait() {
        let mut table = table_with(sample_record(NodeState::Active));
        let waiting =
            park_run(&mut table, "0123456789abcdef01234567", 1, None, None, 3000).expect("absent terminal waits");
        assert_eq!(table.run_state(&waiting), NodeState::Waiting);
        assert_eq!(unknown_exit_cause(&table, &waiting), Ok(Some(ParkCause::NoTerminalToAdopt)));

        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("creates");
        reg.finish(id, Some(0), None, "exited", 2500);
        let mut remote = sample_record(NodeState::Active);
        remote.terminal = Some(reg.terminals[&id].address.clone());
        remote.machine = Some("laptop".into());
        let mut rtable = table_with(remote);
        let rwaiting =
            park_run(&mut rtable, "0123456789abcdef01234567", 1, Some(&reg.terminals[&id]), Some(false), 3000)
                .expect("down line waits");
        assert_eq!(rtable.run_park_cause(&rwaiting), Some(ParkCause::LineDisconnected));
    }

    #[test]
    fn a_proven_exit_needs_no_wait() {
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("creates");
        reg.finish(id, Some(0), None, "exited", 2500);
        let mut record = sample_record(NodeState::Active);
        record.terminal = Some(reg.terminals[&id].address.clone());
        let mut table = table_with(record);
        let err = park_run(&mut table, "0123456789abcdef01234567", 1, Some(&reg.terminals[&id]), None, 3000)
            .expect_err("proven exit is not a wait cause");
        assert_eq!(err.kind, "precondition_unmet");
    }
}
