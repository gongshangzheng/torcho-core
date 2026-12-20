//! Fail-closed parking: when the exit fact is unknown, the run parks in
//! ~NeedsAuthority~ naming the cause it read, keeps its lease, and stops
//! contributing to reclaim. Nothing here writes to a terminal record.

use crate::orchestration::provisioning;
use crate::orchestration::run::transition::Observed;
use crate::orchestration::run::verdict::TerminalObservation;
use crate::orchestration::run::{Event, ParkKind, Run, Table};
use crate::orchestration::types::WaitReason;
use crate::orchestration::workspace::PreflightItem;
use crate::rpc::RpcError;
use crate::terminals::Terminal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub const RELEASE_CONDITION: &str = "a torcho decide decision with a non-empty reason and its basis";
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

const AUTHORITY_WAIT_MARKER: &str = "waitReason=needs_authority";

/// Typed waiting payload aligned with the 2d3a35f `Node.Waiting.waitReason`
/// contract (`"needs_authority"`, never `"needs_human"`).
#[derive(Serialize, Deserialize, JsonSchema, Clone, Debug, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AuthorityWait {
    #[serde(rename = "waitReason")]
    pub wait_reason: WaitReason,
    pub error_kind: String,
    pub detail: String,
    pub release_condition: String,
}

/// Maps provisioning, preflight, and output-cleanup refusal kinds that require
/// privileged administrator or authorization-owner intervention to
/// `WaitReason::NeedsAuthority`. Returns `None` for ordinary operational errors.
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

/// Builds an [`AuthorityWait`] when `err` requires privileged approval.
pub fn classify_authority_wait(stage: &str, err: &RpcError) -> Option<AuthorityWait> {
    let wait_reason = authority_wait_reason_for_error(&err.kind)?;
    Some(AuthorityWait {
        wait_reason,
        error_kind: err.kind.clone(),
        detail: format!("{AUTHORITY_WAIT_MARKER}: {stage} refused ({}): {}", err.kind, err.message),
        release_condition: AUTHORITY_RELEASE_CONDITION.into(),
    })
}

/// Parks a run for privileged authority approval, recording
/// `waitReason=needs_authority` in the park detail and release condition.
/// Returns `precondition_unmet` without mutating `table` when `err` does not
/// require authority intervention.
pub fn park_for_authority(
    table: &mut Table,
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
            "park ordinary refusals as Blocked instead of needs_authority",
        )
    })?;
    let observed = Observed {
        park_kind: Some(ParkKind::NeedsAuthority),
        park_cause: Some(ParkCause::Other),
        park_detail: wait.detail.clone(),
        park_release: wait.release_condition.clone(),
        now_ms,
        ..Observed::default()
    };
    let parked = crate::orchestration::run::transition::apply(table, run_id, attempt, Event::Park, &observed)?;
    Ok((parked, wait))
}

/// Reads the contract `WaitReason` from a parked run when it is waiting for
/// privileged authority approval (`waitReason=needs_authority`).
pub fn park_wait_reason(record: &Run) -> Option<WaitReason> {
    let park = record.park_reason.as_ref()?;
    park.detail.contains(AUTHORITY_WAIT_MARKER).then_some(WaitReason::NeedsAuthority)
}

pub use crate::orchestration::run::ParkCause;

/// Read the parking cause for a run, if one stands. ~line_connected~ is the
/// machine line's state as reported for the run's machine: ~Some(false)~ means
/// the line is down and the mirror cannot be refreshed, so even a complete-
/// looking mirror record proves nothing.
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

/// The diagnostic a park carries: the cause, the address it was read from, and
/// the fields behind it.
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

/// Park the run for its observed cause, through the one transition table. A run
/// with no observable cause is refused and left unchanged.
pub fn park_run(
    table: &mut Table,
    run_id: &str,
    attempt: u32,
    terminal: Option<&Terminal>,
    line_connected: Option<bool>,
    now_ms: u64,
) -> Result<Run, RpcError> {
    let current = table
        .get(run_id, attempt)
        .cloned()
        .ok_or_else(|| crate::orchestration::run::transition::not_found(run_id, attempt))?;
    let cause = park_cause(&current, terminal, line_connected).ok_or_else(|| {
        RpcError::new(
            "precondition_unmet",
            format!("run {run_id} has no observable parking cause"),
            "an exit fact, or one of the three fail-closed causes, must be observed before parking",
        )
    })?;
    let observed = Observed {
        park_kind: Some(ParkKind::NeedsAuthority),
        park_cause: Some(cause),
        park_detail: diagnostic(&current, cause, terminal.map(|t| t.address.as_str())),
        park_release: RELEASE_CONDITION.into(),
        now_ms,
        ..Observed::default()
    };
    crate::orchestration::run::transition::apply(table, run_id, attempt, Event::Park, &observed)
}

/// The unknown-exit cause a parked record carries, read from the typed field.
/// A ~NeedsAuthority~ record whose cause is the serde default is a schema state
/// this code refuses rather than interprets: it cannot tell why no cause was
/// recorded, so it says so instead of guessing.
pub fn unknown_exit_cause(record: &Run) -> Result<Option<ParkCause>, RpcError> {
    if record.state != crate::orchestration::run::State::NeedsAuthority {
        return Ok(None);
    }
    let park = record.park_reason.as_ref().ok_or_else(|| {
        RpcError::new(
            "precondition_unmet",
            format!("run {} is parked with no park reason", record.run_id),
            "inspect the record; a parked run names its cause",
        )
    })?;
    if park.kind != ParkKind::NeedsAuthority {
        return Ok(None);
    }
    match park.cause {
        ParkCause::Unspecified => Err(RpcError::new(
            "precondition_unmet",
            format!("run {} is parked in NeedsAuthority with no typed cause", record.run_id),
            "inspect the record; a park reason written before the cause field existed cannot be interpreted",
        )),
        cause if cause.is_unknown_exit() => Ok(Some(cause)),
        _ => Ok(None),
    }
}

/// Whether the run is parked for an unknown exit fact. Such a run contributes
/// nothing to reclaim.
pub fn parked_for_unknown_exit(record: &Run) -> Result<bool, RpcError> {
    Ok(unknown_exit_cause(record)?.is_some())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestration::run::State;
    use crate::orchestration::run::sample_record;
    use crate::terminals::{NewTerminal, Registry};
    use std::collections::BTreeMap;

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

    fn parked_table(record: Run) -> Table {
        let mut table = Table::default();
        table.runs.insert((record.run_id.clone(), record.attempt), record);
        table
    }

    fn held_lease() -> (crate::orchestration::leases::Table, String) {
        let mut leases = crate::orchestration::leases::Table::default();
        let record = crate::orchestration::types::LeaseRecord {
            lease_id: "0123456789abcdef01234567".into(),
            generation: 1,
            capability_digest: "00".repeat(32),
            workspace_id: "0123456789abcdef01234568".into(),
            path: "/w".into(),
            terminal: "t7".into(),
            pid: 42,
            started_ms: 1000,
            mode: crate::orchestration::types::LeaseMode::Write,
            created_ms: 1000,
            expires_ms: 2000,
            verification: crate::orchestration::types::Verification::Active,
            blocked: None,
        };
        let id = record.lease_id.clone();
        leases.leases = BTreeMap::from([(id.clone(), record)]);
        (leases, id)
    }

    #[test]
    fn holder_lost_parks_and_blocks_reclaim() {
        let (reg, id) = kept_terminal("holder_lost");
        let terminal = &reg.terminals[&id];
        assert_eq!(terminal.reason.as_deref(), Some("holder_lost"));
        assert!(terminal.exit_code.is_none() && terminal.signal.is_none(), "no exit fact stands");
        assert!(terminal.pid.is_none() && terminal.is_live(), "kept and live-looking, with its program lost");

        let mut record = sample_record(State::Executing);
        record.terminal = Some(terminal.address.clone());
        record.lease_id = Some("0123456789abcdef01234567".into());
        let (leases_before, lease_id) = held_lease();
        let leases_snapshot = serde_json::to_vec(&leases_before.snapshot()).expect("serializes");
        let leases = leases_before;
        let mut table = parked_table(record);

        let parked =
            park_run(&mut table, "0123456789abcdef01234567", 1, Some(terminal), None, 3000).expect("holder_lost parks");
        assert_eq!(parked.state, State::NeedsAuthority);
        assert_eq!(parked.parked_from, Some(State::Executing));
        let park = parked.park_reason.as_ref().expect("the park is named");
        assert_eq!(park.kind, ParkKind::NeedsAuthority);
        assert_eq!(park.cause, ParkCause::HolderLost, "the cause is a value, not prose");
        assert!(park.detail.contains("holder_lost"), "names the reason: {}", park.detail);
        assert!(
            park.detail.contains("exit_code") && park.detail.contains("signal"),
            "names the fields: {}",
            park.detail
        );
        assert!(park.detail.contains(&terminal.address), "names the terminal: {}", park.detail);
        assert!(park.release_condition.contains("decide"), "names the release: {}", park.release_condition);
        assert_eq!(parked_for_unknown_exit(&parked), Ok(true));
        assert_eq!(unknown_exit_cause(&parked), Ok(Some(ParkCause::HolderLost)));

        assert_eq!(
            serde_json::to_vec(&leases.snapshot()).expect("serializes"),
            leases_snapshot,
            "the lease is untouched: still {}",
            leases.leases[&lease_id].lease_id
        );

        let observed =
            Observed { exit_observed: true, precondition_satisfied: true, now_ms: 4000, ..Observed::default() };
        let err = crate::orchestration::run::transition::apply(
            &mut table,
            "0123456789abcdef01234567",
            1,
            Event::Settle,
            &observed,
        )
        .expect_err("no automatic event advances a parked run");
        assert_eq!(err.kind, crate::orchestration::run::transition::KIND_ILLEGAL);
        let resumed = crate::orchestration::run::transition::apply(
            &mut table,
            "0123456789abcdef01234567",
            1,
            Event::Resume,
            &observed,
        )
        .expect_err("resume cannot touch NeedsAuthority");
        assert_eq!(resumed.kind, crate::orchestration::run::transition::KIND_ILLEGAL);
        assert_eq!(table.get("0123456789abcdef01234567", 1).expect("still parked").state, State::NeedsAuthority);
    }

    #[test]
    fn stopped_by_restart_parks() {
        let (reg, id) = kept_terminal("stopped_by_restart");
        let terminal = &reg.terminals[&id];
        assert_eq!(terminal.reason.as_deref(), Some("stopped_by_restart"));
        assert!(terminal.exit_code.is_none() && terminal.signal.is_none());
        let mut record = sample_record(State::Executing);
        record.terminal = Some(terminal.address.clone());
        let mut table = parked_table(record);
        let parked = park_run(&mut table, "0123456789abcdef01234567", 1, Some(terminal), None, 3000)
            .expect("an unadopted terminal parks");
        assert_eq!(parked.state, State::NeedsAuthority);
        let park = parked.park_reason.as_ref().expect("named");
        assert!(park.detail.contains("stopped_by_restart"), "names the restart: {}", park.detail);
        assert!(
            park.detail.contains("exit_code") && park.detail.contains("signal"),
            "names the fields: {}",
            park.detail
        );
    }

    #[test]
    fn absent_terminal_parks() {
        let mut table = parked_table(sample_record(State::Executing));
        let parked =
            park_run(&mut table, "0123456789abcdef01234567", 1, None, None, 3000).expect("nothing to adopt parks");
        assert_eq!(parked.state, State::NeedsAuthority);
        let park = parked.park_reason.as_ref().expect("named");
        assert!(park.detail.contains("absent from the registry"), "names the absence: {}", park.detail);
        assert!(park.detail.contains("t7"), "names the address: {}", park.detail);
        assert_eq!(parked_for_unknown_exit(&parked), Ok(true));
        assert_eq!(unknown_exit_cause(&parked), Ok(Some(ParkCause::NoTerminalToAdopt)));
    }

    #[test]
    fn disconnected_line_parks_even_over_a_complete_mirror() {
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("creates");
        {
            let t = reg.terminals.get_mut(&id).expect("record");
            t.pid = Some(42);
            t.program_started_ms = Some(1500);
        }
        reg.finish(id, Some(0), None, "exited", 2500);
        assert_eq!(reg.terminals[&id].exit_code, Some(0), "the stale mirror looks finished");
        let mut record = sample_record(State::Executing);
        record.terminal = Some(reg.terminals[&id].address.clone());
        record.machine = Some("laptop".into());
        let mut table = parked_table(record);
        let parked = park_run(&mut table, "0123456789abcdef01234567", 1, Some(&reg.terminals[&id]), Some(false), 3000)
            .expect("a down line parks");
        assert_eq!(parked.state, State::NeedsAuthority);
        let park = parked.park_reason.as_ref().expect("named");
        assert!(park.detail.contains("laptop"), "names the machine: {}", park.detail);
        assert!(park.detail.contains("not connected"), "names the line: {}", park.detail);
        assert!(park.detail.contains("mirror"), "names why the record proves nothing: {}", park.detail);
        assert_eq!(parked.last_exit.code, None, "the stale mirror's exit is not adopted");
    }

    #[test]
    fn a_park_reason_without_a_cause_is_refused_at_load() {
        // A record written before the typed cause field existed is not a
        // current record: it fails to parse instead of defaulting the cause.
        let legacy = r#"{"kind":"needs_human","detail":"holder_lost: terminal t7 has reason holder_lost","release_condition":"a decide"}"#;
        assert!(serde_json::from_str::<crate::orchestration::run::ParkReason>(legacy).is_err());
        let mut record = sample_record(State::NeedsAuthority);
        record.park_reason = Some(crate::orchestration::run::ParkReason {
            kind: ParkKind::NeedsAuthority,
            cause: ParkCause::Unspecified,
            detail: "observed".into(),
            release_condition: "a decide".into(),
        });
        let err = unknown_exit_cause(&record).expect_err("an unspecified cause is refused, not interpreted");
        assert!(err.message.contains("no typed cause"), "{}", err.message);
        assert!(parked_for_unknown_exit(&record).is_err());
    }

    #[test]
    fn a_proven_exit_needs_no_park() {
        let mut reg = Registry::default();
        let id = reg
            .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
            .expect("creates");
        reg.finish(id, Some(0), None, "exited", 2500);
        let mut record = sample_record(State::Executing);
        record.terminal = Some(reg.terminals[&id].address.clone());
        let mut table = parked_table(record);
        let err = park_run(&mut table, "0123456789abcdef01234567", 1, Some(&reg.terminals[&id]), None, 3000)
            .expect_err("a proven exit is not a parking cause");
        assert_eq!(err.kind, "precondition_unmet");
        assert_eq!(table.get("0123456789abcdef01234567", 1).expect("unchanged").state, State::Executing);
    }
}
