use super::terminal_io::{NOTICE_UNACKNOWLEDGED, NoticeDelivery, send_notice};
use super::*;
use crate::api::types::{
    SwarmDelivery, SwarmDeliveryReason, SwarmDeliveryStatus, SwarmJoinParams, SwarmMemberResult, SwarmMonitorNudge,
    SwarmMonitorParams, SwarmMonitorResult, SwarmMonitorRevive, SwarmMonitorTurnNudge, SwarmPostParams, SwarmProbeView,
    SwarmRosterParams, SwarmRosterResult, SwarmStateParams, SwarmWaitParams, SwarmWaitResult, SwarmWakeResult,
};
use crate::orchestration::roles::Operation;
use crate::orchestration::run::authority::AuthorityDomain;
use crate::orchestration::swarm::{
    self, JoinInput, MemberState, Message, MonitorPolicy, ObservedStatus, PostInput, RecordedDeliveryStatus,
    StallNudgeInput, WakeTarget,
};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::time::Instant;

use crate::orchestration::persistence::Writer;

fn swarm_writer(core: &crate::runtime::Core) -> Result<Writer, RpcError> {
    core.lock()
        .orchestration
        .swarm_writer()
        .ok_or_else(|| RpcError::new("unavailable", "swarm persistence writer is unavailable", "check `torcho doctor`"))
}

async fn commit(writer: &Writer, version: u64) -> Result<(), RpcError> {
    tokio::time::timeout(Duration::from_secs(10), writer.flush_version(version))
        .await
        .map_err(|_| "persistence timed out".to_string())
        .and_then(|result| result.map_err(|error| error.to_string()))
        .map_err(|error| {
            RpcError::new(
                "unavailable",
                format!("cannot commit swarm snapshot: {error}; the writer may still commit it"),
                "check the disk and board before retrying",
            )
        })
}

fn observe_terminal(st: &crate::runtime::State, info: &crate::api::CoreInfo, address: &str) -> ObservedStatus {
    let Ok(local) = crate::addr::local(address, &info.id, &info.name) else {
        return ObservedStatus::Unknown;
    };
    let Ok(id) = st.reg.resolve(local) else {
        return ObservedStatus::Unknown;
    };
    match st.reg.terminals.get(&id) {
        Some(terminal) if terminal.is_live() => ObservedStatus::Live,
        Some(_) => ObservedStatus::Stopped,
        None => ObservedStatus::Unknown,
    }
}

fn probe_board(
    st: &crate::runtime::State,
    info: &crate::api::CoreInfo,
    board: Option<&swarm::Board>,
) -> (BTreeMap<String, ObservedStatus>, Vec<SwarmProbeView>) {
    let mut map = BTreeMap::new();
    let mut views = Vec::new();
    for member in board.map(|board| board.members.as_slice()).unwrap_or(&[]) {
        let Some(terminal) = member.terminal.as_deref().map(str::trim).filter(|value| !value.is_empty()) else {
            continue;
        };
        let status = observe_terminal(st, info, terminal);
        map.insert(member.name.clone(), status);
        views.push(SwarmProbeView {
            member: member.name.clone(),
            terminal: terminal.to_string(),
            status,
            declared_state: member.state,
        });
    }
    (map, views)
}

struct DeliveryBase<'a> {
    member: &'a str,
    terminal: Option<String>,
    explicit: bool,
}

fn undelivered(base: DeliveryBase<'_>, reason: SwarmDeliveryReason, detail: Option<String>) -> SwarmDelivery {
    SwarmDelivery {
        member: base.member.to_string(),
        status: SwarmDeliveryStatus::Undelivered,
        reason,
        explicit: base.explicit,
        terminal: base.terminal,
        notice: None,
        detail,
    }
}

/// Persist-first wake delivery: the caller has already flushed the message.
/// Each target is observed through the core's terminal registry and sent one
/// notice through the ordinary send path; unreachable explicit targets surface
/// as an undelivered delivery and never lose the message.
async fn deliver_one(
    core: &crate::runtime::Core,
    board_id: &str,
    seq: u64,
    author: &str,
    target: &str,
    explicit: bool,
    allow_stopped: bool,
) -> Result<SwarmDelivery, RpcError> {
    let member = {
        let st = core.lock();
        st.orchestration
            .swarm
            .board(board_id)?
            .and_then(|board| board.members.iter().find(|member| member.name == target).cloned())
    };
    let Some(member) = member else {
        return Ok(SwarmDelivery {
            member: target.to_string(),
            status: SwarmDeliveryStatus::Undelivered,
            reason: SwarmDeliveryReason::MemberNotFound,
            explicit,
            terminal: None,
            notice: None,
            detail: Some(format!("member {target:?} is not registered on board {board_id:?}")),
        });
    };
    let base = DeliveryBase { member: &member.name, terminal: member.terminal.clone(), explicit };
    if member.state == MemberState::Killed {
        return Ok(undelivered(base, SwarmDeliveryReason::MemberKilled, None));
    }
    if member.state == MemberState::Stopped && !allow_stopped {
        return Ok(undelivered(base, SwarmDeliveryReason::MemberStopped, None));
    }
    let Some(terminal) = member.terminal.as_deref().map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(undelivered(base, SwarmDeliveryReason::NoTerminal, None));
    };
    let local = match crate::addr::local(terminal, &core.info.id, &core.info.name) {
        Ok(local) => local,
        Err(error) => return Ok(undelivered(base, SwarmDeliveryReason::TerminalNotFound, Some(error.message))),
    };
    let id = {
        let st = core.lock();
        match st.reg.resolve(local) {
            Ok(id) => id,
            Err(error) => return Ok(undelivered(base, SwarmDeliveryReason::TerminalNotFound, Some(error.message))),
        }
    };
    let live = {
        let st = core.lock();
        st.reg.terminals.get(&id).is_some_and(|terminal| terminal.is_live())
    };
    if !live {
        return Ok(undelivered(base, SwarmDeliveryReason::TerminalStopped, None));
    }
    let notice = swarm::wake_notice(board_id, seq, author, &member.name);
    match send_notice(core, id, &notice).await {
        NoticeDelivery::Delivered => Ok(SwarmDelivery {
            member: member.name.clone(),
            status: SwarmDeliveryStatus::Delivered,
            reason: SwarmDeliveryReason::Delivered,
            explicit,
            terminal: Some(terminal.to_string()),
            notice: Some(notice),
            detail: None,
        }),
        NoticeDelivery::Unacknowledged => Ok(SwarmDelivery {
            member: member.name.clone(),
            status: SwarmDeliveryStatus::Undelivered,
            reason: SwarmDeliveryReason::SendUnacknowledged,
            explicit,
            terminal: Some(terminal.to_string()),
            notice: Some(notice),
            detail: Some(NOTICE_UNACKNOWLEDGED.into()),
        }),
        NoticeDelivery::TerminalFinished(error) => Ok(SwarmDelivery {
            member: member.name.clone(),
            status: SwarmDeliveryStatus::Undelivered,
            reason: SwarmDeliveryReason::TerminalStopped,
            explicit,
            terminal: Some(terminal.to_string()),
            notice: Some(notice),
            detail: Some(format!("{}: {}", error.kind, error.message)),
        }),
        NoticeDelivery::Failed(error) => Ok(SwarmDelivery {
            member: member.name.clone(),
            status: SwarmDeliveryStatus::Undelivered,
            reason: SwarmDeliveryReason::SendFailed,
            explicit,
            terminal: Some(terminal.to_string()),
            notice: Some(notice),
            detail: Some(format!("{}: {}", error.kind, error.message)),
        }),
    }
}

async fn deliver_targets(
    core: &crate::runtime::Core,
    message: &Message,
    targets: &[WakeTarget],
    allow_stopped: bool,
) -> Result<Vec<SwarmDelivery>, RpcError> {
    let mut deliveries = Vec::new();
    for target in targets {
        let delivery = deliver_one(
            core,
            &message.board_id,
            message.seq,
            &message.author,
            &target.name,
            target.explicit,
            allow_stopped,
        )
        .await?;
        deliveries.push(delivery);
    }
    Ok(deliveries)
}

async fn deliver_notice_to_target(
    core: &crate::runtime::Core,
    message: &Message,
    target: &str,
) -> Result<SwarmDelivery, RpcError> {
    deliver_one(core, &message.board_id, message.seq, &message.author, target, true, true).await
}

fn recorded_status(delivery: &SwarmDelivery) -> RecordedDeliveryStatus {
    match delivery.status {
        SwarmDeliveryStatus::Delivered => RecordedDeliveryStatus::Delivered,
        SwarmDeliveryStatus::Undelivered => RecordedDeliveryStatus::Undelivered,
    }
}

fn delivery_reason_name(delivery: &SwarmDelivery) -> String {
    serde_json::to_value(delivery.reason)
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .unwrap_or_else(|| "undelivered".into())
}

fn needs_authority(deliveries: &[SwarmDelivery]) -> (bool, Option<AuthorityDomain>) {
    let escalate =
        deliveries.iter().any(|delivery| delivery.explicit && delivery.status == SwarmDeliveryStatus::Undelivered);
    if escalate { (true, Some(AuthorityDomain::ProjectAuthority)) } else { (false, None) }
}

fn wake_result(
    board_id: &str,
    appended: bool,
    broadcast: bool,
    message: Message,
    targets: &[WakeTarget],
    deliveries: Vec<SwarmDelivery>,
) -> SwarmWakeResult {
    let (needs_authority, authority_domain) = needs_authority(&deliveries);
    SwarmWakeResult {
        board_id: board_id.to_string(),
        persisted: true,
        appended,
        broadcast,
        message,
        targets: targets.iter().map(|target| target.name.clone()).collect(),
        deliveries,
        needs_authority,
        authority_domain,
        warnings: Vec::new(),
    }
}

pub(in crate::api) async fn swarm_join(core: Ctx<'_>, p: SwarmJoinParams) -> Result<SwarmMemberResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::SwarmJoin,
    )?;
    let writer = swarm_writer(core)?;
    let (member, version) = {
        let mut st = core.lock();
        let now = now_ms();
        if p.owner_agent_uuid.is_some() || p.title.is_some() || p.description.is_some() {
            return Err(RpcError::new(
                swarm::KIND_INVALID_BINDING,
                "swarm.join cannot create or bind a Board; group.create is the only Board creation entry point",
                "create the Group with `torcho group create`, then join its generated board_id",
            ));
        }
        let input = JoinInput {
            name: p.name,
            driver: p.driver,
            state: p.state,
            role: p.role,
            terminal: p.terminal,
            worktree: p.worktree,
        };
        let member = st.orchestration.swarm.join(&p.board_id, input, now)?;
        st.orchestration.save_swarm();
        (member, writer.submitted_version())
    };
    commit(&writer, version).await?;
    Ok(SwarmMemberResult { board_id: p.board_id, member })
}

fn bound_member_name(board: &swarm::Board, terminal: Option<&str>) -> Result<String, RpcError> {
    let Some(terminal) = terminal.map(str::trim).filter(|value| !value.is_empty()) else {
        return Err(crate::orchestration::authority::permission_denied_error(
            "bound run has no terminal address registered on this board",
        ));
    };
    let mut matches = board.members.iter().filter(|member| member.terminal.as_deref().map(str::trim) == Some(terminal));
    let Some(member) = matches.next() else {
        return Err(crate::orchestration::authority::permission_denied_error(format!(
            "terminal {terminal:?} is not a registered member on board {:?}",
            board.board_id
        )));
    };
    if matches.next().is_some() {
        return Err(crate::orchestration::authority::permission_denied_error(format!(
            "terminal {terminal:?} matches multiple members on board {:?}",
            board.board_id
        )));
    }
    Ok(member.name.clone())
}

fn bound_run_target(
    st: &crate::runtime::State,
    run_capability: Option<&str>,
    run_generation: Option<u64>,
) -> Option<(String, Option<String>)> {
    let run = invoking_run(st, run_capability, run_generation)?;
    let terminal = run.terminal.clone().or_else(|| {
        st.orchestration.core.state().agents.get(&run.agent_uuid).and_then(|agent| agent.terminal_address.clone())
    });
    Some((run.agent_uuid.clone(), terminal))
}

pub(in crate::api) async fn swarm_roster(core: Ctx<'_>, p: SwarmRosterParams) -> Result<SwarmRosterResult, RpcError> {
    let caller_role = gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::SwarmWait,
    )?;
    if caller_role.is_some() {
        let st = core.lock();
        if bound_run_identity(&st, p.run_capability.as_deref(), p.run_generation)?.is_none() {
            return Err(RpcError::new(
                "role_denied",
                "swarm.roster requires coordinator credentials or an active run capability",
                "present coordinator.token or call from the run terminal that owns the member",
            ));
        }
    }
    let (board, probed) = {
        let st = core.lock();
        let board = st.orchestration.swarm.board(&p.board_id)?.cloned();
        let probed = if p.probe { probe_board(&st, &core.info, board.as_ref()).1 } else { Vec::new() };
        (board, probed)
    };
    let members = board.as_ref().map(|board| board.members.clone()).unwrap_or_default();
    let updated_ms = board.as_ref().and_then(|board| {
        (board.updated_ms > 0 && (!board.members.is_empty() || !board.messages.is_empty())).then_some(board.updated_ms)
    });
    Ok(SwarmRosterResult { board_id: p.board_id, updated_ms, members, probed })
}

pub(in crate::api) async fn swarm_state(core: Ctx<'_>, p: SwarmStateParams) -> Result<SwarmMemberResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::SwarmState,
    )?;
    let state = MemberState::parse(&p.state)?;
    let writer = swarm_writer(core)?;
    let (member, version) = {
        let mut st = core.lock();
        let member = st.orchestration.swarm.set_state(&p.board_id, &p.name, state, now_ms())?;
        st.orchestration.save_swarm();
        (member, writer.submitted_version())
    };
    commit(&writer, version).await?;
    Ok(SwarmMemberResult { board_id: p.board_id, member })
}

pub(in crate::api) async fn swarm_post(core: Ctx<'_>, p: SwarmPostParams) -> Result<SwarmWakeResult, RpcError> {
    let caller_role = gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::SwarmPost,
    )?;
    let body = p.body.ok_or_else(|| RpcError::invalid_params("swarm post needs --body <text> or --file <path>"))?;
    let writer = swarm_writer(core)?;
    let (message, version) = {
        let mut st = core.lock();
        let bound = bound_run_target(&st, p.run_capability.as_deref(), p.run_generation);
        if caller_role.is_some() && p.run_capability.is_some() && bound.is_none() {
            return Err(crate::orchestration::authority::permission_denied_error("bound run is no longer active"));
        }
        let author = if let Some((_, terminal)) = bound {
            let board = st
                .orchestration
                .swarm
                .board(&p.board_id)?
                .ok_or_else(|| swarm::group_not_found(&p.board_id))?;
            let verified = bound_member_name(board, terminal.as_deref())?;
            if !p.author.trim().is_empty() && p.author != verified {
                return Err(crate::orchestration::authority::permission_denied_error(format!(
                    "bound run member {verified:?} cannot post as {:?}",
                    p.author
                )));
            }
            verified
        } else {
            p.author
        };
        let message = st.orchestration.swarm.post(
            &p.board_id,
            PostInput { author, body, kind: p.kind, worktree: p.worktree },
            now_ms(),
        )?;
        st.orchestration.save_swarm();
        (message, writer.submitted_version())
    };
    commit(&writer, version).await?;
    let mentions = swarm::mentions_of(&message);
    let broadcast = mentions.iter().any(|mention| mention == swarm::MENTION_ALL);
    let (group_state, members) = {
        let st = core.lock();
        let board =
            st.orchestration.swarm.board(&p.board_id)?.cloned().ok_or_else(|| swarm::group_not_found(&p.board_id))?;
        (board.group_state, board.members.clone())
    };
    if group_state != swarm::GroupState::Active {
        let mut result = wake_result(&p.board_id, true, broadcast, message, &[], Vec::new());
        result.warnings.push("group is Waiting; message persisted without wake".into());
        return Ok(result);
    }
    if p.no_wake {
        return Ok(wake_result(&p.board_id, true, broadcast, message, &[], Vec::new()));
    }
    let message_seq = message.seq;
    let resolved = swarm::resolve_wake_targets(&mentions, &message.author, message_seq, &members);
    let deliveries = deliver_targets(core, &message, &resolved.targets, false).await?;
    Ok(wake_result(&p.board_id, true, resolved.broadcast, message, &resolved.targets, deliveries))
}

pub(in crate::api) async fn swarm_wait(core: Ctx<'_>, p: SwarmWaitParams) -> Result<SwarmWaitResult, RpcError> {
    let caller_role = gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::SwarmWait,
    )?;
    swarm::validate_member_name(&p.member)?;
    let bound_agent = {
        let st = core.lock();
        let bound = bound_run_target(&st, p.run_capability.as_deref(), p.run_generation);
        if caller_role.is_some() && p.run_capability.is_some() && bound.is_none() {
            return Err(crate::orchestration::authority::permission_denied_error("bound run is no longer active"));
        }
        match bound {
            Some((agent_uuid, terminal)) => {
                let board = st
                    .orchestration
                    .swarm
                    .board(&p.board_id)?
                    .ok_or_else(|| swarm::group_not_found(&p.board_id))?;
                let verified = bound_member_name(board, terminal.as_deref())?;
                if p.member != verified {
                    return Err(crate::orchestration::authority::permission_denied_error(format!(
                        "bound run member {verified:?} cannot wait as {:?}",
                        p.member
                    )));
                }
                Some(agent_uuid)
            }
            None => None,
        }
    };
    let effective_historical_grant = if let Some(agent_uuid) = bound_agent.as_deref() {
        let has_grant = {
            let store = load_authority_store(&orch_dir(core))?;
            matches!(
                store.evaluate(
                    &crate::orchestration::authority::Principal::Agent(agent_uuid.to_string()),
                    crate::orchestration::authority::ACTION_SWARM_HISTORICAL_READ,
                    &p.board_id,
                    crate::orchestration::authority::AuthorityDomain::ScopedGrant,
                    None,
                    now_ms(),
                ),
                crate::orchestration::authority::GateDecision::Allow { .. }
            )
        };
        if p.historical_read_grant && !has_grant {
            return Err(RpcError::new(
                swarm::KIND_HISTORICAL_READ_DENIED,
                format!(
                    "agent {agent_uuid} lacks an active {} grant for board {:?}",
                    crate::orchestration::authority::ACTION_SWARM_HISTORICAL_READ,
                    p.board_id
                ),
                "obtain an audited historical-read PermissionGrant before requesting pre-join messages",
            ));
        }
        p.historical_read_grant && has_grant
    } else {
        p.historical_read_grant
    };
    let deadline = crate::api::types::seconds(p.timeout)?
        .map(|duration| {
            Instant::now().checked_add(duration).ok_or_else(|| RpcError::invalid_params("timeout is too large"))
        })
        .transpose()?;
    let mentions_only = !p.all_messages;
    let writer = swarm_writer(core)?;
    let timeout = async {
        match deadline {
            Some(deadline) => tokio::time::sleep_until(deadline).await,
            None => std::future::pending().await,
        }
    };
    tokio::pin!(timeout);
    let mut waiting = false;
    let mut last_seq = 0;
    let waited: Result<_, RpcError> = async {
        loop {
            // The version predicate preserves a commit between the scan and suspension.
            let cursor = writer.committed_version();
            let (scan, state, version) = {
                let st = core.lock();
                let board = st.orchestration.swarm.board(&p.board_id)?;
                let member = board
                    .and_then(|board| board.members.iter().find(|member| member.name == p.member))
                    .ok_or_else(|| swarm::member_not_found(&p.member, &p.board_id))?;
                if !effective_historical_grant && p.since > 0 && p.since < member.joined_seq {
                    return Err(RpcError::new(
                        swarm::KIND_HISTORICAL_READ_DENIED,
                        format!(
                            "member {:?} cannot wait from since {} before joined_seq {}",
                            p.member, p.since, member.joined_seq
                        ),
                        "omit --since to read from joined_seq or obtain an audited historical-read PermissionGrant",
                    ));
                }
                let effective_since =
                    if effective_historical_grant { p.since } else { p.since.max(member.joined_seq) };
                (
                    swarm::scan_wait_with_grant(
                        board,
                        &p.member,
                        effective_since,
                        mentions_only,
                        effective_historical_grant,
                    ),
                    member.state,
                    writer.submitted_version(),
                )
            };
            if version <= cursor || !waiting {
                commit(&writer, version).await?;
                if state == MemberState::Killed {
                    return Err(swarm::member_killed(&p.member, &p.board_id));
                }
                last_seq = scan.last_seq;
                if !scan.matched_seqs.is_empty() {
                    return Ok((scan, false, false));
                }
                if !waiting && deadline.is_none_or(|deadline| Instant::now() < deadline) {
                    let version = {
                        let mut st = core.lock();
                        st.orchestration.swarm.begin_wait(&p.board_id, &p.member, p.since, mentions_only, now_ms())?;
                        st.orchestration.save_swarm();
                        writer.submitted_version()
                    };
                    waiting = true;
                    commit(&writer, version).await?;
                }
            }
            tokio::select! {
                biased;
                () = crate::server::request_cancelled() => return Ok((swarm::WaitScan::default(), false, true)),
                () = &mut timeout => return Ok((swarm::WaitScan::default(), true, false)),
                committed = writer.next_commit(cursor) => committed.map_err(|error| {
                    RpcError::new("unavailable", error.to_string(), "check `torcho doctor`")
                })?,
            }
        }
    }
    .await;
    let (member, version) = {
        let mut st = core.lock();
        let member = if waiting {
            st.orchestration.swarm.finish_wait(&p.board_id, &p.member, now_ms())?
        } else if waited.as_ref().is_ok_and(|(scan, _, _)| !scan.matched_seqs.is_empty()) {
            Some(st.orchestration.swarm.mark_working(&p.board_id, &p.member, now_ms())?)
        } else {
            st.orchestration.swarm.member(&p.board_id, &p.member)?
        };
        st.orchestration.save_swarm();
        (member, writer.submitted_version())
    };
    let (scan, timed_out, aborted) = waited?;
    commit(&writer, version).await?;
    let member_state = member.map(|member| member.state).unwrap_or(MemberState::Stopped);
    Ok(SwarmWaitResult {
        board_id: p.board_id,
        member: p.member,
        since: p.since,
        mentions_only,
        timed_out,
        aborted,
        matched_seqs: scan.matched_seqs,
        last_seq,
        member_state,
        messages: scan.messages,
    })
}

pub(in crate::api) async fn swarm_monitor(
    core: Ctx<'_>,
    p: SwarmMonitorParams,
) -> Result<SwarmMonitorResult, RpcError> {
    if p.wake || p.revive || p.nudge || p.cadence {
        gate(
            core,
            p.coordinator_token.as_deref(),
            p.run_capability.as_deref(),
            p.run_generation,
            p.caller.as_deref(),
            Operation::SwarmMonitorWake,
        )?;
    }
    let idle_seconds = p.idle_seconds.unwrap_or(swarm::DEFAULT_IDLE_SECONDS);
    if !idle_seconds.is_finite() || idle_seconds < 0.0 {
        return Err(RpcError::invalid_params(format!("idle_seconds must be 0 or more, got {idle_seconds}")));
    }
    let policy = MonitorPolicy {
        quiet_ms: p.quiet_ms.unwrap_or(swarm::cadence::DEFAULT_QUIET_MS),
        repeat_ms: p.repeat_ms.unwrap_or(swarm::cadence::DEFAULT_REPEAT_MS),
        max_alerts: p.max_alerts.unwrap_or(swarm::cadence::DEFAULT_MAX_ALERTS),
    };
    if p.cadence || p.quiet_ms.is_some() || p.repeat_ms.is_some() || p.max_alerts.is_some() {
        policy.validate()?;
    }
    let now = now_ms();
    let (board, observed) = {
        let st = core.lock();
        let board =
            st.orchestration.swarm.board(&p.board_id)?.cloned().ok_or_else(|| swarm::group_not_found(&p.board_id))?;
        let observed = if p.probe { probe_board(&st, &core.info, Some(&board)).0 } else { BTreeMap::new() };
        (board, observed)
    };
    let mut facts = swarm::inspect(&board, now, idle_seconds, &observed);
    facts.board_id = p.board_id.clone();
    let mut result =
        SwarmMonitorResult { report: facts, nudge: None, revives: Vec::new(), turn_nudges: Vec::new(), cadence: None };
    let writer = if p.wake || p.revive || p.nudge || p.cadence { Some(swarm_writer(core)?) } else { None };
    if p.revive {
        let plans = {
            let st = core.lock();
            st.orchestration.swarm.revive_plans(&p.board_id, now, swarm::cadence::DEFAULT_REVIVE_INTERVAL_MS)?
        };
        for plan in plans {
            {
                let mut st = core.lock();
                st.orchestration.swarm.mark_revive_attempt(&p.board_id, &plan.member, now)?;
                st.orchestration.save_swarm();
            }
            let delivery = deliver_notice_to_target(core, &plan.message, &plan.member).await?;
            let state_after = {
                let mut st = core.lock();
                let state_after = st.orchestration.swarm.record_revive(
                    &p.board_id,
                    &plan,
                    recorded_status(&delivery),
                    delivery_reason_name(&delivery),
                    now,
                )?;
                st.orchestration.save_swarm();
                state_after
            };
            if let Some(writer) = writer.as_ref() {
                commit(writer, writer.submitted_version()).await?;
            }
            result.revives.push(SwarmMonitorRevive {
                member: plan.member,
                unread_seqs: plan.unread_seqs,
                wake_seq: plan.wake_seq,
                state_after,
                deliveries: vec![delivery],
            });
        }
    }
    if p.nudge {
        let plans = {
            let st = core.lock();
            st.orchestration.swarm.turn_end_nudge_plans(&p.board_id)?
        };
        for plan in plans {
            let delivery = deliver_notice_to_target(core, &plan.message, &plan.member).await?;
            {
                let mut st = core.lock();
                st.orchestration.swarm.record_turn_end_nudge(
                    &p.board_id,
                    &plan.member,
                    plan.wake_seq,
                    recorded_status(&delivery),
                    delivery_reason_name(&delivery),
                    now,
                )?;
                st.orchestration.save_swarm();
            }
            if let Some(writer) = writer.as_ref() {
                commit(writer, writer.submitted_version()).await?;
            }
            result.turn_nudges.push(SwarmMonitorTurnNudge {
                member: plan.member,
                wake_seq: plan.wake_seq,
                deliveries: vec![delivery],
            });
        }
    }
    if p.cadence {
        let (cadence, alert, observed_version) = {
            let mut st = core.lock();
            let (cadence, alert) =
                st.orchestration.swarm.observe_monitor_cadence(&p.board_id, &result.report, &policy, now)?;
            st.orchestration.save_swarm();
            (cadence, alert, writer.as_ref().map(|writer| writer.submitted_version()))
        };
        if let (Some(writer), Some(version)) = (writer.as_ref(), observed_version) {
            commit(writer, version).await?;
        }
        result.cadence = Some(cadence.clone());
        if alert {
            if let Some(target) = result.report.suggested_target.clone() {
                let anchor_seq = result
                    .report
                    .waiting_members
                    .iter()
                    .find(|member| member.member.name == target)
                    .and_then(|member| member.unread_seqs.first().copied())
                    .unwrap_or(result.report.head_seq);
                let body = swarm::stall_nudge_body(&StallNudgeInput {
                    board_id: &p.board_id,
                    target: &target,
                    reason: result.report.reason,
                    idle_for_seconds: result.report.idle_for_seconds,
                    head_seq: result.report.head_seq,
                    anchor_seq,
                });
                let (message, version) = {
                    let mut st = core.lock();
                    let message = st.orchestration.swarm.post(
                        &p.board_id,
                        PostInput {
                            author: swarm::DEFAULT_MONITOR_AUTHOR.to_string(),
                            body,
                            kind: Some("note".into()),
                            worktree: p.worktree.clone(),
                        },
                        now,
                    )?;
                    st.orchestration.save_swarm();
                    (message, writer.as_ref().map(|writer| writer.submitted_version()).unwrap_or(0))
                };
                if let Some(writer) = writer.as_ref() {
                    if let Err(error) = commit(writer, version).await {
                        let mut st = core.lock();
                        st.orchestration.swarm.record_monitor_failure(&p.board_id, now)?;
                        st.orchestration.save_swarm();
                        return Err(error);
                    }
                }
                let targets = [WakeTarget { name: target.clone(), explicit: true }];
                let deliveries = deliver_targets(core, &message, &targets, false).await?;
                let (needs_authority, authority_domain) = needs_authority(&deliveries);
                let delivered = deliveries.iter().all(|delivery| delivery.status == SwarmDeliveryStatus::Delivered);
                let prior_cadence = result.cadence.clone().unwrap_or_default();
                let (next_cadence, cadence_version) = {
                    let mut st = core.lock();
                    let next = if delivered {
                        st.orchestration.swarm.record_monitor_alert(&p.board_id, now)?
                    } else {
                        st.orchestration.swarm.record_monitor_failure(&p.board_id, now)?
                    };
                    st.orchestration.save_swarm();
                    (next, writer.as_ref().map(|writer| writer.submitted_version()))
                };
                if let (Some(writer), Some(version)) = (writer.as_ref(), cadence_version) {
                    if let Err(error) = commit(writer, version).await {
                        if delivered {
                            let mut st = core.lock();
                            st.orchestration.swarm.restore_monitor_cadence(&p.board_id, &prior_cadence)?;
                            st.orchestration.swarm.record_monitor_failure(&p.board_id, now)?;
                            st.orchestration.save_swarm();
                        }
                        return Err(error);
                    }
                }
                result.cadence = Some(next_cadence);
                result.nudge = Some(SwarmMonitorNudge {
                    message,
                    target,
                    anchor_seq,
                    persisted: true,
                    needs_authority,
                    authority_domain,
                    deliveries,
                });
            }
        }
    }
    if p.wake
        && !p.cadence
        && result.report.stalled
        && let Some(target) = result.report.suggested_target.clone()
    {
        let anchor_seq = result
            .report
            .waiting_members
            .iter()
            .find(|member| member.member.name == target)
            .and_then(|member| member.unread_seqs.first().copied())
            .unwrap_or(result.report.head_seq);
        let body = swarm::stall_nudge_body(&StallNudgeInput {
            board_id: &p.board_id,
            target: &target,
            reason: result.report.reason,
            idle_for_seconds: result.report.idle_for_seconds,
            head_seq: result.report.head_seq,
            anchor_seq,
        });
        let writer = swarm_writer(core)?;
        let (message, version) = {
            let mut st = core.lock();
            let message = st.orchestration.swarm.post(
                &p.board_id,
                PostInput {
                    author: swarm::DEFAULT_MONITOR_AUTHOR.to_string(),
                    body,
                    kind: Some("note".into()),
                    worktree: p.worktree.clone(),
                },
                now_ms(),
            )?;
            st.orchestration.save_swarm();
            (message, writer.submitted_version())
        };
        commit(&writer, version).await?;
        let targets = [WakeTarget { name: target.clone(), explicit: true }];
        let deliveries = deliver_targets(core, &message, &targets, false).await?;
        let (needs_authority, authority_domain) = needs_authority(&deliveries);
        result.nudge = Some(SwarmMonitorNudge {
            message,
            target,
            anchor_seq,
            persisted: true,
            needs_authority,
            authority_domain,
            deliveries,
        });
    }
    Ok(result)
}
