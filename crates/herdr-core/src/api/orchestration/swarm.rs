use super::*;
use crate::api::types::{
    SwarmDelivery, SwarmDeliveryReason, SwarmDeliveryStatus, SwarmJoinParams, SwarmMemberResult, SwarmMonitorNudge,
    SwarmMonitorParams, SwarmMonitorResult, SwarmPostParams, SwarmProbeView, SwarmRosterParams, SwarmRosterResult,
    SwarmStateParams, SwarmWaitParams, SwarmWaitResult, SwarmWakeParams, SwarmWakeResult,
};
use crate::orchestration::roles::Operation;
use crate::orchestration::run::authority::AuthorityDomain;
use crate::orchestration::swarm::{
    self, JoinInput, MemberState, Message, ObservedStatus, PostInput, StallNudgeInput, WakeTarget,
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
    board: Option<&swarm::BoardRecord>,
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
async fn deliver_targets(core: &crate::runtime::Core, message: &Message, targets: &[WakeTarget]) -> Vec<SwarmDelivery> {
    let mut deliveries = Vec::new();
    for target in targets {
        let member = core.lock().orchestration.swarm.boards[&message.board_id]
            .members
            .iter()
            .find(|member| member.name == target.name)
            .cloned();
        let Some(member) = member else {
            deliveries.push(SwarmDelivery {
                member: target.name.clone(),
                status: SwarmDeliveryStatus::Undelivered,
                reason: SwarmDeliveryReason::MemberNotFound,
                explicit: target.explicit,
                terminal: None,
                notice: None,
                detail: Some(format!("member {:?} is not registered on board {:?}", target.name, message.board_id)),
            });
            continue;
        };
        let base = DeliveryBase { member: &member.name, terminal: member.terminal.clone(), explicit: target.explicit };
        if member.state == MemberState::Killed {
            deliveries.push(undelivered(base, SwarmDeliveryReason::MemberKilled, None));
            continue;
        }
        if member.state == MemberState::Stopped {
            deliveries.push(undelivered(base, SwarmDeliveryReason::MemberStopped, None));
            continue;
        }
        let Some(terminal) = member.terminal.as_deref().map(str::trim).filter(|value| !value.is_empty()) else {
            deliveries.push(undelivered(base, SwarmDeliveryReason::NoTerminal, None));
            continue;
        };
        let local = match crate::addr::local(terminal, &core.info.id, &core.info.name) {
            Ok(local) => local,
            Err(error) => {
                deliveries.push(undelivered(base, SwarmDeliveryReason::TerminalNotFound, Some(error.message)));
                continue;
            }
        };
        let id = {
            let st = core.lock();
            match st.reg.resolve(local) {
                Ok(id) => id,
                Err(error) => {
                    deliveries.push(undelivered(base, SwarmDeliveryReason::TerminalNotFound, Some(error.message)));
                    continue;
                }
            }
        };
        let live = {
            let st = core.lock();
            st.reg.terminals.get(&id).is_some_and(|terminal| terminal.is_live())
        };
        if !live {
            deliveries.push(undelivered(base, SwarmDeliveryReason::TerminalStopped, None));
            continue;
        }
        let notice = swarm::wake_notice(&message.board_id, message.seq, &message.author, &member.name);
        match core.send(id, &notice, false, None).await {
            Ok(sent) if sent.started == Some(false) => {
                deliveries.push(SwarmDelivery {
                    member: member.name.clone(),
                    status: SwarmDeliveryStatus::Undelivered,
                    reason: SwarmDeliveryReason::SendUnacknowledged,
                    explicit: target.explicit,
                    terminal: Some(terminal.to_string()),
                    notice: Some(notice),
                    detail: Some("the send landed but the terminal did not report a new turn or working status".into()),
                });
            }
            Ok(_) => {
                deliveries.push(SwarmDelivery {
                    member: member.name.clone(),
                    status: SwarmDeliveryStatus::Delivered,
                    reason: SwarmDeliveryReason::Delivered,
                    explicit: target.explicit,
                    terminal: Some(terminal.to_string()),
                    notice: Some(notice),
                    detail: None,
                });
            }
            Err(error) => {
                let reason = if error.kind == "finished" {
                    SwarmDeliveryReason::TerminalStopped
                } else {
                    SwarmDeliveryReason::SendFailed
                };
                deliveries.push(SwarmDelivery {
                    member: member.name.clone(),
                    status: SwarmDeliveryStatus::Undelivered,
                    reason,
                    explicit: target.explicit,
                    terminal: Some(terminal.to_string()),
                    notice: Some(notice),
                    detail: Some(format!("{}: {}", error.kind, error.message)),
                });
            }
        }
    }
    deliveries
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
        let exists = st.orchestration.swarm.board(&p.board_id)?.is_some();
        if !exists && (p.owner_agent_uuid.is_some() || p.title.is_some() || p.description.is_some()) {
            let owner = p.owner_agent_uuid.as_deref().ok_or_else(|| {
                RpcError::invalid_params("creating a Group requires owner_agent_uuid (--owner-agent-uuid)")
            })?;
            let title = p
                .title
                .as_deref()
                .ok_or_else(|| RpcError::invalid_params("creating a Group requires a non-empty title (--title)"))?;
            st.orchestration.swarm.create_group(&p.board_id, owner, title, p.description.as_deref(), now)?;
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

pub(in crate::api) async fn swarm_roster(core: Ctx<'_>, p: SwarmRosterParams) -> Result<SwarmRosterResult, RpcError> {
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
    gate(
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
        let message = st.orchestration.swarm.post(
            &p.board_id,
            PostInput { author: p.author, body, kind: p.kind, worktree: p.worktree },
            now_ms(),
        )?;
        st.orchestration.save_swarm();
        (message, writer.submitted_version())
    };
    commit(&writer, version).await?;
    let mentions = swarm::mentions_of(&message);
    let broadcast = mentions.iter().any(|mention| mention == swarm::MENTION_ALL);
    if p.no_wake {
        return Ok(wake_result(&p.board_id, true, broadcast, message, &[], Vec::new()));
    }
    let members = core.lock().orchestration.swarm.boards[&p.board_id].members.clone();
    let resolved = swarm::resolve_wake_targets(&mentions, &message.author, &members);
    let deliveries = deliver_targets(core, &message, &resolved.targets).await;
    Ok(wake_result(&p.board_id, true, resolved.broadcast, message, &resolved.targets, deliveries))
}

pub(in crate::api) async fn swarm_wake(core: Ctx<'_>, p: SwarmWakeParams) -> Result<SwarmWakeResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::SwarmWake,
    )?;
    if p.seq == 0 {
        return Err(RpcError::new(
            "invalid_message",
            "wake sequence must be a positive integer; got 0",
            "use the seq of a persisted message from `torcho swarm monitor` or the post result",
        ));
    }
    let writer = swarm_writer(core)?;
    let (message, version) = {
        let st = core.lock();
        let board = st.orchestration.swarm.board(&p.board_id)?.ok_or_else(|| {
            RpcError::new(
                "message_not_found",
                format!("board {:?} has no message #{} to wake", p.board_id, p.seq),
                "post the message first with `torcho swarm post`",
            )
        })?;
        let message = board.messages.iter().find(|message| message.seq == p.seq).cloned().ok_or_else(|| {
            RpcError::new(
                "message_not_found",
                format!("board {:?} has no message #{} to wake", p.board_id, p.seq),
                "use the seq of a persisted message from `torcho swarm monitor` or the post result",
            )
        })?;
        (message, writer.submitted_version())
    };
    commit(&writer, version).await?;
    let resolved = if p.to.is_empty() {
        let mentions = swarm::mentions_of(&message);
        let members = &core.lock().orchestration.swarm.boards[&p.board_id].members;
        swarm::resolve_wake_targets(&mentions, &message.author, members)
    } else {
        let mut names: Vec<String> = Vec::new();
        for raw in &p.to {
            if !swarm::is_member_name(raw) {
                return Err(RpcError::new(
                    "invalid_target",
                    format!(
                        "wake target {raw:?} must be a short member name matching ^[a-z0-9][a-z0-9_-]{{0,23}}$ excluding 'all'"
                    ),
                    "pass --to <member> without the @ prefix; '@all' is not a wake target",
                ));
            }
            if !names.iter().any(|name| name == raw) {
                names.push(raw.clone());
            }
        }
        swarm::WakeTargets {
            broadcast: false,
            targets: names.into_iter().map(|name| WakeTarget { name, explicit: true }).collect(),
        }
    };
    let deliveries = deliver_targets(core, &message, &resolved.targets).await;
    Ok(wake_result(&p.board_id, false, resolved.broadcast, message, &resolved.targets, deliveries))
}

pub(in crate::api) async fn swarm_wait(core: Ctx<'_>, p: SwarmWaitParams) -> Result<SwarmWaitResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::SwarmWait,
    )?;
    swarm::validate_member_name(&p.member)?;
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
                if !p.historical_read_grant && p.since > 0 && p.since < member.joined_seq {
                    return Err(RpcError::new(
                        swarm::KIND_HISTORICAL_READ_DENIED,
                        format!(
                            "member {:?} cannot wait from since {} before joined_seq {}",
                            p.member, p.since, member.joined_seq
                        ),
                        "omit --since to read from joined_seq or obtain an audited historical-read PermissionGrant",
                    ));
                }
                let effective_since = if p.historical_read_grant { p.since } else { p.since.max(member.joined_seq) };
                (
                    swarm::scan_wait_with_grant(
                        board,
                        &p.member,
                        effective_since,
                        mentions_only,
                        p.historical_read_grant,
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
    if p.wake {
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
    let now = now_ms();
    let (board, observed) = {
        let st = core.lock();
        let board = st.orchestration.swarm.board(&p.board_id)?.cloned();
        let observed = if p.probe { probe_board(&st, &core.info, board.as_ref()).0 } else { BTreeMap::new() };
        (board, observed)
    };
    let mut facts = swarm::inspect(board.as_ref(), now, idle_seconds, &observed);
    facts.board_id = p.board_id.clone();
    let mut result = SwarmMonitorResult { report: facts, nudge: None };
    if p.wake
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
        let deliveries = deliver_targets(core, &message, &targets).await;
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
