use super::*;
use crate::api::types::{
    SwarmDelivery, SwarmDeliveryReason, SwarmDeliveryStatus, SwarmJoinParams, SwarmMemberResult, SwarmMonitorNudge,
    SwarmMonitorParams, SwarmMonitorResult, SwarmPostParams, SwarmProbeView, SwarmRosterParams, SwarmRosterResult,
    SwarmStateParams, SwarmWaitParams, SwarmWaitResult, SwarmWakeParams, SwarmWakeResult,
};
use crate::orchestration::roles::Operation;
use crate::orchestration::swarm::{
    self, JoinInput, MemberState, Message, ObservedStatus, PostInput, StallNudgeInput, WakeTarget,
};
use std::collections::BTreeMap;
use std::time::Duration;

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
async fn deliver_targets(
    core: &crate::runtime::Core,
    members: &[swarm::Member],
    message: &Message,
    targets: &[WakeTarget],
) -> Vec<SwarmDelivery> {
    let by_name: BTreeMap<&str, &swarm::Member> =
        members.iter().map(|member| (member.name.as_str(), member)).collect();
    let mut deliveries = Vec::new();
    for target in targets {
        let Some(member) = by_name.get(target.name.as_str()).copied() else {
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

fn needs_human(deliveries: &[SwarmDelivery]) -> bool {
    deliveries
        .iter()
        .any(|delivery| delivery.explicit && delivery.status == SwarmDeliveryStatus::Undelivered)
}

fn wake_result(
    board_id: &str,
    appended: bool,
    broadcast: bool,
    message: Message,
    targets: &[WakeTarget],
    deliveries: Vec<SwarmDelivery>,
) -> SwarmWakeResult {
    let needs_human = needs_human(&deliveries);
    SwarmWakeResult {
        board_id: board_id.to_string(),
        persisted: true,
        appended,
        broadcast,
        message,
        targets: targets.iter().map(|target| target.name.clone()).collect(),
        deliveries,
        needs_human,
        warnings: Vec::new(),
    }
}

pub(in crate::api) async fn swarm_join(core: Ctx<'_>, p: SwarmJoinParams) -> Result<SwarmMemberResult, RpcError> {
    gate(core, p.coordinator_token.as_deref(), Operation::SwarmJoin)?;
    let member = {
        let mut st = core.lock();
        let input = JoinInput {
            name: p.name.clone(),
            driver: p.driver.clone(),
            state: p.state.clone(),
            role: p.role.clone(),
            terminal: p.terminal.clone(),
            worktree: p.worktree.clone(),
        };
        st.orchestration.swarm.join(&p.board_id, input, now_ms())?
    };
    save(core).await?;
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
    gate(core, p.coordinator_token.as_deref(), Operation::SwarmState)?;
    let state = MemberState::parse(&p.state)?;
    let member = {
        let mut st = core.lock();
        st.orchestration.swarm.set_state(&p.board_id, &p.name, state, now_ms())?
    };
    save(core).await?;
    core.changed.notify_waiters();
    Ok(SwarmMemberResult { board_id: p.board_id, member })
}

pub(in crate::api) async fn swarm_post(core: Ctx<'_>, p: SwarmPostParams) -> Result<SwarmWakeResult, RpcError> {
    gate(core, p.coordinator_token.as_deref(), Operation::SwarmPost)?;
    let body = p
        .body
        .clone()
        .ok_or_else(|| RpcError::invalid_params("swarm post needs --body <text> or --file <path>"))?;
    let (message, members) = {
        let mut st = core.lock();
        let message = st.orchestration.swarm.post(
            &p.board_id,
            PostInput { author: p.author.clone(), body, kind: p.kind.clone(), worktree: p.worktree.clone() },
            now_ms(),
        )?;
        let members = st
            .orchestration
            .swarm
            .boards
            .get(&p.board_id)
            .map(|board| board.members.clone())
            .unwrap_or_default();
        (message, members)
    };
    save(core).await?;
    core.changed.notify_waiters();
    let mentions = swarm::mentions_of(&message);
    let broadcast = mentions.iter().any(|mention| mention == swarm::MENTION_ALL);
    if p.no_wake {
        return Ok(wake_result(&p.board_id, true, broadcast, message, &[], Vec::new()));
    }
    let resolved = swarm::resolve_wake_targets(&mentions, &message.author, &members);
    let deliveries = deliver_targets(core, &members, &message, &resolved.targets).await;
    Ok(wake_result(&p.board_id, true, resolved.broadcast, message, &resolved.targets, deliveries))
}

pub(in crate::api) async fn swarm_wake(core: Ctx<'_>, p: SwarmWakeParams) -> Result<SwarmWakeResult, RpcError> {
    gate(core, p.coordinator_token.as_deref(), Operation::SwarmWake)?;
    if p.seq == 0 {
        return Err(RpcError::new(
            "invalid_message",
            "wake sequence must be a positive integer; got 0",
            "use the seq of a persisted message from `torcho swarm monitor` or the post result",
        ));
    }
    let (message, members) = {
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
        (message, board.members.clone())
    };
    let resolved = if p.to.is_empty() {
        let mentions = swarm::mentions_of(&message);
        swarm::resolve_wake_targets(&mentions, &message.author, &members)
    } else {
        let mut names: Vec<String> = Vec::new();
        for raw in &p.to {
            if !swarm::is_member_name(raw) {
                return Err(RpcError::new(
                    "invalid_target",
                    format!("wake target {raw:?} must be a short member name matching ^[a-z0-9][a-z0-9_-]{{0,23}}$ excluding 'all'"),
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
    let deliveries = deliver_targets(core, &members, &message, &resolved.targets).await;
    Ok(wake_result(&p.board_id, false, resolved.broadcast, message, &resolved.targets, deliveries))
}

pub(in crate::api) async fn swarm_wait(core: Ctx<'_>, p: SwarmWaitParams) -> Result<SwarmWaitResult, RpcError> {
    gate(core, p.coordinator_token.as_deref(), Operation::SwarmWait)?;
    swarm::validate_board_id(&p.board_id)?;
    swarm::validate_member_name(&p.member)?;
    let timeout = p
        .timeout
        .map(|seconds| {
            if !seconds.is_finite() || seconds < 0.0 {
                return Err(RpcError::invalid_params(format!("timeout must be 0 or more seconds, got {seconds}")));
            }
            Duration::try_from_secs_f64(seconds)
                .map_err(|_| RpcError::invalid_params(format!("timeout must be 0 or more seconds, got {seconds}")))
        })
        .transpose()?;
    let mentions_only = !p.all_messages;
    let deadline = timeout.map(|duration| tokio::time::Instant::now() + duration);
    let mut first = true;
    let mut matched: Option<swarm::WaitScan> = None;
    let mut timed_out = false;
    let mut aborted = false;
    let mut last_seq = 0u64;

    loop {
        let notified = core.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let mut save_waiting = false;
        let mut should_await = true;
        {
            let mut st = core.lock();
            let board = st.orchestration.swarm.board(&p.board_id)?.cloned();
            let member = board.as_ref().and_then(|board| board.members.iter().find(|m| m.name == p.member).cloned());
            let Some(member) = member else {
                return Err(swarm::member_not_found(&p.member, &p.board_id));
            };
            if member.state == MemberState::Killed {
                return Err(swarm::member_killed(&p.member, &p.board_id));
            }
            let scan = swarm::scan_wait(board.as_ref(), &p.member, p.since, mentions_only);
            if last_seq != scan.last_seq {
                last_seq = scan.last_seq;
            }
            if !scan.matched_seqs.is_empty() {
                matched = Some(scan);
                should_await = false;
            } else if first {
                st.orchestration.swarm.begin_wait(&p.board_id, &p.member, p.since, mentions_only, now_ms())?;
                first = false;
                save_waiting = true;
            } else if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
                timed_out = true;
                should_await = false;
            }
        }
        if save_waiting {
            save(core).await?;
        }
        if !should_await {
            break;
        }
        let timeout_hit = async {
            match deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = crate::server::request_cancelled() => {
                aborted = true;
                break;
            }
            _ = &mut notified => {}
            _ = timeout_hit => {}
        }
    }

    let member = {
        let mut st = core.lock();
        if matched.is_some() && first {
            Some(st.orchestration.swarm.mark_working(&p.board_id, &p.member, now_ms())?)
        } else {
            st.orchestration.swarm.finish_wait(&p.board_id, &p.member, now_ms())?
        }
    };
    save(core).await?;
    let member_state = member.map(|member| member.state).unwrap_or(MemberState::Working);
    let (messages, matched_seqs) = match matched {
        Some(scan) if !timed_out && !aborted => (scan.messages, scan.matched_seqs),
        _ => (Vec::new(), Vec::new()),
    };
    Ok(SwarmWaitResult {
        board_id: p.board_id,
        member: p.member,
        since: p.since,
        mentions_only,
        timed_out,
        aborted,
        matched_seqs,
        last_seq,
        member_state,
        messages,
    })
}

pub(in crate::api) async fn swarm_monitor(
    core: Ctx<'_>,
    p: SwarmMonitorParams,
) -> Result<SwarmMonitorResult, RpcError> {
    if p.wake {
        gate(core, p.coordinator_token.as_deref(), Operation::SwarmMonitorWake)?;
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
        let (message, members) = {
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
            let members = st
                .orchestration
                .swarm
                .boards
                .get(&p.board_id)
                .map(|board| board.members.clone())
                .unwrap_or_default();
            (message, members)
        };
        save(core).await?;
        core.changed.notify_waiters();
        let targets = [WakeTarget { name: target.clone(), explicit: true }];
        let deliveries = deliver_targets(core, &members, &message, &targets).await;
        result.nudge = Some(SwarmMonitorNudge {
            message,
            target,
            anchor_seq,
            persisted: true,
            needs_human: needs_human(&deliveries),
            deliveries,
        });
    }
    Ok(result)
}
