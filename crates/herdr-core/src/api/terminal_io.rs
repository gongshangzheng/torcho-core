use super::*;
use crate::runtime::TerminalCheck;

pub(in crate::api) const MAX_READ_BATCH_BYTES: usize = 1024 * 1024;

pub(in crate::api) fn is_original_program(
    terminal: &crate::terminals::Terminal,
    bound_pid: u32,
    bound_started_ms: u64,
) -> bool {
    terminal.pid == Some(bound_pid)
        && terminal.created_ms == bound_started_ms
        && terminal.program_started_ms.is_some()
        // Kept recovery preserves created_ms even if the OS reuses the PID.
        && terminal.restart_delay_ms == 0
}

pub(super) async fn terminal_read(core: Ctx<'_>, p: ReadParams) -> Result<ReadResult, RpcError> {
    let id = resolve(core, &p.terminal)?;
    read(core, id, p.lines, p.caller.as_deref(), None).await
}

fn verify_bound_terminal(
    st: &crate::runtime::State,
    id: u32,
    address: &str,
    bound_pid: Option<u32>,
    bound_started_ms: Option<u64>,
) -> Result<(), RpcError> {
    let lost = || {
        RpcError::new(
            "binding_lost",
            format!("terminal {address} no longer matches the original program binding"),
            "verify the run's terminal binding",
        )
    };
    let terminal = st.reg.terminals.get(&id).ok_or_else(lost)?;
    if terminal.address != address {
        return Err(lost());
    }
    let matched = if !terminal.is_live() {
        bound_started_ms.is_none_or(|started| terminal.created_ms == started)
    } else {
        let (Some(pid), Some(started)) = (bound_pid, bound_started_ms) else {
            return Err(lost());
        };
        is_original_program(terminal, pid, started)
    };
    if !matched {
        return Err(lost());
    }
    Ok(())
}

pub(super) async fn terminal_read_bound(
    core: Ctx<'_>,
    p: TerminalReadBoundParams,
) -> Result<TerminalReadBoundResult, RpcError> {
    if p.max_bytes > MAX_READ_BATCH_BYTES {
        return Err(RpcError::invalid_params(format!(
            "terminal.read_bound max_bytes exceeds {} bytes",
            MAX_READ_BATCH_BYTES
        )));
    }
    let id = crate::terminals::parse_id(&p.terminal)
        .filter(|id| crate::terminals::address(*id) == p.terminal)
        .ok_or_else(|| {
            RpcError::new(
                "binding_lost",
                format!("terminal {:?} is not a local terminal id", p.terminal),
                "route directly to the target machine",
            )
        })?;
    let address = p.terminal;
    let bound_pid = p.bound_pid;
    let bound_started_ms = p.bound_started_ms;
    verify_bound_terminal(&core.lock(), id, &address, bound_pid, bound_started_ms)?;
    let check_address = address.clone();
    let check: Arc<TerminalCheck> = Arc::new(move |st: &crate::runtime::State| {
        verify_bound_terminal(st, id, &check_address, bound_pid, bound_started_ms)
    });
    let result = read(core, id, usize::MAX, None, Some(check)).await?;
    let (tail, truncated) = orchestration::batch_read::truncate_utf8_tail(&result.text, p.max_bytes);
    Ok(TerminalReadBoundResult {
        text: tail.to_string(),
        complete: result.complete && !truncated,
        truncated,
    })
}

pub(super) async fn read(
    core: Ctx<'_>,
    id: u32,
    lines: usize,
    caller: Option<&str>,
    check: Option<Arc<TerminalCheck>>,
) -> Result<ReadResult, RpcError> {
    core.saw(caller, id);
    // A full-screen app keeps its history to itself: scroll it to read it.
    let full_screen = {
        let st = core.lock();
        if let Some(check) = &check {
            check(&st)?;
        }
        st.screens.get(&id).is_some_and(|s| s.alt_screen())
    };
    if full_screen && lines > 0 {
        let lines = lines.min(FINISHED_LINES);
        let capture = match &check {
            Some(check) => core.stitch_guarded(id, lines, Some(check.clone())).await,
            None => core.stitch(id, lines).await,
        };
        let result = match capture {
            Some((text, complete, why)) => ReadResult {
                text,
                complete,
                how: "stitched".into(),
                why: why.map(Into::into),
                terminal_label: core.lock().reg.terminal_label_view(id),
            },
            None => {
                let st = core.lock();
                if let Some(check) = &check {
                    check(&st)?;
                }
                let text = st.screens.get(&id).map(|s| crate::stitch::text(&s.screen_rows())).unwrap_or_default();
                let why = st
                    .reg
                    .terminals
                    .get(&id)
                    .and_then(crate::status::state)
                    .filter(|w| matches!(*w, "working" | "blocked" | "error"))
                    .map(String::from);
                ReadResult {
                    text,
                    complete: false,
                    how: "screen".into(),
                    why,
                    terminal_label: st.reg.terminal_label_view(id),
                }
            }
        };
        core.flush_observed().await?;
        return Ok(result);
    }
    let result = {
        let st = core.lock();
        if let Some(check) = &check {
            check(&st)?;
        }
        let t = st.reg.terminals.get(&id).expect("resolved");
        let kept_lines = if t.is_live() { lines } else { lines.min(FINISHED_LINES) };
        let rows = t.rows as usize;
        let exact = t.screen == "exact";
        let text = core.screen_text(&st, id);
        let mut complete = exact && text.is_some();
        let text = text.unwrap_or_default();
        let all: Vec<&str> = text.trim_end_matches('\n').lines().collect();
        let start = all.len().saturating_sub(rows.saturating_add(kept_lines));
        // Asked for more than is kept, and more was printed than is kept: some is gone.
        let kept = all.len().saturating_sub(rows).min(kept_lines);
        if lines > kept && t.printed > (kept + rows) as u64 {
            complete = false;
        }
        if lines > 0 && !t.is_live() && t.full_screen {
            complete = false;
        }
        ReadResult {
            text: all[start..].join("\n"),
            complete,
            how: if lines == 0 { "screen" } else { "history" }.into(),
            why: None,
            terminal_label: st.reg.terminal_label_view(id),
        }
    };
    core.flush_observed().await?;
    Ok(result)
}

pub(super) async fn terminal_send(core: Ctx<'_>, p: SendParams) -> Result<SendResult, RpcError> {
    let timeout = wait_timeout(core, p.timeout)?; // checked before anything is typed
    let id = resolve(core, &p.terminal)?;
    send(core, id, p, timeout, None).await
}

pub(super) async fn send(
    core: Ctx<'_>,
    id: u32,
    p: SendParams,
    timeout: Duration,
    check: Option<&TerminalCheck>,
) -> Result<SendResult, RpcError> {
    let text = core.tagged(p.caller.as_deref(), id, &p.text, false);
    let only_if = p.only_if.map(|w| word(&w));
    let sent = match check {
        Some(check) => core.send_guarded(id, &text, p.force, only_if.as_deref(), check).await?,
        None => core.send(id, &text, p.force, only_if.as_deref()).await?,
    };
    let still_original = |st: &crate::runtime::State| {
        if let Some(check) = check
            && st
                .reg
                .terminals
                .get(&id)
                .is_some_and(|t| t.program_started_ms.is_some() && (t.is_live() || t.restart_delay_ms != 0))
        {
            check(st)?;
        }
        Ok::<_, RpcError>(())
    };
    {
        let mut st = core.lock();
        still_original(&st)?;
        if let Some(c) = p
            .caller
            .as_deref()
            .and_then(crate::terminals::parse_id)
            .and_then(|child| st.reg.terminals.get_mut(&child))
            .filter(|c| c.parent.as_deref() == Some(crate::terminals::address(id).as_str()))
        {
            c.told_parent = true;
        }
        if sent.status.as_deref() == Some("working") {
            let from = p
                .caller
                .as_deref()
                .and_then(crate::terminals::parse_id)
                .and_then(|c| st.reg.terminals.get(&c))
                .map(|t| t.address.clone())
                .or_else(|| p.caller.clone().filter(|c| c.contains('/')));
            st.messages.insert(id, from);
            core.changed.notify_waiters();
        }
        if core.can_wait
            && let Some(caller) = &p.caller
        {
            st.last_send.insert((caller.clone(), id), sent.turn);
        }
    }
    core.saw(p.caller.as_deref(), id);
    let wait = if p.wait && sent.started == Some(false) {
        Ok(Some(core.wait_result(id, false, "not_started", None)))
    } else if p.wait {
        let spec = WaitSpec { output: None, timeout, after_turn: Some(sent.turn) };
        tokio::select! {
            biased;
            () = crate::server::request_cancelled() => Err(crate::server::cancelled()),
            result = watched(core, p.caller.clone(), id, spec) => Ok(Some(result)),
        }
    } else {
        Ok(None)
    };
    let wait = wait?;
    still_original(&core.lock())?;
    core.flush_observed().await?;
    Ok(SendResult { status: sent.status, turn: sent.turn, started: sent.started, wait })
}
