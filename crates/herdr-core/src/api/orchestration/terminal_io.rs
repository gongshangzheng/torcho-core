use super::*;
use crate::api::terminal_io as terminal;
use crate::runtime::{State, TerminalCheck};

fn local(core: Ctx<'_>) -> Result<(), RpcError> {
    if core.peer.is_some() || from_afar(core) {
        return Err(RpcError::new("denied", "run terminal I/O requires a local control connection", ""));
    }
    Ok(())
}

pub(super) fn is_original_program(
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

fn binding(st: &State, run_id: &str, attempt: u32) -> Result<u32, RpcError> {
    let run = st
        .orchestration
        .core
        .get(run_id, attempt)
        .ok_or_else(|| crate::orchestration::run::transition::not_found(run_id, attempt))?;
    let refusal = |kind, reason| {
        RpcError::new(
            kind,
            format!("run {run_id} attempt {attempt}: {reason}"),
            format!("torcho get {run_id} --attempt {attempt}"),
        )
    };
    if run.machine.is_some() {
        return Err(refusal("denied", "its binding is not local"));
    }
    let address = run.terminal.as_deref().ok_or_else(|| refusal("run_unbound", "no terminal is bound"))?;
    if st.orchestration.core.run_state(run) != NodeState::Active
        || run.handover.as_ref().is_some_and(|h| h.superseded_by_run_id.is_some())
    {
        return Err(refusal("run_not_executing", "the original run is no longer active"));
    }
    let id = crate::terminals::parse_id(address)
        .filter(|id| crate::terminals::address(*id) == address)
        .ok_or_else(|| refusal("binding_lost", "the terminal address is not a local terminal ID"))?;
    let (Some(bound_pid), Some(bound_started_ms)) = (run.bound_pid, run.bound_started_ms) else {
        return Err(refusal("binding_lost", "no program binding identifies the original terminal"));
    };
    let original = st.reg.terminals.get(&id).is_some_and(|t| {
        t.is_live()
            && t.address == address
            && is_original_program(t, bound_pid, bound_started_ms)
            && st.link(id).is_some()
    });
    if !original {
        return Err(refusal("binding_lost", "the original program is no longer bound to this terminal"));
    }
    Ok(id)
}

fn target(core: Ctx<'_>, run_id: String, attempt: u32) -> Result<(u32, Arc<TerminalCheck>), RpcError> {
    let id = binding(&core.lock(), &run_id, attempt)?;
    let check = move |st: &State| {
        if binding(st, &run_id, attempt)? != id {
            return Err(RpcError::new(
                "binding_lost",
                "the run's terminal binding changed",
                format!("torcho get {run_id}"),
            ));
        }
        Ok(())
    };
    Ok((id, Arc::new(check)))
}

pub(in crate::api) async fn run_read(core: Ctx<'_>, p: RunReadParams) -> Result<ReadResult, RpcError> {
    local(core)?;
    let (id, check) = target(core, p.run_id, p.attempt)?;
    terminal::read(core, id, p.lines, p.caller.as_deref(), Some(check)).await
}

pub(in crate::api) async fn run_send(core: Ctx<'_>, p: RunSendParams) -> Result<SendResult, RpcError> {
    local(core)?;
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::RunSend,
    )?;
    let timeout = wait_timeout(core, p.timeout)?;
    let (id, check) = target(core, p.run_id, p.attempt)?;
    terminal::send(
        core,
        id,
        SendParams {
            terminal: crate::terminals::address(id),
            text: p.text,
            force: p.force,
            only_if: p.only_if,
            wait: p.wait,
            timeout: p.timeout,
            caller: p.caller,
        },
        timeout,
        Some(check.as_ref()),
    )
    .await
}
