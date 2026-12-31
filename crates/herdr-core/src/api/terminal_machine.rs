use super::*;
use crate::api::orchestration::child::{ChildKillTarget, child_kill_plans, retire_agent, validate_command_idle};

pub(super) async fn templates_list(core: Ctx<'_>, _: Empty) -> Result<TemplatesResult, RpcError> {
    Ok(TemplatesResult { templates: crate::templates::list(&core.paths) })
}

pub(super) async fn terminal_list(core: Ctx<'_>, p: ListParams) -> Result<ListResult, RpcError> {
    // Asked from another machine: only ours. Two machines that added each
    // other would otherwise ask each other back until the timeout.
    let afar = from_afar(core);
    let (mut terminals, mut hidden_finished, machines) = {
        let mut st = core.lock();
        core.prune(&mut st);
        let matching: Vec<&Terminal> = st
            .reg
            .terminals
            .values()
            .filter(|t| p.labels.iter().all(|Label(k, v)| t.labels.get(k) == Some(v)))
            .collect();
        let hidden = if p.all { 0 } else { matching.iter().filter(|t| !t.is_live()).count() };
        let terminals: Vec<serde_json::Value> = matching
            .into_iter()
            .filter(|t| p.all || t.is_live())
            .cloned()
            .map(|t| {
                let mut record = json!(Public(t));
                if afar {
                    crate::remote::wire_parent(&st, &mut record);
                }
                record
            })
            .collect();
        let machines = if afar || p.on.is_some() { Vec::new() } else { st.machines.clone() };
        (terminals, hidden, machines)
    };
    // Each machine at once, each given a moment: a slow one never holds up the list.
    let asks: Vec<_> = machines
        .iter()
        .map(|m| {
            let (core, m, params) = (core.core.clone(), m.clone(), serde_json::to_value(&p).unwrap_or_default());
            tokio::spawn(async move {
                let ask = crate::remote::forward(&core, &m, "terminal.list", params);
                tokio::time::timeout(Duration::from_secs(3), ask).await.ok().and_then(Result::ok)
            })
        })
        .collect();
    for ask in asks {
        if let Ok(Some(r)) = ask.await {
            terminals.extend(r["terminals"].as_array().cloned().unwrap_or_default());
            hidden_finished += r["hidden_finished"].as_u64().unwrap_or(0) as usize;
        }
    }
    let machines = {
        let st = core.lock();
        machines.iter().map(|m| crate::remote::view(&st, m)).collect()
    };
    core.flush_observed().await?;
    Ok(ListResult { terminals, hidden_finished, machines })
}

pub(super) async fn terminal_get(core: Ctx<'_>, p: TerminalParams) -> Result<Public, RpcError> {
    let id = resolve(core, &p.terminal)?;
    core.saw(p.caller.as_deref(), id);
    let result = record(core, id).map(Public);
    core.flush_observed().await?;
    result
}

/// The kill and rm guard (I28): a terminal bound to an active run is refused
/// without `force`, naming the run and the command that owns the lifecycle.
/// The guard reads orchestration state and writes none of it; a forced call
/// proceeds on the shipped path, and the park arrives through the finish
/// observation the daemon already performs.
pub(super) fn guard_run_bound(core: &Core, id: u32, force: bool, action: &str) -> Result<(), RpcError> {
    if force {
        return Ok(());
    }
    let address = crate::terminals::address(id);
    let bound = {
        let st = core.lock();
        crate::orchestration::roles::active_run_for_terminal(&st.orchestration.core, &address)
    };
    let Some((run_id, attempt)) = bound else { return Ok(()) };
    let (command, why) = if action == "rm" {
        (format!("torcho run list --run-id {run_id}"), "removing it would forget a run whose lifecycle is still open")
    } else {
        (format!("torcho run cancel {run_id}"), "killing it would leave the run with an unknown exit fact")
    };
    Err(RpcError::new(
        "run_bound",
        format!("{address} is bound to active run {run_id} attempt {attempt}; {why}"),
        format!("use `{command}` for the run's lifecycle, or repeat with --force to proceed anyway"),
    ))
}

pub(super) fn guard_force_authority(
    core: &Core,
    id: u32,
    caller: Option<&str>,
    afar: bool,
    force: bool,
    action: &str,
) -> Result<(), RpcError> {
    if !force {
        return Ok(());
    }
    let address = crate::terminals::address(id);
    let st = core.lock();
    let Some((run_id, attempt)) =
        crate::orchestration::roles::active_run_for_terminal(&st.orchestration.core, &address)
    else {
        return Ok(());
    };
    let caller_is_run = caller.is_some_and(|caller| {
        crate::orchestration::roles::active_run_for_terminal(&st.orchestration.core, caller).is_some()
    });
    if afar || caller_is_run {
        return Err(RpcError::new(
            "denied",
            format!(
                "--force does not expand authority to {action} {address} bound to active run {run_id} attempt {attempt}"
            ),
            "run this from an authorized local operator session outside active runs",
        ));
    }
    Ok(())
}

pub(super) async fn terminal_kill(core: Ctx<'_>, p: TerminalForceParams) -> Result<TerminalKillResult, RpcError> {
    if !p.children.is_empty() {
        return kill_children(core, p).await;
    }
    let id = resolve(core, &p.terminal)?;
    guard_run_bound(core, id, p.force, "kill")?;
    guard_force_authority(core, id, p.caller.as_deref(), from_afar(core), p.force, "kill")?;
    if core.lock().reg.terminals.get(&id).is_some_and(|t| t.is_live()) {
        core.lock().killing.insert(id);
        core.kill(&[id]).await;
    }
    core.saw(p.caller.as_deref(), id); // covers the exit it caused
    let result = record(core, id).map(|terminal| TerminalKillResult::Terminal(Public(terminal)));
    core.flush_saved().await?;
    result
}

async fn kill_children(core: Ctx<'_>, p: TerminalForceParams) -> Result<TerminalKillResult, RpcError> {
    let plans = child_kill_plans(core.core, &p)?;
    let mut results = Vec::with_capacity(plans.len());
    for plan in plans {
        let outcome = match plan.target {
            Err(error) => Err(error),
            Ok(target) => retire_child(core, &p, target).await,
        };
        results.push(match outcome {
            Ok(result) => ChildKillItem { child: plan.child, ok: true, result: Some(result), error: None },
            Err(error) => {
                ChildKillItem { child: plan.child, ok: false, result: None, error: Some(ChildKillError::from(error)) }
            }
        });
    }
    core.flush_saved().await?;
    Ok(TerminalKillResult::Batch { results })
}

async fn retire_child(core: Ctx<'_>, p: &TerminalForceParams, target: ChildKillTarget) -> Result<Public, RpcError> {
    let terminal_id = match target {
        ChildKillTarget::Agent { agent_uuid, revision, terminal_id, .. } => {
            retire_agent(core.core, &agent_uuid, revision)?;
            terminal_id
        }
        ChildKillTarget::Command { node_uuid, terminal_id, .. } => {
            let st = core.lock();
            validate_command_idle(&st, &node_uuid, terminal_id)?;
            terminal_id
        }
    };
    if core.lock().reg.terminals.get(&terminal_id).is_some_and(|terminal| terminal.is_live()) {
        core.lock().killing.insert(terminal_id);
        core.kill(&[terminal_id]).await;
    }
    core.saw(p.caller.as_deref(), terminal_id);
    record(core, terminal_id).map(Public)
}

pub(super) async fn terminal_rm(core: Ctx<'_>, p: TerminalForceParams) -> Result<RemoveResult, RpcError> {
    let id = resolve(core, &p.terminal)?;
    guard_run_bound(core, id, p.force, "rm")?;
    guard_force_authority(core, id, p.caller.as_deref(), from_afar(core), p.force, "rm")?;
    {
        let mut st = core.lock();
        if st.reg.terminals.get(&id).is_some_and(|t| t.is_live()) {
            return Err(RpcError::new(
                "live",
                format!("{} is still running", crate::terminals::address(id)),
                format!("kill it first: hc kill {}", crate::terminals::address(id)),
            ));
        }
        core.remove(&mut st, id);
    }
    core.flush_saved().await?;
    Ok(RemoveResult { removed: crate::terminals::address(id) })
}

pub(super) async fn terminal_keep(core: Ctx<'_>, p: KeepParams) -> Result<Public, RpcError> {
    let id = resolve(core, &p.terminal)?;
    {
        let mut st = core.lock();
        let t = st.reg.terminals.get_mut(&id).expect("resolved");
        if !t.is_live() {
            return Err(RpcError::invalid_params("only live terminals can be kept"));
        }
        t.keep = p.keep;
        let lost = (!p.keep && t.holder.is_none()).then(|| t.reason.clone().unwrap_or_else(|| "holder_lost".into()));
        core.emit(&mut st, "keep", id, json!({"keep": p.keep}));
        if let Some(reason) = lost {
            core.record_finish(&mut st, id, proto::Exit { code: None, signal: None }, &reason);
            core.changed.notify_waiters();
        }
        core.save(&st);
    }
    let result = record(core, id).map(Public);
    core.flush_saved().await?;
    result
}

pub(super) async fn terminal_label(core: Ctx<'_>, p: LabelParams) -> Result<Public, RpcError> {
    let id = resolve(core, &p.terminal)?;
    {
        let mut st = core.lock();
        let was = st.reg.terminals.get(&id).cloned();
        st.reg.label(id, &labels(&p.labels))?;
        core.save(&st);
        let labels = serde_json::to_value(&st.reg.terminals[&id].labels).unwrap_or_default();
        core.emit_from(&mut st, "labels", id, json!({"labels": labels}), was.as_ref());
    }
    let result = record(core, id).map(Public);
    core.flush_saved().await?;
    result
}

pub(super) async fn terminal_label_assign(
    core: Ctx<'_>,
    p: LabelAssignParams,
) -> Result<crate::terminals::TerminalLabel, RpcError> {
    let id = crate::terminals::parse_id(&p.terminal)
        .filter(|&id| crate::terminals::address(id) == p.terminal)
        .ok_or_else(|| {
            RpcError::invalid_params(format!(
                "terminal {:?} must be a canonical local terminal identity (e.g. t7)",
                p.terminal
            ))
        })?;
    let assigned = {
        let mut st = core.lock();
        let was = st.reg.terminals.get(&id).cloned();
        let assigned = st.reg.assign_terminal_label(id, &p.space, p.label.as_deref(), p.source, p.owner.as_deref())?;
        core.save(&st);
        let label = serde_json::to_value(&assigned).unwrap_or_default();
        core.emit_from(&mut st, "labels", id, json!({"terminal_label": label}), was.as_ref());
        assigned
    };
    core.flush_saved().await?;
    Ok(assigned)
}

pub(super) async fn terminal_label_resolve(
    core: Ctx<'_>,
    p: LabelResolveParams,
) -> Result<crate::terminals::TerminalLabel, RpcError> {
    let st = core.lock();
    let id = st.reg.resolve_by_label(&p.space, &p.label)?;
    st.reg.resolve_terminal_label(id)
}

pub(super) async fn terminal_attach(core: Ctx<'_>, p: AttachParams) -> Result<AttachResult, RpcError> {
    let Some(conn) = core.conn else {
        return Err(RpcError::new(
            "needs_framed",
            "attach needs a framed connection",
            "send hello with framed: true first, or use `hc attach`",
        ));
    };
    let id = resolve(core, &p.terminal)?;
    let req = crate::viewers::AttachRequest {
        caller: p.caller.as_deref().and_then(crate::terminals::parse_id),
        observe: p.observe,
        resize_notifications: p.resize_notifications,
        size_control: p.size_control,
        history: p.history,
        size: (p.cols, p.rows),
        display: p.display,
        resumed: p.resumed,
    };
    let channel = core.attach(conn, id, req)?;
    Ok(AttachResult {
        channel,
        terminal: Public(record(core, id)?),
        resize_notifications: p.observe && p.resize_notifications && !p.size_control,
        size_control: p.size_control,
        automatic_input: true,
    })
}

pub(super) async fn machine_exec(core: Ctx<'_>, p: ExecParams) -> Result<ExecResult, RpcError> {
    crate::exec::run(core, p, from_afar(core)).await
}

pub(super) fn from_afar(core: Ctx<'_>) -> bool {
    core.conn.is_some_and(|conn| conn.network || conn.peer_id.get().is_some())
}

pub(super) async fn file_read(core: Ctx<'_>, p: FileReadParams) -> Result<FileReadResult, RpcError> {
    let afar = from_afar(core);
    guard_raw_file_access(core, &p.at, afar, "read", false)?;
    blocking(move || crate::files::read(p, afar)).await
}

pub(super) async fn file_write(core: Ctx<'_>, p: FileWriteParams) -> Result<FileResult, RpcError> {
    let afar = from_afar(core);
    guard_raw_file_access(core, &p.at, afar, "write", true)?;
    blocking(move || crate::files::write(p, afar)).await
}

pub(super) async fn file_edit(core: Ctx<'_>, p: FileEditParams) -> Result<FileResult, RpcError> {
    let afar = from_afar(core);
    guard_raw_file_access(core, &p.at, afar, "edit", true)?;
    blocking(move || crate::files::edit(p, afar)).await
}

fn guard_raw_file_access(
    core: Ctx<'_>,
    at: &crate::api::FileAt,
    afar: bool,
    operation: &str,
    write: bool,
) -> Result<(), RpcError> {
    let target = std::path::Path::new(&crate::exec::folder(at.cwd.as_deref(), afar)).join(&at.path);
    let st = core.lock();
    st.orchestration.core.guard_raw_file_inside_worktree(&target, operation)?;
    if write && target.is_absolute() {
        st.orchestration.core.guard_raw_write_inside_verifier_worktree(&target, |agent_uuid| {
            st.orchestration
                .core
                .state()
                .agents
                .get(agent_uuid)
                .and_then(|agent| super::orchestration::handles::bound_agent_label(&st.reg.terminals, agent))
        })?;
    }
    Ok(())
}

pub(super) async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> Result<T, RpcError> + Send + 'static,
) -> Result<T, RpcError> {
    tokio::task::spawn_blocking(f).await.map_err(|e| RpcError::internal(e.to_string()))?
}

pub(super) async fn terminal_keys(core: Ctx<'_>, p: KeysParams) -> Result<KeysResult, RpcError> {
    let id = resolve(core, &p.terminal)?;
    let (status, turn) = core.keys(id, &p.keys).await?;
    core.saw(p.caller.as_deref(), id);
    core.flush_observed().await?;
    Ok(KeysResult { status, turn })
}

pub(super) async fn terminal_interrupt(core: Ctx<'_>, p: InterruptParams) -> Result<InterruptResult, RpcError> {
    use crate::input::Interrupted;
    let timeout = seconds(p.timeout)?.unwrap_or(Duration::from_secs(10));
    if p.child.is_some() && !p.terminal.is_empty() {
        return Err(RpcError::invalid_params("child and terminal are mutually exclusive"));
    }
    let id = match p.child.as_deref() {
        Some(child) => match crate::api::orchestration::child::child_io_target(
            core,
            child,
            p.run_capability.as_deref(),
            p.run_generation,
        )? {
            crate::api::orchestration::child::ChildIoTarget::Run { terminal_id, .. }
            | crate::api::orchestration::child::ChildIoTarget::Terminal { terminal_id, .. } => terminal_id,
        },
        None => resolve(core, &p.terminal)?,
    };
    let (outcome, key) = core.interrupt(id, timeout).await?;
    let outcome = match outcome {
        Interrupted::Stopped => "stopped",
        Interrupted::Exited => "exited",
        Interrupted::StillWorking => "still_working",
        Interrupted::Unknown => "unknown",
    };
    core.flush_observed().await?;
    Ok(InterruptResult { outcome: outcome.into(), key })
}

pub(super) async fn events_subscribe(core: Ctx<'_>, p: SubscribeParams) -> Result<SubscribeResult, RpcError> {
    use crate::events::{Filter, Sink};
    // A terminal on a machine is named as it is here; one here, by its id.
    let address = |t: &str| {
        if let Some((prefix, local)) = t.split_once('/')
            && let Some(m) = crate::remote::outbound(&core.lock(), prefix, false)
        {
            return Ok(format!("{}/{local}", m.name));
        }
        resolve(core, t).map(crate::terminals::address)
    };
    let terminal = p.terminal.as_deref().map(address).transpose()?;
    let children_of = p.children_of.as_deref().map(address).transpose()?;
    let filter = Filter { terminal, children_of, labels: labels(&p.labels), docs: p.docs, here_only: from_afar(core) };
    let (sink, channel) = match (core.conn, core.plain) {
        (Some(conn), _) => {
            let channel = conn.new_channel();
            conn.with(|out| out.open(channel));
            (Sink::Framed { conn: conn.clone(), channel }, Some(channel))
        }
        (None, Some(slot)) => {
            let (tx, rx) = tokio::sync::mpsc::channel(crate::events::PLAIN_QUEUE);
            let behind = Arc::new(std::sync::atomic::AtomicBool::new(false));
            *slot.lock().unwrap_or_else(|p| p.into_inner()) =
                Some(PlainSub { rx, behind: behind.clone(), filter: filter.clone() });
            (Sink::Plain { tx, behind }, None)
        }
        (None, None) => return Err(RpcError::internal("no connection to deliver events on")),
    };
    let (seq, terminals) = {
        let mut st = core.lock();
        let terminals = core.matching(&st, &filter);
        core.subscribe(&mut st, filter, sink);
        (st.events.seq, terminals)
    };
    if let (Some(channel), Some(conn)) = (channel, core.conn)
        && !conn.network
    {
        crate::server::heartbeat(core.core.clone(), conn.clone(), channel);
    }
    Ok(SubscribeResult { seq, terminals, channel })
}

/// A machine name that is free: valid, not another machine's, not this core's own.
pub(super) fn free_name(core: &Core, st: &crate::runtime::State, name: &str, id: Option<&str>) -> Result<(), RpcError> {
    crate::addr::check_name(name)?;
    if crate::remote::name_taken(core, st, name) {
        return Err(RpcError::new(
            "name_taken",
            format!("{name:?} is already a machine here"),
            "pick another with --name",
        ));
    }
    if id.is_some_and(|id| crate::remote::peer_conflict(st, id, name)) {
        return Err(RpcError::new(
            "name_taken",
            format!("a machine that dialed in already goes by {name:?} here"),
            "pick another with --name",
        ));
    }
    Ok(())
}

pub(super) async fn machine_add(core: Ctx<'_>, p: MachineAddParams) -> Result<crate::machines::Machine, RpcError> {
    let (target, via) = match (p.target, p.via) {
        (Some(target), None) => (crate::machines::ssh_target(target), false),
        (None, Some(command)) => (command, true),
        _ => return Err(RpcError::invalid_params("give either target or via")),
    };
    let to = crate::machines::Reach { target: &target, via };
    crate::machines::check_target(to)?;
    if let Some(session) = &p.session {
        crate::addr::check_name(session)?;
    }
    let name = |st: &crate::runtime::State, id: Option<&str>| match &p.name {
        Some(name) => free_name(core, st, name, id).map(|_| name.clone()),
        None => (!via)
            .then(|| crate::machines::default_name(&target, |name| free_name(core, st, name, id).is_err()))
            .flatten()
            .ok_or_else(|| {
                RpcError::invalid_params(format!("can't make a name from {target:?}")).with_hint("give one with --name")
            }),
    };
    name(&core.lock(), None)?;
    let hello = crate::machines::hello(&core.paths, to, p.session.as_deref()).await?;
    let text = |k: &str| hello["core"][k].as_str().unwrap_or_default().to_string();
    let id = text("id");
    if core.network().is_some_and(|net| net.has_core(&id)) {
        return Err(RpcError::new("already_added", "that core already belongs to this network", "hc machine ls"));
    }
    let mut st = core.lock();
    let machine = crate::machines::Machine {
        name: name(&st, Some(&id))?,
        target,
        via,
        temporary: p.temporary,
        session: p.session,
        id,
        host: text("name"),
        version: hello["version"].as_str().unwrap_or_default().into(),
        keeps_running_after_logout: hello["keeps_running_after_logout"].as_bool(),
        logout_linger_user: hello["logout_linger_user"].as_str().map(String::from),
    };
    if machine.id == core.info.id {
        return Err(RpcError::invalid_params(format!("{} is this core", machine.target))
            .with_hint("add another machine, or another --session"));
    }
    if let Some(m) = st.machines.iter().find(|m| m.id == machine.id) {
        // Reached another way yet the same core: a copy of that machine's disk
        // whose system kept its machine id (some container images).
        if (m.target.as_str(), m.via) != (machine.target.as_str(), machine.via) {
            return Err(RpcError::new(
                "already_added",
                format!("{} answers as {}'s core: it looks like a copy of {}", machine.target, m.name, m.name),
                "on the copy, stop hc and delete its core.json in hc's state folder, then add it again",
            ));
        }
        return Err(RpcError::new(
            "already_added",
            format!("that core is already added as {}", m.name),
            format!("rename it: hc machine rename {} <name>", m.name),
        ));
    }
    st.machines.push(machine.clone());
    crate::remote::assign_peer_name(core, &mut st, &machine.id, &machine.name);
    crate::machines::save(&core.paths.state, &st.machines);
    drop(st);
    crate::remote::keep_up(core.core, machine.id.clone());
    if let Some(net) = core.network() {
        net.sync_machines(core.core);
    }
    Ok(machine)
}
