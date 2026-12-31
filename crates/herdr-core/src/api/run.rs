//! `terminal.run`: start a program or template, and with `wait` see it through like a shell.

use super::*;

#[derive(Default)]
pub(super) struct RoleCarrier {
    pub body: String,
    pub skills: Vec<std::path::PathBuf>,
    pub role_file: Option<std::path::PathBuf>,
    pub sandbox_plan: Option<crate::orchestration::sandbox::SandboxPlan>,
    /// Fork launch arguments the adapter appends to argv at launch.
    pub fork: Option<crate::orchestration::role_adapters::ForkLaunch>,
}

pub(super) fn apply_sandbox_plan(
    argv: &mut Vec<String>,
    env: &mut BTreeMap<String, String>,
    plan: Option<&crate::orchestration::sandbox::SandboxPlan>,
    sandbox_bin: Option<&std::path::Path>,
) -> Result<(), RpcError> {
    let Some(plan) = plan else {
        return Ok(());
    };
    let wrapped = crate::platform::sandbox::wrap_command(plan, argv, sandbox_bin)?;
    *argv = wrapped.argv;
    for (key, value) in wrapped.env_overrides {
        env.insert(key, value);
    }
    Ok(())
}

pub(crate) const KIND_SPAWN_AMBIGUOUS: &str = "spawn_ambiguous";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PreallocatedSpawnCheck {
    ReadyToSpawn,
    AlreadyPresent,
    ConfirmedAbsent,
    Ambiguous,
}

pub(crate) fn classify_preallocated_spawn(
    runtime_terminal: Option<&Terminal>,
    holder_registry_known: bool,
    in_holder_registry: bool,
    pending_in_flight: bool,
    is_recovery: bool,
) -> PreallocatedSpawnCheck {
    if in_holder_registry || runtime_terminal.is_some_and(|t| t.is_live() && t.pid.is_some()) {
        return PreallocatedSpawnCheck::AlreadyPresent;
    }
    if pending_in_flight || !holder_registry_known {
        return PreallocatedSpawnCheck::Ambiguous;
    }
    match runtime_terminal {
        None => PreallocatedSpawnCheck::ConfirmedAbsent,
        Some(t) if !t.is_live() => PreallocatedSpawnCheck::ConfirmedAbsent,
        Some(t) if t.pid.is_none() && t.reason.as_deref() == Some("spawn_pending") => {
            if is_recovery {
                PreallocatedSpawnCheck::ConfirmedAbsent
            } else {
                PreallocatedSpawnCheck::ReadyToSpawn
            }
        }
        Some(_) => PreallocatedSpawnCheck::Ambiguous,
    }
}

#[cfg(test)]
pub(crate) fn inspect_preallocated_spawn(
    st: &crate::runtime::State,
    id: u32,
    holder_registry_ids: Option<&std::collections::HashSet<u32>>,
    is_recovery: bool,
) -> PreallocatedSpawnCheck {
    let runtime_terminal = st.reg.terminals.get(&id);
    let in_holder_registry = holder_registry_ids.is_some_and(|ids| ids.contains(&id));
    let holder_registry_known = match holder_registry_ids {
        None => false,
        Some(_) => match runtime_terminal {
            Some(t) if t.is_live() && t.pid.is_none() => t
                .holder
                .as_deref()
                .is_some_and(|inst| !st.disconnected.contains_key(inst) && st.holders.iter().any(|l| l.instance == inst)),
            _ => true,
        },
    };
    classify_preallocated_spawn(
        runtime_terminal,
        holder_registry_known,
        in_holder_registry,
        st.pending.contains_key(&id),
        is_recovery,
    )
}

pub(crate) async fn reserve_terminal_id(core: &Core) -> Result<u32, RpcError> {
    let id = {
        let mut st = core.lock();
        not_stopping(&st)?;
        let id = st.reg.reserve_id()?;
        core.save(&st);
        id
    };
    core.flush_saved().await?;
    crate::paths::sync_dir(Some(&core.paths.state)).map_err(|e| {
        RpcError::new(
            "unavailable",
            format!("cannot sync terminal state directory: {e}"),
            "check disk state before starting the terminal",
        )
    })?;
    Ok(id)
}

pub(super) async fn terminal_run(core: Ctx<'_>, p: RunParams) -> Result<RunResult, RpcError> {
    terminal_run_with_role(core, p, RoleCarrier::default()).await
}

pub(super) async fn terminal_run_with_role(
    core: Ctx<'_>,
    p: RunParams,
    role: RoleCarrier,
) -> Result<RunResult, RpcError> {
    terminal_run_inner(core, p, role, None, BTreeMap::new()).await
}

#[allow(dead_code)]
pub(super) async fn terminal_run_preallocated(
    core: Ctx<'_>,
    p: RunParams,
    role: RoleCarrier,
    preallocated_id: u32,
    ephemeral_env: BTreeMap<String, String>,
) -> Result<RunResult, RpcError> {
    terminal_run_inner(core, p, role, Some(preallocated_id), ephemeral_env).await
}

async fn terminal_run_inner(
    core: Ctx<'_>,
    mut p: RunParams,
    role: RoleCarrier,
    preallocated_id: Option<u32>,
    ephemeral_env: BTreeMap<String, String>,
) -> Result<RunResult, RpcError> {
    // A template is found only by template lookup, never by terminal name.
    let template = match p.argv.first() {
        Some(name) => crate::templates::load(&core.paths, name)?,
        None => None,
    };
    let task = p.argv.get(1..).unwrap_or(&[]).join(" ");
    let prompt = p.prompt.take().filter(|text| !text.trim().is_empty());
    let role_body = super::orchestration::role_mount::first_message_role_body(&role.body, role.role_file.as_deref());
    let first = if template.is_some() || prompt.is_some() {
        Some(crate::templates::first_message_parts(
            template.as_ref().map(|t| t.body.as_str()),
            &role_body,
            prompt.as_deref().unwrap_or(&task),
        ))
    } else {
        None
    };
    let adapter_input = crate::orchestration::role_adapters::AdapterInput {
        role_file: role.role_file.as_deref(),
        skills: &role.skills,
        fork: role.fork.clone(),
    };
    match (&template, p.line.take(), p.argv.is_empty()) {
        // A shell line (VAR=value prefixes, quotes, ~); sh replaces itself with a single command.
        (Some(t), None, _) => {
            let command = match crate::orchestration::role_adapters::adapt(
                crate::orchestration::role_adapters::Invocation::Command(&t.command),
                &adapter_input,
            ) {
                crate::orchestration::role_adapters::AdaptedProgram::Command(command) => command,
                crate::orchestration::role_adapters::AdaptedProgram::Argv(_) => t.command.clone(),
            };
            p.argv = vec!["sh".into(), "-c".into(), command];
        }
        // The shell is this machine's: the caller may be on another kind.
        (None, Some(line), true) => p.argv = crate::platform::shell_line(&line),
        (None, None, true) => p.argv = crate::config::load(&core.paths.config)?.shell()?,
        (None, None, false) => {
            let original = std::mem::take(&mut p.argv);
            p.argv = match crate::orchestration::role_adapters::adapt(
                crate::orchestration::role_adapters::Invocation::Argv(&original),
                &adapter_input,
            ) {
                crate::orchestration::role_adapters::AdaptedProgram::Argv(argv) => argv,
                crate::orchestration::role_adapters::AdaptedProgram::Command(_) => original,
            };
        }
        _ => return Err(RpcError::invalid_params("give argv or line, not both")),
    }
    let quiet_ready = template.as_ref().is_some_and(|t| t.ready_when_quiet);
    let caller = p.caller.clone();
    let timeout = if p.wait { Some(wait_timeout(core, p.timeout)?) } else { None }; // checked before it starts
    if p.wait {
        // A pager in a real terminal waits for a person: a waited run would hang on it.
        for pager in ["PAGER", "GIT_PAGER", "GH_PAGER"] {
            p.env.insert(pager.into(), "cat".into());
        }
    }
    // Wrap only the PTY child command after adapter transforms, never core or holder.
    apply_sandbox_plan(&mut p.argv, &mut p.env, role.sandbox_plan.as_ref(), None)?;
    let (mut started, removal) = start(core, p, template, preallocated_id, ephemeral_env).await?;
    if started.parent.as_ref().is_some_and(|p| p.contains('/')) && from_afar(core) {
        started.parent = caller.clone();
    }
    let id = started.id();
    let first_message = match first.filter(|text| !text.is_empty()) {
        Some(text) => Some(core.first_message(id, quiet_ready, &text, caller.as_deref()).await),
        None => None,
    };
    if let Some(failed) = first_message.as_ref().filter(|f| !f.sent) {
        let mut st = core.lock();
        if let Some(t) = st.reg.terminals.get_mut(&id) {
            t.first_message = Some(failed.clone());
            core.save(&st);
        }
    }
    let waited = match timeout {
        None => Ok((None, None)),
        Some(timeout) => {
            // A template's task: wait for the turn it started, not the idle before it.
            let after_turn = first_message.as_ref().and_then(|f| f.turn);
            let spec = WaitSpec { output: None, timeout, after_turn };
            tokio::select! {
                biased;
                () = crate::server::request_cancelled() => Err(crate::server::cancelled()),
                r = watch(core, caller.clone(), id, spec) => {
                    let full_screen = core.lock().screens.get(&id).is_some_and(|s| s.alt_screen());
                    let read = ReadParams {
                        terminal: crate::terminals::address(id),
                        caller: None,
                        lines: if full_screen { 0 } else { FINISHED_LINES },
                    };
                    let text = tail(terminal_read(core, read).await.map(|r| r.text).unwrap_or_default(), id);
                    has_seen(core, caller.as_deref(), id);
                    Ok((Some(r), Some(text)))
                }
            }
        }
    };
    drop(removal);
    core.flush_saved().await?;
    let (wait, output) = waited?;
    Ok(RunResult { terminal: Public(started), first_message, wait, output })
}

/// Output a run hands back: at most `RUN_OUTPUT` bytes, whole lines from the
/// end (errors are at the end), saying where the rest is.
pub(crate) fn tail(text: String, id: u32) -> String {
    const RUN_OUTPUT: usize = 50_000;
    if text.len() <= RUN_OUTPUT {
        return text;
    }
    let mut from = text.len() - RUN_OUTPUT;
    while !text.is_char_boundary(from) {
        from += 1;
    }
    let from = text[from..].find('\n').map_or(from, |at| from + at + 1);
    format!(
        "[hc] earlier output cut: hc read {} --lines {FINISHED_LINES}\n{}",
        crate::terminals::address(id),
        &text[from..]
    )
}

/// A stopping core starts nothing: whatever it started now would outlive the stop.
pub(crate) fn not_stopping(st: &crate::runtime::State) -> Result<(), RpcError> {
    match st.stopping {
        true => Err(RpcError::new("unavailable", "the core is stopping", "run it again once it has stopped")),
        false => Ok(()),
    }
}

struct RemoveAfterRun<'a> {
    core: &'a Core,
    id: u32,
}

impl Drop for RemoveAfterRun<'_> {
    fn drop(&mut self) {
        let mut st = self.core.lock();
        st.waited_removals.remove(&self.id);
        if st.reg.terminals.get(&self.id).is_some_and(|t| !t.is_live()) {
            self.core.remove(&mut st, self.id);
        }
    }
}

async fn start<'a>(
    core: &'a Arc<Core>,
    p: RunParams,
    template: Option<crate::templates::Template>,
    preallocated_id: Option<u32>,
    ephemeral_env: BTreeMap<String, String>,
) -> Result<(Terminal, Option<RemoveAfterRun<'a>>), RpcError> {
    not_stopping(&core.lock())?;
    core.ensure_holder().await.map_err(|e| {
        RpcError::new(
            "unavailable",
            format!("no holder: {e}"),
            "run hc server restart on this machine, then retry; see holder.log and core.log in the state directory",
        )
    })?;
    let settings = crate::config::load(&core.paths.config)?;
    let (cols, rows) = match p.size {
        Some(size) if size.cols > 0 && size.rows > 0 => (size.cols, size.rows),
        Some(_) => return Err(RpcError::invalid_params("size.cols and size.rows must be at least 1")),
        None => settings.headless()?,
    };
    // A caller on another machine has no folder here: home, then.
    let from_afar = p.caller.as_deref().is_some_and(|c| c.contains('/'));
    let cwd = crate::exec::folder(p.cwd.as_deref(), from_afar);
    let mut env = child_env(crate::platform::program_env().await, p.env.clone());
    let identity = terminal_identity(&env);
    for (key, value) in ephemeral_env {
        env.insert(key, value);
    }
    // Set once, at start: an explicit parent, else the calling terminal.
    let parent = match (&p.parent, &p.caller) {
        (Some(parent), _) => Some(crate::terminals::address(resolve(core, parent)?)),
        // Started from a terminal on the machine that dialed in: `desktop/t3`.
        (None, Some(caller)) if !p.no_parent && from_afar => {
            caller.split_once('/').and_then(|(_, t)| crate::terminals::parse_id(t)).map(|_| caller.clone())
        }
        (None, Some(caller)) if !p.no_parent => crate::terminals::parse_id(caller)
            .filter(|id| core.lock().reg.terminals.contains_key(id))
            .map(crate::terminals::address),
        _ => None,
    };
    let wait_rm = p.wait && p.rm;
    let (id, rx) = match preallocated_id {
        None => {
            let mut st = core.lock();
            not_stopping(&st)?;
            let instance = st
                .current()
                .ok_or_else(|| {
                    RpcError::new(
                        "unavailable",
                        "no holder: the holder disconnected before the terminal could start",
                        "retry; if it keeps failing, run hc server restart on this machine and check holder.log",
                    )
                })?
                .instance
                .clone();
            let new = NewTerminal {
                template,
                die_with_parent: parent.is_some() && !p.outlive_parent,
                parent: parent.map(|p| crate::remote::display_address(&st, &p)),
                notify: !p.no_notify,
                rm: p.rm,
                keep: p.keep,
                name: p.name,
                labels: labels(&p.labels),
                argv: p.argv.clone(),
                cwd: cwd.clone(),
                cols,
                rows,
                sized: p.size.is_some(),
                identity: identity.clone(),
            };
            let id = st.reg.create(new, now_ms())?;
            let mut screen = ghostty_vt::Terminal::new(cols, rows, settings.history_bytes());
            screen.set_xtversion(&identity);
            if let Some(display) = &p.display {
                display.apply(&mut screen);
            }
            st.screens.insert(id, screen);
            let resume = crate::resume::Resume::new(&core.paths.state);
            let (env, scope) = terminal_env(core, id, &cwd, env, resume.as_ref());
            let terminal = st.reg.terminals.get_mut(&id).expect("just created");
            terminal.scope = Some(scope);
            terminal.resume = resume;
            terminal.restart_env = p.env;
            terminal.holder = Some(instance);
            let (tx, rx) = tokio::sync::oneshot::channel();
            st.pending.insert(id, tx);
            if wait_rm {
                st.waited_removals.insert(id);
            }
            let spawn = proto::Spawn { argv: p.argv, env, cwd, cols, rows };
            // Queue the snapshot before spawning; the next start kills any unrecorded spawn.
            core.save(&st);
            st.link(id).expect("assigned holder").send(&proto::json_frame(proto::SPAWN, id, &spawn));
            (id, rx)
        }
        Some(reserved_id) => {
            let (instance, spawn) = {
                let mut st = core.lock();
                not_stopping(&st)?;
                let instance = st
                    .current()
                    .ok_or_else(|| {
                        RpcError::new(
                            "unavailable",
                            "no holder: the holder disconnected before the terminal could start",
                            "retry; if it keeps failing, run hc server restart on this machine and check holder.log",
                        )
                    })?
                    .instance
                    .clone();
                let new = NewTerminal {
                    template,
                    die_with_parent: parent.is_some() && !p.outlive_parent,
                    parent: parent.map(|p| crate::remote::display_address(&st, &p)),
                    notify: !p.no_notify,
                    rm: p.rm,
                    keep: p.keep,
                    name: p.name,
                    labels: labels(&p.labels),
                    argv: p.argv.clone(),
                    cwd: cwd.clone(),
                    cols,
                    rows,
                    sized: p.size.is_some(),
                    identity: identity.clone(),
                };
                let id = st.reg.create_with_id(reserved_id, new, now_ms())?;
                let mut screen = ghostty_vt::Terminal::new(cols, rows, settings.history_bytes());
                screen.set_xtversion(&identity);
                if let Some(display) = &p.display {
                    display.apply(&mut screen);
                }
                st.screens.insert(id, screen);
                let resume = crate::resume::Resume::new(&core.paths.state);
                let (env, scope) = terminal_env(core, id, &cwd, env, resume.as_ref());
                let terminal = st.reg.terminals.get_mut(&id).expect("just created");
                terminal.scope = Some(scope);
                terminal.resume = resume;
                terminal.restart_env = p.env;
                terminal.holder = Some(instance.clone());
                terminal.reason = Some("spawn_pending".into());
                // Persist terminal identity and launch intent synchronously before sending SPAWN.
                core.save(&st);
                (instance, proto::Spawn { argv: p.argv, env, cwd, cols, rows })
            };
            core.flush_saved().await?;
            crate::paths::sync_dir(Some(&core.paths.state)).map_err(|e| {
                RpcError::new(
                    "unavailable",
                    format!("cannot sync terminal state directory: {e}"),
                    "check disk state before retrying",
                )
            })?;
            let mut st = core.lock();
            not_stopping(&st)?;
            let holder_matches = st
                .reg
                .terminals
                .get(&reserved_id)
                .is_some_and(|t| t.holder.as_deref() == Some(instance.as_str()))
                && !st.disconnected.contains_key(&instance)
                && st.holders.iter().any(|l| l.instance == instance);
            let check = classify_preallocated_spawn(
                st.reg.terminals.get(&reserved_id),
                holder_matches,
                false,
                st.pending.contains_key(&reserved_id),
                false,
            );
            if check != PreallocatedSpawnCheck::ReadyToSpawn {
                return Err(RpcError::new(
                    KIND_SPAWN_AMBIGUOUS,
                    format!("preallocated terminal {} is not safe to spawn: {check:?}", crate::terminals::address(reserved_id)),
                    "inspect runtime and holder registries before retrying",
                ));
            }
            let (tx, rx) = tokio::sync::oneshot::channel();
            st.pending.insert(reserved_id, tx);
            if wait_rm {
                st.waited_removals.insert(reserved_id);
            }
            st.link(reserved_id).expect("assigned holder").send(&proto::json_frame(proto::SPAWN, reserved_id, &spawn));
            (reserved_id, rx)
        }
    };
    let removal = if wait_rm { Some(RemoveAfterRun { core, id }) } else { None };
    let spawn_ms = std::env::var("HC_SPAWN_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(10_000);
    let spawned = tokio::time::timeout(Duration::from_millis(spawn_ms), rx).await;
    match spawned {
        // As it was when it started: with --rm it may already be gone.
        Ok(Ok(Ok(started))) => Ok((started, removal)),
        other => {
            if preallocated_id.is_some() {
                let is_explicit_failure = matches!(&other, Ok(Ok(Err(_))));
                {
                    let mut st = core.lock();
                    st.pending.remove(&id);
                    if is_explicit_failure {
                        st.screens.remove(&id);
                        st.reg.finish(id, None, None, "spawn_failed", now_ms());
                    } else if let Some(t) = st.reg.terminals.get_mut(&id)
                        && t.is_live()
                        && t.pid.is_none()
                    {
                        t.reason = Some("spawn_pending".into());
                    }
                    core.save(&st);
                }
                let _ = core.flush_saved().await;
                let _ = crate::paths::sync_dir(Some(&core.paths.state));
                return match other {
                    Ok(Ok(Err(e))) => Err(RpcError::new("spawn_failed", e, "check the program name and cwd")),
                    _ => Err(RpcError::new(
                        KIND_SPAWN_AMBIGUOUS,
                        "the holder did not confirm spawn; outcome is ambiguous",
                        "inspect runtime and holder registries before retrying",
                    )),
                };
            }
            let mut st = core.lock();
            st.pending.remove(&id);
            let keep = st.reg.terminals.get(&id).is_some_and(|t| {
                t.keep && t.is_live() && (t.reason.is_some() || t.pid.is_some() || !matches!(&other, Ok(Ok(Err(_)))))
            });
            if keep {
                let t = st.reg.terminals.get_mut(&id).expect("kept live record");
                if t.pid.is_none() && t.reason.is_none() {
                    t.reason = Some("spawn_pending".into());
                    core.save(&st);
                }
            } else {
                st.screens.remove(&id);
                core.remove(&mut st, id);
            }
            let error = match other {
                Ok(Ok(Err(e))) => e,
                _ => "the holder did not answer".into(),
            };
            Err(RpcError::new("spawn_failed", error, "check the program name and cwd"))
        }
    }
}

/// Per-program runtime fields, shared by initial runs and replacement shells.
pub(crate) fn terminal_env(
    core: &Core,
    id: u32,
    cwd: &str,
    mut env: BTreeMap<String, String>,
    resume: Option<&crate::resume::Resume>,
) -> (BTreeMap<String, String>, String) {
    env.insert("HC_TERMINAL_ID".into(), crate::terminals::address(id));
    env.insert("HC_TERMINAL_SOCKET".into(), core.paths.socket.display().to_string());
    let scope = crate::sweep::token();
    env.insert(crate::sweep::VAR.into(), scope.clone());
    // Preserve the requested spelling, including symlinks.
    env.insert("PWD".into(), cwd.into());
    if let Some(resume) = resume {
        env.insert(crate::resume::TOKEN.into(), resume.token().into());
    }
    (env, scope)
}

pub(crate) fn terminal_identity(env: &BTreeMap<String, String>) -> String {
    format!(
        "{} {}",
        env.get("TERM_PROGRAM").map_or("", String::as_str),
        env.get("TERM_PROGRAM_VERSION").map_or("", String::as_str)
    )
    .trim()
    .to_string()
}

/// The core's environment with its own terminal identity and explicit client overrides.
pub(crate) fn child_env(base: BTreeMap<String, String>, extra: BTreeMap<String, String>) -> BTreeMap<String, String> {
    let identity_key =
        |key: &str| IDENTITY_VARS.iter().copied().find(|name| crate::platform::environment_key_eq(key.as_ref(), name));
    let mut env: BTreeMap<String, String> = base
        .into_iter()
        .filter(|(k, _)| {
            identity_key(k).is_none()
                && !["HC_TERMINAL_ID", crate::sweep::VAR, crate::sweep::RUNTIME].contains(&k.as_str())
        })
        .collect();
    env.insert("TERM".into(), "xterm-256color".into());
    env.insert("COLORTERM".into(), "truecolor".into());
    env.insert("TERM_PROGRAM".into(), "ghostty".into());
    let extra = extra.into_iter().map(|(key, value)| (identity_key(&key).map_or(key, str::to_owned), value)).collect();
    crate::platform::merge_env(&mut env, extra);
    env.retain(|key, _| {
        !crate::platform::resume_env(key.as_ref())
            && !crate::platform::environment_key_eq(key.as_ref(), crate::orchestration::identity::COORDINATOR_TOKEN)
            && !crate::platform::environment_key_eq(key.as_ref(), "HC_ORCH_COORDINATOR_TOKEN")
    });
    if let Ok(session) = std::env::var("HC_SESSION") {
        env.insert("HC_SESSION".into(), session);
    }
    if let Some(lang) = crate::locale::for_programs(&env) {
        env.insert("LANG".into(), lang); // a core started from Finder has none
    }
    if env.get("TERM_PROGRAM").is_some_and(|p| p == "herdr") {
        env.insert("TERM_PROGRAM".into(), "ghostty".into());
        env.remove("TERM_PROGRAM_VERSION"); // the version belonged to whatever we replaced
    }
    if env.get("TERM_PROGRAM").is_some_and(|p| p == "ghostty") {
        env.entry("TERM_PROGRAM_VERSION".into()).or_insert_with(|| ghostty_vt::VERSION.into());
    }
    env
}

#[cfg(test)]
mod tests {
    #[test]
    fn child_env_replaces_herdr_and_preserves_an_explicit_empty_ghostty_version() {
        let (program, version) = if cfg!(windows) {
            ("term_program", "term_program_version")
        } else {
            ("TERM_PROGRAM", "TERM_PROGRAM_VERSION")
        };
        for (name, requested, expected) in [("herdr", "0.9.3", ghostty_vt::VERSION), ("ghostty", "", "")] {
            let overrides = [(program.into(), name.into()), (version.into(), requested.into())].into();
            let env = super::child_env(Default::default(), overrides);
            assert_eq!(env["TERM_PROGRAM"], "ghostty");
            assert_eq!(env["TERM_PROGRAM_VERSION"], expected);
        }
    }

    #[test]
    fn client_environment_cannot_override_the_resume_token() {
        let mut overrides = std::collections::BTreeMap::from([(crate::resume::TOKEN.into(), "client".into())]);
        if cfg!(windows) {
            overrides.insert("osc7577_token".into(), "client".into());
        }
        let env = super::child_env(Default::default(), overrides);
        assert!(!env.keys().any(|key| key.eq_ignore_ascii_case(crate::resume::TOKEN)));
    }

    #[test]
    fn a_long_output_keeps_whole_lines_from_its_end_even_mid_character() {
        let text = "é".repeat(30_000) + "\nlast line";
        let cut = super::tail(text, 7);
        assert!(cut.starts_with("[hc] earlier output cut: hc read t7") && cut.ends_with("\nlast line"));
        assert_eq!(super::tail("short".into(), 7), "short");
    }

    #[test]
    fn apply_sandbox_plan_passes_none_through_and_fails_closed_when_binary_missing() {
        use crate::orchestration::authority::{EffectivePermissionSnapshot, PermissionRule, PermissionTier, Principal};
        use crate::orchestration::sandbox::{
            KIND_SANDBOX_UNAVAILABLE, SandboxMode, SandboxOptions, SandboxPlan, SandboxRuntimePaths,
        };
        use crate::orchestration::types::ReadOnlyPermissionSnapshot;
        use std::path::{Path, PathBuf};

        let mut argv = vec!["sh".into(), "-c".into(), "true".into()];
        let mut env = std::collections::BTreeMap::new();
        super::apply_sandbox_plan(&mut argv, &mut env, None, None).unwrap();
        assert_eq!(argv, vec!["sh", "-c", "true"]);
        assert!(env.is_empty());

        let paths = SandboxRuntimePaths {
            workspace_dir: PathBuf::from("/private/tmp/wt-1"),
            git_dir: PathBuf::from("/private/tmp/repo/.git/worktrees/wt-1"),
            git_common_dir: PathBuf::from("/private/tmp/repo/.git"),
            target_dir: PathBuf::from("/Volumes/LEGION_PSSD/toolchain/target/shared"),
            rustup_home: PathBuf::from("/Volumes/LEGION_PSSD/toolchain/rustup"),
            cargo_home: PathBuf::from("/Volumes/LEGION_PSSD/toolchain/cargo"),
            cargo_registry_dir: None,
            cargo_window_lock: None,
            sandbox_tmpdir: PathBuf::from("/private/tmp/run-tmp-1"),
            state_root: PathBuf::from("/Users/u/.local/state/herdr-core"),
            coordinator_token: PathBuf::from("/Users/u/.config/torcho/coordinator.token"),
            role_file: PathBuf::from("/Users/u/.local/state/herdr-core/default/orchestration/roles/r1.md"),
            user_secret_dirs: Vec::new(),
        };
        let snap = ReadOnlyPermissionSnapshot::new(EffectivePermissionSnapshot {
            principal: Principal::Agent("exec-1".into()),
            active_grant_ids: vec!["g-1".into()],
            max_revocation_epoch: 1,
            effective_rules: vec![PermissionRule::new("code:write", "*", PermissionTier::Allow)],
        });
        let plan =
            SandboxPlan::project(&snap, &SandboxOptions { mode: SandboxMode::ReadOnly, ..Default::default() }, &paths)
                .unwrap();
        #[cfg(target_os = "macos")]
        {
            let err = super::apply_sandbox_plan(&mut argv, &mut env, Some(&plan), Some(Path::new("/no/sandbox-exec")))
                .unwrap_err();
            assert_eq!(err.kind, KIND_SANDBOX_UNAVAILABLE);
        }
        assert_eq!(argv, vec!["sh", "-c", "true"], "failed wrap must leave argv untouched");
    }

    #[test]
    fn preallocated_spawn_classification_prevents_duplicate_spawn_across_crash_windows() {
        use super::{PreallocatedSpawnCheck, classify_preallocated_spawn, inspect_preallocated_spawn};
        let mut st = crate::runtime::State::default();
        let id = st
            .reg
            .create_with_id(
                5,
                crate::terminals::NewTerminal { argv: vec!["sh".into()], cwd: "/".into(), ..Default::default() },
                0,
            )
            .unwrap();
        {
            let t = st.reg.terminals.get_mut(&id).unwrap();
            t.holder = Some("h1".into());
            t.reason = Some("spawn_pending".into());
        }
        let pending = st.reg.terminals.get(&id);
        assert_eq!(
            classify_preallocated_spawn(pending, true, false, false, false),
            PreallocatedSpawnCheck::ReadyToSpawn
        );
        // Crash before SPAWN, holder confirms absent -> safe to fail/retry, no blind SPAWN.
        assert_eq!(
            classify_preallocated_spawn(pending, true, false, false, true),
            PreallocatedSpawnCheck::ConfirmedAbsent
        );
        // Crash after SPAWN, holder registry contains id -> adopt, never duplicate SPAWN.
        assert_eq!(
            classify_preallocated_spawn(pending, true, true, false, true),
            PreallocatedSpawnCheck::AlreadyPresent
        );
        // Holder registry unknown or disconnected -> ambiguous barrier.
        assert_eq!(
            classify_preallocated_spawn(pending, false, false, false, true),
            PreallocatedSpawnCheck::Ambiguous
        );
        assert_eq!(
            classify_preallocated_spawn(pending, true, false, true, false),
            PreallocatedSpawnCheck::Ambiguous
        );
        let held = std::collections::HashSet::from([id]);
        assert_eq!(inspect_preallocated_spawn(&st, id, Some(&held), true), PreallocatedSpawnCheck::AlreadyPresent);
        st.disconnected.insert("h1".into(), std::path::PathBuf::from("/tmp/h1.sock"));
        assert_eq!(
            inspect_preallocated_spawn(&st, id, Some(&std::collections::HashSet::new()), true),
            PreallocatedSpawnCheck::Ambiguous
        );
        assert_eq!(inspect_preallocated_spawn(&st, id, None, true), PreallocatedSpawnCheck::Ambiguous);
        st.reg.terminals.get_mut(&id).unwrap().pid = Some(4242);
        assert_eq!(inspect_preallocated_spawn(&st, id, None, true), PreallocatedSpawnCheck::AlreadyPresent);
        st.reg.finish(id, Some(0), None, "spawn_failed", 1);
        assert_eq!(
            inspect_preallocated_spawn(&st, id, Some(&std::collections::HashSet::new()), true),
            PreallocatedSpawnCheck::ConfirmedAbsent
        );
        assert_eq!(
            inspect_preallocated_spawn(&st, 99, Some(&std::collections::HashSet::new()), true),
            PreallocatedSpawnCheck::ConfirmedAbsent
        );
    }

    #[tokio::test]
    async fn reserve_terminal_id_persists_synchronously_to_disk() {
        let root = std::env::temp_dir().join(format!("hc-reserve-id-{}", crate::platform::random_hex()));
        let paths = crate::paths::Paths {
            socket: root.join("hc.sock"),
            holder_socket: root.join("hc.holder.sock"),
            config: root.join("config.toml"),
            state: root.join("state"),
            coordinator_token_path: root.join("coordinator.token"),
        };
        paths.create_dirs().unwrap();
        let info = crate::api::CoreInfo { id: "m".into(), name: "h".into() };
        let core = crate::runtime::Core::start(paths, info).unwrap();
        let first = super::reserve_terminal_id(&core).await.unwrap();
        let second = super::reserve_terminal_id(&core).await.unwrap();
        assert_eq!((first, second), (1, 2));
        let saved: crate::terminals::Registry =
            crate::paths::read_state(&core.paths.state.join("terminals.json")).unwrap();
        assert_eq!(saved.next_id, 3);
        drop(core);
        std::fs::remove_dir_all(root).unwrap();
    }
}
