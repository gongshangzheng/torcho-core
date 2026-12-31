use super::*;
use crate::api::run::{RoleCarrier, reserve_terminal_id, terminal_run_preallocated};
use crate::api::types::{
    HandoffCancelParams, HandoffGetParams, HandoffLaunchParams, HandoffListResult, HandoffRequestParams,
};
use crate::orchestration::authority::AuthorityStore;
use crate::orchestration::core_store::{HandoffLaunchObservation, HandoffLaunchState, HandoffTransaction};
use crate::orchestration::handoff::{HandoffAuditRecord, HandoffMode, HandoffPhase, HandoffRequest, mode_a_compatible};
use crate::rpc::RpcError;

fn handoff_not_found(id: &str) -> RpcError {
    RpcError::new("not_found", format!("handoff {id} not found"), "run torcho handoff list")
}

fn handoff_in_state(st: &crate::runtime::State, id: &str) -> Result<HandoffTransaction, RpcError> {
    st.orchestration.core.state().handoffs.get(id).cloned().ok_or_else(|| handoff_not_found(id))
}

fn group_for_agents(st: &crate::runtime::State, source: &str, target: &str) -> Option<String> {
    let groups = &st.orchestration.core.state().groups;
    let holds = |group: &crate::orchestration::core_sm::GroupRow, agent: &str| {
        group.owner_agent_uuid == agent || group.member_agent_uuids.contains(agent)
    };
    groups
        .values()
        .find(|group| holds(group, source) && holds(group, target))
        .or_else(|| groups.values().find(|group| holds(group, source)))
        .or_else(|| groups.values().find(|group| holds(group, target)))
        .map(|group| group.group_uuid.clone())
}

fn admit_handoff(
    st: &mut crate::runtime::State,
    id: &str,
    authority: &AuthorityStore,
    now: u64,
) -> Result<(), RpcError> {
    let transaction = handoff_in_state(st, id)?;
    let request = &transaction.record.request;
    let node_uuid = request
        .node_uuid
        .as_deref()
        .ok_or_else(|| RpcError::new("invalid_transition", "handoff has no node to admit", "inspect the handoff"))?;
    let node = st.orchestration.core.state().nodes.get(node_uuid).ok_or_else(|| handoff_not_found(id))?.clone();
    let target = st
        .orchestration
        .core
        .state()
        .agents
        .get(&request.target_agent_uuid)
        .ok_or_else(|| handoff_not_found(id))?
        .clone();
    let admission_id = format!("handoff:{id}:{}", node.revision);
    st.orchestration.core.tx_handoff_admit(id, node.revision, target.revision, &admission_id, authority, now)?;
    st.orchestration.save_core_state()
}

fn new_uuid() -> String {
    let hex = crate::platform::random_hex();
    let mut chars: Vec<char> = hex.chars().collect();
    if chars.len() == 32 {
        chars[12] = '4';
        chars[16] = match chars[16] {
            '0'..='3' => '8',
            '4'..='7' => '9',
            '8'..='b' => 'a',
            _ => 'b',
        };
    }
    let value: String = chars.into_iter().collect();
    format!("{}-{}-{}-{}-{}", &value[0..8], &value[8..12], &value[12..16], &value[16..20], &value[20..32])
}

fn persist_portable_snapshot(
    state: &std::path::Path,
    handoff_id: &str,
    rendered: &crate::orchestration::handoff_portable::RenderedPortableContext,
) -> Result<crate::orchestration::handoff_portable::PortableSnapshot, RpcError> {
    let dir = state.join(crate::orchestration::DIR).join("handoff-context");
    crate::platform::private_dir(&dir).map_err(|error| {
        RpcError::new(
            "unavailable",
            format!("cannot create portable handoff context directory: {error}"),
            "check that the session state directory is writable",
        )
    })?;
    let prefix: String =
        crate::orchestration::handoff_portable::sha256_hex(handoff_id.as_bytes()).chars().take(16).collect();
    let path = dir.join(format!("{prefix}-{}.md", crate::platform::random_hex()));
    crate::paths::write_secret(&path, rendered.text.as_bytes()).map_err(|error| {
        RpcError::new(
            "unavailable",
            format!("cannot write portable handoff context snapshot: {error}"),
            "check that the session state directory is writable",
        )
    })?;
    Ok(crate::orchestration::handoff_portable::PortableSnapshot {
        path: path.display().to_string(),
        sha256: rendered.sha256.clone(),
        bytes: rendered.bytes as u64,
        estimated_tokens: rendered.estimated_tokens,
        truncated: rendered.truncated,
        message_count: rendered.message_count,
    })
}

fn read_portable_snapshot(
    snapshot: &crate::orchestration::handoff_portable::PortableSnapshot,
) -> Result<String, RpcError> {
    let bytes = std::fs::read(&snapshot.path).map_err(|_| {
        RpcError::new(
            crate::orchestration::handoff_portable::KIND_CONTEXT_UNAVAILABLE,
            "portable handoff context snapshot cannot be read",
            "re-request the portable handoff",
        )
    })?;
    let digest = crate::orchestration::handoff_portable::sha256_hex(&bytes);
    if digest != snapshot.sha256 || bytes.len() as u64 != snapshot.bytes {
        return Err(RpcError::new(
            crate::orchestration::handoff_portable::KIND_CONTEXT_INVALID,
            "portable handoff context snapshot does not match its recorded digest",
            "re-request the portable handoff",
        ));
    }
    String::from_utf8(bytes).map_err(|_| {
        RpcError::new(
            crate::orchestration::handoff_portable::KIND_CONTEXT_INVALID,
            "portable handoff context snapshot is not valid UTF-8",
            "re-request the portable handoff",
        )
    })
}

fn portable_target_session(
    session_id: String,
    spec: &crate::orchestration::core_store::HandoffTargetSpec,
) -> crate::orchestration::role_adapters::SessionRef {
    crate::orchestration::role_adapters::SessionRef {
        agent: "pi".into(),
        native_session_id: session_id,
        provider: spec.provider.clone().unwrap_or_default(),
        model: spec.model.clone().unwrap_or_default(),
        account_home: spec.account_home.clone().unwrap_or_default(),
    }
}

pub(in crate::api) async fn handoff_request(
    core: Ctx<'_>,
    mut p: HandoffRequestParams,
) -> Result<HandoffTransaction, RpcError> {
    use crate::orchestration::handoff_portable::{
        PortableLimits, PortableSourceKind, load_agy_conversation, redact_credentials, render_portable_context,
        validate_pi_new_session_args, validate_pi_program,
    };
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:handoff_request")?;
    let mode = match p.mode.as_deref() {
        Some("full_session") => HandoffMode::FullSession,
        Some("compact") => HandoffMode::Compact,
        Some("portable") => HandoffMode::Portable,
        Some(other) => {
            return Err(RpcError::invalid_params(format!(
                "unknown handoff mode {other:?}; expected full_session, compact or portable"
            )));
        }
        None => {
            return Err(RpcError::invalid_params("handoff mode is required; pass full_session, compact or portable"));
        }
    };
    let portable = mode == HandoffMode::Portable;
    let source_kind = p.source_kind.unwrap_or(PortableSourceKind::Managed);
    if !portable && p.source_kind.is_some() {
        return Err(RpcError::invalid_params("source_kind is only valid for portable handoff"));
    }
    if !portable && p.target_cwd.is_some() {
        return Err(RpcError::invalid_params("target_cwd is only valid for offline portable handoff"));
    }
    let managed_source_agent = p.source_agent_uuid.clone();
    let mut source_session = p.source_session.clone();
    if portable && source_kind == PortableSourceKind::Managed {
        let recorded = {
            let st = core.lock();
            let source_agent = p
                .source_agent_uuid
                .as_deref()
                .ok_or_else(|| RpcError::invalid_params("managed portable handoff requires source_agent_uuid"))?;
            st.orchestration
                .core
                .state()
                .agents
                .get(source_agent)
                .ok_or_else(|| {
                    RpcError::new(
                        "not_found",
                        format!("source agent {source_agent} not found"),
                        "inspect the source agent",
                    )
                })?
                .session
                .clone()
        };
        match (&source_session, &recorded) {
            (Some(given), Some(recorded)) if given != recorded => {
                return Err(RpcError::invalid_params("source_session must match the source agent recorded session"));
            }
            (None, Some(recorded)) => source_session = Some(recorded.clone()),
            _ => {}
        }
    }
    let source_session =
        source_session.ok_or_else(|| RpcError::invalid_params("handoff source_session is required"))?;
    source_session.validate()?;
    let target_agent_uuid = match p.target_agent_uuid.clone() {
        Some(id) => id,
        None if portable && source_kind == PortableSourceKind::OfflineConversation => new_uuid(),
        None => return Err(RpcError::invalid_params("handoff target_agent_uuid is required")),
    };
    let summary = if portable { redact_credentials(&p.summary) } else { p.summary.clone() };
    let next_steps = if portable { redact_credentials(&p.next_steps) } else { p.next_steps.clone() };
    let reason = if portable { redact_credentials(&p.reason) } else { p.reason.clone() };
    let mut portable_snapshot: Option<crate::orchestration::handoff_portable::PortableSnapshot> = None;
    if portable {
        if source_session.agent != "agy" {
            return Err(RpcError::invalid_params("portable handoff requires an agy source_session"));
        }
        let spec =
            p.target_spec.as_ref().ok_or_else(|| RpcError::invalid_params("portable handoff requires target_spec"))?;
        spec.validate()?;
        validate_pi_program(&spec.agent)?;
        validate_pi_new_session_args(&spec.args)?;
        if source_kind == PortableSourceKind::OfflineConversation {
            let Some(cwd) = p.target_cwd.as_deref() else {
                return Err(RpcError::invalid_params("offline conversation handoff requires target_cwd"));
            };
            if !std::path::Path::new(cwd).is_absolute() || !std::path::Path::new(cwd).is_dir() {
                return Err(RpcError::invalid_params("offline target_cwd must be an existing absolute directory"));
            }
            if p.target_init.is_none() {
                return Err(RpcError::invalid_params(
                    "offline conversation handoff requires target_init / --target-role",
                ));
            }
            if p.source_agent_uuid.is_some()
                || p.node_uuid.is_some()
                || p.worktree_uuid.is_some()
                || p.expected_revision.is_some()
                || p.source_grant_id.is_some()
                || p.target_grant_id.is_some()
                || !p.references.is_empty()
            {
                return Err(RpcError::invalid_params(
                    "offline conversation handoff must not carry managed source fields, grants or references",
                ));
            }
        } else if p.target_cwd.is_some() {
            return Err(RpcError::invalid_params("target_cwd is only valid for offline portable handoff"));
        }
        let messages = load_agy_conversation(&source_session.native_session_id)?;
        let rendered = render_portable_context(
            "agy",
            &source_session.native_session_id,
            source_kind,
            &summary,
            &next_steps,
            &messages,
            PortableLimits::default(),
        )?;
        portable_snapshot = Some(persist_portable_snapshot(&core.paths.state, &p.handoff_id, &rendered)?);
    }
    let authority = if source_kind == PortableSourceKind::OfflineConversation && portable {
        AuthorityStore::new()
    } else {
        load_authority_store(&orch_dir(core))?
    };
    let now = now_ms();
    let request = HandoffRequest {
        handoff_id: p.handoff_id.clone(),
        source_agent_uuid: p.source_agent_uuid.clone(),
        target_agent_uuid: target_agent_uuid.clone(),
        node_uuid: p.node_uuid.clone(),
        worktree_uuid: p.worktree_uuid.clone(),
        expected_revision: p.expected_revision,
        summary,
        next_steps,
        reason,
        mode,
        source_kind,
        target_cwd: p.target_cwd.clone(),
        source_session: source_session.clone(),
    };
    let record = HandoffAuditRecord {
        request,
        mode,
        source_session: source_session.clone(),
        group_uuid: p.group_uuid.take(),
        references: std::mem::take(&mut p.references),
        source_grant_id: p.source_grant_id.clone(),
        target_grant_id: p.target_grant_id.clone(),
        phase: HandoffPhase::Requested,
        actual_revision: None,
        result: None,
    };
    let handoff_id = p.handoff_id.clone();
    {
        let mut st = core.lock();
        if let Some(err) = st.orchestration.core_error() {
            if let Some(snapshot) = &portable_snapshot {
                let _ = std::fs::remove_file(&snapshot.path);
            }
            return Err(err.clone());
        }
        let group_uuid = record.group_uuid.clone().or_else(|| {
            record
                .request
                .source_agent_uuid
                .as_deref()
                .and_then(|source| group_for_agents(&st, source, &target_agent_uuid))
        });
        let mut record = record;
        record.group_uuid = group_uuid;
        let result = st.orchestration.core.tx_handoff_request_with_portable(
            record,
            p.target_spec.take(),
            p.target_init.take(),
            portable_snapshot.clone(),
            &authority,
            now,
        );
        if let Err(err) = result {
            drop(st);
            if let Some(snapshot) = &portable_snapshot {
                let _ = std::fs::remove_file(&snapshot.path);
            }
            return Err(err);
        }
        st.orchestration.save_core_state()?;
    }
    if mode == HandoffMode::Compact {
        let source_agent_uuid = managed_source_agent
            .clone()
            .ok_or_else(|| RpcError::invalid_params("compact handoff requires source_agent_uuid"))?;
        let (outcome, summary) = compact_control(core, &source_agent_uuid, &source_session).await;
        let mut st = core.lock();
        record_compact_outcome(&mut st, &handoff_id, outcome, summary.as_deref())?;
        if outcome == crate::orchestration::session_ops::CompactOutcome::Unavailable {
            return Err(RpcError::new(
                "handoff_compact_unavailable",
                format!("handoff {handoff_id} could not compact or summarize the source session"),
                "inspect the source terminal and torcho get, then request the handoff again",
            ));
        }
    }
    let kill_id = if let Some(source_agent_uuid) = managed_source_agent.as_deref() {
        let mut st = core.lock();
        collect_source_kill_or_advance(core.core, &mut st, &handoff_id, source_agent_uuid)
    } else {
        None
    };
    if let Some(terminal_id) = kill_id {
        core.kill(&[terminal_id]).await;
    }
    let st = core.lock();
    handoff_in_state(&st, &handoff_id)
}

fn record_compact_outcome(
    st: &mut crate::runtime::State,
    handoff_id: &str,
    outcome: crate::orchestration::session_ops::CompactOutcome,
    summary: Option<&str>,
) -> Result<(), RpcError> {
    let phase = st.orchestration.core.state().handoffs.get(handoff_id).map(|h| h.record.phase.clone());
    let native_after_source_exit = outcome == crate::orchestration::session_ops::CompactOutcome::Native
        && matches!(phase, Some(HandoffPhase::SourceExited | HandoffPhase::Released));
    if !native_after_source_exit {
        st.orchestration.core.tx_handoff_compact_outcome(handoff_id, outcome, summary)?;
        st.orchestration.save_core_state()?;
    }
    Ok(())
}

fn collect_source_kill_or_advance(
    core: &crate::runtime::Core,
    st: &mut crate::runtime::State,
    handoff_id: &str,
    source_agent_uuid: &str,
) -> Option<u32> {
    let source_address =
        st.orchestration.core.state().agents.get(source_agent_uuid).and_then(|agent| agent.terminal_address.clone());
    let terminal_id = source_address.as_deref().and_then(crate::terminals::parse_id);
    let mut kill = None;
    let mut exited = false;
    if let Some(terminal_id) = terminal_id {
        match st.reg.terminals.get(&terminal_id) {
            Some(terminal) if terminal.is_live() => {
                st.killing.insert(terminal_id);
                kill = Some(terminal_id);
            }
            Some(_) => exited = true,
            None => {}
        }
    }
    if exited {
        core.advance_handoff_after_source_exit(st, handoff_id);
    }
    kill
}

pub(in crate::api) async fn recover_compacting_handoff(core: std::sync::Arc<crate::runtime::Core>, handoff_id: String) {
    let call = crate::api::Call { core: &core, conn: None, peer: None, plain: None, can_wait: true };
    let (source_agent_uuid, source_session, observation) = {
        let st = core.lock();
        let Some(tx) = st.orchestration.core.state().handoffs.get(&handoff_id) else {
            return;
        };
        if tx.record.request.mode != HandoffMode::Compact || tx.record.phase != HandoffPhase::Compacting {
            return;
        }
        let Some(source_agent_uuid) = tx.record.request.source_agent_uuid.clone() else {
            return;
        };
        let observation = st
            .orchestration
            .core
            .state()
            .agents
            .get(&source_agent_uuid)
            .and_then(|agent| agent.terminal_address.as_deref())
            .map(|address| crate::runtime::handoff_launch_observation(&st, address))
            .unwrap_or(HandoffLaunchObservation::Unknown);
        (source_agent_uuid, tx.record.request.source_session.clone(), observation)
    };
    match observation {
        HandoffLaunchObservation::Unknown => {}
        HandoffLaunchObservation::Absent => {
            let mut st = core.lock();
            core.recover_absent_compacting_handoff(&mut st, &handoff_id, &source_agent_uuid);
        }
        HandoffLaunchObservation::Live => {
            let (outcome, summary) = compact_control(&call, &source_agent_uuid, &source_session).await;
            let kill_id = {
                let mut st = core.lock();
                let phase = st.orchestration.core.state().handoffs.get(&handoff_id).map(|h| h.record.phase.clone());
                if !matches!(
                    phase,
                    Some(HandoffPhase::Compacting | HandoffPhase::SourceExited | HandoffPhase::Released)
                ) {
                    return;
                }
                if let Err(error) = record_compact_outcome(&mut st, &handoff_id, outcome, summary.as_deref()) {
                    eprintln!("core: cannot record recovered compact outcome for {handoff_id}: {}", error.message);
                    return;
                }
                if outcome == crate::orchestration::session_ops::CompactOutcome::Unavailable {
                    return;
                }
                collect_source_kill_or_advance(&core, &mut st, &handoff_id, &source_agent_uuid)
            };
            if let Some(terminal_id) = kill_id {
                core.kill(&[terminal_id]).await;
            }
        }
    }
}

/// The private compact half of Mode B handoffs. No RPC exposes it: it asks the
/// source's own session to compact when the agent kind answers /compact and
/// the terminal reports Idle→turn end through OSC 7501, and otherwise renders
/// the bounded offline summary with reasoning stripped. The decision itself
/// stays in session_ops.
async fn compact_control(
    core: Ctx<'_>,
    source_agent_uuid: &str,
    session: &crate::orchestration::role_adapters::SessionRef,
) -> (crate::orchestration::session_ops::CompactOutcome, Option<String>) {
    use crate::orchestration::session_ops::{
        Budget, CompactOutcome, SourceState, compact_command, decide_compact, fallback_summary,
    };
    let (attempt, live, terminal_present, latest_run_id) = {
        let st = core.lock();
        let agent = st.orchestration.core.state().agents.get(source_agent_uuid).cloned();
        let latest = st
            .orchestration
            .core
            .runs()
            .values()
            .filter(|run| run.agent_uuid == source_agent_uuid)
            .max_by_key(|run| run.attempt)
            .cloned();
        let attempt = latest.as_ref().map_or(1, |run| run.attempt);
        let latest_run_id =
            latest.as_ref().map(|run| run.run_id.clone()).unwrap_or_else(|| source_agent_uuid.to_string());
        let live = agent.as_ref().is_some_and(|agent| {
            matches!(
                agent.state,
                crate::orchestration::core_sm::AgentState::Active | crate::orchestration::core_sm::AgentState::Idle
            )
        });
        let terminal_present = agent
            .as_ref()
            .and_then(|agent| agent.terminal_address.as_deref())
            .and_then(crate::terminals::parse_id)
            .is_some_and(|id| st.reg.terminals.contains_key(&id));
        (attempt, live, terminal_present, latest_run_id)
    };
    let send_completed = match compact_command(&session.agent) {
        Some(command) if live && terminal_present => {
            let sent = super::terminal_io::send_for_compact(core, latest_run_id, attempt, command.into()).await;
            match sent {
                Ok(result) => result
                    .wait
                    .map(|wait| wait.ended && wait.reason == "status" && wait.status.as_deref() == Some("idle")),
                Err(_) => None,
            }
        }
        _ => None,
    };
    let state = SourceState { agent: &session.agent, live, terminal_present, send_completed };
    let summary = {
        let st = core.lock();
        st.orchestration
            .core
            .runs()
            .values()
            .filter(|run| run.agent_uuid == source_agent_uuid)
            .max_by_key(|run| run.attempt)
            .and_then(|run| fallback_summary(run, Budget::new(None)))
    };
    let outcome = decide_compact(&state, summary.as_deref());
    let summary = (outcome == CompactOutcome::FallbackSummary).then_some(summary).flatten();
    (outcome, summary)
}

pub(in crate::api) async fn handoff_get(core: Ctx<'_>, p: HandoffGetParams) -> Result<HandoffTransaction, RpcError> {
    let st = core.lock();
    handoff_in_state(&st, &p.handoff_id)
}

pub(in crate::api) async fn handoff_list(core: Ctx<'_>, _: Empty) -> Result<HandoffListResult, RpcError> {
    let st = core.lock();
    Ok(HandoffListResult { handoffs: st.orchestration.core.state().handoffs.values().cloned().collect() })
}

pub(in crate::api) async fn handoff_cancel(
    core: Ctx<'_>,
    p: HandoffCancelParams,
) -> Result<HandoffTransaction, RpcError> {
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:handoff_cancel")?;
    let mut st = core.lock();
    st.orchestration.core.tx_handoff_cancel(&p.handoff_id)?;
    st.orchestration.save_core_state()?;
    handoff_in_state(&st, &p.handoff_id)
}

pub(in crate::api) async fn handoff_launch(
    core: Ctx<'_>,
    p: HandoffLaunchParams,
) -> Result<HandoffTransaction, RpcError> {
    use crate::orchestration::handoff_portable::{
        HandoffDelivery, HandoffDeliveryOutcome, validate_pi_new_session_args, validate_pi_program,
    };
    super::require_coordinator(core.core, p.coordinator_token.as_deref(), "operation:handoff_launch")?;
    let authority = load_authority_store(&orch_dir(core))?;
    let now = now_ms();
    let (node_uuid, attempt, spec, request, launch_cwd, portable_snapshot, fork_launch) = {
        let mut st = core.lock();
        if let Some(err) = st.orchestration.core_error() {
            return Err(err.clone());
        }
        let mut transaction = handoff_in_state(&st, &p.handoff_id)?;
        let offline = transaction.record.request.is_offline_portable();
        if matches!(transaction.record.phase, HandoffPhase::SourceExited | HandoffPhase::Released)
            && transaction.record.request.mode == HandoffMode::FullSession
        {
            if let Some(spec) = p.target_spec.as_ref().or(transaction.target_spec.as_ref()) {
                spec.validate()?;
                mode_a_compatible(&transaction.record.request.source_session, spec)?;
            }
            super::delegate::prepare_fork_launch(&transaction.record.request.source_session, None)?;
        }
        match transaction.record.phase {
            HandoffPhase::Completed => return Ok(transaction),
            HandoffPhase::Failed => {
                return Err(RpcError::new(
                    "invalid_transition",
                    "handoff is failed and cannot launch a successor",
                    "request a new handoff",
                ));
            }
            HandoffPhase::Requested | HandoffPhase::Compacting => {
                if !offline {
                    return Err(RpcError::new(
                        "invalid_transition",
                        "handoff source has not been observed exited",
                        "wait for the source terminal to exit and retry",
                    ));
                }
            }
            HandoffPhase::SourceExited => {
                if offline {
                    return Err(RpcError::new(
                        "invalid_transition",
                        "offline conversation handoff has no source exit phase",
                        "inspect the handoff",
                    ));
                }
                let request = transaction.record.request.clone();
                let node_uuid = request.node_uuid.as_deref().ok_or_else(|| handoff_not_found(&p.handoff_id))?;
                let source_agent_uuid =
                    request.source_agent_uuid.as_deref().ok_or_else(|| handoff_not_found(&p.handoff_id))?;
                let node = st
                    .orchestration
                    .core
                    .state()
                    .nodes
                    .get(node_uuid)
                    .ok_or_else(|| handoff_not_found(&p.handoff_id))?
                    .clone();
                let source = st
                    .orchestration
                    .core
                    .state()
                    .agents
                    .get(source_agent_uuid)
                    .ok_or_else(|| handoff_not_found(&p.handoff_id))?
                    .clone();
                st.orchestration.core.tx_handoff_release(&p.handoff_id, node.revision, source.revision)?;
                st.orchestration.save_core_state()?;
                admit_handoff(&mut st, &p.handoff_id, &authority, now)?;
                transaction = handoff_in_state(&st, &p.handoff_id)?;
            }
            HandoffPhase::Released => {
                if offline {
                    return Err(RpcError::new(
                        "invalid_transition",
                        "offline conversation handoff has no release phase",
                        "inspect the handoff",
                    ));
                }
                admit_handoff(&mut st, &p.handoff_id, &authority, now)?;
                transaction = handoff_in_state(&st, &p.handoff_id)?;
            }
            HandoffPhase::Admitted => match transaction.launch_state {
                None => {}
                Some(
                    HandoffLaunchState::PendingStart
                    | HandoffLaunchState::Started
                    | HandoffLaunchState::LaunchAmbiguous,
                ) => {
                    return Err(RpcError::new(
                        "reservation_conflict",
                        "handoff launch is already pending, started, or ambiguous",
                        "inspect runtime and holder registries before retrying",
                    ));
                }
                Some(HandoffLaunchState::Failed) => {
                    return Err(RpcError::new(
                        "reservation_conflict",
                        "handoff launch previously failed; inspect and retry through release",
                        "inspect the handoff record and runtime state",
                    ));
                }
            },
        }
        let spec = p
            .target_spec
            .clone()
            .or_else(|| transaction.target_spec.clone())
            .ok_or_else(|| RpcError::invalid_params("handoff has no target_spec to launch"))?;
        spec.validate()?;
        let request = transaction.record.request.clone();
        let fork_launch = if request.mode == HandoffMode::FullSession {
            mode_a_compatible(&request.source_session, &spec)?;
            Some(super::delegate::prepare_fork_launch(&request.source_session, None)?)
        } else {
            None
        };
        let public_request = request.clone();
        let portable_snapshot = if request.mode == HandoffMode::Portable {
            validate_pi_program(&spec.agent)?;
            validate_pi_new_session_args(&spec.args)?;
            Some(transaction.portable.as_ref().map(|portable| portable.snapshot.clone()).ok_or_else(|| {
                RpcError::new(
                    "handoff_context_invalid",
                    "portable handoff has no persisted context snapshot",
                    "re-request the portable handoff",
                )
            })?)
        } else {
            None
        };
        let launch_cwd = if request.is_offline_portable() {
            let cwd = request
                .target_cwd
                .clone()
                .ok_or_else(|| RpcError::invalid_params("offline conversation handoff requires target_cwd"))?;
            if !std::path::Path::new(&cwd).is_dir() {
                return Err(RpcError::invalid_params("offline target_cwd must be an existing directory"));
            }
            Some(cwd)
        } else {
            request.worktree_uuid.as_deref().and_then(|worktree| {
                st.orchestration.workspaces.workspaces.get(worktree).map(|workspace| workspace.path.clone())
            })
        };
        (
            transaction.record.request.node_uuid.clone(),
            transaction.attempt,
            spec,
            public_request,
            launch_cwd,
            portable_snapshot,
            fork_launch,
        )
    };
    let snapshot_text = match &portable_snapshot {
        Some(snapshot) => Some(read_portable_snapshot(snapshot)?),
        None => None,
    };
    let (target_session, pi_session_id) = if request.mode == HandoffMode::Portable {
        let session_id = new_uuid();
        (Some(portable_target_session(session_id.clone(), &spec)), Some(session_id))
    } else {
        (None, None)
    };
    let reserved_id = reserve_terminal_id(core).await?;
    let address = crate::terminals::address(reserved_id);
    {
        let mut st = core.lock();
        if request.mode == HandoffMode::Portable {
            if request.is_offline_portable() {
                st.orchestration.core.tx_handoff_begin_offline_launch(
                    &p.handoff_id,
                    &address,
                    spec.clone(),
                    target_session.clone().ok_or_else(|| {
                        RpcError::invalid_params("portable handoff requires a fresh target session reference")
                    })?,
                )?;
            } else {
                let node_uuid = node_uuid.as_deref().ok_or_else(|| {
                    RpcError::new(
                        "invalid_transition",
                        "managed portable handoff requires a node",
                        "inspect the handoff",
                    )
                })?;
                st.orchestration.core.tx_handoff_begin_launch_with_session(
                    &p.handoff_id,
                    node_uuid,
                    attempt,
                    &address,
                    Some(spec.clone()),
                    target_session.clone(),
                )?;
            }
        } else {
            let node_uuid = node_uuid.as_deref().ok_or_else(|| {
                RpcError::new("invalid_transition", "managed handoff requires a node", "inspect the handoff")
            })?;
            st.orchestration.core.tx_handoff_begin_launch_with_session(
                &p.handoff_id,
                node_uuid,
                attempt,
                &address,
                p.target_spec.clone(),
                None,
            )?;
        }
        st.orchestration.save_core_state()?;
    }
    let argv = if request.mode == HandoffMode::Portable {
        let mut argv = vec![spec.agent.clone(), "--session-id".into(), pi_session_id.unwrap_or_default()];
        argv.extend(spec.args.iter().cloned());
        argv
    } else {
        let mut argv = vec![spec.agent.clone()];
        argv.extend(spec.args.iter().cloned());
        argv
    };
    let mut env = BTreeMap::new();
    env.insert("TORCHO_HANDOFF_ID".into(), p.handoff_id.clone());
    env.insert(
        "TORCHO_HANDOFF_SOURCE".into(),
        request
            .source_agent_uuid
            .clone()
            .unwrap_or_else(|| format!("agy:{}", request.source_session.native_session_id)),
    );
    env.insert("TORCHO_HANDOFF_SUMMARY".into(), request.summary.clone());
    env.insert("TORCHO_HANDOFF_NEXT_STEPS".into(), request.next_steps.clone());
    env.insert("TORCHO_HANDOFF_MODE".into(), request.mode.as_str().into());
    if request.mode == HandoffMode::FullSession {
        env.insert("TORCHO_HANDOFF_SESSION".into(), request.source_session.native_session_id.clone());
    }
    if let Some(model) = &spec.model {
        env.insert("TORCHO_HANDOFF_MODEL".into(), model.clone());
    }
    let run_params = RunParams {
        argv,
        line: None,
        prompt: snapshot_text,
        size: None,
        display: None,
        name: None,
        cwd: launch_cwd,
        on: None,
        env,
        labels: Vec::new(),
        parent: None,
        no_parent: true,
        no_notify: true,
        outlive_parent: true,
        rm: false,
        keep: true,
        wait: false,
        bg: true,
        timeout: None,
        caller: None,
    };
    let role = RoleCarrier { fork: fork_launch, ..RoleCarrier::default() };
    let spawned = terminal_run_preallocated(core, run_params, role, reserved_id, BTreeMap::new()).await;
    if request.mode == HandoffMode::Portable {
        return match spawned {
            Ok(result) => {
                let first = result.first_message.as_ref();
                let sent = first.is_some_and(|message| message.sent);
                let started = first.and_then(|message| message.started);
                let turn = first.and_then(|message| message.turn);
                let reason = first
                    .and_then(|message| message.reason.clone())
                    .or_else(|| (!sent).then(|| "first message was not sent".into()));
                let outcome = if sent && started == Some(true) {
                    HandoffDeliveryOutcome::Delivered
                } else if sent {
                    HandoffDeliveryOutcome::Unconfirmed
                } else {
                    HandoffDeliveryOutcome::Failed
                };
                let delivery =
                    HandoffDelivery { outcome: outcome.clone(), sent, started, turn, reason: reason.clone() };
                if outcome != HandoffDeliveryOutcome::Delivered {
                    let _ = core.kill(&[reserved_id]).await;
                }
                let mut st = core.lock();
                st.orchestration.core.tx_handoff_portable_started(
                    &p.handoff_id,
                    node_uuid.as_deref(),
                    attempt,
                    &address,
                    target_session.clone(),
                )?;
                st.orchestration.core.tx_handoff_record_delivery(&p.handoff_id, delivery, target_session.clone())?;
                st.orchestration.save_core_state()?;
                if outcome == HandoffDeliveryOutcome::Delivered {
                    handoff_in_state(&st, &p.handoff_id)
                } else {
                    let kind = if outcome == HandoffDeliveryOutcome::Unconfirmed {
                        "handoff_delivery_unconfirmed"
                    } else {
                        "handoff_delivery_failed"
                    };
                    let message = reason.unwrap_or_else(|| "portable handoff first message delivery failed".into());
                    Err(RpcError::new(kind, message, "inspect the handoff record and target terminal"))
                }
            }
            Err(err) => {
                let observation = {
                    let st = core.lock();
                    crate::runtime::handoff_launch_observation(&st, &address)
                };
                if observation == HandoffLaunchObservation::Live {
                    let _ = core.kill(&[reserved_id]).await;
                }
                let mut st = core.lock();
                match observation {
                    HandoffLaunchObservation::Live | HandoffLaunchObservation::Absent => {
                        let delivery = HandoffDelivery {
                            outcome: HandoffDeliveryOutcome::Failed,
                            sent: false,
                            started: None,
                            turn: None,
                            reason: Some(err.message.clone()),
                        };
                        st.orchestration.core.tx_handoff_record_delivery(&p.handoff_id, delivery, target_session)?;
                        st.orchestration.save_core_state()?;
                        Err(err)
                    }
                    HandoffLaunchObservation::Unknown => {
                        st.orchestration.core.tx_handoff_mark_launch_ambiguous(
                            &p.handoff_id,
                            node_uuid.as_deref(),
                            attempt,
                            Some(err.message.clone()),
                        )?;
                        st.orchestration.save_core_state()?;
                        Err(err)
                    }
                }
            }
        };
    }
    let node_uuid = node_uuid
        .ok_or_else(|| RpcError::new("invalid_transition", "managed handoff requires a node", "inspect the handoff"))?;
    let mut st = core.lock();
    match spawned {
        Ok(_) => {
            st.orchestration.core.tx_handoff_finish(&p.handoff_id, &node_uuid, attempt, true)?;
            st.orchestration.save_core_state()?;
            handoff_in_state(&st, &p.handoff_id)
        }
        Err(err) => {
            let observation = crate::runtime::handoff_launch_observation(&st, &address);
            match observation {
                HandoffLaunchObservation::Live => {
                    st.orchestration.core.tx_handoff_finish(&p.handoff_id, &node_uuid, attempt, true)?;
                    st.orchestration.save_core_state()?;
                    handoff_in_state(&st, &p.handoff_id)
                }
                HandoffLaunchObservation::Absent => {
                    st.orchestration.core.tx_handoff_finish(&p.handoff_id, &node_uuid, attempt, false)?;
                    st.orchestration.save_core_state()?;
                    Err(err)
                }
                HandoffLaunchObservation::Unknown => {
                    st.orchestration.core.tx_handoff_mark_launch_ambiguous(
                        &p.handoff_id,
                        Some(&node_uuid),
                        attempt,
                        Some(err.message.clone()),
                    )?;
                    st.orchestration.save_core_state()?;
                    Err(err)
                }
            }
        }
    }
}
