use super::*;
use crate::orchestration::audit::{SettleAudit, SettleAuditEvent};
use crate::orchestration::authority::{
    ACTION_VERIFICATION_PASSED, AuthorityDomain, AuthorityStore, GateDecision, KIND_NEEDS_AUTHORITY,
    KIND_PERMISSION_DENIED, KIND_SELF_VERIFICATION_DENIED, Principal,
};
use crate::orchestration::core_sm::{AgentRow, AgentState, NodeRow, NodeState};
use crate::orchestration::core_store::{CoreStore, KIND_REVISION_CONFLICT, SettleLiveTx};
use crate::orchestration::run::{
    AcceptancePhase, AttemptAcceptance, BindingSnapshot, ClaimScope, CredentialKind, EntityRevisions,
    KIND_ACCEPTANCE_ALREADY_RECORDED, KIND_ACCEPTANCE_IN_PROGRESS, KIND_ACCEPTANCE_INTERRUPTED,
    KIND_ACCEPTANCE_NOT_PASSED, KIND_ACCEPTANCE_NOT_RECORDED, KIND_ACCEPTANCE_REJECTED, KIND_ACCEPTANCE_STALE,
    KIND_AGENT_NOT_ACTIVE, KIND_ALREADY_SETTLED, KIND_AUDIT_UNAVAILABLE, KIND_BINDING_MISMATCH, KIND_COMMIT_UNKNOWN,
    KIND_HEAD_CHANGED, KIND_NODE_NOT_ACTIVE, KIND_RUN_NOT_ACTIVE, KIND_TERMINAL_NOT_LIVE, KIND_WORKSPACE_DIRTY, Run,
    SettlementRecord, acceptance_command_digest, acceptance_commands_digest, acceptance_id_for,
    binding_snapshot_digest, session_digest, verifier_identity_digest,
};
use crate::rpc::RpcError;
use crate::runtime::State;

const OPERATION_ACCEPT: &str = "run.accept";
const OPERATION_SETTLE: &str = "run.settle";

fn principal_label(principal: &Principal) -> String {
    match principal {
        Principal::Human(id) => format!("human:{id}"),
        Principal::Agent(id) => format!("agent:{id}"),
    }
}

fn credential_kind_label(kind: CredentialKind) -> &'static str {
    match kind {
        CredentialKind::CoordinatorToken => "coordinator_token",
        CredentialKind::RunCapability => "run_capability",
    }
}

fn acceptance_phase_label(phase: AcceptancePhase) -> &'static str {
    match phase {
        AcceptancePhase::Accepting => "accepting",
        AcceptancePhase::Passed => "passed",
        AcceptancePhase::Rejected => "rejected",
        AcceptancePhase::Interrupted => "interrupted",
    }
}

fn not_found(what: &str, id: &str) -> RpcError {
    RpcError::new("not_found", format!("no {what} {id}"), "read the current run, node, and agent before retrying")
}

fn revision_conflict(entity: &str, id: &str, expected: u64, actual: u64) -> RpcError {
    RpcError::new(
        KIND_REVISION_CONFLICT,
        format!("{entity} {id} revision mismatch: expected {expected}, found {actual}"),
        "reload the row and retry against the latest revision",
    )
}

fn role_denied(message: impl Into<String>) -> RpcError {
    RpcError::new("role_denied", message, "authenticate with coordinator.token or a valid verifier run capability")
}

fn terminal_not_live(message: impl Into<String>) -> RpcError {
    RpcError::new(KIND_TERMINAL_NOT_LIVE, message, "settle only an attempt whose bound terminal is still live")
}

fn binding_mismatch(message: impl Into<String>) -> RpcError {
    RpcError::new(KIND_BINDING_MISMATCH, message, "reload the live terminal, workspace, lease, and session binding")
}

#[derive(Clone, Debug)]
struct LiveBinding {
    terminal_address: String,
    agent_uuid: String,
    workspace_id: String,
    workspace_generation: u64,
    workspace_path: String,
    session_digest: String,
    binding_snapshot_digest: String,
}

fn inspect_live_binding(core: &Core, st: &State, run: &Run, agent: &AgentRow) -> Result<LiveBinding, RpcError> {
    let Some(address) = run.terminal.as_deref().filter(|address| !address.trim().is_empty()) else {
        return Err(terminal_not_live("run has no terminal binding"));
    };
    if let Some(machine) = run.machine.as_deref()
        && machine != core.info.id
        && machine != core.info.name
    {
        return Err(terminal_not_live(format!("run is bound to remote machine {machine}")));
    }
    let local = crate::addr::local(address, &core.info.id, &core.info.name)
        .map_err(|err| terminal_not_live(format!("run terminal address is not local: {}", err.message)))?;
    let id = st
        .reg
        .resolve(local)
        .map_err(|err| terminal_not_live(format!("bound terminal is unavailable: {}", err.message)))?;
    let Some(terminal) = st.reg.terminals.get(&id) else {
        return Err(terminal_not_live("bound terminal record is missing"));
    };
    if !terminal.is_live() || terminal.program_lost() || terminal.restart_delay_ms != 0 || st.link(id).is_none() {
        return Err(terminal_not_live("bound terminal is not live"));
    }
    let Some(pid) = terminal.pid else {
        return Err(terminal_not_live("bound terminal has no pid"));
    };
    let Some(program_started_ms) = terminal.program_started_ms else {
        return Err(terminal_not_live("bound terminal has no program start marker"));
    };
    if terminal.address != address && terminal.address != local {
        return Err(binding_mismatch("terminal address no longer matches the run"));
    }
    if run.bound_pid != Some(pid) || run.bound_started_ms != Some(terminal.created_ms) {
        return Err(binding_mismatch("terminal pid or creation marker no longer matches the run"));
    }
    let Some(workspace_id) = run.workspace_id.as_deref().filter(|id| !id.trim().is_empty()) else {
        return Err(binding_mismatch("run has no workspace binding"));
    };
    match agent.terminal_address.as_deref() {
        Some(bound) if bound == address || bound == local => {}
        _ => return Err(binding_mismatch("agent terminal no longer matches the run")),
    }
    if agent.worktree_uuid.as_deref() != Some(workspace_id) {
        return Err(binding_mismatch("agent worktree no longer matches the run workspace"));
    }
    let Some(workspace) = st.orchestration.workspaces.workspaces.get(workspace_id) else {
        return Err(binding_mismatch("run workspace record is missing"));
    };
    let Some(lease_holder) = st.orchestration.core.state().worktree_bindings.get(workspace_id) else {
        return Err(binding_mismatch("workspace has no exclusive lease holder"));
    };
    if lease_holder != &agent.agent_uuid {
        return Err(binding_mismatch("workspace lease holder no longer matches the agent"));
    }
    let session_digest = session_digest(agent.session.as_ref());
    let binding_snapshot_digest = binding_snapshot_digest(&BindingSnapshot {
        terminal_address: address,
        pid,
        program_started_ms,
        created_ms: terminal.created_ms,
        workspace_id,
        workspace_generation: workspace.generation,
        lease_holder,
        session_digest: &session_digest,
    });
    Ok(LiveBinding {
        terminal_address: address.to_string(),
        agent_uuid: agent.agent_uuid.clone(),
        workspace_id: workspace_id.to_string(),
        workspace_generation: workspace.generation,
        workspace_path: workspace.path.clone(),
        session_digest,
        binding_snapshot_digest,
    })
}

fn load_attempt(st: &State, run_uuid: &str, attempt: u32) -> Result<(Run, NodeRow, AgentRow), RpcError> {
    let run = st.orchestration.core.run_by_uuid(run_uuid).cloned().ok_or_else(|| not_found("run", run_uuid))?;
    if run.attempt != attempt {
        return Err(RpcError::new(
            KIND_RUN_NOT_ACTIVE,
            format!("run {} attempt {} is not the requested attempt {}", run.run_id, run.attempt, attempt),
            "inspect the current attempt before retrying",
        ));
    }
    let node = st
        .orchestration
        .core
        .state()
        .nodes
        .get(&run.node_uuid)
        .cloned()
        .ok_or_else(|| not_found("node", &run.node_uuid))?;
    let agent = st
        .orchestration
        .core
        .state()
        .agents
        .get(&run.agent_uuid)
        .cloned()
        .ok_or_else(|| not_found("agent", &run.agent_uuid))?;
    if node.node_uuid != run.node_uuid
        || agent.agent_uuid != run.agent_uuid
        || node.attempt != run.attempt
        || node.node_uuid == agent.agent_uuid
    {
        return Err(binding_mismatch(format!(
            "run {} does not match node {} attempt {} and agent {}",
            run.run_id, node.node_uuid, node.attempt, agent.agent_uuid
        )));
    }
    Ok((run, node, agent))
}

fn check_revisions(
    run: &Run,
    node: &NodeRow,
    agent: &AgentRow,
    run_revision: u64,
    node_revision: u64,
    agent_revision: u64,
) -> Result<(), RpcError> {
    if run.revision != run_revision {
        return Err(revision_conflict("run", &run.run_id, run_revision, run.revision));
    }
    if node.revision != node_revision {
        return Err(revision_conflict("node", &node.node_uuid, node_revision, node.revision));
    }
    if agent.revision != agent_revision {
        return Err(revision_conflict("agent", &agent.agent_uuid, agent_revision, agent.revision));
    }
    Ok(())
}

fn check_active_lifecycle(node: &NodeRow, agent: &AgentRow) -> Result<(), RpcError> {
    if node.state != NodeState::Active {
        return Err(RpcError::new(
            KIND_NODE_NOT_ACTIVE,
            format!("node {} is {} and cannot be settled live", node.node_uuid, node.state.name()),
            "settle only an active Node",
        ));
    }
    if agent.state != AgentState::Active {
        return Err(RpcError::new(
            KIND_AGENT_NOT_ACTIVE,
            format!("agent {} is {} and cannot be settled live", agent.agent_uuid, agent.state.name()),
            "settle only an active Agent",
        ));
    }
    Ok(())
}

fn check_verifier_authority(
    authority: &AuthorityStore,
    node: &NodeRow,
    run: &Run,
    verifier: &Principal,
    now: u64,
) -> Result<String, RpcError> {
    if let Principal::Agent(agent_uuid) = verifier
        && node.code_writers.contains(agent_uuid)
    {
        return Err(RpcError::new(
            KIND_SELF_VERIFICATION_DENIED,
            format!("agent {agent_uuid} wrote code on node {} and cannot verify its own attempt", node.node_uuid),
            "assign an independent verifier holding VerificationPassed=allow",
        ));
    }
    let scopes: Vec<String> = match run.claim.as_ref() {
        Some(claim) if claim.scope == ClaimScope::Proven && !claim.files.is_empty() => claim
            .files
            .iter()
            .map(|file| crate::orchestration::authority::normalize_scope(file))
            .collect::<Result<Vec<_>, _>>()?,
        _ => vec!["*".into()],
    };
    let mut grant_id = None;
    for scope in &scopes {
        authority.check_verification_passed(
            &node.node_uuid,
            verifier,
            scope,
            AuthorityDomain::ProjectAuthority,
            now,
        )?;
        match authority.evaluate(
            verifier,
            ACTION_VERIFICATION_PASSED,
            scope,
            AuthorityDomain::ProjectAuthority,
            None,
            now,
        ) {
            GateDecision::Allow { grant_id: matched, .. } => {
                if grant_id.is_none() {
                    grant_id = Some(matched);
                }
            }
            GateDecision::Ask { .. } => {
                return Err(RpcError::new(
                    KIND_NEEDS_AUTHORITY,
                    format!("VerificationPassed requires approval for scope {scope:?}"),
                    "obtain approval from a principal holding VerificationPassed=allow",
                ));
            }
            GateDecision::Deny { reason, .. } => {
                return Err(RpcError::new(
                    KIND_PERMISSION_DENIED,
                    reason,
                    "obtain a VerificationPassed=allow grant covering the attempt scope",
                ));
            }
        }
    }
    grant_id.ok_or_else(|| {
        RpcError::new(
            KIND_PERMISSION_DENIED,
            "no active VerificationPassed=allow grant covers the attempt",
            "obtain a VerificationPassed=allow grant covering the attempt scope",
        )
    })
}

fn check_acceptance_evidence<'a>(
    run: &'a Run,
    node: &NodeRow,
    acceptance_id: &str,
    binding_digest: Option<&str>,
) -> Result<&'a AttemptAcceptance, RpcError> {
    let Some(acceptance) = run.acceptance_record.as_ref() else {
        return Err(RpcError::new(
            KIND_ACCEPTANCE_NOT_RECORDED,
            format!("run {} attempt {} has no attempt acceptance record", run.run_id, run.attempt),
            "run independent acceptance before settling",
        ));
    };
    if acceptance.acceptance_id != acceptance_id {
        return Err(RpcError::new(
            KIND_ACCEPTANCE_NOT_RECORDED,
            format!("run {} attempt {} has no acceptance record {acceptance_id}", run.run_id, run.attempt),
            "read the current acceptance id before settling",
        ));
    }
    if acceptance.run_uuid != run.run_id || acceptance.attempt != run.attempt || acceptance.node_uuid != run.node_uuid {
        return Err(RpcError::new(
            KIND_ACCEPTANCE_STALE,
            format!("run {} acceptance record identity does not match the current attempt", run.run_id),
            "record a fresh independent acceptance for the current attempt",
        ));
    }
    if let Err(why) = acceptance.validate() {
        return Err(RpcError::new(
            KIND_ACCEPTANCE_STALE,
            format!("run {} acceptance record is invalid: {why}", run.run_id),
            "record a fresh independent acceptance for the current attempt",
        ));
    }
    if acceptance.command_count as usize != run.acceptance.len() {
        return Err(RpcError::new(
            KIND_ACCEPTANCE_STALE,
            format!("run {} acceptance command count is stale", run.run_id),
            "record a fresh independent acceptance for the current commands",
        ));
    }
    if acceptance.commands_digest != acceptance_commands_digest(&run.acceptance) {
        return Err(RpcError::new(
            KIND_ACCEPTANCE_STALE,
            format!("run {} acceptance commands digest is stale", run.run_id),
            "record a fresh independent acceptance for the current commands",
        ));
    }
    for outcome in &acceptance.outcomes {
        let Some(command) = run.acceptance.get(outcome.command_index as usize) else {
            return Err(RpcError::new(
                KIND_ACCEPTANCE_STALE,
                format!("run {} acceptance outcome index is outside the current commands", run.run_id),
                "record a fresh independent acceptance for the current commands",
            ));
        };
        if outcome.command_digest != acceptance_command_digest(command) {
            return Err(RpcError::new(
                KIND_ACCEPTANCE_STALE,
                format!("run {} acceptance outcome digest is stale", run.run_id),
                "record a fresh independent acceptance for the current commands",
            ));
        }
    }
    if acceptance.acceptance_id
        != acceptance_id_for(
            &acceptance.run_uuid,
            acceptance.attempt,
            &acceptance.commands_digest,
            &acceptance.binding_snapshot_digest,
            &acceptance.verifier.identity_digest,
        )
    {
        return Err(RpcError::new(
            KIND_ACCEPTANCE_STALE,
            format!("run {} acceptance id is not the deterministic attempt identity", run.run_id),
            "record a fresh independent acceptance for the current attempt",
        ));
    }
    if acceptance.verifier.identity_digest
        != verifier_identity_digest(
            &acceptance.verifier.principal,
            acceptance.verifier.credential_kind,
            &acceptance.verifier.grant_id,
        )
    {
        return Err(RpcError::new(
            KIND_ACCEPTANCE_STALE,
            format!("run {} acceptance verifier identity digest is invalid", run.run_id),
            "record a fresh independent acceptance for the current attempt",
        ));
    }
    if let Principal::Agent(agent_uuid) = &acceptance.verifier.principal
        && (*agent_uuid == run.agent_uuid || node.code_writers.contains(agent_uuid))
    {
        return Err(RpcError::new(
            KIND_SELF_VERIFICATION_DENIED,
            format!("agent {agent_uuid} cannot verify or settle its own attempt"),
            "record independent acceptance before settling",
        ));
    }
    match acceptance.phase {
        AcceptancePhase::Passed => {}
        AcceptancePhase::Accepting => {
            return Err(RpcError::new(
                KIND_ACCEPTANCE_NOT_PASSED,
                format!("run {} acceptance is still accepting", run.run_id),
                "wait for the acceptance phase to become passed",
            ));
        }
        AcceptancePhase::Rejected => {
            return Err(RpcError::new(
                KIND_ACCEPTANCE_REJECTED,
                format!("run {} acceptance was rejected", run.run_id),
                "record a fresh independent acceptance for the current attempt",
            ));
        }
        AcceptancePhase::Interrupted => {
            return Err(RpcError::new(
                KIND_ACCEPTANCE_INTERRUPTED,
                format!("run {} acceptance was interrupted", run.run_id),
                "record a fresh independent acceptance for the current attempt",
            ));
        }
    }
    if let Some(binding_digest) = binding_digest
        && acceptance.binding_snapshot_digest != binding_digest
    {
        return Err(binding_mismatch("acceptance binding digest no longer matches the live binding"));
    }
    Ok(acceptance)
}

fn commit_core_candidate(st: &mut State, candidate: CoreStore) -> Result<(), RpcError> {
    let Some(dir) = st.orchestration.dir().map(|dir| dir.to_path_buf()) else {
        return Err(RpcError::internal("orchestration state directory is unavailable"));
    };
    match candidate.save_settlement(&dir) {
        Ok(()) => {
            st.orchestration.core = candidate;
            Ok(())
        }
        Err(err) if err.kind == KIND_COMMIT_UNKNOWN => {
            st.orchestration.core = candidate;
            Err(err)
        }
        Err(err) => Err(err),
    }
}

fn audit_refusal(audit: &SettleAudit, mut event: SettleAuditEvent, refusal: RpcError) -> RpcError {
    event.outcome = "refused".into();
    event.refusal_code = refusal.kind.clone();
    event.ms = now_ms();
    event.run_after_revision = event.run_before_revision;
    event.node_after_revision = event.node_before_revision;
    event.agent_after_revision = event.agent_before_revision;
    match audit.append_once(event) {
        Ok(_) => refusal,
        Err(err) if err.kind == "recovery_required" => err,
        Err(err) => RpcError::new(
            KIND_AUDIT_UNAVAILABLE,
            format!("{} (original refusal {}: {})", err.message, refusal.kind, refusal.message),
            refusal.hint,
        ),
    }
}

fn refuse(audit: &SettleAudit, ctx: &mut SettleAuditEvent, refusal: RpcError) -> RpcError {
    audit_refusal(audit, ctx.clone(), refusal)
}

fn audit_commit_unknown(audit: &SettleAudit, event: SettleAuditEvent, commit_error: RpcError) -> RpcError {
    match audit.append_once(event) {
        Ok(_) => commit_error,
        Err(err) if err.kind == "recovery_required" => err,
        Err(err) => RpcError::new(
            "recovery_required",
            format!("{}; commit_unknown audit also failed: {}", commit_error.message, err.message),
            "inspect core-state.json and settle-audit.jsonl before retrying",
        ),
    }
}

fn acceptance_audit_event(
    outcome: &str,
    refusal_code: &str,
    acceptance: &AttemptAcceptance,
    binding: &LiveBinding,
    before: EntityRevisions,
    after: EntityRevisions,
    ms: u64,
) -> SettleAuditEvent {
    SettleAuditEvent {
        operation: OPERATION_ACCEPT.into(),
        outcome: outcome.into(),
        refusal_code: refusal_code.into(),
        run_uuid: acceptance.run_uuid.clone(),
        attempt: acceptance.attempt,
        node_uuid: acceptance.node_uuid.clone(),
        agent_uuid: binding.agent_uuid.clone(),
        principal: principal_label(&acceptance.verifier.principal),
        credential_kind: credential_kind_label(acceptance.verifier.credential_kind).into(),
        grant_id: acceptance.verifier.grant_id.clone(),
        acceptance_id: acceptance.acceptance_id.clone(),
        acceptance_phase: acceptance_phase_label(acceptance.phase).into(),
        run_before_revision: before.run,
        run_after_revision: after.run,
        node_before_revision: before.node,
        node_after_revision: after.node,
        agent_before_revision: before.agent,
        agent_after_revision: after.agent,
        terminal_address: binding.terminal_address.clone(),
        workspace_id: binding.workspace_id.clone(),
        workspace_generation: binding.workspace_generation,
        session_digest: binding.session_digest.clone(),
        commands_digest: acceptance.commands_digest.clone(),
        command_count: acceptance.command_count,
        head_before: acceptance.head_before.clone().unwrap_or_default(),
        head_after: acceptance.head_after.clone().unwrap_or_default(),
        ms,
        ..Default::default()
    }
}

fn settled_audit_event(
    operation: &str,
    outcome: &str,
    refusal_code: &str,
    settlement: &SettlementRecord,
    acceptance: &AttemptAcceptance,
) -> SettleAuditEvent {
    SettleAuditEvent {
        operation: operation.into(),
        outcome: outcome.into(),
        refusal_code: refusal_code.into(),
        run_uuid: settlement.run_uuid.clone(),
        attempt: settlement.attempt,
        node_uuid: settlement.node_uuid.clone(),
        agent_uuid: settlement.agent_uuid.clone(),
        principal: principal_label(&acceptance.verifier.principal),
        credential_kind: credential_kind_label(acceptance.verifier.credential_kind).into(),
        grant_id: acceptance.verifier.grant_id.clone(),
        acceptance_id: acceptance.acceptance_id.clone(),
        acceptance_phase: acceptance_phase_label(acceptance.phase).into(),
        run_before_revision: settlement.before.run,
        run_after_revision: settlement.after.run,
        node_before_revision: settlement.before.node,
        node_after_revision: settlement.after.node,
        agent_before_revision: settlement.before.agent,
        agent_after_revision: settlement.after.agent,
        terminal_address: settlement.terminal_address.clone(),
        workspace_id: settlement.workspace_id.clone(),
        workspace_generation: settlement.workspace_generation,
        session_digest: settlement.session_digest.clone(),
        commands_digest: acceptance.commands_digest.clone(),
        command_count: acceptance.command_count,
        head_before: acceptance.head_before.clone().unwrap_or_default(),
        head_after: acceptance.head_after.clone().unwrap_or_default(),
        ms: settlement.settled_ms,
        ..Default::default()
    }
}

pub(in crate::api) async fn run_accept(core: Ctx<'_>, p: RunAcceptParams) -> Result<RunAcceptResult, RpcError> {
    let audit = SettleAudit::new(&orch_dir(core.core));
    let now = now_ms();
    let mut ctx = SettleAuditEvent {
        operation: OPERATION_ACCEPT.into(),
        run_uuid: p.run_uuid.clone(),
        attempt: p.attempt,
        run_before_revision: p.run_revision,
        node_before_revision: p.node_revision,
        agent_before_revision: p.agent_revision,
        ..Default::default()
    };

    let coordinator = p.coordinator_token.as_deref().map(str::trim).filter(|token| !token.is_empty());
    let capability = p.run_capability.as_deref().map(str::trim).filter(|token| !token.is_empty());
    let has_generation = p.run_generation.is_some();
    if coordinator.is_some() && (capability.is_some() || has_generation) {
        return Err(refuse(
            &audit,
            &mut ctx,
            RpcError::invalid_params("run.accept accepts exactly one credential form"),
        ));
    }
    if capability.is_some() != has_generation {
        return Err(refuse(&audit, &mut ctx, RpcError::invalid_params("run_capability requires run_generation")));
    }
    if coordinator.is_none() && capability.is_none() {
        return Err(refuse(
            &audit,
            &mut ctx,
            RpcError::invalid_params("run.accept requires coordinator_token or run_capability with run_generation"),
        ));
    }

    let (run, node, agent, principal, credential_kind) = {
        let st = core.lock();
        let (run, node, agent) = match load_attempt(&st, &p.run_uuid, p.attempt) {
            Ok(found) => found,
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        };
        ctx.node_uuid = run.node_uuid.clone();
        ctx.agent_uuid = run.agent_uuid.clone();
        ctx.run_before_revision = run.revision;
        ctx.node_before_revision = node.revision;
        ctx.agent_before_revision = agent.revision;
        ctx.terminal_address = run.terminal.clone().unwrap_or_default();
        ctx.workspace_id = run.workspace_id.clone().unwrap_or_default();
        ctx.commands_digest = acceptance_commands_digest(&run.acceptance);
        ctx.command_count = run.acceptance.len() as u32;

        let (principal, credential_kind, verifier_run) = if let Some(token) = coordinator {
            if !crate::orchestration::identity::coordinator(core.core, Some(token)) {
                return Err(refuse(&audit, &mut ctx, role_denied("run.accept requires a valid coordinator.token")));
            }
            (Principal::Human("coordinator".into()), CredentialKind::CoordinatorToken, None)
        } else {
            let token = capability.expect("checked above");
            let generation = p.run_generation.expect("checked above");
            let verifier = st
                .orchestration
                .core
                .runs()
                .values()
                .filter(|record| {
                    !st.orchestration.core.run_state(record).is_terminal()
                        && crate::orchestration::identity::owns(record, Some(token), Some(generation))
                })
                .min_by(|left, right| left.run_id.cmp(&right.run_id))
                .cloned();
            let Some(verifier) = verifier else {
                return Err(refuse(
                    &audit,
                    &mut ctx,
                    role_denied("run capability does not identify a non-terminal verifier run"),
                ));
            };
            (Principal::Agent(verifier.agent_uuid.clone()), CredentialKind::RunCapability, Some(verifier))
        };
        ctx.principal = principal_label(&principal);
        ctx.credential_kind = credential_kind_label(credential_kind).into();

        if let Some(verifier) = &verifier_run
            && (verifier.run_id == run.run_id
                || verifier.agent_uuid == run.agent_uuid
                || node.code_writers.contains(&verifier.agent_uuid))
        {
            return Err(refuse(
                &audit,
                &mut ctx,
                RpcError::new(
                    KIND_SELF_VERIFICATION_DENIED,
                    format!("verifier run {} cannot verify its own attempt", verifier.run_id),
                    "assign an independent verifier holding VerificationPassed=allow",
                ),
            ));
        }
        if let Some(record) = &run.acceptance_record {
            ctx.acceptance_id = record.acceptance_id.clone();
            ctx.acceptance_phase = acceptance_phase_label(record.phase).into();
            let repairs_commit = matches!(
                record.phase,
                AcceptancePhase::Accepting | AcceptancePhase::Passed | AcceptancePhase::Rejected
            );
            if repairs_commit
                && run.updated_ms == record.finished_ms.unwrap_or(record.started_ms)
                && let Ok(binding) = inspect_live_binding(core.core, &st, &run, &agent)
                && binding.binding_snapshot_digest == record.binding_snapshot_digest
            {
                let before =
                    EntityRevisions { run: run.revision.saturating_sub(1), node: node.revision, agent: agent.revision };
                let after = EntityRevisions { run: run.revision, node: node.revision, agent: agent.revision };
                let event = acceptance_audit_event(
                    "committed",
                    "",
                    record,
                    &binding,
                    before,
                    after,
                    record.finished_ms.unwrap_or(record.started_ms),
                );
                match audit.append_once(event) {
                    Ok(_) => {}
                    Err(err) if err.kind == "recovery_required" => return Err(err),
                    Err(err) => {
                        return Err(RpcError::new(
                            KIND_AUDIT_UNAVAILABLE,
                            format!(
                                "run {} acceptance is recorded but the committed audit could not be repaired: {}",
                                run.run_id, err.message
                            ),
                            "retry the same run.accept request to repair the acceptance audit entry",
                        ));
                    }
                }
            }
            let kind = if record.phase == AcceptancePhase::Accepting {
                KIND_ACCEPTANCE_IN_PROGRESS
            } else {
                KIND_ACCEPTANCE_ALREADY_RECORDED
            };
            return Err(refuse(
                &audit,
                &mut ctx,
                RpcError::new(
                    kind,
                    format!(
                        "run {} attempt {} already has an acceptance record in phase {}",
                        run.run_id,
                        run.attempt,
                        acceptance_phase_label(record.phase)
                    ),
                    "wait for the current acceptance or start a new attempt",
                ),
            ));
        }
        if let Err(err) = check_revisions(&run, &node, &agent, p.run_revision, p.node_revision, p.agent_revision) {
            return Err(refuse(&audit, &mut ctx, err));
        }
        if let Err(err) = check_active_lifecycle(&node, &agent) {
            return Err(refuse(&audit, &mut ctx, err));
        }
        if run.acceptance.is_empty() {
            return Err(refuse(
                &audit,
                &mut ctx,
                RpcError::new(
                    KIND_ACCEPTANCE_NOT_RECORDED,
                    format!("run {} has no declared acceptance commands", run.run_id),
                    "declare at least one acceptance command before running run.accept",
                ),
            ));
        }
        ctx.acceptance_phase = "accepting".into();
        (run, node, agent, principal, credential_kind)
    };

    let authority = match load_authority_store(&orch_dir(core.core)) {
        Ok(authority) => authority,
        Err(err) => return Err(refuse(&audit, &mut ctx, err)),
    };
    let grant_id = match check_verifier_authority(&authority, &node, &run, &principal, now) {
        Ok(grant_id) => grant_id,
        Err(err) => return Err(refuse(&audit, &mut ctx, err)),
    };
    ctx.grant_id = grant_id.clone();
    let identity_digest = verifier_identity_digest(&principal, credential_kind, &grant_id);

    let before = EntityRevisions { run: run.revision, node: node.revision, agent: agent.revision };
    let (accepting_run, accepting_record, accepting_binding) = {
        let mut st = core.lock();
        let (run, node, agent) = match load_attempt(&st, &p.run_uuid, p.attempt) {
            Ok(found) => found,
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        };
        if let Err(err) = check_revisions(&run, &node, &agent, p.run_revision, p.node_revision, p.agent_revision) {
            return Err(refuse(&audit, &mut ctx, err));
        }
        if let Err(err) = check_active_lifecycle(&node, &agent) {
            return Err(refuse(&audit, &mut ctx, err));
        }
        if run.acceptance_record.is_some() {
            if let Some(record) = &run.acceptance_record {
                ctx.acceptance_id = record.acceptance_id.clone();
                ctx.acceptance_phase = acceptance_phase_label(record.phase).into();
            }
            return Err(refuse(
                &audit,
                &mut ctx,
                RpcError::new(
                    KIND_ACCEPTANCE_ALREADY_RECORDED,
                    format!("run {} attempt {} acceptance was recorded concurrently", run.run_id, run.attempt),
                    "read the current acceptance record before retrying",
                ),
            ));
        }
        let binding = match inspect_live_binding(core.core, &st, &run, &agent) {
            Ok(binding) => binding,
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        };
        let commands_digest = acceptance_commands_digest(&run.acceptance);
        let acceptance_id = acceptance_id_for(
            &run.run_id,
            run.attempt,
            &commands_digest,
            &binding.binding_snapshot_digest,
            &identity_digest,
        );
        let started_ms = now_ms();
        let record = AttemptAcceptance {
            acceptance_id,
            run_uuid: run.run_id.clone(),
            attempt: run.attempt,
            node_uuid: run.node_uuid.clone(),
            verifier: crate::orchestration::run::VerifierIdentity {
                principal: principal.clone(),
                credential_kind,
                grant_id: grant_id.clone(),
                identity_digest,
            },
            phase: AcceptancePhase::Accepting,
            commands_digest,
            command_count: run.acceptance.len() as u32,
            outcomes: Vec::new(),
            failure_code: None,
            head_before: None,
            head_after: None,
            clean_before: None,
            clean_after: None,
            binding_snapshot_digest: binding.binding_snapshot_digest.clone(),
            started_ms,
            finished_ms: None,
        };
        let mut candidate = st.orchestration.core.clone();
        let mut next_run = run.clone();
        next_run.acceptance_record = Some(record.clone());
        next_run.updated_ms = started_ms;
        let next_run = match candidate.put_run(next_run) {
            Ok(next_run) => next_run,
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        };
        let after = EntityRevisions { run: next_run.revision, node: node.revision, agent: agent.revision };
        match commit_core_candidate(&mut st, candidate) {
            Ok(()) => {}
            Err(err) if err.kind == KIND_COMMIT_UNKNOWN => {
                let event = acceptance_audit_event("commit_unknown", "", &record, &binding, before, after, started_ms);
                return Err(audit_commit_unknown(&audit, event, err));
            }
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        }
        (next_run, record, binding)
    };
    ctx.run_before_revision = accepting_run.revision;
    ctx.node_before_revision = before.node;
    ctx.agent_before_revision = before.agent;
    ctx.acceptance_id = accepting_record.acceptance_id.clone();
    ctx.acceptance_phase = acceptance_phase_label(accepting_record.phase).into();

    let mut audit_error: Option<RpcError> = None;
    let accepting_after = EntityRevisions { run: accepting_run.revision, node: before.node, agent: before.agent };
    match audit.append_once(acceptance_audit_event(
        "committed",
        "",
        &accepting_record,
        &accepting_binding,
        before,
        accepting_after,
        accepting_record.started_ms,
    )) {
        Ok(_) => {}
        Err(err) if err.kind == "recovery_required" => return Err(err),
        Err(err) => audit_error = Some(err),
    }

    let workspace_path = accepting_binding.workspace_path.clone();
    let mut head_before: Option<String> = None;
    let mut head_after: Option<String> = None;
    let mut clean_before: Option<bool> = None;
    let mut clean_after: Option<bool> = None;
    let mut failure_code: Option<String> = None;
    match crate::orchestration::report::head_async(&workspace_path).await {
        Ok(head) => {
            head_before = Some(head);
            match crate::orchestration::report::worktree_dirty_async(&workspace_path).await {
                Ok(dirty) => {
                    clean_before = Some(dirty.is_empty());
                    if !dirty.is_empty() {
                        failure_code = Some("workspace_dirty".into());
                    }
                }
                Err(_) => failure_code = Some("worktree_unavailable".into()),
            }
        }
        Err(_) => failure_code = Some("head_unavailable".into()),
    }
    let mut outcomes = Vec::new();
    if failure_code.is_none() {
        match crate::orchestration::report::run_acceptance_records(
            core.core,
            &accepting_run.acceptance,
            &workspace_path,
            None,
        )
        .await
        {
            Ok(result) => {
                outcomes = result.outcomes;
                failure_code = result.failure_code;
            }
            Err(_) => failure_code = Some("command_could_not_run".into()),
        }
    }
    if failure_code.is_none() {
        match crate::orchestration::report::head_async(&workspace_path).await {
            Ok(head) => {
                if head_before.as_deref() != Some(head.as_str()) {
                    failure_code = Some("head_changed".into());
                }
                head_after = Some(head);
            }
            Err(_) => failure_code = Some("head_unavailable".into()),
        }
    }
    if failure_code.is_none() {
        match crate::orchestration::report::worktree_dirty_async(&workspace_path).await {
            Ok(dirty) => {
                clean_after = Some(dirty.is_empty());
                if !dirty.is_empty() {
                    failure_code = Some("workspace_dirty".into());
                }
            }
            Err(_) => failure_code = Some("worktree_unavailable".into()),
        }
    }

    let accepting_before = EntityRevisions { run: accepting_run.revision, node: before.node, agent: before.agent };
    let (final_run, final_node, final_agent, final_record, final_binding) = {
        let mut st = core.lock();
        let (run, node, agent) = match load_attempt(&st, &p.run_uuid, p.attempt) {
            Ok(found) => found,
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        };
        let Some(current) = run.acceptance_record.clone() else {
            return Err(refuse(
                &audit,
                &mut ctx,
                RpcError::new(
                    KIND_ACCEPTANCE_STALE,
                    format!("run {} acceptance record disappeared while accepting", run.run_id),
                    "record a fresh independent acceptance",
                ),
            ));
        };
        if current.phase != AcceptancePhase::Accepting || !current.same_identity(&accepting_record) {
            return Err(refuse(
                &audit,
                &mut ctx,
                RpcError::new(
                    KIND_ACCEPTANCE_STALE,
                    format!("run {} acceptance record changed while accepting", run.run_id),
                    "read the current acceptance record",
                ),
            ));
        }
        if let Err(err) = check_revisions(&run, &node, &agent, accepting_run.revision, before.node, before.agent) {
            return Err(refuse(&audit, &mut ctx, err));
        }
        let live = inspect_live_binding(core.core, &st, &run, &agent);
        match &live {
            Ok(binding) if binding.binding_snapshot_digest != current.binding_snapshot_digest => {
                if failure_code.is_none() {
                    failure_code = Some(KIND_BINDING_MISMATCH.into());
                }
            }
            Err(err) => {
                if failure_code.is_none() {
                    failure_code = Some(err.kind.clone());
                }
            }
            _ => {}
        }
        let phase = if failure_code.is_none() { AcceptancePhase::Passed } else { AcceptancePhase::Rejected };
        let mut record = current;
        record.phase = phase;
        record.outcomes = outcomes;
        record.failure_code = failure_code.clone();
        record.head_before = head_before;
        record.head_after = head_after;
        record.clean_before = clean_before;
        record.clean_after = clean_after;
        record.finished_ms = Some(now_ms().max(record.started_ms));
        let mut candidate = st.orchestration.core.clone();
        let mut next_run = run.clone();
        next_run.acceptance_record = Some(record.clone());
        next_run.updated_ms = record.finished_ms.unwrap_or_else(now_ms);
        let next_run = match candidate.put_run(next_run) {
            Ok(next_run) => next_run,
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        };
        let next_node = candidate
            .state()
            .nodes
            .get(&run.node_uuid)
            .cloned()
            .ok_or_else(|| RpcError::internal("accepted node disappeared"))?;
        let next_agent = candidate
            .state()
            .agents
            .get(&run.agent_uuid)
            .cloned()
            .ok_or_else(|| RpcError::internal("accepted agent disappeared"))?;
        let after = EntityRevisions { run: next_run.revision, node: next_node.revision, agent: next_agent.revision };
        match commit_core_candidate(&mut st, candidate) {
            Ok(()) => {}
            Err(err) if err.kind == KIND_COMMIT_UNKNOWN => {
                let event = acceptance_audit_event(
                    "commit_unknown",
                    "",
                    &record,
                    &accepting_binding,
                    accepting_before,
                    after,
                    record.finished_ms.unwrap_or(now),
                );
                return Err(audit_commit_unknown(&audit, event, err));
            }
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        }
        (next_run, next_node, next_agent, record, live.ok().unwrap_or_else(|| accepting_binding.clone()))
    };
    let terminal_after =
        EntityRevisions { run: final_run.revision, node: final_node.revision, agent: final_agent.revision };
    let audit_event_id = match audit.append_once(acceptance_audit_event(
        "committed",
        "",
        &final_record,
        &final_binding,
        accepting_before,
        terminal_after,
        final_record.finished_ms.unwrap_or(now),
    )) {
        Ok(id) => id,
        Err(err) if err.kind == "recovery_required" => return Err(err),
        Err(err) => {
            audit_error.get_or_insert(err);
            String::new()
        }
    };
    if let Some(err) = audit_error {
        return Err(err);
    }
    let run_view = {
        let st = core.lock();
        super::run_view_in_state(Some(&st), &final_run)
    };
    Ok(RunAcceptResult {
        run: run_view,
        run_revision: final_run.revision,
        node: final_node,
        agent: final_agent,
        acceptance: Some(final_record),
        settlement: final_run.settlement.clone(),
        audit_event_id,
    })
}

pub(in crate::api) async fn run_settle(core: Ctx<'_>, p: RunSettleParams) -> Result<RunSettleResult, RpcError> {
    let audit = SettleAudit::new(&orch_dir(core.core));
    let now = now_ms();
    let mut ctx = SettleAuditEvent {
        operation: OPERATION_SETTLE.into(),
        run_uuid: p.run_uuid.clone(),
        attempt: p.attempt,
        acceptance_id: p.acceptance_id.clone(),
        run_before_revision: p.run_revision,
        node_before_revision: p.node_revision,
        agent_before_revision: p.agent_revision,
        ..Default::default()
    };
    let token = p.coordinator_token.as_deref().map(str::trim).filter(|token| !token.is_empty());
    if token.is_none() || !crate::orchestration::identity::coordinator(core.core, token) {
        return Err(refuse(&audit, &mut ctx, role_denied("run.settle requires valid coordinator.token credentials")));
    }
    if let Err(err) = super::require_coordinator_active(core.core, token) {
        return Err(refuse(&audit, &mut ctx, err));
    }

    let (run, node, agent, existing_settlement) = {
        let st = core.lock();
        let (run, node, agent) = match load_attempt(&st, &p.run_uuid, p.attempt) {
            Ok(found) => found,
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        };
        ctx.node_uuid = run.node_uuid.clone();
        ctx.agent_uuid = run.agent_uuid.clone();
        ctx.run_before_revision = run.revision;
        ctx.node_before_revision = node.revision;
        ctx.agent_before_revision = agent.revision;
        ctx.terminal_address = run.terminal.clone().unwrap_or_default();
        ctx.workspace_id = run.workspace_id.clone().unwrap_or_default();
        let settlement = run.settlement.clone();
        (run, node, agent, settlement)
    };

    if let Some(settlement) = existing_settlement {
        let same_settlement_request = settlement.acceptance_id == p.acceptance_id
            && settlement.before.run == p.run_revision
            && settlement.before.node == p.node_revision
            && settlement.before.agent == p.agent_revision;
        if !same_settlement_request
            && let Err(err) = check_revisions(&run, &node, &agent, p.run_revision, p.node_revision, p.agent_revision)
        {
            return Err(refuse(&audit, &mut ctx, err));
        }
        let Some(acceptance) = run.acceptance_record.clone() else {
            return Err(refuse(
                &audit,
                &mut ctx,
                RpcError::new(
                    KIND_ACCEPTANCE_NOT_RECORDED,
                    format!("run {} is settled without an acceptance record", run.run_id),
                    "inspect core-state.json before retrying",
                ),
            ));
        };
        let event = settled_audit_event(OPERATION_SETTLE, "committed", "", &settlement, &acceptance);
        return match audit.append_once(event) {
            Ok(_) => Err(RpcError::new(
                KIND_ALREADY_SETTLED,
                format!(
                    "run {} attempt {} is already settled by {}",
                    run.run_id, run.attempt, settlement.settlement_id
                ),
                "read the existing settlement instead of advancing the attempt again",
            )),
            Err(err) if err.kind == "recovery_required" => Err(err),
            Err(err) => Err(RpcError::new(
                KIND_AUDIT_UNAVAILABLE,
                format!(
                    "run {} is already settled but the committed audit could not be repaired: {}",
                    run.run_id, err.message
                ),
                "retry the same run.settle request to repair the audit entry",
            )),
        };
    }

    if let Err(err) = check_revisions(&run, &node, &agent, p.run_revision, p.node_revision, p.agent_revision) {
        return Err(refuse(&audit, &mut ctx, err));
    }
    if let Err(err) = check_active_lifecycle(&node, &agent) {
        return Err(refuse(&audit, &mut ctx, err));
    }
    if let Some(acceptance) = run.acceptance_record.as_ref() {
        ctx.principal = principal_label(&acceptance.verifier.principal);
        ctx.credential_kind = credential_kind_label(acceptance.verifier.credential_kind).into();
        ctx.grant_id = acceptance.verifier.grant_id.clone();
        ctx.acceptance_id = acceptance.acceptance_id.clone();
        ctx.acceptance_phase = acceptance_phase_label(acceptance.phase).into();
        ctx.commands_digest = acceptance.commands_digest.clone();
        ctx.command_count = acceptance.command_count;
        ctx.head_before = acceptance.head_before.clone().unwrap_or_default();
        ctx.head_after = acceptance.head_after.clone().unwrap_or_default();
    }
    if let Err(err) = check_acceptance_evidence(&run, &node, &p.acceptance_id, None) {
        return Err(refuse(&audit, &mut ctx, err));
    }
    let binding = {
        let st = core.lock();
        match inspect_live_binding(core.core, &st, &run, &agent) {
            Ok(binding) => binding,
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        }
    };
    ctx.terminal_address = binding.terminal_address.clone();
    ctx.workspace_id = binding.workspace_id.clone();
    ctx.workspace_generation = binding.workspace_generation;
    ctx.session_digest = binding.session_digest.clone();
    let acceptance =
        match check_acceptance_evidence(&run, &node, &p.acceptance_id, Some(&binding.binding_snapshot_digest)) {
            Ok(acceptance) => acceptance.clone(),
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        };

    let workspace_path = binding.workspace_path.clone();
    match crate::orchestration::report::head_async(&workspace_path).await {
        Ok(head) => {
            if Some(head.as_str()) != acceptance.head_after.as_deref() {
                return Err(refuse(
                    &audit,
                    &mut ctx,
                    RpcError::new(
                        KIND_HEAD_CHANGED,
                        format!(
                            "worktree HEAD {} differs from accepted HEAD {}",
                            head,
                            acceptance.head_after.as_deref().unwrap_or("")
                        ),
                        "re-run acceptance after the HEAD change",
                    ),
                ));
            }
        }
        Err(err) => {
            return Err(refuse(
                &audit,
                &mut ctx,
                binding_mismatch(format!("cannot verify worktree HEAD: {}", err.message)),
            ));
        }
    }
    match crate::orchestration::report::worktree_dirty_async(&workspace_path).await {
        Ok(dirty) if !dirty.is_empty() => {
            return Err(refuse(
                &audit,
                &mut ctx,
                RpcError::new(
                    KIND_WORKSPACE_DIRTY,
                    format!("worktree has uncommitted changes: {}", dirty.join(", ")),
                    "clean the worktree before settling",
                ),
            ));
        }
        Ok(_) => {}
        Err(err) => {
            return Err(refuse(
                &audit,
                &mut ctx,
                binding_mismatch(format!("cannot verify worktree cleanliness: {}", err.message)),
            ));
        }
    }

    let (next_run, next_node, next_agent, acceptance, settlement, audit_event_id) = {
        let mut st = core.lock();
        let (run, node, agent) = match load_attempt(&st, &p.run_uuid, p.attempt) {
            Ok(found) => found,
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        };
        if let Err(err) = check_revisions(&run, &node, &agent, p.run_revision, p.node_revision, p.agent_revision) {
            return Err(refuse(&audit, &mut ctx, err));
        }
        if run.settlement.is_some() {
            return Err(refuse(
                &audit,
                &mut ctx,
                RpcError::new(
                    KIND_ALREADY_SETTLED,
                    format!("run {} attempt {} is already settled", run.run_id, run.attempt),
                    "read the existing settlement instead of advancing the attempt again",
                ),
            ));
        }
        if let Err(err) = check_active_lifecycle(&node, &agent) {
            return Err(refuse(&audit, &mut ctx, err));
        }
        if let Err(err) = check_acceptance_evidence(&run, &node, &p.acceptance_id, None) {
            return Err(refuse(&audit, &mut ctx, err));
        }
        let current_binding = match inspect_live_binding(core.core, &st, &run, &agent) {
            Ok(binding) => binding,
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        };
        let acceptance = match check_acceptance_evidence(
            &run,
            &node,
            &p.acceptance_id,
            Some(&current_binding.binding_snapshot_digest),
        ) {
            Ok(acceptance) => acceptance.clone(),
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        };
        let tx = SettleLiveTx {
            run_uuid: run.run_id.clone(),
            attempt: run.attempt,
            expected_run_revision: p.run_revision,
            expected_node_revision: p.node_revision,
            expected_agent_revision: p.agent_revision,
            acceptance_id: acceptance.acceptance_id.clone(),
            terminal_address: current_binding.terminal_address.clone(),
            workspace_id: current_binding.workspace_id.clone(),
            workspace_generation: current_binding.workspace_generation,
            session_digest: current_binding.session_digest.clone(),
            binding_snapshot_digest: current_binding.binding_snapshot_digest.clone(),
            settled_ms: now,
        };
        let mut candidate = st.orchestration.core.clone();
        if let Err(err) = candidate.tx_settle_live(tx) {
            return Err(refuse(&audit, &mut ctx, err));
        }
        let next_run =
            candidate.run_by_uuid(&run.run_id).cloned().ok_or_else(|| RpcError::internal("settled run disappeared"))?;
        let next_node = candidate
            .state()
            .nodes
            .get(&run.node_uuid)
            .cloned()
            .ok_or_else(|| RpcError::internal("settled node disappeared"))?;
        let next_agent = candidate
            .state()
            .agents
            .get(&run.agent_uuid)
            .cloned()
            .ok_or_else(|| RpcError::internal("settled agent disappeared"))?;
        let settlement = next_run.settlement.clone().ok_or_else(|| RpcError::internal("settlement record missing"))?;
        match commit_core_candidate(&mut st, candidate) {
            Ok(()) => {}
            Err(err) if err.kind == KIND_COMMIT_UNKNOWN => {
                let event = settled_audit_event(OPERATION_SETTLE, "commit_unknown", "", &settlement, &acceptance);
                return Err(audit_commit_unknown(&audit, event, err));
            }
            Err(err) => return Err(refuse(&audit, &mut ctx, err)),
        }
        let event = settled_audit_event(OPERATION_SETTLE, "committed", "", &settlement, &acceptance);
        let audit_event_id = match audit.append_once(event) {
            Ok(id) => id,
            Err(err) if err.kind == "recovery_required" => return Err(err),
            Err(err) => return Err(err),
        };
        (next_run, next_node, next_agent, acceptance, settlement, audit_event_id)
    };
    let run_view = {
        let st = core.lock();
        super::run_view_in_state(Some(&st), &next_run)
    };
    Ok(RunSettleResult {
        run: run_view,
        run_revision: next_run.revision,
        node: next_node,
        agent: next_agent,
        acceptance: Some(acceptance),
        settlement: Some(settlement),
        audit_event_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::CoreInfo;
    use crate::orchestration::authority::{
        AuthorityDomain, GrantStatus, PermissionGrant, PermissionRule, PermissionTier, Principal,
    };
    use crate::orchestration::core_sm::{AgentWindowMode, NodeKind, QueueReservation};
    use crate::orchestration::sandbox::EnforcementState;
    use crate::orchestration::types::{AUTHORITY_FILE, AuthorityFile, WorkspaceRecord};
    use crate::paths::Paths;
    use crate::runtime::Core;
    use crate::terminals::NewTerminal;
    use std::path::{Path, PathBuf};
    use std::process::Command as StdCommand;
    use std::sync::Arc;

    struct Harness {
        core: Arc<Core>,
        root: PathBuf,
        workspace: PathBuf,
        run_id: String,
        node_id: String,
        agent_id: String,
        terminal_address: String,
        token: String,
    }

    fn git_workspace(tag: &str, root: &Path) -> PathBuf {
        let dir = root.join(tag);
        std::fs::create_dir_all(&dir).expect("workspace dir");
        let git = |args: &[&str]| {
            let out = StdCommand::new("git").arg("-C").arg(&dir).args(args).output().expect("git runs");
            assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
        };
        git(&["init", "-b", "main"]);
        git(&["config", "user.email", "test@example.invalid"]);
        git(&["config", "user.name", "Test"]);
        std::fs::write(dir.join("file.txt"), "one\n").expect("seed");
        git(&["add", "."]);
        git(&["commit", "-m", "one"]);
        dir
    }

    fn write_grant(dir: &Path, grantee: Principal) {
        let grant = PermissionGrant {
            grant_id: "g-verify".into(),
            parent_grant_id: None,
            issuer: Principal::Human("owner".into()),
            grantee,
            domain: AuthorityDomain::ProjectAuthority,
            rules: vec![PermissionRule::new(
                crate::orchestration::authority::ACTION_VERIFICATION_PASSED,
                "*",
                PermissionTier::Allow,
            )],
            expires_at_ms: Some(u64::MAX),
            budget_limit: None,
            revocation_epoch: 0,
            one_time: false,
            consumed: false,
            status: GrantStatus::Active,
            bound_params_digest: None,
            preset: None,
            source: None,
            content_digest: None,
        };
        let file = AuthorityFile {
            grants: std::collections::BTreeMap::from([(grant.grant_id.clone(), grant)]),
            ..AuthorityFile::default()
        };
        std::fs::write(dir.join(AUTHORITY_FILE), serde_json::to_vec_pretty(&file).expect("authority serializes"))
            .expect("authority file");
    }

    fn setup(tag: &str, acceptance: Vec<String>) -> Harness {
        let root = crate::test_tmp().join(format!("hc-settle-api-{tag}-{}", crate::platform::random_hex()));
        let paths = Paths {
            coordinator_token_path: root.join("torcho/coordinator.token"),
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
            state: root.join("state"),
            config: root.join("config.toml"),
        };
        paths.create_dirs().expect("dirs");
        let workspace = git_workspace("repo", &root);
        let mut core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).expect("core starts");
        let token = "ab".repeat(32);
        Arc::get_mut(&mut core).expect("sole core owner").coordinator_digest =
            Some(crate::orchestration::identity::digest(&token).expect("digest"));
        let run_id = "run-live-1".to_string();
        let node_id = "node-live-1".to_string();
        let agent_id = "agent-live-1".to_string();
        let workspace_id = "wt-live-1".to_string();
        let terminal_address;
        {
            let mut st = core.lock();
            let terminal_id = st
                .reg
                .create(
                    NewTerminal {
                        argv: vec!["sh".into()],
                        cwd: workspace.to_string_lossy().into_owned(),
                        ..Default::default()
                    },
                    1000,
                )
                .expect("terminal");
            {
                let terminal = st.reg.terminals.get_mut(&terminal_id).expect("terminal row");
                terminal.pid = Some(4242);
                terminal.program_started_ms = Some(1000);
                terminal.restart_delay_ms = 0;
                terminal_address = terminal.address.clone();
            }
            st.attach_test_holder("test-holder", &[terminal_id]);
            st.orchestration.workspaces.workspaces.insert(
                workspace_id.clone(),
                WorkspaceRecord {
                    workspace_id: workspace_id.clone(),
                    generation: 7,
                    repo_id: "repo-1".into(),
                    path: workspace.to_string_lossy().into_owned(),
                    branch: "main".into(),
                    created_ms: 1,
                    common_dir: workspace.join(".git").to_string_lossy().into_owned(),
                    name: "repo".into(),
                },
            );
            st.orchestration
                .core
                .insert_node(NodeRow {
                    node_uuid: node_id.clone(),
                    handle: "node-live".into(),
                    node_kind: NodeKind::Task,
                    title: "live node".into(),
                    summary: "live node summary".into(),
                    revision: 0,
                    state: NodeState::Active,
                    attempt: 1,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: Default::default(),
                    deterministic_receipt: None,
                    decision_cursor: None,
                })
                .expect("node");
            st.orchestration
                .core
                .insert_agent(AgentRow {
                    agent_uuid: agent_id.clone(),
                    handle: "worker-live".into(),
                    display_name: "live".into(),
                    revision: 0,
                    state: AgentState::Active,
                    parent_agent_uuid: None,
                    worktree_uuid: Some(workspace_id.clone()),
                    node_queue: Vec::new(),
                    inbox: Vec::new(),
                    worktree_retention_intent_key: None,
                    revocation_epoch: 0,
                    sandbox_state: EnforcementState::Disabled,
                    window_mode: AgentWindowMode::Visible,
                    terminal_address: Some(terminal_address.clone()),
                    session: None,
                })
                .expect("agent");
            st.orchestration.core.state_mut().worktree_bindings.insert(workspace_id.clone(), agent_id.clone());
            let mut run = crate::orchestration::run::sample_record(NodeState::Active);
            run.run_id = run_id.clone();
            run.node_uuid = node_id.clone();
            run.agent_uuid = agent_id.clone();
            run.acceptance = acceptance;
            run.terminal = Some(terminal_address.clone());
            run.workspace_id = Some(workspace_id);
            run.bound_pid = Some(4242);
            run.bound_started_ms = Some(1000);
            st.orchestration.core.put_run(run).expect("run");
        }
        write_grant(&orch_dir(core.as_ref()), Principal::Human("coordinator".into()));
        Harness { core, root, workspace, run_id, node_id, agent_id, terminal_address, token }
    }

    fn call(core: &Arc<Core>) -> crate::api::Call<'_> {
        crate::api::Call { core, conn: None, peer: None, plain: None, can_wait: false }
    }

    fn accept_params(h: &Harness, run_revision: u64) -> RunAcceptParams {
        RunAcceptParams {
            run_uuid: h.run_id.clone(),
            attempt: 1,
            run_revision,
            node_revision: 0,
            agent_revision: 0,
            coordinator_token: Some(h.token.clone()),
            run_capability: None,
            run_generation: None,
        }
    }

    fn settle_params(h: &Harness, run_revision: u64, acceptance_id: &str) -> RunSettleParams {
        RunSettleParams {
            run_uuid: h.run_id.clone(),
            attempt: 1,
            run_revision,
            node_revision: 0,
            agent_revision: 0,
            acceptance_id: acceptance_id.into(),
            coordinator_token: Some(h.token.clone()),
        }
    }

    fn audit_dir(h: &Harness) -> PathBuf {
        h.core.paths.state.join(crate::orchestration::DIR)
    }

    #[cfg(unix)]
    fn chmod_dir(dir: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).expect("set dir mode");
    }

    #[cfg(unix)]
    fn block_audit_appends(h: &Harness) -> PathBuf {
        use std::os::unix::fs::symlink;
        let path = audit_dir(h).join(crate::orchestration::audit::SETTLE_AUDIT_FILE);
        if std::fs::symlink_metadata(&path).is_ok() {
            std::fs::remove_file(&path).expect("remove existing audit");
        }
        symlink(h.root.join("missing-audit-dir/settle-audit.jsonl"), &path).expect("dangling audit symlink");
        path
    }

    #[tokio::test]
    async fn accept_and_settle_live_run_preserves_terminal_and_repairs_audit() {
        let h = setup("happy", vec!["true".into()]);
        let call = call(&h.core);
        let accepted = run_accept(&call, accept_params(&h, 0)).await.expect("accept");
        assert_eq!(accepted.run_revision, 2);
        assert_eq!((accepted.node.revision, accepted.agent.revision), (0, 0));
        let acceptance = accepted.acceptance.as_ref().expect("acceptance");
        assert_eq!(acceptance.phase, AcceptancePhase::Passed);
        assert_eq!(acceptance.outcomes.len(), 1);
        assert_eq!(acceptance.outcomes[0].exit_code, Some(0));
        assert!(accepted.settlement.is_none());
        assert!(!accepted.audit_event_id.is_empty());
        {
            let st = h.core.lock();
            let run = st.orchestration.core.run_by_uuid(&h.run_id).expect("run");
            assert_eq!(run.last_exit, crate::orchestration::run::LastExit::default());
            assert_eq!(st.orchestration.core.state().nodes[&h.node_id].state, NodeState::Active);
            assert_eq!(st.orchestration.core.state().agents[&h.agent_id].state, AgentState::Active);
            let terminal = st.reg.terminals.values().find(|t| t.address == h.terminal_address).expect("terminal");
            assert!(terminal.is_live());
            assert_eq!(terminal.pid, Some(4242));
        }
        let audit = SettleAudit::new(&audit_dir(&h));
        assert_eq!(audit.read().expect("audit").len(), 2);

        let accepted_id = acceptance.acceptance_id.clone();
        let settled = run_settle(&call, settle_params(&h, 2, &accepted_id)).await.expect("settle");
        assert_eq!(settled.run_revision, 3);
        assert_eq!((settled.node.revision, settled.agent.revision), (1, 1));
        assert_eq!(settled.node.state, NodeState::Completed);
        assert_eq!(settled.agent.state, AgentState::Idle);
        let settlement = settled.settlement.as_ref().expect("settlement");
        assert_eq!(settlement.before, EntityRevisions { run: 2, node: 0, agent: 0 });
        assert_eq!(settlement.after, EntityRevisions { run: 3, node: 1, agent: 1 });
        {
            let st = h.core.lock();
            let run = st.orchestration.core.run_by_uuid(&h.run_id).expect("run");
            assert_eq!(run.outcome, Some(crate::orchestration::run::Outcome::Completed));
            assert_eq!(run.last_exit, crate::orchestration::run::LastExit::default());
            assert_eq!(run.terminal.as_deref(), Some(h.terminal_address.as_str()));
            assert_eq!(run.workspace_id.as_deref(), Some("wt-live-1"));
            assert_eq!(run.bound_pid, Some(4242));
            assert_eq!(run.bound_started_ms, Some(1000));
            let terminal = st.reg.terminals.values().find(|t| t.address == h.terminal_address).expect("terminal");
            assert!(terminal.is_live());
            assert_eq!(terminal.pid, Some(4242));
            assert_eq!(terminal.program_started_ms, Some(1000));
            assert_eq!(
                st.orchestration.core.state().worktree_bindings.get("wt-live-1").map(String::as_str),
                Some(h.agent_id.as_str())
            );
        }

        let before_duplicate = audit.read().expect("audit").len();
        let duplicate = run_settle(&call, settle_params(&h, 2, &accepted_id)).await.expect_err("already settled");
        assert_eq!(duplicate.kind, KIND_ALREADY_SETTLED);
        assert_eq!(audit.read().expect("audit").len(), before_duplicate);

        std::fs::remove_file(audit.path()).expect("remove audit");
        let repaired = run_settle(&call, settle_params(&h, 2, &accepted_id)).await.expect_err("already settled");
        assert_eq!(repaired.kind, KIND_ALREADY_SETTLED);
        assert_eq!(audit.read().expect("repaired audit").len(), 1);
        drop(call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);
    }

    #[tokio::test]
    async fn accept_refuses_ambiguous_credentials_stale_revisions_and_missing_authority() {
        let h = setup("accept-refuse", vec!["true".into()]);
        let call = call(&h.core);
        let mut params = accept_params(&h, 0);
        params.run_capability = Some("ab".repeat(32));
        params.run_generation = Some(1);
        assert_eq!(run_accept(&call, params).await.expect_err("ambiguous").kind, "invalid_params");

        let mut params = accept_params(&h, 0);
        params.coordinator_token = None;
        assert_eq!(run_accept(&call, params).await.expect_err("missing").kind, "invalid_params");

        let mut params = accept_params(&h, 0);
        params.coordinator_token = Some("cd".repeat(32));
        assert_eq!(run_accept(&call, params).await.expect_err("wrong token").kind, "role_denied");

        let mut params = accept_params(&h, 0);
        params.run_revision = 1;
        assert_eq!(run_accept(&call, params).await.expect_err("stale").kind, KIND_REVISION_CONFLICT);
        {
            let st = h.core.lock();
            let run = st.orchestration.core.run_by_uuid(&h.run_id).expect("run");
            assert_eq!(run.revision, 0);
            assert!(run.acceptance_record.is_none());
        }

        std::fs::remove_file(orch_dir(h.core.as_ref()).join(AUTHORITY_FILE)).expect("remove authority");
        let denied = run_accept(&call, accept_params(&h, 0)).await.expect_err("no grant");
        assert!(
            matches!(denied.kind.as_str(), "permission_denied" | "needs_authority"),
            "unexpected refusal: {denied:?}"
        );
        let audit = SettleAudit::new(&audit_dir(&h));
        assert_eq!(audit.read().expect("audit").len(), 4, "identical refusals are deduplicated");
        drop(call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);
    }

    #[tokio::test]
    async fn dirty_acceptance_is_rejected_and_settle_refuses_it() {
        let h = setup("dirty", vec!["true".into()]);
        std::fs::write(h.workspace.join("dirty.txt"), "dirty\n").expect("dirty file");
        let call = call(&h.core);
        let accepted = run_accept(&call, accept_params(&h, 0)).await.expect("accept records rejection");
        let acceptance = accepted.acceptance.as_ref().expect("acceptance");
        assert_eq!(acceptance.phase, AcceptancePhase::Rejected);
        assert_eq!(acceptance.failure_code.as_deref(), Some("workspace_dirty"));
        assert_eq!(accepted.run_revision, 2);
        assert_eq!(accepted.node.state, NodeState::Active);
        assert_eq!(accepted.agent.state, AgentState::Active);
        let refused = run_settle(&call, settle_params(&h, 2, &acceptance.acceptance_id)).await.expect_err("rejected");
        assert_eq!(refused.kind, KIND_ACCEPTANCE_REJECTED);
        {
            let st = h.core.lock();
            assert_eq!(st.orchestration.core.run_by_uuid(&h.run_id).expect("run").revision, 2);
            assert_eq!(st.orchestration.core.state().nodes[&h.node_id].state, NodeState::Active);
            assert_eq!(st.orchestration.core.state().agents[&h.agent_id].state, AgentState::Active);
        }
        drop(call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);
    }

    #[tokio::test]
    async fn settle_refuses_bad_credentials_stale_revisions_and_finished_terminal() {
        let h = setup("settle-refuse", vec!["true".into()]);
        let call = call(&h.core);
        let accepted = run_accept(&call, accept_params(&h, 0)).await.expect("accept");
        let acceptance_id = accepted.acceptance.as_ref().expect("acceptance").acceptance_id.clone();

        let mut params = settle_params(&h, 2, &acceptance_id);
        params.coordinator_token = None;
        assert_eq!(run_settle(&call, params).await.expect_err("no token").kind, "role_denied");

        let mut params = settle_params(&h, 2, &acceptance_id);
        params.coordinator_token = Some("cd".repeat(32));
        assert_eq!(run_settle(&call, params).await.expect_err("wrong token").kind, "role_denied");

        let mut params = settle_params(&h, 2, &acceptance_id);
        params.run_revision = 1;
        assert_eq!(run_settle(&call, params).await.expect_err("stale").kind, KIND_REVISION_CONFLICT);

        let mut params = settle_params(&h, 2, &acceptance_id);
        params.acceptance_id = "missing".into();
        assert_eq!(run_settle(&call, params).await.expect_err("missing acceptance").kind, KIND_ACCEPTANCE_NOT_RECORDED);

        {
            let mut st = h.core.lock();
            let terminal = st.reg.terminals.values_mut().find(|t| t.address == h.terminal_address).expect("terminal");
            terminal.state = "finished".into();
        }
        let err = run_settle(&call, settle_params(&h, 2, &acceptance_id)).await.expect_err("terminal finished");
        assert_eq!(err.kind, KIND_TERMINAL_NOT_LIVE);
        {
            let st = h.core.lock();
            assert_eq!(st.orchestration.core.run_by_uuid(&h.run_id).expect("run").revision, 2);
            assert_eq!(st.orchestration.core.state().nodes[&h.node_id].state, NodeState::Active);
            assert_eq!(st.orchestration.core.state().agents[&h.agent_id].state, AgentState::Active);
        }
        drop(call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);
    }

    #[tokio::test]
    async fn settle_refuses_binding_mismatch_and_ambiguous_queue() {
        let h = setup("settle-binding", vec!["true".into()]);
        let call = call(&h.core);
        let accepted = run_accept(&call, accept_params(&h, 0)).await.expect("accept");
        let acceptance_id = accepted.acceptance.as_ref().expect("acceptance").acceptance_id.clone();

        {
            let mut st = h.core.lock();
            st.orchestration.workspaces.workspaces.get_mut("wt-live-1").expect("workspace").generation += 1;
        }
        let err = run_settle(&call, settle_params(&h, 2, &acceptance_id)).await.expect_err("binding changed");
        assert_eq!(err.kind, KIND_BINDING_MISMATCH);
        {
            let mut st = h.core.lock();
            st.orchestration.workspaces.workspaces.get_mut("wt-live-1").expect("workspace").generation -= 1;
            st.orchestration.core.state_mut().nodes.get_mut(&h.node_id).expect("node").queue_reservation =
                Some(QueueReservation { agent_uuid: h.agent_id.clone(), admission_id: "adm-1".into() });
        }
        let err = run_settle(&call, settle_params(&h, 2, &acceptance_id)).await.expect_err("queue conflict");
        assert_eq!(err.kind, crate::orchestration::run::KIND_QUEUE_CONFLICT);
        {
            let st = h.core.lock();
            assert_eq!(st.orchestration.core.run_by_uuid(&h.run_id).expect("run").revision, 2);
            assert_eq!(st.orchestration.core.state().nodes[&h.node_id].state, NodeState::Active);
            assert_eq!(st.orchestration.core.state().agents[&h.agent_id].state, AgentState::Active);
        }
        drop(call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);
    }

    #[tokio::test]
    async fn settle_refuses_dirty_worktree_head_change_and_stale_acceptance() {
        let h = setup("settle-head", vec!["true".into()]);
        let head_call = call(&h.core);
        let accepted = run_accept(&head_call, accept_params(&h, 0)).await.expect("accept");
        let acceptance_id = accepted.acceptance.as_ref().expect("acceptance").acceptance_id.clone();

        std::fs::write(h.workspace.join("new.txt"), "new\n").expect("new file");
        let dirty = run_settle(&head_call, settle_params(&h, 2, &acceptance_id)).await.expect_err("dirty");
        assert_eq!(dirty.kind, KIND_WORKSPACE_DIRTY);
        std::fs::remove_file(h.workspace.join("new.txt")).expect("clean");
        let git = |args: &[&str]| {
            let out = StdCommand::new("git").arg("-C").arg(&h.workspace).args(args).output().expect("git runs");
            assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
        };
        std::fs::write(h.workspace.join("file.txt"), "two\n").expect("change");
        git(&["add", "."]);
        git(&["commit", "-m", "two"]);
        let changed = run_settle(&head_call, settle_params(&h, 2, &acceptance_id)).await.expect_err("head changed");
        assert_eq!(changed.kind, KIND_HEAD_CHANGED);
        drop(head_call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);

        let h = setup("settle-stale", vec!["true".into()]);
        let stale_call = call(&h.core);
        let accepted = run_accept(&stale_call, accept_params(&h, 0)).await.expect("accept");
        let acceptance_id = accepted.acceptance.as_ref().expect("acceptance").acceptance_id.clone();
        {
            let mut st = h.core.lock();
            st.orchestration.core.state_mut().runs.get_mut(&h.run_id).expect("run").acceptance.push("false".into());
        }
        let stale = run_settle(&stale_call, settle_params(&h, 2, &acceptance_id)).await.expect_err("stale commands");
        assert_eq!(stale.kind, KIND_ACCEPTANCE_STALE);
        drop(stale_call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);
    }

    #[tokio::test]
    async fn run_accept_refuses_self_verification_via_run_capability() {
        let h = setup("self-verify", vec!["true".into()]);
        let verifier_token = "ef".repeat(32);
        let verifier_run = "run-verifier-1";
        let verifier_node = "node-verifier-1";
        let verifier_agent = "agent-verifier-1";
        {
            let mut st = h.core.lock();
            st.orchestration
                .core
                .state_mut()
                .nodes
                .get_mut(&h.node_id)
                .expect("target node")
                .code_writers
                .insert(verifier_agent.into());
            st.orchestration
                .core
                .insert_node(NodeRow {
                    node_uuid: verifier_node.into(),
                    handle: "verifier-node".into(),
                    node_kind: NodeKind::Task,
                    title: "verifier node".into(),
                    summary: "verifier node summary".into(),
                    revision: 0,
                    state: NodeState::Active,
                    attempt: 1,
                    queue_reservation: None,
                    wait: None,
                    park_cause: None,
                    code_writers: Default::default(),
                    deterministic_receipt: None,
                    decision_cursor: None,
                })
                .expect("verifier node");
            st.orchestration
                .core
                .insert_agent(AgentRow {
                    agent_uuid: verifier_agent.into(),
                    handle: "verifier-agent".into(),
                    display_name: "verifier".into(),
                    revision: 0,
                    state: AgentState::Active,
                    parent_agent_uuid: None,
                    worktree_uuid: None,
                    node_queue: Vec::new(),
                    inbox: Vec::new(),
                    worktree_retention_intent_key: None,
                    revocation_epoch: 0,
                    sandbox_state: EnforcementState::Disabled,
                    window_mode: AgentWindowMode::Visible,
                    terminal_address: None,
                    session: None,
                })
                .expect("verifier agent");
            let mut run = crate::orchestration::run::sample_record(NodeState::Active);
            run.run_id = verifier_run.into();
            run.node_uuid = verifier_node.into();
            run.agent_uuid = verifier_agent.into();
            run.terminal = Some("t-verifier".into());
            run.workspace_id = Some("wt-verifier".into());
            run.capability_digest = Some(crate::orchestration::identity::digest(&verifier_token).expect("digest"));
            run.capability_generation = Some(7);
            st.orchestration.core.put_run(run).expect("verifier run");
        }
        let call = call(&h.core);
        let mut params = accept_params(&h, 0);
        params.coordinator_token = None;
        params.run_capability = Some(verifier_token);
        params.run_generation = Some(7);
        let err = run_accept(&call, params).await.expect_err("self verification");
        assert_eq!(err.kind, KIND_SELF_VERIFICATION_DENIED);
        {
            let st = h.core.lock();
            assert!(st.orchestration.core.run_by_uuid(&h.run_id).expect("run").acceptance_record.is_none());
        }
        drop(call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn refusal_audit_failure_returns_audit_unavailable_and_same_request_repairs() {
        let h = setup("refusal-audit-unavailable", vec!["true".into()]);
        let call = call(&h.core);
        let dir = audit_dir(&h);
        let bad_token = "cd".repeat(32);
        chmod_dir(&dir, 0o500);
        let mut params = accept_params(&h, 0);
        params.coordinator_token = Some(bad_token.clone());
        let err = run_accept(&call, params).await.expect_err("audit unavailable");
        assert_eq!(err.kind, KIND_AUDIT_UNAVAILABLE);
        assert!(err.message.contains("role_denied"), "original refusal survives: {}", err.message);
        {
            let st = h.core.lock();
            let run = st.orchestration.core.run_by_uuid(&h.run_id).expect("run");
            assert_eq!(run.revision, 0);
            assert!(run.acceptance_record.is_none());
        }
        chmod_dir(&dir, 0o755);
        let mut params = accept_params(&h, 0);
        params.coordinator_token = Some(bad_token.clone());
        assert_eq!(run_accept(&call, params).await.expect_err("retry").kind, "role_denied");
        let mut params = accept_params(&h, 0);
        params.coordinator_token = Some(bad_token);
        assert_eq!(run_accept(&call, params).await.expect_err("repeat").kind, "role_denied");
        let audit = SettleAudit::new(&dir);
        let events = audit.read().expect("audit");
        assert_eq!(events.len(), 1, "the retried refusal appends once: {events:?}");
        assert_eq!((events[0].operation.as_str(), events[0].outcome.as_str()), ("run.accept", "refused"));
        assert_eq!(events[0].refusal_code, "role_denied");
        drop(call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn accept_audit_failure_returns_audit_unavailable_and_repeated_accept_repairs() {
        let h = setup("accept-audit-unavailable", vec!["true".into()]);
        let call = call(&h.core);
        let audit_path = block_audit_appends(&h);
        let err = run_accept(&call, accept_params(&h, 0)).await.expect_err("audit unavailable");
        assert_eq!(err.kind, KIND_AUDIT_UNAVAILABLE);
        {
            let st = h.core.lock();
            let run = st.orchestration.core.run_by_uuid(&h.run_id).expect("run");
            assert_eq!(run.revision, 2);
            assert_eq!(run.acceptance_record.as_ref().expect("record").phase, AcceptancePhase::Passed);
        }
        let disk = CoreStore::load(&audit_dir(&h)).expect("disk state");
        assert_eq!(
            disk.run_by_uuid(&h.run_id).expect("run").acceptance_record.as_ref().expect("record").phase,
            AcceptancePhase::Passed
        );
        std::fs::remove_file(&audit_path).expect("remove dangling symlink");
        let audit = SettleAudit::new(&audit_dir(&h));
        assert!(audit.read().expect("no audit yet").is_empty());
        let repeated = run_accept(&call, accept_params(&h, 0)).await.expect_err("already recorded");
        assert_eq!(repeated.kind, KIND_ACCEPTANCE_ALREADY_RECORDED);
        let events = audit.read().expect("audit");
        assert_eq!(events.len(), 2, "committed repair plus refusal: {events:?}");
        let committed = events.iter().find(|event| event.outcome == "committed").expect("committed repair");
        assert_eq!(committed.operation, "run.accept");
        assert_eq!(committed.acceptance_phase, "passed");
        assert_eq!((committed.run_before_revision, committed.run_after_revision), (1, 2));
        assert_eq!(committed.refusal_code, "");
        let refused = events.iter().find(|event| event.outcome == "refused").expect("refusal");
        assert_eq!(refused.refusal_code, KIND_ACCEPTANCE_ALREADY_RECORDED);
        assert_eq!((refused.run_before_revision, refused.run_after_revision), (2, 2));
        let repeat = run_accept(&call, accept_params(&h, 2)).await.expect_err("repeat");
        assert_eq!(repeat.kind, KIND_ACCEPTANCE_ALREADY_RECORDED);
        assert_eq!(audit.read().expect("audit").len(), 2, "repair and refusal deduplicate");
        {
            let st = h.core.lock();
            assert_eq!(st.orchestration.core.run_by_uuid(&h.run_id).expect("run").revision, 2);
        }
        drop(call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn settle_audit_failure_returns_audit_unavailable_and_repeat_repairs() {
        let h = setup("settle-audit-unavailable", vec!["true".into()]);
        let call = call(&h.core);
        let accepted = run_accept(&call, accept_params(&h, 0)).await.expect("accept");
        let acceptance_id = accepted.acceptance.as_ref().expect("acceptance").acceptance_id.clone();
        let audit_path = block_audit_appends(&h);
        let err = run_settle(&call, settle_params(&h, 2, &acceptance_id)).await.expect_err("audit unavailable");
        assert_eq!(err.kind, KIND_AUDIT_UNAVAILABLE);
        {
            let st = h.core.lock();
            let run = st.orchestration.core.run_by_uuid(&h.run_id).expect("run");
            assert_eq!(run.revision, 3);
            assert_eq!(run.settlement.as_ref().expect("settlement").after.run, 3);
            assert_eq!(st.orchestration.core.state().nodes[&h.node_id].state, NodeState::Completed);
            assert_eq!(st.orchestration.core.state().agents[&h.agent_id].state, AgentState::Idle);
        }
        let disk = CoreStore::load(&audit_dir(&h)).expect("disk state");
        assert_eq!(disk.run_by_uuid(&h.run_id).expect("run").settlement.as_ref().expect("settlement").after.run, 3);
        let failed_repair =
            run_settle(&call, settle_params(&h, 2, &acceptance_id)).await.expect_err("audit unavailable");
        assert_eq!(failed_repair.kind, KIND_AUDIT_UNAVAILABLE);
        std::fs::remove_file(&audit_path).expect("remove dangling symlink");
        let audit = SettleAudit::new(&audit_dir(&h));
        let repaired = run_settle(&call, settle_params(&h, 2, &acceptance_id)).await.expect_err("already settled");
        assert_eq!(repaired.kind, KIND_ALREADY_SETTLED);
        let events = audit.read().expect("audit");
        assert_eq!(events.len(), 1, "one committed settlement event repaired: {events:?}");
        assert_eq!((events[0].operation.as_str(), events[0].outcome.as_str()), ("run.settle", "committed"));
        assert_eq!((events[0].run_before_revision, events[0].run_after_revision), (2, 3));
        let again = run_settle(&call, settle_params(&h, 2, &acceptance_id)).await.expect_err("already settled");
        assert_eq!(again.kind, KIND_ALREADY_SETTLED);
        assert_eq!(audit.read().expect("audit").len(), 1);
        drop(call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn accept_directory_sync_failure_returns_commit_unknown_and_audits_it() {
        let h = setup("accept-commit-unknown", vec!["true".into()]);
        let call = call(&h.core);
        let dir = audit_dir(&h);
        chmod_dir(&dir, 0o300);
        let err = run_accept(&call, accept_params(&h, 0)).await.expect_err("commit unknown");
        assert_eq!(err.kind, KIND_COMMIT_UNKNOWN);
        chmod_dir(&dir, 0o755);
        {
            let st = h.core.lock();
            let run = st.orchestration.core.run_by_uuid(&h.run_id).expect("run");
            assert_eq!(run.revision, 1);
            assert_eq!(run.acceptance_record.as_ref().expect("record").phase, AcceptancePhase::Accepting);
        }
        let disk = CoreStore::load(&dir).expect("disk state");
        assert_eq!(
            disk.run_by_uuid(&h.run_id).expect("run").acceptance_record.as_ref().expect("record").phase,
            AcceptancePhase::Accepting
        );
        let audit = SettleAudit::new(&dir);
        let events = audit.read().expect("audit");
        assert_eq!(events.len(), 1, "commit_unknown audit: {events:?}");
        assert_eq!((events[0].operation.as_str(), events[0].outcome.as_str()), ("run.accept", "commit_unknown"));
        assert_eq!(events[0].acceptance_phase, "accepting");
        assert_eq!((events[0].run_before_revision, events[0].run_after_revision), (0, 1));
        drop(call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn settle_directory_sync_failure_returns_commit_unknown_and_audits_it() {
        let h = setup("settle-commit-unknown", vec!["true".into()]);
        let call = call(&h.core);
        let accepted = run_accept(&call, accept_params(&h, 0)).await.expect("accept");
        let acceptance_id = accepted.acceptance.as_ref().expect("acceptance").acceptance_id.clone();
        let dir = audit_dir(&h);
        chmod_dir(&dir, 0o300);
        let err = run_settle(&call, settle_params(&h, 2, &acceptance_id)).await.expect_err("commit unknown");
        assert_eq!(err.kind, KIND_COMMIT_UNKNOWN);
        chmod_dir(&dir, 0o755);
        {
            let st = h.core.lock();
            let run = st.orchestration.core.run_by_uuid(&h.run_id).expect("run");
            assert_eq!(run.revision, 3);
            assert_eq!(run.settlement.as_ref().expect("settlement").after.run, 3);
            assert_eq!(st.orchestration.core.state().nodes[&h.node_id].state, NodeState::Completed);
            assert_eq!(st.orchestration.core.state().agents[&h.agent_id].state, AgentState::Idle);
        }
        let disk = CoreStore::load(&dir).expect("disk state");
        assert_eq!(disk.run_by_uuid(&h.run_id).expect("run").settlement.as_ref().expect("settlement").after.run, 3);
        let audit = SettleAudit::new(&dir);
        let events = audit.read().expect("audit");
        assert_eq!(events.len(), 3, "two acceptance events plus commit_unknown: {events:?}");
        let unknown = events.iter().find(|event| event.outcome == "commit_unknown").expect("commit_unknown");
        assert_eq!(unknown.operation, "run.settle");
        assert_eq!((unknown.run_before_revision, unknown.run_after_revision), (2, 3));
        drop(call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);
    }

    #[tokio::test]
    async fn settle_fails_closed_when_coordinator_grant_is_revoked() {
        let h = setup("settle-revoked", vec!["true".into()]);
        let call = call(&h.core);
        let accepted = run_accept(&call, accept_params(&h, 0)).await.expect("accept");
        let acceptance_id = accepted.acceptance.as_ref().expect("acceptance").acceptance_id.clone();

        let dir = orch_dir(h.core.as_ref());
        let mut file = crate::orchestration::persistence::load_authority(&dir).expect("load authority");
        for grant in file.grants.values_mut() {
            if grant.grantee == Principal::Human("coordinator".into()) {
                grant.status = GrantStatus::Revoked;
            }
        }
        std::fs::write(dir.join(AUTHORITY_FILE), serde_json::to_vec_pretty(&file).expect("authority json"))
            .expect("write revoked authority");

        let err = run_settle(&call, settle_params(&h, 2, &acceptance_id)).await.expect_err("revoked settle");
        assert_eq!(err.kind, "permission_denied", "{err:?}");
        {
            let st = h.core.lock();
            assert!(st.orchestration.core.run_by_uuid(&h.run_id).expect("run").settlement.is_none());
            assert_ne!(st.orchestration.core.state().nodes[&h.node_id].state, NodeState::Completed);
        }
        drop(call);
        drop(h.core);
        let _ = std::fs::remove_dir_all(h.root);
    }
}
