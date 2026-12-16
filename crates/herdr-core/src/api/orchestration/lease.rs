use super::*;

pub(in crate::api) async fn lease_acquire(core: Ctx<'_>, p: LeaseAcquireParams) -> Result<LeaseView, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::LeaseAcquire,
    )?;
    let mode = match p.mode.as_str() {
        "write" => LeaseMode::Write,
        "read" => LeaseMode::Read,
        other => return Err(RpcError::invalid_params(format!("mode {other:?} is not write or read"))),
    };
    let id = resolve(core, &p.terminal)?;
    let store = store(core);
    let view = {
        let mut st = core.lock();
        let facts =
            terminal_facts(&st, &crate::terminals::address(id)).ok_or_else(|| not_found("terminal", &p.terminal))?;
        let workspace = st
            .orchestration
            .workspaces
            .workspaces
            .get(&p.workspace_id)
            .cloned()
            .ok_or_else(|| not_found("workspace", &p.workspace_id))?;
        st.orchestration.leases.workspace_paths.insert(p.workspace_id.clone(), workspace.path);
        let request = Request {
            action: "acquire",
            workspace_id: p.workspace_id.clone(),
            lease_id: None,
            generation: None,
            capability_supplied: p.capability_digest.is_some(),
            capability_digest: p.capability_digest.clone(),
            terminal: Some(facts.address.clone()),
            mode: Some(mode),
            now_ms: now_ms(),
        };
        let gathered =
            LeaseFacts { barrier: store.barrier.is_set(), unreadable: st.orchestration.leases.unreadable.clone() };
        match store.apply(&mut st.orchestration.leases, &request, &gathered, Some(&facts))? {
            ApplyOutcome::Granted { lease, .. } => lease_view(&lease),
            other => return Err(RpcError::internal(format!("acquire produced {other:?} instead of a grant"))),
        }
    };
    save(core).await?;
    Ok(view)
}

pub(in crate::api) async fn lease_list(core: Ctx<'_>, p: LeaseListParams) -> Result<LeaseListResult, RpcError> {
    let mut st = core.lock();
    let now = now_ms();
    let addresses: Vec<String> = st.orchestration.leases.leases.values().map(|l| l.terminal.clone()).collect();
    for address in addresses {
        if let Some(facts) = terminal_facts(&st, &address) {
            crate::orchestration::leases::classify_on_finish(&mut st.orchestration.leases, &facts, now);
        }
    }
    Ok(LeaseListResult {
        leases: st
            .orchestration
            .leases
            .leases
            .values()
            .filter(|l| p.workspace_id.as_deref().is_none_or(|w| l.workspace_id == w))
            .map(lease_view)
            .collect(),
    })
}

use crate::orchestration::identity::digest as digest_of_token;

pub(in crate::api) async fn lease_heartbeat(core: Ctx<'_>, p: LeaseHeartbeatParams) -> Result<LeaseView, RpcError> {
    let digest = digest_of_token(&p.capability_token)?;
    let store = store(core);
    let view = {
        let mut st = core.lock();
        let request = Request {
            action: "heartbeat",
            workspace_id: String::new(),
            lease_id: Some(p.lease_id.clone()),
            generation: Some(p.generation),
            capability_digest: Some(digest),
            capability_supplied: false,
            terminal: None,
            mode: None,
            now_ms: now_ms(),
        };
        let gathered =
            LeaseFacts { barrier: store.barrier.is_set(), unreadable: st.orchestration.leases.unreadable.clone() };
        match store.apply(&mut st.orchestration.leases, &request, &gathered, None)? {
            ApplyOutcome::Extended { lease } => lease_view(&lease),
            ApplyOutcome::Kept { reason } => {
                return Err(RpcError::new(
                    "not_extended",
                    reason.to_string(),
                    "run `torcho lease list` to see the lease state",
                ));
            }
            other => return Err(RpcError::internal(format!("heartbeat produced {other:?}"))),
        }
    };
    save(core).await?;
    Ok(view)
}

pub(in crate::api) async fn lease_release(
    core: Ctx<'_>,
    p: LeaseReleaseParams,
) -> Result<LeaseReleaseResult, RpcError> {
    if p.discretionary {
        gate(
            core,
            p.coordinator_token.as_deref(),
            p.run_capability.as_deref(),
            p.run_generation,
            p.caller.as_deref(),
            Operation::LeaseReleaseForeign,
        )?;
        if p.reason.as_deref().is_none_or(|r| r.trim().is_empty()) {
            return Err(RpcError::invalid_params("a discretionary release requires a non-empty reason"));
        }
    }
    let (owner_auth, terminal) = if p.discretionary {
        (None, None)
    } else {
        let capability_digest = p.capability_token.as_deref().map(digest_of_token).transpose()?;
        let st = core.lock();
        let terminal =
            st.orchestration.leases.leases.get(&p.lease_id).and_then(|lease| terminal_facts(&st, &lease.terminal));
        (Some(crate::orchestration::leases::OwnerAuth { generation: p.generation, capability_digest }), terminal)
    };
    let req = crate::orchestration::leases::AuditedReleaseParams {
        lease_id: p.lease_id.clone(),
        action: if p.discretionary { "release_discretionary" } else { "release" },
        discretionary: p.discretionary,
        reason: if p.discretionary { p.reason } else { None },
        now_ms: now_ms(),
        owner_auth,
        run_decide: !p.discretionary,
    };
    crate::orchestration::leases::release_audited_async(core, req, terminal).await?;
    save(core).await?;
    Ok(LeaseReleaseResult { released: p.lease_id })
}

pub(in crate::api) async fn lease_clear_barrier(
    core: Ctx<'_>,
    p: LeaseClearBarrierParams,
) -> Result<ClearBarrierResult, RpcError> {
    gate(
        core,
        p.coordinator_token.as_deref(),
        p.run_capability.as_deref(),
        p.run_generation,
        p.caller.as_deref(),
        Operation::BarrierClear,
    )?;
    if p.reason.trim().is_empty() {
        return Err(RpcError::invalid_params(
            "clearing the recovery barrier requires a non-empty --reason recorded in the audit",
        ));
    }
    let store = store(core);
    store.barrier.clear(&store.audit, &p.reason)?;
    Ok(ClearBarrierResult { cleared: true })
}
