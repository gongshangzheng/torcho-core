//! Orchestration method handlers: the wire boundary for the workspace,
//! lease, run, and graph methods. Each handler resolves the caller's role
//! (child 4), checks it, and calls the shipped function named in the child
//! design's method table. Decisions stay in the orchestration modules;
//! this file only gathers facts, calls, and persists.

use super::*;
use crate::orchestration::graph;
use crate::orchestration::leases::{ApplyOutcome, Facts as LeaseFacts, Request, Store, TerminalFacts, TerminalState};
use crate::orchestration::roles::{Operation, Role};
use crate::orchestration::run::transition::Observed;
use crate::orchestration::run::{Event, Run, State as RunState};
use crate::orchestration::types::{LeaseMode, Verification};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

fn orch_dir(core: &Core) -> PathBuf {
    core.paths.state.join(crate::orchestration::DIR)
}

fn store(core: &Core) -> Store {
    Store::new(&orch_dir(core))
}

fn wire<T: serde::Serialize>(value: &T) -> String {
    serde_json::to_value(value).ok().and_then(|v| v.as_str().map(str::to_string)).unwrap_or_default()
}

fn lease_view(record: &crate::orchestration::types::LeaseRecord) -> LeaseView {
    LeaseView {
        lease_id: record.lease_id.clone(),
        generation: record.generation,
        capability_digest: record.capability_digest.clone(),
        workspace_id: record.workspace_id.clone(),
        path: record.path.clone(),
        terminal: record.terminal.clone(),
        pid: record.pid,
        started_ms: record.started_ms,
        mode: wire(&record.mode),
        created_ms: record.created_ms,
        expires_ms: record.expires_ms,
        verification: wire(&record.verification),
        blocked: record.blocked.clone(),
    }
}

fn workspace_view(record: &crate::orchestration::types::WorkspaceRecord) -> WorkspaceView {
    WorkspaceView {
        workspace_id: record.workspace_id.clone(),
        generation: record.generation,
        repo_id: record.repo_id.clone(),
        path: record.path.clone(),
        branch: record.branch.clone(),
        created_ms: record.created_ms,
        common_dir: record.common_dir.clone(),
        name: record.name.clone(),
    }
}

fn run_view(record: &Run) -> RunView {
    RunView {
        run_id: record.run_id.clone(),
        attempt: record.attempt,
        state: wire(&record.state),
        role: record.role.clone(),
        panel: wire(&record.panel),
        survival: wire(&record.survival),
        reclaim_policy: wire(&record.reclaim_policy),
        terminal: record.terminal.clone(),
        workspace_id: record.workspace_id.clone(),
        lease_id: record.lease_id.clone(),
        machine: record.machine.clone(),
        change: record.task.change.clone(),
        leaf: record.task.leaf.clone(),
        park_reason: record.park_reason.as_ref().and_then(|p| serde_json::to_value(p).ok()),
        report_status: wire(&record.report.status),
        report_location: record.report.location.clone(),
    }
}

/// Resolve the caller once, at the handler boundary: a caller terminal
/// resolves to its bound run's recorded role; otherwise the stated role is
/// parsed (refused when misspelled), defaulting to worker.
fn caller_role(core: &Core, caller: Option<&str>, stated: Option<&str>) -> Result<Role, RpcError> {
    if caller.is_some() {
        let st = core.lock();
        return Ok(crate::orchestration::roles::resolve_for_terminal(&st.orchestration.runs, caller));
    }
    match stated {
        Some(value) => Role::parse(value),
        None => Ok(Role::Worker),
    }
}

fn gate(core: &Core, caller: Option<&str>, stated: Option<&str>, operation: Operation) -> Result<Role, RpcError> {
    let role = caller_role(core, caller, stated)?;
    crate::orchestration::roles::decide(role, operation)?;
    Ok(role)
}

/// Persist what the handler changed and publish the documents for it: the
/// one place a mutating handler ends, so publication happens on phase and
/// classification changes only.
async fn save(core: &Core) -> Result<(), RpcError> {
    {
        let mut st = core.lock();
        st.orchestration.save_dirty();
        crate::orchestration::docs::publish(core, &mut st);
    }
    core.flush_saved().await
}

fn terminal_facts(st: &crate::runtime::State, address: &str) -> Option<TerminalFacts> {
    let terminal = st.reg.terminals.values().find(|t| t.address == address)?;
    Some(TerminalFacts {
        address: terminal.address.clone(),
        state: if terminal.is_live() { TerminalState::Live } else { TerminalState::Finished },
        pid: terminal.pid.unwrap_or(0),
        started_ms: terminal.created_ms,
        exit_code: terminal.exit_code,
        signal: terminal.signal,
    })
}

fn not_found(what: &str, id: &str) -> RpcError {
    RpcError::new(
        "not_found",
        format!("no {what} {id}"),
        "run `torcho ls` and `torcho workspace ls` to see what exists".to_string(),
    )
}

pub(super) async fn workspace_create(
    core: Ctx<'_>,
    p: WorkspaceCreateParams,
) -> Result<WorkspaceCreateResult, RpcError> {
    gate(core, p.caller.as_deref(), p.role.as_deref(), Operation::WorkspaceCreate)?;
    let checkout = PathBuf::from(&p.checkout);
    let root = match &p.root {
        Some(root) => PathBuf::from(root),
        None => checkout.parent().map(Path::to_path_buf).unwrap_or_else(|| PathBuf::from(".")),
    };
    let outcome = {
        let mut st = core.lock();
        // Registration is part of creation's promise: the record keys the
        // repository by its common directory, so it must exist first.
        st.orchestration.workspaces.register_repository(&checkout, now_ms())?;
        crate::orchestration::workspace::create_workspace(
            &mut st.orchestration.workspaces,
            &root,
            &checkout,
            &p.name,
            &p.branch,
            &p.base,
            now_ms(),
        )?
    };
    save(core).await?;
    Ok(WorkspaceCreateResult { record: workspace_view(&outcome.record), reused: outcome.reused })
}

pub(super) async fn workspace_list(core: Ctx<'_>, _: Empty) -> Result<WorkspaceListResult, RpcError> {
    let st = core.lock();
    let snapshot = st.orchestration.workspaces.snapshot();
    Ok(WorkspaceListResult {
        workspaces: snapshot.workspaces.values().map(workspace_view).collect(),
        repos: snapshot
            .repos
            .values()
            .map(|r| RepoView {
                repo_id: r.repo_id.clone(),
                name: r.name.clone(),
                common_dir: r.common_dir.clone(),
                registered_ms: r.registered_ms,
            })
            .collect(),
    })
}

pub(super) async fn workspace_preflight(
    core: Ctx<'_>,
    p: WorkspacePreflightParams,
) -> Result<PreflightResult, RpcError> {
    gate(core, p.caller.as_deref(), p.role.as_deref(), Operation::WorkspacePreflight)?;
    let barrier_path = store(core).barrier.path().to_path_buf();
    let st = core.lock();
    let report = crate::orchestration::workspace::preflight(
        &st.orchestration.workspaces,
        &st.orchestration.leases,
        &barrier_path,
        &p.workspace_id,
        &p.target,
        &[std::process::id()],
    )?;
    Ok(PreflightResult {
        workspace_id: report.workspace_id,
        items: report
            .items
            .iter()
            .map(|i| PreflightItemView {
                name: i.name.to_string(),
                kind: i.kind.to_string(),
                hint: i.hint.clone(),
                blocked: i.blocked,
                fact: i.fact.clone(),
            })
            .collect(),
    })
}

pub(super) async fn workspace_merge(core: Ctx<'_>, p: WorkspaceMergeParams) -> Result<MergeResult, RpcError> {
    gate(core, p.caller.as_deref(), p.role.as_deref(), Operation::WorkspaceMerge)?;
    let (record, locks) = {
        let st = core.lock();
        let record = st
            .orchestration
            .workspaces
            .workspaces
            .get(&p.workspace_id)
            .cloned()
            .ok_or_else(|| not_found("workspace", &p.workspace_id))?;
        (record, st.orchestration.merge_locks.clone())
    };
    let core_arc = core.core.clone();
    let outcome = crate::orchestration::workspace::merge_workspace(
        &locks,
        &record,
        Path::new(&p.main_checkout),
        p.target_branch.as_deref(),
        &|_, _| {},
        move |workspace_id: &str| {
            let mut st = core_arc.lock();
            st.orchestration.workspaces.bump_generation(workspace_id)
        },
    )
    .await?;
    save(core).await?;
    Ok(MergeResult {
        workspace_id: outcome.workspace_id,
        head_before: outcome.head_before,
        head_after: outcome.head_after,
        fast_forward: outcome.fast_forward,
        generation: outcome.generation,
    })
}

pub(super) async fn workspace_remove(core: Ctx<'_>, p: WorkspaceRemoveParams) -> Result<WorkspaceView, RpcError> {
    gate(core, p.caller.as_deref(), p.role.as_deref(), Operation::WorkspaceRemove)?;
    let barrier_path = store(core).barrier.path().to_path_buf();
    let removed = {
        let mut st = core.lock();
        let orch = &mut st.orchestration;
        crate::orchestration::workspace::remove_workspace(
            &mut orch.workspaces,
            &orch.leases,
            &barrier_path,
            &p.workspace_id,
            &p.target,
            &[std::process::id()],
        )?
    };
    save(core).await?;
    Ok(workspace_view(&removed))
}

pub(super) async fn lease_acquire(core: Ctx<'_>, p: LeaseAcquireParams) -> Result<LeaseView, RpcError> {
    gate(core, p.caller.as_deref(), p.role.as_deref(), Operation::LeaseAcquire)?;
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

pub(super) async fn lease_list(core: Ctx<'_>, p: LeaseListParams) -> Result<LeaseListResult, RpcError> {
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

fn digest_of_token(token_hex: &str) -> Result<String, RpcError> {
    if !token_hex.len().is_multiple_of(2) || !token_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(RpcError::new(
            "invalid_capability_digest",
            "the capability token is not lowercase hex".to_string(),
            "run inside the run terminal that holds HC_ORCH_LEASE_TOKEN in its environment",
        ));
    }
    let bytes: Vec<u8> =
        (0..token_hex.len()).step_by(2).map(|i| u8::from_str_radix(&token_hex[i..i + 2], 16).expect("hex")).collect();
    Ok(crate::orchestration::leases::hex_digest(&bytes))
}

pub(super) async fn lease_heartbeat(core: Ctx<'_>, p: LeaseHeartbeatParams) -> Result<LeaseView, RpcError> {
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

pub(super) async fn lease_release(core: Ctx<'_>, p: LeaseReleaseParams) -> Result<LeaseReleaseResult, RpcError> {
    let caller = caller_role(core, p.caller.as_deref(), p.role.as_deref())?;
    let dir = orch_dir(core);
    let store = store(core);
    {
        let st = core.lock();
        let lease =
            st.orchestration.leases.leases.get(&p.lease_id).ok_or_else(|| not_found("lease", &p.lease_id))?.clone();
        let own = p.caller.as_deref().is_some_and(|address| {
            address == lease.terminal
                || st.orchestration.runs.runs.values().any(|r| {
                    r.terminal.as_deref() == Some(address) && r.lease_id.as_deref() == Some(p.lease_id.as_str())
                })
        });
        crate::orchestration::roles::decide(
            caller,
            if own { Operation::LeaseReleaseOwn } else { Operation::LeaseReleaseForeign },
        )?;
        if let Some(token) = &p.capability_token {
            let presented = digest_of_token(token)?;
            if p.generation != Some(lease.generation) || presented != lease.capability_digest {
                return Err(RpcError::new(
                    crate::orchestration::leases::KIND_FORBIDDEN,
                    format!("the capability presented does not match lease {}", lease.lease_id),
                    "the capability is held by the terminal's own process; run `torcho lease release` inside it, or release with --discretionary --reason ...",
                ));
            }
        }
    }
    if p.discretionary && p.reason.as_deref().is_none_or(|r| r.trim().is_empty()) {
        return Err(RpcError::invalid_params(
            "a discretionary release requires --reason naming why a person frees this workspace",
        ));
    }
    let released = {
        let mut st = core.lock();
        let lease_terminal = {
            let lease =
                st.orchestration.leases.leases.get(&p.lease_id).ok_or_else(|| not_found("lease", &p.lease_id))?;
            lease.terminal.clone()
        };
        let facts = terminal_facts(&st, &lease_terminal);
        let request = Request {
            action: "release",
            workspace_id: String::new(),
            lease_id: Some(p.lease_id.clone()),
            generation: p.generation,
            capability_digest: p.capability_token.as_deref().map(digest_of_token).transpose()?,
            capability_supplied: false,
            terminal: None,
            mode: None,
            now_ms: now_ms(),
        };
        let gathered =
            LeaseFacts { barrier: store.barrier.is_set(), unreadable: st.orchestration.leases.unreadable.clone() };
        match store.apply(&mut st.orchestration.leases, &request, &gathered, facts.as_ref()) {
            Ok(ApplyOutcome::Released { lease_id, .. }) => lease_id,
            Ok(ApplyOutcome::Kept { reason }) => {
                return Err(RpcError::new(
                    "not_released",
                    reason.to_string(),
                    "run `torcho doctor` to see the lease state and its missing evidence",
                ));
            }
            Ok(other) => return Err(RpcError::internal(format!("release produced {other:?}"))),
            Err(e) if p.discretionary && e.kind == "discretion_release" => {
                // A person's release of a live owner's lease: the audited
                // deletion directly, as the shipped refusal names. The
                // shipped audit event carries no reason field, so the
                // action is the static discretionary label; the wire
                // reason is validated above.
                let leases_file = dir.join(crate::orchestration::leases::FILE);
                crate::orchestration::leases::audited_delete(
                    &store.audit,
                    &store.barrier,
                    &mut st.orchestration.leases.leases,
                    &p.lease_id,
                    "release",
                    now_ms(),
                    |map| {
                        let bytes = serde_json::to_vec(&crate::orchestration::types::LeaseFile { leases: map.clone() })
                            .map_err(|e| RpcError::internal(e.to_string()))?;
                        crate::paths::write_atomic(&leases_file, &bytes)
                            .map_err(|e| RpcError::internal(format!("cannot write {}: {e}", leases_file.display())))
                    },
                    &|| crate::orchestration::leases::sync_directory(&dir),
                )?;
                st.orchestration.leases.mark_dirty();
                p.lease_id.clone()
            }
            Err(e) => return Err(e),
        }
    };
    save(core).await?;
    Ok(LeaseReleaseResult { released })
}

pub(super) async fn lease_clear_barrier(
    core: Ctx<'_>,
    p: LeaseClearBarrierParams,
) -> Result<ClearBarrierResult, RpcError> {
    gate(core, p.caller.as_deref(), p.role.as_deref(), Operation::BarrierClear)?;
    if p.reason.trim().is_empty() {
        return Err(RpcError::invalid_params(
            "clearing the recovery barrier requires a non-empty --reason recorded in the audit",
        ));
    }
    let store = store(core);
    store.barrier.clear(&store.audit, &p.reason)?;
    Ok(ClearBarrierResult { cleared: true })
}

fn plan_target(
    core: &Core,
    checkout: &Path,
    change: &str,
    source: &Result<graph::GraphFacts, RpcError>,
) -> Result<(crate::orchestration::admission::TargetResult, Vec<crate::orchestration::admission::LiveRun>), RpcError> {
    let repo_id = {
        let st = core.lock();
        st.orchestration.workspaces.repo_for(checkout).map(|r| r.repo_id).unwrap_or_default()
    };
    let now = now_ms();
    let (facts, live_terminals) = {
        let st = core.lock();
        let facts =
            crate::orchestration::admission::Facts::gather(&st, core.startup_reconciled(), now, BTreeMap::new());
        let live = facts.live_run_terminals();
        (facts, live)
    };
    let sample = crate::orchestration::admission::sample::local(live_terminals, now);
    let mut graphs: crate::orchestration::admission::Graphs = BTreeMap::new();
    graphs.insert(change.to_string(), source.clone());
    let plan = {
        let _held = core.lock();
        crate::orchestration::admission::plan(
            &[crate::orchestration::admission::Target {
                repo_id: repo_id.clone(),
                checkout: checkout.to_path_buf(),
                change: change.to_string(),
            }],
            &facts,
            &graphs,
            &sample,
        )
    };
    let target = plan.targets.into_iter().find(|t| t.change == change).unwrap_or_else(|| {
        crate::orchestration::admission::TargetResult {
            repo_id,
            change: change.to_string(),
            capacity: None,
            ready: Vec::new(),
            not_admitted: Vec::new(),
            refusal: None,
        }
    });
    Ok((target, plan.runs))
}

async fn park_step(core: &Core, run_id: &str, attempt: u32, step: &str, err: &RpcError) {
    {
        let mut st = core.lock();
        let observed = Observed {
            park_kind: Some(crate::orchestration::run::ParkKind::Blocked),
            park_detail: format!("{step}: {}", err.message),
            park_release: format!("{step} succeeds"),
            now_ms: now_ms(),
            ..Observed::default()
        };
        let _ = crate::orchestration::run::transition::apply(
            &mut st.orchestration.runs,
            run_id,
            attempt,
            Event::Park,
            &observed,
        );
    }
    let _ = save(core).await;
}

pub(super) async fn run_delegate(core: Ctx<'_>, p: DelegateParams) -> Result<DelegateResult, RpcError> {
    use crate::orchestration::run::{Panel, ReclaimPolicy, Survival, TaskRef};
    let caller = gate(core, p.caller.as_deref(), p.role.as_deref(), Operation::Delegate)?;
    if p.program.is_empty() {
        return Err(RpcError::invalid_params(
            "delegate needs a program to run in the run terminal: torcho delegate <spec> -- <program...>",
        ));
    }
    let checkout = PathBuf::from(&p.checkout);
    let target = graph::Target { checkout: &checkout, change: &p.change };
    let leaves = graph::read(&target, &graph::run)?;
    let leaf = leaves
        .iter()
        .find(|l| l.id == p.leaf_id)
        .ok_or_else(|| {
            RpcError::new(
                "not_found",
                format!("no leaf {} in change {}", p.leaf_id, p.change),
                format!("run `torcho graph {}` to list the change's leaves", p.change),
            )
        })?
        .clone();
    if !graph::startable(&leaf) {
        return Err(RpcError::new(
            "leaf_not_startable",
            format!(
                "leaf {} is {} and is not startable (dependencies: {})",
                leaf.id,
                leaf.state,
                if leaf.dependencies.is_empty() { "none".to_string() } else { leaf.dependencies.join(", ") }
            ),
            format!("finish its dependencies first; `torcho graph {}` names what blocks it", p.change),
        ));
    }
    // Register the repository so the admission plan can key capacity by it;
    // workspace creation still happens after admission below.
    {
        let mut st = core.lock();
        st.orchestration.workspaces.register_repository(&checkout, now_ms())?;
    }
    let source = graph::read(&target, &graph::run)
        .map(|leaves| graph::GraphFacts { leaves, accepted: graph::accepted(&target, &graph::run) });
    let (target_result, _live_runs) = plan_target(core, &checkout, &p.change, &source)?;
    if let Some(refusal) = &target_result.refusal {
        return Err(RpcError {
            code: -32000,
            kind: refusal.kind.clone(),
            message: refusal.message.clone(),
            hint: refusal.hint.clone(),
        });
    }
    if !target_result.ready.iter().any(|a| a.leaf == p.leaf_id) {
        let detail = target_result
            .not_admitted
            .iter()
            .find(|h| h.leaf == p.leaf_id)
            .map(|h| h.detail.clone())
            .unwrap_or_else(|| "the admission plan did not admit this leaf".to_string());
        return Err(RpcError::new(
            "leaf_held",
            format!("leaf {} is held by admission: {detail}", p.leaf_id),
            format!("run `torcho graph {}` to see why, and retry when it admits", p.change),
        ));
    }
    let panel = match p.panel.as_deref() {
        None | Some("none") => Panel::NoPanel,
        Some("observe") => Panel::Observe,
        Some("lead") => Panel::Lead,
        Some(other) => return Err(RpcError::invalid_params(format!("panel {other:?} is not none, observe, or lead"))),
    };
    let survival = match p.survival.as_deref() {
        None => None,
        Some("ephemeral_parent") => Some(Survival::EphemeralParent),
        Some("independent") => Some(Survival::Independent),
        Some(other) => {
            return Err(RpcError::invalid_params(format!("survival {other:?} is not ephemeral_parent or independent")));
        }
    };
    let reclaim_policy = match p.reclaim_policy.as_deref() {
        None => None,
        Some("when_done") => Some(ReclaimPolicy::WhenDone),
        Some("never") => Some(ReclaimPolicy::Never),
        Some(other) => {
            return Err(RpcError::invalid_params(format!("reclaim_policy {other:?} is not when_done or never")));
        }
    };
    let run_id = crate::platform::random_hex();
    let attempt = 1;
    let now = now_ms();
    let suggestion = leaf.task_role.as_deref().and_then(|r| crate::orchestration::roles::Role::parse(r).ok());
    let mut record = Run {
        run_id: run_id.clone(),
        attempt,
        state: RunState::Admitted,
        parked_from: None,
        park_reason: None,
        reclaim_policy: ReclaimPolicy::WhenDone,
        survival: Survival::EphemeralParent,
        panel,
        role: "worker".into(),
        task: TaskRef { change: p.change.clone(), leaf: p.leaf_id.clone() },
        machine: None,
        terminal: None,
        workspace_id: None,
        lease_id: None,
        evidence: Default::default(),
        report: Default::default(),
        last_exit: Default::default(),
        outcome: None,
        created_ms: now,
        updated_ms: now,
        history: Vec::new(),
    };
    crate::orchestration::roles::apply_admission_role(&mut record, Some(caller), suggestion)?;
    crate::orchestration::run::policy::apply_admission_policy(&mut record, reclaim_policy, survival)?;
    {
        let mut st = core.lock();
        st.orchestration.runs.put(record.clone())?;
    }
    // Step: workspace.
    let root = checkout.parent().map(Path::to_path_buf).unwrap_or_else(|| PathBuf::from("."));
    let short = &run_id[..12];
    let params = crate::orchestration::run::provision::ProvisionParams {
        root: &root,
        checkout: &checkout,
        name: &format!("run-{short}"),
        branch: &format!("torcho/{short}"),
        base: "HEAD",
    };
    let workspace_result = {
        let mut st = core.lock();
        crate::orchestration::run::provision::provision_workspace(&mut st.orchestration.workspaces, &params, now_ms())
    };
    let workspace = match workspace_result {
        Ok(record) => record,
        Err(err) => {
            park_step(core, &run_id, attempt, "workspace creation", &err).await;
            return Err(err);
        }
    };
    {
        let mut st = core.lock();
        let mut current = get_run(&st, &run_id, attempt)?;
        current.workspace_id = Some(workspace.workspace_id.clone());
        st.orchestration.runs.put(current)?;
    }
    // Step: capability mint, before the terminal starts (token-order seam).
    let (token, digest) = crate::orchestration::leases::mint_capability();
    let token_hex: String = token.iter().map(|b| format!("{b:02x}")).collect();
    let flags = crate::orchestration::run::hooks::spawn_flags(&get_run(&core.lock(), &run_id, attempt)?);
    // Step: terminal start, token in the spawn environment.
    let mut env: BTreeMap<String, String> = BTreeMap::new();
    env.insert("HC_ORCH_LEASE_TOKEN".into(), token_hex);
    let run_params = RunParams {
        argv: p.program.clone(),
        line: None,
        size: None,
        display: None,
        name: Some(format!("run-{short}")),
        cwd: Some(workspace.path.clone()),
        on: None,
        env,
        labels: vec![Label("run".into(), run_id.clone())],
        parent: p.caller.clone(),
        no_parent: p.caller.is_none(),
        no_notify: false,
        outlive_parent: !flags.die_with_parent,
        die_with_parent: flags.die_with_parent,
        rm: false,
        keep: true,
        wait: false,
        bg: true,
        timeout: None,
        caller: p.caller.clone(),
    };
    let started = match super::run::terminal_run(core, run_params).await {
        Ok(result) => result.terminal.0,
        Err(err) => {
            park_step(core, &run_id, attempt, "terminal start", &err).await;
            return Err(err);
        }
    };
    let address = started.address.clone();
    {
        let mut st = core.lock();
        if let Some(terminal) = st.reg.terminals.values_mut().find(|t| t.address == address) {
            terminal.die_with_parent = flags.die_with_parent;
        }
        let mut current = get_run(&st, &run_id, attempt)?;
        current.terminal = Some(address.clone());
        st.orchestration.runs.put(current)?;
    }
    // Step: lease acquisition through Store::apply, supplied digest.
    let store = store(core);
    let lease_result = {
        let mut st = core.lock();
        let terminal = st
            .reg
            .terminals
            .values()
            .find(|t| t.address == address)
            .cloned()
            .ok_or_else(|| RpcError::internal(format!("terminal {address} vanished after start")))?;
        crate::orchestration::run::provision::acquire_for_run(
            &mut st.orchestration.leases,
            &store,
            &workspace,
            &terminal,
            now_ms(),
            Some(digest),
        )
        .map(|(lease, _token)| lease)
    };
    let lease = match lease_result {
        Ok(lease) => lease,
        Err(err) => {
            park_step(core, &run_id, attempt, "lease acquisition", &err).await;
            return Err(err);
        }
    };
    // Step: Provisioned.
    {
        let mut st = core.lock();
        let mut current = get_run(&st, &run_id, attempt)?;
        current.lease_id = Some(lease.lease_id.clone());
        st.orchestration.runs.put(current)?;
        let observed = Observed {
            workspace_created: true,
            terminal_live_with_pid: true,
            lease_held_for_run: true,
            now_ms: now_ms(),
            ..Observed::default()
        };
        crate::orchestration::run::transition::apply(
            &mut st.orchestration.runs,
            &run_id,
            attempt,
            Event::Provision,
            &observed,
        )?;
    }
    // Step: Executing, on the observed program start (the only timer is
    // the start timeout, event-driven on Core.changed).
    let spawn_ms = std::env::var("HC_SPAWN_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(10_000);
    let deadline = std::time::Instant::now() + Duration::from_millis(spawn_ms);
    let terminal_now = loop {
        let found = {
            let st = core.lock();
            st.reg.terminals.values().find(|t| t.address == address).cloned()
        };
        match &found {
            Some(terminal) if crate::orchestration::run::provision::program_start_observed(terminal) => break found,
            _ if std::time::Instant::now() >= deadline => break found,
            _ => {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                let _ = tokio::time::timeout(remaining, core.changed.notified()).await;
            }
        }
    };
    let executed = {
        let mut st = core.lock();
        match &terminal_now {
            Some(terminal) => crate::orchestration::run::provision::mark_executing(
                &mut st.orchestration.runs,
                &run_id,
                attempt,
                terminal,
                now_ms(),
            )?,
            None => {
                let err = RpcError::new(
                    "precondition_unmet",
                    format!("terminal {address} vanished before its program start was observed"),
                    "run `torcho get` to see the run, and `torcho recover` to classify it",
                );
                drop(st);
                park_step(core, &run_id, attempt, "program start", &err).await;
                return Err(err);
            }
        }
    };
    save(core).await?;
    Ok(DelegateResult {
        run: run_view(&executed),
        terminal: address,
        workspace_id: workspace.workspace_id.clone(),
        lease_id: lease.lease_id.clone(),
    })
}

pub(super) async fn run_list(core: Ctx<'_>, p: RunListParams) -> Result<RunListResult, RpcError> {
    let st = core.lock();
    let state = p.state.as_deref();
    let run_id = p.run_id.as_deref();
    let mut runs: Vec<&Run> = st
        .orchestration
        .runs
        .runs
        .values()
        .filter(|r| state.is_none_or(|s| wire(&r.state) == s))
        .filter(|r| run_id.is_none_or(|id| r.run_id == id))
        .collect();
    runs.sort_by(|a, b| (a.run_id.as_str(), a.attempt).cmp(&(b.run_id.as_str(), b.attempt)));
    Ok(RunListResult { runs: runs.iter().map(|r| run_view(r)).collect() })
}

fn get_run(st: &crate::runtime::State, run_id: &str, attempt: u32) -> Result<Run, RpcError> {
    st.orchestration
        .runs
        .get(run_id, attempt)
        .cloned()
        .ok_or_else(|| crate::orchestration::run::transition::not_found(run_id, attempt))
}

pub(super) async fn run_get(core: Ctx<'_>, p: RunGetParams) -> Result<RunView, RpcError> {
    let st = core.lock();
    Ok(run_view(&get_run(&st, &p.run_id, p.attempt)?))
}

pub(super) async fn run_wait(core: Ctx<'_>, p: RunWaitParams) -> Result<RunWaitResult, RpcError> {
    let timeout = super::waiting::wait_timeout(core, p.timeout).unwrap_or(Duration::from_secs(180));
    let deadline = std::time::Instant::now() + timeout;
    loop {
        {
            let st = core.lock();
            let record = get_run(&st, &p.run_id, p.attempt)?;
            let ended = record.state.is_terminal() || matches!(record.state, RunState::Blocked | RunState::NeedsHuman);
            if ended || std::time::Instant::now() >= deadline {
                return Ok(RunWaitResult { run: run_view(&record), ended });
            }
        }
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if let Ok(()) = tokio::time::timeout(remaining, core.changed.notified()).await {}
    }
}

pub(super) async fn run_kill(core: Ctx<'_>, p: RunIdParams) -> Result<RunView, RpcError> {
    gate(core, p.caller.as_deref(), p.role.as_deref(), Operation::RunKill)?;
    let address = {
        let st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        record.terminal.ok_or_else(|| RpcError::invalid_params(format!("run {} has no terminal bound", p.run_id)))?
    };
    let id = resolve(core, &address)?;
    {
        let mut st = core.lock();
        if st.reg.terminals.get(&id).is_some_and(|t| t.is_live()) {
            st.killing.insert(id);
        }
    }
    core.kill(&[id]).await;
    core.flush_saved().await?;
    let st = core.lock();
    Ok(run_view(&get_run(&st, &p.run_id, p.attempt)?))
}

pub(super) async fn run_reap(core: Ctx<'_>, p: RunIdParams) -> Result<RunView, RpcError> {
    gate(core, p.caller.as_deref(), p.role.as_deref(), Operation::RunReapClose)?;
    let view = {
        let mut st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        let terminal = record
            .terminal
            .as_deref()
            .and_then(|address| st.reg.terminals.values().find(|t| t.address == address).cloned())
            .ok_or_else(|| {
                RpcError::new(
                    "unavailable",
                    format!("run {} has no terminal record to judge", p.run_id),
                    "run `torcho get` to see the run, and `torcho recover` to classify it",
                )
            })?;
        let observed = crate::orchestration::run::verdict::TerminalObservation::from_terminal(&terminal);
        let exit_recorded = record.last_exit.observed_ms.is_some()
            && (record.last_exit.code.is_some() || record.last_exit.signal.is_some());
        let worktree_settled = !terminal.is_live()
            && record
                .workspace_id
                .as_deref()
                .and_then(|id| st.orchestration.workspaces.workspaces.get(id))
                .is_some_and(|w| Path::new(&w.path).exists());
        let lease_released = match &record.lease_id {
            None => true,
            Some(lease_id) => {
                st.orchestration.leases.leases.get(lease_id).is_none_or(|l| l.verification == Verification::Stale)
            }
        };
        let report = crate::orchestration::run::gate::evaluate(
            &record,
            crate::orchestration::run::gate::GateInputs {
                acceptance_passed: record.evidence.recorded,
                exit_confirmed: observed.exit_proven || exit_recorded,
                worktree_settled,
                lease_released_or_absent: lease_released,
                report_preserved: crate::orchestration::run::verdict::report_disposed(&record),
            },
        );
        match crate::orchestration::run::gate::reclaim(
            &mut st.orchestration.runs,
            &p.run_id,
            p.attempt,
            &report,
            now_ms(),
        )? {
            Some(reaped) => run_view(&reaped),
            None => run_view(&get_run(&st, &p.run_id, p.attempt)?),
        }
    };
    save(core).await?;
    Ok(view)
}

pub(super) async fn run_close(core: Ctx<'_>, p: RunIdParams) -> Result<RunView, RpcError> {
    gate(core, p.caller.as_deref(), p.role.as_deref(), Operation::RunReapClose)?;
    let view = {
        let mut st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        let no_live = record
            .terminal
            .as_deref()
            .is_none_or(|address| !st.reg.terminals.values().any(|t| t.address == address && t.is_live()));
        let observed = Observed {
            report_disposed: crate::orchestration::run::verdict::report_disposed(&record),
            no_live_terminal_bound: no_live,
            now_ms: now_ms(),
            ..Observed::default()
        };
        run_view(&crate::orchestration::run::transition::apply(
            &mut st.orchestration.runs,
            &p.run_id,
            p.attempt,
            Event::Terminate,
            &observed,
        )?)
    };
    save(core).await?;
    Ok(view)
}

pub(super) async fn run_resume(core: Ctx<'_>, p: RunIdParams) -> Result<RunView, RpcError> {
    gate(core, p.caller.as_deref(), p.role.as_deref(), Operation::RunResume)?;
    let view = {
        let mut st = core.lock();
        let record = get_run(&st, &p.run_id, p.attempt)?;
        let terminal = record
            .terminal
            .as_deref()
            .and_then(|address| st.reg.terminals.values().find(|t| t.address == address).cloned());
        let observed = terminal.as_ref().map(crate::orchestration::run::verdict::TerminalObservation::from_terminal);
        let mut facts = Observed {
            precondition_satisfied: true,
            workspace_created: record.workspace_id.is_some(),
            terminal_live_with_pid: observed.as_ref().is_some_and(|o| o.live_with_pid),
            program_started: observed.as_ref().is_some_and(|o| o.program_started),
            lease_held_for_run: record.lease_id.is_some(),
            now_ms: now_ms(),
            ..Observed::default()
        };
        // A resume is refused when the parked precondition no longer holds:
        // a bound terminal that is gone or not live, or a missing workspace.
        if record.workspace_id.is_none() {
            facts.precondition_satisfied = false;
        }
        if record.terminal.is_some() && !observed.as_ref().is_some_and(|o| o.live_with_pid || o.exit_proven) {
            facts.precondition_satisfied = false;
        }
        run_view(&crate::orchestration::run::transition::apply(
            &mut st.orchestration.runs,
            &p.run_id,
            p.attempt,
            Event::Resume,
            &facts,
        )?)
    };
    save(core).await?;
    Ok(view)
}

pub(super) async fn run_decide(core: Ctx<'_>, p: RunDecideParams) -> Result<RunView, RpcError> {
    gate(core, p.caller.as_deref(), p.role.as_deref(), Operation::RunDecide)?;
    let event = match p.decision.as_str() {
        "accept" => Event::DecideAccept,
        "retry" => Event::DecideRetry,
        "abort" => Event::DecideAbort,
        other => return Err(RpcError::invalid_params(format!("decision {other:?} is not accept, retry, or abort"))),
    };
    let view = {
        let mut st = core.lock();
        let observed = Observed {
            decide_reason: p.reason.clone().unwrap_or_default(),
            decide_basis: p.basis.clone().unwrap_or_default(),
            now_ms: now_ms(),
            ..Observed::default()
        };
        run_view(&crate::orchestration::run::transition::apply(
            &mut st.orchestration.runs,
            &p.run_id,
            p.attempt,
            event,
            &observed,
        )?)
    };
    save(core).await?;
    Ok(view)
}

pub(super) async fn run_report(core: Ctx<'_>, p: RunReportParams) -> Result<RunView, RpcError> {
    let caller = caller_role(core, p.caller.as_deref(), p.role.as_deref())?;
    {
        let st = core.lock();
        if let Some(address) = p.caller.as_deref() {
            let bound = st.orchestration.runs.runs.values().find(|r| r.terminal.as_deref() == Some(address));
            if let Some(bound) = bound
                && (bound.run_id.as_str(), bound.attempt) != (p.run_id.as_str(), p.attempt)
                && caller == Role::Worker
            {
                return Err(crate::orchestration::roles::RoleRefusal {
                    caller_role: caller,
                    operation: Operation::ReportOwnAttempt.name(),
                    holding_role: Role::Coordinator,
                }
                .error());
            }
        }
    }
    crate::orchestration::roles::decide(caller, Operation::ReportOwnAttempt)?;
    let status = match p.status.as_str() {
        "preserved" => crate::orchestration::run::ReportStatus::Preserved,
        "absent-confirmed" => crate::orchestration::run::ReportStatus::AbsentConfirmed,
        other => {
            return Err(RpcError::invalid_params(format!("status {other:?} is not preserved or absent-confirmed")));
        }
    };
    let view = {
        let mut st = core.lock();
        let mut record = get_run(&st, &p.run_id, p.attempt)?;
        crate::orchestration::run::verdict::record_report(
            &mut record,
            p.attempt,
            status,
            p.location.clone(),
            p.reason.clone(),
            p.basis.clone(),
        )?;
        let saved = st.orchestration.runs.put(record)?;
        run_view(&saved)
    };
    save(core).await?;
    Ok(view)
}

pub(super) async fn run_recover(core: Ctx<'_>, p: RunRecoverParams) -> Result<RecoverResult, RpcError> {
    gate(core, p.caller.as_deref(), p.role.as_deref(), Operation::RunRecover)?;
    let store = store(core);
    let result = {
        let mut st = core.lock();
        if p.apply {
            let state = &mut *st;
            let lines: BTreeMap<String, crate::orchestration::run::recover::Line> = BTreeMap::new();
            let facts = crate::orchestration::run::recover::Facts {
                terminals: &state.reg.terminals,
                workspaces: &state.orchestration.workspaces,
                lines: &lines,
                now_ms: now_ms(),
            };

            match &p.machine {
                Some(machine) => crate::orchestration::run::recover::reconcile_machine(
                    &mut state.orchestration.runs,
                    &mut state.orchestration.leases,
                    &facts,
                    &store,
                    machine,
                )?,
                None => crate::orchestration::run::recover::reconcile(
                    &mut state.orchestration.runs,
                    &mut state.orchestration.leases,
                    &facts,
                    &store,
                )?,
            }
        } else {
            let lines: BTreeMap<String, crate::orchestration::run::recover::Line> = BTreeMap::new();
            let facts = crate::orchestration::run::recover::Facts {
                terminals: &st.reg.terminals,
                workspaces: &st.orchestration.workspaces,
                lines: &lines,
                now_ms: now_ms(),
            };
            let mut report = crate::orchestration::run::recover::Report::default();
            for record in st.orchestration.runs.runs.values() {
                if p.machine.as_deref().is_some_and(|m| record.machine.as_deref() != Some(m)) {
                    continue;
                }
                let (class, detail) =
                    crate::orchestration::run::recover::classify(record, &facts, &st.orchestration.leases);
                report.verdicts.push(crate::orchestration::run::recover::Verdict {
                    run_id: record.run_id.clone(),
                    attempt: record.attempt,
                    class,
                    detail,
                    action: "plan only; run recover --apply to act".to_string(),
                    changed: false,
                });
            }
            report
        }
    };
    if p.apply {
        save(core).await?;
    }
    Ok(RecoverResult {
        changed: result.changed,
        verdicts: result
            .verdicts
            .iter()
            .map(|v| RecoverVerdictView {
                run_id: v.run_id.clone(),
                attempt: v.attempt,
                class: v.class.name().to_string(),
                detail: v.detail.clone(),
                action: v.action.clone(),
                changed: v.changed,
            })
            .collect(),
    })
}

pub(super) async fn graph_list(core: Ctx<'_>, p: GraphListParams) -> Result<graph::Report, RpcError> {
    let checkout = PathBuf::from(&p.checkout);
    let target = graph::Target { checkout: &checkout, change: &p.change };
    let source = graph::read(&target, &graph::run)
        .map(|leaves| graph::GraphFacts { leaves, accepted: graph::accepted(&target, &graph::run) });
    let repo_id = {
        let st = core.lock();
        st.orchestration.workspaces.repo_for(&checkout).map(|r| r.repo_id).unwrap_or_default()
    };
    let (target_result, live_runs) = plan_target(core, &checkout, &p.change, &source)?;
    Ok(graph::report(&p.change, &repo_id, &source, &target_result, &live_runs, now_ms()))
}
