//! Scheme A runtime orphan convergence and parent-exit handover tracking.

use crate::orchestration::leases::{self, AuditedReleaseParams, ReleaseOutcome, TerminalFacts, TerminalState};
use crate::orchestration::report;
use crate::orchestration::run::transition::{self, Observed};
use crate::orchestration::run::{Event, ParkCause, ReportStatus, State, Table, is_pending_handover, make_handover};
use crate::orchestration::workspace;
use crate::runtime::{Core, now_ms};
use std::path::Path;
use std::sync::Arc;

/// Stamp `parent_exited_ms` on every non-terminal child run whose `parent_terminal`
/// matches `parent_address`. Runs already in `Settled` or `Verified` keep their chain
/// state and completed work while recording handover metadata for successor discovery.
pub fn mark_parent_exited(runs: &mut Table, workspaces: &workspace::Table, parent_address: &str, now: u64) -> bool {
    let matching: Vec<(String, u32)> = runs
        .runs
        .values()
        .filter(|r| !r.state.is_terminal() && r.parent_terminal.as_deref() == Some(parent_address))
        .map(|r| (r.run_id.clone(), r.attempt))
        .collect();
    let mut changed = false;
    for (run_id, attempt) in matching {
        let Some(mut record) = runs.get(&run_id, attempt).cloned() else {
            continue;
        };
        let mut updated = false;
        if record.parent_exited_ms.is_none() {
            record.parent_exited_ms = Some(now);
            updated = true;
        }
        if matches!(record.state, State::Settled | State::Verified) && record.handover.is_none() {
            record.handover = Some(make_handover(&record, workspaces, "parent_exited_unreaped", now));
            updated = true;
        }
        if updated {
            if let Err(e) = runs.put(record) {
                eprintln!("core: cannot record parent exit on run {run_id}: {}", e.message);
            } else {
                changed = true;
            }
        }
    }
    changed
}

/// Mark any pending-handover runs on `workspace_id` as superseded by `successor_run_id`.
pub fn supersede_pending_handovers(
    runs: &mut Table,
    workspaces: &workspace::Table,
    workspace_id: &str,
    successor_run_id: &str,
    now: u64,
) -> bool {
    supersede_where(runs, workspaces, workspace_id, successor_run_id, now, |_| true)
}

/// Mark the pending-handover run on `workspace_id` carrying `key` as superseded.
pub fn supersede_handover_for_key(
    runs: &mut Table,
    workspaces: &workspace::Table,
    workspace_id: &str,
    successor_run_id: &str,
    key: &crate::orchestration::run::TaskKey,
    now: u64,
) -> bool {
    supersede_where(runs, workspaces, workspace_id, successor_run_id, now, |record| record.task.key() == *key)
}

fn supersede_where(
    runs: &mut Table,
    workspaces: &workspace::Table,
    workspace_id: &str,
    successor_run_id: &str,
    now: u64,
    matches: impl Fn(&crate::orchestration::run::Run) -> bool,
) -> bool {
    let targets: Vec<(String, u32)> = runs
        .runs
        .values()
        .filter(|r| {
            r.run_id != successor_run_id
                && r.workspace_id.as_deref() == Some(workspace_id)
                && is_pending_handover(r, workspaces)
                && matches(r)
        })
        .map(|r| (r.run_id.clone(), r.attempt))
        .collect();
    let mut changed = false;
    for (run_id, attempt) in targets {
        let Some(mut record) = runs.get(&run_id, attempt).cloned() else {
            continue;
        };
        let default_reason = if matches!(record.state, State::Settled | State::Verified) {
            "parent_exited_unreaped"
        } else {
            "orphaned"
        };
        let mut handover =
            record.handover.take().unwrap_or_else(|| make_handover(&record, workspaces, default_reason, now));
        handover.superseded_by_run_id = Some(successor_run_id.to_string());
        record.handover = Some(handover);
        if let Err(e) = runs.put(record) {
            eprintln!("core: cannot supersede handover on run {run_id}: {}", e.message);
        } else {
            changed = true;
        }
    }
    changed
}

/// Out-of-lock Scheme A convergence for an `ephemeral_parent` child run whose
/// parent exited and whose own exit was observed:
/// 1. Persist trailing output report outside `Core.state`.
/// 2. Release bound write lease via the unified single-writer audited path.
/// 3. Keep worktree and branch intact, record handover metadata, and apply `Event::Abandon`.
///
/// On audited lease release failure or barrier, the run remains parked in `Blocked(OrphanedObserved)`.
pub async fn converge(core: Arc<Core>, run_id: String, attempt: u32, trailing: Option<String>) {
    if let Some(body) = trailing
        && !body.trim_end().is_empty()
    {
        let state_dir = core.paths.state.clone();
        let run_id_fs = run_id.clone();
        match tokio::task::spawn_blocking(move || {
            report::write_report_body_blocking(&state_dir, &run_id_fs, attempt, &body)
        })
        .await
        {
            Ok(Ok(Some((name, truncated)))) => {
                let mut st = core.lock();
                if let Err(e) =
                    report::record_preserved_report(&mut st.orchestration.runs, &run_id, attempt, name, truncated)
                {
                    eprintln!("core: cannot record preserved orphan report for {run_id}: {}", e.message);
                } else {
                    crate::orchestration::docs::publish(&core, &mut st);
                    core.save(&st);
                }
            }
            Ok(Ok(None)) => {}
            Ok(Err(e)) => eprintln!("core: cannot persist orphan report body for {run_id}: {}", e.message),
            Err(e) => eprintln!("core: orphan report persistence task failed for {run_id}: {e}"),
        }
    }

    let lease_to_release: Option<(String, Option<TerminalFacts>)> = {
        let st = core.lock();
        let Some(record) = st.orchestration.runs.get(&run_id, attempt) else {
            return;
        };
        let is_orphaned_park = record.state == State::Blocked
            && record.park_reason.as_ref().is_some_and(|p| p.cause == ParkCause::OrphanedObserved);
        if !is_orphaned_park {
            return;
        }
        record.lease_id.as_ref().and_then(|lease_id| {
            st.orchestration.leases.leases.get(lease_id)?;
            let tf = record.terminal.as_deref().and_then(|addr| {
                st.reg.terminals.values().find(|t| t.address == addr).map(|t| TerminalFacts {
                    address: t.address.clone(),
                    state: if t.is_live() { TerminalState::Live } else { TerminalState::Finished },
                    pid: t.pid.unwrap_or(0),
                    started_ms: t.created_ms,
                    exit_code: t.exit_code,
                    signal: t.signal,
                })
            });
            Some((lease_id.clone(), tf))
        })
    };

    if let Some((lease_id, tf)) = lease_to_release {
        let req = AuditedReleaseParams {
            lease_id: lease_id.clone(),
            action: "release",
            discretionary: false,
            reason: None,
            now_ms: now_ms(),
            owner_auth: None,
            run_decide: true,
        };
        match leases::release_audited_async(&core, req, tf).await {
            Ok(ReleaseOutcome::Released) => {}
            Ok(ReleaseOutcome::Kept(reason)) => {
                eprintln!("core: orphan convergence kept lease {lease_id} for {run_id}: {reason}");
                return;
            }
            Err(err) => {
                eprintln!("core: orphan convergence lease release failed for {run_id}: {}", err.message);
                return;
            }
        }
    }

    let abandoned = {
        let mut st = core.lock();
        let Some(mut record) = st.orchestration.runs.get(&run_id, attempt).cloned() else {
            return;
        };
        let is_orphaned_park = record.state == State::Blocked
            && record.park_reason.as_ref().is_some_and(|p| p.cause == ParkCause::OrphanedObserved);
        if !is_orphaned_park {
            return;
        }
        let ws_kept = record
            .workspace_id
            .as_deref()
            .and_then(|id| st.orchestration.workspaces.workspaces.get(id))
            .is_some_and(|w| Path::new(&w.path).exists());
        if !ws_kept {
            eprintln!("core: orphan convergence for {run_id} stays parked: workspace is not present on disk");
            return;
        }
        let now = now_ms();
        if record.handover.is_none() {
            record.handover = Some(make_handover(&record, &st.orchestration.workspaces, "orphaned", now));
        }
        if record.report.status == ReportStatus::Unknown && record.report.location.is_some() {
            record.report.status = ReportStatus::Preserved;
        }
        if let Err(e) = st.orchestration.runs.put(record) {
            eprintln!("core: cannot store orphan handover metadata for {run_id}: {}", e.message);
            return;
        }
        let observed = Observed {
            exit_observed: true,
            lease_released_or_absent: true,
            workspace_kept: true,
            now_ms: now,
            ..Observed::default()
        };
        match transition::apply(&mut st.orchestration.runs, &run_id, attempt, Event::Abandon, &observed) {
            Ok(_) => {
                crate::orchestration::docs::publish(&core, &mut st);
                core.save(&st);
                true
            }
            Err(e) => {
                eprintln!("core: orphan convergence abandon failed for {run_id}: {}", e.message);
                false
            }
        }
    };

    if abandoned {
        core.changed.notify_waiters();
        let _ = core.flush_saved().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::CoreInfo;
    use crate::orchestration::audit::AuditEvent;
    use crate::orchestration::run::{Outcome, sample_record};
    use crate::orchestration::types::{LeaseMode, LeaseRecord, Verification, WorkspaceRecord};
    use crate::paths::Paths;
    use crate::terminals::NewTerminal;

    fn core_for(tag: &str) -> (Arc<Core>, std::path::PathBuf) {
        let root = crate::test_tmp().join(format!("hc-orphan-{tag}-{}", crate::platform::random_hex()));
        let paths = Paths {
            coordinator_token_path: root.join("torcho/coordinator.token"),
            socket: root.join("run/core.sock"),
            holder_socket: root.join("run/core.holder.sock"),
            state: root.join("state"),
            config: root.join("config.toml"),
        };
        paths.create_dirs().expect("dirs");
        let core = Core::start(paths, CoreInfo { id: "test".into(), name: "test".into() }).expect("core starts");
        (core, root)
    }

    #[tokio::test]
    async fn converge_persists_report_releases_lease_in_audit_order_and_abandons() {
        let (core, root) = core_for("converge");
        let worktree = root.join("ws");
        std::fs::create_dir_all(&worktree).expect("ws dir");
        let ws_id = "0123456789abcdef01234568".to_string();
        let lease_id = "0123456789abcdef01234569".to_string();
        let run_id = "0123456789abcdef01234567".to_string();

        {
            let mut st = core.lock();
            let parent_id = st
                .reg
                .create(NewTerminal { argv: vec!["true".into()], cwd: "/".into(), ..Default::default() }, 1000)
                .expect("parent");
            let parent_addr = st.reg.terminals[&parent_id].address.clone();
            let child_id = st
                .reg
                .create(
                    NewTerminal {
                        argv: vec!["true".into()],
                        cwd: worktree.to_string_lossy().into_owned(),
                        parent: Some(parent_addr.clone()),
                        die_with_parent: true,
                        ..Default::default()
                    },
                    1000,
                )
                .expect("child");
            let child_addr = st.reg.terminals[&child_id].address.clone();
            {
                let child = st.reg.terminals.get_mut(&child_id).expect("child");
                child.pid = Some(99);
                child.program_started_ms = Some(1100);
            }
            st.orchestration.workspaces.workspaces.insert(
                ws_id.clone(),
                WorkspaceRecord {
                    workspace_id: ws_id.clone(),
                    generation: 1,
                    repo_id: "repo1".into(),
                    path: worktree.to_string_lossy().into_owned(),
                    branch: "torcho/orphan-test".into(),
                    created_ms: 1000,
                    common_dir: "/repo/.git".into(),
                    name: "run-orphan".into(),
                },
            );
            st.orchestration.leases.leases.insert(
                lease_id.clone(),
                LeaseRecord {
                    lease_id: lease_id.clone(),
                    generation: 1,
                    capability_digest: "00".repeat(32),
                    workspace_id: ws_id.clone(),
                    path: worktree.to_string_lossy().into_owned(),
                    terminal: child_addr.clone(),
                    pid: 99,
                    started_ms: 1000,
                    mode: LeaseMode::Write,
                    created_ms: 1000,
                    expires_ms: 99_000,
                    verification: Verification::Active,
                    blocked: None,
                },
            );
            let mut rec = sample_record(State::Executing);
            rec.run_id = run_id.clone();
            rec.terminal = Some(child_addr);
            rec.workspace_id = Some(ws_id.clone());
            rec.lease_id = Some(lease_id.clone());
            rec.parent_terminal = Some(parent_addr.clone());
            st.orchestration.runs.put(rec).expect("run");

            // Parent exits -> stamps parent_exited_ms on child.
            let state = &mut *st;
            assert!(mark_parent_exited(
                &mut state.orchestration.runs,
                &state.orchestration.workspaces,
                &parent_addr,
                2000
            ));
            // Child finishes with proven signal -> hooks parks Blocked(OrphanedObserved).
            state.reg.finish(child_id, None, Some(15), "killed", 2100);
            let child_term = state.reg.terminals[&child_id].clone();
            let hook = crate::orchestration::run::hooks::observe_finish(
                &mut state.orchestration.runs,
                &mut state.orchestration.leases,
                &child_term,
                2200,
            )
            .expect("hook");
            assert_eq!(
                hook,
                crate::orchestration::run::hooks::Finish::OrphanedConverging { run_id: run_id.clone(), attempt: 1 }
            );
        }

        converge(core.clone(), run_id.clone(), 1, Some("final orphan trailing output\n".into())).await;

        let st = core.lock();
        let closed = st.orchestration.runs.get(&run_id, 1).expect("closed run");
        assert_eq!(closed.state, State::Terminated);
        assert_eq!(closed.outcome, Some(Outcome::Orphaned));
        assert!(closed.last_edge_was_a_skip());
        assert_eq!(closed.report.status, ReportStatus::Preserved);
        let loc = closed.report.location.as_deref().expect("report location");
        let report_file = core.paths.state.join(crate::orchestration::DIR).join(loc);
        assert!(report_file.is_file(), "report file persisted on disk: {}", report_file.display());
        assert!(!st.orchestration.leases.leases.contains_key(&lease_id), "write lease released");
        assert!(worktree.is_dir(), "worktree kept intact on disk");
        let handover = closed.handover.as_ref().expect("handover");
        assert_eq!(handover.reason, "orphaned");
        assert_eq!(handover.branch.as_deref(), Some("torcho/orphan-test"));
        assert!(is_pending_handover(closed, &st.orchestration.workspaces));
        drop(st);

        let store = leases::Store::new(&core.paths.state.join(crate::orchestration::DIR));
        let audit = store.audit.read().expect("audit");
        assert!(audit.iter().any(|e| matches!(e, AuditEvent::Attempt { .. })));
        assert!(audit.iter().any(|e| matches!(e, AuditEvent::Result { ok: true, .. })));

        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }
}
