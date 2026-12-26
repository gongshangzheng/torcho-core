//! Runtime orphan convergence and parent-exit handover tracking over
//! `core_sm::NodeState` (`Waiting` / `Verifying` / `Cancelled`).

use crate::orchestration::core_sm::{NodeEvent, NodeState};
use crate::orchestration::core_store::CoreStore;
use crate::orchestration::report;
use crate::orchestration::run::transition::{self, Observed};
use crate::orchestration::run::{Outcome, ParkCause, is_pending_handover, make_handover};
use crate::orchestration::workspace;
use crate::runtime::{Core, now_ms};
use std::path::Path;
use std::sync::Arc;

pub fn mark_parent_exited(runs: &mut CoreStore, workspaces: &workspace::Table, parent_address: &str, now: u64) -> bool {
    let matching: Vec<(String, u32)> = runs
        .runs()
        .values()
        .filter(|r| !runs.run_state(r).is_terminal() && r.parent_terminal.as_deref() == Some(parent_address))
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
        if runs.run_state(&record) == NodeState::Verifying && record.handover.is_none() {
            record.handover = Some(make_handover(&record, workspaces, "parent_exited_unreaped", now));
            updated = true;
        }
        if updated {
            if let Err(e) = runs.put(record) {
                eprintln!("core: cannot record parent exit on execution {run_id}: {}", e.message);
            } else {
                changed = true;
            }
        }
    }
    changed
}

pub fn supersede_pending_handovers(
    runs: &mut CoreStore,
    workspaces: &workspace::Table,
    workspace_id: &str,
    successor_run_id: &str,
    now: u64,
) -> bool {
    supersede_where(runs, workspaces, workspace_id, successor_run_id, now, |_| true)
}

pub fn supersede_handover_for_key(
    runs: &mut CoreStore,
    workspaces: &workspace::Table,
    workspace_id: &str,
    successor_run_id: &str,
    key: &crate::orchestration::run::TaskKey,
    now: u64,
) -> bool {
    supersede_where(runs, workspaces, workspace_id, successor_run_id, now, |record| record.task.key() == *key)
}

fn supersede_where(
    runs: &mut CoreStore,
    workspaces: &workspace::Table,
    workspace_id: &str,
    successor_run_id: &str,
    now: u64,
    matches: impl Fn(&crate::orchestration::run::Run) -> bool,
) -> bool {
    let targets: Vec<(String, u32)> = runs
        .runs()
        .values()
        .filter(|r| {
            r.run_id != successor_run_id
                && r.workspace_id.as_deref() == Some(workspace_id)
                && is_pending_handover(r, runs.run_state(r), workspaces)
                && matches(r)
        })
        .map(|r| (r.run_id.clone(), r.attempt))
        .collect();
    let mut changed = false;
    for (run_id, attempt) in targets {
        let Some(mut record) = runs.get(&run_id, attempt).cloned() else {
            continue;
        };
        let default_reason =
            if runs.run_state(&record) == NodeState::Verifying { "parent_exited_unreaped" } else { "orphaned" };
        let mut handover =
            record.handover.take().unwrap_or_else(|| make_handover(&record, workspaces, default_reason, now));
        handover.superseded_by_run_id = Some(successor_run_id.to_string());
        record.handover = Some(handover);
        if let Err(e) = runs.put(record) {
            eprintln!("core: cannot supersede handover on execution {run_id}: {}", e.message);
        } else {
            changed = true;
        }
    }
    changed
}

pub async fn converge(core: Arc<Core>, run_id: String, attempt: u32, captured: report::Captured) {
    report::persist_captured(&core, &run_id, attempt, &captured).await;

    let abandoned = {
        let mut st = core.lock();
        let Some(mut record) = st.orchestration.core.get(&run_id, attempt).cloned() else {
            return;
        };
        let is_orphaned_wait = st.orchestration.core.run_state(&record) == NodeState::Waiting
            && st.orchestration.core.run_park_cause(&record) == Some(ParkCause::OrphanedObserved);
        if !is_orphaned_wait {
            return;
        }
        let ws_kept = record
            .workspace_id
            .as_deref()
            .and_then(|id| st.orchestration.workspaces.workspaces.get(id))
            .is_some_and(|w| Path::new(&w.path).exists());
        if !ws_kept {
            eprintln!("core: orphan convergence for {run_id} stays waiting: workspace is not present on disk");
            return;
        }
        let now = now_ms();
        if record.handover.is_none() {
            record.handover = Some(make_handover(&record, &st.orchestration.workspaces, "orphaned", now));
        }
        if let Err(e) = st.orchestration.core.put(record).map(|_| ()) {
            eprintln!("core: cannot store orphan handover metadata for {run_id}: {}", e.message);
            return;
        }
        let observed = Observed::cancel(now, Outcome::Orphaned, "orphaned_observed converged to cancelled");
        match transition::apply(&mut st.orchestration.core, &run_id, attempt, NodeEvent::Cancel, &observed) {
            Ok(_) => {
                crate::orchestration::docs::publish(&core, &mut st);
                core.save(&st);
                true
            }
            Err(e) => {
                eprintln!("core: orphan convergence cancel failed for {run_id}: {}", e.message);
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
    use crate::orchestration::run::ReportStatus;
    use crate::orchestration::run::sample_record;
    use crate::orchestration::types::WorkspaceRecord;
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
    async fn converge_persists_report_and_cancels_as_orphaned() {
        let (core, root) = core_for("converge");
        let worktree = root.join("ws");
        std::fs::create_dir_all(&worktree).expect("ws dir");
        let ws_id = "0123456789abcdef01234568".to_string();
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
            let mut rec = sample_record(NodeState::Active);
            rec.run_id = run_id.clone();
            rec.terminal = Some(child_addr);
            rec.workspace_id = Some(ws_id.clone());
            rec.parent_terminal = Some(parent_addr.clone());
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, rec, NodeState::Active);

            let state = &mut *st;
            assert!(mark_parent_exited(
                &mut state.orchestration.core,
                &state.orchestration.workspaces,
                &parent_addr,
                2000
            ));
            state.reg.finish(child_id, None, Some(15), "killed", 2100);
            let child_term = state.reg.terminals[&child_id].clone();
            let hook =
                crate::orchestration::run::hooks::observe_finish(&mut state.orchestration.core, &child_term, 2200)
                    .expect("hook");
            assert_eq!(
                hook,
                crate::orchestration::run::hooks::Finish::OrphanedConverging { run_id: run_id.clone(), attempt: 1 }
            );
        }

        converge(core.clone(), run_id.clone(), 1, report::Captured::Body("final orphan trailing output\n".into()))
            .await;

        let st = core.lock();
        let closed = st.orchestration.core.get(&run_id, 1).expect("closed run");
        assert_eq!(st.orchestration.core.run_state(closed), NodeState::Cancelled);
        assert_eq!(closed.outcome, Some(Outcome::Orphaned));
        assert!(closed.last_edge_was_a_skip());
        assert_eq!(closed.report.status, ReportStatus::Preserved);
        assert!(is_pending_handover(closed, st.orchestration.core.run_state(closed), &st.orchestration.workspaces));
        drop(st);
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    fn seed_orphan_wait(core: &Core, root: &Path, tag: &str) -> String {
        let worktree = root.join(tag);
        std::fs::create_dir_all(&worktree).expect("ws dir");
        let ws_id = format!("ws-{tag}");
        let run_id = format!("run-{tag}");
        let mut st = core.lock();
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
                name: tag.into(),
            },
        );
        let mut rec = sample_record(NodeState::Waiting);
        rec.run_id = run_id.clone();
        rec.node_uuid = format!("node-{tag}");
        rec.agent_uuid = format!("agent-{tag}");
        rec.workspace_id = Some(ws_id);
        crate::orchestration::run::test_add_run(&mut st.orchestration.core, rec, NodeState::Waiting);
        let node_uuid = format!("node-{tag}");
        let node = st.orchestration.core.state_mut().nodes.get_mut(&node_uuid).expect("node");
        node.park_cause = Some(ParkCause::OrphanedObserved);
        run_id
    }

    #[tokio::test]
    async fn converge_records_absent_confirmed_for_reliably_empty_capture() {
        let (core, root) = core_for("orphan-empty");
        let run_id = seed_orphan_wait(&core, &root, "empty");
        converge(
            core.clone(),
            run_id.clone(),
            1,
            report::Captured::Empty { basis: "Core read empty orphan settle screen".into() },
        )
        .await;
        let st = core.lock();
        let closed = st.orchestration.core.get(&run_id, 1).expect("run");
        assert_eq!(st.orchestration.core.run_state(closed), NodeState::Cancelled);
        assert_eq!(closed.report.status, ReportStatus::AbsentConfirmed);
        assert!(crate::orchestration::run::verdict::report_disposed(closed));
        assert_eq!(closed.report.location, None);
        drop(st);
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    #[tokio::test]
    async fn converge_never_promotes_stale_location_or_unavailable_capture_to_preserved() {
        let (core, root) = core_for("orphan-stale-location");
        let run_id = seed_orphan_wait(&core, &root, "stale");
        {
            let mut st = core.lock();
            let mut record = st.orchestration.core.get(&run_id, 1).expect("run").clone();
            record.report.location = Some("reports/stale.txt".into());
            st.orchestration.core.put(record).expect("store stale location");
        }
        converge(
            core.clone(),
            run_id.clone(),
            1,
            report::Captured::Unavailable { reason: "snapshot read failed".into() },
        )
        .await;
        converge(
            core.clone(),
            run_id.clone(),
            1,
            report::Captured::Unavailable { reason: "snapshot read failed".into() },
        )
        .await;
        let st = core.lock();
        let closed = st.orchestration.core.get(&run_id, 1).expect("run");
        assert_eq!(st.orchestration.core.run_state(closed), NodeState::Cancelled);
        assert_eq!(closed.report.status, ReportStatus::Unknown, "stale location must not fabricate a preserved report");
        assert!(!crate::orchestration::run::verdict::report_disposed(closed));
        assert!(is_pending_handover(closed, st.orchestration.core.run_state(closed), &st.orchestration.workspaces));
        drop(st);
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }
}
