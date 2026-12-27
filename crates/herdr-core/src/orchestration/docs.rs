//! Orchestration documents: the board and per-run summaries published through
//! the existing document channel on phase, parking, and classification changes
//! only, never on terminal output. A foreign overwrite is corrected by
//! re-reading the version and rewriting the layer's own value, once.

use crate::orchestration::core_sm::NodeState;
use crate::orchestration::run::Run;
use crate::rpc::RpcError;
use crate::runtime::{Core, State as CoreState};
use serde_json::{Value, json};
use std::collections::BTreeMap;

/// The board: active and parked runs only, never history. Names obey the
/// document rules (at most 32 of a-z 0-9 - _ .), which the per-run short id
/// keeps inside with room to spare.
pub const BOARD: &str = "torcho.board";

/// The per-run document name for a run id: its first 12 hex characters.
pub fn run_name(run_id: &str) -> String {
    format!("torcho.run.{}", &run_id[..run_id.len().min(12)])
}

fn short(run_id: &str) -> &str {
    &run_id[..run_id.len().min(12)]
}

fn chain_summary(record: &Run) -> Option<Value> {
    let chain = record.chain.as_ref()?;
    let complete = record.chain_complete();
    Some(json!({
        "current": (!complete).then_some(chain.current),
        "total": chain.steps.len(),
        "verified": record.chain_verified_count(),
        "complete": complete,
    }))
}

fn state_name(state: NodeState) -> &'static str {
    state.name()
}

/// One run's entry: what a client renders, and nothing that only a record read
/// needs.
pub fn entry(st: &CoreState, record: &Run) -> Value {
    let state = st.orchestration.core.run_state(record);
    let wait = st.orchestration.core.run_wait(record);
    let park_cause = st.orchestration.core.run_park_cause(record);
    let workspace = record
        .workspace_id
        .as_ref()
        .and_then(|id| st.orchestration.workspaces.workspaces.get(id))
        .map(|w| w.name.clone());
    let mut value = json!({
        "short": short(&record.run_id),
        "run_id": record.run_id,
        "attempt": record.attempt,
        "state": state_name(state),
        "role": record.role,
        "survival": record.survival,
        "change": record.task.change,
        "leaf": record.task.leaf,
        "terminal": record.terminal,
        "workspace": workspace,
        "wait": wait.as_ref().map(|w| {
            let mut value = json!({
                "wait_reason": w.reason_label(),
                "wait_cause": w.wait_cause,
                "wait_detail": w.wait_detail,
                "wait_owner": w.wait_owner,
                "release_event": w.release_event,
                "return_point": w.return_point,
                "resume_state": w.resume_state,
                "cause": park_cause.map(|c| c.name()),
            });
            if let Some(id) = w.needs_you_id.as_deref() {
                value["needs_you_id"] = json!(id);
            }
            value
        }),
        "report": record.report.status,
    });
    if record.task.is_direct() {
        value["source"] = json!("direct");
        value["task_id"] = json!(record.task.leaf);
    }
    if let Some(chain) = chain_summary(record) {
        value["chain"] = chain;
    }
    value
}

fn handover_entry(st: &CoreState, record: &Run) -> Value {
    let state = st.orchestration.core.run_state(record);
    let ws = record.workspace_id.as_deref().and_then(|id| st.orchestration.workspaces.workspaces.get(id));
    let reason = record
        .handover
        .as_ref()
        .map(|h| h.reason.as_str())
        .unwrap_or_else(|| if state == NodeState::Verifying { "parent_exited_unreaped" } else { "orphaned" });
    let mut value = json!({
        "run_id": record.run_id,
        "attempt": record.attempt,
        "state": state_name(state),
        "outcome": record.outcome,
        "reason": reason,
        "recorded_ms": record.handover.as_ref().map(|h| h.recorded_ms).unwrap_or(record.updated_ms),
        "change": record.task.change,
        "leaf": record.task.leaf,
        "workspace_id": record.workspace_id,
        "workspace_path": record.handover.as_ref().and_then(|h| h.workspace_path.clone()).or_else(|| ws.map(|w| w.path.clone())),
        "branch": record.handover.as_ref().and_then(|h| h.branch.clone()).or_else(|| ws.map(|w| w.branch.clone())),
        "parent_terminal": record.parent_terminal,
        "parent_exited_ms": record.parent_exited_ms,
        "last_exit": record.last_exit,
        "report_status": record.report.status,
        "report_location": record.report.location,
    });
    if record.task.is_direct() {
        value["source"] = json!("direct");
        value["task_id"] = json!(record.task.leaf);
    }
    if let Some(chain) = chain_summary(record) {
        value["chain"] = chain;
    }
    value
}

/// The board value: every active or parked run, sorted by run id, and the
/// counters a person reads at a glance. Terminal runs are absent from `runs`;
/// pending-handover runs appear in `pending_handover`.
pub fn board(st: &CoreState) -> Value {
    let mut runs: Vec<&Run> =
        st.orchestration.core.runs().values().filter(|r| !st.orchestration.core.run_state(r).is_terminal()).collect();
    runs.sort_by(|a, b| (a.run_id.as_str(), a.attempt).cmp(&(b.run_id.as_str(), b.attempt)));
    let entries: Vec<Value> = runs.iter().map(|r| entry(st, r)).collect();
    let active = runs.iter().filter(|r| st.orchestration.core.run_state(r) != NodeState::Waiting).count();
    let parked = runs.iter().filter(|r| st.orchestration.core.run_state(r) == NodeState::Waiting).count();
    let mut handovers: Vec<&Run> = st
        .orchestration
        .core
        .runs()
        .values()
        .filter(|r| {
            crate::orchestration::run::is_pending_handover(
                r,
                st.orchestration.core.run_state(r),
                &st.orchestration.workspaces,
            )
        })
        .collect();
    handovers.sort_by(|a, b| (a.run_id.as_str(), a.attempt).cmp(&(b.run_id.as_str(), b.attempt)));
    let pending_handover: Vec<Value> = handovers.iter().map(|r| handover_entry(st, r)).collect();
    json!({
        "active": active,
        "parked": parked,
        "runs": entries,
        "pending_handover_count": pending_handover.len(),
        "pending_handover": pending_handover,
    })
}

/// The document value for one run, or None when the run is terminal and its
/// document should be removed (history is not published).
fn run_document(st: &CoreState, record: &Run) -> Option<Value> {
    if st.orchestration.core.run_state(record).is_terminal() {
        return None;
    }
    Some(entry(st, record))
}

/// Publish everything that changed since the last publication. Runs under the
/// caller's state lock (the transition points already hold it); a document
/// whose value is unchanged is not rewritten, so terminal output can never
/// bump a version.
pub fn publish(core: &Core, st: &mut CoreState) {
    let mut desired: BTreeMap<String, Value> = BTreeMap::new();
    desired.insert(BOARD.to_string(), board(st));
    for record in st.orchestration.core.runs().values() {
        if let Some(value) = run_document(st, record) {
            desired.insert(run_name(&record.run_id), value);
        }
    }
    let mut to_remove: Vec<String> =
        st.orchestration.docs_published.keys().filter(|name| !desired.contains_key(*name)).cloned().collect();
    to_remove.sort();
    for name in to_remove {
        let version = st.docs.get(&name).map_or(0, |d| d.version);
        if crate::api::set_in_state(core, st, &name, Value::Null, version).is_ok() {
            st.orchestration.docs_published.remove(&name);
        }
    }
    for (name, value) in desired {
        if st.orchestration.docs_published.get(&name) == Some(&value) {
            continue;
        }
        publish_one(core, st, &name, &value);
    }
}

/// Write one document, correcting a foreign overwrite by re-reading the
/// version once. A second conflict is left for the next change, so a foreign
/// writer can delay the layer by one change but never wedge it.
fn publish_one(core: &Core, st: &mut CoreState, name: &str, value: &Value) {
    let mut attempt = 0;
    while attempt < 2 {
        let version = st.docs.get(name).map_or(0, |d| d.version);
        match crate::api::set_in_state(core, st, name, value.clone(), version) {
            Ok(_) => {
                st.orchestration.docs_published.insert(name.to_string(), value.clone());
                return;
            }
            Err(e) if e.kind == "conflict" && attempt == 0 => {
                attempt += 1;
                continue;
            }
            Err(e) => {
                let _ = writeln_err(&e);
                return;
            }
        }
    }
}

fn writeln_err(e: &RpcError) -> std::io::Result<()> {
    use std::io::Write;
    writeln!(std::io::stderr(), "core: cannot publish an orchestration document: {}", e.message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::CoreInfo;
    use crate::orchestration::run::sample_record;
    use crate::paths::Paths;

    fn core_for(tag: &str) -> (std::sync::Arc<Core>, std::path::PathBuf) {
        let root = crate::test_tmp().join(format!("hc-docs-{tag}-{}", crate::platform::random_hex()));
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

    #[test]
    fn the_board_carries_active_runs_only_and_output_advances_no_version() {
        let (core, root) = core_for("board");
        let mut record = sample_record(NodeState::Active);
        record.terminal = Some("t7".into());
        {
            let mut st = core.lock();
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, record, NodeState::Active);
            publish(&core, &mut st);
        }
        let board = {
            let st = core.lock();
            st.docs.get(BOARD).cloned().expect("board published")
        };
        assert_eq!(board.value["active"], 1);
        assert_eq!(board.value["parked"], 0);
        assert_eq!(board.value["runs"].as_array().map(Vec::len), Some(1));
        // A second publication with no change rewrites nothing.
        {
            let mut st = core.lock();
            publish(&core, &mut st);
        }
        let again = core.lock().docs.get(BOARD).cloned().expect("board");
        assert_eq!(again.version, board.version, "an unchanged board is not rewritten");
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_terminal_run_leaves_the_board_and_its_document_is_removed() {
        let (core, root) = core_for("terminal");
        let mut record = sample_record(NodeState::Active);
        record.terminal = Some("t7".into());
        let name = run_name(&record.run_id);
        {
            let mut st = core.lock();
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, record.clone(), NodeState::Active);
            publish(&core, &mut st);
            assert!(st.docs.contains_key(&name), "executing run has its document");
        }
        let done = record;
        {
            let mut st = core.lock();
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, done, NodeState::Cancelled);
            publish(&core, &mut st);
            let board = st.docs.get(BOARD).cloned().expect("board");
            assert_eq!(board.value["active"], 0, "no active runs");
            assert_eq!(board.value["runs"].as_array().map(Vec::len), Some(0), "history is not published");
        }
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn a_foreign_write_is_corrected_on_the_next_change() {
        let (core, root) = core_for("foreign");
        let mut record = sample_record(NodeState::Active);
        record.terminal = Some("t7".into());
        {
            let mut st = core.lock();
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, record.clone(), NodeState::Active);
            publish(&core, &mut st);
        }
        // A foreign caller overwrites the board at its current version.
        {
            let mut st = core.lock();
            let version = st.docs.get(BOARD).map_or(0, |d| d.version);
            crate::api::set_in_state(&core, &mut st, BOARD, json!({"hijacked": true}), version).expect("foreign write");
            assert_eq!(st.docs[BOARD].value["hijacked"], true);
        }
        // The layer's next change republishes its own value at the new version.
        {
            let mut st = core.lock();
            let parked = record;
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, parked, NodeState::Waiting);
            publish(&core, &mut st);
            let board = &st.docs[BOARD];
            assert!(board.value.get("hijacked").is_none(), "the foreign value is gone: {}", board.value);
            assert_eq!(board.value["parked"], 1, "the layer's own board stands");
        }
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn board_exposes_pending_handover_until_superseded_or_removed() {
        let (core, root) = core_for("handover");
        let ws_id = "0123456789abcdef01234568".to_string();
        let mut orphaned = sample_record(NodeState::Cancelled);
        orphaned.run_id = "0123456789abcdef01234501".into();
        orphaned.node_uuid = "node-orphaned".into();
        orphaned.agent_uuid = "agent-orphaned".into();
        orphaned.outcome = Some(crate::orchestration::run::Outcome::Orphaned);
        orphaned.workspace_id = Some(ws_id.clone());
        orphaned.parent_terminal = Some("t1".into());
        orphaned.parent_exited_ms = Some(1500);
        orphaned.handover = Some(crate::orchestration::run::Handover {
            reason: "orphaned".into(),
            recorded_ms: 1600,
            workspace_path: Some("/var/tmp/ws".into()),
            branch: Some("torcho/abc".into()),
            superseded_by_run_id: None,
        });
        let mut settled = sample_record(NodeState::Verifying);
        settled.run_id = "0123456789abcdef01234502".into();
        settled.node_uuid = "node-settled".into();
        settled.agent_uuid = "agent-settled".into();
        settled.terminal = Some("t8".into());
        settled.workspace_id = Some(ws_id.clone());
        settled.parent_terminal = Some("t1".into());
        settled.parent_exited_ms = Some(1500);
        settled.handover = Some(crate::orchestration::run::Handover {
            reason: "parent_exited_unreaped".into(),
            recorded_ms: 1500,
            workspace_path: Some("/var/tmp/ws".into()),
            branch: Some("torcho/abc".into()),
            superseded_by_run_id: None,
        });
        {
            let mut st = core.lock();
            st.orchestration.workspaces.workspaces.insert(
                ws_id.clone(),
                crate::orchestration::types::WorkspaceRecord {
                    workspace_id: ws_id.clone(),
                    generation: 1,
                    repo_id: "repo1".into(),
                    path: "/var/tmp/ws".into(),
                    branch: "torcho/abc".into(),
                    created_ms: 1000,
                    common_dir: "/repo/.git".into(),
                    name: "run-abc".into(),
                },
            );
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, orphaned, NodeState::Cancelled);
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, settled, NodeState::Verifying);
            publish(&core, &mut st);
            let board = &st.docs[BOARD].value;
            assert_eq!(board["pending_handover_count"], 2);
            assert_eq!(board["runs"].as_array().map(Vec::len), Some(1), "only non-terminal Settled in runs");
            assert_eq!(board["pending_handover"].as_array().map(Vec::len), Some(2));
        }
        {
            let mut st = core.lock();
            let state = &mut *st;
            crate::orchestration::run::orphan::supersede_pending_handovers(
                &mut state.orchestration.core,
                &state.orchestration.workspaces,
                &ws_id,
                "0123456789abcdef01234599",
                2000,
            );
            publish(&core, state);
            let board = &state.docs[BOARD].value;
            assert_eq!(board["pending_handover_count"], 0, "superseded runs leave pending_handover");
        }
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn publish_tracks_a_run_sequence_without_rewriting_unchanged_documents() {
        let (core, root) = core_for("sequence");
        let mut first = sample_record(NodeState::Active);
        first.run_id = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa1".into();
        first.node_uuid = "node-first".into();
        first.agent_uuid = "agent-first".into();
        first.terminal = Some("t1".into());
        let mut second = sample_record(NodeState::Active);
        second.run_id = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb2".into();
        second.node_uuid = "node-second".into();
        second.agent_uuid = "agent-second".into();
        second.terminal = Some("t2".into());
        let first_name = run_name(&first.run_id);
        let second_name = run_name(&second.run_id);
        {
            let mut st = core.lock();
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, first.clone(), NodeState::Active);
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, second, NodeState::Active);
            publish(&core, &mut st);
            assert_eq!(st.docs[BOARD].version, 1);
            assert_eq!(st.docs[&first_name].version, 1);
            assert_eq!(st.docs[&second_name].version, 1);
            assert_eq!(st.docs[BOARD].value["active"], 2);
            let on_disk: Value =
                serde_json::from_slice(&std::fs::read(core.paths.state.join("docs.json")).expect("docs persisted"))
                    .expect("docs parse");
            assert_eq!(on_disk, serde_json::to_value(&st.docs).expect("docs serialize"));
        }
        {
            let mut st = core.lock();
            publish(&core, &mut st);
            assert_eq!(st.docs[BOARD].version, 1, "unchanged board is not bumped");
            assert_eq!(st.docs[&first_name].version, 1);
            assert_eq!(st.docs[&second_name].version, 1);
        }
        {
            let mut st = core.lock();
            let parked = first.clone();
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, parked, NodeState::Waiting);
            publish(&core, &mut st);
            assert_eq!(st.docs[BOARD].version, 2, "board follows the change");
            assert_eq!(st.docs[&first_name].version, 2, "changed run document advances");
            assert_eq!(st.docs[&second_name].version, 1, "unchanged run document keeps its version");
        }
        {
            let mut st = core.lock();
            let done = first;
            crate::orchestration::run::test_add_run(&mut st.orchestration.core, done, NodeState::Cancelled);
            publish(&core, &mut st);
            assert_eq!(st.docs[&first_name].value, Value::Null, "terminal run document is tombstoned");
            assert_eq!(st.docs[&first_name].version, 3);
            assert_eq!(st.docs[&second_name].version, 1, "remaining run document is untouched");
            assert_eq!(st.docs[BOARD].version, 3);
            assert_eq!(st.docs[BOARD].value["active"], 1);
        }
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }
}
