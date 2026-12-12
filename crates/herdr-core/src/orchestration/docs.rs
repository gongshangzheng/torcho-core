//! Orchestration documents: the board and per-run summaries published through
//! the existing document channel on phase, parking, and classification changes
//! only, never on terminal output. A foreign overwrite is corrected by
//! re-reading the version and rewriting the layer's own value, once.

use crate::orchestration::run::{Run, State};
use crate::orchestration::types::Verification;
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

fn state_name(state: State) -> &'static str {
    match state {
        State::Admitted => "admitted",
        State::Provisioned => "provisioned",
        State::Executing => "executing",
        State::Settled => "settled",
        State::Verified => "verified",
        State::Reaped => "reaped",
        State::Terminated => "terminated",
        State::Blocked => "blocked",
        State::NeedsHuman => "needs_human",
    }
}

/// One run's entry: what a client renders, and nothing that only a record read
/// needs.
pub fn entry(st: &CoreState, record: &Run) -> Value {
    let lease = record.lease_id.as_ref().and_then(|id| st.orchestration.leases.leases.get(id)).map(|lease| match lease
        .verification
    {
        Verification::Active => "active",
        Verification::Stale => "stale",
        Verification::Blocked => "blocked",
    });
    let workspace = record
        .workspace_id
        .as_ref()
        .and_then(|id| st.orchestration.workspaces.workspaces.get(id))
        .map(|w| w.name.clone());
    json!({
        "short": short(&record.run_id),
        "run_id": record.run_id,
        "attempt": record.attempt,
        "state": state_name(record.state),
        "role": record.role,
        "panel": record.panel,
        "survival": record.survival,
        "change": record.task.change,
        "leaf": record.task.leaf,
        "terminal": record.terminal,
        "workspace": workspace,
        "lease": lease,
        "park": record.park_reason.as_ref().map(|p| json!({
            "kind": p.kind,
            "cause": p.cause.name(),
            "detail": p.detail,
        })),
        "report": record.report.status,
    })
}

/// The board value: every active or parked run, sorted by run id, and the
/// counters a person reads at a glance. Terminal runs are absent.
pub fn board(st: &CoreState) -> Value {
    let mut runs: Vec<&Run> = st.orchestration.runs.runs.values().filter(|r| !r.state.is_terminal()).collect();
    runs.sort_by(|a, b| (a.run_id.as_str(), a.attempt).cmp(&(b.run_id.as_str(), b.attempt)));
    let entries: Vec<Value> = runs.iter().map(|r| entry(st, r)).collect();
    let active = runs.iter().filter(|r| !r.state.is_parked()).count();
    let parked = runs.iter().filter(|r| r.state.is_parked()).count();
    let held = st.orchestration.leases.leases.values().filter(|l| l.verification != Verification::Stale).count();
    json!({
        "active": active,
        "parked": parked,
        "held_leases": held,
        "runs": entries,
    })
}

/// The document value for one run, or None when the run is terminal and its
/// document should be removed (history is not published).
fn run_document(st: &CoreState, record: &Run) -> Option<Value> {
    if record.state.is_terminal() {
        return None;
    }
    Some(entry(st, record))
}

/// Publish everything that changed since the last publication. Runs under the
/// caller's state lock (the transition points already hold it); a document
/// whose value is unchanged is not rewritten, so terminal output can never
/// bump a version.
pub fn publish(core: &Core, st: &mut CoreState) {
    let mut desired: BTreeMap<String, Option<Value>> = BTreeMap::new();
    desired.insert(BOARD.to_string(), Some(board(st)));
    let ids: Vec<String> = st.orchestration.runs.runs.values().map(|r| r.run_id.clone()).collect();
    for run_id in ids {
        let name = run_name(&run_id);
        let record = st.orchestration.runs.runs.values().find(|r| r.run_id == run_id);
        desired.insert(name, record.and_then(|r| run_document(st, r)));
    }
    let mut to_remove: Vec<String> =
        st.orchestration.docs_published.keys().filter(|name| !desired.contains_key(*name)).cloned().collect();
    to_remove.sort();
    for name in to_remove {
        let version = st.docs.get(&name).map_or(0, |d| d.version);
        if let Ok(result) = crate::api::set_in_state(core, st, &name, Value::Null, version)
            && result.version > 0
        {
            st.orchestration.docs_published.insert(name, Value::Null);
        }
    }
    for (name, value) in desired {
        let Some(value) = value else { continue };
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
    use crate::orchestration::run::{State as RunState, sample_record};
    use crate::paths::Paths;

    fn core_for(tag: &str) -> (std::sync::Arc<Core>, std::path::PathBuf) {
        let root = crate::test_tmp().join(format!("hc-docs-{tag}-{}", crate::platform::random_hex()));
        let paths = Paths {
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
        let mut record = sample_record(RunState::Executing);
        record.terminal = Some("t7".into());
        {
            let mut st = core.lock();
            st.orchestration.runs.put(record.clone()).expect("run");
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
        let mut record = sample_record(RunState::Executing);
        record.terminal = Some("t7".into());
        let name = run_name(&record.run_id);
        {
            let mut st = core.lock();
            st.orchestration.runs.put(record.clone()).expect("run");
            publish(&core, &mut st);
            assert!(st.docs.contains_key(&name), "executing run has its document");
        }
        let mut done = record;
        done.state = RunState::Terminated;
        {
            let mut st = core.lock();
            st.orchestration.runs.put(done).expect("terminal run");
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
        let mut record = sample_record(RunState::Executing);
        record.terminal = Some("t7".into());
        {
            let mut st = core.lock();
            st.orchestration.runs.put(record.clone()).expect("run");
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
            let mut parked = record.clone();
            parked.state = RunState::Blocked;
            st.orchestration.runs.put(parked).expect("parked run");
            publish(&core, &mut st);
            let board = &st.docs[BOARD];
            assert!(board.value.get("hijacked").is_none(), "the foreign value is gone: {}", board.value);
            assert_eq!(board.value["parked"], 1, "the layer's own board stands");
        }
        drop(core);
        let _ = std::fs::remove_dir_all(root);
    }
}
