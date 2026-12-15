#![cfg(unix)]
//! Direct-delegate identity and frozen claims over a real core (Item 60,
//! wave 3A leaves 1-2). The CLI/RPC direct path lands in wave 3B; this file
//! carries the mixed-snapshot startup regression both waves share: a
//! runs.json holding a legacy record, a graph record with a frozen claim
//! and a handover audit, and a direct record must load clean, keep every
//! field, and reserialize the legacy record without new fields.

mod common;

use common::orchestration::{session_stopped, start};
use serde_json::{Value, json};

fn record(run_id: &str, task: Value, extra: Value) -> Value {
    let mut row = json!({
        "run_id": run_id, "attempt": 1, "state": "executing", "reclaim_policy": "when_done",
        "survival": "independent", "panel": "none", "role": "worker", "task": task,
        "evidence": {"recorded": false},
        "report": {"status": "unknown", "attempt": 1},
        "last_exit": {}, "acceptance": [], "created_ms": 1, "updated_ms": 1, "history": [],
    });
    row.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
    row
}

#[test]
fn mixed_snapshot_starts_clean_and_preserves_every_record() {
    let s = session_stopped();
    let dir = s.root.join("state/herdr-core/test/orchestration");
    std::fs::create_dir_all(&dir).unwrap();
    let legacy = record("legacyrun000000000000001", json!({"change": "demo", "leaf": "leaf-1"}), json!({}));
    let graph = record(
        "graphrun00000000000000001",
        json!({"change": "demo", "leaf": "leaf-2"}),
        json!({
            "repo_id": "repo1",
            "claim": {"scope": "proven", "files": ["crates/a/**"], "resources": ["gpu"], "position": "1.1"},
            "handover_claim_change": {
                "workspace_id": "ws1", "predecessor_run_id": "legacyrun000000000000001",
                "predecessor_attempt": 1, "recorded_ms": 5000,
                "claim": {"scope": "whole_repository", "files": [], "resources": []},
            },
        }),
    );
    let direct = record(
        "directrun0000000000000001",
        json!({"change": "", "leaf": "check-readme", "source": "direct", "title": "Check README"}),
        json!({
            "repo_id": "repo1",
            "claim": {"scope": "proven", "files": ["README.md"], "resources": []},
        }),
    );
    std::fs::write(dir.join("runs.json"), json!({"runs": [legacy, graph, direct]}).to_string()).unwrap();
    start(&s);

    let status = s.json(&["server", "status"]);
    let unreadable = status.get("orch_unreadable_tables").and_then(Value::as_array).cloned().unwrap_or_default();
    assert!(unreadable.is_empty(), "a mixed legacy/new snapshot reads clean: {status}");

    let mut conn = s.connect();
    let legacy_view = conn.call(1, "run.get", json!({"run_id": "legacyrun000000000000001"}));
    let legacy_view = &legacy_view["result"];
    assert_eq!(legacy_view["change"], "demo");
    assert_eq!(legacy_view["leaf"], "leaf-1");
    assert!(legacy_view.get("source").is_none(), "legacy graph runs carry no source: {legacy_view}");
    assert!(legacy_view.get("claim").is_none(), "a record without a claim carries none: {legacy_view}");

    let graph_view = conn.call(2, "run.get", json!({"run_id": "graphrun00000000000000001"}));
    let graph_view = &graph_view["result"];
    assert_eq!(graph_view["claim"]["scope"], "proven");
    assert_eq!(graph_view["claim"]["files"], json!(["crates/a/**"]));
    assert_eq!(graph_view["claim"]["resources"], json!(["gpu"]));
    assert_eq!(graph_view["claim"]["position"], "1.1");
    assert!(graph_view.get("source").is_none(), "graph runs carry no direct source: {graph_view}");

    let direct_view = conn.call(3, "run.get", json!({"run_id": "directrun0000000000000001"}));
    let direct = &direct_view["result"];
    assert_eq!(direct["source"], "direct", "{direct}");
    assert_eq!(direct["task_id"], "check-readme");
    assert_eq!(direct["title"], "Check README");
    assert_eq!(direct["change"], "");
    assert_eq!(direct["leaf"], "check-readme");
    assert_eq!(direct["claim"]["scope"], "proven");
    assert_eq!(direct["claim"]["files"], json!(["README.md"]));
    assert_eq!(direct["claim"]["resources"], json!([]));
    assert!(direct["claim"].get("position").is_none(), "an absent position stays absent: {direct}");

    // The persisted audit survives a restart-shaped reload of the file.
    let stored: Value = serde_json::from_slice(&std::fs::read(dir.join("runs.json")).unwrap()).unwrap();
    let rows = stored["runs"].as_array().expect("runs rows");
    let graph_row = rows.iter().find(|row| row["run_id"] == "graphrun00000000000000001").expect("graph row");
    let audit = &graph_row["handover_claim_change"];
    assert_eq!(audit["workspace_id"], "ws1");
    assert_eq!(audit["predecessor_run_id"], "legacyrun000000000000001");
    assert_eq!(audit["predecessor_attempt"], 1);
    assert_eq!(audit["claim"]["scope"], "whole_repository");
    let legacy_row = rows.iter().find(|row| row["run_id"] == "legacyrun000000000000001").expect("legacy row");
    for key in ["repo_id", "claim", "handover_claim_change"] {
        assert!(legacy_row.get(key).is_none(), "the legacy record regains {key} on disk");
    }
    for key in ["source", "title"] {
        assert!(legacy_row["task"].get(key).is_none(), "the legacy task regains {key} on disk");
    }
}
