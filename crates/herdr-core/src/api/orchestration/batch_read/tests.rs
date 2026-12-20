use super::*;
use crate::orchestration::batch::{
    BatchCommitInput, BatchCommitItem, BatchDefaults, BatchItemOverride, BatchScopeKey, BatchTable, BatchTaskIdentity,
};
use std::collections::BTreeMap;

fn run(id: &str) -> RunSnapshot {
    RunSnapshot {
        node_uuid: id.into(),
        agent_uuid: format!("agent-{id}"),
        worktree_uuid: Some(format!("worktree-{id}")),
        attempt: 1,
        state: "verifying".into(),
        revision: 3,
        summary: Some("waiting".into()),
        full: RunView {
            run_id: id.into(),
            attempt: 1,
            state: "verifying".into(),
            role: "worker".into(),
            work_role: "code".into(),
            acceptance: vec!["check".into()],
            survival: "default".into(),
            reclaim_policy: "default".into(),
            terminal: None,
            workspace_id: None,
            machine: None,
            change: "change".into(),
            leaf: "leaf".into(),
            source: None,
            task_id: None,
            title: None,
            claim: None,
            park_reason: None,
            report_status: "pending".into(),
            report_location: None,
            outcome: None,
            parent_terminal: None,
            parent_exited_ms: None,
            handover: None,
            rounds: vec![],
            chain: None,
        },
    }
}

#[test]
fn run_selection_is_ordered_atomic_and_minimal() {
    let runs = BTreeMap::from([("a".into(), run("a")), ("b".into(), run("b"))]);
    let before = serde_json::to_value(&runs).unwrap();
    let ids = vec!["b".into(), "a".into(), "b".into()];
    let minimal = run_get_batch(&runs, &ids, false).unwrap();
    assert_eq!(minimal.items.iter().map(|r| r.minimal.node_uuid.as_str()).collect::<Vec<_>>(), ["b", "a", "b"]);
    assert!(serde_json::to_value(&minimal).unwrap()["items"][0].get("full").is_none());
    assert_eq!(run_get_batch(&runs, &ids, true).unwrap().items[0].full.as_ref().unwrap().acceptance[0], "check");
    let err = run_get_batch(&runs, &["x".into(), "a".into(), "y".into()], true).unwrap_err();
    assert_eq!(err.kind, "not_found");
    assert!(err.message.contains("x") && err.message.contains("y"));
    assert_eq!(serde_json::to_value(&runs).unwrap(), before);
}

#[test]
fn batch_lookup_is_scoped_and_atomic() {
    let mut table = BatchTable::empty();
    for id in ["first", "second"] {
        table
            .commit(&BatchCommitInput {
                batch_id: format!("batch-{id}"),
                scope: BatchScopeKey::new("core", "store", id),
                repo_id: "repo".into(),
                changes: vec![],
                defaults: BatchDefaults::default(),
                items: vec![BatchCommitItem {
                    task: BatchTaskIdentity::Direct { task_key: id.into() },
                    overrides: BatchItemOverride::default(),
                    node_uuid: Some("node".into()),
                    agent_uuid: Some("agent".into()),
                    attempt: Some(1),
                }],
                source_sha256: BTreeMap::new(),
                scope_digest: None,
                now_ms: 1,
            })
            .unwrap();
    }
    let before = serde_json::to_value(&table).unwrap();
    let ids = vec!["second".to_string(), "first".to_string()];
    let found = batch_get(&table, "core", "store", &ids).unwrap();
    assert_eq!(found.items.iter().map(|i| i.request_id.as_str()).collect::<Vec<_>>(), ["second", "first"]);
    assert!(serde_json::to_string(&found).unwrap().find("effective").is_none());
    let err = batch_get(&table, "other-core", "store", &ids).unwrap_err();
    assert_eq!(err.kind, "not_found");
    assert!(err.message.contains("first") && err.message.contains("second"));
    assert_eq!(serde_json::to_value(&table).unwrap(), before);
}

#[test]
fn graph_workspace_and_terminal_reads_preserve_order_and_limits() {
    let graphs = BTreeMap::from([(
        "a".into(),
        GraphSnapshot {
            change: "a".into(),
            ready: 1,
            waves: vec![vec!["leaf".into()]],
            leaves: vec![GraphLeaf { id: "leaf".into(), files: vec![], resources: vec![], conflict_holders: vec![] }],
        },
    )]);
    assert!(graph_list(&graphs, &["a".into()], false).unwrap().items[0].leaves.is_none());
    assert!(graph_list(&graphs, &["a".into()], true).unwrap().items[0].leaves.is_some());
    let missing = graph_list(&graphs, &["x".into(), "a".into(), "y".into()], false).unwrap_err();
    assert!(missing.message.contains("x") && missing.message.contains("y"));
    let worktrees = BTreeMap::from([(
        "w".into(),
        WorktreeSnapshot {
            worktree_uuid: "w".into(),
            state: "retained".into(),
            retention_intents: vec!["agent".into()],
            active_agents: vec!["agent".into()],
            preflight: vec![],
        },
    )]);
    assert_eq!(workspace_preflight_batch(&worktrees, &["w".into()]).unwrap().items[0].active_agents, ["agent"]);
    assert_eq!(workspace_preflight_batch(&worktrees, &["missing".into()]).unwrap_err().kind, "not_found");
    let outputs = BTreeMap::from([("a".into(), TerminalSnapshot { text: "aé🙂".into(), complete: true })]);
    let reads = run_read_batch(
        &outputs,
        &[ReadRequest { id: "a".into(), max_bytes: 5 }, ReadRequest { id: "a".into(), max_bytes: 20 }],
    )
    .unwrap();
    assert_eq!(reads.items[0].text, "🙂");
    assert!(reads.items[0].truncated);
    assert_eq!(reads.items[1].text, "aé🙂");
    assert!(!reads.items[1].truncated);
    let missing = run_read_batch(
        &outputs,
        &[ReadRequest { id: "x".into(), max_bytes: 1 }, ReadRequest { id: "y".into(), max_bytes: 1 }],
    )
    .unwrap_err();
    assert!(missing.message.contains("x") && missing.message.contains("y"));
}
