use super::*;
use crate::orchestration::conversation::GroupMessageView;

fn scratch() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("hc-conversation-index-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

fn message(seq: u64, ts_ms: u64, body: &str) -> GroupMessageView {
    GroupMessageView {
        board_id: "board-1".into(),
        seq,
        ts_ms,
        author: "writer".into(),
        kind: "note".into(),
        body: body.into(),
    }
}

#[test]
fn deleted_index_rebuilds_identical_entries_from_source() {
    let root = scratch();
    let messages = vec![message(1, 1000, "first alpha"), message(2, 2000, "second beta")];
    let built = rebuild(&root, "group", "team", "v1", &messages).expect("build index");
    assert!(load_matching(&root, "group", "team", "v1").is_some());
    remove(&root, "group", "team").expect("remove index");
    assert!(load_matching(&root, "group", "team", "v1").is_none());

    let rebuilt = ensure(&root, "group", "team", "v1", &messages).expect("rebuild");
    assert_eq!(rebuilt.entries, built.entries, "rebuild reproduces the same entries and order");
    assert_eq!(
        rebuilt.entries.iter().map(|entry| entry.locator.as_str()).collect::<Vec<_>>(),
        vec!["group:board-1:1", "group:board-1:2"]
    );
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn corrupt_or_stale_index_is_never_trusted() {
    let root = scratch();
    let messages = vec![message(1, 1000, "alpha")];
    rebuild(&root, "group", "team", "v1", &messages).expect("build index");

    let path = index_path(&root, "group", "team");
    std::fs::write(&path, b"{not valid json").expect("corrupt index");
    assert!(load_matching(&root, "group", "team", "v1").is_none(), "corrupt index is not trusted");
    let rebuilt = ensure(&root, "group", "team", "v1", &messages).expect("rebuild after corruption");
    assert_eq!(rebuilt.source_version, "v1");

    assert!(load_matching(&root, "group", "team", "v2").is_none(), "source version change invalidates index");
    let stale = ensure(&root, "group", "team", "v2", &messages).expect("rebuild after version change");
    assert_eq!(stale.source_version, "v2");
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn old_schema_index_is_rejected_and_rebuilt() {
    let root = scratch();
    let messages = vec![message(1, 1000, "alpha")];
    let mut built = rebuild(&root, "group", "team", "v1", &messages).expect("build index");
    built.schema = 0;
    let path = index_path(&root, "group", "team");
    std::fs::write(&path, serde_json::to_vec(&built).expect("encode old schema")).expect("write old schema");
    assert!(load_matching(&root, "group", "team", "v1").is_none(), "schema=0 index must not be trusted");

    let rebuilt = ensure(&root, "group", "team", "v1", &messages).expect("rebuild from source");
    assert_eq!(rebuilt.schema, SCHEMA_VERSION);
    assert_eq!(rebuilt.entries.len(), 1);
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn codex_index_stores_metadata_and_rebuilds_on_revision_change() {
    use super::super::codex::{CodexMessage, ThreadSnapshot, VerifiedThread};
    let root = scratch();
    let snapshot_v1 = ThreadSnapshot {
        verified: VerifiedThread {
            id: "0199b3c0-0000-7000-8000-000000000001".into(),
            history_mode: "paginated".into(),
            model_provider: "openai".into(),
            model: "gpt-5".into(),
            cwd: Some("/tmp".into()),
        },
        items_revision: Some(serde_json::json!("rev-1")),
        capabilities: Some(serde_json::json!({"experimentalApi": true})),
    };
    let messages = vec![CodexMessage {
        thread_id: "0199b3c0-0000-7000-8000-000000000001".into(),
        turn_id: "turn-1".into(),
        item_id: "item-1".into(),
        role: "assistant".into(),
        ts_ms: Some(1234),
        body: "x".repeat(MAX_SUMMARY_CHARS + 20),
    }];
    let built = ensure_codex(&root, "subagent", "codex-agent", "v1", &snapshot_v1, &messages).expect("build codex index");
    assert_eq!(built.thread_id.as_deref(), Some("0199b3c0-0000-7000-8000-000000000001"));
    assert_eq!(built.history_mode.as_deref(), Some("paginated"));
    assert_eq!(built.items_revision, Some(serde_json::json!("rev-1")));
    assert_eq!(built.capabilities, Some(serde_json::json!({"experimentalApi": true})));
    assert_eq!(built.entries[0].role.as_deref(), Some("assistant"));
    assert_eq!(built.entries[0].turn_id.as_deref(), Some("turn-1"));
    assert_eq!(built.entries[0].item_id.as_deref(), Some("item-1"));
    assert_eq!(built.entries[0].summary.chars().count(), MAX_SUMMARY_CHARS);
    assert!(built.entries[0].truncated);

    let snapshot_v2 = ThreadSnapshot {
        verified: snapshot_v1.verified,
        items_revision: Some(serde_json::json!("rev-2")),
        capabilities: snapshot_v1.capabilities,
    };
    assert!(!built.matches_codex("subagent", "codex-agent", "v1", &snapshot_v2));
    let rebuilt =
        ensure_codex(&root, "subagent", "codex-agent", "v1", &snapshot_v2, &messages).expect("rebuild on revision change");
    assert_eq!(rebuilt.items_revision, Some(serde_json::json!("rev-2")));
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn ensure_surfaces_rebuild_error_when_index_dir_is_blocked() {
    let root = scratch();
    let orch = root.join(crate::orchestration::DIR);
    std::fs::create_dir_all(&orch).expect("orch dir");
    std::fs::write(orch.join(INDEX_DIR), b"not a directory").expect("block index dir");
    let messages = vec![message(1, 1000, "alpha")];
    let error = ensure(&root, "group", "team", "v1", &messages).expect_err("blocked index dir must surface error");
    assert_eq!(error.kind, KIND_INDEX_UNAVAILABLE);
    std::fs::remove_dir_all(root).ok();
}

#[test]
fn index_summary_is_bounded_and_never_the_original_body() {
    let root = scratch();
    let long = "x".repeat(MAX_SUMMARY_CHARS + 50);
    let messages = vec![message(1, 1000, &long)];
    let built = rebuild(&root, "group", "team", "v1", &messages).expect("build index");
    assert_eq!(built.entries[0].summary.chars().count(), MAX_SUMMARY_CHARS);
    assert!(built.entries[0].truncated);
    assert_ne!(built.entries[0].summary, long, "index keeps a summary, not the original body");
    assert_eq!(built.summary_len("group:board-1:1"), Some(MAX_SUMMARY_CHARS));
    std::fs::remove_dir_all(root).ok();
}
