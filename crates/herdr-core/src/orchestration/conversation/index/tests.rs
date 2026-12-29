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
