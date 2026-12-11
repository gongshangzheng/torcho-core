//! Cross-module tests for the orchestration layer; each module keeps its own unit tests.

use crate::orchestration::Tables;

fn scratch(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("hc-orchestration-{tag}-{}", crate::platform::random_hex()));
    std::fs::create_dir_all(&dir).expect("scratch");
    dir
}

#[test]
fn a_fresh_state_directory_starts_with_empty_tables() {
    let state = scratch("fresh");
    let tables = Tables::load(&state).expect("load");
    assert!(tables.workspaces.repos.is_empty(), "no repositories yet");
    assert!(tables.workspaces.workspaces.is_empty(), "no workspaces yet");
    assert!(tables.leases.leases.is_empty(), "no leases yet");
    assert!(tables.leases.unreadable.is_none(), "nothing to distrust yet");
    assert!(state.join("orchestration").is_dir(), "the directory is created on load");
    std::fs::remove_dir_all(state).expect("clean up");
}

#[test]
fn an_unreadable_lease_file_is_remembered_rather_than_read_as_released() {
    let state = scratch("unreadable");
    let dir = state.join("orchestration");
    std::fs::create_dir_all(&dir).expect("dir");
    std::fs::write(dir.join("leases.json"), b"[not json").expect("write");
    let tables = Tables::load(&state).expect("load");
    assert!(tables.leases.leases.is_empty(), "no record is trusted");
    let why = tables.leases.unreadable.expect("the reason is kept");
    assert!(why.contains("leases.json"), "the reason names the file: {why}");
    std::fs::remove_dir_all(state).expect("clean up");
}
